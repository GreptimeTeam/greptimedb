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

//! Experimental time-range chunking of a complete FE join subtree.
//!
//! The rule lives in [`join`]: it matches one `HashJoinExec` over two remote
//! scans joined on a raw time index, splits the scanned range into fixed
//! segments, and replaces only the remote input of each segment. The rewritten
//! [`TimeRangeChunkSourceExec`] exposes one partition per segment; a shared
//! throttle drains those partitions sequentially while each segment rebuilds and
//! drains the join template.
//!
//! The rule is enabled by the `query.experimental_time_range_join_chunk` session
//! option and defaults off.
//!
//! With `query.experimental_group_key_bucket` on and a finite query budget, the
//! rule first tries the join-key buckets of [`join::key_bucket`], which keep the
//! join whole and cut it by key instead, and only falls back to the time-range
//! chunking above when that attempt keeps no plan.

mod join;
mod key_range;
mod throttle;

use std::fmt;
use std::sync::Arc;

use arrow::datatypes::{DataType, SchemaRef};
use common_recordbatch::adapter::CollectedNodeMetrics;
use common_telemetry::{debug, info};
use common_time::timestamp::TimeUnit;
use datafusion::config::ConfigOptions;
use datafusion::execution::TaskContext;
use datafusion::physical_expr::{EquivalenceProperties, PhysicalExpr};
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::metrics::{ExecutionPlanMetricsSet, MetricsSet};
use datafusion::physical_plan::{
    ChildrenPropertiesMode, DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties,
    Partitioning, PlanProperties, ReplaceChildrenOptions, SendableRecordBatchStream,
};
use datafusion_common::tree_node::TreeNodeRecursion;
use datafusion_common::{Column, Result as DfResult, ScalarValue, internal_err};
use datafusion_expr::{Expr, Filter, LogicalPlan, Operator, TableScan, binary_expr};
use datafusion_optimizer::optimizer::{Optimizer, OptimizerContext};
use datafusion_optimizer::push_down_filter::PushDownFilter;

use crate::optimizer::time_range_chunk::join::key_bucket::KeyBucketSourceExec;
use crate::options::TimeRangeChunkOptions;
pub(crate) use join::flow_watermark_guard;

/// Upper bound on pre-planned segment leaves to keep huge ranges from exhausting memory.
const MAX_SEGMENTS: usize = 256;
const JOIN_EXEC_NAME: &str = "TimeRangeJoinChunkExec";

fn log_reject(site: &str, step: &str, line: u32) {
    info!(
        "{JOIN_EXEC_NAME} reject site={} step={} line={}",
        site, step, line
    );
}

fn reject_none<T>(site: &str, step: &str, line: u32) -> DfResult<Option<T>> {
    log_reject(site, step, line);
    Ok(None)
}

/// Wraps the physical join subtree when the experimental time-range join chunk
/// rule and its safety checks succeed; otherwise returns the plan unchanged.
#[derive(Debug, Default)]
pub(crate) struct TimeRangeJoinChunk;

impl PhysicalOptimizerRule for TimeRangeJoinChunk {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        config: &ConfigOptions,
    ) -> DfResult<Arc<dyn ExecutionPlan>> {
        let options = config.extensions.get::<TimeRangeChunkOptions>().copied();
        if options.is_some_and(|options| options.bucket_plan_admitted()) {
            match join::key_bucket::try_wrap_with_budget(&plan, config) {
                Ok(Some(wrapped)) => return Ok(wrapped),
                Ok(None) => {}
                Err(err) => {
                    debug!("{JOIN_EXEC_NAME} FE join key bucket wrap failed: {err}");
                    log_reject("fe_key", "try_wrap_with_budget_error", line!());
                }
            }
        }
        let enabled = options.is_some_and(|options| options.join);
        if !enabled {
            return Ok(plan);
        }
        match join::try_wrap_join(&plan, config) {
            Ok(Some(wrapped)) => Ok(wrapped),
            Ok(None) => Ok(plan),
            Err(err) => {
                debug!("{JOIN_EXEC_NAME} FE join wrap failed: {err}");
                log_reject("fe", "try_wrap_join_error", line!());
                Ok(plan)
            }
        }
    }

    fn name(&self) -> &str {
        "TimeRangeJoinChunk"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

/// The figures the segments recorded for the nodes of a chunked join's template, for a reader that
/// reached that join while walking the plan.
///
/// A join chunked by time and one chunked by join key both keep their figures on the template they
/// drive, so a reader asks whichever wrapper it reached.
pub(crate) fn chunked_node_metrics(plan: &dyn ExecutionPlan) -> Option<Vec<CollectedNodeMetrics>> {
    if let Some(chunks) = plan.downcast_ref::<TimeRangeChunkSourceExec>() {
        return Some(chunks.node_metrics());
    }
    plan.downcast_ref::<KeyBucketSourceExec>()
        .map(KeyBucketSourceExec::node_metrics)
}

fn same_partitioning(left: &Partitioning, right: &Partitioning) -> bool {
    match (left, right) {
        (Partitioning::UnknownPartitioning(a), Partitioning::UnknownPartitioning(b)) => a == b,
        _ => left == right,
    }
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

pub(crate) struct TimeRangeChunkSourceExec {
    chunks: join::JoinChunks,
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
    /// The figures the segments recorded for the nodes of the join template it drives.
    pub(crate) fn node_metrics(&self) -> Vec<CollectedNodeMetrics> {
        self.chunks.node_metrics()
    }

    fn join(chunks: join::JoinChunks, schema: SchemaRef) -> Self {
        let properties =
            chunk_source_properties(chunks.template(), schema.clone(), chunks.bucket_count());
        Self {
            chunks,
            schema,
            properties,
            metrics: ExecutionPlanMetricsSet::new(),
        }
    }
}

impl fmt::Debug for TimeRangeChunkSourceExec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct(self.name())
            .field("join_segments", &self.chunks.bucket_count())
            .finish()
    }
}

impl DisplayAs for TimeRangeChunkSourceExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        write!(
            f,
            "{}: join_segments={}, spans=[{}]",
            self.name(),
            self.chunks.bucket_count(),
            self.chunks
                .spans()
                .into_iter()
                .map(|(lo, hi)| format!("[{lo}, {hi})"))
                .collect::<Vec<_>>()
                .join(", ")
        )
    }
}

impl ExecutionPlan for TimeRangeChunkSourceExec {
    fn name(&self) -> &str {
        JOIN_EXEC_NAME
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        self.chunks.children()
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
        let chunks = self.chunks.with_template(template, &self.schema)?;
        let properties = chunk_source_properties(
            chunks.template(),
            self.schema.clone(),
            chunks.bucket_count(),
        );
        Ok(Arc::new(TimeRangeChunkSourceExec {
            chunks,
            schema: self.schema.clone(),
            properties,
            metrics: ExecutionPlanMetricsSet::new(),
        }))
    }

    fn reset_state(self: Arc<Self>) -> DfResult<Arc<dyn ExecutionPlan>> {
        let template = Arc::clone(self.chunks.template());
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
        if partition >= self.chunks.bucket_count() {
            return internal_err!("{} invalid partition {partition}", self.name());
        }
        self.chunks
            .execute_bucket(partition, context, &self.metrics, &self.schema)
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use common_time::timestamp::TimeUnit;
    use datafusion_common::{Column, ScalarValue};
    use datafusion_expr::{
        Expr, LogicalPlan, LogicalPlanBuilder, LogicalTableSource, Operator, binary_expr,
    };
    use datatypes::arrow::datatypes::{DataType, Field, Schema, TimeUnit as ArrowTimeUnit};

    use super::{optimize_segment_leaf, segment_logical_plan};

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
