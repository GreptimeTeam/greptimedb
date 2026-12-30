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

//! Customized `ANALYZE` plan that aware of [MergeScanExec].
//!
//! The code skeleton is taken from `datafusion/physical-plan/src/analyze.rs`

use std::fmt::Display;
use std::sync::Arc;

use ahash::HashMap;
use arrow::array::{StringBuilder, UInt32Builder};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use common_recordbatch::adapter::{
    MetricCollector, NativeTreeMetrics, PlanMetrics, RecordBatchMetrics, region_scan_output_bytes,
};
use common_recordbatch::{DfRecordBatch, DfSendableRecordBatchStream};
use datafusion::error::Result as DfResult;
use datafusion::execution::TaskContext;
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    ChildrenPropertiesMode, DisplayAs, DisplayFormatType, ExecutionPlan,
    InputDistributionRequirements, PlanProperties, ReplaceChildrenOptions, accept,
};
use datafusion_common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion_common::{DataFusionError, assert_eq_or_internal_err, internal_err};
use datafusion_physical_expr::{EquivalenceProperties, Partitioning, PhysicalExpr};
use futures::StreamExt;
use serde::Serialize;
use serde_json::{Value, json};
use sqlparser::ast::AnalyzeFormat;

use crate::dist_plan::MergeScanExec;

const STAGE: &str = "stage";
const NODE: &str = "node";
const PLAN: &str = "plan";

/// Fixed output schema of [`DistAnalyzeExec`], for `Describe` handlers:
/// execution rewrites the plan in `optimize_physical_plan`, so this schema
/// differs from the logical `Analyze` plan's.
pub fn dist_analyze_output_schema() -> SchemaRef {
    SchemaRef::new(Schema::new(vec![
        Field::new(STAGE, DataType::UInt32, true),
        Field::new(NODE, DataType::UInt32, true),
        Field::new(PLAN, DataType::Utf8, true),
    ]))
}

#[derive(Debug)]
pub struct DistAnalyzeExec {
    input: Arc<dyn ExecutionPlan>,
    schema: SchemaRef,
    properties: Arc<PlanProperties>,
    verbose: bool,
    format: AnalyzeFormat,
}

impl DistAnalyzeExec {
    /// Create a new DistAnalyzeExec
    pub fn new(input: Arc<dyn ExecutionPlan>, verbose: bool, format: AnalyzeFormat) -> Self {
        let schema = dist_analyze_output_schema();
        let properties = Arc::new(Self::compute_properties(&input, schema.clone()));
        Self {
            input,
            schema,
            properties,
            verbose,
            format,
        }
    }

    /// This function creates the cache object that stores the plan properties such as schema, equivalence properties, ordering, partitioning, etc.
    fn compute_properties(input: &Arc<dyn ExecutionPlan>, schema: SchemaRef) -> PlanProperties {
        let eq_properties = EquivalenceProperties::new(schema);
        let output_partitioning = Partitioning::UnknownPartitioning(1);
        let properties = input.properties();
        PlanProperties::new(
            eq_properties,
            output_partitioning,
            properties.emission_type,
            properties.boundedness,
        )
    }

    pub fn input(&self) -> &Arc<dyn ExecutionPlan> {
        &self.input
    }
}

/// Returns verbose analyze metrics as JSON values using the same `JsonMetrics` shape
/// as `EXPLAIN ANALYZE VERBOSE FORMAT JSON`.
///
/// This reads metrics directly from a running physical plan for the experimental
/// HTTP analyze stream. It is a best-effort diagnostic live snapshot, not a
/// transactionally consistent snapshot; metric values may change while this
/// function traverses the plan.
pub fn analyze_plan_metrics_to_json_value(
    plan: &Arc<dyn ExecutionPlan>,
    verbose: bool,
) -> serde_json::Result<Value> {
    let input = plan
        .downcast_ref::<DistAnalyzeExec>()
        .map(|exec| exec.input().clone())
        .unwrap_or_else(|| plan.clone());

    let mut collector = MetricCollector::new(verbose);
    accept(input.as_ref(), &mut collector).unwrap();
    let stage_0_metrics = collector.record_batch_metrics;
    // The same per-region records the stage 1 rows are built from, so the query-level
    // `scan_bytes` below can never disagree with the scan nodes next to it.
    let region_rows = collect_region_stage_rows(&input)
        .map_err(|e| serde_json::Error::io(std::io::Error::other(e.to_string())))?;

    let mut stages = Vec::new();
    stages.push(json!({
        "stage": 0,
        "node": 0,
        "plan": query_metrics_to_json(stage_0_metrics, &region_rows),
    }));
    for row in region_rows {
        stages.push(json!({
            "stage": row.stage,
            "node": row.node,
            "plan": JsonMetrics::from_record_batch_metrics(row.metrics),
        }));
    }

    Ok(Value::Array(stages))
}

/// The query-level [`JsonMetrics`]: the query's own stage, carrying `scan_bytes` once.
fn query_metrics_to_json(
    stage_0_metrics: RecordBatchMetrics,
    region_rows: &[StageRow],
) -> JsonMetrics {
    let mut metrics = JsonMetrics::from_record_batch_metrics(stage_0_metrics);
    metrics.scan_bytes = Some(query_scan_bytes(region_rows));
    metrics
}

impl DisplayAs for DistAnalyzeExec {
    fn fmt_as(&self, t: DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        match t {
            DisplayFormatType::Default
            | DisplayFormatType::Verbose
            | DisplayFormatType::TreeRender => {
                write!(f, "DistAnalyzeExec",)
            }
        }
    }
}

impl ExecutionPlan for DistAnalyzeExec {
    fn name(&self) -> &'static str {
        "DistAnalyzeExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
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

    /// AnalyzeExec is handled specially so this value is ignored
    fn input_distribution_requirements(&self) -> InputDistributionRequirements {
        // AnalyzeExec is handled specially so this value is ignored.
        InputDistributionRequirements::new(vec![
            datafusion_physical_expr::Distribution::UnspecifiedDistribution,
        ])
    }

    fn replace_children(
        self: Arc<Self>,
        mut children: Vec<Arc<dyn ExecutionPlan>>,
        _options: ReplaceChildrenOptions,
    ) -> DfResult<Arc<dyn ExecutionPlan>> {
        assert_eq_or_internal_err!(
            children.len(),
            1,
            "DistAnalyzeExec requires exactly one child"
        );
        Ok(Arc::new(Self::new(
            children.swap_remove(0),
            self.verbose,
            self.format,
        )))
    }

    #[allow(deprecated)]
    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DfResult<Arc<dyn ExecutionPlan>> {
        self.replace_children(
            children,
            ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
        )
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> DfResult<DfSendableRecordBatchStream> {
        if 0 != partition {
            return internal_err!("AnalyzeExec invalid partition. Expected 0, got {partition}");
        }

        // Wrap the input plan using `CoalescePartitionsExec` to poll multiple
        // partitions in parallel
        let coalesce_partition_plan = CoalescePartitionsExec::new(self.input.clone());

        // Create future that computes thefinal output
        let captured_input = self.input.clone();
        let captured_schema = self.schema.clone();

        // Finish the input stream and create the output
        let format = self.format;
        let verbose = self.verbose;
        let mut input_stream = coalesce_partition_plan.execute(0, context)?;
        let output = async move {
            let mut total_rows = 0;
            while let Some(batch) = input_stream.next().await.transpose()? {
                total_rows += batch.num_rows();
            }

            create_output_batch(total_rows, captured_input, captured_schema, format, verbose)
        };

        Ok(Box::pin(RecordBatchStreamAdapter::new(
            self.schema.clone(),
            futures::stream::once(output),
        )))
    }
}

/// Build the result [`DfRecordBatch`] of `ANALYZE`
struct AnalyzeOutputBuilder {
    stage_builder: UInt32Builder,
    node_builder: UInt32Builder,
    plan_builder: StringBuilder,
    schema: SchemaRef,
}

impl AnalyzeOutputBuilder {
    fn new(schema: SchemaRef) -> Self {
        Self {
            stage_builder: UInt32Builder::with_capacity(4),
            node_builder: UInt32Builder::with_capacity(4),
            plan_builder: StringBuilder::with_capacity(1, 1024),
            schema,
        }
    }

    fn append_metric(&mut self, stage: u32, node: u32, content: String) {
        self.stage_builder.append_value(stage);
        self.node_builder.append_value(node);
        self.plan_builder.append_value(content);
    }

    fn append_total_rows(&mut self, total_rows: usize) {
        self.stage_builder.append_null();
        self.node_builder.append_null();
        self.plan_builder
            .append_value(format!("Total rows: {}", total_rows));
    }

    fn finish(mut self) -> DfResult<DfRecordBatch> {
        DfRecordBatch::try_new(
            self.schema,
            vec![
                Arc::new(self.stage_builder.finish()),
                Arc::new(self.node_builder.finish()),
                Arc::new(self.plan_builder.finish()),
            ],
        )
        .map_err(DataFusionError::from)
    }
}

/// Creates the output of AnalyzeExec as a RecordBatch
fn create_output_batch(
    total_rows: usize,
    input: Arc<dyn ExecutionPlan>,
    schema: SchemaRef,
    format: AnalyzeFormat,
    verbose: bool,
) -> DfResult<DfRecordBatch> {
    // Treat the current stage as stage 0. Fetch its metrics
    let mut collector = MetricCollector::new(verbose);
    // Safety: metric collector won't return error
    accept(input.as_ref(), &mut collector).unwrap();
    let stage_0_metrics = collector.record_batch_metrics;

    // Find the merge scans and gather their sub_stage_metrics.
    let region_rows = collect_region_stage_rows(&input)?;

    build_output_batch(total_rows, stage_0_metrics, &region_rows, schema, format)
}

/// One row of the output below the query's own stage: the region stage it belongs to and the
/// metrics it reports.
struct StageRow {
    stage: u32,
    node: u32,
    metrics: RecordBatchMetrics,
}

/// The per-region rows below the query's own stage: one per region of every [`MergeScanExec`],
/// numbered from 0 within each merge scan.
fn collect_region_stage_rows(input: &Arc<dyn ExecutionPlan>) -> DfResult<Vec<StageRow>> {
    let mut rows = Vec::new();
    input.apply(|plan| {
        if let Some(merge_scan) = plan.downcast_ref::<MergeScanExec>() {
            for (node, metrics) in merge_scan.sub_stage_metrics().into_iter().enumerate() {
                rows.push(StageRow {
                    stage: 1,
                    node: node as _,
                    metrics,
                });
            }
            // might have multiple merge scans, so continue
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    Ok(rows)
}

/// The bytes the region scan nodes of every region reported as `output_bytes`, added up: the
/// figure a reader would otherwise get by summing the stage 1 rows by hand.
///
/// Only the analyze path computes this; a normal query never visits these metrics.
fn query_scan_bytes(region_rows: &[StageRow]) -> usize {
    region_rows
        .iter()
        .map(|row| region_scan_output_bytes(&row.metrics))
        .sum()
}

/// Writes the ANALYZE rows: the query's own stage first, then one row per region of every merge
/// scan, then the total row.
fn build_output_batch(
    total_rows: usize,
    stage_0_metrics: RecordBatchMetrics,
    region_rows: &[StageRow],
    schema: SchemaRef,
    format: AnalyzeFormat,
) -> DfResult<DfRecordBatch> {
    let mut builder = AnalyzeOutputBuilder::new(schema);

    // The metrics of the current stage, carrying the query-level scan bytes
    let scan_bytes = query_scan_bytes(region_rows);
    builder.append_metric(
        0,
        0,
        metrics_to_string(stage_0_metrics, format, Some(scan_bytes))?,
    );

    // Append the metrics of the sub stages
    for row in region_rows {
        builder.append_metric(
            row.stage,
            row.node,
            metrics_to_string(row.metrics.clone(), format, None)?,
        );
    }

    // Write total rows
    builder.append_total_rows(total_rows);

    builder.finish()
}

/// Renders the metrics of one row. `scan_bytes` is the query-level total: it is written to the
/// JSON of the row it is passed for, and the text format ignores it.
fn metrics_to_string(
    metrics: RecordBatchMetrics,
    format: AnalyzeFormat,
    scan_bytes: Option<usize>,
) -> DfResult<String> {
    match format {
        AnalyzeFormat::JSON => {
            let mut metrics = JsonMetrics::from_record_batch_metrics(metrics);
            metrics.scan_bytes = scan_bytes;
            Ok(metrics.to_string())
        }
        AnalyzeFormat::TEXT => Ok(metrics.to_string()),
        format => Err(DataFusionError::NotImplemented(format!(
            "AnalyzeFormat {format}",
        ))),
    }
}

#[derive(Debug, Default, Serialize)]
struct JsonMetrics {
    name: String,
    param: String,

    // well-known metrics
    output_rows: usize,
    // busy time in nanoseconds
    elapsed_compute: usize,

    // other metrics
    metrics: HashMap<String, usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    memory_usage: Option<usize>,
    children: Vec<JsonMetrics>,
    /// Query-level total, set only on the record of the query's own stage: the sum of
    /// `output_bytes` over the region scan node of every region, i.e. what a reader would
    /// otherwise get by adding up the scan nodes of all the stage 1 records.
    ///
    /// These are the bytes of the decoded Arrow batches the region scans produced, not the bytes
    /// read from disk or object storage; the bytes fetched from a store are reported per region as
    /// `page_size_to_fetch_store` in the verbose output.
    ///
    /// Operators that sit between the scan and the query report `output_bytes` of their own - the
    /// PromQL ones, for example - and those bytes are not the regions' scan bytes, so they are not
    /// counted here.
    #[serde(skip_serializing_if = "Option::is_none")]
    scan_bytes: Option<usize>,
}

impl JsonMetrics {
    /// Rebuilds the plan tree from the collector's flat, level-tagged list.
    fn from_record_batch_metrics(record_batch_metrics: RecordBatchMetrics) -> Self {
        let mut layers: HashMap<usize, Vec<Self>> = HashMap::default();

        let memory_usage = record_batch_metrics.memory_usage;
        for plan_metrics in record_batch_metrics.plan_metrics.into_iter().rev() {
            let (level, mut metrics) = Self::from_plan_metrics(plan_metrics);
            if let Some(next_layer) = layers.remove(&(level + 1)) {
                // The nodes an operator runs come first (it already collected them), then the
                // physical children the plan gives it: both hang from the same line in the text.
                metrics.children.extend(next_layer);
            }
            if level == 0 {
                metrics.memory_usage = Some(memory_usage);
                return metrics;
            }
            layers.entry(level).or_default().push(metrics);
        }

        // Unreachable path. Each metrics should contains at least one level 0.
        Self::default()
    }

    /// One node of a tree an operator runs inside itself, and everything below it, as a plan node.
    ///
    /// The text `ANALYZE` prints has the same nodes inside the operator's line; here each one is a
    /// node, so a reader reaches a native operator by name instead of by parsing that text.
    fn from_native_metrics(native: NativeTreeMetrics) -> Self {
        let NativeTreeMetrics {
            line,
            metrics,
            children,
        } = native;
        let (name, param) = line.split_once(": ").unwrap_or((line.as_str(), ""));
        Self {
            name: name.to_string(),
            param: param.to_string(),
            // A native node reports figures of its own kind (`output_values`, ...) and neither of
            // the two figures a DataFusion operator leads with, so they stay unset rather than
            // being invented from a figure that means something else.
            output_rows: 0,
            elapsed_compute: 0,
            metrics: metrics.into_iter().collect(),
            memory_usage: None,
            children: children
                .into_iter()
                .map(Self::from_native_metrics)
                .collect(),
            scan_bytes: None,
        }
    }

    /// Convert a [`PlanMetrics`] to a [`JsonMetrics`] without children.
    ///
    /// Returns the level of the plan and the [`JsonMetrics`].
    fn from_plan_metrics(plan_metrics: PlanMetrics) -> (usize, Self) {
        // An operator's line is its own line: one that draws nodes below itself carries them in the
        // same string for the text, and they are nodes of their own here (`from_native_metrics`).
        let raw_name = plan_metrics.plan.trim_end();
        let operator_line = raw_name.lines().next().unwrap_or_default();
        let mut elapsed_compute = 0;
        let mut output_rows = 0;
        let mut other_metrics = HashMap::default();
        let (name, param) = operator_line
            .split_once(": ")
            .unwrap_or((operator_line, ""));

        for (name, value) in plan_metrics.metrics.into_iter() {
            if name == "elapsed_compute" {
                elapsed_compute = value;
            } else if name == "output_rows" {
                output_rows = value;
            } else {
                other_metrics.insert(name, value);
            }
        }

        // The nodes an operator runs consume what it consumes, which is what a child position
        // means: they come first, then the physical children the plan gives it.
        let children = plan_metrics
            .native
            .map(Self::from_native_metrics)
            .into_iter()
            .collect();
        (
            plan_metrics.level,
            Self {
                name: name.to_string(),
                param: param.to_string(),
                output_rows,
                elapsed_compute,
                metrics: other_metrics,
                memory_usage: None,
                children,
                scan_bytes: None,
            },
        )
    }
}

impl Display for JsonMetrics {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", serde_json::to_string(self).unwrap())
    }
}

#[cfg(test)]
mod tests {
    use datafusion::physical_plan::empty::EmptyExec;
    use datatypes::series::SeriesOrdering;
    use datatypes::series::frame::{FrameLabelMode, raw_series_frame_schema};
    use datatypes::series::samples::{FieldSpec, SeriesSchema};
    use datatypes::series::time::{EvalGrid, GridSpec};
    use promql::extension_plan::{FusedSeries, FusedSeriesBinding};
    use promql::native::plan::{
        BoundInput, BoundInstant, InstantValue, NativeExpr, NativeNode, NativeTree, NativeType,
    };
    use store_api::region_engine::RawLabelSource;

    use super::*;

    fn empty_plan(name: &str) -> Arc<dyn ExecutionPlan> {
        Arc::new(EmptyExec::new(Arc::new(Schema::new(vec![Field::new(
            name,
            DataType::Utf8,
            true,
        )]))))
    }

    #[test]
    fn qbs_dist_analyze_rejects_zero_children() {
        let analyze = Arc::new(DistAnalyzeExec::new(
            empty_plan("original"),
            false,
            AnalyzeFormat::TEXT,
        ));

        assert!(
            ExecutionPlan::replace_children(
                analyze,
                vec![],
                ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
            )
            .is_err()
        );
    }

    #[test]
    fn qbs_dist_analyze_rejects_multiple_children() {
        let analyze = Arc::new(DistAnalyzeExec::new(
            empty_plan("original"),
            false,
            AnalyzeFormat::TEXT,
        ));

        let result = ExecutionPlan::replace_children(
            analyze,
            vec![empty_plan("first"), empty_plan("second")],
            ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
        );

        if let Ok(plan) = result {
            let retained = plan
                .downcast_ref::<DistAnalyzeExec>()
                .unwrap()
                .input()
                .schema()
                .field(0)
                .name()
                .clone();
            panic!("expected an arity error for multiple children, but retained `{retained}`");
        }
    }

    #[test]
    fn qbs_dist_analyze_accepts_exactly_one_child() {
        let analyze = Arc::new(DistAnalyzeExec::new(
            empty_plan("original"),
            false,
            AnalyzeFormat::TEXT,
        ));
        let replacement = empty_plan("replacement");

        let rebuilt = ExecutionPlan::replace_children(
            analyze,
            vec![replacement],
            ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
        )
        .unwrap();
        let rebuilt = rebuilt.downcast_ref::<DistAnalyzeExec>().unwrap();

        assert_eq!(rebuilt.input().schema().field(0).name(), "replacement");
    }

    #[test]
    fn qbs_analyze_json_preserves_plan_name_without_parameters() {
        let input = empty_plan("input");
        let mut collector = MetricCollector::new(false);
        accept(input.as_ref(), &mut collector).unwrap();

        let plan_metrics = &collector.record_batch_metrics.plan_metrics;
        assert_eq!(plan_metrics.len(), 1);
        assert_eq!(plan_metrics[0].level, 0);
        assert_eq!(plan_metrics[0].plan, input.name());

        let analyze: Arc<dyn ExecutionPlan> = Arc::new(DistAnalyzeExec::new(
            input.clone(),
            false,
            AnalyzeFormat::JSON,
        ));
        let metrics = analyze_plan_metrics_to_json_value(&analyze, false).unwrap();
        let plan_name = metrics[0]["plan"]["name"].as_str().unwrap();
        let plan_param = metrics[0]["plan"]["param"].as_str().unwrap();

        assert!(!plan_name.is_empty());
        assert_eq!(plan_name, input.name());
        assert!(plan_param.is_empty());
    }

    /// A native operator's tree is nested below the operator, not carried inside its `param`: the
    /// operator line stops at its own line, and each node it runs is a node with its own figures.
    /// Both kinds of child hang from that one line - the nodes the operator runs first, then the
    /// physical input it reads - so neither may replace the other.
    ///
    /// The tree arrives with the collected record, so this also holds for a stage collected on
    /// another node, which is the only place a fused operator runs in a standalone server.
    #[test]
    fn qbs_analyze_json_nests_the_native_tree_below_its_operator() {
        let grid = Arc::new(EvalGrid::try_new(GridSpec::try_new(0, 1_000, 2).unwrap()).unwrap());
        let schema = Arc::new(SeriesSchema {
            fields: Arc::from([FieldSpec {
                name: Arc::from("value"),
            }]),
            eval_grid: None,
        });
        let raw = NativeType::Samples(Arc::clone(&schema));
        let evaluated = NativeType::Samples(Arc::new(SeriesSchema {
            fields: schema.fields.clone(),
            eval_grid: Some(Arc::clone(&grid)),
        }));
        let tree = NativeTree::try_new(NativeNode {
            expr: NativeExpr::Instant {
                input: Box::new(NativeNode {
                    expr: NativeExpr::Input(BoundInput {
                        source_index: 0,
                        output: raw.clone(),
                        ordering: SeriesOrdering::Contiguous,
                        time_unit: Default::default(),
                    }),
                    output: raw,
                }),
                op: BoundInstant {
                    lookback_ms: 0,
                    offset_ms: 0,
                    at_ms: None,
                    value: InstantValue::Sample,
                    output_grid: Arc::clone(&grid),
                },
            },
            output: evaluated,
        })
        .unwrap();
        let frame_schema = raw_series_frame_schema(&schema, FrameLabelMode::Explicit).unwrap();
        let child = datafusion::logical_expr::LogicalPlan::EmptyRelation(
            datafusion::logical_expr::EmptyRelation {
                produce_one_row: false,
                schema: Arc::new(
                    datafusion_common::DFSchema::try_from(frame_schema.clone()).unwrap(),
                ),
            },
        );
        let binding = FusedSeriesBinding {
            grid,
            metric_name: None,
            time_index: "time".to_string(),
            tags: vec![],
        };
        let rows = Arc::new(Schema::new(vec![
            Field::new("value", DataType::Float64, true),
            Field::new(
                "time",
                DataType::Timestamp(arrow_schema::TimeUnit::Millisecond, None),
                false,
            ),
        ]));
        let frame = FusedSeries::series_frame_schema(&tree).unwrap();
        for (output, format, header, param) in [
            (
                rows,
                promql::extension_plan::FusedOutputFormat::PlainRows,
                "FusedSeriesExec",
                "",
            ),
            (
                frame,
                promql::extension_plan::FusedOutputFormat::SeriesFrame,
                "FusedSeriesExec: (output: series_frame)",
                "(output: series_frame)",
            ),
        ] {
            let fused = FusedSeries::try_new_with_format(
                Arc::from("value"),
                tree.clone(),
                binding.clone(),
                vec![child.clone()],
                Arc::new(datafusion_common::DFSchema::try_from(output).unwrap()),
                format,
            )
            .unwrap();
            let exec = fused
                .to_execution_plan(vec![(
                    Arc::new(EmptyExec::new(frame_schema.clone())),
                    RawLabelSource::Explicit,
                    SeriesOrdering::Contiguous,
                )])
                .unwrap();
            let mut collector = MetricCollector::new(false);
            accept(exec.as_ref(), &mut collector).unwrap();
            let collected = collector.record_batch_metrics;
            // The fused node keeps its physical child: the record below is the whole plan, which
            // is what makes the two kinds of child - the nodes it runs and the input it reads -
            // both reachable from the operator's line.
            let collected_levels = collected
                .plan_metrics
                .iter()
                .map(|plan_metrics| {
                    (
                        plan_metrics.level,
                        plan_metrics.plan.lines().next().unwrap(),
                    )
                })
                .collect::<Vec<_>>();
            assert_eq!(
                collected_levels,
                vec![(0, header), (1, "EmptyExec")],
                "the fused node and its physical child are both collected"
            );
            let plan = &collected.plan_metrics[0];
            assert!(plan.native.is_some(), "the native tree must be collected");
            let metrics = JsonMetrics::from_record_batch_metrics(collected);
            let value = serde_json::to_value(metrics).unwrap();

            assert_eq!(value["name"], "FusedSeriesExec");
            assert_eq!(value["param"], param);
            // The nodes the operator runs hang below its own line, outermost first.
            assert_eq!(value["children"][0]["name"], "Instant");
            assert_eq!(
                value["children"][0]["param"],
                "lookback 0ms offset 0 on grid 0/1000x2"
            );
            assert_eq!(value["children"][0]["children"][0]["name"], "Input");
            assert_eq!(
                value["children"][0]["children"][0]["param"],
                "raw samples source=0, contiguous"
            );
            // And the physical child the plan gives it follows them, so a record that keeps only
            // one of the two kinds of child is not the plan the operator runs.
            assert_eq!(
                value["children"].as_array().map(Vec::len),
                Some(2),
                "the operator's record carries its tree and its physical child: {value}"
            );
            assert_eq!(value["children"][1]["name"], "EmptyExec");
            assert_eq!(
                value["children"][1]["param"], "",
                "a physical child with no parameters names none: {value}"
            );
            assert_eq!(
                value["children"][1]["children"].as_array().map(Vec::len),
                Some(0),
                "the fused node's physical child reads nothing below it: {value}"
            );
        }
    }

    #[test]
    fn qbs_analyze_json_splits_plan_name_and_parameters() {
        let (_, metrics) = JsonMetrics::from_plan_metrics(PlanMetrics {
            plan: "FilterExec: predicate".to_string(),
            plan_name: "FilterExec".to_string(),
            level: 0,
            metrics: vec![],
            native: None,
        });

        assert_eq!(metrics.name, "FilterExec");
        assert_eq!(metrics.param, "predicate");
    }

    #[test]
    fn qbs_analyze_json_includes_memory_usage_only_at_root() {
        let metrics = JsonMetrics::from_record_batch_metrics(RecordBatchMetrics {
            memory_usage: 42,
            plan_metrics: vec![
                PlanMetrics {
                    plan: "RootExec".to_string(),
                    plan_name: "RootExec".to_string(),
                    level: 0,
                    metrics: vec![("mem_used".to_string(), 24)],
                    native: None,
                },
                PlanMetrics {
                    plan: "ChildExec".to_string(),
                    plan_name: "ChildExec".to_string(),
                    level: 1,
                    metrics: vec![("mem_used".to_string(), 18)],
                    native: None,
                },
            ],
            ..Default::default()
        });
        let value = serde_json::to_value(metrics).unwrap();

        assert_eq!(value["memory_usage"], 42);
        assert!(value["children"][0].get("memory_usage").is_none());
        assert_eq!(value["metrics"]["mem_used"], 24);
        assert_eq!(value["children"][0]["metrics"]["mem_used"], 18);
    }

    /// One region's metrics, shaped as a region stage reports them: the region's own plan, whose
    /// scan node is the only node that reports `output_bytes`.
    fn region_stage_metrics(region: u32, output_bytes: usize) -> RecordBatchMetrics {
        RecordBatchMetrics {
            elapsed_compute: 7,
            memory_usage: 11,
            plan_metrics: vec![
                PlanMetrics {
                    plan: "CooperativeExec".to_string(),
                    plan_name: "CooperativeExec".to_string(),
                    level: 0,
                    metrics: vec![
                        ("output_rows".to_string(), 3),
                        ("elapsed_compute".to_string(), 7),
                    ],
                    native: None,
                },
                PlanMetrics {
                    plan: format!("SeriesScan: region={region}"),
                    plan_name: common_recordbatch::adapter::SERIES_SCAN_EXEC_NAME.to_string(),
                    level: 1,
                    metrics: vec![
                        ("output_rows".to_string(), 3),
                        ("output_bytes".to_string(), output_bytes),
                        ("page_size_to_fetch_store".to_string(), 4096),
                    ],
                    native: None,
                },
            ],
            ..Default::default()
        }
    }

    /// The query's own stage, as the frontend collects it over a merge scan.
    fn query_stage_metrics() -> RecordBatchMetrics {
        RecordBatchMetrics {
            elapsed_compute: 9,
            memory_usage: 64,
            plan_metrics: vec![PlanMetrics {
                plan: "MergeScanExec: peers=[...]".to_string(),
                plan_name: "MergeScanExec".to_string(),
                level: 0,
                metrics: vec![
                    ("output_rows".to_string(), 4),
                    ("elapsed_compute".to_string(), 9),
                    ("output_batches".to_string(), 1),
                ],
                native: None,
            }],
            ..Default::default()
        }
    }

    /// The `plan` column of one row: the row's JSON, as text.
    fn plan_text(batch: &DfRecordBatch, row: usize) -> &str {
        batch
            .column(2)
            .as_any()
            .downcast_ref::<arrow::array::StringArray>()
            .expect("the plan column holds each row's content as text")
            .value(row)
    }

    /// The JSON of one row, parsed back out of the output.
    fn row_json(batch: &DfRecordBatch, row: usize) -> Value {
        serde_json::from_str(plan_text(batch, row)).unwrap()
    }

    /// Every node of a record, outermost first.
    fn record_nodes<'a>(record: &'a Value, nodes: &mut Vec<&'a Value>) {
        nodes.push(record);
        for child in record["children"].as_array().into_iter().flatten() {
            record_nodes(child, nodes);
        }
    }

    /// `scan_bytes` is the figure a reader would otherwise add up by hand, so it has to equal the
    /// sum of the `output_bytes` the region scan nodes report in the same output - and be read back
    /// out of that output rather than compared against a number this test remembers. Two regions,
    /// each with its own byte count, so a total that copied one of them cannot pass.
    #[test]
    fn qbs_analyze_json_scan_bytes_is_the_sum_of_the_region_scans() {
        let region_rows = vec![
            StageRow {
                stage: 1,
                node: 0,
                metrics: region_stage_metrics(0, 24),
            },
            StageRow {
                stage: 1,
                node: 1,
                metrics: region_stage_metrics(1, 18),
            },
        ];
        let batch = build_output_batch(
            4,
            query_stage_metrics(),
            &region_rows,
            dist_analyze_output_schema(),
            AnalyzeFormat::JSON,
        )
        .unwrap();
        assert_eq!(
            batch.num_rows(),
            4,
            "the query's stage, two regions, the total"
        );

        // The fields the output already had keep their place and their type.
        let query = row_json(&batch, 0);
        assert_eq!(query["name"], "MergeScanExec");
        assert_eq!(query["param"], "peers=[...]");
        assert_eq!(query["output_rows"], 4);
        assert_eq!(query["elapsed_compute"], 9);
        // A metric that is not one of the two the record lifts into fields of its own stays in
        // `metrics`, where it was.
        assert_eq!(query["metrics"]["output_batches"], 1);
        assert_eq!(query["memory_usage"], 64);

        let mut region_sums = Vec::new();
        for row in 1..batch.num_rows() - 1 {
            let region = row_json(&batch, row);
            assert_eq!(region["name"], "CooperativeExec");
            assert_eq!(region["output_rows"], 3);
            assert_eq!(region["elapsed_compute"], 7);
            assert!(
                region.get("scan_bytes").is_none(),
                "the total is reported once, on the query's own record: {region}"
            );

            let mut nodes = Vec::new();
            record_nodes(&region, &mut nodes);
            // The region scan node is the only node reporting `output_bytes`, so reading the sum
            // back identifies it by the byte count it reports, not by a list of node names here.
            let region_bytes: usize = nodes
                .iter()
                .filter_map(|node| node["metrics"]["output_bytes"].as_u64())
                .map(|bytes| bytes as usize)
                .sum();
            region_sums.push(region_bytes);
        }

        assert_eq!(
            region_sums,
            vec![24, 18],
            "each region contributes the bytes its own scan reported"
        );
        let summed: usize = region_sums.iter().sum();
        assert_ne!(
            summed, 0,
            "the fixture must read data: an empty region would make the sum zero and the test pass \
             as `0 == 0`"
        );
        assert_eq!(
            query["scan_bytes"].as_u64(),
            Some(summed as u64),
            "scan_bytes is the sum of the region scan nodes in the same output"
        );
    }

    /// Only the region scan nodes' bytes are the query's scan: an operator between the scan and the
    /// query reports `output_bytes` of its own, and a total that added every `output_bytes` in sight
    /// would count bytes the regions never decoded. The live TQL output shows exactly this -
    /// `PromInstantManipulateExec` at 174 and `PromSeriesDivideExec` at 99 over a 74 byte scan.
    #[test]
    fn qbs_analyze_scan_bytes_counts_only_the_region_scans() {
        let mut region_metrics = region_stage_metrics(0, 24);
        region_metrics.plan_metrics.insert(
            1,
            PlanMetrics {
                plan: "PromSeriesDivideExec: tags=[\"k\"]".to_string(),
                plan_name: "PromSeriesDivideExec".to_string(),
                level: 1,
                metrics: vec![("output_bytes".to_string(), 99)],
                native: None,
            },
        );
        let region_rows = vec![StageRow {
            stage: 1,
            node: 0,
            metrics: region_metrics,
        }];
        let batch = build_output_batch(
            4,
            query_stage_metrics(),
            &region_rows,
            dist_analyze_output_schema(),
            AnalyzeFormat::JSON,
        )
        .unwrap();

        let region = row_json(&batch, 1);
        let mut nodes = Vec::new();
        record_nodes(&region, &mut nodes);
        let every_byte: usize = nodes
            .iter()
            .filter_map(|node| node["metrics"]["output_bytes"].as_u64())
            .map(|bytes| bytes as usize)
            .sum();
        assert_eq!(every_byte, 123, "the row reports the scan and the operator");

        assert_eq!(
            row_json(&batch, 0)["scan_bytes"].as_u64(),
            Some(24),
            "the total counts the region scan only, not every `output_bytes` in the row"
        );
    }

    /// The text format is untouched: the field belongs to `FORMAT JSON` only.
    #[test]
    fn qbs_analyze_text_output_has_no_scan_bytes() {
        let region_rows = vec![StageRow {
            stage: 1,
            node: 0,
            metrics: region_stage_metrics(0, 24),
        }];
        let batch = build_output_batch(
            4,
            query_stage_metrics(),
            &region_rows,
            dist_analyze_output_schema(),
            AnalyzeFormat::TEXT,
        )
        .unwrap();

        for row in 0..batch.num_rows() {
            assert!(
                !plan_text(&batch, row).contains("scan_bytes"),
                "the text format keeps what it printed: {}",
                plan_text(&batch, row)
            );
        }
    }

    /// A plan with no merge scan has no region to sum: the traversal finds no row, and the query
    /// reports zero rather than a figure taken from somewhere else.
    #[test]
    fn qbs_analyze_scan_bytes_without_region_scans_is_zero() {
        let input = empty_plan("input");
        let region_rows = collect_region_stage_rows(&input).unwrap();
        assert!(
            region_rows.is_empty(),
            "a plan without a merge scan reports no region"
        );

        let batch = build_output_batch(
            0,
            RecordBatchMetrics::default(),
            &region_rows,
            dist_analyze_output_schema(),
            AnalyzeFormat::JSON,
        )
        .unwrap();
        assert_eq!(row_json(&batch, 0)["scan_bytes"], 0);
    }
}
