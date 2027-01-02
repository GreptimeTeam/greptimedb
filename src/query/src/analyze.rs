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
use std::sync::{Arc, OnceLock};

use ahash::HashMap;
use arrow::array::{StringBuilder, UInt32Builder};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use common_recordbatch::adapter::{
    EstimatedRows, MetricCollector, NativeTreeMetrics, PlanMetrics, RecordBatchMetrics,
    collect_plan_estimated_rows,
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

use crate::dist_plan::{MergeScanExec, RemotePlan};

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
    /// Pre-execution Stage 0 estimated row counts captured once when `execute` starts.
    stage_0_estimated_rows: OnceLock<Arc<[Option<EstimatedRows>]>>,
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
            stage_0_estimated_rows: OnceLock::new(),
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

    /// Returns the pre-execution Stage 0 row-count estimates captured when execution started.
    pub(crate) fn stage_0_estimated_rows(&self) -> Option<Arc<[Option<EstimatedRows>]>> {
        self.stage_0_estimated_rows.get().cloned()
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
    let estimated_rows_mode = if verbose {
        EstimatedRowsMode::All
    } else {
        EstimatedRowsMode::Omit
    };
    let (input, stage_0_estimated_rows) = match plan.downcast_ref::<DistAnalyzeExec>() {
        Some(exec) => (
            exec.input().clone(),
            if verbose {
                exec.stage_0_estimated_rows()
            } else {
                None
            },
        ),
        None => (plan.clone(), None),
    };

    let mut stages = Vec::new();
    let mut collector = MetricCollector::with_estimated_rows(verbose, stage_0_estimated_rows);
    accept(input.as_ref(), &mut collector).unwrap();
    stages.push(json!({
        "stage": 0,
        "node": 0,
        "plan": JsonMetrics::from_record_batch_metrics_with_mode(
            collector.record_batch_metrics,
            estimated_rows_mode,
        ),
    }));

    let _ = input.apply(|plan| {
        if let Some(merge_scan) = plan.downcast_ref::<MergeScanExec>() {
            for (node, remote) in merge_scan.analyze_regions(verbose).into_iter().enumerate() {
                if let Some(plan) = remote.into_json(estimated_rows_mode) {
                    stages.push(json!({"stage": 1, "node": node, "plan": plan}));
                }
            }
        }
        Ok(TreeNodeRecursion::Continue)
    });

    Ok(Value::Array(stages))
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

        // Snapshot Stage 0 estimated row counts once before execution begins.
        let stage_0_estimated_rows = self
            .stage_0_estimated_rows
            .get_or_init(|| Arc::from(collect_plan_estimated_rows(self.input.as_ref())))
            .clone();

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

            create_output_batch(
                total_rows,
                captured_input,
                captured_schema,
                format,
                verbose,
                Some(stage_0_estimated_rows),
            )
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
    stage_0_estimated_rows: Option<Arc<[Option<EstimatedRows>]>>,
) -> DfResult<DfRecordBatch> {
    let mut builder = AnalyzeOutputBuilder::new(schema);

    // Freeze each verbose scan before formatting the parent. A buffered
    // partition may still be completing a poll after its consumer stopped.
    let mut remote_plans = Vec::new();
    input.apply(|plan| {
        if let Some(scan) = plan.downcast_ref::<MergeScanExec>() {
            if verbose {
                scan.finish_analyze();
            }
            remote_plans.extend(scan.analyze_regions(verbose).into_iter().enumerate());
        }
        Ok(TreeNodeRecursion::Continue)
    })?;

    // Treat the current stage as stage 0. Fetch its metrics
    let mut collector = MetricCollector::with_estimated_rows(verbose, stage_0_estimated_rows);
    // Safety: metric collector won't return error
    accept(input.as_ref(), &mut collector).unwrap();
    let stage_0_metrics = collector.record_batch_metrics;

    // Append the metrics of the current stage
    builder.append_metric(0, 0, metrics_to_string(stage_0_metrics, format, verbose)?);

    for (node, remote) in remote_plans {
        if let Some(content) = remote.render(format, verbose)? {
            builder.append_metric(1, node as _, content);
        }
    }

    // Write total rows
    builder.append_total_rows(total_rows);

    builder.finish()
}

impl RemotePlan {
    /// Only the text report has a row for a missing plan. Every JSON plan must
    /// remain a real operator tree. Its absence is explicit in Stage 0 instead.
    fn into_json(self, mode: EstimatedRowsMode) -> Option<JsonRemotePlan> {
        let (metrics, partial_region) = match self {
            Self::Available(metrics) => (metrics, None),
            Self::Partial(region, metrics) => (metrics, Some(region)),
            Self::Unavailable(_) => return None,
        };
        Some(JsonRemotePlan {
            plan: JsonMetrics::from_record_batch_metrics_with_mode(
                Arc::unwrap_or_clone(metrics),
                mode,
            ),
            region_id: partial_region.map(|id| id.to_string()),
            metrics_status: partial_region.map(|_| "partial"),
        })
    }

    fn render(self, format: AnalyzeFormat, verbose: bool) -> DfResult<Option<String>> {
        match (format, self) {
            (AnalyzeFormat::TEXT, Self::Partial(region, metrics)) => Ok(Some(format!(
                "region_id={region} metrics_status=partial\n{}",
                metrics.display_with_verbose(verbose)
            ))),
            (AnalyzeFormat::TEXT, Self::Unavailable(region)) => Ok(Some(format!(
                "region_id={region} metrics_status=unavailable"
            ))),
            (AnalyzeFormat::TEXT, Self::Available(metrics)) => {
                Ok(Some(metrics.display_with_verbose(verbose).to_string()))
            }
            (AnalyzeFormat::JSON, remote) => remote
                .into_json(EstimatedRowsMode::for_sql(verbose))
                .map(|plan| serde_json::to_string(&plan))
                .transpose()
                .map_err(|e| DataFusionError::External(Box::new(e))),
            (format, _) => Err(DataFusionError::NotImplemented(format!(
                "AnalyzeFormat {format}",
            ))),
        }
    }
}

/// Keeps the normal operator fields in SQL output order and annotates only
/// the root of a partial remote plan.
#[derive(Serialize)]
struct JsonRemotePlan {
    #[serde(flatten)]
    plan: JsonMetrics,
    #[serde(skip_serializing_if = "Option::is_none")]
    region_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    metrics_status: Option<&'static str>,
}

fn metrics_to_string(
    metrics: RecordBatchMetrics,
    format: AnalyzeFormat,
    verbose: bool,
) -> DfResult<String> {
    match format {
        AnalyzeFormat::JSON => {
            let mode = EstimatedRowsMode::for_sql(verbose);
            Ok(JsonMetrics::from_record_batch_metrics_with_mode(metrics, mode).to_string())
        }
        AnalyzeFormat::TEXT => Ok(metrics.display_with_verbose(verbose).to_string()),
        format => Err(DataFusionError::NotImplemented(format!(
            "AnalyzeFormat {format}",
        ))),
    }
}

/// Controls how [`JsonMetrics`] renders per-node `estimated_rows`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum EstimatedRowsMode {
    /// Omit `estimated_rows` on every node (compact periodic HTTP snapshots).
    Omit,
    /// Render known estimates and omit absent ones (non-verbose SQL `EXPLAIN ANALYZE FORMAT JSON`).
    KnownOnly,
    /// Render known estimates and `{"rows": null, "precision": "absent"}`
    /// (verbose SQL `EXPLAIN ANALYZE VERBOSE FORMAT JSON` and terminal/timeout snapshots).
    All,
}

impl EstimatedRowsMode {
    fn for_sql(verbose: bool) -> Self {
        if verbose { Self::All } else { Self::KnownOnly }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
struct JsonEstimatedRows {
    rows: Option<usize>,
    precision: &'static str,
}

impl From<EstimatedRows> for JsonEstimatedRows {
    fn from(estimated: EstimatedRows) -> Self {
        match estimated {
            EstimatedRows::Exact(rows) => Self {
                rows: Some(rows),
                precision: "exact",
            },
            EstimatedRows::Inexact(rows) => Self {
                rows: Some(rows),
                precision: "inexact",
            },
        }
    }
}

impl JsonEstimatedRows {
    const fn absent() -> Self {
        Self {
            rows: None,
            precision: "absent",
        }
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
    #[serde(skip_serializing_if = "Option::is_none")]
    estimated_rows: Option<JsonEstimatedRows>,

    // other metrics
    metrics: HashMap<String, usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    memory_usage: Option<usize>,
    children: Vec<JsonMetrics>,
}

impl JsonMetrics {
    /// Rebuilds the plan tree from the collector's flat, level-tagged list.
    #[cfg(test)]
    fn from_record_batch_metrics(record_batch_metrics: RecordBatchMetrics) -> Self {
        Self::from_record_batch_metrics_with_mode(
            record_batch_metrics,
            EstimatedRowsMode::KnownOnly,
        )
    }

    #[cfg(test)]
    fn from_record_batch_metrics_with_verbose(
        record_batch_metrics: RecordBatchMetrics,
        verbose: bool,
    ) -> Self {
        Self::from_record_batch_metrics_with_mode(
            record_batch_metrics,
            EstimatedRowsMode::for_sql(verbose),
        )
    }

    fn from_record_batch_metrics_with_mode(
        record_batch_metrics: RecordBatchMetrics,
        estimated_rows_mode: EstimatedRowsMode,
    ) -> Self {
        let mut layers: HashMap<usize, Vec<Self>> = HashMap::default();

        let memory_usage = record_batch_metrics.memory_usage;
        for plan_metrics in record_batch_metrics.plan_metrics.into_iter().rev() {
            let (level, mut metrics) =
                Self::from_plan_metrics_with_mode(plan_metrics, estimated_rows_mode);
            if let Some(next_layer) = layers.remove(&(level + 1)) {
                // The nodes an operator runs come first (it already collected them), then the
                // physical children the plan gives it in forward child order (`[left, right, ...]`).
                metrics.children.extend(next_layer.into_iter().rev());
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
            estimated_rows: None,
            metrics: metrics.into_iter().collect(),
            memory_usage: None,
            children: children
                .into_iter()
                .map(Self::from_native_metrics)
                .collect(),
        }
    }

    /// Convert a [`PlanMetrics`] to a [`JsonMetrics`] without children.
    ///
    /// Returns the level of the plan and the [`JsonMetrics`].
    #[cfg(test)]
    fn from_plan_metrics(plan_metrics: PlanMetrics) -> (usize, Self) {
        Self::from_plan_metrics_with_mode(plan_metrics, EstimatedRowsMode::KnownOnly)
    }

    fn from_plan_metrics_with_mode(
        plan_metrics: PlanMetrics,
        estimated_rows_mode: EstimatedRowsMode,
    ) -> (usize, Self) {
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

        let estimated_rows = match (estimated_rows_mode, plan_metrics.estimated_rows) {
            (EstimatedRowsMode::Omit, _) => None,
            (EstimatedRowsMode::KnownOnly, Some(est)) => Some(JsonEstimatedRows::from(est)),
            (EstimatedRowsMode::KnownOnly, None) => None,
            (EstimatedRowsMode::All, Some(est)) => Some(JsonEstimatedRows::from(est)),
            (EstimatedRowsMode::All, None) => Some(JsonEstimatedRows::absent()),
        };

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
                estimated_rows,
                metrics: other_metrics,
                memory_usage: None,
                children,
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
            estimated_rows: None,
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
                    estimated_rows: None,
                },
                PlanMetrics {
                    plan: "ChildExec".to_string(),
                    plan_name: "ChildExec".to_string(),
                    level: 1,
                    metrics: vec![("mem_used".to_string(), 18)],
                    native: None,
                    estimated_rows: None,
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

    #[test]
    fn test_analyze_json_preserves_binary_and_multiway_child_order_and_estimated_rows() {
        use datafusion::physical_expr::EquivalenceProperties;
        use datafusion::physical_plan::Partitioning;
        use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
        use datafusion::physical_plan::joins::{HashJoinExec, PartitionMode};
        use datafusion::physical_plan::limit::GlobalLimitExec;
        use datafusion::physical_plan::union::UnionExec;
        use datafusion_common::{JoinType, NullEquality, Statistics};
        use datafusion_physical_expr::expressions::Column;

        #[derive(Debug)]
        struct UnknownStatsLeaf {
            schema: SchemaRef,
            properties: Arc<PlanProperties>,
        }
        impl UnknownStatsLeaf {
            fn new(schema: SchemaRef) -> Self {
                let properties = Arc::new(PlanProperties::new(
                    EquivalenceProperties::new(schema.clone()),
                    Partitioning::UnknownPartitioning(1),
                    EmissionType::Incremental,
                    Boundedness::Bounded,
                ));
                Self { schema, properties }
            }
        }
        impl DisplayAs for UnknownStatsLeaf {
            fn fmt_as(
                &self,
                _t: DisplayFormatType,
                f: &mut std::fmt::Formatter,
            ) -> std::fmt::Result {
                write!(f, "UnknownStatsLeaf")
            }
        }
        impl ExecutionPlan for UnknownStatsLeaf {
            fn name(&self) -> &'static str {
                "UnknownStatsLeaf"
            }
            fn properties(&self) -> &Arc<PlanProperties> {
                &self.properties
            }
            fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
                vec![]
            }
            fn apply_expressions(
                &self,
                _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> DfResult<TreeNodeRecursion>,
            ) -> DfResult<TreeNodeRecursion> {
                Ok(TreeNodeRecursion::Continue)
            }
            fn with_new_children(
                self: Arc<Self>,
                _children: Vec<Arc<dyn ExecutionPlan>>,
            ) -> DfResult<Arc<dyn ExecutionPlan>> {
                Ok(self)
            }
            fn execute(
                &self,
                _partition: usize,
                _context: Arc<TaskContext>,
            ) -> DfResult<DfSendableRecordBatchStream> {
                unreachable!()
            }
            fn partition_statistics(&self, _partition: Option<usize>) -> DfResult<Arc<Statistics>> {
                Ok(Arc::new(Statistics::new_unknown(&self.schema)))
            }
        }

        let fact_schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int32, false),
            Field::new("fact_v", DataType::Int64, false),
        ]));
        let dim_schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int32, false),
            Field::new("dim_v", DataType::Int64, false),
        ]));
        let fact: Arc<dyn ExecutionPlan> = Arc::new(
            datafusion::physical_plan::projection::ProjectionExec::try_new(
                vec![
                    (Arc::new(Column::new("k", 0)) as _, "k".to_string()),
                    (
                        Arc::new(Column::new("fact_v", 1)) as _,
                        "fact_v".to_string(),
                    ),
                ],
                Arc::new(GlobalLimitExec::new(
                    Arc::new(UnknownStatsLeaf::new(fact_schema)),
                    0,
                    Some(3),
                )),
            )
            .unwrap(),
        );
        let dim: Arc<dyn ExecutionPlan> = Arc::new(
            datafusion::physical_plan::projection::ProjectionExec::try_new(
                vec![
                    (Arc::new(Column::new("k", 0)) as _, "k".to_string()),
                    (Arc::new(Column::new("dim_v", 1)) as _, "dim_v".to_string()),
                ],
                Arc::new(UnknownStatsLeaf::new(dim_schema)),
            )
            .unwrap(),
        );

        let join: Arc<dyn ExecutionPlan> = Arc::new(
            HashJoinExec::try_new(
                fact,
                dim,
                vec![(Arc::new(Column::new("k", 0)), Arc::new(Column::new("k", 0)))],
                None,
                &JoinType::Inner,
                None,
                PartitionMode::CollectLeft,
                NullEquality::NullEqualsNothing,
                false,
            )
            .unwrap(),
        );

        let estimated = Arc::from(collect_plan_estimated_rows(join.as_ref()));
        let mut collector = MetricCollector::with_estimated_rows(false, Some(estimated));
        accept(join.as_ref(), &mut collector).unwrap();
        let collected = collector.record_batch_metrics;

        // TEXT order: HashJoinExec -> fact (left/build) -> dim (right/probe)
        let text = collected.display_with_verbose(false).to_string();
        let fact_pos = text.find("fact_v").expect("fact in text");
        let dim_pos = text.find("dim_v").expect("dim in text");
        assert!(
            fact_pos < dim_pos,
            "TEXT must list left child before right child: {text}"
        );

        // JSON order: children[0] is fact, children[1] is dim
        let json_non_verbose = serde_json::to_value(
            JsonMetrics::from_record_batch_metrics_with_verbose(collected.clone(), false),
        )
        .unwrap();
        assert_eq!(json_non_verbose["name"], "HashJoinExec");
        assert!(
            json_non_verbose["children"][0]["param"]
                .as_str()
                .unwrap()
                .contains("fact_v"),
            "children[0] must be left/build input `fact`: {json_non_verbose}"
        );
        assert!(
            json_non_verbose["children"][1]["param"]
                .as_str()
                .unwrap()
                .contains("dim_v"),
            "children[1] must be right/probe input `dim`: {json_non_verbose}"
        );
        assert_eq!(
            json_non_verbose["children"][0]["estimated_rows"],
            json!({"rows": 3, "precision": "inexact"})
        );
        // HashJoinExec and right child without column stats have Absent row estimate -> omitted in non-verbose JSON
        assert!(json_non_verbose.get("estimated_rows").is_none());
        assert!(
            json_non_verbose["children"][1]
                .get("estimated_rows")
                .is_none()
        );

        // Verbose JSON outputs {"rows": null, "precision": "absent"} right after elapsed_compute
        let json_verbose_str =
            JsonMetrics::from_record_batch_metrics_with_verbose(collected, true).to_string();
        assert!(
            json_verbose_str.contains(
                r#""elapsed_compute":0,"estimated_rows":{"rows":null,"precision":"absent"}"#
            ),
            "verbose JSON must emit absent estimated_rows right after elapsed_compute: {json_verbose_str}"
        );

        // Multi-way UnionExec(c0, c1, c2) keeps [c0, c1, c2] order
        let u_schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Int32, false)]));
        let mk_branch = |alias: &str| -> Arc<dyn ExecutionPlan> {
            Arc::new(
                datafusion::physical_plan::projection::ProjectionExec::try_new(
                    vec![(Arc::new(Column::new("x", 0)) as _, alias.to_string())],
                    Arc::new(EmptyExec::new(u_schema.clone())),
                )
                .unwrap(),
            )
        };
        let union = UnionExec::try_new(vec![
            mk_branch("branch_0"),
            mk_branch("branch_1"),
            mk_branch("branch_2"),
        ])
        .unwrap();
        let mut union_collector = MetricCollector::new(false);
        accept(union.as_ref(), &mut union_collector).unwrap();
        let union_json = serde_json::to_value(JsonMetrics::from_record_batch_metrics(
            union_collector.record_batch_metrics,
        ))
        .unwrap();
        for idx in 0..3 {
            let param = union_json["children"][idx]["param"].as_str().unwrap();
            assert!(
                param.contains(&format!("branch_{idx}")),
                "expected branch_{idx} at children[{idx}], got {param}"
            );
        }
    }

    #[tokio::test]
    async fn test_empty_exec_verbose_json_and_terminal_stream_reuses_stage_0_snapshot() {
        use arrow::array::StringArray;

        let input = empty_plan("x");
        assert!(input.metrics().is_none());

        let analyze: Arc<dyn ExecutionPlan> =
            Arc::new(DistAnalyzeExec::new(input, true, AnalyzeFormat::JSON));
        let exec = analyze.downcast_ref::<DistAnalyzeExec>().unwrap();
        assert!(exec.stage_0_estimated_rows().is_none());
        let mut stream = analyze
            .execute(0, Arc::new(TaskContext::default()))
            .unwrap();
        let snapshot = exec.stage_0_estimated_rows().unwrap();
        assert_eq!(snapshot.as_ref(), &[Some(EstimatedRows::Exact(0))]);

        // Periodic sampling (`verbose = false`) must not recompute or attach estimated_rows.
        let periodic = analyze_plan_metrics_to_json_value(&analyze, false).unwrap();
        assert!(Arc::ptr_eq(
            &snapshot,
            &exec.stage_0_estimated_rows().unwrap()
        ));
        assert!(periodic[0]["plan"].get("estimated_rows").is_none());

        // Drain the output stream (produces Stage 0 JSON from the pre-execution snapshot).
        let mut batches = Vec::new();
        while let Some(batch) = stream.next().await {
            batches.push(batch.unwrap());
        }
        assert_eq!(batches.len(), 1);
        let plan_col = batches[0]
            .column_by_name(PLAN)
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let output_stage0: Value = serde_json::from_str(plan_col.value(0)).unwrap();
        assert_eq!(
            output_stage0["estimated_rows"],
            json!({"rows": 0, "precision": "exact"}),
            "EmptyExec without runtime metrics must report Exact(0) in verbose JSON"
        );

        // Terminal metrics (`verbose = true`) must reuse the exact same Stage 0 snapshot without recomputing.
        let terminal = analyze_plan_metrics_to_json_value(&analyze, true).unwrap();
        assert!(Arc::ptr_eq(
            &snapshot,
            &exec.stage_0_estimated_rows().unwrap()
        ));
        assert_eq!(
            terminal[0]["plan"]["estimated_rows"], output_stage0["estimated_rows"],
            "terminal metrics must match output Stage 0 estimated_rows"
        );
    }

    #[tokio::test]
    async fn test_periodic_and_terminal_stage1_remote_estimated_rows_and_sql_analyze() {
        use arrow::array::StringArray;
        use async_trait::async_trait;
        use common_meta::peer::Peer;
        use common_recordbatch::{OrderOption, RecordBatch, RecordBatchStream};
        use datafusion::prelude::SessionContext;
        use datatypes::schema::{ColumnSchema, Schema as GreptimeSchema};
        use session::ReadPreference;
        use session::context::QueryContext;
        use store_api::storage::RegionId;
        use table::table_name::TableName;

        use crate::region_query::{RegionQueryHandler, RegionQueryTarget};

        struct RemoteMetricsStream {
            schema: datatypes::schema::SchemaRef,
            metrics: RecordBatchMetrics,
        }

        impl RecordBatchStream for RemoteMetricsStream {
            fn schema(&self) -> datatypes::schema::SchemaRef {
                self.schema.clone()
            }

            fn output_ordering(&self) -> Option<&[OrderOption]> {
                None
            }

            fn metrics(&self) -> Option<RecordBatchMetrics> {
                Some(self.metrics.clone())
            }
        }

        impl futures::Stream for RemoteMetricsStream {
            type Item = common_recordbatch::error::Result<RecordBatch>;

            fn poll_next(
                self: std::pin::Pin<&mut Self>,
                _cx: &mut std::task::Context<'_>,
            ) -> std::task::Poll<Option<Self::Item>> {
                std::task::Poll::Ready(None)
            }
        }

        struct RemoteMetricsHandler {
            remote_metrics: RecordBatchMetrics,
            schema: datatypes::schema::SchemaRef,
        }

        #[async_trait]
        impl RegionQueryHandler for RemoteMetricsHandler {
            async fn select_target(
                &self,
                _read_preference: ReadPreference,
                _region_id: RegionId,
            ) -> crate::error::Result<RegionQueryTarget> {
                Ok(RegionQueryTarget::new(Peer::new(1, "127.0.0.1:4001")))
            }

            async fn do_get(
                &self,
                _target: &RegionQueryTarget,
                _request: common_query::request::QueryRequest,
            ) -> crate::error::Result<common_recordbatch::SendableRecordBatchStream> {
                Ok(Box::pin(RemoteMetricsStream {
                    schema: self.schema.clone(),
                    metrics: self.remote_metrics.clone(),
                }))
            }

            async fn handle_remote_dyn_filter_update(
                &self,
                _target: &RegionQueryTarget,
                _query_id: String,
                _update: api::v1::region::RemoteDynFilterUpdate,
            ) -> crate::error::Result<()> {
                Ok(())
            }

            async fn handle_remote_dyn_filter_unregister(
                &self,
                _target: &RegionQueryTarget,
                _query_id: String,
                _unregister: api::v1::region::RemoteDynFilterUnregister,
            ) -> crate::error::Result<()> {
                Ok(())
            }
        }

        let greptime_schema = Arc::new(GreptimeSchema::new(vec![ColumnSchema::new(
            "a",
            datatypes::prelude::ConcreteDataType::int32_datatype(),
            false,
        )]));
        let arrow_schema = greptime_schema.arrow_schema().clone();
        let remote_metrics = RecordBatchMetrics {
            elapsed_compute: 1_000,
            memory_usage: 256,
            plan_metrics: vec![
                PlanMetrics {
                    plan: "ProjectionExec: expr=[a@0 as a]".to_string(),
                    plan_name: "ProjectionExec".to_string(),
                    level: 0,
                    metrics: vec![
                        ("output_rows".to_string(), 7),
                        ("elapsed_compute".to_string(), 400),
                    ],
                    native: None,
                    estimated_rows: None,
                },
                PlanMetrics {
                    plan: "RegionScanExec".to_string(),
                    plan_name: "RegionScanExec".to_string(),
                    level: 1,
                    metrics: vec![
                        ("output_rows".to_string(), 7),
                        ("elapsed_compute".to_string(), 600),
                    ],
                    native: None,
                    estimated_rows: Some(EstimatedRows::Exact(7)),
                },
            ],
            ..Default::default()
        };

        let session_state = SessionContext::new().state();
        let logical_plan = datafusion::logical_expr::LogicalPlan::EmptyRelation(
            datafusion::logical_expr::EmptyRelation {
                produce_one_row: false,
                schema: Arc::new(
                    datafusion_common::DFSchema::try_from(arrow_schema.clone()).unwrap(),
                ),
            },
        );
        let handler = Arc::new(RemoteMetricsHandler {
            remote_metrics,
            schema: greptime_schema,
        });
        let merge_scan = Arc::new(
            MergeScanExec::new(
                &session_state,
                TableName::new("greptime", "public", "t"),
                vec![RegionId::new(1024, 0)],
                logical_plan,
                arrow_schema.as_ref(),
                handler,
                QueryContext::arc(),
                1,
                None,
                false,
            )
            .unwrap(),
        );

        // Execute non-verbose SQL `EXPLAIN ANALYZE FORMAT JSON` so MergeScan populates Stage 1
        // metrics and verify ordinary non-verbose SQL ANALYZE keeps known remote estimates.
        let non_verbose_analyze: Arc<dyn ExecutionPlan> = Arc::new(DistAnalyzeExec::new(
            merge_scan.clone(),
            false,
            AnalyzeFormat::JSON,
        ));
        let mut sql_stream = non_verbose_analyze
            .execute(0, Arc::new(TaskContext::default()))
            .unwrap();
        let mut batches = Vec::new();
        while let Some(batch) = sql_stream.next().await {
            batches.push(batch.unwrap());
        }
        assert_eq!(batches.len(), 1);
        let plan_col = batches[0]
            .column_by_name(PLAN)
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        // Row 0 = Stage 0, Row 1 = Stage 1, Row 2 = Total rows.
        let sql_stage1: Value = serde_json::from_str(plan_col.value(1)).unwrap();
        assert!(
            sql_stage1.get("estimated_rows").is_none(),
            "non-verbose SQL ANALYZE must omit absent Stage 1 estimates: {sql_stage1}"
        );
        assert_eq!(
            sql_stage1["children"][0]["estimated_rows"],
            json!({"rows": 7, "precision": "exact"}),
            "non-verbose SQL ANALYZE must keep known Stage 1 remote estimates: {sql_stage1}"
        );

        // Periodic HTTP snapshot (`verbose = false`): BOTH Stage 0 and Stage 1 omit estimates,
        // even when Stage 1 carries a known remote estimate.
        let periodic = analyze_plan_metrics_to_json_value(&non_verbose_analyze, false).unwrap();
        assert_eq!(periodic.as_array().map(Vec::len), Some(2));
        assert!(
            periodic[0]["plan"].get("estimated_rows").is_none(),
            "periodic HTTP Stage 0 must omit estimated_rows: {periodic}"
        );
        assert!(
            periodic[1]["plan"].get("estimated_rows").is_none(),
            "periodic HTTP Stage 1 root must omit estimated_rows: {periodic}"
        );
        assert!(
            periodic[1]["plan"]["children"][0]
                .get("estimated_rows")
                .is_none(),
            "periodic HTTP Stage 1 child must omit known remote estimated_rows: {periodic}"
        );

        // Terminal HTTP snapshot (`verbose = true`): BOTH Stage 0 and Stage 1 include estimates,
        // preserving the known remote estimate and rendering absent nodes explicitly.
        let terminal = analyze_plan_metrics_to_json_value(&non_verbose_analyze, true).unwrap();
        assert_eq!(terminal.as_array().map(Vec::len), Some(2));
        assert!(
            terminal[0]["plan"].get("estimated_rows").is_some(),
            "terminal HTTP Stage 0 must emit estimated_rows: {terminal}"
        );
        assert_eq!(
            terminal[1]["plan"]["estimated_rows"],
            json!({"rows": null, "precision": "absent"}),
            "terminal HTTP Stage 1 absent node must emit absent marker: {terminal}"
        );
        assert_eq!(
            terminal[1]["plan"]["children"][0]["estimated_rows"],
            json!({"rows": 7, "precision": "exact"}),
            "terminal HTTP Stage 1 must preserve known remote estimated_rows: {terminal}"
        );
    }
}
