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

//! One node that runs a compiled native tree over raw series.
//!
//! [`FusedSeries`] is the logical half: it holds the PromQL text the tree was compiled from, the
//! tree itself and the binding its input was compiled against. [`FusedSeriesExec`] is the physical
//! half: it owns one execution of that tree per partition, decodes its input frames into raw
//! series chunks, and converts evaluated chunks back into batches. An input that is one of our own
//! in-process operators hands its chunks over instead of frames
//! ([`crate::extension_plan::SeriesExecutionPlan`]), which is the same chunks with no round trip
//! through a batch. The decision is per input and taken by asking the input
//! ([`crate::extension_plan::series_execution_plan`]): one source can be read in process while
//! another is decoded from its frames, because each input is either one of ours or it is not. Every
//! content a native input publishes goes the same way, aggregate state included: a state row is
//! handed over as the row it is, not left on a frame path of its own.
//!
//! Both halves show their own compiled tree in `EXPLAIN`, rendered by [`NativeTree`]'s display.
//! The logical node shows its tree without metrics; the physical node includes each tree node's
//! recorded metrics when available. The text is what names the value columns, not a plan line:
//! neither half echoes the query.
//!
//! Scope of this layer: the input is a stream of native raw series frames
//! ([`raw_series_frame_schema`](datatypes::series::frame::raw_series_frame_schema)) — one row per
//! chunk, carrying the series' encoded key, its finality, its timestamps and its fields, plus the
//! complete labels when the frame is explicit — with each series' rows contiguous and its
//! timestamps ascending, which is what the caller's [`SeriesOrdering`] names. The output is one
//! batch per evaluated chunk, with the statement's grid timestamps in the declared time column.
//! Each source contributes exactly one partition per output partition; this node has no internal
//! gather. Physical planning must normalize global consumers to one partition, and matching locality
//! requires a verified matching-key router on both operands. Everything the tree cannot do is
//! rejected when the execution plan is built, not when the first
//! batch arrives: a tree the native runtime does not execute, a frame whose schema the tree's input
//! was not compiled against, or an output schema the conversion cannot classify.

use std::any::Any;
use std::cmp::Ordering;
use std::collections::VecDeque;
use std::fmt::{self, Formatter};
use std::hash::{Hash, Hasher};
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};

use common_error::ext::BoxedError;
use common_query::native_histogram::{
    NativeHistogram, Span, build_histogram_array, native_histogram_value_type,
};
use common_query::promql_annotations::PromqlAnnotationCollector;
use common_query::series_frame::{
    SendableEvaluatedSeriesStream, SendableStateSeriesStream, ensure_frame_matches_label_source,
    frame_schema_with, pack_aggregate_state, pack_evaluated_series, series_frame_ordering,
    unpack_aggregate_state, unpack_evaluated_series, unpack_raw_series,
};
use common_recordbatch::adapter::{NATIVE_TREE_METRIC, NativeTreeMetric, NativeTreeMetrics};
use datafusion::arrow::array::{ArrayRef, Float64Array, StringArray, TimestampMillisecondArray};
use datafusion::arrow::buffer::ScalarBuffer;
use datafusion::arrow::datatypes::{DataType, SchemaRef, TimeUnit};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{DFSchema, DFSchemaRef};
use datafusion::error::{DataFusionError, Result as DataFusionResult};
use datafusion::execution::context::TaskContext;
use datafusion::execution::memory_pool::{MemoryPool, MemoryReservation, UnboundedMemoryPool};
use datafusion::logical_expr::{Expr, LogicalPlan, UserDefinedLogicalNodeCore};
use datafusion::physical_expr::{EquivalenceProperties, PhysicalExpr};
use datafusion::physical_plan::coop::CooperativeExec;
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::metrics::{
    ExecutionPlanMetricsSet, MetricBuilder, MetricValue, MetricsSet,
};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, Distribution, ExecutionPlan, InputDistributionRequirements,
    Partitioning, PlanProperties, RecordBatchStream, SendableRecordBatchStream,
};
use datatypes::data_type::DataType as _;
use datatypes::schema::ColumnSchema;
use datatypes::series::SeriesOrdering;
use datatypes::series::frame::{
    FrameContent, FrameLabelMode, SeriesFrameDeclaration, aggregate_state_frame_schema,
};
use datatypes::series::histogram::{BucketSideView, HistogramView};
use datatypes::series::raw::RawSeriesChunk;
use datatypes::series::samples::{DenseSamplesRef, FieldSpec, SampleRef, Samples, SeriesSchema};
use datatypes::series::time::{EvalGrid, GridSpec};
use futures::stream::SelectAll;
use futures::{Stream, StreamExt};
use store_api::region_engine::RawLabelSource;
use table::table::scan::SeriesScanExec;

use crate::evaluated::EvaluatedChunk;
use crate::extension_plan::series_execution::{
    HandedSeriesChunk, SendableSeriesStream, SeriesCharge, SeriesChunk, SeriesExecutionPlan,
    checked_series_stream, series_execution_plan,
};
use crate::extension_plan::series_repartition::SeriesRepartitionExec;
use crate::extension_plan::{RawSeriesSourceExec, SeriesRouting};
use crate::grid_series::METADATA_LABELS;
use crate::histogram_eval::HISTOGRAM_ROUTING_EXCLUDED_LABELS;
use crate::native::execute::{InputId, NativeExecutionState, NativeExecutor, SourceFacts};
use crate::native::metrics::NodeMetricsSnapshot;
use crate::native::plan::{
    AggregateStage, AggregateStateSchema, BoundInput, BoundMap, Grouping, InstantValue, MapOp,
    NativeExpr, NativeNode, NativeTree, NativeType, reads_across_series,
};
use crate::native::state::{StateChunk, state_row_from_frame_row};
use crate::raw_time::RawTimeUnit;
use crate::source::materialize_raw_labels;
use crate::vector_match::{BinaryMatching, BinaryOp, DuplicateEvidence, MatchingLabels};

#[cfg(test)]
mod tests;

/// The label a metric name is stored under, which is not a tag column of the input.
const METRIC_NAME: &str = "__name__";

/// How many input steps one poll of [`FusedSeriesStream`] runs before it wakes itself.
///
/// A step polls the input once and hands what it settled to the executor. Settling is not
/// guaranteed: raw samples before the first evaluation point settle nothing, so an input of many
/// such chunks would otherwise be read to its end inside one poll, holding the task's thread for
/// an unbounded time and delaying both other tasks on it and the cancellation the consumer asked
/// for. The budget makes that a poll that yields instead, and the waker makes sure it is polled
/// again, so nothing is lost by stopping early.
const POLL_BUDGET: usize = 64;

/// The statement grid and output naming that travel with a compiled tree.
///
/// Source schemas belong to the tree's input nodes. This binding supplies the grid that addresses
/// evaluated chunks, the time column and the metric and full raw tag names a region scan child is
/// bound with. A child that already produces raw frames, a [`RawSeriesSource`] per table of a
/// cross-table tree, carries its own binding instead. The output tags are the output schema's. The
/// logical node checks that the root produces values on that grid; frames carry each series'
/// actual labels and timestamps.
///
/// [`RawSeriesSource`]: super::RawSeriesSource
#[derive(Clone, Debug)]
pub struct FusedSeriesBinding {
    /// The statement's grid, which is the grid every evaluated chunk is addressed on.
    pub grid: Arc<EvalGrid>,
    /// The metric name every input series is bound to, when the input reads one named metric.
    ///
    /// The requirement that a binding naming [`METRIC_NAME`] among [`tags`](Self::tags) also declares
    /// this name belongs to the bare-scan arm of `plan_fused_series`, not to this node: a child that
    /// is a region scan is asked for the series of this one metric, while a child that already
    /// produces raw frames - a discovered selector's `RawSeriesSource`, or the union of them - names
    /// each series in its own labels and is accepted with `None` here. A reader of the output still
    /// sees which range functions dropped the name, which needs no binding.
    pub metric_name: Option<Arc<str>>,
    /// The output column holding the grid timestamps.
    pub time_index: String,
    /// The full logical tag names used to bind region scan children, before output-label projection.
    ///
    /// [`METRIC_NAME`] is special: it is resolved to the series' metric name instead of a column,
    /// which is how a reader sees that a range function dropped it.
    pub tags: Vec<String>,
}

impl PartialEq for FusedSeriesBinding {
    fn eq(&self, other: &Self) -> bool {
        self.metric_name == other.metric_name
            && self.time_index == other.time_index
            && self.tags == other.tags
            && self.grid.spec() == other.grid.spec()
    }
}

impl Eq for FusedSeriesBinding {}

impl Hash for FusedSeriesBinding {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.metric_name.hash(state);
        self.time_index.hash(state);
        self.tags.hash(state);
        let spec = self.grid.spec();
        (spec.start_ms, spec.step_ms, spec.len).hash(state);
    }
}

impl PartialOrd for FusedSeriesBinding {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(
            (
                self.metric_name.as_deref(),
                &self.time_index,
                &self.tags,
                self.grid.spec().start_ms,
                self.grid.spec().step_ms,
                self.grid.spec().len,
            )
                .cmp(&(
                    other.metric_name.as_deref(),
                    &other.time_index,
                    &other.tags,
                    other.grid.spec().start_ms,
                    other.grid.spec().step_ms,
                    other.grid.spec().len,
                )),
        )
    }
}

/// What one bound child of this node produces.
///
/// Aggregate state is not a sample input: it carries mergeable accumulators rather than query
/// values, even though both state and evaluated samples are addressed on a grid.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum FusedInputKind {
    Raw,
    Evaluated,
    AggregateState,
}

impl FusedInputKind {
    fn from_native_type(native_type: &NativeType) -> DataFusionResult<Self> {
        match native_type {
            NativeType::Samples(schema) if schema.eval_grid.is_none() => Ok(Self::Raw),
            NativeType::Samples(_) => Ok(Self::Evaluated),
            NativeType::AggregateState(_) => Ok(Self::AggregateState),
            NativeType::Scalar(_) => Err(DataFusionError::Plan(
                "FusedSeries scalar cannot be a source".into(),
            )),
        }
    }
}

/// The output representation fixed when a fused plan is built.
#[derive(
    Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, serde::Serialize, serde::Deserialize,
)]
pub enum FusedOutputFormat {
    /// The existing tabular query result.
    PlainRows,
    /// A self-describing evaluated SeriesFrame.
    SeriesFrame,
}

fn evaluated_output(tree: &NativeTree) -> DataFusionResult<Arc<SeriesSchema>> {
    match &tree.root().output {
        NativeType::Samples(schema) if schema.eval_grid.is_some() => Ok(Arc::clone(schema)),
        NativeType::Samples(_) => Err(DataFusionError::Plan(
            "FusedSeries frame output requires evaluated samples with a grid".into(),
        )),
        NativeType::AggregateState(_) => Err(DataFusionError::Plan(
            "FusedSeries frame output does not support an aggregate-state root".into(),
        )),
        NativeType::Scalar(_) => Err(DataFusionError::Plan(
            "FusedSeries frame output does not support a scalar root".into(),
        )),
    }
}

/// The declaration is the shared schema; group, fields and grid live in the native binding and
/// are checked when a frame is decoded against an expected binding.
fn state_frame_output_schema(tree: &NativeTree) -> DataFusionResult<SchemaRef> {
    let NativeType::AggregateState(state) = &tree.root().output else {
        return Err(DataFusionError::Plan(
            "FusedSeries Partial root does not produce aggregate state".into(),
        ));
    };
    let schema = Arc::new(SeriesSchema {
        fields: state.accumulators.clone(),
        eval_grid: Some(Arc::clone(&state.grid)),
    });
    let state_schema = datatypes::series::aggregate_state::AggregateStateSchema::try_new(
        state.kind,
        state.components.to_vec(),
    )
    .map_err(|error| {
        DataFusionError::Plan(format!(
            "FusedSeries cannot declare state frame schema: {error}"
        ))
    })?;
    aggregate_state_frame_schema(&state_schema, &schema, FrameLabelMode::Explicit).map_err(
        |error| {
            DataFusionError::Plan(format!(
                "FusedSeries cannot declare state frame schema: {error}"
            ))
        },
    )
}

fn output_frame_schema(
    tree: &NativeTree,
    root_kind: FusedInputKind,
) -> DataFusionResult<SchemaRef> {
    match &tree.root().expr {
        NativeExpr::Aggregate { op, .. }
            if op.stage == crate::native::plan::AggregateStage::Partial =>
        {
            if root_kind != FusedInputKind::AggregateState {
                return Err(DataFusionError::Plan(
                    "FusedSeries Partial root must produce aggregate state".into(),
                ));
            }
            state_frame_output_schema(tree)
        }
        _ => series_frame_output_schema(evaluated_output(tree)?.as_ref()),
    }
}

fn series_frame_output_schema(schema: &SeriesSchema) -> DataFusionResult<SchemaRef> {
    frame_schema_with(
        schema,
        FrameLabelMode::Explicit,
        None,
        SeriesOrdering::Contiguous,
    )
    .map_err(|error| {
        DataFusionError::Plan(format!("FusedSeries cannot declare frame schema: {error}"))
    })
}

/// The logical plan of one node that runs a compiled native tree.
///
/// The node records the query the tree was compiled from, because that text names the value
/// columns it publishes, and it carries the binding the tree's input was compiled against so the
/// execution plan can be built from it. `EXPLAIN` shows the compiled tree.
#[derive(Debug)]
pub struct FusedSeries {
    /// The PromQL text this tree was compiled from, which names the value columns it publishes.
    promql: Arc<str>,
    /// The compiled tree to run.
    tree: NativeTree,
    /// What the tree's input was compiled against.
    binding: FusedSeriesBinding,
    /// Plans producing the inputs, in source-index order.
    children: Vec<LogicalPlan>,
    /// The columns this node produces.
    output_schema: DFSchemaRef,
    /// Fixed output representation, chosen when the node is built.
    format: FusedOutputFormat,
    /// The half of a canonical boundary this node is, if any.
    ///
    /// A [`NativeExpr::Merge`] collects every fragment of one canonical label set, which a node that
    /// runs per scan partition cannot promise in general - and it is why a tree holding one is
    /// normally gathered into a single execution. A canonical boundary keeps the query's width by
    /// letting a producer merge what each partition holds and routing the pieces of one label set
    /// across partitions; a consumer above it therefore reads whole label sets as ordinary frames.
    /// That a node is the producer cannot be read off its tree - the merge is at its root - so it is
    /// stated here by the caller that built the boundary.
    canonical_producer: bool,
}

fn canonical_evaluated_local_prefix(node: &NativeNode) -> bool {
    match &node.expr {
        NativeExpr::Input(input) => input
            .output
            .samples()
            .is_some_and(|schema| schema.eval_grid.is_some()),
        NativeExpr::Merge { input } => canonical_evaluated_local_prefix(input),
        NativeExpr::Map { input, .. } | NativeExpr::Timestamp { input } => {
            canonical_evaluated_local_prefix(input)
        }
        NativeExpr::ParameterizedMap {
            input, parameters, ..
        } => {
            canonical_evaluated_local_prefix(input)
                && parameters.iter().all(canonical_evaluated_local_prefix)
        }
        _ => false,
    }
}

/// FusedSeries envelope version. The format is not persisted, but a frontend and a datanode on
/// different builds exchange it during a rolling upgrade.
///
/// Version 2 appends the time unit of every input leaf after the version 1 payload; a version 1
/// payload reads every leaf in milliseconds.
const FUSED_SERIES_ENVELOPE_VERSION: u32 = 2;

#[derive(serde::Serialize, serde::Deserialize)]
struct FusedSeriesPayload {
    tree: NativeTree,
    grid: GridSpec,
    metric_name: Option<Arc<str>>,
    time_index: String,
    tags: Vec<String>,
    format: FusedOutputFormat,
    promql: Arc<str>,
    output_schema: datafusion::arrow::datatypes::Schema,
    /// Whether this node is the partition-local producer of a canonical merge; part of the node's
    /// identity, not of where it may be placed.
    #[serde(default)]
    canonical_producer: bool,
}

impl FusedSeries {
    /// Serializes the native tree and the binding required to reconstruct this plan node.
    /// The PromQL text identifies expression-named output fields; children remain ordinary
    /// Substrait inputs.
    ///
    /// This is only the node's own encoding. Whether a planner is allowed to place this node on
    /// another machine is a separate decision, made by the planner and the transport, not here.
    ///
    /// The envelope is [`FUSED_SERIES_ENVELOPE_VERSION`], the payload's length in bytes, then the
    /// postcard payload itself, followed by the input leaves' time units in
    /// [`NativeNode::inputs`] order.
    pub fn serialize(&self) -> DataFusionResult<Vec<u8>> {
        let payload = FusedSeriesPayload {
            tree: self.tree.clone(),
            grid: self.binding.grid.spec(),
            metric_name: self.binding.metric_name.clone(),
            time_index: self.binding.time_index.clone(),
            tags: self.binding.tags.clone(),
            format: self.format,
            promql: Arc::clone(&self.promql),
            output_schema: self.output_schema.as_arrow().clone(),
            canonical_producer: self.canonical_producer,
        };
        let time_units = self
            .tree
            .root()
            .inputs()
            .iter()
            .map(|input| input.time_unit)
            .collect::<Vec<_>>();
        let encoded = postcard::to_stdvec(&(payload, time_units)).map_err(|e| {
            DataFusionError::Plan(format!("cannot serialize FusedSeries payload: {e}"))
        })?;
        let len = u32::try_from(encoded.len())
            .map_err(|_| DataFusionError::Plan("FusedSeries payload too large".into()))?;
        let mut out = Vec::with_capacity(8 + encoded.len());
        out.extend(FUSED_SERIES_ENVELOPE_VERSION.to_le_bytes());
        out.extend(len.to_le_bytes());
        out.extend(encoded);
        Ok(out)
    }

    /// Rebuilds a serialized FusedSeries node, validating its carried output schema against the
    /// execution contract. Substrait attaches children separately.
    pub fn deserialize(bytes: &[u8]) -> DataFusionResult<Self> {
        if bytes.len() < 8 {
            return Err(DataFusionError::Plan(
                "truncated FusedSeries envelope".into(),
            ));
        }
        let version = u32::from_le_bytes(bytes[..4].try_into().unwrap());
        if version != 1 && version != FUSED_SERIES_ENVELOPE_VERSION {
            return Err(DataFusionError::Plan(format!(
                "unsupported FusedSeries envelope version {version}"
            )));
        }
        let len = u32::from_le_bytes(bytes[4..8].try_into().unwrap()) as usize;
        let end = 8usize
            .checked_add(len)
            .ok_or_else(|| DataFusionError::Plan("FusedSeries length overflow".into()))?;
        if end != bytes.len() {
            return Err(DataFusionError::Plan(if end > bytes.len() {
                "truncated FusedSeries payload".into()
            } else {
                "trailing bytes in FusedSeries payload".into()
            }));
        }
        let decode_error =
            |e| DataFusionError::Plan(format!("cannot deserialize FusedSeries payload: {e}"));
        let ((payload, time_units), remainder) = if version == 1 {
            let (payload, remainder) = postcard::take_from_bytes::<FusedSeriesPayload>(&bytes[8..])
                .map_err(decode_error)?;
            ((payload, None), remainder)
        } else {
            let ((payload, units), remainder) =
                postcard::take_from_bytes::<(FusedSeriesPayload, Vec<RawTimeUnit>)>(&bytes[8..])
                    .map_err(decode_error)?;
            ((payload, Some(units)), remainder)
        };
        if !remainder.is_empty() {
            return Err(DataFusionError::Plan(
                "trailing bytes in FusedSeries payload".into(),
            ));
        }
        let FusedSeriesPayload {
            tree,
            grid,
            metric_name,
            time_index,
            tags,
            format,
            promql,
            output_schema,
            canonical_producer: _,
        } = payload;
        let tree = match time_units {
            None => tree,
            Some(units) => {
                let leaves = tree.root().inputs().len();
                if units.len() != leaves {
                    return Err(DataFusionError::Plan(format!(
                        "FusedSeries payload carries {} input time units for {leaves} inputs",
                        units.len()
                    )));
                }
                NativeTree::try_new(tree.root().with_leaf_time_units(&mut units.into_iter()))?
            }
        };
        let grid = Arc::new(
            EvalGrid::try_deferred(grid)
                .map_err(|e| DataFusionError::Plan(format!("invalid FusedSeries grid: {e}")))?,
        );
        let children = vec![
            LogicalPlan::EmptyRelation(datafusion::logical_expr::EmptyRelation {
                produce_one_row: false,
                schema: Arc::new(datafusion::common::DFSchema::empty()),
            });
            collect_source_schemas(&tree)?.len()
        ];
        let binding = FusedSeriesBinding {
            grid,
            metric_name,
            time_index,
            tags,
        };
        if binding.tags.iter().any(|tag| tag == &binding.time_index) {
            return Err(DataFusionError::Plan(
                "tag column cannot be the time column".into(),
            ));
        }
        let output_schema = Arc::new(datafusion::common::DFSchema::try_from(output_schema)?);
        let canonical_producer = payload.canonical_producer;
        let mut node =
            Self::try_new_with_format(promql, tree, binding, children, output_schema, format)?;
        if canonical_producer {
            if !matches!(node.tree.root().expr, NativeExpr::Merge { .. }) {
                return Err(DataFusionError::Plan(
                    "a canonical merge producer requires a merge at the tree's root".into(),
                ));
            }
            node.canonical_producer = true;
        }
        // Placement is not part of the encoding: the envelope keeps the bytes it has always had, and
        // a node read back from one is placed by its shape, which keeps a producer above the regions.
        if format == FusedOutputFormat::PlainRows {
            let schema = Arc::new(node.output_schema.as_arrow().clone());
            validate_plain_output_schema(
                &schema,
                &node.tree,
                &node.output_tags()?,
                &node.binding.time_index,
                &node.promql,
            )?;
        }
        Ok(node)
    }

    /// The name this node is shown under.
    pub const fn name() -> &'static str {
        "FusedSeries"
    }

    /// Creates the node, checking that `tree` is legal against `binding`.
    pub fn try_new(
        promql: Arc<str>,
        tree: NativeTree,
        binding: FusedSeriesBinding,
        children: Vec<LogicalPlan>,
        output_schema: DFSchemaRef,
    ) -> DataFusionResult<Self> {
        Self::try_new_with_format(
            promql,
            tree,
            binding,
            children,
            output_schema,
            FusedOutputFormat::PlainRows,
        )
    }

    /// Creates the state-exporting half of a split aggregate.
    ///
    /// The node runs a `Partial` tree and answers aggregate-state frames, so its output layout is
    /// the one `tree` declares rather than a caller's: the alternative is a caller free to declare a
    /// state frame the tree does not produce, which `try_new_with_format` would then only catch for
    /// some of its columns.
    pub fn try_new_state_export(
        promql: Arc<str>,
        tree: NativeTree,
        binding: FusedSeriesBinding,
        children: Vec<LogicalPlan>,
    ) -> DataFusionResult<Self> {
        let schema = state_frame_output_schema(&tree)?;
        let output_schema = DFSchema::try_from(schema).map_err(|error| {
            DataFusionError::Plan(format!(
                "FusedSeries cannot declare its state schema: {error}"
            ))
        })?;
        Self::try_new_with_format(
            promql,
            tree,
            binding,
            children,
            Arc::new(output_schema),
            FusedOutputFormat::SeriesFrame,
        )
    }

    /// The two trees a native aggregate over `tree` is split into, if it can be split at all.
    ///
    /// The first runs where the series are read and answers the state each partition folded; the
    /// second runs where every partition's state has arrived and answers the statement's series.
    /// `time_index` is the column the tree's grid points are reported under.
    pub fn split_aggregate(
        tree: &NativeTree,
        time_index: &str,
    ) -> DataFusionResult<Option<(NativeTree, NativeTree)>> {
        let fields = crate::native::split::prefix_fields(tree)?;
        let split = match crate::native::split::split(tree.root(), &fields, time_index) {
            Ok(Some(split)) => split,
            Ok(None) => return Ok(None),
            // A shape the split cannot carry is not a failure: the caller keeps the plan it would
            // have built without this route.
            Err(DataFusionError::NotImplemented(_)) => return Ok(None),
            Err(error) => return Err(error),
        };
        Ok(split
            .into_trees()?
            .map(|trees| (trees.partial, trees.final_tree)))
    }

    /// The evaluated series-frame schema declared by a native tree's root.
    pub fn series_frame_schema(tree: &NativeTree) -> DataFusionResult<SchemaRef> {
        series_frame_output_schema(evaluated_output(tree)?.as_ref())
    }

    /// Creates a node with an explicitly selected output format.
    pub fn try_new_with_format(
        promql: Arc<str>,
        tree: NativeTree,
        binding: FusedSeriesBinding,
        children: Vec<LogicalPlan>,
        output_schema: DFSchemaRef,
        format: FusedOutputFormat,
    ) -> DataFusionResult<Self> {
        // The binding is checked against each child, since a discovered selector binds one
        // source per metric. A `SeriesFrame` node over several evaluated inputs stays legal
        // here.
        validate_binding(&tree, &binding, &children)?;
        // State is a frame, not a row table: a `Partial` root has no row layout to publish, so
        // the mismatch is refused where the format is chosen rather than where the exec is
        // built.
        if matches!(
            &tree.root().expr,
            NativeExpr::Aggregate { op, .. } if op.stage == AggregateStage::Partial
        ) && format != FusedOutputFormat::SeriesFrame
        {
            return Err(DataFusionError::Plan(
                "FusedSeries Partial stage requires SeriesFrame output".into(),
            ));
        }
        if format == FusedOutputFormat::SeriesFrame {
            let expected = output_frame_schema(
                &tree,
                FusedInputKind::from_native_type(&tree.root().output)?,
            )?;
            if output_schema.as_arrow() != expected.as_ref() {
                return Err(DataFusionError::Plan(format!(
                    "FusedSeries SeriesFrame schema does not match: declared {output_schema:?}, expected {expected:?}"
                )));
            }
        }
        Ok(Self {
            promql,
            tree,
            binding,
            children,
            output_schema,
            format,
            canonical_producer: false,
        })
    }

    /// Creates a producer whose terminal canonical merge is answered per input partition.
    ///
    /// The tree's root has to be a [`NativeExpr::Merge`], because that is the node this flag changes
    /// the meaning of: instead of collecting every piece of a label set in one execution, the node
    /// collects the pieces its own partition holds and exports one series per label set as a series
    /// frame. What that leaves undone - the pieces of one label set that landed in other partitions -
    /// is the canonical router's work above this node, and the caller that builds it is the one that
    /// knows the pieces are split that way.
    ///
    /// `output_schema` is the frame the evaluated root declares; it is derived here rather than
    /// taken from the caller so the two cannot disagree.
    pub fn try_new_canonical_producer(
        promql: Arc<str>,
        tree: NativeTree,
        binding: FusedSeriesBinding,
        children: Vec<LogicalPlan>,
    ) -> DataFusionResult<Self> {
        let NativeExpr::Merge { input: _ } = &tree.root().expr else {
            return Err(DataFusionError::Plan(
                "a canonical merge producer requires a merge at the tree's root".into(),
            ));
        };
        validate_binding(&tree, &binding, &children)?;
        let frame = Self::series_frame_schema(&tree)?;
        let output_schema = Arc::new(datafusion::common::DFSchema::try_from(
            frame.as_ref().clone(),
        )?);
        Ok(Self {
            promql,
            tree,
            binding,
            children,
            output_schema,
            format: FusedOutputFormat::SeriesFrame,
            canonical_producer: true,
        })
    }

    /// Whether a canonical producer's input prefix is safe to run at its local execution width.
    pub fn canonical_producer_prefix_is_local(&self) -> bool {
        matches!(&self.tree.root().expr, NativeExpr::Merge { input }
            if matches!(input_locality(input), InputLocality::PartitionLocal)
                || canonical_evaluated_local_prefix(input))
    }

    /// Whether this node is the partition-local producer of a canonical boundary.
    pub fn is_canonical_producer(&self) -> bool {
        self.canonical_producer
    }

    /// The PromQL text this node was compiled from, which names the value columns it publishes.
    pub fn promql(&self) -> &str {
        &self.promql
    }

    /// The selected output representation.
    pub fn format(&self) -> FusedOutputFormat {
        self.format
    }

    /// Whether this node's tree reads its input as aggregate state rather than as series.
    ///
    /// A state root is the `Final` half of a split aggregate, which reads what the `Partial` half
    /// exported. The kind is the tree's own: its inputs' bindings decide what each child must
    /// produce, so a caller that needs to recognize the second half of a split does not have to
    /// read the first one's labels.
    pub fn reads_aggregate_state(&self) -> bool {
        self.tree
            .root()
            .inputs()
            .iter()
            .any(|input| matches!(input.output, NativeType::AggregateState(_)))
    }

    /// The compiled tree this node runs.
    pub fn tree(&self) -> &NativeTree {
        &self.tree
    }

    /// Child plans in source-index order.
    pub fn children(&self) -> &[LogicalPlan] {
        &self.children
    }

    /// What the tree's input was compiled against.
    pub fn binding(&self) -> &FusedSeriesBinding {
        &self.binding
    }

    /// The physical node that runs raw frame sources as this node's inputs.
    ///
    /// Each tuple binds a frame producer to its label source and ordering. Building the node
    /// rejects incompatible frames or an output
    /// schema the conversion cannot classify.
    pub fn to_execution_plan(
        &self,
        inputs: Vec<(Arc<dyn ExecutionPlan>, RawLabelSource, SeriesOrdering)>,
    ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
        self.to_execution_plan_with_parallelism_option(inputs, None)
    }

    /// Builds the physical plan using an explicit target width for matching-local work.
    pub fn to_execution_plan_with_parallelism(
        &self,
        inputs: Vec<(Arc<dyn ExecutionPlan>, RawLabelSource, SeriesOrdering)>,
        target_partitions: usize,
    ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
        self.to_execution_plan_with_parallelism_option(inputs, Some(target_partitions))
    }

    fn to_execution_plan_with_parallelism_option(
        &self,
        inputs: Vec<(Arc<dyn ExecutionPlan>, RawLabelSource, SeriesOrdering)>,
        target_partitions: Option<usize>,
    ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
        let output_schema: SchemaRef = self.output_schema.inner().clone();
        if inputs.len() != self.children.len() {
            return Err(DataFusionError::Plan(format!(
                "FusedSeries physical input count {} does not match its {} logical children",
                inputs.len(),
                self.children.len()
            )));
        }
        let tags = if matches!(self.tree.root().output, NativeType::AggregateState(_)) {
            self.binding.tags.clone()
        } else {
            self.output_tags()?
        };
        let evaluated = inputs.iter().any(|(input, _, _)| {
            SeriesFrameDeclaration::parse(input.schema().as_ref())
                .is_ok_and(|declaration| declaration.content() == FrameContent::Evaluated)
        });
        let locality = self.execution_locality();
        let state_group = state_routing(self.tree.root());
        let normalize = matches!(locality, InputLocality::SinglePartition);

        let matching_policy = match &locality {
            InputLocality::MatchingLocal(policy) => Some(policy.clone()),
            _ => None,
        };
        let matching_partitions = matching_policy.as_ref().map(|_| {
            target_partitions.map_or_else(
                || {
                    if let Some(source) = same_source(self.tree.root()) {
                        inputs
                            .get(source)
                            .map(|(input, _, _)| input.properties().partitioning.partition_count())
                            .unwrap_or(1)
                    } else {
                        inputs
                            .iter()
                            .map(|(input, _, _)| input.properties().partitioning.partition_count())
                            .max()
                            .unwrap_or(1)
                    }
                },
                |target| target.max(1),
            )
        });
        let window_sources = if evaluated
            && !normalize
            && inputs
                .iter()
                .any(|(input, _, _)| input.properties().partitioning.partition_count() > 1)
        {
            partitioned_window_sources(self.tree.root())?
        } else {
            Vec::new()
        };
        // Validate every declared frame and ordering before inserting any exchanges.
        let inputs = inputs
            .into_iter()
            .enumerate()
            .map(|(index, (input, label_source, ordering))| {
                let declaration = SeriesFrameDeclaration::parse(input.schema().as_ref())
                    .map_err(|error| DataFusionError::Plan(error.to_string()))?;
                let actual_ordering = series_frame_ordering(input.schema().as_ref())?;
                if actual_ordering != ordering {
                    return Err(DataFusionError::Plan(
                        "FusedSeries source supplied ordering does not match its frame declaration"
                            .into(),
                    ));
                }
                if declaration.content() == FrameContent::AggregateState {
                    // Final folds every row of each original group on one owner. A histogram suffix
                    // additionally requires related groups on that same owner; the policy is
                    // derived from the Final grouping and the suffix, not matching-key classes.
                    let (group, policy) = state_group.as_ref().ok_or_else(|| {
                        DataFusionError::Plan(
                            "FusedSeries reads aggregate state but holds no Final aggregate".into(),
                        )
                    })?;
                    let count = input.properties().partitioning.partition_count();
                    // One routing key needs only one owner. Multiple keys split work the way the
                    // session asks; an unspecified width preserves the producers' width.
                    let required = match group {
                        StateGroup::Single => 1,
                        StateGroup::Grouped => target_partitions.unwrap_or(count).max(1),
                    };
                    let input = if let Some(router) = input.downcast_ref::<SeriesRepartitionExec>()
                    {
                        if router.outputs() == required
                            && (required == 1 || router.routing_policy() == policy)
                        {
                            return Ok((input, label_source, ordering));
                        }
                        // Rebuild over the producer, not the old router's row slices, which retain
                        // their parent payload and would otherwise be charged once per row again.
                        Arc::clone(router.children()[0])
                    } else if count == required && required == 1 {
                        return Ok((input, label_source, ordering));
                    } else {
                        input
                    };
                    let routed = Arc::new(SeriesRepartitionExec::try_new_with_routing(
                        input,
                        required,
                        policy.clone(),
                    )?) as Arc<dyn ExecutionPlan>;
                    let ordering = series_frame_ordering(routed.schema().as_ref())?;
                    return Ok((routed, RawLabelSource::Explicit, ordering));
                }
                if declaration.content() != FrameContent::Evaluated {
                    let count = input.properties().partitioning.partition_count();
                    if count == 0 {
                        return Err(DataFusionError::Plan(format!(
                            "FusedSeries input {index} has no partitions"
                        )));
                    }
                    // Region streams may each close the same storage key. Reconcile those
                    // fragments even when the merged stream has only one output partition.
                    let (input, label_source, ordering) = if ordering == SeriesOrdering::Interleaved
                    {
                        let width = if normalize { 1 } else { count };
                        let input = Arc::new(SeriesRepartitionExec::try_new_with_routing(
                            input,
                            width,
                            SeriesRouting::RawPrimaryKey,
                        )?) as Arc<dyn ExecutionPlan>;
                        (input, RawLabelSource::Explicit, SeriesOrdering::Contiguous)
                    } else {
                        (input, label_source, ordering)
                    };
                    let count = input.properties().partitioning.partition_count();
                    // A per-series tree reads each raw series on its own, so its width is a choice:
                    // route the raw frames by their stored key up to the width this execution was
                    // asked for, and each series still lands on exactly one owner.
                    if !normalize
                        && count < target_partitions.unwrap_or(count).max(1)
                        && matching_policy.is_none()
                    {
                        let width = target_partitions.unwrap_or(count).max(1);
                        let input = Arc::new(SeriesRepartitionExec::try_new_with_routing(
                            input,
                            width,
                            SeriesRouting::RawPrimaryKey,
                        )?) as Arc<dyn ExecutionPlan>;
                        let ordering = series_frame_ordering(input.schema().as_ref())?;
                        return Ok((input, RawLabelSource::Explicit, ordering));
                    }
                    if normalize && count != 1 {
                        let input = Arc::new(SeriesRepartitionExec::try_new(input, 1)?)
                            as Arc<dyn ExecutionPlan>;
                        let ordering = series_frame_ordering(input.schema().as_ref())?;
                        return Ok((input, RawLabelSource::Explicit, ordering));
                    }
                    if let (Some(policy), Some(required)) =
                        (matching_policy.as_ref(), matching_partitions)
                    {
                        if required == 1 && count != 1 {
                            let input = Arc::new(SeriesRepartitionExec::try_new(input, 1)?)
                                as Arc<dyn ExecutionPlan>;
                            let ordering = series_frame_ordering(input.schema().as_ref())?;
                            return Ok((input, RawLabelSource::Explicit, ordering));
                        }
                        let has_router =
                            input
                                .downcast_ref::<SeriesRepartitionExec>()
                                .is_some_and(|router| {
                                    router.outputs() == required
                                        && router.routing_policy()
                                            == &SeriesRouting::Matching(policy.clone())
                                });
                        if required > 1 && !has_router {
                            let input = Arc::new(SeriesRepartitionExec::try_new_with_routing(
                                input,
                                required,
                                SeriesRouting::Matching(policy.clone()),
                            )?) as Arc<dyn ExecutionPlan>;
                            let ordering = series_frame_ordering(input.schema().as_ref())?;
                            return Ok((input, RawLabelSource::Explicit, ordering));
                        }
                    }
                    return Ok((input, label_source, ordering));
                }
                let count = input.properties().partitioning.partition_count();
                if count == 0 {
                    return Err(DataFusionError::Plan(format!(
                        "FusedSeries input {index} has no partitions"
                    )));
                }
                let required = if normalize {
                    1
                } else {
                    matching_partitions.unwrap_or(count)
                };
                let needs_owner = window_sources.contains(&index);
                let contiguous = actual_ordering == SeriesOrdering::Contiguous;
                let has_router =
                    input
                        .downcast_ref::<SeriesRepartitionExec>()
                        .is_some_and(|router| {
                            router.outputs() == required
                                && matching_policy.as_ref().is_some_and(|policy| {
                                    router.routing_policy()
                                        == &SeriesRouting::Matching(policy.clone())
                                })
                        });
                if normalize && count != required {
                    let input = Arc::new(SeriesRepartitionExec::try_new(input, required)?)
                        as Arc<dyn ExecutionPlan>;
                    Ok((input, label_source, SeriesOrdering::Contiguous))
                } else if normalize {
                    // Already the one partition a global tree needs; wrapping it would add a node
                    // that changes nothing.
                    Ok((input, label_source, ordering))
                } else if let Some(policy) = matching_policy.as_ref()
                    && required > 1
                    && (count != required || !has_router)
                {
                    // Either there is no router yet or the one there routes by another key. The
                    // second case re-routes what the first produced: a router's output is plain
                    // partitions, so another one above it is a legitimate shuffle rather than a
                    // no-op, and refusing the query would be worse than paying for the move.
                    let input = Arc::new(SeriesRepartitionExec::try_new_with_routing(
                        input,
                        required,
                        SeriesRouting::Matching(policy.clone()),
                    )?) as Arc<dyn ExecutionPlan>;
                    Ok((input, label_source, SeriesOrdering::Contiguous))
                } else if needs_owner
                    && !(count == 1 && contiguous)
                    && input.downcast_ref::<SeriesRepartitionExec>().is_none()
                {
                    let input = Arc::new(SeriesRepartitionExec::try_new(input, required)?)
                        as Arc<dyn ExecutionPlan>;
                    Ok((input, label_source, SeriesOrdering::Contiguous))
                } else {
                    Ok((input, label_source, ordering))
                }
            })
            .collect::<DataFusionResult<Vec<_>>>()?;
        let exec: Arc<dyn ExecutionPlan> = Arc::new(FusedSeriesExec::build(
            Arc::clone(&self.promql),
            inputs,
            Arc::new(self.tree.clone()),
            output_schema,
            self.binding.time_index.clone(),
            tags,
            self.binding.metric_name.clone(),
            self.format,
            target_partitions,
            self.canonical_producer,
        )?);
        self.with_canonical_router(exec)
    }

    /// Routes a canonical producer's frames by label set: the canonical collection step above it.
    ///
    /// The producer cannot do this itself.
    ///
    /// The producer answers one series per label set *per partition*: it merged what it found there.
    /// The pieces of one set that landed in other partitions are still apart, and every consumer
    /// above this boundary reads whole label sets, so they are collected here - by canonical label
    /// set, not by matching key, and by the conservative completion contract, because a producer can
    /// only promise one series per set per partition and not that each set lives in one partition.
    ///
    /// This router is the boundary's middle stage and nothing else: a query whose tree holds no
    /// canonical merge never reaches this code, and a merge that is not a boundary stays where it is.
    fn with_canonical_router(
        &self,
        exec: Arc<dyn ExecutionPlan>,
    ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
        if !self.canonical_producer {
            return Ok(exec);
        }
        // The producer's own partitions are where the pieces are, so the router runs at exactly that
        // width: it neither invents more owners than there is work for nor collects every piece into
        // one. The session's `target_partitions` is not consulted, because it describes the session
        // that plans this node and not the work below it: this boundary is planned where its producer
        // runs - in the region for a regional producer - and the producer's width is already the
        // scan's, which the frontend assigned. Asking the region's own default instead would gather
        // every piece into a single owner, which is the shape this boundary exists to avoid.
        let outputs = exec.properties().partitioning.partition_count().max(1);
        Ok(Arc::new(SeriesRepartitionExec::try_new_with_routing(
            exec,
            outputs,
            SeriesRouting::CanonicalLabels,
        )?))
    }

    /// The locality this node's physical execution runs at.
    ///
    /// Normally that is the tree's own classification: a tree that reads across series answers one
    /// partition and gathers what it reads. A partition-local canonical merge is the one deliberate
    /// exception, and it is a fact about *this* node's contract rather than about the tree, so it is
    /// read here and not inferred from the root: the caller that built the node knows its inputs are
    /// whole per partition, and the merge it ends with collects only that partition's fragments.
    /// Treating every merge as partition-local would instead let a merge that needs every piece run
    /// where it cannot see them.
    fn execution_locality(&self) -> InputLocality {
        if self.canonical_producer {
            InputLocality::PartitionLocal
        } else {
            input_locality(self.tree.root())
        }
    }

    /// The label columns of the output, independent of the raw-input binding.
    ///
    /// A scalar root has no labels; its one other column is the value. The planner decides them
    /// from the whole tree - a match narrows them, `or` joins both sides' and a wrapper around
    /// either keeps them - and the output schema is where it records that.
    fn output_tags(&self) -> DataFusionResult<Vec<String>> {
        if matches!(self.tree.root().output, NativeType::Scalar(_)) {
            return Ok(Vec::new());
        }
        if self.format == FusedOutputFormat::PlainRows {
            // Roles are types here too: a value is a float or a native histogram, so every other
            // non-time column of a row table is one of this output's labels, whatever its name.
            return Ok(self
                .output_schema
                .fields()
                .iter()
                .filter(|field| {
                    field.name() != &self.binding.time_index && field.data_type() == &DataType::Utf8
                })
                .map(|field| field.name().clone())
                .collect());
        }
        let field_names = self
            .tree
            .root()
            .output
            .samples()
            .map(|schema| {
                schema
                    .fields
                    .iter()
                    .map(|field| field.name.as_ref())
                    .collect::<std::collections::HashSet<_>>()
            })
            .unwrap_or_default();
        Ok(self
            .output_schema
            .fields()
            .iter()
            .filter(|field| {
                field.name() != &self.binding.time_index
                    && !field_names.contains(field.name().as_str())
                    && !matches!(self.tree.root().output, NativeType::Scalar(_))
            })
            .map(|field| field.name().clone())
            .collect())
    }
}

impl UserDefinedLogicalNodeCore for FusedSeries {
    fn name(&self) -> &str {
        Self::name()
    }

    fn inputs(&self) -> Vec<&LogicalPlan> {
        self.children.iter().collect()
    }

    fn schema(&self) -> &DFSchemaRef {
        &self.output_schema
    }

    fn expressions(&self) -> Vec<Expr> {
        // The tree's operands are bound inside it; there is no expression for an optimizer to
        // rewrite separately from the tree that owns it.
        Vec::new()
    }

    fn fmt_for_explain(&self, f: &mut Formatter) -> fmt::Result {
        write!(f, "FusedSeries")?;
        let mut has_params = false;
        match self.format {
            FusedOutputFormat::SeriesFrame if self.canonical_producer => {
                write!(f, ": (output: series_frame, per-partition canonical merge)")?;
                has_params = true;
            }
            FusedOutputFormat::SeriesFrame => {
                write!(f, ": (output: series_frame)")?;
                has_params = true;
            }
            FusedOutputFormat::PlainRows => {}
        }
        if let Some((_, SeriesRouting::CanonicalLabelsExcept(excluded))) =
            state_routing(self.tree.root())
        {
            let separator = if has_params { " " } else { ": " };
            write!(
                f,
                "{separator}(state routing: canonical labels except {excluded:?})"
            )?;
        }
        write!(f, "\nnative_tree=[\n{}\n]", self.tree)
    }

    fn with_exprs_and_inputs(
        &self,
        _exprs: Vec<Expr>,
        inputs: Vec<LogicalPlan>,
    ) -> DataFusionResult<Self> {
        validate_binding(&self.tree, &self.binding, &inputs)?;
        Ok(Self {
            promql: Arc::clone(&self.promql),
            tree: self.tree.clone(),
            binding: self.binding.clone(),
            children: inputs,
            output_schema: Arc::clone(&self.output_schema),
            format: self.format,
            canonical_producer: self.canonical_producer,
        })
    }
}

impl PartialEq for FusedSeries {
    fn eq(&self, other: &Self) -> bool {
        self.tree == other.tree
            && self.binding == other.binding
            && self.children == other.children
            && self.output_schema == other.output_schema
            && self.format == other.format
            && self.canonical_producer == other.canonical_producer
    }
}

impl Eq for FusedSeries {}

impl Hash for FusedSeries {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.binding.hash(state);
        self.children.hash(state);
        self.output_schema.hash(state);
        self.tree.hash(state);
        self.format.hash(state);
        self.canonical_producer.hash(state);
    }
}

impl PartialOrd for FusedSeries {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        match self.binding.partial_cmp(&other.binding) {
            Some(Ordering::Equal) => {}
            ord => return ord,
        }
        match self.children.partial_cmp(&other.children) {
            Some(Ordering::Equal) => {}
            ord => return ord,
        }
        if self.tree != other.tree {
            return None;
        }
        match self.format.cmp(&other.format) {
            Ordering::Equal => {}
            ord => return Some(ord),
        }
        match self.canonical_producer.cmp(&other.canonical_producer) {
            Ordering::Equal => {}
            ord => return Some(ord),
        }
        if self.output_schema == other.output_schema {
            Some(Ordering::Equal)
        } else {
            None
        }
    }
}

/// The schemas read by distinct raw sources, in dense source-index order.
fn collect_source_schemas(tree: &NativeTree) -> DataFusionResult<Vec<Arc<SeriesSchema>>> {
    collect_source_schemas_from_inputs(tree.root().inputs())
}

fn collect_source_schemas_from_inputs(
    inputs: Vec<&crate::native::plan::BoundInput>,
) -> DataFusionResult<Vec<Arc<SeriesSchema>>> {
    let mut schemas: Vec<(usize, Arc<SeriesSchema>, FusedInputKind)> = Vec::new();
    for input in inputs {
        let kind = FusedInputKind::from_native_type(&input.output)?;
        let found = match &input.output {
            NativeType::Samples(schema) => Arc::clone(schema),
            NativeType::AggregateState(state) => Arc::new(SeriesSchema {
                fields: state.accumulators.clone(),
                eval_grid: Some(Arc::clone(&state.grid)),
            }),
            NativeType::Scalar(_) => {
                return Err(DataFusionError::Plan(
                    "FusedSeries scalar cannot be a source".into(),
                ));
            }
        };
        if let Some((_, expected, expected_kind)) = schemas
            .iter()
            .find(|(index, _, _)| *index == input.source_index)
        {
            if *expected_kind != kind {
                return Err(DataFusionError::Plan(
                    "FusedSeries repeated source disagrees on input kind".into(),
                ));
            }
            let same_grid = match (&expected.eval_grid, &found.eval_grid) {
                (None, None) => true,
                (Some(left), Some(right)) => left.spec() == right.spec(),
                _ => false,
            };
            if !same_fields(expected, &found) || !same_grid {
                return Err(DataFusionError::Plan(
                    "FusedSeries repeated source has different fields or evaluation grid".into(),
                ));
            }
        } else {
            schemas.push((input.source_index, found, kind));
        }
    }
    schemas.sort_unstable_by_key(|(index, _, _)| *index);
    if schemas
        .iter()
        .enumerate()
        .any(|(expected, (actual, _, _))| expected != *actual)
    {
        return Err(DataFusionError::Plan(
            "FusedSeries source indexes are not dense".into(),
        ));
    }
    Ok(schemas.into_iter().map(|(_, schema, _)| schema).collect())
}

#[derive(Clone, Debug)]
pub enum InputLocality {
    /// Each series is answered on its own, so the tree runs on whatever partitions its input has.
    PartitionLocal,
    /// The tree pairs series of whole vectors by one match key, so those classes must meet.
    MatchingLocal(MatchingLabels),
    /// The tree reads across series, so it needs every input on one partition.
    SinglePartition,
}

/// The one source every leaf of `node` reads, when the tree keeps the matching key of that source.
fn same_source(node: &NativeNode) -> Option<usize> {
    match &node.expr {
        NativeExpr::Input(input)
            if node.output.grid().is_some()
                || node
                    .output
                    .samples()
                    .is_some_and(|schema| schema.eval_grid.is_none()) =>
        {
            Some(input.source_index)
        }
        NativeExpr::Instant { input, .. }
        | NativeExpr::Window { input, .. }
        | NativeExpr::Timestamp { input } => same_source(input),
        NativeExpr::Map { input, op }
            if !op
                .ops
                .iter()
                .any(|op| matches!(op, crate::native::plan::MapOp::Label(_))) =>
        {
            same_source(input)
        }
        NativeExpr::ParameterizedMap {
            input, parameters, ..
        } if parameters.iter().all(|parameter| {
            matches!(
                parameter.expr,
                NativeExpr::Scalar(_) | NativeExpr::EvalTime { .. }
            )
        }) =>
        {
            same_source(input)
        }
        NativeExpr::Binary {
            left,
            right,
            matching,
        } if matches!(left.output, NativeType::Scalar(_)) && left.is_data_free() => {
            let _ = matching;
            same_source(right)
        }
        NativeExpr::Binary {
            left,
            right,
            matching,
        } if matches!(right.output, NativeType::Scalar(_)) && right.is_data_free() => {
            let _ = matching;
            same_source(left)
        }
        NativeExpr::Binary {
            left,
            right,
            matching,
        } if matching.labels == MatchingLabels::Ignoring(Vec::new())
            && matching.cardinality == crate::vector_match::Cardinality::OneToOne =>
        {
            let source = same_source(left)?;
            (same_source(right) == Some(source)).then_some(source)
        }
        NativeExpr::Aggregate { .. }
        | NativeExpr::Vector { .. }
        | NativeExpr::VectorOf { .. }
        | NativeExpr::Set { .. }
        | NativeExpr::Info { .. }
        | NativeExpr::Merge { .. }
        | NativeExpr::Binary { .. }
        | NativeExpr::Input(_)
        | NativeExpr::Scalar(_)
        | NativeExpr::EvalTime { .. }
        | NativeExpr::Map { .. }
        | NativeExpr::ParameterizedMap { .. }
        // `scalar()`, `topk`, a histogram function and a fold with a per-point argument read the
        // whole vector at a point, so they answer one value (or a whole ranking, or one series per
        // group) rather than one output series per input series.
        | NativeExpr::ScalarOf { .. }
        | NativeExpr::ParameterizedTopK { .. }
        | NativeExpr::ParameterizedHistogram { .. }
        | NativeExpr::ParameterizedAggregate { .. } => None,
    }
}

/// Whether every operation in `node` preserves the labels used by `matching`.
///
/// This is deliberately separate from `same_source`: a subtree can read one source while
/// changing the labels used to route its eventual vector match.
fn preserves_matching_key(node: &NativeNode, matching: &MatchingLabels) -> bool {
    const COMPUTED_LABELS: [&str; 3] = [METRIC_NAME, "__type__", "__unit__"];
    let key_contains = |label: &str| match matching {
        MatchingLabels::On(labels) => labels.iter().any(|candidate| candidate.as_ref() == label),
        MatchingLabels::Ignoring(labels) => {
            label != METRIC_NAME && !labels.iter().any(|candidate| candidate.as_ref() == label)
        }
    };
    let labels_removed = |labels: &[&str]| labels.iter().any(|label| key_contains(label));

    match &node.expr {
        NativeExpr::Input(_) => true,
        NativeExpr::Instant { input, op } => {
            (op.value != InstantValue::Timestamp || !labels_removed(&COMPUTED_LABELS))
                && preserves_matching_key(input, matching)
        }
        NativeExpr::Map { input, op } => {
            op.ops.iter().all(|op| match op {
                crate::native::plan::MapOp::Math(_) => !labels_removed(&COMPUTED_LABELS),
                // Label rewrites and histogram maps are not proven to retain the requested key.
                crate::native::plan::MapOp::Label(_) | crate::native::plan::MapOp::Histogram(_) => {
                    false
                }
            }) && preserves_matching_key(input, matching)
        }
        NativeExpr::ParameterizedMap {
            input, parameters, ..
        } => {
            !labels_removed(&COMPUTED_LABELS)
                && preserves_matching_key(input, matching)
                && parameters.iter().all(|parameter| {
                    matches!(
                        parameter.expr,
                        NativeExpr::Scalar(_) | NativeExpr::EvalTime { .. }
                    )
                })
        }
        NativeExpr::Timestamp { input } => {
            !labels_removed(&COMPUTED_LABELS) && preserves_matching_key(input, matching)
        }
        NativeExpr::Window { input, op } => {
            (!op.function.drops_metric_name() || !labels_removed(&COMPUTED_LABELS))
                && preserves_matching_key(input, matching)
        }
        NativeExpr::Binary {
            left,
            right,
            matching: binary,
        } if matches!(left.output, NativeType::Scalar(_)) => {
            let drops_labels = binary.return_bool || !binary.op.is_comparison();
            (!drops_labels || !labels_removed(&COMPUTED_LABELS))
                && preserves_matching_key(right, matching)
        }
        NativeExpr::Binary {
            left,
            right,
            matching: binary,
        } if matches!(right.output, NativeType::Scalar(_)) => {
            let drops_labels = binary.return_bool || !binary.op.is_comparison();
            (!drops_labels || !labels_removed(&COMPUTED_LABELS))
                && preserves_matching_key(left, matching)
        }
        // These operations can change labels or select/merge series; absent a node-specific
        // proof, do not claim that the routed key survives.
        _ => false,
    }
}

/// Whether matching operands can be segmented as independent single-source computations and
/// at least one fails to preserve the requested key.
///
/// This is the key-change case the planner can handle by cutting the operands before matching.
/// A failed preservation proof alone does not establish that a key was changed. The planner and
/// [`input_locality`] share this predicate so that this admission rule cannot drift from locality.
pub fn matching_operands_drop_key(root: &NativeNode) -> bool {
    matching_site(root).is_some_and(|(left, right, labels)| {
        same_source(left).is_some()
            && same_source(right).is_some()
            && (!preserves_matching_key(left, labels) || !preserves_matching_key(right, labels))
    })
}

/// Derives the partition contract from the bound root, not from a physical property registry.
/// Whether `node` contains a vector-vector binary, which matches series of the whole vector.
///
/// A tree of unary nodes evaluates each series on its own, so its partitions need nothing from
/// each other. A binary with two vector sides pairs by match key instead, and every series of one
/// key class has to reach the same partition.
fn needs_vector_matching(node: &NativeNode) -> bool {
    match &node.expr {
        NativeExpr::Binary { left, right, .. } => {
            let scalar = |side: &NativeNode| matches!(side.output, NativeType::Scalar(_));
            if scalar(left) || scalar(right) {
                needs_vector_matching(left) || needs_vector_matching(right)
            } else {
                true
            }
        }
        NativeExpr::Instant { input, .. }
        | NativeExpr::Window { input, .. }
        | NativeExpr::Map { input, .. }
        | NativeExpr::Timestamp { input }
        | NativeExpr::VectorOf { input }
        | NativeExpr::Merge { input }
        | NativeExpr::Aggregate { input, .. }
        | NativeExpr::Vector { input, .. }
        | NativeExpr::ScalarOf { input } => needs_vector_matching(input),
        NativeExpr::ParameterizedMap {
            input, parameters, ..
        } => needs_vector_matching(input) || parameters.iter().any(needs_vector_matching),
        NativeExpr::ParameterizedTopK {
            input, parameter, ..
        } => needs_vector_matching(input) || needs_vector_matching(parameter),
        NativeExpr::ParameterizedHistogram {
            input, parameters, ..
        } => needs_vector_matching(input) || parameters.iter().any(needs_vector_matching),
        // The fold reads its group, and its argument may be a scalar expression with a match of its
        // own inside it: `quantile(scalar(a * on(k) b), c)`. A vector match anywhere in the tree
        // needs its match keys co-located, wherever it sits.
        NativeExpr::ParameterizedAggregate {
            input, parameter, ..
        } => needs_vector_matching(input) || needs_vector_matching(parameter),
        NativeExpr::Set { left, right, .. } => {
            needs_vector_matching(left) || needs_vector_matching(right)
        }
        NativeExpr::Input(_) | NativeExpr::Scalar(_) | NativeExpr::EvalTime { .. } => false,
        NativeExpr::Info { .. } => true,
    }
}

/// The vector/vector match this tree performs, looking through the pointwise nodes wrapped on top.
///
/// A match pairs series of two whole vectors, so where it sits — including under a scalar
/// broadcast or a pointwise wrapper — is the place that needs matching-key co-location. The scalar
/// side has to be a value that reads no source for that to hold: a scalar-output side that read a
/// whole vector (`scalar(c)`) only exists once every series of it is gathered, so a match under it is
/// not the unit of locality and the tree needs one partition instead. Answering `None` here leaves
/// that decision to [`reads_across_series`].
fn matching_site(node: &NativeNode) -> Option<(&NativeNode, &NativeNode, &MatchingLabels)> {
    match &node.expr {
        NativeExpr::Binary {
            left,
            right,
            matching,
        } => {
            let scalar = |side: &NativeNode| {
                matches!(side.output, NativeType::Scalar(_)) && side.is_data_free()
            };
            if scalar(left) {
                matching_site(right)
            } else if scalar(right) {
                matching_site(left)
            } else {
                Some((left, right, &matching.labels))
            }
        }
        NativeExpr::Instant { input, .. }
        | NativeExpr::Map { input, .. }
        | NativeExpr::Window { input, .. }
        | NativeExpr::Timestamp { input } => matching_site(input),
        _ => None,
    }
}

pub fn input_locality(root: &NativeNode) -> InputLocality {
    // A `Partial` aggregate folds only the rows its own partition reads and exports the state it
    // folded; the `Final` half above the exchange is what needs every contribution in one place.
    // Reading it as a global fold instead would gather the scan into one partition and throw away
    // the parallelism the split exists to keep.
    if matches!(
        &root.expr,
        NativeExpr::Aggregate { op, .. } if op.stage == AggregateStage::Partial
    ) {
        return InputLocality::PartitionLocal;
    }
    if let Some(index) = same_source(root) {
        let raw = root.output.samples().is_some_and(|_| {
            // The root's grid does not reliably indicate source content after windowing; inspect its bound inputs.
            root.inputs()
                .into_iter()
                .find(|input| input.source_index == index)
                .is_some_and(|input| {
                    input
                        .output
                        .samples()
                        .is_some_and(|schema| schema.eval_grid.is_none())
                })
        });
        // Only a tree that matches two vectors needs its matching-key classes to meet in one
        // partition. A tree of unary nodes answers each series on its own, and asking for the
        // router there would both cost a shuffle and hide the ownership a Window needs.
        if !needs_vector_matching(root) {
            return InputLocality::PartitionLocal;
        }
        if raw {
            if matching_operands_drop_key(root) {
                return InputLocality::SinglePartition;
            }
            return InputLocality::PartitionLocal;
        }
        return InputLocality::MatchingLocal(MatchingLabels::Ignoring(Vec::new()));
    }
    // A match between two different sources needs its match keys co-located, wherever the match
    // sits under the pointwise nodes above it.
    if let Some((left, right, labels)) = matching_site(root)
        && let (Some(_left_source), Some(_right_source)) = (same_source(left), same_source(right))
        && preserves_matching_key(left, labels)
        && preserves_matching_key(right, labels)
    {
        return InputLocality::MatchingLocal(labels.clone());
    }
    if reads_across_series(root) {
        InputLocality::SinglePartition
    } else {
        InputLocality::PartitionLocal
    }
}

/// The owner count and routing policy required by a Final aggregate and its suffix.
///
/// State rows already carry the cut's full group labels. Histogram suffixes need a coarser key:
/// every bound of one histogram and every histogram whose metadata-free outputs collide must
/// meet, while the Final kernel still folds separately by the original group labels.
///
/// A suffix that folds across groups needs every group's rows in one place, whatever the Final's
/// grouping is: splitting the rows of one vector by group would answer one fold per owner rather
/// than the fold of the whole vector. Such a consumer is a whole-vector operation -- the ranking
/// operations, `scalar()`, and the fold whose argument is read per point -- and the walk below
/// records it as it descends, so a `quantile(time(), v)` above a grouped `Final` reads every owner
/// instead of one, and one whose parameter is the state itself reads it at all.
fn state_routing(root: &NativeNode) -> Option<(StateGroup, SeriesRouting)> {
    /// `gathered` says whether a node passed on the way down reads more than one group at a time.
    fn find(node: &NativeNode, histogram: bool, gathered: bool) -> Option<(&Grouping, bool, bool)> {
        match &node.expr {
            NativeExpr::Aggregate { op, .. } if op.stage == AggregateStage::Final => {
                Some((&op.group, histogram, gathered))
            }
            // A fold that is not this one reads the values of the rows below it and folds whole
            // groups together, so what it reads has to be in one place.
            NativeExpr::Aggregate { input, .. } => find(input, histogram, true),
            // Which series a ranking keeps depends on the whole vector, so it reads across groups.
            NativeExpr::Vector {
                input,
                op: crate::native::plan::BoundVectorOp::TopK { .. },
            } => find(input, histogram, true),
            NativeExpr::Vector { input, op } => find(
                input,
                histogram || matches!(op, crate::native::plan::BoundVectorOp::Histogram(_)),
                gathered,
            ),
            // A parameterized histogram is a histogram suffix too: its function folds the bounds of
            // one histogram, so every bound has to meet where it runs.
            NativeExpr::ParameterizedHistogram { input, op, .. } => find(
                input,
                histogram || matches!(op, crate::native::plan::BoundVectorOp::Histogram(_)),
                gathered,
            ),
            // These answer from the whole vector rather than from one series at a time: `scalar()`
            // and the per-point `k` of a ranking operation read every series.
            NativeExpr::ScalarOf { input } | NativeExpr::ParameterizedTopK { input, .. } => {
                find(input, histogram, true)
            }
            // A fold whose argument is read per point folds its group's whole sample set, and the
            // state it reads may sit under either child: as the vector it folds, or as the series
            // its `scalar()` argument is answered from. Either way this node reads across groups,
            // so neither half may be left to another owner.
            NativeExpr::ParameterizedAggregate {
                input, parameter, ..
            } => find(input, histogram, true).or_else(|| find(parameter, histogram, true)),
            NativeExpr::Instant { input, .. }
            | NativeExpr::Window { input, .. }
            | NativeExpr::Merge { input }
            | NativeExpr::Map { input, .. }
            | NativeExpr::Timestamp { input }
            | NativeExpr::VectorOf { input }
            | NativeExpr::ParameterizedMap { input, .. } => find(input, histogram, gathered),
            NativeExpr::Binary { left, right, .. } | NativeExpr::Set { left, right, .. } => {
                find(left, histogram, gathered).or_else(|| find(right, histogram, gathered))
            }
            NativeExpr::Info { base, info, .. } => {
                find(base, histogram, gathered).or_else(|| find(info, histogram, gathered))
            }
            NativeExpr::Input(_) | NativeExpr::Scalar(_) | NativeExpr::EvalTime { .. } => None,
        }
    }
    let (group, histogram, gathered) = find(root, false, false)?;
    if histogram {
        let owners = if gathered || crate::native::split::histogram_group_is_single(group) {
            StateGroup::Single
        } else {
            StateGroup::Grouped
        };
        Some((
            owners,
            SeriesRouting::CanonicalLabelsExcept(
                HISTOGRAM_ROUTING_EXCLUDED_LABELS
                    .iter()
                    .copied()
                    .map(Arc::from)
                    .collect::<Vec<_>>()
                    .into(),
            ),
        ))
    } else {
        let owners = match group {
            _ if gathered => StateGroup::Single,
            Grouping::By(labels) if labels.is_empty() => StateGroup::Single,
            _ => StateGroup::Grouped,
        };
        Some((owners, SeriesRouting::CanonicalLabels))
    }
}

/// How many owners the groups of a state input have to be split across.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum StateGroup {
    /// One group: every row belongs to it, so one owner folds the answer.
    Single,
    /// More than one group: the rows can be split by their group's labels.
    Grouped,
}

fn validate_binding(
    tree: &NativeTree,
    binding: &FusedSeriesBinding,
    children: &[LogicalPlan],
) -> DataFusionResult<()> {
    let schemas = collect_source_schemas(tree)?;
    // A tree built without its constructor carries no proof of its contracts, and one without an
    // input has no scan to refuse it later.
    if schemas.is_empty() {
        tree.root().validate()?;
    }
    if schemas.len() != children.len() {
        return Err(DataFusionError::Plan(
            "FusedSeries source indexes must densely match its children".into(),
        ));
    }
    let root_grid = match &tree.root().output {
        NativeType::Samples(schema) => schema.eval_grid.as_ref(),
        NativeType::AggregateState(state) => Some(&state.grid),
        NativeType::Scalar(grid) => Some(grid),
    };
    if !root_grid.is_some_and(|grid| grid.spec() == binding.grid.spec()) {
        return Err(DataFusionError::Plan(
            "FusedSeries output is not on the statement grid".into(),
        ));
    }
    Ok(())
}

/// Sources whose evaluated series must be kept together for partitioned windows.
fn partitioned_window_sources(node: &NativeNode) -> DataFusionResult<Vec<usize>> {
    fn visit(node: &NativeNode, sources: &mut Vec<usize>) -> DataFusionResult<()> {
        // A subquery window reads an evaluated input, whose fragments belong to one series
        // wherever they were produced, so it needs no owner of its own. A raw window anywhere
        // below it still does, so the walk continues into the input either way.
        if let NativeExpr::Window { input, op } = &node.expr
            && op.input_grid.is_none()
        {
            let NativeExpr::Input(bound) = &input.expr else {
                return Err(DataFusionError::Plan(
                    "partitioned FusedSeries windows require a direct Input under Window".into(),
                ));
            };
            if !sources.contains(&bound.source_index) {
                sources.push(bound.source_index);
            }
        }
        for child in node.expr.children() {
            visit(child, sources)?;
        }
        Ok(())
    }
    let mut sources = Vec::new();
    visit(node, &mut sources)?;
    Ok(sources)
}

fn ordering_satisfies(producer: SeriesOrdering, required: SeriesOrdering) -> bool {
    match required {
        SeriesOrdering::KeyThenTime => producer == SeriesOrdering::KeyThenTime,
        SeriesOrdering::Contiguous => producer != SeriesOrdering::Interleaved,
        SeriesOrdering::Interleaved => true,
    }
}

fn same_fields(left: &SeriesSchema, right: &SeriesSchema) -> bool {
    left.fields.len() == right.fields.len()
        && left
            .fields
            .iter()
            .zip(right.fields.iter())
            .all(|(a, b)| a.name == b.name)
}

/// Fields read by each distinct raw source in source-index order.
pub fn tree_source_fields(tree: &NativeTree) -> DataFusionResult<Vec<Vec<String>>> {
    Ok(collect_source_schemas(tree)?
        .into_iter()
        .map(|schema| {
            schema
                .fields
                .iter()
                .map(|field| field.name.to_string())
                .collect()
        })
        .collect())
}

/// Validates a decoded plain-row node's schema against the tree that produces it.
///
/// A deserialized node carries its own output schema, so this is where a payload that names
/// columns the tree cannot produce is refused, before the node runs.
fn validate_plain_output_schema(
    schema: &SchemaRef,
    tree: &NativeTree,
    tags: &[String],
    time: &str,
    promql: &str,
) -> DataFusionResult<()> {
    let fields = match &tree.root().output {
        NativeType::Samples(s) => s.fields.to_vec(),
        NativeType::Scalar(_) => {
            let non_time_columns = schema
                .fields()
                .iter()
                .filter(|field| field.name().as_str() != time)
                .count();
            if non_time_columns != 1 {
                return Err(DataFusionError::Plan(format!(
                    "FusedSeriesExec scalar root cannot produce {} tag columns",
                    non_time_columns.saturating_sub(1)
                )));
            }
            scalar_root_fields(schema, &[], time)?
        }
        NativeType::AggregateState(_) => {
            return Err(DataFusionError::Plan(
                "PlainRows does not support aggregate-state roots".into(),
            ));
        }
    };
    classify_output(schema, &fields, tags, time, promql)?;
    Ok(())
}

/// Validates the tree's bound inputs and carries the root kind with their schemas.
///
/// The root kind must travel with the schemas because an evaluated sample schema and an
/// aggregate-state schema both have a grid, but require different physical frame decoders.
fn validate_physical_tree(
    tree: &NativeTree,
) -> DataFusionResult<(Vec<Arc<SeriesSchema>>, Vec<FusedInputKind>, FusedInputKind)> {
    let schemas = collect_source_schemas(tree)?;
    let mut source_kinds = Vec::new();
    for input in tree.root().inputs() {
        let kind = FusedInputKind::from_native_type(&input.output)?;
        if source_kinds.len() <= input.source_index {
            source_kinds.resize(input.source_index + 1, kind);
        }
    }
    let root_kind = match &tree.root().output {
        NativeType::Scalar(_) => FusedInputKind::Evaluated,
        native_type => FusedInputKind::from_native_type(native_type)?,
    };
    match root_kind {
        FusedInputKind::Evaluated | FusedInputKind::AggregateState => {}
        FusedInputKind::Raw => {
            return Err(DataFusionError::Plan(
                "FusedSeries output is raw samples, not an evaluated or aggregate-state result"
                    .into(),
            ));
        }
    }
    Ok((schemas, source_kinds, root_kind))
}

/// The sample kind an output field column carries.
///
/// A field's samples are floats or native histograms: the raw frame keeps those two payloads apart,
/// and a field never mixes them. The kind decides the Arrow column the conversion writes.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
pub enum FieldKind {
    /// One `Float64` cell per row.
    Float,
    /// One canonical native histogram `Struct` per row.
    Histogram,
}

/// Where one output column of [`FusedSeriesExec`] comes from.
#[derive(Clone, Copy, Debug)]
pub(crate) enum OutputColumn {
    /// The evaluation grid timestamps of the current chunk.
    Time,
    /// Series field by index in the bound series schema.
    Field { index: usize, kind: FieldKind },
    /// Declared logical tag by index in the caller-supplied tag list.
    Tag(usize),
}

/// The caller-named value field used by the ordinary row conversion for a label-free scalar.
fn scalar_root_fields(
    output_schema: &SchemaRef,
    tags: &[String],
    time_column: &str,
) -> DataFusionResult<Vec<FieldSpec>> {
    if !tags.is_empty() {
        return Err(DataFusionError::Plan(format!(
            "FusedSeriesExec scalar root cannot produce {} tag columns",
            tags.len()
        )));
    }
    let mut values = output_schema
        .fields()
        .iter()
        .filter(|field| field.name().as_str() != time_column);
    let Some(value) = values.next() else {
        return Err(DataFusionError::Plan(
            "missing value column in scalar root output schema".to_string(),
        ));
    };
    if values.next().is_some() {
        return Err(DataFusionError::Plan(
            "scalar root output schema must contain exactly one value column".into(),
        ));
    }
    Ok(vec![FieldSpec {
        name: Arc::from(value.name().as_str()),
    }])
}

/// Whether a column of this type carries a field's samples.
///
/// A role is a type: a field holds floats or the canonical native histogram struct, a tag is
/// `Utf8` and time is a timestamp. A name says nothing about which of those a column is.
fn is_value_column(data_type: &DataType) -> bool {
    data_type == &DataType::Float64 || data_type == &native_histogram_value_type().as_arrow_type()
}

/// Whether `names` name exactly the columns in `value_names`, one name per column.
fn names_value_columns(value_names: &[&str], names: &[String]) -> bool {
    if names.len() != value_names.len() {
        return false;
    }
    let mut declared = names.iter().map(String::as_str).collect::<Vec<_>>();
    declared.sort_unstable();
    let mut carried = value_names.to_vec();
    carried.sort_unstable();
    declared == carried
}

/// Names the fields in a row schema, in `series_fields` order.
///
/// A caller names a value column either after the expression that produced it or after the tree's
/// field, so the typed value columns are what decide which: the expression names are used only
/// when they name exactly those columns, and the field names when those do. Deciding by type keeps
/// a tag that shares a field's name from being read as that field. The result stays in
/// `series_fields` order because a name is bound back to its field by that index, so a reordered
/// output still reads every column from its own field.
fn output_field_names(
    output_schema: &SchemaRef,
    series_fields: &[FieldSpec],
    promql: &str,
) -> Vec<String> {
    let value_names = output_schema
        .fields()
        .iter()
        .filter(|field| is_value_column(field.data_type()))
        .map(|field| field.name().as_str())
        .collect::<Vec<_>>();
    let expression_names = series_fields
        .iter()
        .map(|field| {
            if series_fields.len() == 1 {
                promql.to_string()
            } else {
                format!("{promql}.{}", field.name)
            }
        })
        .collect::<Vec<_>>();
    if names_value_columns(&value_names, &expression_names) {
        return expression_names;
    }
    series_fields
        .iter()
        .map(|field| field.name.to_string())
        .collect()
}

/// Classifies every output column, rejecting anything the conversion cannot produce.
pub(crate) fn classify_output(
    output_schema: &SchemaRef,
    series_fields: &[FieldSpec],
    tags: &[String],
    time_column: &str,
    promql: &str,
) -> DataFusionResult<Vec<OutputColumn>> {
    let field_names = output_field_names(output_schema, series_fields, promql);
    if output_schema
        .fields()
        .iter()
        .filter(|field| field.name().as_str() == time_column)
        .count()
        > 1
    {
        return Err(DataFusionError::Plan(format!(
            "duplicate time column {time_column:?} in FusedSeriesExec output schema"
        )));
    }
    for (index, tag) in tags.iter().enumerate() {
        if tags[..index].contains(tag) {
            return Err(DataFusionError::Plan(format!(
                "duplicate tag column {tag:?} in FusedSeriesExec output schema"
            )));
        }
        if tag == time_column {
            return Err(DataFusionError::Plan(format!(
                "tag column {tag:?} of FusedSeriesExec cannot be the time column"
            )));
        }
    }

    let mut time_seen = false;
    let mut field_seen = vec![false; series_fields.len()];
    let mut tag_seen = vec![false; tags.len()];
    let mut classification = Vec::with_capacity(output_schema.fields().len());
    for field in output_schema.fields() {
        let name = field.name();
        if name == time_column {
            if std::mem::replace(&mut time_seen, true) {
                return Err(DataFusionError::Plan(format!(
                    "duplicate time column {name:?} in FusedSeriesExec output schema"
                )));
            }
            match field.data_type() {
                DataType::Timestamp(TimeUnit::Millisecond, None) => {}
                other => {
                    return Err(DataFusionError::Plan(format!(
                        "time column {name:?} of FusedSeriesExec must be Timestamp(Millisecond, \
                         None), got {other:?}"
                    )));
                }
            }
            if field.is_nullable() {
                return Err(DataFusionError::Plan(format!(
                    "time column {name:?} of FusedSeriesExec must not be nullable"
                )));
            }
            classification.push(OutputColumn::Time);
            continue;
        }
        if let Some(index) = field_names.iter().position(|field| field == name) {
            if std::mem::replace(&mut field_seen[index], true) {
                return Err(DataFusionError::Plan(format!(
                    "duplicate field column {name:?} in FusedSeriesExec output schema"
                )));
            }
            // A field holds floats or the canonical native histogram struct; anything else has no
            // conversion, and the plan that names it is refused here rather than at the first row.
            let kind = if field.data_type() == &DataType::Float64 {
                FieldKind::Float
            } else if field.data_type() == &native_histogram_value_type().as_arrow_type() {
                FieldKind::Histogram
            } else {
                return Err(DataFusionError::Plan(format!(
                    "field column {name:?} of FusedSeriesExec must be Float64 or a native \
                     histogram, got {:?}",
                    field.data_type()
                )));
            };
            // A grid point inside the statement's interval can have no value in this field.
            if !field.is_nullable() {
                return Err(DataFusionError::Plan(format!(
                    "field column {name:?} of FusedSeriesExec must be nullable, because a grid \
                     point can be missing"
                )));
            }
            classification.push(OutputColumn::Field { index, kind });
            continue;
        }
        if let Some(index) = tags.iter().position(|tag| tag == name) {
            if std::mem::replace(&mut tag_seen[index], true) {
                return Err(DataFusionError::Plan(format!(
                    "duplicate tag column {name:?} in FusedSeriesExec output schema"
                )));
            }
            if field.data_type() != &DataType::Utf8 {
                return Err(DataFusionError::Plan(format!(
                    "tag column {name:?} of FusedSeriesExec must be Utf8, got {:?}",
                    field.data_type()
                )));
            }
            // `rate` and the map kernels drop `__name__`, so a tag can be absent from a row.
            if !field.is_nullable() {
                return Err(DataFusionError::Plan(format!(
                    "tag column {name:?} of FusedSeriesExec must be nullable, because range \
                     functions and map kernels drop the metric name"
                )));
            }
            classification.push(OutputColumn::Tag(index));
            continue;
        }
        return Err(DataFusionError::Plan(format!(
            "unknown column {name:?} in FusedSeriesExec output schema"
        )));
    }

    if !time_seen {
        return Err(DataFusionError::Plan(format!(
            "missing time column {time_column:?} in FusedSeriesExec output schema"
        )));
    }
    for (index, seen) in field_seen.iter().enumerate() {
        if !seen {
            return Err(DataFusionError::Plan(format!(
                "missing field column {:?} in FusedSeriesExec output schema",
                field_names[index]
            )));
        }
    }
    for (index, seen) in tag_seen.iter().enumerate() {
        if !seen {
            return Err(DataFusionError::Plan(format!(
                "missing tag column {:?} in FusedSeriesExec output schema",
                tags[index]
            )));
        }
    }
    if output_schema.fields().len() != 1 + series_fields.len() + tags.len() {
        return Err(DataFusionError::Plan(
            "FusedSeriesExec output schema has an unexpected number of columns".into(),
        ));
    }
    Ok(classification)
}

/// Whether the tree has a binary with two vector operands that can produce a duplicate verdict.
fn native_tree_has_vector_binary(node: &NativeNode) -> bool {
    node.any(&|node| {
        matches!(
            &node.expr,
            NativeExpr::Binary { left, right, .. }
                if !matches!(left.output, NativeType::Scalar(_))
                    && !matches!(right.output, NativeType::Scalar(_))
        )
    })
}

/// Evidence shared by the output partitions of this plan's single execution.
struct EvidenceClaims {
    evidence: Option<Arc<DuplicateEvidence>>,
    claimed: Vec<bool>,
}

fn claim_evidence(
    claims: &Mutex<EvidenceClaims>,
    partition: usize,
    partitions: usize,
    pool: &Arc<dyn MemoryPool>,
) -> DataFusionResult<Arc<DuplicateEvidence>> {
    let mut claims = claims.lock().unwrap_or_else(|e| e.into_inner());
    if claims.evidence.is_none() {
        claims.evidence = Some(Arc::new(DuplicateEvidence::new(pool, partitions)));
        claims.claimed = vec![false; partitions];
    }
    if claims.claimed.get(partition).copied().unwrap_or(false) {
        return Err(DataFusionError::Execution(
            "FusedSeries plan instance was executed more than once for the same partition".into(),
        ));
    }
    claims.claimed[partition] = true;
    Ok(Arc::clone(claims.evidence.as_ref().unwrap()))
}

/// The physical node that runs a compiled native tree over its input's raw series.
pub struct FusedSeriesExec {
    /// The PromQL text the tree was compiled from, which names the value columns it publishes.
    promql: Arc<str>,
    /// The tree this node runs, shared by every partition's execution.
    tree: Arc<NativeTree>,
    /// Each source's compiled raw schema, used to decode only that source's frames.
    series_schemas: Vec<Arc<SeriesSchema>>,
    source_kinds: Vec<FusedInputKind>,
    /// Physical input plans, preserving each source's frame binding and ordering.
    inputs: Vec<(Arc<dyn ExecutionPlan>, RawLabelSource, SeriesOrdering)>,
    /// Where each output column comes from.
    classification: Arc<[OutputColumn]>,
    /// The output column holding the grid timestamps, kept so this node can be rebuilt over a new
    /// child without losing which column its time came from.
    time_column: String,
    /// The tag column names, indexed by [`OutputColumn::Tag`].
    tags: Arc<[String]>,
    /// The one metric every input series is named, taken from the binding.
    ///
    /// The canonical pass judged a dropped label set by this: a node that drops the metric name is
    /// only told to stream when everything below it is named the same one. The execution reads it
    /// so the collection it performs at run time is decided by that same proof; `None` is a binding
    /// that names no metric - one raw source per input - and every consumer then collects.
    metric_name: Option<Arc<str>>,
    /// The columns this node produces.
    output_schema: SchemaRef,
    /// The evidence claimed by this plan's output partitions.
    duplicate_evidence: Mutex<EvidenceClaims>,
    /// Per-node metrics, registered by each execution of the tree, and the tree itself.
    ///
    /// Shared with the tree's own registration, which reads these figures when a reader asks for
    /// the tree: that reader outlives this borrow, and must never keep the set alive.
    metric: Arc<ExecutionPlanMetricsSet>,
    /// The fixed membership returned by `metrics()`: at construction only the `native.tree` Custom
    /// is registered; later per-partition `native.<path>.*` figures were always filtered out.
    /// If a physical operator metric is registered during execution, it must also be included here
    /// or this cache must gain invalidation; otherwise the membership regression test will fail.
    own_metrics: MetricsSet,
    format: FusedOutputFormat,
    matching_parallelism: Option<usize>,
    /// Whether this node is a partition-local canonical producer.
    canonical_producer: bool,
    /// This node's partitioning, emission and boundedness.
    properties: Arc<PlanProperties>,
}

/// Registers the tree `tree` runs as one of the metrics `metric` holds.
///
/// What is registered reads the tree when it is asked for, because a node's figures are only final
/// once the tree ran, and `ANALYZE` reads them after it did. The reader holds `metric` weakly: the
/// set holds the reader, so a strong handle would keep the set alive for as long as the reader.
fn register_tree_metric(tree: &Arc<NativeTree>, metric: &Arc<ExecutionPlanMetricsSet>) {
    let tree = Arc::clone(tree);
    let figures = Arc::downgrade(metric);
    MetricBuilder::new(metric).build(MetricValue::Custom {
        name: NATIVE_TREE_METRIC.into(),
        value: Arc::new(NativeTreeMetric::new(move || {
            let Some(figures) = figures.upgrade() else {
                return NativeTreeMetrics::default();
            };
            NativeTreeMetrics::from(tree.report(&NodeMetricsSnapshot::read(&figures)))
        })),
    });
}

/// The label facts a per-series scan states about the series below a tree.
///
/// A `PrimaryKey` binding names one metric and lists the tags it binds, so every stored series under
/// it reports that name and exactly those tags. A walk that has to decide whether a node that drops
/// the metric name still tells two stored series apart needs both: the name such a node drops is the
/// one every series of the scan shares, and what is left to tell them apart are the tags.
#[derive(Clone, Debug)]
struct StoredSeriesLabels {
    /// Every tag name a stored series reports besides its metric name.
    tags: Arc<[Arc<str>]>,
    /// Whether the primary key keeps telling two stored series apart once a name-dropping kernel
    /// has normalized their labels; see [`keys_survive_metadata_drop`] for the rule itself.
    keys_survive_metadata_drop: bool,
}

/// Whether the storage key of a scan keeps telling its stored series apart once a name-dropping
/// kernel has normalized their labels.
///
/// `logical_tags` are the tag names every stored series of the scan reports, and `key_columns` are
/// the columns the scan keys one series by. Two facts make the drop injective, and both are read
/// from the scan's own binding rather than from a tree above it:
///
/// - Neither the tags nor the key columns may be a metadata label. `__type__` and `__unit__` go with
///   the metric name when a kernel drops it, so a scan that keys a series by either of them stops
///   telling two series apart once the name is gone.
/// - Every key column must always decode a value, which is what a non-nullable column states. A
///   kernel that drops the name drops every label whose value is empty with it, and a nullable
///   column lets one series hold `NULL` while another holds `''`: two different storage keys, which
///   decode to an absent label and to an empty one, so both are handed over as no label at all once
///   the empty one is dropped. Two such series that agree on every other tag then leave as one
///   identity, whether they arrive in one partition or in two.
///
/// The physical per-series scan asks this of its own binding to decide whether a node may stream, so
/// that its partitions hand over whole series. The plan-time canonical proof does not read it: the
/// labels alone decide whether a metadata drop is collected, and the planner reads this rule only to
/// count the statements that proof leaves unproved
/// ([`leaves_a_drop_to_the_storage_keys`](crate::native::plan::leaves_a_drop_to_the_storage_keys)).
/// Keeping the rule here is what stops the scan's own answer - read from the bound scan at execution -
/// from drifting away from the one the plan-time count is stated with.
pub fn keys_survive_metadata_drop<'a, 'b>(
    logical_tags: impl IntoIterator<Item = &'a str>,
    key_columns: impl IntoIterator<Item = &'b ColumnSchema>,
) -> bool {
    let metadata = |name: &str| METADATA_LABELS.contains(&name);
    logical_tags.into_iter().all(|tag| !metadata(tag))
        && key_columns
            .into_iter()
            .all(|column| !metadata(&column.name) && !column.is_nullable())
}

impl StoredSeriesLabels {
    /// The labels `label_source` proves about every stored series it reads.
    fn of(label_source: &RawLabelSource) -> Option<Self> {
        // A `PrimaryKey` binding names one metric, which is what makes the name a name-dropping node
        // removes constant over the series below it.
        let RawLabelSource::PrimaryKey {
            physical_metadata,
            logical_tags,
            ..
        } = label_source
        else {
            return None;
        };
        Some(Self {
            tags: logical_tags
                .iter()
                .map(|tag| Arc::clone(&tag.name))
                .collect(),
            keys_survive_metadata_drop: keys_survive_metadata_drop(
                logical_tags.iter().map(|tag| tag.name.as_ref()),
                physical_metadata
                    .primary_key_columns()
                    .map(|column| &column.column_schema),
            ),
        })
    }

    /// Whether the tags that tell stored series apart are all among the tags the rows carry.
    ///
    /// The rows this node emits carry `output` and no other label, so a tag the output does not name
    /// is one the rows drop: two stored series that differ only there would leave as one identity.
    fn answers_every_tag(&self, output: &[String]) -> bool {
        self.tags
            .iter()
            .all(|tag| output.iter().any(|column| column.as_str() == tag.as_ref()))
    }
}

/// Whether every series `node` emits is one series it read, under labels that still tell it apart.
///
/// A leaf reads one stored series at a time, and an instant selection of the sample, an instant
/// selection of an info sample and a filtering comparison hand that series over under the labels it
/// read.
///
/// `labels` states what the scan below the tree proves about those labels: the tags each stored
/// series reports, and whether they tell two of them apart once the metadata labels and the empty
/// values are gone. A node that drops the metric name - a range function such as `rate`,
/// `timestamp`, a math or histogram map, a parameterized map, and an arithmetic or `bool` scalar
/// broadcast - drops `__type__` and `__unit__` with it, and normalizes away every empty label value.
/// The name such a node drops is the one a single-metric scan binds for every series it reads, so
/// dropping it merges nothing; such a node therefore keeps two series apart exactly when the scan
/// keys its series by labels that survive the drop, which is what `labels` states. Without that
/// proof the name is part of what tells two series apart, and the node can file two of them under
/// one output label set - as it can when the key it drops the empty value of is one column of the
/// two series that holds `NULL` in one of them and `''` in the other.
///
/// Everything else answers one series per group or set it names, or pairs several inputs, so an
/// identity above it is not an identity of what it read.
fn preserves_partition_identity(node: &NativeNode, labels: Option<&StoredSeriesLabels>) -> bool {
    let metadata_drop_keeps_series_apart =
        || labels.is_some_and(|labels| labels.keys_survive_metadata_drop);
    match &node.expr {
        NativeExpr::Input(_) => true,
        NativeExpr::Instant { input, op } => {
            // Only `timestamp(x)` drops the name; a selection of the sample or of an info sample
            // keeps the labels it read.
            let drops_metadata = op.value == InstantValue::Timestamp;
            (!drops_metadata || metadata_drop_keeps_series_apart())
                && preserves_partition_identity(input, labels)
        }
        NativeExpr::Window { input, op } => {
            (!op.function.drops_metric_name() || metadata_drop_keeps_series_apart())
                && preserves_partition_identity(input, labels)
        }
        NativeExpr::Timestamp { input } => {
            metadata_drop_keeps_series_apart() && preserves_partition_identity(input, labels)
        }
        NativeExpr::Map { input, op } => map_preserves_partition_identity(input, op, labels),
        NativeExpr::ParameterizedMap {
            input, parameters, ..
        } => {
            // The parameters are scalars that read no source, so they carry no labels of the series
            // this node reaches; the kernel drops the name as a math map does.
            metadata_drop_keeps_series_apart()
                && parameters.iter().all(|parameter| parameter.is_data_free())
                && preserves_partition_identity(input, labels)
        }
        NativeExpr::Binary {
            left,
            right,
            matching,
        } => broadcast_preserves_partition_identity(left, right, matching, labels),
        _ => false,
    }
}

/// Whether a point-wise map keeps every series it reads apart, given what the scan states.
///
/// A math kernel drops the metric name and a histogram kernel drops the name alone, so both need the
/// proof a name-dropping window needs. A label rewrite writes a destination of its own: a label no
/// series carries cannot make two of them equal, so writing one keeps them apart, while writing a
/// label some series carries - or a metadata label, `__name__` among them - can fold two series into
/// one label set. `None` when the input's labels are not derivable, because a destination that may
/// already be carried proves nothing.
fn map_preserves_partition_identity(
    input: &NativeNode,
    op: &BoundMap,
    labels: Option<&StoredSeriesLabels>,
) -> bool {
    let mut carried = labels.map(|labels| labels.tags.to_vec());
    let mut drops_metadata = false;
    for operation in op.ops.iter() {
        match operation {
            MapOp::Label(rewrite) => {
                let Some(carried) = carried.as_mut() else {
                    return false;
                };
                let destination = rewrite.destination();
                if METADATA_LABELS.contains(&destination)
                    || carried.iter().any(|tag| tag.as_ref() == destination)
                {
                    return false;
                }
                // A rewrite that can only write an empty value deletes its destination, which
                // publishes no label a later operation could carry.
                if rewrite.writes_value() {
                    carried.push(Arc::from(destination));
                }
            }
            MapOp::Math(_) | MapOp::Histogram(_) => drops_metadata = true,
        }
    }
    (!drops_metadata || labels.is_some_and(|labels| labels.keys_survive_metadata_drop))
        && preserves_partition_identity(input, labels)
}

/// Whether a binary node with a source-free scalar on one side keeps every series of its vector side
/// apart.
///
/// A scalar carries no labels, so the operation reaches each series of the vector side as it is. An
/// arithmetic operation and a `bool` comparison drop the metric name and the metadata labels with
/// it, so each needs the proof a name-dropping map needs; a filtering comparison keeps the label set
/// it read, which is exactly the identity its input had.
fn broadcast_preserves_partition_identity(
    left: &NativeNode,
    right: &NativeNode,
    matching: &BinaryMatching,
    labels: Option<&StoredSeriesLabels>,
) -> bool {
    let (vector, scalar) = if matches!(left.output, NativeType::Scalar(_)) {
        (right, left)
    } else {
        (left, right)
    };
    // `scalar(a)` is a scalar that read a whole vector, so only a value that reads no source is one
    // this node can pair with each series on its own.
    if !matches!(scalar.output, NativeType::Scalar(_)) || !scalar.is_data_free() {
        return false;
    }
    let keeps_labels = !matching.return_bool
        && matches!(
            matching.op,
            BinaryOp::Eq | BinaryOp::Ne | BinaryOp::Gt | BinaryOp::Lt | BinaryOp::Ge | BinaryOp::Le
        );
    (keeps_labels || labels.is_some_and(|labels| labels.keys_survive_metadata_drop))
        && preserves_partition_identity(vector, labels)
}

/// Returns whether the scan's bound logical tags cover every user-visible primary-key column.
///
/// Internal metric-engine keys are not output labels. The per-series scan guarantees `__tsid` is
/// derived from user tags; within one logical table, distinct series are distinguished by their
/// user-visible primary-key columns. Requiring all of those columns prevents distinct stored series
/// from collapsing onto one output identity.
fn bound_tags_cover_primary_key(label_source: &RawLabelSource) -> bool {
    let RawLabelSource::PrimaryKey {
        physical_metadata,
        logical_tags,
        ..
    } = label_source
    else {
        return false;
    };
    let bound_ids = logical_tags
        .iter()
        .map(|tag| tag.column_id)
        .collect::<std::collections::HashSet<_>>();
    let table_id = store_api::storage::consts::ReservedColumnId::table_id();
    let tsid = store_api::storage::consts::ReservedColumnId::tsid();
    physical_metadata.primary_key_columns().all(|column| {
        column.column_id == table_id
            || column.column_id == tsid
            || bound_ids.contains(&column.column_id)
    })
}

/// What the plan below a fused node proves about the series it hands over.
enum InputProof {
    /// A per-series scan whose bound tags cover its primary key: every stored series is one series
    /// here, and the labels its binding states tell the walk what a stored series carries.
    Scan(Option<StoredSeriesLabels>),
    /// A producer that already confines each identity to one partition, whose labels this node has
    /// no binding to enumerate.
    Confined,
}

/// The proof `plan` states about the series below it, through the wrappers that pass rows on.
fn complete_series_input(plan: &dyn ExecutionPlan) -> Option<InputProof> {
    if let Some(scan) = plan.downcast_ref::<SeriesScanExec>() {
        let binding = scan.scan_binding();
        return bound_tags_cover_primary_key(binding)
            .then(|| InputProof::Scan(StoredSeriesLabels::of(binding)));
    }
    if let Some(source) = plan.downcast_ref::<RawSeriesSourceExec>() {
        // The provenance flag only says the child is a SeriesScanExec; it does not say the bound
        // tags cover the primary key. Check the child the same way the direct SeriesScanExec branch
        // does, so a raw source cannot claim disjointness a bare scan would refuse.
        if !source.is_per_series_scan() {
            return None;
        }
        return complete_series_input(source.children().first()?.as_ref());
    }
    if let Some(cooperative) = plan.downcast_ref::<CooperativeExec>() {
        return complete_series_input(cooperative.children().first()?.as_ref());
    }
    plan.downcast_ref::<FusedSeriesExec>()
        .filter(|fused| fused.has_partition_disjoint_identities())
        .map(|_| InputProof::Confined)
}

impl FusedSeriesExec {
    /// Returns whether each output series identity is confined to one input partition.
    ///
    /// This is true only for a single per-series scan whose bound tags cover its primary key, a raw
    /// source that kept that provenance, or another proven fused chain, whose native tree answers
    /// every series it reads as that series: an instant selection of the sample or of an info sample,
    /// a filtering comparison, a window that keeps the metric name, or a chain of nodes that drop the
    /// metric name over a scan that reads one metric and keys its series by labels that survive the
    /// drop.
    ///
    /// A node that drops the metric name is proved rather than refused outright: a `PrimaryKey`
    /// binding reads one metric, so the name those nodes drop is the one every stored series
    /// carries, and what tells two of them apart are the tags the binding names. Requiring the rows
    /// to carry those tags, refusing a binding that keys a series by `__type__` or `__unit__` -
    /// which a name-dropping kernel removes with the name - and refusing a binding whose key columns
    /// are not every one of them non-nullable, because only a nullable column lets one series hold
    /// `NULL` where another holds `''`, which such a kernel normalizes into one absent label, is
    /// what keeps this an identity of what the tree read. A scan that states none of those facts
    /// proves nothing, and a row table that would not carry the tags below it proves nothing either,
    /// so both are refused here rather than refined later: the router above a producer that claims
    /// [`CompleteDisjoint`] stops checking for duplicates, and a refusal only keeps the merging path
    /// it would otherwise have taken.
    ///
    /// [`CompleteDisjoint`]: crate::extension_plan::IdentityCompletion::CompleteDisjoint
    pub fn has_partition_disjoint_identities(&self) -> bool {
        if self.inputs.len() != 1 {
            return false;
        }
        let Some(proof) = complete_series_input(self.inputs[0].0.as_ref()) else {
            return false;
        };
        let labels = match proof {
            InputProof::Scan(labels) => labels,
            InputProof::Confined => None,
        };
        // A row table carries the node's tag columns and nothing else, so the tags have to say which
        // labels the rows hold; a frame carries each series' whole label set instead.
        if self.format == FusedOutputFormat::PlainRows
            && let Some(labels) = &labels
            && !labels.answers_every_tag(&self.tags)
        {
            return false;
        }
        preserves_partition_identity(self.tree.root(), labels.as_ref())
    }

    /// Creates the node, rejecting whatever this node cannot execute or convert.
    ///
    /// `input` produces native raw series frames: the series' encoded key, its finality, its
    /// timestamps and its fields, plus the complete labels when `label_source` is
    /// [`RawLabelSource::Explicit`]. `time_column` and `tags` name the columns of the output, which
    /// is a row table rather than a frame.
    ///
    /// The parameters stay separate because each is a fact its own caller has: the query, the plan
    /// below, the frame's label binding and ordering, the tree, and the three things the output
    /// schema is classified by. A struct over them would be the same list under another name.
    #[allow(clippy::too_many_arguments)]
    pub fn try_new(
        promql: Arc<str>,
        inputs: Vec<(Arc<dyn ExecutionPlan>, RawLabelSource, SeriesOrdering)>,
        tree: Arc<NativeTree>,
        output_schema: SchemaRef,
        time_column: String,
        tags: Vec<String>,
    ) -> DataFusionResult<Self> {
        Self::build(
            promql,
            inputs,
            tree,
            output_schema,
            time_column,
            tags,
            None,
            FusedOutputFormat::PlainRows,
            None,
            false,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn build(
        promql: Arc<str>,
        inputs: Vec<(Arc<dyn ExecutionPlan>, RawLabelSource, SeriesOrdering)>,
        tree: Arc<NativeTree>,
        output_schema: SchemaRef,
        time_column: String,
        tags: Vec<String>,
        metric_name: Option<Arc<str>>,
        format: FusedOutputFormat,
        matching_parallelism: Option<usize>,
        canonical_producer: bool,
    ) -> DataFusionResult<Self> {
        // A partition-local canonical merge is an explicit contract about this node's inputs, so it
        // replaces the tree's own classification rather than being folded into it: the tree's root
        // merge reads across series in general, and only the caller knows that these partitions each
        // hold whole series.
        let locality = if canonical_producer {
            InputLocality::PartitionLocal
        } else {
            input_locality(tree.root())
        };
        if canonical_producer {
            if !matches!(tree.root().expr, NativeExpr::Merge { .. }) {
                return Err(DataFusionError::Plan(
                    "a canonical boundary requires a merge at the tree's root".into(),
                ));
            }
            if matches!(&tree.root().output, NativeType::AggregateState(_)) {
                return Err(DataFusionError::Plan(
                    "a canonical boundary exports series frames, not aggregate state".into(),
                ));
            }
            if format != FusedOutputFormat::SeriesFrame {
                return Err(DataFusionError::Plan(
                    "a canonical merge producer exports a series frame".into(),
                ));
            }
        }
        let (raw_schemas, source_kinds, root_kind) = validate_physical_tree(&tree)?;
        if inputs.len() != raw_schemas.len() {
            return Err(DataFusionError::Plan(format!(
                "FusedSeries physical input count {} does not match its {} raw sources",
                inputs.len(),
                raw_schemas.len()
            )));
        }
        // Building a state proves the runtime executes this tree; drop the validation state now.
        let _ =
            NativeExecutionState::try_new(&tree, Arc::new(UnboundedMemoryPool::default()), None)?;
        let output_series = tree.root().output.samples();
        let scalar_root = matches!(tree.root().output, NativeType::Scalar(_));
        let partial_root = matches!(&tree.root().expr, NativeExpr::Aggregate { op, .. } if op.stage == AggregateStage::Partial);
        if partial_root && format != FusedOutputFormat::SeriesFrame {
            return Err(DataFusionError::Plan(
                "FusedSeries Partial stage requires SeriesFrame output".into(),
            ));
        }
        let frame_schema = if format == FusedOutputFormat::SeriesFrame {
            if inputs.iter().any(|(input, _, _)| {
                matches!(
                    input.properties().boundedness,
                    Boundedness::Unbounded { .. }
                )
            }) {
                return Err(DataFusionError::Plan(
                    "FusedSeries SeriesFrame output requires finite input to publish final series"
                        .into(),
                ));
            }
            let declared = output_frame_schema(&tree, root_kind)?;
            if declared != output_schema {
                return Err(DataFusionError::Plan(format!(
                    "FusedSeriesExec schema does not match: declared {output_schema:?}, expected {declared:?}"
                )));
            }
            true
        } else {
            false
        };
        let classification = if partial_root || frame_schema {
            Vec::new()
        } else if scalar_root {
            let scalar_fields = scalar_root_fields(&output_schema, &tags, &time_column)?;
            classify_output(&output_schema, &scalar_fields, &tags, &time_column, &promql)?
        } else {
            classify_output(
                &output_schema,
                &output_series
                    .ok_or_else(|| {
                        DataFusionError::Plan("FusedSeries output is not samples".into())
                    })?
                    .fields,
                &tags,
                &time_column,
                &promql,
            )?
        };
        let partition_count = inputs.first().map_or(1, |(input, _, _)| {
            input.properties().partitioning.partition_count()
        });
        let window_sources = if raw_schemas.iter().any(|schema| schema.eval_grid.is_some())
            && inputs
                .iter()
                .any(|(input, _, _)| input.properties().partitioning.partition_count() > 1)
        {
            partitioned_window_sources(tree.root())?
                .into_iter()
                .filter(|&index| raw_schemas[index].eval_grid.is_some())
                .collect()
        } else {
            Vec::new()
        };
        for (index, (input, label_source, ordering)) in inputs.iter().enumerate() {
            let count = input.properties().partitioning.partition_count();
            if count == 0 {
                return Err(DataFusionError::Plan(format!(
                    "FusedSeries input {index} has no partitions"
                )));
            }
            if count != partition_count {
                return Err(DataFusionError::Plan(format!(
                    "FusedSeries input {index} has {count} partitions; every source must have the same positive count ({partition_count})"
                )));
            }
            // State is the one input a cross-series tree may read from more than one partition:
            // the router above the producers put every row of a group in exactly one of them, so
            // the `Final` aggregate folds that group's whole contribution where it arrives. Any
            // other global input has no such owner and has to be gathered.
            let state = source_kinds[index] == FusedInputKind::AggregateState;
            if state && count > 1 {
                let (owners, policy) = state_routing(tree.root()).ok_or_else(|| {
                    DataFusionError::Plan(
                        "FusedSeries reads aggregate state but holds no Final aggregate".into(),
                    )
                })?;
                if owners == StateGroup::Single
                    || input
                        .downcast_ref::<SeriesRepartitionExec>()
                        .is_none_or(|router| {
                            router.outputs() != count || router.routing_policy() != &policy
                        })
                {
                    return Err(DataFusionError::Plan(format!(
                        "FusedSeries state input {index} requires a direct owner router with the Final routing policy"
                    )));
                }
            }
            if matches!(locality, InputLocality::SinglePartition) && count != 1 && !state {
                return Err(DataFusionError::Plan(format!(
                    "FusedSeries global evaluated input {index} must have one partition"
                )));
            }
            if let InputLocality::MatchingLocal(policy) = &locality
                && count > 1
                && input
                    .downcast_ref::<SeriesRepartitionExec>()
                    .is_none_or(|router| {
                        router.outputs() != count
                            || router.routing_policy() != &SeriesRouting::Matching(policy.clone())
                    })
            {
                return Err(DataFusionError::Plan(format!(
                    "FusedSeries matching-local input {index} requires a direct matching-key SeriesRepartitionExec with {count} outputs"
                )));
            }
            if window_sources.contains(&index)
                && count > 1
                && input.downcast_ref::<SeriesRepartitionExec>().is_none()
            {
                return Err(DataFusionError::Plan(format!(
                    "FusedSeries partitioned window input {index} requires a direct SeriesRepartitionExec owner router"
                )));
            }
            let declaration = SeriesFrameDeclaration::parse(input.schema().as_ref())
                .map_err(|error| DataFusionError::Plan(error.to_string()))?;
            let actual_ordering = series_frame_ordering(input.schema().as_ref())
                .map_err(|error| DataFusionError::Plan(error.to_string()))?;
            if actual_ordering != *ordering {
                return Err(DataFusionError::Plan(format!(
                    "FusedSeries source {index} supplied ordering does not match its frame declaration"
                )));
            }
            if declaration.content() == FrameContent::Evaluated
                && actual_ordering != SeriesOrdering::Contiguous
            {
                return Err(DataFusionError::Plan(format!(
                    "FusedSeries evaluated source {index} must declare contiguous ordering"
                )));
            }
            let evaluated_global = raw_schemas[index].eval_grid.is_some()
                && matches!(locality, InputLocality::SinglePartition);
            let required_ordering = if evaluated_global || (inputs.len() > 1 && count > 1) {
                SeriesOrdering::Contiguous
            } else {
                *ordering
            };
            if tree
                .root()
                .inputs()
                .iter()
                .filter(|node| node.source_index == index)
                .any(|node| !ordering_satisfies(required_ordering, node.ordering))
            {
                return Err(DataFusionError::Plan(format!(
                    "FusedSeries producer ordering for source {index} does not satisfy every input"
                )));
            }
            ensure_frame_matches_label_source(input.schema().as_ref(), label_source)?;
            let expected_content = match source_kinds[index] {
                FusedInputKind::Raw => FrameContent::Raw,
                FusedInputKind::Evaluated => FrameContent::Evaluated,
                FusedInputKind::AggregateState => FrameContent::AggregateState,
            };
            if declaration.content() != expected_content {
                return Err(DataFusionError::Plan(format!(
                    "FusedSeries source {index} frame content does not match its compiled input"
                )));
            }
            let empty = || {
                Box::pin(RecordBatchStreamAdapter::new(
                    input.schema(),
                    futures::stream::empty(),
                ))
            };
            match source_kinds[index] {
                FusedInputKind::Evaluated => {
                    let _ = unpack_evaluated_series(empty(), Some(raw_schemas[index].clone()))?;
                }
                FusedInputKind::Raw => {
                    unpack_raw_series(empty(), Some(raw_schemas[index].clone()))?;
                }
                FusedInputKind::AggregateState => {
                    let bound = tree
                        .root()
                        .inputs()
                        .into_iter()
                        .find(|bound| bound.source_index == index)
                        .ok_or_else(|| {
                            DataFusionError::Plan(format!(
                                "FusedSeries state source {index} has no bound input"
                            ))
                        })?;
                    let NativeType::AggregateState(state) = &bound.output else {
                        return Err(DataFusionError::Plan(format!(
                            "FusedSeries source {index} is declared aggregate state but its binding is not"
                        )));
                    };
                    let _ = unpack_aggregate_state(
                        empty(),
                        Some(Arc::new(
                            datatypes::series::aggregate_state::AggregateStateSchema::try_new(
                                state.kind,
                                state.components.to_vec(),
                            )
                            .map_err(|error| DataFusionError::Plan(error.to_string()))?,
                        )),
                        Some(raw_schemas[index].clone()),
                    )?;
                }
            }
        }
        let properties = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(output_schema.clone()),
            Partitioning::UnknownPartitioning(partition_count),
            if partial_root || frame_schema {
                // Partial aggregate state and canonical frame series are emitted only after EOF.
                EmissionType::Final
            } else {
                // A frame's identities, and every other output, are emitted while the input is
                // still arriving, so the node's emission type is the input's.
                inputs.first().map_or(EmissionType::Final, |(input, _, _)| {
                    input.properties().emission_type
                })
            },
            inputs
                .first()
                .map_or(Boundedness::Bounded, |(input, _, _)| {
                    input.properties().boundedness
                }),
        ));
        let metric = Arc::new(ExecutionPlanMetricsSet::new());
        register_tree_metric(&tree, &metric);
        let own_metrics = metric.clone_inner();
        Ok(Self {
            promql,
            tree,
            series_schemas: raw_schemas,
            source_kinds,
            inputs,
            classification: classification.into(),
            time_column,
            tags: tags.into(),
            metric_name,
            output_schema,
            duplicate_evidence: Mutex::new(EvidenceClaims {
                evidence: None,
                claimed: Vec::new(),
            }),
            metric,
            own_metrics,
            properties,
            format,
            matching_parallelism,
            canonical_producer,
        })
    }

    /// The name this node is shown under.
    pub const fn name() -> &'static str {
        "FusedSeriesExec"
    }

    /// The figures the tree this node runs recorded, keyed by the path each node registered under.
    fn node_metrics(&self) -> NodeMetricsSnapshot {
        NodeMetricsSnapshot::read(&self.metric)
    }

    /// Every registration this node's tree made, exactly as it was registered.
    ///
    /// [`Self::metrics`] leaves these out because a flat set cannot say which node recorded what;
    /// this is the same set unfiltered, for a reader that keys by name - the names are
    /// `native.<path>.<metric>` (see [`crate::native::metrics`]).
    pub fn node_metric_set(&self) -> MetricsSet {
        self.metric.clone_inner()
    }
}

#[cfg(feature = "test-utils")]
pub fn is_canonical_producer_exec(plan: &dyn ExecutionPlan) -> bool {
    plan.downcast_ref::<FusedSeriesExec>()
        .is_some_and(|fused| fused.canonical_producer)
}

impl std::fmt::Debug for FusedSeriesExec {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.debug_struct("FusedSeriesExec").finish()
    }
}

impl DisplayAs for FusedSeriesExec {
    /// The compiled tree, one line per node.
    ///
    /// Each node's own figures are read from the metrics this node registered, so a statement that
    /// never ran - every plain `EXPLAIN`, verbose included - draws the tree without them. That is
    /// the whole difference between `EXPLAIN` and `ANALYZE` here: nothing switches it on.
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut Formatter) -> fmt::Result {
        write!(f, "FusedSeriesExec")?;
        // On the operator's own line, where the logical node also puts it: a second line would read
        // as another node beside the tree this one draws.
        if self.format == FusedOutputFormat::SeriesFrame {
            write!(f, ": (output: series_frame)")?;
        }
        write!(
            f,
            "\nnative_tree=[\n{}\n]",
            self.tree.display_with(&self.node_metrics())
        )
    }
}

impl ExecutionPlan for FusedSeriesExec {
    fn name(&self) -> &str {
        Self::name()
    }

    /// The metrics this node records itself, which is none of its tree's.
    ///
    /// A [`MetricsSet`] is a flat, name-keyed bag: reporting the tree's figures through it would
    /// attribute every node's figures to this node, because the reader cannot tell them apart. Each
    /// node reports its own on its own line instead - and, as data, through the tree this node
    /// registers as [`NativeTreeMetric`] - so they are left out here and this node reports only what
    /// an operator of its own would add.
    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.own_metrics.clone())
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    /// No optimizer exchange is requested here: evaluated-input partition counts and window owner
    /// routing are normalized explicitly while constructing the physical plan. Raw-input layout is
    /// left to its existing execution path.
    fn input_distribution_requirements(&self) -> InputDistributionRequirements {
        InputDistributionRequirements::new(
            self.inputs
                .iter()
                .map(|(_, _, _)| Distribution::UnspecifiedDistribution)
                .collect(),
        )
    }

    /// Splitting the input further would not help: a second partition is a second set of series
    /// answered by a second tree, which this node already runs, and raising the count is what an
    /// optimizer does by adding a round-robin exchange that reorders nothing it can rely on.
    fn benefits_from_input_partitioning(&self) -> Vec<bool> {
        vec![false; self.inputs.len()]
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        self.inputs.iter().map(|(input, _, _)| input).collect()
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> DataFusionResult<TreeNodeRecursion>,
    ) -> DataFusionResult<TreeNodeRecursion> {
        // The tree's operands are bound inside it; this node owns no expression of its own.
        Ok(TreeNodeRecursion::Continue)
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
        if children.len() != self.inputs.len() {
            return Err(DataFusionError::Plan(format!(
                "FusedSeriesExec requires {} children, got {}",
                self.inputs.len(),
                children.len()
            )));
        }
        let children = children
            .into_iter()
            .zip(&self.inputs)
            .map(|(child, (_, label_source, ordering))| (child, label_source.clone(), *ordering))
            .collect();
        // Rebuilt rather than patched: the new child's schema is what the frame is validated
        // against, so a child that changed shape is refused instead of decoded with a stale layout.
        Ok(Arc::new(Self::build(
            Arc::clone(&self.promql),
            children,
            Arc::clone(&self.tree),
            self.output_schema.clone(),
            self.time_column.clone(),
            self.tags.to_vec(),
            self.metric_name.clone(),
            self.format,
            self.matching_parallelism,
            self.canonical_producer,
        )?))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> DataFusionResult<SendableRecordBatchStream> {
        let FusedExecution { stream, state } = self.output_stream(partition, context)?;
        match (self.format, state) {
            (FusedOutputFormat::SeriesFrame, Some(state)) => {
                let source: SendableStateSeriesStream = Box::pin(FusedStateStream {
                    source: stream,
                    pending: Vec::new().into_iter(),
                    reservation: None,
                });
                Ok(pack_aggregate_state(source, state.declared, state.series)?)
            }
            (FusedOutputFormat::SeriesFrame, None) => {
                let schema = evaluated_output(&self.tree)?;
                let source: SendableEvaluatedSeriesStream =
                    Box::pin(FusedEvaluatedStream { source: stream });
                Ok(pack_evaluated_series(source, schema)?)
            }
            // A row table is the query's answer, not a publication another native operator reads.
            (FusedOutputFormat::PlainRows, _) => Ok(Box::pin(stream)),
        }
    }
}

impl SeriesExecutionPlan for FusedSeriesExec {
    fn as_any(&self) -> &dyn Any {
        self
    }

    /// One partition's tree, handed over as the chunks a native consumer reads.
    ///
    /// The same execution the frame entry point runs, without the encode: the evaluated values the
    /// tree settled, each with the finality the packer would have given it, or - for a `Partial`
    /// root - the groups it folded, handed over exactly as its own aggregate produced them.
    fn execute_series(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> DataFusionResult<SendableSeriesStream> {
        if self.format != FusedOutputFormat::SeriesFrame {
            return Err(DataFusionError::Execution(format!(
                "FusedSeries partition {partition} answers a row table, which is read as rows"
            )));
        }
        let FusedExecution { stream, state } = self.output_stream(partition, context)?;
        match state {
            Some(state) => Ok(Box::pin(FusedStateChunks {
                source: stream,
                declared: state.binding,
                pending: Vec::new().into_iter(),
            })),
            None => {
                let source: SendableEvaluatedSeriesStream =
                    Box::pin(FusedEvaluatedStream { source: stream });
                Ok(Box::pin(FusedEvaluatedChunks { source }))
            }
        }
    }
}

impl FusedSeriesExec {
    /// Whether this node's output is a publication another native operator can read in process.
    ///
    /// A `SeriesFrame` - of values or of exported state - is one. The plain row table this node
    /// answers a statement with is not: rows are the query's answer, and `execute` hands them out.
    pub fn hands_over_series(&self) -> bool {
        self.format == FusedOutputFormat::SeriesFrame
    }

    /// One partition's execution, before it is put in the form a consumer asked for.
    ///
    /// Both entry points start here, so the tree, its input and the evidence one execution claims are
    /// built once and the same way; they differ only in what they do with what the tree produced.
    fn output_stream(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> DataFusionResult<FusedExecution> {
        if partition >= self.properties.partitioning.partition_count() {
            return Err(DataFusionError::Execution(
                "FusedSeries output partition is out of range".into(),
            ));
        }
        let partitions = self.properties.partitioning.partition_count();
        let needs_evidence = partitions > 1 && native_tree_has_vector_binary(self.tree.root());
        let evidence = if needs_evidence {
            Some(claim_evidence(
                &self.duplicate_evidence,
                partition,
                partitions,
                &context.runtime_env().memory_pool,
            )?)
        } else {
            None
        };
        let mut claim = evidence.as_ref().map(|evidence| EvidenceClaim {
            evidence: Arc::clone(evidence),
            active: true,
        });
        // The canonical pass decided where a merge belongs from the labels the binding names; the
        // execution judges the collection it performs by the same fact, so an already-streaming
        // window is not turned into a collecting one here.
        let sources = SourceFacts::uniform(
            self.tags.to_vec(),
            self.metric_name.clone(),
            self.series_schemas.len(),
        );
        let mut state = match NativeExecutionState::try_new_with_sources(
            &self.tree,
            Arc::clone(&context.runtime_env().memory_pool),
            evidence.clone(),
            &sources,
        ) {
            Ok(state) => state,
            Err(error) => {
                if let Some(claim) = &mut claim {
                    claim.abort();
                }
                return Err(error);
            }
        };
        // The planner registers the query's collector in the session's `ConfigOptions.extensions`
        // rather than the separate `SessionConfig` container, so it is read from where it was
        // written. The HTTP entry point holds a strong reference to that same collector for the life
        // of the response; a query without one - an internal execution, or a caller that never
        // asked for annotations - simply records nothing.
        if let Some(collector) = context
            .session_config()
            .options()
            .extensions
            .get::<PromqlAnnotationCollector>()
        {
            state.set_annotations(Some(collector.clone()));
        }
        state.register_metrics(&self.metric, partition);
        let mut streams: Vec<futures::stream::BoxStream<'static, Result<FusedFeed, BoxedError>>> =
            Vec::new();
        let bound_inputs = self.tree.root().inputs();
        for (source, (input, _, ordering)) in self.inputs.iter().enumerate() {
            let kind = self.source_kinds[source];
            // One input, one answer, asked of the input itself: an operator that can hand its
            // chunks over is asked for them, and everything else is asked for its frames. Asking
            // the input is what makes the two paths one decision - calling `execute_series` *is*
            // the statement that this input is read in process - and it is asked of every content
            // alike, aggregate state included.
            if let Some(series_plan) = series_execution_plan(input.as_ref()) {
                let chunks = series_plan.execute_series(partition, Arc::clone(&context))?;
                let chunks = checked_series_stream(chunks, *ordering);
                // What the frame path would compare a state publication against before it folds a
                // row of it: the series layout this node binds, and - per row, inside
                // `in_process_feed` - the state layout this node's aggregate declared.
                let state = match kind {
                    FusedInputKind::AggregateState => {
                        Some(state_binding_of(&bound_inputs, source)?)
                    }
                    FusedInputKind::Raw | FusedInputKind::Evaluated => None,
                };
                let series = Arc::clone(&self.series_schemas[source]);
                streams.push(
                    chunks
                        .map(move |item| {
                            item.and_then(|chunk| {
                                in_process_feed(source, kind, &series, state.as_ref(), chunk)
                            })
                        })
                        .boxed(),
                );
                continue;
            }
            let frames = input.execute(partition, Arc::clone(&context))?;
            match kind {
                FusedInputKind::Evaluated => {
                    let decoded = unpack_evaluated_series(
                        frames,
                        Some(Arc::clone(&self.series_schemas[source])),
                    )?;
                    streams.push(
                        decoded
                            .map(move |item| {
                                item.map(|(series, is_last)| FusedFeed {
                                    source,
                                    charge: None,
                                    chunk: FusedChunk::Evaluated(EvaluatedChunk {
                                        series,
                                        is_last,
                                    }),
                                })
                            })
                            .boxed(),
                    );
                }
                FusedInputKind::AggregateState => {
                    let binding = state_binding_of(&bound_inputs, source)?;
                    let declared = Arc::new(
                        datatypes::series::aggregate_state::AggregateStateSchema::try_new(
                            binding.kind,
                            binding.components.to_vec(),
                        )
                        .map_err(|error| DataFusionError::Plan(error.to_string()))?,
                    );
                    let decoded = unpack_aggregate_state(
                        frames,
                        Some(declared.clone()),
                        Some(Arc::clone(&self.series_schemas[source])),
                    )?;
                    streams.push(
                        decoded
                            .map(move |item| match item {
                                Ok(row) => state_row_from_frame_row(row, &binding)
                                    .map(|row| FusedFeed {
                                        source,
                                        charge: None,
                                        chunk: FusedChunk::State(StateChunk::Row(row)),
                                    })
                                    .map_err(|error| {
                                        BoxedError::new(common_query::error::Error::from(error))
                                    }),
                                Err(error) => Err(error),
                            })
                            .boxed(),
                    );
                }
                FusedInputKind::Raw => {
                    let raw =
                        unpack_raw_series(frames, Some(Arc::clone(&self.series_schemas[source])))?;
                    let raw = materialize_raw_labels(raw)
                        .map_err(|error| DataFusionError::External(Box::new(error)))?;
                    streams.push(
                        raw.map(move |item| {
                            item.map(|chunk| FusedFeed {
                                source,
                                charge: None,
                                chunk: FusedChunk::Raw(chunk),
                            })
                        })
                        .boxed(),
                    );
                }
            }
        }
        let input_ids = (0..self.series_schemas.len())
            .map(|source| state.input_ids(source).collect())
            .collect();
        // One reading of the root decides both the mode and its binding, so the mode cannot
        // disagree with its binding: a Partial root without state output is a plan error.
        let state_binding = match (&self.tree.root().expr, &self.tree.root().output) {
            (NativeExpr::Aggregate { op, .. }, NativeType::AggregateState(binding))
                if op.stage == AggregateStage::Partial =>
            {
                Some(Arc::clone(binding))
            }
            (NativeExpr::Aggregate { op, .. }, _) if op.stage == AggregateStage::Partial => {
                return Err(DataFusionError::Plan(
                    "FusedSeries Partial root must produce aggregate state".into(),
                ));
            }
            _ => None,
        };
        let state_mode = state_binding.is_some();
        let state_schema = state_binding
            .as_ref()
            .map(|binding| {
                datatypes::series::aggregate_state::AggregateStateSchema::try_new(
                    binding.kind,
                    binding.components.to_vec(),
                )
                .map(Arc::new)
                .map_err(|error| DataFusionError::Plan(error.to_string()))
            })
            .transpose()?;
        let mut executor = NativeExecutor::new(state);
        let inputs = if streams.is_empty() {
            executor.end_of_input()?;
            None
        } else {
            Some(futures::stream::select_all(streams))
        };
        // A frame is encoded from the tree's own evaluated output, and only when the node answers
        // values rather than state: partial state is a third output the format does not reach.
        let frame_mode = self.format == FusedOutputFormat::SeriesFrame && !state_mode;
        let stream = FusedSeriesStream {
            inputs,
            executor: Some(executor),
            input_ids,
            classification: Arc::clone(&self.classification),
            tags: Arc::clone(&self.tags),
            output_schema: self.output_schema.clone(),
            state_mode,
            frame_mode,
            ready: VecDeque::new(),
            done: false,
            duplicate_evidence: evidence,
            evidence_completed: false,
            evidence_claim: claim,
        };
        Ok(FusedExecution {
            state: state_binding.as_ref().map(|binding| FusedStateOutput {
                declared: state_schema
                    .clone()
                    .expect("a binding declares a frame state layout"),
                binding: Arc::clone(binding),
                series: Arc::new(SeriesSchema {
                    fields: binding.accumulators.clone(),
                    eval_grid: Some(Arc::clone(&binding.grid)),
                }),
            }),
            stream,
        })
    }
}

impl Drop for FusedSeriesStream {
    fn drop(&mut self) {
        if !self.evidence_completed
            && let Some(claim) = &mut self.evidence_claim
        {
            claim.abort();
        }
    }
}

/// Converts one evaluated chunk into one output batch.
///
/// The time column is the absolute grid positions the chunk carries, missing samples are nulls and
/// ordinary NaN stays a value.
pub(crate) fn series_to_record_batch(
    classification: &[OutputColumn],
    tags: &[String],
    output_schema: &SchemaRef,
    chunk: &EvaluatedChunk,
) -> DataFusionResult<RecordBatch> {
    let series = &chunk.series;
    // A chunk that forms one run is read from its range, which lends the grid's buffers and so
    // allocates nothing. A chunk whose rows form several runs has no single range to read
    // ([`EvaluatedChunk::range`] answers `None` for it), and the positions between its runs are
    // holes rather than rows: the axis is walked for its carried rows instead, which is the one
    // traversal that visits exactly those.
    let timestamps = match chunk.range() {
        Some(range) => range.timestamps(),
        None => series
            .time
            .timestamps()
            .map(|timestamps| ScalarBuffer::from(timestamps.into_owned())),
    }
    .map_err(|error| DataFusionError::Execution(error.to_string()))?;
    let rows = timestamps.len();
    let mut columns: Vec<ArrayRef> = Vec::with_capacity(classification.len());
    for (position, column) in classification.iter().enumerate() {
        match column {
            OutputColumn::Time => columns.push(Arc::new(TimestampMillisecondArray::new(
                timestamps.clone(),
                None,
            ))),
            OutputColumn::Field { index, kind } => {
                let samples = series.fields.get(*index).ok_or_else(|| {
                    DataFusionError::Execution(format!(
                        "evaluated series has no field at index {index}"
                    ))
                })?;
                if samples.len() != rows {
                    return Err(DataFusionError::Execution(format!(
                        "evaluated series field {index} has {} rows, time axis has {rows}",
                        samples.len()
                    )));
                }
                columns.push(field_column(samples, *kind)?);
            }
            OutputColumn::Tag(index) => {
                // `__name__` resolves to the metric name, every other tag through the label set.
                let name = tags.get(*index).ok_or_else(|| {
                    DataFusionError::Execution(format!(
                        "output column {position} declares unavailable tag {index}"
                    ))
                })?;
                let value = series.metric.get(name);
                columns.push(Arc::new(StringArray::from(vec![value; rows])));
            }
        }
    }
    Ok(RecordBatch::try_new(output_schema.clone(), columns)?)
}

/// Converts one evaluated series field into the column `kind` names.
///
/// Dense float samples are reused as they are: the array already carries exactly the right nulls
/// and keeps NaN a value, so copying it through `Samples::iter()` would only cost an allocation
/// and a re-encode. Histograms are gathered into the canonical struct column, one payload per row
/// and null where the grid point has no sample.
fn field_column(samples: &Samples, kind: FieldKind) -> DataFusionResult<ArrayRef> {
    match kind {
        FieldKind::Float => float_column(samples),
        FieldKind::Histogram => histogram_column(samples),
    }
}

fn float_column(samples: &Samples) -> DataFusionResult<ArrayRef> {
    match samples.dense() {
        Some(DenseSamplesRef::Float(values)) => Ok(Arc::new(values.clone())),
        Some(DenseSamplesRef::Histogram(_)) | Some(DenseSamplesRef::Mixed(_)) => {
            Err(DataFusionError::Execution(
                "a Float64 output column cannot carry histogram samples".into(),
            ))
        }
        None => {
            let values = samples
                .iter()
                .map(|sample| match sample {
                    SampleRef::Float(value) => Ok(Some(value)),
                    SampleRef::Missing => Ok(None),
                    SampleRef::Histogram(_) => Err(DataFusionError::Execution(
                        "a Float64 output column cannot carry histogram samples".into(),
                    )),
                })
                .collect::<DataFusionResult<Vec<_>>>()?;
            Ok(Arc::new(Float64Array::from(values)))
        }
    }
}

/// One chunk a child handed over, in the form the child's frame declared it in.
#[derive(Debug)]
enum FusedChunk {
    /// Raw samples: one scan series, with its own timestamps.
    Raw(RawSeriesChunk),
    /// Values a producer already evaluated on the grid the frame declares.
    Evaluated(EvaluatedChunk),
    /// Aggregate state decoded from a declared state frame.
    State(StateChunk),
}

/// One partition's execution: the tree's own output, and its state layout when it exports state.
struct FusedExecution {
    /// The tree's output, which a consumer reads as values, as state, or as rows.
    stream: FusedSeriesStream,
    /// What a `Partial` root exports.
    state: Option<FusedStateOutput>,
}

/// The aggregate state a `Partial` root exports.
struct FusedStateOutput {
    /// The layout as the frame path declares it, which is what the packer takes.
    declared: Arc<datatypes::series::aggregate_state::AggregateStateSchema>,
    /// The same layout as the tree's binding, which is what a handed-over chunk names.
    binding: Arc<AggregateStateSchema>,
    /// The series schema the export is of.
    series: Arc<SeriesSchema>,
}

/// One chunk and the source index it belongs to, and what the producer charged it to.
///
/// The charge is held for as long as this value is: it is dropped once the chunk has been pushed
/// into the tree, which is the point where the executor's copy of the values is its own and the
/// producer's accounting of them is over. A framed input has no charge here - its charge lives in
/// the packer's handoff - so the field is empty on that path and nothing changes for it.
struct FusedFeed {
    source: usize,
    chunk: FusedChunk,
    charge: Option<SeriesCharge>,
}

/// One chunk a native input handed over, as the form this node's runtime reads that source in.
///
/// The variant has to be the one the tree bound the source to: a source compiled as raw samples
/// cannot be read as evaluated values, and treating one as the other would misread the plan rather
/// than merely slow it down, so a mismatch is reported.
fn in_process_feed(
    source: usize,
    kind: FusedInputKind,
    series: &Arc<SeriesSchema>,
    state: Option<&Arc<AggregateStateSchema>>,
    handed: HandedSeriesChunk,
) -> Result<FusedFeed, BoxedError> {
    let (chunk, charge) = handed.into_parts();
    let chunk = match (kind, chunk) {
        (FusedInputKind::Raw, SeriesChunk::Raw(chunk)) => FusedChunk::Raw(chunk),
        (FusedInputKind::Evaluated, SeriesChunk::Evaluated(chunk)) => FusedChunk::Evaluated(chunk),
        (FusedInputKind::AggregateState, SeriesChunk::State(chunk)) => {
            let Some(binding) = state else {
                return Err(failed(format!(
                    "FusedSeries state source {source} binds no aggregate state"
                )));
            };
            // The two checks the frame path makes before it folds state, on the same two properties:
            // the state layout the export was declared on is the kind and component layout this
            // node's aggregate declared, and the series it was exported on is the series this node
            // binds. After them the chunk travels as it is - a `Final` merges the groups a producer
            // folded exactly as it merges the row a frame decodes to.
            match &chunk {
                StateChunk::Row(row) => {
                    if row.kind != binding.kind
                        || row.fields.components() != binding.components.as_ref()
                    {
                        return Err(failed(format!(
                            "FusedSeries state source {source} was handed {:?} state, not the {:?} \
                             state it binds",
                            row.kind, binding.kind
                        )));
                    }
                }
                StateChunk::Series { state_schema, .. } => {
                    if state_schema.kind != binding.kind
                        || state_schema.components.as_ref() != binding.components.as_ref()
                    {
                        return Err(failed(format!(
                            "FusedSeries state source {source} was handed {:?} state, not the {:?} \
                             state it binds",
                            state_schema.kind, binding.kind
                        )));
                    }
                    let declared = SeriesSchema {
                        fields: state_schema.accumulators.clone(),
                        eval_grid: Some(Arc::clone(&state_schema.grid)),
                    };
                    ensure_declared_series(&declared, series, source)?;
                }
            }
            FusedChunk::State(chunk)
        }
        (kind, chunk) => {
            return Err(failed(format!(
                "FusedSeries source {source} is bound to {kind:?} but its operator handed over \
                 {chunk:?}"
            )));
        }
    };
    Ok(FusedFeed {
        source,
        chunk,
        charge,
    })
}

/// The aggregate-state binding `source` was compiled with.
///
/// Both entry points read it from the same place, so a source declared aggregate state is folded
/// against the layout its tree declared whether its operator published frames or rows.
fn state_binding_of(
    inputs: &[&BoundInput],
    source: usize,
) -> DataFusionResult<Arc<AggregateStateSchema>> {
    let bound = inputs
        .iter()
        .find(|bound| bound.source_index == source)
        .ok_or_else(|| {
            DataFusionError::Plan(format!(
                "FusedSeries state source {source} has no bound input"
            ))
        })?;
    let NativeType::AggregateState(binding) = bound.output.clone() else {
        return Err(DataFusionError::Plan(format!(
            "FusedSeries source {source} is declared aggregate state but its binding is not"
        )));
    };
    Ok(binding)
}

/// `declared` is the series layout `expected` binds, as `unpack_aggregate_state` checks it.
///
/// A frame says which series its state is of in its declaration; a chunk carries that declaration's
/// series schema instead, so the check the decoder makes on the frame is made here on the same two
/// properties: the field names in order, and the evaluation grid.
fn ensure_declared_series(
    declared: &SeriesSchema,
    expected: &SeriesSchema,
    source: usize,
) -> Result<(), BoxedError> {
    let same_fields = expected.fields.len() == declared.fields.len()
        && expected
            .fields
            .iter()
            .zip(declared.fields.iter())
            .all(|(left, right)| left.name == right.name);
    let same_grid = expected.eval_grid.as_ref().map(|grid| grid.spec())
        == declared.eval_grid.as_ref().map(|grid| grid.spec());
    if same_fields && same_grid {
        return Ok(());
    }
    Err(failed(format!(
        "FusedSeries source {source} was handed state of a series layout it does not bind"
    )))
}

/// A failure in the handover's own error type.
fn failed(reason: String) -> BoxedError {
    BoxedError::new(common_query::error::Error::from(
        DataFusionError::Execution(reason),
    ))
}

/// The native histogram column of one evaluated field.
///
/// The column is the canonical native-histogram struct - the layout the Prometheus response reads
/// and the one every classic histogram kernel already emits - built by the same encoder those
/// kernels use. A row whose grid point has no sample is null.
fn histogram_column(samples: &Samples) -> DataFusionResult<ArrayRef> {
    let mut values: Vec<Option<NativeHistogram>> = Vec::with_capacity(samples.len());
    for sample in samples.iter() {
        match sample {
            SampleRef::Histogram(view) => values.push(Some(canonical_histogram(&view))),
            SampleRef::Missing => values.push(None),
            SampleRef::Float(_) => {
                return Err(DataFusionError::Execution(
                    "a native histogram output column cannot carry float samples".into(),
                ));
            }
        }
    }
    Ok(build_histogram_array(&values))
}

/// One evaluated histogram in the canonical query-time form.
///
/// A [`HistogramView`] borrows spans and buckets out of a shared table; the canonical form owns
/// them, which is what the output column holds.
fn canonical_histogram(view: &HistogramView<'_>) -> NativeHistogram {
    let span = |side: &BucketSideView<'_>| {
        side.span_offsets
            .iter()
            .copied()
            .zip(side.span_lengths.iter().copied())
            .map(|(offset, length)| Span { offset, length })
            .collect::<Vec<_>>()
    };
    NativeHistogram {
        schema: view.schema,
        zero_threshold: view.zero_threshold,
        sum: view.sum,
        reset_hint: view.reset_hint,
        start_timestamp: view.start_timestamp,
        custom_values: view.custom_values.to_vec(),
        positive_spans: span(&view.positive),
        negative_spans: span(&view.negative),
        count: view.count,
        zero_count: view.zero_count,
        positive_buckets: view.positive.buckets.to_vec(),
        negative_buckets: view.negative.buckets.to_vec(),
    }
}

/// The batches one execution of [`FusedSeriesExec`] yields.
pub struct FusedSeriesStream {
    /// Every input partition, read concurrently, or `None` once they all ended.
    ///
    /// Each decoder holds its current batch, decoded chunks and upstream source. Dropping this on
    /// error releases them even if the consumer keeps the terminated stream; a partition read on a
    /// spawned task is released once its runtime cancels the task, not by the time this returns.
    inputs: Option<SelectAll<futures::stream::BoxStream<'static, Result<FusedFeed, BoxedError>>>>,
    /// The execution of this node's tree, or `None` once it has been closed.
    executor: Option<NativeExecutor>,
    /// Runtime input IDs for each source index.
    input_ids: Vec<Vec<InputId>>,
    /// Where each output column comes from.
    classification: Arc<[OutputColumn]>,
    /// The tag column names, indexed by `OutputColumn::Tag`.
    tags: Arc<[String]>,
    /// The schema of every batch this stream yields.
    output_schema: SchemaRef,
    /// Whether the root exports aggregate-state chunks.
    state_mode: bool,
    /// Whether output is a declared SeriesFrame rather than rows.
    frame_mode: bool,
    /// The batches the executor settled since the last poll of the input.
    ready: VecDeque<RecordBatch>,
    /// Whether the input ended and everything it settled has been handed out.
    done: bool,
    duplicate_evidence: Option<Arc<DuplicateEvidence>>,
    evidence_completed: bool,
    evidence_claim: Option<EvidenceClaim>,
}

struct EvidenceClaim {
    evidence: Arc<DuplicateEvidence>,
    active: bool,
}

impl EvidenceClaim {
    fn abort(&mut self) {
        if self.active {
            self.evidence.abort();
            self.active = false;
        }
    }
    fn complete(&mut self) -> bool {
        if self.active {
            self.active = false;
            self.evidence.complete()
        } else {
            false
        }
    }
}

impl Drop for EvidenceClaim {
    fn drop(&mut self) {
        self.abort();
    }
}

impl FusedSeriesStream {
    /// Hands one raw chunk over and queues what it settled.
    fn push(&mut self, feed: FusedFeed) -> DataFusionResult<()> {
        let FusedFeed {
            source,
            chunk,
            charge,
        } = feed;
        // What the producer charged this chunk is released when this call returns. That is the
        // whole point of holding it here rather than in the handover stream: the tree reads the
        // chunk below, so the reservation covers the bytes for as long as they are read and not one
        // poll less - and the copy the executor keeps, when it keeps one, is accounted by the tree.
        let _charge = charge;
        let Some(executor) = self.executor.as_mut() else {
            return Err(DataFusionError::Execution(
                "FusedSeriesExec stream pushed a chunk after its execution closed".to_string(),
            ));
        };
        let input_ids = self.input_ids.get(source).ok_or_else(|| {
            DataFusionError::Execution(format!(
                "FusedSeries has no runtime input IDs for source {source}"
            ))
        })?;
        // One source feeding several runtime inputs hands each the same value, cloned per input,
        // which is what the base route does. One runtime input is the common shape and needs no
        // copy: the chunk moves into it. A producer's state batch carries the charge for its whole
        // payload, so it is never bound to several inputs -- and it stays refused either way.
        if let [input_id] = input_ids.as_slice() {
            match chunk {
                FusedChunk::Raw(value) => executor.push_raw(*input_id, value)?,
                FusedChunk::Evaluated(value) => executor.push_evaluated(*input_id, value)?,
                FusedChunk::State(chunk) => executor.push_state(*input_id, chunk)?,
            }
        } else {
            let chunk = Some(chunk);
            for input_id in input_ids {
                match chunk.as_ref().expect("the feed is read at most twice") {
                    FusedChunk::Raw(value) => executor.push_raw(*input_id, value.clone())?,
                    FusedChunk::Evaluated(value) => {
                        executor.push_evaluated(*input_id, value.clone())?
                    }
                    FusedChunk::State(StateChunk::Row(row)) => {
                        executor.push_state(*input_id, StateChunk::Row(row.clone()))?
                    }
                    FusedChunk::State(StateChunk::Series { .. }) => {
                        return Err(DataFusionError::Execution(
                            "one producer state batch cannot feed several runtime inputs"
                                .to_string(),
                        ));
                    }
                }
            }
        }
        if self.frame_mode || self.state_mode {
            Ok(())
        } else {
            let mut settled = Vec::new();
            while let Some(chunk) = executor.next_chunk()? {
                settled.push(chunk);
            }
            for chunk in settled {
                self.convert_rows(chunk)?;
            }
            Ok(())
        }
    }

    /// Ends the input, so the tree settles what it was holding.
    ///
    /// `finish()` would be the same thing plus a drain, but the drain collects: it holds the whole
    /// answer in a `Vec` before anything is handed out, so a tree that answers many chunks after its
    /// input ends would sit on all of them while the consumer waits for the first. Only the input is
    /// ended here, and the answers are pulled one per call below, so each chunk leaves as the tree
    /// settles it and what has not been pulled yet stays charged to the node holding it.
    fn close_input(&mut self) -> DataFusionResult<()> {
        match self.executor.as_mut() {
            Some(executor) => executor.end_of_input(),
            // Every answer was pulled and the execution closed itself.
            None => Ok(()),
        }
    }

    /// Pulls the next answer the tree settles after its input ended, or `None` when it has none.
    ///
    /// One chunk per call is what keeps this a stream: collecting them first would hold the whole
    /// answer while the consumer waits for the first, and would charge the pool for all of it at
    /// once. `None` is also when the execution closes and returns its reservations, so it is
    /// dropped here rather than staying alive until the stream is.
    fn pull_one(&mut self) -> DataFusionResult<Option<EvaluatedChunk>> {
        if self.state_mode {
            return Ok(None);
        }
        let Some(executor) = self.executor.as_mut() else {
            return Ok(None);
        };
        match executor.next_chunk() {
            Ok(Some(chunk)) => Ok(Some(chunk)),
            Ok(None) => {
                self.executor = None;
                Ok(None)
            }
            Err(error) => Err(error),
        }
    }

    /// Ends the stream in an error, releasing the execution and the inputs.
    ///
    /// An ordinary drop of the stream releases all of this as well, so this is not about the last
    /// release: it is about a consumer that keeps the terminated stream, which would otherwise
    /// hold the evaluator, the decoder's held batch and chunks, and the plan upstream of it.
    fn fail(&mut self) {
        self.done = true;
        if !self.evidence_completed {
            if let Some(claim) = &mut self.evidence_claim {
                claim.abort();
            }
            self.evidence_completed = true;
        }
        self.executor = None;
        self.inputs = None;
        // This reservation belongs only to this execution. Release it even if the consumer keeps
        // the failed stream and the plan alive.
        // A batch queued before the error was settled by a run that has now stopped.
        self.ready.clear();
    }

    /// Converts one settled chunk into a row batch. Evaluated frames leave this driver as chunks.
    fn convert_rows(&mut self, chunk: EvaluatedChunk) -> DataFusionResult<()> {
        let batch = series_to_record_batch(
            &self.classification,
            &self.tags,
            &self.output_schema,
            &chunk,
        )?;
        self.ready.push_back(batch);
        Ok(())
    }
}

enum FusedOutput {
    Rows(RecordBatch),
    Evaluated(EvaluatedChunk),
    /// Aggregate state decoded from a declared state frame.
    State(StateChunk),
}

impl FusedSeriesStream {
    fn poll_output(&mut self, cx: &mut Context<'_>) -> Poll<Option<DataFusionResult<FusedOutput>>> {
        for _ in 0..POLL_BUDGET {
            if let Some(batch) = self.ready.pop_front() {
                return Poll::Ready(Some(Ok(FusedOutput::Rows(batch))));
            }
            if self.state_mode && !self.done {
                match self
                    .executor
                    .as_mut()
                    .map_or(Ok(None), NativeExecutor::next_state)
                {
                    Ok(Some(chunk)) => return Poll::Ready(Some(Ok(FusedOutput::State(chunk)))),
                    Ok(None) if self.inputs.is_none() => self.executor = None,
                    Ok(None) => {}
                    Err(error) => {
                        self.fail();
                        return Poll::Ready(Some(Err(error)));
                    }
                }
            }
            if self.frame_mode && !self.done {
                match self
                    .executor
                    .as_mut()
                    .map_or(Ok(None), NativeExecutor::next_chunk)
                {
                    Ok(Some(chunk)) => return Poll::Ready(Some(Ok(FusedOutput::Evaluated(chunk)))),
                    Ok(None) if self.inputs.is_none() => self.executor = None,
                    Ok(None) => {}
                    Err(error) => {
                        self.fail();
                        return Poll::Ready(Some(Err(error)));
                    }
                }
            }
            if self.done {
                return Poll::Ready(None);
            }
            let Some(inputs) = self.inputs.as_mut() else {
                match self.pull_one() {
                    Ok(Some(chunk)) if self.frame_mode => {
                        return Poll::Ready(Some(Ok(FusedOutput::Evaluated(chunk))));
                    }
                    Ok(Some(chunk)) => {
                        if let Err(error) = self.convert_rows(chunk) {
                            self.fail();
                            return Poll::Ready(Some(Err(error)));
                        }
                    }
                    Ok(None) => {
                        self.done = true;
                        if self
                            .evidence_claim
                            .as_mut()
                            .is_some_and(EvidenceClaim::complete)
                            && let Some(candidate) = self
                                .duplicate_evidence
                                .as_ref()
                                .and_then(|evidence| evidence.take_verdict())
                        {
                            self.fail();
                            return Poll::Ready(Some(Err(DataFusionError::Execution(
                                candidate.message(),
                            ))));
                        }
                        self.evidence_completed = true;
                        continue;
                    }
                    Err(error) => {
                        self.fail();
                        return Poll::Ready(Some(Err(error)));
                    }
                }
                continue;
            };
            match Pin::new(inputs).poll_next(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(None) => {
                    self.inputs = None;
                    if let Err(error) = self.close_input() {
                        self.fail();
                        return Poll::Ready(Some(Err(error)));
                    }
                }
                Poll::Ready(Some(Err(error))) => {
                    self.fail();
                    return Poll::Ready(Some(Err(DataFusionError::External(Box::new(error)))));
                }
                Poll::Ready(Some(Ok(feed))) => {
                    if let Err(error) = self.push(feed) {
                        self.fail();
                        return Poll::Ready(Some(Err(error)));
                    }
                }
            }
        }
        cx.waker().wake_by_ref();
        Poll::Pending
    }
}

impl RecordBatchStream for FusedSeriesStream {
    fn schema(&self) -> SchemaRef {
        self.output_schema.clone()
    }
}

impl Stream for FusedSeriesStream {
    type Item = DataFusionResult<RecordBatch>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        match self.poll_output(cx) {
            Poll::Ready(Some(Ok(FusedOutput::Rows(batch)))) => Poll::Ready(Some(Ok(batch))),
            Poll::Ready(Some(Ok(FusedOutput::Evaluated(_) | FusedOutput::State(_)))) => {
                self.fail();
                Poll::Ready(Some(Err(DataFusionError::Internal(
                    "evaluated chunk reached the row stream adapter".into(),
                ))))
            }
            Poll::Ready(Some(Err(error))) => Poll::Ready(Some(Err(error))),
            Poll::Ready(None) => Poll::Ready(None),
            Poll::Pending => Poll::Pending,
        }
    }
}

/// The tree's evaluated output, handed over as the chunks a native consumer reads.
struct FusedEvaluatedChunks {
    source: SendableEvaluatedSeriesStream,
}

impl Stream for FusedEvaluatedChunks {
    type Item = Result<HandedSeriesChunk, BoxedError>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        match Pin::new(&mut self.source).poll_next(cx) {
            Poll::Ready(Some(Ok((series, is_last)))) => {
                Poll::Ready(Some(Ok(HandedSeriesChunk::uncharged(
                    SeriesChunk::Evaluated(EvaluatedChunk { series, is_last }),
                ))))
            }
            Poll::Ready(Some(Err(error))) => Poll::Ready(Some(Err(error))),
            Poll::Ready(None) => Poll::Ready(None),
            Poll::Pending => Poll::Pending,
        }
    }
}

/// Exported state, handed over one group at a time as the chunks a `Final` merges.
///
/// The charge the tree's own export carried rides on the groups it is cut into: a reader that takes
/// one group and holds it is holding the bytes of the batch that group was folded in, so the
/// reservation is shared by every group of that batch and released with the last of them.
struct FusedStateChunks {
    source: FusedSeriesStream,
    /// The layout every group of this export was folded on.
    declared: Arc<AggregateStateSchema>,
    /// The groups of the batch last taken off the tree, in the order it folded them, each with a
    /// reference to the charge that batch carried.
    ///
    /// The reference is taken once per group rather than held by this stream, so the batch's charge
    /// is released when the last group a consumer holds is dropped - not when this stream is polled
    /// again, and not when it goes away either.
    pending: std::vec::IntoIter<(
        datatypes::series::aggregate_state::StateSeries,
        Option<Arc<MemoryReservation>>,
    )>,
}

impl Stream for FusedStateChunks {
    type Item = Result<HandedSeriesChunk, BoxedError>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = &mut *self;
        loop {
            if let Some((series, held)) = this.pending.next() {
                // A `Partial` closes every group it exports: the fold of one partition is whole, and
                // the `Final` above merges the partitions' publications rather than continuing one
                // chain.
                let chunk = SeriesChunk::State(StateChunk::Series {
                    series: vec![series],
                    state_schema: Arc::clone(&this.declared),
                    reservation: None,
                });
                return Poll::Ready(Some(Ok(match held {
                    Some(held) => {
                        HandedSeriesChunk::charged(chunk, SeriesCharge::shared(vec![held]))
                    }
                    None => HandedSeriesChunk::uncharged(chunk),
                })));
            }
            match Pin::new(&mut this.source).poll_output(cx) {
                Poll::Ready(Some(Ok(FusedOutput::State(chunk)))) => {
                    let StateChunk::Series {
                        series,
                        reservation,
                        ..
                    } = chunk
                    else {
                        Pin::new(&mut this.source).fail();
                        return Poll::Ready(Some(Err(BoxedError::new(
                            common_query::error::Error::from(DataFusionError::Internal(
                                "row state reached the state chunk stream".into(),
                            )),
                        ))));
                    };
                    this.pending = {
                        // One reference per group, so none of them is this stream's to hold.
                        let held = reservation.map(Arc::new);
                        series
                            .into_iter()
                            .map(|group| (group, held.clone()))
                            .collect::<Vec<_>>()
                            .into_iter()
                    };
                }
                Poll::Ready(Some(Ok(_))) => {
                    Pin::new(&mut this.source).fail();
                    return Poll::Ready(Some(Err(BoxedError::new(
                        common_query::error::Error::from(DataFusionError::Internal(
                            "non-state output reached the state chunk stream".into(),
                        )),
                    ))));
                }
                Poll::Ready(Some(Err(error))) => {
                    Pin::new(&mut this.source).fail();
                    return Poll::Ready(Some(Err(BoxedError::new(
                        common_query::error::Error::from(error),
                    ))));
                }
                Poll::Ready(None) => return Poll::Ready(None),
                Poll::Pending => return Poll::Pending,
            }
        }
    }
}

struct FusedEvaluatedStream {
    source: FusedSeriesStream,
}

impl Stream for FusedEvaluatedStream {
    type Item = Result<(datatypes::series::samples::Series, bool), common_error::ext::BoxedError>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        match Pin::new(&mut self.source).poll_output(cx) {
            Poll::Ready(Some(Ok(FusedOutput::Evaluated(chunk)))) => {
                Poll::Ready(Some(Ok((chunk.series, chunk.is_last))))
            }
            Poll::Ready(Some(Ok(FusedOutput::Rows(_) | FusedOutput::State(_)))) => {
                Pin::new(&mut self.source).fail();
                Poll::Ready(Some(Err(common_error::ext::BoxedError::new(
                    common_query::error::Error::from(DataFusionError::Internal(
                        "row batch reached the evaluated stream adapter".into(),
                    )),
                ))))
            }
            Poll::Ready(Some(Err(error))) => {
                Pin::new(&mut self.source).fail();
                Poll::Ready(Some(Err(common_error::ext::BoxedError::new(
                    common_query::error::Error::from(error),
                ))))
            }
            Poll::Ready(None) => Poll::Ready(None),
            Poll::Pending => Poll::Pending,
        }
    }
}

struct FusedStateStream {
    source: FusedSeriesStream,
    /// The series of the one producer chunk being handed out.
    pending: std::vec::IntoIter<datatypes::series::aggregate_state::StateSeries>,
    /// What that chunk still holds, released once its last series has been handed out.
    reservation: Option<MemoryReservation>,
}

impl FusedStateStream {
    /// Drops what this stream still held and ends it: the packer above reads nothing more.
    fn finish(&mut self) {
        self.pending = Vec::new().into_iter();
        self.reservation = None;
    }
}

impl Stream for FusedStateStream {
    type Item = Result<(datatypes::series::aggregate_state::StateSeries, bool), BoxedError>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        loop {
            if let Some(series) = self.pending.next() {
                // is_last closes this producer's partial chunk chain; Final still merges every
                // producer's contribution before completing a group.
                return Poll::Ready(Some(Ok((series, true))));
            }
            // Every series of that chunk has been handed out, so its charge and the buffer those
            // series came from both go back before the next chunk is read. Holding the charge until
            // this point is what keeps the last series' payload accounted for while the packer
            // still reads it; dropping the exhausted iterator here keeps its spare capacity from
            // outliving the charge that covered it.
            self.reservation = None;
            self.pending = Vec::new().into_iter();
            match Pin::new(&mut self.source).poll_output(cx) {
                Poll::Ready(Some(Ok(FusedOutput::State(chunk)))) => {
                    let StateChunk::Series {
                        series,
                        reservation,
                        ..
                    } = chunk
                    else {
                        Pin::new(&mut self.source).fail();
                        self.finish();
                        return Poll::Ready(Some(Err(BoxedError::new(
                            common_query::error::Error::from(DataFusionError::Internal(
                                "row state reached state export stream".into(),
                            )),
                        ))));
                    };
                    self.pending = series.into_iter();
                    self.reservation = reservation;
                }
                Poll::Ready(Some(Ok(_))) => {
                    Pin::new(&mut self.source).fail();
                    self.finish();
                    return Poll::Ready(Some(Err(BoxedError::new(
                        common_query::error::Error::from(DataFusionError::Internal(
                            "non-state output reached state stream".into(),
                        )),
                    ))));
                }
                Poll::Ready(Some(Err(error))) => {
                    self.finish();
                    return Poll::Ready(Some(Err(BoxedError::new(
                        common_query::error::Error::from(error),
                    ))));
                }
                Poll::Ready(None) => {
                    self.finish();
                    return Poll::Ready(None);
                }
                Poll::Pending => return Poll::Pending,
            }
        }
    }
}
