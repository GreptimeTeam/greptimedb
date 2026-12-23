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

//! A region scan that answers raw series frames with explicit labels.
//!
//! A [`FusedSeries`](super::FusedSeries) node runs inside a region when everything it reads is that
//! region. A tree that reads two tables reads two regions, so the node has to run where both arrive,
//! and each region answers with its own series instead. [`RawSeriesSource`] is that answer: it runs
//! in the region, binds the region's scan to one metric, its tags and fields, and hands the series
//! on as one raw frame stream.
//!
//! The frame names each series by its complete labels rather than by its storage key. The node's
//! schema is fixed while the frontend plans it, where the region's key layout is unknown, and the
//! receiver compares that schema exactly; an explicit frame depends only on the field names. Each
//! scan partition is re-labelled independently, keeping its place in the partition layout and
//! each series contiguous within its scan partition.

use std::fmt::{self, Formatter};
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use common_error::ext::BoxedError;
use common_query::series_frame::{
    PendingBatching, frame_schema_with, pack_raw_series_with,
    raw_series_frame_schema_with_ordering, series_frame_ordering, unpack_raw_series,
};
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{DFSchema, DFSchemaRef};
use datafusion::error::{DataFusionError, Result as DataFusionResult};
use datafusion::execution::context::TaskContext;
use datafusion::logical_expr::{Expr, LogicalPlan, UserDefinedLogicalNodeCore};
use datafusion::physical_expr::{EquivalenceProperties, PhysicalExpr};
use datafusion::physical_plan::coop::CooperativeExec;
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, Distribution, ExecutionPlan, InputDistributionRequirements,
    Partitioning, PlanProperties, SendableRecordBatchStream,
};
use datatypes::series::SeriesOrdering;
use datatypes::series::frame::{
    FrameContent, FrameLabelMode, LabelDecodeSpec, SeriesFrameDeclaration,
};
use datatypes::series::raw::RawSeriesChunk;
use datatypes::series::samples::{FieldSpec, SeriesSchema};
use futures::{Stream, StreamExt};
use greptime_proto::substrait_extension::RawSeriesSource as RawSeriesSourceProto;
use prost::Message;
use store_api::region_engine::{RawLabelSource, RawSeriesStream};
use table::table::scan::SeriesScanExec;

use crate::extension_plan::series_execution::{
    HandedSeriesChunk, SendableSeriesStream, SeriesChunk, SeriesExecutionPlan,
};
use crate::extension_plan::series_repartition::{SeriesRepartitionExec, SeriesRouting};
use crate::source::materialize_raw_labels;

/// The ordering every frame of this node declares.
///
/// The frontend plans this node before the region's scan declares how it orders its keys, so the
/// schema cannot carry the scan's own promise. The node therefore states the weakest one that its
/// output always keeps: one scan partition emits one series after another, so each series stays
/// contiguous, while the finer key-then-time order of the scan is not repeated here.
const ORDERING: SeriesOrdering = SeriesOrdering::Contiguous;
const WIRE_VERSION: u32 = 1;

/// The label that names the metric rather than a region column.
const METRIC_NAME: &str = "__name__";

/// The logical node: one table scan bound to one metric's raw series.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct RawSeriesSource {
    metric_name: Arc<str>,
    /// The logical tags the scan decodes, without `__name__`, which is the metric name.
    tags: Vec<String>,
    /// The field columns each frame carries, in the order the tree reading them was compiled with.
    fields: Vec<String>,
    /// Whether stored series that share a label set are answered as one series; see
    /// [`Self::with_label_set_merge`].
    ///
    /// Not part of the wire binding. A distributed planner hands regions the source without it
    /// ([`Self::for_regions`]) and merges above its merge scan, where every region's answer
    /// arrives; standalone passes the logical plan to the region without serializing it, so the
    /// flag would otherwise reach the region too.
    merges_label_sets: bool,
    input: LogicalPlan,
    schema: DFSchemaRef,
}

impl RawSeriesSource {
    pub const fn name() -> &'static str {
        "RawSeriesSource"
    }

    pub fn try_new(
        metric_name: Arc<str>,
        tags: Vec<String>,
        fields: Vec<String>,
        input: LogicalPlan,
    ) -> DataFusionResult<Self> {
        let schema = Arc::new(DFSchema::try_from(frame_schema(&fields)?)?);
        Ok(Self {
            metric_name,
            tags,
            fields,
            merges_label_sets: false,
            input,
            schema,
        })
    }

    /// Answers every stored series that shares a label set as one series, samples chained by
    /// timestamp, for a table whose storage keys carry identity its labels do not. A metric-engine
    /// physical table is that table: each logical table keys its series by `__table_id` and
    /// `__tsid`, so two logical tables with equal labels store two series Prometheus would see as
    /// one.
    pub fn with_label_set_merge(mut self) -> Self {
        self.merges_label_sets = true;
        self
    }

    pub fn merges_label_sets(&self) -> bool {
        self.merges_label_sets
    }

    /// This source as a region runs it: the region answers its own stored series, and the label-set
    /// merge stays with the planner above the regions.
    pub fn for_regions(&self) -> Self {
        Self {
            metric_name: Arc::clone(&self.metric_name),
            tags: self.tags.clone(),
            fields: self.fields.clone(),
            merges_label_sets: false,
            input: self.input.clone(),
            schema: Arc::clone(&self.schema),
        }
    }

    /// `frames` - the physical plan delivering this source's frames from every region it reads -
    /// with the label-set merge this source asks for above it.
    pub fn merged_by_label_set(
        &self,
        frames: Arc<dyn ExecutionPlan>,
    ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
        if !self.merges_label_sets {
            return Ok(frames);
        }
        let outputs = frames.properties().partitioning.partition_count().max(1);
        Ok(Arc::new(SeriesRepartitionExec::try_new_with_routing(
            frames,
            outputs,
            SeriesRouting::RawLabelSet,
        )?))
    }

    pub fn metric_name(&self) -> &str {
        &self.metric_name
    }

    pub fn tags(&self) -> &[String] {
        &self.tags
    }

    pub fn fields(&self) -> &[String] {
        &self.fields
    }

    /// Encodes only the binding; Substrait carries the input plan separately.
    pub fn serialize(&self) -> Vec<u8> {
        RawSeriesSourceProto {
            version: WIRE_VERSION,
            metric_name: self.metric_name.to_string(),
            tags: self.tags.clone(),
            fields: self.fields.clone(),
        }
        .encode_to_vec()
    }

    /// Decodes a binding with a placeholder, replaced when Substrait restores the child.
    pub fn deserialize(bytes: &[u8]) -> DataFusionResult<Self> {
        let binding = RawSeriesSourceProto::decode(bytes).map_err(|error| {
            DataFusionError::Substrait(format!("Failed to deserialize RawSeriesSource: {error}"))
        })?;
        if binding.version != WIRE_VERSION {
            return Err(DataFusionError::Substrait(format!(
                "Unsupported RawSeriesSource version: {}",
                binding.version
            )));
        }
        let input = LogicalPlan::EmptyRelation(datafusion::logical_expr::EmptyRelation {
            produce_one_row: false,
            schema: Arc::new(DFSchema::empty()),
        });
        Self::try_new(
            Arc::from(binding.metric_name),
            binding.tags,
            binding.fields,
            input,
        )
    }

    /// The physical node over `series_scan`, the region's raw-series leaf for this binding.
    ///
    /// A key-bound `series_scan` must bind these tags in order, excluding the virtual `__name__`;
    /// a `CooperativeExec` around the scan does not hide its binding.
    pub fn to_per_series_execution_plan(
        &self,
        series_scan: Arc<dyn ExecutionPlan>,
    ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
        if let Some(scan) = self::series_scan(series_scan.as_ref()) {
            check_scan_binding(scan, &self.tags)?;
        }
        Ok(Arc::new(RawSeriesSourceExec::try_new_with_provenance(
            series_scan,
            Arc::clone(&self.metric_name),
            self.fields.clone(),
            true,
        )?))
    }
}

fn series_schema(fields: &[String]) -> Arc<SeriesSchema> {
    Arc::new(SeriesSchema {
        fields: fields
            .iter()
            .map(|name| FieldSpec {
                name: Arc::from(name.as_str()),
            })
            .collect::<Vec<_>>()
            .into(),
        eval_grid: None,
    })
}

fn frame_schema(fields: &[String]) -> DataFusionResult<SchemaRef> {
    raw_series_frame_schema_with_ordering(
        &series_schema(fields),
        &RawLabelSource::Explicit,
        ORDERING,
    )
}

impl PartialOrd for RawSeriesSource {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        // The schema is derived from the fields, so it adds nothing to the order.
        (
            &self.metric_name,
            &self.tags,
            &self.fields,
            self.merges_label_sets,
        )
            .partial_cmp(&(
                &other.metric_name,
                &other.tags,
                &other.fields,
                other.merges_label_sets,
            ))
            .and_then(|ordering| match ordering {
                std::cmp::Ordering::Equal => self.input.partial_cmp(&other.input),
                ordering => Some(ordering),
            })
    }
}

impl UserDefinedLogicalNodeCore for RawSeriesSource {
    fn name(&self) -> &str {
        Self::name()
    }

    fn inputs(&self) -> Vec<&LogicalPlan> {
        vec![&self.input]
    }

    fn schema(&self) -> &DFSchemaRef {
        &self.schema
    }

    fn expressions(&self) -> Vec<Expr> {
        Vec::new()
    }

    fn fmt_for_explain(&self, f: &mut Formatter) -> fmt::Result {
        write!(
            f,
            "RawSeriesSource: metric={}, tags=[{}], fields=[{}]",
            self.metric_name,
            self.tags.join(", "),
            self.fields.join(", ")
        )?;
        if self.merges_label_sets {
            write!(f, ", identity=label_set")?;
        }
        Ok(())
    }

    fn with_exprs_and_inputs(
        &self,
        _exprs: Vec<Expr>,
        mut inputs: Vec<LogicalPlan>,
    ) -> DataFusionResult<Self> {
        if inputs.len() != 1 {
            return Err(DataFusionError::Internal(
                "RawSeriesSource should have exactly one input".to_string(),
            ));
        }
        Ok(Self {
            metric_name: Arc::clone(&self.metric_name),
            tags: self.tags.clone(),
            fields: self.fields.clone(),
            merges_label_sets: self.merges_label_sets,
            input: inputs.swap_remove(0),
            schema: Arc::clone(&self.schema),
        })
    }
}

/// One partition's chunks, read by the frame packer as this node's own raw series.
///
/// The frames this node publishes are packed from exactly what
/// [`SeriesExecutionPlan::execute_series`] hands over, so [`RawSeriesSourceExec::execute`] reads
/// that stream through here. Two things are declared rather than forwarded: the labels are the
/// complete ones [`materialize_raw_labels`] produced - the frames this node writes are explicit and
/// carry no decode description - and the ordering is the [`ORDERING`] it publishes, not the finer
/// one the scan states, because the node fixed its schema at plan time and cannot repeat the scan's
/// promise.
struct DeclaredSeries {
    identity: datatypes::series::frame::SeriesIdentityEncoding,
    /// The chunks this node hands over in process.
    chunks: SendableSeriesStream,
    /// The raw schema every chunk of that stream is bound to.
    schema: Arc<SeriesSchema>,
}

impl Stream for DeclaredSeries {
    type Item = Result<RawSeriesChunk, BoxedError>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        match self.chunks.as_mut().poll_next(cx) {
            // What this node hands over is uncharged: the scan's read is charged where it happens
            // and this node reserves nothing of its own, so the packer has nothing of its to hold.
            Poll::Ready(Some(Ok(handed))) => match handed.into_parts().0 {
                SeriesChunk::Raw(chunk) => Poll::Ready(Some(Ok(chunk))),
                // This node answers raw chunks and nothing else. Another variant would mean the
                // frame path and the in-process path no longer describe the same output, so it is
                // reported rather than reinterpreted.
                other => Poll::Ready(Some(Err(BoxedError::new(
                    common_query::error::Error::from(DataFusionError::Execution(format!(
                        "RawSeriesSourceExec handed over {other:?}"
                    ))),
                )))),
            },
            Poll::Ready(Some(Err(error))) => Poll::Ready(Some(Err(error))),
            Poll::Ready(None) => Poll::Ready(None),
            Poll::Pending => Poll::Pending,
        }
    }
}

impl RawSeriesStream for DeclaredSeries {
    fn identity_encoding(&self) -> datatypes::series::frame::SeriesIdentityEncoding {
        self.identity
    }
    fn schema(&self) -> &Arc<SeriesSchema> {
        &self.schema
    }

    fn label_source(&self) -> &RawLabelSource {
        &RawLabelSource::Explicit
    }

    fn label_decode_spec(&self) -> Option<&LabelDecodeSpec> {
        None
    }

    fn ordering(&self) -> SeriesOrdering {
        ORDERING
    }
}

/// Whether `plan` is a per-series scan, bare or as `EnsureCooperative` leaves it.
///
/// That rule wraps the scan and rebuilds this node over the wrapper, which forwards each partition
/// unchanged, so the scan's partition-per-identity guarantee still holds behind it.
fn is_series_scan(plan: &dyn ExecutionPlan) -> bool {
    series_scan(plan).is_some()
}

pub(super) fn series_scan(plan: &dyn ExecutionPlan) -> Option<&SeriesScanExec> {
    match plan.downcast_ref::<CooperativeExec>() {
        Some(cooperative) => series_scan(cooperative.input().as_ref()),
        None => plan.downcast_ref::<SeriesScanExec>(),
    }
}

/// Rejects a key-bound scan whose logical tags are not `tags` in order.
///
/// `__name__` is the metric name rather than a column of the region, so it is not one of the
/// logical tags a scan binds. A binding other than `PrimaryKey` declares no tag list to compare.
fn check_scan_binding(scan: &SeriesScanExec, tags: &[String]) -> DataFusionResult<()> {
    let RawLabelSource::PrimaryKey { logical_tags, .. } = scan.scan_binding() else {
        return Ok(());
    };
    check_tag_names(
        logical_tags.iter().map(|tag| tag.name.as_ref()),
        tags.iter()
            .filter(|tag| tag.as_str() != METRIC_NAME)
            .map(String::as_str),
    )
}

/// Rejects a rebuild that replaces the child with a scan binding other tags.
///
/// A key-bound child already carries the binding [`RawSeriesSource::to_per_series_execution_plan`]
/// checked, so a replacement is compared with it directly. Replacing a child that carries no
/// binding with a key-bound scan is refused, because this node keeps no tags to check it against.
fn check_replaced_scan_binding(
    existing: &dyn ExecutionPlan,
    replacement: &dyn ExecutionPlan,
) -> DataFusionResult<()> {
    let Some(scan) = series_scan(replacement) else {
        return Ok(());
    };
    let RawLabelSource::PrimaryKey { logical_tags, .. } = scan.scan_binding() else {
        return Ok(());
    };
    let Some(existing_tags) =
        series_scan(existing).and_then(|existing| match existing.scan_binding() {
            RawLabelSource::PrimaryKey { logical_tags, .. } => Some(logical_tags.as_ref()),
            RawLabelSource::Explicit => None,
        })
    else {
        return Err(DataFusionError::Plan(format!(
            "RawSeriesSourceExec cannot check replacement scan binding tags [{}] against a child that is not a key-bound scan",
            logical_tags
                .iter()
                .map(|tag| tag.name.as_ref())
                .collect::<Vec<_>>()
                .join(", "),
        )));
    };
    check_tag_names(
        logical_tags.iter().map(|tag| tag.name.as_ref()),
        existing_tags.iter().map(|tag| tag.name.as_ref()),
    )
}

/// Checks two tag-name sequences for equality without collecting them on the matching path.
fn check_tag_names<'a, 'b>(
    actual: impl Iterator<Item = &'a str> + Clone,
    expected: impl Iterator<Item = &'b str> + Clone,
) -> DataFusionResult<()> {
    if actual.clone().eq(expected.clone()) {
        return Ok(());
    }
    Err(DataFusionError::Plan(format!(
        "RawSeriesSourceExec scan binding tags [{}] do not match source tags [{}]",
        actual.collect::<Vec<_>>().join(", "),
        expected.collect::<Vec<_>>().join(", "),
    )))
}

pub(super) fn typed_scan_chunks(
    plan: &dyn ExecutionPlan,
    partition: usize,
    context: &TaskContext,
) -> DataFusionResult<Option<SendableSeriesStream>> {
    let Some(scan) = series_scan(plan) else {
        return Ok(None);
    };
    let Some(raw) = scan.execute_raw_series(partition, context)? else {
        return Ok(None);
    };
    let raw =
        materialize_raw_labels(raw).map_err(|error| DataFusionError::External(Box::new(error)))?;
    Ok(Some(
        raw.map(|chunk| chunk.map(|chunk| HandedSeriesChunk::uncharged(SeriesChunk::Raw(chunk))))
            .boxed(),
    ))
}

/// The physical node: the region's raw-series leaf, re-labelling each scan partition in place.
///
/// Local consumers can hand over the scan's validated chunks directly. Frame inputs are decoded
/// when the child requires frame execution. A key-bound child scan binds the source's tags in
/// order when built, and a rebuild must keep that binding.
#[derive(Debug)]
pub struct RawSeriesSourceExec {
    input: Arc<dyn ExecutionPlan>,
    metric_name: Arc<str>,
    series_schema: Arc<SeriesSchema>,
    /// The frame schema this node publishes, derived from the fields and [`ORDERING`].
    frame_schema: SchemaRef,
    /// The child's own frame schema when every batch only needs to be re-declared under
    /// [`Self::frame_schema`], as [`pass_through_frame`] decided at construction.
    pass_through: Option<SchemaRef>,
    properties: Arc<PlanProperties>,
    per_series_scan: bool,
}

/// The child's frame schema when the child already publishes this node's frame.
///
/// Such a child needs no decode and no re-encode: publishing each batch under this node's
/// declaration is the whole job. "This node's frame" is the canonical frame of these fields with
/// explicit labels and no label decode description, which is what the decode-and-repack path would
/// publish for the same chunks, so the declared ordering is the only difference that can remain -
/// and only downwards. This node declares [`ORDERING`], the weakest per-series promise it keeps, so
/// a child that promises key-then-time already keeps it, while an interleaved child does not:
/// forwarding that one would promise more than the child does.
///
/// Anything else - other content, key-encoded labels, a description, a grid, other fields, a
/// metadata entry this node would not write - keeps the batches on the decode-and-repack path.
fn pass_through_frame(
    child_plan: &Arc<dyn ExecutionPlan>,
    child: &SchemaRef,
    series_schema: &Arc<SeriesSchema>,
) -> Option<SchemaRef> {
    // Only a producer that already runs the sequence validator may be forwarded without decoding:
    // the schema alone does not prove the payload is well-formed or that chains close correctly.
    // Anything else keeps the decode-and-repack path.
    let mut node = child_plan.as_ref();
    loop {
        if node.downcast_ref::<SeriesScanExec>().is_some() {
            break;
        }
        node = node.downcast_ref::<CooperativeExec>()?.input().as_ref();
    }
    let declaration = SeriesFrameDeclaration::parse(child.as_ref()).ok()?;
    if declaration.content() != FrameContent::Raw
        || declaration.labels() != FrameLabelMode::Explicit
        || declaration.label_decode().is_some()
    {
        return None;
    }
    let ordering = series_frame_ordering(child.as_ref()).ok()?;
    if ordering == SeriesOrdering::Interleaved {
        return None;
    }
    // Equality with the canonical frame proves the rest: an explicit-label raw frame of these
    // fields, in this order and with no grid, is exactly the schema a batch is published under
    // after it was decoded and re-encoded.
    let canonical =
        frame_schema_with(series_schema, FrameLabelMode::Explicit, None, ordering).ok()?;
    (*datatypes::series::frame::SeriesIdentityEncoding::from_schema(child).declare(canonical)
        == **child)
        .then(|| Arc::clone(child))
}

impl RawSeriesSourceExec {
    fn try_new_with_provenance(
        input: Arc<dyn ExecutionPlan>,
        metric_name: Arc<str>,
        fields: Vec<String>,
        per_series_scan: bool,
    ) -> DataFusionResult<Self> {
        let per_series_scan = per_series_scan && is_series_scan(input.as_ref());
        let series_schema = series_schema(&fields);
        let partition_count = input.properties().partitioning.partition_count();
        if partition_count == 0 {
            return Err(DataFusionError::Plan(
                "RawSeriesSourceExec child has zero partitions".to_string(),
            ));
        }
        // Rejects a child that is not a raw frame of these fields before the plan can run, and
        // validates the declared layout, the label binding of that layout, and an empty batch.
        unpack_raw_series(
            Box::pin(RecordBatchStreamAdapter::new(
                input.schema(),
                futures::stream::empty(),
            )),
            Some(Arc::clone(&series_schema)),
        )?;
        let published_frame =
            datatypes::series::frame::SeriesIdentityEncoding::from_schema(&input.schema())
                .declare(frame_schema(&fields)?);
        // That preflight is all this node validates before it runs; a child that already writes
        // this node's frame then needs nothing but a re-declaration per batch.
        let pass_through = pass_through_frame(&input, &input.schema(), &series_schema);
        let properties = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(Arc::clone(&published_frame)),
            Partitioning::UnknownPartitioning(partition_count),
            EmissionType::Incremental,
            Boundedness::Bounded,
        ));
        Ok(Self {
            input,
            metric_name,
            series_schema,
            frame_schema: published_frame,
            pass_through,
            properties,
            per_series_scan,
        })
    }

    /// Whether this node was built by a caller that declared its child a per-series scan, and that
    /// child is one, bare or behind a `CooperativeExec`.
    ///
    /// A consumer may publish an identity as soon as its chain closes only under this property, so
    /// it is answered from what the constructor established rather than from the node's type.
    pub fn is_per_series_scan(&self) -> bool {
        self.per_series_scan
    }

    /// The child's frames for `partition`, after checking `partition` is one of this node's.
    ///
    /// Both entry points read the child through here, so a partition this node does not have is
    /// refused the same way whether the caller asked for frames or for series.
    fn child_frames(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> DataFusionResult<SendableRecordBatchStream> {
        let partition_count = self.properties.partitioning.partition_count();
        if partition >= partition_count {
            return Err(DataFusionError::Execution(format!(
                "RawSeriesSourceExec partition {partition} is out of bounds for {partition_count} partitions"
            )));
        }
        self.input.execute(partition, context)
    }
}

impl DisplayAs for RawSeriesSourceExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut Formatter) -> fmt::Result {
        write!(
            f,
            "RawSeriesSourceExec: metric={}, fields={}",
            self.metric_name,
            self.series_schema.fields.len()
        )
    }
}

impl ExecutionPlan for RawSeriesSourceExec {
    fn name(&self) -> &str {
        "RawSeriesSourceExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    /// The scan's own partitions are what keep each series in one piece, so nothing may be inserted
    /// below this node to redistribute them.
    fn input_distribution_requirements(&self) -> InputDistributionRequirements {
        InputDistributionRequirements::new(vec![Distribution::UnspecifiedDistribution])
    }

    fn benefits_from_input_partitioning(&self) -> Vec<bool> {
        vec![false]
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> DataFusionResult<TreeNodeRecursion>,
    ) -> DataFusionResult<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn with_new_children(
        self: Arc<Self>,
        mut children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
        if children.len() != 1 {
            return Err(DataFusionError::Plan(format!(
                "RawSeriesSourceExec requires one child, got {}",
                children.len()
            )));
        }
        let child = children.swap_remove(0);
        check_replaced_scan_binding(self.input.as_ref(), child.as_ref())?;
        let fields = self
            .series_schema
            .fields
            .iter()
            .map(|field| field.name.to_string())
            .collect();
        Ok(Arc::new(Self::try_new_with_provenance(
            child,
            Arc::clone(&self.metric_name),
            fields,
            self.per_series_scan,
        )?))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> DataFusionResult<SendableRecordBatchStream> {
        if let Some(child_schema) = &self.pass_through {
            // The child already writes this node's frame, so a batch differs only in the ordering
            // it declares. Re-declaring keeps the child's column data untouched and publishes
            // exactly the schema the plan was built with; one batch in, one batch out, so the
            // child's polling and backpressure are unchanged.
            let frames = self.child_frames(partition, context)?;
            let declared = Arc::clone(&self.frame_schema);
            let child_schema = Arc::clone(child_schema);
            let batches = frames.map(move |batch| {
                let batch = batch?;
                if batch.schema() != child_schema {
                    return Err(DataFusionError::Execution(
                        "raw frame schema mismatch".to_string(),
                    ));
                }
                RecordBatch::try_new(Arc::clone(&declared), batch.columns().to_vec())
                    .map_err(DataFusionError::from)
            });
            return Ok(Box::pin(RecordBatchStreamAdapter::new(
                Arc::clone(&self.frame_schema),
                batches,
            )));
        }
        // The frames are the in-process chunks, encoded: `execute_series` is the decode,
        // so a consumer reading frames and one reading series read the same values rather than two
        // decodings that have to agree.
        // This node runs inside the query engine's DataFusion execution, whose runtimes enable the
        // time driver, so the packer may hold a partially filled batch across a pending period.
        pack_raw_series_with(
            Box::pin(DeclaredSeries {
                identity: datatypes::series::frame::SeriesIdentityEncoding::from_schema(
                    &self.frame_schema,
                ),
                chunks: self.execute_series(partition, context)?,
                schema: Arc::clone(&self.series_schema),
            }),
            PendingBatching::Deadline,
        )
    }
}

impl SeriesExecutionPlan for RawSeriesSourceExec {
    /// Hands over validated raw chunks with complete labels. Frame inputs use the same label
    /// materialization after decoding.
    fn execute_series(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> DataFusionResult<SendableSeriesStream> {
        if let Some(chunks) = typed_scan_chunks(self.input.as_ref(), partition, &context)? {
            return Ok(chunks);
        }
        let frames = self.child_frames(partition, context)?;
        let raw = unpack_raw_series(frames, Some(Arc::clone(&self.series_schema)))?;
        let relabelled = materialize_raw_labels(raw)
            .map_err(|error| DataFusionError::External(Box::new(error)))?;
        // The scan may promise a finer order than this node declares. The ordering is a property
        // of the schema this node publishes - which is where a consumer reads it - and not of the
        // values, so a chunk stream carries none of its own and nothing is re-declared here.
        Ok(relabelled
            .map(|chunk| chunk.map(|chunk| HandedSeriesChunk::uncharged(SeriesChunk::Raw(chunk))))
            .boxed())
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use api::v1::SemanticType;
    use common_query::series_frame::label_decode_spec;
    use common_recordbatch::EmptyRecordBatchStream;
    use datafusion::arrow::array::Float64Array;
    use datafusion::arrow::buffer::{Buffer, ScalarBuffer};
    use datafusion::arrow::datatypes::{DataType, Schema as ArrowSchema};
    use datafusion::datasource::memory::MemorySourceConfig;
    use datafusion::datasource::source::DataSourceExec;
    use datafusion::logical_expr::EmptyRelation;
    use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
    use datafusion::physical_plan::execution_plan::{
        ChildrenPropertiesMode, ReplaceChildrenOptions,
    };
    use datafusion::physical_plan::metrics::{ExecutionPlanMetricsSet, MetricValue};
    use datafusion::prelude::SessionContext;
    use datatypes::data_type::ConcreteDataType;
    use datatypes::prelude::Value;
    use datatypes::schema::{ColumnSchema, SchemaRef as DatatypesSchemaRef};
    use datatypes::series::frame::SeriesIdentityEncoding;
    use datatypes::series::frame::{
        LABEL_DECODE_VERSION, LabelDecodeColumn, LabelDecodeEncoding, LabelDecodeTag,
        pack_raw_series_chunk,
    };
    use datatypes::series::raw::RawTimestamps;
    use datatypes::series::samples::{Samples, SeriesFields};
    use datatypes::series::time::{EvalGrid, GridSpec};
    use datatypes::series::{Label, SeriesLabels};
    use futures::TryStreamExt;
    use mito_codec::row_converter::{DensePrimaryKeyCodec, PrimaryKeyCodec, SortField};
    use store_api::metadata::{ColumnMetadata, RegionMetadataBuilder, RegionMetadataRef};
    use store_api::region_engine::{
        BoundTag, PrepareRequest, QueryScanContext, RegionScanner, ScannerProperties,
        SendableRawSeriesStream,
    };
    use store_api::storage::{RegionId, ScanRequest};
    use table::table::scan::RegionScanExec;

    use super::*;

    const FIXTURE: &str =
        include_str!("../../../../tests/compatibility/wire/raw_series_source/v1_payload.hex");

    /// The one field the fixtures below scan, which is also the field this node declares.
    const FIELD: &str = "value";

    fn declared_fields() -> Vec<String> {
        vec![FIELD.to_string()]
    }

    fn fixture_bytes() -> Vec<u8> {
        let hex = FIXTURE.trim().as_bytes();
        assert_eq!(hex.len() % 2, 0);
        hex.as_chunks::<2>()
            .0
            .iter()
            .map(|pair| u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap())
            .collect()
    }

    #[test]
    fn raw_series_source_wire_fixture() {
        let bytes = fixture_bytes();
        let source = RawSeriesSource::deserialize(&bytes).unwrap();
        assert_eq!(source.metric_name(), "http_requests_total");
        assert_eq!(source.tags(), ["z", "a"]);
        assert_eq!(source.fields(), ["value_b", "value_a"]);
        assert_eq!(source.serialize(), bytes);
        assert!(matches!(
            source.inputs()[0],
            LogicalPlan::EmptyRelation(EmptyRelation {
                produce_one_row: false,
                ..
            })
        ));

        let field = source.schema().field_with_name(None, "fields").unwrap();
        let DataType::Struct(fields) = field.data_type() else {
            panic!("expected struct field in frame schema");
        };
        assert_eq!(
            fields
                .iter()
                .map(|field| field.name().as_str())
                .collect::<Vec<_>>(),
            ["value_b", "value_a"]
        );

        let child = LogicalPlan::EmptyRelation(EmptyRelation {
            produce_one_row: true,
            schema: Arc::new(DFSchema::empty()),
        });
        let rebound = source
            .with_exprs_and_inputs(vec![], vec![child.clone()])
            .unwrap();
        assert_eq!(rebound.inputs(), vec![&child]);
        assert_eq!(rebound.schema(), source.schema());
        assert_eq!(rebound.serialize(), bytes);
        assert!(source.with_exprs_and_inputs(vec![], vec![]).is_err());
        assert!(
            source
                .with_exprs_and_inputs(vec![], vec![child.clone(), child])
                .is_err()
        );
    }

    #[test]
    fn raw_series_source_wire_rejects_unsupported_and_truncated_payloads() {
        let fixture = fixture_bytes();
        for version in [0, 2] {
            let mut bytes = fixture.clone();
            bytes[1] = version;
            let error = RawSeriesSource::deserialize(&bytes).unwrap_err();
            assert!(
                error
                    .to_string()
                    .contains("Unsupported RawSeriesSource version")
            );
        }
        let error = RawSeriesSource::deserialize(&fixture[..fixture.len() - 1]).unwrap_err();
        assert!(
            error
                .to_string()
                .contains("Failed to deserialize RawSeriesSource")
        );

        // Unknown protobuf fields do not invalidate a known binding version.
        let mut bytes = fixture;
        bytes.extend([0x28, 0x01]);
        assert!(RawSeriesSource::deserialize(&bytes).is_ok());
    }

    /// The region layout the fixtures below scan: the tag `host`, the time index and one field.
    fn region_metadata() -> RegionMetadataRef {
        let mut builder = RegionMetadataBuilder::new(RegionId::new(1024, 1));
        builder
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new(
                    "host",
                    ConcreteDataType::string_datatype(),
                    false,
                ),
                semantic_type: SemanticType::Tag,
                column_id: 1,
            })
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new(
                    "ts",
                    ConcreteDataType::timestamp_millisecond_datatype(),
                    false,
                )
                .with_time_index(true),
                semantic_type: SemanticType::Timestamp,
                column_id: 2,
            })
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new(FIELD, ConcreteDataType::float64_datatype(), true),
                semantic_type: SemanticType::Field,
                column_id: 3,
            })
            .primary_key(vec![1]);
        Arc::new(builder.build().expect("the fixture metadata is valid"))
    }

    /// The label binding a per-series scan of [`region_metadata`] publishes: the one key column is
    /// bound, so one series' chunks stay in one scan partition.
    fn per_series_labels() -> RawLabelSource {
        RawLabelSource::PrimaryKey {
            metric_name: Arc::from("cpu"),
            physical_metadata: region_metadata(),
            logical_tags: Arc::from([BoundTag {
                column_id: 1,
                name: Arc::from("host"),
            }]),
        }
    }

    /// The region's scanner, answering the raw-series path the region planner selects.
    ///
    /// A raw scan answers with `chunks`, packed by the scanner's own pack: it declares them by
    /// label when `explicit_labels` is set, which is what makes the scan's frame the one the source
    /// publishes, and promises `ordering` for the keys it emits.
    struct RawSeriesScanner {
        metadata: RegionMetadataRef,
        properties: ScannerProperties,
        chunks: Vec<RawSeriesChunk>,
        explicit_labels: bool,
        ordering: SeriesOrdering,
        output_schema: Option<DatatypesSchemaRef>,
        identity_encoding: SeriesIdentityEncoding,
    }

    /// The scanner's raw series answer: `chunks` under the binding the scan declared.
    struct RawChunks {
        schema: Arc<SeriesSchema>,
        label_source: RawLabelSource,
        label_decode_spec: Option<LabelDecodeSpec>,
        ordering: SeriesOrdering,
        identity: SeriesIdentityEncoding,
        chunks: Vec<RawSeriesChunk>,
    }

    impl Stream for RawChunks {
        type Item = Result<RawSeriesChunk, BoxedError>;

        fn poll_next(mut self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
            Poll::Ready((!self.chunks.is_empty()).then(|| Ok(self.chunks.remove(0))))
        }
    }

    impl RawSeriesStream for RawChunks {
        fn identity_encoding(&self) -> SeriesIdentityEncoding {
            self.identity
        }

        fn schema(&self) -> &Arc<SeriesSchema> {
            &self.schema
        }

        fn label_source(&self) -> &RawLabelSource {
            &self.label_source
        }

        fn label_decode_spec(&self) -> Option<&LabelDecodeSpec> {
            self.label_decode_spec.as_ref()
        }

        fn ordering(&self) -> SeriesOrdering {
            self.ordering
        }
    }

    impl fmt::Debug for RawSeriesScanner {
        fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
            write!(f, "RawSeriesScanner")
        }
    }

    impl DisplayAs for RawSeriesScanner {
        fn fmt_as(&self, _format: DisplayFormatType, f: &mut Formatter<'_>) -> fmt::Result {
            write!(f, "RawSeriesScanner")
        }
    }

    impl RegionScanner for RawSeriesScanner {
        fn name(&self) -> &str {
            "RawSeriesScanner"
        }

        fn properties(&self) -> &ScannerProperties {
            &self.properties
        }

        fn schema(&self) -> DatatypesSchemaRef {
            self.output_schema
                .clone()
                .unwrap_or_else(|| Arc::clone(&self.metadata.schema))
        }

        fn metadata(&self) -> RegionMetadataRef {
            Arc::clone(&self.metadata)
        }

        fn prepare(&mut self, request: PrepareRequest) -> Result<(), BoxedError> {
            self.properties.prepare(request);
            Ok(())
        }

        fn scan_partition(
            &self,
            _ctx: &QueryScanContext,
            _metrics: &ExecutionPlanMetricsSet,
            _partition: usize,
        ) -> Result<common_recordbatch::SendableRecordBatchStream, BoxedError> {
            Ok(Box::pin(EmptyRecordBatchStream::new(Arc::clone(
                &self.metadata.schema,
            ))))
        }

        fn raw_series_schema(
            &self,
            _label_source: &RawLabelSource,
        ) -> Result<Option<Arc<SeriesSchema>>, BoxedError> {
            Ok(Some(series_schema(&declared_fields())))
        }

        fn raw_series_identity_encoding(&self) -> SeriesIdentityEncoding {
            self.identity_encoding
        }

        fn raw_series_has_explicit_labels(
            &self,
            _label_source: &RawLabelSource,
        ) -> Result<bool, BoxedError> {
            Ok(self.explicit_labels)
        }

        fn raw_series_ordering(&self) -> Result<SeriesOrdering, BoxedError> {
            Ok(self.ordering)
        }

        fn scan_series_partition(
            &self,
            _ctx: &QueryScanContext,
            _metrics: &ExecutionPlanMetricsSet,
            _partition: usize,
            label_source: &RawLabelSource,
        ) -> Result<Option<SendableRawSeriesStream>, BoxedError> {
            Ok(Some(Box::pin(RawChunks {
                schema: series_schema(&declared_fields()),
                label_source: label_source.clone(),
                // An explicit answer carries its labels in the chunks themselves and declares no
                // description, exactly as the binding's own frame mode says.
                label_decode_spec: if self.explicit_labels {
                    None
                } else {
                    label_decode_spec(label_source)
                },
                ordering: self.ordering,
                identity: self.identity_encoding,
                chunks: self.chunks.clone(),
            })))
        }

        fn has_predicate_without_region(&self) -> bool {
            true
        }

        fn add_dyn_filter_to_predicate(
            &mut self,
            filter_exprs: Vec<Arc<dyn PhysicalExpr>>,
        ) -> Vec<bool> {
            vec![false; filter_exprs.len()]
        }

        fn set_logical_region(&mut self, logical_region: bool) {
            self.properties.set_logical_region(logical_region);
        }

        fn set_query_load_region_id(&mut self, region_id: RegionId) {
            self.properties.set_query_load_region_id(region_id);
        }
    }

    /// A region's native raw-series leaf over `partitions` scan partitions.
    pub(crate) fn per_series_scan(partitions: usize) -> Arc<dyn ExecutionPlan> {
        per_series_scan_with(partitions, Vec::new(), false, SeriesOrdering::Contiguous)
    }

    /// A region's native raw-series leaf answering `chunks`, declaring them by label when
    /// `explicit_labels` and promising `ordering`.
    fn per_series_scan_with(
        partitions: usize,
        chunks: Vec<RawSeriesChunk>,
        explicit_labels: bool,
        ordering: SeriesOrdering,
    ) -> Arc<dyn ExecutionPlan> {
        let scanner = RawSeriesScanner {
            metadata: region_metadata(),
            properties: ScannerProperties::new(vec![vec![]; partitions], false, 0),
            chunks,
            explicit_labels,
            ordering,
            output_schema: None,
            identity_encoding: Default::default(),
        };
        let scan = Arc::new(
            RegionScanExec::new(Box::new(scanner), ScanRequest::default(), None)
                .expect("the fixture scanner scans"),
        );
        scan.try_to_series_scan(per_series_labels())
            .expect("the fixture binding is legal")
            .expect("the fixture scanner answers raw series")
    }

    /// A projected two-tag region layout for the label-projection checks: `host` and `job` are
    /// the primary key, `value` and `ts` the field and time index.
    fn projected_region_metadata() -> RegionMetadataRef {
        let mut builder = RegionMetadataBuilder::new(RegionId::new(1024, 2));
        builder
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new(
                    "host",
                    ConcreteDataType::string_datatype(),
                    false,
                ),
                semantic_type: SemanticType::Tag,
                column_id: 1,
            })
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new("job", ConcreteDataType::string_datatype(), false),
                semantic_type: SemanticType::Tag,
                column_id: 4,
            })
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new(
                    "ts",
                    ConcreteDataType::timestamp_millisecond_datatype(),
                    false,
                )
                .with_time_index(true),
                semantic_type: SemanticType::Timestamp,
                column_id: 2,
            })
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new(FIELD, ConcreteDataType::float64_datatype(), true),
                semantic_type: SemanticType::Field,
                column_id: 3,
            })
            .primary_key(vec![1, 4]);
        Arc::new(builder.build().expect("the fixture metadata is valid"))
    }

    fn projected_schema(metadata: &RegionMetadataRef, columns: &[&str]) -> DatatypesSchemaRef {
        let column_schemas = columns
            .iter()
            .map(|name| {
                metadata
                    .schema
                    .column_schema_by_name(name)
                    .expect("the fixture column exists")
                    .clone()
            })
            .collect();
        Arc::new(datatypes::schema::Schema::new(column_schemas))
    }

    /// A local projected raw-series leaf over a two-tag region whose actual scan projection
    /// contains exactly `projected_columns`.
    pub(crate) fn local_projected_scan(
        logical_tags: &[&str],
        projected_columns: &[&str],
    ) -> Arc<SeriesScanExec> {
        let metadata = projected_region_metadata();
        let mut properties = ScannerProperties::new(vec![vec![]], false, 0);
        properties.set_logical_region(true);
        let scanner = RawSeriesScanner {
            output_schema: Some(projected_schema(&metadata, projected_columns)),
            metadata,
            properties,
            chunks: Vec::new(),
            explicit_labels: true,
            ordering: SeriesOrdering::Contiguous,
            identity_encoding: SeriesIdentityEncoding::MetricId,
        };
        let scan = Arc::new(
            RegionScanExec::new(Box::new(scanner), ScanRequest::default(), None)
                .expect("the fixture scanner scans"),
        );
        let scan = Arc::new(
            scan.with_new_partitions(vec![vec![]], 1)
                .expect("the fixture partitions"),
        );
        let projected_tags = logical_tags
            .iter()
            .filter(|tag| projected_columns.contains(tag))
            .map(|tag| (*tag).to_string())
            .collect::<Vec<_>>();
        scan.try_to_named_series_scan("cpu", &projected_tags, &declared_fields())
            .expect("the fixture binding is legal")
            .expect("the fixture scanner answers the projected series")
    }

    /// A [`RawSeriesSourceExec`] over `child`, as the region planner builds one.
    pub(crate) fn raw_source(child: Arc<dyn ExecutionPlan>) -> Arc<dyn ExecutionPlan> {
        let fields = declared_fields();
        RawSeriesSource::try_new(
            Arc::from("cpu"),
            vec!["host".to_string()],
            fields.clone(),
            LogicalPlan::EmptyRelation(EmptyRelation {
                produce_one_row: false,
                schema: Arc::new(
                    DFSchema::try_from(frame_schema(&fields).expect("the frame is legal"))
                        .expect("the frame is a legal schema"),
                ),
            }),
        )
        .expect("the source binds one metric")
        .to_per_series_execution_plan(child)
        .expect("the child is a raw frame of these fields")
    }

    /// A [`RawSeriesSource`] for metric `cpu` carrying `tags` as its own logical binding.
    fn raw_series_source_with_tags(tags: &[&str]) -> RawSeriesSource {
        let fields = declared_fields();
        RawSeriesSource::try_new(
            Arc::from("cpu"),
            tags.iter().map(|tag| (*tag).to_string()).collect(),
            fields.clone(),
            LogicalPlan::EmptyRelation(EmptyRelation {
                produce_one_row: false,
                schema: Arc::new(
                    DFSchema::try_from(frame_schema(&fields).expect("the frame is legal"))
                        .expect("the frame is a legal schema"),
                ),
            }),
        )
        .expect("the source binds one metric")
    }

    fn provenance(plan: &Arc<dyn ExecutionPlan>) -> bool {
        plan.downcast_ref::<RawSeriesSourceExec>()
            .expect("the fixture root is the region's raw source")
            .is_per_series_scan()
    }

    /// Rebuilds `plan` over `child` the way the physical optimizer does, recomputing its properties.
    fn rebuilt_over(
        plan: &Arc<dyn ExecutionPlan>,
        child: Arc<dyn ExecutionPlan>,
    ) -> Arc<dyn ExecutionPlan> {
        Arc::clone(plan)
            .replace_children(
                vec![child],
                ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
            )
            .expect("the child is still a raw frame of these fields")
    }

    #[test]
    fn a_cooperative_child_keeps_the_per_series_provenance() {
        let root = raw_source(per_series_scan(2));
        assert!(provenance(&root), "the fixture root is the per-series case");

        // The physical optimizer wraps a leaf that does not yield cooperatively, so the scan arrives
        // as a child of a wrapper instead of as the child itself.
        let cooperative: Arc<dyn ExecutionPlan> =
            Arc::new(CooperativeExec::new(per_series_scan(2)));
        let rebuilt = rebuilt_over(&root, Arc::clone(&cooperative));
        assert_eq!(
            2,
            rebuilt.properties().output_partitioning().partition_count()
        );
        assert!(
            provenance(&rebuilt),
            "a cooperative wrapper passes rows through unchanged, so the scan is still per-series"
        );

        // Repeating the wrapper changes nothing either.
        let nested: Arc<dyn ExecutionPlan> = Arc::new(CooperativeExec::new(cooperative));
        assert!(
            provenance(&rebuilt_over(&root, nested)),
            "wrappers nest without moving rows"
        );
    }

    #[test]
    fn a_child_that_moves_rows_loses_the_per_series_provenance() {
        let root = raw_source(per_series_scan(2));
        // Coalescing merges the scan's partitions, so one series is no longer confined to one of the
        // partitions this node publishes.
        let coalesced: Arc<dyn ExecutionPlan> =
            Arc::new(CoalescePartitionsExec::new(per_series_scan(2)));
        assert!(
            !provenance(&rebuilt_over(&root, coalesced)),
            "the provenance stops at the scan, not at whatever node carries its frames"
        );
    }

    /// The series the fixture chunks below belong to: `{__name__="cpu", host}`.
    fn labels_of(host: &str) -> SeriesLabels {
        SeriesLabels::try_new(
            Some(Arc::from("cpu")),
            vec![Label {
                name: Arc::from("host"),
                value: Arc::from(host),
            }],
        )
        .expect("the fixture labels are legal")
    }

    /// The one series the frame fixtures below publish: `{__name__="cpu", host="a"}`.
    fn fixture_labels() -> SeriesLabels {
        labels_of("a")
    }

    /// The description a dense key of the one string column `host` declares.
    fn host_decode() -> LabelDecodeSpec {
        LabelDecodeSpec {
            version: LABEL_DECODE_VERSION,
            metric_name: "cpu".to_string(),
            encoding: LabelDecodeEncoding::Dense,
            primary_key: vec![LabelDecodeColumn {
                column_id: 1,
                name: "host".to_string(),
                physical_type: ConcreteDataType::string_datatype(),
            }],
            logical_tags: vec![LabelDecodeTag {
                column_id: 1,
                name: "host".to_string(),
            }],
        }
    }

    /// The dense key bytes of `{host=host}`.
    pub(crate) fn key_of(host: &str) -> Buffer {
        let mut bytes = Vec::new();
        DensePrimaryKeyCodec::with_fields(vec![(
            1,
            SortField::new(ConcreteDataType::string_datatype()),
        )])
        .encode_values(&[(1, Value::String(host.into()))], &mut bytes)
        .expect("a dense key of one string");
        Buffer::from(bytes)
    }

    /// The dense key bytes of `{host="a"}`.
    fn host_key() -> Buffer {
        key_of("a")
    }

    /// One chunk of the series at `host` over `times`, closing its chain when `is_last`.
    ///
    /// Nothing here checks the chunk against its neighbours, so this is how an invalid sequence is
    /// produced: the chunk alone is legal, the order of chunks is not.
    fn series_chunk(host: &str, times: &[i64], is_last: bool) -> RawSeriesChunk {
        let values = vec![Some(1.0); times.len()];
        RawSeriesChunk::try_new(
            &series_schema(&declared_fields()),
            key_of(host),
            Some(labels_of(host)),
            RawTimestamps::try_new(ScalarBuffer::from(times.to_vec()))
                .expect("ascending timestamps"),
            SeriesFields::try_from_vec(vec![Samples::from_float(Float64Array::from(values))])
                .expect("one sample per timestamp per field"),
            is_last,
        )
        .expect("a legal raw chunk")
    }

    /// One chunk of the fixture series: carrying `metric`, or naming it by [`host_key`] instead.
    fn fixture_chunk(metric: Option<SeriesLabels>) -> RawSeriesChunk {
        RawSeriesChunk::try_new(
            &series_schema(&declared_fields()),
            host_key(),
            metric,
            RawTimestamps::try_new(ScalarBuffer::from(vec![1000i64, 2000, 3000]))
                .expect("ascending timestamps"),
            SeriesFields::try_from_vec(vec![Samples::from_float(Float64Array::from(vec![
                Some(1.0),
                Some(2.5),
                None,
            ]))])
            .expect("one sample per timestamp per field"),
            true,
        )
        .expect("a legal raw chunk")
    }

    /// The frame this node publishes for `fields`.
    fn root_frame(fields: &[String]) -> SchemaRef {
        frame_schema(fields).expect("the fixture frame is legal")
    }

    /// The frame a child declares over this node's fields.
    fn child_frame(decode: Option<&LabelDecodeSpec>, ordering: SeriesOrdering) -> SchemaRef {
        let schema = series_schema(&declared_fields());
        let (labels, decode) = match decode {
            Some(decode) => (FrameLabelMode::Key, Some(decode)),
            None => (FrameLabelMode::Explicit, None),
        };
        frame_schema_with(&schema, labels, decode, ordering)
            .expect("the fixture declares one frame")
    }

    /// The one frame batch of `chunk`, declared under `frame`.
    fn frame_batch(
        chunk: &RawSeriesChunk,
        decode: Option<&LabelDecodeSpec>,
        frame: &SchemaRef,
    ) -> RecordBatch {
        let labels = match decode {
            Some(_) => FrameLabelMode::Key,
            None => FrameLabelMode::Explicit,
        };
        let packed =
            pack_raw_series_chunk(&series_schema(&declared_fields()), labels, decode, chunk)
                .expect("the fixture chunk packs");
        assert_eq!(1, packed.len(), "one chunk is one frame row");
        RecordBatch::try_new(Arc::clone(frame), packed[0].columns().to_vec())
            .expect("the packed columns match the declared frame")
    }

    /// A child leaf answering `batches` under `frame`, in one partition.
    fn framed_child(frame: SchemaRef, batches: Vec<RecordBatch>) -> Arc<dyn ExecutionPlan> {
        Arc::new(DataSourceExec::new(Arc::new(
            MemorySourceConfig::try_new(&[batches], frame, None)
                .expect("the fixture batches match their frame"),
        )))
    }

    /// Every batch this node publishes for its one partition.
    async fn publish(root: &Arc<dyn ExecutionPlan>) -> Vec<RecordBatch> {
        let published = root
            .execute(0, SessionContext::default().task_ctx())
            .expect("the fixture root has one partition");
        published.try_collect().await.expect("the frame publishes")
    }

    /// The error this node reports instead of publishing anything more.
    async fn publish_error(root: &Arc<dyn ExecutionPlan>) -> String {
        let mut stream = root
            .execute(0, SessionContext::default().task_ctx())
            .expect("the fixture root has one partition");
        loop {
            match stream.try_next().await {
                Ok(Some(_)) => continue,
                Ok(None) => panic!("the malformed sequence was published instead of rejected"),
                Err(error) => return error.to_string(),
            }
        }
    }

    /// The frame this node decided to forward, if it forwards at all.
    fn forwarded_frame_of(plan: &Arc<dyn ExecutionPlan>) -> Option<SchemaRef> {
        plan.downcast_ref::<RawSeriesSourceExec>()
            .expect("the fixture root is the region's raw source")
            .pass_through
            .clone()
    }

    /// Only the native scan's own frames are forwarded.
    ///
    /// A frame schema alone proves nothing about the payload: the same frame can come from a
    /// producer that never validated a sequence. The scan is the one chain that packs through the
    /// sequence validator, so it is the only child trusted without decoding, and a wrapper that
    /// moves no rows keeps that trust.
    #[test]
    fn only_a_scan_chain_is_trusted_to_forward_its_frames() {
        let schema = series_schema(&declared_fields());
        let canonical = child_frame(None, SeriesOrdering::KeyThenTime);

        let memory = framed_child(Arc::clone(&canonical), Vec::new());
        assert!(
            pass_through_frame(&memory, &canonical, &schema).is_none(),
            "an identical frame from an unverified producer still needs decoding"
        );

        let scan = per_series_scan_with(1, Vec::new(), true, SeriesOrdering::KeyThenTime);
        let scan_frame = scan.schema();
        assert_eq!(
            canonical.as_ref(),
            scan_frame.as_ref(),
            "the scan writes the very frame the unverified child was refused for"
        );
        assert!(
            pass_through_frame(&scan, &scan_frame, &schema).is_some(),
            "the scan validated its own chunks while packing them"
        );

        let wrapped: Arc<dyn ExecutionPlan> = Arc::new(CooperativeExec::new(scan));
        let wrapped_frame = wrapped.schema();
        assert!(
            pass_through_frame(&wrapped, &wrapped_frame, &schema).is_some(),
            "a cooperative wrapper moves rows, not series, so the scan's validation still holds"
        );

        let coalesced: Arc<dyn ExecutionPlan> =
            Arc::new(CoalescePartitionsExec::new(per_series_scan(2)));
        let coalesced_frame = coalesced.schema();
        assert!(
            pass_through_frame(&coalesced, &coalesced_frame, &schema).is_none(),
            "a node that merges partitions may hand rows on in any order, so it is not a scan"
        );
    }

    /// A per-series scan's frames are published, not decoded and re-encoded.
    ///
    /// The columns are handed on as they are, and this node's declared frame is what a decode and a
    /// re-encode would produce anyway, so the only thing a batch needs is this node's own
    /// declaration - including the ordering, which the scan promises more strongly than this node
    /// does.
    #[tokio::test]
    async fn a_per_series_scan_frame_is_published_without_decoding_it() {
        let scan = per_series_scan_with(
            1,
            vec![series_chunk("a", &[1000, 2000], true)],
            true,
            SeriesOrdering::KeyThenTime,
        );
        let root = raw_source(Arc::clone(&scan));
        assert!(
            forwarded_frame_of(&root).is_some(),
            "the scan's frame is forwarded"
        );

        let published = publish(&root).await;
        assert_eq!(
            SeriesOrdering::KeyThenTime,
            series_frame_ordering(scan.schema().as_ref()).expect("a declared ordering"),
            "the scan promises key-then-time"
        );
        assert_eq!(1, published.len(), "one batch in, one batch out");
        assert_eq!(
            root.schema().as_ref(),
            published[0].schema().as_ref(),
            "the batch is published under this node's own frame"
        );
        assert_eq!(
            SeriesOrdering::Contiguous,
            series_frame_ordering(published[0].schema().as_ref()).expect("a declared ordering"),
            "the scan's finer promise is exchanged for this node's own"
        );

        // The bytes are the scan's own: re-declaring the scan's batch under this node's frame is
        // exactly what the published batch is.
        let scan_batches = publish(&scan).await;
        assert_eq!(1, scan_batches.len(), "the scan publishes one batch");
        let re_declared = RecordBatch::try_new(
            root_frame(&declared_fields()),
            scan_batches[0].columns().to_vec(),
        )
        .expect("the same columns under this node's frame");
        assert_eq!(
            vec![re_declared],
            published,
            "forwarding re-declares a batch, it never rewrites one"
        );
    }

    #[tokio::test]
    async fn a_cooperative_scan_hands_over_the_original_timestamp_buffer() {
        let input = series_chunk("a", &[1000, 2000], true);
        let timestamps = input.time.as_buffer().clone();
        let scan = per_series_scan_with(1, vec![input], true, SeriesOrdering::KeyThenTime);
        let root = raw_source(Arc::new(CooperativeExec::new(Arc::clone(&scan))));
        let raw_source = root.downcast_ref::<RawSeriesSourceExec>().unwrap();
        let mut chunks = raw_source
            .execute_series(0, SessionContext::new().task_ctx())
            .unwrap();

        let first = chunks.next().await.unwrap().unwrap();
        let SeriesChunk::Raw(raw) = first.chunk() else {
            panic!("expected raw series");
        };
        assert_eq!(raw.time.as_buffer().as_ptr(), timestamps.as_ptr());
        assert_eq!(raw.time.as_buffer(), &timestamps);
        assert!(raw.is_last);
        assert!(chunks.next().await.is_none());
        let metrics = scan.metrics().unwrap();
        assert!(metrics.iter().any(|metric| {
            matches!(metric.value(), MetricValue::OutputBytes(bytes) if bytes.value() > 0)
        }));
    }

    /// A child whose frame is this node's own is still decoded when nothing vouches for it.
    ///
    /// This is the case the shortcut must refuse: byte-identical declaration, unverified payload.
    /// The decoded path re-encodes the batch, so no row of an unvalidated producer is published as
    /// it arrived.
    #[tokio::test]
    async fn an_unverified_child_keeps_the_pack_path_even_with_this_nodes_frame() {
        let frame = child_frame(None, SeriesOrdering::KeyThenTime);
        let payload = series_chunk("a", &[1000, 2000, 3000], true);
        let batch = frame_batch(&payload, None, &frame);
        let root = raw_source(framed_child(Arc::clone(&frame), vec![batch.clone()]));
        assert!(
            forwarded_frame_of(&root).is_none(),
            "a matching frame is not proof that its payload was validated"
        );

        let published = publish(&root).await;
        let expected = frame_batch(&payload, None, &root_frame(&declared_fields()));
        assert_eq!(vec![expected], published);
        assert!(
            !Arc::ptr_eq(batch.column(0), published[0].column(0)),
            "the unverified child's columns are re-encoded, not forwarded"
        );
    }

    /// A forwarded frame carries exactly what the decode-and-repack path publishes.
    ///
    /// The same series is offered twice: once through the scan, which this node forwards after
    /// exchanging the scan's key-then-time promise for its own `contiguous` one, and once through a
    /// child it cannot trust, which it decodes. The two outputs are the same frame, byte for byte,
    /// so forwarding is not an approximation of the old path.
    #[tokio::test]
    async fn a_forwarded_frame_carries_what_the_decoded_path_publishes() {
        let chunks = vec![series_chunk("a", &[1000, 2000], true)];

        let forwarded = publish(&raw_source(per_series_scan_with(
            1,
            chunks.clone(),
            true,
            SeriesOrdering::KeyThenTime,
        )))
        .await;

        let decoded_frame = child_frame(None, SeriesOrdering::Interleaved);
        let decoded = publish(&raw_source(framed_child(
            Arc::clone(&decoded_frame),
            chunks
                .iter()
                .map(|chunk| frame_batch(chunk, None, &decoded_frame))
                .collect(),
        )))
        .await;

        assert_eq!(1, forwarded.len(), "the forwarded batch is not split");
        assert_eq!(1, decoded.len(), "the decoded path flushes one batch");
        assert_eq!(
            forwarded, decoded,
            "both paths publish the same frame, so the shortcut changes no byte"
        );
    }

    /// A malformed sequence from a child this node does not trust is rejected, not published.
    ///
    /// The chunk-local checks a frame cannot see are exactly what the shortcut would skip: a chain
    /// that never closes, a key that recurs after its final chunk, timestamps that go back across
    /// chunks, and keys that go back under key-then-time order. Each child here declares a frame
    /// and packs legal chunks, so only the decode path's cross-chunk validation catches them.
    #[tokio::test]
    async fn an_unverified_child_malformed_sequences_are_rejected() {
        struct Case {
            name: &'static str,
            chunks: Vec<RawSeriesChunk>,
            ordering: SeriesOrdering,
            error: &'static str,
        }

        let cases = vec![
            Case {
                name: "a chain that never closes",
                chunks: vec![series_chunk("a", &[1000], false)],
                ordering: SeriesOrdering::Contiguous,
                error: "ended before key was final",
            },
            Case {
                name: "a key that recurs after its final chunk",
                chunks: vec![
                    series_chunk("a", &[1000], true),
                    series_chunk("a", &[2000], true),
                ],
                ordering: SeriesOrdering::Contiguous,
                error: "key recurred after final chunk",
            },
            Case {
                name: "a timestamp that goes back across chunks",
                chunks: vec![
                    series_chunk("a", &[3000], false),
                    series_chunk("a", &[2000], true),
                ],
                ordering: SeriesOrdering::Contiguous,
                error: "timestamps are not increasing across chunks",
            },
            Case {
                name: "a key that goes back under key-then-time order",
                chunks: vec![
                    series_chunk("b", &[1000], true),
                    series_chunk("a", &[2000], true),
                ],
                ordering: SeriesOrdering::KeyThenTime,
                error: "keys are not ordered",
            },
        ];

        for case in cases {
            let name = case.name;
            let frame = child_frame(None, case.ordering);
            let batches = case
                .chunks
                .iter()
                .map(|chunk| frame_batch(chunk, None, &frame))
                .collect();
            let root = raw_source(framed_child(Arc::clone(&frame), batches));
            assert!(
                forwarded_frame_of(&root).is_none(),
                "{name}: an unverified producer is never forwarded"
            );
            let error = publish_error(&root).await;
            assert!(error.contains(case.error), "{name}: {error}");
        }
    }

    /// The forwarding path keeps the scan's own validation.
    ///
    /// A scan that ends before closing its key is refused where it packs, so the frames this node
    /// forwards are the ones that already passed the checks the shortcut would skip.
    #[tokio::test]
    async fn a_forwarded_scan_still_reports_a_malformed_sequence() {
        let root = raw_source(per_series_scan_with(
            1,
            vec![series_chunk("a", &[1000], false)],
            true,
            SeriesOrdering::Contiguous,
        ));
        assert!(
            forwarded_frame_of(&root).is_some(),
            "the scan's frame is forwarded"
        );

        let error = publish_error(&root).await;
        assert!(error.contains("ended before key was final"), "{error}");
    }

    /// A key-encoded child is decoded, not forwarded: its frame names its labels by its key.
    ///
    /// Decoding `{host="a"}` from the declared description has to land on the same explicit frame
    /// the labels themselves would have produced.
    #[tokio::test]
    async fn a_key_encoded_child_frame_is_decoded() {
        let decode = host_decode();
        let keyed_frame = child_frame(Some(&decode), SeriesOrdering::KeyThenTime);
        let keyed = frame_batch(&fixture_chunk(None), Some(&decode), &keyed_frame);
        let published = publish(&raw_source(framed_child(keyed_frame, vec![keyed]))).await;

        let explicit_frame = child_frame(None, SeriesOrdering::Contiguous);
        let expected = frame_batch(
            &fixture_chunk(Some(fixture_labels())),
            None,
            &explicit_frame,
        );
        assert_eq!(
            vec![expected],
            published,
            "the decoded key publishes the explicit frame's own bytes"
        );
    }

    /// A child frame this node would not have written is re-encoded even when it is explicit.
    ///
    /// The extra metadata is not this node's declaration, so forwarding the batch would publish
    /// rows under a frame they were not written against; the decoded path rewrites them instead.
    #[tokio::test]
    async fn a_foreign_explicit_child_frame_keeps_the_pack_path() {
        let canonical = child_frame(None, SeriesOrdering::Contiguous);
        let mut metadata = canonical.metadata().clone();
        metadata.insert("application.note".to_string(), "foreign".to_string());
        let foreign = Arc::new(ArrowSchema::new_with_metadata(
            canonical.fields().clone(),
            metadata,
        ));
        let payload = fixture_chunk(Some(fixture_labels()));
        let batch = frame_batch(&payload, None, &foreign);
        let published = publish(&raw_source(framed_child(foreign, vec![batch.clone()]))).await;

        assert_eq!(1, published.len());
        assert_eq!(
            root_frame(&declared_fields()).as_ref(),
            published[0].schema().as_ref(),
            "the published frame is this node's, not the child's"
        );
        assert!(
            !Arc::ptr_eq(batch.column(0), published[0].column(0)),
            "the child's columns are rewritten, not forwarded"
        );
        let expected = frame_batch(&payload, None, &root_frame(&declared_fields()));
        assert_eq!(vec![expected], published);
    }

    /// A key-bound scan whose tags differ from the source's, in order, is refused when built.
    #[test]
    fn to_per_series_execution_plan_rejects_a_mismatched_scan_binding() {
        let narrow = || -> Arc<dyn ExecutionPlan> {
            local_projected_scan(&["host", "job"], &["host", "value", "ts"])
        };
        let source = raw_series_source_with_tags(&["host", "job"]);
        let error = source
            .to_per_series_execution_plan(narrow())
            .expect_err("the scan binds only one of the source's tags");
        assert!(
            error.to_string().contains("scan binding")
                && error.to_string().contains("[host]")
                && error.to_string().contains("[host, job]"),
            "{error}"
        );

        let cooperative: Arc<dyn ExecutionPlan> = Arc::new(CooperativeExec::new(narrow()));
        let error = source
            .to_per_series_execution_plan(cooperative)
            .expect_err("a cooperative wrapper keeps the narrower binding visible");
        assert!(error.to_string().contains("scan binding"), "{error}");

        let reordered: Arc<dyn ExecutionPlan> =
            local_projected_scan(&["job", "host"], &["host", "job", "value", "ts"]);
        let error = source
            .to_per_series_execution_plan(reordered)
            .expect_err("tag order is part of the binding");
        assert!(error.to_string().contains("scan binding"), "{error}");
    }

    /// Rebuilding the node keeps checking the binding of a replacement scan.
    #[test]
    fn replacing_a_child_with_a_mismatched_scan_binding_is_refused() {
        let full = || -> Arc<dyn ExecutionPlan> {
            local_projected_scan(&["host", "job"], &["host", "job", "value", "ts"])
        };
        let narrow = || -> Arc<dyn ExecutionPlan> {
            local_projected_scan(&["host", "job"], &["host", "value", "ts"])
        };
        let root = raw_series_source_with_tags(&["host", "job"])
            .to_per_series_execution_plan(full())
            .expect("the full scan binds the source's tags");

        let error = Arc::clone(&root)
            .replace_children(
                vec![narrow()],
                ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
            )
            .expect_err("a rebuild may not narrow the scan binding");
        assert!(
            error.to_string().contains("scan binding"),
            "the rebuild check names the binding: {error}"
        );

        let cooperative: Arc<dyn ExecutionPlan> = Arc::new(CooperativeExec::new(narrow()));
        let error = Arc::clone(&root)
            .replace_children(
                vec![cooperative],
                ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
            )
            .expect_err("a cooperative wrapper does not hide the narrower binding");
        assert!(error.to_string().contains("scan binding"), "{error}");

        let broad = full();
        let narrow_scan = narrow();
        let broad_frame = broad.schema();
        let narrow_frame = narrow_scan.schema();
        assert_eq!(
            narrow_frame.as_ref(),
            broad_frame.as_ref(),
            "the narrowed projection keeps the same explicit-label frame"
        );
        let coalesced: Arc<dyn ExecutionPlan> = Arc::new(CoalescePartitionsExec::new(narrow_scan));
        let error = Arc::clone(&root)
            .replace_children(
                vec![coalesced],
                ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
            )
            .expect_err("coalesced scan partitions do not hide the narrower binding");
        assert!(error.to_string().contains("scan binding"), "{error}");

        let framed = raw_source(framed_child(
            child_frame(None, SeriesOrdering::Contiguous),
            vec![],
        ));
        let mismatched = local_projected_scan(&["host", "job"], &["job", "value", "ts"]);
        let error = Arc::clone(&framed)
            .replace_children(
                vec![mismatched],
                ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
            )
            .expect_err("a child without a binding cannot vouch for a scan");
        assert!(error.to_string().contains("scan binding"), "{error}");
    }

    /// A complete binding is accepted, executes, and survives a matching rebuild.
    #[tokio::test]
    async fn a_complete_scan_binding_is_accepted_and_stays_usable() {
        let full = || -> Arc<dyn ExecutionPlan> {
            local_projected_scan(&["host", "job"], &["host", "job", "value", "ts"])
        };
        let root = raw_series_source_with_tags(&["host", "job"])
            .to_per_series_execution_plan(full())
            .expect("the scan binds every source tag in order");
        assert!(provenance(&root), "the scan keeps per-series provenance");
        let mut chunks = root
            .downcast_ref::<RawSeriesSourceExec>()
            .expect("the root is the raw source")
            .execute_series(0, SessionContext::new().task_ctx())
            .expect("the scan opens");
        assert!(chunks.next().await.is_none());

        let rebuilt = rebuilt_over(
            &root,
            Arc::new(CooperativeExec::new(full())) as Arc<dyn ExecutionPlan>,
        );
        assert!(
            provenance(&rebuilt),
            "a matching cooperative child keeps the binding"
        );

        let coalesced: Arc<dyn ExecutionPlan> = Arc::new(CoalescePartitionsExec::new(full()));
        assert!(
            !provenance(&rebuilt_over(&root, coalesced)),
            "a matching coalesced replacement is accepted but does not regain per-series provenance"
        );

        // `__name__` names the metric rather than a bound tag, including the multi-table form
        // that appends it to the source's tags.
        let named = raw_series_source_with_tags(&["host", "job", "__name__"])
            .to_per_series_execution_plan(full())
            .expect("the virtual metric name is not part of the scan binding");
        assert!(provenance(&named));

        let unbound = raw_series_source_with_tags(&["__name__"])
            .to_per_series_execution_plan(local_projected_scan(&["host", "job"], &["value", "ts"]))
            .expect("a source naming only the metric binds no scan tag");
        assert!(provenance(&unbound));
    }

    /// A child that is not a raw frame is refused while the plan is built.
    #[test]
    fn a_non_raw_child_is_refused_before_the_plan_runs() {
        let evaluated = Arc::new(SeriesSchema {
            fields: series_schema(&declared_fields()).fields.clone(),
            eval_grid: Some(Arc::new(
                EvalGrid::try_new(GridSpec::try_new(0, 1_000, 2).expect("a legal grid"))
                    .expect("a legal grid"),
            )),
        });
        let frame = frame_schema_with(
            &evaluated,
            FrameLabelMode::Explicit,
            None,
            SeriesOrdering::Contiguous,
        )
        .expect("an evaluated frame declares its grid");
        let error = RawSeriesSource::try_new(
            Arc::from("cpu"),
            vec!["host".to_string()],
            declared_fields(),
            LogicalPlan::EmptyRelation(EmptyRelation {
                produce_one_row: false,
                schema: Arc::new(DFSchema::empty()),
            }),
        )
        .expect("the source binds one metric")
        .to_per_series_execution_plan(framed_child(frame, vec![]))
        .expect_err("an evaluated child is not a raw frame");
        assert!(
            error.to_string().contains("expected a raw frame"),
            "the preflight decides, not the shortcut: {error}"
        );
    }
}
