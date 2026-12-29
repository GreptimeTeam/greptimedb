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

//! The children here are scripted [`TestChild`]s: each partition answers a list of steps, so a test
//! states which series a chunk belongs to, where it sits on the grid and whether it closes the series.
//! Frames are packed and unpacked by the helpers the real path uses. Timing-dependent properties use
//! partitions that stay silent until the test opens a [`Switch`], rather than sleeps.

use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::task::{Poll, Waker};
use std::time::Duration;

use datafusion::arrow::array::{Array, Float64Array, ListArray, StructArray, UInt32Array};
use datafusion::arrow::buffer::{Buffer, ScalarBuffer};
use datafusion::common::config::ConfigOptions;
use datafusion::datasource::memory::MemorySourceConfig;
use datafusion::execution::memory_pool::{GreedyMemoryPool, MemoryPool, UnboundedMemoryPool};
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_optimizer::ensure_coop::EnsureCooperative;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::execution_plan::Boundedness;
use datafusion::physical_plan::limit::LocalLimitExec;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::prelude::SessionContext;
use datatypes::data_type::ConcreteDataType;
use datatypes::series::Label;
use datatypes::series::aggregate_state::{
    AggregateStateKind, AggregateStateSchema, AggregateStateValues, StateComponent, StatePayload,
    StateSeries,
};
use datatypes::series::frame::{
    FrameLabelMode, LABEL_DECODE_VERSION, LabelDecodeColumn, LabelDecodeEncoding, LabelDecodeTag,
};
use datatypes::series::histogram::{
    BucketSideView, CounterResetHint, HistogramBatchBuilder, HistogramView,
};
use datatypes::series::raw::RawTimestamps;
use datatypes::series::samples::{FieldSpec, Samples, SeriesFields};
use datatypes::series::time::{EvalGrid, GridSpan, GridSpec, TimeAxis};
use futures::TryStreamExt;
use store_api::region_engine::RawLabelSource;

use super::*;
use crate::extension_plan::series_execution::series_execution_plan;
use crate::extension_plan::test_util::prepare_test_data;
use crate::grid_series::render_label_set;
use crate::native::execute::merge_workspace_bytes;
use crate::vector_match::MatchingLabels;
use common_query::series_frame::{pack_evaluated_series, pack_raw_series};

const GRID_START: i64 = 0;
const GRID_STEP: i64 = 1_000;
const GRID_LEN: u64 = 256;

/// The grid every frame of this module is addressed on: a value per second, 256 of them.
fn grid() -> Arc<EvalGrid> {
    Arc::new(
        EvalGrid::try_new(GridSpec::try_new(GRID_START, GRID_STEP, GRID_LEN).unwrap()).unwrap(),
    )
}

/// A frame schema of one field on [`grid`].
fn schema() -> Arc<SeriesSchema> {
    schema_on(GRID_LEN)
}

/// A frame schema of one field on the grid of `len` points.
fn schema_on(len: u64) -> Arc<SeriesSchema> {
    Arc::new(SeriesSchema {
        fields: Arc::from([FieldSpec {
            name: Arc::from("value"),
        }]),
        eval_grid: Some(Arc::new(
            EvalGrid::try_new(GridSpec::try_new(GRID_START, GRID_STEP, len).unwrap()).unwrap(),
        )),
    })
}

/// Complete labels of the `cpu` metric on one host.
fn labels(host: &str) -> SeriesLabels {
    SeriesLabels::try_new(
        Some(Arc::from("cpu")),
        vec![Label {
            name: Arc::from("host"),
            value: Arc::from(host),
        }],
    )
    .expect("the labels of these tests are legal")
}

fn histogram_chunk(metric: SeriesLabels, position: usize) -> (Series, bool) {
    histogram_rows_chunk(metric, position, 1)
}

fn histogram_rows_chunk(metric: SeriesLabels, position: usize, rows: usize) -> (Series, bool) {
    histogram_rows_chunk_with_sum(metric, position, rows, 3.0)
}

fn histogram_rows_chunk_with_sum(
    metric: SeriesLabels,
    position: usize,
    rows: usize,
    sum: f64,
) -> (Series, bool) {
    let schema = &schema();
    let mut builder = HistogramBatchBuilder::new();
    let mut indices = Vec::with_capacity(rows);
    let offsets = [0];
    let lengths = [4];
    let buckets = [1.0, 2.0, 3.0, 4.0];
    for _ in 0..rows {
        indices.push(
            builder
                .push(HistogramView {
                    schema: 0,
                    zero_threshold: 0.0,
                    sum,
                    count: 4.0,
                    zero_count: 0.0,
                    reset_hint: CounterResetHint::Unknown,
                    start_timestamp: None,
                    custom_values: &[0.5, 1.5, 2.5, 3.5],
                    positive: BucketSideView {
                        span_offsets: &offsets,
                        span_lengths: &lengths,
                        buckets: &buckets,
                    },
                    negative: BucketSideView {
                        span_offsets: &offsets,
                        span_lengths: &lengths,
                        buckets: &buckets,
                    },
                })
                .expect("histogram row builds"),
        );
    }
    let table = builder.finish().expect("histogram table builds");
    let fields = SeriesFields::one(
        Samples::try_from_histogram(datafusion::arrow::array::UInt32Array::from(indices), table)
            .expect("histogram indices reference their table"),
    );
    let time = TimeAxis::from_grid_spans(
        schema.eval_grid.clone().unwrap(),
        vec![GridSpan::new(position, rows)],
    )
    .expect("histogram rows lie on the grid");
    (Series::try_new(schema, metric, time, fields).unwrap(), true)
}

fn sparse_histogram_rows_chunk(
    metric: SeriesLabels,
    positions: impl IntoIterator<Item = usize>,
    rows: usize,
    sum: f64,
) -> (Series, bool) {
    let (mut series, is_last) = histogram_rows_chunk_with_sum(metric, 0, rows, sum);
    series.time = TimeAxis::from_grid_spans(
        schema().eval_grid.clone().unwrap(),
        positions
            .into_iter()
            .map(|position| GridSpan::new(position, 1))
            .collect(),
    )
    .expect("sparse histogram rows lie on the grid");
    (series, is_last)
}

fn sliced_chunks(metric: SeriesLabels) -> [(Series, bool); 2] {
    let schema = schema();
    let values = Arc::new(Float64Array::from(vec![1.0, 2.0, 3.0, 4.0]));
    [0, 2].map(|start| {
        let time = TimeAxis::from_grid_spans(
            schema.eval_grid.clone().unwrap(),
            vec![GridSpan::new(start, 2)],
        )
        .expect("slice lies on the grid");
        let samples = Samples::from_float(values.slice(start, 2));
        let series = Series::try_new(&schema, metric.clone(), time, SeriesFields::one(samples))
            .expect("sliced series builds");
        (series, start == 2)
    })
}

/// A single chain split into more output fragments than one frame can encode.
#[tokio::test]
async fn public_frame_retains_large_series_charge_until_remainder_is_dropped() {
    const FRAGMENTS: usize = 257;
    let metric = labels("frame-remainder");
    let series_schema = schema_on(FRAGMENTS as u64);
    let steps: Vec<Step> = (0..FRAGMENTS)
        .map(|position| {
            let time = TimeAxis::from_grid_spans(
                series_schema.eval_grid.clone().unwrap(),
                vec![GridSpan::new(position, 1)],
            )
            .unwrap();
            let fields = SeriesFields::one(Samples::from_float(Float64Array::from(vec![
                position as f64,
            ])));
            let series = Series::try_new(&series_schema, metric.clone(), time, fields).unwrap();
            Step::Chunk(series, position + 1 == FRAGMENTS)
        })
        .collect();
    // Every fragment is one float row, so the payload is at least one value per fragment: what the
    // read keeps of the unread remainder is measured in the values it holds, not in a figure this
    // test would have to charge the same way the read does.
    let payload = FRAGMENTS * std::mem::size_of::<f64>();
    let pool = Arc::new(GreedyMemoryPool::new(usize::MAX));
    let context = task_context(&pool);
    let plan = node(
        scripted_with_schema(vec![steps.clone()], Arc::clone(&series_schema)),
        1,
    );
    let mut frames = plan.execute(0, Arc::clone(&context)).unwrap();
    wait_until("the producer queues the completed series", || {
        producer_stopped(&execution(&plan))
    })
    .await;
    let first_frame = futures::future::poll_fn(|cx| frames.as_mut().poll_next(cx))
        .await
        .expect("public frame arrives")
        .expect("public frame succeeds");
    assert_eq!(
        256,
        first_frame.num_rows(),
        "first public RecordBatch is full"
    );
    assert!(
        pool.reserved() >= payload + merge_workspace_bytes(FRAGMENTS, 1, 1),
        "the unread remainder retains its payload plus merge workspace"
    );
    drop(frames);
    assert_eq!(
        0,
        pool.reserved(),
        "dropping output releases remainder charges"
    );
    drop(first_frame);

    let pool = Arc::new(GreedyMemoryPool::new(usize::MAX));
    let context = task_context(&pool);
    let plan = node(scripted_with_schema(vec![steps], series_schema), 1);
    let mut frames = plan.execute(0, Arc::clone(&context)).unwrap();
    let mut retained_frames = Vec::new();
    while let Some(frame) = futures::future::poll_fn(|cx| frames.as_mut().poll_next(cx)).await {
        retained_frames.push(frame.expect("public frame succeeds"));
    }
    assert_eq!(2, retained_frames.len());
    assert_eq!(256, retained_frames[0].num_rows());
    assert_eq!(1, retained_frames[1].num_rows());
    // The public frames are one series split by the encoder's row budget, so they are decoded as
    // one stream: only the last frame's row closes the chain.
    let frame_schema = retained_frames[0].schema();
    let decoded = unpack_evaluated_series(
        Box::pin(RecordBatchStreamAdapter::new(
            frame_schema,
            futures::stream::iter(std::mem::take(&mut retained_frames).into_iter().map(Ok)),
        )),
        None,
    )
    .unwrap();
    futures::pin_mut!(decoded);
    let mut values = Vec::new();
    let mut closures = 0usize;
    while let Some(item) = decoded.as_mut().next().await {
        let (series, is_last) = item.unwrap();
        closures += usize::from(is_last);
        let field = series.fields.get(0).expect("one field");
        for (position, row) in series.time.positions() {
            let value = match field.sample(row) {
                datatypes::series::samples::SampleRef::Float(value) => value,
                _ => panic!("expected float sample"),
            };
            values.push((position, value));
        }
    }
    assert_eq!(1, closures, "the split series closes exactly once");
    let expected_values = (0..FRAGMENTS)
        .map(|position| (position, position as f64))
        .collect::<Vec<_>>();
    assert_eq!(
        expected_values, values,
        "all decoded positions stay in order"
    );
    // The decoder still owns the frames it drained until it is dropped.
    let _ = decoded;
    drop(frames);
    assert_eq!(
        0,
        pool.reserved(),
        "dropping delivered batches releases all charges"
    );
}

/// The charge of a handed-over chunk is released with the chunk.
///
/// A chunk handed over in process has no packer to hold its reservation, so the reservation travels
/// with the value: the pool holds the bytes while the consumer holds the chunk, and not after.
#[tokio::test]
async fn a_handed_chunk_holds_its_charge_until_it_is_dropped() {
    const FRAGMENTS: usize = 257;
    let metric = labels("handed");
    let series_schema = schema_on(FRAGMENTS as u64);
    let steps: Vec<Step> = (0..FRAGMENTS)
        .map(|position| {
            let time = TimeAxis::from_grid_spans(
                series_schema.eval_grid.clone().unwrap(),
                vec![GridSpan::new(position, 1)],
            )
            .unwrap();
            let fields = SeriesFields::one(Samples::from_float(Float64Array::from(vec![
                position as f64,
            ])));
            let series = Series::try_new(&series_schema, metric.clone(), time, fields).unwrap();
            Step::Chunk(series, position + 1 == FRAGMENTS)
        })
        .collect();
    let pool = Arc::new(GreedyMemoryPool::new(usize::MAX));
    let context = task_context(&pool);
    let plan = node(
        scripted_with_schema(vec![steps], Arc::clone(&series_schema)),
        1,
    );
    let mut chunks = series_execution_plan(plan.as_ref())
        .expect("a router over evaluated frames hands its chunks over")
        .execute_series(0, Arc::clone(&context))
        .expect("the output is claimed once");
    wait_until("the producer queues the completed series", || {
        producer_stopped(&execution(&plan))
    })
    .await;

    // The owner publishes the one identity this read has once, merged, closed.
    let handed = futures::future::poll_fn(|cx| chunks.as_mut().poll_next(cx))
        .await
        .expect("the owner publishes its merged series")
        .expect("the publication arrives");
    let payload = FRAGMENTS * std::mem::size_of::<f64>();
    assert!(
        pool.reserved() >= payload + merge_workspace_bytes(FRAGMENTS, 1, 1),
        "a held chunk keeps its payload and its merge workspace: {} against at least {}",
        pool.reserved(),
        payload + merge_workspace_bytes(FRAGMENTS, 1, 1)
    );

    // Dropping the value is what releases it: the reservation rides with the chunk.
    let held = pool.reserved();
    drop(handed);
    let after = pool.reserved();
    assert!(
        after + payload <= held,
        "drop gives back at least the payload: {held} held, {after} still reserved, {payload} of values"
    );
    assert!(
        after < held,
        "the reservation was released, not merely replaced"
    );
    assert!(
        futures::future::poll_fn(|cx| chunks.as_mut().poll_next(cx))
            .await
            .is_none(),
        "the output ends after its one publication"
    );
    drop(chunks);
    assert_eq!(0, pool.reserved(), "the finished read holds nothing");
}

/// One evaluated chunk: `len` rows from grid position `start`, and whether it closes its series.
///
/// A chunk of no rows is the closing chunk a series sends when nothing is left of it, which is a
/// shape of its own: it carries the finality and no position.
fn chunk(metric: SeriesLabels, start: usize, len: usize, is_last: bool) -> (Series, bool) {
    let schema = schema();
    let spans = if len == 0 {
        Vec::new()
    } else {
        vec![GridSpan::new(start, len)]
    };
    let time = TimeAxis::from_grid_spans(schema.eval_grid.clone().unwrap(), spans)
        .expect("one run on the grid");
    let values = (0..len)
        .map(|index| Some((start + index) as f64))
        .collect::<Vec<_>>();
    let fields = SeriesFields::one(Samples::from_float(Float64Array::from(values)));
    (
        Series::try_new(&schema, metric, time, fields).expect("a chunk of this schema"),
        is_last,
    )
}

/// One step of a scripted child partition.
#[derive(Clone)]
enum Step {
    /// A chunk and its finality.
    Chunk(Series, bool),
    /// The child fails here.
    Error,
    /// The child fails here with a message of its own, for a test that has to tell two failures apart.
    ErrorSaying(&'static str),
}

impl Step {
    fn chunk((series, is_last): (Series, bool)) -> Self {
        Self::Chunk(series, is_last)
    }
}

/// What one scripted step hands over.
fn step_answer(step: Step) -> Result<(Series, bool), BoxedError> {
    match step {
        Step::Chunk(series, is_last) => Ok((series, is_last)),
        Step::Error => Err(boxed(DataFusionError::Execution(
            "scripted child failure".to_string(),
        ))),
        Step::ErrorSaying(message) => Err(boxed(DataFusionError::Execution(message.to_string()))),
    }
}

type OpenPartition =
    dyn Fn(usize) -> DataFusionResult<SendableRecordBatchStream> + Send + Sync + 'static;

/// A leaf child whose partition `i` is the frame stream `open(i)` returns.
struct TestChild {
    open: Box<OpenPartition>,
    properties: Arc<PlanProperties>,
}

impl TestChild {
    fn plan(
        frame: SchemaRef,
        partitions: usize,
        open: impl Fn(usize) -> DataFusionResult<SendableRecordBatchStream> + Send + Sync + 'static,
    ) -> Arc<dyn ExecutionPlan> {
        let properties = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(frame),
            Partitioning::UnknownPartitioning(partitions),
            EmissionType::Incremental,
            Boundedness::Bounded,
        ));
        Arc::new(Self {
            open: Box::new(open),
            properties,
        })
    }

    /// A child over evaluated frames of `series_schema`; partition `i` packs `open(i)`.
    fn evaluated<S>(
        series_schema: Arc<SeriesSchema>,
        partitions: usize,
        open: impl Fn(usize) -> S + Send + Sync + 'static,
    ) -> Arc<dyn ExecutionPlan>
    where
        S: Stream<Item = Result<(Series, bool), BoxedError>> + Send + 'static,
    {
        let frame = pack_evaluated_series(
            Box::pin(futures::stream::empty()),
            Arc::clone(&series_schema),
        )
        .expect("an evaluated schema declares a frame")
        .schema();
        Self::plan(frame, partitions, move |partition| {
            pack_evaluated_series(Box::pin(open(partition)), Arc::clone(&series_schema))
        })
    }

    fn partitions(&self) -> usize {
        self.properties.partitioning.partition_count()
    }
}

impl fmt::Debug for TestChild {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.debug_struct("TestChild")
            .field("partitions", &self.partitions())
            .finish()
    }
}

impl DisplayAs for TestChild {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut Formatter) -> fmt::Result {
        write!(f, "TestChild: partitions={}", self.partitions())
    }
}

impl ExecutionPlan for TestChild {
    fn name(&self) -> &str {
        "TestChild"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        Vec::new()
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> DataFusionResult<TreeNodeRecursion>,
    ) -> DataFusionResult<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
        assert!(children.is_empty(), "a test child has no children");
        Ok(self)
    }

    fn execute(
        &self,
        partition: usize,
        _context: Arc<TaskContext>,
    ) -> DataFusionResult<SendableRecordBatchStream> {
        if partition >= self.partitions() {
            return Err(DataFusionError::Execution(format!(
                "test child has no partition {partition}"
            )));
        }
        (self.open)(partition)
    }
}

/// A child whose partitions answer `steps`, one partition per list.
fn scripted(steps: Vec<Vec<Step>>) -> Arc<dyn ExecutionPlan> {
    scripted_with_schema(steps, schema())
}

fn scripted_with_schema(
    steps: Vec<Vec<Step>>,
    series_schema: Arc<SeriesSchema>,
) -> Arc<dyn ExecutionPlan> {
    TestChild::evaluated(series_schema, steps.len(), move |partition| {
        futures::stream::iter(steps[partition].clone().into_iter().map(step_answer))
    })
}

/// A task context whose memory pool is `pool`, so what the node charges can be read afterwards.
fn task_context(pool: &Arc<GreedyMemoryPool>) -> Arc<TaskContext> {
    let runtime = RuntimeEnvBuilder::new()
        .with_memory_pool(Arc::clone(pool) as Arc<dyn MemoryPool>)
        .build()
        .expect("the runtime environment builds");
    Arc::new(TaskContext::default().with_runtime(Arc::new(runtime)))
}

/// The node over `child` routing into `outputs` partitions.
fn node(child: Arc<dyn ExecutionPlan>, outputs: usize) -> Arc<SeriesRepartitionExec> {
    Arc::new(SeriesRepartitionExec::try_new(child, outputs).expect("the node is built"))
}

/// The raw schema of these tests: one float field.
fn raw_schema() -> Arc<SeriesSchema> {
    Arc::new(SeriesSchema {
        fields: Arc::from([FieldSpec {
            name: "value".into(),
        }]),
        eval_grid: None,
    })
}

/// One chunk of primary key `key`, carrying `metric`'s labels, over `times`/`values`.
fn raw_chunk(
    key: &str,
    metric: Option<SeriesLabels>,
    times: &[i64],
    values: Vec<Option<f64>>,
    last: bool,
) -> RawSeriesChunk {
    let schema = raw_schema();
    let fields = vec![Samples::from_float(Float64Array::from(values))];
    RawSeriesChunk::try_new(
        &schema,
        Buffer::from_slice_ref(key.as_bytes()),
        metric,
        RawTimestamps::try_new(ScalarBuffer::from(times.to_vec())).expect("ascending timestamps"),
        SeriesFields::try_from_vec(fields).expect("one sample per timestamp per field"),
        last,
    )
    .expect("a legal raw chunk")
}

/// The description a dense key of one string column `host` declares.
///
/// A region hands this node what it scanned, and what it scanned names its labels rather than
/// carrying them, so this is the shape the node meets in a real plan.
fn host_decode() -> LabelDecodeSpec {
    LabelDecodeSpec {
        version: LABEL_DECODE_VERSION,
        metric_name: "m".to_string(),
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

/// One chunk of the dense key of `{host="<host>"}`, carrying no labels of its own.
fn keyed_raw_chunk(
    host: &str,
    times: &[i64],
    values: Vec<Option<f64>>,
    last: bool,
) -> RawSeriesChunk {
    let fields = vec![Samples::from_float(Float64Array::from(values))];
    RawSeriesChunk::try_new(
        &raw_schema(),
        crate::extension_plan::raw_series_source::tests::key_of(host),
        None,
        RawTimestamps::try_new(ScalarBuffer::from(times.to_vec())).expect("ascending timestamps"),
        SeriesFields::try_from_vec(fields).expect("one sample per timestamp per field"),
        last,
    )
    .expect("a legal raw chunk")
}

/// `{__name__="m", host="<host>"}`.
fn raw_metric(host: &str) -> SeriesLabels {
    SeriesLabels::try_new(
        Some(Arc::from("m")),
        vec![Label {
            name: Arc::from("host"),
            value: Arc::from(host),
        }],
    )
    .expect("legal labels")
}

/// One raw partition: its chunks, and an optional gate that keeps the stream open afterwards.
#[derive(Clone)]
struct RawPartition {
    chunks: Vec<RawSeriesChunk>,
    gate: Option<Arc<Switch>>,
    /// Whether the gate also holds the chunks, not only the end.
    gate_chunks: bool,
}

impl RawPartition {
    /// Hands `chunks` over and ends.
    fn new(chunks: Vec<RawSeriesChunk>) -> Self {
        Self {
            chunks,
            gate: None,
            gate_chunks: false,
        }
    }

    /// Hands `chunks` over, then holds its end until `gate` opens.
    fn open_until(chunks: Vec<RawSeriesChunk>, gate: &Arc<Switch>) -> Self {
        Self {
            chunks,
            gate: Some(Arc::clone(gate)),
            gate_chunks: false,
        }
    }

    /// Hands nothing over, not even its end, until `gate` opens.
    fn held_by(chunks: Vec<RawSeriesChunk>, gate: &Arc<Switch>) -> Self {
        Self {
            chunks,
            gate: Some(Arc::clone(gate)),
            gate_chunks: true,
        }
    }
}

struct RawScript {
    chunks: std::vec::IntoIter<RawSeriesChunk>,
    schema: Arc<SeriesSchema>,
    binding: store_api::region_engine::RawLabelSource,
    /// The description its frames declare, or `None` when they carry their labels.
    decode: Option<LabelDecodeSpec>,
    ordering: SeriesOrdering,
    gate: Option<Arc<Switch>>,
    gate_chunks: bool,
}

impl Stream for RawScript {
    type Item = Result<RawSeriesChunk, BoxedError>;
    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        if self.gate_chunks
            && let Some(gate) = &self.gate
            && !gate.is_open()
        {
            gate.wait(cx);
            return Poll::Pending;
        }
        if let Some(chunk) = self.chunks.next() {
            return Poll::Ready(Some(Ok(chunk)));
        }
        if let Some(gate) = &self.gate
            && !gate.is_open()
        {
            gate.wait(cx);
            return Poll::Pending;
        }
        Poll::Ready(None)
    }
}

impl RawSeriesStream for RawScript {
    fn schema(&self) -> &Arc<SeriesSchema> {
        &self.schema
    }
    fn label_source(&self) -> &store_api::region_engine::RawLabelSource {
        &self.binding
    }
    fn label_decode_spec(&self) -> Option<&LabelDecodeSpec> {
        self.decode.as_ref()
    }
    fn ordering(&self) -> SeriesOrdering {
        self.ordering
    }
}

/// A child whose partitions hand over raw chunks with explicit labels.
fn raw_scripted(partitions: Vec<RawPartition>) -> Arc<dyn ExecutionPlan> {
    raw_scripted_with_ordering(partitions, SeriesOrdering::Contiguous)
}

fn raw_scripted_with_ordering(
    partitions: Vec<RawPartition>,
    ordering: SeriesOrdering,
) -> Arc<dyn ExecutionPlan> {
    let frame = common_query::series_frame::raw_series_frame_schema_with_ordering(
        &raw_schema(),
        &RawLabelSource::Explicit,
        ordering,
    )
    .expect("a raw schema declares an explicit-label frame");
    raw_child(frame, partitions, None, ordering)
}

/// A child whose frames name their labels by their key, as a region's scan does.
fn raw_keyed(partitions: Vec<RawPartition>) -> Arc<dyn ExecutionPlan> {
    let decode = host_decode();
    let frame = common_query::series_frame::frame_schema_with(
        &raw_schema(),
        FrameLabelMode::Key,
        Some(&decode),
        SeriesOrdering::KeyThenTime,
    )
    .expect("a key schema declares a key frame and its ordering");
    raw_child(frame, partitions, Some(decode), SeriesOrdering::KeyThenTime)
}

/// The stream's ordering must match the plan's frame: the sequence validator and the receiver both
/// read it off the frame.
fn raw_child(
    frame: SchemaRef,
    partitions: Vec<RawPartition>,
    decode: Option<LabelDecodeSpec>,
    ordering: SeriesOrdering,
) -> Arc<dyn ExecutionPlan> {
    TestChild::plan(frame, partitions.len(), move |partition| {
        let spec = partitions[partition].clone();
        pack_raw_series(Box::pin(RawScript {
            chunks: spec.chunks.into_iter(),
            schema: raw_schema(),
            binding: RawLabelSource::Explicit,
            decode: decode.clone(),
            ordering,
            gate: spec.gate,
            gate_chunks: spec.gate_chunks,
        }))
    })
}

/// Every output partition of a raw plan, decoded, with the error it ended with if any.
async fn drain_raw_all(
    plan: &Arc<SeriesRepartitionExec>,
    context: &Arc<TaskContext>,
) -> Vec<Result<Vec<RawSeriesChunk>, BoxedError>> {
    let mut outputs = Vec::new();
    for partition in 0..plan.properties().partitioning.partition_count() {
        let frames = plan
            .execute(partition, Arc::clone(context))
            .expect("the partition exists");
        outputs.push(
            unpack_raw_series(frames, Some(raw_schema()))
                .expect("the frame decodes")
                .try_collect()
                .await,
        );
    }
    outputs
}

/// Matching routing over a key-labelled input puts one label set in one owner.
///
/// The two chunks of `host="a"` arrive in different partitions, as two scan partitions of one
/// series would. Their labels are only readable after decoding, so this fails if the node routes
/// before it decodes: the pieces would then land in different owners instead of joining.
///
/// The frame may present the merged identity as several chunks, one per source segment; only the
/// last closes it.
#[tokio::test]
async fn matching_routes_a_key_labelled_input_by_its_decoded_labels() {
    let policy = MatchingLabels::On(vec![Arc::from("host")]);
    let child = raw_keyed(vec![
        RawPartition::new(vec![
            // `is_last` closes this input's contribution, not the series: the other input
            // still holds a piece of `host="a"`, and the two must reach one owner.
            keyed_raw_chunk("a", &[1], vec![Some(1.0)], true),
        ]),
        RawPartition::new(vec![
            keyed_raw_chunk("a", &[2], vec![Some(3.0)], true),
            keyed_raw_chunk("b", &[1], vec![Some(2.0)], true),
        ]),
    ]);
    let plan = Arc::new(
        raw_node_with_routing(child, 2, SeriesRouting::Matching(policy))
            .expect("matching accepts a key-labelled raw frame"),
    );
    let context = task_context(&Arc::new(GreedyMemoryPool::new(8 << 20)));
    let outputs = drain_raw_all(&plan, &context).await;
    // Which owner published each label set, its samples in order, and how many times it closed.
    let mut owners: std::collections::BTreeMap<String, (usize, Vec<i64>, usize)> =
        std::collections::BTreeMap::new();
    for (owner, output) in outputs.into_iter().enumerate() {
        for chunk in output.expect("each owner succeeds") {
            let host = render_label_set(&label_set(
                chunk
                    .metric
                    .as_ref()
                    .expect("a published chunk is labelled"),
            ));
            let entry = owners.entry(host).or_insert_with(|| (owner, Vec::new(), 0));
            assert_eq!(
                entry.0, owner,
                "one label set must land in one owner, not be split across two"
            );
            entry.1.extend(chunk.time.as_buffer().iter().copied());
            entry.2 += usize::from(chunk.is_last);
        }
    }
    let a = owners
        .get("{__name__=\"m\", host=\"a\"}")
        .unwrap_or_else(|| panic!("host a is published by one owner: {owners:?}"));
    assert_eq!(a.1, vec![1, 2], "both pieces of host a are one identity");
    assert_eq!(a.2, 1, "the identity is closed exactly once");
    let b = owners
        .get("{__name__=\"m\", host=\"b\"}")
        .unwrap_or_else(|| panic!("host b is published by one owner: {owners:?}"));
    assert_eq!(b.1, vec![1]);
    assert_eq!(b.2, 1, "the identity is closed exactly once");
}

/// `RawPrimaryKey` routing still groups a key-labelled input by its stored key.
///
/// Decoding is a side effect of the label-carrying output, not of the policy: the key is what this
/// policy hashes, so two pieces of one key must still meet in one owner even though the node had to
/// decode them to publish them.
#[tokio::test]
async fn raw_primary_key_still_groups_a_key_labelled_input_by_its_key() {
    let child = raw_keyed(vec![
        RawPartition::new(vec![keyed_raw_chunk("a", &[1], vec![Some(1.0)], true)]),
        RawPartition::new(vec![keyed_raw_chunk("a", &[2], vec![Some(3.0)], true)]),
    ]);
    let plan = raw_node(child, 2);
    let context = task_context(&Arc::new(GreedyMemoryPool::new(8 << 20)));
    let outputs = drain_raw_all(&plan, &context).await;
    let mut owners = Vec::new();
    for (owner, output) in outputs.into_iter().enumerate() {
        for chunk in output.expect("each owner succeeds") {
            assert_eq!(
                chunk.metric.as_ref(),
                Some(&raw_metric("a")),
                "the key decodes to the same labels in both pieces"
            );
            owners.extend(chunk.time.as_buffer().iter().map(|&time| (time, owner)));
        }
    }
    owners.sort();
    assert_eq!(
        vec![1, 2],
        owners.iter().map(|(time, _)| *time).collect::<Vec<_>>(),
        "both pieces are published with their samples"
    );
    assert_eq!(
        owners[0].1, owners[1].1,
        "two pieces of one stored key must meet in one owner"
    );
}

#[test]
fn canonical_labels_except_routes_histogram_buckets_and_metadata_together() {
    let routing = Routing::with_policy(
        97,
        SeriesRouting::CanonicalLabelsExcept(
            ["le", "__name__", "__type__", "__unit__"]
                .into_iter()
                .map(Arc::from)
                .collect::<Vec<_>>()
                .into(),
        ),
    );
    let group = |job: &str, le: &str, name: &str, unit: &str| {
        SeriesLabels::try_new(
            Some(Arc::from(name)),
            vec![
                Label {
                    name: Arc::from("job"),
                    value: Arc::from(job),
                },
                Label {
                    name: Arc::from("le"),
                    value: Arc::from(le),
                },
                Label {
                    name: Arc::from("__unit__"),
                    value: Arc::from(unit),
                },
            ],
        )
        .unwrap()
    };
    let owner = routing.output_labels(&group("api", "1", "m", "seconds"));
    assert_eq!(
        owner,
        routing.output_labels(&group("api", "+Inf", "n", "bytes"))
    );
    // Hash partitions can collide, so compare a set of distinct jobs, not an arbitrary pair.
    assert!((0..100).any(|job| {
        routing.output_labels(&group(&format!("job-{job}"), "1", "m", "seconds")) != owner
    }));
}

/// One `Group` state batch of `metric`, with one closed row at each of `positions`.
async fn group_state_batch(
    metric: &str,
    positions: impl IntoIterator<Item = usize>,
) -> RecordBatch {
    let series = schema();
    let rows = positions
        .into_iter()
        .map(|position| {
            let time = TimeAxis::from_grid_spans(
                series.eval_grid.clone().unwrap(),
                vec![GridSpan::new(position, 1)],
            )
            .unwrap();
            let state = StateSeries {
                metric: labels(metric),
                time,
                states: vec![vec![None]],
            };
            Ok((state, true))
        })
        .collect::<Vec<_>>();
    common_query::series_frame::pack_aggregate_state(
        Box::pin(futures::stream::iter(rows)),
        Arc::new(AggregateStateSchema::try_new(AggregateStateKind::Group, Vec::new()).unwrap()),
        series,
    )
    .unwrap()
    .try_collect::<Vec<_>>()
    .await
    .unwrap()
    .remove(0)
}

#[tokio::test]
async fn aggregate_state_router_slices_and_preserves_group_validity() {
    // Two producers both contribute to the same group, including the same grid point. Routing
    // must preserve both partial-state rows rather than treating a repeated point as a duplicate.
    let mut batches = vec![
        group_state_batch("same", [0, 1]).await,
        group_state_batch("same", [0, 2]).await,
    ];
    let child_schema = batches[0].schema();
    let child = MemorySourceConfig::try_new_exec(
        &[vec![batches.remove(0)], vec![batches.remove(0)]],
        child_schema,
        None,
    )
    .unwrap();
    let plan = Arc::new(SeriesRepartitionExec::try_new(child, 2).unwrap());
    let pool = Arc::new(GreedyMemoryPool::new(8 << 20));
    let context = task_context(&pool);
    let outputs = futures::future::join_all((0..2).map(|partition| {
        let plan = Arc::clone(&plan);
        let context = Arc::clone(&context);
        async move {
            plan.execute(partition, context)
                .unwrap()
                .try_collect::<Vec<_>>()
                .await
                .unwrap()
        }
    }))
    .await;
    let rows = outputs
        .into_iter()
        .flatten()
        .map(|batch| batch.num_rows())
        .sum::<usize>();
    assert_eq!(
        rows, 4,
        "both producers' rows are forwarded, including their overlapping point, without losing Group presence"
    );
    assert_eq!(pool.reserved(), 0, "terminal output releases state slices");
}

#[tokio::test]
async fn aggregate_state_slice_wrappers_remain_charged_until_terminal_cleanup() {
    let grid = grid();
    let fields = (0..16)
        .map(|index| FieldSpec {
            name: Arc::from(format!("slice_field_{index}")),
        })
        .collect::<Vec<_>>();
    let series = Arc::new(SeriesSchema {
        fields: fields.into(),
        eval_grid: Some(Arc::clone(&grid)),
    });
    let wire = Arc::new(
        AggregateStateSchema::try_new(
            AggregateStateKind::Avg,
            vec![
                StateComponent::Value,
                StateComponent::Mean,
                StateComponent::Compensation,
                StateComponent::Count,
                StateComponent::IncrementalMean,
            ],
        )
        .unwrap(),
    );
    const ROWS: usize = 8;
    let rows = (0..ROWS)
        .map(|position| {
            Ok((
                StateSeries {
                    metric: labels("many-slice-wrappers"),
                    time: TimeAxis::from_grid_spans(
                        Arc::clone(&grid),
                        vec![GridSpan::new(position, 1)],
                    )
                    .unwrap(),
                    states: vec![
                        vec![Some(StatePayload::Float(AggregateStateValues::default()))];
                        series.fields.len()
                    ],
                },
                true,
            ))
        })
        .collect::<Vec<_>>();
    let mut frames = common_query::series_frame::pack_aggregate_state(
        Box::pin(futures::stream::iter(rows)),
        Arc::clone(&wire),
        Arc::clone(&series),
    )
    .unwrap();
    let batch = frames
        .next()
        .await
        .expect("state batch is emitted")
        .expect("state batch packs successfully");
    assert_eq!(ROWS, batch.num_rows());
    let backing_bytes = std::mem::size_of::<RecordBatch>()
        + batch.num_columns() * std::mem::size_of::<datafusion::arrow::array::ArrayRef>()
        + batch.get_array_memory_size();
    let slice_wrappers = state_slice_wrapper_bytes(batch.schema().as_ref()).unwrap();
    // Hand-count the declared shape: 23 sliced array nodes; list values are not collected.
    // There are 17 struct-child refs and six root-column refs.
    use datafusion::arrow::array::{ArrayRef, BinaryArray, BooleanArray, StringArray};
    let node_bytes = std::mem::size_of::<StructArray>() * 2
        + std::mem::size_of::<ListArray>() * 18
        + std::mem::size_of::<BinaryArray>()
        + std::mem::size_of::<BooleanArray>()
        + std::mem::size_of::<StringArray>();
    let expected_wrappers =
        node_bytes + 23 * 2 * std::mem::size_of::<usize>() + 23 * std::mem::size_of::<ArrayRef>();
    assert_eq!(
        expected_wrappers, slice_wrappers,
        "schema-shape upper bound"
    );
    let child_schema = batch.schema();
    let child: Arc<dyn ExecutionPlan> =
        MemorySourceConfig::try_new_exec(&[vec![batch]], child_schema.clone(), None).unwrap();
    let budget =
        backing_bytes + ROWS * (slice_wrappers + std::mem::size_of::<Queued>()) + (4 << 10);
    let pool = Arc::new(GreedyMemoryPool::new(budget));
    let context = task_context(&pool);
    let shared = SharedExecution::start(
        &child,
        Routing::new(2),
        Arc::clone(&series),
        Some(Arc::clone(&wire)),
        &context,
        InputRead::Frames,
    )
    .unwrap();
    let owner = Routing::new(2).output_labels(&labels("many-slice-wrappers"));
    let (receiver, lease) = SharedExecution::claim(&shared, owner).expect("claim output");
    let mut output = StateBatchOutputStream {
        schema: child_schema,
        receiver,
        lease,
        retained: None,
        reported: false,
    };
    wait_until("state producer queues every slice", || {
        producer_stopped(&shared)
    })
    .await;
    let expected_payload_and_wrappers = backing_bytes + ROWS * slice_wrappers;
    assert!(
        pool.reserved() >= expected_payload_and_wrappers,
        "queued state slices retain one shared backing charge plus {ROWS} recursive wrapper charges: reserved {}, expected at least {expected_payload_and_wrappers}",
        pool.reserved()
    );
    // Inspect queued rows directly: all carry the same Arc parent, proving the producer does not
    // allocate a RecordBatch slice per row. The normal stream path slices only when polled.
    let mut batches = Vec::with_capacity(ROWS);
    let mut charges = Vec::with_capacity(ROWS);
    for _ in 0..ROWS {
        let message = output.receiver.recv().await.expect("a queued state row");
        let message = match message {
            Queued::StateBatch {
                batch,
                row,
                _charge,
                _metadata,
            } => {
                let row = row.expect("multi-output routing selects one row");
                assert!(row < ROWS);
                assert_eq!(1, batch.slice(row, 1).num_rows());
                charges.push(_charge);
                batch
            }
            _ => panic!("expected aggregate-state row"),
        };
        batches.push(message);
    }
    assert!(
        batches
            .windows(2)
            .all(|pair| Arc::ptr_eq(&pair[0], &pair[1]))
    );
    assert!(
        charges
            .windows(2)
            .all(|pair| Arc::ptr_eq(&pair[0], &pair[1])),
        "every row shares the same parent reservation"
    );
    assert!(pool.reserved() >= backing_bytes);
    drop(batches);
    drop(charges);
    assert!(
        output.next().await.is_none(),
        "state output drains to clean EOF"
    );
    drop(output);
    drop(shared);
    assert_eq!(
        0,
        pool.reserved(),
        "terminal cleanup releases slice reservations"
    );
}

/// Region exit forwards one packed frame, then Final routes its rows while retaining its parent
/// exactly once, even though Arrow's List slices still retain all of the component values.
#[tokio::test]
async fn chained_state_routers_share_parent_charge_for_multi_point_groups() {
    const GROUPS: usize = 128;
    const POINTS: usize = 60;
    const OUTPUTS: usize = 2;
    const COPIES: usize = 64;

    let series = schema();
    let wire = Arc::new(
        AggregateStateSchema::try_new(
            AggregateStateKind::Sum,
            vec![StateComponent::Value, StateComponent::Compensation],
        )
        .unwrap(),
    );
    let rows = (0..GROUPS)
        .map(|group| {
            let states = (0..POINTS)
                .map(|point| {
                    Some(StatePayload::Float(AggregateStateValues {
                        value: (group * POINTS + point) as f64,
                        compensation: -(point as f64),
                        ..Default::default()
                    }))
                })
                .collect();
            Ok((
                StateSeries {
                    metric: labels(&format!("group-{group:03}")),
                    time: TimeAxis::from_grid_spans(
                        series.eval_grid.clone().unwrap(),
                        vec![GridSpan::new(0, POINTS)],
                    )
                    .unwrap(),
                    states: vec![states],
                },
                true,
            ))
        })
        .collect::<Vec<_>>();
    let frames = common_query::series_frame::pack_aggregate_state(
        Box::pin(futures::stream::iter(rows)),
        Arc::clone(&wire),
        Arc::clone(&series),
    )
    .unwrap();
    let mut batches = frames.try_collect::<Vec<_>>().await.unwrap();
    assert_eq!(1, batches.len(), "all groups share one packed parent");
    let batch = batches.pop().unwrap();
    assert_eq!(GROUPS, batch.num_rows());
    let parent_payload = std::mem::size_of::<RecordBatch>()
        + batch.num_columns() * std::mem::size_of::<datafusion::arrow::array::ArrayRef>()
        + batch.get_array_memory_size();
    let wrappers = state_slice_wrapper_bytes(batch.schema().as_ref()).unwrap();
    let message = std::mem::size_of::<Queued>();
    // There are GROUPS output wrappers, OUTPUTS EOF messages, and briefly another parent during
    // handoff between routers. Once the producer stops, only one parent and those wrappers remain.
    let overhead = GROUPS * (wrappers + message) + OUTPUTS * message;
    let bound = parent_payload + overhead;
    let handoff_overhead = parent_payload + 2 * message + (4 << 10);
    let budget = bound + handoff_overhead;
    let duplicated_components = COPIES * GROUPS * POINTS * 2 * std::mem::size_of::<f64>();
    assert!(
        budget < duplicated_components,
        "64+ duplicated payloads must not fit"
    );

    let pool = Arc::new(GreedyMemoryPool::new(budget));
    let context = task_context(&pool);
    let child_schema = batch.schema();
    let probe_child =
        MemorySourceConfig::try_new_exec(&[vec![batch.clone()]], Arc::clone(&child_schema), None)
            .unwrap();
    let probe = Arc::new(SeriesRepartitionExec::try_new(probe_child, 1).unwrap());
    let mut probe_output = probe.execute(0, Arc::clone(&context)).unwrap();
    let forwarded = probe_output.next().await.unwrap().unwrap();
    assert_eq!(
        GROUPS,
        forwarded.num_rows(),
        "region exit forwards the packed frame"
    );
    assert!(
        Arc::ptr_eq(batch.column(3), forwarded.column(3)),
        "the region exit does not slice the state column"
    );
    assert!(
        probe_output.next().await.is_none(),
        "one parent is one message"
    );
    drop(forwarded);
    drop(probe_output);
    drop(probe);
    assert_eq!(0, pool.reserved(), "the region exit releases its charge");

    let child = MemorySourceConfig::try_new_exec(&[vec![batch]], child_schema, None).unwrap();
    let region = Arc::new(SeriesRepartitionExec::try_new(child, 1).unwrap());
    let final_router = Arc::new(SeriesRepartitionExec::try_new(region.clone(), OUTPUTS).unwrap());
    let mut outputs = (0..OUTPUTS)
        .map(|output| final_router.execute(output, Arc::clone(&context)).unwrap())
        .collect::<Vec<_>>();
    let final_shared = execution(&final_router);
    wait_until("the Final router queues its rows", || {
        !matches!(final_shared.ending(), Ending::Pending)
    })
    .await;
    let region_shared = execution(&region);
    assert!(matches!(region_shared.ending(), Ending::Finished));
    assert!(
        matches!(final_shared.ending(), Ending::Finished),
        "the bounded Final router must finish: {:?}",
        final_shared.ending()
    );
    let observed = pool.reserved();
    assert!(
        observed >= parent_payload,
        "the queued slices retain their parent"
    );
    assert!(
        observed <= bound,
        "queued rows must share their parent: observed {observed}, parent {parent_payload}, \
         overhead {overhead}, bound {bound}"
    );

    let decoder =
        SeriesFrameDecoder::try_new_aggregate_state(&wire, &series, FrameLabelMode::Explicit)
            .unwrap();
    let mut seen = vec![false; GROUPS];
    let mut owner_counts = [0; OUTPUTS];
    for (owner, output) in outputs.iter_mut().enumerate() {
        while let Some(batch) = output.next().await {
            let batch = batch.expect("the Final router must not exhaust the pool");
            assert_eq!(
                1,
                batch.num_rows(),
                "multi-output routing still splits rows"
            );
            for row in decoder.decode_aggregate_state(&batch).unwrap() {
                assert!(row.is_last());
                let group = row.metric().tags()[0]
                    .value
                    .strip_prefix("group-")
                    .unwrap()
                    .parse::<usize>()
                    .unwrap();
                assert!(!seen[group], "each group is routed exactly once");
                assert_eq!(owner, final_router.routing.output_labels(row.metric()));
                let fields = row.fields().unwrap();
                assert_eq!(POINTS, row.time().len());
                assert_eq!(1, fields.len(), "one series field per state row");
                let values = fields
                    .field_values(0, StateComponent::Value)
                    .unwrap()
                    .unwrap();
                let compensation = fields
                    .field_values(0, StateComponent::Compensation)
                    .unwrap()
                    .unwrap();
                for point in 0..row.time().len() {
                    assert!(fields.is_present(0, point).unwrap());
                    assert_eq!((group * POINTS + point) as f64, values.value(point));
                    assert_eq!(-(point as f64), compensation.value(point));
                }
                seen[group] = true;
                owner_counts[owner] += 1;
            }
        }
    }
    assert!(seen.into_iter().all(|seen| seen));
    assert!(owner_counts.into_iter().all(|count| count > 0));
    drop(outputs);
    drop(final_shared);
    drop(region_shared);
    drop(final_router);
    drop(region);
    assert_eq!(
        0,
        pool.reserved(),
        "terminal cleanup releases the parent and wrappers"
    );
}

#[tokio::test]
async fn aggregate_state_router_holds_charge_for_batch_handoff_until_eof() {
    let batch = group_state_batch("handoff", [0]).await;
    let child_schema = batch.schema();
    let child = MemorySourceConfig::try_new_exec(&[vec![batch]], child_schema, None).unwrap();
    let plan = Arc::new(SeriesRepartitionExec::try_new(child, 1).unwrap());
    let pool = Arc::new(GreedyMemoryPool::new(8 << 20));
    let context = task_context(&pool);
    let mut output = plan.execute(0, context).unwrap();

    let returned = futures::future::poll_fn(|cx| match output.as_mut().poll_next(cx) {
        Poll::Ready(Some(batch)) => Poll::Ready(batch),
        Poll::Ready(None) => panic!("state router emitted no batch"),
        Poll::Pending => Poll::Pending,
    })
    .await
    .unwrap();
    assert_eq!(1, returned.num_rows());
    assert!(
        pool.reserved() > 0,
        "router memory remains charged while the returned batch has not been admitted downstream"
    );

    assert!(
        futures::future::poll_fn(|cx| output.as_mut().poll_next(cx))
            .await
            .is_none(),
        "state router reaches EOF after its one batch"
    );
    assert_eq!(
        0,
        pool.reserved(),
        "router reservation is released at EOF while output, returned batch, and plan remain alive"
    );
    assert_eq!(1, returned.num_rows());
}

#[tokio::test]
async fn aggregate_state_router_cancelled_consumer_releases_queued_charge() {
    let batch = group_state_batch("cancel", 0..8).await;
    let child_schema = batch.schema();
    let child = MemorySourceConfig::try_new_exec(&[vec![batch]], child_schema, None).unwrap();
    let plan = Arc::new(SeriesRepartitionExec::try_new(child, 1).unwrap());
    let pool = Arc::new(GreedyMemoryPool::new(8 << 20));
    let context = task_context(&pool);
    let output = plan.execute(0, context).unwrap();
    wait_until("state producer queues its state", || pool.reserved() > 0).await;
    drop(output);
    wait_until("cancellation releases all queued charges", || {
        pool.reserved() == 0
    })
    .await;
}

/// A router that reads its child's chunks keeps the child's charge on the groups it hands over.
///
/// A `StateChunk::Row` is a zero-copy slice of its parent batch and `state_bytes` bills only the
/// slice, so the parent's charge must live as long as any row cut from it. The figure is read once the
/// streams, the router and the region are gone and only the held row is left.
#[tokio::test]
async fn a_chunk_fed_state_router_holds_the_parent_batch_until_its_row_is_dropped() {
    const GROUPS: usize = 32;
    const POINTS: usize = 4;
    let series = schema();
    let wire = Arc::new(
        AggregateStateSchema::try_new(
            AggregateStateKind::Sum,
            vec![StateComponent::Value, StateComponent::Compensation],
        )
        .unwrap(),
    );
    let rows = (0..GROUPS)
        .map(|group| {
            let states = (0..POINTS)
                .map(|point| {
                    Some(StatePayload::Float(AggregateStateValues {
                        value: (group * POINTS + point) as f64,
                        compensation: 0.0,
                        ..Default::default()
                    }))
                })
                .collect();
            Ok((
                StateSeries {
                    metric: labels(&format!("group-{group:03}")),
                    time: TimeAxis::from_grid_spans(
                        series.eval_grid.clone().unwrap(),
                        vec![GridSpan::new(0, POINTS)],
                    )
                    .unwrap(),
                    states: vec![states],
                },
                true,
            ))
        })
        .collect::<Vec<_>>();
    let batch = common_query::series_frame::pack_aggregate_state(
        Box::pin(futures::stream::iter(rows)),
        Arc::clone(&wire),
        Arc::clone(&series),
    )
    .unwrap()
    .try_collect::<Vec<_>>()
    .await
    .unwrap()
    .remove(0);
    assert_eq!(GROUPS, batch.num_rows(), "all groups share one parent");
    let parent_payload = std::mem::size_of::<RecordBatch>()
        + batch.num_columns() * std::mem::size_of::<datafusion::arrow::array::ArrayRef>()
        + batch.get_array_memory_size();
    let child_schema = batch.schema();
    let source: Arc<dyn ExecutionPlan> =
        MemorySourceConfig::try_new_exec(&[vec![batch]], child_schema, None).unwrap();
    // The region's exit forwards the packed frame, exactly as a region hands one over; the router
    // above it reads that node's chunks instead of its frames.
    let region: Arc<dyn ExecutionPlan> =
        Arc::new(SeriesRepartitionExec::try_new(source, 1).unwrap());
    let router = Arc::new(SeriesRepartitionExec::try_new(Arc::clone(&region), 2).unwrap());
    let pool = Arc::new(GreedyMemoryPool::new(usize::MAX));
    let context = task_context(&pool);
    let mut chunks = series_execution_plan(router.as_ref())
        .expect("a router hands its groups over")
        .execute_series(0, Arc::clone(&context))
        .expect("the output is claimed");
    // The other owner is claimed too, so the read ends on its own instead of being stopped: what the
    // pool counts afterwards is then what the streams released, not what an abort has yet to.
    let mut sibling = series_execution_plan(router.as_ref())
        .expect("a router hands its groups over")
        .execute_series(1, Arc::clone(&context))
        .expect("the second output is claimed once");
    let row = futures::future::poll_fn(|cx| chunks.as_mut().poll_next(cx))
        .await
        .expect("the router routes a group")
        .expect("a group arrives");
    assert!(
        matches!(row.chunk(), SeriesChunk::State(StateChunk::Row(_))),
        "a router reading another router's rows hands over rows: {:?}",
        row.chunk()
    );

    // Read the export to its end while keeping the one group: every charge the read had is released
    // as it finishes, except the one the group holds.
    chunks
        .by_ref()
        .try_collect::<Vec<_>>()
        .await
        .expect("the router's output ends instead of failing");
    sibling
        .by_ref()
        .try_collect::<Vec<_>>()
        .await
        .expect("the sibling output ends instead of failing");
    drop(chunks);
    drop(sibling);
    drop(router);
    drop(region);
    assert!(
        pool.reserved() >= parent_payload,
        "the held group keeps the parent batch it was cut from charged: {} reserved, {parent_payload} of parent",
        pool.reserved()
    );

    drop(row);
    assert_eq!(
        0,
        pool.reserved(),
        "dropping the last group of a finished read releases everything"
    );
}

/// Two producers contributing one group at the same grid point are two rows on the chunk path too,
/// never a duplicate collapsed into one.
#[tokio::test]
async fn a_duplicated_state_input_survives_the_chunk_path_as_it_does_the_frame_path() {
    // Two producers both contribute to the same group, including the same grid point.
    let mut batches = vec![
        group_state_batch("same", [0, 1]).await,
        group_state_batch("same", [0, 2]).await,
    ];
    let child_schema = batches[0].schema();
    let source: Arc<dyn ExecutionPlan> = MemorySourceConfig::try_new_exec(
        &[vec![batches.remove(0)], vec![batches.remove(0)]],
        child_schema,
        None,
    )
    .unwrap();
    // The region's exit publishes the producers' rows as chunks; the router above routes them.
    let region: Arc<dyn ExecutionPlan> =
        Arc::new(SeriesRepartitionExec::try_new(source, 1).unwrap());
    let plan = Arc::new(SeriesRepartitionExec::try_new(Arc::clone(&region), 2).unwrap());
    let pool = Arc::new(GreedyMemoryPool::new(usize::MAX));
    let context = task_context(&pool);
    let mut outputs = (0..2)
        .map(|output| {
            series_execution_plan(plan.as_ref())
                .expect("a router hands its groups over")
                .execute_series(output, Arc::clone(&context))
                .expect("each output is claimed once")
        })
        .collect::<Vec<_>>();
    let mut carried = Vec::new();
    for output in &mut outputs {
        for handed in output.by_ref().try_collect::<Vec<_>>().await.unwrap() {
            let (chunk, _charge) = handed.into_parts();
            let SeriesChunk::State(StateChunk::Row(row)) = chunk else {
                panic!("a chunk-fed state router hands over rows");
            };
            carried.push(
                row.time
                    .positions()
                    .map(|(point, _)| point)
                    .collect::<Vec<_>>(),
            );
        }
    }
    assert_eq!(
        4,
        carried.len(),
        "both producers' rows are forwarded, including their overlapping point: {carried:?}"
    );
    assert_eq!(
        2,
        carried.iter().filter(|points| points.contains(&0)).count(),
        "the point both producers contribute is two contributions, not one: {carried:?}"
    );
    assert!(
        carried.iter().any(|points| points.contains(&1))
            && carried.iter().any(|points| points.contains(&2)),
        "each producer's other point survives too: {carried:?}"
    );
    drop(outputs);
    drop(plan);
    drop(region);
    wait_until("the finished read releases everything", || {
        pool.reserved() == 0
    })
    .await;
}

/// A chunk of another state than the one this node declared is refused, as a batch of one is.
///
/// A state frame says what it is in its schema, so `read_state_batches` refuses a batch under any
/// other schema before routing a row of it. A chunk says the same thing on the value, and the chunk
/// path has to make the same check: a publication of another kind, layout or grid names state this
/// node's owners would merge as theirs, which is not a merge any declaration allows.
///
/// The reader is driven directly because no real producer publishes a declaration other than the
/// one it hands over.
#[tokio::test]
async fn a_state_router_refuses_a_chunk_of_another_state() {
    let series = schema();
    let declared = Arc::new(
        AggregateStateSchema::try_new(
            AggregateStateKind::Sum,
            vec![StateComponent::Value, StateComponent::Compensation],
        )
        .unwrap(),
    );
    // The same publication, declaring another aggregate on another grid.
    let other = Arc::new(crate::native::plan::AggregateStateSchema {
        group: crate::native::plan::Grouping::By(Arc::from([])),
        kind: AggregateStateKind::Count,
        components: Arc::from([StateComponent::Count]),
        accumulators: series.fields.clone(),
        grid: Arc::new(
            EvalGrid::try_new(GridSpec::try_new(GRID_START, GRID_STEP * 2, 2).unwrap()).unwrap(),
        ),
    });
    let declared_layout = Arc::new(crate::native::plan::AggregateStateSchema {
        group: crate::native::plan::Grouping::By(Arc::from([])),
        kind: AggregateStateKind::Sum,
        components: Arc::from([StateComponent::Value, StateComponent::Compensation]),
        accumulators: series.fields.clone(),
        grid: grid(),
    });
    let publication = |state: Arc<crate::native::plan::AggregateStateSchema>, charted: usize| {
        let grid = Arc::clone(&state.grid);
        let time = TimeAxis::from_grid_spans(grid, vec![GridSpan::new(charted, 1)]).unwrap();
        let states = (0..series.fields.len())
            .map(|_| vec![Some(StatePayload::Float(AggregateStateValues::default()))])
            .collect();
        HandedSeriesChunk::uncharged(SeriesChunk::State(StateChunk::Series {
            series: vec![StateSeries {
                metric: labels("handed"),
                time,
                states,
            }],
            state_schema: state,
            reservation: None,
        }))
    };
    let routing = Routing::new(2);
    let mut senders = Vec::new();
    let mut receivers = Vec::new();
    for _ in 0..routing.outputs {
        let (sender, receiver) = mpsc::unbounded_channel();
        senders.push(sender);
        receivers.push(receiver);
    }
    let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(usize::MAX));
    let read_ahead = MemoryConsumer::new("SeriesRepartitionStateTest").register(&pool);

    let mut chunks: SendableSeriesStream =
        Box::pin(futures::stream::iter(vec![Ok(publication(other, 0))]));
    let stop = read_state_chunks(
        &mut chunks,
        0,
        &routing,
        &senders,
        &read_ahead,
        &declared,
        &series,
    )
    .await;
    let Stop::Failed(error) = stop else {
        panic!("a publication of another state is refused");
    };
    assert!(
        error
            .to_string()
            .contains("aggregate state chunk schema mismatch"),
        "{error}"
    );
    assert!(
        receivers
            .iter_mut()
            .all(|receiver| receiver.try_recv().is_err()),
        "nothing of another state is routed"
    );

    // The same publication declared as this node declared it is routed.
    let mut chunks: SendableSeriesStream = Box::pin(futures::stream::iter(vec![Ok(publication(
        declared_layout,
        1,
    ))]));
    let stop = read_state_chunks(
        &mut chunks,
        0,
        &routing,
        &senders,
        &read_ahead,
        &declared,
        &series,
    )
    .await;
    assert!(matches!(stop, Stop::Ended), "the declared state is routed");
    let queued = receivers
        .iter_mut()
        .filter_map(|receiver| receiver.try_recv().ok())
        .collect::<Vec<_>>();
    assert_eq!(1, queued.len(), "the one group is queued once");
    assert!(
        matches!(queued[0], Queued::StateChunk { .. }),
        "a group reaches its owner as the group it is"
    );
}

/// The raw owner over `child` routing by an explicit policy.
fn raw_node_with_routing(
    child: Arc<dyn ExecutionPlan>,
    outputs: usize,
    routing: SeriesRouting,
) -> DataFusionResult<SeriesRepartitionExec> {
    SeriesRepartitionExec::try_new_with_routing(child, outputs, routing)
}

/// The raw owner over `child` grouping by complete stored primary key.
fn raw_node(child: Arc<dyn ExecutionPlan>, outputs: usize) -> Arc<SeriesRepartitionExec> {
    Arc::new(
        SeriesRepartitionExec::try_new_with_routing(child, outputs, SeriesRouting::RawPrimaryKey)
            .expect("the raw owner is built"),
    )
}

/// Every chunk of `plan`'s one output, decoded, plus the error it ended with if any.
async fn drain_raw(
    plan: &Arc<SeriesRepartitionExec>,
    context: &Arc<TaskContext>,
) -> (Vec<RawSeriesChunk>, Option<BoxedError>) {
    let frames = plan
        .execute(0, Arc::clone(context))
        .expect("partition 0 exists");
    let mut decoded = unpack_raw_series(frames, Some(raw_schema())).expect("the frame decodes");
    let mut chunks = Vec::new();
    while let Some(next) = decoded.next().await {
        match next {
            Ok(chunk) => chunks.push(chunk),
            Err(error) => return (chunks, Some(error)),
        }
    }
    (chunks, None)
}

/// Every output partition of `plan`, decoded, and the error it ended with if it ended with one.
///
/// All partitions are read at once, as in normal execution. Draining them concurrently makes this
/// helper work for outputs that can publish before global EOF as well as outputs that cannot.
async fn drain(
    plan: &Arc<dyn ExecutionPlan>,
    context: &Arc<TaskContext>,
) -> Vec<Result<Vec<(Series, bool)>, BoxedError>> {
    let mut streams = Vec::new();
    for partition in 0..plan.properties().partitioning.partition_count() {
        let stream = plan
            .execute(partition, Arc::clone(context))
            .expect("the output executes");
        streams.push(
            unpack_evaluated_series(stream, None).expect("the output declares an evaluated frame"),
        );
    }
    futures::future::join_all(
        streams
            .into_iter()
            .map(|stream| stream.try_collect::<Vec<_>>()),
    )
    .await
}

/// The evaluated view of one owner publication, for tests that drive the internal stream.
fn evaluated(output: ReadyOutput) -> (Series, bool) {
    match output {
        ReadyOutput::Evaluated(series) => (series, true),
        ReadyOutput::Raw(_) => panic!("an evaluated output carried a raw chunk"),
    }
}

/// The output partition of `plan` at `partition`, as the frame stream a consumer reads.
fn output<P: ExecutionPlan + ?Sized>(
    plan: &Arc<P>,
    partition: usize,
    context: &Arc<TaskContext>,
) -> SendableEvaluatedSeriesStream {
    unpack_evaluated_series(
        plan.execute(partition, Arc::clone(context))
            .expect("the output executes"),
        None,
    )
    .expect("the output declares an evaluated frame")
}

/// The labels of a chunk in the form a failure message can show.
fn named(metric: &SeriesLabels) -> String {
    render_label_set(&label_set(metric))
}

/// What one chunk says, in the terms a test compares: its canonical label set, where its rows start,
/// how many there are, and whether it closed its series.
fn summary((series, is_last): &(Series, bool)) -> (String, Option<usize>, usize, bool) {
    (
        named(&series.metric),
        series.time.first_position(),
        series.time.len(),
        *is_last,
    )
}

/// The summaries of a whole output stream.
fn summaries(chunks: &[(Series, bool)]) -> Vec<(String, Option<usize>, usize, bool)> {
    chunks.iter().map(summary).collect()
}

/// Asserts that every chain `chunks` hands over is whole, as the frame validator reads one: an open
/// chain is continued by the same identity at an advancing position, no chain is left open, and a
/// chunk of no rows closes its chain. Identity is the label set, not its rendering, since an empty
/// label value is not printed.
fn assert_chains_are_whole(chunks: &[(Series, bool)]) {
    // What the validator keeps of a chain it has not seen close: the identity it opened with, and the
    // last position it carried.
    let mut open: Option<(SeriesLabels, usize)> = None;
    for (series, is_last) in chunks {
        let (Some(first), Some(last)) = (series.time.first_position(), series.time.last_position())
        else {
            // No position, so the chunk carries no rows: only a closing chunk is shaped that way, and
            // it closes the chain it belongs to without advancing it.
            assert!(
                *is_last,
                "{} carries no positions and does not close its series",
                named(&series.metric)
            );
            if let Some((open_labels, _)) = &open {
                assert_eq!(
                    open_labels, &series.metric,
                    "another series' chunk interrupted an open chain"
                );
            }
            open = None;
            continue;
        };
        if let Some((open_labels, previous)) = &open {
            assert_eq!(
                open_labels, &series.metric,
                "another series' chunk interrupted an open chain"
            );
            assert!(
                first > *previous,
                "the positions of one chain did not advance across its chunks: {} starts at {first} \
                 after the chain's previous chunk ended at {previous}",
                named(&series.metric),
            );
        }
        open = (!*is_last).then(|| (series.metric.clone(), last));
    }
    assert!(open.is_none(), "the output ended with a chain open");
}

/// Checks completed owner outputs against exact series identities, positions, and finality.
fn assert_output_contract(chunks: &[(Series, bool)], expected: &[(SeriesLabels, Vec<usize>)]) {
    assert_chains_are_whole(chunks);
    let mut actual: Vec<(SeriesLabels, Vec<usize>, usize)> = Vec::new();
    let mut closed_identities = Vec::<SeriesLabels>::new();
    for (series, is_last) in chunks {
        assert!(
            !closed_identities.contains(&series.metric),
            "a closed full identity must not reappear: {}",
            named(&series.metric)
        );
        assert_eq!(series.time.len(), series.time.positions().count());
        let (_, positions, closes) = match actual
            .iter_mut()
            .find(|(metric, _, _)| metric == &series.metric)
        {
            Some(entry) => entry,
            None => {
                actual.push((series.metric.clone(), Vec::new(), 0));
                actual.last_mut().unwrap()
            }
        };
        positions.extend(series.time.positions().map(|(position, _)| position));
        *closes += usize::from(*is_last);
        if *is_last {
            closed_identities.push(series.metric.clone());
        }
    }
    assert_eq!(
        expected.len(),
        actual.len(),
        "one closed series per full identity"
    );
    for (metric, positions) in expected {
        let index = actual
            .iter()
            .position(|(identity, _, _)| identity == metric)
            .expect("expected exact full label identity");
        let (_, actual_positions, closes) = actual.remove(index);
        assert_eq!(
            positions,
            &actual_positions,
            "positions for {}",
            named(metric)
        );
        assert_eq!(1, closes, "one terminal output close for {}", named(metric));
    }
    assert!(actual.is_empty());
}

/// A label set whose output is not `other`'s, found rather than assumed.
fn labels_elsewhere(routing: &Routing, other: &SeriesLabels) -> SeriesLabels {
    let taken = routing.output_labels(other);
    for index in 0..64 {
        let candidate = labels(&format!("elsewhere-{index}"));
        if routing.output_labels(&candidate) != taken {
            return candidate;
        }
    }
    panic!("no label set of these tests routes to another output");
}

/// A node with no outputs, or over a child that does not declare a series frame, is refused before
/// the plan can run.
#[test]
fn construction_rejects_a_zero_output_count_and_a_plain_child() {
    let none = SeriesRepartitionExec::try_new(scripted(vec![Vec::new()]), 0)
        .expect_err("a node has to have an output");
    assert!(
        none.to_string().contains("at least one output partition"),
        "{none}"
    );

    let plain: Arc<dyn ExecutionPlan> = Arc::new(prepare_test_data());
    let refused = SeriesRepartitionExec::try_new(plain, 2)
        .expect_err("a plain record batch stream carries no series labels");
    assert!(
        refused.to_string().contains("is not a series frame"),
        "{refused}"
    );
}

/// Two partitions each hold a piece of one canonical label set, and both pieces reach the output
/// that label set hashes to; another label set reaches the output its own hash names.
#[tokio::test]
async fn pieces_of_one_label_set_meet_on_one_output() {
    let routing = Routing::new(3);
    let shared = labels("web-1");
    let other = labels_elsewhere(&routing, &shared);
    assert_ne!(
        routing.output_labels(&shared),
        routing.output_labels(&other),
        "the two label sets have to be able to land apart for this test to mean anything"
    );
    // One label set split over the child's two partitions: the first piece opens and closes on its
    // own, the second continues at a later position. Neither piece alone is the series.
    let child = scripted(vec![
        vec![
            Step::chunk(chunk(shared.clone(), 0, 2, false)),
            Step::chunk(chunk(shared.clone(), 0, 0, true)),
            Step::chunk(chunk(other.clone(), 0, 1, true)),
        ],
        vec![Step::chunk(chunk(shared.clone(), 8, 2, true))],
    ]);
    let plan: Arc<dyn ExecutionPlan> = node(child, 3);
    assert_eq!(3, plan.properties().partitioning.partition_count());

    let outputs = drain(&plan, &SessionContext::default().task_ctx()).await;
    assert_eq!(3, outputs.len());
    let outputs = outputs
        .into_iter()
        .map(|chunks| {
            let chunks = chunks.expect("every output decodes");
            assert_chains_are_whole(&chunks);
            summaries(&chunks)
        })
        .collect::<Vec<_>>();

    let other_piece = named(&other);
    let shared_output = routing.output_labels(&shared);
    let shared_chunks = outputs[shared_output]
        .iter()
        .map(|summary| summary.2)
        .sum::<usize>();
    assert_eq!(
        4, shared_chunks,
        "both producer partitions contribute positions"
    );
    assert_eq!(
        1,
        outputs[shared_output]
            .iter()
            .filter(|chunk| chunk.3)
            .count()
    );
    assert_eq!(
        vec![(other_piece, Some(0), 1, true)],
        outputs[routing.output_labels(&other)],
        "another full identity lands on its own output"
    );
    let empty = outputs
        .iter()
        .enumerate()
        .filter(|(partition, chunks)| *partition != shared_output && chunks.is_empty())
        .map(|(partition, _)| partition)
        .collect::<Vec<_>>();
    assert_eq!(
        1,
        empty.len(),
        "the third output receives neither label set"
    );
}

/// An input whose only contribution to an identity is an empty closing chunk adds no second close:
/// the identity is published once, with the other input's rows, and a multi-chunk chain of another
/// identity merges whole beside it.
#[tokio::test]
async fn an_empty_close_from_one_input_adds_no_second_close() {
    let routing = Routing::new(2);
    let shared = labels("web-1");
    let other = labels_elsewhere(&routing, &shared);
    let child = scripted(vec![
        vec![
            Step::chunk(chunk(shared.clone(), 0, 2, false)),
            Step::chunk(chunk(shared.clone(), 2, 2, true)),
            Step::chunk(chunk(other.clone(), 0, 1, true)),
        ],
        vec![
            Step::chunk(chunk(shared.clone(), 8, 2, true)),
            Step::chunk(chunk(other.clone(), 0, 0, true)),
        ],
    ]);
    let plan: Arc<dyn ExecutionPlan> = node(child, 2);

    let outputs = drain(&plan, &SessionContext::default().task_ctx()).await;
    let shared_chunks = outputs[routing.output_labels(&shared)]
        .as_ref()
        .expect("the output decodes");
    assert_output_contract(shared_chunks, &[(shared.clone(), vec![0, 1, 2, 3, 8, 9])]);
    let other_chunks = outputs[routing.output_labels(&other)]
        .as_ref()
        .expect("the output decodes");
    assert_output_contract(other_chunks, &[(other.clone(), vec![0])]);
}

/// An unread output does not prevent routing to another owner, and a completed series is readable
/// while a later input chain is gated.
#[tokio::test]
async fn an_unread_owner_does_not_stall_routing_and_outputs_publish_incrementally() {
    let routing = Routing::new(2);
    let shared = labels("web-1");
    let other = labels_elsewhere(&routing, &shared);
    let stalled = routing.output_labels(&shared);
    let moving = routing.output_labels(&other);
    let completed = (0..6)
        .map(|index| labels(&format!("unread-{index}")))
        .filter(|metric| routing.output_labels(metric) == stalled)
        .collect::<Vec<_>>();
    assert!(
        completed.len() > 1,
        "enough completed identities route to the stalled owner"
    );
    let mut steps = completed
        .iter()
        .enumerate()
        .map(|(index, metric)| Step::chunk(chunk(metric.clone(), index, 1, true)))
        .collect::<Vec<_>>();
    steps.push(Step::chunk(chunk(other.clone(), 0, 1, true)));
    let switch = Arc::new(Switch::default());
    let child = gated(
        vec![GatedPartition {
            before: steps,
            after: Vec::new(),
            switch: None,
        }],
        Arc::clone(&switch),
        Arc::new(AtomicUsize::new(0)),
    );
    let concrete_plan = node(child, 2);
    let plan: Arc<dyn ExecutionPlan> = concrete_plan.clone();
    let context = SessionContext::default().task_ctx();

    let mut moving_stream = output(&plan, moving, &context);
    let stalled_stream = output(&plan, stalled, &context);
    let execution = execution(&concrete_plan);
    // The source holds terminal EOF behind the switch. Thus the producer cannot finish early merely
    // because this finite input happened to reach its legitimate end.
    assert!(!switch.is_open());
    let moving_chunk = tokio::time::timeout(Duration::from_secs(10), moving_stream.next())
        .await
        .expect("completed moving identity arrives before gated EOF")
        .expect("moving identity exists")
        .expect("moving output succeeds");
    assert_eq!(other, moving_chunk.0.metric);
    assert!(moving_chunk.1);
    assert!(
        futures::poll!(moving_stream.next()).is_pending(),
        "no second identity is ready before the gate"
    );
    assert!(
        !producer_stopped(&execution),
        "terminal EOF gate remains closed"
    );
    switch.open();
    wait_until("unbounded producer finishes after terminal EOF", || {
        producer_stopped(&execution)
    })
    .await;
    // The unread owner's completed identities remain queued while the moving output was drained.
    let stalled_chunks = tokio::time::timeout(
        Duration::from_secs(10),
        stalled_stream.try_collect::<Vec<_>>(),
    )
    .await
    .expect("stalled owner publishes after global EOF")
    .expect("the stalled output decodes");
    let expected_stalled = completed
        .iter()
        .enumerate()
        .map(|(index, metric)| (metric.clone(), vec![index]))
        .collect::<Vec<_>>();
    assert_output_contract(&stalled_chunks, &expected_stalled);

    let moving_rest = tokio::time::timeout(
        Duration::from_secs(10),
        moving_stream.try_collect::<Vec<_>>(),
    )
    .await
    .expect("the moving output ends after global EOF")
    .expect("the moving output decodes");
    assert!(
        moving_rest.is_empty(),
        "completed identity is emitted only once"
    );
}

/// An output frame filled to its row budget releases its completed identity before the next poll.
#[tokio::test]
async fn exact_full_frame_releases_completed_identity_while_other_chains_stay_open() {
    let metric = labels("exact-full-frame");
    let held_b = labels("exact-full-held-b");
    let held_c = labels("exact-full-held-c");
    // What the two open prefixes keep while A is handed over: one value per row they hold, which is
    // what the charge has to cover for as long as it stands.
    let open_rows = 2 * 2;
    let switch = Arc::new(Switch::default());
    let ranges = [(0, 86), (86, 171), (171, GRID_LEN as usize)];
    let partitions = ranges
        .into_iter()
        .enumerate()
        .map(|(partition, (start, end))| {
            let mut before = (start..end)
                .map(|position| {
                    Step::chunk(chunk(metric.clone(), position, 1, position + 1 == end))
                })
                .collect::<Vec<_>>();
            let held = match partition {
                1 => &held_b,
                2 => &held_c,
                _ => return GatedPartition::open(before),
            };
            before.push(Step::chunk(chunk(held.clone(), 0, 2, false)));
            GatedPartition {
                before,
                after: vec![Step::chunk(chunk(held.clone(), 2, 1, true))],
                switch: None,
            }
        })
        .collect();
    let child = gated(
        partitions,
        Arc::clone(&switch),
        Arc::new(AtomicUsize::new(0)),
    );
    let plan = node(child, 1);
    let pool = Arc::new(GreedyMemoryPool::new(1 << 20));
    let context = task_context(&pool);
    let mut frames = plan.execute(0, Arc::clone(&context)).unwrap();
    wait_until("A and the open B/C prefixes are retained", || {
        pool.reserved() > 0
    })
    .await;
    let reserved_before = pool.reserved();
    let first = futures::future::poll_fn(|cx| frames.as_mut().poll_next(cx))
        .await
        .expect("the exact-full public frame arrives")
        .expect("the frame succeeds");
    assert_eq!(256, first.num_rows());
    assert!(
        futures::poll!(frames.next()).is_pending(),
        "with B/C still open, the next poll waits rather than requiring a later frame"
    );
    assert!(
        pool.reserved() < reserved_before,
        "completed A charge is released"
    );
    assert!(
        pool.reserved() >= open_rows * std::mem::size_of::<f64>(),
        "open B/C payload charges remain retained: {} bytes for the {open_rows} rows they hold",
        pool.reserved()
    );
    switch.open();
    drop(frames);
    wait_until("dropping the stream releases remaining charges", || {
        pool.reserved() == 0
    })
    .await;
}

/// An absent identity contribution waits for that input's normal EOF, not another identity's close.
#[tokio::test]
async fn absent_identity_waits_for_normal_eof_before_publishing_other_input_chain() {
    let metric = labels_routed_to(0, 2).remove(0);
    let other = labels_routed_to(1, 2).remove(0);
    let input_zero = Arc::new(Switch::default());
    let input_one = Arc::new(Switch::default());
    let child = gated(
        vec![
            GatedPartition {
                before: vec![Step::chunk(chunk(metric.clone(), 0, 2, true))],
                after: vec![Step::chunk(chunk(other.clone(), 0, 1, true))],
                switch: Some(Arc::clone(&input_zero)),
            },
            GatedPartition {
                before: vec![Step::chunk(chunk(other.clone(), 2, 1, true))],
                after: Vec::new(),
                switch: Some(Arc::clone(&input_one)),
            },
        ],
        Arc::new(Switch::default()),
        Arc::new(AtomicUsize::new(0)),
    );
    let plan = node(child, 2);
    let context = SessionContext::default().task_ctx();
    let mut stream = output(&plan, 0, &context);
    assert!(
        futures::poll!(stream.next()).is_pending(),
        "A is not ready while input 1 has contributed only another identity and remains open"
    );
    input_one.open();
    let chunks = until_closed(
        &mut stream,
        "input 1 EOF releases A while input 0 remains gated",
    )
    .await;
    assert_output_contract(&chunks, &[(metric, vec![0, 1])]);
    assert!(!input_zero.is_open(), "input 0 remains independently gated");
    input_zero.open();
    let (rest, errors) = tokio::time::timeout(Duration::from_secs(10), until_end(&mut stream))
        .await
        .expect("the remaining input finishes after its independent release");
    assert!(errors.is_empty(), "remaining output succeeds: {errors:?}");
    assert_chains_are_whole(&rest);
}

/// A complete identity can be read from the public output while every input remains live.
#[tokio::test]
async fn completed_identity_is_published_before_inputs_finish() {
    let metric = labels("early-series");
    let routing = Routing::new(2);
    let switch = Arc::new(Switch::default());
    let pool = Arc::new(GreedyMemoryPool::new(1 << 20));
    let context = task_context(&pool);
    let fragments = (0..3)
        .map(|input| {
            vec![
                Step::chunk(chunk(metric.clone(), input * 10, 1, false)),
                Step::chunk(chunk(metric.clone(), input * 10 + 1, 1, true)),
            ]
        })
        .collect::<Vec<_>>();
    let partitions = fragments
        .into_iter()
        .enumerate()
        .map(|(input, before)| {
            let held = labels(&format!("held-{input}"));
            GatedPartition {
                before: {
                    let mut before = before;
                    before.push(Step::chunk(chunk(held.clone(), 40, 2, false)));
                    before
                },
                after: vec![Step::chunk(chunk(held, 42, 1, true))],
                switch: None,
            }
        })
        .collect::<Vec<_>>();
    let child = gated(
        partitions,
        Arc::clone(&switch),
        Arc::new(AtomicUsize::new(0)),
    );
    let plan = node(child, 2);
    let owner = routing.output_labels(&metric);
    let mut stream = output(&plan, owner, &context);
    // Each of the three held fragments is two float rows, so what they keep between them is six
    // values: that is the payload the charge has to cover once A is handed off.
    let held_rows = 3 * 2;
    wait_until(
        "completed A and open held fragments are retained before handoff",
        || pool.reserved() > 0,
    )
    .await;
    let reserved_before_a = pool.reserved();

    let mut received = until_closed(
        &mut stream,
        "the completed identity is delivered while inputs are gated",
    )
    .await;
    assert_output_contract(&received, &[(metric.clone(), vec![0, 1, 10, 11, 20, 21])]);
    assert!(!switch.is_open(), "later identities are still blocked");
    assert!(
        pool.reserved() < reserved_before_a,
        "handing off A releases its per-identity charge: before {}, after {}",
        reserved_before_a,
        pool.reserved()
    );
    assert!(
        pool.reserved() >= held_rows * std::mem::size_of::<f64>(),
        "the held identities retain their independent payload charge: the {held_rows} rows they \
         hold are at least {} bytes, got {}",
        held_rows * std::mem::size_of::<f64>(),
        pool.reserved()
    );

    switch.open();
    let (rest, errors) = tokio::time::timeout(Duration::from_secs(10), until_end(&mut stream))
        .await
        .expect("gated inputs finish");
    assert!(errors.is_empty(), "later output succeeds: {errors:?}");
    received.extend(rest);
    assert_chains_are_whole(&received);
}

/// CompleteDisjoint releases an identity while another input is deterministically gated.
#[tokio::test]
async fn complete_disjoint_publishes_before_gated_input_contributes_or_eof() {
    let metric = labels("disjoint-early");
    let gate = Arc::new(Switch::default());
    let child = gated(
        vec![
            GatedPartition::open(vec![Step::chunk(chunk(metric.clone(), 0, 1, true))]),
            GatedPartition {
                before: Vec::new(),
                after: Vec::new(),
                switch: Some(Arc::clone(&gate)),
            },
        ],
        Arc::new(Switch::default()),
        Arc::new(AtomicUsize::new(0)),
    );
    let plan = Arc::new(SeriesRepartitionExec::try_new_complete_disjoint(child, 1).unwrap());
    let context = SessionContext::default().task_ctx();
    let mut stream = output(&plan, 0, &context);
    let first = tokio::time::timeout(
        Duration::from_secs(10),
        futures::future::poll_fn(|cx| stream.as_mut().poll_next(cx)),
    )
    .await
    .expect("identity appears while the other partition is gated")
    .expect("one identity is emitted")
    .expect("identity succeeds");
    assert!(first.1, "the chain is final on its first publication");
    assert_eq!(metric, first.0.metric);
    assert!(
        !gate.is_open(),
        "the other input has neither contributed nor reached EOF"
    );
    gate.open();
}

/// A Sample Fused node passes a final identity to CompleteDisjoint before a gated partition EOF.
#[tokio::test]
async fn fused_instant_complete_disjoint_publishes_before_other_input_eof() {
    use crate::extension_plan::{FusedOutputFormat, FusedSeries, FusedSeriesBinding};
    use crate::native::plan::{
        BoundInput, BoundInstant, InstantValue, NativeExpr, NativeNode, NativeTree, NativeType,
    };

    let grid = grid();
    let raw_schema = raw_schema();
    let raw = NativeType::Samples(Arc::clone(&raw_schema));
    let output_type = NativeType::Samples(Arc::new(SeriesSchema {
        fields: Arc::clone(&raw_schema.fields),
        eval_grid: Some(Arc::clone(&grid)),
    }));
    let tree = NativeTree::try_new(NativeNode {
        expr: NativeExpr::Instant {
            input: Box::new(NativeNode {
                expr: NativeExpr::Input(BoundInput {
                    source_index: 0,
                    output: raw.clone(),
                    ordering: datatypes::series::SeriesOrdering::Contiguous,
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
        output: output_type.clone(),
    })
    .unwrap();
    let frame_schema = common_query::series_frame::raw_series_frame_schema_with_ordering(
        &raw_schema,
        &RawLabelSource::Explicit,
        datatypes::series::SeriesOrdering::Contiguous,
    )
    .unwrap();
    let output_frame_schema = FusedSeries::series_frame_schema(&tree).unwrap();
    let logical = FusedSeries::try_new_with_format(
        Arc::from("m"),
        tree,
        FusedSeriesBinding {
            grid: Arc::clone(&grid),
            metric_name: Some(Arc::from("cpu")),
            time_index: "time".into(),
            tags: vec!["host".into()],
        },
        vec![datafusion::logical_expr::LogicalPlan::EmptyRelation(
            datafusion::logical_expr::EmptyRelation {
                produce_one_row: false,
                schema: Arc::new(
                    datafusion::common::DFSchema::try_from(frame_schema.clone()).unwrap(),
                ),
            },
        )],
        Arc::new(datafusion::common::DFSchema::try_from(output_frame_schema).unwrap()),
        FusedOutputFormat::SeriesFrame,
    )
    .unwrap();
    let open = Arc::new(Switch::default());
    let child = raw_scripted(vec![
        RawPartition::new(vec![raw_chunk(
            "instant",
            Some(labels("instant")),
            &[0],
            vec![Some(1.0)],
            true,
        )]),
        RawPartition::open_until(Vec::new(), &open),
    ]);
    let fused = logical
        .to_execution_plan(vec![(
            child,
            RawLabelSource::Explicit,
            datatypes::series::SeriesOrdering::Contiguous,
        )])
        .unwrap();
    let routed = Arc::new(SeriesRepartitionExec::try_new_complete_disjoint(fused, 1).unwrap());
    let context = SessionContext::default().task_ctx();
    let mut stream = output(&routed, 0, &context);
    let first = tokio::time::timeout(
        Duration::from_secs(10),
        futures::future::poll_fn(|cx| stream.as_mut().poll_next(cx)),
    )
    .await
    .expect("sample output appears before the other input EOF")
    .expect("one identity is published")
    .expect("identity succeeds");
    assert!(first.1, "the fused chain is final on publication");
    assert_eq!(labels("instant"), first.0.metric);
    assert!(!open.is_open(), "the other partition remains gated");
    open.open();
}

/// MergeInputs keeps the same identity behind the missing-input barrier.
#[tokio::test]
async fn merge_inputs_waits_for_gated_input_before_publishing_identity() {
    let metric = labels("disjoint-early");
    let gate = Arc::new(Switch::default());
    let child = gated(
        vec![
            GatedPartition::open(vec![Step::chunk(chunk(metric.clone(), 0, 1, true))]),
            GatedPartition {
                before: Vec::new(),
                after: Vec::new(),
                switch: Some(Arc::clone(&gate)),
            },
        ],
        Arc::new(Switch::default()),
        Arc::new(AtomicUsize::new(0)),
    );
    let plan = Arc::new(SeriesRepartitionExec::try_new(child, 1).unwrap());
    let context = SessionContext::default().task_ctx();
    let mut stream = output(&plan, 0, &context);
    assert!(
        futures::poll!(stream.next()).is_pending(),
        "default mode is pending while the second input is gated"
    );
    gate.open();
    let first = tokio::time::timeout(
        Duration::from_secs(10),
        futures::future::poll_fn(|cx| stream.as_mut().poll_next(cx)),
    )
    .await
    .expect("input release finishes")
    .expect("series appears")
    .expect("identity succeeds");
    assert_eq!(metric, first.0.metric);
}

/// Two separately closed chains of one evaluated identity, plus a gated empty input.
fn repeated_evaluated_identity_child(
    metric: SeriesLabels,
    second_position: usize,
    other: &Arc<Switch>,
) -> Arc<dyn ExecutionPlan> {
    gated(
        vec![
            GatedPartition::open(vec![
                Step::chunk(chunk(metric.clone(), 0, 1, true)),
                Step::chunk(chunk(metric, second_position, 1, true)),
            ]),
            GatedPartition::open(Vec::new()),
        ],
        Arc::clone(other),
        Arc::new(AtomicUsize::new(0)),
    )
}

async fn assert_first_identity_error(plan: &SeriesRepartitionExec, expected: &str) {
    let mut stream = series_execution_plan(plan)
        .unwrap()
        .execute_series(0, SessionContext::default().task_ctx())
        .unwrap();
    let first = tokio::time::timeout(Duration::from_secs(10), stream.next())
        .await
        .expect("the repeated chain reaches the owner");
    let Some(Err(error)) = first else {
        panic!("expected {expected} before publishing any series");
    };
    assert!(error.to_string().contains(expected), "{error}");
}

#[tokio::test]
async fn merge_inputs_rejects_repeated_exact_identity_before_other_input_eof() {
    let gate = Arc::new(Switch::default());
    let child = repeated_evaluated_identity_child(labels("repeated-identity"), 1, &gate);
    assert_first_identity_error(&node(child, 1), "input repeated an exact series identity").await;
    assert!(!gate.is_open());
}

/// Repeated identities with disjoint points become one series after every input ends.
#[tokio::test]
async fn merge_until_eof_merges_disjoint_repeated_evaluated_identity() {
    let metric = labels("repeated-disjoint");
    let gate = Arc::new(Switch::default());
    let child = repeated_evaluated_identity_child(metric.clone(), 1, &gate);
    let plan = Arc::new(SeriesRepartitionExec::try_new_merge_until_eof(child).unwrap());
    let context = SessionContext::default().task_ctx();
    let stream = output(&plan, 0, &context);
    gate.open();
    let chunks = tokio::time::timeout(Duration::from_secs(10), stream.try_collect::<Vec<_>>())
        .await
        .expect("both inputs reach EOF")
        .expect("disjoint repeated identities merge");
    assert_output_contract(&chunks, &[(metric, vec![0, 1])]);
    let values = chunks
        .iter()
        .flat_map(|(series, _)| series.fields.get(0).unwrap().iter())
        .map(|sample| match sample {
            datatypes::series::samples::SampleRef::Float(value) => value,
            _ => panic!("expected float samples"),
        })
        .collect::<Vec<_>>();
    assert_eq!(vec![0.0, 1.0], values);
}

#[tokio::test]
async fn merge_until_eof_rejects_overlapping_repeated_evaluated_identity() {
    let gate = Arc::new(Switch::default());
    let child = repeated_evaluated_identity_child(labels("repeated-overlap"), 0, &gate);
    gate.open();
    let plan = SeriesRepartitionExec::try_new_merge_until_eof(child).unwrap();
    assert_first_identity_error(
        &plan,
        "vector cannot contain metrics with the same labelset",
    )
    .await;
}

/// EOF on one input cannot finalize an identity while the other can still append a chain.
#[tokio::test]
async fn merge_until_eof_waits_for_repeating_input_after_other_input_eof() {
    let metric = labels("repeated-after-eof");
    let resume = Arc::new(Switch::default());
    let ended = Arc::new(Switch::default());
    ended.open();
    let child = gated(
        vec![
            GatedPartition {
                before: vec![Step::chunk(chunk(metric.clone(), 0, 1, true))],
                after: vec![Step::chunk(chunk(metric.clone(), 1, 1, true))],
                switch: Some(Arc::clone(&resume)),
            },
            GatedPartition::open(Vec::new()),
        ],
        ended,
        Arc::new(AtomicUsize::new(0)),
    );
    let plan = Arc::new(SeriesRepartitionExec::try_new_merge_until_eof(child).unwrap());
    let context = SessionContext::default().task_ctx();
    let (receiver, lease) = plan
        .claim_output(0, &context, InputRead::Frames)
        .expect("the output is claimed");
    let mut stream = plan.partition_stream(receiver, lease, &context);
    tokio::time::timeout(
        Duration::from_secs(10),
        futures::future::poll_fn(|cx| match Pin::new(&mut stream).poll_next(cx) {
            Poll::Pending if stream.groups.len() == 1 && stream.eof.get(1) == Some(&true) => {
                Poll::Ready(())
            }
            Poll::Pending => Poll::Pending,
            Poll::Ready(Some(Ok(_))) => panic!("the first chain must not be published yet"),
            Poll::Ready(Some(Err(error))) => panic!("the first chain failed: {error}"),
            Poll::Ready(None) => panic!("the output ended before the repeating input"),
        }),
    )
    .await
    .expect("the first chain and the other input's EOF reach the owner");
    assert!(!resume.is_open(), "the repeating input has not reached EOF");

    resume.open();
    let first = tokio::time::timeout(Duration::from_secs(10), stream.next())
        .await
        .expect("the repeating input reaches EOF")
        .expect("the merged identity is published")
        .expect("the merged identity succeeds");
    let chunk = evaluated(first);
    assert_output_contract(&[chunk], &[(metric, vec![0, 1])]);
    assert!(
        tokio::time::timeout(Duration::from_secs(10), stream.next())
            .await
            .expect("the output ends")
            .is_none(),
        "the identity is published only once"
    );
}

/// CompleteDisjoint publishes and releases each identity without retaining history.
#[tokio::test]
async fn complete_disjoint_memory_does_not_grow_with_published_identity_history() {
    const IDENTITIES: usize = 2_000;
    const LABEL_VALUE_LEN: usize = 1_024;
    const MEMORY_BUDGET: usize = 4 * 1024 * 1024;
    let fixture = labels(&"x".repeat(LABEL_VALUE_LEN));
    let steps = (0..IDENTITIES)
        .map(|index| {
            let identity = SeriesLabels::try_new(
                fixture.name().map(Arc::<str>::from),
                vec![Label {
                    name: Arc::from("host"),
                    value: Arc::from(format!("{index:04}-{}", "x".repeat(LABEL_VALUE_LEN - 5))),
                }],
            )
            .expect("test identity is legal");
            Step::chunk(chunk(identity, 1, 1, true))
        })
        .collect();
    let finish_first = Arc::new(Switch::default());
    let gate_other = Arc::new(Switch::default());
    let child = gated(
        vec![
            GatedPartition {
                before: steps,
                after: Vec::new(),
                switch: Some(Arc::clone(&finish_first)),
            },
            GatedPartition {
                before: Vec::new(),
                after: Vec::new(),
                switch: Some(Arc::clone(&gate_other)),
            },
        ],
        Arc::clone(&finish_first),
        Arc::new(AtomicUsize::new(0)),
    );
    let pool = Arc::new(GreedyMemoryPool::new(MEMORY_BUDGET));
    let context = task_context(&pool);
    let plan = Arc::new(SeriesRepartitionExec::try_new_complete_disjoint(child, 1).unwrap());
    let mut stream = output(&plan, 0, &context);
    finish_first.open();
    let drain = async {
        for index in 0..IDENTITIES {
            let (series, finality) = stream
                .next()
                .await
                .expect("a ready complete chain is not blocked by the live input")
                .expect("complete producer chains route successfully");
            assert!(finality, "each complete chain is final when published");
            assert_eq!(
                labels(&format!("{index:04}-{}", "x".repeat(LABEL_VALUE_LEN - 5))),
                series.metric,
                "each full identity appears exactly once in producer order"
            );
            assert_eq!(Some(1), series.time.first_position());
            assert_eq!(1, series.time.len());
            let (position, row) = series.time.positions().next().expect("one time point");
            assert_eq!(1, position);
            assert_eq!(0, row);
            assert_eq!(1_000, series.time.timestamp(0).expect("timestamp at point"));
            let value = series.fields.as_slice()[0]
                .iter()
                .next()
                .expect("one sample");
            let datatypes::series::samples::SampleRef::Float(value) = value else {
                panic!("expected float sample");
            };
            assert_eq!(1.0, value);
        }
    };
    tokio::time::timeout(Duration::from_secs(30), drain)
        .await
        .expect("all identities make progress while the producer remains live");
    assert!(
        !gate_other.is_open(),
        "the input remains live after its identities drain"
    );

    // Retaining every published key would hold at least the 2,000 host values of 1,019 bytes, over
    // 1.9 MiB. The 4 MiB pool admits that, so the bound below is what catches it.
    let retained_keys_lower_bound = IDENTITIES * (LABEL_VALUE_LEN - 5);
    assert!(retained_keys_lower_bound > MEMORY_BUDGET / 4);
    assert!(
        retained_keys_lower_bound < MEMORY_BUDGET,
        "the budget admits every retained key"
    );
    assert!(
        pool.reserved() < MEMORY_BUDGET / 4,
        "drained identities must not retain their historical keys"
    );

    gate_other.open();
    let eof = tokio::time::timeout(Duration::from_secs(10), stream.next())
        .await
        .expect("input EOF is observable");
    assert!(eof.is_none(), "the stream closes after EOF");
    assert_eq!(
        0,
        pool.reserved(),
        "all transient reservations are released"
    );
}

/// A one-fragment large identity needs no merge workspace and fits its own finite payload budget.
#[tokio::test]
async fn single_fragment_large_identity_fits_finite_payload_budget() {
    let metric = labels("single-fragment-large");
    let long_schema = schema_on(1_000);
    let long_grid = long_schema.eval_grid.clone().unwrap();
    let time = TimeAxis::from_grid_spans(long_grid, vec![GridSpan::new(0, 1_000)])
        .expect("one run on the long grid");
    let fields = SeriesFields::one(Samples::from_float(Float64Array::from(
        (0..1_000)
            .map(|value| Some(value as f64))
            .collect::<Vec<_>>(),
    )));
    let series = Series::try_new(&long_schema, metric.clone(), time, fields)
        .expect("one large float series chunk");
    // A thousand float rows are eight thousand bytes of samples, and the descriptors the chunk
    // carries beside them are a few hundred at most. A pool of twelve kilobytes therefore holds this
    // one chunk with room to spare -- and, as the workspace below shows, nothing like the room one
    // series would need to be merged with a fragment of another.
    let payload = 1_000 * std::mem::size_of::<f64>();
    let budget = payload + 4 * 1024;
    let workspace = merge_workspace_bytes(1_000, 1, 1);
    assert!(
        workspace > budget,
        "estimated workspace must exceed payload budget: workspace={workspace}, budget={budget}"
    );
    let pool = Arc::new(GreedyMemoryPool::new(budget));
    let context = task_context(&pool);
    let plan = node(
        scripted_with_schema(vec![vec![Step::Chunk(series, true)]], long_schema),
        1,
    );
    let mut output = output(&plan, 0, &context);
    let (chunks, errors) = tokio::time::timeout(Duration::from_secs(10), until_end(&mut output))
        .await
        .expect("single-fragment identity fits its finite pool");
    assert!(
        errors.is_empty(),
        "single fragment needs no merge workspace: {errors:?}"
    );
    assert_eq!(1, chunks.len());
    let positions = chunks[0]
        .0
        .time
        .positions()
        .map(|(position, _)| position)
        .collect::<Vec<_>>();
    assert_eq!((0..1_000).collect::<Vec<_>>(), positions);
    assert_eq!(metric, chunks[0].0.metric);
    assert!(chunks[0].1);
    assert_eq!(
        0,
        pool.reserved(),
        "delivery releases the single-fragment charge"
    );
}

/// An input EOF already consumed still counts when a different input first contributes an identity.
#[tokio::test]
async fn eof_before_first_identity_contribution_makes_group_ready() {
    let metric = labels("late-first-chain");
    let switch = Arc::new(Switch::default());
    let child = gated(
        vec![
            GatedPartition::open(Vec::new()),
            GatedPartition::held(vec![Step::chunk(chunk(metric.clone(), 7, 1, true))]),
        ],
        Arc::clone(&switch),
        Arc::new(AtomicUsize::new(0)),
    );
    let plan = node(child, 1);
    let context = SessionContext::default().task_ctx();
    let mut stream = output(&plan, 0, &context);
    assert!(
        futures::poll!(stream.next()).is_pending(),
        "output waits for the not-yet-arrived identity"
    );
    switch.open();
    let (chunks, errors) = tokio::time::timeout(Duration::from_secs(10), until_end(&mut stream))
        .await
        .expect("late first chain is processed after the other input EOF");
    assert!(errors.is_empty(), "output succeeds: {errors:?}");
    assert_output_contract(&chunks, &[(metric, vec![7])]);
}

/// What the producer queues is charged to the execution's pool, and dropping the
/// execution releases it.
#[tokio::test]
async fn dropping_the_execution_releases_what_the_producer_reserved() {
    let pool = Arc::new(GreedyMemoryPool::new(1 << 20));
    let context = task_context(&pool);
    let shared = labels("web-1");
    let child = scripted(vec![vec![
        Step::chunk(chunk(shared.clone(), 0, 1, false)),
        Step::chunk(chunk(shared.clone(), 1, 1, false)),
        Step::chunk(chunk(shared.clone(), 2, 1, true)),
    ]]);
    let plan: Arc<dyn ExecutionPlan> = node(child, 2);
    let stream = plan
        .execute(0, Arc::clone(&context))
        .expect("the first output starts the read");

    // The producer reads ahead into the queue, and what it holds is charged to the pool.
    wait_until("the producer charges what it queues", || {
        pool.reserved() > 0
    })
    .await;

    drop(stream);
    drop(plan);
    wait_until("the dropped execution releases what it held", || {
        pool.reserved() == 0
    })
    .await;
}

/// With one output every chunk arrives, chains whole, with nothing filtered out.
#[tokio::test]
async fn one_output_keeps_every_chunk_and_its_chains_whole() {
    let shared = labels("web-1");
    let other = labels("elsewhere-1");
    let child = scripted(vec![
        vec![
            Step::chunk(chunk(shared.clone(), 0, 2, false)),
            Step::chunk(chunk(shared.clone(), 2, 2, true)),
            Step::chunk(chunk(other.clone(), 0, 1, false)),
            Step::chunk(chunk(other.clone(), 0, 0, true)),
        ],
        vec![Step::chunk(chunk(shared.clone(), 8, 2, true))],
    ]);
    let plan: Arc<dyn ExecutionPlan> = node(child, 1);
    assert_eq!(1, plan.properties().partitioning.partition_count());

    let outputs = drain(&plan, &SessionContext::default().task_ctx()).await;
    assert_eq!(1, outputs.len());
    let chunks = outputs
        .into_iter()
        .next()
        .expect("one output")
        .expect("the output decodes");
    assert_output_contract(
        &chunks,
        &[
            (shared.clone(), vec![0, 1, 2, 3, 8, 9]),
            (other.clone(), vec![0]),
        ],
    );
}

/// A switch a test opens to let gated input streams produce.
#[derive(Default)]
struct Switch {
    open: AtomicBool,
    wakers: Mutex<Vec<Waker>>,
}

impl Switch {
    /// Lets every stream waiting on this switch produce, and wakes the ones already parked.
    fn open(&self) {
        self.open.store(true, Ordering::Release);
        let wakers = std::mem::take(&mut *self.wakers.lock().unwrap());
        for waker in wakers {
            waker.wake();
        }
    }

    fn is_open(&self) -> bool {
        self.open.load(Ordering::Acquire)
    }

    /// Parks `cx` until the switch is opened, unless it already is.
    fn wait(&self, cx: &Context<'_>) {
        if self.is_open() {
            return;
        }
        self.wakers.lock().unwrap().push(cx.waker().clone());
        if self.is_open() {
            // The opening landed between the two reads, so its wake did not find this waker.
            cx.waker().wake_by_ref();
        }
    }
}

/// One partition of a [`gated`] child: what it hands over at once, and what it holds back.
/// `switch` overrides the child's shared gate when a test needs independent input progress.
#[derive(Clone, Default)]
struct GatedPartition {
    before: Vec<Step>,
    after: Vec<Step>,
    switch: Option<Arc<Switch>>,
}

impl GatedPartition {
    /// A partition that hands over `steps` only once the switch is opened.
    fn held(steps: Vec<Step>) -> Self {
        Self {
            before: Vec::new(),
            after: steps,
            switch: None,
        }
    }

    /// A partition that hands over `steps` at once; its end still waits for the switch.
    fn open(steps: Vec<Step>) -> Self {
        Self {
            before: steps,
            after: Vec::new(),
            switch: None,
        }
    }
}

/// A child whose partitions hold their `after` steps and their end until their switch opens.
/// `dropped` counts the partition streams dropped, which is how a test sees the read cancel its child.
fn gated(
    partitions: Vec<GatedPartition>,
    switch: Arc<Switch>,
    dropped: Arc<AtomicUsize>,
) -> Arc<dyn ExecutionPlan> {
    gated_with_schema(partitions, switch, dropped, schema())
}

fn gated_with_schema(
    partitions: Vec<GatedPartition>,
    switch: Arc<Switch>,
    dropped: Arc<AtomicUsize>,
    series_schema: Arc<SeriesSchema>,
) -> Arc<dyn ExecutionPlan> {
    TestChild::evaluated(series_schema, partitions.len(), move |partition| {
        let steps = partitions[partition].clone();
        GatedScript {
            before: steps.before.into_iter(),
            after: steps.after.into_iter(),
            switch: steps.switch.unwrap_or_else(|| Arc::clone(&switch)),
            dropped: Arc::clone(&dropped),
        }
    })
}

/// One partition of a [`gated`] child.
struct GatedScript {
    before: std::vec::IntoIter<Step>,
    after: std::vec::IntoIter<Step>,
    switch: Arc<Switch>,
    dropped: Arc<AtomicUsize>,
}

impl Stream for GatedScript {
    type Item = Result<(Series, bool), BoxedError>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = &mut *self;
        if let Some(step) = this.before.next() {
            return Poll::Ready(Some(step_answer(step)));
        }
        // Nothing of the second half is handed over before the test opens the switch, so the read
        // can be started and then left waiting on a source that has not produced anything yet.
        this.switch.wait(cx);
        if !this.switch.is_open() {
            return Poll::Pending;
        }
        Poll::Ready(this.after.next().map(step_answer))
    }
}

impl Drop for GatedScript {
    fn drop(&mut self) {
        self.dropped.fetch_add(1, Ordering::SeqCst);
    }
}

/// The tokio task that first polled each partition of a [`recording`] child.
type ReadTasks = Arc<Mutex<Vec<Option<tokio::task::Id>>>>;

/// A child whose partitions answer `steps`, recording the task that first polls each one.
fn recording(steps: Vec<Vec<Step>>) -> (Arc<dyn ExecutionPlan>, ReadTasks) {
    let polled: ReadTasks = Arc::new(Mutex::new(vec![None; steps.len()]));
    let record = Arc::clone(&polled);
    let child = TestChild::evaluated(schema(), steps.len(), move |partition| RecordingScript {
        partition,
        steps: steps[partition].clone().into_iter(),
        polled: Arc::clone(&record),
        recorded: false,
    });
    (child, polled)
}

/// One partition of a [`recording`] child.
struct RecordingScript {
    partition: usize,
    steps: std::vec::IntoIter<Step>,
    polled: ReadTasks,
    /// Whether this partition's first poll has been recorded.
    recorded: bool,
}

impl Stream for RecordingScript {
    type Item = Result<(Series, bool), BoxedError>;

    fn poll_next(mut self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = &mut *self;
        // Recorded on the first poll rather than in `execute`: `execute` may run on the consumer's
        // task while the reading is what another task does.
        if !this.recorded {
            this.recorded = true;
            let mut polled = this
                .polled
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            polled[this.partition] = tokio::task::try_id();
        }
        Poll::Ready(this.steps.next().map(step_answer))
    }
}

/// Waits until `done` holds, so a test states a condition rather than a duration.
async fn wait_until(what: &str, done: impl Fn() -> bool) {
    tokio::time::timeout(Duration::from_secs(10), async {
        while !done() {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out waiting until {what}"));
}

/// The internal stream of one output merging `inputs` contiguous inputs.
fn internal_stream(
    receiver: mpsc::UnboundedReceiver<Queued>,
    lease: OutputLease,
    pool: Arc<dyn MemoryPool>,
    inputs: usize,
) -> RepartitionStream {
    RepartitionStream::new(
        receiver,
        lease,
        schema(),
        &pool,
        inputs,
        SeriesOrdering::Contiguous,
        super::IdentityCompletion::MergeInputs,
        false,
    )
}

/// The read a node started, for a test that has to look at the task behind the outputs.
fn execution(plan: &Arc<SeriesRepartitionExec>) -> Arc<SharedExecution> {
    let state = plan.shared.lock().unwrap();
    Arc::clone(state.as_ref().expect("the read was started by execute"))
}

/// Whether every input task of the read has stopped.
fn producer_stopped(execution: &SharedExecution) -> bool {
    execution.running.lock().unwrap().inputs.live() == 0
}

/// The error `stream` reports after the batches it delivers before it, or `None` if it ends.
async fn terminal_error<T, E>(
    stream: &mut (impl Stream<Item = Result<T, E>> + Unpin),
) -> Option<E> {
    while let Some(item) = stream.next().await {
        if let Err(error) = item {
            return Some(error);
        }
    }
    None
}

/// What `stream` hands over up to and including the first chunk that closes a chain.
async fn until_closed(
    stream: &mut SendableEvaluatedSeriesStream,
    what: &str,
) -> Vec<(Series, bool)> {
    let mut chunks = Vec::new();
    loop {
        let chunk = tokio::time::timeout(Duration::from_secs(10), stream.next())
            .await
            .unwrap_or_else(|_| panic!("timed out waiting until {what}"))
            .unwrap_or_else(|| panic!("the output ended before {what}"))
            .unwrap_or_else(|error| panic!("the output failed before {what}: {error}"));
        let closed = chunk.1;
        chunks.push(chunk);
        if closed {
            return chunks;
        }
    }
}

/// Everything `stream` hands over until it ends: the chunks it delivered and the errors it reported,
/// read past the first error so a non-terminal error shows up. A hang is the caller's timeout to catch.
async fn until_end(
    stream: &mut SendableEvaluatedSeriesStream,
) -> (Vec<(Series, bool)>, Vec<String>) {
    let mut chunks = Vec::new();
    let mut errors = Vec::new();
    loop {
        match std::future::poll_fn(|cx| stream.as_mut().poll_next(cx)).await {
            None => return (chunks, errors),
            Some(Ok(chunk)) => chunks.push(chunk),
            Some(Err(error)) => errors.push(error.to_string()),
        }
    }
}

/// The read drives each input partition on a task of its own: the two partitions are first polled by
/// two distinct tasks, neither of them the consumer's. This does not require the tasks to run at the
/// same instant.
#[tokio::test]
async fn every_input_partition_is_read_on_a_task_of_its_own() {
    let shared = labels("web-1");
    let (child, polled) = recording(vec![
        vec![Step::chunk(chunk(shared.clone(), 0, 1, true))],
        vec![Step::chunk(chunk(shared.clone(), 4, 1, true))],
    ]);
    let plan: Arc<dyn ExecutionPlan> = node(child, 1);
    // Taken before anything is read: the task that asks for an output is the one a partition must
    // not be read on.
    let consumer = tokio::task::try_id();
    let outputs = tokio::time::timeout(
        Duration::from_secs(10),
        drain(&plan, &SessionContext::default().task_ctx()),
    )
    .await
    .expect("both partitions of the child answer, so the output ends");

    let recorded = polled
        .lock()
        .unwrap_or_else(|error| error.into_inner())
        .clone();
    assert_eq!(
        2,
        recorded.len(),
        "the child holds one partition per scripted list"
    );
    let tasks = recorded
        .iter()
        .map(|task| task.unwrap_or_else(|| panic!("a child partition was never polled")))
        .collect::<Vec<_>>();
    assert_ne!(
        tasks[0], tasks[1],
        "the two partitions were polled by two different tasks, so neither was read on the task \
         that read the other: {tasks:?}"
    );
    assert!(
        tasks.iter().all(|task| Some(*task) != consumer),
        "neither partition ran on the consumer's task, so the read stayed on the tasks the node \
         started for the child: {tasks:?} against {consumer:?}"
    );

    let mut chunks = outputs
        .into_iter()
        .next()
        .expect("one output")
        .expect("the output decodes");
    chunks.sort_by_key(|(series, _)| series.time.first_position());
    assert_output_contract(&chunks, &[(shared.clone(), vec![0, 4])]);
}

/// The streams own the read, so dropping the plan does not truncate them. The input produces nothing
/// until every plan reference is gone, as `execute_stream_partitioned` drops the plan after handing
/// out the streams.
#[tokio::test]
async fn dropping_the_plan_leaves_the_read_to_its_streams() {
    let routing = Routing::new(2);
    let shared = labels("web-1");
    let other = labels_elsewhere(&routing, &shared);
    let switch = Arc::new(Switch::default());
    let dropped = Arc::new(AtomicUsize::new(0));
    let child = gated(
        vec![
            GatedPartition::held(vec![
                Step::chunk(chunk(shared.clone(), 0, 2, false)),
                Step::chunk(chunk(shared.clone(), 2, 1, true)),
            ]),
            GatedPartition::held(vec![Step::chunk(chunk(other.clone(), 0, 1, true))]),
        ],
        Arc::clone(&switch),
        Arc::clone(&dropped),
    );
    let plan: Arc<dyn ExecutionPlan> = node(child, 2);
    let context = SessionContext::default().task_ctx();
    let mut streams = (0..2)
        .map(|partition| output(&plan, partition, &context))
        .collect::<Vec<_>>();
    // Every plan reference goes away here: DataFusion's `execute_stream_partitioned` hands out the
    // streams and drops the plan, and this node has to keep reading for them.
    drop(plan);

    assert!(
        tokio::time::timeout(Duration::from_millis(200), streams[0].next())
            .await
            .is_err(),
        "the gated input produced before the plan was dropped, so this test proves nothing"
    );
    switch.open();

    let outputs = tokio::time::timeout(
        Duration::from_secs(10),
        futures::future::join_all(
            streams
                .into_iter()
                .map(|stream| stream.try_collect::<Vec<_>>()),
        ),
    )
    .await
    .expect("the read outlives the plan it was executed from")
    .into_iter()
    .map(|output| output.expect("every output decodes"))
    .collect::<Vec<_>>();
    for chunks in &outputs {
        assert_chains_are_whole(chunks);
    }

    let piece = named(&shared);
    assert_eq!(
        vec![
            (piece.clone(), Some(0), 2, false),
            (piece, Some(2), 1, true),
        ],
        summaries(&outputs[routing.output_labels(&shared)]),
        "both chunks of the chain that was held back arrive, in order"
    );
    assert_eq!(
        vec![(named(&other), Some(0), 1, true)],
        summaries(&outputs[routing.output_labels(&other)]),
        "the other partition's chunk arrives too"
    );
}

/// EOF makes every queued identity ready, but each poll hands off only one merged identity.
#[tokio::test]
async fn eof_readies_two_groups_but_poll_merges_one_at_a_time() {
    let first_metric = labels("eof-ready-first");
    let second_metric = labels("eof-ready-second");
    let child = scripted(vec![vec![
        Step::chunk(chunk(first_metric.clone(), 0, 1, true)),
        Step::chunk(chunk(second_metric.clone(), 0, 1, true)),
    ]]);
    let pool = Arc::new(GreedyMemoryPool::new(1 << 20));
    let context = task_context(&pool);
    let shared = SharedExecution::start(
        &child,
        Routing::new(1),
        schema(),
        None,
        &context,
        InputRead::Frames,
    )
    .unwrap();
    let (receiver, lease) = SharedExecution::claim(&shared, 0).expect("claim output");
    let mut stream = internal_stream(receiver, lease, pool.clone(), 1);
    wait_until("both identities and EOF are queued", || {
        producer_stopped(&shared)
    })
    .await;

    let first = futures::future::poll_fn(|cx| Pin::new(&mut stream).poll_next(cx))
        .await
        .expect("first ready identity")
        .expect("first identity succeeds");
    let (first_series, first_closed) = evaluated(first);
    assert_eq!(first_metric, first_series.metric);
    assert!(first_closed);
    assert!(
        stream.output.is_empty(),
        "no eagerly merged second result is buffered"
    );

    let second = futures::future::poll_fn(|cx| Pin::new(&mut stream).poll_next(cx))
        .await
        .expect("second ready identity")
        .expect("second identity succeeds");
    let (second_series, second_closed) = evaluated(second);
    assert_eq!(second_metric, second_series.metric);
    assert!(second_closed);
    assert!(stream.groups.is_empty());
    drop(first_series);
    drop(second_series);
    assert!(
        futures::future::poll_fn(|cx| Pin::new(&mut stream).poll_next(cx))
            .await
            .is_none()
    );
    drop(stream);
    assert_eq!(0, pool.reserved(), "finished stream releases all charges");
}

/// Dropping every output stops the read and releases its task, its child and its memory, while the
/// plan stays alive as a metrics collector would keep it.
#[tokio::test]
async fn dropping_every_output_stops_the_read_and_releases_it() {
    let pool = Arc::new(GreedyMemoryPool::new(1 << 20));
    let context = task_context(&pool);
    let switch = Arc::new(Switch::default());
    let dropped = Arc::new(AtomicUsize::new(0));
    let shared = labels("web-1");
    // The switch is never opened, so both partitions hold their end and the read cannot finish on
    // its own.
    let steps = (0..12)
        .map(|index| Step::chunk(chunk(shared.clone(), index, 1, true)))
        .collect::<Vec<_>>();
    let child = gated(
        vec![
            GatedPartition::open(steps.clone()),
            GatedPartition::open(steps),
        ],
        Arc::clone(&switch),
        Arc::clone(&dropped),
    );
    let plan = node(child, 2);
    let streams = (0..2)
        .map(|partition| {
            unpack_evaluated_series(
                plan.execute(partition, Arc::clone(&context))
                    .expect("the output executes"),
                None,
            )
            .expect("the output declares an evaluated frame")
        })
        .collect::<Vec<_>>();
    let execution = execution(&plan);
    wait_until("the read reserved what it queued", || pool.reserved() > 0).await;

    drop(streams);

    wait_until("the read's reservation is released", || {
        pool.reserved() == 0
    })
    .await;
    wait_until("the child's streams are dropped", || {
        dropped.load(Ordering::SeqCst) == 2
    })
    .await;
    wait_until("the reading task stops", || producer_stopped(&execution)).await;
    assert!(
        plan.shared.lock().unwrap().is_some(),
        "the plan is still alive, so it is the outputs that stopped the read"
    );
}

/// A partition that fails with its chain open ends every output with the error, never a clean end,
/// though its peer ended normally; nothing is answered after the error. Three outputs make sure the
/// error is not only the fate of the output the failed chain was routed to.
#[tokio::test]
async fn a_child_failure_is_terminal_on_every_output() {
    let child = scripted(vec![
        vec![
            Step::chunk(chunk(labels("web-1"), 0, 2, false)),
            Step::Error,
        ],
        vec![Step::chunk(chunk(labels("elsewhere"), 0, 1, true))],
    ]);
    let plan: Arc<dyn ExecutionPlan> = node(child, 3);
    let context = SessionContext::default().task_ctx();
    let mut streams = (0..3)
        .map(|partition| {
            let frames = plan
                .execute(partition, Arc::clone(&context))
                .expect("the output executes");
            unpack_evaluated_series(frames, None).expect("the output declares an evaluated frame")
        })
        .collect::<Vec<_>>();

    for (partition, stream) in streams.iter_mut().enumerate() {
        let error = tokio::time::timeout(Duration::from_secs(10), terminal_error(stream))
            .await
            .unwrap_or_else(|_| panic!("output partition {partition} never ended"))
            .unwrap_or_else(|| {
                panic!("output partition {partition} reported a clean end, not the failure")
            });
        assert!(
            error.to_string().contains("scripted child failure"),
            "output partition {partition} ended with {error}"
        );
        let after = std::future::poll_fn(|cx| stream.as_mut().poll_next(cx)).await;
        assert!(
            after.is_none(),
            "output partition {partition} answered again after its terminal error"
        );
    }
}

/// The output claimed last still receives its whole share after a claimed sibling ended and released
/// its lease.
///
/// `CoalescePartitionsExec` executes one partition per task, so an output that ends must not close
/// the queue of one never executed yet: `execute` would answer "executed twice" for a partition that
/// never was.
#[tokio::test]
async fn an_unclaimed_output_delivers_its_whole_share_after_a_sibling_ended() {
    let routing = Routing::new(2);
    let shared = labels("web-1");
    let other = labels_elsewhere(&routing, &shared);
    let ended_first = routing.output_labels(&shared);
    let claimed_later = routing.output_labels(&other);
    assert_ne!(
        ended_first, claimed_later,
        "the two label sets have to land apart for this test to mean anything"
    );
    // One distinct label set per identity and output; chunks belonging to an identity form one chain.
    let chains = 3;
    let identities = labels_routed_to(claimed_later, chains);
    let steps = (0..chains)
        .map(|index| Step::chunk(chunk(shared.clone(), index, 1, index + 1 == chains)))
        .chain(
            identities
                .iter()
                .enumerate()
                .map(|(index, metric)| Step::chunk(chunk(metric.clone(), index, 1, true))),
        )
        .collect::<Vec<_>>();
    let plan: Arc<dyn ExecutionPlan> = node(scripted(vec![steps]), 2);
    let context = SessionContext::default().task_ctx();

    let first = output(&plan, ended_first, &context);
    let first_chunks = tokio::time::timeout(Duration::from_secs(10), first.try_collect::<Vec<_>>())
        .await
        .expect("the first output reaches its end before the other is executed")
        .expect("the first output ends without a failure");
    assert_output_contract(&first_chunks, &[(shared.clone(), (0..chains).collect())]);

    let second = unpack_evaluated_series(
        plan.execute(claimed_later, Arc::clone(&context))
            .unwrap_or_else(|error| panic!("the other output is still claimable: {error}")),
        None,
    )
    .expect("the other output declares an evaluated frame");
    let second_chunks =
        tokio::time::timeout(Duration::from_secs(10), second.try_collect::<Vec<_>>())
            .await
            .expect("the output executed last reaches its end")
            .expect("the output executed last ends without a failure");
    let expected = identities
        .iter()
        .enumerate()
        .map(|(index, metric)| (metric.clone(), vec![index]))
        .collect::<Vec<_>>();
    assert_output_contract(&second_chunks, &expected);
}

/// A claimed owner completes while the other owner has received no chain yet. After opening the gate,
/// the sibling's result remains available for a later claim.
#[tokio::test]
async fn an_unclaimed_output_keeps_the_producer_of_a_claimed_one_running() {
    let routing = Routing::new(2);
    let shared = labels("web-1");
    let other = labels_elsewhere(&routing, &shared);
    let read_first = routing.output_labels(&shared);
    let claimed_later = routing.output_labels(&other);
    assert_ne!(
        read_first, claimed_later,
        "the two label sets have to land apart for this test to mean anything"
    );
    let chains = 6;
    let queued_identities = labels_routed_to(claimed_later, 2 * chains);
    let switch = Arc::new(Switch::default());
    let child = gated(
        vec![
            GatedPartition {
                before: vec![Step::chunk(chunk(shared.clone(), 0, 1, true))],
                after: queued_identities[..chains]
                    .iter()
                    .enumerate()
                    .map(|(index, metric)| Step::chunk(chunk(metric.clone(), index, 1, true)))
                    .collect(),
                switch: None,
            },
            GatedPartition {
                before: vec![Step::chunk(chunk(shared.clone(), 1, 1, true))],
                after: queued_identities[chains..]
                    .iter()
                    .enumerate()
                    .map(|(index, metric)| Step::chunk(chunk(metric.clone(), index, 1, true)))
                    .collect(),
                switch: None,
            },
        ],
        Arc::clone(&switch),
        Arc::new(AtomicUsize::new(0)),
    );
    let concrete_plan = node(child, 2);
    let plan: Arc<dyn ExecutionPlan> = concrete_plan.clone();
    let context = SessionContext::default().task_ctx();
    let mut first = unpack_evaluated_series(
        plan.execute(read_first, Arc::clone(&context))
            .expect("claimed output executes"),
        None,
    )
    .expect("the output declares an evaluated frame");
    let execution = execution(&concrete_plan);

    let first_chunks = until_closed(
        &mut first,
        "the completed identity is emitted while its sibling chain is gated",
    )
    .await;
    assert_output_contract(&first_chunks, &[(shared.clone(), vec![0, 1])]);
    assert!(!switch.is_open(), "sibling input remains gated");
    assert!(
        !producer_stopped(&execution),
        "another input remains live despite the completed output"
    );
    switch.open();
    wait_until("the read finishes after terminal EOF", || {
        producer_stopped(&execution)
    })
    .await;

    // The sibling has ended, but the unclaimed owner's entire queue remains available to claim.
    let second = output(&plan, claimed_later, &context);
    let second_chunks =
        tokio::time::timeout(Duration::from_secs(10), second.try_collect::<Vec<_>>())
            .await
            .expect("the retained unclaimed owner completes")
            .expect("the retained owner succeeds");
    let expected = queued_identities
        .iter()
        .enumerate()
        .map(|(index, metric)| (metric.clone(), vec![index % chains]))
        .collect::<Vec<_>>();
    assert_output_contract(&second_chunks, &expected);
}

/// A task context whose memory pool never refuses a reservation, for tests about whether a read
/// finishes rather than what it costs.
fn unbounded_context() -> Arc<TaskContext> {
    let runtime = RuntimeEnvBuilder::new()
        .with_memory_pool(Arc::new(UnboundedMemoryPool::default()) as Arc<dyn MemoryPool>)
        .build()
        .expect("the runtime environment builds");
    Arc::new(TaskContext::default().with_runtime(Arc::new(runtime)))
}

/// `count` label sets that a two-output node routes to `output`, found with the node's own
/// [`Routing`] so the premise survives a change of hash.
fn labels_routed_to(output: usize, count: usize) -> Vec<SeriesLabels> {
    let routing = Routing::new(2);
    let found = (0..)
        .filter_map(|index| {
            let candidate = labels(&format!("many-{index}"));
            (routing.output_labels(&candidate) == output).then_some(candidate)
        })
        .take(count)
        .collect::<Vec<_>>();
    assert_eq!(
        count,
        found.len(),
        "two outputs split the candidates between them, so {count} of each are found"
    );
    found
}

/// Two composed nodes finish when the inner node's output 0 is empty: every label set hashes to
/// output 1, so the outer node's input 0 is an output that only ends once the inner read finishes.
/// The outer read must keep routing input 1 meanwhile, and lose nothing.
#[tokio::test]
async fn composing_two_nodes_does_not_deadlock_when_the_inner_output_is_empty() {
    const SERIES: usize = 4096;
    let routed = labels_routed_to(1, SERIES);
    let source = || {
        scripted(vec![
            routed
                .iter()
                .map(|metric| Step::chunk(chunk(metric.clone(), 0, 1, true)))
                .collect::<Vec<_>>(),
        ])
    };
    let context = unbounded_context();

    // The same child over one node finishes, and finishes with everything on output 1: what stalls
    // below is the composition, not the child and not the volume.
    let alone: Arc<dyn ExecutionPlan> = node(source(), 2);
    let alone_outputs = tokio::time::timeout(Duration::from_secs(10), drain(&alone, &context))
        .await
        .expect("one node over this child finishes");
    assert!(
        alone_outputs[0]
            .as_ref()
            .expect("the first output decodes")
            .is_empty(),
        "every label set of this test hashes to output 1, so output 0 has nothing to carry"
    );
    assert_eq!(
        SERIES,
        alone_outputs[1]
            .as_ref()
            .expect("the second output decodes")
            .len(),
        "one node delivers every series it was given"
    );

    let inner: Arc<dyn ExecutionPlan> = node(source(), 2);
    let plan: Arc<dyn ExecutionPlan> = node(inner, 2);

    // Both outputs at once, each to its end, and each chunk counted where it arrives: the count is
    // what a failure has to say when the read never gets to the assertion below.
    let delivered = Arc::new([AtomicUsize::new(0), AtomicUsize::new(0)]);
    let reads = (0..2)
        .map(|partition| {
            let plan = Arc::clone(&plan);
            let context = Arc::clone(&context);
            let delivered = Arc::clone(&delivered);
            async move {
                let mut stream = output(&plan, partition, &context);
                let mut chunks = Vec::new();
                while let Some(chunk) = stream.try_next().await? {
                    delivered[partition].fetch_add(1, Ordering::Relaxed);
                    chunks.push(chunk);
                }
                Ok::<_, BoxedError>(chunks)
            }
        })
        .collect::<Vec<_>>();
    let outputs = tokio::time::timeout(Duration::from_secs(10), futures::future::join_all(reads))
        .await
        .unwrap_or_else(|_| {
            panic!(
                "two composed nodes never finished although both outputs of the outer one were \
                 drained: {} of {SERIES} series arrived on output 0 and {} on output 1",
                delivered[0].load(Ordering::Relaxed),
                delivered[1].load(Ordering::Relaxed),
            )
        })
        .into_iter()
        .map(|chunks| chunks.expect("both outputs decode"))
        .collect::<Vec<_>>();

    assert!(
        outputs[0].is_empty(),
        "the same label sets hash to output 1 of the outer node as of the inner one"
    );
    for chunks in &outputs {
        assert_chains_are_whole(chunks);
    }
    let mut names = outputs
        .iter()
        .flatten()
        .map(|(series, is_last)| {
            assert!(*is_last, "every chain of this test closes on its own");
            named(&series.metric)
        })
        .collect::<Vec<_>>();
    names.sort();
    names.dedup();
    assert_eq!(
        SERIES,
        names.len(),
        "every series that went in comes out exactly once, none twice and none truncated"
    );
    assert_eq!(
        SERIES,
        outputs.iter().map(Vec::len).sum::<usize>(),
        "the composition delivers as many chunks as the child handed over"
    );
}

#[tokio::test]
async fn owner_merges_a_late_earlier_position_into_one_close() {
    let metric = labels("owner-order");
    let switch = Arc::new(Switch::default());
    let child = gated(
        vec![
            GatedPartition::open(vec![Step::chunk(chunk(metric.clone(), 10, 1, true))]),
            GatedPartition::held(vec![Step::chunk(chunk(metric.clone(), 0, 1, true))]),
        ],
        Arc::clone(&switch),
        Arc::new(AtomicUsize::new(0)),
    );
    let plan: Arc<dyn ExecutionPlan> = node(child, 1);
    let context = SessionContext::default().task_ctx();
    let mut stream = output(&plan, 0, &context);
    assert!(
        futures::poll!(stream.next()).is_pending(),
        "the identity waits while input 1 has not reached its final chain"
    );
    switch.open();
    let chunks = tokio::time::timeout(Duration::from_secs(10), stream.try_collect::<Vec<_>>())
        .await
        .expect("gated input completes")
        .expect("owner succeeds");
    assert_output_contract(&chunks, &[(metric.clone(), vec![0, 10])]);
}

#[tokio::test]
async fn multiple_producers_and_owners_merge_exact_full_label_identities() {
    let routing = Routing::new(2);
    let on_zero = labels_routed_to(0, 1).remove(0);
    let on_one = labels_routed_to(1, 1).remove(0);
    // These identities must not collapse merely because rendering omits empty values or a name.
    let empty_value = SeriesLabels::try_new(
        Some(Arc::from("cpu")),
        vec![Label {
            name: Arc::from("zone"),
            value: Arc::from(""),
        }],
    )
    .unwrap();
    let no_empty_value = SeriesLabels::try_new(Some(Arc::from("cpu")), Vec::new()).unwrap();
    let absent_name = SeriesLabels::try_new(None, Vec::new()).unwrap();
    let present_name = SeriesLabels::try_new(Some(Arc::from("")), Vec::new()).unwrap();
    assert_ne!(
        empty_value, no_empty_value,
        "empty label presence is identity"
    );
    assert_ne!(absent_name, present_name, "name presence is identity");
    let identities = [
        on_zero,
        on_one,
        empty_value,
        no_empty_value,
        absent_name,
        present_name,
    ];
    let mut partitions = vec![Vec::new(), Vec::new(), Vec::new()];
    for metric in identities.iter() {
        for (partition, position) in [0, 10, 20].into_iter().enumerate() {
            partitions[partition].push(Step::chunk(chunk(metric.clone(), position, 2, true)));
        }
    }
    let plan: Arc<dyn ExecutionPlan> = node(scripted(partitions), 2);
    let outputs = drain(&plan, &SessionContext::default().task_ctx()).await;
    for (owner, output) in outputs.iter().enumerate() {
        let chunks = output.as_ref().expect("each owner succeeds");
        let expected = identities
            .iter()
            .filter(|metric| routing.output_labels(metric) == owner)
            .map(|metric| (metric.clone(), vec![0, 1, 10, 11, 20, 21]))
            .collect::<Vec<_>>();
        assert!(!expected.is_empty(), "each output receives a real identity");
        assert_output_contract(chunks, &expected);
    }
}

#[tokio::test]
async fn error_after_early_public_chain_is_reported_once_and_releases_pool() {
    let metric = labels_routed_to(0, 2).remove(0);
    let switch = Arc::new(Switch::default());
    let pool = Arc::new(GreedyMemoryPool::new(1 << 20));
    let context = task_context(&pool);
    // Both inputs contribute A before their gates; only input 0 fails after the gate opens.
    let child = gated(
        vec![
            GatedPartition {
                before: vec![Step::chunk(chunk(metric.clone(), 0, 1, true))],
                after: vec![Step::ErrorSaying("late gated failure")],
                switch: None,
            },
            GatedPartition {
                before: vec![Step::chunk(chunk(metric.clone(), 1, 1, true))],
                after: Vec::new(),
                switch: None,
            },
        ],
        Arc::clone(&switch),
        Arc::new(AtomicUsize::new(0)),
    );
    let plan = node(child, 2);
    let mut stream = output(&plan, 0, &context);
    let emitted = until_closed(&mut stream, "A is published before the late failure").await;
    assert_output_contract(&emitted, &[(metric, vec![0, 1])]);
    switch.open();
    let error = terminal_error(&mut stream)
        .await
        .expect("late failure is reported");
    assert!(error.to_string().contains("late gated failure"));
    assert!(
        terminal_error(&mut stream).await.is_none(),
        "failure is reported once"
    );
    assert_eq!(0, pool.reserved(), "failure releases all retained charges");
}

#[tokio::test]
async fn late_unclaimed_output_receives_first_merge_error_once_after_early_output_fails() {
    let metric = labels_routed_to(0, 1).remove(0);
    let other = labels_routed_to(1, 1).remove(0);
    let conflicting = |value| {
        let time = TimeAxis::from_grid_spans(grid(), vec![GridSpan::new(0, 1)]).unwrap();
        let fields = SeriesFields::one(Samples::from_float(Float64Array::from(vec![value])));
        Step::Chunk(
            Series::try_new(&schema(), metric.clone(), time, fields).unwrap(),
            true,
        )
    };
    let pool = Arc::new(GreedyMemoryPool::new(1 << 20));
    let context = task_context(&pool);
    let child = scripted(vec![
        vec![
            Step::chunk(chunk(other.clone(), 0, 1, true)),
            conflicting(1.0),
        ],
        vec![conflicting(2.0)],
    ]);
    let plan = node(child, 2);
    let mut early = output(&plan, 0, &context);
    let mut emitted = Vec::new();
    let error = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            match futures::future::poll_fn(|cx| early.as_mut().poll_next(cx)).await {
                None => panic!("conflicting merge ended without its error"),
                Some(Ok(chunk)) => emitted.push(chunk),
                Some(Err(error)) => break error.to_string(),
            }
        }
    })
    .await
    .expect("failure terminates the claimed output");
    assert!(
        error.contains("cannot contain metrics with the same labelset"),
        "actual merge error preserved: {error}"
    );
    assert!(
        emitted.is_empty(),
        "the conflicting identity is never emitted"
    );
    assert_eq!(
        0,
        pool.reserved(),
        "failure clears queued receiver data immediately"
    );
    assert!(
        futures::future::poll_fn(|cx| early.as_mut().poll_next(cx))
            .await
            .is_none(),
        "error is terminal"
    );

    let mut late = plan
        .execute(1, Arc::clone(&context))
        .expect("late output executes");
    let late_error = terminal_error(&mut late)
        .await
        .expect("late owner gets failure");
    assert_eq!(error, late_error.to_string(), "first error is retained");
    assert!(
        terminal_error(&mut late).await.is_none(),
        "late output reports it once"
    );
    assert_eq!(0, pool.reserved(), "late error leaves no retained charges");
}

#[tokio::test]
async fn owner_merges_complementary_fields_across_input_positions() {
    let metric = labels("complementary-fields");
    let schema = Arc::new(SeriesSchema {
        fields: Arc::from([
            FieldSpec {
                name: Arc::from("left"),
            },
            FieldSpec {
                name: Arc::from("right"),
            },
        ]),
        eval_grid: Some(grid()),
    });
    let make = |position, left, right| {
        let time = TimeAxis::from_grid_spans(
            schema.eval_grid.clone().unwrap(),
            vec![GridSpan::new(position, 1)],
        )
        .unwrap();
        let fields = SeriesFields::try_from_vec(vec![
            Samples::from_float(Float64Array::from(vec![left])),
            Samples::from_float(Float64Array::from(vec![right])),
        ])
        .unwrap();
        Step::Chunk(
            Series::try_new(&schema, metric.clone(), time, fields).unwrap(),
            true,
        )
    };
    let switch = Arc::new(Switch::default());
    let child = gated_with_schema(
        vec![
            GatedPartition::open(vec![make(0, Some(10.0), None)]),
            GatedPartition {
                before: Vec::new(),
                after: vec![make(10, None, Some(20.0))],
                switch: None,
            },
        ],
        Arc::clone(&switch),
        Arc::new(AtomicUsize::new(0)),
        Arc::clone(&schema),
    );
    let plan: Arc<dyn ExecutionPlan> = node(child, 1);
    let mut output = output(&plan, 0, &SessionContext::default().task_ctx());
    match tokio::time::timeout(Duration::from_millis(50), output.next()).await {
        Err(_) => {}
        Ok(Some(Ok((series, last)))) => panic!(
            "the identity must wait while one input has not reached its final chain, got {} last={last}",
            named(&series.metric)
        ),
        Ok(Some(Err(error))) => panic!("the output failed instead of waiting: {error}"),
        Ok(None) => panic!("the output ended before the gated input contributed"),
    }
    switch.open();
    let chunks = output
        .try_collect::<Vec<_>>()
        .await
        .expect("merged output succeeds");
    assert_output_contract(&chunks, &[(metric.clone(), vec![0, 10])]);
    let series = chunks.iter().map(|(series, _)| series).collect::<Vec<_>>();
    assert_eq!(2, series[0].fields.len());
    for (index, expected) in [10.0, 20.0].into_iter().enumerate() {
        let values = series
            .iter()
            .flat_map(|series| series.fields.get(index).unwrap().iter())
            .filter_map(|sample| match sample {
                datatypes::series::samples::SampleRef::Float(value) => Some(value),
                _ => None,
            })
            .collect::<Vec<_>>();
        assert_eq!(1, values.len());
        assert_eq!(expected, values[0]);
    }
}

#[tokio::test]
async fn canonical_label_key_variants_route_consistently_without_merging_chains() {
    let base = SeriesLabels::try_new(Some(Arc::from("cpu")), Vec::new()).unwrap();
    let metric_name_change = SeriesLabels::try_new(Some(Arc::from("memory")), Vec::new()).unwrap();
    let extra_tag = labels("host-a");
    let empty_tag = SeriesLabels::try_new(
        Some(Arc::from("cpu")),
        vec![Label {
            name: Arc::from("host"),
            value: Arc::from(""),
        }],
    )
    .unwrap();
    let absent_tag = base.clone();
    let no_name = SeriesLabels::try_new(None, Vec::new()).unwrap();
    let empty_name = SeriesLabels::try_new(Some(Arc::from("")), Vec::new()).unwrap();

    let cases = [
        (
            "metric name is part of key",
            base.clone(),
            metric_name_change,
            false,
        ),
        (
            "additional tag is part of key",
            base.clone(),
            extra_tag,
            false,
        ),
        ("empty tag value is absent", empty_tag, absent_tag, true),
        (
            "missing and empty metric names canonicalize alike",
            no_name,
            empty_name,
            true,
        ),
    ];
    for (description, left, right, expected_same_key) in cases {
        let left_key = label_set(&left);
        let right_key = label_set(&right);
        assert_eq!(
            expected_same_key,
            left_key == right_key,
            "canonical keys follow the expected label semantics: {description}"
        );
        if expected_same_key {
            assert_eq!(
                Routing::new(5).output_labels(&left),
                Routing::new(5).output_labels(&right),
                "equal canonical keys must share an owner: {description}"
            );
            assert_eq!(
                Routing::new(3).output_labels(&left),
                Routing::new(3).output_labels(&right),
                "canonical equivalence holds for any output count: {description}"
            );
        }

        let child = scripted(vec![
            vec![Step::chunk(chunk(left.clone(), 0, 1, true))],
            vec![Step::chunk(chunk(right.clone(), 4, 1, true))],
        ]);
        let plan: Arc<dyn ExecutionPlan> = node(child, 5);
        let outputs = drain(&plan, &SessionContext::default().task_ctx()).await;
        let seen = outputs
            .iter()
            .enumerate()
            .flat_map(|(partition, output)| {
                output
                    .as_ref()
                    .expect("output decodes")
                    .iter()
                    .map(move |(series, is_last)| {
                        let owner = Routing::new(5).output_labels(&series.metric);
                        assert_eq!(
                            partition, owner,
                            "each returned chain is on its computed owner: {description}"
                        );
                        (label_set(&series.metric), *is_last)
                    })
            })
            .collect::<Vec<_>>();
        assert_eq!(
            2,
            seen.len(),
            "both independent closed chains survive: {description}"
        );
        assert!(seen.iter().all(|(_, is_last)| *is_last));
        let mut expected_keys = vec![left_key, right_key];
        expected_keys.sort();
        let mut observed_keys = seen.into_iter().map(|(key, _)| key).collect::<Vec<_>>();
        observed_keys.sort();
        assert_eq!(
            expected_keys, observed_keys,
            "each chain's canonical key remains observable: {description}"
        );
    }
}

/// Two identities of one output, one held open across a gate: the closed one is delivered whole
/// first, and the held chain's first chunk never lands inside it, which a frame reader would refuse.
#[tokio::test]
async fn two_sources_keep_their_chains_whole_on_one_output() {
    let on_one = labels_routed_to(0, 2);
    let (held, closed) = (on_one[0].clone(), on_one[1].clone());
    assert_eq!(
        Routing::new(2).output_labels(&held),
        Routing::new(2).output_labels(&closed),
        "two label sets of one output, found rather than assumed"
    );
    let switch = Arc::new(Switch::default());
    let child = gated(
        vec![
            // The chain that stays open across the gate: its first chunk is handed over at once and
            // the chunk that closes it only after the switch opens.
            GatedPartition {
                before: vec![
                    Step::chunk(chunk(closed.clone(), 0, 2, true)),
                    Step::chunk(chunk(held.clone(), 0, 2, false)),
                ],
                after: vec![Step::chunk(chunk(held.clone(), 2, 2, true))],
                switch: None,
            },
            // The other source's final complementary chunk is handed over as soon as it is polled.
            GatedPartition {
                before: vec![Step::chunk(chunk(closed.clone(), 2, 2, true))],
                after: Vec::new(),
                switch: None,
            },
        ],
        Arc::clone(&switch),
        Arc::new(AtomicUsize::new(0)),
    );
    let plan: Arc<dyn ExecutionPlan> = node(child, 2);
    let context = SessionContext::default().task_ctx();
    let mut routed = output(&plan, 0, &context);
    let other = output(&plan, 1, &context);

    // The owner publishes the other identity even while the first input's chain remains open.
    let mut chunks = until_closed(
        &mut routed,
        "the closed identity emits before the gated input completes",
    )
    .await;
    assert!(chunks.iter().all(|(series, _)| series.metric == closed));
    assert!(
        futures::poll!(routed.next()).is_pending(),
        "held identity cannot emit before its chain closes"
    );
    switch.open();
    chunks.extend(
        tokio::time::timeout(Duration::from_secs(10), routed.try_collect::<Vec<_>>())
            .await
            .expect("held chain emits after gate opens")
            .expect("owner succeeds"),
    );
    assert_output_contract(
        &chunks,
        &[
            (closed.clone(), vec![0, 1, 2, 3]),
            (held.clone(), vec![0, 1, 2, 3]),
        ],
    );
    let empty = tokio::time::timeout(Duration::from_secs(10), other.try_collect::<Vec<_>>())
        .await
        .expect("the other output ends")
        .expect("the other output decodes");
    assert!(
        empty.is_empty(),
        "neither label set hashes to the other output"
    );
}

/// A closing chunk that carries no rows is delivered as a chunk and does not end the stream.
#[tokio::test]
async fn an_empty_closing_chunk_is_a_chunk_and_not_the_end() {
    let routing = Routing::new(2);
    let shared = labels("web-1");
    let other = labels_elsewhere(&routing, &shared);
    let child = scripted(vec![
        // One source closes a series with nothing left of it, and keeps going afterwards.
        vec![
            Step::chunk(chunk(other.clone(), 0, 0, true)),
            Step::chunk(chunk(labels("after-empty-close"), 0, 1, true)),
        ],
        // The other source hands over a chain with positions, and closes it with an empty chunk.
        vec![
            Step::chunk(chunk(labels("empty-before-data"), 0, 0, true)),
            Step::chunk(chunk(shared.clone(), 4, 2, false)),
            Step::chunk(chunk(shared.clone(), 6, 0, true)),
        ],
    ]);
    let plan: Arc<dyn ExecutionPlan> = node(child, 2);

    let outputs = tokio::time::timeout(
        Duration::from_secs(10),
        drain(&plan, &SessionContext::default().task_ctx()),
    )
    .await
    .expect("an input that only closes empty chains still ends")
    .into_iter()
    .map(|output| output.expect("no output ends with an error"))
    .collect::<Vec<_>>();

    let fixture = [
        (shared.clone(), vec![4, 5]),
        (other.clone(), vec![]),
        (labels("empty-before-data"), vec![]),
        (labels("after-empty-close"), vec![0]),
    ];
    for (owner, chunks) in outputs.iter().enumerate() {
        let expected = fixture
            .iter()
            .filter(|(metric, _)| routing.output_labels(metric) == owner)
            .cloned()
            .collect::<Vec<_>>();
        assert_output_contract(chunks, &expected);
    }
}

/// While one owner's chain is held open across a gate, the other owner's output still delivers its
/// whole identity: the wait belongs to the task reading the gated source.
#[tokio::test]
async fn an_open_chain_on_one_output_does_not_hold_the_other_output_back() {
    let routing = Routing::new(2);
    let held = labels("web-1");
    let free = labels_elsewhere(&routing, &held);
    let held_output = routing.output_labels(&held);
    let free_output = routing.output_labels(&free);
    assert_ne!(
        held_output, free_output,
        "the two label sets have to land apart for this test to mean anything"
    );
    let switch = Arc::new(Switch::default());
    let child = gated(
        vec![
            GatedPartition::open(vec![
                Step::chunk(chunk(free.clone(), 0, 2, false)),
                Step::chunk(chunk(free.clone(), 2, 2, true)),
            ]),
            GatedPartition::open(vec![
                Step::chunk(chunk(free.clone(), 4, 2, false)),
                Step::chunk(chunk(free.clone(), 6, 2, true)),
            ]),
            // A long chain, gated after its first chunk.
            GatedPartition {
                before: vec![
                    Step::chunk(chunk(free.clone(), 8, 2, false)),
                    Step::chunk(chunk(free.clone(), 10, 2, true)),
                    Step::chunk(chunk(held.clone(), 0, 2, false)),
                ],
                after: vec![
                    Step::chunk(chunk(held.clone(), 2, 2, false)),
                    Step::chunk(chunk(held.clone(), 4, 2, false)),
                    Step::chunk(chunk(held.clone(), 6, 2, true)),
                ],
                switch: None,
            },
        ],
        Arc::clone(&switch),
        Arc::new(AtomicUsize::new(0)),
    );
    let plan: Arc<dyn ExecutionPlan> = node(child, 2);
    let context = SessionContext::default().task_ctx();
    let mut held_stream = output(&plan, held_output, &context);
    let mut free_stream = output(&plan, free_output, &context);

    // All contributors to the free identity close it before the separate held chain gates.
    let free_chunks = until_closed(
        &mut free_stream,
        "the completed free identity emits before the gate opens",
    )
    .await;
    assert_output_contract(
        &free_chunks,
        &[(free.clone(), vec![0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11])],
    );
    assert!(
        futures::poll!(held_stream.next()).is_pending(),
        "the gated chain cannot complete before the switch opens"
    );
    switch.open();
    let free_rest = tokio::time::timeout(
        Duration::from_secs(10),
        (&mut free_stream).try_collect::<Vec<_>>(),
    )
    .await
    .expect("free output ends after remaining input closes")
    .expect("free owner succeeds");
    assert!(
        free_rest.is_empty(),
        "completed identity is not emitted twice"
    );

    switch.open();
    let held_chunks =
        tokio::time::timeout(Duration::from_secs(10), held_stream.try_collect::<Vec<_>>())
            .await
            .expect("the held chain arrives once the gate opens")
            .expect("the held output decodes");
    assert_chains_are_whole(&held_chunks);
    assert_eq!(
        vec![
            (named(&held), Some(0), 2, false),
            (named(&held), Some(2), 2, false),
            (named(&held), Some(4), 2, false),
            (named(&held), Some(6), 2, true),
        ],
        summaries(&held_chunks),
        "the long chain arrives whole and in order once its source closes it"
    );
    let rest = tokio::time::timeout(
        Duration::from_secs(10),
        (&mut free_stream).try_collect::<Vec<_>>(),
    )
    .await
    .expect("the other output ends")
    .expect("the other output decodes");
    assert!(
        rest.is_empty(),
        "the other output carried its whole chain already"
    );
}

/// Two inputs are read and routed independently. The child hands over no second chunk until every
/// partition handed over a first, so a read that took one input's chain to its end before reading the
/// other would stop mid-chain and never finish.
#[tokio::test]
async fn two_inputs_are_routed_without_waiting_for_each_other() {
    let routing = Routing::new(2);
    let first = labels("web-1");
    let second = labels_elsewhere(&routing, &first);
    assert_ne!(
        routing.output_labels(&first),
        routing.output_labels(&second),
        "the two label sets have to land apart for this test to mean anything"
    );
    let child = together(vec![
        vec![
            Step::chunk(chunk(first.clone(), 0, 1, false)),
            Step::chunk(chunk(first.clone(), 1, 1, true)),
        ],
        vec![
            Step::chunk(chunk(second.clone(), 0, 1, false)),
            Step::chunk(chunk(second.clone(), 1, 1, true)),
        ],
    ]);
    let plan: Arc<dyn ExecutionPlan> = node(child, 2);

    let outputs = tokio::time::timeout(
        Duration::from_secs(10),
        drain(&plan, &SessionContext::default().task_ctx()),
    )
    .await
    .expect("both inputs are read at once, so the rendezvous between them opens")
    .into_iter()
    .map(|output| output.expect("no output ends with an error"))
    .collect::<Vec<_>>();
    assert_eq!(2, outputs.len());
    for chunks in &outputs {
        assert_chains_are_whole(chunks);
    }
    assert_eq!(
        vec![
            (named(&first), Some(0), 1, false),
            (named(&first), Some(1), 1, true),
        ],
        summaries(&outputs[routing.output_labels(&first)]),
        "the first input's chain is routed, whole and in order, to the output its own labels name"
    );
    assert_eq!(
        vec![
            (named(&second), Some(0), 1, false),
            (named(&second), Some(1), 1, true),
        ],
        summaries(&outputs[routing.output_labels(&second)]),
        "and the second input's chain to its own output, neither decision waiting on the other"
    );
}

/// The chunks each partition of a [`together`] child has handed over so far.
#[derive(Default)]
struct FirstChunks {
    /// Whether each partition handed over its first chunk, by partition.
    handed: Mutex<Vec<bool>>,
    /// The streams parked until the partitions that have not handed theirs over do.
    wakers: Mutex<Vec<Waker>>,
}

impl FirstChunks {
    fn new(partitions: usize) -> Arc<Self> {
        Arc::new(Self {
            handed: Mutex::new(vec![false; partitions]),
            wakers: Mutex::new(Vec::new()),
        })
    }

    /// Records that `partition` handed over its first chunk, and wakes what waited for it.
    fn handed(&self, partition: usize) {
        self.handed
            .lock()
            .unwrap_or_else(|error| error.into_inner())[partition] = true;
        for waker in std::mem::take(
            &mut *self
                .wakers
                .lock()
                .unwrap_or_else(|error| error.into_inner()),
        ) {
            waker.wake();
        }
    }

    /// Whether every partition handed over its first chunk.
    fn all(&self) -> bool {
        self.handed
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .iter()
            .all(|handed| *handed)
    }

    /// Parks `cx` until every partition has, unless they already have.
    fn wait(&self, cx: &Context<'_>) {
        if self.all() {
            return;
        }
        self.wakers
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .push(cx.waker().clone());
        if self.all() {
            // The last partition handed its chunk over between the two reads, so its wake did not
            // find this waker.
            cx.waker().wake_by_ref();
        }
    }
}

/// A child each of whose partitions hands over a second chunk only once every partition handed over a
/// first: a rendezvous between inputs that does not depend on two threads running at once.
fn together(steps: Vec<Vec<Step>>) -> Arc<dyn ExecutionPlan> {
    let chunks = FirstChunks::new(steps.len());
    TestChild::evaluated(schema(), steps.len(), move |partition| TogetherScript {
        partition,
        steps: steps[partition].clone().into_iter(),
        chunks: Arc::clone(&chunks),
        handed: false,
    })
}

/// One partition of a [`together`] child.
struct TogetherScript {
    partition: usize,
    steps: std::vec::IntoIter<Step>,
    chunks: Arc<FirstChunks>,
    /// Whether this partition handed over its first chunk already.
    handed: bool,
}

impl Stream for TogetherScript {
    type Item = Result<(Series, bool), BoxedError>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = &mut *self;
        if this.handed {
            // Everything after the first chunk waits for the other partitions to have handed theirs
            // over, so this stream cannot be read past its first chunk on its own.
            this.chunks.wait(cx);
            if !this.chunks.all() {
                return Poll::Pending;
            }
        }
        match this.steps.next() {
            Some(step) => {
                if !this.handed {
                    this.handed = true;
                    this.chunks.handed(this.partition);
                }
                Poll::Ready(Some(step_answer(step)))
            }
            None => Poll::Ready(None),
        }
    }
}

/// A child whose partitions hand over their `before` steps, wait until every partition got that far,
/// and only then hand over their `after` steps, so the `after` steps of all partitions are released
/// in the same wake.
fn simultaneous(partitions: Vec<GatedPartition>) -> (Arc<dyn ExecutionPlan>, Arc<FirstChunks>) {
    let arrived = FirstChunks::new(partitions.len());
    let barrier = Arc::clone(&arrived);
    let child = TestChild::evaluated(schema(), partitions.len(), move |partition| {
        let steps = partitions[partition].clone();
        SimultaneousScript {
            partition,
            before: steps.before.into_iter(),
            after: steps.after.into_iter(),
            arrived: Arc::clone(&barrier),
            arrived_here: false,
        }
    });
    (child, arrived)
}

/// One partition of a [`simultaneous`] child.
struct SimultaneousScript {
    partition: usize,
    before: std::vec::IntoIter<Step>,
    after: std::vec::IntoIter<Step>,
    arrived: Arc<FirstChunks>,
    /// Whether this partition already reached the barrier.
    arrived_here: bool,
}

impl Stream for SimultaneousScript {
    type Item = Result<(Series, bool), BoxedError>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = &mut *self;
        if let Some(step) = this.before.next() {
            return Poll::Ready(Some(step_answer(step)));
        }
        if !this.arrived_here {
            // Everything after the first half waits for every partition to have handed its first half
            // over, so the second halves - and the failures among them - leave two tasks together.
            this.arrived_here = true;
            this.arrived.handed(this.partition);
        }
        this.arrived.wait(cx);
        if !this.arrived.all() {
            return Poll::Pending;
        }
        Poll::Ready(this.after.next().map(step_answer))
    }
}

/// Every output of `plan`, claimed together and drained concurrently: the chunks each delivered and
/// the errors each reported.
async fn every_output_until_end(
    plan: &Arc<SeriesRepartitionExec>,
    context: &Arc<TaskContext>,
) -> Vec<(Vec<(Series, bool)>, Vec<String>)> {
    let mut streams = Vec::new();
    for partition in 0..plan.outputs() {
        streams.push(
            unpack_evaluated_series(
                plan.execute(partition, Arc::clone(context))
                    .expect("the output executes"),
                None,
            )
            .expect("the output declares an evaluated frame"),
        );
    }
    futures::future::join_all(streams.iter_mut().map(until_end)).await
}

#[tokio::test]
async fn coalesce_local_limit_reads_repartitioned_outputs_without_sibling_error() {
    let first = labels_routed_to(0, 1).remove(0);
    let second = labels_routed_to(1, 1).remove(0);
    let steps = labels_routed_to(0, 12)
        .into_iter()
        .map(|metric| Step::chunk(chunk(metric, 0, 1, true)))
        .chain(std::iter::once(Step::chunk(chunk(
            second.clone(),
            0,
            1,
            true,
        ))))
        .collect();
    let routed: Arc<dyn ExecutionPlan> = node(
        fragile(
            vec![Behaviour::OneAtATime(steps)],
            Arc::new(Switch::default()),
        )
        .plan,
        2,
    );
    let limited: Arc<dyn ExecutionPlan> = Arc::new(LocalLimitExec::new(routed, 1));
    let plan = CoalescePartitionsExec::new(limited);
    let context = SessionContext::default().task_ctx();
    let stream = plan.execute(0, context).expect("coalesce executes");
    let mut output = unpack_evaluated_series(stream, None).expect("evaluated frame");
    let (chunks, errors) = tokio::time::timeout(Duration::from_secs(10), until_end(&mut output))
        .await
        .expect("coalesce and local limit make progress");
    assert!(errors.is_empty(), "no sibling output failure: {errors:?}");
    assert_eq!(
        2,
        chunks.len(),
        "LocalLimit fetch is applied per output partition"
    );
    let mut actual = chunks
        .iter()
        .map(|(series, is_last)| {
            assert_eq!(
                1,
                series.time.len(),
                "fetch=1 returns one row per partition"
            );
            assert!(*is_last, "each returned series is closed");
            series.metric.clone()
        })
        .collect::<Vec<_>>();
    actual.sort_by_key(|metric| metric.tags()[0].value.clone());
    let mut expected = vec![first, second];
    expected.sort_by_key(|metric| metric.tags()[0].value.clone());
    assert_eq!(
        expected, actual,
        "both routed outputs contribute their expected series"
    );
}

#[test]
fn ensure_cooperative_preserves_direct_repartition_child() {
    let repartition: Arc<dyn ExecutionPlan> = node(scripted(vec![Vec::new()]), 2);
    let optimized = EnsureCooperative::new()
        .optimize(repartition, &ConfigOptions::default())
        .expect("EnsureCooperative optimizes the plan");
    assert!(
        optimized.downcast_ref::<SeriesRepartitionExec>().is_some(),
        "EnsureCooperative preserves the bare repartition root"
    );
}

/// The input fails after queueing chains for output 0, which nobody has claimed. The failure drains
/// that unclaimed queue, and the claimed output 1 must still end with the error.
#[tokio::test]
async fn a_claimed_output_reports_a_failure_while_its_sibling_is_unclaimed() {
    const MESSAGE: &str = "failure after queueing for an unclaimed output";
    let mut steps = labels_routed_to(0, 3)
        .into_iter()
        .map(|metric| Step::chunk(chunk(metric, 0, 1, true)))
        .collect::<Vec<_>>();
    steps.extend(
        labels_routed_to(1, 1)
            .into_iter()
            .map(|metric| Step::chunk(chunk(metric, 0, 1, true))),
    );
    steps.push(Step::ErrorSaying(MESSAGE));
    let plan = node(
        fragile(
            vec![Behaviour::OneAtATime(steps)],
            Arc::new(Switch::default()),
        )
        .plan,
        2,
    );
    let context = SessionContext::default().task_ctx();
    let mut output1 = output(&plan, 1, &context);
    let (_, errors) = tokio::time::timeout(Duration::from_secs(10), until_end(&mut output1))
        .await
        .expect("output 1 sees the failure while output 0 is unclaimed");
    assert_eq!(1, errors.len());
    assert!(errors[0].contains(MESSAGE));
}

/// Two partitions queue chains for both outputs and then fail in the same wake, while neither output
/// is drained. Every output must report the elected failure exactly once.
#[tokio::test]
async fn two_failures_hand_every_output_one_error() {
    const FIRST: &str = "the first partition failed";
    const SECOND: &str = "the second partition failed";
    let half = 2;
    let to_first = labels_routed_to(0, 2 * half);
    let to_second = labels_routed_to(1, 2 * half);

    /// The partition's chains, then its failure behind the barrier, so neither failure lands while the
    /// other partition is still reading.
    fn failing(
        first: &[SeriesLabels],
        second: &[SeriesLabels],
        message: &'static str,
    ) -> GatedPartition {
        GatedPartition {
            before: first
                .iter()
                .chain(second)
                .map(|labels| Step::chunk(chunk(labels.clone(), 0, 1, true)))
                .collect::<Vec<_>>(),
            after: vec![Step::ErrorSaying(message)],
            switch: None,
        }
    }

    let (child, arrived) = simultaneous(vec![
        failing(&to_first[..half], &to_second[..half], FIRST),
        failing(&to_first[half..], &to_second[half..], SECOND),
    ]);
    let plan = node(child, 2);
    let context = SessionContext::default().task_ctx();
    // Claim both owners before reading so either partition can observe its terminal failure.
    let mut streams = (0..plan.outputs())
        .map(|partition| output(&plan, partition, &context))
        .collect::<Vec<_>>();
    let execution = execution(&plan);

    wait_until("both partitions reach the failure path", || arrived.all()).await;
    wait_until("the read records its failure", || {
        matches!(execution.ending(), Ending::Failed(_))
    })
    .await;
    let recorded = match execution.ending() {
        Ending::Failed(error) => error,
        other => panic!("the read records its failure: {other:?}"),
    };
    let expected = recorded.to_string();
    let named = [FIRST, SECOND]
        .into_iter()
        .find(|message| expected.contains(message))
        .unwrap_or_else(|| panic!("the recorded error names one of the two failures: {expected}"));

    let outputs = tokio::time::timeout(
        Duration::from_secs(10),
        futures::future::join_all(streams.iter_mut().map(until_end)),
    )
    .await
    .expect("a read with two failures still ends every output");

    for (partition, (chunks, errors)) in outputs.iter().enumerate() {
        assert_eq!(
            1,
            errors.len(),
            "output partition {partition} reports the failure once, not once per failing input: \
             {errors:?}"
        );
        // The item and the recorded error are the same failure, but each is wrapped by the path it
        // takes out of the read, so what they are compared on is the failure they name.
        assert!(
            errors[0].contains(named),
            "output partition {partition} reports the failure the read recorded ({named}), not {}",
            errors[0]
        );
        assert_chains_are_whole(chunks);
    }
}

/// A task attached after the failure is swept is aborted instead of waited on. Partition 0 fails on
/// its first poll, possibly before later partitions' tasks are attached; those wait on a switch
/// nothing opens and hold a sender to every output, so only aborting them ends the outputs.
#[tokio::test]
async fn a_partition_failing_before_its_peers_are_attached_still_ends_every_output() {
    const MESSAGE: &str = "the first partition failed at once";
    let switch = Arc::new(Switch::default());
    let dropped = Arc::new(AtomicUsize::new(0));
    let shared = labels("web-1");
    // Ten partitions, so the failing one's sweep runs while the later ones are still being spawned and
    // attached: the read must stop them anyway. `read_partitions` counts them with the failing one.
    let mut partitions = vec![GatedPartition::open(vec![Step::ErrorSaying(MESSAGE)])];
    partitions.extend(
        (0..10).map(|_| GatedPartition::held(vec![Step::chunk(chunk(shared.clone(), 0, 1, true))])),
    );
    let read_partitions = partitions.len();
    let child = gated(partitions, switch, Arc::clone(&dropped));
    let plan = node(child, 2);
    let context = SessionContext::default().task_ctx();

    let outputs = tokio::time::timeout(
        Duration::from_secs(10),
        every_output_until_end(&plan, &context),
    )
    .await
    .expect(
        "a read whose first partition fails before its peers were attached still ends: a task left \
         waiting on a child holds a sender to every output, so nothing would close",
    );
    for (partition, (_, errors)) in outputs.iter().enumerate() {
        assert_eq!(
            1,
            errors.len(),
            "output partition {partition} reports the failure: {errors:?}"
        );
        assert!(
            errors[0].contains(MESSAGE),
            "output partition {partition} ended with {}",
            errors[0]
        );
    }
    wait_until("every child partition's stream is dropped", || {
        dropped.load(Ordering::SeqCst) == read_partitions
    })
    .await;
    // The read is over, which it could not be if a task attached after the sweep were still holding
    // a sender to every output.
    let execution = execution(&plan);
    wait_until("the read stops", || producer_stopped(&execution)).await;
}

/// A route task attached after failure is aborted by `attach`; its captured report guard counts the
/// partition out when the aborted future is dropped.
#[tokio::test]
async fn a_task_attached_after_the_failure_is_aborted_and_not_counted() {
    let ending = Arc::new(Mutex::new(Ending::default()));
    let inputs = Inputs::new(Arc::clone(&ending), 2, Weak::<SharedExecution>::new());
    let error = Arc::new(DataFusionError::Execution(
        "the first partition failed".to_string(),
    ));
    inputs.failed(0, &error);
    assert_eq!(
        1,
        inputs.live(),
        "the late partition is still counted until its guard drops"
    );

    let task = tokio::spawn(route_partition(
        RoutedInput::Evaluated(Box::pin(futures::stream::pending())),
        1,
        Routing::new(1),
        Vec::new(),
        MemoryConsumer::new("late-attach-test")
            .register(&(Arc::new(GreedyMemoryPool::new(1 << 20)) as Arc<dyn MemoryPool>)),
        Arc::clone(&inputs),
        ReportIfUnreported {
            inputs: Arc::clone(&inputs),
            partition: 1,
            reported: false,
        },
    ));
    inputs.attach(1, task);
    assert!(
        inputs
            .state
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .tasks[1]
            .is_none(),
        "the task of a cancelled read is aborted rather than stored as one to wait for"
    );
    wait_until(
        "the attached route task's ReportIfUnreported guard counts it out on abort",
        || inputs.live() == 0,
    )
    .await;
}

/// A read that finished records `Finished`, and every output ends cleanly.
#[tokio::test]
async fn a_finished_read_ends_cleanly_and_owes_no_error() {
    let shared = labels("web-1");
    let child = scripted(vec![
        vec![Step::chunk(chunk(shared.clone(), 0, 2, true))],
        vec![Step::chunk(chunk(shared.clone(), 8, 2, true))],
    ]);
    let plan = node(child, 2);
    let context = SessionContext::default().task_ctx();

    let outputs = tokio::time::timeout(
        Duration::from_secs(10),
        every_output_until_end(&plan, &context),
    )
    .await
    .expect("both partitions end, so both outputs end");
    // Read after the outputs are done, so the read has recorded everything it is going to.
    let execution = execution(&plan);
    for (partition, (chunks, errors)) in outputs.iter().enumerate() {
        assert!(
            errors.is_empty(),
            "output partition {partition} reported {errors:?} for a read that finished"
        );
        assert_chains_are_whole(chunks);
    }
    assert!(
        matches!(execution.ending(), Ending::Finished),
        "a read that finished records no failure for its outputs to report"
    );
}

/// One input queues chains for both outputs and then fails while neither output is drained. Every
/// output reports the recorded error exactly once, publishes none of the discarded chains, and the
/// queued charges are released.
#[tokio::test]
async fn a_recorded_failure_reaches_every_output_once() {
    const MESSAGE: &str = "the partition failed";
    let to_zero = labels_routed_to(0, 4);
    let to_one = labels_routed_to(1, 4);
    let mut steps = to_zero
        .into_iter()
        .zip(to_one)
        .flat_map(|(zero, one)| [zero, one].map(|metric| Step::chunk(chunk(metric, 0, 1, true))))
        .collect::<Vec<_>>();
    steps.push(Step::ErrorSaying(MESSAGE));
    // The producer is gated so it cannot reach its error before this test owns both queues. A
    // failure drains every queue nobody has claimed yet, so a producer that ran first would release
    // the very charges this test reads, and the retention assertion below could never hold.
    let switch = Arc::new(Switch::default());
    let plan = node(
        fragile(vec![Behaviour::Gated(steps)], Arc::clone(&switch)).plan,
        2,
    );
    let pool = Arc::new(GreedyMemoryPool::new(usize::MAX));
    let context = task_context(&pool);
    // Claim internal queues so assertions observe retained chains, not encoded frame batches.
    let child = plan.children()[0].clone();
    let shared = SharedExecution::start(
        &child,
        Routing::new(2),
        schema(),
        None,
        &context,
        InputRead::Frames,
    )
    .unwrap();
    let mut streams = Vec::new();
    for partition in 0..2 {
        let (receiver, lease) = SharedExecution::claim(&shared, partition).expect("output claim");
        streams.push(Box::pin(EvaluatedOutputStream {
            inner: Some(Box::pin(internal_stream(receiver, lease, pool.clone(), 2))),
        }) as SendableEvaluatedSeriesStream);
    }
    let execution = shared;

    // Both queues are claimed, so the gates below are the only thing between the queued prefix and
    // the failure: what is retained now is retained until this test drains it.
    assert!(
        !switch.is_open(),
        "the producer is held before its error, so nothing drained the queues yet"
    );
    wait_until("queued output chains retain memory before drain", || {
        pool.reserved() > 0
    })
    .await;
    switch.open();
    wait_until(
        "the read records its failure while no output is drained",
        || matches!(execution.ending(), Ending::Failed(_)),
    )
    .await;
    let outputs = tokio::time::timeout(
        Duration::from_secs(10),
        futures::future::join_all(streams.iter_mut().map(until_end)),
    )
    .await
    .expect("a failed read still ends every output");
    for (partition, (chunks, errors)) in outputs.iter().enumerate() {
        assert!(
            chunks.is_empty(),
            "no incomplete owner series escapes on failure"
        );
        assert_eq!(
            1,
            errors.len(),
            "output partition {partition} reports the failure the read recorded exactly once: \
             {errors:?}"
        );
        assert!(
            errors[0].contains(MESSAGE),
            "output partition {partition} ended with {} rather than the failure",
            errors[0]
        );
    }
    assert_eq!(0, pool.reserved(), "draining releases all queued charges");
}

/// What one partition of a [`fragile`] child does when it is polled.
#[derive(Clone)]
enum Behaviour {
    /// Hands `steps` over only once the switch is opened, then ends.
    Held(Vec<Step>),
    /// Panics on the first poll, which is a task dying where no arm of the read's ending match is
    /// reached: the unwind takes the whole future with it.
    Panics,
    /// Never answers, so the task reading it stays parked on it until it is aborted.
    Parked,
    /// Hands one step over per poll, staying pending in between. The frame builder flushes only when
    /// its source is pending or done, so back-to-back chunks would reach the read as one.
    OneAtATime(Vec<Step>),
    /// Delivers one chunk, waits until the test opens the gate, then delivers the rest.
    Gated(Vec<Step>),
}

/// A child whose partitions stop in ways of their own. `polled` says a partition was being read, and
/// `dropped` says the read let its stream go, as an aborted task does.
struct FragileChild {
    plan: Arc<dyn ExecutionPlan>,
    /// How many times each partition was polled.
    polled: Vec<Arc<AtomicUsize>>,
    /// How many of each partition's streams were dropped.
    dropped: Vec<Arc<AtomicUsize>>,
}

/// The child over `behaviours`, one partition per behaviour, gated on `switch`.
fn fragile(behaviours: Vec<Behaviour>, switch: Arc<Switch>) -> FragileChild {
    let counters = || {
        (0..behaviours.len())
            .map(|_| Arc::new(AtomicUsize::new(0)))
            .collect::<Vec<_>>()
    };
    let (polled, dropped) = (counters(), counters());
    // Every partition waits until all were polled once: a partition that panics on its first poll
    // could otherwise die before its peer's task ever polled, leaving no parked input to stop.
    let reading = FirstChunks::new(behaviours.len());
    let partitions = behaviours.len();
    let (polls, drops) = (polled.clone(), dropped.clone());
    let plan = TestChild::evaluated(schema(), partitions, move |partition| {
        let behaviour = behaviours[partition].clone();
        let steps = match &behaviour {
            Behaviour::Held(steps) | Behaviour::OneAtATime(steps) | Behaviour::Gated(steps) => {
                steps.clone()
            }
            Behaviour::Panics | Behaviour::Parked => Vec::new(),
        };
        FragileScript {
            partition,
            behaviour,
            steps: steps.into_iter(),
            switch: Arc::clone(&switch),
            reading: Arc::clone(&reading),
            polled: Arc::clone(&polls[partition]),
            dropped: Arc::clone(&drops[partition]),
            stayed_pending: false,
        }
    });
    FragileChild {
        plan,
        polled,
        dropped,
    }
}

/// One partition of a [`fragile`] child.
struct FragileScript {
    partition: usize,
    behaviour: Behaviour,
    steps: std::vec::IntoIter<Step>,
    switch: Arc<Switch>,
    reading: Arc<FirstChunks>,
    polled: Arc<AtomicUsize>,
    dropped: Arc<AtomicUsize>,
    /// Whether a [`Behaviour::OneAtATime`] partition has already stayed pending since its last chunk.
    stayed_pending: bool,
}

impl Stream for FragileScript {
    type Item = Result<(Series, bool), BoxedError>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = &mut *self;
        this.polled.fetch_add(1, Ordering::SeqCst);
        // Every partition is read once before any of them does what it is here for, so a partition
        // that dies cannot do so before its peer was read.
        this.reading.handed(this.partition);
        this.reading.wait(cx);
        if !this.reading.all() {
            return Poll::Pending;
        }
        match &this.behaviour {
            Behaviour::Held(_) => {
                this.switch.wait(cx);
                if !this.switch.is_open() {
                    return Poll::Pending;
                }
                Poll::Ready(this.steps.next().map(step_answer))
            }
            Behaviour::Gated(_) => {
                if !this.stayed_pending {
                    this.stayed_pending = true;
                    return Poll::Ready(this.steps.next().map(step_answer));
                }
                this.switch.wait(cx);
                if !this.switch.is_open() {
                    return Poll::Pending;
                }
                Poll::Ready(this.steps.next().map(step_answer))
            }
            // The child's own poll, which runs inside the task reading it: what a producer that dies
            // under a read does is exactly this, and nothing of the read is told about it.
            Behaviour::Panics => panic!("the fragile child partition panicked while being read"),
            // Parked on a source that never answers. No waker is registered because nothing can make
            // this partition answer: the only way it stops is the read aborting it.
            Behaviour::Parked => Poll::Pending,
            Behaviour::OneAtATime(_) => {
                if !this.stayed_pending {
                    // One pending poll between two chunks is what makes the frame boundary flush,
                    // and the wake is this stream's own: nothing outside it has to poll again for the
                    // next chunk to arrive.
                    this.stayed_pending = true;
                    cx.waker().wake_by_ref();
                    return Poll::Pending;
                }
                this.stayed_pending = false;
                Poll::Ready(this.steps.next().map(step_answer))
            }
        }
    }
}

impl Drop for FragileScript {
    fn drop(&mut self) {
        self.dropped.fetch_add(1, Ordering::SeqCst);
    }
}

struct DropCounter(Arc<AtomicUsize>);

impl Drop for DropCounter {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

/// A task guard captured into an unpolled producer future still reports cancellation on drop.
///
/// Constructing `route_partition` synchronously constructs its captured `ReportIfUnreported` guard;
/// dropping the returned future before first poll therefore runs the failure bookkeeping. A parked
/// sibling then stops, all output sender clones close, and the output streams report the same error.
#[tokio::test]
async fn dropping_unpolled_route_future_ends_outputs_and_cancels_peer() {
    let pool = Arc::new(GreedyMemoryPool::new(1 << 20));
    let ending = Arc::new(Mutex::new(Ending::default()));
    let inputs = Inputs::new(Arc::clone(&ending), 2, Weak::<SharedExecution>::new());
    let mut senders = Vec::new();
    let mut receivers = Vec::new();
    for _ in 0..2 {
        let (sender, receiver) = mpsc::unbounded_channel();
        senders.push(sender);
        receivers.push(Some(receiver));
    }
    let shared = Arc::new(SharedExecution {
        read: InputRead::Frames,
        running: Mutex::new(Running {
            receivers,
            inputs: Arc::clone(&inputs),
            claimed: 0,
            remaining: 2,
        }),
        ending,
    });
    let series_schema = schema();
    let mut streams = (0..2)
        .map(|partition| {
            let (receiver, lease) =
                SharedExecution::claim(&shared, partition).expect("output claim");
            let frames = pack_evaluated_series(
                Box::pin(EvaluatedOutputStream {
                    inner: Some(Box::pin(internal_stream(receiver, lease, pool.clone(), 2))),
                }),
                Arc::clone(&series_schema),
            )
            .expect("output frame builds");
            unpack_evaluated_series(frames, None).expect("evaluated output decodes")
        })
        .collect::<Vec<_>>();
    let peer_polled = Arc::new(AtomicUsize::new(0));
    let peer_dropped = Arc::new(AtomicUsize::new(0));
    let peer_poll_count = Arc::clone(&peer_polled);
    let peer_guard = DropCounter(Arc::clone(&peer_dropped));
    let peer_stream = futures::stream::poll_fn(move |_| {
        let _ = &peer_guard;
        peer_poll_count.fetch_add(1, Ordering::SeqCst);
        Poll::Pending
    });
    let peer = route_partition(
        RoutedInput::Evaluated(Box::pin(peer_stream)),
        1,
        Routing::new(2),
        senders.clone(),
        MemoryConsumer::new("parked-peer-test")
            .register(&(Arc::clone(&pool) as Arc<dyn MemoryPool>)),
        Arc::clone(&inputs),
        ReportIfUnreported {
            inputs: Arc::clone(&inputs),
            partition: 1,
            reported: false,
        },
    );
    let task = common_runtime::spawn_query(peer);
    inputs.attach(1, task);
    wait_until("parked sibling is actively holding output senders", || {
        peer_polled.load(Ordering::SeqCst) > 0
    })
    .await;
    let report = ReportIfUnreported {
        inputs: Arc::clone(&inputs),
        partition: 0,
        reported: false,
    };
    let unpolled = route_partition(
        RoutedInput::Evaluated(Box::pin(futures::stream::pending())),
        0,
        Routing::new(2),
        senders.clone(),
        MemoryConsumer::new("unpolled-route-test")
            .register(&(Arc::clone(&pool) as Arc<dyn MemoryPool>)),
        Arc::clone(&inputs),
        report,
    );
    drop(senders);
    drop(unpolled);

    let outputs = tokio::time::timeout(
        Duration::from_secs(10),
        futures::future::join_all(streams.iter_mut().map(until_end)),
    )
    .await
    .expect("unpolled producer drop closes each output");
    for (chunks, errors) in &outputs {
        assert!(chunks.is_empty());
        assert_eq!(1, errors.len());
        assert!(errors[0].contains("input partition 0 stopped without reporting an outcome"));
    }
    wait_until("parked sibling stream is dropped", || {
        peer_dropped.load(Ordering::SeqCst) == 1
    })
    .await;
    wait_until("producer tasks stopped", || producer_stopped(&shared)).await;
    wait_until("input memory released", || pool.reserved() == 0).await;
}

#[tokio::test]
async fn unpolled_route_drop_preserves_an_already_elected_failure() {
    let pool = Arc::new(GreedyMemoryPool::new(1 << 20));
    const FIRST: &str = "the child failure was elected first";
    let ending = Arc::new(Mutex::new(Ending::default()));
    let inputs = Inputs::new(Arc::clone(&ending), 2, Weak::<SharedExecution>::new());
    let mut senders = Vec::new();
    let mut streams = Vec::new();
    let shared = {
        let mut receivers = Vec::new();
        for _ in 0..2 {
            let (sender, receiver) = mpsc::unbounded_channel();
            senders.push(sender);
            receivers.push(Some(receiver));
        }
        Arc::new(SharedExecution {
            read: InputRead::Frames,
            running: Mutex::new(Running {
                receivers,
                inputs: Arc::clone(&inputs),
                claimed: 0,
                remaining: 2,
            }),
            ending,
        })
    };
    for partition in 0..2 {
        let (receiver, lease) = SharedExecution::claim(&shared, partition).expect("output claim");
        let frames = pack_evaluated_series(
            Box::pin(EvaluatedOutputStream {
                inner: Some(Box::pin(internal_stream(receiver, lease, pool.clone(), 2))),
            }),
            schema(),
        )
        .expect("output frame builds");
        streams.push(unpack_evaluated_series(frames, None).expect("evaluated output decodes"));
    }
    inputs.failed(1, &Arc::new(DataFusionError::Execution(FIRST.to_string())));
    let unpolled = route_partition(
        RoutedInput::Evaluated(Box::pin(futures::stream::pending())),
        0,
        Routing::new(2),
        senders.clone(),
        MemoryConsumer::new("unpolled-after-failure-test")
            .register(&(Arc::new(GreedyMemoryPool::new(1 << 20)) as Arc<dyn MemoryPool>)),
        Arc::clone(&inputs),
        ReportIfUnreported {
            inputs: Arc::clone(&inputs),
            partition: 0,
            reported: false,
        },
    );
    drop(senders);
    drop(unpolled);
    let outputs = tokio::time::timeout(
        Duration::from_secs(10),
        futures::future::join_all(streams.iter_mut().map(until_end)),
    )
    .await
    .expect("elected error closes both outputs");
    for (_, errors) in outputs {
        assert_eq!(1, errors.len());
        assert!(
            errors[0].contains(FIRST),
            "unexpected terminal error: {errors:?}"
        );
        assert!(!errors[0].contains("partition 0 stopped without reporting"));
    }
}

/// A continuously-ready decoded source is cooperatively budgeted while retaining a partial chain.
#[tokio::test]
async fn ready_chain_yields_after_a_charged_prefix_and_drop_releases_it() {
    const TOTAL: usize = 16_384;
    let count = Arc::new(AtomicUsize::new(0));
    let seen = Arc::clone(&count);
    let long_schema = schema_on(TOTAL as u64);
    let long_grid = long_schema.eval_grid.clone().unwrap();
    let source = futures::stream::poll_fn(move |_| {
        let position = seen.fetch_add(1, Ordering::SeqCst);
        Poll::Ready((position < TOTAL).then(|| {
            let time =
                TimeAxis::from_grid_spans(long_grid.clone(), vec![GridSpan::new(position, 1)])
                    .unwrap();
            let fields = SeriesFields::one(Samples::from_float(Float64Array::from(vec![
                position as f64,
            ])));
            let series =
                Series::try_new(&long_schema, labels("cooperative-prefix"), time, fields).unwrap();
            Ok((series, position + 1 == TOTAL))
        }))
    });
    let mut source: SendableEvaluatedSeriesStream = Box::pin(source);
    let pool = Arc::new(GreedyMemoryPool::new(usize::MAX));
    let reservation = MemoryConsumer::new("cooperative-prefix-test")
        .register(&(Arc::clone(&pool) as Arc<dyn MemoryPool>));
    let (sender, receiver) = mpsc::unbounded_channel();
    let routing = Routing::new(1);
    let senders = [sender];
    let mut read = Box::pin(read_chains(
        &mut source,
        0,
        &routing,
        &senders,
        &reservation,
    ));
    let result = std::future::poll_fn(|cx| Poll::Ready(read.as_mut().poll(cx))).await;
    assert!(
        result.is_pending(),
        "one poll reaches the cooperative budget, not chain end"
    );
    let prefix = count.load(Ordering::SeqCst);
    assert!(
        prefix > 0 && prefix < TOTAL,
        "observed {prefix} of {TOTAL} chunks"
    );
    assert!(
        pool.reserved() > 0,
        "partial chain owns a memory reservation"
    );
    drop(read);
    assert_eq!(
        0,
        pool.reserved(),
        "dropping the read releases its partial chain"
    );
    drop(receiver);
}

#[tokio::test(flavor = "current_thread")]
async fn sibling_failure_aborts_budget_yielded_route_and_releases_prefix() {
    const TOTAL: usize = 16_384;
    let count = Arc::new(AtomicUsize::new(0));
    let dropped = Arc::new(AtomicUsize::new(0));
    let seen = Arc::clone(&count);
    let guard = DropCounter(Arc::clone(&dropped));
    let long_schema = schema_on(TOTAL as u64);
    let long_grid = long_schema.eval_grid.clone().unwrap();
    let source = futures::stream::poll_fn(move |_| {
        let _ = &guard;
        let position = seen.fetch_add(1, Ordering::SeqCst);
        Poll::Ready((position < TOTAL).then(|| {
            let time =
                TimeAxis::from_grid_spans(long_grid.clone(), vec![GridSpan::new(position, 1)])
                    .unwrap();
            let fields = SeriesFields::one(Samples::from_float(Float64Array::from(vec![
                position as f64,
            ])));
            let series =
                Series::try_new(&long_schema, labels("aborted-prefix"), time, fields).unwrap();
            Ok((series, position + 1 == TOTAL))
        }))
    });
    let source: SendableEvaluatedSeriesStream = Box::pin(source);
    let pool = Arc::new(GreedyMemoryPool::new(usize::MAX));
    let ending = Arc::new(Mutex::new(Ending::default()));
    let inputs = Inputs::new(Arc::clone(&ending), 2, Weak::<SharedExecution>::new());
    let (sender, receiver) = mpsc::unbounded_channel();
    let shared = Arc::new(SharedExecution {
        read: InputRead::Frames,
        running: Mutex::new(Running {
            receivers: vec![Some(receiver)],
            inputs: Arc::clone(&inputs),
            claimed: 0,
            remaining: 1,
        }),
        ending: Arc::clone(&ending),
    });
    let (receiver, lease) = SharedExecution::claim(&shared, 0).expect("claim output");
    let mut output: SendableEvaluatedSeriesStream = Box::pin(EvaluatedOutputStream {
        inner: Some(Box::pin(internal_stream(receiver, lease, pool.clone(), 1))),
    });
    let future = route_partition(
        RoutedInput::Evaluated(source),
        0,
        Routing::new(1),
        vec![sender],
        MemoryConsumer::new("aborted-prefix-test")
            .register(&(Arc::clone(&pool) as Arc<dyn MemoryPool>)),
        Arc::clone(&inputs),
        ReportIfUnreported {
            inputs: Arc::clone(&inputs),
            partition: 0,
            reported: false,
        },
    );
    let task = tokio::spawn(future);
    inputs.attach(0, task);
    wait_until("route yields after charging a strict chunk prefix", || {
        let chunks = count.load(Ordering::SeqCst);
        chunks > 0 && chunks < TOTAL && pool.reserved() > 0
    })
    .await;
    let prefix = count.load(Ordering::SeqCst);
    assert!(prefix < TOTAL, "failure arrives before all {TOTAL} chunks");
    inputs.failed(
        1,
        &Arc::new(DataFusionError::Execution("sibling failure".into())),
    );
    wait_until("aborted route drops its decoded source", || {
        dropped.load(Ordering::SeqCst) == 1
    })
    .await;
    assert_eq!(
        prefix,
        count.load(Ordering::SeqCst),
        "no chunk is read after cancellation"
    );
    assert_eq!(
        0,
        pool.reserved(),
        "cancellation releases the retained prefix"
    );
    let (chunks, errors) = until_end(&mut output).await;
    assert!(chunks.is_empty());
    assert_eq!(
        1,
        errors.len(),
        "one terminal failure precedes EOF: {errors:?}"
    );
    assert!(
        errors[0].contains("sibling failure"),
        "first failure is preserved: {errors:?}"
    );
}

/// A partition whose task panics ends every output with the read's error, and stops its peers.
///
/// The panic unwinds the task without reaching any arm of [`route_partition`]'s ending match, while
/// partition 1 never answers and keeps its sender alive. Without the drop guard the output would wait
/// forever.
#[tokio::test]
async fn a_panicking_input_ends_every_output_and_stops_its_peers() {
    let pool = Arc::new(GreedyMemoryPool::new(1 << 20));
    let context = task_context(&pool);
    let child = fragile(
        vec![Behaviour::Panics, Behaviour::Parked],
        Arc::new(Switch::default()),
    );
    let plan = node(child.plan, 1);
    let mut stream = output(&plan, 0, &context);
    let execution = execution(&plan);
    wait_until("the parked peer is reading its child", || {
        child.polled[1].load(Ordering::SeqCst) > 0
    })
    .await;

    let (chunks, errors) = tokio::time::timeout(Duration::from_secs(10), until_end(&mut stream))
        .await
        .unwrap_or_else(|_| {
            panic!(
                "the output never ended although one of its two inputs had died: the death recorded \
                 nothing, so the parked peer kept its sender alive"
            )
        });
    assert!(
        chunks.is_empty(),
        "no chunk was routed before the read stopped, so the output owes none"
    );
    assert_eq!(
        1,
        errors.len(),
        "the output reports the death of partition 0 once: {errors:?}"
    );
    assert!(
        errors[0]
            .contains("series repartition input partition 0 stopped without reporting an outcome"),
        "the output ended with {} rather than the death of its producer",
        errors[0]
    );
    // The peer did not go on waiting for a child that never answers: its task was aborted, which is
    // what the drop of the stream it was reading says.
    wait_until("the parked peer's child is dropped", || {
        child.dropped[1].load(Ordering::SeqCst) == 1
    })
    .await;
    wait_until("the read's tasks are gone", || producer_stopped(&execution)).await;
    wait_until("what the read reserved is released", || {
        pool.reserved() == 0
    })
    .await;
}

/// A partition whose task alone is aborted ends every output, and stops its peers. Both partitions
/// are parked, so only the read noticing the aborted task can end it. [`Inputs::stop`] would stop
/// every task instead, which is a different outcome.
#[tokio::test]
async fn an_aborted_input_task_ends_every_output_and_stops_its_peers() {
    let child = fragile(
        vec![Behaviour::Parked, Behaviour::Parked],
        Arc::new(Switch::default()),
    );
    let plan = node(child.plan, 1);
    let context = SessionContext::default().task_ctx();
    let mut stream = output(&plan, 0, &context);
    let execution = execution(&plan);
    wait_until("both partitions are reading their children", || {
        child.polled[0].load(Ordering::SeqCst) > 0 && child.polled[1].load(Ordering::SeqCst) > 0
    })
    .await;

    let inputs = Arc::clone(
        &execution
            .running
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .inputs,
    );
    inputs.abort(0);

    let (chunks, errors) = tokio::time::timeout(Duration::from_secs(10), until_end(&mut stream))
        .await
        .unwrap_or_else(|_| {
            panic!(
                "the output never ended although one of its two inputs had been aborted: the abort \
                 recorded nothing, so the parked peer kept the queue open"
            )
        });
    assert!(
        chunks.is_empty(),
        "both partitions are parked, so nothing was routed before the read stopped"
    );
    assert_eq!(
        1,
        errors.len(),
        "the output reports the death of partition 0 once: {errors:?}"
    );
    assert!(
        errors[0]
            .contains("series repartition input partition 0 stopped without reporting an outcome"),
        "the output ended with {} rather than the death of its producer",
        errors[0]
    );
    wait_until("the other parked partition's child is dropped", || {
        child.dropped[1].load(Ordering::SeqCst) == 1
    })
    .await;
    wait_until("the read's tasks are gone", || producer_stopped(&execution)).await;
}

/// A dropped destination's oversized chain is discarded while a live destination continues.
#[tokio::test]
async fn dropped_output_discards_oversized_chain_and_keeps_live_output() {
    let doomed = labels_routed_to(0, 1).remove(0);
    let survivor = labels_routed_to(1, 1).remove(0);
    let many_chunks = (0..GRID_LEN as usize)
        .map(|position| {
            Step::chunk(chunk(
                doomed.clone(),
                position,
                1,
                position + 1 == GRID_LEN as usize,
            ))
        })
        .collect::<Vec<_>>();
    let many_chunk_count = many_chunks.len();
    let live_chunk = chunk(survivor.clone(), 0, 1, true);
    // A finite pool for the one live chunk and the queue's metadata. Every chunk of the discarded
    // chain stands for its series alone -- a `Series` descriptor is what one row of it is wrapped in
    // -- so the chain as a whole is far past this budget unless it is discarded as it arrives.
    let byte_budget = 8 * 1024;
    assert!(
        many_chunk_count * std::mem::size_of::<Series>() > byte_budget,
        "discarding the oversized chain must be necessary under this finite budget"
    );
    let pool = Arc::new(GreedyMemoryPool::new(byte_budget));
    let context = task_context(&pool);
    let switch = Arc::new(Switch::default());
    let child = fragile(
        vec![Behaviour::Held({
            let mut steps = many_chunks;
            steps.push(Step::chunk(live_chunk));
            steps
        })],
        Arc::clone(&switch),
    );
    let plan = node(child.plan, 2);
    let dropped_output = output(&plan, 0, &context);
    let mut kept_output = output(&plan, 1, &context);
    assert_eq!(0, pool.reserved(), "held child has not produced a chunk");
    drop(dropped_output);
    switch.open();
    wait_until(
        "held child processes discarded chain and live chain",
        || child.polled[0].load(Ordering::SeqCst) >= many_chunk_count + 2,
    )
    .await;

    let (chunks, errors) =
        tokio::time::timeout(Duration::from_secs(10), until_end(&mut kept_output))
            .await
            .expect("discarded oversized chain does not block the live destination");
    assert!(errors.is_empty(), "live output reports {errors:?}");
    assert_eq!(
        vec![named(&survivor)],
        chunks
            .iter()
            .map(|chunk| named(&chunk.0.metric))
            .collect::<Vec<_>>()
    );
    wait_until("discarded and delivered chain charges are released", || {
        pool.reserved() == 0
    })
    .await;
}

#[tokio::test]
async fn discarded_open_chain_is_validated_before_live_chain_routes() {
    const INVALID: &str = "evaluated series positions are not increasing across chunks";
    let doomed = labels_routed_to(0, 1).remove(0);
    let invalid = chunk(doomed.clone(), 0, 1, true);
    let pool = Arc::new(GreedyMemoryPool::new(1 << 20));
    let context = task_context(&pool);
    let switch = Arc::new(Switch::default());
    let child = fragile(
        vec![Behaviour::Gated(vec![
            Step::chunk(chunk(doomed, 0, 1, false)),
            Step::chunk(invalid),
        ])],
        Arc::clone(&switch),
    );
    let plan = node(child.plan, 2);
    let dropped_output = output(&plan, 0, &context);
    let mut kept_output = output(&plan, 1, &context);
    wait_until("valid prefix is flushed and child parks at gate", || {
        pool.reserved() > 0 && child.polled[0].load(Ordering::SeqCst) >= 2
    })
    .await;
    drop(dropped_output);
    wait_until(
        "discarding destination releases prefix while gate stays closed",
        || pool.reserved() == 0,
    )
    .await;
    switch.open();
    let (chunks, errors) =
        tokio::time::timeout(Duration::from_secs(10), until_end(&mut kept_output))
            .await
            .expect("malformed continuation fails the execution");
    assert!(
        chunks.is_empty(),
        "no incomplete chain was routed: {chunks:?}"
    );
    assert_eq!(
        1,
        errors.len(),
        "terminal error is reported exactly once: {errors:?}"
    );
    assert!(
        errors[0].contains(INVALID),
        "expected position validation error: {errors:?}"
    );
    assert_eq!(
        0,
        pool.reserved(),
        "failed discarded chain retains no memory"
    );
}

#[tokio::test]
async fn discarded_open_chain_eof_is_still_an_error() {
    let (sender, receiver) = mpsc::unbounded_channel();
    drop(receiver);
    let series = chunk(labels("unclosed"), 0, 1, false).0;
    let mut input: SendableEvaluatedSeriesStream =
        Box::pin(futures::stream::iter(vec![Ok((series, false))]));
    let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(1 << 20));
    let reservation = MemoryConsumer::new("discarded-open-eof-test").register(&pool);
    let result = read_chains(&mut input, 0, &Routing::new(1), &[sender], &reservation).await;
    assert!(
        matches!(result, Stop::Failed(_)),
        "open discarded chain EOF is not clean"
    );
    assert_eq!(0, pool.reserved());
}

/// A closed output is skipped while the sibling output continues to receive its chains.
#[tokio::test]
async fn closing_destination_releases_an_open_chain_before_child_resumes() {
    let doomed = labels_routed_to(0, 1).remove(0);
    let survivor = labels_routed_to(1, 1).remove(0);
    let switch = Arc::new(Switch::default());
    let pool = Arc::new(GreedyMemoryPool::new(1 << 20));
    let context = task_context(&pool);
    let child = fragile(
        vec![Behaviour::Gated(vec![
            Step::chunk(chunk(doomed.clone(), 0, 1, false)),
            Step::chunk(chunk(doomed, 1, 1, true)),
            Step::chunk(chunk(survivor.clone(), 4, 1, true)),
        ])],
        Arc::clone(&switch),
    );
    let plan = node(child.plan, 2);
    let dropped_output = output(&plan, 0, &context);
    let mut kept_output = output(&plan, 1, &context);
    wait_until("open chain is retained and child is gated", || {
        pool.reserved() > 0
    })
    .await;
    drop(dropped_output);
    wait_until(
        "open chain reservation is released while child remains gated",
        || pool.reserved() == 0,
    )
    .await;
    switch.open();
    let (chunks, errors) =
        tokio::time::timeout(Duration::from_secs(10), until_end(&mut kept_output))
            .await
            .expect("the live output completes after gate opens");
    assert!(errors.is_empty());
    assert_eq!(
        vec![named(&survivor)],
        chunks
            .iter()
            .map(|chunk| named(&chunk.0.metric))
            .collect::<Vec<_>>()
    );
    assert_eq!(0, pool.reserved());
}

#[tokio::test]
async fn dropping_an_output_leaves_surviving_outputs_running() {
    let switch = Arc::new(Switch::default());
    let doomed = labels_routed_to(0, 1).remove(0);
    let survivor = labels_routed_to(1, 1).remove(0);
    let child = fragile(
        vec![
            Behaviour::OneAtATime(vec![
                Step::chunk(chunk(doomed.clone(), 0, 1, true)),
                Step::chunk(chunk(survivor.clone(), 1, 1, true)),
            ]),
            Behaviour::Held(vec![]),
        ],
        Arc::clone(&switch),
    );
    let plan = node(child.plan, 2);
    let context = SessionContext::default().task_ctx();
    // Both outputs are claimed, so the one that goes away releases a claim on a read that still has
    // another output to serve instead of stopping it.
    let dropped_output = output(&plan, 0, &context);
    let mut kept_output = output(&plan, 1, &context);
    let execution = execution(&plan);

    // Dropped while its queue is still empty and its producer parked on the switch, so the chain held
    // for it is what finds it gone.
    drop(dropped_output);
    switch.open();

    let (chunks, errors) = tokio::time::timeout(
        Duration::from_secs(10),
        until_end(&mut kept_output),
    )
    .await
    .unwrap_or_else(|_| {
        panic!(
            "the output that remains claimed did not finish after its sibling output was dropped"
        )
    });
    assert_eq!(
        vec![named(&survivor)],
        chunks
            .iter()
            .map(|chunk| named(&chunk.0.metric))
            .collect::<Vec<_>>(),
        "the surviving output keeps its own chains after the sibling is dropped"
    );
    assert!(
        errors.is_empty(),
        "a dropped sibling is not a read failure: {errors:?}"
    );
    wait_until("the parked partition's child is dropped", || {
        child.dropped[1].load(Ordering::SeqCst) == 1
    })
    .await;
    wait_until("the read's tasks are gone", || producer_stopped(&execution)).await;
    assert!(matches!(execution.ending(), Ending::Finished));
}

#[tokio::test]
async fn sliced_chunk_memory_is_charged_by_rows_and_released_after_success_drop_and_failure() {
    let slices = sliced_chunks(labels("sliced"));
    // Each slice holds two of the four rows of one float buffer, so the pair holds four values --
    // thirty-two bytes of samples -- inside the descriptors they are wrapped in. A pool of four
    // descriptors and four kilobytes of routing and merge metadata admits both slices, and is far
    // below the two whole four-row allocations they are cut from.
    let two_rows = 2 * std::mem::size_of::<f64>();
    let success_budget = 4 * std::mem::size_of::<Series>() + 4 * 1024;
    let pool = Arc::new(GreedyMemoryPool::new(success_budget));
    let context = task_context(&pool);
    let plan = node(
        scripted(vec![
            slices
                .iter()
                .cloned()
                .map(|(s, l)| Step::Chunk(s, l))
                .collect(),
        ]),
        1,
    );
    let mut stream = output(&plan, 0, &context);
    let (chunks, errors) = tokio::time::timeout(Duration::from_secs(10), until_end(&mut stream))
        .await
        .unwrap();
    assert!(
        errors.is_empty(),
        "two slices of {two_rows} bytes of samples each fit {success_budget} bytes: {errors:?}"
    );
    assert_eq!(2, chunks.len());
    assert_eq!(
        0,
        pool.reserved(),
        "successful delivery releases reservations"
    );

    let slices = sliced_chunks(labels("sliced-drop"));
    let pool = Arc::new(GreedyMemoryPool::new(success_budget));
    let context = task_context(&pool);
    let plan = node(
        scripted(vec![
            slices
                .iter()
                .cloned()
                .map(|(s, l)| Step::Chunk(s, l))
                .collect(),
        ]),
        1,
    );
    let mut stream = output(&plan, 0, &context);
    let first = futures::future::poll_fn(|cx| stream.as_mut().poll_next(cx))
        .await
        .expect("first slice arrives")
        .expect("first slice succeeds");
    drop(first);
    drop(stream);
    drop(plan);
    wait_until("dropping the output releases slice memory", || {
        pool.reserved() == 0
    })
    .await;

    let slices = sliced_chunks(labels("sliced"));
    // Room for one series descriptor and nothing beside it: too little for a slice and the routing
    // workspace that comes with it, whatever a slice is charged on top of them. What this run is
    // about is not where the refusal lands but that it is terminal and leaves nothing charged.
    let budget = std::mem::size_of::<Series>();
    let pool = Arc::new(GreedyMemoryPool::new(budget));
    let context = task_context(&pool);
    let plan = node(
        scripted(vec![
            slices
                .iter()
                .cloned()
                .map(|(s, l)| Step::Chunk(s, l))
                .collect(),
        ]),
        1,
    );
    let mut stream = output(&plan, 0, &context);
    let (_, errors) = tokio::time::timeout(Duration::from_secs(10), until_end(&mut stream))
        .await
        .unwrap();
    assert_eq!(
        1,
        errors.len(),
        "a chain past the pool is refused once: {errors:?}"
    );
    assert_eq!(
        0,
        pool.reserved(),
        "the failed chain releases its slice reservation"
    );
}

#[tokio::test]
async fn internal_stream_releases_each_chunk_charge_only_when_polled() {
    let slices = sliced_chunks(labels("internal-lifetime"));
    // The two slices are four float rows between them: thirty-two bytes of samples, which the
    // retained figure has to cover, and no more than the two descriptors and a kilobyte of control
    // state beside them. Both bounds are in units this test knows from the data, not from the figure
    // the read charges.
    let payload = 2 * 2 * std::mem::size_of::<f64>();
    let ceiling = 2 * std::mem::size_of::<Series>() + 2 * 1024;
    let pool = Arc::new(GreedyMemoryPool::new(usize::MAX));
    let context = task_context(&pool);
    let child = scripted(vec![
        slices
            .into_iter()
            .map(|(series, is_last)| Step::Chunk(series, is_last))
            .collect(),
    ]);
    let shared = SharedExecution::start(
        &child,
        Routing::new(1),
        schema(),
        None,
        &context,
        InputRead::Frames,
    )
    .unwrap();
    let (receiver, lease) = SharedExecution::claim(&shared, 0).expect("claim output");
    let mut stream = internal_stream(receiver, lease, pool.clone(), 1);
    wait_until("internal producer finishes", || producer_stopped(&shared)).await;
    // Queue, EOF, and identity-group metadata are charged alongside the retained chunks, so the
    // figure is the payload plus that control state -- never less than the samples, and never the
    // samples charged a second time over.
    assert!(
        pool.reserved() >= payload,
        "retained bytes {} do not cover the {payload} bytes of samples the two slices hold",
        pool.reserved()
    );
    assert!(
        pool.reserved() <= ceiling,
        "retained bytes {} are past the {ceiling} bytes of samples and control state the handoff \
         holds",
        pool.reserved()
    );
    let merged = futures::future::poll_fn(|cx| Pin::new(&mut stream).poll_next(cx))
        .await
        .unwrap()
        .unwrap();
    let (merged_series, closed) = evaluated(merged);
    assert!(closed, "the logical owner closes once after global EOF");
    assert_eq!(
        4,
        merged_series.time.len(),
        "both slices retain their two positions in the merged logical owner"
    );
    assert!(
        pool.reserved() >= payload,
        "the internal handoff retains payload charges for the returned owner"
    );
    assert!(
        futures::future::poll_fn(|cx| Pin::new(&mut stream).poll_next(cx))
            .await
            .is_none(),
        "the logical owner has one stable end"
    );
    drop(merged_series);
    drop(stream);
    assert_eq!(
        0,
        pool.reserved(),
        "dropping handoff releases retained charges"
    );
}

#[tokio::test]
async fn public_repartition_interleaved_histogram_tables_stay_linear() {
    for table_count in [1usize, 2] {
        let metric = labels("interleaved-histograms");
        let mut inputs = Vec::new();
        for table in 0..table_count {
            let positions = (0..128 / table_count)
                .map(|index| index * 2 * table_count + table * 2)
                .collect::<Vec<_>>();
            inputs.push(vec![Step::chunk(sparse_histogram_rows_chunk(
                metric.clone(),
                positions,
                128 / table_count,
                10.0 + table as f64,
            ))]);
        }
        let float_positions = (0..128).map(|index| index * 2 + 1).collect::<Vec<_>>();
        let float_values = float_positions
            .iter()
            .map(|position| Some(*position as f64))
            .collect::<Vec<_>>();
        let float_time = TimeAxis::from_grid_spans(
            schema().eval_grid.clone().unwrap(),
            float_positions
                .iter()
                .map(|position| GridSpan::new(*position, 1))
                .collect(),
        )
        .unwrap();
        let float_series = Series::try_new(
            &schema(),
            metric.clone(),
            float_time,
            SeriesFields::one(Samples::from_float(Float64Array::from(float_values))),
        )
        .unwrap();
        inputs.push(vec![Step::chunk((float_series, true))]);
        let child = scripted(inputs);
        let context = unbounded_context();
        let plan = node(child, 1);
        let mut frames = plan.execute(0, Arc::clone(&context)).unwrap();
        let mut batches = Vec::new();
        let mut referenced_histogram_rows = 0usize;
        while let Some(batch) = frames.try_next().await.unwrap() {
            let fields = batch
                .column(3)
                .as_any()
                .downcast_ref::<StructArray>()
                .unwrap();
            let payload = fields
                .column(0)
                .as_any()
                .downcast_ref::<StructArray>()
                .unwrap();
            let hist = payload
                .column(1)
                .as_any()
                .downcast_ref::<StructArray>()
                .unwrap();
            let tables = hist.column(1).as_any().downcast_ref::<ListArray>().unwrap();
            for row in 0..tables.len() {
                referenced_histogram_rows += tables.value_length(row) as usize;
            }
            batches.push(batch);
        }
        assert_eq!(128, referenced_histogram_rows, "table_count={table_count}");

        let frame_schema = batches[0].schema();
        let frames = Box::pin(RecordBatchStreamAdapter::new(
            frame_schema,
            futures::stream::iter(batches.into_iter().map(Ok)),
        ));
        let mut decoded = unpack_evaluated_series(frames, Some(schema())).unwrap();
        let mut chunks = Vec::new();
        while let Some(chunk) = decoded.try_next().await.unwrap() {
            chunks.push(chunk);
        }
        let mut next_position = 0;
        let mut final_count = 0;
        for (series, is_last) in chunks {
            assert_eq!(metric, series.metric, "full input identity survives");
            final_count += usize::from(is_last);
            assert_eq!(series.time.len(), series.fields.get(0).unwrap().len());
            for (position, row) in series.time.positions() {
                assert_eq!(
                    next_position, position,
                    "positions stay strictly increasing and complete"
                );
                if position % 2 == 0 {
                    let table = (position / 2) % table_count;
                    match series.fields.get(0).unwrap().sample(row) {
                        datatypes::series::samples::SampleRef::Histogram(histogram) => {
                            assert_eq!(10.0 + table as f64, histogram.sum);
                            assert_eq!(4.0, histogram.count);
                            assert_eq!(0.0, histogram.zero_threshold);
                            assert_eq!(0.0, histogram.zero_count);
                            assert_eq!(0, histogram.schema);
                            assert_eq!(CounterResetHint::Unknown, histogram.reset_hint);
                            assert_eq!(&[0.5, 1.5, 2.5, 3.5], histogram.custom_values);
                            assert_eq!(&[1.0, 2.0, 3.0, 4.0], histogram.positive.buckets);
                            assert_eq!(&[1.0, 2.0, 3.0, 4.0], histogram.negative.buckets);
                        }
                        _ => panic!("histogram at {position}"),
                    }
                } else {
                    match series.fields.get(0).unwrap().sample(row) {
                        datatypes::series::samples::SampleRef::Float(value) => {
                            assert_eq!(position as f64, value);
                        }
                        _ => panic!("float at {position}"),
                    }
                }
                next_position += 1;
            }
        }
        assert_eq!(256, next_position, "the full grid survives decoding");
        assert_eq!(1, final_count, "the merged identity closes exactly once");
    }
}

#[tokio::test]
async fn histogram_chain_slices_fit_a_budget_below_the_full_table_charge() {
    let metric = labels("histogram-sliced-chain");
    let steps = (0..256)
        .map(|position| {
            let (series, _) = histogram_chunk(metric.clone(), position);
            Step::Chunk(series, position == 255)
        })
        .collect::<Vec<_>>();
    let child = scripted(vec![steps]);
    let probe_context = task_context(&Arc::new(GreedyMemoryPool::new(usize::MAX)));
    let mut probe =
        unpack_evaluated_series(child.execute(0, Arc::clone(&probe_context)).unwrap(), None)
            .unwrap();
    let mut full_table_bytes = 0usize;
    let mut slice_bytes = 0usize;
    for _ in 0..256 {
        let (series, _) = futures::future::poll_fn(|cx| probe.as_mut().poll_next(cx))
            .await
            .unwrap()
            .unwrap();
        for segment in series.fields.iter().flat_map(|field| field.segments()) {
            if let Some(datatypes::series::samples::DenseSamplesRef::Histogram(histograms)) =
                segment.dense()
            {
                full_table_bytes =
                    full_table_bytes.max(histograms.batch().as_arrow().get_array_memory_size());
                slice_bytes += histogram_table_slice_bytes(histograms.batch()).unwrap();
            }
        }
    }
    // Each histogram row has 48 scalar bytes and 112 list-value bytes (4 custom f64 values,
    // 2 i32 offsets, 2 i32 lengths and 8 f64 buckets), independently of this accounting helper.
    const HISTOGRAM_ROW_PAYLOAD_BYTES: usize = 160;
    let independent_slice_lower_bound = HISTOGRAM_ROW_PAYLOAD_BYTES * 256;
    let independent_slice_upper_bound =
        256 * (std::mem::size_of::<datatypes::series::histogram::HistogramBatch>() + 168 + 7 * 8);
    assert!(
        (independent_slice_lower_bound..=independent_slice_upper_bound).contains(&slice_bytes),
        "measured slice charge {slice_bytes} is outside the independent bounds {independent_slice_lower_bound}..={independent_slice_upper_bound}"
    );
    let per_slice_table_charge = full_table_bytes * 256;
    // Every one of the chunks stands for its series descriptor at least, and that is the only base
    // this budget is built from: one descriptor and one bounded slice charge per physical slice,
    // plus independent per-row/per-fragment bookkeeping workspace. The budget stays below billing
    // the full shared backing table once for every slice.
    let base_floor = 256 * std::mem::size_of::<Series>();
    let budget = base_floor + independent_slice_upper_bound + 512 * 1024;
    assert!(
        budget < base_floor + per_slice_table_charge,
        "slice budget {budget} is below duplicated full-table charge {}",
        base_floor + per_slice_table_charge
    );
    assert!(
        budget > base_floor + independent_slice_lower_bound,
        "finite budget must allow the base chunks and independently bounded histogram payload"
    );
    let pool = Arc::new(GreedyMemoryPool::new(budget));
    let context = task_context(&pool);
    let shared = SharedExecution::start(
        &child,
        Routing::new(1),
        schema(),
        None,
        &context,
        InputRead::Frames,
    )
    .unwrap();
    let (receiver, lease) = SharedExecution::claim(&shared, 0).expect("claim output");
    let mut output = internal_stream(receiver, lease, pool.clone(), 1);
    wait_until("histogram producer queues the whole chain", || {
        producer_stopped(&shared)
    })
    .await;
    assert!(
        pool.reserved() >= base_floor + independent_slice_lower_bound,
        "queued charge {} must include chunk bases and the independently-derived histogram payload bound {}",
        pool.reserved(),
        base_floor + independent_slice_lower_bound
    );
    let mut chunks = Vec::new();
    while let Some(item) = tokio::time::timeout(
        Duration::from_secs(20),
        futures::future::poll_fn(|cx| Pin::new(&mut output).poll_next(cx)),
    )
    .await
    .unwrap()
    {
        chunks.push(item.unwrap());
    }
    assert_eq!(
        1,
        chunks.len(),
        "one owner series spans all physical slices"
    );
    let (series, closed) = evaluated(chunks.remove(0));
    assert!(closed, "the complete owner closes once");
    assert_eq!(256, series.time.len(), "all histogram rows survive merge");
    assert!(matches!(shared.ending(), Ending::Finished));
    assert!(
        pool.reserved() >= base_floor + independent_slice_lower_bound,
        "internal handoff retains payload and histogram slice charges"
    );
    drop(chunks);
    drop(output);
    assert_eq!(
        0,
        pool.reserved(),
        "dropping internal output releases every retained slice charge"
    );
}

#[tokio::test]
async fn histogram_table_memory_is_charged_and_released_with_retained_chain() {
    let metric = labels("histogram");
    let (series, is_last) = histogram_chunk(metric.clone(), 0);
    let child = scripted(vec![vec![Step::Chunk(series, is_last)]]);
    let pool = Arc::new(GreedyMemoryPool::new(usize::MAX));
    let context = task_context(&pool);
    let plan = node(child, 1);
    let mut stream = output(&plan, 0, &context);
    let result = tokio::time::timeout(Duration::from_secs(10), until_end(&mut stream))
        .await
        .expect("histogram output completes");
    assert!(result.1.is_empty());
    assert_eq!(0, pool.reserved(), "success releases queued reservation");

    let (first, _) = histogram_chunk(metric.clone(), 0);
    let mut second = first.clone();
    second.time = TimeAxis::from_grid_spans(
        schema().eval_grid.clone().unwrap(),
        vec![GridSpan::new(1, 1)],
    )
    .expect("second histogram chunk advances on the grid");
    let pool = Arc::new(GreedyMemoryPool::new(usize::MAX));
    let context = task_context(&pool);
    let plan = node(
        scripted(vec![vec![
            Step::Chunk(first.clone(), false),
            Step::Chunk(second.clone(), true),
        ]]),
        1,
    );
    let mut stream = output(&plan, 0, &context);
    let current_execution = execution(&plan);
    wait_until("producer queued both shared-table chunks", || {
        producer_stopped(&current_execution)
    })
    .await;
    let probe_child = scripted(vec![vec![
        Step::Chunk(first.clone(), false),
        Step::Chunk(second.clone(), true),
    ]]);
    let probe_stream = probe_child
        .execute(
            0,
            task_context(&Arc::new(GreedyMemoryPool::new(usize::MAX))),
        )
        .unwrap();
    let mut probe_output = unpack_evaluated_series(probe_stream, None).unwrap();
    let mut decoded_slices = Vec::new();
    for _ in 0..2 {
        let (series, _) = futures::future::poll_fn(|cx| probe_output.as_mut().poll_next(cx))
            .await
            .unwrap()
            .unwrap();
        let histogram_segments = series
            .fields
            .iter()
            .flat_map(|field| field.segments())
            .filter_map(|segment| match segment.dense() {
                Some(datatypes::series::samples::DenseSamplesRef::Histogram(histograms)) => {
                    Some(histograms)
                }
                _ => None,
            })
            .collect::<Vec<_>>();
        assert!(
            !histogram_segments.is_empty(),
            "decoded chunk contains histogram segments"
        );
        decoded_slices.push(
            histogram_segments
                .iter()
                .map(|histograms| histogram_table_slice_bytes(histograms.batch()).unwrap())
                .sum::<usize>(),
        );
    }
    // The two chunks index the one shared table, so both reference the same slice of it. What the
    // read holds for them has to cover that payload twice over, and no more than the two series
    // descriptors and the control state beside it.
    assert_eq!(decoded_slices[0], decoded_slices[1]);
    let table_payload = 2 * decoded_slices[0];
    let ceiling = table_payload + 2 * std::mem::size_of::<Series>() + 1024;
    drop(probe_output);
    assert!(
        pool.reserved() >= table_payload,
        "reservation {} does not cover the {table_payload} bytes of the shared table both chunks \
         index",
        pool.reserved()
    );
    assert!(
        pool.reserved() <= ceiling,
        "reservation {} is past the {ceiling} bytes of table slices, descriptors and control state \
         the two chunks hold",
        pool.reserved()
    );
    let first = futures::future::poll_fn(|cx| stream.as_mut().poll_next(cx))
        .await
        .unwrap()
        .unwrap();
    drop(first);
    drop(stream);
    drop(plan);
    assert_eq!(
        0,
        pool.reserved(),
        "dropping internal output releases all shared-table reservations"
    );

    let (many, _) = histogram_rows_chunk(labels("histogram-many"), 0, 256);
    let probe_child = scripted(vec![vec![Step::Chunk(many.clone(), true)]]);
    let probe_context = task_context(&Arc::new(GreedyMemoryPool::new(usize::MAX)));
    let decoded = unpack_evaluated_series(
        probe_child.execute(0, Arc::clone(&probe_context)).unwrap(),
        None,
    );
    let mut probe = decoded.unwrap();
    let (decoded, _) = futures::future::poll_fn(|cx| probe.as_mut().poll_next(cx))
        .await
        .unwrap()
        .unwrap();
    let table_cost = decoded
        .fields
        .iter()
        .flat_map(|field| field.segments())
        .map(|segment| match segment.dense() {
            Some(datatypes::series::samples::DenseSamplesRef::Histogram(histograms)) => {
                histogram_table_slice_bytes(histograms.batch()).unwrap()
            }
            _ => 0,
        })
        .sum::<usize>();
    // A pool with room for the table's slice alone: the chunk that indexes it needs its own
    // descriptor and rows on top of that, so it is refused and leaves nothing behind.
    let pool = Arc::new(GreedyMemoryPool::new(table_cost));
    let context = task_context(&pool);
    let plan = node(scripted(vec![vec![Step::Chunk(many, true)]]), 1);
    let mut stream = output(&plan, 0, &context);
    let (_, errors) = tokio::time::timeout(Duration::from_secs(10), until_end(&mut stream))
        .await
        .unwrap();
    assert_eq!(1, errors.len(), "underbudget histogram slice is refused");
    assert_eq!(0, pool.reserved(), "refusal releases slice charge");
}

/// A chain is buffered whole before it is routed, so an open chain is charged as it grows. One that
/// outgrows the pool ends every stream with the refusal, cancels the parked peer and releases what it
/// held. The pool is sized in `Series` descriptors, one per chunk, so the bound does not depend on the
/// figure the read charges.
#[tokio::test]
async fn a_chain_that_outgrows_the_pool_ends_every_output_and_releases_it() {
    const CHUNKS: usize = 8;
    let shared = labels("web-1");
    // One open chain: every chunk continues the series and none of them closes it, so the read goes on
    // reading until the pool refuses to hold more of it.
    let steps = (0..CHUNKS)
        .map(|index| Step::chunk(chunk(shared.clone(), index, 1, false)))
        .collect::<Vec<_>>();
    // Every chunk of the chain stands for its series descriptor at least, and the pool below holds
    // four of those and no more. The probe is here for the shape of the stream it proves -- one chunk
    // per poll -- not for how much one chunk costs.
    let per_chunk = std::mem::size_of::<Series>();
    {
        let probe = fragile(
            vec![Behaviour::OneAtATime(vec![
                Step::chunk(chunk(shared.clone(), 0, 1, false)),
                Step::chunk(chunk(shared.clone(), 1, 1, true)),
            ])],
            Arc::new(Switch::default()),
        );
        let probe_context = unbounded_context();
        let mut probe_chunks = unpack_evaluated_series(
            probe
                .plan
                .execute(0, Arc::clone(&probe_context))
                .expect("the probe partition executes"),
            None,
        )
        .expect("the probe declares an evaluated frame");
        let (chunks, errors) =
            tokio::time::timeout(Duration::from_secs(10), until_end(&mut probe_chunks))
                .await
                .expect("the probe chain ends, so its stream ends");
        assert!(
            errors.is_empty(),
            "the probe chain is a whole one, so nothing about it fails: {errors:?}"
        );
        assert_eq!(
            2,
            chunks.len(),
            "one chunk per poll is what keeps the frame boundary from coalescing two chunks into one"
        );
    };
    let pool_size = per_chunk * (CHUNKS / 2);
    assert!(
        per_chunk >= 1 && pool_size < per_chunk * CHUNKS,
        "the pool has to hold at least one chunk and fewer than all of them, or this test refuses \
         nothing: {pool_size} bytes against {per_chunk} per chunk"
    );
    let pool = Arc::new(GreedyMemoryPool::new(pool_size));
    let context = task_context(&pool);
    let child = fragile(
        vec![Behaviour::OneAtATime(steps), Behaviour::Parked],
        Arc::new(Switch::default()),
    );
    let plan = node(child.plan, 2);

    let outputs = tokio::time::timeout(
        Duration::from_secs(10),
        every_output_until_end(&plan, &context),
    )
    .await
    .expect("a reservation that is refused ends the read instead of growing past the pool");
    for (partition, (chunks, errors)) in outputs.iter().enumerate() {
        assert!(
            chunks.is_empty(),
            "output partition {partition} was given the first {n} chunks of a chain that was never \
             routed",
            n = chunks.len()
        );
        assert_eq!(
            1,
            errors.len(),
            "output partition {partition} reports the refusal once: {errors:?}"
        );
        assert!(
            errors[0].contains("Failed to allocate additional"),
            "output partition {partition} ended with {} rather than the refusal",
            errors[0]
        );
    }
    wait_until("the parked partition's child is dropped", || {
        child.dropped[1].load(Ordering::SeqCst) == 1
    })
    .await;
    let execution = execution(&plan);
    wait_until("the read's tasks are gone", || producer_stopped(&execution)).await;
    wait_until("what the refused chain reserved is released", || {
        pool.reserved() == 0
    })
    .await;
}

#[tokio::test]
async fn dropping_a_raw_open_chain_cancels_and_releases_its_reservation() {
    let switch = Arc::new(Switch::default());
    // One open chunk, so the drop always lands while the producer is parked at EOF.
    let child = raw_scripted(vec![RawPartition::open_until(
        vec![raw_chunk(
            "k",
            Some(raw_metric("a")),
            &[1],
            vec![Some(1.0)],
            false,
        )],
        &switch,
    )]);
    let plan = raw_node(child, 1);
    let pool = Arc::new(GreedyMemoryPool::new(8 << 20));
    let context = task_context(&pool);
    let frames = plan.execute(0, Arc::clone(&context)).unwrap();
    let stream = unpack_raw_series(frames, Some(raw_schema())).unwrap();
    wait_until("raw open chain is reserved", || pool.reserved() > 0).await;
    drop(stream);
    wait_until(
        "dropping the raw stream cancels the open-chain read",
        || producer_stopped(&execution(&plan)),
    )
    .await;
    assert_eq!(0, pool.reserved());
}

#[tokio::test]
async fn raw_chain_pool_refusal_releases_partial_reservation() {
    let first = raw_chunk("k", Some(raw_metric("a")), &[1], vec![Some(1.0)], false);
    let second = raw_chunk("k", Some(raw_metric("a")), &[2], vec![Some(2.0)], false);
    // Measure what the first chunk reserves in this exact path, then leave no room for a second.
    let probe_pool = Arc::new(GreedyMemoryPool::new(8 << 20));
    let probe_switch = Arc::new(Switch::default());
    let probe_plan = raw_node(
        raw_scripted(vec![RawPartition::open_until(
            vec![first.clone()],
            &probe_switch,
        )]),
        1,
    );
    let probe_context = task_context(&probe_pool);
    let probe_frames = probe_plan.execute(0, Arc::clone(&probe_context)).unwrap();
    let probe_stream = unpack_raw_series(probe_frames, Some(raw_schema())).unwrap();
    wait_until("probe raw chunk is reserved", || probe_pool.reserved() > 0).await;
    let budget = probe_pool.reserved();
    drop(probe_stream);
    probe_switch.open();
    let pool = Arc::new(GreedyMemoryPool::new(budget));
    let child = raw_scripted(vec![RawPartition::new(vec![first, second])]);
    let plan = raw_node(child, 1);
    let context = task_context(&pool);
    let (_, error) = tokio::time::timeout(Duration::from_secs(10), drain_raw(&plan, &context))
        .await
        .expect("raw pool refusal terminates the execution");
    assert!(
        error.is_some(),
        "second chunk must be refused after first reservation"
    );
    assert_eq!(0, pool.reserved());
}

#[tokio::test]
async fn raw_matching_routing_groups_by_match_key() {
    let with_zone = |zone: &str| {
        SeriesLabels::try_new(
            Some(Arc::from("m")),
            vec![
                Label {
                    name: Arc::from("host"),
                    value: Arc::from("h"),
                },
                Label {
                    name: Arc::from("zone"),
                    value: Arc::from(zone),
                },
            ],
        )
        .expect("legal labels")
    };
    let child = raw_scripted(vec![
        RawPartition::new(vec![raw_chunk(
            "ka",
            Some(with_zone("a")),
            &[1],
            vec![Some(1.0)],
            true,
        )]),
        RawPartition::new(vec![raw_chunk(
            "kb",
            Some(with_zone("b")),
            &[1],
            vec![Some(2.0)],
            true,
        )]),
    ]);
    let plan = Arc::new(
        raw_node_with_routing(
            child,
            3,
            SeriesRouting::Matching(MatchingLabels::On(vec![Arc::from("host")])),
        )
        .expect("raw matching routing is accepted"),
    );
    let context = task_context(&Arc::new(GreedyMemoryPool::new(8 << 20)));
    let matching = Routing::with_policy(
        3,
        SeriesRouting::Matching(MatchingLabels::On(vec![Arc::from("host")])),
    );
    let primary = Routing::with_policy(3, SeriesRouting::RawPrimaryKey);
    let expected_owner = matching.output_labels(&with_zone("a"));
    // Both match keys have host=h, while the primary keys ka/kb route separately. Comparing
    // to the positive match-key owner therefore fails if this accidentally routes by primary key.
    assert_eq!(expected_owner, matching.output_labels(&with_zone("b")));
    assert_ne!(expected_owner, primary.output_key(b"ka"));
    assert_ne!(expected_owner, primary.output_key(b"kb"));
    let mut owner = None;
    let mut identities = std::collections::HashSet::new();
    for output in 0..plan.outputs() {
        let frames = plan
            .execute(output, Arc::clone(&context))
            .expect("output exists");
        let mut stream = unpack_raw_series(frames, Some(raw_schema())).expect("frame decodes");
        while let Some(chunk) = stream.next().await {
            let chunk = chunk.expect("matching-routed raw stream succeeds");
            identities.insert(chunk.identity.primary_key().unwrap().as_slice().to_vec());
            if !chunk.is_last {
                continue;
            }
            if [b"ka".to_vec(), b"kb".to_vec()]
                .contains(&chunk.identity.primary_key().unwrap().as_slice().to_vec())
            {
                assert_eq!(
                    output, expected_owner,
                    "identity must use its match-key owner"
                );
                assert!(
                    owner
                        .replace(output)
                        .is_none_or(|previous| previous == output),
                    "both match-key identities share an output partition"
                );
            }
        }
    }
    assert_eq!(
        identities,
        [b"ka".to_vec(), b"kb".to_vec()].into_iter().collect()
    );
    assert!(
        owner.is_some(),
        "both identities were published by their common owner"
    );
}

#[test]
fn raw_canonical_labels_routing_is_refused() {
    let child = raw_scripted(vec![RawPartition::new(vec![])]);
    let error = raw_node_with_routing(child, 1, SeriesRouting::CanonicalLabels)
        .expect_err("raw canonical labels routing must remain unsupported");
    assert!(error.to_string().contains("cannot use CanonicalLabels"));
}

#[tokio::test]
async fn raw_identity_publishes_once_every_input_contributed() {
    let switch = Arc::new(Switch::default());
    let child = raw_scripted(vec![
        RawPartition::new(vec![raw_chunk(
            "k",
            Some(raw_metric("a")),
            &[1, 3],
            vec![Some(1.0), Some(3.0)],
            true,
        )]),
        RawPartition::open_until(
            vec![raw_chunk(
                "k",
                Some(raw_metric("a")),
                &[2, 4],
                vec![Some(2.0), Some(4.0)],
                true,
            )],
            &switch,
        ),
    ]);
    let plan = raw_node(child, 1);
    let context = task_context(&Arc::new(GreedyMemoryPool::new(8 << 20)));
    let frames = plan.execute(0, context).expect("partition 0 exists");
    let mut stream = unpack_raw_series(frames, Some(raw_schema())).expect("the frame decodes");
    let mut chunks = Vec::new();
    while let Some(item) = tokio::time::timeout(Duration::from_secs(2), stream.next())
        .await
        .expect("published while EOF gate remains closed")
    {
        chunks.push(item.expect("raw merge succeeds"));
        if chunks.last().is_some_and(|chunk| chunk.is_last) {
            break;
        }
    }
    let timestamps: Vec<i64> = chunks
        .iter()
        .flat_map(|chunk| chunk.time.as_buffer().iter().copied())
        .collect();
    assert_eq!(timestamps, [1, 2, 3, 4]);
    assert!(chunks.last().is_some_and(|chunk| chunk.is_last));
    switch.open();
}

#[tokio::test]
async fn raw_identity_waits_for_an_input_that_has_not_contributed() {
    let switch = Arc::new(Switch::default());
    let child = raw_scripted(vec![
        RawPartition::new(vec![raw_chunk(
            "k",
            Some(raw_metric("a")),
            &[1, 3],
            vec![Some(1.0), Some(3.0)],
            true,
        )]),
        RawPartition::held_by(
            vec![raw_chunk(
                "k",
                Some(raw_metric("a")),
                &[2, 4],
                vec![Some(2.0), Some(4.0)],
                true,
            )],
            &switch,
        ),
    ]);
    let plan = raw_node(child, 1);
    let context = task_context(&Arc::new(GreedyMemoryPool::new(8 << 20)));
    let frames = plan.execute(0, context).expect("partition 0 exists");
    let mut stream = unpack_raw_series(frames, Some(raw_schema())).expect("the frame decodes");
    assert!(
        tokio::time::timeout(Duration::from_millis(200), stream.next())
            .await
            .is_err()
    );
    switch.open();
    let chunks: Vec<_> = stream.try_collect().await.expect("raw merge succeeds");
    let timestamps: Vec<i64> = chunks
        .iter()
        .flat_map(|chunk| chunk.time.as_buffer().iter().copied())
        .collect();
    assert_eq!(timestamps, [1, 2, 3, 4]);
    assert!(chunks.last().is_some_and(|chunk| chunk.is_last));
}

/// Chunks decoded from one frame batch share its Arrow buffers, so charging each chunk the whole
/// allocation would charge the batch's timestamps once per chunk.
///
/// A second input that stays open and contributes nothing holds every group unpublished, which is
/// what keeps the charges of the first input's chunks alive to be measured.
#[tokio::test]
async fn raw_chunks_of_one_batch_are_charged_their_own_slice() {
    const SERIES: usize = 64;
    const ROWS: usize = 64;
    let switch = Arc::new(Switch::default());
    let child = raw_scripted(vec![
        RawPartition::new(
            (0..SERIES)
                .map(|series| {
                    let times: Vec<i64> = (0..ROWS as i64)
                        .map(|row| series as i64 * 1000 + row)
                        .collect();
                    let values: Vec<Option<f64>> = (0..ROWS).map(|row| Some(row as f64)).collect();
                    raw_chunk(
                        &format!("k{series}"),
                        Some(raw_metric("a")),
                        &times,
                        values,
                        true,
                    )
                })
                .collect(),
        ),
        RawPartition::open_until(Vec::new(), &switch),
    ]);
    let plan = raw_node(child, 1);
    let pool = Arc::new(GreedyMemoryPool::new(64 << 20));
    let context = task_context(&pool);
    let mut frames = plan
        .execute(0, Arc::clone(&context))
        .expect("partition 0 exists");
    // Everything the first input has is delivered; the second input has contributed nothing, so no
    // group is publishable and every chunk charge of the first input is still held.
    //
    // Wait for the first charge before sampling: under load the input task may not have run yet,
    // and a fixed number of idle ticks would then measure nothing.
    wait_until("the first chunk is charged", || pool.reserved() > 0).await;
    // Keep the largest charge seen while the rest of the partition is routed, so a charge that
    // grows per chunk is measured rather than missed.
    let mut peak = 0usize;
    let mut idle = 0usize;
    while idle < 100 {
        let state = futures::future::poll_fn(|cx| Poll::Ready(frames.as_mut().poll_next(cx))).await;
        peak = peak.max(pool.reserved());
        match state {
            Poll::Ready(Some(Ok(_))) => idle = 0,
            Poll::Ready(Some(Err(error))) => panic!("the raw read failed: {error}"),
            Poll::Ready(None) => panic!("the read ended before the gated input was opened"),
            Poll::Pending => idle += 1,
        }
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    switch.open();
    drop(frames);
    // The timestamps of every chunk in the batch come from one buffer of at most SERIES * ROWS
    // values. Charging that buffer per chunk would retain about SERIES times its size.
    let batch_timestamps = SERIES * ROWS * std::mem::size_of::<i64>();
    assert!(
        peak < SERIES * batch_timestamps / 2,
        "peak {peak} must stay well below the {SERIES}x over-charge of {batch_timestamps} bytes"
    );
}

/// A histogram field is an index array naming rows of a shared table. A query over few distinct
/// histograms holds mostly indices, and those are charged alongside the table rather than instead
/// of it.
#[tokio::test]
async fn raw_histogram_index_arrays_are_charged() {
    const ROWS: usize = 4096;
    let side = BucketSideView {
        span_offsets: &[],
        span_lengths: &[],
        buckets: &[],
    };
    let mut builder = HistogramBatchBuilder::new();
    builder
        .push(HistogramView {
            schema: 1,
            zero_threshold: 0.5,
            sum: 1.0,
            count: 1.0,
            zero_count: 0.0,
            reset_hint: CounterResetHint::Unknown,
            start_timestamp: None,
            custom_values: &[],
            positive: side,
            negative: side,
        })
        .expect("one histogram row");
    // Every position names the same row, so the table stays small while the index array grows with
    // the number of samples.
    let samples = Samples::try_from_histogram(
        UInt32Array::from(vec![Some(0u32); ROWS]),
        builder.finish().expect("the table is built"),
    )
    .expect("one row is referenced by every position");
    let chunk = RawSeriesChunk::try_new(
        &raw_schema(),
        Buffer::from_slice_ref(b"k"),
        Some(raw_metric("a")),
        RawTimestamps::try_new(ScalarBuffer::from((0..ROWS as i64).collect::<Vec<_>>()))
            .expect("ascending timestamps"),
        SeriesFields::try_from_vec(vec![samples]).expect("one sample per timestamp"),
        true,
    )
    .expect("one series' samples are a legal raw chunk");
    let switch = Arc::new(Switch::default());
    let child = raw_scripted(vec![
        RawPartition::new(vec![chunk]),
        // An input that has contributed nothing keeps the group unpublished, which is what holds
        // the first input's charges alive to be measured.
        RawPartition::open_until(Vec::new(), &switch),
    ]);
    let plan = raw_node(child, 1);
    let pool = Arc::new(GreedyMemoryPool::new(64 << 20));
    let context = task_context(&pool);
    let frames = plan
        .execute(0, Arc::clone(&context))
        .expect("partition 0 exists");
    // The chunk is charged as the input task routes it, which happens without this stream being
    // polled; wait for the charge instead of sampling it for a fixed number of ticks.
    wait_until("the routed chunk is charged", || pool.reserved() > 0).await;
    let peak = pool.reserved();
    switch.open();
    drop(frames);
    let timestamps = ROWS * std::mem::size_of::<i64>();
    let indices = ROWS * std::mem::size_of::<u32>();
    assert!(
        peak >= timestamps + indices,
        "peak {peak} must cover the {timestamps} timestamp bytes and the {indices} index bytes"
    );
}

/// A key-then-time frame promises its keys arrive in order, so an identity whose inputs have all
/// contributed is published without waiting for any of them to end.
#[tokio::test]
async fn an_ordered_frame_publishes_a_key_its_inputs_have_passed() {
    let switch = Arc::new(Switch::default());
    let child = raw_scripted_with_ordering(
        vec![
            RawPartition::new(vec![
                raw_chunk("a", Some(raw_metric("a")), &[1], vec![Some(1.0)], true),
                raw_chunk("b", Some(raw_metric("b")), &[1], vec![Some(2.0)], true),
            ]),
            // Contributes `a` and then stays open: `a` is complete, and nothing has been seen past
            // `b`, so `b` waits.
            RawPartition::open_until(
                vec![raw_chunk(
                    "a",
                    Some(raw_metric("a")),
                    &[3],
                    vec![Some(3.0)],
                    true,
                )],
                &switch,
            ),
        ],
        SeriesOrdering::KeyThenTime,
    );
    let plan = raw_node(child, 1);
    let pool = Arc::new(GreedyMemoryPool::new(8 << 20));
    let context = task_context(&pool);
    let frames = plan
        .execute(0, Arc::clone(&context))
        .expect("partition exists");
    let mut stream = unpack_raw_series(frames, Some(raw_schema())).expect("frame decodes");
    // A frame may split one identity's rows across chunks, so read until `a` closes.
    let mut rows = std::collections::BTreeMap::<Vec<u8>, Vec<i64>>::new();
    let mut closed = std::collections::HashSet::new();
    while !closed.contains(b"a".as_slice()) {
        let chunk = tokio::time::timeout(Duration::from_secs(2), stream.next())
            .await
            .expect("`a` publishes without EOF")
            .expect("`a` arrives")
            .expect("valid frame");
        rows.entry(chunk.identity.primary_key().unwrap().to_vec())
            .or_default()
            .extend(chunk.time.as_buffer().iter().copied());
        if chunk.is_last {
            closed.insert(chunk.identity.primary_key().unwrap().to_vec());
        }
    }
    assert_eq!(
        vec![1, 3],
        rows[b"a".as_slice()],
        "both inputs' samples are merged and `a` closed without any input ending"
    );
    assert!(
        !rows.contains_key(b"b".as_slice()),
        "`b` waits: no input has been seen past it and none has ended"
    );
    switch.open();
    while stream.next().await.is_some() {}
}

/// A watermark lets `a` publish after another input has passed it, without that input ending.
#[tokio::test]
async fn an_ordered_watermark_lets_an_identity_publish_without_input_eof() {
    let switch = Arc::new(Switch::default());
    let child = raw_scripted_with_ordering(
        vec![
            RawPartition::new(vec![raw_chunk(
                "a",
                Some(raw_metric("a")),
                &[1],
                vec![Some(1.0)],
                true,
            )]),
            // Delivers `b`, which proves this input passed `a`, then stays open so neither input
            // ends before `a` is published.
            RawPartition::open_until(
                vec![raw_chunk(
                    "b",
                    Some(raw_metric("b")),
                    &[2],
                    vec![Some(2.0)],
                    true,
                )],
                &switch,
            ),
        ],
        SeriesOrdering::KeyThenTime,
    );
    let plan = raw_node(child, 1);
    let pool = Arc::new(GreedyMemoryPool::new(8 << 20));
    let context = task_context(&pool);
    let frames = plan
        .execute(0, Arc::clone(&context))
        .expect("partition exists");
    let mut stream = unpack_raw_series(frames, Some(raw_schema())).expect("frame decodes");
    let first = tokio::time::timeout(Duration::from_secs(2), stream.next())
        .await
        .expect("`a` publishes although no input ended")
        .expect("`a` arrives")
        .expect("valid frame");
    assert_eq!(b"a", first.identity.primary_key().unwrap().as_slice());
    switch.open();
    while stream.next().await.is_some() {}
}

/// Without a watermark from the silent input, `a` is not safe to publish until that input ends.
#[tokio::test]
async fn an_ordered_identity_waits_for_an_input_that_has_not_passed_the_key() {
    let switch = Arc::new(Switch::default());
    let child = raw_scripted_with_ordering(
        vec![
            RawPartition::new(vec![raw_chunk(
                "a",
                Some(raw_metric("a")),
                &[1],
                vec![Some(1.0)],
                true,
            )]),
            RawPartition::held_by(Vec::new(), &switch),
        ],
        SeriesOrdering::KeyThenTime,
    );
    let plan = raw_node(child, 1);
    let context = task_context(&Arc::new(GreedyMemoryPool::new(8 << 20)));
    let frames = plan
        .execute(0, Arc::clone(&context))
        .expect("partition exists");
    let mut stream = unpack_raw_series(frames, Some(raw_schema())).expect("frame decodes");
    // The bounded wait itself is the assertion: a publication here would mean the silent input
    // was incorrectly treated as having passed `a` (or ended).
    assert!(
        tokio::time::timeout(Duration::from_millis(100), stream.next())
            .await
            .is_err(),
        "`a` stays held while another input is silent and open"
    );
    switch.open();
    let chunk = tokio::time::timeout(Duration::from_secs(2), stream.next())
        .await
        .expect("the opened input lets the output proceed")
        .expect("`a` publishes")
        .expect("valid frame");
    assert_eq!(b"a", chunk.identity.primary_key().unwrap().as_slice());
    assert!(chunk.is_last);
}

#[tokio::test]
async fn raw_identity_groups_by_primary_key_not_labels() {
    let child = raw_scripted(vec![
        RawPartition::new(vec![raw_chunk(
            "k1",
            Some(raw_metric("a")),
            &[1],
            vec![Some(1.0)],
            true,
        )]),
        RawPartition::new(vec![raw_chunk(
            "k2",
            Some(raw_metric("a")),
            &[2],
            vec![Some(2.0)],
            true,
        )]),
    ]);
    let plan = raw_node(child, 1);
    let pool = Arc::new(GreedyMemoryPool::new(8 << 20));
    let context = task_context(&pool);
    let (chunks, error) = drain_raw(&plan, &context).await;
    assert!(
        error.is_none(),
        "different keys with identical labels merge independently"
    );
    let keys: std::collections::HashSet<Vec<u8>> = chunks
        .iter()
        .map(|chunk| chunk.identity.primary_key().unwrap().as_slice().to_vec())
        .collect();
    assert_eq!(chunks.len(), 2, "one chunk is emitted per primary key");
    assert_eq!(keys, [b"k1".to_vec(), b"k2".to_vec()].into_iter().collect());
}

#[test]
fn metric_collision_releases_discarded_chunks_and_counts_rows() {
    use datatypes::series::raw::MetricSeriesId;
    let pool = Arc::new(GreedyMemoryPool::new(1024));
    let context = task_context(&pool);
    let reserve = || MemoryConsumer::new("raw").register(&context.runtime_env().memory_pool);
    let a = raw_chunk("k", Some(raw_metric("a")), &[1], vec![Some(1.0)], true);
    let b = raw_chunk(
        "k",
        Some(raw_metric("b")),
        &[1, 2, 3],
        vec![Some(2.0); 3],
        true,
    );
    let c = raw_chunk("k", Some(raw_metric("a")), &[4], vec![Some(4.0)], true);
    for (chunks, kept, dropped) in [
        (vec![a.clone(), b.clone(), c.clone()], "a", 3),
        (vec![b, a.clone(), c.clone()], "b", 2),
        (vec![a, c], "a", 0),
    ] {
        let mut group = PendingGroup {
            fragments: vec![],
            raw_chunks: vec![],
            charges: vec![],
            received: vec![],
            metadata: reserve(),
        };
        let counter = &crate::metrics::TSID_COLLISION_SAMPLES_DROPPED;
        let before = counter.get();
        for mut chunk in chunks {
            chunk.identity = SeriesIdentity::Metric(MetricSeriesId {
                table_id: 42,
                tsid: 7,
            });
            let charge = reserve();
            charge.try_grow(1).unwrap();
            group.push_raw(chunk, charge, false);
        }
        assert_eq!(counter.get() - before, dropped);
        assert_eq!(group.raw_chunks.len(), if kept == "a" { 2 } else { 1 });
        assert_eq!(pool.reserved(), group.raw_chunks.len());
        assert!(
            group
                .raw_chunks
                .iter()
                .all(|chunk| chunk.metric == Some(raw_metric(kept)))
        );
    }
}

#[tokio::test]
async fn raw_pieces_of_one_key_must_agree_on_labels() {
    let child = raw_scripted(vec![
        RawPartition::new(vec![raw_chunk(
            "k",
            Some(raw_metric("a")),
            &[1],
            vec![Some(1.0)],
            true,
        )]),
        RawPartition::new(vec![raw_chunk(
            "k",
            Some(raw_metric("b")),
            &[2],
            vec![Some(2.0)],
            true,
        )]),
    ]);
    let plan = raw_node(child, 1);
    let pool = Arc::new(GreedyMemoryPool::new(8 << 20));
    let context = task_context(&pool);
    let (_, error) = drain_raw(&plan, &context).await;
    let error = error.expect("label disagreement is surfaced");
    assert!(
        error
            .to_string()
            .contains("raw identity chunks have different or missing labels")
    );
}

#[tokio::test]
async fn a_raw_merge_conflict_fails_the_execution() {
    let child = raw_scripted(vec![
        RawPartition::new(vec![raw_chunk(
            "k",
            Some(raw_metric("a")),
            &[1],
            vec![Some(1.0)],
            true,
        )]),
        RawPartition::new(vec![raw_chunk(
            "k",
            Some(raw_metric("a")),
            &[1],
            vec![Some(2.0)],
            true,
        )]),
    ]);
    let plan = raw_node(child, 1);
    let pool = Arc::new(GreedyMemoryPool::new(8 << 20));
    let context = task_context(&pool);
    let (_, error) = drain_raw(&plan, &context).await;
    let error = error.expect("conflicting duplicate samples fail the execution");
    assert!(
        error
            .to_string()
            .contains("has two different samples at timestamp 1 ms")
    );
}

/// A one-output region exit hands the Final router one packed batch containing several group
/// labels. Each row must be dispatched by its own key, not by the first label in the batch.
#[tokio::test]
async fn histogram_state_router_dispatches_each_row_of_a_packed_batch() {
    let series = schema();
    let wire = Arc::new(AggregateStateSchema::try_new(AggregateStateKind::Group, vec![]).unwrap());
    let policy = SeriesRouting::CanonicalLabelsExcept(
        ["le", "__name__", "__type__", "__unit__"]
            .into_iter()
            .map(Arc::from)
            .collect::<Vec<_>>()
            .into(),
    );
    let routing = Routing::with_policy(8, policy.clone());
    let group = |job: &str, le: &str| {
        SeriesLabels::try_new(
            None,
            vec![
                Label {
                    name: Arc::from("job"),
                    value: Arc::from(job),
                },
                Label {
                    name: Arc::from("le"),
                    value: Arc::from(le),
                },
            ],
        )
        .unwrap()
    };
    let first = group("api", "1");
    let other_job = (0..100)
        .map(|index| format!("other-{index}"))
        .find(|job| routing.output_labels(&group(job, "1")) != routing.output_labels(&first))
        .unwrap();
    let groups = [
        first,
        group("api", "+Inf"),
        group(&other_job, "1"),
        group(&other_job, "+Inf"),
    ];
    let input = groups
        .iter()
        .cloned()
        .map(|metric| {
            Ok((
                StateSeries {
                    metric,
                    time: TimeAxis::from_grid_spans(
                        series.eval_grid.clone().unwrap(),
                        vec![GridSpan::new(0, 1)],
                    )
                    .unwrap(),
                    states: vec![vec![None]],
                },
                true,
            ))
        })
        .collect::<Vec<_>>();
    let mut packed = common_query::series_frame::pack_aggregate_state(
        Box::pin(futures::stream::iter(input)),
        Arc::clone(&wire),
        Arc::clone(&series),
    )
    .unwrap();
    let batch = packed.next().await.unwrap().unwrap();
    assert_eq!(
        batch.num_rows(),
        groups.len(),
        "fixture must be one multi-row packed batch"
    );
    let child =
        MemorySourceConfig::try_new_exec(&[vec![batch.clone()]], batch.schema(), None).unwrap();
    let region = Arc::new(SeriesRepartitionExec::try_new(child, 1).unwrap());
    let final_router =
        Arc::new(SeriesRepartitionExec::try_new_with_routing(region, 8, policy).unwrap());
    let context = task_context(&Arc::new(GreedyMemoryPool::new(8 << 20)));
    let outputs = futures::future::join_all((0..8).map(|partition| {
        let router = Arc::clone(&final_router);
        let context = Arc::clone(&context);
        async move {
            router
                .execute(partition, context)
                .unwrap()
                .try_collect::<Vec<_>>()
                .await
                .unwrap()
        }
    }))
    .await;
    let decoder =
        SeriesFrameDecoder::try_new_aggregate_state(&wire, &series, FrameLabelMode::Explicit)
            .unwrap();
    let mut seen = 0;
    for (partition, batches) in outputs.into_iter().enumerate() {
        for batch in batches {
            for metric in decoder.decode_aggregate_state_labels(&batch).unwrap() {
                assert_eq!(partition, routing.output_labels(&metric));
                seen += 1;
            }
        }
    }
    assert_eq!(seen, groups.len());
}

/// The child is asked for its chunks when the consumer reads chunks, and for its frames when not.
///
/// The two readings describe one publication, so nothing outside this node can tell them apart - but
/// the state content can, because a handed group and a decoded batch are different queue items. The
/// child here is a router over state frames, which is the one shape that answers both ways.
#[tokio::test]
async fn the_child_is_read_the_way_the_consumer_reads_this_node() {
    let grid = Arc::new(
        EvalGrid::try_new(GridSpec::try_new(GRID_START, GRID_STEP, GRID_LEN).unwrap()).unwrap(),
    );
    let series = Arc::new(SeriesSchema {
        fields: Arc::from([FieldSpec {
            name: Arc::from("value"),
        }]),
        eval_grid: Some(grid),
    });
    let wire = Arc::new(
        datatypes::series::aggregate_state::AggregateStateSchema::try_new(
            AggregateStateKind::Sum,
            vec![StateComponent::Value, StateComponent::Compensation],
        )
        .unwrap(),
    );
    let rows = (0..2)
        .map(|position| {
            (
                StateSeries {
                    metric: labels("handed-state"),
                    time: TimeAxis::from_grid_spans(
                        series.eval_grid.clone().unwrap(),
                        vec![GridSpan::new(position, 1)],
                    )
                    .unwrap(),
                    states: vec![vec![Some(StatePayload::Float(AggregateStateValues {
                        value: position as f64,
                        mean: position as f64,
                        compensation: 0.0,
                        count: 1.0,
                        incremental_mean: false,
                    }))]],
                },
                true,
            )
        })
        .collect::<Vec<_>>();
    let mut frames = common_query::series_frame::pack_aggregate_state(
        Box::pin(futures::stream::iter(rows.into_iter().map(Ok))),
        Arc::clone(&wire),
        Arc::clone(&series),
    )
    .unwrap();
    let batch = frames
        .next()
        .await
        .expect("a state batch is emitted")
        .expect("the state batch packs");
    let child_schema = batch.schema();
    let leaf: Arc<dyn ExecutionPlan> =
        MemorySourceConfig::try_new_exec(&[vec![batch]], child_schema, None).unwrap();
    // A router over the frames answers both ways: chunks for a consumer that reads them, frames for
    // one that does not. One claim per instance, so each reading gets its own child.
    let child = || {
        Arc::new(
            SeriesRepartitionExec::try_new(Arc::clone(&leaf), 2).expect("a state frame routes"),
        ) as Arc<dyn ExecutionPlan>
    };
    let context = task_context(&Arc::new(GreedyMemoryPool::new(usize::MAX)));

    let chunks = child();
    let handed = routed_input(
        &chunks,
        series_execution_plan(chunks.as_ref()),
        FrameContent::AggregateState,
        &series,
        Some(&wire),
        SeriesOrdering::Contiguous,
        0,
        &context,
    )
    .unwrap();
    assert!(
        matches!(handed, RoutedInput::StateChunks(..)),
        "a chunk read asks the child for its chunks"
    );

    let frames = child();
    let decoded = routed_input(
        &frames,
        None,
        FrameContent::AggregateState,
        &series,
        Some(&wire),
        SeriesOrdering::Contiguous,
        0,
        &context,
    )
    .unwrap();
    assert!(
        matches!(decoded, RoutedInput::State(_, _, _)),
        "a frame read executes the child and decodes it here"
    );
}

/// A nested router's evaluated frame output reads a child that hands chunks over as chunks, not by
/// packing the child's publication into frames and decoding it again.
///
/// The inner router records the way its read was opened: `Chunks` is the direct handover, while
/// the frame path opened it as `Frames`. The output is the series the inner publication carries.
#[tokio::test]
async fn evaluated_frame_output_reads_a_chunk_child_without_packing_frames() {
    let first = labels("evaluated-child-first");
    let second = labels("evaluated-child-second");
    let inner = node(
        scripted(vec![vec![
            Step::chunk(chunk(first.clone(), 0, 2, false)),
            Step::chunk(chunk(first.clone(), 2, 1, true)),
            Step::chunk(chunk(second.clone(), 0, 1, true)),
        ]]),
        1,
    );
    let outer: Arc<dyn ExecutionPlan> = Arc::new(
        SeriesRepartitionExec::try_new(inner.clone(), 1).expect("the evaluated frame routes"),
    );
    let context = SessionContext::default().task_ctx();
    let output = drain(&outer, &context).await;
    let chunks = output
        .into_iter()
        .next()
        .expect("one output")
        .expect("the output decodes");
    assert_output_contract(&chunks, &[(first, vec![0, 1, 2]), (second, vec![0])]);
    assert_eq!(
        InputRead::Chunks,
        execution(&inner).read,
        "the frame output read the child's chunks instead of packing and decoding its frames"
    );
}

#[tokio::test]
async fn evaluated_frame_router_merges_handed_segmented_chunk_with_nulls() {
    use datatypes::series::samples::SampleRef;

    use crate::extension_plan::{FusedOutputFormat, FusedSeries, FusedSeriesBinding};
    use crate::native::plan::{
        BoundInput, BoundVectorOp, NativeExpr, NativeNode, NativeTree, NativeType,
    };
    use crate::select::SortOrder;

    let metric = labels("segmented-handover");
    let series_schema = Arc::new(SeriesSchema {
        fields: Arc::from([
            FieldSpec {
                name: Arc::from("left"),
            },
            FieldSpec {
                name: Arc::from("right"),
            },
        ]),
        eval_grid: Some(grid()),
    });
    let fields = SeriesFields::try_from_vec(vec![
        Samples::try_from_chunks(vec![
            Samples::from_float(Float64Array::from(vec![Some(10.0), None, Some(12.0)])),
            Samples::from_float(Float64Array::from(vec![Some(14.0), Some(15.0), None])),
        ])
        .unwrap(),
        Samples::try_from_chunks(vec![
            Samples::from_float(Float64Array::from(vec![None, None, Some(102.0)])),
            Samples::from_float(Float64Array::from(vec![Some(104.0), None, Some(106.0)])),
        ])
        .unwrap(),
    ])
    .unwrap();
    for field in fields.iter() {
        assert_eq!(
            vec![3, 3],
            field
                .segments()
                .iter()
                .map(Samples::len)
                .collect::<Vec<_>>()
        );
        assert!(field.dense().is_none());
    }
    let time = TimeAxis::from_grid_spans(
        series_schema.eval_grid.clone().unwrap(),
        vec![GridSpan::new(0, 3), GridSpan::new(4, 3)],
    )
    .unwrap();
    let series = Series::try_new(&series_schema, metric.clone(), time, fields).unwrap();
    let child = scripted_with_schema(
        vec![vec![Step::Chunk(series, true)]],
        Arc::clone(&series_schema),
    );
    let output_type = NativeType::Samples(Arc::clone(&series_schema));
    let tree = NativeTree::try_new(NativeNode {
        expr: NativeExpr::Vector {
            input: Box::new(NativeNode {
                expr: NativeExpr::Input(BoundInput {
                    source_index: 0,
                    output: output_type.clone(),
                    ordering: SeriesOrdering::Contiguous,
                    time_unit: Default::default(),
                }),
                output: output_type.clone(),
            }),
            op: BoundVectorOp::Sort(SortOrder::ByLabel(vec![Arc::from("host")])),
        },
        output: output_type,
    })
    .unwrap();
    let frame_schema = FusedSeries::series_frame_schema(&tree).unwrap();
    let fused = FusedSeries::try_new_with_format(
        Arc::from("sort_by_label(segmented, host)"),
        tree,
        FusedSeriesBinding {
            grid: series_schema.eval_grid.clone().unwrap(),
            metric_name: Some(Arc::from("cpu")),
            time_index: "time".into(),
            tags: vec!["host".into()],
        },
        vec![datafusion::logical_expr::LogicalPlan::EmptyRelation(
            datafusion::logical_expr::EmptyRelation {
                produce_one_row: false,
                schema: Arc::new(datafusion::common::DFSchema::try_from(child.schema()).unwrap()),
            },
        )],
        Arc::new(datafusion::common::DFSchema::try_from(frame_schema).unwrap()),
        FusedOutputFormat::SeriesFrame,
    )
    .unwrap()
    .to_execution_plan(vec![(
        child,
        RawLabelSource::Explicit,
        SeriesOrdering::Contiguous,
    )])
    .unwrap();
    let context = SessionContext::default().task_ctx();
    assert!(series_execution_plan(fused.as_ref()).is_some());
    let router = node(fused, 1);
    let chunks = tokio::time::timeout(
        Duration::from_secs(10),
        output(&router, 0, &context).try_collect::<Vec<_>>(),
    )
    .await
    .expect("router frame output ends")
    .expect("router frames decode");
    assert_eq!(InputRead::Frames, execution(&router).read);
    assert_output_contract(&chunks, &[(metric, vec![0, 1, 2, 4, 5, 6])]);
    assert_eq!(
        vec![(vec![0, 1, 2], false), (vec![4, 5, 6], true)],
        chunks
            .iter()
            .map(|(series, is_last)| (
                series
                    .time
                    .positions()
                    .map(|(position, _)| position)
                    .collect::<Vec<_>>(),
                *is_last,
            ))
            .collect::<Vec<_>>()
    );
    let actual = chunks
        .iter()
        .flat_map(|(series, _)| {
            let fields = series.fields.as_slice();
            series.time.positions().map(move |(position, row)| {
                let value = |field: &Samples| match field.sample(row) {
                    SampleRef::Float(value) => Some(value),
                    SampleRef::Missing => None,
                    SampleRef::Histogram(_) => panic!("expected float or null"),
                };
                (position, value(&fields[0]), value(&fields[1]))
            })
        })
        .collect::<Vec<_>>();
    assert_eq!(
        vec![
            (0, Some(10.0), None),
            (1, None, None),
            (2, Some(12.0), Some(102.0)),
            (4, Some(14.0), Some(104.0)),
            (5, Some(15.0), None),
            (6, None, Some(106.0)),
        ],
        actual
    );
}

/// A merged field is charged for every segment it is made of. An inner router folds two pieces of one
/// identity into a field of two dense segments, which has no single dense view. The charge is read
/// after the inner publication is dropped and before the outer queue is consumed, so the pool counts
/// only what the queue holds.
#[tokio::test]
async fn a_merged_field_is_charged_what_the_queue_holds_once_the_merge_charge_is_gone() {
    const SEGMENT: usize = 4096;
    let fragment = |first: i64| {
        let times: Vec<i64> = (0..SEGMENT as i64).map(|row| first + row).collect();
        raw_chunk(
            "k",
            Some(raw_metric("a")),
            &times,
            vec![Some(1.0); SEGMENT],
            true,
        )
    };
    // Two inputs, one closed piece of one identity each: what the inner router folds them into is one
    // chunk whose field is the two segments it was merged from.
    let inner = raw_node(
        raw_scripted(vec![
            RawPartition::new(vec![fragment(0)]),
            RawPartition::new(vec![fragment(SEGMENT as i64)]),
        ]),
        1,
    );
    let pool = Arc::new(GreedyMemoryPool::new(64 << 20));
    let context = task_context(&pool);
    // The inner publication, read the way the outer node reads a child that hands its chunks over.
    let inner: Arc<dyn ExecutionPlan> = inner;
    let hand_over =
        series_execution_plan(inner.as_ref()).expect("a router hands its publication over");
    let RoutedInput::Raw(mut stream) = routed_input(
        &inner,
        Some(hand_over),
        FrameContent::Raw,
        &raw_schema(),
        None,
        SeriesOrdering::Contiguous,
        0,
        &context,
    )
    .expect("the child is read as raw series") else {
        panic!("a raw child is read as a raw series stream");
    };
    // The outer node's own queue: filled by its read, and read by nobody.
    let (sender, mut receiver) = mpsc::unbounded_channel();
    let read_ahead = MemoryConsumer::new("OuterQueue").register(&context.runtime_env().memory_pool);
    let stop = read_chains(&mut stream, 0, &Routing::new(1), &[sender], &read_ahead).await;
    if let Stop::Failed(error) = stop {
        panic!("the inner publication could not be read: {error}");
    }
    // The read is the inner publication's end, so the charge it carried is gone with it; dropping the
    // wrapper says so out loud rather than leaving it to when this function returns.
    drop(stream);
    let queued = pool.reserved();
    // Both fragments, both segments: the merged chunk is two of each.
    let payload = 2 * SEGMENT * std::mem::size_of::<f64>();
    let timestamps = 2 * SEGMENT * std::mem::size_of::<i64>();
    assert!(
        queued >= payload + timestamps,
        "the queue holds {queued} bytes charged for a chunk of at least {} bytes: the merged field \
         is two segments of {payload} bytes and the timestamps beside them are {timestamps}",
        payload + timestamps
    );

    // What was queued is the merged chunk this figure was about, and not one segment of it.
    let Queued::Chain {
        chain: RoutedChain::Raw(chain),
        ..
    } = receiver
        .try_recv()
        .expect("the queue holds the merged chain")
    else {
        panic!("a raw child's chain is queued as raw series");
    };
    assert_eq!(1, chain.len(), "one identity is one chain");
    let (chunk, _charge) = &chain[0];
    let field = chunk.fields.iter().next().expect("the chunk has its field");
    assert_eq!(2, field.segments().len(), "the field is two segments");
    assert!(
        field.dense().is_none(),
        "a field of two segments has no single dense view"
    );

    // And the figure is the queue's to hold: dropping what it queued gives all of it back.
    drop(chain);
    drop(receiver);
    drop(inner);
    assert_eq!(0, pool.reserved(), "the finished read holds nothing");
}

#[test]
fn raw_identity_charges_only_its_slice_and_detaches_owner() {
    let mut chunk = raw_chunk("k", Some(raw_metric("h")), &[1], vec![Some(1.)], true);
    let compact = raw_chunk_slice_bytes(&chunk).unwrap();
    let frame = Buffer::from(vec![b'k'; 64 * 1024]);
    chunk.identity = SeriesIdentity::PrimaryKey(frame.slice_with_length(1024, 1));
    assert_eq!(compact, raw_chunk_slice_bytes(&chunk).unwrap());
    let OwnerKey::Raw(key) = raw_identity(&chunk, false).unwrap() else {
        panic!("expected raw identity")
    };
    assert_eq!(key, chunk.identity);
    assert!(key.retained_bytes() < frame.len());
}

const DEADLINE_HANDOFF_CHARGE: usize = 4 * 1024;

type DeadlineFrames = Pin<Box<PackedHandoffStream>>;
type DeadlineEnding = Arc<Mutex<Ending>>;

fn complete_disjoint_deadline_stream(
    pool: &Arc<GreedyMemoryPool>,
    series_schema: Arc<SeriesSchema>,
) -> (
    mpsc::UnboundedSender<Queued>,
    RepartitionStream,
    DeadlineEnding,
) {
    let pool_dyn = Arc::clone(pool) as Arc<dyn MemoryPool>;
    let ending = Arc::new(Mutex::new(Ending::default()));
    let inputs = Inputs::new(Arc::clone(&ending), 1, Weak::<SharedExecution>::new());
    let (sender, receiver) = mpsc::unbounded_channel();
    let shared = Arc::new(SharedExecution {
        read: InputRead::Frames,
        running: Mutex::new(Running {
            receivers: vec![Some(receiver)],
            inputs: Arc::clone(&inputs),
            claimed: 0,
            remaining: 1,
        }),
        ending: Arc::clone(&ending),
    });
    let (receiver, lease) = SharedExecution::claim(&shared, 0).expect("output claim");
    let stream = RepartitionStream::new(
        receiver,
        lease,
        series_schema,
        &pool_dyn,
        1,
        SeriesOrdering::Contiguous,
        IdentityCompletion::CompleteDisjoint,
        false,
    );
    (sender, stream, ending)
}

/// A deadline-batched complete-disjoint evaluated output fed from a manually queued channel.
fn complete_disjoint_deadline_frames(
    pool: &Arc<GreedyMemoryPool>,
) -> (mpsc::UnboundedSender<Queued>, DeadlineFrames) {
    let series_schema = schema();
    let (sender, stream, _) = complete_disjoint_deadline_stream(pool, Arc::clone(&series_schema));
    let handoff = Arc::clone(&stream.handoff);
    let packed = pack_evaluated_series_with(
        Box::pin(EvaluatedOutputStream {
            inner: Some(Box::pin(stream)),
        }),
        Arc::clone(&series_schema),
        PendingBatching::Deadline,
    )
    .expect("the deadline evaluated output builds");
    let schema = packed.schema();
    let frames = Box::pin(PackedHandoffStream {
        inner: Some(Box::pin(packed)),
        schema,
        handoff,
    });
    (sender, frames)
}

fn raw_complete_disjoint_deadline_frames(
    pool: &Arc<GreedyMemoryPool>,
) -> (
    mpsc::UnboundedSender<Queued>,
    DeadlineFrames,
    DeadlineEnding,
) {
    let series_schema = raw_schema();
    let (sender, stream, ending) =
        complete_disjoint_deadline_stream(pool, Arc::clone(&series_schema));
    let handoff = Arc::clone(&stream.handoff);
    let packed = pack_raw_series_with_buffered(
        Box::pin(RawOutputStream {
            identity: Default::default(),
            inner: Some(Box::pin(stream)),
            schema: series_schema,
            ordering: SeriesOrdering::Contiguous,
        }),
        PendingBatching::Deadline,
    )
    .expect("the deadline raw output builds");
    let schema = packed.schema();
    let frames = Box::pin(PackedHandoffStream {
        inner: Some(Box::pin(packed)),
        schema,
        handoff,
    });
    (sender, frames, ending)
}

async fn queue_deadline_raw_series(
    sender: &mpsc::UnboundedSender<Queued>,
    pool: &Arc<dyn MemoryPool>,
    chunk: RawSeriesChunk,
) -> usize {
    let bytes = raw_chunk_slice_bytes(&chunk).expect("raw charge size");
    let mut stream = futures::stream::iter([Ok(chunk)]);
    let read_ahead = MemoryConsumer::new("frame-batch-raw").register(pool);
    assert!(matches!(
        tokio::task::coop::unconstrained(read_chains(
            &mut stream,
            0,
            &Routing::new(1),
            std::slice::from_ref(sender),
            &read_ahead,
        ))
        .await,
        Stop::Ended
    ));
    bytes
}

fn deadline_raw_chunk(key: &str, rows: usize) -> RawSeriesChunk {
    let times = (0..rows as i64).collect::<Vec<_>>();
    raw_chunk(
        key,
        Some(raw_metric(key)),
        &times,
        vec![Some(3.0); rows],
        true,
    )
}

async fn decode_deadline_raw_batch(batch: RecordBatch) -> Vec<RawSeriesChunk> {
    let frame_schema = batch.schema();
    let frames = Box::pin(RecordBatchStreamAdapter::new(
        frame_schema,
        futures::stream::iter([Ok(batch)]),
    ));
    unpack_raw_series(frames, Some(raw_schema()))
        .expect("raw frames decode")
        .try_collect()
        .await
        .expect("the raw batch decodes")
}

fn queue_deadline_series(
    sender: &mpsc::UnboundedSender<Queued>,
    pool: &Arc<dyn MemoryPool>,
    series: (Series, bool),
) {
    let charge = MemoryConsumer::new("frame-batch-series").register(pool);
    charge
        .try_grow(DEADLINE_HANDOFF_CHARGE)
        .expect("test charge fits");
    let metadata = MemoryConsumer::new("frame-batch-metadata").register(pool);
    metadata
        .try_grow(std::mem::size_of::<Queued>())
        .expect("message charge fits");
    sender
        .send(Queued::Chain {
            input: 0,
            chain: RoutedChain::Evaluated(vec![(series, charge)]),
            _metadata: metadata,
        })
        .expect("the queue stays open");
}

/// A deadline-batched complete-disjoint evaluated output keeps the charges of buffered rows until
/// the batch is emitted, and releases them on emission and on dropping a pending output.
#[tokio::test(start_paused = true)]
async fn complete_disjoint_deadline_handoff_keeps_retained_charges_until_emission_or_drop() {
    let pool = Arc::new(GreedyMemoryPool::new(usize::MAX));
    let pool_dyn = Arc::clone(&pool) as Arc<dyn MemoryPool>;
    let (sender, mut frames) = complete_disjoint_deadline_frames(&pool);

    queue_deadline_series(&sender, &pool_dyn, chunk(labels("a"), 0, 1, true));
    let first = frames
        .next()
        .await
        .expect("the first batch arrives")
        .expect("the first batch succeeds");
    assert_eq!(1, first.num_rows());
    let baseline = pool.reserved();

    queue_deadline_series(&sender, &pool_dyn, chunk(labels("b"), 0, 1, true));
    queue_deadline_series(&sender, &pool_dyn, chunk(labels("c"), 0, 1, true));
    assert!(
        matches!(futures::poll!(frames.as_mut().next()), Poll::Pending),
        "a later pending holds the buffered rows for the deadline"
    );
    assert!(
        pool.reserved() >= baseline + 2 * DEADLINE_HANDOFF_CHARGE,
        "buffered rows retain their charges while pending: {} reserved, baseline {baseline}",
        pool.reserved()
    );
    tokio::time::advance(Duration::from_secs(1)).await;
    let second = match futures::poll!(frames.as_mut().next()) {
        Poll::Ready(Some(Ok(batch))) => batch,
        other => panic!("the deadline must emit the buffered rows, got {other:?}"),
    };
    assert_eq!(2, second.num_rows());
    assert_eq!(
        baseline,
        pool.reserved(),
        "emitting the deadline batch releases the completed charges"
    );

    queue_deadline_series(&sender, &pool_dyn, chunk(labels("d"), 0, 1, true));
    queue_deadline_series(&sender, &pool_dyn, chunk(labels("e"), 0, 1, true));
    assert!(matches!(
        futures::poll!(frames.as_mut().next()),
        Poll::Pending
    ));
    assert!(
        pool.reserved() >= baseline + 2 * DEADLINE_HANDOFF_CHARGE,
        "dropping has not happened yet, so the second buffered batch stays charged"
    );
    drop(frames);
    assert_eq!(
        0,
        pool.reserved(),
        "dropping a pending output releases every retained charge"
    );
}

/// An exact full batch leaves its last cursor installed; once that cursor is exhausted and the
/// source stalls with an empty builder, the completed charge is released instead of held forever.
#[tokio::test(start_paused = true)]
async fn complete_disjoint_deadline_releases_charge_after_exact_full_batch_on_stalled_source() {
    let pool = Arc::new(GreedyMemoryPool::new(usize::MAX));
    let pool_dyn = Arc::clone(&pool) as Arc<dyn MemoryPool>;
    let (sender, mut frames) = complete_disjoint_deadline_frames(&pool);

    queue_deadline_series(&sender, &pool_dyn, chunk(labels("seed"), 0, 1, true));
    let seed = frames
        .next()
        .await
        .expect("the seed batch arrives")
        .expect("the seed batch succeeds");
    assert_eq!(1, seed.num_rows());
    let baseline = pool.reserved();

    let rows = datatypes::series::frame::SeriesFrameBuilder::DEFAULT_MAX_ROWS;
    for index in 0..rows {
        queue_deadline_series(
            &sender,
            &pool_dyn,
            chunk(labels(&format!("full-{index}")), 0, 1, true),
        );
    }
    // The channel's cooperative budget would otherwise yield after 128 queued chains and split
    // the batch before the row bound.
    let full = tokio::task::coop::unconstrained(frames.next())
        .await
        .expect("the exact full batch arrives")
        .expect("the exact full batch succeeds");
    assert_eq!(rows, full.num_rows());
    assert!(
        pool.reserved() >= baseline + DEADLINE_HANDOFF_CHARGE,
        "the installed cursor still retains its charge after the full batch"
    );
    assert!(matches!(
        futures::poll!(frames.as_mut().next()),
        Poll::Pending
    ));
    assert_eq!(
        baseline,
        pool.reserved(),
        "an empty pending period releases the completed charge while the source stalls"
    );
    drop(frames);
    assert_eq!(0, pool.reserved(), "dropping releases the read baseline");
}

#[tokio::test(start_paused = true)]
async fn raw_deadline_handoff_retains_real_charges_until_emission_and_eof() {
    const ROWS: usize = 4096;
    let pool = Arc::new(GreedyMemoryPool::new(usize::MAX));
    let pool_dyn = Arc::clone(&pool) as Arc<dyn MemoryPool>;
    let (sender, mut frames, ending) = raw_complete_disjoint_deadline_frames(&pool);

    queue_deadline_raw_series(&sender, &pool_dyn, deadline_raw_chunk("seed", 1)).await;
    let seed = frames.next().await.unwrap().unwrap();
    assert_eq!(1, seed.num_rows());
    let baseline = pool.reserved();

    let mut charged = 0;
    for key in ["a", "b"] {
        charged +=
            queue_deadline_raw_series(&sender, &pool_dyn, deadline_raw_chunk(key, ROWS)).await;
    }
    assert!(matches!(
        futures::poll!(frames.as_mut().next()),
        Poll::Pending
    ));
    assert!(
        pool.reserved() >= baseline + charged,
        "raw samples remain charged during pending: {} reserved, baseline {baseline}, payload charge {charged}",
        pool.reserved()
    );
    tokio::time::advance(Duration::from_secs(1)).await;
    let batch = match futures::poll!(frames.as_mut().next()) {
        Poll::Ready(Some(Ok(batch))) => batch,
        other => panic!("the deadline must publish the raw rows, got {other:?}"),
    };
    assert_eq!(2, batch.num_rows());
    assert_eq!(
        baseline,
        pool.reserved(),
        "publication releases completed charges"
    );
    let decoded = decode_deadline_raw_batch(batch).await;
    assert_eq!(2, decoded.len());
    for (chunk, key) in decoded.iter().zip(["a", "b"]) {
        assert_eq!(
            key.as_bytes(),
            chunk.identity.primary_key().unwrap().as_slice()
        );
        assert_eq!(ROWS, chunk.time.len());
        assert!(chunk.is_last);
    }

    let charged =
        queue_deadline_raw_series(&sender, &pool_dyn, deadline_raw_chunk("eof", ROWS)).await;
    assert!(matches!(
        futures::poll!(frames.as_mut().next()),
        Poll::Pending
    ));
    assert!(pool.reserved() >= baseline + charged);
    let eof_metadata = MemoryConsumer::new("frame-batch-eof").register(&pool_dyn);
    eof_metadata
        .try_grow(std::mem::size_of::<Queued>())
        .unwrap();
    assert!(
        sender
            .send(Queued::Eof {
                input: 0,
                _metadata: eof_metadata,
            })
            .is_ok()
    );
    *ending.lock().unwrap_or_else(|e| e.into_inner()) = Ending::Finished;
    drop(sender);
    let eof_batch = frames.next().await.unwrap().unwrap();
    assert_eq!(1, eof_batch.num_rows());
    let decoded = decode_deadline_raw_batch(eof_batch).await;
    assert_eq!(1, decoded.len());
    assert_eq!(
        b"eof",
        decoded[0].identity.primary_key().unwrap().as_slice()
    );
    assert!(decoded[0].is_last);
    assert!(frames.next().await.is_none());
    assert_eq!(0, pool.reserved(), "EOF releases the read and its charges");
}

#[tokio::test(start_paused = true)]
async fn raw_deadline_handoff_releases_real_charges_on_drop_or_error() {
    const ROWS: usize = 4096;
    for fail in [false, true] {
        let pool = Arc::new(GreedyMemoryPool::new(usize::MAX));
        let pool_dyn = Arc::clone(&pool) as Arc<dyn MemoryPool>;
        let (sender, mut frames, ending) = raw_complete_disjoint_deadline_frames(&pool);
        queue_deadline_raw_series(&sender, &pool_dyn, deadline_raw_chunk("seed", 1)).await;
        assert_eq!(1, frames.next().await.unwrap().unwrap().num_rows());
        let baseline = pool.reserved();

        let charged =
            queue_deadline_raw_series(&sender, &pool_dyn, deadline_raw_chunk("held", ROWS)).await;
        assert!(matches!(
            futures::poll!(frames.as_mut().next()),
            Poll::Pending
        ));
        assert!(pool.reserved() >= baseline + charged);
        if fail {
            *ending.lock().unwrap_or_else(|e| e.into_inner()) = Ending::Failed(Arc::new(
                DataFusionError::Execution("raw read failed".into()),
            ));
            let error = frames.next().await.unwrap().unwrap_err();
            assert!(error.to_string().contains("raw read failed"));
            assert!(frames.next().await.is_none());
            assert_eq!(0, pool.reserved(), "error releases buffered charges");
        } else {
            drop(frames);
            assert_eq!(0, pool.reserved(), "drop releases buffered charges");
        }
    }
}

#[tokio::test(start_paused = true)]
async fn raw_deadline_handoff_releases_exact_full_batch_charge_on_empty_pending() {
    let pool = Arc::new(GreedyMemoryPool::new(usize::MAX));
    let pool_dyn = Arc::clone(&pool) as Arc<dyn MemoryPool>;
    let (sender, mut frames, _) = raw_complete_disjoint_deadline_frames(&pool);
    queue_deadline_raw_series(&sender, &pool_dyn, deadline_raw_chunk("seed", 1)).await;
    assert_eq!(1, frames.next().await.unwrap().unwrap().num_rows());
    let baseline = pool.reserved();

    let rows = datatypes::series::frame::SeriesFrameBuilder::DEFAULT_MAX_ROWS;
    for index in 0..rows {
        queue_deadline_raw_series(
            &sender,
            &pool_dyn,
            deadline_raw_chunk(&format!("full-{index}"), 1),
        )
        .await;
    }
    let full = tokio::task::coop::unconstrained(frames.next())
        .await
        .expect("the exact full batch arrives")
        .expect("the exact full batch succeeds");
    assert_eq!(rows, full.num_rows());
    assert!(
        pool.reserved() > baseline,
        "the last cursor retains its charge"
    );
    assert!(matches!(
        futures::poll!(frames.as_mut().next()),
        Poll::Pending
    ));
    assert_eq!(
        baseline,
        pool.reserved(),
        "empty pending releases the last charge"
    );
    drop(frames);
    assert_eq!(0, pool.reserved());
}
