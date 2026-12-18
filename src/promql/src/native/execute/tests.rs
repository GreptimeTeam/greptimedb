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

//! What the runtime has to get right: each layer's grid, per-node accounting, rejection and
//! release.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Weak};

use datafusion::error::DataFusionError;
use datafusion::execution::memory_pool::{GreedyMemoryPool, MemoryPool, MemoryReservation};
use datafusion::physical_plan::metrics::{ExecutionPlanMetricsSet, MetricValue};
use datatypes::arrow::array::{Array, Float64Array, UInt32Array};
use datatypes::arrow::buffer::{Buffer, ScalarBuffer};
use datatypes::series::histogram::{
    BucketSideView, CounterResetHint, HistogramBatch, HistogramBatchBuilder, HistogramView,
};
use datatypes::series::raw::{RawSeriesChunk, RawTimestamps};
use datatypes::series::samples::{
    DenseSamplesRef, FieldSpec, HistogramSamples, SampleRef, Samples, Series, SeriesFields,
    SeriesSchema,
};
use datatypes::series::time::{EvalGrid, GridRange, GridSpan, GridSpec, TimeAxis};
use datatypes::series::{Label, SeriesLabels, SeriesOrdering};

fn is_resources_exhausted(error: &DataFusionError) -> bool {
    match error {
        DataFusionError::ResourcesExhausted(_) => true,
        DataFusionError::Context(_, inner) => is_resources_exhausted(inner),
        _ => false,
    }
}

use super::{
    BinaryRuntime, HeldChunk, HeldInput, InputId, InputSlot, InstantRuntime, NativeChunk,
    NativeExecutionState, NativeExecutor, NodeState, PairKernel, Reader, RetainedInput,
    RuntimeNode, RuntimeOp, Side, SourceFacts, TreeBuilder, buffer_bytes, buffered_fields,
    buffered_time, evaluated_bytes, fields_descriptor_bytes, grid_chunk_bytes, grid_end_ms,
    grid_position, map_chunk, map_workspace_bytes, metric_bytes, raw_bytes, vector_series_with_k,
    vector_workspace_bytes,
};
use crate::evaluated::EvaluatedChunk;
use crate::extension_plan::FieldKind;
use crate::grid_series::{merge_same_labelset, series_bytes};
use crate::histogram_eval::{HistogramFunction, NativeHistogramFunction};
use crate::info::InfoSelector;
use crate::instant_eval::{instant_candidate_span, select_instants};
use crate::map::MathOp;
use crate::map_label::LabelRewrite;
use crate::map_time::DateFunction;
use crate::native::canonicalize::merge_label_rewrites;
use crate::native::metrics::{NodeMetric, NodeMetrics};
use crate::native::plan::{
    AggregateKind, AggregateStage, AggregateStateSchema, BoundAggregate, BoundInput, BoundInstant,
    BoundMap, BoundScalar, BoundSetOp, BoundVectorOp, BoundWindow, Grouping, InstantValue, MapOp,
    NativeExpr, NativeNode, NativeTree, NativeType, ParameterizedOp,
};
use crate::range_eval::{RangeEvaluator, RangeFunction, RangeWindow};
use crate::select::SortOrder;
use crate::vector_match::{
    BinaryMatching, BinaryOp, Cardinality, FillValues, MatchingLabels, SetOp, reset_visited_pairs,
    visited_pairs,
};

/// Watches the final release of a reservation without keeping its histogram payload alive.
#[derive(Debug)]
struct DropOrderPool {
    inner: GreedyMemoryPool,
    watch: std::sync::Mutex<Option<(String, Weak<HistogramBatch>)>>,
    released: AtomicBool,
    retained_on_release: AtomicBool,
}

impl std::fmt::Display for DropOrderPool {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "drop-order test pool")
    }
}

impl MemoryPool for DropOrderPool {
    fn name(&self) -> &str {
        "drop-order test pool"
    }

    fn grow(&self, reservation: &MemoryReservation, additional: usize) {
        self.inner.grow(reservation, additional);
    }

    fn try_grow(
        &self,
        reservation: &MemoryReservation,
        additional: usize,
    ) -> Result<(), DataFusionError> {
        self.inner.try_grow(reservation, additional)
    }

    fn shrink(&self, reservation: &MemoryReservation, shrink: usize) {
        if reservation.size() == 0 {
            let watch = self.watch.lock().unwrap();
            if let Some((name, payload)) = watch.as_ref()
                && reservation.consumer().name() == name
            {
                self.released.store(true, Ordering::SeqCst);
                self.retained_on_release
                    .store(payload.upgrade().is_some(), Ordering::SeqCst);
            }
        }
        self.inner.shrink(reservation, shrink);
    }

    fn reserved(&self) -> usize {
        self.inner.reserved()
    }
}

/// A pool that records every reservation call, so a test can count calls rather than infer them
/// from the final figure, and the peak total held at once.
#[derive(Debug)]
struct GrowCallPool {
    inner: GreedyMemoryPool,
    calls: std::sync::Mutex<Vec<(String, usize)>>,
    peak: AtomicUsize,
}

impl std::fmt::Display for GrowCallPool {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "grow-call test pool")
    }
}

impl GrowCallPool {
    fn new(bytes: usize) -> Self {
        Self {
            inner: GreedyMemoryPool::new(bytes),
            calls: std::sync::Mutex::new(Vec::new()),
            peak: AtomicUsize::new(0),
        }
    }

    /// The largest total this pool was asked to hold at one time.
    fn peak(&self) -> usize {
        self.peak.load(Ordering::SeqCst)
    }

    /// The bytes the consumer called `name` asked this pool to admit, in order.
    fn grows(&self, name: &str) -> Vec<usize> {
        self.calls
            .lock()
            .unwrap()
            .iter()
            .filter(|(consumer, _)| consumer == name)
            .map(|(_, bytes)| *bytes)
            .collect()
    }

    fn record(&self, reservation: &MemoryReservation, additional: usize) {
        self.peak.fetch_max(
            reservation.size().saturating_add(additional),
            Ordering::SeqCst,
        );
        self.calls
            .lock()
            .unwrap()
            .push((reservation.consumer().name().to_string(), additional));
    }
}

impl MemoryPool for GrowCallPool {
    fn name(&self) -> &str {
        "grow-call test pool"
    }

    fn grow(&self, reservation: &MemoryReservation, additional: usize) {
        self.record(reservation, additional);
        self.inner.grow(reservation, additional);
    }

    fn try_grow(
        &self,
        reservation: &MemoryReservation,
        additional: usize,
    ) -> Result<(), DataFusionError> {
        self.record(reservation, additional);
        self.inner.try_grow(reservation, additional)
    }

    fn shrink(&self, reservation: &MemoryReservation, shrink: usize) {
        self.inner.shrink(reservation, shrink);
    }

    fn reserved(&self) -> usize {
        self.inner.reserved()
    }
}

fn grid(start: i64, step: i64, len: u64) -> Arc<EvalGrid> {
    Arc::new(EvalGrid::try_new(GridSpec::try_new(start, step, len).unwrap()).unwrap())
}

fn fields() -> Arc<[FieldSpec]> {
    field_count(1)
}

/// `count` float fields named `v0`, `v1`, ...
fn field_count(count: usize) -> Arc<[FieldSpec]> {
    (0..count)
        .map(|index| FieldSpec {
            name: format!("v{index}").into(),
        })
        .collect()
}

fn raw_schema() -> Arc<SeriesSchema> {
    raw_schema_of(fields())
}

fn raw_schema_of(fields: Arc<[FieldSpec]>) -> Arc<SeriesSchema> {
    Arc::new(SeriesSchema {
        fields,
        eval_grid: None,
    })
}

fn evaluated_schema(grid: Arc<EvalGrid>) -> Arc<SeriesSchema> {
    Arc::new(SeriesSchema {
        fields: fields(),
        eval_grid: Some(grid),
    })
}

fn evaluated(grid: Arc<EvalGrid>) -> NativeType {
    NativeType::Samples(evaluated_schema(grid))
}

fn metric() -> SeriesLabels {
    SeriesLabels::try_new(Some("requests".into()), Vec::new()).unwrap()
}

/// The raw source every supported tree starts from.
fn input() -> NativeNode {
    raw_input_with_ordering(SeriesOrdering::KeyThenTime)
}

/// The same raw source, declaring `ordering`.
fn raw_input_with_ordering(ordering: SeriesOrdering) -> NativeNode {
    raw_input_with_source_index_and_ordering(0, ordering)
}

fn raw_input_with_source_index_and_ordering(
    source_index: usize,
    ordering: SeriesOrdering,
) -> NativeNode {
    let output = NativeType::Samples(raw_schema());
    NativeNode {
        expr: NativeExpr::Input(BoundInput {
            output: output.clone(),
            source_index,
            ordering,
            time_unit: Default::default(),
        }),
        output,
    }
}

/// The raw source over `count` float fields.
fn raw_input_of(count: usize) -> NativeNode {
    let output = NativeType::Samples(raw_schema_of(field_count(count)));
    NativeNode {
        expr: NativeExpr::Input(BoundInput {
            output: output.clone(),
            source_index: 0,
            ordering: SeriesOrdering::KeyThenTime,
            time_unit: Default::default(),
        }),
        output,
    }
}

/// A source whose chunks are already evaluated, such as the inner result of a subquery.
fn evaluated_input(grid: Arc<EvalGrid>) -> NativeNode {
    evaluated_input_with_source_index(grid, 0)
}

fn evaluated_input_with_source_index(grid: Arc<EvalGrid>, source_index: usize) -> NativeNode {
    evaluated_input_with_source_index_and_ordering(grid, source_index, SeriesOrdering::KeyThenTime)
}

/// A source of evaluated chunks that guarantees `ordering`.
fn evaluated_input_with_ordering(grid: Arc<EvalGrid>, ordering: SeriesOrdering) -> NativeNode {
    evaluated_input_with_source_index_and_ordering(grid, 0, ordering)
}

fn evaluated_input_with_source_index_and_ordering(
    grid: Arc<EvalGrid>,
    source_index: usize,
    ordering: SeriesOrdering,
) -> NativeNode {
    let output = evaluated(grid);
    NativeNode {
        expr: NativeExpr::Input(BoundInput {
            output: output.clone(),
            source_index,
            ordering,
            time_unit: Default::default(),
        }),
        output,
    }
}

fn window(inner: NativeNode, output_grid: Arc<EvalGrid>) -> NativeNode {
    window_with(
        inner,
        RangeFunction::LastOverTime,
        300_000,
        None,
        output_grid,
    )
}

fn window_with(
    inner: NativeNode,
    function: RangeFunction,
    range_ms: i64,
    input_grid: Option<Arc<EvalGrid>>,
    output_grid: Arc<EvalGrid>,
) -> NativeNode {
    NativeNode {
        expr: NativeExpr::Window {
            input: Box::new(inner),
            op: BoundWindow {
                function,
                window: RangeWindow {
                    range_ms,
                    offset_ms: 0,
                    anchor_ms: None,
                    modifier: None,
                },
                input_grid,
                output_grid: Arc::clone(&output_grid),
            },
        },
        output: evaluated(output_grid),
    }
}

/// A 1 ms `last_over_time` window over `count` float fields.
fn window_over_fields(count: usize, output_grid: Arc<EvalGrid>) -> NativeNode {
    let fields = field_count(count);
    NativeNode {
        expr: NativeExpr::Window {
            input: Box::new(raw_input_of(count)),
            op: BoundWindow {
                function: RangeFunction::LastOverTime,
                window: RangeWindow {
                    range_ms: 1,
                    offset_ms: 0,
                    anchor_ms: None,
                    modifier: None,
                },
                input_grid: None,
                output_grid: Arc::clone(&output_grid),
            },
        },
        output: NativeType::Samples(Arc::new(SeriesSchema {
            fields,
            eval_grid: Some(output_grid),
        })),
    }
}

/// A bare selector over `inner`, read within `lookback_ms` at `offset_ms`, keeping the input's
/// field layout.
fn instant(
    inner: NativeNode,
    lookback_ms: i64,
    offset_ms: i64,
    output_grid: Arc<EvalGrid>,
) -> NativeNode {
    let fields = inner
        .output
        .samples()
        .expect("a selection reads samples")
        .fields
        .clone();
    NativeNode {
        expr: NativeExpr::Instant {
            input: Box::new(inner),
            op: BoundInstant {
                lookback_ms,
                offset_ms,
                at_ms: None,
                value: InstantValue::Sample,
                output_grid: Arc::clone(&output_grid),
            },
        },
        output: NativeType::Samples(Arc::new(SeriesSchema {
            fields,
            eval_grid: Some(output_grid),
        })),
    }
}

#[test]
fn window_and_limitk_collect_only_unified_contributions() {
    let grid = grid(0, 1_000, 2);

    let build_with = |node: NativeNode, sources: &SourceFacts| {
        let tree = NativeTree::try_new(node).unwrap();
        TreeBuilder::new(&pool(), None, sources)
            .build(tree.root(), "root".to_string())
            .unwrap()
    };
    let build = |node: NativeNode| build_with(node, &SourceFacts::none());

    let raw_window = build(window_with(
        evaluated_input(Arc::clone(&grid)),
        RangeFunction::LastOverTime,
        300_000,
        Some(Arc::clone(&grid)),
        Arc::clone(&grid),
    ));
    let RuntimeOp::Window {
        merge: raw_merge, ..
    } = raw_window.op
    else {
        panic!("expected window runtime node");
    };
    assert!(
        raw_merge.is_none(),
        "unknown input keeps the old no-merge behavior"
    );

    let fragmented_window = build(window_with(
        map(evaluated_input(Arc::clone(&grid)), vec![MathOp::Abs]),
        RangeFunction::LastOverTime,
        300_000,
        Some(Arc::clone(&grid)),
        Arc::clone(&grid),
    ));
    let RuntimeOp::Window {
        merge: fragmented_merge,
        ..
    } = fragmented_window.op
    else {
        panic!("expected window runtime node");
    };
    assert!(
        fragmented_merge.is_some(),
        "reported fragments must be collected"
    );

    let merged_window = build(window_with(
        merge(evaluated_input(Arc::clone(&grid))),
        RangeFunction::LastOverTime,
        300_000,
        Some(Arc::clone(&grid)),
        Arc::clone(&grid),
    ));
    let RuntimeOp::Window {
        merge: merged_input,
        ..
    } = merged_window.op
    else {
        panic!("expected window runtime node");
    };
    assert!(
        merged_input.is_none(),
        "already-unified contributions need no collection"
    );

    let raw_limitk = build(vector_op(
        evaluated_input(Arc::clone(&grid)),
        BoundVectorOp::LimitK {
            k: 1.0,
            group: Grouping::By(Arc::from([])),
        },
    ));
    let RuntimeOp::Vector { vector, .. } = raw_limitk.op else {
        panic!("expected vector runtime node");
    };
    assert!(
        !vector.merge_input,
        "input with unknown grouping is not merged here"
    );

    let limitk = || BoundVectorOp::LimitK {
        k: 1.0,
        group: Grouping::By(Arc::from([])),
    };
    let fragmented = map(evaluated_input(Arc::clone(&grid)), vec![MathOp::Abs]);
    let fragmented_limitk = build(vector_op(fragmented, limitk()));
    let RuntimeOp::Vector { vector, .. } = fragmented_limitk.op else {
        panic!("expected vector runtime node");
    };
    assert!(
        vector.merge_input,
        "limitk must merge fragmented input series"
    );

    let unified = merge(map(evaluated_input(Arc::clone(&grid)), vec![MathOp::Abs]));
    let unified_limitk = build(vector_op(unified, limitk()));
    let RuntimeOp::Vector { vector, .. } = unified_limitk.op else {
        panic!("expected vector runtime node");
    };
    assert!(
        !vector.merge_input,
        "limitk must not re-merge unified input"
    );

    // A name-keeping window over an already collected child emits one series per label set, so a
    // `limitk` above the window has nothing to merge: it must not read the window's child as the
    // answer for the window.
    let windowed = window_with(
        merge(evaluated_input(Arc::clone(&grid))),
        RangeFunction::LastOverTime,
        300_000,
        Some(Arc::clone(&grid)),
        Arc::clone(&grid),
    );
    let windowed_limitk = build(vector_op(windowed, limitk()));
    let RuntimeOp::Vector { vector, .. } = windowed_limitk.op else {
        panic!("expected vector runtime node");
    };
    assert!(
        !vector.merge_input,
        "limitk must not re-merge a window that already unifies its contributions"
    );

    // A window that drops the metadata labels collects its child only when the drop can fold two of
    // its series. The child `abs(x)` already dropped the name: an unknown metric collects, a single
    // known metric without `__type__` or `__unit__` tags does not.
    let dropped_name_window = || {
        window_with(
            window_with(
                map(evaluated_input(Arc::clone(&grid)), vec![MathOp::Abs]),
                RangeFunction::Rate,
                300_000,
                Some(Arc::clone(&grid)),
                Arc::clone(&grid),
            ),
            RangeFunction::LastOverTime,
            300_000,
            Some(Arc::clone(&grid)),
            Arc::clone(&grid),
        )
    };
    let RuntimeOp::Window {
        merge: unknown_facts,
        ..
    } = build(dropped_name_window()).op
    else {
        panic!("expected window runtime node");
    };
    assert!(
        unknown_facts.is_some(),
        "a caller that knows nothing about the scan collects"
    );
    let named = SourceFacts::uniform(
        vec!["host".to_string(), "__name__".to_string()],
        Some(Arc::from("some_metric")),
        1,
    );
    let RuntimeOp::Window {
        merge: proven_facts,
        ..
    } = build_with(dropped_name_window(), &named).op
    else {
        panic!("expected window runtime node");
    };
    assert!(
        proven_facts.is_none(),
        "a single metric's dropped name tells none of its series apart"
    );
}

#[test]
fn timestamp_instant_rejects_negative_lookback() {
    let output_grid = grid(500, 1_000, 1);
    let mut root = instant(input(), -1, 0, Arc::clone(&output_grid));
    let NativeExpr::Instant { op, .. } = &mut root.expr else {
        unreachable!();
    };
    op.value = InstantValue::Timestamp;
    op.at_ms = Some(500);
    let tree = NativeTree::try_new(root).unwrap();
    let pool = pool();
    let mut execution = executor(&tree, Arc::clone(&pool));
    execution
        .push_raw(
            InputId::new(0),
            raw_chunk(&raw_schema(), &[500], &[1.0], true),
        )
        .unwrap();

    let error = execution
        .finish()
        .expect_err("negative lookback was accepted");
    assert!(
        error.to_string().contains("lookback must be non-negative"),
        "unexpected error: {error}"
    );
    assert_eq!(pool.reserved(), 0);
}

/// Prometheus answers an `@`-anchored `predict_linear` horizon past `i64` with an empty matrix: the
/// anchored window reads the epoch, and the source holds no sample there.
#[test]
fn an_anchored_predict_linear_past_i64_answers_an_empty_matrix() {
    let far = grid(5_000_000_000_000_000_000, 5_000, 3);
    let mut root = window_with(
        input(),
        RangeFunction::PredictLinear(60.0),
        60_000,
        None,
        Arc::clone(&far),
    );
    let NativeExpr::Window { op, .. } = &mut root.expr else {
        unreachable!();
    };
    op.window.anchor_ms = Some(0);
    let tree = NativeTree::try_new(root).unwrap();
    let pool = pool();
    let mut execution = executor(&tree, Arc::clone(&pool));
    assert!(run(&mut execution).is_empty());
    assert_eq!(pool.reserved(), 0);
}

fn merge(inner: NativeNode) -> NativeNode {
    let output = inner.output.clone();
    NativeNode {
        expr: NativeExpr::Merge {
            input: Box::new(inner),
        },
        output,
    }
}

fn map(inner: NativeNode, ops: Vec<MathOp>) -> NativeNode {
    map_ops(inner, ops.into_iter().map(MapOp::Math).collect())
}

fn map_ops(inner: NativeNode, ops: Vec<MapOp>) -> NativeNode {
    let output = inner.output.grid().expect("a map needs a grid").clone();
    NativeNode {
        expr: NativeExpr::Map {
            input: Box::new(inner),
            op: BoundMap { ops: ops.into() },
        },
        output: evaluated(output),
    }
}

fn scalar(value: f64, grid: Arc<EvalGrid>) -> NativeNode {
    NativeNode {
        expr: NativeExpr::Scalar(BoundScalar { value }),
        output: NativeType::Scalar(grid),
    }
}

fn raw_chunk(
    schema: &SeriesSchema,
    timestamps: &[i64],
    values: &[f64],
    is_last: bool,
) -> RawSeriesChunk {
    raw_chunk_of(schema, b"series-a", metric(), timestamps, values, is_last)
}

/// One raw chunk of the series named by `key` and `metric`.
fn raw_chunk_of(
    schema: &SeriesSchema,
    key: &[u8],
    metric: SeriesLabels,
    timestamps: &[i64],
    values: &[f64],
    is_last: bool,
) -> RawSeriesChunk {
    RawSeriesChunk::try_new(
        schema,
        Buffer::from_slice_ref(key),
        Some(metric),
        RawTimestamps::try_new(ScalarBuffer::from(timestamps.to_vec())).unwrap(),
        SeriesFields::one(Samples::from_float(Float64Array::from(values.to_vec()))),
        is_last,
    )
    .unwrap()
}

/// One raw chunk of `series-a` whose every field carries `values`, so one input can be pushed to a
/// schema of more than one field.
fn raw_chunk_repeated(
    schema: &SeriesSchema,
    timestamps: &[i64],
    values: &[f64],
    is_last: bool,
) -> RawSeriesChunk {
    let fields = SeriesFields::try_from_vec(
        (0..schema.fields.len())
            .map(|_| Samples::from_float(Float64Array::from(values.to_vec())))
            .collect(),
    )
    .unwrap();
    RawSeriesChunk::try_new(
        schema,
        Buffer::from_slice_ref(b"series-a"),
        Some(metric()),
        RawTimestamps::try_new(ScalarBuffer::from(timestamps.to_vec())).unwrap(),
        fields,
        is_last,
    )
    .unwrap()
}

/// One raw chunk of `series-a` whose fields carry `columns`, one column per field; `None` is a
/// missing sample.
fn raw_chunk_columns(
    schema: &SeriesSchema,
    timestamps: &[i64],
    columns: Vec<Vec<Option<f64>>>,
    is_last: bool,
) -> RawSeriesChunk {
    let fields = SeriesFields::try_from_vec(
        columns
            .into_iter()
            .map(|values| Samples::from_float(Float64Array::from(values)))
            .collect(),
    )
    .unwrap();
    RawSeriesChunk::try_new(
        schema,
        Buffer::from_slice_ref(b"series-a"),
        Some(metric()),
        RawTimestamps::try_new(ScalarBuffer::from(timestamps.to_vec())).unwrap(),
        fields,
        is_last,
    )
    .unwrap()
}

/// Pushes one native histogram whose positive side is one span of `buckets` buckets of one count
/// into `builder`, and returns the index it was filed under.
fn push_histogram(builder: &mut HistogramBatchBuilder, buckets: i32) -> u32 {
    let offsets = [0];
    let lengths = [buckets];
    let counts = vec![1.0; usize::try_from(buckets).unwrap()];
    builder
        .push(HistogramView {
            schema: 0,
            zero_threshold: 0.0,
            zero_count: 0.0,
            count: f64::from(buckets),
            sum: f64::from(buckets),
            reset_hint: CounterResetHint::Unknown,
            start_timestamp: None,
            custom_values: &[],
            positive: BucketSideView {
                span_offsets: &offsets,
                span_lengths: &lengths,
                buckets: &counts,
            },
            negative: BucketSideView {
                span_offsets: &[],
                span_lengths: &[],
                buckets: &[],
            },
        })
        .unwrap()
}

/// One raw chunk of `series-a` whose one field holds a `buckets`-wide native histogram at each of
/// `timestamps`.
fn raw_histogram_chunk(
    schema: &SeriesSchema,
    timestamps: &[i64],
    buckets: i32,
    is_last: bool,
) -> RawSeriesChunk {
    let mut builder = HistogramBatchBuilder::new();
    let indices: UInt32Array = timestamps
        .iter()
        .map(|_| Some(push_histogram(&mut builder, buckets)))
        .collect();
    let samples = Samples::try_from_histogram(indices, builder.finish().unwrap()).unwrap();
    RawSeriesChunk::try_new(
        schema,
        Buffer::from_slice_ref(b"series-a"),
        Some(metric()),
        RawTimestamps::try_new(ScalarBuffer::from(timestamps.to_vec())).unwrap(),
        SeriesFields::one(samples),
        is_last,
    )
    .unwrap()
}

/// One raw chunk of `series-a` whose one field holds a four-bucket native histogram at each of
/// `timestamps`, each carrying `start_timestamp` as the payload it was read from reports it.
fn raw_histogram_chunk_with_start(
    schema: &SeriesSchema,
    timestamps: &[i64],
    start_timestamp: Option<i64>,
    is_last: bool,
) -> RawSeriesChunk {
    let mut builder = HistogramBatchBuilder::new();
    let offsets = [0];
    let lengths = [4];
    let counts = vec![1.0; 4];
    let indices: UInt32Array = timestamps
        .iter()
        .map(|_| {
            Some(
                builder
                    .push(HistogramView {
                        schema: 0,
                        zero_threshold: 0.0,
                        zero_count: 0.0,
                        count: 4.0,
                        sum: 4.0,
                        reset_hint: CounterResetHint::Unknown,
                        start_timestamp,
                        custom_values: &[],
                        positive: BucketSideView {
                            span_offsets: &offsets,
                            span_lengths: &lengths,
                            buckets: &counts,
                        },
                        negative: BucketSideView {
                            span_offsets: &[],
                            span_lengths: &[],
                            buckets: &[],
                        },
                    })
                    .unwrap(),
            )
        })
        .collect();
    let samples = Samples::try_from_histogram(indices, builder.finish().unwrap()).unwrap();
    RawSeriesChunk::try_new(
        schema,
        Buffer::from_slice_ref(b"series-a"),
        Some(metric()),
        RawTimestamps::try_new(ScalarBuffer::from(timestamps.to_vec())).unwrap(),
        SeriesFields::one(samples),
        is_last,
    )
    .unwrap()
}

/// One raw chunk of `series-a` whose one field holds the histogram at `index` of `table`. Chunks
/// built from one `table` share its allocation.
fn raw_shared_histogram_chunk(
    schema: &SeriesSchema,
    table: &Arc<HistogramBatch>,
    index: u32,
    timestamp: i64,
    is_last: bool,
) -> RawSeriesChunk {
    let samples =
        Samples::try_from_histogram(UInt32Array::from(vec![Some(index)]), Arc::clone(table))
            .unwrap();
    RawSeriesChunk::try_new(
        schema,
        Buffer::from_slice_ref(b"series-a"),
        Some(metric()),
        RawTimestamps::try_new(ScalarBuffer::from(vec![timestamp])).unwrap(),
        SeriesFields::one(samples),
        is_last,
    )
    .unwrap()
}

/// A source leaf: the schema its chunks are checked against and the queue it reserves for.
fn source_runtime(pool: &Arc<dyn MemoryPool>) -> InputSlot {
    InputSlot {
        source_index: 0,
        kind: super::LeafKind::Raw,
        open_source_series: false,
        open_queued_series: false,
        state: NodeState::new(
            "native.input at root (source_index=0)",
            Arc::new(NodeMetrics::default()),
            pool,
        ),
    }
}

/// A binary node's state and operation, with both operands bound to `schema`.
fn binary_runtime(
    pool: &Arc<dyn MemoryPool>,
    schema: &Arc<SeriesSchema>,
) -> (NodeState, BinaryRuntime) {
    (
        NodeState::new(
            "native.binary at root",
            Arc::new(NodeMetrics::default()),
            pool,
        ),
        BinaryRuntime::new(
            PairKernel::Binary(Arc::new(binary_matching(BinaryOp::Add))),
            [Arc::clone(schema), Arc::clone(schema)],
            0,
            None,
        ),
    )
}

/// What a binary node reserves for retaining `left` and `right`, and what assembling them into
/// series adds on top, measured on a runtime of its own so a test can size a pool from them.
fn binary_charge(
    schema: &Arc<SeriesSchema>,
    left: &EvaluatedChunk,
    right: &EvaluatedChunk,
) -> (usize, usize) {
    let (mut state, mut binary) = binary_runtime(&pool(), schema);
    state
        .retain_binary(
            &mut binary,
            Side::Left,
            NativeChunk::Evaluated(left.clone()),
        )
        .unwrap();
    state
        .retain_binary(
            &mut binary,
            Side::Right,
            NativeChunk::Evaluated(right.clone()),
        )
        .unwrap();
    let retained = state.buffer.reservation.size();
    let assembly = binary
        .assembly_bytes()
        .expect("the assembly bound does not overflow");
    (retained, assembly)
}

/// One evaluated chunk of an input series: `values` at `start` and onwards on `schema`'s grid.
fn evaluated_chunk(
    schema: &SeriesSchema,
    start: usize,
    values: Vec<f64>,
    is_last: bool,
) -> EvaluatedChunk {
    evaluated_chunk_of(
        schema,
        metric(),
        start,
        values.into_iter().map(Some).collect(),
        is_last,
    )
}

/// One evaluated chunk of `metric`, `values` at `start` onwards on `schema`'s grid; `None` is a
/// missing sample.
fn evaluated_chunk_of(
    schema: &SeriesSchema,
    metric: SeriesLabels,
    start: usize,
    values: Vec<Option<f64>>,
    is_last: bool,
) -> EvaluatedChunk {
    evaluated_array_chunk_of(schema, metric, start, Float64Array::from(values), is_last)
}

/// One evaluated chunk of `metric` whose one field holds `values`, addressed at `start`. The array
/// is passed in so two chunks can hold slices of one allocation.
fn evaluated_array_chunk_of(
    schema: &SeriesSchema,
    metric: SeriesLabels,
    start: usize,
    values: Float64Array,
    is_last: bool,
) -> EvaluatedChunk {
    let samples = Samples::from_float(values);
    let range =
        GridRange::try_new(schema.eval_grid.clone().unwrap(), start, samples.len()).unwrap();
    let series = Series {
        metric,
        time: TimeAxis::Grid(range),
        fields: SeriesFields::try_from_vec(vec![samples]).unwrap(),
    };
    EvaluatedChunk::try_new(series, is_last).unwrap()
}

/// One evaluated chunk of `metric` whose one field holds `indices` into `table`, addressed at
/// `start`. Chunks built with one `table` share its allocation.
fn evaluated_histogram_chunk_of(
    schema: &SeriesSchema,
    metric: SeriesLabels,
    start: usize,
    indices: Vec<Option<u32>>,
    table: &Arc<HistogramBatch>,
    is_last: bool,
) -> EvaluatedChunk {
    let samples =
        Samples::try_from_histogram(UInt32Array::from(indices), Arc::clone(table)).unwrap();
    let range =
        GridRange::try_new(schema.eval_grid.clone().unwrap(), start, samples.len()).unwrap();
    let series = Series {
        metric,
        time: TimeAxis::Grid(range),
        fields: SeriesFields::try_from_vec(vec![samples]).unwrap(),
    };
    EvaluatedChunk::try_new(series, is_last).unwrap()
}

/// One histogram table of `histograms` histograms of `buckets` buckets each.
fn histogram_table(histograms: usize, buckets: i32) -> Arc<HistogramBatch> {
    let mut builder = HistogramBatchBuilder::new();
    for _ in 0..histograms {
        push_histogram(&mut builder, buckets);
    }
    builder.finish().unwrap()
}

/// What `table` holds: the batch struct and its column arrays, computed here rather than by the
/// estimator under test.
fn histogram_table_bytes(table: &Arc<HistogramBatch>) -> usize {
    std::mem::size_of::<HistogramBatch>() + table.as_arrow().get_array_memory_size()
}

/// The series `name{job="job"}`, so two series can share the label a map leaves behind.
fn named_metric(name: &str, job: &str) -> SeriesLabels {
    SeriesLabels::try_new(
        Some(name.into()),
        vec![Label {
            name: "job".into(),
            value: job.into(),
        }],
    )
    .unwrap()
}

/// `requests{host="web-1"}` with `zone` either empty or absent: two series to a scan, one label set
/// once empty-valued labels are dropped.
fn host_metric(zone: Option<&str>) -> SeriesLabels {
    let mut tags = vec![Label {
        name: "host".into(),
        value: "web-1".into(),
    }];
    if let Some(zone) = zone {
        tags.push(Label {
            name: "zone".into(),
            value: zone.into(),
        });
    }
    SeriesLabels::try_new(Some("requests".into()), tags).unwrap()
}

fn pool() -> Arc<dyn MemoryPool> {
    Arc::new(GreedyMemoryPool::new(1 << 20))
}

/// A pool with a fixed budget, so a reservation that grows with the input fails here.
fn bounded_pool(bytes: usize) -> Arc<dyn MemoryPool> {
    Arc::new(GreedyMemoryPool::new(bytes))
}

fn executor(tree: &NativeTree, pool: Arc<dyn MemoryPool>) -> NativeExecutor {
    NativeExecutor::new(NativeExecutionState::try_new(tree, pool, None).unwrap())
}

/// Pulls until the tree has nothing settled, then closes it.
fn run(executor: &mut NativeExecutor) -> Vec<EvaluatedChunk> {
    let mut out = Vec::new();
    while let Some(chunk) = executor.next_chunk().unwrap() {
        out.push(chunk);
    }
    out.extend(executor.finish().unwrap());
    out
}

#[test]
fn deep_native_tree_executes_after_fused_series_round_trip() {
    // A representative deep codec/runtime test owns its worker stack; this is not an
    // arbitrary-depth guarantee or a product-level stack setting.
    std::thread::Builder::new()
        .name("deep-native-codec".into())
        .stack_size(32 * 1024 * 1024)
        .spawn(|| {
            use crate::extension_plan::{FusedOutputFormat, FusedSeries, FusedSeriesBinding};
            use datafusion::common::DFSchema;
            use datafusion::logical_expr::{EmptyRelation, LogicalPlan};

            let grid = grid(0, 60_000, 3);
            let schema = evaluated_schema(Arc::clone(&grid));
            let mut root = evaluated_input(Arc::clone(&grid));
            for _ in 0..80 {
                root = scalar_binary(
                    root,
                    scalar(1.0, Arc::clone(&grid)),
                    binary_matching(BinaryOp::Add),
                );
            }
            root = map(
                root,
                vec![MathOp::Clamp {
                    min: 0.0,
                    max: 1000.0,
                }],
            );
            let tree = NativeTree::try_new(root).unwrap();
            let output_schema = FusedSeries::series_frame_schema(&tree).unwrap();
            let output_schema =
                Arc::new(DFSchema::try_from(output_schema.as_ref().clone()).unwrap());
            let node = FusedSeries::try_new_with_format(
                Arc::from("deep"),
                tree,
                FusedSeriesBinding {
                    grid: Arc::clone(&grid),
                    time_index: "ts".to_string(),
                    tags: Vec::new(),
                    metric_name: None,
                },
                vec![LogicalPlan::EmptyRelation(EmptyRelation {
                    produce_one_row: false,
                    schema: Arc::new(DFSchema::empty()),
                })],
                output_schema,
                FusedOutputFormat::SeriesFrame,
            )
            .unwrap();
            let bytes = node.serialize().unwrap();
            let decoded = FusedSeries::deserialize(&bytes).unwrap();
            fn depth(node: &NativeNode) -> usize {
                1 + match &node.expr {
                    NativeExpr::Input(_) | NativeExpr::Scalar(_) => 0,
                    NativeExpr::Map { input, .. } => depth(input),
                    NativeExpr::Binary { left, right, .. } => depth(left).max(depth(right)),
                    other => panic!("unexpected node: {other:?}"),
                }
            }
            assert!(depth(decoded.tree().root()) > 64);
            let pool = pool();
            let mut execution = executor(decoded.tree(), Arc::clone(&pool));
            execution
                .push_evaluated(
                    InputId::new(0),
                    evaluated_chunk_of(
                        &schema,
                        named_metric("x", "a"),
                        0,
                        vec![Some(-1.0), None, Some(3.0)],
                        true,
                    ),
                )
                .unwrap();
            let chunks = run(&mut execution);
            assert_eq!(chunks.len(), 1);
            assert_eq!(
                sample_values(&chunks[0]),
                vec![Some(79.0), None, Some(83.0)]
            );
            assert_eq!(chunks[0].series.time.grid().unwrap().spec(), grid.spec());
            assert_eq!(chunks[0].series.metric.get("job"), Some("a"));
            assert_eq!(chunks[0].series.metric.name(), None);
            assert_eq!(pool.reserved(), 0);
        })
        .unwrap()
        .join()
        .unwrap();
}

#[test]
fn scalar_root_emits_one_unlabelled_grid_chunk() {
    let grid = grid(10, 5, 3);
    let tree = NativeTree::try_new(scalar(2.5, Arc::clone(&grid))).unwrap();
    let pool = pool();
    let mut execution = executor(&tree, Arc::clone(&pool));
    execution.end_of_input().unwrap();
    let chunk = execution.next_chunk().unwrap().unwrap();
    assert_eq!(
        chunk.series.metric,
        SeriesLabels::try_new(None, Vec::new()).unwrap(),
        "a scalar carries no metric name and no labels"
    );
    assert_eq!(chunk.series.fields.len(), 1, "one value per grid point");
    assert_eq!(sample_values(&chunk), vec![Some(2.5); 3]);
    assert_eq!(chunk.series.time.len(), 3);
    assert_eq!(
        chunk.series.time.timestamps().unwrap().as_ref(),
        grid.timestamps().unwrap().as_ref(),
        "the chunk's positions are the statement's grid"
    );
    assert!(chunk.is_last, "the one chunk closes the value it reports");
    assert!(
        execution.next_chunk().unwrap().is_none(),
        "a scalar owes one chunk and no second one"
    );
    assert_eq!(execution.state().reserved_bytes(), 0);
    assert_eq!(pool.reserved(), 0);
}

/// A pool too small for the scalar's chunk refuses it and leaves nothing reserved. The node's
/// metrics count one output batch and no input.
#[test]
fn scalar_root_reserves_before_allocating_and_counts_its_output() {
    let grid = grid(0, 1, 4);
    let tree = NativeTree::try_new(scalar(2.0, Arc::clone(&grid))).unwrap();
    let zero_pool = bounded_pool(0);
    let mut rejected = executor(&tree, Arc::clone(&zero_pool));
    rejected.end_of_input().unwrap();
    let error = rejected.next_chunk().unwrap_err();
    assert!(error.to_string().contains("memory"), "{error}");
    assert_eq!(rejected.state().reserved_bytes(), 0);
    assert_eq!(zero_pool.reserved(), 0);
    // A stopped execution is not resumed.
    assert!(rejected.next_chunk().is_err());

    let pool = pool();
    let metrics = ExecutionPlanMetricsSet::new();
    let state = NativeExecutionState::try_new(&tree, Arc::clone(&pool), None).unwrap();
    state.register_metrics(&metrics, 0);
    let mut execution = NativeExecutor::new(state);
    execution.end_of_input().unwrap();
    let chunk = execution.next_chunk().unwrap().unwrap();
    assert_eq!(sample_values(&chunk), vec![Some(2.0); 4]);
    assert!(execution.next_chunk().unwrap().is_none());
    assert_eq!(pool.reserved(), 0);
    let peak = "native.p0.root.peak_reserved_bytes";
    assert!(gauge(&metrics, peak) >= 4 * std::mem::size_of::<f64>());
    assert_eq!(count(&metrics, "root", NodeMetric::OUTPUT_BATCHES), 1);
    assert_eq!(count(&metrics, "root", NodeMetric::OUTPUT_VALUES), 4);
    assert_eq!(
        count(&metrics, "root", NodeMetric::EVALUATED_GRID_POINTS),
        4
    );
    assert_eq!(count(&metrics, "root", NodeMetric::COMPLETED_SERIES), 1);
    assert_eq!(count(&metrics, "root", NodeMetric::INPUT_BATCHES), 0);
    assert_eq!(count(&metrics, "root", NodeMetric::INPUT_SAMPLES), 0);
}

/// A scalar reads no input, so it answers before the input ends, and only once.
#[test]
fn scalar_root_settles_before_the_input_ends() {
    let tree = NativeTree::try_new(scalar(3.0, grid(0, 1, 3))).unwrap();
    let mut execution = executor(&tree, pool());
    assert_eq!(
        sample_values(&execution.next_chunk().unwrap().unwrap()),
        vec![Some(3.0); 3]
    );
    assert!(execution.next_chunk().unwrap().is_none());
    execution.end_of_input().unwrap();
    assert!(execution.next_chunk().unwrap().is_none());
    assert_eq!(execution.state().reserved_bytes(), 0);
}

/// Stopped executors do not retain the scalar grid after handing off or rejecting the value.
#[test]
fn scalar_root_releases_grid_after_success_and_memory_failure() {
    let pool = pool();
    let (mut execution, weak_grid) = {
        let grid = grid(0, 1, 3);
        let tree = NativeTree::try_new(scalar(3.0, Arc::clone(&grid))).unwrap();
        let weak = Arc::downgrade(&grid);
        (executor(&tree, Arc::clone(&pool)), weak)
    };
    let chunk = execution.next_chunk().unwrap().unwrap();
    assert!(weak_grid.upgrade().is_some());
    drop(chunk);
    execution.end_of_input().unwrap();
    assert!(execution.next_chunk().unwrap().is_none());
    assert!(weak_grid.upgrade().is_none());

    let bounded = bounded_pool(0);
    let (mut rejected, weak_grid) = {
        let grid = grid(0, 1, 3);
        let tree = NativeTree::try_new(scalar(3.0, Arc::clone(&grid))).unwrap();
        let weak = Arc::downgrade(&grid);
        (executor(&tree, Arc::clone(&bounded)), weak)
    };
    rejected.end_of_input().unwrap();
    assert!(rejected.next_chunk().is_err());
    assert_eq!(bounded.reserved(), 0);
    assert!(weak_grid.upgrade().is_none());
}

/// Non-finite values and signed zero retain their bits rather than becoming missing samples.
#[test]
fn scalar_root_preserves_nan_negative_zero_and_infinity() {
    for value in [f64::NAN, -0.0, f64::INFINITY, f64::NEG_INFINITY] {
        let tree = NativeTree::try_new(scalar(value, grid(0, 1, 1))).unwrap();
        let mut execution = executor(&tree, pool());
        execution.end_of_input().unwrap();
        let chunk = execution.next_chunk().unwrap().unwrap();
        let actual = sample_values(&chunk)[0].expect("the point holds the constant");
        assert_eq!(
            actual.to_bits(),
            value.to_bits(),
            "the constant {value} is reported bit for bit"
        );
    }
}

fn eval_time(date: Option<DateFunction>, grid: Arc<EvalGrid>) -> NativeNode {
    NativeNode {
        expr: NativeExpr::EvalTime { date },
        output: NativeType::Scalar(grid),
    }
}

fn vector_of(input: NativeNode) -> NativeNode {
    let grid = input
        .output
        .grid()
        .cloned()
        .expect("vector() reads a scalar");
    NativeNode {
        expr: NativeExpr::VectorOf {
            input: Box::new(input),
        },
        output: evaluated(grid),
    }
}

/// A binary node with at least one scalar side, typed as the compiler types it.
fn scalar_binary(left: NativeNode, right: NativeNode, matching: BinaryMatching) -> NativeNode {
    let output = match (&left.output, &right.output) {
        (NativeType::Samples(_), _) => left.output.clone(),
        _ => right.output.clone(),
    };
    NativeNode {
        expr: NativeExpr::Binary {
            left: Box::new(left),
            right: Box::new(right),
            matching,
        },
        output,
    }
}

/// `time()` reports the evaluation time in seconds, fractions included, and a date function without
/// an argument reads that time truncated to whole seconds, as Prometheus `dateWrapper` does.
#[test]
fn eval_time_reports_seconds_and_dates_of_the_grid() {
    let grid = grid(3_598_500, 1_000, 3);
    let tree = NativeTree::try_new(eval_time(None, Arc::clone(&grid))).unwrap();
    let mut execution = executor(&tree, pool());
    let chunks = run(&mut execution);
    assert_eq!(chunks.len(), 1);
    assert!(chunks[0].series.metric.tags().is_empty());
    assert_eq!(
        sample_values(&chunks[0]),
        vec![Some(3598.5), Some(3599.5), Some(3600.5)]
    );

    let tree = NativeTree::try_new(vector_of(eval_time(Some(DateFunction::Hour), grid))).unwrap();
    let pool = pool();
    let mut execution = executor(&tree, Arc::clone(&pool));
    let chunks = run(&mut execution);
    assert_eq!(chunks.len(), 1);
    assert_eq!(
        sample_values(&chunks[0]),
        vec![Some(0.0), Some(0.0), Some(1.0)]
    );
    assert_eq!(pool.reserved(), 0);
}

/// The bytes a grid's timestamps take, which is what an execution reserves for the array.
fn grid_array_bytes(grid: &EvalGrid) -> usize {
    usize::try_from(grid.spec().len).unwrap() * std::mem::size_of::<i64>()
}

/// A grid whose timestamps are still deferred, as a subquery's or an anchored step's is: the plan
/// is compiled without allocating them, and the execution that reads them allocates once.
fn deferred_grid(start: i64, step: i64, len: u64) -> Arc<EvalGrid> {
    let grid = EvalGrid::try_deferred(GridSpec::try_new(start, step, len).unwrap()).unwrap();
    assert!(!grid.is_materialized());
    Arc::new(grid)
}

/// The node that materializes a deferred grid reserves the array and keeps the reservation for its
/// lifetime, because the array outlives the chunk it was read for.
#[test]
fn a_node_that_materializes_a_deferred_grid_reserves_it_for_its_lifetime() {
    let points = 1_000u64;
    let grid = deferred_grid(0, 60_000, points);
    let array = grid_array_bytes(&grid);
    let tree = NativeTree::try_new(vector_of(eval_time(None, Arc::clone(&grid)))).unwrap();

    // One byte short of the array: the node that would allocate it is refused instead.
    let pool = bounded_pool(array - 1);
    let mut execution = executor(&tree, Arc::clone(&pool));
    let error = execution.next_chunk().unwrap_err();
    assert!(is_resources_exhausted(&error), "{error}");
    assert!(
        !grid.is_materialized(),
        "a refused node materialized the grid anyway"
    );
    assert_eq!(pool.reserved(), 0);

    // Room for the array and the chunk built from it: the query answers, and what the node keeps
    // once its chunk has been handed on is the array alone.
    let chunk = grid_chunk_bytes(&grid).unwrap();
    let pool = bounded_pool(array + chunk);
    let mut execution = executor(&tree, Arc::clone(&pool));
    assert!(execution.next_chunk().unwrap().is_some());
    assert!(
        grid.is_materialized(),
        "the node did not materialize the grid"
    );
    assert_eq!(
        execution.state().reserved_bytes(),
        array,
        "the materialized grid was not kept reserved after its chunk was handed on"
    );
    drop(execution);
    assert_eq!(
        pool.reserved(),
        0,
        "the array's reservation outlived its node"
    );
}

/// A grid the plan already materialized is charged to nobody; only the node that allocates the
/// array reserves it.
#[test]
fn a_materialized_grid_is_not_reserved_again() {
    let points = 1_000u64;
    let grid = grid(0, 60_000, points);
    let array = grid_array_bytes(&grid);
    assert!(grid.is_materialized());
    let chunk = grid_chunk_bytes(&grid).unwrap();
    let tree = NativeTree::try_new(vector_of(eval_time(None, Arc::clone(&grid)))).unwrap();
    // A pool one byte short of the array *and* the chunk: the deferred grid above needed both, and
    // this one needs the chunk alone.
    let pool = bounded_pool(array + chunk - 1);
    let mut execution = executor(&tree, Arc::clone(&pool));
    assert!(execution.next_chunk().unwrap().is_some());
    assert_eq!(execution.state().reserved_bytes(), 0);
    drop(execution);
    assert_eq!(pool.reserved(), 0);
}

/// A window reads the grid's timestamps to place every point it decides, so it materializes a
/// deferred output grid and keeps that reservation as well.
#[test]
fn a_window_reserves_the_grid_it_materializes() {
    let points = 1_000u64;
    let grid = deferred_grid(0, 60_000, points);
    let array = grid_array_bytes(&grid);
    let schema = raw_schema();
    let tree = NativeTree::try_new(window(input(), Arc::clone(&grid))).unwrap();

    // A pool short of the array refuses the window instead of letting it take the array unasked.
    let short = bounded_pool(array - 1);
    let mut execution = executor(&tree, Arc::clone(&short));
    execution
        .push_raw(InputId::new(0), raw_chunk(&schema, &[0], &[1.0], true))
        .unwrap();
    let error = execution.next_chunk().unwrap_err();
    assert!(is_resources_exhausted(&error), "{error}");
    assert!(
        !grid.is_materialized(),
        "a refused window materialized the grid anyway"
    );
    assert_eq!(short.reserved(), 0);

    // With room for the array the window keeps it while it holds the series it is evaluating.
    let pool = pool();
    let mut execution = executor(&tree, Arc::clone(&pool));
    execution
        .push_raw(InputId::new(0), raw_chunk(&schema, &[0], &[1.0], false))
        .unwrap();
    drop(execution.next_chunk().unwrap());
    assert!(
        grid.is_materialized(),
        "the window did not materialize the grid"
    );
    let held = execution.state().reserved_bytes();
    assert!(
        held >= array,
        "the window gave the grid's array back: {held} bytes held, {array} reserved for the grid"
    );
    drop(execution);
    assert_eq!(pool.reserved(), 0);
}

/// A collecting window reaches its deferred output grid for every chunk and again at the flush. The
/// node's record of its reservation keeps that to one call, so the pool counts calls rather than
/// reading the final figure.
#[test]
fn reserve_grid_reserves_the_array_once_however_often_it_is_called() {
    let grid = deferred_grid(0, 60_000, 1_000);
    let array = grid_array_bytes(&grid);
    let name = "native.window at root";
    let pool = Arc::new(GrowCallPool::new(1 << 20));
    let watched: Arc<dyn MemoryPool> = Arc::clone(&pool) as Arc<dyn MemoryPool>;
    let mut state = NodeState::new(name, Arc::new(NodeMetrics::default()), &watched);

    // A collecting window's five chunks and the flush after them: six calls, one array.
    for _ in 0..6 {
        state.buffer.reserve_grid(&grid).unwrap();
    }
    assert_eq!(
        pool.grows(name),
        vec![array],
        "the node asked the pool to admit the array more than once"
    );
    assert_eq!(state.buffer.reservation.size(), array);
    assert!(
        !grid.is_materialized(),
        "reserving for the array read the timestamps the allocation is deferred for"
    );

    // A re-estimate carries the array on top of what it measured, and reaching the grid again is
    // not a second reservation of it.
    state.buffer.resize(128).unwrap();
    assert_eq!(state.buffer.reservation.size(), array + 128);
    state.buffer.reserve_grid(&grid).unwrap();
    assert_eq!(pool.grows(name), vec![array, 128]);

    drop(state);
    assert_eq!(
        pool.reserved(),
        0,
        "the array outlived the node it was reserved for"
    );
}

/// A grid the plan already materialized is never reserved, however often a node reaches it.
#[test]
fn reserve_grid_charges_nothing_for_a_materialized_grid() {
    let grid = grid(0, 60_000, 1_000);
    assert!(grid.is_materialized());
    let name = "native.window at root";
    let pool = Arc::new(GrowCallPool::new(1 << 20));
    let watched: Arc<dyn MemoryPool> = Arc::clone(&pool) as Arc<dyn MemoryPool>;
    let mut state = NodeState::new(name, Arc::new(NodeMetrics::default()), &watched);

    for _ in 0..4 {
        state.buffer.reserve_grid(&grid).unwrap();
    }
    assert!(
        pool.grows(name).is_empty(),
        "a node reserved for an array it did not allocate"
    );
    assert_eq!(state.buffer.reservation.size(), 0);

    state.buffer.resize(64).unwrap();
    assert_eq!(pool.grows(name), vec![64]);
    assert_eq!(state.buffer.reservation.size(), 64);

    drop(state);
    assert_eq!(pool.reserved(), 0);
}

#[test]
fn vector_of_a_constant_is_one_unlabelled_series() {
    let tree = NativeTree::try_new(vector_of(scalar(4.0, grid(0, 10, 3)))).unwrap();
    let mut execution = executor(&tree, pool());
    let chunks = run(&mut execution);
    assert_eq!(chunks.len(), 1);
    assert!(chunks[0].series.metric.name().is_none());
    assert!(chunks[0].series.metric.tags().is_empty());
    assert_eq!(sample_values(&chunks[0]), vec![Some(4.0); 3]);
}

#[test]
fn a_varying_scalar_is_broadcast_on_its_side() {
    let grid = grid(1_000, 1_000, 3);
    let schema = evaluated_schema(Arc::clone(&grid));
    let vector = || evaluated_input(Arc::clone(&grid));
    let time = || eval_time(None, Arc::clone(&grid));
    let gt_bool = BinaryMatching {
        return_bool: true,
        ..binary_matching(BinaryOp::Gt)
    };
    let cases = [
        (
            scalar_binary(vector(), time(), binary_matching(BinaryOp::Sub)),
            vec![Some(9.0), Some(18.0), Some(27.0)],
        ),
        (
            scalar_binary(time(), vector(), binary_matching(BinaryOp::Sub)),
            vec![Some(-9.0), Some(-18.0), Some(-27.0)],
        ),
        (
            scalar_binary(vector(), time(), gt_bool),
            vec![Some(1.0), Some(1.0), Some(1.0)],
        ),
    ];
    for (root, expected) in cases {
        let tree = NativeTree::try_new(root).unwrap();
        let pool = pool();
        let mut execution = executor(&tree, Arc::clone(&pool));
        let input = execution.state().input_ids(0).next().unwrap();
        execution
            .push_evaluated(
                input,
                evaluated_chunk_of(
                    &schema,
                    named_metric("x", "a"),
                    0,
                    vec![Some(10.0), Some(20.0), Some(30.0)],
                    true,
                ),
            )
            .unwrap();
        let chunks = run(&mut execution);
        assert_eq!(chunks.len(), 1);
        assert_eq!(chunks[0].series.metric.name(), None, "the name is dropped");
        assert_eq!(chunks[0].series.metric.get("job"), Some("a"));
        assert_eq!(sample_values(&chunks[0]), expected);
        assert_eq!(pool.reserved(), 0);
    }
}

/// A per-point scalar reaches native histogram samples with the forms a constant scalar has, where
/// the dynamic kernel used to refuse every histogram vector.
#[test]
fn a_varying_scalar_scales_native_histograms() {
    let grid = grid(600_000, 600_000, 2);
    let schema = evaluated_schema(Arc::clone(&grid));
    let tree = NativeTree::try_new(scalar_binary(
        evaluated_input(Arc::clone(&grid)),
        eval_time(None, Arc::clone(&grid)),
        binary_matching(BinaryOp::Mul),
    ))
    .unwrap();
    let mut execution = executor(&tree, pool());
    let input = execution.state().input_ids(0).next().unwrap();
    let table = histogram_table(1, 4);
    execution
        .push_evaluated(
            input,
            evaluated_histogram_chunk_of(
                &schema,
                metric(),
                0,
                vec![Some(0), Some(0)],
                &table,
                true,
            ),
        )
        .unwrap();
    let chunks = run(&mut execution);
    assert_eq!(chunks.len(), 1);
    assert!(
        chunks[0].series.metric.name().is_none(),
        "the name is dropped"
    );
    let field = chunks[0].series.fields.get(0).expect("one field");
    let scaled = chunks[0]
        .series
        .time
        .positions()
        .map(|(position, row)| match field.sample(row) {
            SampleRef::Histogram(view) => (position, view.count, view.sum),
            SampleRef::Missing => panic!("position {position} of the answer holds no sample"),
            SampleRef::Float(value) => {
                panic!("position {position} of the answer is the float {value}")
            }
        })
        .collect::<Vec<_>>();
    assert_eq!(
        scaled,
        vec![(0, 2_400.0, 2_400.0), (1, 4_800.0, 4_800.0)],
        "each histogram is scaled by its own evaluation time in seconds"
    );
}

/// A dynamic scalar reserves the histograms its kernel copies before it copies them: a budget that
/// holds the chunk and the float workspace is refused, and the reservation that admits the chunk
/// covers the payload of the histograms the kernel builds.
#[test]
fn a_dynamic_scalar_reserves_the_histograms_its_kernel_copies() {
    const ROWS: u64 = 256;
    let grid = grid(0, 1_000, ROWS);
    let schema = evaluated_schema(Arc::clone(&grid));
    let tree = NativeTree::try_new(scalar_binary(
        evaluated_input(Arc::clone(&grid)),
        eval_time(None, Arc::clone(&grid)),
        binary_matching(BinaryOp::Mul),
    ))
    .unwrap();
    let table = histogram_table(ROWS as usize, 64);
    let chunk = || {
        evaluated_histogram_chunk_of(
            &schema,
            metric(),
            0,
            (0..ROWS).map(|row| Some(row as u32)).collect(),
            &table,
            true,
        )
    };
    let held = evaluated_bytes(&chunk());
    // The kernel's table holds the same bucket counts as this one, so it costs about as much.
    let payload = histogram_table_bytes(&table);

    let tight = bounded_pool(held + payload / 2);
    let mut execution = executor(&tree, Arc::clone(&tight));
    let input = execution.state().input_ids(0).next().unwrap();
    execution.push_evaluated(input, chunk()).unwrap();
    let error = match execution.finish() {
        Ok(_) => panic!("the histogram answer was built without reserving it"),
        Err(error) => error,
    };
    assert!(
        matches!(error.find_root(), DataFusionError::ResourcesExhausted(_)),
        "{error}"
    );
    assert_eq!(tight.reserved(), 0);

    let pool = bounded_pool(1 << 30);
    let mut execution = executor(&tree, Arc::clone(&pool));
    let metrics = metrics_of(&execution);
    let input = execution.state().input_ids(0).next().unwrap();
    execution.push_evaluated(input, chunk()).unwrap();
    let chunks = execution.finish().unwrap();
    assert_eq!(chunks.len(), 1);
    let answer = chunks[0].series.fields.as_slice()[0].dense();
    let answer_table = match answer {
        Some(DenseSamplesRef::Histogram(histograms)) => Arc::clone(histograms.batch()),
        Some(DenseSamplesRef::Mixed(mixed)) => Arc::clone(mixed.histograms().batch()),
        _ => panic!("a scaled histogram vector answers histogram samples"),
    };
    let answer_payload = histogram_table_bytes(&answer_table);
    let peak = gauge(&metrics, "native.p0.root.peak_reserved_bytes");
    assert!(
        peak >= held + answer_payload,
        "the root reserved {peak} bytes, less than the {held} its chunk and the {answer_payload} \
         the histograms it builds take"
    );
    assert_eq!(pool.reserved(), 0);
}

#[test]
fn scalars_combine_point_by_point_when_one_varies() {
    let grid = grid(10_000, 10_000, 2);
    let time = || eval_time(None, Arc::clone(&grid));
    let sixty = || scalar(60.0, Arc::clone(&grid));
    let cases = [
        (time(), sixty(), vec![Some(-50.0), Some(-40.0)]),
        (sixty(), time(), vec![Some(50.0), Some(40.0)]),
        (time(), time(), vec![Some(0.0), Some(0.0)]),
    ];
    for (left, right, expected) in cases {
        let tree = NativeTree::try_new(scalar_binary(left, right, binary_matching(BinaryOp::Sub)))
            .unwrap();
        assert!(matches!(tree.root().output, NativeType::Scalar(_)));
        let mut execution = executor(&tree, pool());
        let chunks = run(&mut execution);
        assert_eq!(chunks.len(), 1);
        assert_eq!(sample_values(&chunks[0]), expected);
    }
}

fn parameterized(
    input: NativeNode,
    op: ParameterizedOp,
    parameters: Vec<NativeNode>,
) -> NativeNode {
    let output = input.output.clone();
    NativeNode {
        expr: NativeExpr::ParameterizedMap {
            input: Box::new(input),
            op,
            parameters,
        },
        output,
    }
}

/// Runs `root` over one vector series `x{job="a"}` and returns the one answer.
fn run_parameterized(root: NativeNode, vector: Vec<Option<f64>>) -> EvaluatedChunk {
    let schema = evaluated_schema(root.output.grid().cloned().unwrap());
    let tree = NativeTree::try_new(root).unwrap();
    let pool = pool();
    let mut execution = executor(&tree, Arc::clone(&pool));
    let input = execution.state().input_ids(0).next().unwrap();
    execution
        .push_evaluated(
            input,
            evaluated_chunk_of(&schema, named_metric("x", "a"), 0, vector, true),
        )
        .unwrap();
    let mut chunks = run(&mut execution);
    assert_eq!(chunks.len(), 1);
    assert_eq!(pool.reserved(), 0);
    chunks.remove(0)
}

/// `clamp(vector(1), 0, time())`: the constant parameter is reserved before its values are built,
/// so on a 2^60-point grid the pool refuses it instead of the allocation failing.
#[test]
fn a_constant_parameter_is_reserved_before_it_is_built() {
    let grid = Arc::new(EvalGrid::try_deferred(GridSpec::try_new(0, 1, 1 << 60).unwrap()).unwrap());
    let root = parameterized(
        vector_of(scalar(1.0, Arc::clone(&grid))),
        ParameterizedOp::Clamp,
        vec![scalar(0.0, Arc::clone(&grid)), eval_time(None, grid)],
    );
    let tree = NativeTree::try_new(root).unwrap();
    let pool = bounded_pool(1 << 20);
    let mut execution = executor(&tree, Arc::clone(&pool));
    execution.end_of_input().unwrap();
    let error = execution.next_chunk().unwrap_err();
    assert!(
        matches!(error.find_root(), DataFusionError::ResourcesExhausted(_)),
        "{error}"
    );
    assert_eq!(pool.reserved(), 0);
}

/// A parameter is read at each point, as Prometheus reads it at each step: `round` rounds every
/// point to its own nearest.
#[test]
fn a_map_reads_its_scalar_parameter_at_each_point() {
    let grid = grid(1_000, 9_000, 2);
    let root = parameterized(
        evaluated_input(Arc::clone(&grid)),
        ParameterizedOp::Round,
        vec![eval_time(None, grid)],
    );
    let chunk = run_parameterized(root, vec![Some(12.4), Some(17.0)]);
    assert_eq!(chunk.series.metric.name(), None, "the name is dropped");
    assert_eq!(chunk.series.metric.get("job"), Some("a"));
    assert_eq!(sample_values(&chunk), vec![Some(12.0), Some(20.0)]);
}

/// `clamp` with a maximum below its minimum at a point has no value there, which is Prometheus'
/// empty vector for that step; a constant parameter beside a varying one is read as the constant.
#[test]
fn clamp_with_a_varying_bound_has_no_value_where_max_is_below_min() {
    let grid = grid(0, 1_000, 3);
    // `time() - 1` is -1, 0 and 1.
    let max = scalar_binary(
        eval_time(None, Arc::clone(&grid)),
        scalar(1.0, Arc::clone(&grid)),
        binary_matching(BinaryOp::Sub),
    );
    let root = parameterized(
        evaluated_input(Arc::clone(&grid)),
        ParameterizedOp::Clamp,
        vec![scalar(0.0, grid), max],
    );
    let chunk = run_parameterized(root, vec![Some(7.0), Some(3.0), Some(5.0)]);
    assert_eq!(
        decided(std::slice::from_ref(&chunk)),
        vec![(1, Some(0.0)), (2, Some(1.0))]
    );
}

/// A closing chunk whose every point has `clamp`'s maximum below its minimum keeps no value, and is
/// still handed over, empty, under the labels the map produces: a consumer tells "nothing more here"
/// from "no more input" by that chunk alone.
#[test]
fn a_closing_chunk_that_keeps_no_value_is_handed_over_empty() {
    let grid = grid(0, 1_000, 2);
    let root = parameterized(
        evaluated_input(Arc::clone(&grid)),
        ParameterizedOp::Clamp,
        vec![scalar(5.0, Arc::clone(&grid)), eval_time(None, grid)],
    );
    let chunk = run_parameterized(root, vec![Some(5.0), Some(6.0)]);
    assert!(chunk.is_last);
    assert_eq!(chunk.series.time.len(), 0);
    assert_eq!(chunk.series.metric.name(), None, "the name is dropped");
    assert_eq!(chunk.series.metric.get("job"), Some("a"));
}

/// `max_of(a, b)` and `min_of(a, b)` against Go's `math.Max` / `math.Min`, whose signed-zero, NaN
/// and infinity rules differ from `f64::max` / `f64::min`. `max_min_cases.txt` holds Go's answers;
/// the first operand is the map's input and the second its constant parameter.
#[test]
fn max_of_and_min_of_follow_go() {
    let bits = |text: &str| f64::from_bits(u64::from_str_radix(text, 16).unwrap());
    let same = |a: f64, b: f64| a.to_bits() == b.to_bits() || (a.is_nan() && b.is_nan());
    let mut checked = 0;
    for line in include_str!("../../map/max_min_cases.txt")
        .lines()
        .filter(|line| !line.starts_with('#'))
    {
        let values: Vec<f64> = line.split_whitespace().map(bits).collect();
        let (a, b) = (values[0], values[1]);
        for (op, expected) in [
            (ParameterizedOp::MaxOf, values[2]),
            (ParameterizedOp::MinOf, values[3]),
        ] {
            let grid = grid(0, 1_000, 1);
            let root = parameterized(
                scalar_of(evaluated_input(Arc::clone(&grid))),
                op,
                vec![scalar(b, grid)],
            );
            let answer = sample_values(&run_parameterized(root, vec![Some(a)]));
            assert_eq!(answer.len(), 1, "{op:?}({a}, {b})");
            let answered = answer[0].expect("the one point holds a value");
            assert!(
                same(answered, expected),
                "{op:?}({a}, {b}) answered {answered}"
            );
        }
        checked += 1;
    }
    assert_eq!(checked, 64);
}

/// A constant input is materialized by the map, as a constant parameter is: `max_of(0, time())`
/// reads the call's first operand off its binding and pairs it with the varying second one.
#[test]
fn a_constant_input_is_read_against_its_parameter() {
    // `time()` reports 1 and 10 seconds on this grid.
    let grid = grid(1_000, 9_000, 2);
    let root = parameterized(
        scalar(0.0, Arc::clone(&grid)),
        ParameterizedOp::MaxOf,
        vec![eval_time(None, grid)],
    );
    let tree = NativeTree::try_new(root).unwrap();
    let pool = pool();
    let mut execution = executor(&tree, Arc::clone(&pool));
    execution.end_of_input().unwrap();
    let chunk = execution.next_chunk().unwrap().unwrap();
    assert_eq!(
        chunk.series.metric,
        SeriesLabels::try_new(None, Vec::new()).unwrap(),
        "a scalar carries no metric name and no labels"
    );
    assert_eq!(sample_values(&chunk), vec![Some(1.0), Some(10.0)]);
    assert!(chunk.is_last, "the one chunk closes the value it reports");
    assert!(
        execution.next_chunk().unwrap().is_none(),
        "a scalar owes one chunk and no second one"
    );
    assert_eq!(execution.state().reserved_bytes(), 0);
    assert_eq!(pool.reserved(), 0);
}

/// The scalar `min_of` answers is what `vector(...)` materializes, so the value a call computes
/// reaches a vector consumer unchanged: `vector(min_of(time(), 1))` is `min(time(), 1)`.
#[test]
fn a_scalar_function_answers_the_vector_it_is_wrapped_in() {
    let grid = grid(0, 1_000, 3);
    let root = vector_of(parameterized(
        eval_time(None, Arc::clone(&grid)),
        ParameterizedOp::MinOf,
        vec![scalar(1.0, grid)],
    ));
    let tree = NativeTree::try_new(root).unwrap();
    let pool = pool();
    let mut execution = executor(&tree, Arc::clone(&pool));
    execution.end_of_input().unwrap();
    let chunk = execution.next_chunk().unwrap().unwrap();
    assert_eq!(chunk.series.fields.len(), 1);
    assert_eq!(sample_values(&chunk), vec![Some(0.0), Some(1.0), Some(1.0)]);
    assert!(
        execution.next_chunk().unwrap().is_none(),
        "the vector owes one chunk and no second one"
    );
    assert_eq!(pool.reserved(), 0);
}

fn scalar_of(input: NativeNode) -> NativeNode {
    let grid = input
        .output
        .grid()
        .expect("scalar() needs evaluated input")
        .clone();
    NativeNode {
        expr: NativeExpr::ScalarOf {
            input: Box::new(input),
        },
        output: NativeType::Scalar(grid),
    }
}

fn sample_values(chunk: &EvaluatedChunk) -> Vec<Option<f64>> {
    field_values(chunk, 0)
}

/// The values field `index` carries, one per row the chunk holds.
fn field_values(chunk: &EvaluatedChunk, index: usize) -> Vec<Option<f64>> {
    let field = chunk
        .series
        .fields
        .get(index)
        .unwrap_or_else(|| panic!("the chunk carries no field {index}"));
    field
        .iter()
        .map(|sample| match sample {
            SampleRef::Float(value) => Some(value),
            _ => None,
        })
        .collect()
}

/// The start timestamp of the histogram at every position of a chunk, in grid order.
fn histogram_starts(chunk: &EvaluatedChunk) -> Vec<Option<i64>> {
    let mut cursor = chunk.series.fields.as_slice()[0].cursor();
    chunk
        .series
        .time
        .positions()
        .filter_map(|(_, row)| match cursor.at(row) {
            SampleRef::Histogram(view) => Some(view.start_timestamp),
            _ => None,
        })
        .collect()
}

fn series_start(chunk: &EvaluatedChunk) -> usize {
    chunk
        .series
        .time
        .first_position()
        // An empty chunk carries no row, but where it sits is still what it addresses: a closing
        // chunk that holds nothing is handed over exactly so the consumer learns it closed.
        .or_else(|| chunk.series.time.as_grid_range().map(GridRange::start))
        .expect("every chunk in these tests is addressed on a grid")
}

/// The absolute start and the values of every chunk, which is what addressing means here.
fn addressed(chunks: &[EvaluatedChunk]) -> Vec<(usize, Vec<Option<f64>>)> {
    chunks
        .iter()
        .map(|chunk| (series_start(chunk), sample_values(chunk)))
        .collect()
}

/// Every decided position of a chunk stream with its value, in absolute grid order. Positions come
/// from the axis: a chunk's rows may form non-adjacent runs, so `start + row` is not a position.
fn decided(chunks: &[EvaluatedChunk]) -> Vec<(usize, Option<f64>)> {
    chunks
        .iter()
        .flat_map(|chunk| {
            let values = sample_values(chunk);
            chunk
                .series
                .time
                .positions()
                .map(|(position, row)| {
                    (
                        position,
                        *values.get(row).expect("one value per carried row"),
                    )
                })
                .collect::<Vec<_>>()
        })
        .collect()
}

/// Registers the execution's node metrics into a fresh set before it does any work.
fn metrics_of(execution: &NativeExecutor) -> ExecutionPlanMetricsSet {
    let metrics = ExecutionPlanMetricsSet::new();
    execution.state().register_metrics(&metrics, 0);
    metrics
}

/// Weak handles to every node's metrics, root first; a dead handle means the node was dropped.
fn node_metrics(execution: &NativeExecutor) -> Vec<Weak<NodeMetrics>> {
    fn walk(node: &RuntimeNode, out: &mut Vec<Weak<NodeMetrics>>) {
        out.push(Arc::downgrade(&node.metrics));
        match &node.op {
            RuntimeOp::Input(_) | RuntimeOp::Scalar | RuntimeOp::EvalTime { .. } => {}
            RuntimeOp::ScalarOf { input, .. } => walk(input, out),
            RuntimeOp::Instant { input, .. }
            | RuntimeOp::Window { input, .. }
            | RuntimeOp::Merge { input, .. }
            | RuntimeOp::Map { input, .. }
            | RuntimeOp::Timestamp { input, .. }
            | RuntimeOp::Aggregate { input, .. }
            | RuntimeOp::Vector { input, .. }
            | RuntimeOp::VectorOf { input, .. } => walk(input, out),
            RuntimeOp::Binary { left, right, .. } | RuntimeOp::Broadcast { left, right, .. } => {
                walk(left, out);
                walk(right, out);
            }
            RuntimeOp::ParameterizedTopK {
                input, parameter, ..
            }
            | RuntimeOp::ParameterizedAggregate {
                input, parameter, ..
            }
            | RuntimeOp::ParameterizedWindow {
                input, parameter, ..
            } => {
                walk(input, out);
                if let Some(parameter) = parameter {
                    walk(parameter, out);
                }
            }
            RuntimeOp::ParameterizedHistogram {
                input, parameters, ..
            } => {
                walk(input, out);
                for parameter in parameters.iter().flatten() {
                    walk(parameter, out);
                }
            }
            RuntimeOp::ParameterizedMap {
                input, parameters, ..
            } => {
                walk(input, out);
                for parameter in parameters {
                    walk(parameter, out);
                }
            }
        }
    }
    let mut out = Vec::new();
    walk(&execution.state().live.as_ref().unwrap().root, &mut out);
    out
}

/// The count `metric` of the node called `name`.
fn count(set: &ExecutionPlanMetricsSet, name: &str, metric: &str) -> usize {
    let full = format!("native.{name}.{metric}");
    match set.clone_inner().sum_by_name(&full) {
        Some(MetricValue::Count { count, .. }) => count.value(),
        other => panic!("no count named {full}: {other:?}"),
    }
}

/// The gauge called `name` — its full registered name — read from `set`.
fn gauge(set: &ExecutionPlanMetricsSet, name: &str) -> usize {
    match set.clone_inner().sum_by_name(name) {
        Some(MetricValue::Gauge { gauge, .. }) => gauge.value(),
        other => panic!("no gauge named {name}: {other:?}"),
    }
}

/// Whether the root node still holds the payload its kind keeps. The trees these tests build have
/// one node of that kind, at the root.
fn root_holds(execution: &NativeExecutor, holds: fn(&RuntimeOp) -> bool) -> bool {
    execution
        .state()
        .live
        .as_ref()
        .is_some_and(|live| holds(&live.root.op))
}

/// The payload a window root holds: its range evaluator.
fn holds_window(op: &RuntimeOp) -> bool {
    matches!(
        op,
        RuntimeOp::Window {
            window: Some(_),
            ..
        }
    )
}

/// The payload an instant root holds: the chunks of the series it is gathering.
fn holds_instant(op: &RuntimeOp) -> bool {
    matches!(op, RuntimeOp::Instant { .. })
}

/// The payload a binary root holds: the operands it retained.
fn holds_binary(op: &RuntimeOp) -> bool {
    matches!(op, RuntimeOp::Binary { .. })
}

/// Whether the root is the leaf that reads the first routing slot, which is what a tree of one
/// input is.
fn holds_input(op: &RuntimeOp) -> bool {
    matches!(op, RuntimeOp::Input(id) if id.index() == 0)
}

/// Both queued input and retained operation payload must die before their reservations return.
#[test]
fn terminal_teardown_drops_payloads_before_returning_reservations() {
    for retained in [false, true] {
        let watched = Arc::new(DropOrderPool {
            inner: GreedyMemoryPool::new(1 << 20),
            watch: std::sync::Mutex::new(None),
            released: AtomicBool::new(false),
            retained_on_release: AtomicBool::new(false),
        });
        let pool: Arc<dyn MemoryPool> = watched.clone();
        let grid = grid(0, 1, 1);
        let schema = evaluated_schema(Arc::clone(&grid));
        let root = if retained {
            binary_of(
                evaluated_input(Arc::clone(&grid)),
                evaluated_input(Arc::clone(&grid)),
                binary_matching(BinaryOp::Add),
            )
        } else {
            evaluated_input(Arc::clone(&grid))
        };
        let tree = NativeTree::try_new(root).unwrap();
        let mut execution = executor(&tree, Arc::clone(&pool));
        let metrics = metrics_of(&execution);
        let table = histogram_table(1, 2);
        let weak = Arc::downgrade(&table);
        let chunk = evaluated_histogram_chunk_of(&schema, metric(), 0, vec![Some(0)], &table, true);
        drop(table);
        execution.push_evaluated(InputId::new(0), chunk).unwrap();
        if retained {
            assert!(execution.next_chunk().unwrap().is_none());
        }
        assert!(weak.upgrade().is_some());
        assert!(pool.reserved() > 0);
        let consumer = if retained {
            "native.binary at root"
        } else {
            "native.input at root (source_index=0)"
        };
        *watched.watch.lock().unwrap() = Some((consumer.to_string(), weak.clone()));

        // Invalid routing fails while the queue or operation payload is still held.
        let invalid = if retained { 2 } else { 1 };
        let error = execution
            .push_evaluated(
                InputId::new(invalid),
                evaluated_chunk(&schema, 0, vec![1.0], true),
            )
            .unwrap_err();
        assert!(error.to_string().contains("no input"), "{error}");
        assert!(watched.released.load(Ordering::SeqCst));
        assert!(
            !watched.retained_on_release.load(Ordering::SeqCst),
            "{consumer}"
        );
        assert!(weak.upgrade().is_none());
        assert!(execution.state().live.is_none());
        assert_eq!(pool.reserved(), 0);
        assert_eq!(gauge(&metrics, "native.root.current_reserved_bytes"), 0);
        assert!(gauge(&metrics, "native.p0.root.peak_reserved_bytes") > 0);
        assert!(
            execution
                .next_chunk()
                .unwrap_err()
                .to_string()
                .contains("stopped after an earlier error")
        );
    }
}

/// A window finish failure is reported before its live execution and reservation are dropped.
#[test]
fn finishing_a_window_propagates_its_error_and_drops_the_live_tree() {
    let tree = NativeTree::try_new(window(input(), grid(0, 60_000, 4))).unwrap();
    let pool = pool();
    let mut execution = executor(&tree, Arc::clone(&pool));
    let metrics = metrics_of(&execution);
    let nodes = node_metrics(&execution);
    let schema = raw_schema();
    execution
        .push_raw(InputId::new(0), raw_chunk(&schema, &[0], &[1.0], false))
        .unwrap();
    drop(execution.next_chunk().unwrap());
    assert!(pool.reserved() > 0);
    // The input node normally reports the truncation first. Clear both of its flags so the window's
    // own finish reports it, under the window's context.
    let slot = &mut execution.state.live.as_mut().unwrap().inputs[0];
    slot.open_source_series = false;
    slot.open_queued_series = false;
    execution.end_of_input().unwrap();
    let error = execution.next_chunk().unwrap_err();
    assert!(
        error.to_string().contains("native.window at root"),
        "{error}"
    );
    assert!(
        error.to_string().contains("ended before the last chunk"),
        "{error}"
    );
    assert!(execution.state().live.is_none());
    assert!(nodes.iter().all(|node| node.upgrade().is_none()));
    assert_eq!(pool.reserved(), 0);
    assert_eq!(gauge(&metrics, "native.root.current_reserved_bytes"), 0);
    assert!(gauge(&metrics, "native.p0.root.peak_reserved_bytes") > 0);
    assert!(
        execution
            .next_chunk()
            .unwrap_err()
            .to_string()
            .contains("stopped after an earlier error")
    );
}

/// The zero-input scalar operations retain their binding while live, not after completion.
#[test]
fn scalar_operations_drop_their_grid_and_topology_on_finish_or_failure() {
    for vector in [false, true] {
        for fails in [false, true] {
            let grid = grid(0, 1, 2);
            let weak = Arc::downgrade(&grid);
            let time = eval_time(None, Arc::clone(&grid));
            let tree = NativeTree::try_new(if vector { vector_of(time) } else { time }).unwrap();
            let pool = if fails { bounded_pool(0) } else { pool() };
            let mut execution = executor(&tree, Arc::clone(&pool));
            let nodes = node_metrics(&execution);
            drop(tree);
            drop(grid);
            execution.end_of_input().unwrap();
            if fails {
                assert!(execution.next_chunk().is_err());
            } else {
                drop(execution.next_chunk().unwrap().unwrap());
                assert!(execution.next_chunk().unwrap().is_none());
            }
            assert!(weak.upgrade().is_none());
            assert!(execution.state().live.is_none());
            assert!(nodes.iter().all(|node| node.upgrade().is_none()));
            assert_eq!(pool.reserved(), 0);
            let error = execution.next_chunk().unwrap_err();
            let expected = if fails {
                "stopped after an earlier error"
            } else {
                "already finished"
            };
            assert!(error.to_string().contains(expected), "{error}");
        }
    }
}

/// The grid is compared by identity: a window evaluating on a copy of its output grid would produce
/// the same timestamps and values.
#[test]
fn a_window_over_raw_input_evaluates_onto_its_own_grid() {
    let out_grid = grid(0, 60_000, 4);
    let tree = NativeTree::try_new(window(input(), Arc::clone(&out_grid))).unwrap();
    let schema = raw_schema();
    let chunk = raw_chunk(
        &schema,
        &[0, 60_000, 120_000, 180_000, 240_000],
        &[1.0, 2.0, 3.0, 4.0, 5.0],
        true,
    );

    let mut execution = executor(&tree, pool());
    execution.push_raw(InputId::new(0), chunk.clone()).unwrap();
    let out = run(&mut execution);

    // The same samples, evaluated by the evaluator this runtime wraps.
    let mut evaluator = RangeEvaluator::try_new(
        &schema,
        Arc::clone(&out_grid),
        RangeWindow {
            range_ms: 300_000,
            offset_ms: 0,
            anchor_ms: None,
            modifier: None,
        },
        RangeFunction::LastOverTime,
    )
    .unwrap();
    let expected: Vec<(usize, Vec<Option<f64>>)> = evaluator
        .push(&chunk)
        .unwrap()
        .iter()
        .map(|produced| (series_start(produced), sample_values(produced)))
        .collect();
    evaluator.finish().unwrap();

    assert_eq!(out.len(), 1, "one closed series, one chunk");
    for chunk in &out {
        assert!(
            Arc::ptr_eq(chunk.series.time.grid().expect("a grid chunk"), &out_grid),
            "the chunk is addressed on a grid that is not the window's output grid"
        );
        assert_eq!(
            chunk.series.time.grid().expect("a grid chunk").spec(),
            out_grid.spec()
        );
        assert!(chunk.is_last);
    }
    assert_eq!(
        addressed(&out),
        vec![(0, vec![Some(1.0), Some(2.0), Some(3.0), Some(4.0)])]
    );
    assert_eq!(addressed(&out), expected);
}

/// Timestamp projection charges its grid-sized workspace to the pool and releases it on failure.
#[test]
fn timestamp_projection_workspace_failure_releases_runtime() {
    let schema = evaluated_schema(grid(0, 1, 10_000));
    let input = NativeNode {
        expr: NativeExpr::Input(BoundInput {
            source_index: 0,
            output: NativeType::Samples(Arc::clone(&schema)),
            ordering: SeriesOrdering::Contiguous,
            time_unit: Default::default(),
        }),
        output: NativeType::Samples(Arc::clone(&schema)),
    };
    let tree = NativeTree::try_new(NativeNode {
        expr: NativeExpr::Timestamp {
            input: Box::new(input),
        },
        output: NativeType::Samples(schema),
    })
    .unwrap();
    let pool = bounded_pool(4096);
    let mut execution = executor(&tree, Arc::clone(&pool));
    execution
        .push_evaluated(
            InputId::new(0),
            evaluated_chunk(&evaluated_schema(grid(0, 1, 10_000)), 0, vec![1.0], true),
        )
        .unwrap();
    assert!(
        execution
            .next_chunk()
            .is_err_and(|error| is_resources_exhausted(&error))
    );
    assert_eq!(pool.reserved(), 0);
    assert_eq!(execution.state().reserved_bytes(), 0);
}

/// The outer grid is 90 s offset by 30 s, so a layer that resampled onto its consumer's grid would
/// change the addressing of every chunk.
#[test]
fn a_window_map_window_chain_keeps_each_layer_on_its_own_grid() {
    let inner_grid = grid(0, 60_000, 5);
    let outer_grid = grid(30_000, 90_000, 3);
    let inner = || {
        window_with(
            input(),
            RangeFunction::LastOverTime,
            120_000,
            None,
            Arc::clone(&inner_grid),
        )
    };
    let mapped = || map(inner(), vec![MathOp::Abs]);
    let chain = || {
        window_with(
            map(inner(), vec![MathOp::Abs]),
            RangeFunction::LastOverTime,
            240_000,
            Some(Arc::clone(&inner_grid)),
            Arc::clone(&outer_grid),
        )
    };
    let schema = raw_schema();
    let chunk = raw_chunk(
        &schema,
        &[0, 60_000, 120_000, 180_000, 240_000],
        &[-1.0, -2.0, -3.0, -4.0, -5.0],
        true,
    );

    // Down to the map, on its own: the map's chunks stay addressed on the inner window's grid.
    let map_tree = NativeTree::try_new(mapped()).unwrap();
    let mut map_execution = executor(&map_tree, pool());
    map_execution
        .push_raw(InputId::new(0), chunk.clone())
        .unwrap();
    let mapped_chunks = run(&mut map_execution);
    assert_eq!(mapped_chunks.len(), 1);
    for chunk in &mapped_chunks {
        assert!(
            Arc::ptr_eq(chunk.series.time.grid().expect("a grid chunk"), &inner_grid),
            "the map handed over a chunk that is not addressed on the inner grid"
        );
    }
    assert_eq!(mapped_chunks[0].series.time.len(), 5);
    assert_eq!(
        addressed(&mapped_chunks),
        vec![(
            0,
            vec![Some(1.0), Some(2.0), Some(3.0), Some(4.0), Some(5.0)]
        )]
    );

    // The whole chain: only the outer window's grid leaves the tree.
    let chain_tree = NativeTree::try_new(chain()).unwrap();
    let mut chain_execution = executor(&chain_tree, pool());
    chain_execution
        .push_raw(InputId::new(0), chunk.clone())
        .unwrap();
    let out = run(&mut chain_execution);
    assert_eq!(out.len(), 1);
    for chunk in &out {
        assert!(
            Arc::ptr_eq(chunk.series.time.grid().expect("a grid chunk"), &outer_grid),
            "the chain handed over a chunk that is not addressed on the outer grid"
        );
    }
    assert_eq!(out[0].series.time.len(), 3);
    assert_eq!(
        addressed(&out),
        vec![(0, vec![Some(1.0), Some(3.0), Some(4.0)])]
    );

    // The same chain driven by hand, one kernel at a time.
    let mut inner_evaluator = RangeEvaluator::try_new(
        &schema,
        Arc::clone(&inner_grid),
        RangeWindow {
            range_ms: 120_000,
            offset_ms: 0,
            anchor_ms: None,
            modifier: None,
        },
        RangeFunction::LastOverTime,
    )
    .unwrap();
    let inner_series = inner_evaluator.push(&chunk).unwrap().unwrap();
    inner_evaluator.finish().unwrap();
    let map_schema = evaluated_schema(Arc::clone(&inner_grid));
    let mapped_chunk = map_chunk(
        &map_schema,
        &inner_series,
        &[MapOp::Math(MathOp::Abs)],
        &mut |_| Ok(()),
    )
    .unwrap()
    .expect("`abs` maps every position, so the chunk keeps its rows");
    assert!(
        Arc::ptr_eq(
            mapped_chunk.series.time.grid().expect("a grid chunk"),
            &inner_grid
        ),
        "the map kernel moved the inner grid"
    );
    let mut outer_evaluator = RangeEvaluator::try_new(
        &map_schema,
        Arc::clone(&outer_grid),
        RangeWindow {
            range_ms: 240_000,
            offset_ms: 0,
            anchor_ms: None,
            modifier: None,
        },
        RangeFunction::LastOverTime,
    )
    .unwrap();
    let outer_series = outer_evaluator
        .push_series(&mapped_chunk.series, mapped_chunk.is_last)
        .unwrap()
        .unwrap();
    outer_evaluator.finish().unwrap();
    assert_eq!(
        addressed(&out),
        vec![(series_start(&outer_series), sample_values(&outer_series))]
    );
}

#[test]
fn a_downstream_window_emits_before_its_input_series_ends() {
    // 60 s inner grid, 120 s outer grid, so the inner series settles outer points as it arrives.
    let inner_grid = grid(0, 60_000, 5);
    let outer_grid = grid(0, 120_000, 3);
    let tree = NativeTree::try_new(window_with(
        evaluated_input(Arc::clone(&inner_grid)),
        RangeFunction::LastOverTime,
        240_000,
        Some(Arc::clone(&inner_grid)),
        Arc::clone(&outer_grid),
    ))
    .unwrap();
    let schema = evaluated_schema(Arc::clone(&inner_grid));

    // The first piece covers inner positions 0..3; the series is still open after it.
    let head = evaluated_chunk(&schema, 0, vec![1.0, 2.0, 3.0], false);
    let tail = evaluated_chunk(&schema, 3, vec![4.0, 5.0], true);

    let mut execution = executor(&tree, pool());
    let metrics = metrics_of(&execution);
    execution.push_evaluated(InputId::new(0), head).unwrap();

    let mut early = Vec::new();
    while let Some(chunk) = execution.next_chunk().unwrap() {
        early.push(chunk);
    }
    assert!(
        !early.is_empty(),
        "the outer window buffered its input: nothing came out before the series ended"
    );
    // The piece settled outer points 0 and 1: their windows end inside it, at the inner values
    // 1.0 and 3.0.
    assert_eq!(
        decided(&early),
        vec![(0, Some(1.0)), (1, Some(3.0))],
        "the outer window did not report the points its input had already settled"
    );
    for chunk in &early {
        assert!(
            !chunk.is_last,
            "the series cannot close before its last piece"
        );
    }
    // The open outer series is still accounted for: the pieces handed over are what it holds.
    assert_eq!(
        count(&metrics, "root", NodeMetric::COMPLETED_SERIES),
        0,
        "a series closed before its last piece arrived"
    );

    // The closing piece: the rest of the outer grid, and the one chunk that closes the series.
    execution.push_evaluated(InputId::new(0), tail).unwrap();
    let mut out = early;
    while let Some(chunk) = execution.next_chunk().unwrap() {
        out.push(chunk);
    }
    out.extend(execution.finish().unwrap());
    assert_eq!(
        decided(&out),
        vec![(0, Some(1.0)), (1, Some(3.0)), (2, Some(5.0)),]
    );
    assert_eq!(out.iter().filter(|chunk| chunk.is_last).count(), 1);
    assert!(out.last().unwrap().is_last);
    assert_eq!(
        count(&metrics, "root", NodeMetric::COMPLETED_SERIES),
        1,
        "the outer series closed once per piece instead of once in total"
    );

    // The same chain with the whole series in one piece answers exactly the same.
    let whole_tree = NativeTree::try_new(window_with(
        evaluated_input(Arc::clone(&inner_grid)),
        RangeFunction::LastOverTime,
        240_000,
        Some(Arc::clone(&inner_grid)),
        Arc::clone(&outer_grid),
    ))
    .unwrap();
    let mut whole = executor(&whole_tree, pool());
    whole
        .push_evaluated(
            InputId::new(0),
            evaluated_chunk(&schema, 0, vec![1.0, 2.0, 3.0, 4.0, 5.0], true),
        )
        .unwrap();
    let whole = run(&mut whole);
    assert_eq!(decided(&out), decided(&whole));
    for chunk in &whole {
        assert!(
            Arc::ptr_eq(chunk.series.time.grid().expect("a grid chunk"), &outer_grid),
            "the chain handed over a chunk that is not addressed on the outer grid"
        );
    }
}

/// Binary shapes the runtime does not execute are refused with `NotImplemented`, naming the kind.
#[test]
fn an_unimplemented_node_is_reported_not_panicked() {
    // One grid shared by the nodes that validate by allocation identity.
    let statement = || grid(0, 120_000, 2);

    // Two constants make a scalar, which is a legal node and a shape no binary here broadcasts
    // over: there is no vector to pair either of them with.
    let two_scalars_tree = {
        let out = statement();
        NativeNode {
            expr: NativeExpr::Binary {
                left: Box::new(scalar(1.0, Arc::clone(&out))),
                right: Box::new(scalar(2.0, Arc::clone(&out))),
                matching: binary_matching(BinaryOp::Add),
            },
            output: NativeType::Scalar(out),
        }
    };
    // A constant carries no labels, so the matching modifiers of a vector–scalar operation have no
    // meaning: the operation this tree names is not the one it would compute.
    let matched_scalar_tree = {
        let out = statement();
        NativeNode {
            expr: NativeExpr::Binary {
                left: Box::new(window(input(), Arc::clone(&out))),
                right: Box::new(scalar(1.0, Arc::clone(&out))),
                matching: BinaryMatching {
                    labels: MatchingLabels::On(vec!["job".into()]),
                    ..binary_matching(BinaryOp::Mul)
                },
            },
            output: NativeType::Samples(evaluated_schema(out)),
        }
    };

    let cases = [
        ("Binary", "two constants", two_scalars_tree),
        ("Binary", "matching modifiers", matched_scalar_tree),
    ];
    for (kind, reason, root) in cases {
        // Legality stays `validate`'s: the plan accepts these trees, the runtime does not run them.
        let tree = NativeTree::try_new(root).expect("the bound tree is legal");
        let error = match NativeExecutionState::try_new(&tree, pool(), None) {
            Ok(_) => panic!("the runtime accepted a {kind} node"),
            Err(error) => error,
        };
        assert!(
            matches!(error, DataFusionError::NotImplemented(_)),
            "{kind}: {error}"
        );
        let message = error.to_string();
        assert!(message.contains(kind), "{kind}: {message}");
        assert!(message.contains(reason), "{reason}: {message}");
    }
}

/// The inner window decides four points of its grid and the outer one two, so a tree-wide total
/// cannot produce both numbers.
#[test]
fn each_node_records_its_own_metrics() {
    let inner_grid = grid(0, 60_000, 4);
    let outer_grid = grid(0, 120_000, 2);
    let root = window_with(
        window_with(
            input(),
            RangeFunction::LastOverTime,
            300_000,
            None,
            Arc::clone(&inner_grid),
        ),
        RangeFunction::LastOverTime,
        300_000,
        Some(inner_grid),
        outer_grid,
    );
    let tree = NativeTree::try_new(root).unwrap();
    let mut execution = executor(&tree, pool());
    let metrics = metrics_of(&execution);
    let schema = raw_schema();
    execution
        .push_raw(
            InputId::new(0),
            raw_chunk(&schema, &[0, 60_000], &[1.0, 2.0], false),
        )
        .unwrap();
    execution
        .push_raw(
            InputId::new(0),
            raw_chunk(&schema, &[120_000], &[3.0], false),
        )
        .unwrap();
    execution
        .push_raw(
            InputId::new(0),
            raw_chunk(&schema, &[180_000], &[4.0], true),
        )
        .unwrap();
    let out = run(&mut execution);
    // The outer window reports the two points of its grid once its input ended, in the one chunk of
    // the series it merged from the inner window's pieces.
    assert_eq!(addressed(&out), vec![(0, vec![Some(1.0), Some(3.0)])]);
    assert!(out.last().unwrap().is_last);

    // Three source chunks reach the inner window, which hands one chunk on per chunk it took in.
    // The outer window takes those three pieces in and reports the one series they merge into.
    assert_eq!(
        count(&metrics, "root.input.input", NodeMetric::INPUT_BATCHES),
        3
    );
    assert_eq!(
        count(&metrics, "root.input.input", NodeMetric::OUTPUT_BATCHES),
        3
    );
    assert_eq!(count(&metrics, "root.input", NodeMetric::INPUT_BATCHES), 3);
    assert_eq!(count(&metrics, "root", NodeMetric::INPUT_BATCHES), 3);
    assert_eq!(count(&metrics, "root.input", NodeMetric::OUTPUT_BATCHES), 3);
    assert_eq!(count(&metrics, "root", NodeMetric::OUTPUT_BATCHES), 1);
    // Each window's own output range: four inner points, two outer.
    assert_eq!(
        count(&metrics, "root.input", NodeMetric::EVALUATED_GRID_POINTS),
        4
    );
    assert_eq!(
        count(&metrics, "root", NodeMetric::EVALUATED_GRID_POINTS),
        2
    );
    // The one series closes once, on the chunk carrying `is_last`.
    assert_eq!(
        count(&metrics, "root.input.input", NodeMetric::COMPLETED_SERIES),
        1
    );
    assert_eq!(
        count(&metrics, "root.input", NodeMetric::COMPLETED_SERIES),
        1
    );
    assert_eq!(count(&metrics, "root", NodeMetric::COMPLETED_SERIES), 1);
    // Per node, not one total for the tree.
    assert_ne!(
        count(&metrics, "root.input", NodeMetric::EVALUATED_GRID_POINTS),
        count(&metrics, "root", NodeMetric::EVALUATED_GRID_POINTS)
    );
}

/// `(2 + in0) + in1` registers one entry per node and metric, the constant included.
#[test]
fn a_binary_over_a_broadcast_registers_every_node_it_runs() {
    let out_grid = grid(0, 60_000, 2);
    let schema = evaluated_schema(Arc::clone(&out_grid));
    let tree = NativeTree::try_new(binary_of(
        broadcast_left(
            2.0,
            evaluated_input(Arc::clone(&out_grid)),
            BinaryOp::Add,
            false,
        ),
        evaluated_input(Arc::clone(&out_grid)),
        binary_matching(BinaryOp::Add),
    ))
    .unwrap();
    let pool = pool();
    let mut execution = executor(&tree, Arc::clone(&pool));
    let metrics = metrics_of(&execution);

    // The borrow ends before the first push.
    {
        let RuntimeOp::Binary { left, right, .. } =
            &execution.state().live.as_ref().unwrap().root.op
        else {
            panic!("the root is not the binary node the tree built");
        };
        let RuntimeOp::Broadcast {
            left: constant,
            right: vector,
            ..
        } = &left.op
        else {
            panic!("the left operand is not the broadcast the tree built");
        };
        assert!(
            matches!(&constant.op, RuntimeOp::Scalar),
            "the broadcast's left operand is not the constant the tree built"
        );
        assert!(
            matches!(&vector.op, RuntimeOp::Input(id) if id.index() == 0),
            "the broadcast's vector is not the first input"
        );
        assert!(
            matches!(&right.op, RuntimeOp::Input(id) if id.index() == 1),
            "the binary's right operand is not the second input"
        );
    }

    // Input 0 is the vector under the broadcast, where `2 +` applies; input 1 is the right operand.
    execution
        .push_evaluated(
            InputId::new(0),
            evaluated_chunk(&schema, 0, vec![1.0, 2.0], true),
        )
        .unwrap();
    execution
        .push_evaluated(
            InputId::new(1),
            evaluated_chunk(&schema, 0, vec![10.0, 20.0], true),
        )
        .unwrap();
    // A matching binary answers nothing before its input ends.
    assert!(
        execution.next_chunk().unwrap().is_none(),
        "the binary answered before its input ended"
    );
    let out = run(&mut execution);
    assert_eq!(decided(&out), vec![(0, Some(13.0)), (1, Some(24.0))]);

    // Each leaf closed the one series it was handed; the constant closed none.
    assert_eq!(
        count(&metrics, "root.left.right", NodeMetric::COMPLETED_SERIES),
        1
    );
    assert_eq!(
        count(&metrics, "root.right", NodeMetric::COMPLETED_SERIES),
        1
    );
    for metric in [
        NodeMetric::INPUT_BATCHES,
        NodeMetric::OUTPUT_BATCHES,
        NodeMetric::COMPLETED_SERIES,
    ] {
        assert_eq!(
            count(&metrics, "root.left.left", metric),
            0,
            "the constant counted {metric}"
        );
    }
    assert_eq!(count(&metrics, "root", NodeMetric::OUTPUT_BATCHES), 1);

    // Five nodes, each registering every `NodeMetric` name, the peak under the partition it
    // belongs to.
    let mut expected: Vec<String> = Vec::new();
    for node in [
        "root",
        "root.left",
        "root.left.left",
        "root.left.right",
        "root.right",
    ] {
        for metric in NodeMetric::ALL {
            expected.push(if *metric == NodeMetric::PEAK_RESERVED_BYTES {
                format!("native.p0.{node}.{metric}")
            } else {
                format!("native.{node}.{metric}")
            });
        }
    }
    expected.sort();
    let exported = |metrics: &ExecutionPlanMetricsSet| -> Vec<String> {
        let mut names: Vec<String> = metrics
            .clone_inner()
            .iter()
            .map(|metric| metric.value().name().to_string())
            .collect();
        names.sort();
        names
    };
    assert_eq!(exported(&metrics), expected);

    // The execution closed itself, so every node gave its bytes back.
    assert_eq!(pool.reserved(), 0);
    assert_eq!(execution.state().reserved_bytes(), 0);
    for node in [
        "root",
        "root.left",
        "root.left.left",
        "root.left.right",
        "root.right",
    ] {
        let current = format!("native.{node}.{}", NodeMetric::CURRENT_RESERVED_BYTES);
        assert_eq!(gauge(&metrics, &current), 0, "{node} kept its bytes");
    }
}

/// An error returns the reservation while the execution is still alive, and a drop returns it too.
#[test]
fn an_error_releases_the_reservation() {
    let tree = NativeTree::try_new(window(input(), grid(0, 60_000, 4))).unwrap();
    let pool = pool();
    let schema = raw_schema();

    let mut execution = executor(&tree, Arc::clone(&pool));
    let metrics = metrics_of(&execution);
    assert_eq!(pool.reserved(), 0);
    assert!(
        root_holds(&execution, holds_window),
        "a window that has not been released is what the drop below has to give back"
    );
    execution
        .push_raw(
            InputId::new(0),
            raw_chunk(&schema, &[0, 60_000], &[1.0, 2.0], false),
        )
        .unwrap();
    assert!(
        pool.reserved() > 0,
        "the queued chunk has to be reserved for"
    );
    // The chunk settles the first grid points, so it comes out; the series it belongs to has not
    // ended, so the node still holds what it buffered for it.
    let settled = execution.next_chunk().unwrap();
    assert!(
        settled.is_some_and(|chunk| !chunk.is_last),
        "a chunk that does not close its series was reported as closing it"
    );
    let held = pool.reserved();
    assert!(held > 0, "the open series has to be reserved for");

    // A second chunk of the same series whose timestamps do not increase: the evaluator rejects it
    // after the node already held input for it.
    execution
        .push_raw(
            InputId::new(0),
            raw_chunk(&schema, &[0, 60_000], &[3.0, 4.0], true),
        )
        .unwrap();
    let error = execution.next_chunk().unwrap_err();
    assert!(error.to_string().contains("not increasing"), "{error}");
    assert!(
        error.to_string().contains("native.window at root"),
        "{error}"
    );
    // Released while the execution is still alive, not on drop.
    assert_eq!(pool.reserved(), 0);
    assert_eq!(execution.state().reserved_bytes(), 0);
    // The window itself is dropped, not only its accounting.
    assert!(
        !root_holds(&execution, holds_window),
        "the stopped execution still holds a window's samples while its reservation reads zero"
    );
    let current = format!("native.root.{}", NodeMetric::CURRENT_RESERVED_BYTES);
    assert_eq!(gauge(&metrics, &current), 0);
    let peak = format!("native.p0.root.{}", NodeMetric::PEAK_RESERVED_BYTES);
    assert!(gauge(&metrics, &peak) >= held);
    // A stopped execution is not resumed.
    let again = execution.next_chunk().unwrap_err();
    assert!(
        again.to_string().contains("stopped after an earlier error"),
        "{again}"
    );

    // Dropping an execution that never finished returns its bytes too.
    let mut unfinished = executor(&tree, Arc::clone(&pool));
    unfinished
        .push_raw(InputId::new(0), raw_chunk(&schema, &[0], &[1.0], false))
        .unwrap();
    let _ = unfinished.next_chunk().unwrap();
    assert!(
        pool.reserved() > 0,
        "the open series has to be reserved for"
    );
    drop(unfinished);
    assert_eq!(pool.reserved(), 0);
}

/// Runtime routing keeps a raw input's source index and feeds its actual leaf id.
#[test]
fn runtime_input_ids_route_raw_sources() {
    let out_grid = grid(0, 60_000, 2);
    let tree = NativeTree::try_new(window_with(
        raw_input_with_source_index_and_ordering(7, SeriesOrdering::KeyThenTime),
        RangeFunction::LastOverTime,
        1,
        None,
        Arc::clone(&out_grid),
    ))
    .unwrap();
    let mut execution = executor(&tree, pool());
    let id = execution.state().input_ids(7).next().unwrap();
    execution
        .push_raw(
            id,
            raw_chunk(&raw_schema(), &[0, 60_000], &[4.0, 5.0], true),
        )
        .unwrap();
    assert_eq!(
        addressed(&run(&mut execution)),
        vec![(0, vec![Some(4.0), Some(5.0)])]
    );
}

/// A fanout enqueue failure stops the whole execution and releases earlier recipients' reservations.
#[test]
fn a_fanout_enqueue_failure_releases_every_recipient() {
    let out_grid = grid(0, 60_000, 1);
    let tree = NativeTree::try_new(binary_of(
        window_with(
            raw_input_with_source_index_and_ordering(0, SeriesOrdering::KeyThenTime),
            RangeFunction::LastOverTime,
            1,
            None,
            Arc::clone(&out_grid),
        ),
        window_with(
            raw_input_with_source_index_and_ordering(0, SeriesOrdering::KeyThenTime),
            RangeFunction::LastOverTime,
            1,
            None,
            out_grid,
        ),
        binary_matching(BinaryOp::Add),
    ))
    .unwrap();
    let schema = raw_schema();
    let chunk = raw_chunk(&schema, &[0], &[1.0], true);
    let first_charge = raw_bytes(&chunk);
    let pool = bounded_pool(first_charge);
    let mut execution = executor(&tree, Arc::clone(&pool));
    let ids: Vec<_> = execution.state().input_ids(0).collect();
    let names = &execution.state().live.as_ref().unwrap().inputs;
    assert_ne!(
        names[0].state.buffer.reservation.consumer().name(),
        names[1].state.buffer.reservation.consumer().name()
    );
    assert!(
        names[0]
            .state
            .buffer
            .reservation
            .consumer()
            .name()
            .contains("root.left.input")
    );
    assert!(
        names[1]
            .state
            .buffer
            .reservation
            .consumer()
            .name()
            .contains("root.right.input")
    );
    assert!(
        names[0]
            .state
            .buffer
            .reservation
            .consumer()
            .name()
            .contains("source_index=0")
    );
    assert!(
        names[1]
            .state
            .buffer
            .reservation
            .consumer()
            .name()
            .contains("source_index=0")
    );
    let first = ids[0];
    let second = ids[1];
    let error = execution
        .push_raw(first, chunk.clone())
        .and_then(|()| execution.push_raw(second, chunk))
        .expect_err("second fanout recipient exceeded the shared pool");
    match &error {
        DataFusionError::Context(context, inner) => {
            assert_eq!(context, "native.input at root.right.input (source_index=0)");
            assert!(is_resources_exhausted(inner), "{inner}");
        }
        other => panic!("expected input context around resource exhaustion, got {other}"),
    }
    assert_eq!(execution.state().reserved_bytes(), 0);
    assert_eq!(pool.reserved(), 0);
    assert!(
        execution
            .next_chunk()
            .unwrap_err()
            .to_string()
            .contains("stopped after an earlier error"),
        "a failed fanout execution continued"
    );
    assert!(
        execution
            .push_raw(first, raw_chunk(&schema, &[1], &[2.0], true))
            .is_err(),
        "a failed fanout execution accepted another input"
    );
}

/// The collector refuses the malformed streams a streaming window refuses.
///
/// [`crate::grid_series::merge_same_labelset`] sorts rows by position and groups them by label set,
/// so a run that goes backwards or an identity that changes inside one series would come out as a
/// plausible merged series. The collector has to refuse them as they arrive.
#[test]
fn a_collector_refuses_the_malformed_streams_a_streaming_window_refuses() {
    let inner_grid = grid(0, 60_000, 2);
    let outer_grid = grid(60_000, 60_000, 1);
    let schema = evaluated_schema(Arc::clone(&inner_grid));
    let tree = || {
        NativeTree::try_new(window_with(
            map(evaluated_input(Arc::clone(&inner_grid)), vec![MathOp::Abs]),
            RangeFunction::SumOverTime,
            120_000,
            Some(Arc::clone(&inner_grid)),
            Arc::clone(&outer_grid),
        ))
        .unwrap()
    };

    let cases = [
        (
            "runs going backwards inside one series",
            evaluated_chunk_of(&schema, named_metric("a", "x"), 1, vec![Some(1.0)], false),
            evaluated_chunk_of(&schema, named_metric("a", "x"), 0, vec![Some(2.0)], true),
            "not increasing",
        ),
        (
            "an identity changing inside one series",
            evaluated_chunk_of(&schema, named_metric("a", "x"), 0, vec![Some(1.0)], false),
            evaluated_chunk_of(&schema, named_metric("b", "y"), 1, vec![Some(2.0)], true),
            "changed identity",
        ),
    ];
    for (what, first, second, phrase) in cases {
        let pool = pool();
        let mut execution = executor(&tree(), Arc::clone(&pool));
        // The chunk that only opens the series is what a stream hands over first, and it is legal:
        // the collector keeps it and reports nothing.
        execution.push_evaluated(InputId::new(0), first).unwrap();
        assert!(
            execution.next_chunk().unwrap().is_none(),
            "{what}: the collector reported a piece before its input ended"
        );
        execution.push_evaluated(InputId::new(0), second).unwrap();
        let error = match execution.next_chunk() {
            Ok(None) => panic!("{what} was collected as if it were one series"),
            Ok(Some(chunk)) => panic!("{what} reached the evaluator as {:?}", decided(&[chunk])),
            Err(error) => error,
        };
        let message = error.to_string();
        assert!(
            message.contains(phrase),
            "{what} was refused for another reason: {message}"
        );
        // The failure released everything the chain held while the executor is still alive.
        assert_eq!(execution.state().reserved_bytes(), 0);
        assert_eq!(pool.reserved(), 0);
        assert!(
            !root_holds(&execution, holds_window),
            "{what}: the stopped execution still holds a window's samples"
        );
        // A stopped execution is not resumed.
        let again = execution.next_chunk().unwrap_err();
        assert!(
            again.to_string().contains("stopped after an earlier error"),
            "{again}"
        );
    }
}

/// Forward runs and a closing chunk with no row are accepted by the collector, as by a streaming
/// window.
#[test]
fn a_collector_accepts_forward_runs_and_a_close_without_a_row() {
    let inner_grid = grid(0, 60_000, 2);
    let outer_grid = grid(60_000, 60_000, 1);
    let schema = evaluated_schema(Arc::clone(&inner_grid));
    let tree = || {
        NativeTree::try_new(window_with(
            map(evaluated_input(Arc::clone(&inner_grid)), vec![MathOp::Abs]),
            RangeFunction::SumOverTime,
            120_000,
            Some(Arc::clone(&inner_grid)),
            Arc::clone(&outer_grid),
        ))
        .unwrap()
    };

    let cases = [
        (
            "two chunks moving forward",
            vec![
                evaluated_chunk_of(&schema, named_metric("a", "x"), 0, vec![Some(-1.0)], false),
                evaluated_chunk_of(&schema, named_metric("a", "x"), 1, vec![Some(-3.0)], true),
            ],
            vec![(0, Some(4.0))],
        ),
        (
            "a close that carries no row",
            vec![
                evaluated_chunk_of(&schema, named_metric("a", "x"), 0, vec![Some(-1.0)], false),
                evaluated_chunk_of(&schema, named_metric("a", "x"), 2, Vec::new(), true),
            ],
            vec![(0, Some(1.0))],
        ),
    ];
    for (what, chunks, expected) in cases {
        let mut execution = executor(&tree(), pool());
        for chunk in chunks {
            execution.push_evaluated(InputId::new(0), chunk).unwrap();
            assert!(
                execution.next_chunk().unwrap().is_none(),
                "{what}: the collector reported a piece before its input ended"
            );
        }
        let out = execution
            .finish()
            .unwrap_or_else(|error| panic!("{what} was refused: {error}"));
        assert_eq!(decided(&out), expected, "{what}");
        assert_eq!(
            out.iter().filter(|chunk| chunk.is_last).count(),
            1,
            "{what}: the one merged series closed more than once"
        );
    }
}

/// An input that ends inside a series is reported under a collecting window too.
///
/// The collector closes every merged series with a synthetic `is_last`, so the input node has to
/// report the truncation before the flush runs, or the merge would hide it.
#[test]
fn an_input_that_ends_inside_a_collected_series_is_reported() {
    let inner_grid = grid(0, 60_000, 2);
    let outer_grid = grid(60_000, 60_000, 1);
    let tree = NativeTree::try_new(window_with(
        map(evaluated_input(Arc::clone(&inner_grid)), vec![MathOp::Abs]),
        RangeFunction::SumOverTime,
        120_000,
        Some(Arc::clone(&inner_grid)),
        Arc::clone(&outer_grid),
    ))
    .unwrap();
    let schema = evaluated_schema(Arc::clone(&inner_grid));
    let pool = pool();
    let mut execution = executor(&tree, Arc::clone(&pool));
    let metrics = metrics_of(&execution);

    // One piece of a series that never says it ended: the collector keeps it and reports nothing.
    execution
        .push_evaluated(
            InputId::new(0),
            evaluated_chunk_of(&schema, named_metric("a", "x"), 0, vec![Some(-1.0)], false),
        )
        .unwrap();
    assert!(
        execution
            .next_chunk()
            .expect("the fragment is legal")
            .is_none(),
        "the collector reported a piece before its input ended"
    );
    assert!(
        execution.state().reserved_bytes() > 0,
        "the collected fragment is not charged for"
    );

    let error = execution
        .finish()
        .expect_err("an input that ended inside a collected series was accepted");
    assert!(
        error
            .to_string()
            .contains("ended before the last chunk of a series"),
        "the truncation was reported as {error}"
    );
    assert!(
        error
            .to_string()
            .contains("native.input at root.input.input (source_index=0)"),
        "{error}"
    );
    // Nothing was merged or answered, and everything was released.
    assert_eq!(execution.state().reserved_bytes(), 0);
    assert_eq!(pool.reserved(), 0);
    assert!(
        !root_holds(&execution, holds_window),
        "the stopped execution still holds a window's samples"
    );
    // The window's own gauge, which is the node that collected the fragment, reads zero.
    let current = format!("native.root.{}", NodeMetric::CURRENT_RESERVED_BYTES);
    assert_eq!(gauge(&metrics, &current), 0);
    // A stopped execution is not resumed.
    let again = execution.next_chunk().unwrap_err();
    assert!(
        again.to_string().contains("stopped after an earlier error"),
        "{again}"
    );
}

/// `abs` maps `a{job="x"}` and `b{job="x"}` onto one label set, with values at different positions.
/// The window above collects and merges them, so it answers once over the merged series.
#[test]
fn two_series_onto_one_label_set_after_a_map_are_merged_into_one_series() {
    let inner_grid = grid(0, 60_000, 2);
    let outer_grid = grid(60_000, 60_000, 1);
    let schema = evaluated_schema(Arc::clone(&inner_grid));
    // One map and two maps: the label set is rewritten at the first one either way, and the second
    // only rewrites it again, so both shapes are one affected window over one rewritten set.
    let shapes = |function: RangeFunction| {
        [
            (
                "a map",
                NativeTree::try_new(window_with(
                    map(evaluated_input(Arc::clone(&inner_grid)), vec![MathOp::Abs]),
                    function,
                    120_000,
                    Some(Arc::clone(&inner_grid)),
                    Arc::clone(&outer_grid),
                ))
                .unwrap(),
            ),
            (
                "two maps",
                NativeTree::try_new(window_with(
                    map(
                        map(evaluated_input(Arc::clone(&inner_grid)), vec![MathOp::Abs]),
                        vec![MathOp::Abs],
                    ),
                    function,
                    120_000,
                    Some(Arc::clone(&inner_grid)),
                    Arc::clone(&outer_grid),
                ))
                .unwrap(),
            ),
        ]
    };

    for (function, expected) in [
        // The two values at inner positions 0 and 1 both fall in the one window of the outer grid.
        (RangeFunction::SumOverTime, 4.0),
        (RangeFunction::CountOverTime, 2.0),
    ] {
        for (shape, tree) in shapes(function) {
            let mut execution = executor(&tree, pool());
            // Each source series is closed properly, and each holds its value where the other holds
            // none, so the pair is one logical series and one answer.
            execution
                .push_evaluated(
                    InputId::new(0),
                    evaluated_chunk_of(
                        &schema,
                        named_metric("a", "x"),
                        0,
                        vec![Some(1.0), None],
                        true,
                    ),
                )
                .unwrap();
            execution
                .push_evaluated(
                    InputId::new(0),
                    evaluated_chunk_of(
                        &schema,
                        named_metric("b", "x"),
                        0,
                        vec![None, Some(3.0)],
                        true,
                    ),
                )
                .unwrap();
            // Nothing settles while the pieces arrive: the merged series is what the window evaluates,
            // and it does not exist before the input ends.
            assert!(
                execution.next_chunk().unwrap().is_none(),
                "{shape} with {function:?} reported a piece it had not merged yet"
            );
            let out = execution.finish().expect("the merged series evaluates");
            assert_eq!(
                decided(&out),
                vec![(0, Some(expected))],
                "{shape} with {function:?} did not answer over the merged series"
            );
            assert_eq!(
                out.iter().filter(|chunk| chunk.is_last).count(),
                1,
                "{shape} with {function:?} closed the one merged series more than once"
            );
        }
    }
}

/// A dynamic `topk` passes its input's label sets through, so the window above merges them as under
/// a literal `topk`.
#[test]
fn two_series_onto_one_label_set_under_a_parameterized_topk_are_merged() {
    let inner_grid = grid(0, 60_000, 2);
    let outer_grid = grid(60_000, 60_000, 1);
    let schema = evaluated_schema(Arc::clone(&inner_grid));
    // A `k` of two at every point, so the dynamic path keeps what a literal `topk(2, ...)` keeps.
    let parameter = scalar_binary(
        scalar_binary(
            eval_time(None, Arc::clone(&inner_grid)),
            scalar(0.0, Arc::clone(&inner_grid)),
            binary_matching(BinaryOp::Mul),
        ),
        scalar(2.0, Arc::clone(&inner_grid)),
        binary_matching(BinaryOp::Add),
    );
    let tree = NativeTree::try_new(window_with(
        NativeNode {
            expr: NativeExpr::ParameterizedTopK {
                input: Box::new(map(
                    evaluated_input(Arc::clone(&inner_grid)),
                    vec![MathOp::Abs],
                )),
                op: BoundVectorOp::TopK {
                    k: 0.0,
                    top: true,
                    group: Grouping::By(Arc::from([])),
                },
                parameter: Box::new(parameter),
            },
            output: evaluated(Arc::clone(&inner_grid)),
        },
        RangeFunction::SumOverTime,
        120_000,
        Some(Arc::clone(&inner_grid)),
        Arc::clone(&outer_grid),
    ))
    .unwrap();
    let mut execution = executor(&tree, pool());
    execution
        .push_evaluated(
            InputId::new(0),
            evaluated_chunk_of(
                &schema,
                named_metric("a", "x"),
                0,
                vec![Some(1.0), None],
                true,
            ),
        )
        .unwrap();
    execution
        .push_evaluated(
            InputId::new(0),
            evaluated_chunk_of(
                &schema,
                named_metric("b", "x"),
                0,
                vec![None, Some(3.0)],
                true,
            ),
        )
        .unwrap();
    // Nothing settles while the pieces arrive: the merged series is what the window evaluates, and
    // it does not exist before the input ends.
    assert!(
        execution.next_chunk().unwrap().is_none(),
        "the window reported a piece it had not merged yet"
    );
    let out = execution.finish().expect("the merged series evaluates");
    assert_eq!(
        decided(&out),
        vec![(0, Some(4.0))],
        "the window did not answer over the merged label set"
    );
    assert_eq!(
        out.iter().filter(|chunk| chunk.is_last).count(),
        1,
        "the one merged label set closed more than once"
    );
}

/// Two series a map puts under one label set, both with a value at position 0, are refused by the
/// window's merge before anything reaches the evaluator.
#[test]
fn two_series_onto_one_label_set_after_a_map_are_rejected() {
    let inner_grid = grid(0, 60_000, 2);
    let outer_grid = grid(60_000, 60_000, 1);
    let tree = || {
        NativeTree::try_new(window_with(
            map(evaluated_input(Arc::clone(&inner_grid)), vec![MathOp::Abs]),
            RangeFunction::AvgOverTime,
            120_000,
            Some(Arc::clone(&inner_grid)),
            Arc::clone(&outer_grid),
        ))
        .unwrap()
    };
    let schema = evaluated_schema(Arc::clone(&inner_grid));

    let mut execution = executor(&tree(), pool());
    execution
        .push_evaluated(
            InputId::new(0),
            evaluated_chunk_of(
                &schema,
                named_metric("a", "x"),
                0,
                vec![Some(1.0), None],
                true,
            ),
        )
        .unwrap();
    // The first series closed, and the window above collects it rather than reporting it.
    assert!(
        execution.next_chunk().unwrap().is_none(),
        "the window above the map reported a piece before its input ended"
    );
    execution
        .push_evaluated(
            InputId::new(0),
            evaluated_chunk_of(
                &schema,
                named_metric("b", "x"),
                0,
                vec![Some(3.0), Some(4.0)],
                true,
            ),
        )
        .unwrap();
    // The window collects its input, so the two pieces are merged when the input ends.
    execution.end_of_input().unwrap();
    let error = match execution.next_chunk() {
        Ok(None) => panic!("the second series was accepted at a position the first one holds"),
        Ok(Some(chunk)) => panic!(
            "two values at one position were handed on: {:?}",
            decided(&[chunk])
        ),
        Err(error) => error,
    };
    let message = error.to_string();
    assert!(
        message.contains("vector cannot contain metrics with the same labelset"),
        "the rejection does not name the defect: {message}"
    );
    assert!(
        message.contains("job"),
        "the rejection does not name the label set: {message}"
    );
}

/// `last_over_time` keeps the name and every tag, so `zone=""` and an absent `zone` leave the inner
/// window as two pieces. The outer window merges them and answers 4 at the second point, where
/// evaluating each piece alone would answer 3.
#[test]
fn an_empty_tag_and_an_absent_one_are_one_label_set_to_the_window_above() {
    let inner_grid = grid(0, 60_000, 2);
    let outer_grid = grid(0, 60_000, 2);
    let inner = || {
        // A one-millisecond window on a 60 s grid, so every point reads only the sample at its own
        // timestamp and each source series decides one point.
        window_with(
            input(),
            RangeFunction::LastOverTime,
            1,
            None,
            Arc::clone(&inner_grid),
        )
    };
    let chain = || {
        window_with(
            inner(),
            RangeFunction::SumOverTime,
            120_000,
            Some(Arc::clone(&inner_grid)),
            Arc::clone(&outer_grid),
        )
    };
    let schema = raw_schema();
    let push_both = |execution: &mut NativeExecutor| {
        execution
            .push_raw(
                InputId::new(0),
                raw_chunk_of(
                    &schema,
                    b"series-a",
                    host_metric(Some("")),
                    &[0],
                    &[1.0],
                    true,
                ),
            )
            .unwrap();
        execution
            .push_raw(
                InputId::new(0),
                raw_chunk_of(
                    &schema,
                    b"series-b",
                    host_metric(None),
                    &[60_000],
                    &[3.0],
                    true,
                ),
            )
            .unwrap();
    };

    // The inner window alone hands both series on, and they are two series: the empty tag survives
    // `last_over_time`, which keeps the name and every tag.
    let inner_tree = NativeTree::try_new(inner()).unwrap();
    let mut inner_execution = executor(&inner_tree, pool());
    push_both(&mut inner_execution);
    let pieces = run(&mut inner_execution);
    assert_eq!(
        pieces.len(),
        2,
        "the inner window did not hand both series on"
    );
    assert_ne!(
        pieces[0].series.metric, pieces[1].series.metric,
        "the two source series were not two series to `last_over_time`"
    );

    // The chain merges them before the outer window reads them.
    let tree = NativeTree::try_new(chain()).unwrap();
    let mut execution = executor(&tree, pool());
    push_both(&mut execution);
    let out = run(&mut execution);
    assert_eq!(
        decided(&out),
        vec![(0, Some(1.0)), (1, Some(4.0))],
        "the outer window did not answer over the merged label set"
    );
    assert_eq!(
        out.iter().filter(|chunk| chunk.is_last).count(),
        1,
        "the merged label set closed more than once"
    );
}

#[test]
fn a_window_that_merges_its_input_releases_what_it_collected() {
    let inner_grid = grid(0, 60_000, 2);
    let outer_grid = grid(60_000, 60_000, 1);
    let tree = NativeTree::try_new(window_with(
        map(evaluated_input(Arc::clone(&inner_grid)), vec![MathOp::Abs]),
        RangeFunction::SumOverTime,
        120_000,
        Some(Arc::clone(&inner_grid)),
        Arc::clone(&outer_grid),
    ))
    .unwrap();
    let schema = evaluated_schema(Arc::clone(&inner_grid));
    let pool = pool();
    let mut execution = executor(&tree, Arc::clone(&pool));
    let metrics = metrics_of(&execution);
    for (name, values) in [("a", vec![Some(1.0), None]), ("b", vec![None, Some(3.0)])] {
        execution
            .push_evaluated(
                InputId::new(0),
                evaluated_chunk_of(&schema, named_metric(name, "x"), 0, values, true),
            )
            .unwrap();
    }
    // Pulling takes both fragments out of the queue and into the window, which charges them.
    assert!(
        execution.next_chunk().unwrap().is_none(),
        "the collecting window reported a piece"
    );
    let held = execution.state().reserved_bytes();
    // The window's own reservation is what the peak below has to cover.
    let window_held = {
        let RuntimeOp::Window { state, .. } = &execution.state().live.as_ref().unwrap().root.op
        else {
            panic!("the root is not the window the tree built");
        };
        state.buffer.reservation.size()
    };
    assert!(held > 0, "the collected input is not charged for");
    assert_eq!(
        held,
        pool.reserved(),
        "the state and the pool disagree on what the collected input holds"
    );

    let out = execution.finish().expect("the merged series evaluates");
    assert_eq!(decided(&out), vec![(0, Some(4.0))]);
    // The fragments, the workspace, the queue and the evaluator are all gone.
    assert_eq!(execution.state().reserved_bytes(), 0);
    assert_eq!(pool.reserved(), 0);
    assert!(!root_holds(&execution, holds_window));
    let current = format!("native.root.{}", NodeMetric::CURRENT_RESERVED_BYTES);
    assert_eq!(gauge(&metrics, &current), 0);
    let peak = format!("native.p0.root.{}", NodeMetric::PEAK_RESERVED_BYTES);
    assert!(
        gauge(&metrics, &peak) >= window_held,
        "the peak does not cover the input the window collected"
    );
}

/// A merge flush queues one answer per label set, and each stays charged until its own pull hands
/// it over.
#[test]
fn a_merge_flush_reserves_every_queued_output() {
    let inner_grid = grid(0, 60_000, 2);
    let outer_grid = grid(60_000, 60_000, 1);
    let tree = NativeTree::try_new(window_with(
        map(evaluated_input(Arc::clone(&inner_grid)), vec![MathOp::Abs]),
        RangeFunction::LastOverTime,
        120_000,
        Some(Arc::clone(&inner_grid)),
        Arc::clone(&outer_grid),
    ))
    .unwrap();
    let schema = evaluated_schema(Arc::clone(&inner_grid));
    let pool = pool();
    let mut execution = executor(&tree, Arc::clone(&pool));
    for (name, values) in [("a", vec![Some(1.0), None]), ("b", vec![None, Some(3.0)])] {
        execution
            .push_evaluated(
                InputId::new(0),
                evaluated_chunk_of(&schema, named_metric("x", name), 0, values, true),
            )
            .unwrap();
    }
    execution.end_of_input().unwrap();
    let first = execution
        .next_chunk()
        .unwrap()
        .expect("the first merged output is delivered");
    assert_eq!(
        addressed(std::slice::from_ref(&first)),
        vec![(0, vec![Some(1.0)])]
    );
    assert_eq!(first.series.metric.tags()[0].value.as_ref(), "a");
    assert!(first.is_last, "a merged series is handed over closed");

    // What the root holds once one of the two answers left: the answer still queued and the
    // evaluator that evaluated it. The borrow ends before the next pull.
    let (queued, queued_bytes, retained, held) = {
        let RuntimeOp::Window { window, state, .. } =
            &execution.state().live.as_ref().unwrap().root.op
        else {
            panic!("the root is not the window the tree built");
        };
        let queued_bytes = state.queued.iter().map(|(_, bytes)| *bytes).sum::<usize>();
        (
            state.queued.len(),
            queued_bytes,
            window.as_ref().map_or(0, RangeEvaluator::retained_bytes),
            state.buffer.reservation.size(),
        )
    };
    assert_eq!(queued, 1, "the second answer was queued but not kept");
    assert!(
        queued_bytes > 0,
        "the answer left in the queue is charged nothing"
    );
    assert_eq!(
        held,
        queued_bytes + retained,
        "the reservation after the first pull is not what the node still holds"
    );
    assert_eq!(pool.reserved(), execution.state().reserved_bytes());

    let second = execution
        .next_chunk()
        .unwrap()
        .expect("the second merged output is delivered");
    assert_eq!(
        addressed(std::slice::from_ref(&second)),
        vec![(0, vec![Some(3.0)])]
    );
    assert_eq!(second.series.metric.tags()[0].value.as_ref(), "b");
    assert!(second.is_last, "a merged series is handed over closed");
    assert!(execution.next_chunk().unwrap().is_none());
    assert_eq!(execution.state().reserved_bytes(), 0);
    assert_eq!(pool.reserved(), 0);
}

/// The counters registered before the run outlive the dropped execution; the nodes do not.
#[test]
fn dropping_the_execution_releases_its_tree_and_keeps_the_registered_metrics() {
    let inner_grid = grid(0, 60_000, 2);
    let outer_grid = grid(60_000, 60_000, 1);
    let tree = NativeTree::try_new(window_with(
        map(evaluated_input(Arc::clone(&inner_grid)), vec![MathOp::Abs]),
        RangeFunction::LastOverTime,
        120_000,
        Some(Arc::clone(&inner_grid)),
        Arc::clone(&outer_grid),
    ))
    .unwrap();
    let schema = evaluated_schema(Arc::clone(&inner_grid));
    let pool = pool();
    let mut execution = executor(&tree, Arc::clone(&pool));
    let metrics = metrics_of(&execution);
    // Every node the tree built, watched by a handle that says whether it still exists.
    let nodes = node_metrics(&execution);
    assert_eq!(
        nodes.len(),
        3,
        "the tree is a window over a map over an input"
    );
    for (name, values) in [("a", vec![Some(1.0), None]), ("b", vec![None, Some(3.0)])] {
        execution
            .push_evaluated(
                InputId::new(0),
                evaluated_chunk_of(&schema, named_metric("x", name), 0, values, true),
            )
            .unwrap();
    }
    // Pulling takes both fragments out of the input and into the window, which collects them.
    assert!(
        execution.next_chunk().unwrap().is_none(),
        "the collecting window reported a piece"
    );
    // The root holds the evaluator and the collected input before the input ends.
    {
        let RuntimeOp::Window {
            input,
            window,
            merge,
            state,
        } = &execution.state().live.as_ref().unwrap().root.op
        else {
            panic!("the root is not the window the tree built");
        };
        assert!(window.is_some(), "the root holds no evaluator to release");
        assert!(merge.is_some(), "the root collected nothing to release");
        assert!(state.queued.is_empty(), "a fragment was not collected");
        let RuntimeOp::Map { input: leaf, .. } = &input.op else {
            panic!("the window's input is not the map the tree built");
        };
        assert!(
            matches!(&leaf.op, RuntimeOp::Input(id) if id.index() == 0),
            "the window's leaf is not the input it was built over"
        );
    }
    execution.end_of_input().unwrap();
    let first = execution
        .next_chunk()
        .unwrap()
        .expect("the first merged output is delivered");
    assert_eq!(
        addressed(std::slice::from_ref(&first)),
        vec![(0, vec![Some(1.0)])]
    );
    // The flush took the collected input, so what is left to release is the evaluator and the
    // answer the caller has not pulled yet.
    {
        let RuntimeOp::Window {
            window,
            merge,
            state,
            ..
        } = &execution.state().live.as_ref().unwrap().root.op
        else {
            panic!("the root is not the window the tree built");
        };
        assert!(window.is_some(), "the evaluator left before the drop");
        assert!(merge.is_none(), "the collected input outlived its flush");
        assert_eq!(state.queued.len(), 1, "the second answer is not queued");
        assert!(state.buffer.reservation.size() > 0);
    }
    assert!(pool.reserved() > 0, "the root reserved nothing to release");
    assert!(
        nodes.iter().all(|node| node.upgrade().is_some()),
        "a node went before the execution it belongs to"
    );

    drop(execution);

    // What the caller registered before the run is all that is left, and it reads the released
    // nodes: the peak they reached stands, and nothing they held is charged any more.
    let current = format!("native.root.{}", NodeMetric::CURRENT_RESERVED_BYTES);
    let peak = format!("native.p0.root.{}", NodeMetric::PEAK_RESERVED_BYTES);
    assert_eq!(gauge(&metrics, &current), 0);
    assert!(
        gauge(&metrics, &peak) > 0,
        "the peak the node reached did not survive the release"
    );
    assert_eq!(count(&metrics, "root", NodeMetric::INPUT_BATCHES), 2);
    assert_eq!(pool.reserved(), 0);
    assert!(
        nodes.iter().all(|node| node.upgrade().is_none()),
        "the dropped execution kept the tree it was built from"
    );
}

/// `sum_over_time` over a map over a source: the map can rewrite label sets, so the window collects
/// its whole input before evaluating. The range covers the whole output grid.
fn collecting_window_tree(grid: &Arc<EvalGrid>, points: u64) -> NativeTree {
    let step = grid.spec().step_ms;
    NativeTree::try_new(window_with(
        map(evaluated_input(Arc::clone(grid)), vec![MathOp::Abs]),
        RangeFunction::SumOverTime,
        step.saturating_mul(points as i64),
        Some(Arc::clone(grid)),
        Arc::clone(grid),
    ))
    .unwrap()
}

/// Pushes one series as `chunks` one-point chunks of `1.0`, closing only on the last, and pulls
/// after each.
fn push_one_point_chunks(execution: &mut NativeExecutor, schema: &SeriesSchema, chunks: usize) {
    for position in 0..chunks {
        execution
            .push_evaluated(
                InputId::new(0),
                evaluated_chunk(schema, position, vec![1.0], position + 1 == chunks),
            )
            .unwrap();
        assert!(
            execution.next_chunk().unwrap().is_none(),
            "the collecting window answered at position {position} before its input ended"
        );
    }
}

/// A collecting window reaches its deferred output grid on every chunk, so its grid reservation
/// must not grow with the chunk count: a deferred run holds exactly one array more than an eager
/// one.
#[test]
fn a_collecting_window_reserves_its_grid_once_for_all_its_chunks() {
    let points = 1_000u64;
    let chunks = 64usize;
    // What the chain holds once it has collected the series, for a grid whose array the plan
    // built and for one whose array the flush has to build.
    let held_after = |grid: Arc<EvalGrid>| {
        let schema = evaluated_schema(Arc::clone(&grid));
        let tree = collecting_window_tree(&grid, points);
        let pool = pool();
        let mut execution = executor(&tree, Arc::clone(&pool));
        push_one_point_chunks(&mut execution, &schema, chunks);
        let held = execution.state().reserved_bytes();
        assert_eq!(
            held,
            pool.reserved(),
            "the state and the pool disagree on what the collected input holds"
        );
        let out = execution.finish().expect("the collected series evaluates");
        assert_eq!(
            decided(&out)
                .last()
                .map(|(position, value)| (*position, *value)),
            Some((points as usize - 1, Some(chunks as f64))),
            "the window did not fold the whole collected series"
        );
        assert_eq!(pool.reserved(), 0);
        held
    };

    let deferred = deferred_grid(0, 60_000, points);
    let array = grid_array_bytes(&deferred);
    let eager_held = held_after(grid(0, 60_000, points));
    let deferred_held = held_after(Arc::clone(&deferred));
    assert_eq!(
        deferred_held - eager_held,
        array,
        "the window reserved {} arrays for the one array it read: {deferred_held} bytes held over \
         a deferred grid against {eager_held} over an eager one, {array} per array",
        (deferred_held - eager_held) / array
    );
    assert!(
        deferred.is_materialized(),
        "the flush did not read the grid it answered on"
    );
}

/// A pool of the eager run's peak plus a few arrays holds the deferred run however many chunks it
/// collects; one array per chunk would exhaust it after a handful.
#[test]
fn many_chunks_do_not_exhaust_a_pool_that_holds_one_grid() {
    let points = 1_000u64;
    let chunks = 256usize;
    let deferred = deferred_grid(0, 60_000, points);
    let array = grid_array_bytes(&deferred);
    let schema = evaluated_schema(Arc::clone(&deferred));

    // What the same chain holds once it has collected the series, and the most its pool has to
    // admit at one time, over an eager grid: the timestamps are the plan's, so neither figure has
    // anything in it for them.
    let eager = grid(0, 60_000, points);
    let watched = Arc::new(GrowCallPool::new(1 << 20));
    let eager_pool: Arc<dyn MemoryPool> = Arc::clone(&watched) as Arc<dyn MemoryPool>;
    let tree = collecting_window_tree(&eager, points);
    let mut execution = executor(&tree, eager_pool);
    push_one_point_chunks(
        &mut execution,
        &evaluated_schema(Arc::clone(&eager)),
        chunks,
    );
    let eager_held = execution.state().reserved_bytes();
    let out = execution
        .finish()
        .expect("the collected series evaluates over an eager grid");
    assert_eq!(
        decided(&out)
            .last()
            .map(|(position, value)| (*position, *value)),
        Some((points as usize - 1, Some(chunks as f64))),
        "the window did not fold the whole collected series"
    );
    let eager_peak = watched.peak();
    drop(execution);
    assert_eq!(watched.reserved(), 0);

    // Room for what the eager chain needed and eight arrays: the one the deferred grid holds and
    // slack for the chunk arriving. One array for every chunk does not fit in it.
    let pool = bounded_pool(eager_peak + 8 * array);
    let tree = collecting_window_tree(&deferred, points);
    let mut execution = executor(&tree, Arc::clone(&pool));
    push_one_point_chunks(&mut execution, &schema, chunks);
    assert_eq!(
        execution.state().reserved_bytes(),
        eager_held + array,
        "the window reserved more than the one array it holds"
    );
    assert_eq!(pool.reserved(), eager_held + array);
    // The flush reads the timestamps, folds the collected series and hands the answer on, and a
    // pool that holds the fragments, the workspace and the one array admits that too.
    let out = execution.finish().expect("the collected series evaluates");
    assert_eq!(
        decided(&out)
            .last()
            .map(|(position, value)| (*position, *value)),
        Some((points as usize - 1, Some(chunks as f64)))
    );
    assert!(
        deferred.is_materialized(),
        "the flush did not read the grid it answered on"
    );
    assert_eq!(pool.reserved(), 0, "the release left bytes reserved");
}

/// A pool that holds the queued chunk but not what the collecting chain makes of it fails the
/// execution and releases everything.
#[test]
fn a_pool_that_cannot_admit_a_collected_fragment_releases_what_it_held() {
    let inner_grid = grid(0, 60_000, 2);
    let outer_grid = grid(60_000, 60_000, 1);
    let tree = NativeTree::try_new(window_with(
        map(evaluated_input(Arc::clone(&inner_grid)), vec![MathOp::Abs]),
        RangeFunction::SumOverTime,
        120_000,
        Some(Arc::clone(&inner_grid)),
        Arc::clone(&outer_grid),
    ))
    .unwrap();
    let schema = evaluated_schema(Arc::clone(&inner_grid));
    let chunk = evaluated_chunk_of(
        &schema,
        named_metric("a", "x"),
        0,
        vec![Some(1.0), None],
        true,
    );
    // Room for the queued chunk, measured on an unbounded pool, and nothing for the map's label
    // sets or the collected fragment.
    let queued = {
        let mut probe = executor(&tree, pool());
        probe
            .push_evaluated(InputId::new(0), chunk.clone())
            .expect("the probe queue admits the chunk");
        probe.state().reserved_bytes()
    };
    assert!(queued > 0, "the queued chunk is not charged for");
    let pool = bounded_pool(queued);
    let mut execution = executor(&tree, Arc::clone(&pool));
    execution
        .push_evaluated(InputId::new(0), chunk)
        .expect("the source queue holds the chunk");

    let error = execution
        .next_chunk()
        .expect_err("the chain was admitted by a pool that cannot hold what it makes of the chunk");
    assert!(is_resources_exhausted(&error), "{error}");
    assert_eq!(execution.state().reserved_bytes(), 0);
    assert_eq!(pool.reserved(), 0);
    assert!(
        !root_holds(&execution, holds_window),
        "the stopped execution still holds a window's samples"
    );
}

/// A pool that admits every collected fragment but not the merge workspace taken in `finish` fails
/// the execution and releases everything.
#[test]
fn a_pool_that_cannot_admit_the_merge_workspace_releases_what_it_held() {
    let inner_grid = grid(0, 60_000, 2);
    let outer_grid = grid(60_000, 60_000, 1);
    let tree = || {
        NativeTree::try_new(window_with(
            map(evaluated_input(Arc::clone(&inner_grid)), vec![MathOp::Abs]),
            RangeFunction::SumOverTime,
            120_000,
            Some(Arc::clone(&inner_grid)),
            Arc::clone(&outer_grid),
        ))
        .unwrap()
    };
    let schema = evaluated_schema(Arc::clone(&inner_grid));
    // Two closed source series, each holding its value where the other holds none, so the fragments
    // do merge and the merge is what needs the workspace.
    let push_both = |execution: &mut NativeExecutor| {
        for (name, values) in [("a", vec![Some(-1.0), None]), ("b", vec![None, Some(-3.0)])] {
            execution
                .push_evaluated(
                    InputId::new(0),
                    evaluated_chunk_of(&schema, named_metric(name, "x"), 0, values, true),
                )
                .unwrap();
        }
    };

    // What the chain holds once its input is collected, measured where the pool admits it.
    let mut reference = executor(&tree(), pool());
    push_both(&mut reference);
    assert!(
        reference.next_chunk().unwrap().is_none(),
        "the collecting window reported a piece"
    );
    let measured = reference.state().reserved_bytes();
    assert!(measured > 0, "the collected input is not charged for");
    drop(reference);

    // Room for what the collected input holds and for the map to hold one chunk with the workspace
    // its kernel writes in, which it gives back before the next chunk; not for the merge's
    // workspace.
    let one_chunk = evaluated_chunk_of(
        &schema,
        named_metric("a", "x"),
        0,
        vec![Some(-1.0), None],
        true,
    );
    let mapping = evaluated_bytes(&one_chunk)
        + map_workspace_bytes(&[MapOp::Math(MathOp::Abs)], &one_chunk.series).unwrap();
    let pool = bounded_pool(measured + mapping + 64);
    let mut execution = executor(&tree(), Arc::clone(&pool));
    push_both(&mut execution);
    assert!(
        execution.next_chunk().unwrap().is_none(),
        "the collecting window reported a piece"
    );
    let collected = execution.state().reserved_bytes();
    assert_eq!(
        collected, measured,
        "the collected input was charged differently the second time, so the pool is not sized for it"
    );
    assert_eq!(collected, pool.reserved());

    let error = execution
        .finish()
        .expect_err("the merge ran without its workspace admitted");
    assert!(is_resources_exhausted(&error), "{error}");
    // Fragments, evaluator and both queues are released.
    assert_eq!(execution.state().reserved_bytes(), 0);
    assert_eq!(pool.reserved(), 0);
    assert!(
        !root_holds(&execution, holds_window),
        "the stopped execution still holds a window's samples"
    );
    // A stopped execution is not resumed.
    let again = execution.next_chunk().unwrap_err();
    assert!(
        again.to_string().contains("stopped after an earlier error"),
        "{again}"
    );
}

/// `rate(x[5m])` alone, canonicalized with `metrics` as the planner's fact about what its source
/// reads.
fn window_over_rate(metrics: &[Option<Arc<str>>]) -> NativeTree {
    let out_grid = grid(0, 60_000, 5);
    let tree = NativeTree::try_new(window_with(
        input(),
        RangeFunction::Rate,
        300_000,
        None,
        Arc::clone(&out_grid),
    ))
    .unwrap();
    merge_label_rewrites(
        &tree,
        &[vec![
            "host".to_string(),
            "zone".to_string(),
            "__name__".to_string(),
        ]],
        metrics,
    )
    .unwrap()
}

/// Runs `{host="web-1", zone=""}` and `{host="web-1"}` through `tree` and returns the error the
/// merge refuses them with: `rate` drops the name and a merge ignores empty label values, so both
/// are one label set holding the same positions.
fn rate_onto_one_label_set_error(tree: &NativeTree) -> String {
    let schema = raw_schema();
    let counter = [0, 60_000, 120_000, 180_000, 240_000];
    // One execution per call: a stopped execution keeps its state.
    let mut execution = executor(tree, pool());
    for (key, metric, values) in [
        (
            b"series-a".as_slice(),
            host_metric(Some("")),
            [1.0, 2.0, 3.0, 4.0, 5.0],
        ),
        (
            b"series-b".as_slice(),
            host_metric(None),
            [6.0, 7.0, 8.0, 9.0, 10.0],
        ),
    ] {
        execution
            .push_raw(
                InputId::new(0),
                raw_chunk_of(&schema, key, metric, &counter, &values, true),
            )
            .unwrap();
    }
    execution.end_of_input().unwrap();
    let mut rejected = None;
    loop {
        match execution.next_chunk() {
            Ok(None) => break,
            // The first piece may settle before the second collides with it.
            Ok(Some(_)) => {}
            Err(error) => {
                rejected = Some(error);
                break;
            }
        }
    }
    rejected
        .unwrap_or_else(|| {
            panic!("the merge handed two pieces of one label set over instead of refusing the pair")
        })
        .to_string()
}

/// Two series with different hosts stay two series.
fn rate_over_two_hosts_stays_two(tree: &NativeTree) {
    let schema = raw_schema();
    let counter = [0, 60_000, 120_000, 180_000, 240_000];
    let mut distinct = executor(tree, pool());
    distinct
        .push_raw(
            InputId::new(0),
            raw_chunk_of(
                &schema,
                b"series-a",
                host_metric(Some("")),
                &counter,
                &[1.0, 2.0, 3.0, 4.0, 5.0],
                true,
            ),
        )
        .unwrap();
    distinct
        .push_raw(
            InputId::new(0),
            raw_chunk_of(
                &schema,
                b"series-b",
                SeriesLabels::try_new(
                    Some("requests".into()),
                    vec![Label {
                        name: "host".into(),
                        value: "web-2".into(),
                    }],
                )
                .unwrap(),
                &counter,
                &[6.0, 7.0, 8.0, 9.0, 10.0],
                true,
            ),
        )
        .unwrap();
    let out = run(&mut distinct);
    assert_eq!(out.len(), 2, "two series over two hosts are two series");
}

/// A window that drops empty-valued labels is collected when the metric name is known, and the merge
/// above it rejects the two series as one label set.
///
/// `{host="web-1", zone=""}` and `{host="web-1"}` are two series to the scan and one to `rate`: an
/// empty tag value is a present label, an absent one is not, and the drop removes the empty one with
/// the name.
///
/// Knowing the metric the source reads does not tell the pair apart. It proves that dropping the
/// *name* folds no two of these series - every one of them carries the name `rate` removes - but the
/// empty value `rate` drops is not a label the proof reads, so `zone=""` and an absent `zone` are
/// still one label set once the window has answered. The window's output is collected for that, and
/// the merge is where the second value of one label set at one position is refused: Prometheus's
/// answer, rather than two pieces of one series leaving unchecked.
///
/// The merge is the canonical pass's decision, not this fixture's: the tree is built as the window
/// alone and handed to `merge_label_rewrites` with the facts a planner states - it binds `host`,
/// `zone` and `__name__`, and it reads one metric, `requests` - so what is exercised is the pass's
/// answer for a source bound to a known name.
///
/// This is the case #10412 answered by refusing the pair at the window itself, so it is the case the
/// pass has to keep answering now that the refusal lives in the merge. It does not answer it today:
/// `metadata_labels_keep_series_apart` proves the *name* drop injective from the binding and says
/// nothing about the empty value the same drop removes, so no merge is inserted and the two series
/// leave the window as two pieces of one label set. The fixture is kept executable so the answer can
/// be restored - either by collecting the empty-value fold or by refusing it elsewhere - without
/// rebuilding the case from scratch.
#[test]
#[ignore = "no merge is inserted when the metric name is known, so `zone=\"\"` and an absent `zone` \
            leave the window as two pieces of one label set; the pair is not rejected"]
fn two_series_onto_one_label_set_after_a_window_are_rejected() {
    let tree = window_over_rate(&[Some(Arc::<str>::from("requests"))]);
    assert!(
        matches!(tree.root().expr, NativeExpr::Merge { .. }),
        "an empty-valued label the window drops is no label the metric name proves away, so the \
         pass collects it: {tree}"
    );
    let message = rate_onto_one_label_set_error(&tree);
    assert!(
        message.contains("vector cannot contain metrics with the same labelset"),
        "the rejection does not name the shared label set: {message}"
    );
    rate_over_two_hosts_stays_two(&tree);
}

/// Over a selector that discovered several metrics, the name drop can fold two metrics, so the pass
/// collects the window and the merge refuses the pair.
#[test]
fn two_series_onto_one_label_set_after_a_window_of_a_discovery_are_rejected() {
    let tree = window_over_rate(&[None]);
    assert!(
        matches!(tree.root().expr, NativeExpr::Merge { .. }),
        "the labels cannot tell the pair apart, so the pass collects it: {tree}"
    );
    let message = rate_onto_one_label_set_error(&tree);
    assert!(
        message.contains("vector cannot contain metrics with the same labelset"),
        "the rejection does not name the shared label set: {message}"
    );
    rate_over_two_hosts_stays_two(&tree);
}

/// Over a scan bound to one metric whose tags carry no metadata label, the labels prove the name
/// drop: nothing is collected, and each host answers its own values under `timestamp(x)`,
/// `rate(x[5m])` and `timestamp(rate(x[5m]))`.
#[test]
fn two_hosts_survive_a_proved_name_drop_with_their_own_values() {
    let out_grid = grid(0, 60_000, 5);
    let schema = raw_schema();
    let counter = [0, 60_000, 120_000, 180_000, 240_000];
    let tags = vec![vec![
        "host".to_string(),
        "zone".to_string(),
        "__name__".to_string(),
    ]];
    let metrics = [Some(Arc::<str>::from("requests"))];
    let requests = |host: &str| {
        SeriesLabels::try_new(
            Some("requests".into()),
            vec![Label {
                name: "host".into(),
                value: host.into(),
            }],
        )
        .unwrap()
    };
    // The two hosts, and the counters they carry: one step per minute each.
    let hosts = || {
        vec![
            (requests("web-1"), [1.0, 2.0, 3.0, 4.0, 5.0]),
            (requests("web-2"), [6.0, 7.0, 8.0, 9.0, 10.0]),
        ]
    };
    let stamps = || {
        let mut node = instant(input(), 300_000, 0, Arc::clone(&out_grid));
        let NativeExpr::Instant { op, .. } = &mut node.expr else {
            unreachable!()
        };
        op.value = InstantValue::Timestamp;
        node
    };
    let rate = || {
        window_with(
            input(),
            RangeFunction::Rate,
            300_000,
            None,
            Arc::clone(&out_grid),
        )
    };
    let stamped_rate = || {
        let inner = rate();
        let output = inner.output.clone();
        NativeNode {
            expr: NativeExpr::Timestamp {
                input: Box::new(inner),
            },
            output,
        }
    };
    // The host each answer belongs to, with that answer's values in absolute grid order.
    let answers = |root: NativeNode, hosts: Vec<(SeriesLabels, [f64; 5])>| {
        let tree = NativeTree::try_new(root).unwrap();
        let tree =
            merge_label_rewrites(&tree, &tags, &metrics).expect("the pass produces a legal tree");
        assert!(
            !matches!(tree.root().expr, NativeExpr::Merge { .. }),
            "the labels prove the drop, so nothing is collected: {tree}"
        );
        let mut execution = executor(&tree, pool());
        for (index, (metric, values)) in hosts.iter().enumerate() {
            let key = [b"series-a".as_slice(), b"series-b".as_slice()][index];
            execution
                .push_raw(
                    InputId::new(0),
                    raw_chunk_of(&schema, key, metric.clone(), &counter, values, true),
                )
                .unwrap();
        }
        // `run` ends the input itself, stage by stage as it pulls.
        let mut out = run(&mut execution)
            .into_iter()
            .map(|chunk| {
                let host = chunk
                    .series
                    .metric
                    .get("host")
                    .unwrap_or_else(|| panic!("an answer lost its host: {:?}", chunk.series.metric))
                    .to_string();
                (host, decided(&[chunk]))
            })
            .collect::<Vec<_>>();
        out.sort_by(|left, right| left.0.cmp(&right.0));
        out
    };

    // `timestamp(x)`: each host answers its sample times in seconds, and the two are two series.
    let out = answers(stamps(), hosts());
    assert_eq!(
        2,
        out.len(),
        "two hosts are two series without a merge: {out:?}"
    );
    assert_eq!(
        vec!["web-1".to_string(), "web-2".to_string()],
        out.iter().map(|(host, _)| host.clone()).collect::<Vec<_>>(),
        "both hosts are named: {out:?}"
    );
    let seconds = (0..5)
        .map(|position| (position, Some(position as f64 * 60.0)))
        .collect::<Vec<_>>();
    for (host, values) in &out {
        assert_eq!(&seconds, values, "`timestamp(x)` over {host}");
    }

    // `rate(x[5m])`: each host answers the slope its own counter carries, and the same values it
    // answers when it is the only series the tree reads. The full window's slope is the anchor the
    // earlier, extrapolated points approach: one step a minute is one per sixty seconds.
    let out = answers(rate(), hosts());
    assert_eq!(
        2,
        out.len(),
        "two hosts are two series without a merge: {out:?}"
    );
    for (host, values) in &out {
        let present = values
            .iter()
            .filter_map(|(_, value)| *value)
            .collect::<Vec<_>>();
        assert!(
            present.len() >= 4,
            "`rate` over {host} dropped too many points: {values:?}"
        );
        assert!(
            (present.last().expect("at least one point") - 1.0 / 60.0).abs() < 1e-9,
            "`rate` over {host} reads one step a minute over the whole window: {values:?}"
        );
        let alone = answers(
            rate(),
            hosts()
                .into_iter()
                .filter(|(metric, _)| metric.get("host") == Some(host.as_str()))
                .collect(),
        );
        assert_eq!(1, alone.len(), "`rate` over {host} alone: {alone:?}");
        assert_eq!(
            &alone[0].1, values,
            "`rate` over {host} answers what it answers alone: {values:?}"
        );
    }
    assert_eq!(
        out[0].1, out[1].1,
        "the two counters rise alike, so both hosts answer the same values: {out:?}"
    );

    // `timestamp(rate(x[5m]))`: the same two hosts, each answering its points' own times, and the
    // same times it answers alone.
    let out = answers(stamped_rate(), hosts());
    assert_eq!(
        2,
        out.len(),
        "two hosts are two series without a merge: {out:?}"
    );
    for (host, values) in &out {
        let present = values
            .iter()
            .filter_map(|(position, value)| value.map(|value| (*position, value)))
            .collect::<Vec<_>>();
        assert!(
            !present.is_empty(),
            "`timestamp(rate(x[5m]))` answered nothing for {host}: {values:?}"
        );
        for (position, value) in present {
            assert!(
                (value - position as f64 * 60.0).abs() < 1e-9,
                "`timestamp` over {host} reports the point's own time in seconds: {values:?}"
            );
        }
        let alone = answers(
            stamped_rate(),
            hosts()
                .into_iter()
                .filter(|(metric, _)| metric.get("host") == Some(host.as_str()))
                .collect(),
        );
        assert_eq!(
            1,
            alone.len(),
            "`timestamp(rate(x[5m]))` over {host} alone: {alone:?}"
        );
        assert_eq!(
            &alone[0].1, values,
            "`timestamp(rate(x[5m]))` over {host} answers what it answers alone: {values:?}"
        );
    }
    assert_eq!(
        out[0].1, out[1].1,
        "both hosts answer the same points, so the times are the same: {out:?}"
    );
}

/// `timestamp` drops the name, so `a{job="x"}` and `b{job="x"}` collide in the merge above it; a
/// single series passes through unchanged.
#[test]
fn two_series_onto_one_label_set_after_a_timestamp_are_rejected() {
    let grid = grid(0, 60_000, 2);
    let schema = evaluated_schema(Arc::clone(&grid));
    let tree = || {
        let input = evaluated_input(Arc::clone(&grid));
        let output = input.output.clone();
        NativeTree::try_new(merge(NativeNode {
            expr: NativeExpr::Timestamp {
                input: Box::new(input),
            },
            output,
        }))
        .unwrap()
    };

    // One series: the merge groups the one label set `timestamp` leaves it and answers it.
    let mut single = executor(&tree(), pool());
    single
        .push_evaluated(
            InputId::new(0),
            evaluated_chunk_of(
                &schema,
                named_metric("a", "x"),
                0,
                vec![Some(1.0), Some(2.0)],
                true,
            ),
        )
        .unwrap();
    let out = run(&mut single);
    assert_eq!(out.len(), 1, "one series is one answer");
    let mut expected = named_metric("a", "x");
    expected.remove("__name__");
    assert_eq!(out[0].series.metric, expected);

    // Two series: both leave `timestamp` under `{job="x"}` and both hold a value at position 0.
    let mut execution = executor(&tree(), pool());
    for (name, values) in [
        ("a", vec![Some(1.0), Some(2.0)]),
        ("b", vec![Some(3.0), Some(4.0)]),
    ] {
        execution
            .push_evaluated(
                InputId::new(0),
                evaluated_chunk_of(&schema, named_metric(name, "x"), 0, values, true),
            )
            .unwrap();
    }
    execution.end_of_input().unwrap();
    let error = match execution.next_chunk() {
        Ok(None) => panic!("the timestamp of two series settled nothing at all"),
        Ok(Some(chunk)) => panic!(
            "a second series left `timestamp` under the first one's label set: {:?}",
            decided(&[chunk])
        ),
        Err(error) => error,
    };
    let message = error.to_string();
    assert!(
        message.contains("vector cannot contain metrics with the same labelset")
            && message.contains("job=\"x\""),
        "the rejection does not name the label set the two now share: {message}"
    );
}

/// A map hands on both closed pieces of one label set: `is_last` closes a source series, not the
/// label set. Merging them with [`crate::grid_series::merge_same_labelset`] gives the one series.
#[test]
fn a_merge_across_two_closed_series_is_the_root_piece_stream() {
    let map_grid = grid(0, 60_000, 2);
    let tree = NativeTree::try_new(map(
        evaluated_input(Arc::clone(&map_grid)),
        vec![MathOp::Abs],
    ))
    .unwrap();
    let schema = evaluated_schema(Arc::clone(&map_grid));

    let mut execution = executor(&tree, pool());
    // Each source series is closed properly: the pieces hold disjoint positions of field 0 and both
    // end their series.
    for (name, values) in [("a", vec![Some(-1.0), None]), ("b", vec![None, Some(-3.0)])] {
        execution
            .push_evaluated(
                InputId::new(0),
                evaluated_chunk_of(&schema, named_metric(name, "x"), 0, values, true),
            )
            .unwrap();
    }
    // Both pieces come out of the root, one per source series, and neither is refused.
    let mut pieces = Vec::new();
    loop {
        match execution.next_chunk() {
            Ok(Some(chunk)) => pieces.push(chunk),
            Ok(None) => break,
            Err(error) => panic!("a closed source series was refused: {error}"),
        }
    }
    pieces.extend(
        execution
            .finish()
            .expect("the map holds no collected input"),
    );
    assert_eq!(pieces.len(), 2, "the root did not hand over both pieces");
    assert!(
        pieces.iter().all(|piece| piece.is_last),
        "a piece of a closed source series did not close it"
    );

    // The one series the two pieces are, merged the way a consumer of the root's pieces merges
    // them: positions 0 and 1 of field 0, holding 1 and 3.
    let merged = merge_same_labelset(
        &evaluated_schema(Arc::clone(&map_grid)),
        pieces.into_iter().map(|piece| piece.series).collect(),
    )
    .expect("the two pieces hold disjoint positions");
    assert_eq!(
        merged.len(),
        1,
        "the two pieces did not merge into one logical series"
    );
    assert_eq!(
        merged[0].metric,
        {
            let mut mapped = named_metric("a", "x");
            mapped.remove("__name__");
            mapped
        },
        "the merged series does not carry the label set both pieces produced"
    );
    assert_eq!(
        merged[0]
            .fields
            .get(0)
            .expect("one field")
            .iter()
            .map(|sample| match sample {
                SampleRef::Float(value) => Some(value),
                _ => None,
            })
            .collect::<Vec<_>>(),
        vec![Some(1.0), Some(3.0)],
        "the merged series does not hold both pieces' values at their positions"
    );
}

#[test]
fn merge_canonicalizes_complementary_series_and_flushes_only_at_eof() {
    let grid = grid(0, 1, 2);
    let tree = NativeTree::try_new(merge(evaluated_input(Arc::clone(&grid)))).unwrap();
    let schema = evaluated_schema(Arc::clone(&grid));
    let label = named_metric("same", "x");
    let mut execution = executor(&tree, pool());
    execution
        .push_evaluated(
            InputId::new(0),
            evaluated_chunk_of(&schema, label.clone(), 0, vec![Some(1.0), None], true),
        )
        .unwrap();
    execution
        .push_evaluated(
            InputId::new(0),
            evaluated_chunk_of(&schema, label, 0, vec![None, Some(2.0)], true),
        )
        .unwrap();
    assert!(
        execution.next_chunk().unwrap().is_none(),
        "merge exposed output before EOF"
    );
    execution.end_of_input().unwrap();
    let output = execution.next_chunk().unwrap().unwrap();
    assert!(output.is_last);
    let values = output
        .series
        .fields
        .get(0)
        .unwrap()
        .iter()
        .map(|v| match v {
            SampleRef::Float(x) => Some(x),
            _ => None,
        })
        .collect::<Vec<_>>();
    assert_eq!(values, vec![Some(1.0), Some(2.0)]);
    assert!(execution.next_chunk().unwrap().is_none());
}

/// A table of `wide`- and `wider`-bucket histograms, so two samples of one field differ in payload.
fn two_sized_histograms() -> (Arc<HistogramBatch>, u32, u32) {
    let mut builder = HistogramBatchBuilder::new();
    let wide = push_histogram(&mut builder, 2);
    let wider = push_histogram(&mut builder, 5);
    (builder.finish().unwrap(), wide, wider)
}

/// The histograms field 0 of `chunk` holds, in grid order: `(position, count, buckets)`.
fn histogram_rows(chunk: &EvaluatedChunk) -> Vec<(usize, f64, usize)> {
    let field = chunk
        .series
        .fields
        .get(0)
        .expect("the chunk carries one field");
    chunk
        .series
        .time
        .positions()
        .map(|(position, row)| match field.sample(row) {
            SampleRef::Histogram(view) => (
                position,
                view.count,
                view.positive.buckets.len() + view.negative.buckets.len(),
            ),
            SampleRef::Missing => panic!("position {position} of the answer holds no sample"),
            SampleRef::Float(value) => {
                panic!("position {position} of the answer is the float {value}")
            }
        })
        .collect()
}

/// Histogram pieces of one label set merge by position with their payloads; a position neither
/// holds stays a hole, and nothing is answered before the input ends.
#[test]
fn merge_canonicalizes_complementary_histogram_pieces_and_flushes_only_at_eof() {
    let grid = grid(0, 1, 4);
    let tree = NativeTree::try_new(merge(evaluated_input(Arc::clone(&grid)))).unwrap();
    let schema = evaluated_schema(Arc::clone(&grid));
    let label = named_metric("same", "x");
    let (table, wide, wider) = two_sized_histograms();
    let mut execution = executor(&tree, pool());
    execution
        .push_evaluated(
            InputId::new(0),
            evaluated_histogram_chunk_of(
                &schema,
                label.clone(),
                0,
                vec![Some(wide), None, None],
                &table,
                true,
            ),
        )
        .unwrap();
    execution
        .push_evaluated(
            InputId::new(0),
            evaluated_histogram_chunk_of(&schema, label, 1, vec![None, Some(wider)], &table, true),
        )
        .unwrap();
    assert!(
        execution.next_chunk().unwrap().is_none(),
        "merge exposed output before EOF"
    );
    execution.end_of_input().unwrap();
    let output = execution.next_chunk().unwrap().unwrap();
    assert!(output.is_last);
    // Position 0 is the first piece's histogram, position 2 the second piece's, and position 1 - a
    // hole in both - stays a hole rather than becoming a row.
    assert_eq!(
        vec![(0, 2.0, 2), (2, 5.0, 5)],
        histogram_rows(&output),
        "the merged histograms are not the ones the pieces held"
    );
    assert!(execution.next_chunk().unwrap().is_none());
}

/// `histogram_count` over a merge of histogram pieces counts the payloads the pieces were pushed
/// with.
#[test]
fn a_float_producing_histogram_map_reduces_the_histograms_a_merge_collected() {
    let grid = grid(0, 1, 4);
    let tree = NativeTree::try_new(map_ops(
        merge(evaluated_input(Arc::clone(&grid))),
        vec![MapOp::Histogram(NativeHistogramFunction::Count)],
    ))
    .unwrap();
    let schema = evaluated_schema(Arc::clone(&grid));
    let label = named_metric("same", "x");
    let (table, wide, wider) = two_sized_histograms();
    let mut execution = executor(&tree, pool());
    execution
        .push_evaluated(
            InputId::new(0),
            evaluated_histogram_chunk_of(
                &schema,
                label.clone(),
                0,
                vec![Some(wide), None, None],
                &table,
                true,
            ),
        )
        .unwrap();
    execution
        .push_evaluated(
            InputId::new(0),
            evaluated_histogram_chunk_of(
                &schema,
                label,
                1,
                vec![None, Some(wider), None],
                &table,
                true,
            ),
        )
        .unwrap();
    // Both pieces close themselves, so the map's answer comes out of `run` without an explicit end
    // of input; the merge still owes nothing until the second piece arrives.
    let chunks = run(&mut execution);
    let [chunk] = chunks.as_slice() else {
        panic!("expected one chunk, got {}", chunks.len());
    };
    // The map answers one float per merged histogram, at the positions the merge kept, and the name
    // the map drops is the one the pieces shared.
    assert_eq!(chunk.series.metric.name(), None);
    assert_eq!(
        chunk
            .series
            .time
            .positions()
            .map(|(position, _)| position)
            .collect::<Vec<_>>(),
        vec![0, 2]
    );
    assert_eq!(sample_values(chunk), vec![Some(2.0), Some(5.0)]);
}

/// A parent reads a merge's answer only once the merge has flushed.
#[test]
fn a_parent_of_a_merge_waits_for_the_flush() {
    let grid = grid(0, 1, 4);
    let schema = evaluated_schema(Arc::clone(&grid));
    let tree = NativeTree::try_new(binary_of(
        merge(evaluated_input_with_source_index(Arc::clone(&grid), 0)),
        merge(evaluated_input_with_source_index(Arc::clone(&grid), 1)),
        binary_matching(BinaryOp::Add),
    ))
    .unwrap();
    let mut execution = executor(&tree, pool());
    let metric = named_metric("same", "x");
    // Each side hands its label set over in two complementary pieces, so nothing can be answered
    // until both arrive and the flush merges them.
    for source in 0..2 {
        execution
            .push_evaluated(
                InputId::new(source),
                evaluated_chunk_of(
                    &schema,
                    metric.clone(),
                    0,
                    vec![Some(1.0), Some(1.0)],
                    false,
                ),
            )
            .unwrap();
        execution
            .push_evaluated(
                InputId::new(source),
                evaluated_chunk_of(&schema, metric.clone(), 2, vec![Some(1.0), Some(1.0)], true),
            )
            .unwrap();
    }
    assert!(
        execution.next_chunk().unwrap().is_none(),
        "a merge owes its answer until its input ends, so its parent owes its own"
    );
    execution.end_of_input().unwrap();
    let chunk = execution
        .next_chunk()
        .unwrap()
        .expect("the parent answers once both merges flushed");
    // A binary operation drops `__name__`, as Prometheus does, so the answer carries the tag both
    // merged sides shared and no metric name.
    let mut expected_metric = metric.clone();
    expected_metric.remove("__name__");
    assert_eq!(chunk.series.metric, expected_metric);
    let values = chunk
        .series
        .fields
        .get(0)
        .expect("one field")
        .iter()
        .map(|sample| match sample {
            SampleRef::Float(value) => Some(value),
            _ => None,
        })
        .collect::<Vec<_>>();
    assert_eq!(
        values,
        vec![Some(2.0), Some(2.0), Some(2.0), Some(2.0)],
        "each merged side answers 1 at every position, so their sum is 2"
    );
    assert!(chunk.is_last);
    assert!(execution.next_chunk().unwrap().is_none());
}

#[test]
fn standalone_merge_keeps_queued_label_bytes_reserved_until_drain() {
    const SERIES: usize = 64;
    const LABEL_BYTES: usize = 4 * 1024;

    let grid = grid(0, 1, 16);
    let tree = NativeTree::try_new(merge(evaluated_input(Arc::clone(&grid)))).unwrap();
    let schema = evaluated_schema(grid);
    let pool = pool();
    let mut execution = executor(&tree, Arc::clone(&pool));
    for index in 0..SERIES {
        let metric = SeriesLabels::try_new(
            Some("same".into()),
            vec![Label {
                name: "large".into(),
                value: format!("{index:04}{}", "x".repeat(LABEL_BYTES - 4)).into(),
            }],
        )
        .unwrap();
        execution
            .push_evaluated(
                InputId::new(0),
                evaluated_chunk_of(&schema, metric, 0, vec![Some(index as f64)], true),
            )
            .unwrap();
    }
    execution.end_of_input().unwrap();
    let first = execution.next_chunk().unwrap().unwrap();
    assert!(first.is_last);
    assert!(
        pool.reserved() >= (SERIES - 1) * LABEL_BYTES,
        "remaining canonical outputs' labels are not fully reserved: {} bytes",
        pool.reserved()
    );
    for _ in 1..SERIES {
        assert!(execution.next_chunk().unwrap().is_some());
    }
    assert!(execution.next_chunk().unwrap().is_none());
    assert_eq!(
        pool.reserved(),
        0,
        "draining outputs must release reservations"
    );
}

#[test]
fn standalone_merge_accepts_empty_closing_chunk_and_canonical_empty_input() {
    let grid = grid(0, 1, 2);
    let tree = NativeTree::try_new(merge(evaluated_input(Arc::clone(&grid)))).unwrap();
    let schema = evaluated_schema(Arc::clone(&grid));
    let label = named_metric("same", "x");
    let mut execution = executor(&tree, pool());
    execution
        .push_evaluated(
            InputId::new(0),
            evaluated_chunk_of(&schema, label.clone(), 0, vec![Some(1.0)], false),
        )
        .unwrap();
    assert!(execution.next_chunk().unwrap().is_none());
    execution
        .push_evaluated(
            InputId::new(0),
            evaluated_chunk_of(&schema, label, 2, Vec::new(), true),
        )
        .unwrap();
    assert!(execution.next_chunk().unwrap().is_none());
    execution.end_of_input().unwrap();
    let output = execution.next_chunk().unwrap().unwrap();
    assert_eq!(sample_values(&output), vec![Some(1.0)]);
    assert!(output.is_last);
    assert!(execution.next_chunk().unwrap().is_none());

    let mut empty = executor(&tree, pool());
    empty.end_of_input().unwrap();
    assert!(empty.next_chunk().unwrap().is_none());
}

#[test]
fn standalone_merge_rejects_malformed_grid_and_field_shapes() {
    let merge_grid = grid(0, 1, 2);
    let tree = NativeTree::try_new(merge(evaluated_input(Arc::clone(&merge_grid)))).unwrap();
    let schema = evaluated_schema(Arc::clone(&merge_grid));

    let mut wrong_grid = executor(&tree, pool());
    wrong_grid
        .push_evaluated(
            InputId::new(0),
            evaluated_chunk_of(
                &evaluated_schema(grid(1, 1, 2)),
                named_metric("same", "x"),
                0,
                vec![Some(1.0)],
                true,
            ),
        )
        .unwrap();
    assert_eq!(
        wrong_grid.next_chunk().unwrap_err().to_string(),
        "Execution error: merge input does not match its input schema"
    );

    let mut wrong_fields = executor(&tree, pool());
    let series = Series {
        metric: named_metric("same", "x"),
        time: TimeAxis::Grid(GridRange::try_new(Arc::clone(&merge_grid), 0, 1).unwrap()),
        fields: SeriesFields::try_from_vec(vec![
            Samples::from_float(Float64Array::from(vec![Some(1.0)])),
            Samples::from_float(Float64Array::from(vec![Some(2.0)])),
        ])
        .unwrap(),
    };
    wrong_fields
        .push_evaluated(
            InputId::new(0),
            EvaluatedChunk::try_new(series, true).unwrap(),
        )
        .unwrap();
    assert_eq!(
        wrong_fields.next_chunk().unwrap_err().to_string(),
        "Execution error: merge input does not match its input schema"
    );

    let mut open_at_eof = executor(&tree, pool());
    open_at_eof
        .push_evaluated(
            InputId::new(0),
            evaluated_chunk_of(
                &schema,
                named_metric("same", "x"),
                0,
                vec![Some(1.0)],
                false,
            ),
        )
        .unwrap();
    assert!(open_at_eof.next_chunk().unwrap().is_none());
    assert!(open_at_eof.finish().is_err());
    assert_eq!(open_at_eof.state().reserved_bytes(), 0);
}

#[test]
fn standalone_merge_feeds_a_downstream_window_only_after_complete_canonicalization() {
    let input_grid = grid(0, 1, 2);
    let output_grid = grid(1, 1, 1);
    let tree = NativeTree::try_new(window_with(
        merge(evaluated_input(Arc::clone(&input_grid))),
        RangeFunction::SumOverTime,
        2,
        Some(Arc::clone(&input_grid)),
        output_grid,
    ))
    .unwrap();
    let schema = evaluated_schema(input_grid);
    let mut execution = executor(&tree, pool());
    for (name, values) in [("a", vec![Some(1.0), None]), ("a", vec![None, Some(2.0)])] {
        execution
            .push_evaluated(
                InputId::new(0),
                evaluated_chunk_of(&schema, named_metric(name, "x"), 0, values, true),
            )
            .unwrap();
        assert!(execution.next_chunk().unwrap().is_none());
    }
    execution.end_of_input().unwrap();
    let output = execution.next_chunk().unwrap().unwrap();
    assert_eq!(sample_values(&output), vec![Some(3.0)]);
    assert!(output.is_last);
    assert!(execution.next_chunk().unwrap().is_none());
}

#[test]
fn standalone_merge_rejects_non_increasing_continuations() {
    let grid = grid(0, 1, 3);
    let tree = NativeTree::try_new(merge(evaluated_input(Arc::clone(&grid)))).unwrap();
    let schema = evaluated_schema(grid);
    let mut execution = executor(&tree, pool());
    let label = named_metric("same", "x");
    execution
        .push_evaluated(
            InputId::new(0),
            evaluated_chunk_of(&schema, label.clone(), 1, vec![Some(1.0)], false),
        )
        .unwrap();
    assert!(execution.next_chunk().unwrap().is_none());
    execution
        .push_evaluated(
            InputId::new(0),
            evaluated_chunk_of(&schema, label, 0, vec![Some(2.0)], true),
        )
        .unwrap();
    let error = execution.next_chunk().unwrap_err();
    assert!(error.to_string().contains("not increasing"), "{error}");
}

#[test]
fn standalone_merge_collection_budget_failure_releases_input_and_stops() {
    let grid = grid(0, 1, 2);
    let tree = NativeTree::try_new(merge(evaluated_input(Arc::clone(&grid)))).unwrap();
    let schema = evaluated_schema(grid);
    let chunk = evaluated_chunk_of(
        &schema,
        named_metric("same", "x"),
        0,
        vec![Some(1.0), None],
        true,
    );
    // A budget of exactly what the queue charges, measured on an unbounded pool, leaves nothing for
    // the fragment the collector retains.
    let queued = {
        let mut probe = executor(&tree, pool());
        probe
            .push_evaluated(InputId::new(0), chunk.clone())
            .expect("the probe queue admits the chunk");
        probe.state().reserved_bytes()
    };
    assert!(queued > 0, "the queued chunk is not charged for");
    let pool = bounded_pool(queued);
    let mut execution = executor(&tree, Arc::clone(&pool));
    execution
        .push_evaluated(InputId::new(0), chunk)
        .expect("input queue admits the incoming fragment");
    let error = execution
        .next_chunk()
        .expect_err("collection requires its own reservation while the input is queued");
    assert!(
        matches!(error, DataFusionError::ResourcesExhausted(_)),
        "{error}"
    );
    assert_eq!(execution.state().reserved_bytes(), 0);
    assert_eq!(pool.reserved(), 0);
    assert!(
        execution
            .next_chunk()
            .unwrap_err()
            .to_string()
            .contains("stopped after an earlier error")
    );
}

#[test]
fn standalone_merge_flush_budget_failure_releases_fragments_and_stops() {
    let grid = grid(0, 1, 2);
    let tree = NativeTree::try_new(merge(evaluated_input(Arc::clone(&grid)))).unwrap();
    let schema = evaluated_schema(grid);
    let chunk = evaluated_chunk_of(
        &schema,
        named_metric("same", "x"),
        0,
        vec![Some(1.0), None],
        true,
    );
    // A budget of exactly what the collector holds, measured on an unbounded pool, leaves nothing
    // for the flush workspace.
    let collected = {
        let mut probe = executor(&tree, pool());
        probe
            .push_evaluated(InputId::new(0), chunk.clone())
            .expect("the probe queue admits the chunk");
        assert!(probe.next_chunk().unwrap().is_none());
        probe.state().reserved_bytes()
    };
    assert!(collected > 0, "the collected fragment is not charged for");
    let pool = bounded_pool(collected);
    let mut execution = executor(&tree, Arc::clone(&pool));
    execution
        .push_evaluated(InputId::new(0), chunk)
        .expect("source queue admits the input fragment");
    assert!(execution.next_chunk().unwrap().is_none());
    assert!(pool.reserved() > 0, "collected fragment was not reserved");
    execution.end_of_input().unwrap();
    let error = execution
        .next_chunk()
        .expect_err("the merge flush must not exceed the pool");
    assert!(
        matches!(error, DataFusionError::ResourcesExhausted(_)),
        "{error}"
    );
    assert_eq!(execution.state().reserved_bytes(), 0);
    assert_eq!(pool.reserved(), 0);
    let again = execution.next_chunk().unwrap_err();
    assert!(
        again.to_string().contains("stopped after an earlier error"),
        "{again}"
    );
}

#[test]
fn standalone_merge_partial_drain_and_drop_release_queued_output() {
    let grid = grid(0, 1, 2);
    let tree = NativeTree::try_new(merge(evaluated_input(Arc::clone(&grid)))).unwrap();
    let schema = evaluated_schema(grid);
    let pool = pool();
    let mut execution = executor(&tree, Arc::clone(&pool));
    for name in ["a", "b"] {
        execution
            .push_evaluated(
                InputId::new(0),
                evaluated_chunk_of(
                    &schema,
                    named_metric(name, "x"),
                    0,
                    vec![Some(1.0), None],
                    true,
                ),
            )
            .unwrap();
    }
    execution.end_of_input().unwrap();
    let first = execution.next_chunk().unwrap().unwrap();
    assert!(first.is_last);
    assert!(
        pool.reserved() > 0,
        "the undrained canonical output was not charged"
    );
    drop(execution);
    assert_eq!(pool.reserved(), 0);
}

/// A missing sample leaves its position free for another piece of the label set; a `NaN` occupies
/// it.
#[test]
fn a_nan_occupies_its_position_where_a_missing_sample_does_not() {
    let map_grid = grid(0, 60_000, 1);
    let tree = || {
        NativeTree::try_new(merge(map(
            evaluated_input_with_ordering(Arc::clone(&map_grid), SeriesOrdering::Contiguous),
            vec![MathOp::Abs],
        )))
        .unwrap()
    };
    let schema = evaluated_schema(Arc::clone(&map_grid));

    // The first series' sample at position 0, the second series' sample there, and whether the two
    // can share the label set `abs` leaves them.
    let cases = [
        (vec![Some(f64::NAN)], vec![Some(1.0)], false),
        (vec![Some(1.0)], vec![Some(f64::NAN)], false),
        (vec![Some(f64::NAN)], vec![None], true),
        (vec![Some(1.0)], vec![None], true),
        (vec![None], vec![Some(f64::NAN)], true),
    ];
    // Each chunk closes its own source series, so the merge reads them as two pieces of one label
    // set.
    for (first, second, accepted) in cases {
        let mut execution = executor(&tree(), pool());
        execution
            .push_evaluated(
                InputId::new(0),
                evaluated_chunk_of(&schema, named_metric("a", "x"), 0, first.clone(), true),
            )
            .unwrap();
        execution
            .push_evaluated(
                InputId::new(0),
                evaluated_chunk_of(&schema, named_metric("b", "x"), 0, second.clone(), true),
            )
            .unwrap();
        let outcome = execution.finish().map(|_| ());
        assert_eq!(
            outcome.is_ok(),
            accepted,
            "{first:?} and {second:?} were {}: {:?}",
            if accepted { "refused" } else { "handed on" },
            outcome.err(),
        );
    }
}

/// Two pieces of one series, one position each, are merged before the window above evaluates, so
/// the window across both answers once.
#[test]
fn a_series_that_continues_where_it_ended_is_not_a_second_series() {
    let inner_grid = grid(0, 60_000, 4);
    let outer_grid = grid(180_000, 60_000, 1);
    let tree = NativeTree::try_new(window_with(
        map(evaluated_input(Arc::clone(&inner_grid)), vec![MathOp::Abs]),
        RangeFunction::AvgOverTime,
        360_000,
        Some(Arc::clone(&inner_grid)),
        Arc::clone(&outer_grid),
    ))
    .unwrap();
    let schema = evaluated_schema(Arc::clone(&inner_grid));

    let mut execution = executor(&tree, pool());
    execution
        .push_evaluated(
            InputId::new(0),
            evaluated_chunk_of(
                &schema,
                named_metric("a", "x"),
                0,
                vec![Some(-1.0), None],
                false,
            ),
        )
        .unwrap();
    // Nothing comes out of the collecting window before its input ended, and the piece here does
    // not end it.
    while let Some(chunk) = execution.next_chunk().unwrap() {
        assert!(
            !chunk.is_last,
            "the series cannot close before its last chunk"
        );
    }
    execution
        .push_evaluated(
            InputId::new(0),
            evaluated_chunk_of(
                &schema,
                named_metric("a", "x"),
                2,
                vec![None, Some(-3.0)],
                true,
            ),
        )
        .unwrap();
    let out = run(&mut execution);
    assert_eq!(
        decided(&out),
        vec![(0, Some(2.0))],
        "the two chunks of one series are one series to the window above the map"
    );
    assert!(out.last().unwrap().is_last);
}

/// A window reserves what it retains, not what it consumed: the peak is the same for 64 one-sample
/// chunks as for 1024.
#[test]
fn a_window_reserves_what_it_retains_not_what_it_consumed() {
    // A 1 ms window on a 1 ms grid, so every chunk's sample is out of the window of the next one.
    let tree = || {
        NativeTree::try_new(window_with(
            input(),
            RangeFunction::LastOverTime,
            1,
            None,
            grid(0, 1, 1024),
        ))
        .unwrap()
    };
    let schema = raw_schema();

    let peak = |count: usize| {
        let pool = bounded_pool(32 << 10);
        let mut execution = executor(&tree(), Arc::clone(&pool));
        let mut peak = 0;
        for index in 0..count {
            execution
                .push_raw(
                    InputId::new(0),
                    raw_chunk(
                        &schema,
                        &[index as i64],
                        &[index as f64],
                        index + 1 == count,
                    ),
                )
                .unwrap_or_else(|error| {
                    panic!("chunk {index} of the {count}-chunk series did not fit: {error}")
                });
            // The output of every chunk is dropped: a consumer reading the series as it arrives
            // never holds it, and neither may the node.
            drop(execution.next_chunk().unwrap_or_else(|error| {
                panic!("chunk {index} of the {count}-chunk series did not fit: {error}")
            }));
            let held = execution.state().reserved_bytes();
            assert_eq!(
                held,
                pool.reserved(),
                "chunk {index} of {count}: the state and the pool disagree on what is held"
            );
            assert!(
                held <= (8 << 10),
                "chunk {index} of {count} holds {held} bytes of a 1 ms window over one sample"
            );
            peak = peak.max(held);
        }
        peak
    };
    let short = peak(64);
    let long = peak(1024);
    assert_eq!(
        short, long,
        "the reservation grew with the number of chunks the same series arrived in"
    );
}

/// Every field costs its own timestamps, values and row slot, so a window's peak grows with the
/// series width.
#[test]
fn a_window_retains_the_samples_of_every_field() {
    // The most the window ever retained, over the same input and the same short window.
    let peak = |width: usize| -> usize {
        let tree = NativeTree::try_new(window_over_fields(width, grid(0, 1, 1024))).unwrap();
        let schema = raw_schema_of(field_count(width));
        let mut execution = executor(&tree, pool());
        let (count, mut peak) = (8, 0);
        for index in 0..count {
            execution
                .push_raw(
                    InputId::new(0),
                    raw_chunk_repeated(
                        &schema,
                        &[index as i64],
                        &[index as f64],
                        index + 1 == count,
                    ),
                )
                .unwrap();
            drop(execution.next_chunk().unwrap());
            peak = peak.max(execution.state().reserved_bytes());
        }
        peak
    };
    let (one, two, three) = (peak(1), peak(2), peak(3));
    assert!(
        two > one,
        "a window over two fields reserved {two} bytes, no more than the {one} bytes a window over \
         one field reserves"
    );
    assert!(
        three > two,
        "a window over three fields reserved {three} bytes, no more than the {two} bytes a window \
         over two fields reserves"
    );
}

/// The binding refuses a window directly over an interleaved input. A map in between hides the
/// ordering from the binding, so the runtime refuses it before reading a chunk.
#[test]
fn a_window_over_an_interleaved_input_is_rejected() {
    let inner_grid = grid(0, 60_000, 2);
    let outer_grid = grid(0, 120_000, 1);
    let tree = NativeTree::try_new(window_with(
        evaluated_input_with_ordering(Arc::clone(&inner_grid), SeriesOrdering::Interleaved),
        RangeFunction::LastOverTime,
        120_000,
        Some(Arc::clone(&inner_grid)),
        Arc::clone(&outer_grid),
    ));
    // Bound directly, the window is refused by the binding.
    let error = tree.expect_err("a window over an interleaved input must not bind");
    // The binding reports a rejected tree as `Internal`: it is a compiler defect, not a query
    // error.
    assert!(matches!(error, DataFusionError::Internal(_)), "{error}");
    let message = error.to_string();
    assert!(message.contains("interleaved"), "{message}");

    // A map in between hides the ordering from the binding.
    let tree = NativeTree::try_new(window_with(
        map(
            evaluated_input_with_ordering(Arc::clone(&inner_grid), SeriesOrdering::Interleaved),
            vec![MathOp::Abs],
        ),
        RangeFunction::LastOverTime,
        120_000,
        Some(Arc::clone(&inner_grid)),
        Arc::clone(&outer_grid),
    ))
    .expect("the binding accepts a window over a map");
    let error = match NativeExecutionState::try_new(&tree, pool(), None) {
        Ok(_) => panic!("the runtime accepted an interleaved input under a window"),
        Err(error) => error,
    };
    assert!(
        matches!(error, DataFusionError::NotImplemented(_)),
        "{error}"
    );
    let message = error.to_string();
    assert!(message.contains("Interleaved"), "{message}");
}

/// A map over an interleaved input has no evaluator to notice a series left open, so the runtime
/// refuses the ordering when the state is built.
#[test]
fn an_interleaved_input_is_refused_without_a_window() {
    let map_grid = grid(0, 60_000, 2);
    let tree = NativeTree::try_new(map(
        evaluated_input_with_ordering(Arc::clone(&map_grid), SeriesOrdering::Interleaved),
        vec![MathOp::Abs],
    ))
    .expect("the binding accepts a map over an interleaved input");
    let error = match NativeExecutionState::try_new(&tree, pool(), None) {
        Ok(_) => panic!("the runtime accepted an interleaved input with no window above it"),
        Err(error) => error,
    };
    assert!(
        matches!(error, DataFusionError::NotImplemented(_)),
        "{error}"
    );
    let message = error.to_string();
    assert!(message.contains("Interleaved"), "{message}");
}

/// `rate` over a single sample has no result, so two series that share a label set once the name is
/// dropped answer nothing and do not collide.
#[test]
fn two_series_with_no_result_do_not_collide() {
    let out = grid(0, 60_000, 1);
    let tree = NativeTree::try_new(window_with(
        input(),
        RangeFunction::Rate,
        300_000,
        None,
        Arc::clone(&out),
    ))
    .unwrap();
    let schema = raw_schema();
    let mut execution = executor(&tree, pool());

    // One sample each: rate over a 5m window with a single sample has no result.
    for name in ["a", "b"] {
        execution
            .push_raw(
                InputId::new(0),
                raw_chunk_of(
                    &schema,
                    name.as_bytes(),
                    SeriesLabels::try_new(Some(name.into()), vec![]).unwrap(),
                    &[0],
                    &[1.0],
                    true,
                ),
            )
            .unwrap();
    }
    let mut handed = Vec::new();
    loop {
        match execution.next_chunk() {
            Ok(Some(chunk)) => handed.push(decided(&[chunk])),
            Ok(None) => break,
            Err(error) => panic!("two empty series were refused: {error}"),
        }
    }
    assert!(
        handed.iter().flatten().all(|(_, value)| value.is_none()),
        "a series with no result handed a value on: {handed:?}"
    );
}

/// A chunk of `metric` whose rows are the `spans` of `schema`'s grid, with `values` row by row. The
/// spans need not be adjacent, so `start + row` is not a position.
fn sparse_chunk(
    schema: &SeriesSchema,
    metric: SeriesLabels,
    spans: &[(usize, usize)],
    values: Vec<f64>,
    is_last: bool,
) -> EvaluatedChunk {
    let samples = Samples::from_float(Float64Array::from(values));
    let time = TimeAxis::from_grid_spans(
        Arc::clone(schema.eval_grid.as_ref().unwrap()),
        spans
            .iter()
            .map(|&(start, len)| GridSpan::new(start, len))
            .collect(),
    )
    .unwrap();
    let series = Series {
        metric,
        time,
        fields: SeriesFields::try_from_vec(vec![samples]).unwrap(),
    };
    EvaluatedChunk::try_new(series, is_last).unwrap()
}

#[test]
fn a_sparse_chunk_is_read_at_the_positions_it_holds_through_window_map_window() {
    // An inner series that decided positions 0, 1 and 5, 6 of an eight-point grid and left the
    // positions between them empty: two runs, not six rows with holes.
    let inner_grid = grid(0, 60_000, 8);
    let middle_grid = grid(0, 60_000, 8);
    let outer_grid = grid(0, 120_000, 4);
    let tree = NativeTree::try_new(window_with(
        map(
            window_with(
                evaluated_input(Arc::clone(&inner_grid)),
                RangeFunction::LastOverTime,
                // One step exactly, so the window is the identity: each point reads the sample at
                // its own position and nothing else.
                60_000,
                Some(Arc::clone(&inner_grid)),
                Arc::clone(&middle_grid),
            ),
            vec![MathOp::Abs],
        ),
        RangeFunction::LastOverTime,
        240_000,
        Some(Arc::clone(&middle_grid)),
        Arc::clone(&outer_grid),
    ))
    .unwrap();
    let schema = evaluated_schema(Arc::clone(&inner_grid));
    let chunk = sparse_chunk(
        &schema,
        metric(),
        &[(0, 2), (5, 2)],
        vec![1.0, 2.0, 3.0, 4.0],
        true,
    );

    let mut execution = executor(&tree, pool());
    execution.push_evaluated(InputId::new(0), chunk).unwrap();
    let out = run(&mut execution);

    // The outer window's points: every one of them has a sample in its range, so every one holds
    // the last value its window saw. 4.0 sits at 360 s, inside the window that ends there, which
    // is why the sparse tail is not lost between the runs.
    assert_eq!(
        decided(&out),
        vec![
            (0, Some(1.0)),
            (1, Some(2.0)),
            (2, Some(2.0)),
            (3, Some(4.0)),
        ]
    );
    assert_eq!(out.iter().filter(|chunk| chunk.is_last).count(), 1);
}

/// An emptying operation hands on nothing while the series is open and one empty chunk when it
/// closes: a downstream evaluator refuses an empty non-closing delivery, and without the closing
/// one the series would never close.
#[test]
fn an_emptying_operation_hands_on_nothing_until_it_closes_the_series() {
    let inner_grid = grid(0, 60_000, 4);
    let outer_grid = grid(0, 120_000, 2);
    // `clamp` with `max < min` empties every field of every chunk it sees.
    let emptying = vec![MathOp::Clamp { min: 1.0, max: 0.0 }];
    let tree = NativeTree::try_new(window_with(
        map(evaluated_input(Arc::clone(&inner_grid)), emptying.clone()),
        RangeFunction::LastOverTime,
        120_000,
        Some(Arc::clone(&inner_grid)),
        Arc::clone(&outer_grid),
    ))
    .unwrap();
    let schema = evaluated_schema(Arc::clone(&inner_grid));

    let mut execution = executor(&tree, pool());
    // An open chunk that maps to nothing yields nothing at all: it is not handed to the window,
    // which would refuse an empty delivery inside a series.
    execution
        .push_evaluated(
            InputId::new(0),
            evaluated_chunk(&schema, 0, vec![5.0, 6.0], false),
        )
        .unwrap();
    assert!(
        execution.next_chunk().unwrap().is_none(),
        "an emptying map handed on a chunk for a series still open"
    );

    // The closing chunk still closes: one empty chunk reaches the window and closes the series.
    execution
        .push_evaluated(
            InputId::new(0),
            evaluated_chunk(&schema, 2, vec![7.0, 8.0], true),
        )
        .unwrap();
    let mut out = Vec::new();
    while let Some(chunk) = execution.next_chunk().unwrap() {
        out.push(chunk);
    }
    out.extend(execution.finish().expect("the window closed its series"));

    assert_eq!(
        out.len(),
        1,
        "an emptying series handed on more than the one chunk that closes it"
    );
    assert!(
        out.iter().all(|chunk| chunk.series.time.is_empty()),
        "the outer window produced a value for a series that held none"
    );
    assert_eq!(
        out.iter().filter(|chunk| chunk.is_last).count(),
        1,
        "the series closed a number of times other than once"
    );
    assert!(out.last().unwrap().is_last);
}

/// Without a window, the input node is the only one that sees a series left open, so it reports the
/// truncation, for an input alone and under a map.
#[test]
fn an_input_that_ends_mid_series_is_reported_without_a_window() {
    let map_grid = grid(0, 60_000, 2);
    let schema = evaluated_schema(Arc::clone(&map_grid));
    let shapes = [
        // The input alone, and the same input under a map: neither has a window above it.
        ("an input", evaluated_input(Arc::clone(&map_grid))),
        (
            "a map over an input",
            map(evaluated_input(Arc::clone(&map_grid)), vec![MathOp::Abs]),
        ),
    ];
    for (what, root) in shapes {
        let tree = NativeTree::try_new(root).unwrap();
        let mut execution = executor(&tree, pool());
        // A chunk that does not close its series: the chunk carrying `is_last` never arrives.
        execution
            .push_evaluated(
                InputId::new(0),
                evaluated_chunk(&schema, 0, vec![-1.0, -2.0], false),
            )
            .unwrap();
        let handed = execution
            .next_chunk()
            .unwrap()
            .expect("a chunk of a series still open is handed on as it arrives");
        assert!(
            !handed.is_last,
            "{what} handed on a chunk that closed a series it never closed"
        );
        let error = execution
            .finish()
            .expect_err("an input that ended mid-series was accepted");
        assert!(
            error
                .to_string()
                .contains("ended before the last chunk of a series"),
            "{what} reported {error} instead of a truncated input"
        );
    }
}

/// A histogram field is estimated by the table its indices point into, so a window over histograms
/// reserves the payload it keeps.
#[test]
fn a_window_over_histograms_reserves_what_it_retains() {
    let out = grid(0, 10_000, 2);
    let tree = NativeTree::try_new(window_with(
        input(),
        RangeFunction::LastOverTime,
        20_000,
        None,
        Arc::clone(&out),
    ))
    .unwrap();
    let schema = raw_schema();
    let pool = pool();
    let mut execution = executor(&tree, Arc::clone(&pool));

    for (timestamp, is_last) in [(0, false), (10_000, true)] {
        execution
            .push_raw(
                InputId::new(0),
                raw_histogram_chunk(&schema, &[timestamp], 2, is_last),
            )
            .unwrap();
        while execution.next_chunk().unwrap().is_some() {}
        assert_eq!(
            execution.state().reserved_bytes(),
            pool.reserved(),
            "the state and the pool disagree on what the window holds"
        );
        assert!(
            pool.reserved() > 0,
            "a window over a histogram series reserves for nothing"
        );
    }

    // The table the indices point into is what the field costs, so the same one-sample chunk is
    // worth more as a histogram than as a float.
    let histogram = raw_histogram_chunk(&schema, &[0], 2, true);
    let float = raw_chunk(&schema, &[0], &[1.0], true);
    assert!(
        raw_bytes(&histogram) > raw_bytes(&float),
        "a histogram chunk is estimated at {} bytes, no more than the {} bytes of a float chunk of \
         the same shape",
        raw_bytes(&histogram),
        raw_bytes(&float),
    );
}

/// A source charges each queued chunk's estimate and gives exactly that back as the chunk leaves.
/// Two chunks sharing a histogram table are each charged for it.
#[test]
fn a_source_charges_its_queue_and_gives_it_back() {
    let pool = pool();
    let mut source = source_runtime(&pool);
    let schema = raw_schema();
    let mut builder = HistogramBatchBuilder::new();
    let index = push_histogram(&mut builder, 2);
    let table = builder.finish().unwrap();
    let first = raw_shared_histogram_chunk(&schema, &table, index, 0, false);
    let second = raw_shared_histogram_chunk(&schema, &table, index, 10_000, true);
    let (first_bytes, second_bytes) = (raw_bytes(&first), raw_bytes(&second));

    source.enqueue(NativeChunk::Raw(first)).unwrap();
    assert_eq!(source.state.buffer.reservation.size(), first_bytes);
    assert_eq!(pool.reserved(), first_bytes);

    source.enqueue(NativeChunk::Raw(second)).unwrap();
    assert_eq!(
        source.state.buffer.reservation.size(),
        first_bytes + second_bytes,
        "the queue is not the sum of the estimates it holds"
    );
    assert_eq!(pool.reserved(), first_bytes + second_bytes);

    let popped = source
        .pop_source()
        .unwrap()
        .expect("the queue held two chunks");
    assert!(!popped.is_last());
    // One table, two queued chunks, two shares of its estimate: what leaves is what the chunk that
    // left was charged, and the other chunk's share stays.
    assert_eq!(
        source.state.buffer.reservation.size(),
        second_bytes,
        "the chunk that left did not give its estimate back"
    );
    assert_eq!(pool.reserved(), second_bytes);

    source
        .pop_source()
        .unwrap()
        .expect("the queue held two chunks");
    assert_eq!(source.state.buffer.reservation.size(), 0);
    assert_eq!(
        pool.reserved(),
        0,
        "the queue emptied, but the pool holds its bytes"
    );
    assert!(source.pop_source().unwrap().is_none());
}

/// Dropping a node with chunks still queued releases its queue's reservation once.
#[test]
fn dropping_a_node_drops_its_queue() {
    let pool = pool();
    let mut source = source_runtime(&pool);
    let schema = raw_schema();
    let mut builder = HistogramBatchBuilder::new();
    let index = push_histogram(&mut builder, 2);
    let table = builder.finish().unwrap();
    for timestamp in [0, 10_000] {
        source
            .enqueue(NativeChunk::Raw(raw_shared_histogram_chunk(
                &schema, &table, index, timestamp, false,
            )))
            .unwrap();
    }
    assert!(pool.reserved() > 0);

    let metrics = ExecutionPlanMetricsSet::new();
    source.state.buffer.metrics.register("source", &metrics, 0);
    drop(source);
    assert_eq!(pool.reserved(), 0, "the reservation was not returned");
    assert_eq!(gauge(&metrics, "native.source.current_reserved_bytes"), 0);
    assert!(gauge(&metrics, "native.p0.source.peak_reserved_bytes") > 0);
}

/// The selection is addressed on the node's output grid, a later point may repeat an earlier
/// point's row, and one chunk or three answer the same.
#[test]
fn a_bare_selector_selects_instants_onto_its_own_grid() {
    let out_grid = grid(0, 60_000, 4);
    let tree = NativeTree::try_new(instant(input(), 120_000, 0, Arc::clone(&out_grid))).unwrap();
    let schema = raw_schema();
    let whole = raw_chunk(
        &schema,
        &[0, 30_000, 90_000, 120_000, 200_000],
        &[1.0, 2.0, 3.0, 4.0, 5.0],
        true,
    );
    // The same series as three chunks, so nothing about it is decided by a chunk boundary.
    let split = [
        raw_chunk(&schema, &[0, 30_000], &[1.0, 2.0], false),
        raw_chunk(&schema, &[90_000], &[3.0], false),
        raw_chunk(&schema, &[120_000, 200_000], &[4.0, 5.0], true),
    ];

    let mut once = executor(&tree, pool());
    once.push_raw(InputId::new(0), whole).unwrap();
    let out = run(&mut once);

    let mut piecewise = executor(&tree, pool());
    let mut in_pieces = Vec::new();
    for chunk in split {
        let closing = chunk.is_last;
        piecewise.push_raw(InputId::new(0), chunk).unwrap();
        // Until the series ends nothing is decided for it, so only the closing chunk reports.
        let pulled = piecewise.next_chunk().unwrap();
        assert_eq!(
            pulled.is_some(),
            closing,
            "a series reported a chunk before its last one arrived"
        );
        in_pieces.extend(pulled);
    }
    in_pieces.extend(piecewise.finish().unwrap());

    assert_eq!(out.len(), 1, "one series is one chunk, however it arrived");
    let chunk = &out[0];
    assert!(chunk.is_last, "the only chunk of a series closes it");
    assert!(
        Arc::ptr_eq(chunk.series.time.grid().expect("a grid chunk"), &out_grid),
        "the chunk is addressed on a grid that is not the selection's output grid"
    );
    // 0 -> 0, 60s -> 30s, 120s -> 120s, 180s -> 120s: the row at 90s is never the last one before a
    // grid point, and the point past the last sample repeats the row before it.
    assert_eq!(
        decided(&out),
        vec![
            (0, Some(1.0)),
            (1, Some(2.0)),
            (2, Some(4.0)),
            (3, Some(4.0)),
        ]
    );
    // A selection keeps the labels it read, the metric name included: unlike a range function it
    // does not rewrite what the selector named.
    assert_eq!(chunk.series.metric, metric());
    assert_eq!(
        decided(&in_pieces),
        decided(&out),
        "the same series split into chunks answered differently"
    );
}

/// A series that selects nothing still closes, exactly once, on a chunk that holds no row.
#[test]
fn a_series_with_no_selectable_sample_closes_once() {
    // Every sample carries the stale marker, which suppresses the selection at every point.
    let stale = f64::from_bits(common_query::prometheus::PROMETHEUS_STALE_NAN_BITS);
    let out_grid = grid(0, 60_000, 3);
    let tree = NativeTree::try_new(instant(input(), 300_000, 0, Arc::clone(&out_grid))).unwrap();
    let mut execution = executor(&tree, pool());
    let metrics = metrics_of(&execution);
    let schema = raw_schema();
    execution
        .push_raw(
            InputId::new(0),
            raw_chunk(&schema, &[0, 60_000], &[stale, stale], true),
        )
        .unwrap();
    let out = run(&mut execution);

    assert_eq!(out.len(), 1, "the series has to close exactly once");
    let chunk = &out[0];
    assert!(chunk.is_last);
    assert!(
        chunk.series.time.is_empty(),
        "the closing chunk of a series that selected nothing holds a row"
    );
    assert_eq!(
        series_start(chunk),
        0,
        "the empty chunk is not addressed on the grid"
    );
    assert!(
        Arc::ptr_eq(chunk.series.time.grid().expect("a grid chunk"), &out_grid),
        "the empty chunk is addressed on a grid that is not the selection's output grid"
    );
    assert_eq!(
        chunk.series.metric,
        metric(),
        "the series lost its identity"
    );
    assert_eq!(
        count(&metrics, "root", NodeMetric::COMPLETED_SERIES),
        1,
        "the series did not close exactly once"
    );
}

/// A row one field fills and another misses stays one row, with a null where the field misses it.
#[test]
fn a_selected_row_keeps_the_fields_that_miss_it_null() {
    let out_grid = grid(0, 60_000, 2);
    let tree =
        NativeTree::try_new(instant(raw_input_of(2), 60_000, 0, Arc::clone(&out_grid))).unwrap();
    let schema = raw_schema_of(field_count(2));
    // Each field holds a value at one of the two rows and none at the other.
    let chunk = raw_chunk_columns(
        &schema,
        &[0, 60_000],
        vec![vec![Some(1.0), None], vec![None, Some(4.0)]],
        true,
    );
    let mut execution = executor(&tree, pool());
    execution.push_raw(InputId::new(0), chunk).unwrap();
    let out = run(&mut execution);

    assert_eq!(out.len(), 1);
    let chunk = &out[0];
    assert_eq!(
        chunk.series.time.len(),
        2,
        "a row no field of which holds a value was written down"
    );
    assert_eq!(field_values(chunk, 0), vec![Some(1.0), None]);
    assert_eq!(field_values(chunk, 1), vec![None, Some(4.0)]);
    assert_eq!(
        chunk
            .series
            .time
            .positions()
            .map(|(position, _)| position)
            .collect::<Vec<_>>(),
        vec![0, 1]
    );
}

/// The samples sit at the grid's first and last points with a lookback too short to bridge them:
/// two rows, and the hole between them does not close the series.
#[test]
fn a_position_no_field_fills_is_not_a_row() {
    let out_grid = grid(0, 60_000, 5);
    let tree = NativeTree::try_new(instant(input(), 1_000, 0, Arc::clone(&out_grid))).unwrap();
    let schema = raw_schema();
    let mut execution = executor(&tree, pool());
    execution
        .push_raw(InputId::new(0), raw_chunk(&schema, &[0], &[1.0], false))
        .unwrap();
    // The hole between the two samples decides nothing, and it does not end the series.
    assert!(
        execution.next_chunk().unwrap().is_none(),
        "a hole in the grid closed the series"
    );
    assert!(
        execution.state().reserved_bytes() > 0,
        "the open series is not reserved for"
    );
    execution
        .push_raw(
            InputId::new(0),
            raw_chunk(&schema, &[240_000], &[5.0], true),
        )
        .unwrap();
    let out = run(&mut execution);

    assert_eq!(out.len(), 1);
    let chunk = &out[0];
    assert!(chunk.is_last);
    assert_eq!(
        chunk
            .series
            .time
            .positions()
            .map(|(position, _)| position)
            .collect::<Vec<_>>(),
        vec![0, 4],
        "the positions nobody fills were written down as rows"
    );
    assert_eq!(decided(&out), vec![(0, Some(1.0)), (4, Some(5.0))]);
    assert!(
        chunk.range().is_none(),
        "a chunk of two runs of positions was addressed as one range"
    );
}

/// A selected histogram keeps its start timestamp, which a reader uses to detect counter resets.
/// One sample selected by three grid points checks that every repeated row keeps it.
#[test]
fn a_selected_histogram_keeps_its_start_timestamp() {
    let out_grid = grid(2000, 1, 3);
    let tree = NativeTree::try_new(instant(input(), 60_000, 0, Arc::clone(&out_grid))).unwrap();
    let schema = raw_schema();
    let mut execution = executor(&tree, pool());
    execution
        .push_raw(
            InputId::new(0),
            raw_histogram_chunk_with_start(&schema, &[2000], Some(1500), true),
        )
        .unwrap();
    let out = run(&mut execution);

    assert_eq!(out.len(), 1);
    assert_eq!(
        histogram_starts(&out[0]),
        vec![Some(1500), Some(1500), Some(1500)],
        "the selected sample lost the start timestamp it was read with"
    );
}

/// A selection keeps empty-valued labels, so two series differing only in one are answered apart
/// and nothing is collected.
#[test]
fn two_series_differing_only_in_an_empty_label_are_both_answered() {
    let out_grid = grid(0, 60_000, 1);
    let tree = NativeTree::try_new(instant(input(), 300_000, 0, Arc::clone(&out_grid))).unwrap();
    let schema = raw_schema();
    let mut execution = executor(&tree, pool());
    // `zone=""` against an absent `zone`: one label set to everything that drops empty values.
    execution
        .push_raw(
            InputId::new(0),
            raw_chunk_of(&schema, b"a", host_metric(Some("")), &[0], &[1.0], true),
        )
        .unwrap();
    execution
        .push_raw(
            InputId::new(0),
            raw_chunk_of(&schema, b"b", host_metric(None), &[0], &[2.0], true),
        )
        .unwrap();
    let out = run(&mut execution);

    assert_eq!(out.len(), 2, "one of the two series was not answered");
    assert_eq!(out[0].series.metric, host_metric(Some("")));
    assert_eq!(out[1].series.metric, host_metric(None));
    assert_eq!(decided(&out[..1]), vec![(0, Some(1.0))]);
    assert_eq!(decided(&out[1..]), vec![(0, Some(2.0))]);
}

/// A selection reserves the series it buffers, chunk by chunk, with the queued-chunk estimate, and
/// releases it once the series is answered. The gather workspace is not part of this figure.
#[test]
fn an_instant_selection_reserves_the_series_it_buffers() {
    let out_grid = grid(0, 60_000, 4);
    let tree = NativeTree::try_new(instant(input(), 300_000, 0, Arc::clone(&out_grid))).unwrap();
    let schema = raw_schema();
    let mut execution = executor(&tree, pool());
    let mut previous = 0;
    for timestamps in [vec![0, 60_000], vec![120_000], vec![180_000]] {
        let values = vec![1.0; timestamps.len()];
        let chunk = raw_chunk(&schema, &timestamps, &values, false);
        let bytes = raw_bytes(&chunk);
        execution.push_raw(InputId::new(0), chunk).unwrap();
        assert!(
            execution.next_chunk().unwrap().is_none(),
            "a series was reported before its last chunk arrived"
        );
        let held = execution.state().reserved_bytes();
        assert_eq!(
            held,
            previous + bytes,
            "the buffered series is not what is reserved for: {held} bytes held after {previous} \
             and a chunk of {bytes}"
        );
        previous = held;
    }
    execution
        .push_raw(
            InputId::new(0),
            raw_chunk(&schema, &[240_000], &[2.0], true),
        )
        .unwrap();
    let out = run(&mut execution);
    assert_eq!(out.len(), 1);
    assert_eq!(
        execution.state().reserved_bytes(),
        0,
        "the series that was answered is still reserved for"
    );
}

/// The gather workspace scales with the points a series can be selected at, not with its samples:
/// one sample with a lookback covering a million points needs megabytes, and an 8 KiB pool refuses
/// the gather. No point limit applies, so the refusal is the reservation's.
#[test]
fn an_instant_selection_reserves_the_workspace_it_gathers() {
    let out_grid = grid(0, 1, 1_000_000);
    let tree = NativeTree::try_new(instant(input(), 1_000_000, 0, out_grid)).unwrap();
    let pool = bounded_pool(8 * 1024);
    let mut execution = executor(&tree, Arc::clone(&pool));
    let schema = raw_schema();
    execution
        .push_raw(InputId::new(0), raw_chunk(&schema, &[0], &[1.0], true))
        .unwrap();

    let error = execution.next_chunk().unwrap_err();
    assert!(
        is_resources_exhausted(&error),
        "the gather's workspace was taken without asking the pool: {error}"
    );
    assert!(
        !error.to_string().contains("exceed limit"),
        "a point limit answered in the pool's place: {error}"
    );
    assert_eq!(
        pool.reserved(),
        0,
        "the stopped execution still holds bytes"
    );
    assert_eq!(
        execution.state().reserved_bytes(),
        0,
        "the workspace of the refused gather is still reserved for"
    );
    assert!(
        !root_holds(&execution, holds_instant),
        "the stopped execution still holds the buffered series"
    );
    // A refused gather stops the execution rather than leaving it to be resumed.
    let again = execution.next_chunk().unwrap_err();
    assert!(
        again.to_string().contains("stopped after an earlier error"),
        "{again}"
    );
}

/// The estimator charges exactly the kernel's candidate span, which can contain points that the
/// kernel does not select. Check independently listed candidate and selected timestamps as well as
/// coverage: a shared mistake in the estimator and kernel must not make this test pass.
#[test]
fn instant_candidate_span_covers_native_selection_at_boundaries() {
    struct Case {
        name: &'static str,
        times: &'static [i64],
        grid: (i64, i64, u64),
        lookback: i64,
        offset: i64,
        stale_first: bool,
        candidates: &'static [i64],
        selected: &'static [i64],
    }
    let cases = [
        Case {
            name: "aligned samples",
            times: &[100, 110, 120, 130, 140, 150],
            grid: (100, 10, 6),
            lookback: 0,
            offset: 0,
            stale_first: false,
            candidates: &[100, 110, 120, 130, 140, 150],
            selected: &[100, 110, 120, 130, 140, 150],
        },
        Case {
            name: "positive offset and exclusive lookback edge",
            times: &[90, 100, 110],
            grid: (100, 10, 6),
            lookback: 10,
            offset: 10,
            stale_first: false,
            candidates: &[100, 110, 120, 130],
            selected: &[100, 110, 120],
        },
        Case {
            name: "negative offset and outward grid alignment",
            times: &[125, 135],
            grid: (100, 10, 6),
            lookback: 10,
            offset: -10,
            stale_first: false,
            candidates: &[110, 120, 130, 140],
            selected: &[120, 130],
        },
        Case {
            name: "clipped at both query bounds",
            times: &[80, 110, 180],
            grid: (100, 10, 6),
            lookback: 101,
            offset: 0,
            stale_first: false,
            candidates: &[100, 110, 120, 130, 140, 150],
            selected: &[100, 110, 120, 130, 140, 150],
        },
        Case {
            name: "empty input",
            times: &[],
            grid: (100, 10, 6),
            lookback: 10,
            offset: 0,
            stale_first: false,
            candidates: &[],
            selected: &[],
        },
        Case {
            name: "sample too old",
            times: &[0],
            grid: (100, 10, 6),
            lookback: 10,
            offset: 0,
            stale_first: false,
            candidates: &[],
            selected: &[],
        },
        Case {
            name: "sample after range",
            times: &[200],
            grid: (100, 10, 6),
            lookback: 10,
            offset: 0,
            stale_first: false,
            candidates: &[],
            selected: &[],
        },
        Case {
            name: "exclusive edge at range start",
            times: &[90],
            grid: (100, 10, 6),
            lookback: 10,
            offset: 0,
            stale_first: false,
            candidates: &[],
            selected: &[],
        },
        Case {
            name: "inside lookback at range start",
            times: &[91],
            grid: (100, 10, 6),
            lookback: 10,
            offset: 0,
            stale_first: false,
            candidates: &[100],
            selected: &[100],
        },
        Case {
            name: "outward alignment with no selected points",
            times: &[104],
            grid: (100, 10, 6),
            lookback: 3,
            offset: 0,
            stale_first: false,
            candidates: &[100, 110],
            selected: &[],
        },
        Case {
            name: "zero lookback and gaps",
            times: &[100, 115, 140],
            grid: (100, 10, 6),
            lookback: 0,
            offset: 0,
            stale_first: false,
            candidates: &[100, 110, 120, 130, 140],
            selected: &[100, 140],
        },
        Case {
            name: "staleness suppresses candidates",
            times: &[100, 120],
            grid: (100, 10, 5),
            lookback: 30,
            offset: 0,
            stale_first: true,
            candidates: &[100, 110, 120, 130, 140],
            selected: &[120, 130, 140],
        },
        Case {
            name: "wide offset reaches grid",
            times: &[i64::MAX],
            grid: (-11, 10, 3),
            lookback: 0,
            offset: i64::MIN,
            stale_first: false,
            candidates: &[-1],
            selected: &[-1],
        },
        Case {
            name: "shifted times below i64 range",
            times: &[i64::MIN],
            grid: (i64::MIN, 1, 3),
            lookback: i64::MAX,
            offset: i64::MIN,
            stale_first: false,
            candidates: &[],
            selected: &[],
        },
    ];

    let schema = raw_schema();
    for case in cases {
        let out_grid = grid(case.grid.0, case.grid.1, case.grid.2);
        let selection = BoundInstant {
            lookback_ms: case.lookback,
            offset_ms: case.offset,
            at_ms: None,
            value: InstantValue::Sample,
            output_grid: Arc::clone(&out_grid),
        };
        let mut runtime = InstantRuntime::try_new(
            &schema,
            &schema,
            &selection,
            crate::raw_time::RawTimeUnit::Millisecond,
        )
        .unwrap();
        let values: Vec<_> = case
            .times
            .iter()
            .enumerate()
            .map(|(index, _)| {
                if index == 0 && case.stale_first {
                    f64::from_bits(common_query::prometheus::PROMETHEUS_STALE_NAN_BITS)
                } else {
                    1.0
                }
            })
            .collect();
        let chunk = |times: &[i64], values: &[f64], is_last| {
            if !times.is_empty() {
                return raw_chunk(&schema, times, values, is_last);
            }
            // Empty chunks cannot be constructed through try_new, but may occur on this internal
            // boundary; exercise admission's endpoint search and the kernel's empty-axis path.
            RawSeriesChunk {
                primary_key: Buffer::from_slice_ref(b"series-a"),
                metric: Some(metric()),
                time: RawTimestamps::try_new(ScalarBuffer::from(Vec::<i64>::new())).unwrap(),
                fields: SeriesFields::one(Samples::from_float(Float64Array::new_null(0))),
                is_last,
            }
        };
        let split = case.times.len() / 2;
        runtime.chunks.push(chunk(&[], &[], false));
        runtime
            .chunks
            .push(chunk(&case.times[..split], &values[..split], false));
        runtime.chunks.push(chunk(&[], &[], false));
        let closing = chunk(&case.times[split..], &values[split..], true);
        let estimate = runtime.selected_points(&closing);

        let mut all_chunks = runtime.chunks.clone();
        all_chunks.push(closing);
        let time = buffered_time(&all_chunks).unwrap();
        let fields = buffered_fields(&all_chunks, schema.fields.len()).unwrap();
        let spec = out_grid.spec();
        let range = spec.start_ms..=grid_end_ms(spec);
        let endpoints = time
            .as_buffer()
            .first()
            .copied()
            .zip(time.as_buffer().last().copied());
        let span = instant_candidate_span(
            endpoints,
            range.clone(),
            spec.step_ms,
            case.lookback,
            case.offset,
        );
        let candidates: Vec<_> = (span.start..=span.end)
            .step_by(spec.step_ms as usize)
            .map(|timestamp| i64::try_from(timestamp).unwrap())
            .collect();
        assert_eq!(candidates, case.candidates, "{}", case.name);
        assert_eq!(span.count, case.candidates.len() as i128, "{}", case.name);
        // Without a lookback a point selects only a sample at it, so no more points than samples.
        let reachable = if case.lookback == 0 {
            case.candidates.len().min(case.times.len())
        } else {
            case.candidates.len()
        };
        assert_eq!(estimate, reachable, "{}", case.name);

        let (rows, selected) = select_instants(
            &time,
            &fields,
            range,
            spec.step_ms,
            case.lookback,
            case.offset,
        )
        .unwrap();
        assert_eq!(rows.len(), selected.len(), "{}", case.name);
        assert_eq!(selected, case.selected, "{}", case.name);
        assert!(
            selected.iter().all(|point| candidates.contains(point)),
            "{}",
            case.name
        );
        assert!(selected.len() <= estimate, "{}", case.name);
    }
}

/// A zero lookback selects only a sample at the instant itself. A microsecond sample just before
/// the instant shares its window millisecond, and must not stand in for it, anchored or not.
#[test]
fn zero_lookback_does_not_select_a_sub_millisecond_sample_before_the_instant() {
    let schema = raw_schema();
    for (tick, selected) in [(999_001, false), (1_000_000, true)] {
        for (value, offset_ms) in [
            (InstantValue::Sample, 0),
            (InstantValue::Sample, 1),
            (InstantValue::Timestamp, 0),
        ] {
            for anchored in [false, true] {
                let instant = 1_000 + offset_ms;
                let selection = BoundInstant {
                    lookback_ms: 0,
                    offset_ms,
                    at_ms: anchored.then_some(instant),
                    value,
                    output_grid: grid(instant, 1_000, 1),
                };
                let mut runtime = InstantRuntime::try_new(
                    &schema,
                    &schema,
                    &selection,
                    crate::raw_time::RawTimeUnit::Microsecond,
                )
                .unwrap();
                let out = runtime
                    .push(raw_chunk(&schema, &[tick], &[1.0], true))
                    .unwrap()
                    .expect("the closing chunk gathers the series");
                assert_eq!(
                    sample_values(&out).iter().flatten().count(),
                    usize::from(selected),
                    "tick {tick}us, {value:?}, offset {offset_ms}, anchored {anchored}"
                );
            }
        }
    }
}

/// A selection reserves the points it can decide, not the points the grid plans.
///
/// One sample on a 10,081-point grid with a five-minute lookback is decided at five points, so a
/// 64 KiB pool admits it; the same pool refuses a series whose lookback covers the whole grid.
#[test]
fn a_selection_reserves_the_points_it_decides() {
    let out_grid = grid(0, 60_000, 10_081);
    let schema = raw_schema();
    let budget = 64 << 10;
    // The two grid-scaled terms of `gather_bytes` at the planned grid: 10,081 points x 16 bytes for
    // the selection's arrays, and 10,081 points x (8 + 8 + 1) x 2 for the doubled builder columns.
    let full_grid = 10_081 * (8 + 8) + 10_081 * (8 + 8 + 1) * 2;
    assert!(
        full_grid > budget,
        "the pool is not below what the full grid would be reserved: {full_grid} bytes"
    );

    // One sample at the start, read within five minutes: the kernel reports 0s..240s, and the
    // candidate bound it sizes its arrays with is 0s..300s.
    let tree = NativeTree::try_new(instant(input(), 300_000, 0, Arc::clone(&out_grid))).unwrap();
    let chunk = raw_chunk(&schema, &[0], &[1.0], true);
    let (_, timestamps) = select_instants(
        &chunk.time,
        &chunk.fields,
        out_grid.spec().start_ms..=grid_end_ms(out_grid.spec()),
        out_grid.spec().step_ms,
        300_000,
        0,
    )
    .unwrap();
    assert_eq!(
        timestamps.len(),
        5,
        "the clipping kernel decides another count"
    );
    let mut execution = executor(&tree, bounded_pool(budget));
    execution.push_raw(InputId::new(0), chunk).unwrap();
    let out = run(&mut execution);
    assert_eq!(out.len(), 1);
    let expected: Vec<(usize, Option<f64>)> = timestamps
        .iter()
        .map(|timestamp| {
            (
                usize::try_from((timestamp - out_grid.spec().start_ms) / out_grid.spec().step_ms)
                    .unwrap(),
                Some(1.0),
            )
        })
        .collect();
    assert_eq!(
        decided(&out),
        expected,
        "the gather handed out another set of points than the clipping decides"
    );

    // The same series spans the grid with a lookback that covers it, so every point can be decided
    // and the workspace no longer fits the same pool.
    let tree =
        NativeTree::try_new(instant(input(), 604_800_001, 0, Arc::clone(&out_grid))).unwrap();
    let pool = bounded_pool(budget);
    let mut execution = executor(&tree, Arc::clone(&pool));
    execution
        .push_raw(
            InputId::new(0),
            raw_chunk(&schema, &[0, 604_800_000], &[1.0, 2.0], true),
        )
        .unwrap();
    let error = execution.next_chunk().unwrap_err();
    assert!(
        is_resources_exhausted(&error),
        "a series covering the grid was gathered without asking the pool: {error}"
    );
    assert_eq!(pool.reserved(), 0);
    assert_eq!(execution.state().reserved_bytes(), 0);
}

/// An input that ends inside a series is an error reported by the input node, not an empty answer.
#[test]
fn an_input_that_ends_inside_a_series_is_reported() {
    let tree = NativeTree::try_new(instant(input(), 300_000, 0, grid(0, 60_000, 2))).unwrap();
    let pool = pool();
    let mut execution = executor(&tree, Arc::clone(&pool));
    let schema = raw_schema();
    execution
        .push_raw(InputId::new(0), raw_chunk(&schema, &[0], &[1.0], false))
        .unwrap();
    assert!(execution.next_chunk().unwrap().is_none());

    let error = execution.finish().unwrap_err();
    assert!(
        error.to_string().contains("ended before the last chunk"),
        "{error}"
    );
    assert_eq!(pool.reserved(), 0);
    assert_eq!(execution.state().reserved_bytes(), 0);
    assert!(
        !root_holds(&execution, holds_instant),
        "the stopped execution still holds the buffered series"
    );
}

/// A selection reads its buffered chunks as one axis, so a chunk of another series is refused.
#[test]
fn a_chunk_of_another_series_is_refused() {
    let tree = NativeTree::try_new(instant(input(), 300_000, 0, grid(0, 60_000, 2))).unwrap();
    let schema = raw_schema();
    let mut execution = executor(&tree, pool());
    execution
        .push_raw(InputId::new(0), raw_chunk(&schema, &[0], &[1.0], false))
        .unwrap();
    assert!(execution.next_chunk().unwrap().is_none());
    // The second chunk carries another series' key.
    execution
        .push_raw(
            InputId::new(0),
            raw_chunk_of(&schema, b"series-b", metric(), &[60_000], &[2.0], true),
        )
        .unwrap();

    let error = execution.next_chunk().unwrap_err();
    assert!(
        error
            .to_string()
            .contains("a chunk of another series arrived"),
        "{error}"
    );
    assert_eq!(
        execution.state().reserved_bytes(),
        0,
        "the refused series is still reserved for"
    );
}

// ---------------------------------------------------------------------------
// Vector–vector binary operations, driven through `NativeExecutor`.
// ---------------------------------------------------------------------------

/// The matching most tests here start from: no label list, one-to-one, no `bool`.
fn binary_matching(op: BinaryOp) -> BinaryMatching {
    BinaryMatching {
        op,
        return_bool: false,
        labels: MatchingLabels::Ignoring(Vec::new()),
        cardinality: Cardinality::OneToOne,
        fill: FillValues::default(),
    }
}

/// A binary node over `left` and `right`, bound the way the compiler binds it: the left side's
/// fields paired by position, on the grid both operands are evaluated on.
fn binary_of(left: NativeNode, right: NativeNode, matching: BinaryMatching) -> NativeNode {
    let left_schema = left.output.samples().expect("binary reads samples").clone();
    let right_schema = right
        .output
        .samples()
        .expect("binary reads samples")
        .clone();
    let fields = field_count(left_schema.fields.len().min(right_schema.fields.len()));
    NativeNode {
        expr: NativeExpr::Binary {
            left: Box::new(left),
            right: Box::new(right),
            matching,
        },
        output: NativeType::Samples(Arc::new(SeriesSchema {
            fields,
            eval_grid: Some(
                left_schema
                    .eval_grid
                    .clone()
                    .expect("binary reads evaluated samples"),
            ),
        })),
    }
}

#[test]
fn binary_runtime_indices_are_assigned_in_preorder() {
    let grid = grid(0, 60_000, 2);
    let inner = binary_of(
        evaluated_input(Arc::clone(&grid)),
        evaluated_input(Arc::clone(&grid)),
        binary_matching(BinaryOp::Add),
    );
    let root = binary_of(
        inner,
        evaluated_input(Arc::clone(&grid)),
        binary_matching(BinaryOp::Mul),
    );
    let tree = NativeTree::try_new(root).unwrap();
    let execution = NativeExecutionState::try_new(&tree, pool(), None).unwrap();

    let RuntimeOp::Binary {
        left,
        binary: root_binary,
        ..
    } = &execution.live.as_ref().unwrap().root.op
    else {
        panic!("the root is not a binary runtime");
    };
    let RuntimeOp::Binary {
        binary: inner_binary,
        ..
    } = &left.op
    else {
        panic!("the left child is not a binary runtime");
    };

    assert_eq!(root_binary.node_index, 0);
    assert_eq!(inner_binary.node_index, 1);
}

#[test]
fn dynamic_nodes_propagate_binary_indices_and_duplicate_evidence() {
    let grid = grid(0, 60_000, 2);
    let binary = || {
        binary_of(
            evaluated_input(Arc::clone(&grid)),
            evaluated_input(Arc::clone(&grid)),
            binary_matching(BinaryOp::Add),
        )
    };
    let input = binary();
    let topk = NativeNode {
        output: input.output.clone(),
        expr: NativeExpr::ParameterizedTopK {
            input: Box::new(input),
            op: BoundVectorOp::TopK {
                k: 0.0,
                top: true,
                group: Grouping::By(Arc::from([])),
            },
            parameter: Box::new(scalar_of(binary())),
        },
    };
    let input = binary();
    let histogram = NativeNode {
        output: input.output.clone(),
        expr: NativeExpr::ParameterizedHistogram {
            input: Box::new(input),
            op: BoundVectorOp::Histogram(HistogramFunction::Fraction {
                lower: 0.0,
                upper: 0.0,
            }),
            parameters: vec![scalar_of(binary()), scalar_of(binary())],
        },
    };
    let tree =
        NativeTree::try_new(binary_of(topk, histogram, binary_matching(BinaryOp::Add))).unwrap();
    let pool = pool();
    let evidence = Arc::new(crate::vector_match::DuplicateEvidence::new(&pool, 2));
    let execution =
        NativeExecutionState::try_new(&tree, pool, Some(Arc::clone(&evidence))).unwrap();

    let RuntimeOp::Binary {
        left,
        right,
        binary: root,
        ..
    } = &execution.live.as_ref().unwrap().root.op
    else {
        panic!("expected root binary");
    };
    let RuntimeOp::ParameterizedTopK {
        input: topk_input,
        parameter: topk_parameter,
        ..
    } = &left.op
    else {
        panic!("expected topk");
    };
    let RuntimeOp::ParameterizedHistogram {
        input: histogram_input,
        parameters: histogram_parameters,
        ..
    } = &right.op
    else {
        panic!("expected histogram");
    };
    let binary_at = |node: &RuntimeNode| {
        let RuntimeOp::Binary { binary, .. } = &node.op else {
            panic!("expected vector binary");
        };
        assert!(Arc::ptr_eq(binary.evidence.as_ref().unwrap(), &evidence));
        binary.node_index
    };
    let scalar_binary_at = |node: &RuntimeNode| {
        let RuntimeOp::ScalarOf { input, .. } = &node.op else {
            panic!("expected scalar() parameter");
        };
        binary_at(input)
    };
    assert!(Arc::ptr_eq(root.evidence.as_ref().unwrap(), &evidence));
    assert_eq!(root.node_index, 0);
    assert_eq!(binary_at(topk_input), 1);
    assert_eq!(scalar_binary_at(topk_parameter.as_ref().unwrap()), 2);
    assert_eq!(binary_at(histogram_input), 3);
    assert_eq!(
        scalar_binary_at(histogram_parameters[0].as_ref().unwrap()),
        4
    );
    assert_eq!(
        scalar_binary_at(histogram_parameters[1].as_ref().unwrap()),
        5
    );
}

/// A source of evaluated chunks over `count` float fields.
fn evaluated_input_of(count: usize, grid: Arc<EvalGrid>) -> NativeNode {
    let output = NativeType::Samples(Arc::new(SeriesSchema {
        fields: field_count(count),
        eval_grid: Some(grid),
    }));
    NativeNode {
        expr: NativeExpr::Input(BoundInput {
            output: output.clone(),
            source_index: 0,
            ordering: SeriesOrdering::KeyThenTime,
            time_unit: Default::default(),
        }),
        output,
    }
}

/// One evaluated chunk of `metric` whose fields carry `columns`, one column per field.
fn evaluated_columns(
    schema: &SeriesSchema,
    metric: SeriesLabels,
    start: usize,
    columns: Vec<Vec<Option<f64>>>,
    is_last: bool,
) -> EvaluatedChunk {
    let rows = columns.first().map_or(0, Vec::len);
    evaluated_on(schema, metric, start, rows, columns, is_last)
}

/// One evaluated chunk of `metric` addressed on `rows` positions from `start`, carrying `columns`.
/// The two are independent so a chunk whose axis and fields disagree can be built.
fn evaluated_on(
    schema: &SeriesSchema,
    metric: SeriesLabels,
    start: usize,
    rows: usize,
    columns: Vec<Vec<Option<f64>>>,
    is_last: bool,
) -> EvaluatedChunk {
    let fields = SeriesFields::try_from_vec(
        columns
            .into_iter()
            .map(|values| Samples::from_float(Float64Array::from(values)))
            .collect(),
    )
    .unwrap();
    let range = GridRange::try_new(schema.eval_grid.clone().unwrap(), start, rows).unwrap();
    EvaluatedChunk::try_new(
        Series {
            metric,
            time: TimeAxis::Grid(range),
            fields,
        },
        is_last,
    )
    .unwrap()
}

/// One evaluated chunk of `metric` whose one field holds a `buckets`-wide histogram at each of
/// `len` positions from `start`.
fn evaluated_histograms(
    schema: &SeriesSchema,
    metric: SeriesLabels,
    start: usize,
    buckets: i32,
    len: usize,
    is_last: bool,
) -> EvaluatedChunk {
    let mut builder = HistogramBatchBuilder::new();
    let indices: UInt32Array = (0..len)
        .map(|_| Some(push_histogram(&mut builder, buckets)))
        .collect();
    let samples = Samples::try_from_histogram(indices, builder.finish().unwrap()).unwrap();
    let range = GridRange::try_new(schema.eval_grid.clone().unwrap(), start, len).unwrap();
    EvaluatedChunk::try_new(
        Series {
            metric,
            time: TimeAxis::Grid(range),
            fields: SeriesFields::one(samples),
        },
        is_last,
    )
    .unwrap()
}

/// The `count` of the histogram at every carried row of a chunk.
fn histogram_counts(chunk: &EvaluatedChunk) -> Vec<f64> {
    let mut cursor = chunk.series.fields.as_slice()[0].cursor();
    chunk
        .series
        .time
        .positions()
        .filter_map(|(_, row)| match cursor.at(row) {
            SampleRef::Histogram(view) => Some(view.count),
            _ => None,
        })
        .collect()
}

/// `name{job=..., pod=...}`.
fn pod_metric(name: &str, job: &str, pod: &str) -> SeriesLabels {
    SeriesLabels::try_new(
        Some(name.into()),
        vec![
            Label {
                name: "job".into(),
                value: job.into(),
            },
            Label {
                name: "pod".into(),
                value: pod.into(),
            },
        ],
    )
    .unwrap()
}

/// A tree of two evaluated sources over `points` points under a binary node, with the two paths a
/// caller queues at.
fn binary_tree(op: BinaryOp, points: u64) -> (NativeTree, Arc<EvalGrid>, InputId, InputId) {
    let grid = grid(0, 60_000, points);
    let root = binary_of(
        evaluated_input_of(1, Arc::clone(&grid)),
        evaluated_input_of(1, Arc::clone(&grid)),
        binary_matching(op),
    );
    (
        NativeTree::try_new(root).unwrap(),
        grid,
        InputId::new(0),
        InputId::new(1),
    )
}

/// Runtime source indexes map to all matching leaf slots, including below unary and scalar nodes.
#[test]
fn runtime_input_ids_route_repeated_and_distinct_source_indexes() {
    let out_grid = grid(0, 60_000, 2);
    let tree = NativeTree::try_new(binary_of(
        binary_of(
            map(
                evaluated_input_with_source_index(Arc::clone(&out_grid), 0),
                vec![MathOp::Abs],
            ),
            evaluated_input_with_source_index(Arc::clone(&out_grid), 7),
            binary_matching(BinaryOp::Add),
        ),
        broadcast_right(
            evaluated_input_with_source_index(Arc::clone(&out_grid), 0),
            3.0,
            BinaryOp::Add,
            false,
        ),
        binary_matching(BinaryOp::Add),
    ))
    .unwrap();
    let mut execution = executor(&tree, pool());
    let ids_0: Vec<_> = execution.state().input_ids(0).collect();
    let ids_7: Vec<_> = execution.state().input_ids(7).collect();
    assert_eq!(ids_0.len(), 2);
    assert_eq!(ids_7.len(), 1);
    assert_ne!(ids_0[0], ids_0[1]);
    assert_ne!(ids_0[0], ids_7[0]);
    assert_ne!(ids_0[1], ids_7[0]);
    assert!(execution.state().input_ids(99).next().is_none());

    let schema = evaluated_schema(Arc::clone(&out_grid));
    for (id, value) in [(ids_0[0], 1.0), (ids_7[0], 2.0), (ids_0[1], 3.0)] {
        execution
            .push_evaluated(id, evaluated_chunk(&schema, 0, vec![value; 2], true))
            .unwrap();
    }
    assert_eq!(
        addressed(&run(&mut execution)),
        vec![(0, vec![Some(9.0); 2])]
    );
}

/// A binary node matches whole series, so neither arrival order nor one side's chunk boundaries
/// change the result.
#[test]
fn a_binary_result_does_not_depend_on_arrival_order_or_chunk_boundaries() {
    let (tree, grid, left, right) = binary_tree(BinaryOp::Sub, 4);
    let schema = evaluated_schema(Arc::clone(&grid));
    let mut split = executor(&tree, pool());
    split
        .push_evaluated(
            left,
            evaluated_chunk(&schema, 0, vec![1.0, 2.0, 3.0, 4.0], true),
        )
        .unwrap();
    split
        .push_evaluated(right, evaluated_chunk(&schema, 0, vec![10.0, 20.0], false))
        .unwrap();
    split
        .push_evaluated(right, evaluated_chunk(&schema, 2, vec![30.0, 40.0], true))
        .unwrap();
    let split = decided(&run(&mut split));

    let mut reversed = executor(&tree, pool());
    reversed
        .push_evaluated(right, evaluated_chunk(&schema, 0, vec![10.0, 20.0], false))
        .unwrap();
    reversed
        .push_evaluated(
            left,
            evaluated_chunk(&schema, 0, vec![1.0, 2.0, 3.0, 4.0], true),
        )
        .unwrap();
    reversed
        .push_evaluated(right, evaluated_chunk(&schema, 2, vec![30.0, 40.0], true))
        .unwrap();
    let reversed = decided(&run(&mut reversed));

    let expected = vec![
        (0, Some(-9.0)),
        (1, Some(-18.0)),
        (2, Some(-27.0)),
        (3, Some(-36.0)),
    ];
    assert_eq!(split, expected);
    assert_eq!(reversed, expected);
}

/// Two series of one label set, closed in separate chunks, that hold a value at the same point are
/// refused as a duplicate.
#[test]
fn a_cross_chunk_duplicate_on_one_side_is_refused() {
    let (tree, grid, left, right) = binary_tree(BinaryOp::Add, 4);
    let schema = evaluated_schema(grid);
    let pool = pool();
    let mut execution = executor(&tree, Arc::clone(&pool));
    execution
        .push_evaluated(left, evaluated_chunk(&schema, 0, vec![1.0, 2.0], true))
        .unwrap();
    // The same label set twice on the right, each delivered in the chunk that closes it, and both
    // holding values at positions 0 and 1.
    execution
        .push_evaluated(right, evaluated_chunk(&schema, 0, vec![10.0, 20.0], true))
        .unwrap();
    execution
        .push_evaluated(right, evaluated_chunk(&schema, 0, vec![30.0, 40.0], true))
        .unwrap();

    let error = execution.finish().unwrap_err();
    assert!(
        error
            .to_string()
            .contains("found duplicate series for the match group"),
        "{error}"
    );
    assert_eq!(pool.reserved(), 0, "the refused operands are still held");
    assert_eq!(execution.state().reserved_bytes(), 0);
}

/// An operand that closes without a row contributes nothing, and pairing it is not an error.
#[test]
fn an_empty_side_yields_no_series() {
    let (tree, grid, left, right) = binary_tree(BinaryOp::Add, 2);
    let schema = evaluated_schema(grid);
    let mut execution = executor(&tree, pool());
    // A closing chunk with no row: the series ends before its first point.
    execution
        .push_evaluated(
            left,
            evaluated_chunk_of(&schema, metric(), 0, Vec::new(), true),
        )
        .unwrap();
    execution
        .push_evaluated(right, evaluated_chunk(&schema, 0, vec![1.0, 2.0], true))
        .unwrap();
    assert!(run(&mut execution).is_empty());
}

/// An empty closing chunk after rows is not the series going backwards.
#[test]
fn an_empty_closing_chunk_does_not_rewind_a_series() {
    let (tree, grid, left, right) = binary_tree(BinaryOp::Add, 2);
    let schema = evaluated_schema(grid);
    let mut execution = executor(&tree, pool());
    execution
        .push_evaluated(left, evaluated_chunk(&schema, 0, vec![1.0], false))
        .unwrap();
    // The chunk that closes the series holds no row, so where it addresses says nothing.
    execution
        .push_evaluated(
            left,
            evaluated_chunk_of(&schema, metric(), 0, Vec::new(), true),
        )
        .unwrap();
    execution
        .push_evaluated(right, evaluated_chunk(&schema, 0, vec![10.0, 20.0], true))
        .unwrap();
    assert_eq!(decided(&run(&mut execution)), vec![(0, Some(11.0))]);
}

#[test]
fn a_sparse_binary_keeps_the_shared_positions() {
    let (tree, grid, left, right) = binary_tree(BinaryOp::Add, 4);
    let schema = evaluated_schema(grid);
    let mut execution = executor(&tree, pool());
    // The left side decides positions 0 and 2 only, in two chunks.
    execution
        .push_evaluated(left, evaluated_chunk(&schema, 0, vec![1.0], false))
        .unwrap();
    execution
        .push_evaluated(left, evaluated_chunk(&schema, 2, vec![3.0], true))
        .unwrap();
    execution
        .push_evaluated(
            right,
            evaluated_chunk(&schema, 0, vec![10.0, 20.0, 30.0, 40.0], true),
        )
        .unwrap();
    assert_eq!(
        decided(&run(&mut execution)),
        vec![(0, Some(11.0)), (2, Some(33.0))]
    );
}

/// Fields are paired by position, and a field that misses a position keeps it null.
#[test]
fn a_binary_pairs_the_fields_of_each_operand() {
    let grid = grid(0, 60_000, 2);
    let root = binary_of(
        evaluated_input_of(2, Arc::clone(&grid)),
        evaluated_input_of(2, Arc::clone(&grid)),
        binary_matching(BinaryOp::Add),
    );
    let tree = NativeTree::try_new(root).unwrap();
    let schema = Arc::new(SeriesSchema {
        fields: field_count(2),
        eval_grid: Some(grid),
    });
    let mut execution = executor(&tree, pool());
    let metrics = metrics_of(&execution);
    execution
        .push_evaluated(
            InputId::new(0),
            evaluated_columns(
                &schema,
                metric(),
                0,
                vec![vec![Some(1.0), None], vec![Some(5.0), Some(6.0)]],
                true,
            ),
        )
        .unwrap();
    execution
        .push_evaluated(
            InputId::new(1),
            evaluated_columns(
                &schema,
                metric(),
                0,
                vec![vec![Some(10.0), Some(20.0)], vec![Some(7.0), Some(8.0)]],
                true,
            ),
        )
        .unwrap();
    let out = run(&mut execution);
    assert_eq!(out.len(), 1);
    // Position 1 holds no left value of field 0, so that field keeps it null while field 1 has one.
    assert_eq!(field_values(&out[0], 0), vec![Some(11.0), None]);
    assert_eq!(field_values(&out[0], 1), vec![Some(12.0), Some(14.0)]);
    // Two positions decided, three values: the null is not a value.
    assert_eq!(
        count(&metrics, "root", NodeMetric::EVALUATED_GRID_POINTS),
        2
    );
    assert_eq!(count(&metrics, "root", NodeMetric::OUTPUT_VALUES), 3);
}

/// The native vector matcher annotates only unsupported, present histogram pairs.
#[test]
fn binary_histogram_drop_info_respects_presence_and_duplicates() {
    use common_query::promql_annotations::PromqlAnnotationCollector;

    let infos = |collector: &PromqlAnnotationCollector| {
        let mut warnings = Vec::new();
        let mut infos = Vec::new();
        collector.append_to(&mut warnings, &mut infos);
        assert!(warnings.is_empty());
        infos
    };
    for (op, histogram_left, histogram_right, symbol) in [
        (BinaryOp::Add, true, false, "+"),
        (BinaryOp::Add, false, true, "+"),
        (BinaryOp::Mul, true, true, "*"),
    ] {
        let (tree, grid, left, right) = binary_tree(op, 2);
        let schema = evaluated_schema(grid);
        let collector = PromqlAnnotationCollector::default();
        let pool = pool();
        let mut state = NativeExecutionState::try_new(&tree, Arc::clone(&pool), None).unwrap();
        state.set_annotations(Some(collector.clone()));
        let mut execution = NativeExecutor::new(state);
        let chunk = |histogram, name| {
            if histogram {
                evaluated_histograms(&schema, named_metric(name, "a"), 0, 4, 2, true)
            } else {
                evaluated_chunk_of(
                    &schema,
                    named_metric(name, "a"),
                    0,
                    vec![Some(2.0), Some(2.0)],
                    true,
                )
            }
        };
        execution
            .push_evaluated(left, chunk(histogram_left, "left"))
            .unwrap();
        execution
            .push_evaluated(right, chunk(histogram_right, "right"))
            .unwrap();
        assert!(run(&mut execution).is_empty());
        assert_eq!(
            infos(&collector),
            vec![format!(
                "{symbol}: dropped native histogram samples because this binary operation is not supported for native histograms"
            )]
        );
        assert_eq!(pool.reserved(), 0);
    }

    // No label match, or a missing sample at every shared point, cannot produce a drop Info.
    for unmatched in [false, true] {
        let (tree, grid, left, right) = binary_tree(BinaryOp::Add, 2);
        let schema = evaluated_schema(grid);
        let collector = PromqlAnnotationCollector::default();
        let mut state = NativeExecutionState::try_new(&tree, pool(), None).unwrap();
        state.set_annotations(Some(collector.clone()));
        let mut execution = NativeExecutor::new(state);
        execution
            .push_evaluated(
                left,
                evaluated_histograms(&schema, named_metric("hist", "a"), 0, 4, 2, true),
            )
            .unwrap();
        let values = if unmatched {
            vec![Some(2.0); 2]
        } else {
            vec![None; 2]
        };
        let job = if unmatched { "b" } else { "a" };
        execution
            .push_evaluated(
                right,
                evaluated_chunk_of(&schema, named_metric("float", job), 0, values, true),
            )
            .unwrap();
        assert!(run(&mut execution).is_empty());
        assert!(infos(&collector).is_empty());
    }

    // Even when the operation would drop the pair, duplicate one-side series retain their error.
    let grid = grid(0, 60_000, 1);
    let mut matching = binary_matching(BinaryOp::Add);
    matching.labels = MatchingLabels::On(vec![Arc::from("job")]);
    let tree = NativeTree::try_new(binary_of(
        evaluated_input_with_source_index(Arc::clone(&grid), 0),
        evaluated_input_with_source_index(Arc::clone(&grid), 1),
        matching,
    ))
    .unwrap();
    let left = InputId::new(0);
    let right = InputId::new(1);
    let schema = evaluated_schema(grid);
    let collector = PromqlAnnotationCollector::default();
    let pool = pool();
    let mut state = NativeExecutionState::try_new(&tree, Arc::clone(&pool), None).unwrap();
    state.set_annotations(Some(collector));
    let mut execution = NativeExecutor::new(state);
    execution
        .push_evaluated(
            left,
            evaluated_histograms(&schema, pod_metric("hist", "a", "h"), 0, 4, 1, true),
        )
        .unwrap();
    for pod in ["one", "two"] {
        execution
            .push_evaluated(
                right,
                evaluated_chunk_of(
                    &schema,
                    pod_metric("float", "a", pod),
                    0,
                    vec![Some(2.0)],
                    true,
                ),
            )
            .unwrap();
    }
    let error = execution.finish().unwrap_err().to_string();
    assert!(
        error.contains("duplicate series for the match group"),
        "{error}"
    );
    assert_eq!(pool.reserved(), 0);
}

/// Matched histogram arithmetic: the payload it answers with, and the pairs its diagnostics drop.
#[test]
fn binary_histogram_add_sub_payload_and_diagnostics() {
    use common_query::native_histogram::CUSTOM_BUCKETS_SCHEMA;
    use common_query::promql_annotations::PromqlAnnotationCollector;

    // A single positive bucket makes its post-reconciliation count unambiguous, including when
    // all custom bounds differ and both source buckets fold into the result's +Inf bucket.
    let hist = |custom: bool, bounds: &[f64], hint, count, sum| {
        let offsets = [0];
        let lengths = [1];
        let buckets = [count];
        let mut builder = HistogramBatchBuilder::new();
        let index = builder
            .push(HistogramView {
                schema: if custom { CUSTOM_BUCKETS_SCHEMA } else { 0 },
                zero_threshold: 0.0,
                sum,
                count,
                zero_count: 0.0,
                reset_hint: hint,
                start_timestamp: None,
                custom_values: bounds,
                positive: BucketSideView {
                    span_offsets: &offsets,
                    span_lengths: &lengths,
                    buckets: &buckets,
                },
                negative: BucketSideView {
                    span_offsets: &[],
                    span_lengths: &[],
                    buckets: &[],
                },
            })
            .unwrap();
        (builder.finish().unwrap(), index)
    };
    for op in [BinaryOp::Add, BinaryOp::Sub] {
        let name = if op == BinaryOp::Add {
            "prom_native_histogram_add"
        } else {
            "prom_native_histogram_sub"
        };
        let factor = if op == BinaryOp::Add { 1.0 } else { -1.0 };
        // Same exponential buckets: agreeing hints answer, and a contradiction in either
        // orientation drops the pair with the warning, as Prometheus skips a pair whose operation
        // reports one.
        for hints in [
            (
                CounterResetHint::NotCounterReset,
                CounterResetHint::NotCounterReset,
            ),
            (
                CounterResetHint::CounterReset,
                CounterResetHint::NotCounterReset,
            ),
            (
                CounterResetHint::NotCounterReset,
                CounterResetHint::CounterReset,
            ),
        ] {
            let collision = hints.0 != hints.1;
            let left_hist = hist(false, &[], hints.0, 5.0, 10.0);
            let right_hist = hist(false, &[], hints.1, 2.0, 4.0);
            let (tree, grid, left, right) = binary_tree(op, 1);
            let schema = evaluated_schema(grid);
            let collector = PromqlAnnotationCollector::default();
            let pool = pool();
            let mut state = NativeExecutionState::try_new(&tree, Arc::clone(&pool), None).unwrap();
            state.set_annotations(Some(collector.clone()));
            let mut execution = NativeExecutor::new(state);
            for (input, (table, index)) in [(left, left_hist), (right, right_hist)] {
                execution
                    .push_evaluated(
                        input,
                        evaluated_histogram_chunk_of(
                            &schema,
                            named_metric("hist", "a"),
                            0,
                            vec![Some(index)],
                            &table,
                            true,
                        ),
                    )
                    .unwrap();
            }
            let chunks = run(&mut execution);
            let mut warnings = Vec::new();
            let mut infos = Vec::new();
            collector.append_to(&mut warnings, &mut infos);
            if collision {
                assert!(chunks.is_empty());
                assert_eq!(
                    warnings,
                    vec![format!(
                        "{name}: native histogram counter reset hints contradict"
                    )]
                );
            } else {
                assert_eq!(chunks.len(), 1);
                let mut cursor = chunks[0].series.fields.as_slice()[0].cursor();
                let SampleRef::Histogram(h) = cursor.at(0) else {
                    panic!("expected histogram")
                };
                assert_eq!(
                    (h.count, h.sum, h.zero_count),
                    (5.0 + factor * 2.0, 10.0 + factor * 4.0, 0.0)
                );
                assert_eq!(h.positive.buckets, &[5.0 + factor * 2.0]);
                assert_eq!(
                    h.reset_hint,
                    if op == BinaryOp::Add {
                        CounterResetHint::NotCounterReset
                    } else {
                        CounterResetHint::Gauge
                    }
                );
                assert_eq!(chunks[0].series.metric.get("job"), Some("a"));
                assert_eq!(chunks[0].series.metric.name(), None);
                assert!(warnings.is_empty(), "{warnings:?}");
            }
            assert!(infos.is_empty());
            assert_eq!(pool.reserved(), 0);
        }

        // Differing custom bounds reconcile; exercise partially overlapping and disjoint bounds.
        // Contradictory reset hints drop the pair before its reconciliation is reported.
        for (left_bounds, right_bounds) in
            [(&[1.0, 2.0][..], &[2.0, 3.0][..]), (&[1.0][..], &[2.0][..])]
        {
            for collision in [false, true] {
                let hints = if collision {
                    (
                        CounterResetHint::CounterReset,
                        CounterResetHint::NotCounterReset,
                    )
                } else {
                    (CounterResetHint::Unknown, CounterResetHint::Unknown)
                };
                let left_hist = hist(true, left_bounds, hints.0, 5.0, 10.0);
                let right_hist = hist(true, right_bounds, hints.1, 2.0, 4.0);
                let (tree, grid, left, right) = binary_tree(op, 1);
                let schema = evaluated_schema(grid);
                let collector = PromqlAnnotationCollector::default();
                let pool = pool();
                let mut state =
                    NativeExecutionState::try_new(&tree, Arc::clone(&pool), None).unwrap();
                state.set_annotations(Some(collector.clone()));
                let mut execution = NativeExecutor::new(state);
                for (input, (table, index)) in [(left, left_hist), (right, right_hist)] {
                    execution
                        .push_evaluated(
                            input,
                            evaluated_histogram_chunk_of(
                                &schema,
                                named_metric("hist", "a"),
                                0,
                                vec![Some(index)],
                                &table,
                                true,
                            ),
                        )
                        .unwrap();
                }
                let chunks = run(&mut execution);
                let mut warnings = Vec::new();
                let mut infos = Vec::new();
                collector.append_to(&mut warnings, &mut infos);
                if collision {
                    assert!(chunks.is_empty());
                    assert_eq!(
                        warnings,
                        vec![format!(
                            "{name}: native histogram counter reset hints contradict"
                        )]
                    );
                    assert!(infos.is_empty(), "{infos:?}");
                    assert_eq!(pool.reserved(), 0);
                    continue;
                }
                assert_eq!(chunks.len(), 1);
                let mut cursor = chunks[0].series.fields.as_slice()[0].cursor();
                let SampleRef::Histogram(h) = cursor.at(0) else {
                    panic!("expected histogram")
                };
                assert_eq!((h.count, h.sum), (5.0 + factor * 2.0, 10.0 + factor * 4.0));
                assert_eq!(h.positive.buckets, &[5.0 + factor * 2.0]);
                assert_eq!(
                    h.custom_values,
                    if left_bounds.len() == 1 {
                        &[][..]
                    } else {
                        &[2.0][..]
                    }
                );
                assert_eq!(
                    h.reset_hint,
                    if op == BinaryOp::Add {
                        CounterResetHint::Unknown
                    } else {
                        CounterResetHint::Gauge
                    }
                );
                assert!(warnings.is_empty(), "{warnings:?}");
                assert_eq!(
                    infos,
                    vec![format!(
                        "{name}: reconciled native histograms with different custom buckets"
                    )]
                );
                assert_eq!(pool.reserved(), 0);
            }
        }

        // A conflicting pair is not a sample pair at an absent point or when labels do not match.
        for unmatched in [false, true] {
            let left_hist = hist(true, &[1.0], CounterResetHint::CounterReset, 5.0, 10.0);
            let right_hist = hist(false, &[], CounterResetHint::NotCounterReset, 2.0, 4.0);
            let (tree, grid, left, right) = binary_tree(op, 1);
            let schema = evaluated_schema(grid);
            let collector = PromqlAnnotationCollector::default();
            let pool = pool();
            let mut state = NativeExecutionState::try_new(&tree, Arc::clone(&pool), None).unwrap();
            state.set_annotations(Some(collector.clone()));
            let mut execution = NativeExecutor::new(state);
            execution
                .push_evaluated(
                    left,
                    evaluated_histogram_chunk_of(
                        &schema,
                        named_metric("left", "a"),
                        0,
                        vec![Some(left_hist.1)],
                        &left_hist.0,
                        true,
                    ),
                )
                .unwrap();
            let right_index = if unmatched { Some(right_hist.1) } else { None };
            let right_job = if unmatched { "b" } else { "a" };
            execution
                .push_evaluated(
                    right,
                    evaluated_histogram_chunk_of(
                        &schema,
                        named_metric("right", right_job),
                        0,
                        vec![right_index],
                        &right_hist.0,
                        true,
                    ),
                )
                .unwrap();
            assert!(run(&mut execution).is_empty());
            let mut warnings = Vec::new();
            let mut infos = Vec::new();
            collector.append_to(&mut warnings, &mut infos);
            assert!(warnings.is_empty());
            assert!(infos.is_empty());
            assert_eq!(pool.reserved(), 0);
        }

        // Incompatible custom/exponential pairs are dropped, in either direction. Prometheus
        // reports the layouts before it reaches the reset hints, so a pair that fails both carries
        // the schema warning alone.
        for reverse in [false, true] {
            for collision in [false, true] {
                let hints = if collision {
                    (
                        CounterResetHint::CounterReset,
                        CounterResetHint::NotCounterReset,
                    )
                } else {
                    (CounterResetHint::Unknown, CounterResetHint::Unknown)
                };
                let left_hist = hist(
                    reverse,
                    if reverse { &[1.0] } else { &[] },
                    hints.0,
                    5.0,
                    10.0,
                );
                let right_hist = hist(
                    !reverse,
                    if reverse { &[] } else { &[1.0] },
                    hints.1,
                    2.0,
                    4.0,
                );
                let (tree, grid, left, right) = binary_tree(op, 1);
                let schema = evaluated_schema(grid);
                let collector = PromqlAnnotationCollector::default();
                let pool = pool();
                let mut state =
                    NativeExecutionState::try_new(&tree, Arc::clone(&pool), None).unwrap();
                state.set_annotations(Some(collector.clone()));
                let mut execution = NativeExecutor::new(state);
                for (input, (table, index)) in [(left, left_hist), (right, right_hist)] {
                    execution
                        .push_evaluated(
                            input,
                            evaluated_histogram_chunk_of(
                                &schema,
                                named_metric("hist", "a"),
                                0,
                                vec![Some(index)],
                                &table,
                                true,
                            ),
                        )
                        .unwrap();
                }
                assert!(run(&mut execution).is_empty());
                let mut warnings = Vec::new();
                let mut infos = Vec::new();
                collector.append_to(&mut warnings, &mut infos);
                // The hint collision changes nothing here: the layouts already decided the pair,
                // and that one warning is all Prometheus reports for it.
                assert_eq!(
                    warnings,
                    vec![format!(
                        "{name}: dropped native histogram sample with incompatible schemas"
                    )],
                    "collision {collision}"
                );
                assert!(infos.is_empty());
                assert_eq!(pool.reserved(), 0);
            }
        }
    }
}

/// A truncated operand is refused before the kernel runs, so the duplicate the kernel would report
/// is never reached.
#[test]
fn a_truncated_operand_is_refused_before_the_kernel_runs() {
    let (tree, grid, left, right) = binary_tree(BinaryOp::Add, 4);
    let schema = evaluated_schema(grid);
    let pool = pool();
    let mut execution = executor(&tree, Arc::clone(&pool));
    // The left side holds a duplicate the kernel would report if it were reached.
    execution
        .push_evaluated(left, evaluated_chunk(&schema, 0, vec![1.0, 2.0], true))
        .unwrap();
    execution
        .push_evaluated(left, evaluated_chunk(&schema, 0, vec![3.0, 4.0], true))
        .unwrap();
    // The right side never hands over the chunk that closes its series.
    execution
        .push_evaluated(right, evaluated_chunk(&schema, 0, vec![10.0], false))
        .unwrap();

    let error = execution.finish().unwrap_err();
    assert!(
        error.to_string().contains("ended before the last chunk"),
        "{error}"
    );
    assert_eq!(pool.reserved(), 0);
    assert!(!root_holds(&execution, holds_binary));
}

/// A workspace the pool cannot hold is refused, and what the node retained is given back with it.
#[test]
fn an_oversized_binary_workspace_is_refused_by_the_pool() {
    let points = 100_000;
    let (tree, grid, left, right) = binary_tree(BinaryOp::Add, points);
    let schema = evaluated_schema(grid);
    // Enough for the two one-row operands, far less than the presence arrays the kernel builds.
    let pool = bounded_pool(60_000);
    let mut execution = executor(&tree, Arc::clone(&pool));
    execution
        .push_evaluated(left, evaluated_chunk(&schema, 0, vec![1.0], true))
        .unwrap();
    execution
        .push_evaluated(right, evaluated_chunk(&schema, 0, vec![10.0], true))
        .unwrap();
    let error = execution.finish().unwrap_err();
    assert!(
        is_resources_exhausted(&error),
        "a point limit answered in the pool's place: {error}"
    );
    assert_eq!(pool.reserved(), 0);
    assert_eq!(execution.state().reserved_bytes(), 0);
    assert!(!root_holds(&execution, holds_binary));
}

/// Both chunks sit in their queues until the input ends, so a pool that cannot hold both refuses
/// the second and releases the first.
#[test]
fn an_oversized_binary_operand_is_refused_by_the_pool() {
    let (tree, grid, left, right) = binary_tree(BinaryOp::Add, 100_000);
    let schema = evaluated_schema(grid);
    let pool = bounded_pool(60_000);
    let mut execution = executor(&tree, Arc::clone(&pool));
    execution
        .push_evaluated(left, evaluated_chunk(&schema, 0, vec![1.0], true))
        .unwrap();
    let values: Vec<f64> = (0..50_000).map(f64::from).collect();
    let error = execution
        .push_evaluated(right, evaluated_chunk(&schema, 0, values, true))
        .unwrap_err();
    assert!(
        is_resources_exhausted(&error),
        "an operand limit answered in the pool's place: {error}"
    );
    assert_eq!(pool.reserved(), 0);
    assert_eq!(execution.state().reserved_bytes(), 0);
}

/// A retained chunk is charged for the rows it occupies, not the allocation it slices: two halves
/// of one 40 000-row batch cost the batch's 320 000 bytes once. Retaining a chunk grows the operand
/// by exactly the figure reserved for it.
#[test]
fn a_binary_operand_reserves_what_it_retains() {
    let grid = grid(0, 60_000, 40_000);
    let schema = evaluated_schema(Arc::clone(&grid));
    let batch = Float64Array::from((0..40_000).map(f64::from).collect::<Vec<_>>());
    let first = evaluated_array_chunk_of(&schema, metric(), 0, batch.slice(0, 20_000), false);
    let second =
        evaluated_array_chunk_of(&schema, metric(), 20_000, batch.slice(20_000, 20_000), true);

    // Two halves of one 40 000-row batch: 320 000 bytes of samples, not 640 000.
    let rows = 40_000 * std::mem::size_of::<f64>();
    let descriptors = 4 * 1024;
    let pool = bounded_pool(rows + descriptors);
    let (mut state, mut binary) = binary_runtime(&pool, &schema);
    state
        .retain_binary(&mut binary, Side::Left, NativeChunk::Evaluated(first))
        .unwrap();
    state
        .retain_binary(&mut binary, Side::Left, NativeChunk::Evaluated(second))
        .unwrap();
    assert!(
        state.buffer.reservation.size() >= rows,
        "the operand reserves {} bytes, less than the {rows} of samples the two chunks hold",
        state.buffer.reservation.size()
    );
    assert!(
        state.buffer.reservation.size() <= rows + descriptors,
        "the operand reserves {} bytes for {rows} bytes of samples: a chunk is charged the \
         allocation it is a slice of rather than the rows it adds",
        state.buffer.reservation.size()
    );
    assert_eq!(
        pool.reserved(),
        state.buffer.reservation.size(),
        "the operand reserves less from the pool than it holds"
    );

    // The figure a caller reserves for before retaining a chunk is the figure the operand grows by:
    // one reserved for and then retained leaves the operand exactly where the reservation put it.
    let own = evaluated_chunk(&schema, 0, vec![1.0, 2.0], true);
    let (mut own_state, mut own_binary) = binary_runtime(&pool, &schema);
    let pending = own_binary.pending(Side::Left, &own);
    let before = own_state.buffer.reservation.size();
    own_state
        .retain_binary(&mut own_binary, Side::Left, NativeChunk::Evaluated(own))
        .unwrap();
    assert_eq!(
        own_state.buffer.reservation.size() - before,
        pending,
        "retaining a chunk charges the operand something other than the figure reserved for it"
    );

    // Assembling the two chunks keeps the allocation they are slices of: the series the kernel reads
    // is made of their descriptors, and no sample is copied into it.
    let assembled = binary.assemble().unwrap();
    assert_eq!(
        assembled[0].len(),
        1,
        "two chunks of one series are one series"
    );
    let field = &assembled[0][0].fields.as_slice()[0];
    assert_eq!(
        field.segments().len(),
        2,
        "the assembled field is not the chunks it is built from"
    );
    for segment in field.segments() {
        let Some(DenseSamplesRef::Float(values)) = segment.dense() else {
            panic!("a float chunk assembles into float segments");
        };
        assert_eq!(
            values.values().inner().data_ptr(),
            batch.values().inner().data_ptr(),
            "the assembly copied samples instead of sharing the allocation they are slices of"
        );
    }
}

/// Two chunks that are each the first to reference a histogram table are each billed their table,
/// not just their column of indices.
#[test]
fn a_binary_operand_bills_each_histogram_table_it_retains() {
    const BUCKETS: i32 = 4_000;
    let grid = grid(0, 60_000, 2);
    let schema = evaluated_schema(Arc::clone(&grid));
    let table = histogram_table(2, BUCKETS);
    let other = histogram_table(2, BUCKETS);
    let bytes = histogram_table_bytes(&table);
    assert_eq!(
        bytes,
        histogram_table_bytes(&other),
        "the two tables are not the same shape, so the two chunks are not comparable"
    );
    assert!(
        bytes > 32 * 1024,
        "a table of {bytes} bytes is no bigger than the descriptors of a one-row chunk, so nothing \
         here would tell a billed table from an unbilled one"
    );
    let first = evaluated_histogram_chunk_of(&schema, metric(), 0, vec![Some(0)], &table, true);
    let second = evaluated_histogram_chunk_of(&schema, metric(), 1, vec![Some(1)], &other, true);

    let pool = pool();
    let (mut state, mut binary) = binary_runtime(&pool, &schema);
    let before = state.buffer.reservation.size();
    state
        .retain_binary(&mut binary, Side::Left, NativeChunk::Evaluated(first))
        .unwrap();
    let first_cost = state.buffer.reservation.size() - before;
    let before = state.buffer.reservation.size();
    state
        .retain_binary(&mut binary, Side::Left, NativeChunk::Evaluated(second))
        .unwrap();
    let second_cost = state.buffer.reservation.size() - before;

    assert_eq!(
        first_cost, second_cost,
        "two chunks of one shape and one table each cost different figures: {first_cost} and \
         {second_cost}"
    );
    for (name, cost) in [("first", first_cost), ("second", second_cost)] {
        assert!(
            cost >= bytes,
            "the {name} chunk costs {cost} bytes, less than the {bytes} its histogram table holds"
        );
        assert!(
            cost < 2 * bytes,
            "the {name} chunk costs {cost} bytes, more than the {bytes} of its table and the rest \
             of a one-row chunk"
        );
    }
    assert_eq!(
        state.buffer.reservation.size(),
        first_cost + second_cost,
        "the operand does not reserve what the two chunks it retains cost"
    );
    assert_eq!(pool.reserved(), state.buffer.reservation.size());
}

/// Two chunks that index one histogram table are billed that table once.
#[test]
fn a_binary_operand_bills_a_shared_histogram_table_once() {
    const BUCKETS: i32 = 4_000;
    let grid = grid(0, 60_000, 2);
    let schema = evaluated_schema(Arc::clone(&grid));
    let table = histogram_table(2, BUCKETS);
    let bytes = histogram_table_bytes(&table);
    assert!(
        bytes > 32 * 1024,
        "a table of {bytes} bytes is no bigger than the descriptors of a one-row chunk, so nothing \
         here would tell a shared table from a second one"
    );
    let first = evaluated_histogram_chunk_of(&schema, metric(), 0, vec![Some(0)], &table, true);
    let second = evaluated_histogram_chunk_of(&schema, metric(), 1, vec![Some(1)], &table, true);

    let pool = pool();
    let (mut state, mut binary) = binary_runtime(&pool, &schema);
    let before = state.buffer.reservation.size();
    state
        .retain_binary(&mut binary, Side::Left, NativeChunk::Evaluated(first))
        .unwrap();
    let first_cost = state.buffer.reservation.size() - before;
    let before = state.buffer.reservation.size();
    state
        .retain_binary(&mut binary, Side::Left, NativeChunk::Evaluated(second))
        .unwrap();
    let second_cost = state.buffer.reservation.size() - before;

    assert!(
        first_cost >= bytes,
        "the chunk that first references the table costs {first_cost} bytes, less than the {bytes} \
         the table holds"
    );
    // The two chunks are the same shape, so the second one is charged its own descriptors and not
    // the table: it costs a small fraction of what the table holds, where a second table would cost
    // the table again.
    assert!(
        second_cost * 8 < bytes,
        "the second slice of one table costs {second_cost} bytes, comparable to the {bytes} the \
         table itself holds"
    );
    // What the pair costs past the second chunk is the table the first one billed, and no more than
    // the few bytes that remembering it takes.
    let difference = first_cost.saturating_sub(second_cost);
    assert!(
        difference >= bytes,
        "the pair costs {difference} bytes more than its second chunk, less than the {bytes} of the \
         one table between them"
    );
    assert!(
        difference <= bytes + 64,
        "the pair costs {difference} bytes more than its second chunk, past the {bytes} of the one \
         table between them: the table is billed twice"
    );
    assert!(
        state.buffer.reservation.size() < bytes + 2 * second_cost + 64,
        "the operand charges the one table of its two chunks twice: {} bytes for {} bytes of table",
        state.buffer.reservation.size(),
        bytes
    );
    assert_eq!(pool.reserved(), state.buffer.reservation.size());
}

/// With room for one table and half another, a chunk of a second table is refused, while a second
/// slice of the held table is admitted.
#[test]
fn a_pool_that_holds_one_histogram_table_refuses_a_second() {
    const BUCKETS: i32 = 4_000;
    let grid = grid(0, 60_000, 2);
    let schema = evaluated_schema(Arc::clone(&grid));
    let table = histogram_table(2, BUCKETS);
    let other = histogram_table(2, BUCKETS);
    let bytes = histogram_table_bytes(&table);
    assert!(
        bytes > 32 * 1024,
        "a table of {bytes} bytes is no bigger than the descriptors of a one-row chunk, so the room \
         beside one table would hold a second"
    );
    let first = evaluated_histogram_chunk_of(&schema, metric(), 0, vec![Some(0)], &table, true);
    let second_own =
        evaluated_histogram_chunk_of(&schema, metric(), 0, vec![Some(0)], &other, true);
    let second_shared =
        evaluated_histogram_chunk_of(&schema, metric(), 1, vec![Some(1)], &table, true);

    // What the operand holds once it retains one chunk of a table, measured where the pool admits
    // anything; the pool below is sized from it and half a table.
    let (mut probe_state, mut probe_binary) = binary_runtime(&pool(), &schema);
    probe_state
        .retain_binary(
            &mut probe_binary,
            Side::Left,
            NativeChunk::Evaluated(first.clone()),
        )
        .unwrap();
    let one_chunk = probe_state.buffer.reservation.size();
    let budget = one_chunk + bytes / 2;

    // A second chunk holding a table of its own does not fit: the pool refuses it and the operand
    // keeps what it had.
    let (mut refused_state, mut refused_binary) = binary_runtime(&bounded_pool(budget), &schema);
    refused_state
        .retain_binary(
            &mut refused_binary,
            Side::Left,
            NativeChunk::Evaluated(first.clone()),
        )
        .unwrap();
    let error = refused_state
        .retain_binary(
            &mut refused_binary,
            Side::Left,
            NativeChunk::Evaluated(second_own),
        )
        .unwrap_err();
    assert!(
        is_resources_exhausted(&error),
        "a second chunk holding a table of its own was admitted beside the first: {error}"
    );
    assert_eq!(
        refused_state.buffer.reservation.size(),
        one_chunk,
        "the refused chunk moved what the operand reserves"
    );

    // The second slice of the one table the operand holds does fit.
    let (mut shared_state, mut shared_binary) = binary_runtime(&bounded_pool(budget), &schema);
    shared_state
        .retain_binary(
            &mut shared_binary,
            Side::Left,
            NativeChunk::Evaluated(first),
        )
        .unwrap();
    shared_state
        .retain_binary(
            &mut shared_binary,
            Side::Left,
            NativeChunk::Evaluated(second_shared),
        )
        .unwrap();
    assert!(
        shared_state.buffer.reservation.size() > one_chunk,
        "the second slice of the table was admitted without being charged its own descriptors"
    );
    assert!(
        shared_state.buffer.reservation.size() <= budget,
        "the operand reserves past the pool it was admitted in"
    );
}

/// The executor's binary node reserves one copy of what it retains: two halves of one 4 000-row
/// batch peak at 32 000 bytes. The node's own gauge is read, since the source queue holds the other
/// half.
#[test]
fn a_binary_beneath_the_executor_reserves_what_it_retains() {
    let (tree, grid, left, right) = binary_tree(BinaryOp::Add, 4_000);
    let schema = evaluated_schema(Arc::clone(&grid));
    let batch = Float64Array::from(vec![1.0; 4_000]);
    let first = evaluated_array_chunk_of(&schema, metric(), 0, batch.slice(0, 2_000), false);
    let second =
        evaluated_array_chunk_of(&schema, metric(), 2_000, batch.slice(2_000, 2_000), true);
    // Two halves of one 4 000-row batch: 32 000 bytes of samples, not twice that.
    let retained = 4_000 * std::mem::size_of::<f64>();
    let descriptors = 4 * 1024;

    let mut execution = executor(&tree, bounded_pool(1 << 22));
    let metrics = metrics_of(&execution);
    execution.push_evaluated(left, first).unwrap();
    execution.push_evaluated(left, second).unwrap();
    // Nothing is queued on the right, so the pull retains both chunks of the left operand and
    // nothing else: the kernel has not run and the node holds what it retains.
    assert!(execution.next_chunk().unwrap().is_none());
    let peak = format!("native.p0.root.{}", NodeMetric::PEAK_RESERVED_BYTES);
    let peak_bytes = gauge(&metrics, &peak);
    assert!(
        peak_bytes >= retained,
        "the binary node reserved {peak_bytes} bytes, less than the {retained} bytes of samples \
         the two retained chunks hold"
    );
    assert!(
        peak_bytes <= retained + descriptors,
        "the binary node reserved {peak_bytes} bytes for {retained} bytes of samples: it charged \
         the shared allocation once per chunk"
    );

    // The right operand matches the label set, so the operation answers every point of the grid.
    execution
        .push_evaluated(right, evaluated_chunk(&schema, 0, vec![2.0; 4_000], true))
        .unwrap();
    assert_eq!(
        addressed(&run(&mut execution)),
        vec![(0, vec![Some(3.0); 4_000])]
    );
}

/// After the input ends, a binary root hands its answer over one chunk per pull, each pull
/// releasing that chunk's charge, and the pool is empty once the last `None` arrives.
#[test]
fn an_ended_input_streams_the_binary_answer_one_chunk_at_a_time() {
    let (tree, grid, left, right) = binary_tree(BinaryOp::Add, 4);
    let schema = evaluated_schema(Arc::clone(&grid));
    let pool = bounded_pool(1 << 22);
    let mut execution = executor(&tree, Arc::clone(&pool));
    execution
        .push_evaluated(left, evaluated_chunk(&schema, 0, vec![1.0; 4], true))
        .unwrap();
    execution
        .push_evaluated(right, evaluated_chunk(&schema, 0, vec![2.0; 4], true))
        .unwrap();
    // The operands are whole now, but the kernel has not run: the caller has not ended the input.
    assert!(execution.next_chunk().unwrap().is_none());

    execution
        .end_of_input()
        .expect("a closed input with two whole operands ends cleanly");
    // Ending the input runs the kernel; the answer stays charged in the node until it is pulled.
    let mut chunks = Vec::new();
    while let Some(chunk) = execution.next_chunk().unwrap() {
        chunks.push(chunk);
    }
    assert_eq!(addressed(&chunks), vec![(0, vec![Some(3.0); 4])]);
    // The last pull closed the execution and returned everything it reserved.
    assert_eq!(execution.state().reserved_bytes(), 0);
    assert_eq!(pool.reserved(), 0);
    // A finished execution is not pulled again.
    let again = execution.next_chunk().unwrap_err();
    assert!(again.to_string().contains("already finished"), "{again}");
}

/// Ending the input flushes a collecting window below a binary node before the binary computes;
/// computing over the still-empty operand would answer nothing.
#[test]
fn a_binary_reads_an_operand_a_collecting_window_flushes() {
    let grid = grid(0, 60_000, 1);
    let schema = evaluated_schema(Arc::clone(&grid));
    // The left operand is a window over a map: the map rewrites the label set, so the window
    // collects its input and answers at the end of it. The right operand is a plain source.
    let root = binary_of(
        window_with(
            map(evaluated_input(Arc::clone(&grid)), vec![MathOp::Abs]),
            RangeFunction::LastOverTime,
            60_000,
            Some(Arc::clone(&grid)),
            Arc::clone(&grid),
        ),
        evaluated_input(Arc::clone(&grid)),
        binary_matching(BinaryOp::Add),
    );
    let tree = NativeTree::try_new(root).expect("the shape is legal");
    let mut execution = executor(&tree, pool());
    // One point on each side, in one window: the left is -1, which `abs` makes 1, and the right is
    // 10, so the sum is 11.
    execution
        .push_evaluated(
            InputId::new(0),
            evaluated_chunk_of(&schema, metric(), 0, vec![Some(-1.0)], true),
        )
        .unwrap();
    execution
        .push_evaluated(
            InputId::new(1),
            evaluated_chunk_of(&schema, metric(), 0, vec![Some(10.0)], true),
        )
        .unwrap();

    assert_eq!(
        decided(&run(&mut execution)),
        vec![(0, Some(11.0))],
        "the binary node computed before the window below it answered"
    );
}

/// The chunks of one series are assembled into one kernel candidate: ten thousand one-point chunks
/// visit as many pairs as the whole series does.
#[test]
fn a_series_of_many_chunks_is_one_candidate_for_the_kernel() {
    let points = 10_000usize;
    let (tree, grid, left, right) = binary_tree(BinaryOp::Add, points as u64);
    let schema = evaluated_schema(grid);
    let batch = Float64Array::from((0..points).map(|point| point as f64).collect::<Vec<_>>());
    // One point per chunk, and only the last of them closes the series: the boundaries of the
    // delivery say nothing about the series it carries.
    let per_point: Vec<EvaluatedChunk> = (0..points)
        .map(|position| {
            evaluated_array_chunk_of(
                &schema,
                metric(),
                position,
                batch.slice(position, 1),
                position + 1 == points,
            )
        })
        .collect();

    reset_visited_pairs();
    let mut split = executor(&tree, bounded_pool(1 << 26));
    for (position, chunk) in per_point.iter().enumerate() {
        split.push_evaluated(left, chunk.clone()).unwrap();
        split.push_evaluated(right, chunk.clone()).unwrap();
        assert!(
            split.next_chunk().unwrap().is_none(),
            "the binary node answered at position {position} before its input ended"
        );
    }
    let split = split.finish().unwrap();
    assert_eq!(
        visited_pairs(),
        1,
        "the chunks of one series were paired instead of the one series they make up"
    );
    assert_eq!(split.len(), 1, "one matched label set answers one chunk");

    reset_visited_pairs();
    let mut whole = executor(&tree, bounded_pool(1 << 26));
    let chunk = evaluated_array_chunk_of(&schema, metric(), 0, batch.clone(), true);
    whole.push_evaluated(left, chunk.clone()).unwrap();
    whole.push_evaluated(right, chunk).unwrap();
    assert!(whole.next_chunk().unwrap().is_none());
    let whole = whole.finish().unwrap();
    assert_eq!(
        visited_pairs(),
        1,
        "a series delivered whole is one candidate as well"
    );
    assert_eq!(whole.len(), 1, "one matched label set answers one chunk");

    assert_eq!(
        decided(&split),
        decided(&whole),
        "the delivery of a series changed the result"
    );
    let expected: Vec<(usize, Option<f64>)> = (0..points)
        .map(|position| (position, Some(2.0 * position as f64)))
        .collect();
    assert_eq!(decided(&split), expected);
}

/// A pool one byte short of the operand assembly refuses it, and the node keeps only what it
/// retained.
#[test]
fn an_assembly_bound_covers_the_capacity_its_flatten_grows_to() {
    let (segments, chunks) = (1025usize, 2usize);
    let grid = grid(0, 60_000, segments as u64);
    let schema = evaluated_schema(Arc::clone(&grid));
    // One table every segment indexes into, so the assembly has one allocation to share.
    let mut builder = HistogramBatchBuilder::new();
    for _ in 0..segments {
        push_histogram(&mut builder, 4);
    }
    let table = builder.finish().unwrap();
    let one = |index: usize| {
        let index = u32::try_from(index).unwrap();
        Samples::try_from_histogram(UInt32Array::from(vec![Some(index)]), Arc::clone(&table))
            .unwrap()
    };
    // The first chunk's field is itself chunked -- 1024 one-sample segments -- and the second holds
    // one, so the two chunks of the one logical series hold 1025 segments in all.
    let nested = Samples::try_from_chunks((0..1024).map(one).collect::<Vec<_>>()).unwrap();
    assert_eq!(
        nested.segments().len(),
        1024,
        "the first field is not nested"
    );
    let chunk_of = |start: usize, len: usize, samples: Samples, is_last: bool| {
        EvaluatedChunk::try_new(
            Series {
                metric: metric(),
                time: TimeAxis::Grid(GridRange::try_new(Arc::clone(&grid), start, len).unwrap()),
                fields: SeriesFields::one(samples),
            },
            is_last,
        )
        .unwrap()
    };
    let first = chunk_of(0, 1024, nested, false);
    let second = chunk_of(1024, 1, one(1024), true);

    // What the flatten the assembly runs holds at its peak, measured with the operations it makes:
    // a chunked field contributes its segments and a dense one contributes itself.
    let mut flat: Vec<Samples> = Vec::new();
    for chunk in [&first, &second] {
        let field = &chunk.series.fields.as_slice()[0];
        if field.segments().len() > 1 {
            flat.extend(field.segments().iter().cloned());
        } else {
            flat.push(field.clone());
        }
    }
    // The `Arc<[Samples]>` holds one slot per descriptor while the vector they were copied out of is
    // still alive, so the peak is that vector's capacity plus the descriptors it held.
    let peak = flat.capacity() + flat.len();
    assert_eq!(
        flat.len(),
        segments,
        "the flatten did not meet every segment"
    );
    assert!(
        flat.capacity() > flat.len(),
        "the flatten grew to no more than its descriptors, so this shape proves nothing"
    );
    // The bound the assembly is reserved for: one descriptor per chunk per field, three per segment,
    // and the four slots a first push allocates.
    let allowed = chunks + 3 * segments + 4;
    assert!(
        peak <= allowed,
        "the flatten of {segments} segments in {chunks} chunks holds {peak} slots at its peak, past \
         the {allowed} the assembly bound allows"
    );

    let pool = pool();
    let (mut state, mut binary) = binary_runtime(&pool, &schema);
    for chunk in [first, second.clone()] {
        state
            .retain_binary(&mut binary, Side::Left, NativeChunk::Evaluated(chunk))
            .unwrap();
    }
    state
        .retain_binary(&mut binary, Side::Right, NativeChunk::Evaluated(second))
        .unwrap();
    let assembly = binary.assembly_bytes().unwrap();
    assert!(
        peak * std::mem::size_of::<Samples>() <= assembly,
        "the {assembly} bytes reserved for the assembly do not cover the {peak} slots its flatten \
         holds"
    );

    // The assembled series keeps the segments and the one table they index into.
    let assembled = binary.assemble().unwrap();
    assert_eq!(assembled[0].len(), 1, "one closed series is one series");
    assert_eq!(assembled[0][0].time.len(), segments);
    let field = &assembled[0][0].fields.as_slice()[0];
    assert_eq!(field.segments().len(), segments);
    for segment in field.segments() {
        let Some(DenseSamplesRef::Histogram(histograms)) = segment.dense() else {
            panic!("a histogram chunk assembles into histogram segments");
        };
        assert!(
            Arc::ptr_eq(histograms.batch(), &table),
            "the assembly copied the histogram table instead of sharing it"
        );
    }
    let built = EvaluatedChunk::try_new(assembled[0][0].clone(), true).unwrap();
    assert_eq!(histogram_counts(&built), vec![4.0; segments]);
}

#[test]
fn an_assembly_the_pool_cannot_hold_is_refused_before_it_allocates() {
    let grid = grid(0, 60_000, 2);
    let schema = evaluated_schema(Arc::clone(&grid));
    let left = evaluated_chunk(&schema, 0, vec![1.0, 2.0], true);
    let right = evaluated_chunk(&schema, 0, vec![10.0, 20.0], true);
    let (retained, assembly) = binary_charge(&schema, &left, &right);
    assert!(
        assembly > 0,
        "assembling the operands into series is not charged for"
    );

    // One byte short of the assembly: the assembly is refused rather than run over the budget.
    let pool = bounded_pool(retained + assembly - 1);
    let (mut state, mut binary) = binary_runtime(&pool, &schema);
    state
        .retain_binary(
            &mut binary,
            Side::Left,
            NativeChunk::Evaluated(left.clone()),
        )
        .unwrap();
    state
        .retain_binary(
            &mut binary,
            Side::Right,
            NativeChunk::Evaluated(right.clone()),
        )
        .unwrap();
    assert_eq!(state.buffer.reservation.size(), retained);
    let error = state.compute_binary(&mut binary).unwrap_err();
    assert!(
        is_resources_exhausted(&error),
        "the assembly was not reserved before it allocated: {error}"
    );
    // The assembly never ran, so its charge is gone: what the node holds is what it retained, and
    // the pool holds no more than that while the runtime is still alive.
    assert_eq!(state.buffer.reservation.size(), retained);
    assert_eq!(pool.reserved(), retained);
    assert_eq!(
        binary.retained_bytes(),
        retained,
        "the refused assembly changed what the operand retains"
    );

    // The figure covers the assembly itself: with exactly that much more, the series are built and
    // hold the rows the chunks carried.
    let pool = bounded_pool(retained + assembly);
    let (mut state, mut binary) = binary_runtime(&pool, &schema);
    state
        .retain_binary(&mut binary, Side::Left, NativeChunk::Evaluated(left))
        .unwrap();
    state
        .retain_binary(&mut binary, Side::Right, NativeChunk::Evaluated(right))
        .unwrap();
    let assembled = binary.assemble().unwrap();
    assert_eq!(assembled[0].len(), 1, "one closed series is one series");
    assert_eq!(assembled[1].len(), 1, "one closed series is one series");
    let built = EvaluatedChunk::try_new(assembled[0][0].clone(), true).unwrap();
    assert_eq!(sample_values(&built), vec![Some(1.0), Some(2.0)]);
}

/// A mixed histogram/float operand in two sparse chunks assembles into one series that keeps its
/// hole and shares the chunks' table and float buffers.
#[test]
fn a_mixed_nested_operand_assembles_into_one_series_with_its_holes() {
    let grid = grid(0, 60_000, 4);
    let schema = Arc::new(SeriesSchema {
        fields: field_count(2),
        eval_grid: Some(Arc::clone(&grid)),
    });
    // One table both chunks index into.
    let mut builder = HistogramBatchBuilder::new();
    for _ in 0..2 {
        push_histogram(&mut builder, 4);
    }
    let table = builder.finish().unwrap();
    let chunk_of = |spans: &[(usize, usize)],
                    indices: Vec<Option<u32>>,
                    floats: Vec<Option<f64>>,
                    is_last: bool| {
        let histograms =
            Samples::try_from_histogram(UInt32Array::from(indices), Arc::clone(&table)).unwrap();
        let time = TimeAxis::from_grid_spans(
            Arc::clone(&grid),
            spans
                .iter()
                .map(|&(start, len)| GridSpan::new(start, len))
                .collect(),
        )
        .unwrap();
        EvaluatedChunk::try_new(
            Series {
                metric: metric(),
                time,
                fields: SeriesFields::try_from_vec(vec![
                    histograms,
                    Samples::from_float(Float64Array::from(floats)),
                ])
                .unwrap(),
            },
            is_last,
        )
        .unwrap()
    };
    let (left_a, left_b) = (
        chunk_of(
            &[(0, 1), (2, 1)],
            vec![Some(0), Some(0)],
            vec![Some(1.0), None],
            false,
        ),
        chunk_of(&[(3, 1)], vec![Some(1)], vec![Some(4.0)], true),
    );
    let (right_a, right_b) = (
        chunk_of(
            &[(0, 1), (2, 1)],
            vec![Some(1), Some(1)],
            vec![Some(10.0), Some(30.0)],
            false,
        ),
        chunk_of(&[(3, 1)], vec![Some(0)], vec![Some(40.0)], true),
    );

    // The two chunks are collected into the one series the kernel matches.
    let pool = pool();
    let (mut state, mut binary) = binary_runtime(&pool, &schema);
    for chunk in [&left_a, &left_b] {
        state
            .retain_binary(
                &mut binary,
                Side::Left,
                NativeChunk::Evaluated(chunk.clone()),
            )
            .unwrap();
    }
    let assembled = binary.assemble().unwrap();
    assert_eq!(
        assembled[0].len(),
        1,
        "two chunks of one series are not one series"
    );
    let series = &assembled[0][0];
    assert_eq!(series.time.len(), 3);
    assert_eq!(series.time.first_position(), Some(0));
    assert_eq!(series.time.last_position(), Some(3));
    assert_eq!(
        series.time.runs().count(),
        3,
        "the assembly filled the hole neither chunk decided"
    );
    let histograms = &series.fields.as_slice()[0];
    assert_eq!(
        histograms.segments().len(),
        2,
        "the chunks' histograms were not collected"
    );
    for segment in histograms.segments() {
        let Some(DenseSamplesRef::Histogram(samples)) = segment.dense() else {
            panic!("a histogram chunk assembles into histogram segments");
        };
        assert!(
            Arc::ptr_eq(samples.batch(), &table),
            "the assembly copied a histogram table instead of sharing it"
        );
    }
    let floats = &series.fields.as_slice()[1];
    assert_eq!(
        floats.segments().len(),
        2,
        "the chunks' floats were not collected"
    );
    for (segment, chunk) in floats.segments().iter().zip([&left_a, &left_b]) {
        let (Some(DenseSamplesRef::Float(values)), Some(DenseSamplesRef::Float(source))) =
            (segment.dense(), chunk.series.fields.as_slice()[1].dense())
        else {
            panic!("a float chunk assembles into float segments");
        };
        assert_eq!(
            values.values().inner().data_ptr(),
            source.values().inner().data_ptr(),
            "the assembly copied floats instead of sharing the buffer they are slices of"
        );
    }

    // The kernel reads the assembled series, over the two fields and the positions it holds.
    let root = binary_of(
        evaluated_input_of(2, Arc::clone(&grid)),
        evaluated_input_of(2, Arc::clone(&grid)),
        binary_matching(BinaryOp::Add),
    );
    let tree = NativeTree::try_new(root).unwrap();
    let (left, right) = (InputId::new(0), InputId::new(1));
    let mut execution = executor(&tree, Arc::clone(&pool));
    for chunk in [left_a, left_b] {
        execution.push_evaluated(left, chunk).unwrap();
    }
    for chunk in [right_a, right_b] {
        execution.push_evaluated(right, chunk).unwrap();
    }
    let out = run(&mut execution);
    assert_eq!(out.len(), 1, "one matched label set answers one chunk");
    assert_eq!(
        field_values(&out[0], 1),
        vec![Some(11.0), None, Some(44.0)],
        "the floats of the two chunks are not added at the positions they hold"
    );
    assert_eq!(
        histogram_counts(&out[0]),
        vec![8.0, 8.0, 8.0],
        "the histograms of the two chunks are not added at the positions they hold"
    );
}

/// A queued chunk has to name an input the tree has.
#[test]
fn a_queued_chunk_names_an_input_the_tree_has() {
    let (tree, grid, evaluated, _right) = binary_tree(BinaryOp::Add, 2);
    let schema = evaluated_schema(grid);
    let chunk = evaluated_chunk(&schema, 0, vec![1.0, 2.0], true);

    // Two leaves are indexed 0 and 1, so id 2 names nothing.
    let mut missing = executor(&tree, pool());
    let error = missing.push_evaluated(InputId::new(2), chunk).unwrap_err();
    assert!(
        error.to_string().contains("has 2 inputs, and no input 2"),
        "{error}"
    );

    // An input bound to evaluated samples refuses raw ones, naming the input it was queued at.
    let mut fresh = executor(&tree, pool());
    let error = fresh
        .push_raw(evaluated, raw_chunk(&raw_schema(), &[0], &[1.0], true))
        .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("is bound to an evaluated series"),
        "{error}"
    );
}

/// A map above a binary, and a window above a binary, pull its result through their own loops.
#[test]
fn a_binary_beneath_a_map_and_a_window_is_pulled_recursively() {
    // A map over the binary result: the subtraction is mapped to its magnitude.
    let inner_grid = grid(0, 60_000, 2);
    let schema = evaluated_schema(Arc::clone(&inner_grid));
    // The raw sources are the only leaves, one per operand: counted left to right, the left
    // subtree's is input 0 and the right subtree's input 1, whatever sits above them.
    let (left, right) = (InputId::new(0), InputId::new(1));
    let root = binary_of(
        evaluated_input_of(1, Arc::clone(&inner_grid)),
        evaluated_input_of(1, Arc::clone(&inner_grid)),
        binary_matching(BinaryOp::Sub),
    );
    let mapped = NativeTree::try_new(map(root, vec![MathOp::Abs])).unwrap();
    let mut execution = executor(&mapped, pool());
    execution
        .push_evaluated(left, evaluated_chunk(&schema, 0, vec![1.0, 2.0], true))
        .unwrap();
    execution
        .push_evaluated(right, evaluated_chunk(&schema, 0, vec![4.0, 5.0], true))
        .unwrap();
    assert_eq!(
        decided(&run(&mut execution)),
        vec![(0, Some(3.0)), (1, Some(3.0))]
    );

    // A window over the binary result, evaluated on its own outer grid.
    let outer = grid(0, 60_000, 2);
    let root = binary_of(
        evaluated_input_of(1, Arc::clone(&inner_grid)),
        evaluated_input_of(1, Arc::clone(&inner_grid)),
        binary_matching(BinaryOp::Add),
    );
    let windowed = NativeTree::try_new(window_with(
        root,
        RangeFunction::LastOverTime,
        120_000,
        Some(Arc::clone(&inner_grid)),
        Arc::clone(&outer),
    ))
    .unwrap();
    let mut execution = executor(&windowed, pool());
    execution
        .push_evaluated(left, evaluated_chunk(&schema, 0, vec![1.0, 2.0], true))
        .unwrap();
    execution
        .push_evaluated(right, evaluated_chunk(&schema, 0, vec![10.0, 20.0], true))
        .unwrap();
    // The outer window decides each point from the binary result, on its own grid.
    assert_eq!(
        decided(&run(&mut execution)),
        vec![(0, Some(11.0)), (1, Some(22.0))]
    );
}

/// A binary over two windows reads what each window decided, and over two selections what each
/// selection picked.
#[test]
fn a_binary_over_two_windows_and_selections_is_executed() {
    let inner = grid(0, 60_000, 2);
    let schema = raw_schema();

    let root = binary_of(
        window_with(
            input(),
            RangeFunction::LastOverTime,
            60_000,
            None,
            Arc::clone(&inner),
        ),
        window_with(
            input(),
            RangeFunction::LastOverTime,
            60_000,
            None,
            Arc::clone(&inner),
        ),
        binary_matching(BinaryOp::Add),
    );
    let tree = NativeTree::try_new(root).unwrap();
    let mut execution = executor(&tree, pool());
    for (input, key, values) in [
        (InputId::new(0), b"series-a".as_slice(), [1.0, 2.0]),
        (InputId::new(1), b"series-b".as_slice(), [10.0, 20.0]),
    ] {
        execution
            .push_raw(
                input,
                raw_chunk_of(&schema, key, metric(), &[0, 60_000], &values, true),
            )
            .unwrap();
    }
    assert_eq!(
        decided(&run(&mut execution)),
        vec![(0, Some(11.0)), (1, Some(22.0))]
    );

    // The same two grid points, selected from raw samples on each side.
    let root = binary_of(
        instant(input(), 300_000, 0, Arc::clone(&inner)),
        instant(input(), 300_000, 0, Arc::clone(&inner)),
        binary_matching(BinaryOp::Add),
    );
    let tree = NativeTree::try_new(root).unwrap();
    let mut execution = executor(&tree, pool());
    for (input, key, value) in [
        (InputId::new(0), b"series-a".as_slice(), 1.0),
        (InputId::new(1), b"series-b".as_slice(), 10.0),
    ] {
        execution
            .push_raw(
                input,
                raw_chunk_of(&schema, key, metric(), &[0], &[value], true),
            )
            .unwrap();
    }
    // The one sample of each side is the last at or before both grid points.
    assert_eq!(
        decided(&run(&mut execution)),
        vec![(0, Some(11.0)), (1, Some(11.0))]
    );
}

/// `abs(instant - last_over_time)` against Prometheus' answer: a 1001 ms lookback and a 1000 ms
/// window on a 1000 ms grid read different samples of the two series.
#[test]
fn a_binary_of_a_selection_and_a_window_matches_prometheus() {
    let out = grid(0, 1_000, 4);
    let left = instant(input(), 1_001, 0, Arc::clone(&out));
    let right = window_with(
        input(),
        RangeFunction::LastOverTime,
        1_000,
        None,
        Arc::clone(&out),
    );
    let tree = NativeTree::try_new(map(
        binary_of(left, right, binary_matching(BinaryOp::Sub)),
        vec![MathOp::Abs],
    ))
    .unwrap();
    let schema = raw_schema();
    let mut execution = executor(&tree, pool());
    execution
        .push_raw(
            InputId::new(0),
            raw_chunk_of(
                &schema,
                b"left_raw",
                named_metric("left_raw", "x"),
                &[0, 500, 2_000],
                &[-2.0, -4.0, -8.0],
                true,
            ),
        )
        .unwrap();
    execution
        .push_raw(
            InputId::new(1),
            raw_chunk_of(
                &schema,
                b"right_raw",
                named_metric("right_raw", "x"),
                &[0, 1_000, 2_000, 3_000],
                &[1.0, 3.0, 2.0, 4.0],
                true,
            ),
        )
        .unwrap();
    assert_eq!(
        decided(&run(&mut execution)),
        vec![
            (0, Some(3.0)),
            (1, Some(7.0)),
            (2, Some(10.0)),
            (3, Some(12.0)),
        ]
    );
}

/// An operand chunk of another series arriving while one is open is refused, naming the side and
/// the node.
#[test]
fn a_chunk_of_another_series_on_one_operand_is_refused() {
    let (tree, grid, left, right) = binary_tree(BinaryOp::Add, 4);
    let schema = evaluated_schema(grid);
    let pool = pool();
    let mut execution = executor(&tree, Arc::clone(&pool));
    execution
        .push_evaluated(
            right,
            evaluated_chunk_of(&schema, named_metric("api", "x"), 0, vec![Some(1.0)], false),
        )
        .unwrap();
    // The chunk that arrived while `api` is open names another series.
    execution
        .push_evaluated(left, evaluated_chunk(&schema, 0, vec![1.0], true))
        .unwrap();
    assert!(execution.next_chunk().unwrap().is_none());

    execution
        .push_evaluated(
            right,
            evaluated_chunk_of(&schema, named_metric("db", "x"), 1, vec![Some(2.0)], true),
        )
        .unwrap();
    let error = execution.next_chunk().unwrap_err();
    let message = error.to_string();
    assert!(
        message.contains("the binary node")
            && message.contains("its right operand")
            && message.contains("before"),
        "{message}"
    );
    // The execution stopped rather than handing on the pairs it had, and it holds nothing.
    assert_eq!(pool.reserved(), 0);
    assert_eq!(execution.state().reserved_bytes(), 0);
    assert!(!root_holds(&execution, holds_binary));
    let again = execution.next_chunk().unwrap_err();
    assert!(
        again.to_string().contains("stopped after an earlier error"),
        "{again}"
    );
    // No partial answer surfaced through `finish` either.
    assert!(execution.finish().is_err());
}

/// An operand chunk that starts inside the positions the open series already placed is refused,
/// even when every sample there is missing.
#[test]
fn an_operand_chunk_that_rewinds_is_refused_with_or_without_values() {
    let (tree, grid, left, _right) = binary_tree(BinaryOp::Add, 4);
    let schema = evaluated_schema(grid);
    let pool = pool();
    let mut execution = executor(&tree, Arc::clone(&pool));
    // Two positions that hold no value at all, and a series that did not close on them.
    execution
        .push_evaluated(
            left,
            evaluated_chunk_of(&schema, metric(), 0, vec![None, None], false),
        )
        .unwrap();
    assert!(execution.next_chunk().unwrap().is_none());
    // Position 1 is one of the two the series already placed.
    execution
        .push_evaluated(left, evaluated_chunk(&schema, 1, vec![1.0], true))
        .unwrap();

    let error = execution.next_chunk().unwrap_err();
    let message = error.to_string();
    assert!(
        message.contains("do not continue each other")
            && message.contains("the binary node")
            && message.contains("by its left operand")
            && message.contains("after the series already reached 2"),
        "{message}"
    );
    assert_eq!(pool.reserved(), 0);
    assert!(!root_holds(&execution, holds_binary));
}

/// A chunk that does not match its operand's bound layout is refused before the kernel.
#[test]
fn a_chunk_that_does_not_match_its_operand_is_refused_before_the_kernel() {
    let (tree, out_grid, left, _right) = binary_tree(BinaryOp::Add, 4);
    let pool = pool();
    // What each operand of `binary_tree` is bound to: one float field on the tree's own grid.
    let schema = evaluated_schema(Arc::clone(&out_grid));
    let two_fields = Arc::new(SeriesSchema {
        fields: field_count(2),
        eval_grid: Some(Arc::clone(&out_grid)),
    });
    let elsewhere = grid(1, 60_000, 4);

    let cases: Vec<(&str, EvaluatedChunk)> = vec![
        (
            // An axis on another grid: one step from the one the operand is bound to.
            "the other grid",
            evaluated_on(
                &evaluated_schema(Arc::clone(&elsewhere)),
                metric(),
                0,
                2,
                vec![vec![Some(1.0), Some(2.0)]],
                true,
            ),
        ),
        (
            // Two fields where the operand is bound to one.
            "the field count",
            evaluated_on(
                &two_fields,
                metric(),
                0,
                2,
                vec![vec![Some(1.0), Some(2.0)], vec![Some(3.0), Some(4.0)]],
                true,
            ),
        ),
        (
            // Two rows of axis, one sample of the one field.
            "the field length",
            evaluated_on(&schema, metric(), 0, 2, vec![vec![Some(1.0)]], true),
        ),
    ];
    for (case, chunk) in cases {
        let mut execution = executor(&tree, Arc::clone(&pool));
        execution.push_evaluated(left, chunk).unwrap();
        let error = execution.next_chunk().unwrap_err();
        assert!(
            error.to_string().contains("rejected its left operand"),
            "{case}: {error}"
        );
        assert_eq!(
            pool.reserved(),
            0,
            "{case}: the refused chunk is still held"
        );
        assert_eq!(execution.state().reserved_bytes(), 0, "{case}");
        assert!(!root_holds(&execution, holds_binary), "{case}");
    }
}

/// [`SeriesFields`] refuses an empty field list, so no chunk reaches the validator with zero
/// fields.
#[test]
fn a_series_cannot_carry_no_fields() {
    let error =
        SeriesFields::try_from_vec(Vec::new()).expect_err("a series with no field was accepted");
    assert!(error.to_string().contains("must not be empty"), "{error}");
    // The one-field and many-field shapes a chunk can have are not empty either.
    let one = SeriesFields::one(Samples::from_float(Float64Array::from(vec![1.0])));
    assert!(!one.is_empty());
    assert_eq!(one.len(), 1);
}

/// A binary node whose inputs end without a chunk on either side answers nothing and holds nothing.
#[test]
fn an_absent_operand_yields_no_series() {
    let (tree, grid, _left, right) = binary_tree(BinaryOp::Add, 2);
    let schema = evaluated_schema(grid);
    let pool = pool();

    // Neither side queued a chunk.
    let mut empty = executor(&tree, Arc::clone(&pool));
    assert!(empty.finish().unwrap().is_empty());
    assert_eq!(pool.reserved(), 0);
    assert!(!root_holds(&empty, holds_binary));

    // Only the right side ran, and it closed: nothing matches a series that is not there.
    let mut one_side = executor(&tree, Arc::clone(&pool));
    one_side
        .push_evaluated(right, evaluated_chunk(&schema, 0, vec![1.0, 2.0], true))
        .unwrap();
    assert!(one_side.finish().unwrap().is_empty());
    assert_eq!(pool.reserved(), 0);
    assert!(!root_holds(&one_side, holds_binary));
}

/// A binary node counts the series it closes on its output, and does not count an operand chunk
/// that already closed its input series.
#[test]
fn a_binary_counts_each_closed_result_once() {
    let (tree, grid, left, right) = binary_tree(BinaryOp::Add, 2);
    let schema = evaluated_schema(grid);
    let mut execution = executor(&tree, pool());
    let metrics = metrics_of(&execution);
    execution
        .push_evaluated(left, evaluated_chunk(&schema, 0, vec![1.0, 2.0], true))
        .unwrap();
    execution
        .push_evaluated(right, evaluated_chunk(&schema, 0, vec![10.0, 20.0], true))
        .unwrap();
    let out = run(&mut execution);
    assert_eq!(out.len(), 1);
    assert!(out[0].is_last, "a result series is handed over closed");
    // One matched result closed, not one per operand chunk and not one per handover of the result.
    assert_eq!(count(&metrics, "root", NodeMetric::COMPLETED_SERIES), 1);
    assert_eq!(count(&metrics, "root", NodeMetric::INPUT_BATCHES), 2);
    assert_eq!(count(&metrics, "root", NodeMetric::OUTPUT_BATCHES), 1);
}

/// A legitimate empty result over a wide operand finishes in a 4 MiB pool and holds nothing after.
///
/// A match group of one member collects no points in the duplicate scan, so charging a point per
/// row of an operand reserves memory the kernel never allocates.
#[test]
fn an_empty_result_of_a_wide_operand_fits_its_pool() {
    let points = 10_000;
    let (tree, grid, left, right) = binary_tree(BinaryOp::Add, points as u64);
    let schema = evaluated_schema(grid);
    let pool = bounded_pool(4 << 20);
    let mut execution = executor(&tree, Arc::clone(&pool));
    let series = |job: &str| pod_metric("requests", job, "p");
    execution
        .push_evaluated(
            left,
            evaluated_chunk_of(&schema, series("left"), 0, vec![Some(1.0); points], true),
        )
        .unwrap();
    assert!(execution.next_chunk().unwrap().is_none());
    for index in 0..32 {
        execution
            .push_evaluated(
                right,
                evaluated_chunk_of(
                    &schema,
                    series(&format!("r{index:02}")),
                    0,
                    vec![Some(2.0); points],
                    true,
                ),
            )
            .unwrap();
        assert!(execution.next_chunk().unwrap().is_none());
    }

    let finished = execution.finish();
    assert!(
        finished.is_ok(),
        "an empty result over {points} points does not fit a 4 MiB pool: {:?}",
        finished.as_ref().err()
    );
    assert!(
        finished.unwrap().is_empty(),
        "nothing matches, so nothing is answered"
    );
    assert_eq!(pool.reserved(), 0);
    assert_eq!(execution.state().reserved_bytes(), 0);
}

/// A legitimate wide query finishes in a 32 MiB pool, keeping every field's sum and nothing else.
///
/// A thousand points pair all sixty-four fields of both operands, so the workspace is the rows
/// filed and the tables beside them, not a figure far past either.
#[test]
fn a_dense_wide_result_fits_a_32_mib_pool() {
    let (points, width) = (1_000usize, 64usize);
    let grid = grid(0, 60_000, points as u64);
    let (left_node, right_node) = (
        evaluated_input_of(width, Arc::clone(&grid)),
        evaluated_input_of(width, Arc::clone(&grid)),
    );
    let schema = left_node
        .output
        .samples()
        .expect("a source of evaluated samples")
        .clone();
    let root = binary_of(left_node, right_node, binary_matching(BinaryOp::Add));
    let tree = NativeTree::try_new(root).unwrap();
    let pool = bounded_pool(32 << 20);
    let mut execution = executor(&tree, Arc::clone(&pool));
    let columns = |value: f64| -> Vec<Vec<Option<f64>>> {
        (0..width).map(|_| vec![Some(value); points]).collect()
    };
    let (left, right) = (InputId::new(0), InputId::new(1));
    execution
        .push_evaluated(
            left,
            evaluated_columns(&schema, metric(), 0, columns(1.0), true),
        )
        .unwrap();
    execution
        .push_evaluated(
            right,
            evaluated_columns(&schema, metric(), 0, columns(2.0), true),
        )
        .unwrap();
    assert!(execution.next_chunk().unwrap().is_none());

    let finished = execution.finish();
    assert!(
        finished.is_ok(),
        "{width} fields over {points} points do not fit a 32 MiB pool: {:?}",
        finished.as_ref().err()
    );
    let out = finished.unwrap();
    assert_eq!(out.len(), 1, "one matched label set answers one chunk");
    let chunk = &out[0];
    assert!(chunk.is_last, "a result series is handed over closed");
    assert_eq!(chunk.series.time.len(), points);
    assert_eq!(series_start(chunk), 0);
    assert_eq!(chunk.series.fields.len(), width);
    for field in 0..width {
        assert_eq!(
            field_values(chunk, field),
            vec![Some(3.0); points],
            "field {field}"
        );
    }
    assert_eq!(pool.reserved(), 0);
    assert_eq!(execution.state().reserved_bytes(), 0);
}

/// An all-missing match group of two right series finishes in a 4 MiB pool and answers nothing.
///
/// No member carries a sample, so the duplicate scan needs no point buffer.
#[test]
fn an_all_missing_match_group_fits_its_pool() {
    let points = 100_000;
    let (tree, grid, left, right) = binary_tree(BinaryOp::Add, points as u64);
    let schema = evaluated_schema(grid);
    let pool = bounded_pool(4 << 20);
    let mut execution = executor(&tree, Arc::clone(&pool));
    execution
        .push_evaluated(
            left,
            evaluated_chunk_of(&schema, metric(), 0, vec![Some(1.0); points], true),
        )
        .unwrap();
    assert!(execution.next_chunk().unwrap().is_none());
    // Both right chunks close the one label set, so its match group has two members.
    for _ in 0..2 {
        execution
            .push_evaluated(
                right,
                evaluated_chunk_of(&schema, metric(), 0, vec![None; points], true),
            )
            .unwrap();
        assert!(execution.next_chunk().unwrap().is_none());
    }

    let finished = execution.finish();
    assert!(
        finished.is_ok(),
        "an all-missing match group over {points} points does not fit a 4 MiB pool: {:?}",
        finished.as_ref().err()
    );
    assert!(
        finished.unwrap().is_empty(),
        "no point holds a value on both sides, so nothing is answered"
    );
    assert_eq!(pool.reserved(), 0);
    assert_eq!(execution.state().reserved_bytes(), 0);
}

// ---------------------------------------------------------------------------
// Set operations, driven through `NativeExecutor`.
// ---------------------------------------------------------------------------

/// A set node over `left` and `right`, bound the way the compiler binds one: the left side's fields
/// on the grid both operands share.
fn set_of(left: NativeNode, right: NativeNode, op: SetOp, labels: MatchingLabels) -> NativeNode {
    let output = left.output.clone();
    NativeNode {
        expr: NativeExpr::Set {
            left: Box::new(left),
            right: Box::new(right),
            op: BoundSetOp { op, labels },
        },
        output,
    }
}

/// Every series a chunk stream holds, by its rendered label set with the metric name first.
fn decided_by_label_set(chunks: &[EvaluatedChunk]) -> Vec<(String, Decided)> {
    let mut series: Vec<(String, Decided)> = chunks
        .iter()
        .map(|chunk| {
            let metric = &chunk.series.metric;
            let labels = metric
                .name()
                .into_iter()
                .map(|name| format!("__name__={name}"))
                .chain(
                    metric
                        .tags()
                        .iter()
                        .map(|tag| format!("{}={}", tag.name, tag.value)),
                )
                .collect::<Vec<_>>()
                .join(",");
            (labels, decided(std::slice::from_ref(chunk)))
        })
        .collect();
    series.sort_by(|a, b| a.0.cmp(&b.0));
    series
}

/// Each operator matches per grid point, by the labels it was bound with, and hands samples on with
/// the labels of the side they came from.
///
/// `l{job="a"}` holds every point and `l{job="b"}` only the last two; `r{job="a"}` holds the middle
/// two and `r{job="b"}` every point. The pods differ on every pair, so the default matching pairs
/// nothing, while `on(job)` and `ignoring(pod)` pair by job alone.
#[test]
fn set_operators_match_by_their_labels_at_each_point() {
    let grid = grid(0, 60_000, 4);
    let schema = evaluated_schema(Arc::clone(&grid));
    let left = [
        (pod_metric("l", "a", "x"), 0, vec![1.0, 2.0, 3.0, 4.0]),
        (pod_metric("l", "b", "y"), 2, vec![7.0, 8.0]),
    ];
    let right = [
        (pod_metric("r", "a", "z"), 1, vec![10.0, 20.0]),
        (pod_metric("r", "b", "w"), 0, vec![30.0, 40.0, 50.0, 60.0]),
    ];
    let on_job = || MatchingLabels::On(vec!["job".into()]);
    let la = "__name__=l,job=a,pod=x".to_string();
    let lb = "__name__=l,job=b,pod=y".to_string();
    let rb = "__name__=r,job=b,pod=w".to_string();
    for (op, labels, expected) in [
        (
            SetOp::And,
            on_job(),
            vec![
                (la.clone(), vec![(1, Some(2.0)), (2, Some(3.0))]),
                (lb.clone(), vec![(2, Some(7.0)), (3, Some(8.0))]),
            ],
        ),
        (SetOp::And, MatchingLabels::Ignoring(Vec::new()), vec![]),
        (
            SetOp::Unless,
            MatchingLabels::Ignoring(vec!["pod".into()]),
            vec![(la.clone(), vec![(0, Some(1.0)), (3, Some(4.0))])],
        ),
        // `r{job="a"}` finds the left side's job at each of its points and is dropped; `r{job="b"}`
        // fills the two points where the left side has no `job="b"`, under its own labels.
        (
            SetOp::Or,
            on_job(),
            vec![
                (
                    la.clone(),
                    vec![
                        (0, Some(1.0)),
                        (1, Some(2.0)),
                        (2, Some(3.0)),
                        (3, Some(4.0)),
                    ],
                ),
                (lb.clone(), vec![(2, Some(7.0)), (3, Some(8.0))]),
                (rb.clone(), vec![(0, Some(30.0)), (1, Some(40.0))]),
            ],
        ),
    ] {
        let tree = NativeTree::try_new(set_of(
            evaluated_input_with_source_index(Arc::clone(&grid), 0),
            evaluated_input_with_source_index(Arc::clone(&grid), 1),
            op,
            labels.clone(),
        ))
        .unwrap();
        let mut execution = executor(&tree, pool());
        for (source, side) in [(0, &left), (1, &right)] {
            let id = execution.state().input_ids(source).next().unwrap();
            for (metric, start, values) in side.iter() {
                execution
                    .push_evaluated(
                        id,
                        evaluated_chunk_of(
                            &schema,
                            metric.clone(),
                            *start,
                            values.iter().copied().map(Some).collect(),
                            true,
                        ),
                    )
                    .unwrap();
            }
        }
        assert_eq!(
            decided_by_label_set(&run(&mut execution)),
            expected,
            "{op:?} {labels:?}"
        );
        assert_eq!(execution.state().reserved_bytes(), 0, "{op:?} {labels:?}");
    }
}

/// The rows a set operation keeps are reserved from the pool like a binary operation's workspace:
/// a pool that holds both operands, their assembly and the kept output, but not the rows the kernel
/// files and merges on the way, refuses the operation and gets back what the node held.
#[test]
fn an_oversized_set_workspace_is_refused_by_the_pool() {
    let points = 10_000;
    let grid = grid(0, 60_000, points);
    let schema = evaluated_schema(Arc::clone(&grid));
    let operand = || evaluated_chunk(&schema, 0, vec![1.0; points as usize], true);
    let (retained, assembly) = binary_charge(&schema, &operand(), &operand());
    // Room for a copy of the one-field output on top of what the node holds before the kernel runs,
    // which is far less than the rows `and` files for every point and the merge reads them into.
    let pool = bounded_pool(retained + assembly + 2 * points as usize * 9);
    let tree = NativeTree::try_new(set_of(
        evaluated_input_with_source_index(Arc::clone(&grid), 0),
        evaluated_input_with_source_index(Arc::clone(&grid), 1),
        SetOp::And,
        MatchingLabels::Ignoring(Vec::new()),
    ))
    .unwrap();
    let mut execution = executor(&tree, Arc::clone(&pool));
    for source in [0, 1] {
        let id = execution.state().input_ids(source).next().unwrap();
        execution.push_evaluated(id, operand()).unwrap();
    }
    let error = execution.finish().unwrap_err();
    assert!(
        matches!(error.find_root(), DataFusionError::ResourcesExhausted(_)),
        "the set workspace was not refused by the pool: {error}"
    );
    assert_eq!(pool.reserved(), 0);
    assert_eq!(execution.state().reserved_bytes(), 0);
    assert!(!root_holds(&execution, holds_binary));
}

/// The results a set node queues are held with their labels until each is handed on: a result's
/// label set is owned by the queued chunk, so a queue of long-labelled one-point results is mostly
/// labels, and the reservation drops to zero once the queue is drained or the execution dropped.
#[test]
fn queued_set_results_hold_their_labels_until_handed_on() {
    const SERIES: usize = 64;
    const LABEL: usize = 4_096;
    let grid = grid(0, 60_000, 1);
    let schema = evaluated_schema(Arc::clone(&grid));
    let tree = NativeTree::try_new(set_of(
        evaluated_input_with_source_index(Arc::clone(&grid), 0),
        evaluated_input_with_source_index(Arc::clone(&grid), 1),
        SetOp::And,
        MatchingLabels::On(Vec::new()),
    ))
    .unwrap();
    let start = |pool: &Arc<dyn MemoryPool>| {
        let mut execution = executor(&tree, Arc::clone(pool));
        match &execution.state().live.as_ref().unwrap().root.op {
            RuntimeOp::Binary { state, .. } => assert_eq!(
                state.buffer.reservation.consumer().name(),
                "native.set at root"
            ),
            _ => panic!("expected set binary runtime"),
        }
        let (left, right) = (
            execution.state().input_ids(0).next().unwrap(),
            execution.state().input_ids(1).next().unwrap(),
        );
        for index in 0..SERIES {
            let metric = pod_metric("l", &format!("{index:0>LABEL$}"), "x");
            execution
                .push_evaluated(
                    left,
                    evaluated_chunk_of(&schema, metric, 0, vec![Some(1.0)], true),
                )
                .unwrap();
        }
        execution
            .push_evaluated(
                right,
                evaluated_chunk_of(&schema, pod_metric("r", "a", "y"), 0, vec![Some(2.0)], true),
            )
            .unwrap();
        execution.end_of_input().unwrap();
        // The first pull runs the kernel and hands one result on; the rest stay queued.
        assert!(execution.next_chunk().unwrap().is_some());
        execution
    };

    let drained = pool();
    let mut execution = start(&drained);
    assert!(
        drained.reserved() >= (SERIES - 1) * LABEL,
        "{} bytes held for {} queued results of {LABEL}-byte labels",
        drained.reserved(),
        SERIES - 1
    );
    let mut handed_on = 1;
    while execution.next_chunk().unwrap().is_some() {
        handed_on += 1;
    }
    assert_eq!(handed_on, SERIES);
    assert_eq!(drained.reserved(), 0);

    let dropped = pool();
    drop(start(&dropped));
    assert_eq!(dropped.reserved(), 0);
}

// ---------------------------------------------------------------------------
// `info`, driven through `NativeExecutor`.
// ---------------------------------------------------------------------------

/// `name` with `labels`.
fn labelled(name: &str, labels: &[(&str, &str)]) -> SeriesLabels {
    SeriesLabels::try_new(
        Some(name.into()),
        labels
            .iter()
            .map(|(name, value)| Label {
                name: (*name).into(),
                value: (*value).into(),
            })
            .collect(),
    )
    .unwrap()
}

/// `info` over evaluated base chunks at source 0 and the raw info series at source 1, selected the
/// way the compiler selects them: within `lookback_ms`, reporting each selected sample's time.
fn info_tree(grid: &Arc<EvalGrid>, lookback_ms: i64, selector: InfoSelector) -> NativeTree {
    let base = evaluated_input_with_source_index(Arc::clone(grid), 0);
    let mut info = instant(
        raw_input_with_source_index_and_ordering(1, SeriesOrdering::KeyThenTime),
        lookback_ms,
        0,
        Arc::clone(grid),
    );
    let NativeExpr::Instant { op, .. } = &mut info.expr else {
        unreachable!("`instant` builds an instant selection");
    };
    op.value = InstantValue::InfoTimestamp;
    let output = base.output.clone();
    NativeTree::try_new(NativeNode {
        expr: NativeExpr::Info {
            base: Box::new(base),
            info: Box::new(info),
            selector,
        },
        output,
    })
    .unwrap()
}

/// A base series takes the data labels of the newest info series sharing its identifying labels at
/// each point, which the runtime can only tell from the sample times its info side reports, and a
/// base series no info series matches is dropped when the selector's data matcher needs a value.
///
/// `version="v1"` is sampled at 0s and 10s and `version="v2"` at 15s and 30s, read within 15s: the
/// point at 20s sees both and keeps `v2`, the newer one.
#[test]
fn info_labels_each_point_from_the_newest_info_series() {
    let grid = grid(0, 10_000, 4);
    let schema = evaluated_schema(Arc::clone(&grid));
    let tree = info_tree(
        &grid,
        15_000,
        InfoSelector {
            name_matchers: Vec::new(),
            data_labels: vec!["version".into()],
            keep_unmatched: false,
        },
    );
    let mut execution = executor(&tree, pool());
    let base = execution.state().input_ids(0).next().unwrap();
    let info = execution.state().input_ids(1).next().unwrap();
    for (instance, values) in [("a", [1.0, 2.0, 3.0, 4.0]), ("b", [5.0, 6.0, 7.0, 8.0])] {
        execution
            .push_evaluated(
                base,
                evaluated_chunk_of(
                    &schema,
                    labelled("up", &[("instance", instance), ("job", "j")]),
                    0,
                    values.into_iter().map(Some).collect(),
                    true,
                ),
            )
            .unwrap();
    }
    for (key, version, timestamps) in [
        (b"info-v1", "v1", [0, 10_000]),
        (b"info-v2", "v2", [15_000, 30_000]),
    ] {
        execution
            .push_raw(
                info,
                raw_chunk_of(
                    &raw_schema(),
                    key,
                    labelled(
                        "target_info",
                        &[("instance", "a"), ("job", "j"), ("version", version)],
                    ),
                    &timestamps,
                    &[1.0, 1.0],
                    true,
                ),
            )
            .unwrap();
    }
    assert_eq!(
        decided_by_label_set(&run(&mut execution)),
        vec![
            (
                "__name__=up,instance=a,job=j,version=v1".to_string(),
                vec![(0, Some(1.0)), (1, Some(2.0))]
            ),
            (
                "__name__=up,instance=a,job=j,version=v2".to_string(),
                vec![(2, Some(3.0)), (3, Some(4.0))]
            ),
        ]
    );
    assert_eq!(execution.state().reserved_bytes(), 0);
}

/// The rows `info` keeps for every base point are reserved from the pool before the kernel files
/// them: a pool that holds the operands but not those rows refuses the operation and gets back what
/// the node held.
#[test]
fn an_oversized_info_workspace_is_refused_by_the_pool() {
    let points = 10_000;
    let grid = grid(0, 60_000, points);
    let schema = evaluated_schema(Arc::clone(&grid));
    let tree = info_tree(
        &grid,
        60_000,
        InfoSelector {
            name_matchers: Vec::new(),
            data_labels: Vec::new(),
            keep_unmatched: true,
        },
    );
    // About two operand copies of the base, far less than a row per point.
    let pool = bounded_pool(points as usize * 20);
    let mut execution = executor(&tree, Arc::clone(&pool));
    let base = execution.state().input_ids(0).next().unwrap();
    let info = execution.state().input_ids(1).next().unwrap();
    execution
        .push_evaluated(
            base,
            evaluated_chunk_of(
                &schema,
                labelled("up", &[("job", "j")]),
                0,
                vec![Some(1.0); points as usize],
                true,
            ),
        )
        .unwrap();
    execution
        .push_raw(
            info,
            raw_chunk_of(
                &raw_schema(),
                b"info",
                labelled("target_info", &[("job", "j"), ("version", "v1")]),
                &[0],
                &[1.0],
                true,
            ),
        )
        .unwrap();
    let error = execution.finish().unwrap_err();
    assert!(
        matches!(error.find_root(), DataFusionError::ResourcesExhausted(_)),
        "the info workspace was not refused by the pool: {error}"
    );
    assert_eq!(pool.reserved(), 0);
    assert_eq!(execution.state().reserved_bytes(), 0);
    assert!(!root_holds(&execution, holds_binary));
}

// ---------------------------------------------------------------------------
// Scalar broadcasts, driven through `NativeExecutor`.
// ---------------------------------------------------------------------------

/// A binary node over `left` and `right` where one side is a constant, bound the way the compiler
/// binds a broadcast: the output is the vector side's fields on the statement's grid.
fn broadcast_of(left: NativeNode, right: NativeNode, matching: BinaryMatching) -> NativeNode {
    let vector = left
        .output
        .samples()
        .or_else(|| right.output.samples())
        .expect("a broadcast reads one evaluated vector")
        .clone();
    NativeNode {
        expr: NativeExpr::Binary {
            left: Box::new(left),
            right: Box::new(right),
            matching,
        },
        output: NativeType::Samples(Arc::new(SeriesSchema {
            fields: vector.fields.clone(),
            eval_grid: vector.eval_grid.clone(),
        })),
    }
}

/// `vector <op> constant`, on the grid the vector is evaluated on.
fn broadcast_right(
    vector: NativeNode,
    constant: f64,
    op: BinaryOp,
    return_bool: bool,
) -> NativeNode {
    let grid = vector
        .output
        .grid()
        .expect("a broadcast reads a grid")
        .clone();
    let matching = BinaryMatching {
        return_bool,
        ..binary_matching(op)
    };
    broadcast_of(vector, scalar(constant, grid), matching)
}

/// `constant <op> vector`, on the grid the vector is evaluated on.
fn broadcast_left(
    constant: f64,
    vector: NativeNode,
    op: BinaryOp,
    return_bool: bool,
) -> NativeNode {
    let grid = vector
        .output
        .grid()
        .expect("a broadcast reads a grid")
        .clone();
    let matching = BinaryMatching {
        return_bool,
        ..binary_matching(op)
    };
    broadcast_of(scalar(constant, grid), vector, matching)
}

/// The metric name a chunk carries, or `None` when the operation dropped it.
fn name_of(chunk: &EvaluatedChunk) -> Option<&str> {
    chunk.series.metric.name()
}

/// A broadcast answers each chunk as it arrives, multiplying every value and dropping the name.
#[test]
fn a_constant_on_the_right_multiplies_every_value() {
    let grid = grid(0, 60_000, 4);
    let schema = evaluated_schema(Arc::clone(&grid));
    let tree = NativeTree::try_new(broadcast_right(
        evaluated_input(Arc::clone(&grid)),
        100.0,
        BinaryOp::Mul,
        false,
    ))
    .unwrap();
    let mut execution = executor(&tree, pool());
    execution
        .push_evaluated(
            InputId::new(0),
            evaluated_chunk(&schema, 0, vec![1.0, 2.0, 3.0, 4.0], true),
        )
        .unwrap();
    let streamed = execution
        .next_chunk()
        .unwrap()
        .expect("a broadcast answers the chunk it read without waiting for the end of the input");
    assert!(streamed.is_last, "the closing the chunk carried is kept");
    assert_eq!(
        sample_values(&streamed),
        vec![Some(100.0), Some(200.0), Some(300.0), Some(400.0)]
    );
    assert!(
        name_of(&streamed).is_none(),
        "arithmetic drops the metric name, and the chunk still carries it"
    );

    let out = run(&mut execution);
    assert!(
        out.is_empty(),
        "the chunk was already handed over, so the end of the input owes nothing"
    );
    assert_eq!(execution.state().reserved_bytes(), 0);
}

/// A `Complete` aggregate over `inner`, with `inner`'s fields and grid.
fn aggregate(inner: NativeNode, op: BoundAggregate) -> NativeNode {
    let fields = inner
        .output
        .samples()
        .expect("an aggregate reads samples")
        .fields
        .clone();
    let grid = inner
        .output
        .grid()
        .expect("a complete aggregate reads an evaluated vector")
        .clone();
    let output = NativeType::Samples(Arc::new(SeriesSchema {
        fields,
        eval_grid: Some(grid),
    }));
    NativeNode {
        expr: NativeExpr::Aggregate {
            input: Box::new(inner),
            op,
        },
        output,
    }
}

/// A `Complete` `sum` grouped as `group`.
fn sum_grouping(group: Grouping) -> BoundAggregate {
    BoundAggregate {
        kind: AggregateKind::Sum,
        group,
        stage: AggregateStage::Complete,
        field_kind: FieldKind::Float,
    }
}

/// A `Partial` ungrouped `sum` over `inner`, exporting state for a later merge.
fn partial_sum(inner: NativeNode) -> NativeNode {
    let samples = inner
        .output
        .samples()
        .expect("a partial aggregate reads an evaluated vector");
    let grid = inner
        .output
        .grid()
        .expect("a partial aggregate reads an evaluated vector")
        .clone();
    let (kind, components) =
        crate::native::plan::aggregate_state_binding(AggregateKind::Sum, FieldKind::Float)
            .expect("sum keeps a mergeable state");
    let state = Arc::new(AggregateStateSchema {
        group: Grouping::By(Arc::new([])),
        kind,
        components: components.into(),
        accumulators: samples.fields.clone(),
        grid,
    });
    NativeNode {
        expr: NativeExpr::Aggregate {
            input: Box::new(inner),
            op: BoundAggregate {
                kind: AggregateKind::Sum,
                group: Grouping::By(Arc::new([])),
                stage: AggregateStage::Partial,
                field_kind: FieldKind::Float,
            },
        },
        output: NativeType::AggregateState(state),
    }
}

/// `name{job=...,instance=...}`, the two labels these tests group by.
fn job_instance_metric(name: &str, job: &str, instance: &str) -> SeriesLabels {
    SeriesLabels::try_new(
        Some(name.into()),
        vec![
            Label {
                name: "job".into(),
                value: job.into(),
            },
            Label {
                name: "instance".into(),
                value: instance.into(),
            },
        ],
    )
    .unwrap()
}

/// What one aggregate result reports: its name, its tags and the value at each point it decided.
type GroupResult = (
    Option<String>,
    Vec<(String, String)>,
    Vec<(usize, Option<f64>)>,
);

/// The groups a run produced, each with the absolute positions it decided, sorted by identity.
fn groups_of(chunks: &[EvaluatedChunk]) -> Vec<GroupResult> {
    let mut results: Vec<GroupResult> = chunks
        .iter()
        .map(|chunk| {
            let mut tags: Vec<(String, String)> = chunk
                .series
                .metric
                .tags()
                .iter()
                .map(|tag| (tag.name.to_string(), tag.value.to_string()))
                .collect();
            tags.sort();
            (
                chunk.series.metric.name().map(str::to_string),
                tags,
                decided(std::slice::from_ref(chunk)),
            )
        })
        .collect();
    results.sort_by(|left, right| (&left.0, &left.1).cmp(&(&right.0, &right.1)));
    results
}

/// One group's answer under the name and tags `tags` give it, ordered by label name.
fn grouped(tags: &[(&str, &str)], points: Vec<(usize, Option<f64>)>) -> GroupResult {
    let mut tags: Vec<(String, String)> = tags
        .iter()
        .map(|(name, value)| ((*name).to_string(), (*value).to_string()))
        .collect();
    tags.sort();
    (None, tags, points)
}

/// One group's answer when every label of its input was dropped.
fn unlabelled(points: Vec<(usize, Option<f64>)>) -> GroupResult {
    grouped(&[], points)
}

/// `sum` with no grouping drops every label, name and tags alike, and adds the members per point.
#[test]
fn an_aggregate_drops_every_label_and_adds_its_group_per_point() {
    let grid = grid(0, 60_000, 4);
    let schema = evaluated_schema(Arc::clone(&grid));
    let tree = NativeTree::try_new(aggregate(
        evaluated_input(Arc::clone(&grid)),
        sum_grouping(Grouping::By(Arc::new([]))),
    ))
    .unwrap();
    let mut execution = executor(&tree, pool());
    let metrics = metrics_of(&execution);
    for (metric, values) in [
        (
            job_instance_metric("requests", "api", "a"),
            vec![Some(1.0), Some(2.0), Some(3.0), Some(4.0)],
        ),
        (
            job_instance_metric("requests", "db", "b"),
            vec![Some(10.0), Some(20.0), Some(30.0), Some(40.0)],
        ),
    ] {
        execution
            .push_evaluated(
                InputId::new(0),
                evaluated_chunk_of(&schema, metric, 0, values, true),
            )
            .unwrap();
    }

    let output = execution.finish().unwrap();
    assert_eq!(
        groups_of(&output),
        vec![unlabelled(vec![
            (0, Some(11.0)),
            (1, Some(22.0)),
            (2, Some(33.0)),
            (3, Some(44.0)),
        ])],
        "the two series were not folded into one unlabelled group"
    );
    // One group is one series, so it closes exactly once and its chunk says so.
    assert!(output.len() == 1 && output[0].is_last);
    assert_eq!(count(&metrics, "root", NodeMetric::COMPLETED_SERIES), 1);
    assert_eq!(execution.state().reserved_bytes(), 0);
}

/// Division is not commutative, so `x / 100` and `100 / x` differing shows the operand direction
/// survived the broadcast.
#[test]
fn a_broadcast_keeps_the_operand_direction() {
    let grid = grid(0, 60_000, 3);
    let schema = evaluated_schema(Arc::clone(&grid));
    let values = || vec![100.0, 200.0, 400.0];
    let run_one = |root: NativeNode| -> Vec<Option<f64>> {
        let tree = NativeTree::try_new(root).unwrap();
        let mut execution = executor(&tree, pool());
        execution
            .push_evaluated(InputId::new(0), evaluated_chunk(&schema, 0, values(), true))
            .unwrap();
        let out = run(&mut execution);
        assert_eq!(out.len(), 1, "one chunk in, one chunk out");
        sample_values(&out[0])
    };
    assert_eq!(
        run_one(broadcast_right(
            evaluated_input(Arc::clone(&grid)),
            100.0,
            BinaryOp::Div,
            false,
        )),
        vec![Some(1.0), Some(2.0), Some(4.0)],
        "x / 100 divides the vector's value"
    );
    assert_eq!(
        run_one(broadcast_left(
            100.0,
            evaluated_input(Arc::clone(&grid)),
            BinaryOp::Div,
            false,
        )),
        vec![Some(1.0), Some(0.5), Some(0.25)],
        "100 / x divides the constant by the vector's value"
    );
    assert_eq!(
        run_one(broadcast_right(
            evaluated_input(Arc::clone(&grid)),
            100.0,
            BinaryOp::Sub,
            false,
        )),
        vec![Some(0.0), Some(100.0), Some(300.0)],
        "x - 100 subtracts from the vector's value"
    );
    assert_eq!(
        run_one(broadcast_left(
            100.0,
            evaluated_input(Arc::clone(&grid)),
            BinaryOp::Sub,
            false,
        )),
        vec![Some(0.0), Some(-100.0), Some(-300.0)],
        "100 - x subtracts the vector's value"
    );
}

/// A `bool` comparison reports `1`/`0` at every position and drops the metric name.
#[test]
fn a_bool_comparison_reports_one_and_zero() {
    let grid = grid(0, 60_000, 3);
    let schema = evaluated_schema(Arc::clone(&grid));
    let tree = NativeTree::try_new(broadcast_right(
        evaluated_input(Arc::clone(&grid)),
        0.0,
        BinaryOp::Gt,
        true,
    ))
    .unwrap();
    let mut execution = executor(&tree, pool());
    execution
        .push_evaluated(
            InputId::new(0),
            evaluated_chunk(&schema, 0, vec![1.0, -1.0, 0.0], true),
        )
        .unwrap();
    let out = run(&mut execution);
    assert_eq!(
        addressed(&out),
        vec![(0, vec![Some(1.0), Some(0.0), Some(0.0)])],
        "`x > bool 0` answers 1 or 0 at every position it read"
    );
    assert!(
        name_of(&out[0]).is_none(),
        "a bool comparison drops the metric name"
    );
}

/// A filtering comparison keeps only the positions that passed, and keeps the label set it read.
#[test]
fn a_filtering_comparison_keeps_the_positions_that_passed() {
    let grid = grid(0, 60_000, 3);
    let schema = evaluated_schema(Arc::clone(&grid));
    let tree = NativeTree::try_new(broadcast_right(
        evaluated_input(Arc::clone(&grid)),
        0.0,
        BinaryOp::Gt,
        false,
    ))
    .unwrap();
    let mut execution = executor(&tree, pool());
    execution
        .push_evaluated(
            InputId::new(0),
            evaluated_chunk(&schema, 0, vec![1.0, -1.0, 0.0], true),
        )
        .unwrap();
    let out = run(&mut execution);
    assert_eq!(
        decided(&out),
        vec![(0, Some(1.0))],
        "only the position that passed is handed over"
    );
    assert_eq!(
        name_of(&out[0]),
        Some("requests"),
        "a filter keeps the label set it read"
    );
}

/// `-1 * x` is the negation shape: a constant on the left, multiplying every value.
#[test]
fn a_constant_of_minus_one_on_the_left_negates_the_vector() {
    let grid = grid(0, 60_000, 3);
    let schema = evaluated_schema(Arc::clone(&grid));
    let tree = NativeTree::try_new(broadcast_left(
        -1.0,
        evaluated_input(Arc::clone(&grid)),
        BinaryOp::Mul,
        false,
    ))
    .unwrap();
    let mut execution = executor(&tree, pool());
    execution
        .push_evaluated(
            InputId::new(0),
            evaluated_chunk(&schema, 0, vec![1.0, -2.0, 5.0], true),
        )
        .unwrap();
    let out = run(&mut execution);
    assert_eq!(
        addressed(&out),
        vec![(0, vec![Some(-1.0), Some(2.0), Some(-5.0)])],
        "-1 * x negates every value of the vector"
    );
}

/// A missing value stays missing and a skipped position stays skipped; a non-last chunk is answered
/// as it arrives.
#[test]
fn a_broadcast_preserves_missing_values_and_skipped_positions() {
    let grid = grid(0, 60_000, 6);
    let schema = evaluated_schema(Arc::clone(&grid));
    let tree = NativeTree::try_new(broadcast_right(
        evaluated_input(Arc::clone(&grid)),
        2.0,
        BinaryOp::Mul,
        false,
    ))
    .unwrap();
    let mut execution = executor(&tree, pool());

    // Position 0 holds a value and position 1 holds none: the axis covers both, so the difference
    // is the field's validity rather than the axis's rows.
    execution
        .push_evaluated(
            InputId::new(0),
            evaluated_chunk_of(&schema, metric(), 0, vec![Some(3.0), None], false),
        )
        .unwrap();
    let first = execution
        .next_chunk()
        .unwrap()
        .expect("a broadcast answers a chunk that does not close its series");
    assert!(!first.is_last, "the chunk that did not close is not closed");
    assert_eq!(
        decided(&[first]),
        vec![(0, Some(6.0)), (1, None)],
        "the positions are unchanged and the missing one stayed missing"
    );

    // The last chunk sits at position 5: positions 2 to 4 are skipped, not empty values.
    execution
        .push_evaluated(
            InputId::new(0),
            evaluated_chunk_of(&schema, metric(), 5, vec![Some(4.0)], true),
        )
        .unwrap();
    let second = execution
        .next_chunk()
        .unwrap()
        .expect("the closing chunk is answered as it arrives");
    assert!(second.is_last);
    assert_eq!(decided(&[second]), vec![(5, Some(8.0))]);
    assert!(
        execution.finish().unwrap().is_empty(),
        "both chunks were handed over as they arrived, so the end of the input owes nothing"
    );
    assert_eq!(execution.state().reserved_bytes(), 0);
}

/// An empty non-closing filter result does not end a broadcast before a later chunk passes.
#[test]
fn a_filter_empty_nonclosing_chunk_does_not_end_the_broadcast() {
    let grid = grid(0, 60_000, 5);
    let schema = evaluated_schema(Arc::clone(&grid));
    let tree = NativeTree::try_new(broadcast_right(
        evaluated_input(Arc::clone(&grid)),
        0.0,
        BinaryOp::Gt,
        false,
    ))
    .unwrap();
    let mut execution = executor(&tree, pool());

    execution
        .push_evaluated(
            InputId::new(0),
            evaluated_chunk(&schema, 0, vec![-1.0, -2.0], false),
        )
        .unwrap();
    assert!(
        execution.next_chunk().unwrap().is_none(),
        "a non-closing chunk with no passing positions emits no output but does not end the series"
    );

    execution
        .push_evaluated(
            InputId::new(0),
            evaluated_chunk(&schema, 2, vec![3.0, -4.0, 5.0], true),
        )
        .unwrap();
    let passing = execution
        .next_chunk()
        .unwrap()
        .expect("the broadcast remains live and hands over a later passing chunk");
    assert!(
        passing.is_last,
        "only the later input chunk closes the series"
    );
    assert_eq!(
        decided(std::slice::from_ref(&passing)),
        vec![(2, Some(3.0)), (4, Some(5.0))]
    );
    assert_eq!(
        name_of(&passing),
        Some("requests"),
        "the filtering comparison preserves the input labels"
    );
    assert!(
        execution.finish().unwrap().is_empty(),
        "the sole closing chunk was handed over exactly once"
    );
}

/// A histogram function maps only the positions native histograms hold, dropping the float one
/// between them, and drops the name.
#[test]
fn a_histogram_function_maps_the_histogram_positions() {
    let grid = grid(0, 60_000, 3);
    let mut builder = HistogramBatchBuilder::new();
    let first = push_histogram(&mut builder, 2);
    let second = push_histogram(&mut builder, 5);
    let table = builder.finish().unwrap();
    let histogram = |index| {
        Samples::try_from_histogram(UInt32Array::from(vec![index]), Arc::clone(&table)).unwrap()
    };
    let field = Samples::try_from_chunks(vec![
        histogram(first),
        Samples::from_float(Float64Array::from(vec![7.0])),
        histogram(second),
    ])
    .unwrap();
    let series = Series {
        metric: named_metric("a", "x"),
        time: TimeAxis::Grid(GridRange::try_new(Arc::clone(&grid), 0, 3).unwrap()),
        fields: SeriesFields::try_from_vec(vec![field]).unwrap(),
    };
    let tree = NativeTree::try_new(map_ops(
        evaluated_input(Arc::clone(&grid)),
        vec![MapOp::Histogram(NativeHistogramFunction::Count)],
    ))
    .unwrap();
    let mut execution = executor(&tree, pool());
    execution
        .push_evaluated(
            InputId::new(0),
            EvaluatedChunk::try_new(series, true).unwrap(),
        )
        .unwrap();
    let chunks = run(&mut execution);
    let [chunk] = chunks.as_slice() else {
        panic!("expected one chunk, got {}", chunks.len());
    };
    assert_eq!(chunk.series.metric.name(), None);
    assert_eq!(chunk.series.metric.get("job"), Some("x"));
    let positions = chunk
        .series
        .time
        .positions()
        .map(|(position, _)| position)
        .collect::<Vec<_>>();
    assert_eq!(positions, vec![0, 2]);
    assert_eq!(sample_values(chunk), vec![Some(2.0), Some(5.0)]);
}

/// A histogram function over a closing float chunk empties it, and the closing chunk is named as
/// Prometheus' `simpleHistogramFunc` names its output: without `__name__` but with `__type__`,
/// which math functions drop.
#[test]
fn a_histogram_function_names_an_emptied_closing_chunk_like_its_kernel() {
    let grid = grid(0, 60_000, 2);
    let schema = evaluated_schema(Arc::clone(&grid));
    let metric = SeriesLabels::try_new(
        Some("a".into()),
        vec![Label {
            name: "__type__".into(),
            value: "histogram".into(),
        }],
    )
    .unwrap();
    let tree = NativeTree::try_new(map_ops(
        evaluated_input(Arc::clone(&grid)),
        vec![MapOp::Histogram(NativeHistogramFunction::Sum)],
    ))
    .unwrap();
    let mut execution = executor(&tree, pool());
    execution
        .push_evaluated(
            InputId::new(0),
            evaluated_chunk_of(&schema, metric, 0, vec![Some(1.0), Some(2.0)], true),
        )
        .unwrap();
    let chunks = run(&mut execution);
    let [closing] = chunks.as_slice() else {
        panic!("expected one closing chunk, got {}", chunks.len());
    };
    assert!(closing.is_last);
    assert_eq!(closing.series.time.len(), 0);
    assert_eq!(closing.series.metric.name(), None);
    assert_eq!(closing.series.metric.get("__type__"), Some("histogram"));
}

/// A filter that passes nothing on a series' closing chunk still hands over an empty closing chunk
/// under the operation's label set.
#[test]
fn a_filter_that_passes_nothing_still_closes_the_series() {
    let grid = grid(0, 60_000, 3);
    let schema = evaluated_schema(Arc::clone(&grid));

    // A filtering comparison keeps the label set it read, so the closing chunk carries it.
    let tree = NativeTree::try_new(broadcast_right(
        evaluated_input(Arc::clone(&grid)),
        0.0,
        BinaryOp::Gt,
        false,
    ))
    .unwrap();
    let mut execution = executor(&tree, pool());
    execution
        .push_evaluated(
            InputId::new(0),
            evaluated_chunk(&schema, 0, vec![-1.0, -2.0], false),
        )
        .unwrap();
    assert!(
        execution.next_chunk().unwrap().is_none(),
        "a chunk that passed nothing and closed nothing has nothing to hand over"
    );
    execution
        .push_evaluated(
            InputId::new(0),
            evaluated_chunk(&schema, 2, vec![-3.0], true),
        )
        .unwrap();
    let out = run(&mut execution);
    assert_eq!(
        out.len(),
        1,
        "the closing chunk is handed over even though it holds no value"
    );
    assert!(out[0].is_last, "the empty chunk closes the series");
    assert_eq!(
        out[0].series.time.len(),
        0,
        "a filter that passed nothing hands over no row"
    );
    assert_eq!(
        name_of(&out[0]),
        Some("requests"),
        "a filter keeps the labels it read, so the closing chunk carries them"
    );
    assert_eq!(
        series_start(&out[0]),
        3,
        "the empty chunk closes at the end"
    );

    // A `bool` comparison drops the name, so its empty closing chunk carries the dropped one.
    let bool_tree = NativeTree::try_new(broadcast_right(
        evaluated_input(Arc::clone(&grid)),
        0.0,
        BinaryOp::Gt,
        true,
    ))
    .unwrap();
    let mut execution = executor(&bool_tree, pool());
    execution
        .push_evaluated(
            InputId::new(0),
            evaluated_chunk_of(&schema, metric(), 0, vec![None; 3], true),
        )
        .unwrap();
    let out = run(&mut execution);
    assert_eq!(
        out.len(),
        1,
        "the closing chunk of an all-missing input arrives"
    );
    assert!(out[0].is_last);
    assert_eq!(out[0].series.time.len(), 0);
    assert!(
        name_of(&out[0]).is_none(),
        "a bool comparison drops the metric name, and the empty closing chunk carries that"
    );
    assert_eq!(execution.state().reserved_bytes(), 0);
}

/// A broadcast reserves the chunk in hand, not the vector: its peak is the same for one chunk and
/// many.
#[test]
fn a_broadcast_does_not_retain_the_vector_it_reads() {
    // The most the node ever reserved, over the same series delivered in `count` chunks.
    let peak =
        |count: usize| -> usize {
            let grid = grid(0, 60_000, count as u64);
            let schema = evaluated_schema(Arc::clone(&grid));
            let tree = NativeTree::try_new(broadcast_right(
                evaluated_input(Arc::clone(&grid)),
                2.0,
                BinaryOp::Mul,
                false,
            ))
            .unwrap();
            let pool = bounded_pool(32 << 10);
            let mut execution = executor(&tree, Arc::clone(&pool));
            let mut peak = 0;
            for index in 0..count {
                execution
                    .push_evaluated(
                        InputId::new(0),
                        evaluated_chunk(&schema, index, vec![index as f64], index + 1 == count),
                    )
                    .unwrap_or_else(|error| {
                        panic!("chunk {index} of {count} did not fit: {error}");
                    });
                // The consumer drops every chunk: a reader that streams the vector never holds it, and
                // neither may the node.
                drop(execution.next_chunk().unwrap_or_else(|error| {
                    panic!("chunk {index} of {count} did not fit: {error}")
                }));
                let held = execution.state().reserved_bytes();
                assert_eq!(
                    held,
                    pool.reserved(),
                    "chunk {index} of {count}: the state and the pool disagree on what is held"
                );
                assert!(
                    held <= (8 << 10),
                    "chunk {index} of {count} holds {held} bytes of one float and one label set"
                );
                peak = peak.max(held);
            }
            // The series ends, and the node holds nothing afterwards.
            drop(run(&mut execution));
            assert_eq!(execution.state().reserved_bytes(), 0);
            assert_eq!(pool.reserved(), 0);
            peak
        };
    assert_eq!(
        peak(64),
        peak(1024),
        "the reservation grew with the number of chunks the same vector arrived in"
    );
}

/// A broadcast that drops the name can collapse two series into one label set, so the window above
/// collects and merges them before evaluating.
#[test]
fn a_window_above_a_broadcast_merges_the_series_it_collapses() {
    let grid = grid(0, 60_000, 4);
    let schema = evaluated_schema(Arc::clone(&grid));
    let tree = NativeTree::try_new(window_with(
        broadcast_right(
            evaluated_input(Arc::clone(&grid)),
            2.0,
            BinaryOp::Mul,
            false,
        ),
        RangeFunction::LastOverTime,
        60_000,
        Some(Arc::clone(&grid)),
        Arc::clone(&grid),
    ))
    .unwrap();
    let mut execution = executor(&tree, pool());
    let metrics = metrics_of(&execution);
    // Two series that only differ by name, each holding the half of the grid the other leaves empty.
    execution
        .push_evaluated(
            InputId::new(0),
            evaluated_chunk_of(
                &schema,
                named_metric("requests", "x"),
                0,
                vec![Some(1.0), Some(2.0)],
                true,
            ),
        )
        .unwrap();
    execution
        .push_evaluated(
            InputId::new(0),
            evaluated_chunk_of(
                &schema,
                named_metric("requests_total", "x"),
                2,
                vec![Some(3.0), Some(4.0)],
                true,
            ),
        )
        .unwrap();

    let out = run(&mut execution);
    assert_eq!(
        decided(&out),
        vec![
            (0, Some(2.0)),
            (1, Some(4.0)),
            (2, Some(6.0)),
            (3, Some(8.0))
        ],
        "the window did not merge the two pieces the broadcast collapsed onto one label set"
    );
    assert_eq!(
        out.iter().filter(|chunk| chunk.is_last).count(),
        1,
        "the merged series closed more or less than once"
    );
    // The node counts the source series it collected, not the merged one: two fragments arrived
    // with `is_last`, so two source series ended. What proves the merge happened is the single
    // closing chunk above -- a window that streamed would have closed each piece on its own.
    assert_eq!(
        count(&metrics, "root", NodeMetric::COMPLETED_SERIES),
        2,
        "the window did not see both source series end"
    );
    assert_eq!(execution.state().reserved_bytes(), 0);
}

/// Every supported `Complete` kind reaches its matching float kernel through the native runtime.
#[test]
fn complete_aggregate_kinds_fold_two_values() {
    let cases = [
        (AggregateKind::Sum, 4.0),
        (AggregateKind::Count, 2.0),
        (AggregateKind::Avg, 2.0),
        (AggregateKind::Min, 1.0),
        (AggregateKind::Max, 3.0),
        (AggregateKind::Group, 1.0),
        (AggregateKind::Stddev, 1.0),
        (AggregateKind::Stdvar, 1.0),
    ];

    for (kind, expected) in cases {
        let grid = grid(0, 60_000, 1);
        let schema = evaluated_schema(Arc::clone(&grid));
        let tree = NativeTree::try_new(aggregate(
            evaluated_input(Arc::clone(&grid)),
            BoundAggregate {
                kind,
                group: Grouping::By(Arc::new([])),
                stage: AggregateStage::Complete,
                field_kind: FieldKind::Float,
            },
        ))
        .unwrap();
        let mut execution = executor(&tree, pool());
        for value in [1.0, 3.0] {
            execution
                .push_evaluated(
                    InputId::new(0),
                    evaluated_chunk_of(&schema, metric(), 0, vec![Some(value)], true),
                )
                .unwrap();
        }

        let output = execution.finish().unwrap();
        assert_eq!(
            groups_of(&output),
            vec![unlabelled(vec![(0, Some(expected))])],
            "{kind:?} did not compute its native complete result"
        );
    }
}

/// The same series, delivered in two chunks, fold to what the whole series folds to.
#[test]
fn an_aggregate_folds_a_series_split_across_chunks_like_a_whole_one() {
    let bound = grid(0, 60_000, 4);
    let schema = evaluated_schema(Arc::clone(&bound));
    // A fresh tree per execution: the node's state is the execution's, not the tree's.
    let tree = || {
        NativeTree::try_new(aggregate(
            evaluated_input(grid(0, 60_000, 4)),
            sum_grouping(Grouping::By(Arc::new(["job".into()]))),
        ))
        .unwrap()
    };
    let (first, second) = (
        job_instance_metric("requests", "api", "a"),
        job_instance_metric("requests", "api", "b"),
    );

    // One chunk per series.
    let mut whole = executor(&tree(), pool());
    for (metric, values) in [
        (
            first.clone(),
            vec![Some(1.0), Some(2.0), Some(3.0), Some(4.0)],
        ),
        (
            second.clone(),
            vec![Some(10.0), Some(20.0), Some(30.0), Some(40.0)],
        ),
    ] {
        whole
            .push_evaluated(
                InputId::new(0),
                evaluated_chunk_of(&schema, metric, 0, values, true),
            )
            .unwrap();
    }
    let whole = whole.finish().unwrap();

    // The first series split in two, the second whole: the group is the same group, folded from
    // positions the chunks name absolutely.
    let mut split = executor(&tree(), pool());
    split
        .push_evaluated(
            InputId::new(0),
            evaluated_chunk_of(&schema, first.clone(), 0, vec![Some(1.0), Some(2.0)], false),
        )
        .unwrap();
    assert!(
        split.next_chunk().unwrap().is_none(),
        "a chunk that does not close its series answered for the group"
    );
    split
        .push_evaluated(
            InputId::new(0),
            evaluated_chunk_of(&schema, first, 2, vec![Some(3.0), Some(4.0)], true),
        )
        .unwrap();

    split
        .push_evaluated(
            InputId::new(0),
            evaluated_chunk_of(
                &schema,
                second,
                0,
                vec![Some(10.0), Some(20.0), Some(30.0), Some(40.0)],
                true,
            ),
        )
        .unwrap();

    let split = split.finish().unwrap();
    assert_eq!(groups_of(&split), groups_of(&whole));
    assert_eq!(
        groups_of(&split),
        vec![grouped(
            &[("job", "api")],
            vec![
                (0, Some(11.0)),
                (1, Some(22.0)),
                (2, Some(33.0)),
                (3, Some(44.0)),
            ],
        )],
        "the split series was folded as two groups or at the wrong positions"
    );
}

/// The fold indexes its states by absolute position: a point no member holds a value at is not in
/// the group's result.
#[test]
fn an_aggregate_reports_only_the_points_a_group_holds_a_value_at() {
    let grid = grid(0, 60_000, 4);
    let schema = evaluated_schema(Arc::clone(&grid));
    let tree = NativeTree::try_new(aggregate(
        evaluated_input(Arc::clone(&grid)),
        sum_grouping(Grouping::By(Arc::new([]))),
    ))
    .unwrap();
    let mut execution = executor(&tree, pool());
    // Positions 0 and 1 of the first series, 1 and 2 of the second, and nothing at 3.
    execution
        .push_evaluated(
            InputId::new(0),
            sparse_chunk(
                &schema,
                job_instance_metric("requests", "api", "a"),
                &[(0, 2)],
                vec![1.0, 2.0],
                true,
            ),
        )
        .unwrap();
    execution
        .push_evaluated(
            InputId::new(0),
            sparse_chunk(
                &schema,
                job_instance_metric("requests", "db", "b"),
                &[(1, 2)],
                vec![20.0, 300.0],
                true,
            ),
        )
        .unwrap();

    let output = execution.finish().unwrap();
    assert_eq!(
        groups_of(&output),
        vec![
            // Position 1 is the only one both members hold, and it is their sum.
            unlabelled(vec![(0, Some(1.0)), (1, Some(22.0)), (2, Some(300.0))]),
        ],
        "the group was answered at a point no member holds, or summed the wrong members"
    );
}

/// An aggregate handed no series produces nothing at all: no group, so no empty series either.
#[test]
fn an_aggregate_over_no_series_produces_nothing() {
    let grid = grid(0, 60_000, 4);
    let tree = NativeTree::try_new(aggregate(
        evaluated_input(Arc::clone(&grid)),
        sum_grouping(Grouping::By(Arc::new(["job".into()]))),
    ))
    .unwrap();
    let mut execution = executor(&tree, pool());
    let output = execution.finish().unwrap();
    assert!(
        output.is_empty(),
        "an aggregate with no input answered {} series",
        output.len()
    );
    assert_eq!(execution.state().reserved_bytes(), 0);
}

/// A broadcast hands over one chunk per chunk read and closes the series once.
#[test]
fn a_broadcast_reports_one_chunk_in_for_each_chunk_out() {
    let grid = grid(0, 60_000, 4);
    let schema = evaluated_schema(Arc::clone(&grid));
    let tree = NativeTree::try_new(broadcast_right(
        evaluated_input(Arc::clone(&grid)),
        2.0,
        BinaryOp::Mul,
        false,
    ))
    .unwrap();
    let mut execution = executor(&tree, pool());
    let metrics = metrics_of(&execution);
    execution
        .push_evaluated(
            InputId::new(0),
            evaluated_chunk(&schema, 0, vec![1.0, 2.0], false),
        )
        .unwrap();
    execution
        .push_evaluated(
            InputId::new(0),
            evaluated_chunk(&schema, 2, vec![3.0, 4.0], true),
        )
        .unwrap();
    let out = run(&mut execution);
    assert_eq!(
        addressed(&out),
        vec![
            (0, vec![Some(2.0), Some(4.0)]),
            (2, vec![Some(6.0), Some(8.0)])
        ],
        "each chunk is answered as it arrived, at the positions it held"
    );
    assert_eq!(
        count(&metrics, "root", NodeMetric::INPUT_BATCHES),
        2,
        "the node read two chunks"
    );
    assert_eq!(
        count(&metrics, "root", NodeMetric::OUTPUT_BATCHES),
        2,
        "the node handed two chunks over"
    );
    assert_eq!(
        count(&metrics, "root", NodeMetric::COMPLETED_SERIES),
        1,
        "the series closed once, on the chunk that said so"
    );
    // The scalar side is a node of the tree and reads nothing: it has no input at all.
    assert_eq!(
        count(&metrics, "root.right", NodeMetric::INPUT_BATCHES),
        0,
        "the constant was pulled as a stream"
    );
}

/// A broadcast forwards the settled pieces of a streaming window and its eventual close.
#[test]
fn a_broadcast_over_a_streaming_window_hands_over_the_points_it_settles() {
    let inner_grid = grid(0, 60_000, 5);
    let outer_grid = grid(0, 120_000, 3);
    let inner_schema = evaluated_schema(Arc::clone(&inner_grid));
    let tree = NativeTree::try_new(broadcast_right(
        window_with(
            evaluated_input(Arc::clone(&inner_grid)),
            RangeFunction::LastOverTime,
            240_000,
            Some(Arc::clone(&inner_grid)),
            outer_grid,
        ),
        100.0,
        BinaryOp::Mul,
        false,
    ))
    .unwrap();
    let pool = pool();
    let mut execution = executor(&tree, Arc::clone(&pool));
    let metrics = metrics_of(&execution);
    execution
        .push_evaluated(
            InputId::new(0),
            evaluated_chunk(&inner_schema, 0, vec![1.0, 2.0, 3.0], false),
        )
        .unwrap();

    let mut out = Vec::new();
    while let Some(chunk) = execution.next_chunk().unwrap() {
        out.push(chunk);
    }
    assert_eq!(decided(&out), vec![(0, Some(100.0)), (1, Some(300.0))]);
    assert!(out.iter().all(|chunk| !chunk.is_last));
    assert_eq!(count(&metrics, "root", NodeMetric::COMPLETED_SERIES), 0);

    execution
        .push_evaluated(
            InputId::new(0),
            evaluated_chunk(&inner_schema, 3, vec![4.0, 5.0], true),
        )
        .unwrap();
    while let Some(chunk) = execution.next_chunk().unwrap() {
        out.push(chunk);
    }
    out.extend(execution.finish().unwrap());
    assert_eq!(
        decided(&out),
        vec![(0, Some(100.0)), (1, Some(300.0)), (2, Some(500.0))]
    );
    assert_eq!(out.iter().filter(|chunk| chunk.is_last).count(), 1);
    assert!(out.last().unwrap().is_last);
    assert!(out.iter().all(|chunk| name_of(chunk).is_none()));
    assert_eq!(execution.state().reserved_bytes(), 0);
    assert_eq!(pool.reserved(), 0);
}

/// A broadcast waits for a collecting window to flush before answering its series.
#[test]
fn a_broadcast_above_a_collecting_window_waits_for_its_flush() {
    let grid = grid(0, 60_000, 1);
    let schema = evaluated_schema(Arc::clone(&grid));
    let tree = NativeTree::try_new(broadcast_right(
        window_with(
            map(evaluated_input(Arc::clone(&grid)), vec![MathOp::Abs]),
            RangeFunction::LastOverTime,
            60_000,
            Some(Arc::clone(&grid)),
            Arc::clone(&grid),
        ),
        10.0,
        BinaryOp::Mul,
        false,
    ))
    .unwrap();
    let pool = pool();
    let mut execution = executor(&tree, Arc::clone(&pool));
    execution
        .push_evaluated(
            InputId::new(0),
            evaluated_chunk_of(&schema, metric(), 0, vec![Some(-1.0)], true),
        )
        .unwrap();

    assert!(execution.next_chunk().unwrap().is_none());
    let out = run(&mut execution);
    assert_eq!(decided(&out), vec![(0, Some(10.0))]);
    assert_eq!(out.iter().filter(|chunk| chunk.is_last).count(), 1);
    assert_eq!(execution.state().reserved_bytes(), 0);
    assert_eq!(pool.reserved(), 0);
}

/// `sum_over_time` over a 1 ms window drops the name and answers only the positions its input
/// holds, so two series differing only by name occupy disjoint positions and pass the broadcast
/// above without colliding.
#[test]
fn a_literal_arithmetic_over_a_name_dropping_window_keeps_the_positions_it_reads() {
    let grid = grid(0, 60_000, 4);
    let schema = evaluated_schema(Arc::clone(&grid));
    let window = || {
        window_with(
            evaluated_input(Arc::clone(&grid)),
            RangeFunction::SumOverTime,
            1,
            Some(Arc::clone(&grid)),
            Arc::clone(&grid),
        )
    };
    let trees = [
        NativeTree::try_new(broadcast_right(window(), 2.0, BinaryOp::Add, false)).unwrap(),
        NativeTree::try_new(broadcast_left(2.0, window(), BinaryOp::Add, false)).unwrap(),
    ];
    for tree in &trees {
        let pool = pool();
        let mut execution = executor(tree, Arc::clone(&pool));
        execution
            .push_evaluated(
                InputId::new(0),
                evaluated_chunk_of(
                    &schema,
                    named_metric("requests", "x"),
                    0,
                    vec![Some(1.0), None, Some(3.0)],
                    true,
                ),
            )
            .unwrap();
        execution
            .push_evaluated(
                InputId::new(0),
                evaluated_chunk_of(
                    &schema,
                    named_metric("requests_total", "x"),
                    1,
                    vec![Some(2.0), None, Some(5.0)],
                    true,
                ),
            )
            .unwrap();
        let out = run(&mut execution);
        let mut points = decided(&out);
        points.sort_by_key(|(position, _)| *position);
        assert_eq!(
            points,
            vec![
                (0, Some(3.0)),
                (1, Some(4.0)),
                (2, Some(5.0)),
                (3, Some(7.0))
            ],
            "the positions the two series hold apart were not each mapped by the constant"
        );
        assert!(out.iter().all(|chunk| name_of(chunk).is_none()));
        assert_eq!(
            out.iter().filter(|chunk| chunk.is_last).count(),
            2,
            "each source series closes once, and the broadcast keeps its close"
        );
        assert_eq!(execution.state().reserved_bytes(), 0);
        assert_eq!(pool.reserved(), 0);
    }
}

/// Literal arithmetic above a collecting, name-dropping window passes on every position of the
/// window's flush, including the empty closing chunk of a tag set that holds no value.
#[test]
fn a_literal_arithmetic_over_a_collecting_window_hands_on_its_flush() {
    let grid = grid(0, 60_000, 4);
    let schema = evaluated_schema(Arc::clone(&grid));
    let tree = NativeTree::try_new(broadcast_right(
        window_with(
            map(evaluated_input(Arc::clone(&grid)), vec![MathOp::Abs]),
            RangeFunction::SumOverTime,
            1,
            Some(Arc::clone(&grid)),
            Arc::clone(&grid),
        ),
        2.0,
        BinaryOp::Add,
        false,
    ))
    .unwrap();
    let pool = pool();
    let mut execution = executor(&tree, Arc::clone(&pool));
    // Two series differing only by name hold the halves of the grid the other leaves empty, and a
    // third tag set holds no value at all.
    execution
        .push_evaluated(
            InputId::new(0),
            evaluated_chunk_of(
                &schema,
                named_metric("requests", "x"),
                0,
                vec![Some(1.0), Some(2.0)],
                true,
            ),
        )
        .unwrap();
    execution
        .push_evaluated(
            InputId::new(0),
            evaluated_chunk_of(
                &schema,
                named_metric("requests_total", "x"),
                2,
                vec![Some(4.0), Some(5.0)],
                true,
            ),
        )
        .unwrap();
    execution
        .push_evaluated(
            InputId::new(0),
            evaluated_chunk_of(&schema, named_metric("requests", "y"), 0, vec![None], true),
        )
        .unwrap();
    assert!(
        execution.next_chunk().unwrap().is_none(),
        "the collector answered before its input ended"
    );

    let out = run(&mut execution);
    let mut points = decided(&out);
    points.sort_by_key(|(position, _)| *position);
    assert_eq!(
        points,
        vec![
            (0, Some(3.0)),
            (1, Some(4.0)),
            (2, Some(6.0)),
            (3, Some(7.0))
        ],
        "the positions the flush merged were not each mapped by the constant"
    );
    assert!(out.iter().all(|chunk| name_of(chunk).is_none()));
    assert!(
        out.iter()
            .any(|chunk| chunk.is_last && chunk.series.time.is_empty()),
        "the tag set the flush answered empty did not close on a chunk carrying no row"
    );
    assert_eq!(
        out.iter().filter(|chunk| chunk.is_last).count(),
        2,
        "each series the flush answered closes once"
    );
    assert_eq!(execution.state().reserved_bytes(), 0);
    assert_eq!(pool.reserved(), 0);
}

/// The merge over a name-dropping window refuses two series that collapse onto one label set before
/// the aggregate above could fold them into one group.
#[test]
fn a_merge_over_a_name_dropping_window_refuses_before_the_aggregate() {
    let out_grid = grid(0, 60_000, 5);
    let tree = NativeTree::try_new(partial_sum(broadcast_right(
        merge(window_with(
            input(),
            RangeFunction::Rate,
            300_000,
            None,
            Arc::clone(&out_grid),
        )),
        2.0,
        BinaryOp::Mul,
        false,
    )))
    .unwrap();
    let schema = raw_schema();
    let counter = [0, 60_000, 120_000, 180_000, 240_000];
    let pool = pool();
    let mut execution = executor(&tree, Arc::clone(&pool));
    let metrics = metrics_of(&execution);
    execution
        .push_raw(
            InputId::new(0),
            raw_chunk_of(
                &schema,
                b"series-a",
                host_metric(Some("")),
                &counter,
                &[1.0, 2.0, 3.0, 4.0, 5.0],
                true,
            ),
        )
        .unwrap();
    assert!(
        execution.next_state().unwrap().is_none(),
        "the partial aggregate answered before its input ended"
    );
    // A different series to the scan, the same one once `rate` drops the name.
    execution
        .push_raw(
            InputId::new(0),
            raw_chunk_of(
                &schema,
                b"series-b",
                host_metric(None),
                &counter,
                &[6.0, 7.0, 8.0, 9.0, 10.0],
                true,
            ),
        )
        .unwrap();
    // The merge holds both series until its input ends, and then reports the pair it cannot file
    // under one label set.
    execution.end_of_input().unwrap();
    let error = match execution.next_state() {
        Ok(None) => panic!("the second series settled nothing at all"),
        Ok(Some(_)) => panic!("a second series left the window under the first one's label set"),
        Err(error) => error,
    };
    let message = error.to_string();
    assert!(
        message.contains("vector cannot contain metrics with the same labelset")
            && message.contains("host=\"web-1\""),
        "expected the merge's refusal, got: {message:?}"
    );
    assert_eq!(
        count(&metrics, "root", NodeMetric::OUTPUT_BATCHES),
        0,
        "the aggregate answered a group from a stream the window refused"
    );
    assert_eq!(
        execution.state().reserved_bytes(),
        0,
        "error retained execution bytes: {message}"
    );
    assert_eq!(
        pool.reserved(),
        0,
        "error retained a pool reservation: {message}"
    );
}

/// `last_over_time` keeps the name, so the two series stay apart under it; the multiplication drops
/// the name, and the merge above the broadcast refuses the collision.
#[test]
fn a_name_preserving_window_leaves_the_collision_to_the_merge_above_the_broadcast() {
    let grid = grid(0, 60_000, 2);
    let schema = evaluated_schema(Arc::clone(&grid));
    let tree = NativeTree::try_new(merge(broadcast_right(
        window_with(
            evaluated_input(Arc::clone(&grid)),
            RangeFunction::LastOverTime,
            60_000,
            Some(Arc::clone(&grid)),
            Arc::clone(&grid),
        ),
        2.0,
        BinaryOp::Mul,
        false,
    )))
    .unwrap();
    let pool = pool();
    let mut execution = executor(&tree, Arc::clone(&pool));
    execution
        .push_evaluated(
            InputId::new(0),
            evaluated_chunk_of(
                &schema,
                named_metric("requests", "x"),
                0,
                vec![Some(1.0), Some(2.0)],
                true,
            ),
        )
        .unwrap();
    // The merge collects what the broadcast hands over, so nothing is answered yet.
    assert!(
        execution.next_chunk().unwrap().is_none(),
        "the merge answered before its input ended"
    );
    execution
        .push_evaluated(
            InputId::new(0),
            evaluated_chunk_of(
                &schema,
                named_metric("requests_total", "x"),
                0,
                vec![Some(3.0), Some(4.0)],
                true,
            ),
        )
        .unwrap();
    execution.end_of_input().unwrap();
    let error = execution
        .next_chunk()
        .expect_err("the two names become one label set at the positions both hold");
    let message = error.to_string();
    assert!(
        message.contains("vector cannot contain metrics with the same labelset"),
        "expected the collision the merge produces, got: {message:?}"
    );
    assert_eq!(
        pool.reserved(),
        0,
        "error retained a pool reservation: {message}"
    );
    assert_eq!(
        execution.state().reserved_bytes(),
        0,
        "error retained execution bytes: {message}"
    );
}

/// Literal arithmetic over a name-dropping window keeps only the positions it was handed:
/// multiplication scales histograms, while unsupported arithmetic drops their samples without
/// dropping floats or the series close. The window already checks the identities and positions.
#[test]
fn a_histogram_window_under_literal_arithmetic_never_expands_occupancy() {
    let grid = grid(0, 60_000, 4);
    let schema = evaluated_schema(Arc::clone(&grid));
    let window = || {
        window_with(
            evaluated_input(Arc::clone(&grid)),
            RangeFunction::SumOverTime,
            1,
            Some(Arc::clone(&grid)),
            Arc::clone(&grid),
        )
    };
    let mut metric = named_metric("requests", "x");
    metric.set("__type__", "histogram".into()).unwrap();
    metric.set("__unit__", "seconds".into()).unwrap();
    let mut expected_metric = named_metric("requests", "x");
    expected_metric.remove("__name__");
    let mixed = Samples::try_from_mixed(
        Float64Array::from(vec![Some(3.0), None, None, Some(5.0)]),
        HistogramSamples::try_new(
            UInt32Array::from(vec![None, Some(0), None, None]),
            histogram_table(1, 4),
        )
        .unwrap(),
    )
    .unwrap();
    let mixed = EvaluatedChunk::try_new(
        Series {
            metric: metric.clone(),
            time: TimeAxis::Grid(GridRange::try_new(Arc::clone(&grid), 0, 4).unwrap()),
            fields: SeriesFields::one(mixed),
        },
        true,
    )
    .unwrap();
    let histograms = evaluated_histogram_chunk_of(
        &schema,
        metric,
        0,
        vec![Some(0), None, Some(0), None],
        &histogram_table(1, 4),
        true,
    );

    for (op, literal_left, input, expected, dropped) in [
        (
            BinaryOp::Mul,
            false,
            mixed.clone(),
            vec![(0, Some(6.0)), (1, None), (3, Some(10.0))],
            false,
        ),
        (
            BinaryOp::Mul,
            true,
            mixed.clone(),
            vec![(0, Some(6.0)), (1, None), (3, Some(10.0))],
            false,
        ),
        (
            BinaryOp::Add,
            false,
            mixed,
            vec![(0, Some(5.0)), (1, None), (3, Some(7.0))],
            true,
        ),
        (
            BinaryOp::Add,
            false,
            histograms,
            vec![(0, None), (2, None)],
            true,
        ),
    ] {
        let root = if literal_left {
            broadcast_left(2.0, window(), op, false)
        } else {
            broadcast_right(window(), 2.0, op, false)
        };
        let tree = NativeTree::try_new(root).unwrap();
        let pool = pool();
        let collector = common_query::promql_annotations::PromqlAnnotationCollector::default();
        let mut state = NativeExecutionState::try_new(&tree, Arc::clone(&pool), None).unwrap();
        state.set_annotations(Some(collector.clone()));
        let mut execution = NativeExecutor::new(state);
        execution.push_evaluated(InputId::new(0), input).unwrap();
        let out = run(&mut execution);

        assert_eq!(decided(&out), expected);
        assert_eq!(out.iter().filter(|chunk| chunk.is_last).count(), 1);
        for chunk in &out {
            assert_eq!(chunk.series.metric, expected_metric);
        }
        let counts = out.iter().flat_map(histogram_counts).collect::<Vec<_>>();
        assert_eq!(counts, if dropped { vec![] } else { vec![8.0] });
        let mut warnings = Vec::new();
        let mut infos = Vec::new();
        collector.append_to(&mut warnings, &mut infos);
        assert_eq!(
            infos
                .iter()
                .any(|info| info.contains("dropped native histogram samples")),
            dropped,
            "unexpected histogram drop annotation: {infos:?}"
        );
        assert_eq!(execution.state().reserved_bytes(), 0);
        assert_eq!(pool.reserved(), 0);
    }
}

/// A series that ended is one member of a group, not the group: nothing is answered, and the fold
/// is not computed, until the input ends.
#[test]
fn an_aggregate_answers_nothing_until_its_whole_input_ends() {
    let grid = grid(0, 60_000, 4);
    let schema = evaluated_schema(Arc::clone(&grid));
    let tree = NativeTree::try_new(aggregate(
        evaluated_input(Arc::clone(&grid)),
        sum_grouping(Grouping::By(Arc::new([]))),
    ))
    .unwrap();
    let mut execution = executor(&tree, pool());
    // Copies the flag rather than holding a borrow across pulls.
    let computed = |execution: &NativeExecutor| {
        let RuntimeOp::Aggregate { aggregate, .. } =
            &execution.state().live.as_ref().unwrap().root.op
        else {
            panic!("the root is not the aggregate the tree built");
        };
        aggregate.computed
    };

    execution
        .push_evaluated(
            InputId::new(0),
            evaluated_chunk_of(
                &schema,
                job_instance_metric("requests", "api", "a"),
                0,
                vec![Some(1.0), Some(2.0), Some(3.0), Some(4.0)],
                true,
            ),
        )
        .unwrap();
    assert!(execution.next_chunk().unwrap().is_none());
    assert!(!computed(&execution), "the fold finished on one series");
    assert!(
        execution.next_chunk().unwrap().is_none(),
        "the closing chunk of one series answered for its group"
    );
    // The second series closed too, and the input still has not ended.
    execution
        .push_evaluated(
            InputId::new(0),
            evaluated_chunk_of(
                &schema,
                job_instance_metric("requests", "db", "b"),
                0,
                vec![Some(10.0), Some(20.0), Some(30.0), Some(40.0)],
                true,
            ),
        )
        .unwrap();
    assert!(
        !computed(&execution),
        "the fold finished before the input ended"
    );
    assert!(
        execution.next_chunk().unwrap().is_none(),
        "every series closed, and the group was answered before the input ended"
    );

    execution.end_of_input().unwrap();
    assert!(
        !computed(&execution),
        "ending the input finished the fold before anything pulled for it"
    );
    let mut output = Vec::new();
    while let Some(chunk) = execution.next_chunk().unwrap() {
        output.push(chunk);
    }
    assert_eq!(
        groups_of(&output),
        vec![unlabelled(vec![
            (0, Some(11.0)),
            (1, Some(22.0)),
            (2, Some(33.0)),
            (3, Some(44.0)),
        ])],
        "the group was not answered once the input ended"
    );
}

/// A chunk with another field count is refused rather than folded into states indexed by field, and
/// the stopped execution holds nothing.
#[test]
fn an_aggregate_refuses_a_chunk_of_another_layout_and_returns_its_reservation() {
    let grid = grid(0, 60_000, 4);
    let schema = evaluated_schema(Arc::clone(&grid));
    let tree = NativeTree::try_new(aggregate(
        evaluated_input(Arc::clone(&grid)),
        sum_grouping(Grouping::By(Arc::new([]))),
    ))
    .unwrap();
    let mut execution = executor(&tree, pool());
    execution
        .push_evaluated(
            InputId::new(0),
            evaluated_chunk_of(
                &schema,
                metric(),
                0,
                vec![Some(1.0), Some(2.0), Some(3.0), Some(4.0)],
                true,
            ),
        )
        .unwrap();
    // Two fields where the tree bound one: the source node accepts it, the fold refuses it.
    let wider = Arc::new(SeriesSchema {
        fields: field_count(2),
        eval_grid: Some(Arc::clone(&grid)),
    });
    execution
        .push_evaluated(
            InputId::new(0),
            evaluated_columns(
                &wider,
                metric(),
                0,
                vec![vec![Some(1.0); 4], vec![Some(2.0); 4]],
                true,
            ),
        )
        .unwrap();

    let error = execution
        .next_chunk()
        .expect_err("a chunk of another field count was folded");
    // The refusal names the node and keeps the sentence saying what disagreed.
    let message = error.to_string();
    assert!(
        message.contains("native.aggregate at root: "),
        "the refusal is not aggregate-contextualized: {message}"
    );
    assert!(
        message.contains("the `Sum` aggregate"),
        "the refusal does not name the aggregate: {message}"
    );
    assert!(
        message.contains("field count"),
        "the refusal does not say what disagreed: {message}"
    );
    assert_eq!(execution.state().reserved_bytes(), 0);
    // A stopped execution is not resumed.
    assert!(execution.next_chunk().is_err());
}

/// A pool rejection while the first aggregate block is admitted releases the source and fold.
#[test]
fn aggregate_budget_rejects_first_block_and_releases_everything() {
    let grid = grid(0, 1, 4);
    let schema = evaluated_schema(Arc::clone(&grid));
    let tree = NativeTree::try_new(aggregate(
        evaluated_input(Arc::clone(&grid)),
        sum_grouping(Grouping::By(Arc::new([]))),
    ))
    .unwrap();
    let pool = bounded_pool(2_000);
    let mut execution = executor(&tree, Arc::clone(&pool));
    execution
        .push_evaluated(
            InputId::new(0),
            evaluated_chunk_of(&schema, metric(), 0, vec![Some(2.0)], true),
        )
        .unwrap();
    assert!(execution.next_chunk().is_err());
    assert_eq!(pool.reserved(), 0);
    assert_eq!(execution.state().reserved_bytes(), 0);
}

/// The aggregate runtime charges its output queue, releases each output as it is pulled, and keeps
/// queue backing until the runtime itself is released.
#[test]
fn aggregate_runtime_queue_keeps_only_backing_after_pops_until_release() {
    let grid = grid(0, 1, 4);
    let schema = evaluated_schema(Arc::clone(&grid));
    let tree = NativeTree::try_new(aggregate(
        evaluated_input(Arc::clone(&grid)),
        sum_grouping(Grouping::By(Arc::new(["job".into()]))),
    ))
    .unwrap();
    let pool = bounded_pool(1 << 20);
    let mut execution = executor(&tree, Arc::clone(&pool));
    for (job, value) in [("api", 1.0), ("db", 2.0)] {
        execution
            .push_evaluated(
                InputId::new(0),
                evaluated_chunk_of(
                    &schema,
                    job_instance_metric("requests", job, "a"),
                    0,
                    vec![Some(value)],
                    true,
                ),
            )
            .unwrap();
    }
    execution.end_of_input().unwrap();
    let first = execution.next_chunk().unwrap().expect("first group output");
    assert_eq!(first.series.time.positions().count(), 1);
    let entry = std::mem::size_of::<(NativeChunk, usize)>();
    // (queued chunks, first chunk's charge, node reservation, queue capacity); the borrow ends
    // inside the call.
    let queue = |execution: &NativeExecutor| -> (usize, usize, usize, usize) {
        let RuntimeOp::Aggregate { state, .. } = &execution.state().live.as_ref().unwrap().root.op
        else {
            panic!("the root is not the aggregate the tree built");
        };
        (
            state.queued.len(),
            state.queued.front().map_or(0, |(_, bytes)| *bytes),
            state.buffer.reservation.size(),
            state.queued.capacity(),
        )
    };
    let (queued, remaining, held, capacity) = queue(&execution);
    assert_eq!(queued, 1);
    assert_eq!(held, capacity * entry + remaining);
    assert!(remaining > 0, "the queued answer was not charged for");

    let second = execution
        .next_chunk()
        .unwrap()
        .expect("second group output");
    assert_eq!(second.series.time.positions().count(), 1);
    let (queued, _, held, capacity) = queue(&execution);
    assert_eq!(queued, 0);
    let backing = capacity * entry;
    assert!(backing > 0);
    assert_eq!(held, backing);
    assert!(execution.next_chunk().unwrap().is_none());
    // The terminal pull is the close: the queue's backing and the reservation go back with it, and
    // the root reads released rather than only uncharged.
    assert!(
        execution.state().live.is_none(),
        "the closed root was retained"
    );
    assert_eq!(execution.state().reserved_bytes(), 0);
    assert_eq!(pool.reserved(), 0);
}

/// An aggregate whose sparse output has a few points on a large grid can finish in a small pool.
#[test]
fn aggregate_sparse_output_budget_uses_rows_not_grid_length() {
    let grid = grid(0, 1, 100_000);
    let schema = evaluated_schema(Arc::clone(&grid));
    let tree = NativeTree::try_new(aggregate(
        evaluated_input(Arc::clone(&grid)),
        sum_grouping(Grouping::By(Arc::new([]))),
    ))
    .unwrap();
    let pool = bounded_pool(64 * 1024);
    let mut execution = executor(&tree, Arc::clone(&pool));
    execution
        .push_evaluated(
            InputId::new(0),
            evaluated_chunk_of(&schema, metric(), 10, vec![Some(2.0)], true),
        )
        .unwrap();
    let output = execution.finish().unwrap();
    assert_eq!(groups_of(&output), vec![unlabelled(vec![(10, Some(2.0))])]);
    assert_eq!(pool.reserved(), 0);
}

/// `quantile` answers what [`crate::aggregate::aggregate_quantile`] answers over the same members,
/// row for row. The input is uneven so that a per-point fold would answer differently.
#[test]
fn quantile_answers_what_the_kernel_answers() {
    let grid = grid(0, 60_000, 6);
    let schema = evaluated_schema(Arc::clone(&grid));
    let members = [
        (
            job_instance_metric("requests", "api", "a"),
            vec![Some(1.0), None, Some(3.0), Some(4.0), None, Some(6.0)],
        ),
        (
            job_instance_metric("requests", "api", "b"),
            vec![None, Some(2.0), Some(5.0), None, Some(2.0), None],
        ),
        (
            job_instance_metric("requests", "db", "c"),
            vec![Some(10.0), Some(20.0), None, None, Some(50.0), Some(60.0)],
        ),
    ];
    let chunks: Vec<EvaluatedChunk> = members
        .iter()
        .map(|(metric, values)| {
            evaluated_chunk_of(&schema, metric.clone(), 0, values.clone(), true)
        })
        .collect();
    for grouping in [
        Grouping::By(Arc::new([])),
        Grouping::By(Arc::new(["job".into()])),
    ] {
        let tree = NativeTree::try_new(aggregate(
            evaluated_input(Arc::clone(&grid)),
            BoundAggregate {
                kind: AggregateKind::Quantile { quantile: 0.9 },
                group: grouping.clone(),
                stage: AggregateStage::Complete,
                field_kind: FieldKind::Float,
            },
        ))
        .unwrap();
        let pool = bounded_pool(1 << 20);
        let mut execution = executor(&tree, Arc::clone(&pool));
        for chunk in &chunks {
            execution
                .push_evaluated(InputId::new(0), chunk.clone())
                .unwrap();
        }
        let output = execution.finish().unwrap();
        assert!(
            !output.is_empty(),
            "{grouping:?}: the quantile answered nothing"
        );

        // The kernel over the same members, with the parameter this node builds: the φ as an
        // unlabelled single-field scalar over every point the input's rows sit at.
        let series: Vec<Series> = chunks.iter().map(|chunk| chunk.series.clone()).collect();
        let parameter_schema = SeriesSchema {
            fields: Arc::from([FieldSpec {
                name: "scalar".into(),
            }]),
            eval_grid: Some(Arc::clone(&grid)),
        };
        let parameter = crate::map::constant_series(
            &parameter_schema,
            GridRange::try_new(Arc::clone(&grid), 0, 6).unwrap(),
            0.9,
        )
        .unwrap();
        let names: Vec<&str> = match &grouping {
            Grouping::By(labels) | Grouping::Without(labels) => {
                labels.iter().map(|label| label.as_ref()).collect()
            }
        };
        let kernel_grouping = match &grouping {
            Grouping::By(_) => crate::aggregate::Grouping::By(&names),
            Grouping::Without(_) => crate::aggregate::Grouping::Without(&names),
        };
        let expected =
            crate::aggregate::aggregate_quantile(&schema, &series, &parameter, kernel_grouping)
                .unwrap();
        drop(names);
        let expected: Vec<EvaluatedChunk> = expected
            .into_iter()
            .map(|series| EvaluatedChunk::try_new(series, true).unwrap())
            .collect();
        assert_eq!(groups_of(&expected), groups_of(&output), "{grouping:?}");
        assert_eq!(pool.reserved(), 0, "{grouping:?}");
    }
}

/// A `quantile`'s parameter covers the points the input holds, not the span between them: two
/// points 99 999 positions apart fit a 64 KiB pool that a dense 800 KB parameter would not.
#[test]
fn quantile_parameter_costs_the_points_held_not_the_span_between_them() {
    let grid = grid(0, 1, 100_000);
    let schema = evaluated_schema(Arc::clone(&grid));
    let tree = NativeTree::try_new(aggregate(
        evaluated_input(Arc::clone(&grid)),
        BoundAggregate {
            kind: AggregateKind::Quantile { quantile: 0.5 },
            group: Grouping::By(Arc::new([])),
            stage: AggregateStage::Complete,
            field_kind: FieldKind::Float,
        },
    ))
    .unwrap();
    let pool = bounded_pool(64 * 1024);
    let mut execution = executor(&tree, Arc::clone(&pool));
    execution
        .push_evaluated(
            InputId::new(0),
            sparse_chunk(
                &schema,
                metric(),
                &[(0, 1), (99_999, 1)],
                vec![1.0, 3.0],
                true,
            ),
        )
        .unwrap();
    let output = execution.finish().unwrap();
    assert_eq!(
        groups_of(&output),
        vec![unlabelled(vec![(0, Some(1.0)), (99_999, Some(3.0))])]
    );
    assert_eq!(pool.reserved(), 0);
}

/// A `quantile` over no input answers nothing, as Prometheus does for `quantile(0.5, m)` over an
/// empty range: its φ parameter is an empty scalar over the grid rather than an error.
#[test]
fn a_quantile_over_no_input_answers_nothing() {
    let grid = grid(0, 60_000, 4);
    let tree = NativeTree::try_new(aggregate(
        evaluated_input(Arc::clone(&grid)),
        BoundAggregate {
            kind: AggregateKind::Quantile { quantile: 0.5 },
            group: Grouping::By(Arc::new([])),
            stage: AggregateStage::Complete,
            field_kind: FieldKind::Float,
        },
    ))
    .unwrap();
    let pool = bounded_pool(1 << 20);
    let mut execution = executor(&tree, Arc::clone(&pool));
    // Nothing is pushed: the fold keeps no member.
    let output = run(&mut execution);
    assert!(
        output.is_empty(),
        "a quantile over no input answered {:?}",
        groups_of(&output)
    );
    assert_eq!(pool.reserved(), 0);
}

/// A window folding a φ read at every point folds its one anchored window with that point's φ: a
/// window holding 1, 2 and 3 answers the φ-quantile of each point's φ.
///
/// The φ is a whole grid of scalars, which only arrives once the input ended: the raw samples are
/// read first, held, and folded when the φ is installed. The pool is empty again afterwards.
#[test]
fn a_parameterized_window_folds_its_window_with_each_points_parameter() {
    let out = grid(0, 1_000, 3);
    // One series of 1, 2 and 3 at 0s, 1s and 2s; the window is anchored at 2s and 10s wide, so it
    // holds all three samples at every point.
    let schema = raw_schema();
    let rows = [(0, 1.0), (1_000, 2.0), (2_000, 3.0)];
    let chunk = raw_chunk(
        &schema,
        &rows.iter().map(|(ts, _)| *ts).collect::<Vec<_>>(),
        &rows.iter().map(|(_, value)| *value).collect::<Vec<_>>(),
        true,
    );
    let quantiles = [0.0, 0.5, 1.0];
    // The φ of each point, read from a second source: 0, 0.5 and 1.
    let phi = evaluated_chunk_of(
        &evaluated_schema(Arc::clone(&out)),
        metric(),
        0,
        quantiles.iter().map(|quantile| Some(*quantile)).collect(),
        true,
    );
    let tree = NativeTree::try_new(parameterized_window(
        input(),
        RangeFunction::QuantileOverTime(0.0),
        10_000,
        Some(2_000),
        scalar_of(evaluated_input_with_source_index(Arc::clone(&out), 1)),
        Arc::clone(&out),
    ))
    .expect("the fixture is a legal tree");
    let pool = bounded_pool(1 << 20);
    let mut execution = executor(&tree, Arc::clone(&pool));
    execution.push_evaluated(InputId::new(1), phi).unwrap();
    execution.push_raw(InputId::new(0), chunk).unwrap();
    let output = execution.finish().unwrap();
    assert_eq!(pool.reserved(), 0, "the fold left the pool holding input");
    // The window holds 1, 2 and 3 at every point, so only the point's φ decides its answer.
    assert_eq!(
        decided(&output),
        vec![(0, Some(1.0)), (1, Some(2.0)), (2, Some(3.0))]
    );
}

/// A window folding `function` whose parameter is read at each output grid point, as
/// `quantile_over_time(scalar(a), m[5m])` is bound.
fn parameterized_window(
    inner: NativeNode,
    function: RangeFunction,
    range_ms: i64,
    anchor_ms: Option<i64>,
    parameter: NativeNode,
    output_grid: Arc<EvalGrid>,
) -> NativeNode {
    let fields = inner
        .output
        .samples()
        .expect("a window reads samples")
        .fields
        .clone();
    let output = NativeType::Samples(Arc::new(SeriesSchema {
        fields,
        eval_grid: Some(Arc::clone(&output_grid)),
    }));
    NativeNode {
        expr: NativeExpr::ParameterizedWindow {
            input: Box::new(inner),
            op: BoundWindow {
                function,
                window: RangeWindow {
                    range_ms,
                    offset_ms: 0,
                    anchor_ms,
                    modifier: None,
                },
                input_grid: None,
                output_grid,
            },
            parameter: Box::new(parameter),
        },
        output,
    }
}

/// The scalar a window reads its per-point φ from is still reserved when the values are built, so
/// the pool has to admit them beside it. A pool that cannot refuses the query instead of letting
/// the values take memory the scalar is charged for.
#[test]
fn a_parameterized_window_reserves_its_values_beside_the_scalar_they_are_read_from() {
    let points = 4_096usize;
    let grid = grid(0, 60_000, points as u64);
    let schema = evaluated_schema(Arc::clone(&grid));
    let raw = raw_schema();
    let tree = NativeTree::try_new(parameterized_window(
        input(),
        RangeFunction::QuantileOverTime(0.5),
        600_000,
        None,
        scalar_of(evaluated_input_with_source_index(Arc::clone(&grid), 1)),
        Arc::clone(&grid),
    ))
    .expect("the fixture is a legal tree");
    let parameter = evaluated_chunk_of(&schema, metric(), 0, vec![Some(0.5); points], true);
    // What the node holds when it reads the values out of the scalar, and the values themselves.
    let scalar = series_bytes(&parameter.series);
    let values = points * std::mem::size_of::<Option<f64>>();
    let run = |pool: Arc<dyn MemoryPool>| -> Result<Vec<EvaluatedChunk>, DataFusionError> {
        let mut execution = executor(&tree, pool);
        execution.push_raw(InputId::new(0), raw_chunk(&raw, &[0], &[1.0], true))?;
        execution.push_evaluated(InputId::new(1), parameter.clone())?;
        execution.finish()
    };

    // The peak the run asks for, measured with a pool that admits everything.
    let watched = Arc::new(GrowCallPool::new(1 << 30));
    let observed: Arc<dyn MemoryPool> = Arc::clone(&watched) as Arc<dyn MemoryPool>;
    let chunks = run(observed).expect("the run fits an unbounded pool");
    // The only sample of the series is in the window of the first ten points; the points beyond
    // reach back before it and get no answer.
    let expected = decided(&chunks);
    assert_eq!(
        expected.len(),
        10,
        "the fold answered {} points",
        expected.len()
    );
    assert!(
        expected.iter().all(|(_, value)| *value == Some(1.0)),
        "a decided point is not the sample the window holds"
    );
    let peak = watched.peak();
    // The values are charged beside the scalar series they are read from, which is still alive.
    assert!(
        peak >= scalar + values,
        "the values were not reserved beside the scalar they are read from: {peak} bytes asked for, \
         {} for the scalar and {values} for the values",
        scalar
    );

    // One byte short of the peak: refused, and nothing is kept.
    let short = bounded_pool(peak - 1);
    let error = run(Arc::clone(&short)).expect_err("the run asked for more than it holds at once");
    assert!(is_resources_exhausted(&error), "{error}");
    assert_eq!(short.reserved(), 0, "a refused fold kept its input");

    // Exactly the peak: the same complete answer.
    let pool = bounded_pool(peak);
    let chunks = run(Arc::clone(&pool)).expect("the peak is what the run holds");
    assert_eq!(
        decided(&chunks),
        expected,
        "the budgeted run answered differently"
    );
    drop(chunks);
    assert_eq!(pool.reserved(), 0, "a complete run kept its input");
}

/// A parameterized window reads its input before the parameter it folds with can answer, so the
/// chunks it reads wait in a queue. Folding one of them settles the node's reservation on what the
/// evaluator keeps, and the chunks still waiting are charged beside it until their turn comes.
#[test]
fn a_parameterized_window_keeps_the_chunks_waiting_for_its_parameter_charged() {
    let grid = grid(0, 1_000, 4);
    let schema = raw_schema();
    let phi = evaluated_chunk_of(
        &evaluated_schema(Arc::clone(&grid)),
        metric(),
        0,
        vec![Some(0.5); 4],
        true,
    );
    // One series in four chunks, of which only the last closes it.
    let chunks: Vec<RawSeriesChunk> = (0..4)
        .map(|row| raw_chunk(&schema, &[row * 1_000], &[row as f64 + 1.0], row == 3))
        .collect();
    let held: Vec<usize> = chunks.iter().map(raw_bytes).collect();
    let tree = NativeTree::try_new(parameterized_window(
        input(),
        RangeFunction::QuantileOverTime(0.5),
        1_000,
        None,
        scalar_of(evaluated_input_with_source_index(Arc::clone(&grid), 1)),
        Arc::clone(&grid),
    ))
    .expect("the fixture is a legal tree");

    // As soon as φ is installed the queue is folded, one chunk at a time, the rest still charged.
    let pool = pool();
    let mut execution = executor(&tree, Arc::clone(&pool));
    for chunk in &chunks {
        execution.push_raw(InputId::new(0), chunk.clone()).unwrap();
    }
    assert!(
        execution.next_chunk().unwrap().is_none(),
        "the window answered before its parameter did"
    );
    execution
        .push_evaluated(InputId::new(1), phi.clone())
        .unwrap();
    execution.end_of_input().unwrap();
    let mut output = vec![
        execution
            .next_chunk()
            .unwrap()
            .expect("the chunks waiting are folded once the parameter answers"),
    ];
    let reserved = execution.state().reserved_bytes();
    assert!(
        reserved >= held[3],
        "the window gave the chunks still waiting back: {reserved} bytes held, one of them alone \
         holds {}",
        held[3]
    );
    assert_eq!(
        reserved,
        pool.reserved(),
        "the nodes' reservations are not what the pool holds"
    );
    while let Some(chunk) = execution.next_chunk().unwrap() {
        output.push(chunk);
    }
    // A window one step wide answers every point with the sample of that same point.
    let expected = decided(&output);
    assert!(
        !expected.is_empty()
            && expected
                .iter()
                .all(|(point, value)| *value == Some(*point as f64 + 1.0)),
        "a fold answered a point with a sample that is not its own: {expected:?}"
    );
    drop(execution);
    assert_eq!(pool.reserved(), 0, "the queue outlived its node");
}

/// A parameterized window holds its input until a `scalar()` parameter answers; the raw chunks of
/// one shared frame bill their shared key, timestamp and sample buffers once, not once per chunk.
/// Chunks that each retain a frame-sized allocation of their own are still billed in full.
#[test]
fn a_parameterized_window_bills_a_shared_raw_buffer_once() {
    const CHUNKS: usize = 32;
    const LEN: usize = 256;
    const ROWS: usize = CHUNKS * LEN;
    let grid = grid(0, LEN as i64, CHUNKS as u64);
    let schema = raw_schema();
    let timestamps = ScalarBuffer::from((0..ROWS).map(|at| at as i64).collect::<Vec<i64>>());
    let values = Float64Array::from((0..ROWS).map(|at| at as f64).collect::<Vec<f64>>());
    let key = Buffer::from_slice_ref(b"series-a".repeat(CHUNKS));
    let shared: Vec<RawSeriesChunk> = (0..CHUNKS)
        .map(|chunk| {
            RawSeriesChunk::try_new(
                &schema,
                key.slice_with_length(chunk * 8, 8),
                Some(metric()),
                RawTimestamps::try_new(timestamps.slice(chunk * LEN, LEN)).unwrap(),
                SeriesFields::one(Samples::from_float(values.slice(chunk * LEN, LEN))),
                chunk + 1 == CHUNKS,
            )
            .unwrap()
        })
        .collect();
    let per_chunk = raw_bytes(&shared[0]);
    let allocation = ROWS * std::mem::size_of::<f64>() * 2;
    assert!(
        per_chunk >= allocation,
        "one chunk of the frame bills {per_chunk} bytes, less than the {allocation} its shared \
         timestamp and sample buffers hold"
    );
    let per_chunk_total = per_chunk.saturating_mul(CHUNKS);
    assert!(
        per_chunk_total > 8 * allocation,
        "billing the shared frame per chunk costs {per_chunk_total} bytes, too little to tell \
         from billing it once"
    );
    // Each chunk keeps a frame-sized allocation of its own alive.
    let independent: Vec<RawSeriesChunk> = (0..CHUNKS)
        .map(|chunk| {
            let timestamps =
                ScalarBuffer::from((0..ROWS).map(|at| at as i64).collect::<Vec<i64>>());
            let values = Float64Array::from((0..ROWS).map(|at| at as f64).collect::<Vec<f64>>());
            RawSeriesChunk::try_new(
                &schema,
                Buffer::from_slice_ref(b"series-a"),
                Some(metric()),
                RawTimestamps::try_new(timestamps.slice(chunk * LEN, LEN)).unwrap(),
                SeriesFields::one(Samples::from_float(values.slice(chunk * LEN, LEN))),
                chunk + 1 == CHUNKS,
            )
            .unwrap()
        })
        .collect();
    assert!(
        raw_bytes(&independent[0]) >= allocation,
        "an independently allocated chunk bills less than the frame-sized buffers it retains"
    );
    let tree = NativeTree::try_new(parameterized_window(
        input(),
        RangeFunction::QuantileOverTime(0.5),
        300,
        None,
        scalar_of(evaluated_input_with_source_index(Arc::clone(&grid), 1)),
        Arc::clone(&grid),
    ))
    .expect("the fixture is a legal tree");
    let parameter = evaluated_chunk_of(
        &evaluated_schema(Arc::clone(&grid)),
        metric(),
        0,
        vec![Some(0.5); CHUNKS],
        true,
    );
    let run = |chunks: &[RawSeriesChunk],
               pool: Arc<dyn MemoryPool>|
     -> Result<Vec<EvaluatedChunk>, DataFusionError> {
        let mut execution = executor(&tree, Arc::clone(&pool));
        for chunk in chunks {
            if let Err(error) = execution.push_raw(InputId::new(0), chunk.clone()) {
                assert_eq!(pool.reserved(), 0, "a refused chunk stayed reserved");
                return Err(error);
            }
            match execution.next_chunk() {
                Ok(None) => {}
                Ok(Some(_)) => {
                    return Err(DataFusionError::Execution(
                        "the window answered before its parameter did".to_string(),
                    ));
                }
                Err(error) => {
                    assert_eq!(pool.reserved(), 0, "a refused chunk stayed reserved");
                    return Err(error);
                }
            }
        }
        execution.push_evaluated(InputId::new(1), parameter.clone())?;
        execution.finish()
    };

    let budget = 4 * allocation;
    assert!(
        budget > allocation && budget < CHUNKS * allocation,
        "the budget {budget} is not between one and {CHUNKS} backing allocations of {allocation} \
         bytes"
    );
    let pool = bounded_pool(budget);
    let shared_output =
        run(&shared, Arc::clone(&pool)).expect("the shared frame fits within the budget");
    assert_eq!(pool.reserved(), 0, "a complete run kept the shared frame");

    let expected: Vec<(usize, Option<f64>)> = (0..CHUNKS)
        .map(|point| {
            let eval_ts = (point * LEN) as i64;
            // `(eval_ts - 300, eval_ts]` holds samples whose values equal their millisecond
            // timestamps: 257 samples at the second point, then 300 samples and their median.
            let median = match point {
                0 => 0.0,
                1 => 128.0,
                _ => eval_ts as f64 - 149.5,
            };
            (point, Some(median))
        })
        .collect();
    let shared_points = decided(&shared_output);
    assert_eq!(
        shared_points.len(),
        CHUNKS,
        "the window answered {} points",
        shared_points.len()
    );
    for ((point, value), (expected_point, expected_value)) in shared_points.iter().zip(&expected) {
        assert_eq!(
            point, expected_point,
            "the window answered point {point} instead of {expected_point}"
        );
        let value = value.expect("a decided grid point carries a value");
        let expected_value = expected_value.expect("every grid point of the fixture is decided");
        assert!(
            (value - expected_value).abs() <= 1e-9,
            "point {point} folded to {value}, expected the window median {expected_value}"
        );
    }

    let refused = bounded_pool(budget);
    let error = run(&independent, Arc::clone(&refused))
        .expect_err("independent frame-sized allocations fit one shared frame's budget");
    assert!(is_resources_exhausted(&error), "{error}");
    assert_eq!(
        refused.reserved(),
        0,
        "a refused independent chunk stayed reserved"
    );

    let large = bounded_pool(1 << 30);
    let independent_output =
        run(&independent, Arc::clone(&large)).expect("the independent chunks fit a large limit");
    assert_eq!(
        decided(&independent_output),
        expected,
        "the independent run answered differently"
    );
    assert_eq!(
        large.reserved(),
        0,
        "a complete run kept the independent chunks"
    );
    drop(shared_output);
    drop(independent_output);
}

/// A window queues raw input while the `scalar()` parameter it folds with is pending. A queued
/// chunk is billed its slot in the deque — the slot carries the `RawSeriesChunk` struct — its
/// labels, its field descriptors and the key, timestamp and sample buffers it references once. A
/// budget of exactly that admits the queue; billing the struct beside the slot as well would need
/// `size_of::<RawSeriesChunk>()` more for each chunk.
#[test]
fn a_queued_raw_chunk_is_billed_its_slot_and_its_buffers_not_its_struct_again() {
    // The deque starts at 4 slots and doubles, and the 33rd chunk is the one that takes it from
    // 32 to 64, so the slots and the chunks' own allocations are billed at different points of
    // the queue.
    const CHUNKS: usize = 33;
    const SLOTS: usize = 64;
    let grid = grid(0, 1, CHUNKS as u64);
    let schema = raw_schema();
    // One float sample per chunk, each chunk holding its key, its timestamps and its sample in
    // buffers of its own.
    let chunks: Vec<RawSeriesChunk> = (0..CHUNKS)
        .map(|chunk| {
            raw_chunk(
                &schema,
                &[chunk as i64],
                &[chunk as f64],
                chunk + 1 == CHUNKS,
            )
        })
        .collect();
    let tree = NativeTree::try_new(parameterized_window(
        input(),
        RangeFunction::QuantileOverTime(0.5),
        1,
        None,
        scalar_of(evaluated_input_with_source_index(Arc::clone(&grid), 1)),
        Arc::clone(&grid),
    ))
    .expect("the fixture is a legal tree");

    // What the queue bills for the chunks it holds: one slot for each of the `SLOTS` the deque
    // holds, one entry for each slot of the allocation map, and for each held chunk its labels,
    // its field descriptors, the list of allocations it references, and each of those allocations
    // once.
    const ALLOCATIONS: usize = 3;
    let identity = std::mem::size_of::<usize>();
    let entry = std::mem::size_of::<(usize, (usize, usize))>();
    let slot = std::mem::size_of::<HeldChunk>();
    let labels = metric_bytes(&metric());
    let sample_buffer = |chunk: &RawSeriesChunk| -> usize {
        chunk
            .fields
            .iter()
            .flat_map(|field| field.segments())
            .map(|segment| match segment.dense() {
                Some(DenseSamplesRef::Float(values)) => buffer_bytes(values.values().inner()),
                _ => panic!("the fixture holds float samples only"),
            })
            .sum()
    };
    let heap = |chunk: &RawSeriesChunk| -> usize {
        // `primary_key`, the timestamp buffer and the sample buffer.
        labels
            + fields_descriptor_bytes(&chunk.fields)
            + ALLOCATIONS * identity
            + buffer_bytes(&chunk.primary_key)
            + buffer_bytes(chunk.time.as_buffer().inner())
            + sample_buffer(chunk)
    };
    let map_slots =
        std::collections::HashMap::<usize, (usize, usize)>::with_capacity(CHUNKS * ALLOCATIONS)
            .capacity();
    let budget: usize = SLOTS * slot + map_slots * entry + chunks.iter().map(heap).sum::<usize>();

    // One chunk pushed and pulled at a time, so only the chunk the window is taking over stands
    // charged at the source beside the queue, and the queue's own charge reaches the budget on the
    // last chunk's hold. The caller keeps the executor, so a refused pull is measured on a live
    // executor rather than on one that is already being dropped.
    let queue = |execution: &mut NativeExecutor| -> Result<(), (usize, DataFusionError)> {
        for (index, chunk) in chunks.iter().enumerate() {
            execution
                .push_raw(InputId::new(0), chunk.clone())
                .expect("the push fits the budget");
            let pulled = execution.next_chunk().map_err(|error| (index, error))?;
            assert!(
                pulled.is_none(),
                "the window answered before its parameter did"
            );
        }
        Ok(())
    };

    // A budget of exactly what the queue bills admits every chunk.
    let tight = bounded_pool(budget);
    let mut execution = executor(&tree, Arc::clone(&tight));
    queue(&mut execution).expect("the queue fits the budget of what it bills");
    {
        let live = execution.state().live.as_ref().expect("the queue is live");
        let RuntimeOp::ParameterizedWindow { held, .. } = &live.root.op else {
            panic!("the root is not the parameterized window the tree built");
        };
        assert_eq!(held.chunks.len(), CHUNKS);
        assert_eq!(
            held.chunks.capacity(),
            SLOTS,
            "{CHUNKS} queued chunks grew the deque to {} slots",
            held.chunks.capacity()
        );
        assert_eq!(
            held.allocations.capacity(),
            map_slots,
            "the allocation map grew to {} slots, not {map_slots}",
            held.allocations.capacity()
        );
        assert_eq!(
            held.bytes, budget,
            "the queue bills {} bytes, not the {budget} its {SLOTS} slots, its {map_slots} map \
             slots and its chunks' allocations hold",
            held.bytes
        );
    }
    assert_eq!(execution.state().reserved_bytes(), budget);
    assert_eq!(tight.reserved(), budget);
    drop(execution);
    assert_eq!(tight.reserved(), 0, "the queue outlived its node");

    // A budget one byte short admits the first `CHUNKS - 1` chunks and refuses the last hold,
    // keeping nothing.
    let short = bounded_pool(budget - 1);
    let mut execution = executor(&tree, Arc::clone(&short));
    let (index, error) =
        queue(&mut execution).expect_err("a budget one byte short admitted the whole queue");
    assert_eq!(
        index,
        CHUNKS - 1,
        "the queue was refused before its last chunk: {error}"
    );
    assert!(is_resources_exhausted(&error), "{error}");
    // Measured before the executor goes: the refusal itself gave the held chunks back.
    assert_eq!(short.reserved(), 0, "the refused queue kept its chunks");
    drop(execution);
}

/// A drain keeps the allocation map's capacity charged while it still holds chunks, gives the map
/// and the deque back with the last chunk, and folds that chunk for its own charge rather than the
/// container its drain released.
#[test]
fn draining_a_held_input_keeps_the_allocation_map_until_the_last_chunk() {
    let pool = Arc::new(GrowCallPool::new(1 << 20));
    let observed: Arc<dyn MemoryPool> = Arc::clone(&pool) as Arc<dyn MemoryPool>;
    let mut state = NodeState::new(
        "native.window at root",
        Arc::new(NodeMetrics::default()),
        &observed,
    );
    let mut held = HeldInput::default();
    let schema = raw_schema();
    for timestamp in [0i64, 60_000] {
        held.hold(
            NativeChunk::Raw(raw_chunk(&schema, &[timestamp], &[1.0], true)),
            &mut state.buffer,
        )
        .unwrap();
    }
    let entry = std::mem::size_of::<(usize, (usize, usize))>();
    let map_capacity = held.allocations.capacity();
    let (_, charge, released) = held.pop().expect("the queue holds two chunks");
    assert_eq!(
        released, charge,
        "a partial drain released more than its chunk's charge"
    );
    state.buffer.shrink(released).unwrap();
    assert_eq!(
        held.chunks.len(),
        1,
        "the partial drain left the wrong queue"
    );
    assert!(
        held.allocations.len() < map_capacity,
        "the allocation map has no spare capacity, so charging it is not what this checks"
    );
    assert_eq!(
        held.allocations.capacity(),
        map_capacity,
        "the partial drain dropped the allocation map's capacity"
    );
    let expected = held.chunks.capacity() * std::mem::size_of::<HeldChunk>()
        + map_capacity * entry
        + held.chunks.iter().map(|chunk| chunk.beside).sum::<usize>()
        + held
            .allocations
            .values()
            .map(|entry| entry.0)
            .sum::<usize>();
    assert_eq!(
        held.bytes, expected,
        "the partial drain stopped billing the allocation map or the chunks it still holds"
    );
    assert_eq!(
        state.buffer.reservation.size(),
        expected,
        "the node's reservation is not what the held queue still bills"
    );
    let owed = held.bytes;
    let container = held.chunks.capacity() * std::mem::size_of::<HeldChunk>()
        + held.allocations.capacity() * entry;
    let (chunk, charge, released) = held.pop().expect("the queue holds one more chunk");
    assert_eq!(
        released, owed,
        "the last drain did not release everything the queue held"
    );
    assert_eq!(
        charge,
        owed - container,
        "the last chunk was charged the container its drain released"
    );
    assert!(
        charge < released,
        "the last chunk's charge did not leave out the container"
    );
    assert_eq!(held.bytes, 0, "the drained queue kept a charge");
    state.buffer.shrink(released).unwrap();
    assert_eq!(observed.reserved(), 0, "the drained queue kept its map");

    // The last chunk is folded after its drain: the fold bills the chunk's own charge, not the
    // container bytes the drain released.
    let grid = grid(0, 60_000, 2);
    let mut evaluator = RangeEvaluator::try_new(
        &schema,
        Arc::clone(&grid),
        RangeWindow {
            range_ms: 60_000,
            offset_ms: 0,
            anchor_ms: None,
            modifier: None,
        },
        RangeFunction::LastOverTime,
    )
    .unwrap();
    let raw = NativeChunk::Raw(chunk);
    let workspace = {
        let NativeChunk::Raw(chunk) = &raw else {
            unreachable!("the fixture chunk is raw samples");
        };
        super::window_workspace_bytes(
            &evaluator,
            super::last_sample_ms(&raw).unwrap(),
            true,
            &chunk.fields,
            chunk
                .metric
                .as_ref()
                .expect("the fixture chunk carries its labels"),
        )
        .unwrap()
    };
    let before = pool.grows("native.window at root").len();
    let folded = state
        .window(&mut evaluator, &mut None, raw, charge, held.bytes)
        .unwrap();
    let grows = pool.grows("native.window at root");
    let fold_grows = &grows[before..];
    assert_eq!(
        fold_grows.first().copied(),
        Some(charge),
        "the fold charged something else first: {fold_grows:?}"
    );
    assert_eq!(
        fold_grows.get(1).copied(),
        Some(workspace),
        "the fold got a different workspace than the chunk needs: {fold_grows:?}"
    );
    assert!(
        folded.is_some(),
        "the closing chunk did not answer on its grid"
    );
    assert_eq!(
        state.buffer.reservation.size(),
        evaluator.retained_bytes(),
        "the fold did not settle on what its evaluator retains"
    );
    assert_eq!(
        observed.reserved(),
        evaluator.retained_bytes(),
        "the pool does not hold what the fold retains"
    );
    drop(state);
    assert_eq!(observed.reserved(), 0, "the fold outlived its node");
}

/// A parameterized window still holding chunks it read before its parameter answered owes their
/// folds, so it is not settled even with an empty queue and no merge to flush.
#[test]
fn a_parameterized_window_holding_chunks_is_not_settled() {
    let pool = pool();
    let metrics = Arc::new(NodeMetrics::default());
    let mut state = NodeState::new("native.window at root", Arc::clone(&metrics), &pool);
    let mut held = HeldInput::default();
    held.hold(
        NativeChunk::Raw(raw_chunk(&raw_schema(), &[0], &[1.0], true)),
        &mut state.buffer,
    )
    .unwrap();
    let node = RuntimeNode {
        metrics: Arc::clone(&metrics),
        op: RuntimeOp::ParameterizedWindow {
            input: Box::new(RuntimeNode {
                metrics,
                op: RuntimeOp::Scalar,
            }),
            parameter: None,
            window: None,
            merge: None,
            held,
            state,
        },
    };
    assert!(
        !node.settled(&[]),
        "a parameterized window holding chunks reported settled"
    );
    drop(node);
    assert_eq!(pool.reserved(), 0, "the node kept its held chunk");
}

/// A parameterized window over a map holds the complementary fragments of one label set while its
/// per-point φ comes from `scalar()` over a collecting window. That window flushes only once its
/// own input settled, in the same ending pass that finds this window's input already drained into
/// it; the fragments must still be collected and merged before the fold, not folded one by one.
/// Merged, `{1, 3}` answers φ = 0.5 with 2 at the one output point; folded separately, the two
/// pieces answer 1 and 3 as two answers for the one label set.
#[test]
fn a_parameterized_window_merges_complementary_fragments_held_for_a_collecting_parameter() {
    let inner_grid = grid(0, 60_000, 2);
    let outer_grid = grid(60_000, 60_000, 1);
    let schema = evaluated_schema(Arc::clone(&inner_grid));
    // `abs` drops the names, so both sources map onto `{job="x"}`, each holding one of the two
    // complementary samples the label set is made of.
    let matrix = map(evaluated_input(Arc::clone(&inner_grid)), vec![MathOp::Abs]);
    // `scalar(sum_over_time(abs(phi)[10m]))`: a collecting window above a map, so φ arrives only
    // after that window flushed its own collected input.
    let parameter = scalar_of(window_with(
        map(
            evaluated_input_with_source_index(Arc::clone(&outer_grid), 1),
            vec![MathOp::Abs],
        ),
        RangeFunction::SumOverTime,
        600_000,
        Some(Arc::clone(&outer_grid)),
        Arc::clone(&outer_grid),
    ));
    let tree = NativeTree::try_new(NativeNode {
        expr: NativeExpr::ParameterizedWindow {
            input: Box::new(matrix),
            op: BoundWindow {
                function: RangeFunction::QuantileOverTime(0.0),
                window: RangeWindow {
                    range_ms: 120_000,
                    offset_ms: 0,
                    anchor_ms: None,
                    modifier: None,
                },
                input_grid: Some(Arc::clone(&inner_grid)),
                output_grid: Arc::clone(&outer_grid),
            },
            parameter: Box::new(parameter),
        },
        output: evaluated(Arc::clone(&outer_grid)),
    })
    .expect("the fixture is a legal tree");
    let pool = pool();
    let mut execution = executor(&tree, Arc::clone(&pool));
    execution
        .push_evaluated(
            InputId::new(0),
            evaluated_chunk_of(
                &schema,
                named_metric("a", "x"),
                0,
                vec![Some(1.0), None],
                true,
            ),
        )
        .unwrap();
    execution
        .push_evaluated(
            InputId::new(0),
            evaluated_chunk_of(
                &schema,
                named_metric("b", "x"),
                0,
                vec![None, Some(3.0)],
                true,
            ),
        )
        .unwrap();
    execution
        .push_evaluated(
            InputId::new(1),
            evaluated_chunk_of(
                &evaluated_schema(Arc::clone(&outer_grid)),
                metric(),
                0,
                vec![Some(0.5)],
                true,
            ),
        )
        .unwrap();
    // Nothing settles while the parameter's collecting window has not flushed.
    assert!(
        execution.next_chunk().unwrap().is_none(),
        "the window answered before its parameter's collecting window flushed"
    );
    execution.end_of_input().unwrap();
    let answer = execution
        .next_chunk()
        .unwrap()
        .expect("the window answers once its parameter arrived");
    assert_eq!(
        decided(std::slice::from_ref(&answer)),
        vec![(0, Some(2.0))],
        "the window folded the complementary fragments one by one instead of as one series"
    );
    assert_eq!(
        answer.series.metric.name(),
        None,
        "abs dropped the metric name"
    );
    assert_eq!(answer.series.metric.get("job"), Some("x"));
    assert!(answer.is_last, "the merged label set closed on its answer");
    assert!(
        execution.next_chunk().unwrap().is_none(),
        "the one merged label set answered more than once"
    );
    assert_eq!(pool.reserved(), 0, "the run kept its input");
}

/// A `Complete` aggregate over `inner` whose one argument is read per point from `parameter`.
fn parameterized_aggregate(
    inner: NativeNode,
    op: BoundAggregate,
    parameter: NativeNode,
) -> NativeNode {
    let fields = inner
        .output
        .samples()
        .expect("a parameterized aggregate reads samples")
        .fields
        .clone();
    let grid = inner
        .output
        .grid()
        .expect("a parameterized aggregate reads an evaluated vector")
        .clone();
    let output = NativeType::Samples(Arc::new(SeriesSchema {
        fields,
        eval_grid: Some(grid),
    }));
    NativeNode {
        expr: NativeExpr::ParameterizedAggregate {
            input: Box::new(inner),
            op,
            parameter: Box::new(parameter),
        },
        output,
    }
}

/// A `Complete` `quantile` grouped as `group` whose `φ` is read at every grid point.
fn per_point_quantile(group: Grouping) -> BoundAggregate {
    BoundAggregate {
        // Unused: the fold reads `φ` from its parameter, as a parameterized `topk` carries an
        // unused `k`.
        kind: AggregateKind::Quantile { quantile: 0.0 },
        group,
        stage: AggregateStage::Complete,
        field_kind: FieldKind::Float,
    }
}

/// The value `answer` decided at `point`, from the one group at `index`.
fn value_at(answer: &[GroupResult], index: usize, point: usize) -> Option<f64> {
    answer[index]
        .2
        .iter()
        .find(|(at, _)| *at == point)
        .map(|(_, value)| *value)
        .unwrap_or_else(|| panic!("group {index} answered no value at point {point}"))
}

/// A `quantile` reads `φ = time() / 120` (0, 0.5, 1) at every step and answers there what the fold
/// bound to that step's `φ` answers, grouped `by (job)` and ungrouped.
#[test]
fn a_quantile_reads_its_parameter_at_every_grid_point() {
    let grid = grid(0, 60_000, 3);
    let schema = evaluated_schema(Arc::clone(&grid));
    let members = [
        (
            job_instance_metric("requests", "api", "a"),
            vec![Some(1.0); 3],
        ),
        (
            job_instance_metric("requests", "db", "b"),
            vec![Some(10.0); 3],
        ),
    ];
    let chunks: Vec<EvaluatedChunk> = members
        .iter()
        .map(|(metric, values)| {
            evaluated_chunk_of(&schema, metric.clone(), 0, values.clone(), true)
        })
        .collect();
    // `time() / 120` over this grid is `0`, `0.5`, `1`: `time()` reports seconds since the epoch and
    // the grid steps a minute.
    let per_point = scalar_binary(
        eval_time(None, Arc::clone(&grid)),
        scalar(120.0, Arc::clone(&grid)),
        binary_matching(BinaryOp::Div),
    );
    let quantiles = [0.0, 0.5, 1.0];
    let run = |root: NativeNode| {
        let tree = NativeTree::try_new(root).expect("the fixture is a legal tree");
        let pool = bounded_pool(1 << 20);
        let mut execution = executor(&tree, Arc::clone(&pool));
        for chunk in &chunks {
            execution
                .push_evaluated(InputId::new(0), chunk.clone())
                .unwrap();
        }
        let output = execution.finish().unwrap();
        assert_eq!(pool.reserved(), 0, "the fold left the pool holding input");
        groups_of(&output)
    };
    for grouping in [
        Grouping::By(Arc::new([])),
        Grouping::By(Arc::new(["job".into()])),
    ] {
        let answer = run(parameterized_aggregate(
            evaluated_input(Arc::clone(&grid)),
            per_point_quantile(grouping.clone()),
            per_point.clone(),
        ));
        let bound = quantiles.map(|quantile| {
            run(aggregate(
                evaluated_input(Arc::clone(&grid)),
                BoundAggregate {
                    kind: AggregateKind::Quantile { quantile },
                    group: grouping.clone(),
                    stage: AggregateStage::Complete,
                    field_kind: FieldKind::Float,
                },
            ))
        });
        assert_eq!(answer.len(), bound[0].len(), "{grouping:?}");
        for (index, group) in answer.iter().enumerate() {
            // The same group in each separately computed answer, by its tags.
            assert_eq!(group.0, bound[0][index].0, "{grouping:?}");
            assert_eq!(group.1, bound[0][index].1, "{grouping:?}");
            let answered: Vec<Option<f64>> = (0..quantiles.len())
                .map(|point| value_at(&answer, index, point))
                .collect();
            let separately: Vec<Option<f64>> = (0..quantiles.len())
                .map(|point| value_at(&bound[point], index, point))
                .collect();
            assert_eq!(answered, separately, "{grouping:?} at {index}");
        }
    }
    // The one group over both members: half of `{1, 10}` is `5.5`, and the ends are the ends.
    let ungrouped = run(parameterized_aggregate(
        evaluated_input(Arc::clone(&grid)),
        per_point_quantile(Grouping::By(Arc::new([]))),
        per_point,
    ));
    assert_eq!(
        ungrouped,
        vec![unlabelled(vec![
            (0, Some(1.0)),
            (1, Some(5.5)),
            (2, Some(10.0)),
        ])]
    );
}

/// A NaN `φ` answers NaN at that step, as Prometheus' `quantile` does: `scalar(foo)` is NaN where
/// `foo` holds no float, so the parameter covers every step.
#[test]
fn a_quantile_answers_nan_where_its_parameter_is_nan() {
    let grid = grid(0, 60_000, 3);
    let schema = evaluated_schema(Arc::clone(&grid));
    // `foo` holds a sample at the first and last step and none in between, so `scalar(foo)` is the
    // value it holds there and NaN at the step it holds none.
    let foo = scalar_of(evaluated_input_with_source_index(Arc::clone(&grid), 1));
    let tree = NativeTree::try_new(parameterized_aggregate(
        evaluated_input(Arc::clone(&grid)),
        per_point_quantile(Grouping::By(Arc::new([]))),
        foo,
    ))
    .unwrap();
    let pool = bounded_pool(1 << 20);
    let mut execution = executor(&tree, Arc::clone(&pool));
    let parameter = execution.state().input_ids(1).next().unwrap();
    execution
        .push_evaluated(
            parameter,
            evaluated_chunk_of(&schema, metric(), 0, vec![Some(0.5), None, Some(1.0)], true),
        )
        .unwrap();
    for (metric, value) in [
        (job_instance_metric("requests", "api", "a"), 1.0),
        (job_instance_metric("requests", "db", "b"), 10.0),
    ] {
        execution
            .push_evaluated(
                InputId::new(0),
                evaluated_chunk_of(&schema, metric, 0, vec![Some(value); 3], true),
            )
            .unwrap();
    }
    let output = execution.finish().unwrap();
    let values = decided(&output);
    assert_eq!(values.len(), 3, "every step holds a sample");
    assert_eq!(values[0].1, Some(5.5));
    assert!(
        values[1].1.is_some_and(f64::is_nan),
        "the NaN step answered {:?} rather than NaN",
        values[1].1
    );
    assert_eq!(values[2].1, Some(10.0));
    assert_eq!(pool.reserved(), 0);
}

/// An input that ends with its last chunk still queued is refused as truncated rather than folded:
/// the fold waits for its parameter and has not read the chunk when the input ends.
#[test]
fn a_quantile_refuses_a_queued_chunk_that_never_closed() {
    let grid = grid(0, 60_000, 3);
    let schema = evaluated_schema(Arc::clone(&grid));
    // The parameter is `scalar(foo)` over a source of its own, which answers only once that source
    // has ended: neither leaf has been drained when the caller ends the input.
    let parameter_tree = scalar_of(evaluated_input_with_source_index(Arc::clone(&grid), 1));
    let tree = NativeTree::try_new(parameterized_aggregate(
        evaluated_input(Arc::clone(&grid)),
        per_point_quantile(Grouping::By(Arc::new([]))),
        parameter_tree,
    ))
    .unwrap();
    let pool = pool();
    let mut execution = executor(&tree, Arc::clone(&pool));
    let parameter = execution.state().input_ids(1).next().unwrap();
    // `foo` closes properly, so the only truncation is the fold's own input.
    execution
        .push_evaluated(
            parameter,
            evaluated_chunk_of(&schema, metric(), 0, vec![Some(0.5); 3], true),
        )
        .unwrap();
    // The fold's input never sends the chunk that closes its series.
    execution
        .push_evaluated(
            InputId::new(0),
            evaluated_chunk_of(
                &schema,
                metric(),
                0,
                vec![Some(1.0), Some(2.0), Some(3.0)],
                false,
            ),
        )
        .unwrap();

    let error = execution
        .finish()
        .expect_err("an input that ended mid-series was folded");
    assert!(
        error
            .to_string()
            .contains("ended before the last chunk of a series"),
        "the fold reported {error} instead of a truncated input"
    );
    assert_eq!(pool.reserved(), 0);
}

/// A `quantile` bills its `time()` parameter across the handoff and while the kernel copies it into
/// `(position, φ)` pairs: a pool of `POINTS` bytes is refused by the parameter's source, `24 *
/// POINTS` after the handoff, and `64 * POINTS` answers and ends empty.
#[test]
fn a_parameterized_quantile_bills_the_parameter_it_holds() {
    // Eight bytes a point for the values alone, and the axis, the validity slots and the descriptor
    // on top of them; the kernel's copy is two pairs of eight bytes a point on top of that.
    const POINTS: usize = 1 << 16;
    let grid = grid(0, 1_000, POINTS as u64);
    let schema = evaluated_schema(Arc::clone(&grid));
    let tree = NativeTree::try_new(parameterized_aggregate(
        evaluated_input(Arc::clone(&grid)),
        per_point_quantile(Grouping::By(Arc::new([]))),
        eval_time(None, Arc::clone(&grid)),
    ))
    .unwrap();
    for (budget, fits) in [(POINTS, false), (24 * POINTS, false), (64 * POINTS, true)] {
        let pool = bounded_pool(budget);
        let mut execution = executor(&tree, Arc::clone(&pool));
        execution
            .push_evaluated(
                InputId::new(0),
                evaluated_chunk_of(&schema, metric(), 0, vec![Some(1.0)], true),
            )
            .unwrap();
        let result = execution.finish();
        if fits {
            assert!(
                result.is_ok(),
                "a pool that holds the parameter refused it: {:?}",
                result.err()
            );
        } else {
            let error = result.expect_err("a parameter that does not fit the pool was admitted");
            assert!(
                matches!(error.find_root(), DataFusionError::ResourcesExhausted(_)),
                "the parameter was not reserved before it was held: {error}"
            );
        }
        assert_eq!(pool.reserved(), 0, "the query left the pool holding memory");
    }
}

/// A `quantile` bills the buffer its chunks slice once, not once per chunk: 2000 one-row slices of
/// one 16 KB buffer cost about 32 MB billed per chunk, past the 4 MiB pool, and under a megabyte
/// billed once. The same holds when `φ` is `scalar()` of another source and the fold retains its
/// input while it waits; chunks left in the source queue would each be billed the whole buffer.
#[test]
fn a_quantile_bills_a_shared_buffer_once() {
    const ROWS: usize = 2_000;
    const POOL: usize = 4 * 1024 * 1024;
    let grid = grid(0, 1, ROWS as u64);
    let schema = evaluated_schema(Arc::clone(&grid));
    let batch = Float64Array::from((0..ROWS).map(|row| row as f64).collect::<Vec<f64>>());
    let chunks: Vec<EvaluatedChunk> = (0..ROWS)
        .map(|row| {
            evaluated_array_chunk_of(&schema, metric(), row, batch.slice(row, 1), row + 1 == ROWS)
        })
        .collect();
    // A one-row chunk billed for the buffer it slices, not the eight bytes it holds.
    let per_chunk = series_bytes(&chunks[0].series);
    assert!(
        per_chunk >= ROWS * std::mem::size_of::<f64>(),
        "a one-row chunk is charged {per_chunk} bytes, less than the {} the buffer it is a slice of \
         holds, so this test is not reproducing the per-chunk billing it is about",
        ROWS * std::mem::size_of::<f64>()
    );
    let per_chunk_total = per_chunk.saturating_mul(ROWS);
    assert!(
        per_chunk_total > 7 * POOL,
        "billing each chunk for its buffer costs {per_chunk_total} bytes, which a {POOL}-byte pool \
         would admit, so this input does not reproduce the double billing"
    );

    // The φ the statement evaluates: the one closed series of the second source, which `scalar()`
    // answers with a value a point for once that source ended.
    let parameter = || {
        (
            InputId::new(1),
            evaluated_chunk_of(&schema, metric(), 0, vec![Some(0.5); ROWS], true),
        )
    };
    // A pull after each push keeps the pool to what the nodes retain, not the whole input stream.
    let run = |tree: &NativeTree,
               parameter: Option<(InputId, EvaluatedChunk)>,
               pool: Arc<dyn MemoryPool>| {
        let mut execution = executor(tree, Arc::clone(&pool));
        if let Some((input, parameter)) = parameter {
            execution.push_evaluated(input, parameter).unwrap();
        }
        for chunk in &chunks {
            execution
                .push_evaluated(InputId::new(0), chunk.clone())
                .unwrap();
            assert!(
                execution.next_chunk().unwrap().is_none(),
                "the fold answered early"
            );
        }
        let output = execution.finish().unwrap();
        assert_eq!(
            pool.reserved(),
            0,
            "the fold left the pool holding input it was finished with"
        );
        output
    };
    let bound = |kind: AggregateKind| {
        NativeTree::try_new(aggregate(
            evaluated_input(Arc::clone(&grid)),
            BoundAggregate {
                kind,
                group: Grouping::By(Arc::new([])),
                stage: AggregateStage::Complete,
                field_kind: FieldKind::Float,
            },
        ))
        .unwrap()
    };
    let minimum = run(&bound(AggregateKind::Min), None, bounded_pool(POOL));
    let quantile = run(
        &bound(AggregateKind::Quantile { quantile: 0.5 }),
        None,
        bounded_pool(POOL),
    );
    let per_point = run(
        &NativeTree::try_new(parameterized_aggregate(
            evaluated_input(Arc::clone(&grid)),
            per_point_quantile(Grouping::By(Arc::new([]))),
            scalar_of(evaluated_input_with_source_index(Arc::clone(&grid), 1)),
        ))
        .unwrap(),
        Some(parameter()),
        bounded_pool(POOL),
    );
    // Every point of this input holds exactly one value, so the φ-quantile of a point is that value
    // and all three aggregates answer the same series.
    assert_eq!(groups_of(&quantile), groups_of(&minimum));
    assert_eq!(groups_of(&per_point), groups_of(&minimum));
}

/// A `quantile` bills the buffer a one-row slice keeps resident, not just its row, and bills it
/// once: a second slice of the same batch costs only its descriptors.
#[test]
fn a_quantile_bills_the_allocation_its_slices_point_into_once() {
    const ROWS: usize = 100_000;
    // What the batch's values occupy, and so what one chunk of it keeps alive however few rows it
    // holds of it.
    let residency = ROWS * std::mem::size_of::<f64>();
    let grid = grid(0, 1, ROWS as u64);
    let schema = evaluated_schema(Arc::clone(&grid));
    let batch = Float64Array::from((0..ROWS).map(|row| row as f64).collect::<Vec<f64>>());
    let tree = NativeTree::try_new(aggregate(
        evaluated_input(Arc::clone(&grid)),
        BoundAggregate {
            kind: AggregateKind::Quantile { quantile: 0.5 },
            group: Grouping::By(Arc::new([])),
            stage: AggregateStage::Complete,
            field_kind: FieldKind::Float,
        },
    ))
    .unwrap();
    let pool = bounded_pool(16 * residency);
    let mut execution = executor(&tree, Arc::clone(&pool));

    // The first row of the batch, which is a slice of the whole buffer.
    execution
        .push_evaluated(
            InputId::new(0),
            evaluated_array_chunk_of(&schema, metric(), 0, batch.slice(0, 1), false),
        )
        .unwrap();
    assert!(
        execution.next_chunk().unwrap().is_none(),
        "the quantile answered before its input ended"
    );
    let one = execution.state().reserved_bytes();
    assert!(
        one >= residency,
        "a retained chunk holding one row of a {residency}-byte buffer is charged {one} bytes, less \
         than the buffer it keeps alive"
    );

    // A second row of the same buffer: the same allocation, sliced again.
    let second = evaluated_array_chunk_of(&schema, metric(), 1, batch.slice(1, 1), true);
    execution
        .push_evaluated(InputId::new(0), second.clone())
        .unwrap();
    assert!(
        execution.next_chunk().unwrap().is_none(),
        "the quantile answered before its input ended"
    );
    let both = execution.state().reserved_bytes();
    assert!(
        both < residency + residency / 2,
        "two chunks slicing one {residency}-byte buffer are charged {both} bytes, so the buffer is \
         counted once per chunk rather than once"
    );
    // The second chunk costs exactly its descriptors and its slot in the vector: the buffer it
    // slices is already billed.
    let second_cost = both.saturating_sub(one);
    let expected = super::chunk_bytes_beside_samples(&second.series)
        .saturating_add(std::mem::size_of::<Series>());
    assert!(
        second_cost <= expected,
        "the second chunk of one allocation cost {second_cost} bytes, more than the {expected} its \
         own descriptors and one slot hold"
    );

    // Both rows are one member of the one group, so each point answers from its own row.
    let output = execution.finish().unwrap();
    assert_eq!(
        groups_of(&output),
        vec![unlabelled(vec![(0, Some(0.0)), (1, Some(1.0))])]
    );
    assert_eq!(pool.reserved(), 0);
}

/// A `quantile` skips histogram samples and records the same info as `min`, as Prometheus does.
#[test]
fn a_quantile_skips_histogram_samples_and_reports_it_like_min() {
    let grid = grid(0, 60_000, 2);
    let schema = evaluated_schema(Arc::clone(&grid));
    for (kind, expected_info) in [
        (
            AggregateKind::Quantile { quantile: 0.5 },
            "quantile: ignored native histogram samples",
        ),
        (AggregateKind::Min, "min: ignored native histogram samples"),
    ] {
        let tree = NativeTree::try_new(aggregate(
            evaluated_input(Arc::clone(&grid)),
            BoundAggregate {
                kind,
                group: Grouping::By(Arc::new([])),
                stage: AggregateStage::Complete,
                field_kind: FieldKind::Float,
            },
        ))
        .unwrap();
        let collector = common_query::promql_annotations::PromqlAnnotationCollector::default();
        let mut state = NativeExecutionState::try_new(&tree, pool(), None).unwrap();
        state.set_annotations(Some(collector.clone()));
        let mut execution = NativeExecutor::new(state);
        execution
            .push_evaluated(
                InputId::new(0),
                evaluated_histogram_chunk_of(
                    &schema,
                    metric(),
                    0,
                    vec![Some(0), None],
                    &histogram_table(1, 2),
                    true,
                ),
            )
            .unwrap();
        let output = run(&mut execution);
        assert!(
            output.is_empty(),
            "{kind:?} answered a group it had no value for: {:?}",
            groups_of(&output)
        );
        let mut warnings = Vec::new();
        let mut infos = Vec::new();
        collector.append_to(&mut warnings, &mut infos);
        assert!(warnings.is_empty(), "{kind:?}: {warnings:?}");
        assert_eq!(infos, vec![expected_info.to_string()], "{kind:?}");
    }
}

/// `quantile` has no mergeable state, so validation refuses a `Partial` or `Final` stage and the
/// runtime only ever starts `Complete`.
#[test]
fn a_quantile_stage_the_runtime_does_not_compute_is_named() {
    let grid = || grid(0, 60_000, 4);
    let schema = || evaluated_schema(grid());
    // A `Sum` state layout is enough to build the stage's tree.
    let (state_kind, components) =
        crate::native::plan::aggregate_state_binding(AggregateKind::Sum, FieldKind::Float).unwrap();
    let state_schema = || {
        Arc::new(AggregateStateSchema {
            group: Grouping::By(Arc::new([])),
            kind: state_kind,
            components: components.clone().into(),
            accumulators: schema().fields.clone(),
            grid: grid(),
        })
    };
    let state_input = || NativeNode {
        expr: NativeExpr::Input(BoundInput {
            output: NativeType::AggregateState(state_schema()),
            source_index: 0,
            ordering: SeriesOrdering::Contiguous,
            time_unit: Default::default(),
        }),
        output: NativeType::AggregateState(state_schema()),
    };
    let quantile_node = |stage| {
        let (input, output) = match stage {
            AggregateStage::Complete => (evaluated_input(grid()), evaluated(grid())),
            AggregateStage::Partial => (
                evaluated_input(grid()),
                NativeType::AggregateState(state_schema()),
            ),
            AggregateStage::Final => (state_input(), evaluated(grid())),
        };
        aggregate_with_output(
            input,
            BoundAggregate {
                kind: AggregateKind::Quantile { quantile: 0.5 },
                group: Grouping::By(Arc::new([])),
                stage,
                field_kind: FieldKind::Float,
            },
            output,
        )
    };
    for stage in [AggregateStage::Partial, AggregateStage::Final] {
        let error = match NativeTree::try_new(quantile_node(stage)) {
            Ok(_) => panic!("the tree accepted a {stage:?} Quantile aggregate"),
            Err(error) => error,
        };
        assert!(
            matches!(error, DataFusionError::NotImplemented(_)),
            "{stage:?}: {error}"
        );
        let message = error.to_string();
        assert!(message.contains("Quantile"), "{stage:?}: {message}");
        assert!(
            message.contains("aggregate state is not defined"),
            "{stage:?}: {message}"
        );
    }
    // The `Complete` stage of the same kind is what this runtime does compute.
    let complete = NativeTree::try_new(quantile_node(AggregateStage::Complete))
        .expect("a complete quantile is a legal tree");
    assert!(
        NativeExecutionState::try_new(&complete, pool(), None).is_ok(),
        "the runtime rejected a Complete quantile"
    );

    let out = grid();
    let group = Grouping::By(Arc::new(["job".into()]));
    let state = Arc::new(AggregateStateSchema {
        group: group.clone(),
        kind: datatypes::series::aggregate_state::AggregateStateKind::Sum,
        components: Arc::from([
            datatypes::series::aggregate_state::StateComponent::Value,
            datatypes::series::aggregate_state::StateComponent::Compensation,
        ]),
        accumulators: fields(),
        grid: Arc::clone(&out),
    });
    let partial_tree = NativeTree::try_new(NativeNode {
        expr: NativeExpr::Aggregate {
            input: Box::new(evaluated_input(Arc::clone(&out))),
            op: BoundAggregate {
                kind: AggregateKind::Sum,
                group,
                stage: AggregateStage::Partial,
                field_kind: FieldKind::Float,
            },
        },
        output: NativeType::AggregateState(state),
    })
    .unwrap();
    assert!(
        NativeExecutionState::try_new(&partial_tree, pool(), None).is_ok(),
        "the runtime rejected a Partial aggregate"
    );
}

/// An aggregate above a collecting window waits for the window's merge, not just for the input to
/// end.
#[test]
fn an_aggregate_above_a_collecting_window_waits_for_the_merge() {
    let grid = grid(0, 60_000, 4);
    let schema = evaluated_schema(Arc::clone(&grid));
    let tree = || {
        NativeTree::try_new(aggregate(
            window_with(
                broadcast_right(
                    evaluated_input(Arc::clone(&grid)),
                    2.0,
                    BinaryOp::Mul,
                    false,
                ),
                RangeFunction::LastOverTime,
                60_000,
                Some(Arc::clone(&grid)),
                Arc::clone(&grid),
            ),
            sum_grouping(Grouping::By(Arc::new([]))),
        ))
        .unwrap()
    };

    let mut execution = executor(&tree(), pool());
    // Two series that only differ by name, each holding half of the grid the other leaves empty:
    // after the name is dropped they are one series only once merged.
    execution
        .push_evaluated(
            InputId::new(0),
            evaluated_chunk_of(
                &schema,
                named_metric("requests", "x"),
                0,
                vec![Some(1.0), Some(2.0)],
                true,
            ),
        )
        .unwrap();
    assert!(
        execution.next_chunk().unwrap().is_none(),
        "the aggregate answered before the window above it had merged"
    );
    execution
        .push_evaluated(
            InputId::new(0),
            evaluated_chunk_of(
                &schema,
                named_metric("requests_total", "x"),
                2,
                vec![Some(3.0), Some(4.0)],
                true,
            ),
        )
        .unwrap();

    let out = run(&mut execution);
    assert_eq!(
        decided(&out),
        vec![
            (0, Some(2.0)),
            (1, Some(4.0)),
            (2, Some(6.0)),
            (3, Some(8.0)),
        ],
        "the aggregate did not fold the merged window result"
    );
    assert_eq!(execution.state().reserved_bytes(), 0);
}

fn vector_op(inner: NativeNode, op: BoundVectorOp) -> NativeNode {
    let output = inner.output.clone();
    NativeNode {
        expr: NativeExpr::Vector {
            input: Box::new(inner),
            op,
        },
        output,
    }
}

#[test]
fn count_values_runtime_rejects_grouping_by_another_value_field() {
    let grid = grid(0, 60_000, 1);
    let input = instant(raw_input_of(2), 60_000, 0, Arc::clone(&grid));
    let tree = NativeTree::try_new(vector_op(
        input,
        BoundVectorOp::CountValues {
            label: "sample".into(),
            group: Grouping::By(Arc::from([Arc::<str>::from("v1")])),
        },
    ))
    .unwrap();
    let error = NativeExecutionState::try_new(&tree, pool(), None)
        .err()
        .expect("grouping by another value field is unsupported");
    assert!(
        matches!(error, DataFusionError::NotImplemented(_)),
        "{error}"
    );
    assert!(
        error
            .to_string()
            .contains("aggregate by value field requires a per-point label/schema adapter"),
        "{error}"
    );
}

#[test]
fn count_values_runtime_accepts_grouping_by_its_target_label() {
    let grid = grid(0, 60_000, 1);
    let tree = NativeTree::try_new(vector_op(
        instant(input(), 60_000, 0, Arc::clone(&grid)),
        BoundVectorOp::CountValues {
            label: "v0".into(),
            group: Grouping::By(Arc::from([Arc::<str>::from("v0")])),
        },
    ))
    .unwrap();
    let mut execution = executor(&tree, pool());
    execution
        .push_raw(
            InputId::new(0),
            raw_chunk(&raw_schema(), &[0], &[3.0], true),
        )
        .unwrap();
    let chunks = run(&mut execution);
    assert_eq!(chunks.len(), 1);
    assert_eq!(chunks[0].series.metric.get("v0"), Some("3"));
    assert_eq!(decided(&chunks), vec![(0, Some(1.0))]);
}

#[test]
fn topk_runtime_rejects_grouping_by_a_value_field() {
    let grid = grid(0, 60_000, 1);
    let input = instant(input(), 60_000, 0, Arc::clone(&grid));
    let tree = NativeTree::try_new(vector_op(
        input,
        BoundVectorOp::TopK {
            k: 1.0,
            top: true,
            group: Grouping::By(Arc::from([Arc::<str>::from("v0")])),
        },
    ))
    .unwrap();
    let error = NativeExecutionState::try_new(&tree, pool(), None)
        .err()
        .expect("grouping by a value field is unsupported");
    assert!(
        matches!(error, DataFusionError::NotImplemented(_)),
        "{error}"
    );
    assert!(
        error
            .to_string()
            .contains("aggregate by value field requires a per-point label/schema adapter"),
        "{error}"
    );
}

#[test]
fn topk_runtime_accepts_grouping_by_a_label() {
    let grid = grid(0, 60_000, 1);
    let input = instant(input(), 60_000, 0, Arc::clone(&grid));
    let tree = NativeTree::try_new(vector_op(
        input,
        BoundVectorOp::TopK {
            k: 1.0,
            top: true,
            group: Grouping::By(Arc::from([Arc::<str>::from("host")])),
        },
    ))
    .unwrap();
    NativeExecutionState::try_new(&tree, pool(), None).expect("a label grouping stays supported");
}

/// The positions a series decided, with their values.
type Decided = Vec<(usize, Option<f64>)>;

/// The values a chunk stream decided, by the `job` label of the series that holds them.
fn decided_by_job(chunks: &[EvaluatedChunk]) -> Vec<(String, Decided)> {
    chunks
        .iter()
        .map(|chunk| {
            (
                chunk
                    .series
                    .metric
                    .get("job")
                    .unwrap_or_default()
                    .to_string(),
                decided(std::slice::from_ref(chunk)),
            )
        })
        .collect()
}

/// `topk` ranks the whole vector at each point, so a series that arrives in several chunks is one
/// candidate, and the reservation is given back once the kept series are handed over.
#[test]
fn topk_ranks_whole_series_at_each_point() {
    let grid = grid(0, 60_000, 3);
    let schema = evaluated_schema(Arc::clone(&grid));
    let tree = NativeTree::try_new(vector_op(
        evaluated_input(Arc::clone(&grid)),
        BoundVectorOp::TopK {
            k: 1.0,
            top: true,
            group: Grouping::By(Arc::from([])),
        },
    ))
    .unwrap();
    let pool = pool();
    let mut execution = executor(&tree, Arc::clone(&pool));
    for chunk in [
        evaluated_chunk_of(
            &schema,
            named_metric("m", "a"),
            0,
            vec![Some(1.0), Some(5.0)],
            false,
        ),
        evaluated_chunk_of(&schema, named_metric("m", "a"), 2, vec![Some(7.0)], true),
        evaluated_chunk_of(
            &schema,
            named_metric("m", "b"),
            0,
            vec![Some(3.0), Some(4.0), Some(6.0)],
            true,
        ),
    ] {
        execution.push_evaluated(InputId::new(0), chunk).unwrap();
    }
    let chunks = run(&mut execution);
    assert_eq!(
        decided_by_job(&chunks),
        vec![
            ("a".to_string(), vec![(1, Some(5.0)), (2, Some(7.0))]),
            ("b".to_string(), vec![(0, Some(3.0))]),
        ]
    );
    assert!(chunks.iter().all(|chunk| chunk.is_last));
    assert_eq!(chunks[0].series.metric.name(), Some("m"));
    assert_eq!(pool.reserved(), 0);
}

#[test]
fn parameterized_topk_varies_by_grid_point_including_zero_k() {
    let grid = grid(1_000, 2_000, 3);
    let schema = evaluated_schema(Arc::clone(&grid));
    let input = evaluated_input(Arc::clone(&grid));
    let output = input.output.clone();
    let root = NativeNode {
        expr: NativeExpr::ParameterizedTopK {
            input: Box::new(input),
            op: BoundVectorOp::TopK {
                k: 0.0,
                top: true,
                group: Grouping::By(Arc::from([])),
            },
            parameter: {
                let t = eval_time(None, Arc::clone(&grid));
                let t_squared = scalar_binary(t.clone(), t.clone(), binary_matching(BinaryOp::Mul));
                let quadratic = scalar_binary(
                    t_squared,
                    scalar(-0.625, Arc::clone(&grid)),
                    binary_matching(BinaryOp::Mul),
                );
                let linear = scalar_binary(
                    t,
                    scalar(3.5, Arc::clone(&grid)),
                    binary_matching(BinaryOp::Mul),
                );
                Box::new(scalar_binary(
                    scalar_binary(quadratic, linear, binary_matching(BinaryOp::Add)),
                    scalar(-1.875, Arc::clone(&grid)),
                    binary_matching(BinaryOp::Add),
                ))
            },
        },
        output,
    };
    let tree = NativeTree::try_new(root).unwrap();
    let mut execution = executor(&tree, pool());
    for (index, value) in (1..=5).enumerate() {
        execution
            .push_evaluated(
                InputId::new(0),
                evaluated_chunk_of(
                    &schema,
                    named_metric("m", &format!("{index}")),
                    0,
                    vec![Some(value as f64), Some(value as f64), Some(value as f64)],
                    true,
                ),
            )
            .unwrap();
    }
    let chunks = run(&mut execution);
    assert_eq!(
        chunks
            .iter()
            .filter(|c| c.series.time.row_of(0).is_some())
            .count(),
        1
    );
    assert_eq!(
        chunks
            .iter()
            .filter(|c| c.series.time.row_of(1).is_some())
            .count(),
        3
    );
    let mut counts = [0usize; 3];
    for chunk in &chunks {
        for (point, _) in chunk.series.time.positions() {
            counts[point] += 1;
        }
    }
    assert_eq!(counts, [1, 3, 0]);
}

/// A point the parameter holds no sample at selects nothing there, as Prometheus' empty parameter
/// does, without aborting the other points; a present NaN is still an error.
#[test]
fn a_topk_parameter_with_a_gap_selects_nothing_at_that_point() {
    let grid = grid(0, 1_000, 3);
    let schema = evaluated_schema(Arc::clone(&grid));
    // `m{job="a"}` holds 1, 2 and 3, `m{job="b"}` holds 4, 5 and 6, so `topk(1, ...)` keeps `b`.
    let series: Vec<Series> = ["a", "b"]
        .iter()
        .enumerate()
        .map(|(index, job)| {
            let values = [1.0, 2.0, 3.0]
                .into_iter()
                .map(|value| Some(value + 3.0 * index as f64))
                .collect::<Vec<Option<f64>>>();
            evaluated_chunk_of(&schema, named_metric("m", job), 0, values, true).series
        })
        .collect();
    let op = BoundVectorOp::TopK {
        k: 0.0,
        top: true,
        group: Grouping::By(Arc::from([])),
    };
    // The parameter has a sample at points 0 and 2 and a gap at point 1, where both series hold one.
    let kept = vector_series_with_k(
        &op,
        &schema,
        &series,
        Some(&[Some(1.0), None, Some(1.0)]),
        None,
    )
    .expect("an absent parameter selects nothing rather than failing the query");
    assert_eq!(kept.len(), 1, "both points keep the same series");
    assert_eq!(kept[0].metric.get("job"), Some("b"));
    let mut points: Vec<usize> = kept[0].time.positions().map(|(point, _)| point).collect();
    points.sort_unstable();
    assert_eq!(points, vec![0, 2], "the gap at point 1 was not a gap");

    // A parameter sample that is present and NaN is still refused, as a NaN k always is.
    let error = vector_series_with_k(
        &op,
        &schema,
        &series,
        Some(&[Some(1.0), Some(f64::NAN), Some(1.0)]),
        None,
    )
    .expect_err("a present NaN parameter was accepted");
    assert!(error.to_string().contains("NaN"), "{error}");
}

/// A parameterized `topk` holds the values it reads its parameter into for its whole life, so a
/// pool that admits the parameter series but not those values refuses the query.
#[test]
fn parameterized_topk_reserves_the_values_of_its_parameter() {
    // `eval_time` hands over one value per grid point: eight bytes a point in the series the node is
    // handed, sixteen in the values it reads them into.
    const POINTS: usize = 1 << 18;
    let grid = grid(0, 1_000, POINTS as u64);
    let input = evaluated_input(Arc::clone(&grid));
    let root = NativeNode {
        expr: NativeExpr::ParameterizedTopK {
            input: Box::new(input.clone()),
            op: BoundVectorOp::TopK {
                k: 0.0,
                top: true,
                group: Grouping::By(Arc::from([])),
            },
            parameter: Box::new(eval_time(None, Arc::clone(&grid))),
        },
        output: input.output,
    };
    let tree = NativeTree::try_new(root).unwrap();
    // Room for the parameter series and not for the values read off it, and then room for both.
    for (budget, fits) in [(12 * POINTS, false), (32 * POINTS, true)] {
        let pool = bounded_pool(budget);
        let mut execution = executor(&tree, Arc::clone(&pool));
        execution.end_of_input().unwrap();
        let result = execution.next_chunk();
        if fits {
            assert!(
                result.unwrap().is_none(),
                "the parameter values were refused a pool that holds them"
            );
        } else {
            let error = result.unwrap_err();
            assert!(
                matches!(error.find_root(), DataFusionError::ResourcesExhausted(_)),
                "the parameter values were not reserved before they were read: {error}"
            );
        }
        assert_eq!(pool.reserved(), 0);
    }
}

/// A consumed dynamic parameter drops charged scalar/broadcast state before the input is finished.
#[test]
fn dynamic_parameters_drop_broadcast_subtrees_before_input_finishes() {
    for histogram in [false, true] {
        let grid = grid(1_000, 1_000, 2);
        let input = evaluated_input(Arc::clone(&grid));
        // Both sides are varying scalars: the broadcast retains one scalar series after producing
        // the parameter.
        let parameter = scalar_binary(
            eval_time(None, Arc::clone(&grid)),
            eval_time(None, Arc::clone(&grid)),
            binary_matching(BinaryOp::Add),
        );
        let root = NativeNode {
            output: input.output.clone(),
            expr: if histogram {
                NativeExpr::ParameterizedHistogram {
                    input: Box::new(input),
                    op: BoundVectorOp::Histogram(HistogramFunction::Quantile(0.0)),
                    parameters: vec![parameter],
                }
            } else {
                NativeExpr::ParameterizedTopK {
                    input: Box::new(input),
                    op: BoundVectorOp::TopK {
                        k: 0.0,
                        top: true,
                        group: Grouping::By(Arc::from([])),
                    },
                    parameter: Box::new(parameter),
                }
            },
        };
        let tree = NativeTree::try_new(root).unwrap();
        let pool = pool();
        let mut execution = executor(&tree, Arc::clone(&pool));
        let metrics = metrics_of(&execution);
        let parameter_name = if histogram {
            "root.parameter0"
        } else {
            "root.parameter"
        };
        assert!(execution.next_chunk().unwrap().is_none());
        let root = &execution.state().live.as_ref().unwrap().root;
        match &root.op {
            RuntimeOp::ParameterizedTopK {
                parameter,
                vector,
                state,
                ..
            } => {
                assert!(parameter.is_none());
                assert_eq!(
                    vector.parameter.as_deref(),
                    Some([Some(2.0), Some(4.0)].as_slice())
                );
                assert_eq!(
                    state.buffer.reservation.size(),
                    2 * std::mem::size_of::<Option<f64>>()
                );
            }
            RuntimeOp::ParameterizedHistogram {
                parameters,
                values,
                state,
                ..
            } => {
                assert!(parameters[0].is_none());
                assert_eq!(
                    values[0].as_deref(),
                    Some([Some(2.0), Some(4.0)].as_slice())
                );
                assert_eq!(
                    state.buffer.reservation.size(),
                    2 * std::mem::size_of::<Option<f64>>()
                );
            }
            _ => panic!("expected dynamic operator"),
        }
        assert_eq!(execution.state().reserved_bytes(), pool.reserved());
        assert_eq!(pool.reserved(), 2 * std::mem::size_of::<Option<f64>>());
        assert_eq!(
            gauge(
                &metrics,
                &format!("native.{parameter_name}.current_reserved_bytes")
            ),
            0
        );
        assert!(
            gauge(
                &metrics,
                &format!("native.p0.{parameter_name}.peak_reserved_bytes")
            ) > 0
        );
        assert_eq!(
            count(&metrics, parameter_name, NodeMetric::OUTPUT_BATCHES),
            1
        );
        assert!(execution.finish().unwrap().is_empty());
        assert_eq!(pool.reserved(), 0);
    }
}

/// A settled parameter with an open window must report the window's finish error before dropping it.
#[test]
fn dynamic_parameters_finish_windows_before_dropping_the_subtree() {
    for histogram in [false, true] {
        let grid = grid(0, 1_000, 2);
        let input = evaluated_input(Arc::clone(&grid));
        let parameter_window = window(raw_input_of(1), Arc::clone(&grid));
        let parameter = scalar_of(parameter_window);
        let root = NativeNode {
            output: input.output.clone(),
            expr: if histogram {
                NativeExpr::ParameterizedHistogram {
                    input: Box::new(input),
                    op: BoundVectorOp::Histogram(HistogramFunction::Quantile(0.0)),
                    parameters: vec![parameter],
                }
            } else {
                NativeExpr::ParameterizedTopK {
                    input: Box::new(input),
                    op: BoundVectorOp::TopK {
                        k: 0.0,
                        top: true,
                        group: Grouping::By(Arc::from([])),
                    },
                    parameter: Box::new(parameter),
                }
            },
        };
        let tree = NativeTree::try_new(root).unwrap();
        let pool = pool();
        let mut execution = executor(&tree, Arc::clone(&pool));
        let live = execution.state.live.as_mut().unwrap();
        let parameter = match &mut live.root.op {
            RuntimeOp::ParameterizedTopK { parameter, .. } => parameter.as_deref_mut().unwrap(),
            RuntimeOp::ParameterizedHistogram { parameters, .. } => parameters[0].as_mut().unwrap(),
            _ => panic!("expected dynamic operator"),
        };
        let RuntimeOp::ScalarOf {
            input,
            produced,
            state,
            ..
        } = &mut parameter.op
        else {
            panic!("expected scalar() parameter");
        };
        let RuntimeOp::Window { window, .. } = &mut input.op else {
            panic!("expected parameter window");
        };
        // Force a queued scalar and an open evaluator, an otherwise unreachable invariant break,
        // so the real finish failure cannot be bypassed by ordinary EOF checks.
        let chunk = raw_chunk(&raw_schema(), &[0], &[1.0], false);
        drop(window.as_mut().unwrap().push(&chunk).unwrap());
        let bytes = grid_chunk_bytes(&grid).unwrap();
        state.buffer.grow(bytes).unwrap();
        state.queued.push_back((
            NativeChunk::Evaluated(super::scalar_chunk(Arc::clone(&grid), 1.0).unwrap()),
            bytes,
        ));
        *produced = true;
        execution.inputs_finished = true;
        let error = execution.next_chunk().unwrap_err();
        assert!(
            error.to_string().contains("ended before the last chunk"),
            "{error}"
        );
        assert!(
            error
                .to_string()
                .contains("native.window at root.parameter"),
            "{error}"
        );
        assert!(execution.state().live.is_none());
        assert_eq!(pool.reserved(), 0);
    }
}

/// A parameterized `topk` released before it computes drops the input it retained, including the
/// label allocations its chunks keep alive.
#[test]
fn a_parameterized_topk_released_before_it_computes_drops_its_retained_input() {
    let grid = grid(0, 1_000, 2);
    let schema = evaluated_schema(Arc::clone(&grid));
    let input = evaluated_input(Arc::clone(&grid));
    let root = NativeNode {
        expr: NativeExpr::ParameterizedTopK {
            input: Box::new(input.clone()),
            op: BoundVectorOp::TopK {
                k: 0.0,
                top: true,
                group: Grouping::By(Arc::from([])),
            },
            parameter: Box::new(eval_time(None, Arc::clone(&grid))),
        },
        output: input.output,
    };
    let tree = NativeTree::try_new(root).unwrap();
    let pool = pool();
    let mut execution = executor(&tree, Arc::clone(&pool));
    // The label value is the only thing a test can follow into the retained chunk: it is one
    // allocation, shared with the series the node holds and freed with it.
    let job: Arc<str> = Arc::from("a");
    let metric = SeriesLabels::try_new(
        Some("m".into()),
        vec![Label {
            name: "job".into(),
            value: Arc::clone(&job),
        }],
    )
    .unwrap();
    execution
        .push_evaluated(
            InputId::new(0),
            evaluated_chunk_of(&schema, metric, 0, vec![Some(1.0), Some(2.0)], true),
        )
        .unwrap();
    // A pull that finds the input unfinished installs the parameter and retains the chunk without
    // computing: the kernel only reads a whole input.
    assert!(execution.next_chunk().unwrap().is_none());
    assert_eq!(
        Arc::strong_count(&job),
        2,
        "the node did not retain the chunk it was handed"
    );
    assert!(
        pool.reserved() > 0,
        "the retained chunk was not charged for"
    );
    drop(execution);
    assert_eq!(pool.reserved(), 0, "the reservation was not returned");
    assert_eq!(
        Arc::strong_count(&job),
        1,
        "the retained chunk outlived the release"
    );
}

/// A parameterized histogram function holds the values it reads its parameters into for its whole
/// life, so a pool that admits the parameter series but not those values refuses the query.
#[test]
fn parameterized_histogram_reserves_the_values_of_its_parameters() {
    // Eight bytes a point in the series, sixteen in the values read off it.
    const POINTS: usize = 1 << 18;
    let grid = grid(0, 1_000, POINTS as u64);
    let root = NativeNode {
        expr: NativeExpr::ParameterizedHistogram {
            input: Box::new(evaluated_input(Arc::clone(&grid))),
            op: BoundVectorOp::Histogram(HistogramFunction::Quantile(0.0)),
            parameters: vec![eval_time(None, Arc::clone(&grid))],
        },
        output: evaluated(Arc::clone(&grid)),
    };
    let tree = NativeTree::try_new(root).unwrap();
    for (budget, fits) in [(12 * POINTS, false), (32 * POINTS, true)] {
        let pool = bounded_pool(budget);
        let mut execution = executor(&tree, Arc::clone(&pool));
        execution.end_of_input().unwrap();
        let result = execution.next_chunk();
        if fits {
            assert!(
                result.unwrap().is_none(),
                "the parameter values were refused a pool that holds them"
            );
        } else {
            let error = result.unwrap_err();
            assert!(
                matches!(error.find_root(), DataFusionError::ResourcesExhausted(_)),
                "the parameter values were not reserved before they were read: {error}"
            );
        }
        assert_eq!(pool.reserved(), 0);
    }
}

/// A parameterized histogram queues every result on the pull that finds its input ended and hands
/// them over one per pull; each pull keeps the parameter values and the still-queued results
/// charged.
#[test]
fn parameterized_histogram_hands_over_its_results_from_its_own_queue() {
    let grid = grid(0, 1_000, 2);
    let schema = evaluated_schema(Arc::clone(&grid));
    let root = NativeNode {
        expr: NativeExpr::ParameterizedHistogram {
            input: Box::new(evaluated_input(Arc::clone(&grid))),
            op: BoundVectorOp::Histogram(HistogramFunction::Quantile(0.0)),
            parameters: vec![scalar(0.5, Arc::clone(&grid))],
        },
        output: evaluated(Arc::clone(&grid)),
    };
    let tree = NativeTree::try_new(root).unwrap();
    // Two label sets over two points, so a result stays queued after the first pull. The node peaks
    // a little over 20 KB.
    let pool = bounded_pool(64 << 10);
    let mut execution = executor(&tree, Arc::clone(&pool));
    for host in ["a", "b"] {
        for (le, counts) in [
            ("1", vec![Some(1.0), Some(1.0)]),
            ("2", vec![Some(9.0), Some(9.0)]),
            ("+Inf", vec![Some(10.0), Some(10.0)]),
        ] {
            let metric = SeriesLabels::try_new(
                Some("m".into()),
                vec![
                    Label {
                        name: "host".into(),
                        value: host.into(),
                    },
                    Label {
                        name: "le".into(),
                        value: le.into(),
                    },
                ],
            )
            .unwrap();
            execution
                .push_evaluated(
                    InputId::new(0),
                    evaluated_chunk_of(&schema, metric, 0, counts, true),
                )
                .unwrap();
        }
    }
    execution.end_of_input().unwrap();
    let mut chunks = Vec::new();
    while let Some(chunk) = execution.next_chunk().unwrap() {
        // The parameter is one `Option<f64>` per grid point and it stays charged on every pull,
        // over whatever the queue still holds: a pull that dropped it gave back what it reads.
        assert!(
            execution.state.reserved_bytes() >= 2 * std::mem::size_of::<Option<f64>>(),
            "a pull gave the parameter values back while the node still reads them"
        );
        chunks.push(chunk);
    }
    assert_eq!(
        decided_by_label_set(&chunks),
        vec![
            ("host=a".to_string(), vec![(0, Some(1.5)), (1, Some(1.5))]),
            ("host=b".to_string(), vec![(0, Some(1.5)), (1, Some(1.5))]),
        ]
    );
    // The terminal pull dropped the queue and parameter values with the live tree.
    assert_eq!(pool.reserved(), 0);
}

#[test]
fn parameterized_histogram_rejects_duplicate_labelsets() {
    let grid = grid(0, 1_000, 2);
    let schema = evaluated_schema(Arc::clone(&grid));
    let input = evaluated_input(Arc::clone(&grid));
    let root = NativeNode {
        expr: NativeExpr::ParameterizedHistogram {
            input: Box::new(input),
            op: BoundVectorOp::Histogram(HistogramFunction::Quantile(0.5)),
            parameters: vec![scalar(0.5, Arc::clone(&grid))],
        },
        output: evaluated(Arc::clone(&grid)),
    };
    let tree = NativeTree::try_new(root).unwrap();
    let mut execution = executor(&tree, pool());
    for host in [None, Some("")] {
        let mut labels = vec![Label {
            name: "le".into(),
            value: "2".into(),
        }];
        if let Some(host) = host {
            labels.push(Label {
                name: "host".into(),
                value: host.into(),
            });
        }
        let metric = SeriesLabels::try_new(Some("m".into()), labels).unwrap();
        execution
            .push_evaluated(
                InputId::new(0),
                evaluated_chunk_of(&schema, metric, 0, vec![Some(1.0), Some(2.0)], true),
            )
            .unwrap();
    }
    execution.end_of_input().unwrap();
    let error = execution.next_chunk().unwrap_err();
    assert!(error.to_string().contains("same labelset"), "{error}");
}

#[test]
fn parameterized_histogram_quantile_uses_each_grid_point_parameter() {
    let grid = grid(0, 1_000, 2);
    let schema = evaluated_schema(Arc::clone(&grid));
    let input = evaluated_input(Arc::clone(&grid));
    let root = NativeNode {
        expr: NativeExpr::ParameterizedHistogram {
            input: Box::new(input),
            op: BoundVectorOp::Histogram(HistogramFunction::Quantile(0.0)),
            parameters: vec![scalar_binary(
                scalar_binary(
                    eval_time(None, Arc::clone(&grid)),
                    scalar(0.4, Arc::clone(&grid)),
                    binary_matching(BinaryOp::Mul),
                ),
                scalar(0.5, Arc::clone(&grid)),
                binary_matching(BinaryOp::Add),
            )],
        },
        output: evaluated(Arc::clone(&grid)),
    };
    let tree = NativeTree::try_new(root).unwrap();
    let mut execution = executor(&tree, pool());
    for (le, counts) in [
        ("1", vec![Some(1.0), Some(1.0)]),
        ("2", vec![Some(9.0), Some(9.0)]),
        ("+Inf", vec![Some(10.0), Some(10.0)]),
    ] {
        let metric = SeriesLabels::try_new(
            Some("m".into()),
            vec![Label {
                name: "le".into(),
                value: le.into(),
            }],
        )
        .unwrap();
        execution
            .push_evaluated(
                InputId::new(0),
                evaluated_chunk_of(&schema, metric, 0, counts, true),
            )
            .unwrap();
    }
    let chunks = run(&mut execution);
    // The buckets are `le=1 → 1`, `le=2 → 9` and `+Inf → 10`, so the population is 10 and each
    // answer is a value, not the phi that produced it:
    //   phi = 0.5: rank 5 lies above the `le=1` bucket and interpolates inside `(1, 2]`:
    //     1 + (5 - 1) / (9 - 1) * (2 - 1) = 1.5
    //   phi = 0.9: rank 9 is the top of the `le=2` bucket: 1 + (9 - 1) / 8 = 2.0
    assert_eq!(decided(&chunks), vec![(0, Some(1.5)), (1, Some(2.0))]);
}

/// A literal argument of a parameterized histogram call is read from its binding, since a constant
/// node hands over no chunk: `histogram_fraction(0, <dynamic>, m)` answers what the same call with
/// `0` computed from `time()` answers.
#[test]
fn parameterized_histogram_reads_its_literal_parameter_without_a_chunk() {
    let grid = grid(0, 1_000, 2);
    let schema = evaluated_schema(Arc::clone(&grid));
    let fraction = |lower: NativeNode| NativeNode {
        expr: NativeExpr::ParameterizedHistogram {
            input: Box::new(evaluated_input(Arc::clone(&grid))),
            op: BoundVectorOp::Histogram(HistogramFunction::Fraction {
                lower: 0.0,
                upper: 0.0,
            }),
            parameters: vec![
                lower,
                scalar_binary(
                    eval_time(None, Arc::clone(&grid)),
                    scalar(1.0 / 150.0, Arc::clone(&grid)),
                    binary_matching(BinaryOp::Mul),
                ),
            ],
        },
        output: evaluated(Arc::clone(&grid)),
    };
    // Zero written as data rather than as a literal, so it hands a chunk over.
    let zero_from_time = scalar_binary(
        eval_time(None, Arc::clone(&grid)),
        scalar(0.0, Arc::clone(&grid)),
        binary_matching(BinaryOp::Mul),
    );
    let run_fraction = |root: NativeNode| {
        let tree = NativeTree::try_new(root).unwrap();
        let mut execution = executor(&tree, pool());
        for (le, counts) in [
            ("1", vec![Some(1.0), Some(1.0)]),
            ("2", vec![Some(3.0), Some(3.0)]),
            ("+Inf", vec![Some(4.0), Some(4.0)]),
        ] {
            let metric = SeriesLabels::try_new(
                Some("m".into()),
                vec![Label {
                    name: "le".into(),
                    value: le.into(),
                }],
            )
            .unwrap();
            execution
                .push_evaluated(
                    InputId::new(0),
                    evaluated_chunk_of(&schema, metric, 0, counts, true),
                )
                .unwrap();
        }
        decided(&run(&mut execution))
    };
    let literal = run_fraction(fraction(scalar(0.0, Arc::clone(&grid))));
    let dynamic = run_fraction(fraction(zero_from_time));
    assert_eq!(literal.len(), 2, "one row per grid point: {literal:?}");
    assert_eq!(
        literal, dynamic,
        "a literal parameter reads as its binding does"
    );
}

/// The whole parameter grid is validated before any point is selected, even with no input: NaN and
/// int64 overflow are refused, zero is not.
#[test]
fn parameterized_topk_validates_parameters_even_when_input_is_empty() {
    for (grid, parameter, error) in [
        {
            let grid = grid(0, 1_000, 1);
            let time = eval_time(None, Arc::clone(&grid));
            let zero = scalar_binary(time.clone(), time, binary_matching(BinaryOp::Sub));
            let nan = scalar_binary(zero.clone(), zero, binary_matching(BinaryOp::Div));
            (grid, nan, true)
        },
        {
            let grid = grid(0, 1_000, 1);
            let huge = scalar_binary(
                eval_time(None, Arc::clone(&grid)),
                scalar(1e30, Arc::clone(&grid)),
                binary_matching(BinaryOp::Add),
            );
            (grid, huge, true)
        },
        {
            let grid = grid(0, 1_000, 1);
            let zero = scalar_binary(
                eval_time(None, Arc::clone(&grid)),
                eval_time(None, Arc::clone(&grid)),
                binary_matching(BinaryOp::Sub),
            );
            (grid, zero, false)
        },
    ] {
        let input = evaluated_input(Arc::clone(&grid));
        let root = NativeNode {
            expr: NativeExpr::ParameterizedTopK {
                input: Box::new(input.clone()),
                op: BoundVectorOp::TopK {
                    k: 0.0,
                    top: true,
                    group: Grouping::By(Arc::from([])),
                },
                parameter: Box::new(parameter),
            },
            output: input.output,
        };
        let tree = NativeTree::try_new(root).unwrap();
        let mut execution = executor(&tree, pool());
        execution.end_of_input().unwrap();
        let result = execution.next_chunk();
        if error {
            let err = result.unwrap_err();
            assert!(
                err.to_string().contains("NaN") || err.to_string().contains("overflows int64"),
                "{err}"
            );
        } else {
            assert!(result.unwrap().is_none());
        }
    }
}

#[test]
fn parameterized_topk_rejects_underflow_across_grid() {
    let grid = grid(1_000, 1_000, 2);
    let schema = evaluated_schema(Arc::clone(&grid));
    let input = evaluated_input(Arc::clone(&grid));
    let parameter = scalar_binary(
        scalar_binary(
            scalar_binary(
                eval_time(None, Arc::clone(&grid)),
                scalar(1e19, Arc::clone(&grid)),
                binary_matching(BinaryOp::Mul),
            ),
            scalar(-2e19, Arc::clone(&grid)),
            binary_matching(BinaryOp::Add),
        ),
        scalar(2.0, Arc::clone(&grid)),
        binary_matching(BinaryOp::Add),
    );
    let root = NativeNode {
        expr: NativeExpr::ParameterizedTopK {
            input: Box::new(input.clone()),
            op: BoundVectorOp::TopK {
                k: 0.0,
                top: true,
                group: Grouping::By(Arc::from([])),
            },
            parameter: Box::new(parameter),
        },
        output: input.output,
    };
    let tree = NativeTree::try_new(root).unwrap();
    let mut execution = executor(&tree, pool());
    let metric = named_metric("x", "a");
    execution
        .push_evaluated(
            InputId::new(0),
            evaluated_chunk_of(&schema, metric, 0, vec![Some(2.0), Some(2.0)], true),
        )
        .unwrap();
    let error = execution.next_chunk().unwrap_err();
    assert!(error.to_string().contains("underflows int64"), "{error}");
}

#[test]
fn scalar_of_reads_one_value_per_point_from_the_whole_vector() {
    let grid = grid(0, 1_000, 4);
    let schema = evaluated_schema(Arc::clone(&grid));
    let input = evaluated_input(Arc::clone(&grid));
    let tree = NativeTree::try_new(scalar_of(input)).unwrap();
    let mut execution = executor(&tree, pool());
    execution
        .push_evaluated(
            InputId::new(0),
            evaluated_chunk_of(
                &schema,
                named_metric("a", "a"),
                0,
                vec![Some(1.0), Some(2.0), None, Some(4.0)],
                true,
            ),
        )
        .unwrap();
    execution
        .push_evaluated(
            InputId::new(0),
            evaluated_chunk_of(
                &schema,
                named_metric("b", "b"),
                0,
                vec![None, Some(3.0), None, None],
                true,
            ),
        )
        .unwrap();
    let chunks = run(&mut execution);
    let values = decided(&chunks);
    assert_eq!(values[0], (0, Some(1.0)));
    assert_eq!(values[3], (3, Some(4.0)));
    assert!(values[1].1.is_some_and(f64::is_nan));
    assert!(values[2].1.is_some_and(f64::is_nan));
}

#[test]
fn scalar_of_reads_the_only_present_series_at_each_point() {
    let grid = grid(0, 1_000, 3);
    let schema = evaluated_schema(Arc::clone(&grid));
    let tree = NativeTree::try_new(scalar_of(evaluated_input(Arc::clone(&grid)))).unwrap();
    let mut execution = executor(&tree, pool());
    execution
        .push_evaluated(
            InputId::new(0),
            evaluated_chunk_of(
                &schema,
                named_metric("a", "a"),
                0,
                vec![Some(1.0), None, None],
                true,
            ),
        )
        .unwrap();
    execution
        .push_evaluated(
            InputId::new(0),
            evaluated_chunk_of(
                &schema,
                named_metric("b", "b"),
                0,
                vec![None, Some(2.0), None],
                true,
            ),
        )
        .unwrap();
    let values = decided(&run(&mut execution));
    assert_eq!(values[0], (0, Some(1.0)));
    assert_eq!(values[1], (1, Some(2.0)));
    assert!(values[2].1.is_some_and(f64::is_nan));
}

#[test]
fn scalar_of_evaluates_above_a_window() {
    let grid = grid(0, 1_000, 2);
    let input = instant(input(), 5_000, 0, Arc::clone(&grid));
    let window = window_with(
        input,
        RangeFunction::SumOverTime,
        2_000,
        Some(Arc::clone(&grid)),
        Arc::clone(&grid),
    );
    let tree = NativeTree::try_new(scalar_of(window)).unwrap();
    let schema = raw_schema();
    let mut execution = executor(&tree, pool());
    execution
        .push_raw(
            InputId::new(0),
            raw_chunk(&schema, &[-1_000, 0, 1_000], &[1.0, 2.0, 3.0], true),
        )
        .unwrap();
    assert_eq!(
        decided(&run(&mut execution)),
        vec![(0, Some(2.0)), (1, Some(5.0))]
    );
}

/// What `scalar()` holds once it has retained `chunk`, and what assembling it, the chunk it answers
/// with and the counts it decides the answer by add on top.
fn scalar_of_charge(
    schema: &Arc<SeriesSchema>,
    chunk: &EvaluatedChunk,
) -> (usize, usize, usize, usize) {
    let mut state = NodeState::new(
        "native.scalar at root",
        Arc::new(NodeMetrics::default()),
        &pool(),
    );
    let mut retained = RetainedInput::default();
    state.buffer.grow(retained.pending(chunk)).unwrap();
    retained.retain(chunk.clone(), Reader::Vector).unwrap();
    state.buffer.resize(retained.held).unwrap();
    let held = state.buffer.reservation.size();
    let grid = schema.eval_grid.clone().unwrap();
    let assembly = retained.assembly_bytes(schema).unwrap();
    let answer = grid_chunk_bytes(&grid).unwrap();
    let counts = grid.spec().len as usize;
    (held, assembly, answer, counts)
}

/// `scalar()` reads the assembled input while the counts it decides the answer by are live, so both
/// are held beside the assembly: a pool that admits the assembly and the answer but not the counts
/// refuses the query instead of letting it run over the budget.
#[test]
fn scalar_of_reserves_its_counts_while_it_reads_the_assembly() {
    let points = 10_000usize;
    let grid = grid(0, 60_000, points as u64);
    let schema = evaluated_schema(Arc::clone(&grid));
    let chunk = evaluated_chunk(&schema, 0, vec![1.0; points], true);
    let (retained, assembly, answer, counts) = scalar_of_charge(&schema, &chunk);
    let tree = NativeTree::try_new(scalar_of(evaluated_input(Arc::clone(&grid)))).unwrap();
    for (budget, fits) in [
        // One byte short of the assembly and the answer without the counts: refused only if the
        // counts are reserved beside them.
        (retained + assembly + answer + counts - 1, false),
        // Room for the answer and the counts, but not for the assembly still read beside them:
        // refused only if the assembly is held while it is consumed.
        (retained + answer + counts + 1, false),
        // Exactly what the node holds once it has retained its input, assembled it and built the
        // answer and the counts.
        (retained + assembly + answer + counts, true),
    ] {
        let pool = bounded_pool(budget);
        let mut execution = executor(&tree, Arc::clone(&pool));
        let input = execution.state().input_ids(0).next().unwrap();
        execution.push_evaluated(input, chunk.clone()).unwrap();
        let result = execution.finish();
        if fits {
            let chunks = result.expect("the assembly, the answer and the counts fit the pool");
            assert_eq!(chunks.len(), 1, "one unlabelled answer");
            assert_eq!(chunks[0].series.time.len(), points);
            assert_eq!(sample_values(&chunks[0]), vec![Some(1.0); points]);
        } else {
            let error = result.unwrap_err();
            assert!(
                matches!(error.find_root(), DataFusionError::ResourcesExhausted(_)),
                "the counts were not reserved while the assembly was read: {error}"
            );
        }
        assert_eq!(pool.reserved(), 0);
    }
}

/// `scalar()` reports the one reservation it holds while it retains its input, not that figure
/// twice.
#[test]
fn scalar_of_reports_what_it_holds_while_its_input_is_retained() {
    let grid = grid(0, 1_000, 2);
    let schema = evaluated_schema(Arc::clone(&grid));
    let tree = NativeTree::try_new(scalar_of(evaluated_input(Arc::clone(&grid)))).unwrap();
    let pool = pool();
    let mut execution = executor(&tree, Arc::clone(&pool));
    execution
        .push_evaluated(
            InputId::new(0),
            evaluated_chunk_of(
                &schema,
                named_metric("m", "a"),
                0,
                vec![Some(1.0), Some(2.0)],
                false,
            ),
        )
        .unwrap();
    // The input is unfinished, so the pull retains the chunk, answers nothing and holds it from
    // here on.
    assert!(execution.next_chunk().unwrap().is_none());
    let held = execution.state().reserved_bytes();
    assert!(held > 0, "the retained chunk was not charged for");
    assert_eq!(
        held,
        pool.reserved(),
        "the reported reservation is not what the node holds"
    );
    drop(execution);
    assert_eq!(pool.reserved(), 0, "the reservation was not returned");
}

/// `limitk` keeps the same series whichever order its input arrives in: the pieces one label set
/// arrives in are merged into one candidate, and the label hash decides between the candidates.
#[test]
fn limitk_keeps_its_members_whatever_the_arrival_order() {
    let grid = grid(0, 60_000, 2);
    let schema = evaluated_schema(Arc::clone(&grid));
    let kept = |reverse: bool| {
        let tree = NativeTree::try_new(vector_op(
            map(evaluated_input(Arc::clone(&grid)), vec![MathOp::Abs]),
            BoundVectorOp::LimitK {
                k: 1.0,
                group: Grouping::By(Arc::from([])),
            },
        ))
        .unwrap();
        let mut execution = executor(&tree, pool());
        let mut chunks = vec![
            evaluated_chunk_of(
                &schema,
                named_metric("b", "y"),
                0,
                vec![Some(2.0), Some(2.0)],
                true,
            ),
            evaluated_chunk_of(&schema, named_metric("a", "z"), 1, vec![Some(1.0)], true),
            evaluated_chunk_of(&schema, named_metric("c", "z"), 0, vec![Some(3.0)], true),
        ];
        if reverse {
            chunks.reverse();
        }
        for chunk in chunks {
            execution.push_evaluated(InputId::new(0), chunk).unwrap();
        }
        decided_by_job(&run(&mut execution))
    };
    let forward = kept(false);
    let backward = kept(true);
    assert_eq!(forward, backward, "the arrival order decided the members");
    assert_eq!(forward.len(), 1, "`limitk(1, ...)` keeps one series");
    assert_eq!(
        forward[0]
            .1
            .iter()
            .map(|(point, _)| *point)
            .collect::<Vec<_>>(),
        [0, 1],
        "the kept series answers both points, so its pieces were merged"
    );
}

/// A binary node above a vector node reads what `topk` kept, once the vector node has read its
/// whole input: `topk` keeps `{job="b"}` at point 0 and `{job="a"}` at point 1, so only point 1
/// matches the right side's `{job="a"}`.
#[test]
fn a_binary_node_reads_what_a_vector_node_kept() {
    let grid = grid(0, 60_000, 2);
    let schema = evaluated_schema(Arc::clone(&grid));
    let tree = NativeTree::try_new(binary_of(
        vector_op(
            evaluated_input(Arc::clone(&grid)),
            BoundVectorOp::TopK {
                k: 1.0,
                top: true,
                group: Grouping::By(Arc::from([])),
            },
        ),
        evaluated_input(Arc::clone(&grid)),
        binary_matching(BinaryOp::Add),
    ))
    .unwrap();
    let (left, right) = (InputId::new(0), InputId::new(1));
    let mut execution = executor(&tree, pool());
    for (input, chunk) in [
        (
            left,
            evaluated_chunk_of(
                &schema,
                named_metric("m", "a"),
                0,
                vec![Some(1.0), Some(5.0)],
                true,
            ),
        ),
        (
            right,
            evaluated_chunk_of(
                &schema,
                named_metric("m", "a"),
                0,
                vec![Some(10.0), Some(10.0)],
                true,
            ),
        ),
        (
            left,
            evaluated_chunk_of(
                &schema,
                named_metric("m", "b"),
                0,
                vec![Some(3.0), Some(4.0)],
                true,
            ),
        ),
    ] {
        execution.push_evaluated(input, chunk).unwrap();
    }
    assert_eq!(decided(&run(&mut execution)), vec![(1, Some(15.0))]);
}

/// `absent` answers where its input holds nothing, under the labels it was bound to, and answers
/// at every point when no series arrives at all.
#[test]
fn absent_answers_where_the_input_holds_nothing() {
    let grid = grid(0, 60_000, 3);
    let schema = evaluated_schema(Arc::clone(&grid));
    // What `absent_labels` derives from `up{job="x"}`: the name is not one of them.
    let labels = SeriesLabels::try_new(
        None,
        vec![Label {
            name: "job".into(),
            value: "x".into(),
        }],
    )
    .unwrap();
    let tree = NativeTree::try_new(vector_op(
        evaluated_input(Arc::clone(&grid)),
        BoundVectorOp::Absent {
            labels: labels.clone(),
        },
    ))
    .unwrap();

    let mut execution = executor(&tree, pool());
    execution
        .push_evaluated(
            InputId::new(0),
            evaluated_chunk_of(&schema, named_metric("up", "y"), 1, vec![Some(0.0)], true),
        )
        .unwrap();
    let chunks = run(&mut execution);
    assert_eq!(chunks.len(), 1);
    assert_eq!(chunks[0].series.metric, labels);
    assert_eq!(decided(&chunks), vec![(0, Some(1.0)), (2, Some(1.0))]);

    let mut execution = executor(&tree, pool());
    assert_eq!(
        decided(&run(&mut execution)),
        vec![(0, Some(1.0)), (1, Some(1.0)), (2, Some(1.0))]
    );
}

/// A sort orders the series of an instant result, and the node hands them over in that order.
#[test]
fn sort_desc_hands_over_series_in_value_order() {
    let grid = grid(0, 60_000, 1);
    let schema = evaluated_schema(Arc::clone(&grid));
    let tree = NativeTree::try_new(vector_op(
        evaluated_input(Arc::clone(&grid)),
        BoundVectorOp::Sort(SortOrder::Desc),
    ))
    .unwrap();
    let mut execution = executor(&tree, pool());
    for (job, value) in [("b", 1.0), ("a", 3.0), ("c", 2.0)] {
        execution
            .push_evaluated(
                InputId::new(0),
                evaluated_chunk_of(&schema, named_metric("m", job), 0, vec![Some(value)], true),
            )
            .unwrap();
    }
    let jobs: Vec<String> = run(&mut execution)
        .iter()
        .map(|chunk| chunk.series.metric.get("job").unwrap().to_string())
        .collect();
    assert_eq!(jobs, ["a", "c", "b"]);
}

/// A sort hands back the assembled input, whose field is one slice per input chunk of one shared
/// buffer: it is queued at what the slices hold, as the input was retained, not at the buffer once
/// per chunk, which here would be ten times the input and more than the pool.
#[test]
fn a_sorted_series_is_queued_at_what_its_slices_hold() {
    let points = 1_000;
    let grid = grid(0, 60_000, points);
    let schema = evaluated_schema(Arc::clone(&grid));
    let tree = NativeTree::try_new(vector_op(
        evaluated_input(Arc::clone(&grid)),
        BoundVectorOp::Sort(SortOrder::ByLabel(vec!["job".into()])),
    ))
    .unwrap();
    let pool = bounded_pool(48 * 1024);
    let mut execution = executor(&tree, Arc::clone(&pool));
    let values = Float64Array::from((0..points).map(|v| v as f64).collect::<Vec<_>>());
    for start in (0..points as usize).step_by(100) {
        execution
            .push_evaluated(
                InputId::new(0),
                evaluated_array_chunk_of(
                    &schema,
                    named_metric("m", "a"),
                    start,
                    values.slice(start, 100),
                    start + 100 == points as usize,
                ),
            )
            .unwrap();
        // The vector node retains each chunk as it arrives, at what its slice holds.
        assert!(execution.next_chunk().unwrap().is_none());
    }
    let chunks = run(&mut execution);
    assert_eq!(decided(&chunks).len(), points as usize);
    assert_eq!(pool.reserved(), 0);
}

/// Two sorted results share one histogram table, so the table stays charged until the second one
/// leaves, not only until the first one does.
#[test]
fn a_table_shared_by_queued_results_stays_charged_until_the_last_leaves() {
    let grid = grid(0, 60_000, 1);
    let schema = evaluated_schema(Arc::clone(&grid));
    let tree = NativeTree::try_new(vector_op(
        evaluated_input(Arc::clone(&grid)),
        BoundVectorOp::Sort(SortOrder::ByLabel(vec!["job".into()])),
    ))
    .unwrap();
    let table = histogram_table(2, 64);
    let pool = pool();
    let mut execution = executor(&tree, Arc::clone(&pool));
    for (job, index) in [("a", 0), ("b", 1)] {
        execution
            .push_evaluated(
                InputId::new(0),
                evaluated_histogram_chunk_of(
                    &schema,
                    named_metric("m", job),
                    0,
                    vec![Some(index)],
                    &table,
                    true,
                ),
            )
            .unwrap();
    }
    execution.end_of_input().unwrap();
    let first = execution.next_chunk().unwrap().expect("two sorted results");
    assert_eq!(first.series.metric.get("job"), Some("a"));
    drop(first);
    assert!(pool.reserved() >= histogram_table_bytes(&table));
    let second = execution.next_chunk().unwrap().expect("two sorted results");
    assert_eq!(second.series.metric.get("job"), Some("b"));
    assert!(execution.next_chunk().unwrap().is_none());
    assert_eq!(pool.reserved(), 0);
}

/// `limitk` keeps the series its label hash ranks first, not the one a sort below it put first:
/// `sort_desc` moves `{job="z"}` to the front, and `limitk(1, ...)` keeps the same series above the
/// sorted input as above the unsorted one.
#[test]
fn limitk_ignores_the_order_a_sort_below_it_decided() {
    let grid = grid(0, 60_000, 1);
    let schema = evaluated_schema(Arc::clone(&grid));
    let kept = |sorted: bool| {
        let input = evaluated_input(Arc::clone(&grid));
        let input = if sorted {
            vector_op(input, BoundVectorOp::Sort(SortOrder::Desc))
        } else {
            input
        };
        let tree = NativeTree::try_new(vector_op(
            input,
            BoundVectorOp::LimitK {
                k: 1.0,
                group: Grouping::By(Arc::from([])),
            },
        ))
        .unwrap();
        let mut execution = executor(&tree, pool());
        for (job, value) in [("a", 1.0), ("z", 2.0)] {
            execution
                .push_evaluated(
                    InputId::new(0),
                    evaluated_chunk_of(&schema, named_metric("v", job), 0, vec![Some(value)], true),
                )
                .unwrap();
        }
        decided_by_job(&run(&mut execution))
    };
    let unsorted = kept(false);
    assert_eq!(unsorted.len(), 1, "`limitk(1, ...)` keeps one series");
    assert_eq!(kept(true), unsorted, "the sort below decided the members");
}

/// `histogram_quantile` reads a classic histogram from the bucket series that share its labels,
/// however they arrived, and answers under those labels without `le` and the name.
#[test]
fn histogram_quantile_reads_the_buckets_of_the_whole_vector() {
    let grid = grid(0, 60_000, 1);
    let schema = evaluated_schema(Arc::clone(&grid));
    let tree = NativeTree::try_new(vector_op(
        evaluated_input(Arc::clone(&grid)),
        BoundVectorOp::Histogram(HistogramFunction::Quantile(0.5)),
    ))
    .unwrap();
    let bucket = |le: &str| {
        SeriesLabels::try_new(
            Some("m".into()),
            vec![
                Label {
                    name: "job".into(),
                    value: "a".into(),
                },
                Label {
                    name: "le".into(),
                    value: le.into(),
                },
            ],
        )
        .unwrap()
    };
    let mut execution = executor(&tree, pool());
    for (le, count) in [("+Inf", 2.0), ("1", 1.0)] {
        execution
            .push_evaluated(
                InputId::new(0),
                evaluated_chunk_of(&schema, bucket(le), 0, vec![Some(count)], true),
            )
            .unwrap();
    }
    let chunks = run(&mut execution);
    assert_eq!(chunks.len(), 1);
    assert_eq!(chunks[0].series.metric.name(), None);
    assert_eq!(chunks[0].series.metric.get("le"), None);
    assert_eq!(chunks[0].series.metric.get("job"), Some("a"));
    assert_eq!(decided(&chunks), vec![(0, Some(1.0))]);
}

/// An empty tag and an absent one are one label set, so the two native histogram series below are
/// one series to `histogram_quantile`, answered at both of their points rather than one of them
/// dropped.
#[test]
fn histogram_quantile_reads_the_pieces_of_one_label_set_as_one_series() {
    let grid = grid(0, 60_000, 2);
    let schema = evaluated_schema(Arc::clone(&grid));
    let tree = NativeTree::try_new(vector_op(
        evaluated_input(Arc::clone(&grid)),
        BoundVectorOp::Histogram(HistogramFunction::Quantile(0.5)),
    ))
    .unwrap();
    let metric = |tags: &[(&str, &str)]| {
        SeriesLabels::try_new(
            Some("m".into()),
            tags.iter()
                .map(|(name, value)| Label {
                    name: (*name).into(),
                    value: (*value).into(),
                })
                .collect(),
        )
        .unwrap()
    };
    let table = histogram_table(2, 4);
    let mut execution = executor(&tree, pool());
    for (start, tags, index) in [
        (0, vec![("job", "a"), ("zone", "")], 0),
        (1, vec![("job", "a")], 1),
    ] {
        execution
            .push_evaluated(
                InputId::new(0),
                evaluated_histogram_chunk_of(
                    &schema,
                    metric(&tags),
                    start,
                    vec![Some(index)],
                    &table,
                    true,
                ),
            )
            .unwrap();
    }
    let chunks = run(&mut execution);
    let positions: Vec<usize> = decided(&chunks)
        .into_iter()
        .filter_map(|(position, value)| value.map(|_| position))
        .collect();
    assert_eq!(positions, [0, 1]);
}

/// `count_values` counts the samples that share a value across the whole vector at a point, under
/// a label set per value; `a` arrives in two chunks and counts at both points.
#[test]
fn count_values_counts_the_samples_sharing_a_value() {
    let grid = grid(0, 60_000, 2);
    let schema = evaluated_schema(Arc::clone(&grid));
    let tree = NativeTree::try_new(vector_op(
        evaluated_input(Arc::clone(&grid)),
        BoundVectorOp::CountValues {
            label: "v".into(),
            group: Grouping::By(Arc::from([])),
        },
    ))
    .unwrap();
    let mut execution = executor(&tree, pool());
    for (job, start, value, is_last) in [
        ("a", 0, 1.0, false),
        ("a", 1, 1.0, true),
        ("b", 0, 2.0, true),
        ("c", 0, 1.0, true),
    ] {
        execution
            .push_evaluated(
                InputId::new(0),
                evaluated_chunk_of(
                    &schema,
                    named_metric("m", job),
                    start,
                    vec![Some(value)],
                    is_last,
                ),
            )
            .unwrap();
    }
    let mut counts: Vec<(String, Decided)> = run(&mut execution)
        .iter()
        .map(|chunk| {
            (
                chunk.series.metric.get("v").unwrap().to_string(),
                decided(std::slice::from_ref(chunk)),
            )
        })
        .collect();
    counts.sort_by(|a, b| a.0.cmp(&b.0));
    assert_eq!(
        counts,
        [
            ("1".to_string(), vec![(0, Some(2.0)), (1, Some(1.0))]),
            ("2".to_string(), vec![(0, Some(1.0))]),
        ]
    );
}

/// Every field's distinct values make `count_values` groups of their own, so its estimate grows
/// with the field count, not only with the rows: a row of four fields reserves at least four
/// times what a row of one field does.
#[test]
fn count_values_reserves_a_group_per_field_sample() {
    let grid = grid(0, 60_000, 1);
    let op = BoundVectorOp::CountValues {
        label: "v".into(),
        group: Grouping::By(Arc::from([])),
    };
    let estimate = |fields: usize| {
        let schema = SeriesSchema {
            fields: field_count(fields),
            eval_grid: Some(Arc::clone(&grid)),
        };
        let samples = (0..fields)
            .map(|field| Samples::from_float(Float64Array::from(vec![field as f64])))
            .collect();
        let series = Series::try_new(
            &schema,
            named_metric("m", "a"),
            TimeAxis::Grid(GridRange::try_new(Arc::clone(&grid), 0, 1).unwrap()),
            SeriesFields::try_from_vec(samples).unwrap(),
        )
        .unwrap();
        vector_workspace_bytes(&op, &schema, &[series])
    };
    assert!(estimate(4) >= 4 * estimate(1));
}

/// `label_replace` relabels each series as it passes, and two series it puts under one label set
/// collide in the merge above where both hold a value.
#[test]
fn a_label_rewrite_relabels_series_and_refuses_a_shared_point() {
    let grid = grid(0, 60_000, 2);
    let schema = evaluated_schema(Arc::clone(&grid));
    let tree = |merge_above: bool| {
        let rewritten = map_ops(
            evaluated_input(Arc::clone(&grid)),
            vec![MapOp::Label(Arc::new(
                LabelRewrite::replace("job", "all", "job", ".*").unwrap(),
            ))],
        );
        NativeTree::try_new(if merge_above {
            merge(rewritten)
        } else {
            rewritten
        })
        .unwrap()
    };

    // The rewrite itself: one series passes and leaves under the label it wrote.
    let mut relabelled = executor(&tree(false), pool());
    relabelled
        .push_evaluated(
            InputId::new(0),
            evaluated_chunk_of(
                &schema,
                named_metric("a", "x"),
                0,
                vec![Some(1.0), Some(2.0)],
                true,
            ),
        )
        .unwrap();
    let first = relabelled
        .next_chunk()
        .unwrap()
        .expect("the relabelled series");
    assert_eq!(first.series.metric, named_metric("a", "all"));

    let mut execution = executor(&tree(true), pool());
    execution
        .push_evaluated(
            InputId::new(0),
            evaluated_chunk_of(
                &schema,
                named_metric("a", "x"),
                0,
                vec![Some(1.0), Some(2.0)],
                true,
            ),
        )
        .unwrap();
    execution
        .push_evaluated(
            InputId::new(0),
            evaluated_chunk_of(&schema, named_metric("a", "y"), 1, vec![Some(3.0)], true),
        )
        .unwrap();
    execution.end_of_input().unwrap();
    let error = execution.next_chunk().unwrap_err().to_string();
    assert!(
        error.contains("vector cannot contain metrics with the same labelset")
            && error.contains("job=\"all\""),
        "{error}"
    );
}

/// A chunk that math empties still closes its series, under the labels the whole chain would have
/// given it: the label changes after the emptying step apply, and math drops the name.
#[test]
fn an_emptied_closing_chunk_carries_the_labels_of_the_whole_chain() {
    let grid = grid(0, 60_000, 2);
    let schema = evaluated_schema(Arc::clone(&grid));
    let replace = LabelRewrite::replace("job", "y", "job", "x").unwrap();
    let join = LabelRewrite::join("both", "-", &["__name__", "job"]).unwrap();
    let tree = NativeTree::try_new(map_ops(
        evaluated_input(Arc::clone(&grid)),
        vec![
            MapOp::Label(Arc::new(replace)),
            MapOp::Math(MathOp::Clamp { min: 2.0, max: 1.0 }),
            MapOp::Label(Arc::new(join)),
        ],
    ))
    .unwrap();
    let mut execution = executor(&tree, pool());
    execution
        .push_evaluated(
            InputId::new(0),
            evaluated_chunk_of(
                &schema,
                named_metric("a", "x"),
                0,
                vec![Some(1.0), Some(2.0)],
                true,
            ),
        )
        .unwrap();
    let chunks = run(&mut execution);
    let [closing] = chunks.as_slice() else {
        panic!("expected one closing chunk, got {}", chunks.len());
    };
    assert!(closing.is_last);
    assert_eq!(closing.series.time.len(), 0);
    // The name is gone before `label_join` reads it, and `job` was rewritten before the clamp.
    assert_eq!(closing.series.metric.name(), None);
    assert_eq!(closing.series.metric.get("both"), Some("-y"));
}

/// A label change reads no value, so a map of label changes alone hands histogram samples and
/// holes over as they came, where a math function would drop them.
#[test]
fn a_label_only_map_keeps_histogram_samples() {
    let grid = grid(0, 60_000, 3);
    let schema = evaluated_schema(Arc::clone(&grid));
    let table = histogram_table(2, 3);
    let chunk = evaluated_histogram_chunk_of(
        &schema,
        named_metric("a", "x"),
        0,
        vec![Some(0), None, Some(1)],
        &table,
        true,
    );
    let rewrite = LabelRewrite::replace("job", "y", "job", "x").unwrap();
    let mapped = map_chunk(
        &schema,
        &chunk,
        &[MapOp::Label(Arc::new(rewrite))],
        &mut |_| Ok(()),
    )
    .unwrap()
    .unwrap();
    assert_eq!(mapped.series.metric.get("job"), Some("y"));
    assert_eq!(mapped.series.time.len(), 3);
    let samples = mapped.series.fields.as_slice()[0]
        .iter()
        .collect::<Vec<_>>();
    assert!(matches!(
        samples.as_slice(),
        [
            SampleRef::Histogram(_),
            SampleRef::Missing,
            SampleRef::Histogram(_)
        ]
    ));
}

/// `label_join` over one source listed a thousand times writes a label a thousand times the
/// input's, so the map admits that before it builds the label: the bound covers the label it
/// writes, and a pool that cannot hold it refuses the chunk and gets every byte back.
#[test]
fn a_label_change_admits_the_label_it_writes_before_building_it() {
    let grid = grid(0, 60_000, 1);
    let schema = evaluated_schema(Arc::clone(&grid));
    let job = "j".repeat(1024);
    let sources = vec!["job"; 1024];
    let join = Arc::new(LabelRewrite::join("dst", "", &sources).unwrap());
    let chunk = evaluated_chunk_of(&schema, named_metric("m", &job), 0, vec![Some(1.0)], true);

    let mut admitted = 0;
    map_chunk(
        &schema,
        &chunk,
        &[MapOp::Label(Arc::clone(&join))],
        &mut |bytes| {
            admitted += bytes;
            Ok(())
        },
    )
    .unwrap();
    assert!(admitted >= 1024 * 1024, "{admitted}");
    // Each capture reference of a `label_replace` template can repeat the whole source value.
    let replace = LabelRewrite::replace("dst", &"$1".repeat(8), "job", "(.*)").unwrap();
    let mut metric = named_metric("m", &job);
    let bound = replace.written_bytes(&metric);
    replace.apply(&mut metric).unwrap();
    assert!(bound >= metric.get("dst").unwrap().len() + "dst".len());

    let pool = bounded_pool(256 * 1024);
    let tree = NativeTree::try_new(map_ops(
        evaluated_input(Arc::clone(&grid)),
        vec![MapOp::Label(join)],
    ))
    .unwrap();
    let mut execution = executor(&tree, Arc::clone(&pool));
    execution.push_evaluated(InputId::new(0), chunk).unwrap();
    let error = execution.next_chunk().unwrap_err();
    assert!(error.to_string().contains("Resources exhausted"), "{error}");
    assert_eq!(pool.reserved(), 0);
}

/// An ended execution keeps neither its input schema nor its grid, whether it drained its answer or
/// a rejected push stopped it; registered counters survive.
#[test]
fn an_ended_execution_keeps_no_input_schema_or_grid() {
    for fails in [false, true] {
        let out_grid = grid(0, 60_000, 4);
        let tree = NativeTree::try_new(evaluated_input(Arc::clone(&out_grid))).unwrap();
        let schema = Arc::clone(
            tree.root()
                .output
                .samples()
                .expect("an input node produces samples"),
        );
        // Both chunks are built while the schema is at hand: the one the input answers, and one the
        // failing case pushes at an input the tree does not have.
        let queued = evaluated_chunk(&schema, 0, vec![1.0; 4], true);
        let refused = evaluated_chunk(&schema, 0, vec![2.0; 4], true);
        let (schema_weak, grid_weak) = (Arc::downgrade(&schema), Arc::downgrade(&out_grid));

        let pool = pool();
        let mut execution = executor(&tree, Arc::clone(&pool));
        let metrics = metrics_of(&execution);
        drop(tree);
        drop(schema);
        drop(out_grid);
        assert!(
            root_holds(&execution, holds_input),
            "the root is not the input leaf the tree built"
        );

        execution.push_evaluated(InputId::new(0), queued).unwrap();
        assert!(pool.reserved() > 0, "the queued chunk was not charged for");
        if fails {
            let error = execution
                .push_evaluated(InputId::new(1), refused)
                .expect_err("a chunk at an input the tree does not have was queued");
            assert!(
                matches!(error, DataFusionError::Execution(_)),
                "the refusal is not an execution error: {error}"
            );
            assert!(
                error.to_string().contains("no input 1"),
                "the refusal does not name the input it was queued at: {error}"
            );
            // The push stopped the execution, so neither the chunk queued before it nor anything
            // the leaf held is answered or kept.
            assert_eq!(execution.state().reserved_bytes(), 0);
            assert_eq!(pool.reserved(), 0);
        } else {
            let answered = execution.finish().expect("the queued chunk is answered");
            assert_eq!(answered.len(), 1);
            assert_eq!(answered[0].series.metric, metric());
            assert_eq!(addressed(&answered), vec![(0, vec![Some(1.0); 4])]);
            // The answer holds the grid, so it goes before the checks below: what is asked about
            // there is what the execution kept, not what the caller's own chunk holds.
            drop(answered);
            drop(refused);
        }

        assert!(
            schema_weak.upgrade().is_none(),
            "the ended execution kept the schema its input was bound to"
        );
        assert!(
            grid_weak.upgrade().is_none(),
            "the ended execution kept the grid its input was addressed on"
        );
        assert_eq!(execution.state().reserved_bytes(), 0);
        assert_eq!(pool.reserved(), 0);
        assert!(
            execution.state().live.is_none(),
            "the ended execution kept its input slots"
        );
        let current = format!("native.root.{}", NodeMetric::CURRENT_RESERVED_BYTES);
        assert_eq!(
            gauge(&metrics, &current),
            0,
            "the ended execution still charges its leaf"
        );
        let peak = format!("native.p0.root.{}", NodeMetric::PEAK_RESERVED_BYTES);
        assert!(
            gauge(&metrics, &peak) > 0,
            "the peak the leaf reached did not survive the end of the execution"
        );
        assert!(
            !root_holds(&execution, holds_input),
            "the ended execution kept its root"
        );
    }
}

/// A chunk pushed after the input ended is refused without stopping the execution: the answer
/// already queued stays pullable.
#[test]
fn a_chunk_pushed_after_the_input_ended_is_refused() {
    let (tree, grid, _, _) = binary_tree(BinaryOp::Add, 4);
    let schema = evaluated_schema(Arc::clone(&grid));
    let pool = bounded_pool(1 << 22);
    let mut execution = executor(&tree, Arc::clone(&pool));
    let left = execution.state().input_ids(0).next().unwrap();
    let right = execution.state().input_ids(0).nth(1).unwrap();
    // Two matched series on each side, so the answer is two chunks and pulling one leaves one
    // queued: `{job="a"}` adds two to one, `{job="b"}` adds three to two.
    for (side, metric, value) in [
        (left, named_metric("m", "a"), 1.0),
        (left, named_metric("m", "b"), 2.0),
        (right, named_metric("m", "a"), 2.0),
        (right, named_metric("m", "b"), 3.0),
    ] {
        execution
            .push_evaluated(
                side,
                evaluated_chunk_of(&schema, metric, 0, vec![Some(value); 4], true),
            )
            .unwrap();
    }
    execution.end_of_input().expect("both operands closed");
    let first = execution
        .next_chunk()
        .unwrap()
        .expect("the first answer is settled");
    let first_job = first
        .series
        .metric
        .get("job")
        .expect("the answer keeps the labels it matched")
        .to_string();
    assert!(
        first_job == "a" || first_job == "b",
        "the answer names a job the operands do not hold: {first_job}"
    );
    // Whichever of the two the kernel matched first, it carries its whole grid: `{job="a"}` adds
    // two to one, `{job="b"}` adds three to two.
    let first_value = if first_job == "a" { 3.0 } else { 5.0 };
    assert_eq!(
        addressed(std::slice::from_ref(&first)),
        vec![(0, vec![Some(first_value); 4])],
        "the first answer does not hold the values its labels decide"
    );
    // One answer is still queued, and it is charged to the node holding it.
    let held = execution.state().reserved_bytes();
    assert!(
        held > 0,
        "the answer the caller has not pulled is not charged for"
    );
    assert_eq!(pool.reserved(), held);

    let rejection = execution
        .push_evaluated(
            left,
            evaluated_chunk_of(
                &schema,
                named_metric("m", "late"),
                0,
                vec![Some(9.0); 4],
                true,
            ),
        )
        .expect_err("a chunk pushed after the input ended was queued");
    assert!(
        matches!(rejection, DataFusionError::Execution(_)),
        "the refusal is not an execution error: {rejection}"
    );
    assert!(
        rejection.to_string().contains("already ended its input"),
        "the refusal does not say the input ended: {rejection}"
    );
    // The refused chunk was not queued, and nothing else changed: the answer still waits.
    assert_eq!(
        execution.state().reserved_bytes(),
        held,
        "the refused chunk changed what the execution holds"
    );
    assert_eq!(pool.reserved(), held);

    // The refusal did not stop the execution: the rest of the answer is still pullable.
    let mut pulled = vec![first];
    while let Some(chunk) = execution.next_chunk().unwrap() {
        pulled.push(chunk);
    }
    let mut answers = decided_by_job(&pulled);
    answers.sort_by(|left, right| left.0.cmp(&right.0));
    assert_eq!(
        answers,
        [
            (
                "a".to_string(),
                vec![
                    (0, Some(3.0)),
                    (1, Some(3.0)),
                    (2, Some(3.0)),
                    (3, Some(3.0))
                ]
            ),
            (
                "b".to_string(),
                vec![
                    (0, Some(5.0)),
                    (1, Some(5.0)),
                    (2, Some(5.0)),
                    (3, Some(5.0))
                ]
            ),
        ]
    );
    assert_eq!(execution.state().reserved_bytes(), 0);
    assert_eq!(pool.reserved(), 0);
}

/// A point-wise node reserves the series its kernel builds before the kernel runs: with a `1 << 20`
/// point dense result, a budget for the node's input but not its output is refused, and one for
/// both is admitted.
#[test]
fn point_wise_nodes_reserve_the_series_their_kernel_builds() {
    const MIB: usize = 1 << 20;
    let grid = grid(1_000, 1_000, 1 << 20);
    let one = || vector_of(scalar(1.0, Arc::clone(&grid)));
    let time = || eval_time(None, Arc::clone(&grid));
    let timestamp = NativeNode {
        output: one().output,
        expr: NativeExpr::Timestamp {
            input: Box::new(one()),
        },
    };
    let window = window_with(
        input(),
        RangeFunction::LastOverTime,
        1 << 31,
        None,
        Arc::clone(&grid),
    );
    let cases = [
        ("map", map(one(), vec![MathOp::Abs]), 9 * MIB),
        (
            "constant broadcast",
            broadcast_right(one(), 1.0, BinaryOp::Add, false),
            9 * MIB,
        ),
        ("timestamp", timestamp, 17 * MIB),
        ("window", window, MIB),
        (
            "parameterized map",
            parameterized(one(), ParameterizedOp::Round, vec![time()]),
            17 * MIB,
        ),
        (
            "dynamic broadcast",
            scalar_binary(one(), time(), binary_matching(BinaryOp::Add)),
            17 * MIB,
        ),
    ];
    for (node, root, inputs) in cases {
        let tree = NativeTree::try_new(root).unwrap();
        for (budget, fits) in [(inputs, false), (128 * MIB, true)] {
            let pool = bounded_pool(budget);
            let mut execution = executor(&tree, Arc::clone(&pool));
            let source = execution.state().input_ids(0).next();
            if let Some(input) = source {
                execution
                    .push_raw(input, raw_chunk(&raw_schema(), &[1_000], &[1.0], true))
                    .unwrap();
            }
            match execution.finish() {
                Ok(chunks) => {
                    assert!(fits, "{node}: the kernel ran without its series reserved");
                    let rows: usize = chunks.iter().map(|chunk| chunk.series.time.len()).sum();
                    assert_eq!(rows, 1 << 20, "{node}");
                }
                Err(error) => {
                    assert!(!fits, "{node}: {error}");
                    assert!(
                        matches!(error.find_root(), DataFusionError::ResourcesExhausted(_)),
                        "{node}: {error}"
                    );
                }
            }
            assert_eq!(pool.reserved(), 0, "{node}");
        }
    }
}

fn aggregate_with_output(input: NativeNode, op: BoundAggregate, output: NativeType) -> NativeNode {
    NativeNode {
        expr: NativeExpr::Aggregate {
            input: Box::new(input),
            op,
        },
        output,
    }
}

/// A state chunk carries its charge out of the producer's queue and returns it when the consumer
/// drops it.
#[test]
fn a_handed_over_state_chunk_keeps_its_charge_until_it_is_dropped() {
    let grid = grid(0, 60_000, 2);
    let schema = evaluated_schema(Arc::clone(&grid));
    let (state_kind, components) =
        crate::native::plan::aggregate_state_binding(AggregateKind::Sum, FieldKind::Float)
            .expect("sum keeps a mergeable state");
    let state_schema = Arc::new(AggregateStateSchema {
        group: Grouping::By(Arc::new([])),
        kind: state_kind,
        components: components.into(),
        accumulators: schema.fields.clone(),
        grid: Arc::clone(&grid),
    });
    let tree = NativeTree::try_new(NativeNode {
        expr: NativeExpr::Aggregate {
            input: Box::new(evaluated_input(Arc::clone(&grid))),
            op: BoundAggregate {
                kind: AggregateKind::Sum,
                group: Grouping::By(Arc::new([])),
                stage: AggregateStage::Partial,
                field_kind: FieldKind::Float,
            },
        },
        output: NativeType::AggregateState(Arc::clone(&state_schema)),
    })
    .unwrap();

    let memory_pool = bounded_pool(1 << 20);
    let mut exec = executor(&tree, Arc::clone(&memory_pool));
    exec.push_evaluated(
        InputId::new(0),
        evaluated_chunk(&schema, 0, vec![1.0, 2.0], true),
    )
    .unwrap();
    exec.end_of_input().unwrap();

    let chunk = exec
        .next_state()
        .unwrap()
        .expect("a partial sum exports one state chunk");
    let crate::native::state::StateChunk::Series { reservation, .. } = &chunk else {
        panic!("a partial producer exports series state, not a decoded row");
    };
    let carried = reservation
        .as_ref()
        .expect("the handed-over chunk carries the charge the queue released")
        .size();
    assert!(carried > 0, "a state chunk is worth more than no bytes");
    assert_eq!(
        crate::native::state::state_bytes(&chunk),
        carried,
        "the chunk carries exactly what the same chunk is worth, so nothing is left behind"
    );
    assert!(
        memory_pool.reserved() >= carried,
        "the pool still holds the handed-over bytes: reserved {}, carried {carried}",
        memory_pool.reserved()
    );

    let held = memory_pool.reserved();
    drop(chunk);
    assert_eq!(
        held - carried,
        memory_pool.reserved(),
        "dropping the chunk returns exactly the bytes it carried"
    );
    drop(exec);
    assert_eq!(0, memory_pool.reserved(), "the execution released its own");
}

#[test]
fn partial_final_matches_complete_over_concatenated_input() {
    for kind in [
        AggregateKind::Sum,
        AggregateKind::Count,
        AggregateKind::Group,
    ] {
        let grid = grid(0, 60_000, 2);
        let schema = evaluated_schema(Arc::clone(&grid));
        let (state_kind, components) =
            crate::native::plan::aggregate_state_binding(kind, FieldKind::Float).unwrap();
        let state_schema = Arc::new(AggregateStateSchema {
            group: Grouping::By(Arc::new([])),
            kind: state_kind,
            components: components.into(),
            accumulators: schema.fields.clone(),
            grid: Arc::clone(&grid),
        });
        let aggregate_tree = |stage| {
            let output = if stage == AggregateStage::Partial {
                NativeType::AggregateState(Arc::clone(&state_schema))
            } else {
                evaluated(Arc::clone(&grid))
            };
            let input = if stage == AggregateStage::Final {
                NativeNode {
                    expr: NativeExpr::Input(BoundInput {
                        output: NativeType::AggregateState(Arc::clone(&state_schema)),
                        source_index: 0,
                        ordering: SeriesOrdering::Contiguous,
                        time_unit: Default::default(),
                    }),
                    output: NativeType::AggregateState(Arc::clone(&state_schema)),
                }
            } else {
                evaluated_input(Arc::clone(&grid))
            };
            NativeTree::try_new(aggregate_with_output(
                input,
                BoundAggregate {
                    kind,
                    group: Grouping::By(Arc::new([])),
                    stage,
                    field_kind: FieldKind::Float,
                },
                output,
            ))
            .unwrap()
        };
        let mut partial_states = Vec::new();
        let mut backing_probe = None;
        for vals in [vec![1.0, 2.0], vec![3.0, 4.0]] {
            let tree = aggregate_tree(AggregateStage::Partial);
            let mut exec = executor(&tree, pool());
            exec.push_evaluated(InputId::new(0), evaluated_chunk(&schema, 0, vals, true))
                .unwrap();
            exec.end_of_input().unwrap();
            let mut series = Vec::new();
            while let Some(chunk) = exec.next_state().unwrap() {
                let crate::native::state::StateChunk::Series {
                    series: chunk_series,
                    ..
                } = chunk
                else {
                    panic!("Partial executor returned row state");
                };
                series.extend(chunk_series.into_iter().map(|series| (series, true)));
            }
            let source = Box::pin(futures::stream::iter(series.into_iter().map(Ok)));
            let frame_state_schema = Arc::new(
                datatypes::series::aggregate_state::AggregateStateSchema::try_new(
                    state_kind,
                    state_schema.components.to_vec(),
                )
                .unwrap(),
            );
            let frames = common_query::series_frame::pack_aggregate_state(
                source,
                frame_state_schema.clone(),
                Arc::clone(&schema),
            )
            .unwrap();
            let decoded = common_query::series_frame::unpack_aggregate_state(
                frames,
                Some(frame_state_schema),
                Some(Arc::clone(&schema)),
            )
            .unwrap();
            use futures::StreamExt;
            for row in futures::executor::block_on(decoded.collect::<Vec<_>>()) {
                let row = row.unwrap();
                let row =
                    crate::native::state::state_row_from_frame_row(row, &state_schema).unwrap();
                if kind == AggregateKind::Sum && backing_probe.is_none() {
                    let mut row = row.clone();
                    let field = row.fields.field(0).unwrap();
                    let value_len = field
                        .column(0)
                        .as_any()
                        .downcast_ref::<Float64Array>()
                        .unwrap()
                        .len();
                    let retained_len = 4096;
                    let values = Float64Array::from(vec![7.0; retained_len]);
                    let compensations = Float64Array::from(vec![0.0; retained_len]);
                    let value_slice = values.slice(0, value_len);
                    let compensation_slice = compensations.slice(0, value_len);
                    let item_fields = field.fields().clone();
                    let sliced = datatypes::arrow::array::StructArray::try_new(
                        item_fields,
                        vec![Arc::new(value_slice), Arc::new(compensation_slice)],
                        None,
                    )
                    .unwrap();
                    let list_field = Arc::new(datatypes::arrow::datatypes::Field::new(
                        "item",
                        sliced.data_type().clone(),
                        false,
                    ));
                    let list = datatypes::arrow::array::ListArray::new(
                        list_field.clone(),
                        datatypes::arrow::buffer::OffsetBuffer::new(
                            vec![0_i32, value_len as i32].into(),
                        ),
                        Arc::new(sliced),
                        None,
                    );
                    let fields = datatypes::arrow::array::StructArray::try_new(
                        vec![Arc::new(datatypes::arrow::datatypes::Field::new(
                            "v0",
                            list.data_type().clone(),
                            false,
                        ))]
                        .into(),
                        vec![Arc::new(list)],
                        None,
                    )
                    .unwrap();
                    row.fields =
                        datatypes::series::aggregate_state::StateFieldsBatch::try_from_arrow(
                            fields,
                            &datatypes::series::aggregate_state::AggregateStateSchema::try_new(
                                state_kind,
                                state_schema.components.to_vec(),
                            )
                            .unwrap(),
                        )
                        .unwrap();
                    backing_probe = Some(crate::native::state::StateChunk::Row(row));
                }
                partial_states.push(crate::native::state::StateChunk::Row(row));
            }
        }
        let tree_final = aggregate_tree(AggregateStage::Final);
        if let Some(state) = backing_probe {
            let crate::native::state::StateChunk::Row(row) = &state else {
                unreachable!("decoded final input is a row");
            };
            let item = row.fields.field(0).unwrap();
            let visible_len = item.len();
            let value = item
                .column(0)
                .as_any()
                .downcast_ref::<Float64Array>()
                .unwrap();
            let compensation = item
                .column(1)
                .as_any()
                .downcast_ref::<Float64Array>()
                .unwrap();
            // Each slice shares a primitive backing vector allocated at `retained_len` above.
            let backing_bytes = 2 * 4096 * std::mem::size_of::<f64>();
            assert_eq!(
                visible_len, 2,
                "the state row remains the fixture's two points"
            );
            assert!(value.values().inner().capacity() > visible_len * 100);
            assert!(compensation.values().inner().capacity() > visible_len * 100);

            // The charge is the row's own extent, not the 4096-element buffers it borrows.
            let own = crate::native::state::state_row_bytes(row);
            assert!(
                own < backing_bytes,
                "a row must not be charged the backing it borrows: own {own}, backing {backing_bytes}"
            );
            assert!(
                own >= 2 * visible_len * std::mem::size_of::<f64>(),
                "the charge still covers the values the row carries: {own}"
            );
            let mut constrained = executor(&tree_final, bounded_pool(own - 1));
            let error = constrained
                .push_state(
                    InputId::new(0),
                    crate::native::state::StateChunk::Row(row.clone()),
                )
                .expect_err("admission must account for the row it queues");
            assert!(is_resources_exhausted(&error), "{error}");
            assert_eq!(constrained.state().reserved_bytes(), 0);

            let sufficient_pool = bounded_pool(own + 64 * 1024);
            let mut sufficient = executor(&tree_final, Arc::clone(&sufficient_pool));
            sufficient
                .push_state(InputId::new(0), state)
                .expect("the budget covers the row and its bookkeeping");
            assert!(sufficient.state().reserved_bytes() >= own);
            assert!(sufficient_pool.reserved() >= own);
            drop(sufficient);
            assert_eq!(sufficient_pool.reserved(), 0);
        }
        let mut final_exec = executor(&tree_final, pool());
        let mut first_row_cost = None;
        for state in partial_states {
            // The cost the input queue charges is `state_bytes`, so that is what the assertion
            // pins: a row reported as zero bytes would be held unaccounted while it waits.
            if first_row_cost.is_none() {
                first_row_cost = Some(crate::native::state::state_bytes(&state));
            }
            final_exec.push_state(InputId::new(0), state).unwrap();
        }
        assert!(
            first_row_cost.unwrap() >= 2 * std::mem::size_of::<f64>(),
            "a queued state row must include retained Arrow component buffers"
        );
        assert!(
            final_exec.state().reserved_bytes() > 0,
            "the executor must reserve what its input queue holds"
        );
        final_exec.end_of_input().unwrap();
        let mut merged = Vec::new();
        while let Some(chunk) = final_exec.next_chunk().unwrap() {
            merged.push(chunk);
        }
        assert_eq!(final_exec.state().reserved_bytes(), 0);
        let mut complete = executor(&aggregate_tree(AggregateStage::Complete), pool());
        for vals in [vec![1.0, 2.0], vec![3.0, 4.0]] {
            complete
                .push_evaluated(InputId::new(0), evaluated_chunk(&schema, 0, vals, true))
                .unwrap();
        }
        complete.end_of_input().unwrap();
        let mut serial = Vec::new();
        while let Some(chunk) = complete.next_chunk().unwrap() {
            serial.push(chunk);
        }
        let (merged, serial) = (groups_of(&merged), groups_of(&serial));
        assert_eq!(
            merged
                .iter()
                .map(|g| (&g.0, &g.1, g.2.iter().map(|p| p.0).collect::<Vec<_>>()))
                .collect::<Vec<_>>(),
            serial
                .iter()
                .map(|g| (&g.0, &g.1, g.2.iter().map(|p| p.0).collect::<Vec<_>>()))
                .collect::<Vec<_>>()
        );
        // The 1e-10 tolerance follows `partials_merge_to_the_serial_result` in
        // `aggregate/tests.rs`; reassociation may change finite sum rounding, so use both
        // absolute and relative bounds (with a unit floor for values near zero).
        for (actual, expected) in merged
            .iter()
            .flat_map(|g| &g.2)
            .zip(serial.iter().flat_map(|g| &g.2))
        {
            if kind != AggregateKind::Sum {
                assert_eq!(actual.1, expected.1);
            } else {
                let (a, e) = (actual.1.unwrap(), expected.1.unwrap());
                assert!((a - e).abs() <= 1e-10 * e.abs().max(1.0));
            }
        }
    }
}

#[test]
fn exporting_a_partial_charges_the_fold_and_the_groups_it_builds() {
    use crate::aggregate::{AggregateOp, FloatAggregator};

    let grid = grid(0, 1, 16);
    let schema = evaluated_schema(Arc::clone(&grid));
    let series = datatypes::series::samples::Series::try_new(
        &schema,
        metric(),
        TimeAxis::Grid(GridRange::try_new(Arc::clone(&grid), 0, 16).unwrap()),
        SeriesFields::one(Samples::from_float(Float64Array::from(vec![Some(1.0); 16]))),
    )
    .unwrap();
    let mut aggregator = FloatAggregator::try_new(
        &schema,
        AggregateOp::Sum,
        crate::aggregate::Grouping::By(&[]),
    )
    .unwrap();
    aggregator.update(&series).unwrap();
    let fold_bytes = aggregator.state_bytes();

    let mut charges = Vec::new();
    let partial = aggregator
        .finish_partial_budgeted(|bytes| {
            charges.push(bytes);
            Ok(())
        })
        .unwrap();
    assert_eq!(
        1,
        charges.len(),
        "the export is admitted once, before it runs"
    );

    // The groups it built, measured as the chunk that carries them is measured.
    let (kind, components) =
        crate::native::plan::aggregate_state_binding(AggregateKind::Sum, FieldKind::Float).unwrap();
    let chunk_bytes =
        crate::native::state::state_bytes(&crate::native::state::StateChunk::Series {
            series: partial.groups,
            state_schema: Arc::new(AggregateStateSchema {
                group: Grouping::By(Arc::new([])),
                kind,
                components: components.into(),
                accumulators: schema.fields.clone(),
                grid,
            }),
            reservation: None,
        });
    assert!(fold_bytes > 0, "the fold holds its blocks");
    assert!(chunk_bytes > 0, "the export builds groups");
    // The admitted figure covers what the export still reads *and* what it produced, because both
    // are live while it runs. Charging only the output would leave the fold's blocks unaccounted.
    assert!(
        charges[0] >= fold_bytes.saturating_add(chunk_bytes).saturating_sub(2048),
        "the admitted figure covers the fold ({fold_bytes}) and the exported groups ({chunk_bytes}): {}",
        charges[0]
    );
}

#[test]
fn grid_position_reads_the_lattice_and_reports_what_is_off_it() {
    let grid = EvalGrid::try_new(GridSpec::try_new(1_000, 30_000, 3).unwrap()).unwrap();
    // Points of the lattice answer their own index, whether the position is the first, the last,
    // or between them.
    assert_eq!(0, grid_position(&grid, 1_000).unwrap());
    assert_eq!(1, grid_position(&grid, 31_000).unwrap());
    assert_eq!(2, grid_position(&grid, 61_000).unwrap());
    // A timestamp off the lattice, one before the grid, and one past its end are disagreements
    // between the selection and its binding, so each is reported rather than rounded into a point.
    for off in [1_001, 8_999, 0, 91_000, 91_001] {
        assert!(
            grid_position(&grid, off).is_err(),
            "{off} is not a point of the grid"
        );
    }
}

#[test]
fn grid_position_still_answers_a_lattice_whose_offset_does_not_fit_in_an_i64() {
    // The points are `i64::MIN`, `-1` and `i64::MAX - 1`: the last sits `2 * i64::MAX` past the
    // start, so only the `i128` path can place it.
    let grid = EvalGrid::try_new(GridSpec::try_new(i64::MIN, i64::MAX, 3).unwrap()).unwrap();
    assert_eq!(0, grid_position(&grid, i64::MIN).unwrap());
    // The offset is `i64::MAX`, the widest the fast path accepts.
    assert_eq!(1, grid_position(&grid, -1).unwrap());
    assert_eq!(2, grid_position(&grid, i64::MAX - 1).unwrap());

    // The third point of this grid is `0`, and its offset is `i64::MAX + 1`, one past what the
    // fast path accepts.
    let grid = EvalGrid::try_new(GridSpec::try_new(i64::MIN, 1_i64 << 62, 3).unwrap()).unwrap();
    assert_eq!(2, grid_position(&grid, 0).unwrap());
}

#[test]
fn grid_position_reports_a_timestamp_whose_offset_overflows_and_misses_the_lattice() {
    // The difference does not fit in an `i64`, so the `i128` path answers. Wrapped, it would be
    // negative, which is not a position either: the answer is the lattice's own rejection, not a
    // panic and not some row read through a wrapped offset.
    let grid = EvalGrid::try_new(GridSpec::try_new(i64::MIN + 5, 1, 10).unwrap()).unwrap();
    assert_eq!(0, grid_position(&grid, i64::MIN + 5).unwrap());
    let error = grid_position(&grid, i64::MAX).unwrap_err().to_string();
    assert!(error.contains("is not a point of"), "{error}");
}

/// While a dynamic scalar is pending, a broadcast, a parameterized map, a parameterized `topk` and
/// a parameterized histogram function pull their vector input instead of leaving it queued at the
/// source, where every slice of one allocation is billed that whole allocation.
#[test]
fn a_node_waiting_for_a_dynamic_scalar_bills_its_input_allocation_once() {
    const POINTS: usize = 4096;
    const SLICES: usize = 32;
    const LEN: usize = POINTS / SLICES;
    let grid = grid(0, 1_000, POINTS as u64);
    let schema = evaluated_schema(Arc::clone(&grid));
    let vector = || evaluated_input(Arc::clone(&grid));
    let parameter = || scalar_of(evaluated_input_with_source_index(Arc::clone(&grid), 1));
    let topk = {
        let input = vector();
        NativeNode {
            output: input.output.clone(),
            expr: NativeExpr::ParameterizedTopK {
                input: Box::new(input),
                op: BoundVectorOp::TopK {
                    k: 0.0,
                    top: true,
                    group: Grouping::By(Arc::from([])),
                },
                parameter: Box::new(parameter()),
            },
        }
    };
    let histogram = {
        let input = vector();
        NativeNode {
            output: input.output.clone(),
            expr: NativeExpr::ParameterizedHistogram {
                input: Box::new(input),
                op: BoundVectorOp::Histogram(HistogramFunction::Quantile(0.0)),
                parameters: vec![parameter()],
            },
        }
    };
    let answers = |answer: fn(f64) -> f64| {
        Some(
            (0..POINTS)
                .map(|at| Some(answer(at as f64)))
                .collect::<Vec<_>>(),
        )
    };
    // `x * scalar(y)`, `clamp_min(x, scalar(y))`, `topk(scalar(y), x)` with `y` = 2, and
    // `histogram_quantile(scalar(y), x)`, which has no histogram to answer from.
    let cases = [
        (
            scalar_binary(vector(), parameter(), binary_matching(BinaryOp::Mul)),
            answers(|x| x * 2.0),
        ),
        (
            parameterized(vector(), ParameterizedOp::ClampMin, vec![parameter()]),
            answers(|x| x.max(2.0)),
        ),
        (topk, answers(|x| x)),
        (histogram, None),
    ];
    let values = Float64Array::from_iter_values((0..POINTS).map(|at| at as f64));
    let allocation = POINTS * std::mem::size_of::<f64>();
    for (root, expected) in cases {
        let tree = NativeTree::try_new(root).unwrap();
        let pool = bounded_pool(64 << 20);
        let mut execution = executor(&tree, Arc::clone(&pool));
        let x = execution.state().input_ids(0).next().unwrap();
        let y = execution.state().input_ids(1).next().unwrap();
        for slice in 0..SLICES {
            let chunk = evaluated_array_chunk_of(
                &schema,
                named_metric("x", "a"),
                slice * LEN,
                values.slice(slice * LEN, LEN),
                slice + 1 == SLICES,
            );
            execution.push_evaluated(x, chunk).unwrap();
            assert!(execution.next_chunk().unwrap().is_none());
        }
        // One slice per queued chunk would hold `SLICES` allocations.
        assert!(pool.reserved() < 4 * allocation, "{}", pool.reserved());
        execution
            .push_evaluated(
                y,
                evaluated_chunk_of(
                    &schema,
                    named_metric("y", "b"),
                    0,
                    vec![Some(2.0); POINTS],
                    true,
                ),
            )
            .unwrap();
        let chunks = execution.finish().unwrap();
        let answered: Vec<Option<f64>> = chunks.iter().flat_map(sample_values).collect();
        match expected {
            Some(expected) => assert_eq!(answered, expected),
            None => assert!(answered.iter().all(Option::is_none), "{answered:?}"),
        }
        drop(execution);
        assert_eq!(pool.reserved(), 0);
    }
}

/// `sort(x * scalar(y))` over series in allocations of their own: a held chunk's allocation stops
/// being billed once the broadcast hands it on, so the input and the sort's copy of the output are
/// not both billed in full. Billing every held allocation until the last one is out needs about 76
/// allocations here; the source queue releasing per chunk needed about 43.
#[test]
fn a_held_chunk_is_released_as_the_broadcast_hands_it_on() {
    const SERIES: usize = 32;
    const POINTS: usize = 1024;
    let grid = grid(0, 1_000, POINTS as u64);
    let schema = evaluated_schema(Arc::clone(&grid));
    let root = vector_op(
        scalar_binary(
            evaluated_input(Arc::clone(&grid)),
            scalar_of(evaluated_input_with_source_index(Arc::clone(&grid), 1)),
            binary_matching(BinaryOp::Mul),
        ),
        BoundVectorOp::Sort(SortOrder::Desc),
    );
    let tree = NativeTree::try_new(root).unwrap();
    let pool = bounded_pool(56 * POINTS * std::mem::size_of::<f64>());
    let mut execution = executor(&tree, Arc::clone(&pool));
    let x = execution.state().input_ids(0).next().unwrap();
    let y = execution.state().input_ids(1).next().unwrap();
    for series in 0..SERIES {
        let chunk = evaluated_chunk_of(
            &schema,
            named_metric("x", &format!("j{series}")),
            0,
            vec![Some(series as f64); POINTS],
            true,
        );
        execution.push_evaluated(x, chunk).unwrap();
        assert!(execution.next_chunk().unwrap().is_none());
    }
    execution
        .push_evaluated(
            y,
            evaluated_chunk_of(
                &schema,
                named_metric("y", "b"),
                0,
                vec![Some(2.0); POINTS],
                true,
            ),
        )
        .unwrap();
    let chunks = execution.finish().unwrap();
    assert_eq!(chunks.len(), SERIES);
    drop(execution);
    assert_eq!(pool.reserved(), 0);
}
