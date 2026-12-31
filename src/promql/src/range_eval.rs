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

//! Range-vector window evaluation of raw series onto an evaluation grid.

#[cfg(test)]
use std::cell::Cell;
use std::ops::Range;
use std::sync::Arc;

use common_query::prelude::{GREPTIME_TEMPORALITY_DELTA, OTLP_AGGREGATION_TEMPORALITY_LABEL};
use common_query::prometheus::is_prometheus_stale_nan;
use common_query::promql_annotations::PromqlAnnotationCollector;
use datafusion::arrow::array::{Array, Float64Array};
use datafusion::error::{DataFusionError, Result};
use datatypes::series::SeriesLabels;
use datatypes::series::histogram::CounterResetHint;
use datatypes::series::raw::RawSeriesChunk;
use datatypes::series::raw::SeriesIdentity;
use datatypes::series::samples::{
    DenseSamplesRef, SampleRef, Samples, Series, SeriesFields, SeriesSchema,
};
use datatypes::series::time::{EvalGrid, GridRange, GridSpec, TimeAxis};

use crate::evaluated::EvaluatedChunk;
use crate::grid_series::{GridSample, GridSeriesBuilder, METADATA_LABELS, external};
use crate::histogram_eval::float_histogram::FloatHistogram;
use crate::raw_time::RawTimeUnit;
use crate::source::is_stale_sample;

mod function;
mod histogram;
#[cfg(test)]
mod tests;

pub use function::RangeFunction;
pub(crate) use function::quantile;

/// The samples a range selector reads at evaluation time `T`: source timestamps in
/// `(E - range_ms, E]`, where `E` is `T - offset_ms`, or `anchor_ms - offset_ms` with `@`. A
/// modifier widens that: `anchored` also reads the lookback before `E - range_ms`, `smoothed` the
/// lookback on both sides, and a scan feeding the window has to read that much more.
#[derive(Clone, Copy, Debug, serde::Serialize, serde::Deserialize, PartialEq, Hash, Eq)]
pub struct RangeWindow {
    /// Positive window length in milliseconds.
    pub range_ms: i64,
    /// Selector offset in milliseconds; positive reads earlier samples.
    pub offset_ms: i64,
    /// The resolved `@` timestamp in milliseconds, with `start()` and `end()` already replaced
    /// by the statement's start and end.
    pub anchor_ms: Option<i64>,
    /// The experimental `anchored` or `smoothed` selector modifier, which also reads samples
    /// around the window.
    pub modifier: Option<RangeModifier>,
}

/// The experimental range selector modifiers of Prometheus, which read samples beyond the
/// window to pin its boundary values. Not to be confused with an `@` anchor, which fixes the
/// window's end.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize, Hash)]
pub enum RangeModifier {
    /// `anchored`: the window also reads the last sample at or before its start, up to the
    /// statement's lookback before it, and takes it as the value at the start.
    Anchored { lookback_ms: i64 },
    /// `smoothed`: the window also reads samples up to the lookback before its start and after its
    /// end, and interpolates the values at both boundaries.
    Smoothed { lookback_ms: i64 },
}

impl RangeModifier {
    /// How far before the window start the window also reads.
    pub(crate) fn before_ms(self) -> i64 {
        match self {
            Self::Anchored { lookback_ms } | Self::Smoothed { lookback_ms } => lookback_ms,
        }
    }

    /// How far after the window end the window also reads.
    pub(crate) fn after_ms(self) -> i64 {
        match self {
            Self::Anchored { .. } => 0,
            Self::Smoothed { lookback_ms } => lookback_ms,
        }
    }

    pub(crate) fn name(self) -> &'static str {
        match self {
            Self::Anchored { .. } => "anchored",
            Self::Smoothed { .. } => "smoothed",
        }
    }
}

/// The valid samples of one field inside one window, in source order.
pub(crate) struct FloatWindow<'a> {
    /// Sample timestamps shifted by the offset onto the evaluation timeline; non-empty.
    pub timestamps: &'a [i64],
    pub values: &'a [f64],
    /// The counter resets this window contains, ascending by sample. Empty for every function
    /// that does not correct counters and for every window of a series that never reset.
    pub counter_resets: &'a [CounterReset],
    /// Evaluation timestamp `T`. `timestamps` lie in `(T - range_ms, T]`, except for an
    /// `@`-anchored `predict_linear`, which evaluates the first point's window at every `T`, and
    /// for a range modifier, which widens the window by the lookback as [`RangeWindow`] says.
    pub eval_ts: i64,
    pub range_ms: i64,
    /// The parameter of a fold that reads it per grid point, as `quantile_over_time` does with a
    /// φ that varies; `None` when the fold binds its parameter as a constant.
    pub parameter: Option<f64>,
}

/// Computes one window result; `None` means the window has no result.
pub(crate) type WindowKernel = Box<dyn FnMut(FloatWindow<'_>) -> Option<f64> + Send>;

/// The windows of one field at consecutive grid points, as ranges into the field's retained
/// samples.
pub(crate) struct FloatWindows<'a> {
    /// The retained samples, in time order.
    pub timestamps: &'a [i64],
    pub values: &'a [f64],
    /// Counter resets over the retained samples, ascending by position.
    pub resets: &'a [CounterReset],
    /// Absolute position of `timestamps[0]`: a reset position is `base` plus a sample index.
    pub base: u64,
    /// One half-open sample range `[start, end)` per window. Starts and ends are each
    /// nondecreasing. The time window is left-open, `(T - range_ms, T]`.
    pub windows: &'a [Range<usize>],
    /// The evaluation timestamp of each window.
    pub eval_ts: &'a [i64],
    pub range_ms: i64,
}

/// Computes a batch of one field's windows at once, appending one result per window to `out`.
pub(crate) type BatchKernel = Box<dyn FnMut(&FloatWindows<'_>, &mut Vec<Option<f64>>) + Send>;

/// Grid points accumulated before a batch kernel call. Sized to keep the per-field span and
/// column buffers in cache while staying large enough to amortise the call.
const EVALUATION_BATCH: usize = 512;

/// Evaluates range windows over series pushed one at a time, chunk by chunk.
///
/// Each push hands out the grid points its samples completed as one [`EvaluatedChunk`]. A series
/// closes exactly once, on a chunk marked `is_last`, which is handed out even when empty.
///
/// Fields are evaluated independently over their own valid samples; a raw row holding a stale
/// marker in any field is dropped. Native histogram samples need a [`RangeFunction`]; an evaluator
/// built from a bare kernel rejects them.
pub struct RangeEvaluator {
    grid: Arc<EvalGrid>,
    /// The window with `offset_ms` replaced by the offset samples are shifted by.
    window: RangeWindow,
    replay: Replay,
    kernel: WindowKernel,
    /// The kernel of `rate` or `increase` over a series marked as OTLP delta temporality, which
    /// the existing plan picks per series: the sum of the window's increments, over the range for
    /// `rate`. `None` for every other function.
    delta_kernel: Option<WindowKernel>,
    function: Option<RangeFunction>,
    annotations: Option<PromqlAnnotationCollector>,
    output_schema: Arc<SeriesSchema>,
    output: GridSeriesBuilder,
    /// The grid of evaluated input series, such as the inner result of a subquery; `None` for
    /// raw input.
    input_grid: Option<GridSpec>,
    series: Option<SeriesState>,
    fields: Vec<FieldSamples>,
    row: Vec<Option<GridSample>>,
    drops_metric_name: bool,
    /// Raised by the first non-empty window, where Prometheus validates function arguments.
    window_error: Option<String>,
    #[cfg(test)]
    bulk_ingests: usize,
    /// The batch form of `function`, when it has one and the input allows it. Present only for
    /// `Replay::PerPoint`, whose windows advance with the grid; an anchored selector replays one
    /// window and gains nothing from batching.
    batch: Option<BatchKernel>,
    /// Windows accumulated for the next batch call.
    pending: PendingBatch,
    /// Kept between chunks so the bulk ingest does not allocate per push.
    bulk_scratch: BulkScratch,
    /// The unit of raw input timestamps; evaluated input is always on a millisecond grid.
    raw_time_unit: RawTimeUnit,
    /// The payloads and window times a raw chunk in another unit is converted into.
    converted: (Vec<i64>, Vec<i64>),
    /// Whether the fold reads a parameter per output grid point, so [`Self::point_parameters`]
    /// has to be installed before the first push.
    parameterized: bool,
    /// The parameter of each output grid point, indexed like the grid; `None` until installed, and
    /// `Some` of no parameters on a grid of no points, which reads none.
    point_parameters: Option<Vec<Option<f64>>>,
    #[cfg(test)]
    batch_calls: usize,
}

/// The buffers the bulk ingest needs for a chunk whose samples are not retained as they arrive:
/// the timestamps shifted by the selector offset, and one compacted column per field.
#[derive(Default)]
struct BulkScratch {
    timestamps: Vec<i64>,
    windows: Vec<i64>,
    columns: Vec<Vec<f64>>,
}

impl BulkScratch {
    /// The bytes these buffers hold, by capacity.
    fn bytes(&self) -> usize {
        (self.timestamps.capacity() + self.windows.capacity()) * std::mem::size_of::<i64>()
            + self.columns.capacity() * std::mem::size_of::<Vec<f64>>()
            + self
                .columns
                .iter()
                .map(|column| column.capacity() * std::mem::size_of::<f64>())
                .sum::<usize>()
    }
}

/// Windows accumulated for the next batch call: one list per field.
struct PendingBatch {
    /// Grid index of each accumulated point, ascending.
    ///
    /// Not assumed contiguous: `evaluate` skips the grid points whose window ends before the
    /// series has a sample, so a batch can span such a gap and must write each point to its own
    /// row.
    indices: Vec<usize>,
    /// Evaluation timestamp of each accumulated point.
    eval_ts: Vec<i64>,
    /// The retained-sample range of each point's window, one list per field.
    ///
    /// A span is relative to the retained arrays at the time it was recorded, not an absolute
    /// index, so [`FieldSamples::advance`] invalidates it: that is why `evaluate` flushes the
    /// batch before advancing.
    spans: Vec<Vec<Range<usize>>>,
    /// One output column per field, written by the batch kernel.
    columns: Vec<Vec<Option<f64>>>,
    /// Cursor into each field's retained timestamps; valid across batch flushes, but invalidated
    /// when `FieldSamples::advance` drains the retained arrays.
    ends: Vec<usize>,
    /// Whether each cursor has been positioned by binary search since the last drain.
    positioned: Vec<bool>,
}

impl PendingBatch {
    fn with_fields(fields: usize) -> Self {
        Self {
            indices: Vec::new(),
            eval_ts: Vec::new(),
            spans: vec![Vec::new(); fields],
            columns: vec![Vec::new(); fields],
            ends: vec![0; fields],
            positioned: vec![false; fields],
        }
    }

    fn len(&self) -> usize {
        self.eval_ts.len()
    }

    fn is_empty(&self) -> bool {
        self.eval_ts.is_empty()
    }

    /// The bytes this batch's own vectors hold, by capacity.
    fn bytes(&self) -> usize {
        let spans: usize = self.spans.iter().map(|spans| spans.capacity()).sum();
        let columns: usize = self.columns.iter().map(|column| column.capacity()).sum();
        self.indices.capacity() * std::mem::size_of::<usize>()
            + self.eval_ts.capacity() * std::mem::size_of::<i64>()
            + spans * std::mem::size_of::<Range<usize>>()
            + columns * std::mem::size_of::<Option<f64>>()
            + self.ends.capacity() * std::mem::size_of::<usize>()
            + self.positioned.capacity() * std::mem::size_of::<bool>()
    }

    /// Drops the accumulated points, keeping the allocations.
    fn clear_points(&mut self) {
        self.indices.clear();
        self.eval_ts.clear();
        for spans in &mut self.spans {
            spans.clear();
        }
    }

    fn reset_cursors(&mut self) {
        self.ends.fill(0);
        self.positioned.fill(false);
    }
}

#[cfg(test)]
thread_local! {
    static POSITION_COMPARISONS: Cell<u64> = const { Cell::new(0) };
}

#[inline]
fn timestamp_le(timestamp: i64, eval_ts: i64) -> bool {
    #[cfg(test)]
    POSITION_COMPARISONS.with(|count| count.set(count.get() + 1));
    timestamp <= eval_ts
}

/// Records one point for the next batch call: its evaluation timestamp and, per field, the range
/// of retained samples its window covers.
fn accumulate(pending: &mut PendingBatch, index: usize, eval_ts: i64, fields: &[FieldSamples]) {
    debug_assert_eq!(pending.spans.len(), fields.len());
    pending.indices.push(index);
    pending.eval_ts.push(eval_ts);
    for (field_index, (spans, field)) in pending.spans.iter_mut().zip(fields).enumerate() {
        // Cursors refer to retained arrays, which are unchanged by flushes. `head` only moves
        // forward; never revisit samples already behind every remaining window.
        pending.ends[field_index] = pending.ends[field_index].max(field.head);
        if !pending.positioned[field_index] {
            pending.ends[field_index] = field.window_times()[field.head..]
                .partition_point(|&timestamp| timestamp_le(timestamp, eval_ts))
                + field.head;
            pending.positioned[field_index] = true;
        } else {
            let windows = field.window_times();
            while pending.ends[field_index] < windows.len()
                && timestamp_le(windows[pending.ends[field_index]], eval_ts)
            {
                pending.ends[field_index] += 1;
            }
        }
        spans.push(field.head..pending.ends[field_index]);
    }
}

fn expired_float_samples(timestamps: &[i64], lower: i128) -> usize {
    // A bound outside the timestamp domain expires either no samples or all of them.
    let Ok(lower_in_domain) = i64::try_from(lower) else {
        return if lower < i128::from(i64::MIN) {
            0
        } else {
            timestamps.len()
        };
    };
    // Probe near the cursor before searching the retained buffer. A step may
    // expire only a few samples even when the buffer holds many future points.
    const PROBE: usize = 8;
    match timestamps {
        [] => 0,
        [first, ..] if *first > lower_in_domain => 0,
        [_, second, rest @ ..] if *second <= lower_in_domain => {
            let expired = |&timestamp: &i64| timestamp <= lower_in_domain;
            if rest.get(PROBE - 1).is_some_and(expired) {
                2 + PROBE + expired_float_tail(&rest[PROBE..], lower_in_domain)
            } else {
                2 + rest[..rest.len().min(PROBE - 1)].partition_point(expired)
            }
        }
        _ => 1,
    }
}

/// The small cursor probe already found expired samples. Search a prefix sized to
/// the expired run so a large retained window does not make each step more expensive.
#[inline(never)]
fn expired_float_tail(timestamps: &[i64], lower: i64) -> usize {
    let mut start = 0;
    let mut end = timestamps.len().min(8);
    while end < timestamps.len() && timestamps[end - 1] <= lower {
        start = end;
        end = timestamps.len().min(end.saturating_mul(2));
    }
    start + timestamps[start..end].partition_point(|&timestamp| timestamp <= lower)
}

/// The first position from `from` on whose timestamp is after `bound`, if that is `stride`
/// positions ahead. Successive windows often advance by the same number of samples, so the
/// previous step's count is tried before searching.
fn predict_boundary(timestamps: &[i64], from: usize, stride: usize, bound: i128) -> Option<usize> {
    let bound = i64::try_from(bound).ok()?;
    let at = from + stride;
    let next = *timestamps.get(at)?;
    (next > bound && (stride == 0 || timestamps[at - 1] <= bound)).then_some(at)
}

/// Records a contiguous run of ready windows for one float field without a range modifier.
/// When a gap is found, the cursor skips it and the caller publishes the run before resuming.
fn accumulate_float_points(
    pending: &mut PendingBatch,
    cursor: &mut usize,
    field: &mut FieldSamples,
    grid: &[i64],
    spec: GridSpec,
    range: i128,
) -> Range<usize> {
    let spans = &mut pending.spans[0];
    let mut start = *cursor;
    let times = field.window_times();
    let mut head = field.head;
    let mut end = pending.ends[0];
    let mut positioned = pending.positioned[0];
    let (mut head_stride, mut end_stride) = (0, 0);
    while *cursor < grid.len() && spans.len() < EVALUATION_BATCH {
        let eval_ts = grid[*cursor];
        let lower = i128::from(eval_ts) - range;
        let previous = head;
        head = predict_boundary(times, head, head_stride, lower)
            .unwrap_or_else(|| head + expired_float_samples(&times[head..], lower));
        head_stride = head - previous;
        let Some(&earliest) = times.get(head) else {
            *cursor = grid.len();
            break;
        };
        if earliest > eval_ts {
            let step = i128::from(spec.step_ms);
            let steps = (i128::from(earliest) - i128::from(spec.start_ms) + step - 1) / step;
            *cursor = usize::try_from(steps).map_or(grid.len(), |i| i.min(grid.len()));
            if !spans.is_empty() {
                break;
            }
            start = *cursor;
            continue;
        }
        let previous = end;
        end = end.max(head);
        let ahead = (previous + end_stride).saturating_sub(end);
        if !positioned {
            end =
                head + times[head..].partition_point(|&timestamp| timestamp_le(timestamp, eval_ts));
            positioned = true;
        } else if let Some(at) = predict_boundary(times, end, ahead, i128::from(eval_ts)) {
            end = at;
        } else {
            while end < times.len() && timestamp_le(times[end], eval_ts) {
                end += 1;
            }
        }
        end_stride = end - previous;
        spans.push(head..end);
        *cursor += 1;
    }
    field.head = head;
    pending.ends[0] = end;
    pending.positioned[0] = positioned;
    start..start + spans.len()
}

/// Runs the batch kernel over the accumulated points and appends its columns.
fn flush_batch(
    kernel: &mut BatchKernel,
    pending: &mut PendingBatch,
    fields: &[FieldSamples],
    range_ms: i64,
    row: &mut Vec<Option<GridSample>>,
    output: &mut GridSeriesBuilder,
    #[cfg(test)] batch_calls: &mut usize,
) -> Result<()> {
    if pending.is_empty() {
        return Ok(());
    }
    #[cfg(test)]
    {
        *batch_calls += 1;
    }
    for (index, field) in fields.iter().enumerate() {
        let batch = FloatWindows {
            timestamps: &field.timestamps,
            values: &field.values,
            resets: &field.resets,
            base: field.base,
            windows: &pending.spans[index],
            eval_ts: &pending.eval_ts,
            range_ms,
        };
        kernel(&batch, &mut pending.columns[index]);
    }
    if let [column] = pending.columns.as_slice() {
        output.push_float_column(&pending.indices, column)?;
    } else {
        for (offset, &grid_index) in pending.indices.iter().enumerate() {
            row.clear();
            for column in &pending.columns {
                row.push(column[offset].map(GridSample::Float));
            }
            output.push_samples(grid_index, row)?;
        }
    }
    pending.clear_points();
    Ok(())
}

struct SeriesState {
    /// `None` for evaluated input, which arrives as one complete series.
    primary_key: Option<SeriesIdentity>,
    metric: SeriesLabels,
    /// Largest source timestamp retained so far, or `None` while the series holds no sample: a
    /// closing chunk of a series that never produced a value carries no position to read.
    last_ts: Option<i64>,
    /// Next grid index to evaluate.
    cursor: usize,
    /// Whether the input, or the evaluated series, has ended. The state stays until the buffered
    /// rows have been handed out: the closing chunk still needs its metric.
    closing: bool,
    /// Grid index after the last position handed out to the consumer.
    emitted_end: usize,
    /// Whether the series' samples are OTLP delta increments, which `rate` and `increase` sum
    /// instead of reading as a counter.
    delta: bool,
}

impl SeriesState {
    /// The bytes this series' identity holds, which the rows handed out do not cover.
    fn identity_bytes(&self) -> usize {
        // The key is sliced out of a decoded scan buffer and pins that whole allocation, so charge
        // its capacity. One series is held at a time, so no other slice shares the allocation.
        let primary_key = self
            .primary_key
            .as_ref()
            .map_or(0, SeriesIdentity::retained_bytes);
        let metric: usize = self.metric.name().map_or(0, |name| name.len())
            + self
                .metric
                .tags()
                .iter()
                .map(|tag| tag.name.len() + tag.value.len())
                .sum::<usize>();
        std::mem::size_of::<SeriesState>() + primary_key + metric
    }
}

/// How the windows of an `@`-anchored selector map to the grid.
///
/// Like Prometheus, an anchored selector is read once, as the window of the first grid point
/// with the offset rewritten to `start - (anchor - offset)`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Replay {
    /// Not anchored: every grid point reads its own window.
    PerPoint,
    /// The first point's result is reported at every point (step-invariant functions).
    Once,
    /// The first point's window is evaluated at every point (`predict_linear`).
    EveryPoint,
}

#[derive(Default)]
struct FieldSamples {
    /// The sample times a kernel reads, shifted by the offset.
    timestamps: Vec<i64>,
    /// The times window membership is decided on, aligned with `timestamps`, when they differ
    /// from them: for raw input finer than a millisecond ([`crate::raw_time`]).
    windows: Option<Vec<i64>>,
    values: Vec<f64>,
    /// Samples before `head` are behind every remaining window.
    head: usize,
    /// Native histogram samples, kept apart from the floats as Prometheus does.
    histograms: Vec<(i64, FloatHistogram)>,
    /// The window time of each histogram in `histograms`, aligned with it, and the number of
    /// floats queued before it, when window membership is decided on a finer time than payloads:
    /// for raw input finer than a millisecond ([`crate::raw_time`]).
    histogram_windows: Option<Vec<(i64, u64)>>,
    /// Histograms before `histogram_head` are behind every remaining window; their payloads are
    /// released by [`advance_histograms`](Self::advance_histograms).
    histogram_head: usize,
    /// Heap payload of the histograms in `histograms`, behind `histogram_head` included. Added on
    /// admission and subtracted on drain; a histogram is never modified in between, so both
    /// measurements agree.
    histogram_bytes: usize,
    /// Absolute sequence number of `values[0]`, monotonic across series, so dropping samples
    /// does not renumber the reset positions.
    base: u64,
    /// Resets between consecutive retained samples, ascending by position. Maintained only when
    /// `index_resets` is set.
    resets: Vec<CounterReset>,
    index_resets: bool,
}

/// One counter reset: a sample that dropped below the sample before it.
#[derive(Clone, Copy, Debug)]
pub(crate) struct CounterReset {
    /// Position of the later sample, as an absolute sequence number. Its predecessor is
    /// `position - 1`, so a window holding the samples `[start, end)` contains this reset
    /// exactly when `start < position < end`.
    pub position: u64,
    /// The value the reset adds back: the sample at `position - 1`, which is inside the window
    /// whenever the reset is.
    pub previous_value: f64,
}

/// The resets inside the window over the absolute positions `[start, end)`.
///
/// Left-open: a reset at `start` would add back a sample behind the window.
fn resets_between(resets: &[CounterReset], start: u64, end: u64) -> &[CounterReset] {
    let first = resets.partition_point(|reset| reset.position <= start);
    let count = resets[first..].partition_point(|reset| reset.position < end);
    &resets[first..first + count]
}

impl FieldSamples {
    /// The bytes this field's buffers hold, by capacity: the samples, the history behind `head`
    /// included, plus the estimated payload of the histograms still held.
    fn bytes(&self) -> usize {
        (self.timestamps.capacity() + self.windows.as_ref().map_or(0, Vec::capacity))
            * std::mem::size_of::<i64>()
            + self.values.capacity() * std::mem::size_of::<f64>()
            + self.histograms.capacity() * std::mem::size_of::<(i64, FloatHistogram)>()
            + self.histogram_windows.as_ref().map_or(0, |windows| {
                windows.capacity() * std::mem::size_of::<(i64, u64)>()
            })
            + self.resets.capacity() * std::mem::size_of::<CounterReset>()
            + self.histogram_bytes
    }

    fn new(index_resets: bool) -> Self {
        Self {
            index_resets,
            ..Self::default()
        }
    }

    /// The times window membership is decided on.
    fn window_times(&self) -> &[i64] {
        self.windows.as_deref().unwrap_or(&self.timestamps)
    }

    /// Appends one valid sample, recording a counter reset when it dropped below the previous
    /// float.
    ///
    /// The previous float may sit before an intervening native histogram. That is unobservable:
    /// a window holding both floats also holds the histogram, and counter functions report
    /// nothing for a mixed window.
    fn push(&mut self, timestamp: i64, window: Option<i64>, value: f64) {
        if self.index_resets
            && let Some(&previous_value) = self.values.last()
            && value < previous_value
        {
            self.resets.push(CounterReset {
                position: self.base + self.values.len() as u64,
                previous_value,
            });
        }
        self.timestamps.push(timestamp);
        if let (Some(windows), Some(window)) = (self.windows.as_mut(), window) {
            windows.push(window);
        }
        self.values.push(value);
    }

    /// Appends one valid histogram sample with the time its window membership is decided on,
    /// charging its heap payload.
    fn push_histogram(&mut self, timestamp: i64, window: Option<i64>, histogram: FloatHistogram) {
        self.histogram_bytes = self.histogram_bytes.saturating_add(histogram.heap_bytes());
        let floats_before = self.base + self.timestamps.len() as u64;
        if let Some(windows) = self.histogram_windows.as_mut() {
            windows.push((window.unwrap_or(timestamp), floats_before));
        }
        self.histograms.push((timestamp, histogram));
    }

    /// Same as calling [`push`](Self::push) once per sample.
    fn push_bulk(&mut self, timestamps: &[i64], windows: Option<&[i64]>, values: &[f64]) {
        debug_assert_eq!(timestamps.len(), values.len());
        if self.index_resets {
            let start = self.values.len();
            let mut previous = self.values.last().copied();
            for (offset, &value) in values.iter().enumerate() {
                if let Some(previous_value) = previous
                    && value < previous_value
                {
                    self.resets.push(CounterReset {
                        position: self.base + (start + offset) as u64,
                        previous_value,
                    });
                }
                previous = Some(value);
            }
        }
        self.timestamps.extend_from_slice(timestamps);
        if let (Some(retained), Some(windows)) = (self.windows.as_mut(), windows) {
            retained.extend_from_slice(windows);
        }
        self.values.extend_from_slice(values);
    }

    /// Drops the samples before `head` and the resets whose predecessor is one of them.
    fn advance(&mut self) {
        let head = std::mem::take(&mut self.head);
        if head == 0 {
            return;
        }
        self.base += head as u64;
        self.timestamps.drain(..head);
        if let Some(windows) = self.windows.as_mut() {
            windows.drain(..head);
        }
        self.values.drain(..head);
        // A reset at `base` would add back the last dropped sample, so it goes with it.
        let dropped = self
            .resets
            .partition_point(|reset| reset.position <= self.base);
        self.resets.drain(..dropped);
    }

    /// Drops the histograms before `histogram_head`, releasing the payload they held.
    fn advance_histograms(&mut self) {
        let head = std::mem::take(&mut self.histogram_head);
        if head == 0 {
            return;
        }
        let dropped: usize = self.histograms[..head]
            .iter()
            .map(|(_, histogram)| histogram.heap_bytes())
            .sum();
        self.histogram_bytes = self.histogram_bytes.saturating_sub(dropped);
        if let Some(windows) = self.histogram_windows.as_mut() {
            windows.drain(..head);
        }
        self.histograms.drain(..head);
    }

    /// The number of histograms from `histogram_head` whose window time is at or before `bound`.
    fn histogram_prefix(&self, bound: i128) -> usize {
        let head = self.histogram_head;
        match self.histogram_windows.as_deref() {
            Some(windows) => {
                windows[head..].partition_point(|&(timestamp, _)| i128::from(timestamp) <= bound)
            }
            None => self.histograms[head..]
                .partition_point(|(timestamp, _)| i128::from(*timestamp) <= bound),
        }
    }

    /// The window time of the earliest retained histogram.
    fn first_histogram_window_time(&self) -> Option<i64> {
        (self.histogram_head < self.histograms.len()).then(|| {
            self.histogram_windows
                .as_ref()
                .map_or(self.histograms[self.histogram_head].0, |windows| {
                    windows[self.histogram_head].0
                })
        })
    }

    /// The resets inside the window holding `len` samples from `head`.
    fn resets_in(&self, len: usize) -> &[CounterReset] {
        let start = self.base + self.head as u64;
        resets_between(&self.resets, start, start + len as u64)
    }
}

/// The heap bytes of the histograms boxed in `row`, beyond the slots themselves. The row survives
/// between pushes holding the last evaluated point.
fn boxed_bytes(row: &[Option<GridSample>]) -> usize {
    row.iter()
        .flatten()
        .map(|sample| match sample {
            GridSample::Histogram(histogram) => {
                std::mem::size_of::<FloatHistogram>() + histogram.heap_bytes()
            }
            GridSample::Float(_) => 0,
        })
        .sum()
}

impl RangeEvaluator {
    /// Creates an evaluator of `function` for the series of `input` onto `grid`.
    pub fn try_new(
        input: &SeriesSchema,
        grid: Arc<EvalGrid>,
        window: RangeWindow,
        function: RangeFunction,
    ) -> Result<Self> {
        Self::try_new_with_parameter(input, grid, window, function, false)
    }

    /// Creates an evaluator of `function` whose fold reads a parameter at every output grid point,
    /// as `quantile_over_time` does with a φ that is not a constant. The values are installed with
    /// [`Self::set_point_parameters`] before the first push.
    ///
    /// An `@`-anchored fold is replayed at every point rather than answered once: each point folds
    /// the same window with its own parameter, so the results differ.
    pub fn try_new_parameterized(
        input: &SeriesSchema,
        grid: Arc<EvalGrid>,
        window: RangeWindow,
        function: RangeFunction,
    ) -> Result<Self> {
        Self::try_new_with_parameter(input, grid, window, function, true)
    }

    /// `parameterized` tells whether the fold reads a parameter per grid point, which makes an
    /// `@`-anchored fold point-wise instead of step-invariant.
    fn try_new_with_parameter(
        input: &SeriesSchema,
        grid: Arc<EvalGrid>,
        window: RangeWindow,
        function: RangeFunction,
        parameterized: bool,
    ) -> Result<Self> {
        let mut window_error = None;
        if let RangeFunction::DoubleExponentialSmoothing { smoothing, trend } = function {
            // Prometheus rejects factors outside (0, 1); NaN passes its check.
            window_error = [("smoothing", smoothing), ("trend", trend)]
                .into_iter()
                .find(|(_, factor)| *factor <= 0.0 || *factor >= 1.0)
                .map(|(name, factor)| {
                    format!("invalid {name} factor. Expected: 0 < factor < 1, got: {factor}")
                });
        }
        if let Some(modifier) = window.modifier {
            check_modifier(input, modifier, function)?;
        }
        let fold_offset = fold_offset(grid.spec(), window)?;
        let step_invariant = !parameterized && !matches!(function, RangeFunction::PredictLinear(_));
        // A modified window corrects counters over the samples it holds rather than through the
        // reset index, and has no batch form.
        let (kernel, index_resets) = match window.modifier {
            Some(modifier) => (function.modified_kernel(modifier), false),
            None => (
                function.kernel(fold_offset),
                function.indexes_counter_resets(),
            ),
        };
        let mut evaluator =
            Self::with_kernel(input, grid, window, kernel, step_invariant, index_resets)?;
        evaluator.parameterized = parameterized;
        evaluator.drops_metric_name = function.drops_metric_name();
        if window.modifier.is_none() {
            evaluator.delta_kernel = function.delta_temporality_kernel(window.range_ms);
        }
        evaluator.window_error = window_error;
        evaluator.function = Some(function);
        // An anchored selector replays one window at every point, so its windows do not advance
        // with the grid and a batch would only repeat the same call.
        if matches!(evaluator.replay, Replay::PerPoint) && window.modifier.is_none() {
            evaluator.batch = function.batch_kernel();
        }
        Ok(evaluator)
    }

    /// `step_invariant` tells whether an `@`-anchored result holds at every grid point.
    /// `index_resets` tells whether the kernel corrects counters, which is the only case where
    /// the per-field reset index is worth maintaining.
    pub(crate) fn with_kernel(
        input: &SeriesSchema,
        grid: Arc<EvalGrid>,
        mut window: RangeWindow,
        kernel: WindowKernel,
        step_invariant: bool,
        index_resets: bool,
    ) -> Result<Self> {
        if window.range_ms <= 0 {
            return Err(DataFusionError::Plan(format!(
                "range must be positive, got {} ms",
                window.range_ms
            )));
        }
        let replay = match (window.anchor_ms, step_invariant) {
            (None, _) => Replay::PerPoint,
            (Some(_), true) => Replay::Once,
            (Some(_), false) => Replay::EveryPoint,
        };
        window.offset_ms = fold_offset(grid.spec(), window)?;
        let output_schema = Arc::new(SeriesSchema {
            fields: input.fields.clone(),
            eval_grid: Some(grid.clone()),
        });
        Ok(Self {
            grid,
            window,
            replay,
            kernel,
            delta_kernel: None,
            function: None,
            annotations: None,
            output: GridSeriesBuilder::try_new(output_schema.clone())?,
            input_grid: input.eval_grid.as_ref().map(|grid| grid.spec()),
            output_schema,
            series: None,
            fields: input
                .fields
                .iter()
                .map(|_| FieldSamples::new(index_resets))
                .collect(),
            row: Vec::with_capacity(input.fields.len()),
            drops_metric_name: false,
            window_error: None,
            #[cfg(test)]
            bulk_ingests: 0,
            batch: None,
            pending: PendingBatch::with_fields(input.fields.len()),
            bulk_scratch: BulkScratch::default(),
            raw_time_unit: RawTimeUnit::Millisecond,
            converted: (Vec::new(), Vec::new()),
            parameterized: false,
            point_parameters: None,
            #[cfg(test)]
            batch_calls: 0,
        })
    }

    /// Reads raw chunks whose timestamps are in `unit`.
    pub fn with_raw_time_unit(mut self, unit: RawTimeUnit) -> Self {
        self.raw_time_unit = unit;
        let finer = !unit.is_whole_millis();
        for field in &mut self.fields {
            field.windows = finer.then(Vec::new);
            field.histogram_windows = finer.then(Vec::new);
        }
        self
    }

    /// The evaluation grid the output is addressed on.
    pub fn grid(&self) -> &Arc<EvalGrid> {
        &self.grid
    }

    /// Chunks taken by the bulk path. Both paths produce the same output, so only this shows
    /// which one ran.
    #[cfg(test)]
    pub(crate) fn bulk_ingest_count(&self) -> usize {
        self.bulk_ingests
    }

    /// Batch kernel calls made so far; like [`Self::bulk_ingest_count`], output alone cannot
    /// show which dispatch ran.
    #[cfg(test)]
    pub(crate) fn batch_call_count(&self) -> usize {
        self.batch_calls
    }

    /// Sets the collector used for annotations produced by histogram range evaluation.
    pub fn set_annotations(&mut self, collector: Option<PromqlAnnotationCollector>) {
        self.annotations = collector;
    }

    /// Installs the parameter of each output grid point for a fold built by
    /// [`Self::try_new_parameterized`]; `values` is indexed like the grid, a `None` point folding
    /// with a NaN parameter as Prometheus reads a scalar that answers nothing.
    pub fn set_point_parameters(&mut self, values: Vec<Option<f64>>) -> Result<()> {
        if !self.parameterized {
            return Err(DataFusionError::Internal(
                "a fold that reads no per-point parameter was given one".to_string(),
            ));
        }
        let len = self.grid.spec().len;
        if len != values.len() as u64 {
            return Err(DataFusionError::Execution(format!(
                "the window parameter covers {} point(s) of a grid of {len}",
                values.len()
            )));
        }
        self.point_parameters = Some(values);
        Ok(())
    }

    /// Refuses a push into a fold whose per-point parameter is not installed yet: folding with no
    /// parameter would answer every point with a NaN.
    fn check_parameters(&self) -> Result<()> {
        if self.parameterized && self.point_parameters.is_none() {
            return Err(DataFusionError::Execution(
                "a fold that reads a parameter per point was pushed before one was installed"
                    .to_string(),
            ));
        }
        Ok(())
    }

    /// An estimate, by capacity, of the bytes this evaluator keeps between pushes: retained
    /// samples and histograms, the output row, the open series' identity, the pending batch and
    /// the bulk scratch. Excludes kernel scratch, the shared grid and the incoming chunk, which
    /// the caller charges for the duration of a push.
    pub(crate) fn retained_bytes(&self) -> usize {
        let fields: usize = self.fields.iter().map(FieldSamples::bytes).sum();
        let row = self.row.capacity() * std::mem::size_of::<Option<GridSample>>();
        fields
            + row
            + boxed_bytes(&self.row)
            + self.series.as_ref().map_or(0, SeriesState::identity_bytes)
            + self.pending.bytes()
            + self.bulk_scratch.bytes()
            + (self.converted.0.capacity() + self.converted.1.capacity())
                * std::mem::size_of::<i64>()
            + self.point_parameters.as_ref().map_or(0, |parameters| {
                parameters.capacity() * std::mem::size_of::<Option<f64>>()
            })
    }

    /// An upper bound of the rows the next push hands out, for input whose last sample is at
    /// `last_ts` (`None` when it holds none) and which closes its series when `last`.
    ///
    /// Points past the window of the latest sample are empty, and unless the series closes no
    /// point past the input time is decided. A replayed `@` result fills the whole grid at once.
    pub(crate) fn output_rows_bound(&self, last_ts: Option<i64>, last: bool) -> usize {
        let spec = self.grid.spec();
        let len = usize::try_from(spec.len).unwrap_or(usize::MAX);
        let state = self.series.as_ref();
        let Some(latest) = last_ts.or_else(|| state.and_then(|state| state.last_ts)) else {
            return 0;
        };
        // `latest` is on the input's own timeline; a time that does not convert fails the push.
        let Ok(latest) = self.raw_time_unit.window_ms(latest, 0) else {
            return len;
        };
        let cursor = state.map_or(0, |state| state.cursor);
        if !matches!(self.replay, Replay::PerPoint) {
            return if cursor == 0 { len } else { 0 };
        }
        // The grid points whose evaluation time is before `bound`.
        let (start, step) = (i128::from(spec.start_ms), i128::from(spec.step_ms));
        let points_before = |bound: i128| {
            let offset = bound - start;
            if offset <= 0 {
                return 0;
            }
            usize::try_from((offset + step - 1) / step).map_or(len, |points| points.min(len))
        };
        let shifted = i128::from(latest) + i128::from(self.window.offset_ms);
        let before = self
            .window
            .modifier
            .map_or(0, |modifier| i128::from(modifier.before_ms()));
        let mut end = points_before(shifted + i128::from(self.window.range_ms) + before);
        if !last && last_ts.is_some() {
            end = end.min(points_before(shifted + 1));
        }
        end.saturating_sub(cursor)
    }

    /// Whether this evaluator can answer with a native histogram.
    pub(crate) fn yields_histograms(&self) -> bool {
        self.function.is_some_and(RangeFunction::yields_histograms)
    }

    /// The heap bytes of the widest native histogram this evaluator retains, `None` when it
    /// retains none.
    pub(crate) fn widest_retained_histogram(&self) -> Option<usize> {
        self.fields
            .iter()
            .flat_map(|field| &field.histograms)
            .map(|(_, histogram)| histogram.heap_bytes())
            .max()
    }

    /// Schema of the evaluated series: the input fields on the evaluation grid.
    pub fn output_schema(&self) -> &Arc<SeriesSchema> {
        &self.output_schema
    }

    /// Consumes the next chunk of the current series, or starts a new series.
    ///
    /// Returns every position this chunk decided, in one chunk addressed absolutely on the
    /// evaluation grid; `None` when it decided no position holding a value. A decided position
    /// without a result is a row of no chunk, so the positions between two runs of one chunk hold
    /// no value and cost nothing. One push hands out at most one chunk.
    ///
    /// A series always closes exactly once: on the chunk holding its last rows, or on an empty
    /// chunk after it when nothing is left. The evaluator must not be reused after an error.
    pub fn push(&mut self, chunk: &RawSeriesChunk) -> Result<Option<EvaluatedChunk>> {
        if self.input_grid.is_some() {
            return Err(DataFusionError::Execution(
                "raw series chunk pushed to an evaluator of evaluated series".into(),
            ));
        }
        self.check_parameters()?;
        self.check_chunk(chunk)?;
        let ticks = chunk.time.as_buffer();
        let read_through = if self.raw_time_unit == RawTimeUnit::Millisecond {
            self.ingest(ticks, None, self.window.offset_ms, &chunk.fields, true)?;
            i128::from(ticks[ticks.len() - 1]) + i128::from(self.window.offset_ms)
        } else {
            let (mut payloads, mut windows) = std::mem::take(&mut self.converted);
            let ingested = self
                .raw_time_unit
                .convert(ticks, self.window.offset_ms, &mut payloads, &mut windows)
                .and_then(|()| {
                    let windows = (!self.raw_time_unit.is_whole_millis()).then_some(&windows[..]);
                    self.ingest(&payloads, windows, 0, &chunk.fields, true)?;
                    self.raw_time_unit
                        .floor_ms(ticks[ticks.len() - 1], self.window.offset_ms)
                });
            self.converted = (payloads, windows);
            i128::from(ingested?)
        };
        if !chunk.is_last {
            // Later chunks only hold samples after this one's last, but one in the same
            // millisecond shares its window time, so only the millisecond before it is settled.
            self.evaluate(Some(read_through))?;
            return self.emit();
        }
        self.close_series()
    }

    /// Evaluates one delivery of an evaluated series, such as the inner result of a subquery.
    /// Stale markers are kept as values, since the input is computed.
    ///
    /// A series may arrive in several deliveries; retained samples carry across them and only the
    /// `last` one closes it. An empty delivery is legal only when it is `last`.
    pub fn push_series(&mut self, series: &Series, last: bool) -> Result<Option<EvaluatedChunk>> {
        self.check_parameters()?;
        let time = &series.time;
        let Some(grid) = time.grid() else {
            return Err(DataFusionError::Execution(
                "evaluated range input must be a grid series".into(),
            ));
        };
        if self.input_grid != Some(grid.spec())
            || series.fields.len() != self.fields.len()
            || series.fields.iter().any(|field| field.len() != time.len())
        {
            return Err(DataFusionError::Execution(
                "evaluated series does not match the input schema".into(),
            ));
        }
        let timestamps = time.timestamps().map_err(external)?;
        let last_ts = timestamps.last().copied();
        if !last && last_ts.is_none() {
            return Err(DataFusionError::Execution(
                "evaluated range input holds no position before its last run".into(),
            ));
        }
        match &mut self.series {
            None => {
                self.output.begin_series();
                // The existing plan reads the marker off whatever series reaches the window, so
                // an evaluated series that kept it - a float derived from a delta histogram,
                // say - is summed too.
                let delta = self.delta_kernel.is_some() && is_delta_temporality(&series.metric);
                self.series = Some(SeriesState {
                    primary_key: None,
                    metric: series.metric.clone(),
                    last_ts,
                    cursor: 0,
                    closing: false,
                    emitted_end: 0,
                    delta,
                });
            }
            Some(state) => {
                if state.primary_key.is_some() {
                    return Err(DataFusionError::Execution(
                        "evaluated series pushed inside a raw series".into(),
                    ));
                }
                if state.closing {
                    return Err(DataFusionError::Execution(
                        "evaluated series pushed after it closed".into(),
                    ));
                }
                if state.metric != series.metric {
                    return Err(DataFusionError::Execution(
                        "evaluated series changed identity before its last run".into(),
                    ));
                }
                if let Some(last_ts) = last_ts {
                    if let Some(previous) = state.last_ts
                        && timestamps[0] <= previous
                    {
                        return Err(DataFusionError::Execution(format!(
                            "evaluated series runs are not increasing: {} after {previous}",
                            timestamps[0]
                        )));
                    }
                    state.last_ts = Some(last_ts);
                }
            }
        }
        if let Some(last_ts) = last_ts {
            self.ingest(
                &timestamps,
                None,
                self.window.offset_ms,
                &series.fields,
                false,
            )?;
            if last {
                return self.close_series();
            }
            // Later runs only hold samples after `last_ts`, so every point up to it is decided.
            self.evaluate(Some(
                i128::from(last_ts) + i128::from(self.window.offset_ms),
            ))?;
            return self.emit();
        }
        // An empty close still has to evaluate the windows over earlier deliveries' samples.
        debug_assert!(last, "an empty chunk that is not last is rejected above");
        self.close_series()
    }

    /// Evaluates the rest of the current series and hands out its closing chunk.
    fn close_series(&mut self) -> Result<Option<EvaluatedChunk>> {
        self.evaluate(None)?;
        self.series
            .as_mut()
            .expect("every path that closes a series started one")
            .closing = true;
        self.emit()
    }

    /// Hands out the rows buffered since the last hand-out as one chunk. When the series is
    /// closing, that chunk carries `is_last`, and is empty if no row is left.
    fn emit(&mut self) -> Result<Option<EvaluatedChunk>> {
        let Some(state) = self.series.as_ref() else {
            return Ok(None);
        };
        let closing = state.closing;
        let emitted_end = state.emitted_end;
        let mut metric = state.metric.clone();
        if self.drops_metric_name {
            metric.remove_all(&METADATA_LABELS);
        }
        let Some(series) = self.output.take_buffered(metric)? else {
            return if closing {
                self.empty_chunk(emitted_end)
            } else {
                Ok(None)
            };
        };
        let start = series
            .time
            .first_position()
            .expect("the builder addresses every row on the grid");
        let end = series.time.last_position().map_or(start, |last| last + 1);
        debug_assert!(start >= emitted_end, "a chunk never goes back");
        if closing {
            self.series = None;
            EvaluatedChunk::try_new(series, true).map(Some)
        } else {
            self.series
                .as_mut()
                .expect("checked at the entry of emit")
                .emitted_end = end;
            EvaluatedChunk::try_new(series, false).map(Some)
        }
    }

    /// A closing chunk without values, addressed after the last position handed out.
    fn empty_chunk(&mut self, at: usize) -> Result<Option<EvaluatedChunk>> {
        let state = self.series.as_ref().expect("checked by the caller");
        let mut metric = state.metric.clone();
        if self.drops_metric_name {
            metric.remove_all(&METADATA_LABELS);
        }
        let empty = Samples::from_float(Float64Array::from(Vec::<f64>::new()));
        let fields = SeriesFields::try_from_vec(vec![empty; self.output_schema.fields.len()])
            .map_err(external)?;
        let time = GridRange::try_new(self.grid.clone(), at, 0).map_err(external)?;
        let series = Series::try_new(&self.output_schema, metric, TimeAxis::Grid(time), fields)
            .map_err(external)?;
        self.series = None;
        EvaluatedChunk::try_new(series, true).map(Some)
    }

    /// Checks that the input did not end inside a series, with rows nobody took.
    pub fn finish(self) -> Result<()> {
        if self.series.is_some() {
            return Err(DataFusionError::Execution(
                "raw series input ended before the last chunk of a series".into(),
            ));
        }
        Ok(())
    }

    fn check_chunk(&mut self, chunk: &RawSeriesChunk) -> Result<()> {
        let primary_key = Some(&chunk.identity);
        let time = chunk.time.as_buffer();
        if time.is_empty()
            || chunk.fields.len() != self.fields.len()
            || chunk.fields.iter().any(|field| field.len() != time.len())
        {
            return Err(DataFusionError::Execution(format!(
                "raw series chunk with {} timestamps and {} fields does not match {} schema fields",
                time.len(),
                chunk.fields.len(),
                self.fields.len()
            )));
        }
        match &mut self.series {
            None => {
                let metric = chunk.metric.clone().ok_or_else(|| {
                    DataFusionError::Execution(
                        "range evaluation requires materialized series labels".into(),
                    )
                })?;
                self.output.begin_series();
                let delta = self.delta_kernel.is_some() && is_delta_temporality(&metric);
                self.series = Some(SeriesState {
                    primary_key: Some(chunk.identity.clone()),
                    metric,
                    last_ts: Some(time[time.len() - 1]),
                    cursor: 0,
                    closing: false,
                    emitted_end: 0,
                    delta,
                });
            }
            Some(state) => {
                if state.primary_key.as_ref() != primary_key
                    || chunk.metric.as_ref() != Some(&state.metric)
                {
                    return Err(DataFusionError::Execution(
                        "raw series identity changed before its last chunk".into(),
                    ));
                }
                if let Some(last_ts) = state.last_ts
                    && time[0] <= last_ts
                {
                    return Err(DataFusionError::Execution(format!(
                        "raw series timestamps are not increasing across chunks: {} after {last_ts}",
                        time[0]
                    )));
                }
                state.last_ts = Some(time[time.len() - 1]);
            }
        }
        Ok(())
    }

    /// Appends the chunk in bulk when every field is a float column without missing samples.
    /// Returns `false`, appending nothing, when the per-sample path has to run instead: a field
    /// holds histograms (including [`DenseSamplesRef::Mixed`]) or missing samples.
    fn ingest_in_bulk(
        &mut self,
        timestamps: &[i64],
        windows: Option<&[i64]>,
        offset_ms: i64,
        fields: &SeriesFields,
        drop_stale: bool,
    ) -> Result<bool> {
        let single;
        let mut multiple;
        let columns = if let [field] = fields.as_slice() {
            let Some(values) = present_float_values(field) else {
                return Ok(false);
            };
            single = [values];
            single.as_slice()
        } else {
            multiple = Vec::with_capacity(fields.len());
            for field in fields.iter() {
                let Some(values) = present_float_values(field) else {
                    return Ok(false);
                };
                multiple.push(values);
            }
            multiple.as_slice()
        };
        // A stale marker in any field drops its whole row.
        let stale_rows = if drop_stale
            && columns
                .iter()
                .any(|values| values.iter().any(|value| is_prometheus_stale_nan(*value)))
        {
            let mut stale = vec![false; timestamps.len()];
            for values in columns {
                for (row, dropped) in stale.iter_mut().enumerate() {
                    *dropped |= is_prometheus_stale_nan(values[row]);
                }
            }
            Some(stale)
        } else {
            None
        };
        self.append_float_chunk(
            timestamps,
            windows,
            offset_ms,
            columns,
            stale_rows.as_deref(),
        )?;
        #[cfg(test)]
        {
            self.bulk_ingests += 1;
        }
        Ok(true)
    }

    /// Retains one chunk of entirely present float columns, shifted by the selector offset and
    /// without the rows `stale` marks.
    fn append_float_chunk(
        &mut self,
        timestamps: &[i64],
        windows: Option<&[i64]>,
        offset_ms: i64,
        columns: &[&[f64]],
        stale: Option<&[bool]>,
    ) -> Result<()> {
        debug_assert!(
            windows.is_none() || offset_ms == 0,
            "window times are already shifted"
        );
        if offset_ms == 0 && stale.is_none() {
            for (field, values) in self.fields.iter_mut().zip(columns) {
                field.push_bulk(timestamps, windows, values);
            }
            return Ok(());
        }
        let BulkScratch {
            timestamps: mut shifted,
            windows: mut kept_windows,
            columns: mut compacted,
        } = std::mem::take(&mut self.bulk_scratch);
        shifted.clear();
        shifted.reserve(timestamps.len());
        kept_windows.clear();
        if let Some(windows) = windows {
            kept_windows.extend(
                windows
                    .iter()
                    .enumerate()
                    .filter(|(row, _)| !stale.is_some_and(|stale| stale[*row]))
                    .map(|(_, &window)| window),
            );
        }
        let kept = windows.map(|_| kept_windows.as_slice());
        for (row, &timestamp) in timestamps.iter().enumerate() {
            if stale.is_some_and(|stale| stale[row]) {
                continue;
            }
            // Like RangeManipulate, any kept sample whose shifted time leaves i64 fails the series.
            let Some(shifted_timestamp) = timestamp.checked_add(offset_ms) else {
                self.bulk_scratch = BulkScratch {
                    timestamps: shifted,
                    windows: kept_windows,
                    columns: compacted,
                };
                return Err(DataFusionError::Execution(format!(
                    "sample timestamp {timestamp} overflows with offset {offset_ms} ms"
                )));
            };
            shifted.push(shifted_timestamp);
        }
        match stale {
            None => {
                for (field, values) in self.fields.iter_mut().zip(columns) {
                    field.push_bulk(&shifted, kept, values);
                }
            }
            Some(stale) => {
                compacted.resize_with(columns.len(), Vec::new);
                for (retained, values) in compacted.iter_mut().zip(columns) {
                    retained.clear();
                    retained.extend(
                        values
                            .iter()
                            .enumerate()
                            .filter(|(row, _)| !stale[*row])
                            .map(|(_, &value)| value),
                    );
                }
                for (field, values) in self.fields.iter_mut().zip(&compacted) {
                    field.push_bulk(&shifted, kept, values);
                }
            }
        }
        self.bulk_scratch = BulkScratch {
            timestamps: shifted,
            windows: kept_windows,
            columns: compacted,
        };
        Ok(())
    }

    /// Retains the samples of `fields` at `timestamps` shifted by `offset_ms`. From `raw` input a
    /// row holding a stale marker in any field is dropped; evaluated input keeps it as a value.
    ///
    /// `windows` are the already shifted window times of raw input finer than a millisecond, whose
    /// `timestamps` are then already shifted payloads and `offset_ms` is zero.
    fn ingest(
        &mut self,
        timestamps: &[i64],
        windows: Option<&[i64]>,
        offset_ms: i64,
        fields: &SeriesFields,
        raw: bool,
    ) -> Result<()> {
        if self.ingest_in_bulk(timestamps, windows, offset_ms, fields, raw)? {
            return Ok(());
        }
        let mut samples: Vec<_> = fields.iter().map(|field| field.iter()).collect();
        let mut row = Vec::with_capacity(samples.len());
        for (index, &timestamp) in timestamps.iter().enumerate() {
            row.clear();
            let mut stale = false;
            for field in &mut samples {
                let sample = field.next().expect("field length checked by the caller");
                if matches!(sample, SampleRef::Histogram(_)) && self.function.is_none() {
                    return Err(DataFusionError::NotImplemented(
                        "range evaluation of histogram samples".into(),
                    ));
                }
                stale |= is_stale_sample(&sample);
                row.push(sample);
            }
            if stale && raw {
                continue;
            }
            // Like RangeManipulate, any kept sample whose shifted time leaves i64 fails the series.
            let shifted = timestamp.checked_add(offset_ms).ok_or_else(|| {
                DataFusionError::Execution(format!(
                    "sample timestamp {timestamp} overflows with offset {offset_ms} ms"
                ))
            })?;
            let window = windows.map(|windows| windows[index]);
            // Refused here rather than when a point is evaluated: a smoothed point can be decided
            // before the rest of its window arrives, so whether a later histogram is seen would
            // depend on how the input is chunked.
            if let Some(modifier) = self.window.modifier
                && row
                    .iter()
                    .any(|sample| matches!(sample, SampleRef::Histogram(_)))
                && self.decided_window_reads(window.unwrap_or(shifted))
            {
                return Err(DataFusionError::NotImplemented(format!(
                    "the {} range modifier over native histogram samples",
                    modifier.name()
                )));
            }
            for (field, sample) in self.fields.iter_mut().zip(&row) {
                match sample {
                    SampleRef::Missing => {}
                    SampleRef::Float(value) => {
                        field.push(shifted, window, *value);
                    }
                    SampleRef::Histogram(view) => {
                        let mut h = FloatHistogram::try_from_view(view)?;
                        // Like Prometheus' `evalSubquery`: an explicit counter reset hint
                        // describes the sample's raw neighbours, not its evaluated ones.
                        if !raw && h.reset_hint != CounterResetHint::Gauge {
                            h.reset_hint = CounterResetHint::Unknown;
                        }
                        field.push_histogram(shifted, window, h);
                    }
                }
            }
        }
        Ok(())
    }

    /// Whether a sample at `timestamp` on the evaluation timeline lies in the window of a grid
    /// point this evaluator reads: a window ending at `E` reads `(E - range - before, E + after]`.
    fn decided_window_reads(&self, timestamp: i64) -> bool {
        let (before, after) = self.window.modifier.map_or((0, 0), |modifier| {
            (
                i128::from(modifier.before_ms()),
                i128::from(modifier.after_ms()),
            )
        });
        let spec = self.grid.spec();
        let ends = match self.replay {
            Replay::PerPoint => i128::from(spec.len),
            Replay::Once | Replay::EveryPoint => 1,
        };
        let (start, step) = (i128::from(spec.start_ms), i128::from(spec.step_ms));
        let lowest = i128::from(timestamp) - after;
        let highest = i128::from(timestamp) + i128::from(self.window.range_ms) + before;
        let first = if lowest <= start {
            0
        } else {
            (lowest - start + step - 1) / step
        };
        first < ends && start + first * step < highest
    }

    /// Evaluates grid points up to `ready` on the evaluation timeline, or all remaining points
    /// when `ready` is `None`.
    fn evaluate(&mut self, ready: Option<i128>) -> Result<()> {
        let points_read = self.points_read();
        let state = self.series.as_mut().expect("checked by check_chunk");
        let spec = self.grid.spec();
        let grid = self.grid.timestamps().map_err(external)?;
        let before = self
            .window
            .modifier
            .map_or(0, |modifier| i128::from(modifier.before_ms()));
        // `smoothed` interpolates the window end with the first sample at or after it, so a point
        // is ready once every field holds such a sample or the input is a lookback past it. The
        // input's last row alone does not tell: a stale row is dropped and a field may be missing.
        let ready = match (ready, self.window.modifier) {
            (Some(ready), Some(RangeModifier::Smoothed { lookback_ms })) => {
                let held = self
                    .fields
                    .iter()
                    .map(|field| {
                        field
                            .window_times()
                            .last()
                            .map_or(i128::MIN, |&t| i128::from(t))
                    })
                    .min()
                    .unwrap_or(i128::MIN);
                Some(held.max(ready - i128::from(lookback_ms)))
            }
            (ready, _) => ready,
        };
        let range = i128::from(self.window.range_ms) + before;
        if !state.delta
            && self.window_error.is_none()
            && let Some(kernel) = self.batch.as_mut()
            && let [field] = self.fields.as_mut_slice()
            && field.histograms.is_empty()
        {
            let ready_grid = &grid[..ready.map_or(points_read, |ready| {
                grid[..points_read].partition_point(|&timestamp| i128::from(timestamp) <= ready)
            })];
            while state.cursor < ready_grid.len() {
                let positions = accumulate_float_points(
                    &mut self.pending,
                    &mut state.cursor,
                    field,
                    ready_grid,
                    spec,
                    range,
                );
                if !positions.is_empty() {
                    #[cfg(test)]
                    {
                        self.batch_calls += 1;
                    }
                    let batch = FloatWindows {
                        timestamps: &field.timestamps,
                        values: &field.values,
                        resets: &field.resets,
                        base: field.base,
                        windows: &self.pending.spans[0],
                        eval_ts: &ready_grid[positions.clone()],
                        range_ms: self.window.range_ms,
                    };
                    let column = &mut self.pending.columns[0];
                    kernel(&batch, column);
                    self.output.push_float_span(positions, column)?;
                    self.pending.spans[0].clear();
                }
            }
        }
        let mut empty_tail = false;
        while state.cursor < points_read {
            let eval_ts = grid[state.cursor];
            let lower = i128::from(eval_ts) - range;
            let mut earliest = None;
            // Later windows start no earlier, so samples behind this one go even when the point
            // itself is not ready yet.
            for field in &mut self.fields {
                field.head += field.window_times()[field.head..]
                    .partition_point(|&timestamp| i128::from(timestamp) <= lower);
                let expired = field.histogram_prefix(lower);
                field.histogram_head += expired;
                let first_histogram = field.first_histogram_window_time();
                for timestamp in field
                    .window_times()
                    .get(field.head)
                    .copied()
                    .into_iter()
                    .chain(first_histogram)
                {
                    earliest = Some(earliest.map_or(timestamp, |min: i64| min.min(timestamp)));
                }
            }
            if ready.is_some_and(|ready| i128::from(eval_ts) > ready) {
                break;
            }
            // No retained sample: no later point can gain a value either.
            let Some(earliest) = earliest else {
                empty_tail = true;
                break;
            };
            if earliest > eval_ts {
                // Skip the points whose windows end before the earliest sample. A smoothed window
                // has no result then either: Prometheus needs a sample at or before its end.
                let step = i128::from(spec.step_ms);
                let steps = (i128::from(earliest) - i128::from(spec.start_ms) + step - 1) / step;
                state.cursor = usize::try_from(steps).map_or(grid.len(), |i| i.min(grid.len()));
                continue;
            }
            if let Some(error) = &self.window_error {
                return Err(DataFusionError::Execution(error.clone()));
            }

            let delta = state.delta;
            let mut evaluator = RowEvaluator {
                fields: &self.fields,
                kernel: match self.delta_kernel.as_mut() {
                    Some(kernel) if delta => kernel,
                    _ => &mut self.kernel,
                },
                function: self.function,
                annotations: self.annotations.as_ref(),
                range_ms: self.window.range_ms,
                offset_ms: self.window.offset_ms,
                modifier: self.window.modifier,
                parameters: self.point_parameters.as_deref(),
            };
            match self.replay {
                Replay::PerPoint => {
                    // A delta series reads `delta_kernel` and the batch kernel reads floats only,
                    // so a delta series and a window holding a native histogram both flush the
                    // batch and go through the per-window path. Histograms are in time order, so
                    // checking the first one past the head is enough.
                    let batched = !delta
                        && self.batch.is_some()
                        && !self.fields.iter().any(|field| {
                            field
                                .first_histogram_window_time()
                                .is_some_and(|timestamp| timestamp <= eval_ts)
                        });
                    if batched && let Some(kernel) = self.batch.as_mut() {
                        accumulate(&mut self.pending, state.cursor, eval_ts, &self.fields);
                        if self.pending.len() >= EVALUATION_BATCH {
                            flush_batch(
                                kernel,
                                &mut self.pending,
                                &self.fields,
                                self.window.range_ms,
                                &mut self.row,
                                &mut self.output,
                                #[cfg(test)]
                                &mut self.batch_calls,
                            )?;
                        }
                        state.cursor += 1;
                        continue;
                    }
                    if let Some(kernel) = self.batch.as_mut() {
                        flush_batch(
                            kernel,
                            &mut self.pending,
                            &self.fields,
                            self.window.range_ms,
                            &mut self.row,
                            &mut self.output,
                            #[cfg(test)]
                            &mut self.batch_calls,
                        )?;
                    }
                    evaluator.evaluate(eval_ts, eval_ts, state.cursor, &mut self.row)?;
                    self.output.push_samples(state.cursor, &self.row)?;
                }
                Replay::Once => {
                    evaluator.evaluate(eval_ts, eval_ts, state.cursor, &mut self.row)?;
                    for index in 0..grid.len() {
                        self.output.push_samples(index, &self.row)?;
                    }
                }
                Replay::EveryPoint => {
                    for (index, &point) in grid.iter().enumerate() {
                        evaluator.evaluate(eval_ts, point, index, &mut self.row)?;
                        self.output.push_samples(index, &self.row)?;
                    }
                }
            }
            state.cursor += 1;
        }
        if let Some(kernel) = self.batch.as_mut() {
            flush_batch(
                kernel,
                &mut self.pending,
                &self.fields,
                self.window.range_ms,
                &mut self.row,
                &mut self.output,
                #[cfg(test)]
                &mut self.batch_calls,
            )?;
        }
        // With nothing retained, the ready points after the cursor are all empty; skip them
        // instead of walking the grid.
        if empty_tail && matches!(self.replay, Replay::PerPoint) {
            let mut decided = state.cursor;
            if let Some(ready) = ready {
                while decided < points_read && i128::from(grid[decided]) <= ready {
                    decided += 1;
                }
            } else {
                decided = points_read;
            }
            state.cursor = decided;
        }
        debug_assert!(
            self.pending.is_empty(),
            "`evaluate` flushes the batch before `advance` rewrites the retained arrays a \
             pending span indexes"
        );
        let mut drains_samples = false;
        for field in &mut self.fields {
            // Past the last window read, samples are still ingested so the overflow and
            // histogram checks do not depend on chunking, but none are kept.
            if state.cursor >= points_read {
                field.head = field.timestamps.len();
                field.histogram_head = field.histograms.len();
            }
            drains_samples |= field.head > 0;
            field.advance();
            field.advance_histograms();
        }
        // A drain shifts retained-array indices. Batch flushes do not, so they leave cursors valid.
        if drains_samples {
            self.pending.reset_cursors();
        }
        Ok(())
    }

    /// The number of leading grid points whose windows are read; an anchored selector reads
    /// only the first.
    fn points_read(&self) -> usize {
        match self.replay {
            Replay::PerPoint => self.grid.spec().len as usize,
            Replay::Once | Replay::EveryPoint => 1,
        }
    }
}

/// Borrows the values of one dense float field with no missing samples.
fn present_float_values(field: &Samples) -> Option<&[f64]> {
    let DenseSamplesRef::Float(values) = field.dense()? else {
        return None;
    };
    (values.null_count() == 0).then_some(values.values().as_ref())
}

/// Computes the result of every field's window at one grid point.
struct RowEvaluator<'a> {
    fields: &'a [FieldSamples],
    kernel: &'a mut WindowKernel,
    function: Option<RangeFunction>,
    annotations: Option<&'a PromqlAnnotationCollector>,
    range_ms: i64,
    offset_ms: i64,
    modifier: Option<RangeModifier>,
    /// The fold's parameter at each output grid point; `None` when the fold binds a constant.
    parameters: Option<&'a [Option<f64>]>,
}

impl RowEvaluator<'_> {
    /// Fills `row` with the result over each field's window ending at `window_end`, evaluated
    /// at `eval_ts`, the grid point `point` addressing the fold's per-point parameter.
    fn evaluate(
        &mut self,
        window_end: i64,
        eval_ts: i64,
        point: usize,
        row: &mut Vec<Option<GridSample>>,
    ) -> Result<()> {
        row.clear();
        // A smoothed window also reads the samples after its end.
        let window_end = window_end + self.modifier.map_or(0, RangeModifier::after_ms);
        // A fold that reads a parameter per point folds with that point's φ; a point whose value is
        // missing folds with NaN, as Prometheus reads a scalar that answers nothing.
        let parameter = self
            .parameters
            .map(|parameters| parameters.get(point).copied().flatten().unwrap_or(f64::NAN));
        for field in self.fields {
            let len = field.window_times()[field.head..]
                .partition_point(|&timestamp| timestamp <= window_end);
            let floats = (len > 0).then(|| FloatWindow {
                timestamps: &field.timestamps[field.head..field.head + len],
                values: &field.values[field.head..field.head + len],
                counter_resets: field.resets_in(len),
                eval_ts,
                range_ms: self.range_ms,
                parameter,
            });
            let histograms = &field.histograms[field.histogram_head..];
            let histograms = &histograms[..field.histogram_prefix(i128::from(window_end))];
            let order = field.histogram_windows.as_ref().map(|windows| {
                (
                    field.base + field.head as u64,
                    &windows[field.histogram_head..field.histogram_head + histograms.len()],
                )
            });
            row.push(match self.function {
                Some(function) if !histograms.is_empty() => histogram::evaluate(
                    function,
                    floats,
                    histograms,
                    eval_ts,
                    self.range_ms,
                    self.offset_ms,
                    &mut *self.kernel,
                    self.annotations,
                    order,
                )?,
                _ => floats.and_then(|window| (self.kernel)(window).map(GridSample::Float)),
            });
        }
        Ok(())
    }
}

/// Whether `metric` is marked as OTLP delta temporality.
pub(crate) fn is_delta_temporality(metric: &SeriesLabels) -> bool {
    metric.tags().iter().any(|label| {
        &*label.name == OTLP_AGGREGATION_TEMPORALITY_LABEL
            && &*label.value == GREPTIME_TEMPORALITY_DELTA
    })
}

/// Rejects a modifier on a function Prometheus does not allow it with
/// (`AnchoredSafeFunctions`, `SmoothedSafeFunctions`), and on evaluated input. Shared with the
/// native admission predicate.
pub(crate) fn check_modifier(
    input: &SeriesSchema,
    modifier: RangeModifier,
    function: RangeFunction,
) -> Result<()> {
    if input.eval_grid.is_some() {
        return Err(DataFusionError::NotImplemented(format!(
            "the {} range modifier over evaluated series",
            modifier.name()
        )));
    }
    let allowed = match modifier {
        RangeModifier::Anchored { .. } => matches!(
            function,
            RangeFunction::Rate
                | RangeFunction::Increase
                | RangeFunction::Delta
                | RangeFunction::Resets
                | RangeFunction::Changes
        ),
        RangeModifier::Smoothed { .. } => matches!(
            function,
            RangeFunction::Rate | RangeFunction::Increase | RangeFunction::Delta
        ),
    };
    if !allowed {
        let list = match modifier {
            RangeModifier::Anchored { .. } => "changes, delta, increase, rate, resets",
            RangeModifier::Smoothed { .. } => "delta, increase, rate",
        };
        return Err(DataFusionError::Plan(format!(
            "{} modifier can only be used with: {list} - not with {function:?}",
            modifier.name()
        )));
    }
    if modifier.before_ms() < 0 {
        return Err(DataFusionError::Plan(format!(
            "lookback must not be negative, got {} ms",
            modifier.before_ms()
        )));
    }
    Ok(())
}

/// The offset samples are shifted by: the selector offset, or for `@` the offset that places
/// the anchored window at the first grid point. Shared with the native admission predicate.
pub(crate) fn fold_offset(grid: GridSpec, window: RangeWindow) -> Result<i64> {
    let Some(anchor) = window.anchor_ms else {
        return Ok(window.offset_ms);
    };
    anchor
        .checked_sub(window.offset_ms)
        .and_then(|end| grid.start_ms.checked_sub(end))
        .ok_or_else(|| {
            DataFusionError::Plan(format!(
                "@ {anchor} ms with offset {} ms is out of range",
                window.offset_ms
            ))
        })
}

/// The inner grid of a subquery read by `window` from the outer grid `outer`: the multiples of
/// `step_ms` after `start - F - range` up to the last window end, where `F` is the fold offset
/// of `window`; with `@`, the only window end is `start - F`.
///
/// The grid names no point -- [`GridSpec::len`] is zero -- when no multiple falls in the windows,
/// or when `outer` itself names no point. A boundary past `i64` is not an error then:
/// the empty grid's [`GridSpec::start_ms`] is only a placeholder.
pub fn subquery_grid(outer: GridSpec, window: RangeWindow, step_ms: i64) -> Result<GridSpec> {
    if step_ms <= 0 {
        return Err(DataFusionError::Plan(format!(
            "subquery step must be positive, got {step_ms} ms"
        )));
    }
    if outer.len == 0 {
        return GridSpec::try_new(outer.start_ms, step_ms, 0)
            .map_err(|error| DataFusionError::External(Box::new(error)));
    }
    let fold_offset = i128::from(fold_offset(outer, window)?);
    let step = i128::from(step_ms);
    let start = i128::from(outer.start_ms);
    let last_eval = match window.anchor_ms {
        Some(_) => start,
        None => start + i128::from(outer.step_ms) * (i128::from(outer.len) - 1),
    };
    let first = ((start - fold_offset - i128::from(window.range_ms)).div_euclid(step) + 1) * step;
    let last = last_eval - fold_offset;
    let (start_ms, len) = if first > last {
        (i64::try_from(first).unwrap_or(outer.start_ms), 0)
    } else {
        let len = u64::try_from((last - first) / step + 1)
            .map_err(|_| DataFusionError::Plan("subquery grid has too many points".into()))?;
        let start_ms = i64::try_from(first).map_err(|_| {
            DataFusionError::Plan(format!("subquery grid start {first} ms is out of range"))
        })?;
        (start_ms, len)
    };
    GridSpec::try_new(start_ms, step_ms, len)
        .map_err(|error| DataFusionError::External(Box::new(error)))
}
