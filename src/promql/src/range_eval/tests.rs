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

use std::collections::{BTreeMap, BTreeSet};
use std::ops::Range;
use std::sync::{Arc, Mutex};

use common_memory_manager::{MemoryAccount, TrackVec};
use common_query::prometheus::PROMETHEUS_STALE_NAN_BITS;
use datafusion::arrow::array::builder::NullBufferBuilder;
use datafusion::arrow::array::{ArrayRef, Float64Array, TimestampMillisecondArray, UInt32Array};
use datafusion::arrow::buffer::{Buffer, ScalarBuffer};
use datafusion::arrow::datatypes::{DataType, Field};
use datafusion::error::DataFusionError;
use datafusion::physical_plan::ColumnarValue;
use datafusion_common::config::ConfigOptions;
use datafusion_expr::ScalarFunctionArgs;
use datatypes::series::histogram::{
    BucketSideView, CounterResetHint, HistogramBatchBuilder, HistogramView,
};
use datatypes::series::raw::{RawSeriesChunk, RawTimestamps};
use datatypes::series::samples::{
    FieldSpec, HistogramSamples, SampleRef, Samples, Series, SeriesFields, SeriesSchema,
};
use datatypes::series::time::{EvalGrid, GridRange, GridSpec, TimeAxis};
use datatypes::series::{Label, SeriesLabels};
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};

use super::{
    CounterReset, FieldSamples, FloatWindow, POSITION_COMPARISONS, PendingBatch, RangeEvaluator,
    RangeFunction, RangeModifier, RangeWindow, WindowKernel, accumulate, expired_float_samples,
    subquery_grid,
};
use crate::evaluated::EvaluatedChunk;
use crate::functions::{
    Changes, CountOverTime, IDelta, LastOverTime, MaxOverTime, MinOverTime, PresentOverTime, Resets,
};
use crate::golden::blocks;
use crate::grid_series::reference::{
    Dense, GoldenCase, Labels, OwnedHistogram, Points, assert_histogram_close, assert_pieces_eq,
    assert_series_eq, assert_series_eq_any_nan, close, expand, golden_cases, labels_of, metric_of,
    mixed_series, random_dense, series_of, sparse_series, special_value,
};
use crate::grid_series::{GridSample, GridSeriesBuilder};
use crate::histogram_eval::float_histogram::FloatHistogram;
use crate::range_array::RangeArray;
use crate::raw_time::RawTimeUnit;
use crate::select::{LabelMatcher, MatchOp, absent, absent_labels};

/// One raw row: source timestamp and a value per field, `None` when missing.
type Row = (i64, Vec<Option<f64>>);

#[test]
fn expiration_probe_matches_full_search() {
    let mut timestamps = vec![i64::MIN];
    timestamps.extend((-128..=128).map(|i| i / 2 * 3));
    timestamps.push(i64::MAX);
    let limits = [i128::from(i64::MIN) - 1, i128::from(i64::MIN)]
        .into_iter()
        .chain(-193..=193)
        .chain([i128::from(i64::MAX), i128::from(i64::MAX) + 1]);
    for lower in limits {
        for count in 0..=timestamps.len() {
            let times = &timestamps[..count];
            assert_eq!(
                expired_float_samples(times, lower),
                times.partition_point(|&timestamp| i128::from(timestamp) <= lower),
            );
        }
    }
}

#[test]
fn accumulate_positioning_comparison_counts() {
    fn count(samples: usize, points: usize, window_samples: usize, cadence: i64) -> u64 {
        let account = MemoryAccount::default();
        let allocator = account.allocator();
        let mut field = FieldSamples::new(false, allocator);
        field
            .timestamps
            .extend((0..samples as i64).map(|sample| sample * cadence));
        let mut pending = PendingBatch::with_fields(1, allocator);
        POSITION_COMPARISONS.with(|count| count.set(0));
        for point in 0..points {
            let eval_ts = point as i64 + window_samples as i64 - 1;
            accumulate(&mut pending, point, eval_ts, std::slice::from_ref(&field));
            if pending.len() == super::EVALUATION_BATCH {
                pending.clear_points();
            }
        }
        POSITION_COMPARISONS.with(std::cell::Cell::get)
    }

    assert_eq!(count(100_000, 100_000, 6, 1), 200_005);
    assert_eq!(count(100_000, 1, 100_000, 1), 18);
    assert_eq!(count(100_000, 600, 6, 1), 1_216);
}

fn stale() -> f64 {
    f64::from_bits(PROMETHEUS_STALE_NAN_BITS)
}

/// Encodes the exact window membership, so any boundary or alignment error changes the value.
fn probe(window: FloatWindow<'_>) -> Option<f64> {
    let mut hash = 0xcbf2_9ce4_8422_2325_u64;
    let mut mix = |value: u64| hash = (hash ^ value).wrapping_mul(0x0100_0000_01b3);
    mix(window.eval_ts as u64);
    mix(window.range_ms as u64);
    for (timestamp, value) in window.timestamps.iter().zip(window.values) {
        mix(*timestamp as u64);
        mix(value.to_bits());
    }
    // The reference builds these by scanning the window, so hashing them turns every random
    // differential test into a check of the evaluator's reset index as well.
    for reset in window.counter_resets {
        mix(reset.previous_value.to_bits());
    }
    Some((hash >> 11) as f64)
}

/// The resets of a window by scanning it, independent of the evaluator's reset index.
fn scanned_resets(values: &[f64]) -> Vec<CounterReset> {
    (1..values.len())
        .filter(|&index| values[index] < values[index - 1])
        .map(|index| CounterReset {
            position: index as u64,
            previous_value: values[index - 1],
        })
        .collect()
}

fn raw_schema(fields: usize) -> SeriesSchema {
    SeriesSchema {
        fields: (0..fields)
            .map(|index| FieldSpec {
                name: Arc::from(format!("f{index}")),
            })
            .collect::<Vec<_>>()
            .into(),
        eval_grid: None,
    }
}

fn grid(start_ms: i64, step_ms: i64, len: u64) -> Arc<EvalGrid> {
    Arc::new(EvalGrid::try_new(GridSpec::try_new(start_ms, step_ms, len).unwrap()).unwrap())
}

fn metric(host: u64) -> SeriesLabels {
    SeriesLabels::try_new(
        Some(Arc::from("http_requests")),
        vec![Label {
            name: Arc::from("host"),
            value: Arc::from(format!("h{host}")),
        }],
    )
    .unwrap()
}

fn probe_evaluator(fields: usize, grid: Arc<EvalGrid>, window: RangeWindow) -> RangeEvaluator {
    let kernel: WindowKernel = Box::new(probe);
    RangeEvaluator::with_kernel(&raw_schema(fields), grid, window, kernel, true, true).unwrap()
}

/// A probe evaluator whose anchored result is evaluated at every point, like `predict_linear`.
fn per_point_probe_evaluator(
    fields: usize,
    grid: Arc<EvalGrid>,
    window: RangeWindow,
) -> RangeEvaluator {
    let kernel: WindowKernel = Box::new(probe);
    RangeEvaluator::with_kernel(&raw_schema(fields), grid, window, kernel, false, true).unwrap()
}

/// The metric of a result of `function` over the series of `metric(host)`.
fn output_metric(function: RangeFunction, host: u64) -> SeriesLabels {
    let mut metric = metric(host);
    if function.drops_metric_name() {
        metric.remove("__name__");
    }
    metric
}

/// Builds a chunk whose timestamp and value arrays are slices at a nonzero offset.
fn chunk(rows: &[Row], fields: usize, host: u64, is_last: bool) -> RawSeriesChunk {
    let padding = 3;
    let timestamps: Vec<_> = (0..padding)
        .map(|i| i64::MIN + i)
        .chain(rows.iter().map(|(timestamp, _)| *timestamp))
        .collect();
    let time =
        RawTimestamps::try_new(ScalarBuffer::from(timestamps).slice(padding as usize, rows.len()))
            .unwrap();
    let samples = (0..fields)
        .map(|field| {
            let values: Vec<_> = std::iter::repeat_n(Some(-1.0), padding as usize)
                .chain(rows.iter().map(|(_, values)| values[field]))
                .collect();
            Samples::from_float(Float64Array::from(values).slice(padding as usize, rows.len()))
        })
        .collect();
    RawSeriesChunk::try_new(
        &raw_schema(fields),
        Buffer::from(host.to_le_bytes().to_vec()),
        Some(metric(host)),
        time,
        SeriesFields::try_from_vec(samples).unwrap(),
        is_last,
    )
    .unwrap()
}

/// Splits `rows` into chunks at random points; some fields are stored as chunked samples.
fn random_chunks(rng: &mut StdRng, rows: &[Row], fields: usize, host: u64) -> Vec<RawSeriesChunk> {
    let mut chunks = Vec::new();
    let mut start = 0;
    while start < rows.len() {
        let end = rng.random_range(start + 1..=rows.len());
        let mut piece = chunk(&rows[start..end], fields, host, end == rows.len());
        if end - start > 1 && rng.random_bool(0.3) {
            let split = rng.random_range(1..end - start);
            let samples = piece
                .fields
                .iter()
                .map(|field| {
                    Samples::try_from_chunks(vec![
                        field.slice(0, split).unwrap(),
                        field.slice(split, end - start - split).unwrap(),
                    ])
                    .unwrap()
                })
                .collect();
            piece.fields = SeriesFields::try_from_vec(samples).unwrap();
        }
        chunks.push(piece);
        start = end;
    }
    chunks
}

/// How many rows of `series` hold a value in any field.
fn rows_with_a_value(series: &Series) -> usize {
    if series.time.grid().is_none() {
        panic!("expected a grid series, got {:?}", series.time);
    }
    // The axis names the rows; a value is counted where a field holds one at that row.
    let mut cursors: Vec<_> = series.fields.iter().map(|field| field.cursor()).collect();
    series
        .time
        .positions()
        .filter(|&(_, row)| {
            cursors
                .iter_mut()
                .any(|field| !matches!(field.at(row), SampleRef::Missing))
        })
        .count()
}

/// Whether every sample of every field is missing.
fn all_missing(series: &Series) -> bool {
    series.fields.iter().all(|field| {
        (0..field.len()).all(|index| matches!(field.sample(index), SampleRef::Missing))
    })
}

/// Pushes every chunk of one series, keeping what the evaluator hands out on the way.
///
/// A push hands out at most one chunk, which carries every run of positions it decided.
fn collect_chunks(
    evaluator: &mut RangeEvaluator,
    pieces: &[RawSeriesChunk],
) -> Vec<EvaluatedChunk> {
    let mut chunks = Vec::new();
    for piece in pieces {
        chunks.extend(evaluator.push(piece).unwrap());
    }
    chunks
}

/// Ingests one complete evaluated series and returns every chunk it produced.
fn evaluate_series(evaluator: &mut RangeEvaluator, series: &Series) -> Vec<EvaluatedChunk> {
    let chunks: Vec<_> = evaluator
        .push_series(series, true)
        .unwrap()
        .into_iter()
        .collect();
    chunks
}

/// Folds the chunks of one series into one dense series and checks the chunk protocol: positions
/// never go back, every chunk has the same metric, and exactly one closing chunk comes last.
///
/// The result is dense (gaps become null rows), so row counts must not be read off it.
fn fold_chunks(chunks: &[EvaluatedChunk], schema: &Arc<SeriesSchema>) -> Option<Series> {
    let metric = chunks
        .first()
        .expect("a series always hands out its closing chunk")
        .series
        .metric
        .clone();
    let width = chunks[0].series.fields.len();
    let grid_len = schema.eval_grid.as_ref().unwrap().spec().len as usize;
    let mut rows: Vec<Option<Vec<Option<GridSample>>>> = (0..grid_len).map(|_| None).collect();
    let mut closing = false;
    let mut previous_end = 0;
    for chunk in chunks {
        assert!(!closing, "a chunk follows the closing chunk");
        closing = chunk.is_last;
        assert_eq!(chunk.series.metric, metric, "a chunk changed the series");
        let mut first = None;
        let mut rows_run: Vec<(usize, usize)> = Vec::new();
        for (position, row) in chunk.series.time.positions() {
            first.get_or_insert(position);
            rows_run.push((position, row));
        }
        if let Some(first) = first {
            assert!(
                first >= previous_end,
                "chunk range {first} goes back before the previous end {previous_end}"
            );
            let last = rows_run
                .last()
                .map(|(position, _)| *position)
                .unwrap_or(first);
            previous_end = last + 1;
        }
        let mut fields: Vec<_> = chunk
            .series
            .fields
            .iter()
            .map(|field| field.cursor())
            .collect();
        for (position, row) in rows_run {
            let values: Vec<Option<GridSample>> = fields
                .iter_mut()
                .map(|field| match field.at(row) {
                    SampleRef::Missing => None,
                    SampleRef::Float(value) => Some(GridSample::Float(value)),
                    SampleRef::Histogram(view) => Some(GridSample::Histogram(Box::new(
                        FloatHistogram::try_from_view(&view).unwrap(),
                    ))),
                })
                .collect();
            if values.iter().any(|value| value.is_some()) {
                assert!(
                    rows[position].is_none(),
                    "two chunks hold a value at position {position}"
                );
                rows[position] = Some(values);
            }
        }
    }
    assert!(closing, "the series never closed");
    assert_eq!(
        width,
        schema.fields.len(),
        "the fold changed the field count"
    );
    dense_series(&rows, schema.clone(), metric)
}

/// Builds one dense series over `rows`, with a null where no chunk held a value. Unlike the
/// builder, it does not skip empty rows.
fn dense_series(
    rows: &[Option<Vec<Option<GridSample>>>],
    schema: Arc<SeriesSchema>,
    metric: SeriesLabels,
) -> Option<Series> {
    let start = rows.iter().position(Option::is_some)?;
    let end = rows.iter().rposition(Option::is_some)? + 1;
    let rows = &rows[start..end];
    let fields = (0..schema.fields.len())
        .map(|field| {
            let mut values = Vec::with_capacity(rows.len());
            let mut nulls = NullBufferBuilder::new(rows.len());
            let mut histograms: Option<(HistogramBatchBuilder, Vec<Option<u32>>)> = None;
            for row in rows {
                match row.as_ref().and_then(|row| row[field].as_ref()) {
                    Some(GridSample::Float(value)) => {
                        values.push(*value);
                        nulls.append(true);
                        if let Some((_, indices)) = &mut histograms {
                            indices.push(None);
                        }
                    }
                    Some(GridSample::Histogram(h)) => {
                        values.push(0.0);
                        nulls.append(false);
                        let (batch, indices) = histograms
                            .get_or_insert_with(|| (HistogramBatchBuilder::new(), Vec::new()));
                        while indices.len() < values.len() - 1 {
                            indices.push(None);
                        }
                        indices.push(Some(h.push_to(batch).unwrap()));
                    }
                    None => {
                        values.push(0.0);
                        nulls.append(false);
                        if let Some((_, indices)) = &mut histograms {
                            indices.push(None);
                        }
                    }
                }
            }
            let floats = Float64Array::new(values.into(), nulls.finish());
            match histograms {
                None => Samples::from_float(floats),
                Some((batch, indices)) => {
                    let histograms = HistogramSamples::try_new(
                        UInt32Array::from(indices),
                        batch.finish().unwrap(),
                    )
                    .unwrap();
                    Samples::try_from_mixed(floats, histograms).unwrap()
                }
            }
        })
        .collect::<Vec<_>>();
    let grid = schema.eval_grid.clone().expect("the fold is on a grid");
    let time = GridRange::try_new(grid, start, rows.len()).unwrap();
    let fields = SeriesFields::try_from_vec(fields).unwrap();
    Some(Series::try_new(&schema, metric, TimeAxis::Grid(time), fields).unwrap())
}

fn random_rows(rng: &mut StdRng, fields: usize) -> Vec<Row> {
    let missing = if rng.random_bool(0.3) { 0.0 } else { 0.15 };
    let counter = rng.random_bool(0.5);
    let mut timestamp = rng.random_range(-40_000..20_000);
    let mut totals = vec![rng.random_range(0.0..100.0); fields];
    (0..rng.random_range(1..60))
        .map(|_| {
            timestamp += if rng.random_bool(0.1) {
                rng.random_range(5_000..40_000)
            } else {
                rng.random_range(1..3_000)
            };
            let values = totals
                .iter_mut()
                .map(|total| {
                    if rng.random_bool(missing) {
                        None
                    } else if rng.random_bool(0.05) {
                        Some(stale())
                    } else if counter {
                        // A counter that occasionally resets.
                        *total = if rng.random_bool(0.05) {
                            rng.random_range(0.0..10.0)
                        } else {
                            *total + rng.random_range(0.0..50.0)
                        };
                        Some(*total)
                    } else {
                        Some(special_value(rng))
                    }
                })
                .collect();
            (timestamp, values)
        })
        .collect()
}

/// Rows on the evaluation timeline, without stale rows when `drop_stale`, and for each grid
/// point the range of those rows in its window, found by scanning all rows independently of
/// chunking and cursors.
fn reference_windows(
    rows: &[Row],
    grid: &EvalGrid,
    window: RangeWindow,
    drop_stale: bool,
) -> (Vec<Row>, Vec<Range<usize>>) {
    let kept: Vec<_> = rows
        .iter()
        .filter(|(_, values)| {
            !drop_stale
                || !values
                    .iter()
                    .flatten()
                    .any(|value| value.to_bits() == PROMETHEUS_STALE_NAN_BITS)
        })
        .map(|(timestamp, values)| (timestamp + fold_offset(grid, window), values.clone()))
        .collect();
    let windows = windows_of(&kept, grid, window);
    (kept, windows)
}

/// The offset samples are shifted by: with `@`, Prometheus rewrites the offset so that the
/// anchored window is the window of the first evaluation point.
fn fold_offset(grid: &EvalGrid, window: RangeWindow) -> i64 {
    match window.anchor_ms {
        Some(anchor) => grid.spec().start_ms - (anchor - window.offset_ms),
        None => window.offset_ms,
    }
}

/// The end of the window each grid point reads, on the evaluation timeline.
fn window_end(grid: &EvalGrid, window: RangeWindow, eval_ts: i64) -> i64 {
    match window.anchor_ms {
        Some(_) => grid.spec().start_ms,
        None => eval_ts,
    }
}

/// Rows of `rows`, already on the evaluation timeline, inside each grid point's window.
fn windows_of(rows: &[Row], grid: &EvalGrid, window: RangeWindow) -> Vec<Range<usize>> {
    grid.timestamps()
        .unwrap()
        .iter()
        .map(|&eval_ts| {
            let end = window_end(grid, window, eval_ts);
            let inside: Vec<_> = (0..rows.len())
                .filter(|&row| rows[row].0 > end - window.range_ms && rows[row].0 <= end)
                .collect();
            inside
                .first()
                .map_or(0..0, |&first| first..first + inside.len())
        })
        .collect()
}

/// Applies the probe to the valid samples of every reference window. With `@`, a step-invariant
/// probe is evaluated at the first point and others at each point.
fn reference(
    rows: &[Row],
    grid: &EvalGrid,
    window: RangeWindow,
    fields: usize,
    drop_stale: bool,
    step_invariant: bool,
) -> Dense {
    let (kept, windows) = reference_windows(rows, grid, window, drop_stale);
    grid.timestamps()
        .unwrap()
        .iter()
        .zip(windows)
        .map(|(&eval_ts, rows)| {
            (0..fields)
                .map(|field| {
                    let (timestamps, values): (Vec<_>, Vec<_>) = kept[rows.clone()]
                        .iter()
                        .filter_map(|(timestamp, row)| Some((*timestamp, row[field]?)))
                        .unzip();
                    let counter_resets = scanned_resets(&values);
                    (!timestamps.is_empty()).then(|| {
                        probe(FloatWindow {
                            timestamps: &timestamps,
                            values: &values,
                            counter_resets: &counter_resets,
                            eval_ts: if step_invariant {
                                window_end(grid, window, eval_ts)
                            } else {
                                eval_ts
                            },
                            range_ms: window.range_ms,
                            parameter: None,
                        })
                        .unwrap()
                    })
                })
                .collect()
        })
        .collect()
}

/// Evaluates every reference window with the ordinary range UDF, on the row layout
/// `RangeManipulate` produces: shifted timestamps and nullable values per field. Only functions
/// whose UDF agrees with Prometheus are checked this way; the others are checked against
/// Prometheus itself in `range_functions_match_prometheus`.
fn udf_reference(
    function: RangeFunction,
    rows: &[Row],
    grid: &EvalGrid,
    window: RangeWindow,
    fields: usize,
    drop_stale: bool,
) -> Dense {
    let (kept, windows) = reference_windows(rows, grid, window, drop_stale);
    let ranges: Vec<_> = windows
        .iter()
        .map(|rows| (rows.start as u32, rows.len() as u32))
        .collect();
    let timestamps: ArrayRef = Arc::new(TimestampMillisecondArray::from_iter_values(
        kept.iter().map(|(timestamp, _)| *timestamp),
    ));
    let udf = match function {
        RangeFunction::Irate => IDelta::<true>::scalar_udf(),
        RangeFunction::Idelta => IDelta::<false>::scalar_udf(),
        RangeFunction::MinOverTime => MinOverTime::scalar_udf(),
        RangeFunction::MaxOverTime => MaxOverTime::scalar_udf(),
        RangeFunction::CountOverTime => CountOverTime::scalar_udf(),
        RangeFunction::LastOverTime => LastOverTime::scalar_udf(),
        RangeFunction::PresentOverTime => PresentOverTime::scalar_udf(),
        RangeFunction::Resets => Resets::scalar_udf(),
        RangeFunction::Changes => Changes::scalar_udf(),
        other => unreachable!("{other:?} is checked against Prometheus"),
    };
    let mut dense = vec![vec![None; fields]; ranges.len()];
    for field in 0..fields {
        let values: ArrayRef = Arc::new(Float64Array::from_iter(
            kept.iter().map(|(_, values)| values[field]),
        ));
        let args = vec![
            ColumnarValue::Array(Arc::new(
                RangeArray::from_ranges(timestamps.clone(), ranges.iter().copied())
                    .unwrap()
                    .into_dict(),
            )),
            ColumnarValue::Array(Arc::new(
                RangeArray::from_ranges(values, ranges.iter().copied())
                    .unwrap()
                    .into_dict(),
            )),
        ];
        let arg_fields = args
            .iter()
            .enumerate()
            .map(|(index, arg)| Arc::new(Field::new(format!("a{index}"), arg.data_type(), true)))
            .collect();
        let output = udf
            .invoke_with_args(ScalarFunctionArgs {
                args,
                arg_fields,
                number_rows: ranges.len(),
                return_field: Arc::new(Field::new("r", DataType::Float64, true)),
                config_options: Arc::new(ConfigOptions::default()),
            })
            .unwrap()
            .into_array(ranges.len())
            .unwrap();
        let output = output.as_any().downcast_ref::<Float64Array>().unwrap();
        for (row, value) in dense.iter_mut().zip(output.iter()) {
            row[field] = value;
        }
    }
    dense
}

/// Random grid, range and offset, with ranges below, at and above the step.
fn random_window(rng: &mut StdRng) -> (Arc<EvalGrid>, RangeWindow) {
    let step = rng.random_range(1..5_000);
    let grid = grid(
        rng.random_range(-30_000..10_000),
        step,
        rng.random_range(1..80),
    );
    let range_ms = match rng.random_range(0..5) {
        0 => 1,
        1 => step,
        2 => step + 1,
        3 => 2 * step + 7,
        _ => rng.random_range(1..30_000),
    };
    let offset_ms = match rng.random_range(0..3) {
        0 => 0,
        _ => rng.random_range(-20_000..20_000),
    };
    let anchor_ms = rng
        .random_bool(0.25)
        .then(|| rng.random_range(-40_000..60_000));
    (
        grid,
        RangeWindow {
            range_ms,
            offset_ms,
            anchor_ms,
            modifier: None,
        },
    )
}

#[test]
fn evaluator_matches_brute_force_reference() {
    for seed in 0..500 {
        let mut rng = StdRng::seed_from_u64(seed);
        let fields = rng.random_range(1..=3);
        let (grid, window) = random_window(&mut rng);
        let step_invariant = rng.random_bool(0.5);
        // One evaluator serves several series, so state must not leak between them.
        let mut evaluator = if step_invariant {
            probe_evaluator(fields, grid.clone(), window)
        } else {
            per_point_probe_evaluator(fields, grid.clone(), window)
        };
        for host in 0..3 {
            let rows = random_rows(&mut rng, fields);
            let expected = reference(&rows, &grid, window, fields, true, step_invariant);
            let chunks = collect_chunks(
                &mut evaluator,
                &random_chunks(&mut rng, &rows, fields, host),
            );
            let result = fold_chunks(&chunks, evaluator.output_schema());
            assert_series_eq(result.as_ref(), &expected, &metric(host));
        }
        evaluator.finish().unwrap();
    }
}

/// Functions whose range UDF agrees with Prometheus.
fn udf_functions() -> Vec<RangeFunction> {
    vec![
        RangeFunction::Irate,
        RangeFunction::Idelta,
        RangeFunction::MinOverTime,
        RangeFunction::MaxOverTime,
        RangeFunction::CountOverTime,
        RangeFunction::LastOverTime,
        RangeFunction::PresentOverTime,
        RangeFunction::Resets,
        RangeFunction::Changes,
    ]
}

#[test]
fn functions_match_range_udfs() {
    for function in udf_functions() {
        for seed in 0..300 {
            let mut rng = StdRng::seed_from_u64(seed);
            let fields = rng.random_range(1..=3);
            let (grid, window) = random_window(&mut rng);
            let mut evaluator =
                RangeEvaluator::try_new(&raw_schema(fields), grid.clone(), window, function)
                    .unwrap();
            for host in 0..3 {
                let rows = random_rows(&mut rng, fields);
                let expected = udf_reference(function, &rows, &grid, window, fields, true);
                let chunks = collect_chunks(
                    &mut evaluator,
                    &random_chunks(&mut rng, &rows, fields, host),
                );
                let result = fold_chunks(&chunks, evaluator.output_schema());
                assert_series_eq(result.as_ref(), &expected, &output_metric(function, host));
            }
        }
    }
}

/// Replaces the float sample of `field` at every row index in `rows` with a native histogram
/// sample, so the windows holding one take the mixed-window path.
fn mix_in_histograms(chunks: &mut [RawSeriesChunk], field: usize, rows: &BTreeSet<usize>) {
    let histogram = "0/0/0/4014000000000000/4014000000000000/1/0_1/4014000000000000///";
    let view = OwnedHistogram::parse(histogram);
    let mut start = 0;
    for piece in chunks {
        let len = piece.time.len();
        let local: Vec<usize> = rows
            .range(start..start + len)
            .map(|&row| row - start)
            .collect();
        start += len;
        if local.is_empty() {
            continue;
        }
        let mut builder = HistogramBatchBuilder::new();
        let indices: UInt32Array = (0..len)
            .map(|row| {
                local
                    .binary_search(&row)
                    .is_ok()
                    .then(|| builder.push(view.view()).unwrap())
            })
            .collect();
        // A position is a float or a histogram, never both, so the float sample of a mixed-in row
        // goes.
        let values: Float64Array = piece.fields.as_slice()[field]
            .iter()
            .enumerate()
            .map(|(row, sample)| match sample {
                _ if local.binary_search(&row).is_ok() => None,
                SampleRef::Float(value) => Some(value),
                SampleRef::Missing => None,
                SampleRef::Histogram(_) => unreachable!("histograms are mixed in once"),
            })
            .collect();
        let histograms = HistogramSamples::try_new(indices, builder.finish().unwrap()).unwrap();
        let mixed = Samples::try_from_mixed(values, histograms).unwrap();
        let fields = piece
            .fields
            .as_slice()
            .iter()
            .enumerate()
            .map(|(index, samples)| {
                if index == field {
                    mixed.clone()
                } else {
                    samples.clone()
                }
            })
            .collect();
        piece.fields = SeriesFields::try_from_vec(fields).unwrap();
    }
}

/// Asserts two evaluator results are identical, including native histogram samples, which the
/// dense form [`expand`] rejects.
fn assert_same_series(actual: Option<&Series>, expected: Option<&Series>, context: &str) {
    match (actual, expected) {
        (None, None) => {}
        (Some(actual), Some(expected)) => {
            assert_eq!(actual.metric, expected.metric, "{context}: metric");
            let (TimeAxis::Grid(actual_range), TimeAxis::Grid(expected_range)) =
                (&actual.time, &expected.time)
            else {
                panic!(
                    "{context}: expected grid series, got {:?} and {:?}",
                    actual.time, expected.time
                );
            };
            assert_eq!(actual_range, expected_range, "{context}: grid range");
            for (field, (got, want)) in actual
                .fields
                .as_slice()
                .iter()
                .zip(expected.fields.as_slice())
                .enumerate()
            {
                for (row, (got, want)) in got.iter().zip(want.iter()).enumerate() {
                    let context = format!("{context}: field {field} row {row}");
                    match (got, want) {
                        (SampleRef::Missing, SampleRef::Missing) => {}
                        (SampleRef::Float(got), SampleRef::Float(want)) => {
                            assert_eq!(got.to_bits(), want.to_bits(), "{context}: {got} vs {want}")
                        }
                        (SampleRef::Histogram(got), SampleRef::Histogram(want)) => {
                            let got = FloatHistogram::try_from_view(&got).unwrap();
                            let want = FloatHistogram::try_from_view(&want).unwrap();
                            // Both paths run the same histogram code over the same samples, so
                            // this is an exact comparison: an epsilon of zero.
                            assert_histogram_close(&got, &want, 0.0, &context);
                        }
                        (SampleRef::Missing, _) => {
                            panic!("{context}: only the per-window path produced a sample")
                        }
                        (_, SampleRef::Missing) => {
                            panic!("{context}: only the batch path produced a sample")
                        }
                        _ => panic!("{context}: a float on one path and a histogram on the other"),
                    }
                }
            }
        }
        (actual, expected) => panic!(
            "{context}: one path produced a series, the other none: {actual:?} vs {expected:?}"
        ),
    }
}

#[test]
fn complete_float_windows_match_per_window_after_partial_evaluation() {
    let window = RangeWindow {
        range_ms: 5_000,
        offset_ms: 0,
        anchor_ms: None,
        modifier: None,
    };
    for (irregular, unit, scale) in [
        (false, RawTimeUnit::Millisecond, 1),
        (true, RawTimeUnit::Millisecond, 1),
        (true, RawTimeUnit::Microsecond, 1_000),
    ] {
        let rows: Vec<Row> = (0..1_600)
            .filter(|i| !irregular || !(700..720).contains(i))
            .map(|i| {
                let shift = if irregular && i % 3 == 1 { 137 } else { 0 };
                let fraction = if scale > 1 && i % 2 == 0 { 499 } else { 0 };
                let ticks = (i * 1_000 + shift) * scale + fraction;
                (ticks, vec![Some((i % 17) as f64 * 0.25)])
            })
            .collect();
        let pieces = [
            chunk(&rows[..200], 1, 0, false),
            chunk(&rows[200..], 1, 0, true),
        ];
        let make = || {
            RangeEvaluator::try_new(
                &raw_schema(1),
                grid(-1_000, 1_000, 1_610),
                window,
                RangeFunction::Rate,
            )
            .unwrap()
            .with_raw_time_unit(unit)
        };
        let mut batch = make();
        let mut reference = make();
        reference.batch = None;
        let actual = collect_chunks(&mut batch, &pieces);
        let expected = collect_chunks(&mut reference, &pieces);
        let actual = fold_chunks(&actual, batch.output_schema());
        let expected = fold_chunks(&expected, reference.output_schema());
        assert_same_series(actual.as_ref(), expected.as_ref(), "complete float windows");
        batch.finish().unwrap();
        reference.finish().unwrap();
    }
}

/// The batch and per-window paths must agree to the bit. Histograms in the input force the
/// mid-batch flush to the per-window path, and random chunk splits make `advance` drop samples
/// under pending spans.
#[test]
fn batch_counter_functions_match_the_per_window_path_on_random_input() {
    let mut batch_calls = 0;
    for seed in 0..200 {
        let mut rng = StdRng::seed_from_u64(seed);
        let fields = rng.random_range(1..=3);
        let (grid, mut window) = random_window(&mut rng);
        // An anchored selector reads one window and installs no batch kernel, so both paths would
        // run the same code; every seed stays on the grid-driven batch path.
        window.anchor_ms = None;
        let function = if rng.random_bool(0.5) {
            RangeFunction::Rate
        } else {
            RangeFunction::Increase
        };
        let mut batched =
            RangeEvaluator::try_new(&raw_schema(fields), grid.clone(), window, function).unwrap();
        let mut per_window =
            RangeEvaluator::try_new(&raw_schema(fields), grid.clone(), window, function).unwrap();
        // The per-window path is the same evaluator with the batch kernel removed; `with_kernel`
        // would reject the histogram samples.
        per_window.batch = None;
        // One evaluator serves several series, so state must not leak between them.
        for host in 0..3 {
            let rows = random_rows(&mut rng, fields);
            let histogram_field = rng.random_range(0..fields);
            let histogram_rows: BTreeSet<usize> =
                (0..rows.len()).filter(|_| rng.random_bool(0.1)).collect();
            let mut chunks = random_chunks(&mut rng, &rows, fields, host);
            mix_in_histograms(&mut chunks, histogram_field, &histogram_rows);
            // A push hands out the positions it decided, not only on the last chunk, so what each
            // path produced is every chunk it handed out, folded back into one series.
            let batched_chunks = collect_chunks(&mut batched, &chunks);
            let per_window_chunks = collect_chunks(&mut per_window, &chunks);

            let batched_result = fold_chunks(&batched_chunks, batched.output_schema());
            let per_window_result = fold_chunks(&per_window_chunks, per_window.output_schema());

            let context = format!("seed {seed} host {host}");
            assert_same_series(
                batched_result.as_ref(),
                per_window_result.as_ref(),
                &context,
            );
        }
        batch_calls += batched.batch_call_count();
    }
    // The comparison is worth nothing unless the batch kernel ran at all: counting the calls is
    // what tells a batch-path comparison from one that silently fell back to per-window.
    assert!(
        batch_calls > 300,
        "only {batch_calls} batch kernel calls: the batch path was barely reached"
    );
}

#[test]
fn an_ordinary_float_chunk_is_appended_in_bulk() {
    let rows: Vec<Row> = (0..5)
        .map(|index| (index as i64 * 10_000, vec![Some(index as f64), Some(1.0)]))
        .collect();
    let mut evaluator = probe_evaluator(
        2,
        grid(0, 10_000, 5),
        RangeWindow {
            range_ms: 20_000,
            offset_ms: 0,
            anchor_ms: None,
            modifier: None,
        },
    );
    assert!(evaluator.push(&chunk(&rows, 2, 0, true)).unwrap().is_some());
    assert_eq!(evaluator.bulk_ingest_count(), 1);
}

/// The bulk path reads floats only, so a chunk holding histograms must take the per-sample loop.
#[test]
fn a_chunk_with_histograms_is_not_appended_in_bulk() {
    let histogram = "0/0/0/4014000000000000/4014000000000000/1/0_1/4014000000000000///";
    let mut builder = HistogramBatchBuilder::new();
    let index = builder
        .push(OwnedHistogram::parse(histogram).view())
        .unwrap();
    let histograms = HistogramSamples::try_new(
        UInt32Array::from(vec![None, Some(index), None]),
        builder.finish().unwrap(),
    )
    .unwrap();
    let samples = Samples::try_from_mixed(
        Float64Array::from(vec![Some(1.0), None, Some(2.0)]),
        histograms,
    )
    .unwrap();
    let chunk = RawSeriesChunk::try_new(
        &raw_schema(1),
        Buffer::from(0u64.to_le_bytes().to_vec()),
        Some(metric(0)),
        RawTimestamps::try_new(ScalarBuffer::from(vec![0, 10_000, 20_000])).unwrap(),
        SeriesFields::try_from_vec(vec![samples]).unwrap(),
        true,
    )
    .unwrap();
    let mut evaluator = RangeEvaluator::try_new(
        &raw_schema(1),
        grid(0, 10_000, 3),
        RangeWindow {
            range_ms: 20_000,
            offset_ms: 0,
            anchor_ms: None,
            modifier: None,
        },
        RangeFunction::PresentOverTime,
    )
    .unwrap();
    evaluator.push(&chunk).unwrap();
    assert_eq!(evaluator.bulk_ingest_count(), 0);
}

/// One raw chunk of one field holding a single native histogram sample at `ts`, whose positive side
/// is one span of `buckets` buckets of one count each.
fn histogram_chunk(schema: &SeriesSchema, buckets: i32, ts: i64) -> RawSeriesChunk {
    let offsets = [0];
    let lengths = [buckets];
    let counts = vec![1.0; usize::try_from(buckets).unwrap()];
    let mut builder = HistogramBatchBuilder::new();
    let index = builder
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
        .unwrap();
    let samples = Samples::try_from_histogram(
        UInt32Array::from(vec![Some(index)]),
        builder.finish().unwrap(),
    )
    .unwrap();
    RawSeriesChunk::try_new(
        schema,
        Buffer::from(0u64.to_le_bytes().to_vec()),
        Some(metric(0)),
        RawTimestamps::try_new(ScalarBuffer::from(vec![ts])).unwrap(),
        SeriesFields::try_from_vec(vec![samples]).unwrap(),
        false,
    )
    .unwrap()
}

/// The single histogram sample of [`histogram_chunk`], read with `start_timestamp`.
fn histogram_chunk_from(
    schema: &SeriesSchema,
    buckets: i32,
    ts: i64,
    start_timestamp: Option<i64>,
    is_last: bool,
) -> RawSeriesChunk {
    let offsets = [0];
    let lengths = [buckets];
    let counts = vec![1.0; usize::try_from(buckets).unwrap()];
    let mut builder = HistogramBatchBuilder::new();
    let index = builder
        .push(HistogramView {
            schema: 0,
            zero_threshold: 0.0,
            zero_count: 0.0,
            count: f64::from(buckets),
            sum: f64::from(buckets),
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
        .unwrap();
    let samples = Samples::try_from_histogram(
        UInt32Array::from(vec![Some(index)]),
        builder.finish().unwrap(),
    )
    .unwrap();
    RawSeriesChunk::try_new(
        schema,
        Buffer::from(0u64.to_le_bytes().to_vec()),
        Some(metric(0)),
        RawTimestamps::try_new(ScalarBuffer::from(vec![ts])).unwrap(),
        SeriesFields::try_from_vec(vec![samples]).unwrap(),
        is_last,
    )
    .unwrap()
}

/// The start timestamp of a single sample is a synthetic zero inside the window, so the sample
/// itself is the increase. Without a start inside the window there is no answer.
#[test]
fn a_single_histogram_with_a_start_timestamp_answers_a_rate() {
    let grid = Arc::new(EvalGrid::try_new(GridSpec::try_new(60_000, 60_000, 1).unwrap()).unwrap());
    let eval_ts = 60_000;
    let range_ms = 300_000;
    let window = RangeWindow {
        range_ms,
        offset_ms: 0,
        anchor_ms: None,
        modifier: None,
    };
    let schema = raw_schema(1);

    // The window runs from `eval_ts - range_ms` to the sample, so a start strictly inside it is
    // what permits the answer.
    let range_start = eval_ts - range_ms;
    let sample_ts = 50_000;
    for (start, expects_value) in [
        (Some(10), true),
        // Before the window opens.
        (Some(range_start - 1), false),
        // At the window's edge, so not strictly inside it.
        (Some(range_start), false),
        // At the sample itself, so not before it.
        (Some(sample_ts), false),
        // Zero means "unknown start" in the stored payload.
        (Some(0), false),
        (None, false),
    ] {
        for function in [RangeFunction::Rate, RangeFunction::Increase] {
            let mut evaluator =
                RangeEvaluator::try_new(&schema, Arc::clone(&grid), window, function).unwrap();
            let chunk = histogram_chunk_from(&schema, 2, sample_ts, start, true);
            let chunks = collect_chunks(&mut evaluator, &[chunk]);
            let series = fold_chunks(&chunks, evaluator.output_schema());
            let sample = series
                .as_ref()
                .and_then(|series| series.fields.as_slice()[0].cursor().try_at(0));
            match (expects_value, sample) {
                (true, Some(SampleRef::Histogram(view))) => {
                    // The increase since the synthetic zero is the whole sample, which is what
                    // `increase` reports; `rate` divides that by the window's seconds.
                    let expected = match function {
                        RangeFunction::Rate => 2.0 / (range_ms as f64 / 1000.0),
                        _ => 2.0,
                    };
                    assert!(
                        (view.count - expected).abs() < 1e-12,
                        "start {start:?}, {function:?}: {} vs {expected}",
                        view.count
                    );
                    assert_eq!(view.reset_hint, CounterResetHint::Gauge);
                }
                (true, other) => panic!(
                    "start {start:?}, {function:?}: expected a histogram, got {}",
                    describe_sample(other)
                ),
                (false, Some(SampleRef::Histogram(_))) => {
                    panic!("start {start:?}, {function:?}: answered without a synthetic zero")
                }
                (false, _) => {}
            }
        }
    }
}

#[test]
fn multi_sample_histogram_increase_includes_synthetic_zero() {
    let schema = raw_schema(1);
    let make_chunk = |ts, count, start_timestamp, is_last| {
        let offsets = [0];
        let lengths = [2];
        let buckets = [count / 2.0; 2];
        let mut builder = HistogramBatchBuilder::new();
        let index = builder
            .push(HistogramView {
                schema: 0,
                zero_threshold: 0.0,
                zero_count: 0.0,
                count,
                sum: count,
                reset_hint: CounterResetHint::Unknown,
                start_timestamp,
                custom_values: &[],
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
        let samples = Samples::try_from_histogram(
            UInt32Array::from(vec![Some(index)]),
            builder.finish().unwrap(),
        )
        .unwrap();
        RawSeriesChunk::try_new(
            &schema,
            Buffer::from(0u64.to_le_bytes().to_vec()),
            Some(metric(0)),
            RawTimestamps::try_new(ScalarBuffer::from(vec![ts])).unwrap(),
            SeriesFields::try_from_vec(vec![samples]).unwrap(),
            is_last,
        )
        .unwrap()
    };
    let mut evaluator = RangeEvaluator::try_new(
        &schema,
        grid(3_000, 3_000, 1),
        RangeWindow {
            range_ms: 3_000,
            offset_ms: 0,
            anchor_ms: None,
            modifier: None,
        },
        RangeFunction::Increase,
    )
    .unwrap();
    let chunks = collect_chunks(
        &mut evaluator,
        &[
            make_chunk(2_000, 2.0, Some(1_000), false),
            make_chunk(3_000, 4.0, None, true),
        ],
    );
    let series = fold_chunks(&chunks, evaluator.output_schema()).unwrap();
    match series.fields.as_slice()[0].cursor().at(0) {
        SampleRef::Histogram(histogram) => assert!((histogram.count - 4.0).abs() < 1e-12),
        other => panic!(
            "expected histogram increase, got {}",
            describe_sample(Some(other))
        ),
    }
}

#[test]
fn synthetic_zero_still_extrapolates_to_the_window_end() {
    let schema = raw_schema(1);
    let make_chunk = |ts, count, start_timestamp, is_last| {
        let offsets = [0];
        let lengths = [2];
        let buckets = [count / 2.0; 2];
        let mut builder = HistogramBatchBuilder::new();
        let index = builder
            .push(HistogramView {
                schema: 0,
                zero_threshold: 0.0,
                zero_count: 0.0,
                count,
                sum: count,
                reset_hint: CounterResetHint::Unknown,
                start_timestamp,
                custom_values: &[],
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
        let samples = Samples::try_from_histogram(
            UInt32Array::from(vec![Some(index)]),
            builder.finish().unwrap(),
        )
        .unwrap();
        RawSeriesChunk::try_new(
            &schema,
            Buffer::from(0u64.to_le_bytes().to_vec()),
            Some(metric(0)),
            RawTimestamps::try_new(ScalarBuffer::from(vec![ts])).unwrap(),
            SeriesFields::try_from_vec(vec![samples]).unwrap(),
            is_last,
        )
        .unwrap()
    };

    for (function, expected) in [(RangeFunction::Increase, 6.0), (RangeFunction::Rate, 1.5)] {
        let mut evaluator = RangeEvaluator::try_new(
            &schema,
            grid(4_000, 3_000, 1),
            RangeWindow {
                range_ms: 4_000,
                offset_ms: 0,
                anchor_ms: None,
                modifier: None,
            },
            function,
        )
        .unwrap();
        let chunks = collect_chunks(
            &mut evaluator,
            &[
                make_chunk(2_000, 2.0, Some(1_000), false),
                make_chunk(3_000, 4.0, None, true),
            ],
        );
        let series = fold_chunks(&chunks, evaluator.output_schema()).unwrap();
        match series.fields.as_slice()[0].cursor().at(0) {
            SampleRef::Histogram(histogram) => assert!(
                (histogram.count - expected).abs() < 1e-12,
                "{function:?}: {} vs {expected}",
                histogram.count
            ),
            other => panic!(
                "expected histogram for {function:?}, got {}",
                describe_sample(Some(other))
            ),
        }
    }

    // Sampled interval 2000ms from the synthetic zero, average interval 1000ms between the real
    // samples: factor (2000 + 0 + 500) / 2000 = 1.25 (1.75 if the average were measured from the
    // zero). The zero adds the first sample back: count (4 - 2) + 2 = 4, so increase 5, rate 1.25.
    for (function, expected) in [(RangeFunction::Increase, 5.0), (RangeFunction::Rate, 1.25)] {
        let mut evaluator = RangeEvaluator::try_new(
            &schema,
            grid(4_500, 3_000, 1),
            RangeWindow {
                range_ms: 4_000,
                offset_ms: 0,
                anchor_ms: None,
                modifier: None,
            },
            function,
        )
        .unwrap();
        let chunks = collect_chunks(
            &mut evaluator,
            &[
                make_chunk(2_000, 2.0, Some(1_000), false),
                make_chunk(3_000, 4.0, None, true),
            ],
        );
        let series = fold_chunks(&chunks, evaluator.output_schema()).unwrap();
        match series.fields.as_slice()[0].cursor().at(0) {
            SampleRef::Histogram(histogram) => assert!(
                (histogram.count - expected).abs() < 1e-12,
                "{function:?} over two samples: {} vs {expected}",
                histogram.count
            ),
            other => panic!(
                "expected histogram for {function:?} over two samples, got {}",
                describe_sample(Some(other))
            ),
        }
    }
}

#[test]
fn single_histogram_start_timestamp_is_compared_on_shifted_axis() {
    let schema = raw_schema(1);
    let mut evaluator = RangeEvaluator::try_new(
        &schema,
        grid(123_000, 123_000, 1),
        RangeWindow {
            range_ms: 3_000,
            offset_ms: 120_000,
            anchor_ms: None,
            modifier: None,
        },
        RangeFunction::Rate,
    )
    .unwrap();
    let chunks = collect_chunks(
        &mut evaluator,
        &[histogram_chunk_from(&schema, 2, 2_000, Some(1_000), true)],
    );
    let series = fold_chunks(&chunks, evaluator.output_schema()).unwrap();
    match series.fields.as_slice()[0].cursor().at(0) {
        // Answers only if the start timestamp is compared on the shifted axis.
        SampleRef::Histogram(histogram) => {
            assert!((histogram.count - 2.0 / 3.0).abs() < 1e-12);
            assert_eq!(histogram.start_timestamp, None);
        }
        other => panic!(
            "expected histogram rate, got {}",
            describe_sample(Some(other))
        ),
    }
}

/// Prometheus `isStartTimestampReset` answers false for equal start timestamps before any other
/// check; a bucket drop under the same start is still a reset (`DetectReset`).
#[test]
fn equal_histogram_start_timestamps_are_not_a_reset() {
    let schema = raw_schema(1);
    for (later_buckets, expected) in [(2, 0.0), (1, 1.0)] {
        let mut evaluator = RangeEvaluator::try_new(
            &schema,
            grid(2_000, 2_000, 1),
            RangeWindow {
                range_ms: 3_000,
                offset_ms: 0,
                anchor_ms: None,
                modifier: None,
            },
            RangeFunction::Resets,
        )
        .unwrap();
        let chunks = collect_chunks(
            &mut evaluator,
            &[
                histogram_chunk_from(&schema, 2, 1_000, Some(1_500), false),
                histogram_chunk_from(&schema, later_buckets, 2_000, Some(1_500), true),
            ],
        );
        let series = fold_chunks(&chunks, evaluator.output_schema()).unwrap();
        match series.fields.as_slice()[0].cursor().at(0) {
            SampleRef::Float(resets) => {
                assert_eq!(resets, expected, "later sample has {later_buckets} buckets")
            }
            other => panic!("expected resets, got {}", describe_sample(Some(other))),
        }
    }
}

/// Prometheus extrapolates towards zero only when `first.count >= 0`; without the guard this
/// window answers 15 instead of 24.
#[test]
fn a_negative_first_histogram_count_is_not_extrapolated_towards_zero() {
    let schema = raw_schema(1);
    let make_chunk = |ts, count, is_last| {
        let offsets = [0];
        let lengths = [2];
        // The buckets follow the count, so the increase is the count difference bucket by bucket.
        let buckets = [count / 2.0; 2];
        let mut builder = HistogramBatchBuilder::new();
        let index = builder
            .push(HistogramView {
                schema: 0,
                zero_threshold: 0.0,
                zero_count: 0.0,
                count,
                sum: count,
                reset_hint: CounterResetHint::Unknown,
                start_timestamp: None,
                custom_values: &[],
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
        let samples = Samples::try_from_histogram(
            UInt32Array::from(vec![Some(index)]),
            builder.finish().unwrap(),
        )
        .unwrap();
        RawSeriesChunk::try_new(
            &schema,
            Buffer::from(0u64.to_le_bytes().to_vec()),
            Some(metric(0)),
            RawTimestamps::try_new(ScalarBuffer::from(vec![ts])).unwrap(),
            SeriesFields::try_from_vec(vec![samples]).unwrap(),
            is_last,
        )
        .unwrap()
    };
    let mut evaluator = RangeEvaluator::try_new(
        &schema,
        grid(6_500, 6_000, 1),
        RangeWindow {
            range_ms: 6_000,
            offset_ms: 0,
            anchor_ms: None,
            modifier: None,
        },
        RangeFunction::Increase,
    )
    .unwrap();
    let chunks = collect_chunks(
        &mut evaluator,
        &[make_chunk(2_000, -3.0, false), make_chunk(5_000, 9.0, true)],
    );
    let series = fold_chunks(&chunks, evaluator.output_schema()).unwrap();
    match series.fields.as_slice()[0].cursor().at(0) {
        // 9 - (-3) = 12 over the 3000ms between the samples, extrapolated 1500ms to the window's
        // open end and 1500ms past the last sample: 12 * 2.
        SampleRef::Histogram(histogram) => assert!(
            (histogram.count - 24.0).abs() < 1e-12,
            "increase {}",
            histogram.count
        ),
        other => panic!(
            "expected a histogram increase, got {}",
            describe_sample(Some(other))
        ),
    }
}

/// What a sample is, for a failure message: `SampleRef` carries a borrowed histogram payload and
/// cannot be printed itself.
fn describe_sample(sample: Option<SampleRef<'_>>) -> String {
    match sample {
        None => "no sample".to_string(),
        Some(SampleRef::Missing) => "a missing sample".to_string(),
        Some(SampleRef::Float(value)) => format!("the float {value}"),
        Some(SampleRef::Histogram(view)) => format!("the histogram with count {}", view.count),
    }
}

/// `last_over_time` and `first_over_time` pass the selected sample through, start timestamp
/// included. The two samples differ in both count and start, so the pair identifies which one
/// was selected.
#[test]
fn a_selected_histogram_keeps_its_start_timestamp() {
    let schema = raw_schema(1);
    let (first_start, last_start): (i64, i64) = (1_500, 2_500);
    // One bucket at 0ms and two at 5000ms, each read with its own start timestamp. Both samples
    // are inside the window of the second grid point; the first point is decided on the first
    // chunk alone, before the second sample has arrived.
    let chunks = [
        histogram_chunk_from(&schema, 1, 0, Some(first_start), false),
        histogram_chunk_from(&schema, 2, 5_000, Some(last_start), true),
    ];
    let selected = |function: RangeFunction| -> Vec<(usize, f64, Option<i64>)> {
        let mut evaluator = RangeEvaluator::try_new(
            &schema,
            grid(0, 10_000, 2),
            RangeWindow {
                range_ms: 20_000,
                offset_ms: 0,
                anchor_ms: None,
                modifier: None,
            },
            function,
        )
        .unwrap();
        let out = collect_chunks(&mut evaluator, &chunks);
        assert!(!out.is_empty(), "{function:?} answered no chunk");
        let mut picked = Vec::new();
        for chunk in &out {
            let mut cursor = chunk.series.fields.as_slice()[0].cursor();
            for (position, row) in chunk.series.time.positions() {
                match cursor.at(row) {
                    SampleRef::Histogram(view) => {
                        picked.push((position, view.count, view.start_timestamp));
                    }
                    SampleRef::Float(_) => panic!("{function:?} answered a float for a histogram"),
                    SampleRef::Missing => {
                        panic!("{function:?} handed out a row of its own axis without a sample")
                    }
                }
            }
        }
        picked
    };

    assert_eq!(
        selected(RangeFunction::LastOverTime),
        [(0, 1.0, Some(first_start)), (1, 2.0, Some(last_start))],
        "last_over_time did not hand back the sample it selected"
    );
    assert_eq!(
        selected(RangeFunction::FirstOverTime),
        [(0, 1.0, Some(first_start)), (1, 1.0, Some(first_start))],
        "first_over_time did not hand back the sample it selected"
    );
}

/// A computed histogram carries no start timestamp, even from a single-sample window, where the
/// fold performs no add that would clear it.
#[test]
fn a_computed_histogram_drops_its_start_timestamp() {
    let schema = raw_schema(1);
    let start: i64 = 1_500;
    // One histogram sample inside the window of both grid points, so the fold adds nothing to it
    // and the single input is the whole result.
    let chunks = [histogram_chunk_from(&schema, 1, 0, Some(start), true)];
    let mut evaluator = RangeEvaluator::try_new(
        &schema,
        grid(0, 10_000, 2),
        RangeWindow {
            range_ms: 20_000,
            offset_ms: 0,
            anchor_ms: None,
            modifier: None,
        },
        RangeFunction::SumOverTime,
    )
    .unwrap();
    let out = collect_chunks(&mut evaluator, &chunks);
    let mut computed = Vec::new();
    for chunk in &out {
        let mut cursor = chunk.series.fields.as_slice()[0].cursor();
        for (position, row) in chunk.series.time.positions() {
            match cursor.at(row) {
                SampleRef::Histogram(view) => {
                    computed.push((position, view.count, view.start_timestamp));
                }
                SampleRef::Float(_) => panic!("sum_over_time answered a float for a histogram"),
                SampleRef::Missing => {
                    panic!("sum_over_time handed out a row of its own axis without a sample")
                }
            }
        }
    }
    // The sum of one histogram is that histogram, so the count says the sample was summed rather
    // than passed over; only the start timestamp has to be gone.
    assert_eq!(
        computed,
        [(0, 1.0, None), (1, 1.0, None)],
        "sum_over_time kept the start timestamp of the histogram it summed"
    );
}

/// A retained histogram is charged for its heap buckets, not only its slot: 4096 buckets must
/// show up in the estimate where 4 do not.
#[test]
fn a_retained_histogram_is_charged_for_its_buckets() {
    let retained = |buckets: i32| -> usize {
        let schema = raw_schema(1);
        let mut evaluator = RangeEvaluator::try_new(
            &schema,
            grid(0, 10_000, 2),
            // Far longer than the grid: the second point's window still reaches the sample, so the
            // push retains it instead of advancing past it.
            RangeWindow {
                range_ms: 600_000,
                offset_ms: 0,
                anchor_ms: None,
                modifier: None,
            },
            // Counts the histogram, so the row holds a float and only the retained payload differs.
            RangeFunction::CountOverTime,
        )
        .unwrap();
        evaluator
            .push(&histogram_chunk(&schema, buckets, 0))
            .unwrap();
        evaluator.retained_bytes()
    };
    let (few, many) = (4, 4096);
    let physical = usize::try_from(many).unwrap() * std::mem::size_of::<(i32, f64)>();
    let (narrow, wide) = (retained(few), retained(many));
    assert!(
        wide >= physical / 2,
        "a window retaining one histogram of {many} buckets reports {wide} bytes, not at least half \
         the {physical} bytes its buckets occupy",
    );
    assert!(
        narrow < wide / 2,
        "a window retaining one histogram of {few} buckets reports {narrow} bytes, not far below \
         the {wide} bytes it reports for {many} buckets: the bucket payload is not what the \
         estimate follows",
    );
}

/// A histogram's payload is released when a later window drops it while the series is still
/// open, and nothing of the series is charged after the close.
#[test]
fn an_evicted_histogram_releases_its_payload() {
    let schema = raw_schema(1);
    let buckets = 4096;
    let payload = usize::try_from(buckets).unwrap() * std::mem::size_of::<(i32, f64)>();
    let mut evaluator = RangeEvaluator::try_new(
        &schema,
        grid(0, 10_000, 3),
        // 20 s of window over 10 s of step: the histogram at 0 is inside the window of the second
        // point but outside the third's, so the second push evicts it.
        RangeWindow {
            range_ms: 20_000,
            offset_ms: 0,
            anchor_ms: None,
            modifier: None,
        },
        RangeFunction::CountOverTime,
    )
    .unwrap();
    evaluator
        .push(&histogram_chunk(&schema, buckets, 0))
        .unwrap();
    let retained = evaluator.retained_bytes();
    assert!(
        retained >= payload,
        "a window retaining one histogram of {buckets} buckets reports {retained} bytes, less than \
         the {payload} bytes of buckets it holds",
    );

    // The float chunk keeps the series open, so only the window drops the histogram.
    evaluator
        .push(&chunk(&[(30_000, vec![Some(1.0)])], 1, 0, false))
        .unwrap();
    let evicted = evaluator.retained_bytes();
    assert!(
        retained.saturating_sub(evicted) >= payload / 2,
        "dropping one histogram of {payload} bytes left the estimate at {evicted} bytes, down from \
         {retained}: the payload it owned is still counted",
    );

    evaluator
        .push(&chunk(&[(40_000, vec![Some(2.0)])], 1, 0, true))
        .unwrap();
    let closed = evaluator.retained_bytes();
    assert!(
        closed < payload / 2,
        "a closed series still reports {closed} bytes, of which the {payload} bytes of bucket \
         payload were released with their samples",
    );
}

fn actual_histogram_payload(evaluator: &RangeEvaluator) -> usize {
    evaluator
        .fields
        .iter()
        .flat_map(|field| field.histograms.iter())
        .map(|(_, histogram)| histogram.heap_bytes())
        .sum()
}

fn assert_retained_histogram_payload(evaluator: &RangeEvaluator) {
    let payload = actual_histogram_payload(evaluator);
    assert_eq!(evaluator.histogram_bytes, payload);
    let without_payload = evaluator.account.requested()
        + super::boxed_bytes(&evaluator.row)
        + evaluator
            .series
            .as_ref()
            .map_or(0, super::SeriesState::identity_bytes)
        + (evaluator.converted.0.capacity() + evaluator.converted.1.capacity()) * size_of::<i64>()
        + evaluator.point_parameters.as_ref().map_or(0, |parameters| {
            parameters.capacity() * size_of::<Option<f64>>()
        });
    assert_eq!(evaluator.retained_bytes(), without_payload + payload);
}

#[test]
fn histogram_payload_tracks_multiple_fields_partial_eviction_and_clear() {
    let schema = raw_schema(2);
    let one_field = raw_schema(1);
    let fields_at = |timestamp: i64, buckets: [i32; 2]| {
        let fields = buckets
            .into_iter()
            .map(|count| {
                histogram_chunk(&one_field, count, timestamp)
                    .fields
                    .as_slice()[0]
                    .clone()
            })
            .collect();
        SeriesFields::try_from_vec(fields).unwrap()
    };
    let make_chunk = |timestamp, buckets| {
        RawSeriesChunk::try_new(
            &schema,
            Buffer::from(0u64.to_le_bytes().to_vec()),
            Some(metric(0)),
            RawTimestamps::try_new(ScalarBuffer::from(vec![timestamp])).unwrap(),
            fields_at(timestamp, buckets),
            false,
        )
        .unwrap()
    };
    let mut evaluator = RangeEvaluator::try_new(
        &schema,
        grid(0, 10, 5),
        RangeWindow {
            range_ms: 20,
            offset_ms: 0,
            anchor_ms: None,
            modifier: None,
        },
        RangeFunction::CountOverTime,
    )
    .unwrap();
    assert_retained_histogram_payload(&evaluator);
    evaluator.push(&make_chunk(0, [2, 4])).unwrap();
    assert!(
        evaluator
            .fields
            .iter()
            .all(|field| field.histograms.len() == 1)
    );
    assert!(actual_histogram_payload(&evaluator) > 0);
    assert_retained_histogram_payload(&evaluator);

    evaluator.push(&make_chunk(5, [6, 12])).unwrap();
    assert!(
        evaluator
            .fields
            .iter()
            .all(|field| field.histograms.len() == 2)
    );
    assert_retained_histogram_payload(&evaluator);

    evaluator.push(&make_chunk(10, [8, 16])).unwrap();
    let lengths: Vec<_> = evaluator
        .fields
        .iter()
        .map(|field| field.histograms.len())
        .collect();
    assert_eq!(lengths, [2, 2]);
    assert!(
        evaluator
            .fields
            .iter()
            .all(|field| { field.histograms[0].0 == 5 && field.histograms[1].0 == 10 })
    );
    assert_retained_histogram_payload(&evaluator);

    evaluator
        .push(&chunk(&[(20, vec![Some(1.0); 2])], 2, 0, false))
        .unwrap();
    assert!(
        evaluator
            .fields
            .iter()
            .all(|field| field.histograms.is_empty())
    );
    assert_eq!(actual_histogram_payload(&evaluator), 0);
    assert_retained_histogram_payload(&evaluator);

    evaluator.push(&make_chunk(30, [3, 5])).unwrap();
    assert!(actual_histogram_payload(&evaluator) > 0);
    assert_retained_histogram_payload(&evaluator);
    evaluator
        .push(&chunk(&[(40, vec![Some(1.0); 2])], 2, 0, true))
        .unwrap();
    assert!(
        evaluator
            .fields
            .iter()
            .all(|field| field.histograms.is_empty())
    );
    assert_eq!(actual_histogram_payload(&evaluator), 0);
    assert_retained_histogram_payload(&evaluator);
}

#[test]
fn histogram_payload_survives_partial_ingest_error() {
    let schema = raw_schema(2);
    let one_field = raw_schema(1);
    let first = histogram_chunk(&one_field, 3, 0).fields.as_slice()[0].clone();
    let second = histogram_chunk(&one_field, 7, 0).fields.as_slice()[0].clone();
    let mut evaluator = RangeEvaluator::try_new(
        &schema,
        grid(0, 10, 2),
        RangeWindow {
            range_ms: 10,
            offset_ms: 5,
            anchor_ms: None,
            modifier: None,
        },
        RangeFunction::CountOverTime,
    )
    .unwrap();
    let first_row = SeriesFields::try_from_vec(vec![first.clone(), second.clone()]).unwrap();
    evaluator.ingest(&[0], None, 5, &first_row, true).unwrap();
    let retained = actual_histogram_payload(&evaluator);
    let stale_row = SeriesFields::try_from_vec(vec![
        first.clone(),
        Samples::from_float(Float64Array::from(vec![stale()])),
    ])
    .unwrap();
    evaluator.ingest(&[1], None, 5, &stale_row, true).unwrap();
    assert_eq!(actual_histogram_payload(&evaluator), retained);
    assert_retained_histogram_payload(&evaluator);
    drop(evaluator);

    let input = RawSeriesChunk::try_new(
        &schema,
        Buffer::from(0u64.to_le_bytes().to_vec()),
        Some(metric(0)),
        RawTimestamps::try_new(ScalarBuffer::from(vec![0, i64::MAX - 1])).unwrap(),
        SeriesFields::try_from_vec(vec![
            Samples::try_from_chunks(vec![first.clone(), first]).unwrap(),
            Samples::try_from_chunks(vec![second.clone(), second]).unwrap(),
        ])
        .unwrap(),
        false,
    )
    .unwrap();
    let mut evaluator = RangeEvaluator::try_new(
        &schema,
        grid(0, 10, 2),
        RangeWindow {
            range_ms: 10,
            offset_ms: 5,
            anchor_ms: None,
            modifier: None,
        },
        RangeFunction::CountOverTime,
    )
    .unwrap();
    execution_error(evaluator.push(&input));
    assert!(
        evaluator
            .fields
            .iter()
            .all(|field| field.histograms.len() == 1)
    );
    assert!(actual_histogram_payload(&evaluator) > 0);
    assert_retained_histogram_payload(&evaluator);
}

/// The shared allocator charges the outer per-field arrays, multi-field growth shows up in
/// `retained_bytes`, and dropping the evaluator releases all of it.
#[test]
fn retained_bytes_charges_the_outer_field_arrays_and_releases_them_on_drop() {
    let fields = 4;
    let schema = raw_schema(fields);
    let mut evaluator = RangeEvaluator::try_new(
        &schema,
        grid(0, 10_000, 2),
        RangeWindow {
            range_ms: 600_000,
            offset_ms: 0,
            anchor_ms: None,
            modifier: None,
        },
        RangeFunction::SumOverTime,
    )
    .unwrap();
    let allocator = evaluator.account.clone();
    let outer = fields
        * (std::mem::size_of::<FieldSamples>()
            + std::mem::size_of::<TrackVec<Range<usize>>>()
            + std::mem::size_of::<TrackVec<Option<f64>>>());
    assert!(
        allocator.requested() >= outer,
        "an idle {fields}-field evaluator allocates {} bytes, less than the {outer} bytes of its \
         field array and both outer pending arrays",
        allocator.requested()
    );
    let idle = evaluator.retained_bytes();
    evaluator
        .push(&chunk(&[(0, vec![Some(1.0); fields])], fields, 0, false))
        .unwrap();
    let grown = evaluator.retained_bytes();
    let samples = fields * (std::mem::size_of::<i64>() + std::mem::size_of::<f64>());
    assert!(
        grown >= idle + samples,
        "retaining one sample per field grew the estimate from {idle} to {grown} bytes, less than \
         the {samples} bytes the {fields} retained samples occupy"
    );
    drop(evaluator);
    assert_eq!(allocator.requested(), 0);
}

/// A fixed window over a long series of histograms keeps a bounded estimate.
#[test]
fn a_fixed_window_over_histograms_keeps_the_estimate_bounded() {
    let peak_retained = |chunks: i64| -> usize {
        let schema = raw_schema(1);
        let mut evaluator = RangeEvaluator::try_new(
            &schema,
            grid(0, 1, 1024),
            // One millisecond of window over a one millisecond step: the next point evicts the
            // sample of this one.
            RangeWindow {
                range_ms: 1,
                offset_ms: 0,
                anchor_ms: None,
                modifier: None,
            },
            RangeFunction::CountOverTime,
        )
        .unwrap();
        let mut peak = 0;
        for ts in 0..chunks {
            // Left open: the window, not the close, is what releases the sample.
            evaluator.push(&histogram_chunk(&schema, 64, ts)).unwrap();
            peak = peak.max(evaluator.retained_bytes());
        }
        peak
    };
    assert_eq!(
        peak_retained(8),
        peak_retained(64),
        "a fixed-size window over a series of histograms grew with the length of the series"
    );
}

/// More grid points than `EVALUATION_BATCH` and several fields: the golden cases (at most 20
/// points, one field) reach neither the mid-evaluation flush nor per-field spans.
#[test]
fn a_batch_spanning_fields_and_the_flush_threshold_matches_the_per_window_path() {
    let points = 600;
    let fields = 3;
    let grid = grid(0, 10_000, points);
    let window = RangeWindow {
        range_ms: 30_000,
        offset_ms: 0,
        anchor_ms: None,
        modifier: None,
    };
    // Each field resets, grows and misses samples at its own interval, so the fields' windows
    // differ.
    let mut totals = [0.0f64; 3];
    let rows: Vec<Row> = (0..points)
        .map(|index| {
            let values = (0..fields)
                .map(|field| {
                    let step = [1.0, 2.0, 0.5][field];
                    totals[field] = if index == 100 * (field as u64 + 1) {
                        step
                    } else {
                        totals[field] + step
                    };
                    // Field 0 keeps every sample; the others drop some, at different intervals.
                    let gap = [0, 7, 5][field];
                    (gap == 0 || index % gap != 0).then_some(totals[field])
                })
                .collect();
            (index as i64 * 10_000, values)
        })
        .collect();

    let mut batch = RangeEvaluator::try_new(
        &raw_schema(fields),
        grid.clone(),
        window,
        RangeFunction::Rate,
    )
    .unwrap();
    let batched = batch
        .push(&chunk(&rows, fields, 0, true))
        .unwrap()
        .expect("the series completes");
    assert!(
        batch.batch_call_count() > 1,
        "the batch has to flush before the end of the series, not only on its last point"
    );

    let mut per_window = RangeEvaluator::with_kernel(
        &raw_schema(fields),
        grid,
        window,
        RangeFunction::Rate.kernel(0),
        true,
        true,
    )
    .unwrap();
    let expected = per_window
        .push(&chunk(&rows, fields, 0, true))
        .unwrap()
        .expect("the series completes");

    let schema = batch.output_schema();
    let batched = fold_chunks(std::slice::from_ref(&batched), schema);
    let expected = expand(&expected.series);
    assert_series_eq(
        batched.as_ref(),
        &expected,
        &output_metric(RangeFunction::Rate, 0),
    );
}

/// Every window here holds the histogram at 0 s, so no grid point may take the batch path.
#[test]
fn a_histogram_window_keeps_rate_on_the_per_window_path() {
    let histogram = "0/0/0/4014000000000000/4014000000000000/1/0_1/4014000000000000///";
    let mut builder = HistogramBatchBuilder::new();
    let index = builder
        .push(OwnedHistogram::parse(histogram).view())
        .unwrap();
    let histograms = HistogramSamples::try_new(
        UInt32Array::from(vec![Some(index), None, None]),
        builder.finish().unwrap(),
    )
    .unwrap();
    let samples = Samples::try_from_mixed(
        Float64Array::from(vec![None, Some(1.0), Some(3.0)]),
        histograms,
    )
    .unwrap();
    let chunk = RawSeriesChunk::try_new(
        &raw_schema(1),
        Buffer::from(0u64.to_le_bytes().to_vec()),
        Some(metric(0)),
        RawTimestamps::try_new(ScalarBuffer::from(vec![0, 10_000, 20_000])).unwrap(),
        SeriesFields::try_from_vec(vec![samples]).unwrap(),
        true,
    )
    .unwrap();
    let mut evaluator = RangeEvaluator::try_new(
        &raw_schema(1),
        grid(0, 10_000, 3),
        RangeWindow {
            range_ms: 30_000,
            offset_ms: 0,
            anchor_ms: None,
            modifier: None,
        },
        RangeFunction::Rate,
    )
    .unwrap();
    evaluator.push(&chunk).unwrap();
    assert_eq!(
        evaluator.batch_call_count(),
        0,
        "every window holds the histogram, so none may reach the batch kernel"
    );
}

/// A function without a batch form never reaches the batch kernel.
#[test]
fn a_function_without_a_batch_form_stays_on_the_per_window_path() {
    let rows: Vec<Row> = (0..10)
        .map(|index| (index as i64 * 10_000, vec![Some(index as f64)]))
        .collect();
    let mut evaluator = RangeEvaluator::try_new(
        &raw_schema(1),
        grid(0, 10_000, 10),
        RangeWindow {
            range_ms: 30_000,
            offset_ms: 0,
            anchor_ms: None,
            modifier: None,
        },
        RangeFunction::SumOverTime,
    )
    .unwrap();
    evaluator.push(&chunk(&rows, 1, 0, true)).unwrap();
    assert_eq!(evaluator.batch_call_count(), 0);
}

#[test]
fn empty_input_and_series_without_results() {
    let window = RangeWindow {
        range_ms: 10,
        offset_ms: 0,
        anchor_ms: None,
        modifier: None,
    };
    probe_evaluator(1, grid(0, 10, 4), window).finish().unwrap();

    // A series whose samples all miss the grid still closes, on an empty chunk.
    let mut evaluator = probe_evaluator(1, grid(0, 10, 4), window);
    let after_grid = chunk(&[(31, vec![Some(1.0)])], 1, 0, true);
    let closed = evaluator
        .push(&after_grid)
        .unwrap()
        .expect("a series closes");
    assert!(closed.is_last);
    assert_eq!(chunk_run(&closed).start(), 0);
    assert_eq!(
        chunk_run(&closed).len(),
        0,
        "no point of the grid holds a value"
    );
    assert!(all_missing(&closed.series));
    // So does a series whose only sample is stale.
    let only_stale = chunk(&[(5, vec![Some(stale())])], 1, 1, true);
    let closed = evaluator
        .push(&only_stale)
        .unwrap()
        .expect("a series closes");
    assert!(closed.is_last);
    assert_eq!(
        (chunk_run(&closed).start(), chunk_run(&closed).len()),
        (0, 0)
    );
    assert!(all_missing(&closed.series));
    evaluator.finish().unwrap();
}

#[test]
fn a_push_that_completes_nothing_hands_out_no_chunk() {
    let window = RangeWindow {
        range_ms: 10,
        offset_ms: 0,
        anchor_ms: None,
        modifier: None,
    };
    let mut evaluator = probe_evaluator(1, grid(10, 10, 3), window);
    // The only sample sits inside the first window, so no point is decided yet.
    let partial = chunk(&[(5, vec![Some(1.0)])], 1, 0, false);
    assert!(
        evaluator.push(&partial).unwrap().is_none(),
        "a push that completed no position must not hand out a chunk"
    );

    let mut chunks = Vec::new();
    chunks.extend(
        evaluator
            .push(&chunk(&[(100, vec![Some(2.0)])], 1, 0, true))
            .unwrap(),
    );
    assert_eq!(
        chunks.len(),
        1,
        "one valued position, and it closes the series"
    );
    assert_eq!(
        (chunk_run(&chunks[0]).start(), chunk_run(&chunks[0]).len()),
        (0, 1)
    );
    assert!(chunks[0].is_last);
    let folded = fold_chunks(&chunks, evaluator.output_schema()).expect("the series completed");
    assert_eq!(
        rows_with_a_value(&folded),
        1,
        "only the first grid point holds a value"
    );
    evaluator.finish().unwrap();
}

/// A series whose remaining points hold no value closes on an empty chunk after its last run.
#[test]
fn a_series_that_ends_early_still_closes() {
    let window = RangeWindow {
        range_ms: 10,
        offset_ms: 0,
        anchor_ms: None,
        modifier: None,
    };
    let mut evaluator = probe_evaluator(1, grid(0, 10, 5), window);
    let first = chunk(&[(0, vec![Some(1.0)]), (10, vec![Some(2.0)])], 1, 0, false);
    let handed = evaluator
        .push(&first)
        .unwrap()
        .expect("the windows of the first two points are complete");
    assert!(!handed.is_last);
    assert_eq!(
        (chunk_run(&handed).start(), chunk_run(&handed).len()),
        (0, 2)
    );

    // The last sample lies past every remaining window, so points 2 to 4 hold no value.
    let last = chunk(&[(45, vec![Some(3.0)])], 1, 0, true);
    let closed = evaluator.push(&last).unwrap().expect("a series closes");
    assert!(closed.is_last);
    assert_eq!(
        (chunk_run(&closed).start(), chunk_run(&closed).len()),
        (2, 0)
    );
    assert!(all_missing(&closed.series));
    assert_eq!(rows_with_a_value(&closed.series), 0);
}

/// Two microsecond samples in one millisecond share a window time, so a chunk ending on the first
/// one has not settled the window ending at that millisecond: the second may arrive next.
#[test]
fn samples_of_one_millisecond_split_across_chunks_stay_in_one_window() {
    let window = RangeWindow {
        range_ms: 1,
        offset_ms: 0,
        anchor_ms: None,
        modifier: None,
    };
    let rows: Vec<Row> = vec![(1_001, vec![Some(1.0)]), (1_500, vec![Some(2.0)])];
    for pieces in [
        vec![chunk(&rows, 1, 0, true)],
        vec![
            chunk(&rows[..1], 1, 0, false),
            chunk(&rows[1..], 1, 0, true),
        ],
    ] {
        let mut evaluator = RangeEvaluator::try_new(
            &raw_schema(1),
            grid(2, 1, 1),
            window,
            RangeFunction::CountOverTime,
        )
        .unwrap()
        .with_raw_time_unit(RawTimeUnit::Microsecond);
        let chunks = collect_chunks(&mut evaluator, &pieces);
        let series =
            fold_chunks(&chunks, evaluator.output_schema()).expect("the window has samples");
        let counts: Vec<_> = series.fields.as_slice()[0]
            .iter()
            .filter_map(|sample| match sample {
                SampleRef::Float(value) => Some(value),
                _ => None,
            })
            .collect();
        assert_eq!(counts, [2.0], "{} chunks", pieces.len());
    }
}

/// An empty closing chunk drops `__name__` like the chunks before it.
#[test]
fn the_closing_chunk_is_labelled_like_the_chunks_before_it() {
    let window = RangeWindow {
        range_ms: 20,
        offset_ms: 0,
        anchor_ms: None,
        modifier: None,
    };
    let mut evaluator =
        RangeEvaluator::try_new(&raw_schema(1), grid(0, 10, 6), window, RangeFunction::Rate)
            .unwrap();
    let first = chunk(&[(10, vec![Some(1.0)]), (20, vec![Some(3.0)])], 1, 0, false);
    let handed = evaluator
        .push(&first)
        .unwrap()
        .expect("the windows of the first point are complete");
    assert!(!handed.is_last);
    assert_eq!(handed.series.metric.name(), None);

    let last = chunk(&[(45, vec![Some(5.0)])], 1, 0, true);
    let mut chunks = vec![handed];
    chunks.extend(evaluator.push(&last).unwrap());
    let closed = chunks.last().expect("a series always closes");
    assert!(closed.is_last);
    assert_eq!(
        chunk_run(closed).len(),
        0,
        "the settled positions hold no value"
    );
    assert!(all_missing(&closed.series));
    assert_eq!(closed.series.metric, chunks[0].series.metric);
    assert_eq!(closed.series.metric.name(), None);
}

/// The single run a chunk holds, for the chunks that are known to cover one.
fn chunk_run(chunk: &EvaluatedChunk) -> &GridRange {
    chunk
        .range()
        .expect("this chunk was expected to cover a single run")
}

/// The `(start, len)` of every run of every chunk, in order; an empty chunk reports
/// `(position, 0)`.
fn chunk_ranges(chunks: &[EvaluatedChunk]) -> Vec<(usize, usize)> {
    let mut ranges = Vec::new();
    for chunk in chunks {
        ranges.extend(run_ranges_of(chunk));
    }
    ranges
}

/// The `(start, len)` of every run of one chunk, or the empty range it closes at.
fn run_ranges_of(chunk: &EvaluatedChunk) -> Vec<(usize, usize)> {
    let runs: Vec<(usize, usize)> = chunk
        .series
        .time
        .runs()
        .map(|run| (run.position, run.len))
        .collect();
    if !runs.is_empty() {
        return runs;
    }
    chunk
        .range()
        .map(|range| vec![(range.start(), 0)])
        .unwrap_or_default()
}

/// The rows handed out over every chunk of one series.
fn total_rows(chunks: &[EvaluatedChunk]) -> usize {
    chunks.iter().map(|chunk| chunk.series.time.len()).sum()
}

/// A one-millisecond window, so the value at a grid point is the sample sitting exactly on it.
fn pinpoint(window: RangeWindow) -> RangeEvaluator {
    probe_evaluator(1, grid(0, 1, 1_000_000), window)
}

fn one_ms() -> RangeWindow {
    RangeWindow {
        range_ms: 1,
        offset_ms: 0,
        anchor_ms: None,
        modifier: None,
    }
}

/// Two samples a million positions apart cost two rows.
#[test]
fn a_huge_gap_costs_one_row_per_value() {
    let mut evaluator = pinpoint(one_ms());
    let rows = [(10, vec![Some(1.0)]), (900_000, vec![Some(2.0)])];
    let chunks = collect_chunks(&mut evaluator, &[chunk(&rows, 1, 0, true)]);

    assert_eq!(
        chunk_ranges(&chunks),
        vec![(10, 1), (900_000, 1)],
        "one run per value, each over its own position"
    );
    assert_eq!(chunks.len(), 1, "one push decides both values");
    assert_eq!(total_rows(&chunks), 2, "two values, two rows");
    for (start, len) in chunk_ranges(&chunks) {
        let end = start + len;
        assert!(
            end <= 11 || start >= 900_000,
            "run {start}..{end} reaches into the empty stretch"
        );
        assert_ne!((start, end), (0, 1_000_000), "no run spans the whole grid");
    }
    assert!(chunks.last().unwrap().is_last);
    evaluator.finish().unwrap();
}

/// The blank stretch skipped across pushes costs no row, and the value after it is kept.
#[test]
fn a_blank_stretch_hands_out_nothing_and_keeps_the_next_value() {
    let mut evaluator = pinpoint(one_ms());
    let mut chunks = Vec::new();
    chunks.extend(
        evaluator
            .push(&chunk(&[(10, vec![Some(1.0)])], 1, 0, false))
            .unwrap(),
    );
    assert_eq!(
        chunk_ranges(&chunks),
        vec![(10, 1)],
        "only the position holding a value is handed out"
    );
    assert!(!chunks[0].is_last);

    chunks.extend(
        evaluator
            .push(&chunk(&[(900_000, vec![Some(2.0)])], 1, 0, true))
            .unwrap(),
    );
    assert_eq!(chunk_ranges(&chunks), vec![(10, 1), (900_000, 1)]);
    assert_eq!(total_rows(&chunks), 2);
    assert!(chunks.last().unwrap().is_last);

    let folded = fold_chunks(&chunks, evaluator.output_schema()).expect("the series completed");
    assert_eq!(
        rows_with_a_value(&folded),
        2,
        "the later value reached the consumer"
    );
    evaluator.finish().unwrap();
}

#[test]
fn a_window_reads_across_the_gap_between_runs_of_one_series() {
    let inner = grid(0, 1, 11);
    let schema = Arc::new(SeriesSchema {
        fields: raw_schema(1).fields,
        eval_grid: Some(inner),
    });
    // One point at 10ms; the window reaches back 11ms, which takes in the point at 0ms.
    let window = RangeWindow {
        range_ms: 11,
        offset_ms: 0,
        anchor_ms: None,
        modifier: None,
    };
    let mut evaluator =
        RangeEvaluator::try_new(&schema, grid(10, 1, 1), window, RangeFunction::SumOverTime)
            .unwrap();
    let labels = BTreeMap::from([("job".to_string(), "x".to_string())]);
    let run = |point: usize, value: f64| {
        mixed_series(
            &schema,
            &labels,
            &Points::from([(point, value.to_bits())]),
            &BTreeMap::new(),
        )
        .unwrap()
    };

    let mut chunks = Vec::new();
    chunks.extend(evaluator.push_series(&run(0, 2.0), false).unwrap());
    assert!(
        chunks.is_empty(),
        "the run at 0ms decides no point of the outer grid"
    );
    chunks.extend(evaluator.push_series(&run(10, 3.0), true).unwrap());

    let closed = chunks.last().expect("the series closes");
    assert!(closed.is_last);
    assert!(matches!(
        closed.series.fields.as_slice()[0].sample(0),
        SampleRef::Float(sum) if sum == 5.0
    ));
    evaluator.finish().unwrap();
}

/// The same data split at different chunk boundaries folds to the same series and row count.
#[test]
fn raw_chunk_boundaries_do_not_change_the_rows() {
    let grid = grid(0, 1_000, 40);
    let window = RangeWindow {
        range_ms: 2_000,
        offset_ms: 0,
        anchor_ms: None,
        modifier: None,
    };
    let rows = [
        (0, vec![Some(1.0)]),
        (1_000, vec![Some(2.0)]),
        (10_000, vec![Some(3.0)]),
        (11_000, vec![Some(4.0)]),
        (30_000, vec![Some(5.0)]),
    ];
    let expected = reference(&rows, &grid, window, 1, true, true);
    let expected_rows = expected.iter().filter(|row| row[0].is_some()).count();
    let splits: [&[usize]; 4] = [&[], &[2], &[2, 4], &[1, 2, 3, 4]];

    let mut outcomes = Vec::new();
    for split in splits {
        let mut chunks = Vec::new();
        let mut start = 0;
        let mut evaluator = probe_evaluator(1, grid.clone(), window);
        for end in split.iter().copied().chain(std::iter::once(rows.len())) {
            let piece = chunk(&rows[start..end], 1, 0, end == rows.len());
            chunks.extend(evaluator.push(&piece).unwrap());
            start = end;
        }
        let folded = fold_chunks(&chunks, evaluator.output_schema()).expect("the series completed");
        assert_eq!(expand(&folded), expected, "split {split:?} differs");
        for (start, len) in chunk_ranges(&chunks) {
            assert!(
                len <= 3,
                "split {split:?} handed out {len} rows at once from {start} over a series with no three-value run"
            );
        }
        outcomes.push(total_rows(&chunks));
        evaluator.finish().unwrap();
    }
    assert!(
        outcomes.windows(2).all(|pair| pair[0] == pair[1]),
        "chunking changed the rows handed out: {outcomes:?}"
    );
    assert_eq!(outcomes, vec![expected_rows; outcomes.len()]);
}

/// Values and nulls alternating: one row and one run per value, all in one chunk.
#[test]
fn alternating_values_and_nulls_hand_out_one_row_per_value() {
    let mut evaluator = probe_evaluator(1, grid(0, 1, 10), one_ms());
    let rows: Vec<Row> = (0..10)
        .map(|index| {
            let value = (index % 2 == 0).then_some(index as f64 + 1.0);
            (index, vec![value])
        })
        .collect();
    let chunks = collect_chunks(&mut evaluator, &[chunk(&rows, 1, 0, true)]);

    assert_eq!(
        chunk_ranges(&chunks),
        vec![(0, 1), (2, 1), (4, 1), (6, 1), (8, 1)],
        "one run per value: five values, five runs"
    );
    assert_eq!(
        chunks.len(),
        1,
        "one push decides the whole series, so it arrives as one chunk"
    );
    assert_eq!(total_rows(&chunks), 5);
    assert!(chunks.last().unwrap().is_last);
    assert_eq!(chunks.iter().filter(|chunk| chunk.is_last).count(), 1);
    evaluator.finish().unwrap();
}

/// An `@`-anchored result fills every grid point, so it is one contiguous run.
#[test]
fn an_anchored_replay_stays_one_contiguous_piece() {
    let window = RangeWindow {
        range_ms: 10,
        offset_ms: 0,
        anchor_ms: Some(5),
        modifier: None,
    };
    for step_invariant in [true, false] {
        let mut evaluator = if step_invariant {
            // `Replay::Once`: the first point's result holds at every point.
            probe_evaluator(1, grid(0, 10, 100), window)
        } else {
            // `Replay::EveryPoint`: the first point's window is evaluated at every point.
            per_point_probe_evaluator(1, grid(0, 10, 100), window)
        };
        let chunks = collect_chunks(
            &mut evaluator,
            &[chunk(&[(0, vec![Some(1.0)])], 1, 0, true)],
        );
        assert_eq!(
            chunk_ranges(&chunks),
            vec![(0, 100)],
            "every position holds a value, so the whole grid is one piece              (step_invariant={step_invariant})"
        );
        assert_eq!(total_rows(&chunks), 100);
        assert!(chunks[0].is_last);
        evaluator.finish().unwrap();
    }
}

/// A fold that reads a φ at every point folds its one anchored window with each point's own φ, so
/// `quantile_over_time(scalar(a), m[5m] @ 60)` answers differently at each point. A point whose φ
/// is missing folds with NaN rather than with the φ the fold was bound to.
#[test]
fn a_per_point_parameter_folds_each_point_with_its_own_quantile() {
    let window = RangeWindow {
        range_ms: 120_000,
        offset_ms: 0,
        anchor_ms: Some(60_000),
        modifier: None,
    };
    let rows = [
        (0, vec![Some(1.0)]),
        (30_000, vec![Some(2.0)]),
        (60_000, vec![Some(3.0)]),
    ];
    // A fold without its parameter has no φ to fold with, so it refuses the push instead of
    // answering every point with a NaN.
    let mut unset = RangeEvaluator::try_new_parameterized(
        &raw_schema(1),
        grid(0, 30_000, 4),
        window,
        RangeFunction::QuantileOverTime(0.5),
    )
    .unwrap();
    let error = unset
        .push(&chunk(&rows, 1, 0, true))
        .expect_err("a fold with no parameter answered a point");
    assert!(
        error.to_string().contains("before one was installed"),
        "the fold was refused for another reason: {error}"
    );

    let mut evaluator = RangeEvaluator::try_new_parameterized(
        &raw_schema(1),
        grid(0, 30_000, 4),
        window,
        // The bound φ is what a constant fold would use; each point's parameter overrides it.
        RangeFunction::QuantileOverTime(0.5),
    )
    .unwrap();
    evaluator
        .set_point_parameters(vec![Some(0.0), Some(0.5), Some(1.0), None])
        .unwrap();
    let chunks = collect_chunks(&mut evaluator, &[chunk(&rows, 1, 0, true)]);
    let series = fold_chunks(&chunks, evaluator.output_schema()).expect("the fold answered");
    let field = series
        .fields
        .iter()
        .next()
        .expect("the fold answers one field");
    let values: Vec<f64> = (0..4)
        .map(|row| match field.sample(row) {
            SampleRef::Float(value) => value,
            _ => panic!("row {row} is not a float"),
        })
        .collect();
    // The window holds 1, 2 and 3 at every point, so only the φ decides the answer.
    assert_eq!(values[..3], [1.0, 2.0, 3.0], "{values:?}");
    assert!(values[3].is_nan(), "a missing φ is not NaN: {values:?}");
    evaluator.finish().unwrap();
}

/// A per-point parameter list installs whole: an empty list covers no point of a non-empty grid, a
/// refused install leaves the fold uninstalled, installing charges the list, and a constant fold
/// refuses one.
#[test]
fn a_point_parameter_list_installs_only_at_its_grid_length() {
    let window = RangeWindow {
        range_ms: 120_000,
        offset_ms: 0,
        anchor_ms: Some(60_000),
        modifier: None,
    };
    let mut evaluator = RangeEvaluator::try_new_parameterized(
        &raw_schema(1),
        grid(0, 30_000, 4),
        window,
        RangeFunction::QuantileOverTime(0.5),
    )
    .unwrap();
    let error = evaluator
        .set_point_parameters(Vec::new())
        .expect_err("an empty list installed on a grid of four points");
    assert!(
        error
            .to_string()
            .contains("covers 0 point(s) of a grid of 4"),
        "the empty list was refused for another reason: {error}"
    );
    let error = evaluator
        .push(&chunk(&[(0, vec![Some(1.0)])], 1, 0, true))
        .expect_err("a fold whose parameter was refused answered a point");
    assert!(
        error.to_string().contains("before one was installed"),
        "the fold was refused for another reason: {error}"
    );

    let mut values = Vec::with_capacity(4);
    values.extend([Some(0.0), Some(0.5), Some(1.0), None]);
    let expected = values.capacity() * std::mem::size_of::<Option<f64>>();
    let uninstalled = evaluator.retained_bytes();
    evaluator.set_point_parameters(values).unwrap();
    assert_eq!(
        expected,
        evaluator.retained_bytes().saturating_sub(uninstalled),
        "installing a parameter list keeps its bytes out of the estimate"
    );

    let mut constant = RangeEvaluator::try_new(
        &raw_schema(1),
        grid(0, 30_000, 4),
        window,
        RangeFunction::QuantileOverTime(0.5),
    )
    .unwrap();
    let error = constant
        .set_point_parameters(vec![Some(0.5); 4])
        .expect_err("a constant fold took a per-point parameter");
    assert!(
        error.to_string().contains("reads no per-point parameter"),
        "the constant fold was refused for another reason: {error}"
    );
    let rows = [(0, vec![Some(1.0)]), (30_000, vec![Some(3.0)])];
    let chunks = collect_chunks(&mut constant, &[chunk(&rows, 1, 0, true)]);
    assert!(
        fold_chunks(&chunks, constant.output_schema()).is_some(),
        "a constant fold with no parameters answered nothing"
    );
    constant.finish().unwrap();
}

/// Fields of one run stay row-aligned: a field missing where another holds a value keeps a null.
#[test]
fn a_run_keeps_its_fields_aligned_and_nulls_only_the_missing_one() {
    let mut evaluator = probe_evaluator(2, grid(0, 1, 6), one_ms());
    let rows = [
        (0, vec![Some(1.0), None]),
        (1, vec![None, Some(2.0)]),
        (2, vec![Some(3.0), Some(4.0)]),
    ];
    let chunks = collect_chunks(&mut evaluator, &[chunk(&rows, 2, 0, true)]);

    assert_eq!(
        chunk_ranges(&chunks),
        vec![(0, 3)],
        "three positions, one run"
    );
    let series = &chunks[0].series;
    let observed: Vec<Vec<bool>> = (0..3)
        .map(|row| {
            series
                .fields
                .iter()
                .map(|field| !matches!(field.sample(row), SampleRef::Missing))
                .collect()
        })
        .collect();
    assert_eq!(
        observed,
        vec![vec![true, false], vec![false, true], vec![true, true]],
        "both fields carry a row at every position of the run"
    );
    assert!(chunks[0].is_last);
    evaluator.finish().unwrap();
}

#[test]
fn rejects_invalid_parameters() {
    let zero_range = RangeWindow {
        range_ms: 0,
        offset_ms: 0,
        anchor_ms: None,
        modifier: None,
    };
    assert!(matches!(
        RangeEvaluator::try_new(
            &raw_schema(1),
            grid(0, 10, 4),
            zero_range,
            RangeFunction::Rate
        ),
        Err(DataFusionError::Plan(_))
    ));

    let far_offset = RangeWindow {
        range_ms: 10,
        offset_ms: i64::MAX - 20,
        anchor_ms: None,
        modifier: None,
    };
    assert!(
        RangeEvaluator::try_new(
            &raw_schema(1),
            grid(0, 10, 4),
            far_offset,
            RangeFunction::PredictLinear(0.0)
        )
        .is_ok(),
        "a predict_linear horizon past i64 is read widened, not refused"
    );

    let unrepresentable_anchor = RangeWindow {
        range_ms: 10,
        offset_ms: 1,
        anchor_ms: Some(i64::MIN),
        modifier: None,
    };
    assert!(matches!(
        RangeEvaluator::try_new(
            &raw_schema(1),
            grid(0, 10, 4),
            unrepresentable_anchor,
            RangeFunction::Rate
        ),
        Err(DataFusionError::Plan(_))
    ));
}

fn execution_error<T: std::fmt::Debug>(result: Result<T, DataFusionError>) {
    assert!(
        matches!(result, Err(DataFusionError::Execution(_))),
        "{result:?}"
    );
}

#[test]
fn rejects_invalid_chunk_sequences() {
    let window = RangeWindow {
        range_ms: 10,
        offset_ms: 0,
        anchor_ms: None,
        modifier: None,
    };
    let new = || probe_evaluator(1, grid(0, 10, 4), window);
    let row = |timestamp| (timestamp, vec![Some(1.0)]);

    let mut unlabeled = chunk(&[row(1)], 1, 0, true);
    unlabeled.metric = None;
    execution_error(new().push(&unlabeled));

    let mut evaluator = new();
    evaluator.push(&chunk(&[row(1)], 1, 0, false)).unwrap();
    execution_error(evaluator.push(&chunk(&[row(2)], 1, 1, true)));

    let mut evaluator = new();
    evaluator.push(&chunk(&[row(1)], 1, 0, false)).unwrap();
    let mut relabeled = chunk(&[row(2)], 1, 0, true);
    relabeled.metric = Some(metric(1));
    execution_error(evaluator.push(&relabeled));

    let mut evaluator = new();
    evaluator.push(&chunk(&[row(5)], 1, 0, false)).unwrap();
    execution_error(evaluator.push(&chunk(&[row(5)], 1, 0, true)));

    let mut evaluator = new();
    let mut extra_field = chunk(&[row(1)], 1, 0, true);
    extra_field.fields = chunk(&[(1, vec![Some(1.0), Some(2.0)])], 2, 0, true).fields;
    execution_error(evaluator.push(&extra_field));

    let mut evaluator = new();
    evaluator.push(&chunk(&[row(1)], 1, 0, false)).unwrap();
    execution_error(evaluator.finish());
}

#[test]
fn offset_overflow_fails_unless_the_sample_is_stale() {
    let window = RangeWindow {
        range_ms: 10,
        offset_ms: 10,
        anchor_ms: None,
        modifier: None,
    };
    let late = i64::MAX - 5;
    let mut evaluator = probe_evaluator(1, grid(0, 10, 4), window);
    execution_error(evaluator.push(&chunk(&[(late, vec![Some(1.0)])], 1, 0, true)));
    let scratch = evaluator.bulk_scratch.as_ref().unwrap();
    assert!(expected_scratch_account(scratch) > 0);
    assert_eq!(
        evaluator.account.requested(),
        expected_evaluator_account(&evaluator)
    );
    let allocator = evaluator.account.clone();
    drop(evaluator);
    assert_eq!(allocator.requested(), 0);

    let mut evaluator = probe_evaluator(1, grid(0, 10, 4), window);
    let rows = [(1, vec![Some(1.0)]), (late, vec![Some(stale())])];
    let series = evaluator.push(&chunk(&rows, 1, 0, true)).unwrap();
    assert!(series.is_some());
}

#[test]
fn bulk_scratch_charge_tracks_growth_reuse_and_drop() {
    let window = RangeWindow {
        range_ms: 100,
        offset_ms: 5,
        anchor_ms: None,
        modifier: None,
    };
    let mut evaluator = RangeEvaluator::try_new(
        &raw_schema(2),
        grid(15, 10, 3),
        window,
        RangeFunction::SumOverTime,
    )
    .unwrap();
    assert!(evaluator.bulk_scratch.is_none());
    let second_rows: Vec<Row> = (20..=31)
        .map(|ts| {
            let value = if ts == 21 { stale() } else { 2.0 };
            (ts, vec![Some(value), Some(20.0)])
        })
        .collect();
    let third_rows: Vec<Row> = (40..=51)
        .map(|ts| (ts, vec![Some(4.0), Some(40.0)]))
        .collect();
    let chunks = [
        chunk(
            &[
                (0, vec![Some(1.0), Some(10.0)]),
                (5, vec![Some(stale()), Some(20.0)]),
                (10, vec![Some(3.0), Some(30.0)]),
            ],
            2,
            0,
            false,
        ),
        chunk(&second_rows, 2, 0, false),
        chunk(&third_rows, 2, 0, true),
    ];

    let mut evaluated = Vec::new();
    evaluated.extend(evaluator.push(&chunks[0]).unwrap());
    let scratch = evaluator.bulk_scratch.as_ref().unwrap();
    let allocator = evaluator.account.clone();
    let first = expected_scratch_account(scratch);
    assert!(first > 0);
    assert_eq!(
        allocator.requested(),
        expected_evaluator_account(&evaluator)
    );

    evaluated.extend(evaluator.push(&chunks[1]).unwrap());
    let grown = expected_scratch_account(evaluator.bulk_scratch.as_ref().unwrap());
    assert!(grown > first);
    assert_eq!(
        allocator.requested(),
        expected_evaluator_account(&evaluator)
    );

    evaluated.extend(evaluator.push(&chunks[2]).unwrap());
    assert_eq!(
        expected_scratch_account(evaluator.bulk_scratch.as_ref().unwrap()),
        grown
    );
    assert_eq!(
        allocator.requested(),
        expected_evaluator_account(&evaluator)
    );

    let series = fold_chunks(&evaluated, evaluator.output_schema()).unwrap();
    let expected = vec![
        vec![Some(4.0), Some(40.0)],
        vec![Some(6.0), Some(60.0)],
        vec![Some(24.0), Some(240.0)],
    ];
    assert_series_eq(
        Some(&series),
        &expected,
        &output_metric(RangeFunction::SumOverTime, 0),
    );
    evaluator.finish().unwrap();
    assert_eq!(allocator.requested(), 0);
}

fn expected_evaluator_account(evaluator: &RangeEvaluator) -> usize {
    let fields = &evaluator.fields;
    let pending = &evaluator.pending;
    fields.capacity() * size_of::<FieldSamples>()
        + evaluator.row.capacity() * size_of::<Option<GridSample>>()
        + fields
            .iter()
            .map(|field| {
                field.timestamps.capacity() * size_of::<i64>()
                    + field
                        .windows
                        .as_ref()
                        .map_or(0, |v| v.capacity() * size_of::<i64>())
                    + field.values.capacity() * size_of::<f64>()
                    + field.histograms.capacity() * size_of::<(i64, FloatHistogram)>()
                    + field.resets.capacity() * size_of::<CounterReset>()
            })
            .sum::<usize>()
        + pending.indices.capacity() * size_of::<usize>()
        + pending.eval_ts.capacity() * size_of::<i64>()
        + pending.spans.capacity() * size_of::<TrackVec<Range<usize>>>()
        + pending
            .spans
            .iter()
            .map(|v| v.capacity() * size_of::<Range<usize>>())
            .sum::<usize>()
        + pending.columns.capacity() * size_of::<TrackVec<Option<f64>>>()
        + pending
            .columns
            .iter()
            .map(|v| v.capacity() * size_of::<Option<f64>>())
            .sum::<usize>()
        + pending.ends.capacity() * size_of::<usize>()
        + pending.positioned.capacity() * size_of::<bool>()
        + evaluator
            .bulk_scratch
            .as_ref()
            .map_or(0, expected_scratch_account)
}

fn expected_scratch_account(scratch: &super::BulkScratch) -> usize {
    scratch.timestamps.capacity() * size_of::<i64>()
        + scratch.windows.capacity() * size_of::<i64>()
        + scratch.columns.capacity() * size_of::<TrackVec<f64>>()
        + scratch
            .columns
            .iter()
            .map(|v| v.capacity() * size_of::<f64>())
            .sum::<usize>()
}

#[test]
fn evaluator_accounts_survive_thread_handoffs_errors_and_final_drop() {
    let window = RangeWindow {
        range_ms: 100,
        offset_ms: 5,
        anchor_ms: None,
        modifier: None,
    };
    let mut evaluator = probe_evaluator(1, grid(0, 10, 4), window);
    let account = evaluator.account.clone();
    evaluator
        .push(&chunk(&[(1, vec![Some(1.0)])], 1, 0, false))
        .unwrap();

    let (sent, received) = std::sync::mpsc::channel();
    let (release, released) = std::sync::mpsc::channel();
    let worker = std::thread::spawn(move || {
        let before = evaluator.account.requested();
        let scratch_before = expected_scratch_account(evaluator.bulk_scratch.as_ref().unwrap());
        assert_eq!(before, expected_evaluator_account(&evaluator));
        assert!(before > 0 && scratch_before > 0);
        let mut evaluator = evaluator;
        let rows: Vec<_> = (2..=50).map(|ts| (ts, vec![Some(ts as f64)])).collect();
        evaluator.push(&chunk(&rows, 1, 0, false)).unwrap();
        assert!(sent.send((evaluator, before, scratch_before)).is_ok());
        released.recv().unwrap();
    });

    let (evaluator, before, scratch_before) = received.recv().unwrap();
    let after = account.requested();
    let scratch_after = expected_scratch_account(evaluator.bulk_scratch.as_ref().unwrap());
    assert!(after > before && scratch_after > scratch_before);
    assert_eq!(after, expected_evaluator_account(&evaluator));
    release.send(()).unwrap();
    worker.join().unwrap();

    let (sent, received) = std::sync::mpsc::channel();
    let (release, released) = std::sync::mpsc::channel();
    let worker = std::thread::spawn(move || {
        let mut evaluator = evaluator;
        assert_eq!(evaluator.account.requested(), after);
        assert_eq!(
            expected_scratch_account(evaluator.bulk_scratch.as_ref().unwrap()),
            scratch_after
        );
        let rows: Vec<_> = (1..=200)
            .map(|delta| (i64::MAX - delta, vec![Some(3.0)]))
            .rev()
            .collect();
        assert!(evaluator.push(&chunk(&rows, 1, 0, true)).is_err());
        assert!(sent.send(evaluator).is_ok());
        released.recv().unwrap();
    });
    let evaluator = received.recv().unwrap();
    assert!(expected_scratch_account(evaluator.bulk_scratch.as_ref().unwrap()) > scratch_after);
    let after_error = account.requested();
    assert!(after_error > after);
    assert_eq!(after_error, expected_evaluator_account(&evaluator));
    release.send(()).unwrap();
    worker.join().unwrap();
    std::thread::spawn(move || drop(evaluator)).join().unwrap();
    assert_eq!(account.requested(), 0);
}

#[test]
fn evaluated_series_push_publishes_before_handoff() {
    let input_grid = grid(0, 10, 3);
    let input = SeriesSchema {
        fields: raw_schema(1).fields,
        eval_grid: Some(input_grid.clone()),
    };
    let window = RangeWindow {
        range_ms: 100,
        offset_ms: 0,
        anchor_ms: None,
        modifier: None,
    };
    let mut evaluator = RangeEvaluator::try_new(
        &input,
        input_grid.clone(),
        window,
        RangeFunction::SumOverTime,
    )
    .unwrap();
    let time = GridRange::try_new(input_grid, 0, 3).unwrap();
    let fields = SeriesFields::try_from_vec(vec![Samples::from_float(Float64Array::from(vec![
        1.0, 2.0, 3.0,
    ]))])
    .unwrap();
    let series = Series::try_new(&input, metric(0), TimeAxis::Grid(time), fields).unwrap();
    evaluator.push_series(&series, false).unwrap();
    let account = evaluator.account.clone();
    std::thread::spawn(move || {
        assert_eq!(
            evaluator.account.requested(),
            expected_evaluator_account(&evaluator)
        );
        drop(evaluator);
    })
    .join()
    .unwrap();
    assert_eq!(account.requested(), 0);
}

#[test]
fn evaluator_error_publishes_growth_before_handoff() {
    let mut evaluator = probe_evaluator(
        1,
        grid(0, 10, 2),
        RangeWindow {
            range_ms: 10,
            offset_ms: 5,
            anchor_ms: None,
            modifier: None,
        },
    );
    assert!(
        evaluator
            .push(&chunk(&[(i64::MAX - 1, vec![Some(1.0)])], 1, 0, true))
            .is_err()
    );
    let account = evaluator.account.clone();
    std::thread::spawn(move || {
        assert_eq!(
            evaluator.account.requested(),
            expected_evaluator_account(&evaluator)
        );
        let scratch = evaluator.bulk_scratch.as_ref().unwrap();
        assert!(expected_scratch_account(scratch) > 0);
        drop(evaluator);
    })
    .join()
    .unwrap();
    assert_eq!(account.requested(), 0);
}

#[test]
fn evaluator_constructor_publishes_before_a_thread_handoff() {
    let fields = 4;
    let evaluator = probe_evaluator(
        fields,
        grid(0, 10, 2),
        RangeWindow {
            range_ms: 10,
            offset_ms: 0,
            anchor_ms: None,
            modifier: None,
        },
    );
    assert_eq!(evaluator.fields.capacity(), fields);
    assert_eq!(evaluator.row.capacity(), fields);
    assert_eq!(evaluator.pending.spans.capacity(), fields);
    assert_eq!(evaluator.pending.columns.capacity(), fields);
    assert_eq!(evaluator.pending.ends.capacity(), fields);
    assert_eq!(evaluator.pending.positioned.capacity(), fields);
    assert_eq!(evaluator.pending.spans.len(), fields);
    assert_eq!(evaluator.pending.columns.len(), fields);
    assert_eq!(evaluator.pending.indices.capacity(), 0);
    assert_eq!(evaluator.pending.eval_ts.capacity(), 0);
    assert_eq!(evaluator.pending.ends.as_slice(), &[0; 4]);
    assert_eq!(evaluator.pending.positioned.as_slice(), &[false; 4]);
    assert!(evaluator.row.is_empty());
    for field in &evaluator.fields {
        assert_eq!(field.timestamps.capacity(), 0);
        assert_eq!(field.values.capacity(), 0);
        assert_eq!(field.histograms.capacity(), 0);
        assert_eq!(field.resets.capacity(), 0);
    }
    assert!(
        evaluator
            .pending
            .spans
            .iter()
            .all(|v| v.is_empty() && v.capacity() == 0)
    );
    assert!(
        evaluator
            .pending
            .columns
            .iter()
            .all(|v| v.is_empty() && v.capacity() == 0)
    );
    let account = evaluator.account.clone();
    std::thread::spawn(move || {
        assert_eq!(
            evaluator.account.requested(),
            expected_evaluator_account(&evaluator)
        );
        assert!(evaluator.account.requested() > 0);
        drop(evaluator);
    })
    .join()
    .unwrap();
    assert_eq!(account.requested(), 0);
}

#[test]
fn a_fast_bulk_chunk_never_builds_the_bulk_scratch() {
    let window = RangeWindow {
        range_ms: 10,
        offset_ms: 0,
        anchor_ms: None,
        modifier: None,
    };
    let mut evaluator = probe_evaluator(1, grid(0, 10, 2), window);
    evaluator
        .push(&chunk(&[(1, vec![Some(1.0)])], 1, 0, true))
        .unwrap();
    assert!(evaluator.bulk_scratch.is_none());
}

#[test]
fn histogram_samples_need_a_function_and_drop_stale_markers() {
    let empty = BucketSideView {
        span_offsets: &[],
        span_lengths: &[],
        buckets: &[],
    };
    let mut builder = HistogramBatchBuilder::new();
    for sum in [1.0, stale()] {
        builder
            .push(HistogramView {
                schema: 0,
                zero_threshold: 0.0,
                sum,
                count: 1.0,
                zero_count: 1.0,
                reset_hint: CounterResetHint::Unknown,
                start_timestamp: None,
                custom_values: &[],
                positive: empty,
                negative: empty,
            })
            .unwrap();
    }
    let histograms =
        Samples::try_from_histogram(UInt32Array::from(vec![0, 1]), builder.finish().unwrap())
            .unwrap();
    let mut piece = chunk(&[(1, vec![Some(1.0)]), (2, vec![Some(1.0)])], 1, 0, true);
    piece.fields = SeriesFields::one(histograms);

    let window = RangeWindow {
        range_ms: 10,
        offset_ms: 0,
        anchor_ms: None,
        modifier: None,
    };
    assert!(matches!(
        probe_evaluator(1, grid(0, 10, 4), window).push(&piece),
        Err(DataFusionError::NotImplemented(_))
    ));
    // A histogram whose sum is the stale marker ends the series like a stale float.
    let mut evaluator = RangeEvaluator::try_new(
        &raw_schema(1),
        grid(2, 10, 1),
        window,
        RangeFunction::CountOverTime,
    )
    .unwrap();
    let series = evaluator.push(&piece).unwrap().unwrap().series;
    assert!(matches!(
        series.fields.as_slice()[0].sample(0),
        SampleRef::Float(count) if count == 1.0
    ));
}

#[test]
fn retains_only_samples_later_windows_need() {
    let window = RangeWindow {
        range_ms: 50,
        offset_ms: 0,
        anchor_ms: None,
        modifier: None,
    };
    let mut evaluator = probe_evaluator(1, grid(0, 10, 1_000), window);
    let rows: Vec<Row> = (0..10_000).map(|i| (i, vec![Some(1.0)])).collect();
    for (index, piece) in rows.chunks(100).enumerate() {
        evaluator
            .push(&chunk(piece, 1, 0, (index + 1) * 100 == rows.len()))
            .unwrap();
        // At most one window plus one grid step of samples survives each chunk.
        assert!(evaluator.fields[0].timestamps.len() <= 60);
    }
}

#[test]
fn bulk_reset_index_matches_scalar_across_chunks_and_float_edge_cases() {
    for len in [63, 64, 65, 66, 154, 611] {
        let timestamps: Vec<_> = (0..len as i64).collect();
        for (period, edges) in [(4, false), (113, false), (113, true)] {
            let values: Vec<_> = (0..len)
                .map(|i| match (edges, i % 23) {
                    (true, 0) => f64::NAN,
                    (true, 1) => f64::INFINITY,
                    (true, 2) => -0.0,
                    (true, 3) => f64::NEG_INFINITY,
                    _ => (i % period) as f64,
                })
                .collect();
            let account = MemoryAccount::default();
            let allocator = account.allocator();
            let mut scalar = FieldSamples::new(true, allocator);
            let mut bulk = FieldSamples::new(true, allocator);
            for field in [&mut scalar, &mut bulk] {
                field.base = 700;
                field.push(-1, None, 90.0);
            }
            for (&timestamp, &value) in timestamps.iter().zip(&values) {
                scalar.push(timestamp, None, value);
            }
            for split in [0, 1, len / 2, len] {
                let (earlier, later) = timestamps.split_at(split);
                let (first, second) = values.split_at(split);
                bulk.timestamps.truncate(1);
                bulk.values.truncate(1);
                bulk.resets.clear();
                bulk.push_bulk(earlier, None, first);
                bulk.push_bulk(later, None, second);
                assert!(
                    bulk.resets
                        .iter()
                        .map(|r| (r.position, r.previous_value.to_bits()))
                        .eq(scalar
                            .resets
                            .iter()
                            .map(|r| (r.position, r.previous_value.to_bits()))),
                    "len={len}, period={period}, edges={edges}, split={split}"
                );
            }
        }
    }
}

/// Resets are released with the samples they reach back to.
#[test]
fn reset_index_is_released_with_the_samples_it_reaches_back_to() {
    let window = RangeWindow {
        range_ms: 50,
        offset_ms: 0,
        anchor_ms: None,
        modifier: None,
    };
    let mut evaluator = probe_evaluator(1, grid(0, 10, 1_000), window);
    // A sawtooth that resets every 10 samples.
    let rows: Vec<Row> = (0..10_000)
        .map(|i| (i, vec![Some((i % 10) as f64)]))
        .collect();
    for (index, piece) in rows.chunks(100).enumerate() {
        evaluator
            .push(&chunk(piece, 1, 0, (index + 1) * 100 == rows.len()))
            .unwrap();
        assert!(
            evaluator.fields[0].resets.len() <= 6,
            "{} resets after {} chunks: the index kept history no window can reach",
            evaluator.fields[0].resets.len(),
            index + 1
        );
    }
}

/// Pins each reset-index rule point by point: a reset as the first sample of a later chunk, a
/// predecessor exactly on a window's left edge (not counted), and a reset entering a window whole.
#[test]
fn counter_resets_follow_the_window_and_survive_chunking() {
    // A counter that drops at index 3 (20 -> 5) and again at index 6 (25 -> 7), one sample per
    // 10 s.
    let counter = [0.0, 10.0, 20.0, 5.0, 15.0, 25.0, 7.0, 17.0, 27.0, 37.0];
    // A field that only rises, so its windows never correct anything.
    let rising = [0.0, 10.0, 20.0, 30.0, 40.0, 50.0, 60.0, 70.0, 80.0, 90.0];
    let rows: Vec<Row> = (0..10)
        .map(|index| {
            (
                index as i64 * 10_000,
                vec![Some(counter[index]), Some(rising[index])],
            )
        })
        .collect();
    let grid = grid(30_000, 10_000, 4);
    let window = RangeWindow {
        range_ms: 20_000,
        offset_ms: 0,
        anchor_ms: None,
        modifier: None,
    };
    // Every chunk starts on a sample an earlier window corrected, so the index has to reach
    // across the chunk boundary.
    let pieces = [(0, 3), (3, 6), (6, 10)];

    let recorded = Arc::new(Mutex::new(Vec::new()));
    let mut evaluator = {
        let sink = recorded.clone();
        let record = move |window: FloatWindow<'_>| {
            sink.lock().unwrap().push((
                window.timestamps.to_vec(),
                window
                    .counter_resets
                    .iter()
                    .map(|reset| reset.previous_value)
                    .collect::<Vec<_>>(),
            ));
            Some(window.values[0])
        };
        let mut evaluator = RangeEvaluator::with_kernel(
            &raw_schema(2),
            grid.clone(),
            window,
            Box::new(record),
            true,
            true,
        )
        .unwrap();
        for (start, end) in pieces {
            let last = end == rows.len();
            if let Some(handed) = evaluator
                .push(&chunk(&rows[start..end], 2, 0, last))
                .unwrap()
            {
                assert_eq!(
                    handed.is_last, last,
                    "only the last chunk closes the series"
                );
            }
        }
        evaluator
    };

    // Windows (10 s, 30 s], (20 s, 40 s], (30 s, 50 s] and (40 s, 60 s].
    // The first holds 20 and 5 (reset at index 3). The second's left edge is the sample before
    // that reset, so it does not count there. The fourth holds 25 and 7 (reset at index 6).
    let expected = [
        (vec![20_000, 30_000], vec![20.0], vec![]),
        (vec![30_000, 40_000], vec![], vec![]),
        (vec![40_000, 50_000], vec![], vec![]),
        (vec![50_000, 60_000], vec![25.0], vec![]),
    ];
    let first = recorded.lock().unwrap().clone();
    assert_eq!(first.len(), 8, "four grid points, two fields");
    for (index, (pair, (timestamps, counter_resets, rising_resets))) in
        first.chunks(2).zip(expected.iter().cloned()).enumerate()
    {
        assert_eq!(
            pair[0],
            (timestamps.clone(), counter_resets),
            "field 0 at grid point {index}"
        );
        assert_eq!(
            pair[1],
            (timestamps, rising_resets),
            "field 1 at grid point {index}"
        );
    }

    // A second series through the same evaluator must report the same: no state may leak.
    recorded.lock().unwrap().clear();
    for (start, end) in pieces {
        let closed = end == rows.len();
        if let Some(chunk) = evaluator
            .push(&chunk(&rows[start..end], 2, 1, closed))
            .unwrap()
        {
            assert_eq!(
                chunk.is_last, closed,
                "only the last chunk closes the series"
            );
        }
    }
    assert_eq!(*recorded.lock().unwrap(), recorded_of(&expected));
    evaluator.finish().unwrap();
}

/// The per-call recordings `counter_resets_follow_the_window_and_survive_chunking` expects, in
/// kernel-call order: field 0 then field 1 for each grid point.
fn recorded_of(expected: &[(Vec<i64>, Vec<f64>, Vec<f64>)]) -> Vec<(Vec<i64>, Vec<f64>)> {
    expected
        .iter()
        .flat_map(|(timestamps, counter, rising)| {
            [
                (timestamps.clone(), counter.clone()),
                (timestamps.clone(), rising.clone()),
            ]
        })
        .collect()
}

/// Missing samples change which neighbours a reset sits between, independently per field.
#[test]
fn nulls_change_the_reset_positions_of_each_field_independently() {
    let rows: Vec<Row> = vec![
        (0, vec![Some(0.0), Some(0.0)]),
        (10_000, vec![Some(20.0), Some(20.0)]),
        (20_000, vec![None, Some(15.0)]),
        (30_000, vec![Some(5.0), Some(5.0)]),
        (40_000, vec![Some(5.0), Some(5.0)]),
    ];
    let grid = grid(0, 10_000, 5);
    // Every window is wider than the series, so each grid point sees every sample up to it.
    let window = RangeWindow {
        range_ms: 100_000,
        offset_ms: 0,
        anchor_ms: None,
        modifier: None,
    };

    // One entry per kernel call, in field order within each grid point.
    let reported = Arc::new(Mutex::new(Vec::new()));
    {
        let sink = reported.clone();
        let record = move |window: FloatWindow<'_>| {
            sink.lock().unwrap().push(
                window
                    .counter_resets
                    .iter()
                    .map(|reset| reset.previous_value)
                    .collect::<Vec<_>>(),
            );
            Some(window.values[0])
        };
        let mut evaluator =
            RangeEvaluator::with_kernel(&raw_schema(2), grid, window, Box::new(record), true, true)
                .unwrap();
        for (start, end) in [(0, 2), (2, 5)] {
            evaluator
                .push(&chunk(&rows[start..end], 2, 0, end == rows.len()))
                .unwrap();
        }
        evaluator.finish().unwrap();
    }

    // Field 0 never sees the missing 15, so 20 is followed directly by 5 and it resets once.
    // Field 1 keeps the 15 and resets twice: 20 -> 15 and 15 -> 5.
    let reported = reported.lock().unwrap().clone();
    assert_eq!(reported.len(), 10, "five grid points, two fields");
    let expected = [
        (vec![], vec![]),
        (vec![], vec![]),
        (vec![], vec![20.0]),
        (vec![20.0], vec![20.0, 15.0]),
        (vec![20.0], vec![20.0, 15.0]),
    ];
    for (index, (pair, (field0, field1))) in reported.chunks(2).zip(expected).enumerate() {
        assert_eq!(pair[0], field0, "field 0 at grid point {index}");
        assert_eq!(pair[1], field1, "field 1 at grid point {index}");
    }
}

/// A random evaluated series on `grid`, with holes; values may carry the stale bit pattern, which
/// computed input keeps as an ordinary NaN.
fn random_evaluated(
    rng: &mut StdRng,
    grid: &Arc<EvalGrid>,
    fields: usize,
    host: u64,
) -> (Option<Series>, Vec<Row>) {
    let mut dense = random_dense(rng, grid.spec().len as usize, fields);
    for value in dense.iter_mut().flatten().flatten() {
        if rng.random_bool(0.05) {
            *value = stale();
        }
    }
    let schema = Arc::new(SeriesSchema {
        fields: raw_schema(fields).fields,
        eval_grid: Some(grid.clone()),
    });
    let mut builder = GridSeriesBuilder::try_new(schema).unwrap();
    for (index, row) in dense.iter().enumerate() {
        builder.push(index, row).unwrap();
    }
    let rows = grid
        .timestamps()
        .unwrap()
        .iter()
        .zip(&dense)
        .filter(|(_, row)| row.iter().any(Option::is_some))
        .map(|(timestamp, row)| (*timestamp, row.clone()))
        .collect();
    (builder.finish(metric(host)).unwrap(), rows)
}

/// The rows `offset..offset + len` of `series` as a series of its own, on the same axis.
fn rows_of(schema: &Arc<SeriesSchema>, series: &Series, offset: usize, len: usize) -> Series {
    let fields = series
        .fields
        .iter()
        .map(|field| {
            field
                .slice(offset, len)
                .expect("the rows lie inside the field")
        })
        .collect::<Vec<_>>();
    Series::try_new(
        schema,
        series.metric.clone(),
        series
            .time
            .slice(offset, len)
            .expect("the rows lie inside the axis"),
        SeriesFields::try_from_vec(fields).expect("one field per schema field"),
    )
    .expect("the slice matches the schema")
}

/// Delivers one evaluated series the way a stream does -- a prefix now, the closing rows later --
/// and drains the chunks after each delivery.
fn deliver_as_a_stream(
    evaluator: &mut RangeEvaluator,
    schema: &Arc<SeriesSchema>,
    series: &Series,
    rng: &mut StdRng,
) -> Vec<EvaluatedChunk> {
    let len = series.time.len();
    let cut = if len < 2 {
        len
    } else {
        rng.random_range(1..len)
    };
    let mut chunks = Vec::new();
    if cut == len {
        if let Some(chunk) = evaluator.push_series(series, true).unwrap() {
            chunks.push(chunk);
        }
        return chunks;
    }
    if let Some(chunk) = evaluator
        .push_series(&rows_of(schema, series, 0, cut), false)
        .unwrap()
    {
        chunks.push(chunk);
    }
    if let Some(chunk) = evaluator
        .push_series(&rows_of(schema, series, cut, len - cut), true)
        .unwrap()
    {
        chunks.push(chunk);
    }
    chunks
}

#[test]
fn subquery_series_match_references() {
    for seed in 0..300 {
        let mut rng = StdRng::seed_from_u64(seed);
        let fields = rng.random_range(1..=3);
        let (outer, window) = random_window(&mut rng);
        let step = rng.random_range(1..4_000);
        let inner = subquery_grid(outer.spec(), window, step).unwrap();
        if inner.len == 0 {
            continue;
        }
        let inner = Arc::new(EvalGrid::try_new(inner).unwrap());
        let schema = Arc::new(SeriesSchema {
            fields: raw_schema(fields).fields,
            eval_grid: Some(inner.clone()),
        });
        let (series, rows) = random_evaluated(&mut rng, &inner, fields, seed);
        // Every row of this draw holds no value, so there is no input series to deliver.
        let Some(series) = series else {
            continue;
        };
        let mut probe = RangeEvaluator::with_kernel(
            &schema,
            outer.clone(),
            window,
            Box::new(probe),
            true,
            true,
        )
        .unwrap();
        let expected = reference(&rows, &outer, window, fields, false, true);
        let evaluated = deliver_as_a_stream(&mut probe, &schema, &series, &mut rng);
        assert!(evaluated.last().expect("the input closes").is_last);
        let result = fold_chunks(&evaluated, probe.output_schema());
        assert_series_eq(result.as_ref(), &expected, &metric(seed));
        for function in udf_functions() {
            let mut evaluator =
                RangeEvaluator::try_new(&schema, outer.clone(), window, function).unwrap();
            let expected = udf_reference(function, &rows, &outer, window, fields, false);
            let evaluated = deliver_as_a_stream(&mut evaluator, &schema, &series, &mut rng);
            let result = fold_chunks(&evaluated, evaluator.output_schema());
            assert_series_eq(result.as_ref(), &expected, &output_metric(function, seed));
        }
    }
}

#[test]
fn subquery_grid_covers_every_step_multiple_in_the_windows() {
    for seed in 0..2_000 {
        let mut rng = StdRng::seed_from_u64(seed);
        let (outer, window) = random_window(&mut rng);
        let spec = outer.spec();
        let step = rng.random_range(1..4_000);
        let fold = fold_offset(&outer, window);
        let last_eval = match window.anchor_ms {
            Some(_) => spec.start_ms,
            None => *outer.timestamps().unwrap().last().unwrap(),
        };
        let lower = spec.start_ms - fold - window.range_ms;
        let expected: Vec<i64> = ((lower.div_euclid(step) - 1) * step..=last_eval - fold)
            .step_by(step as usize)
            .filter(|point| *point > lower && point.rem_euclid(step) == 0)
            .collect();
        let derived = subquery_grid(spec, window, step).unwrap();
        let actual = if derived.len == 0 {
            Vec::new()
        } else {
            EvalGrid::try_new(derived)
                .unwrap()
                .timestamps()
                .unwrap()
                .to_vec()
        };
        assert_eq!(actual, expected, "seed {seed}");
    }
}

#[test]
fn rejects_input_of_the_other_kind() {
    let window = RangeWindow {
        range_ms: 10,
        offset_ms: 0,
        anchor_ms: None,
        modifier: None,
    };
    let evaluated = SeriesSchema {
        fields: raw_schema(1).fields,
        eval_grid: Some(grid(0, 10, 4)),
    };
    let mut evaluator =
        RangeEvaluator::try_new(&evaluated, grid(0, 10, 4), window, RangeFunction::Rate).unwrap();
    execution_error(evaluator.push(&chunk(&[(1, vec![Some(1.0)])], 1, 0, true)));

    let mut builder = GridSeriesBuilder::try_new(Arc::new(evaluated)).unwrap();
    builder.push(0, &[Some(1.0)]).unwrap();
    let series = builder
        .finish(metric(0))
        .unwrap()
        .expect("one contiguous run");
    execution_error(probe_evaluator(1, grid(0, 10, 4), window).push_series(&series, true));
}

/// The range function a golden fixture names, with its constant arguments.
fn range_function(name: &str, params: &[f64]) -> RangeFunction {
    match name {
        "quantile_over_time" => RangeFunction::QuantileOverTime(params[0]),
        "predict_linear" => RangeFunction::PredictLinear(params[0]),
        "double_exponential_smoothing" => RangeFunction::DoubleExponentialSmoothing {
            smoothing: params[0],
            trend: params[1],
        },
        other => RangeFunction::without_arguments(other)
            .unwrap_or_else(|| panic!("unknown function {other}")),
    }
}

/// Range functions evaluated by the Prometheus v3.15.0 engine over random single series; see
/// the header of `prometheus_cases.txt`.
#[test]
fn range_functions_match_prometheus() {
    let parse_points = |points: &str| -> Vec<(i64, f64)> {
        points
            .split_whitespace()
            .map(|point| {
                let (timestamp, bits) = point.split_once(':').unwrap();
                (
                    timestamp.parse().unwrap(),
                    f64::from_bits(u64::from_str_radix(bits, 16).unwrap()),
                )
            })
            .collect()
    };
    let mut checked = 0;
    let fixtures = [
        include_str!("prometheus_cases.txt"),
        include_str!("experimental_cases.txt"),
    ];
    for line in fixtures.iter().flat_map(|fixture| fixture.lines()) {
        if line.starts_with('#') {
            continue;
        }
        let mut parts = line.split(';');
        let header: Vec<_> = parts.next().unwrap().split_whitespace().collect();
        let samples = parse_points(parts.next().unwrap());
        let expected_points = parse_points(parts.next().unwrap());
        let params: Vec<f64> = match header[1] {
            "-" => Vec::new(),
            params => params.split(',').map(|p| p.parse().unwrap()).collect(),
        };
        let function = range_function(header[0], &params);
        let numbers: Vec<i64> = header[2..].iter().map(|n| n.parse().unwrap()).collect();
        let anchor_ms = numbers.get(5).copied();
        let [range_ms, offset_ms, start_ms, step_ms, points] = numbers[..5] else {
            panic!("bad header {line}");
        };
        let grid = grid(start_ms, step_ms, points as u64);
        let window = RangeWindow {
            range_ms,
            offset_ms,
            anchor_ms,
            modifier: None,
        };
        let mut expected = vec![vec![None]; points as usize];
        for (timestamp, value) in &expected_points {
            expected[((timestamp - start_ms) / step_ms) as usize][0] = Some(*value);
        }
        let rows: Vec<Row> = samples
            .iter()
            .map(|(timestamp, value)| (*timestamp, vec![Some(*value)]))
            .collect();
        let mut evaluator =
            RangeEvaluator::try_new(&raw_schema(1), grid, window, function).unwrap();
        let split = rows.len() / 2;
        let pieces = if split > 0 {
            vec![
                chunk(&rows[..split], 1, 0, false),
                chunk(&rows[split..], 1, 0, true),
            ]
        } else {
            vec![chunk(&rows, 1, 0, true)]
        };
        let chunks = collect_chunks(&mut evaluator, &pieces);
        let result = fold_chunks(&chunks, evaluator.output_schema());
        assert_series_eq_any_nan(
            result.as_ref(),
            &expected,
            &output_metric(function, 0),
            line,
        );
        checked += expected_points.len();
    }
    assert!(checked > 900, "{checked} points checked");
}

#[test]
fn rejects_double_exponential_smoothing_factors_outside_the_unit_interval() {
    let window = RangeWindow {
        range_ms: 10,
        offset_ms: 0,
        anchor_ms: None,
        modifier: None,
    };
    for (smoothing, trend) in [(0.0, 0.5), (1.0, 0.5), (0.5, 0.0), (0.5, 1.5)] {
        let evaluator = || {
            RangeEvaluator::try_new(
                &raw_schema(1),
                grid(0, 10, 4),
                window,
                RangeFunction::DoubleExponentialSmoothing { smoothing, trend },
            )
            .unwrap()
        };
        // Like Prometheus, only a window holding a sample checks the factors. The sample lies past
        // every window, so the result is missing everywhere rather than an error.
        let outside = chunk(&[(100, vec![Some(1.0)])], 1, 0, true);
        let closed = evaluator()
            .push(&outside)
            .unwrap()
            .expect("a series closes");
        assert!(all_missing(&closed.series));
        evaluator().finish().unwrap();
        let inside = chunk(&[(5, vec![Some(1.0)])], 1, 0, true);
        assert!(matches!(
            evaluator().push(&inside),
            Err(DataFusionError::Execution(_))
        ));
    }
}

/// Range functions drop the metric name and the other metadata labels, except
/// `last_over_time` and `first_over_time`, as Prometheus does.
#[test]
fn range_functions_drop_metadata_labels() {
    let labels = |names: &[&str]| -> Vec<Label> {
        names
            .iter()
            .map(|name| Label {
                name: Arc::from(*name),
                value: Arc::from("v"),
            })
            .collect()
    };
    let input = SeriesLabels::try_new(
        Some(Arc::from("m")),
        labels(&["__type__", "__unit__", "host"]),
    )
    .unwrap();
    let window = RangeWindow {
        range_ms: 10_000,
        offset_ms: 0,
        anchor_ms: None,
        modifier: None,
    };
    let rows: Vec<Row> = vec![(1_000, vec![Some(1.0)]), (2_000, vec![Some(2.0)])];
    let nameless = SeriesLabels::try_new(None, labels(&["host"])).unwrap();
    for (function, expected) in [
        (RangeFunction::Rate, nameless.clone()),
        (RangeFunction::MadOverTime, nameless.clone()),
        (RangeFunction::TsOfMinOverTime, nameless.clone()),
        (RangeFunction::TsOfMaxOverTime, nameless.clone()),
        (RangeFunction::TsOfFirstOverTime, nameless.clone()),
        (RangeFunction::TsOfLastOverTime, nameless),
        (RangeFunction::LastOverTime, input.clone()),
        (RangeFunction::FirstOverTime, input.clone()),
    ] {
        let mut chunk = chunk(&rows, 1, 0, true);
        chunk.metric = Some(input.clone());
        let mut evaluator =
            RangeEvaluator::try_new(&raw_schema(1), grid(2_000, 1_000, 1), window, function)
                .unwrap();
        let series = evaluator.push(&chunk).unwrap().unwrap().series;
        assert_eq!(series.metric, expected, "{function:?}");
    }
}

/// A leading NaN is replaced by the next sample in `ts_of_min/max_over_time`, so the timestamp
/// moves past it even though no comparison with NaN holds.
#[test]
fn ts_of_extremum_moves_past_a_leading_nan() {
    let window = RangeWindow {
        range_ms: 10_000,
        offset_ms: 0,
        anchor_ms: None,
        modifier: None,
    };
    let rows: Vec<Row> = [(1_000, f64::NAN), (2_000, 5.0), (3_000, 7.0)]
        .map(|(ts, value)| (ts, vec![Some(value)]))
        .to_vec();
    for (function, expected) in [
        (RangeFunction::TsOfMinOverTime, 2.0),
        (RangeFunction::TsOfMaxOverTime, 3.0),
    ] {
        let mut evaluator =
            RangeEvaluator::try_new(&raw_schema(1), grid(3_000, 1_000, 1), window, function)
                .unwrap();
        let series = evaluator
            .push(&chunk(&rows, 1, 0, true))
            .unwrap()
            .unwrap()
            .series;
        assert_series_eq(
            Some(&series),
            &vec![vec![Some(expected)]],
            &output_metric(function, 0),
        );
    }
}

/// Samples behind the next window are dropped while waiting for it, so a long gap between grid
/// points keeps at most one chunk.
#[test]
fn waiting_for_a_point_drops_samples_behind_its_window() {
    let window = RangeWindow {
        range_ms: 10,
        offset_ms: 0,
        anchor_ms: None,
        modifier: None,
    };
    let mut evaluator = probe_evaluator(1, grid(0, 100_000, 2), window);
    for chunk_index in 0..900 {
        let rows: Vec<Row> = (0..100)
            .map(|row| (1 + chunk_index * 100 + row, vec![Some(1.0)]))
            .collect();
        // The second point stays undecided until its window can be read, so a chunk here may
        // report progress on the first point but never on the second.
        if let Some(handed) = evaluator.push(&chunk(&rows, 1, 0, false)).unwrap() {
            assert!(!handed.is_last);
            assert!(chunk_run(&handed).start() + chunk_run(&handed).len() <= 1);
        }
        assert!(evaluator.fields[0].timestamps.len() <= 100);
    }
    let last = chunk(&[(100_000, vec![Some(1.0)])], 1, 0, true);
    let closed = evaluator.push(&last).unwrap().expect("a series closes");
    assert!(closed.is_last);
}

/// Prometheus 3.15 reports `ts_of_last_over_time` as the max of the last float timestamp and
/// a histogram timestamp that defaults to 0, so a window of negative timestamps reports 0;
/// `ts_of_first_over_time` takes the min and keeps them.
#[test]
fn ts_of_last_over_time_reports_zero_for_negative_timestamps() {
    let window = RangeWindow {
        range_ms: 2_000,
        offset_ms: 0,
        anchor_ms: None,
        modifier: None,
    };
    let rows: Vec<Row> = vec![(-1_000, vec![Some(7.0)])];
    for (function, expected) in [
        (RangeFunction::TsOfLastOverTime, 0.0),
        (RangeFunction::TsOfFirstOverTime, -1.0),
    ] {
        let mut evaluator =
            RangeEvaluator::try_new(&raw_schema(1), grid(0, 1_000, 1), window, function).unwrap();
        let series = evaluator
            .push(&chunk(&rows, 1, 0, true))
            .unwrap()
            .unwrap()
            .series;
        assert_series_eq(
            Some(&series),
            &vec![vec![Some(expected)]],
            &output_metric(function, 0),
        );
    }
}

/// `quantile_over_time` sorts the window as Go's `sort.Sort` does, so the zero a rank lands on,
/// and the sign of the result, match Prometheus over windows longer than its insertion sort.
#[test]
fn quantile_picks_the_signed_zero_go_picks() {
    let window = RangeWindow {
        range_ms: 20_000,
        offset_ms: 0,
        anchor_ms: None,
        modifier: None,
    };
    let (z, n) = (0.0, -0.0);
    let values = [
        z,
        n,
        n,
        z,
        1.0,
        n,
        z,
        z,
        n,
        f64::NAN,
        n,
        z,
        -1.0,
        z,
        n,
        n,
        z,
        2.0,
        n,
        z,
    ];
    let rows: Vec<Row> = values
        .iter()
        .enumerate()
        .map(|(i, &value)| (i as i64 * 1_000, vec![Some(value)]))
        .collect();
    // Go's `sort.Sort` on amd64 gives a negative quantile for q = k / 19 only at these k.
    let go_negative = |k: i32| matches!(k, 1 | 8 | 14);
    for k in 1..=19 {
        let mut evaluator = RangeEvaluator::try_new(
            &raw_schema(1),
            grid(19_000, 1_000, 1),
            window,
            RangeFunction::QuantileOverTime(f64::from(k) / 19.0),
        )
        .unwrap();
        let series = evaluator
            .push(&chunk(&rows, 1, 0, true))
            .unwrap()
            .unwrap()
            .series;
        let SampleRef::Float(value) = series.fields.as_slice()[0].sample(0) else {
            panic!("expected a float");
        };
        assert_eq!(value.is_sign_negative(), go_negative(k), "k = {k}: {value}");
    }
}

/// Samples past the last window are not retained, but a sample whose offset overflows still
/// fails the series.
#[test]
fn samples_after_the_last_window_are_validated_but_not_retained() {
    let window = RangeWindow {
        range_ms: 10,
        offset_ms: 0,
        anchor_ms: None,
        modifier: None,
    };
    let mut evaluator = probe_evaluator(1, grid(0, 10, 2), window);
    for chunk_index in 0..900 {
        let rows: Vec<Row> = (0..100)
            .map(|row| (1 + chunk_index * 100 + row, vec![Some(1.0)]))
            .collect();
        evaluator.push(&chunk(&rows, 1, 0, false)).unwrap();
        assert!(evaluator.fields[0].timestamps.len() <= 100);
    }

    let window = RangeWindow {
        range_ms: 10,
        offset_ms: 10,
        anchor_ms: None,
        modifier: None,
    };
    let late = i64::MAX - 5;
    let mut evaluator = probe_evaluator(1, grid(0, 10, 4), window);
    evaluator
        .push(&chunk(
            &[(15, vec![Some(1.0)]), (20, vec![Some(1.0)])],
            1,
            0,
            false,
        ))
        .unwrap();
    assert!(matches!(
        evaluator.push(&chunk(&[(late, vec![Some(1.0)])], 1, 0, true)),
        Err(DataFusionError::Execution(_))
    ));
}

/// An anchored `predict_linear` regresses the one anchored window around each grid point, as
/// Prometheus does with `enh.Ts`; over `y = t` that predicts `T` whatever the offset.
#[test]
fn anchored_predict_linear_regresses_around_each_point() {
    let rows: Vec<Row> = (0..=60)
        .step_by(5)
        .map(|ts| (ts, vec![Some(ts as f64)]))
        .collect();
    for offset_ms in [0, 10] {
        let window = RangeWindow {
            range_ms: 30,
            offset_ms,
            anchor_ms: Some(50),
            modifier: None,
        };
        let mut evaluator = RangeEvaluator::try_new(
            &raw_schema(1),
            grid(100, 10, 3),
            window,
            RangeFunction::PredictLinear(0.0),
        )
        .unwrap();
        let series = evaluator
            .push(&chunk(&rows, 1, 0, true))
            .unwrap()
            .unwrap()
            .series;
        let values: Vec<_> = (0..3)
            .map(|index| match series.fields.as_slice()[0].sample(index) {
                SampleRef::Float(value) => value,
                _ => panic!("expected a float"),
            })
            .collect();
        for (value, expected) in values.into_iter().zip([100.0, 110.0, 120.0]) {
            assert!(
                (value - expected).abs() < 1e-9,
                "offset {offset_ms}: {value}"
            );
        }
    }
}

#[test]
fn rejects_a_subquery_grid_longer_than_u64() {
    let outer = GridSpec::try_new(i64::MIN, i64::MAX, 3).unwrap();
    let window = RangeWindow {
        range_ms: 7,
        offset_ms: -6,
        anchor_ms: None,
        modifier: None,
    };
    assert!(matches!(
        subquery_grid(outer, window, 1),
        Err(DataFusionError::Plan(_))
    ));
}

/// An anchored window that ends before the series starts skips past the one point it reads;
/// later chunks must not pile up either.
#[test]
fn anchored_window_before_the_series_retains_nothing() {
    let window = RangeWindow {
        range_ms: 10,
        offset_ms: 0,
        anchor_ms: Some(5),
        modifier: None,
    };
    let mut evaluator = probe_evaluator(1, grid(100, 10, 3), window);
    for chunk_index in 0..100 {
        let rows: Vec<Row> = (0..100)
            .map(|row| (50 + chunk_index * 100 + row, vec![Some(1.0)]))
            .collect();
        evaluator.push(&chunk(&rows, 1, 0, false)).unwrap();
        assert!(evaluator.fields[0].timestamps.len() <= 100);
    }
}

/// `absent_over_time(v[r])` is `absent` over the series of `present_over_time(v[r])`, with the
/// labels derived from the selector's matchers. Checked against 120 cases from the Prometheus
/// v3.15.0 engine (`absent_over_time_cases.txt`, promql-compat `cmd/narthex-golden-vector
/// -absent-over-time`); samples sit on grid points.
#[test]
fn absent_over_time_is_absent_over_present_over_time() {
    let text = include_str!("absent_over_time_cases.txt");
    let mut checked = 0;
    for case in blocks(text) {
        assert!(case.error.is_none(), "{}: expects no errors", case.header);
        let spec: Vec<&str> = case.header.split_whitespace().collect();
        let range_ms: i64 = spec[1].parse().unwrap();
        let matchers: Vec<LabelMatcher> = spec[2]
            .split(',')
            .filter(|matcher| *matcher != "-")
            .map(|matcher| {
                let (name, op, value) = match matcher.split_once("!=") {
                    Some((name, value)) => (name, MatchOp::NotEqual, value),
                    None => {
                        let (name, value) = matcher.split_once('=').unwrap();
                        (name, MatchOp::Equal, value)
                    }
                };
                let value = value.trim_matches('"');
                LabelMatcher {
                    name: Arc::from(name),
                    op,
                    value: Arc::from(value),
                    matches_empty: (op == MatchOp::Equal) == value.is_empty(),
                }
            })
            .collect();
        let grid_spec = case.grid;
        let grid = grid(grid_spec.start_ms, grid_spec.step_ms, grid_spec.len);
        let window = RangeWindow {
            range_ms,
            offset_ms: 0,
            anchor_ms: None,
            modifier: None,
        };
        let mut present = Vec::new();
        let mut expected = None;
        for (host, line) in case.lines.iter().enumerate() {
            let points = line.float_points();
            if line.kind == "result" {
                let mut dense = vec![vec![None]; grid_spec.len as usize];
                for (index, bits) in points {
                    dense[index][0] = Some(f64::from_bits(bits));
                }
                expected = Some((dense, metric_of(&line.labels(','))));
                continue;
            }
            let labels = line.label_text;
            let points: Vec<(i64, f64)> = points
                .into_iter()
                .map(|(index, bits)| {
                    let ts = grid_spec.start_ms + index as i64 * grid_spec.step_ms;
                    (ts, f64::from_bits(bits))
                })
                .collect();
            let selected = matchers.iter().all(|matcher| {
                let value = labels
                    .split(',')
                    .find_map(|pair| pair.strip_prefix(&format!("{}=", matcher.name)))
                    .unwrap_or("");
                (value == &*matcher.value) == (matcher.op == MatchOp::Equal)
            });
            if !selected || points.is_empty() {
                continue;
            }
            let rows: Vec<Row> = points
                .into_iter()
                .map(|(ts, value)| (ts, vec![Some(value)]))
                .collect();
            let mut evaluator = RangeEvaluator::try_new(
                &raw_schema(1),
                grid.clone(),
                window,
                RangeFunction::PresentOverTime,
            )
            .unwrap();
            let input = chunk(&rows, 1, host as u64, true);
            let chunks = collect_chunks(&mut evaluator, std::slice::from_ref(&input));
            let folded =
                fold_chunks(&chunks, evaluator.output_schema()).expect("every input series closes");
            present.push(folded);
        }
        let schema = SeriesSchema {
            fields: raw_schema(1).fields,
            eval_grid: Some(grid.clone()),
        };
        let actual = absent(&schema, &present, absent_labels(&matchers).unwrap()).unwrap();
        let (expected, labels) = expected.unwrap_or_else(|| {
            let none = SeriesLabels::try_new(None, Vec::new()).unwrap();
            (vec![vec![None]; grid_spec.len as usize], none)
        });
        // `absent` over single-field inputs writes a value at every point where it is absent, so
        // the one series, expanded over the grid, gives the dense expectation.
        assert_pieces_eq(actual.as_slice(), &expected, &labels);
        checked += 1;
    }
    assert_eq!(checked, 120);
}

/// One series of a golden case as raw chunks of float and histogram samples: a single chunk, or
/// with `split` one chunk per sample.
fn mixed_chunks(case: &GoldenCase, index: usize, split: bool) -> Vec<RawSeriesChunk> {
    let (labels, floats) = &case.inputs[index];
    let texts = &case.histograms[index];
    let points: Vec<usize> = floats
        .keys()
        .chain(texts.keys())
        .copied()
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();
    let groups: Vec<&[usize]> = if split {
        points.chunks(1).collect()
    } else {
        vec![&points[..]]
    };
    let spec = case.grid.spec();
    let count = groups.len();
    groups
        .into_iter()
        .filter(|group| !group.is_empty())
        .enumerate()
        .map(|(position, group)| {
            let timestamps: Vec<i64> = group
                .iter()
                .map(|&point| spec.start_ms + point as i64 * spec.step_ms)
                .collect();
            let values: Float64Array = group
                .iter()
                .map(|point| floats.get(point).map(|bits| f64::from_bits(*bits)))
                .collect();
            let mut builder = HistogramBatchBuilder::new();
            let indices: UInt32Array = group
                .iter()
                .map(|point| {
                    let text = texts.get(point)?;
                    Some(builder.push(OwnedHistogram::parse(text).view()).unwrap())
                })
                .collect();
            let histograms = HistogramSamples::try_new(indices, builder.finish().unwrap()).unwrap();
            RawSeriesChunk::try_new(
                &raw_schema(1),
                Buffer::from((index as u64).to_le_bytes().to_vec()),
                Some(metric_of(labels)),
                RawTimestamps::try_new(ScalarBuffer::from(timestamps)).unwrap(),
                SeriesFields::try_from_vec(vec![
                    Samples::try_from_mixed(values, histograms).unwrap(),
                ])
                .unwrap(),
                position + 1 == count,
            )
            .unwrap()
        })
        .collect()
}

/// Range functions over series mixing floats and native histograms, evaluated by the Prometheus
/// v3.15.0 engine (`histogram_cases.txt`, promql-compat `cmd/narthex-golden-native -range`).
/// Values compare within the promql-compat tolerance; histograms bucket by bucket.
#[test]
fn histogram_range_functions_match_prometheus() {
    let (mut floats_checked, mut histograms_checked) = (0, 0);
    for case in golden_cases(include_str!("histogram_cases.txt")) {
        let name = case.spec[0].as_str();
        let function = range_function(name, &[0.5, 0.5]);
        let function = match function {
            RangeFunction::PredictLinear(_) => RangeFunction::PredictLinear(10.0),
            other => other,
        };
        let epsilon = match function {
            RangeFunction::Deriv
            | RangeFunction::PredictLinear(_)
            | RangeFunction::StddevOverTime
            | RangeFunction::StdvarOverTime => 1e-6,
            _ => 1e-10,
        };
        let window = RangeWindow {
            range_ms: case.spec[1].parse().unwrap(),
            offset_ms: case.spec[2].parse().unwrap(),
            anchor_ms: None,
            modifier: None,
        };
        // One chunk per sample also checks that histograms survive across chunks.
        for split in [false, true] {
            let mut actual = BTreeMap::new();
            for index in 0..case.inputs.len() {
                let mut evaluator =
                    RangeEvaluator::try_new(&raw_schema(1), case.grid.clone(), window, function)
                        .unwrap();
                let chunks = collect_chunks(&mut evaluator, &mixed_chunks(&case, index, split));
                if let Some(series) = fold_chunks(&chunks, evaluator.output_schema()) {
                    actual.insert(labels_of(&series.metric), series);
                }
            }
            let expected = case.outcome.as_ref().unwrap();
            let context = format!("{:?} split {split}", case.spec);
            assert_eq!(
                actual.keys().collect::<Vec<_>>(),
                expected.keys().collect::<Vec<_>>(),
                "{context}"
            );
            for (labels, series) in &actual {
                if series.time.grid().is_none() {
                    panic!("expected a grid series, got {:?}", series.time);
                }
                let floats = &expected[labels];
                let no_histograms = BTreeMap::new();
                let texts = case.result_histograms.get(labels).unwrap_or(&no_histograms);
                let mut points = 0;
                // The axis says where each row sits, so a result of several runs compares right.
                let mut cursor = series.fields.as_slice()[0].cursor();
                for (point, row) in series.time.positions() {
                    let sample = cursor.at(row);
                    match sample {
                        SampleRef::Missing => continue,
                        SampleRef::Float(value) => {
                            let want = f64::from_bits(floats[&point]);
                            assert!(
                                close(value, want, epsilon),
                                "{context} at {point}: {value} vs {want}"
                            );
                            floats_checked += 1;
                        }
                        SampleRef::Histogram(view) => {
                            let got = FloatHistogram::try_from_view(&view).unwrap();
                            let want = FloatHistogram::try_from_view(
                                &OwnedHistogram::parse(&texts[&point]).view(),
                            )
                            .unwrap();
                            assert_histogram_close(
                                &got,
                                &want,
                                epsilon,
                                &format!("{context} at {point}"),
                            );
                            histograms_checked += 1;
                        }
                    }
                    points += 1;
                }
                assert_eq!(points, floats.len() + texts.len(), "{context}");
            }
        }
    }
    assert!(
        floats_checked > 1_000 && histograms_checked > 500,
        "{floats_checked} floats, {histograms_checked} histograms"
    );
}

/// Prometheus clears explicit counter reset hints of subquery results, which describe the raw
/// neighbours of a sample: the same `CounterReset` histogram repeated at two evaluated points
/// is no reset.
#[test]
fn evaluated_histograms_drop_counter_reset_hints() {
    let inner = grid(0, 10, 2);
    let schema = Arc::new(SeriesSchema {
        fields: raw_schema(1).fields,
        eval_grid: Some(inner),
    });
    let reset = "0/0/0/4014000000000000/4014000000000000/1/0_1/4014000000000000///";
    let histograms = BTreeMap::from([(0, reset.to_string()), (1, reset.to_string())]);
    let labels = BTreeMap::from([("job".to_string(), "x".to_string())]);
    let series = mixed_series(&schema, &labels, &BTreeMap::new(), &histograms).unwrap();
    let window = RangeWindow {
        range_ms: 30,
        offset_ms: 0,
        anchor_ms: None,
        modifier: None,
    };
    let mut evaluator =
        RangeEvaluator::try_new(&schema, grid(10, 10, 1), window, RangeFunction::Resets).unwrap();
    let mut chunks = evaluate_series(&mut evaluator, &series);
    assert_eq!(chunks.len(), 1);
    let result = chunks.pop().unwrap().series;
    assert!(matches!(
        result.fields.as_slice()[0].sample(0),
        SampleRef::Float(resets) if resets == 0.0
    ));
}

/// A series of `grid` holding no position: the shape of an empty closing chunk.
fn empty_series(
    schema: &Arc<SeriesSchema>,
    grid: &Arc<EvalGrid>,
    metric: SeriesLabels,
    at: usize,
) -> Series {
    let fields = SeriesFields::try_from_vec(vec![Samples::from_float(Float64Array::from(Vec::<
        f64,
    >::new(
    )))])
    .unwrap();
    Series::try_new(
        schema,
        metric,
        TimeAxis::Grid(GridRange::try_new(grid.clone(), at, 0).unwrap()),
        fields,
    )
    .unwrap()
}

/// The evaluated-input schema of `grid`: the shape an upstream evaluator's chunks declare.
fn evaluated_schema(grid: &Arc<EvalGrid>) -> Arc<SeriesSchema> {
    Arc::new(SeriesSchema {
        fields: raw_schema(1).fields.clone(),
        eval_grid: Some(grid.clone()),
    })
}

/// An empty evaluated delivery is an error unless it is `last`, where it opens and closes the
/// series.
#[test]
fn an_empty_delivery_closes_only_when_it_is_last() {
    let outer = grid(0, 10, 4);
    let schema = evaluated_schema(&outer);
    let empty = empty_series(&schema, &outer, metric(0), 0);

    let mut mid_series =
        RangeEvaluator::try_new(&schema, outer.clone(), one_ms(), RangeFunction::SumOverTime)
            .unwrap();
    execution_error(mid_series.push_series(&empty, false));

    let mut evaluator =
        RangeEvaluator::try_new(&schema, outer.clone(), one_ms(), RangeFunction::SumOverTime)
            .unwrap();
    let closed = evaluator
        .push_series(&empty, true)
        .unwrap()
        .expect("the closing chunk");
    assert!(closed.is_last);
    assert!(closed.series.time.is_empty(), "nothing was decided");
    assert_eq!(
        closed.series.metric,
        output_metric(RangeFunction::SumOverTime, 0)
    );
    evaluator.finish().unwrap();
}

/// A valued prefix followed by an empty closing chunk gives the same result as the same data
/// delivered in one piece: composing streams must not change the answer.
#[test]
fn a_valued_prefix_composes_with_an_empty_closing_chunk() {
    let outer = grid(0, 1_000, 6);
    let schema = evaluated_schema(&outer);
    let window = RangeWindow {
        range_ms: 2_000,
        offset_ms: 0,
        anchor_ms: None,
        modifier: None,
    };
    let points = Points::from([
        (0, f64::to_bits(1.0)),
        (1, f64::to_bits(2.0)),
        (3, f64::to_bits(4.0)),
    ]);
    let labels = Labels::from([("job".to_string(), "x".to_string())]);
    let valued = series_of(&schema, &labels, &points).expect("three rows");

    // One piece: the whole series closes on its own delivery.
    let mut whole =
        RangeEvaluator::try_new(&schema, outer.clone(), window, RangeFunction::SumOverTime)
            .unwrap();
    let one_piece = evaluate_series(&mut whole, &valued);
    let expected = fold_chunks(&one_piece, whole.output_schema()).expect("the series completed");
    whole.finish().unwrap();

    // Composed: the valued rows as a prefix, then the empty chunk that closes the series.
    let mut composed =
        RangeEvaluator::try_new(&schema, outer.clone(), window, RangeFunction::SumOverTime)
            .unwrap();
    let mut chunks = Vec::new();
    chunks.extend(composed.push_series(&valued, false).unwrap());
    assert!(
        total_rows(&chunks) > 0,
        "the valued prefix already decided some points"
    );
    assert!(
        !chunks.last().expect("a chunk").is_last,
        "the prefix does not close the series"
    );
    // The empty close keeps the identity of the series it closes.
    let empty = empty_series(&schema, &outer, metric_of(&labels), 6);
    chunks.extend(composed.push_series(&empty, true).unwrap());
    let actual = fold_chunks(&chunks, composed.output_schema()).expect("the series completed");
    composed.finish().unwrap();
    assert_eq!(
        expand(&actual),
        expand(&expected),
        "the composed pipeline disagrees with one piece"
    );
}

/// A window of one step over a grid of `step_ms`: the point at `t` reads the sample sitting
/// exactly on `t`, so a kernel that reports its last sample reports the input value unchanged.
fn one_step_window(step_ms: i64) -> RangeWindow {
    RangeWindow {
        range_ms: step_ms,
        offset_ms: 0,
        anchor_ms: None,
        modifier: None,
    }
}

/// Every position valued: the axis is a single `GridRange`, not a run list of one element.
#[test]
fn a_contiguous_result_still_takes_the_single_range_fast_path() {
    const POINTS: u64 = 8;
    let grid = grid(0, 1_000, POINTS);
    let mut evaluator = RangeEvaluator::try_new(
        &raw_schema(1),
        grid.clone(),
        one_step_window(1_000),
        RangeFunction::LastOverTime,
    )
    .unwrap();
    let rows: Vec<Row> = (0..POINTS)
        .map(|index| (index as i64 * 1_000, vec![Some(index as f64 + 1.0)]))
        .collect();
    let chunks = collect_chunks(&mut evaluator, &[chunk(&rows, 1, 0, true)]);

    assert_eq!(chunks.len(), 1);
    let series = &chunks[0].series;
    let range = series
        .time
        .as_grid_range()
        .unwrap_or_else(|| panic!("a contiguous result is a grid range, got {:?}", series.time));
    assert_eq!(
        (range.start(), range.len()),
        (0, POINTS as usize),
        "the range starts at the first valued position and covers every position"
    );
    assert!(series.time.is_contiguous());
    assert_eq!(series.time.len(), POINTS as usize);
    evaluator.finish().unwrap();
}

#[test]
fn a_prefix_hands_out_its_rows_before_the_series_ends() {
    let grid = grid(0, 1_000, 12);
    let mut evaluator = RangeEvaluator::try_new(
        &raw_schema(1),
        grid.clone(),
        one_step_window(1_000),
        RangeFunction::LastOverTime,
    )
    .unwrap();

    let first = evaluator
        .push(&chunk(
            &[(0, vec![Some(1.0)]), (1_000, vec![Some(2.0)])],
            1,
            0,
            false,
        ))
        .unwrap()
        .expect("the first push decides positions 0 and 1");
    assert!(
        !first.is_last,
        "the series keeps going, so the prefix chunk does not close it"
    );
    let mut chunks = vec![first];
    assert_eq!(
        run_ranges_of(&chunks[0]),
        vec![(0, 2)],
        "the prefix carries exactly the positions it decided"
    );

    // The closing push: positions 2..11 are decided, and only position 3 holds a value.
    chunks.extend(
        evaluator
            .push(&chunk(&[(3_000, vec![Some(4.0)])], 1, 0, true))
            .unwrap(),
    );
    let closing = chunks.last().expect("a closing chunk");
    assert!(closing.is_last, "exactly one chunk closes the series");
    assert_eq!(
        closing.range().map(|range| (range.start(), range.len())),
        Some((3, 1))
    );

    let mut one_piece = RangeEvaluator::try_new(
        &raw_schema(1),
        grid.clone(),
        one_step_window(1_000),
        RangeFunction::LastOverTime,
    )
    .unwrap();
    let whole = one_piece
        .push(&chunk(
            &[
                (0, vec![Some(1.0)]),
                (1_000, vec![Some(2.0)]),
                (3_000, vec![Some(4.0)]),
            ],
            1,
            0,
            true,
        ))
        .unwrap()
        .expect("the one push decides the whole series");
    assert!(whole.is_last);
    let folded = fold_chunks(&chunks, one_piece.output_schema()).expect("the series completed");
    assert_eq!(
        expand(&folded),
        expand(&whole.series),
        "the streamed series differs from the one-piece one"
    );

    let prefix_positions: Vec<usize> = chunks[0]
        .series
        .time
        .positions()
        .map(|(position, _)| position)
        .collect();
    let whole_positions: Vec<usize> = whole
        .series
        .time
        .positions()
        .map(|(position, _)| position)
        .collect();
    assert_eq!(
        prefix_positions,
        vec![0, 1],
        "the prefix holds the first rows"
    );
    assert_eq!(
        &whole_positions[..prefix_positions.len()],
        prefix_positions.as_slice(),
        "the prefix carries the first positions of the whole series"
    );
    assert_eq!(whole_positions, vec![0, 1, 3]);
    one_piece.finish().unwrap();
    evaluator.finish().unwrap();
}

/// Sums of field 0 per window, by scanning every row for every grid point: the dense reference of
/// `sum_over_time`, independent of chunking, cursors and the retained-sample state.
fn dense_sum_over_time(rows: &[Row], grid: &EvalGrid, window: RangeWindow) -> Dense {
    assert_eq!(window.offset_ms, 0, "this reference folds no offset");
    grid.timestamps()
        .unwrap()
        .iter()
        .map(|&eval_ts| {
            let inside: Vec<f64> = rows
                .iter()
                .filter(|(timestamp, _)| {
                    *timestamp > eval_ts - window.range_ms && *timestamp <= eval_ts
                })
                .filter_map(|(_, values)| values[0])
                .collect();
            vec![(!inside.is_empty()).then(|| inside.iter().sum())]
        })
        .collect()
}

#[test]
fn a_window_at_a_later_run_reads_the_earlier_run() {
    let inner = grid(0, 1_000, 20);
    let schema = Arc::new(SeriesSchema {
        fields: raw_schema(1).fields.clone(),
        eval_grid: Some(inner.clone()),
    });
    let window = RangeWindow {
        range_ms: 12_000,
        offset_ms: 0,
        anchor_ms: None,
        modifier: None,
    };
    let outer = grid(11_000, 1_000, 1);
    let mut evaluator =
        RangeEvaluator::try_new(&schema, outer.clone(), window, RangeFunction::SumOverTime)
            .unwrap();
    let labels = Labels::from([("job".to_string(), "x".to_string())]);
    let no_histograms = std::collections::BTreeMap::new();
    let early = mixed_series(
        &schema,
        &labels,
        &Points::from([(0, f64::to_bits(2.0))]),
        &no_histograms,
    )
    .expect("position 0 holds a value");
    let late = mixed_series(
        &schema,
        &labels,
        &Points::from([(10, f64::to_bits(3.0)), (11, f64::to_bits(4.0))]),
        &no_histograms,
    )
    .expect("positions 10 and 11 hold values");
    assert_eq!(early.time.runs().count(), 1);
    assert_eq!(late.time.runs().count(), 1);

    let mut chunks = evaluator
        .push_series(&early, false)
        .unwrap()
        .into_iter()
        .collect::<Vec<_>>();
    assert!(
        chunks.is_empty(),
        "the first run alone decides no point of the one-point outer grid"
    );
    chunks.extend(evaluator.push_series(&late, true).unwrap());

    let closing = chunks.last().expect("the series closes");
    assert!(closing.is_last, "exactly one chunk closes the series");
    assert_eq!(
        closing.series.time.len(),
        1,
        "the outer grid holds one point"
    );
    let value = match closing.series.fields.as_slice()[0].sample(0) {
        SampleRef::Float(value) => value,
        SampleRef::Histogram(_) => panic!("expected one float, got a histogram sample"),
        SampleRef::Missing => panic!("expected one float, got a missing sample"),
    };
    assert_eq!(
        value, 9.0,
        "the window reads 2 + 3 + 4 across the hole; a run-local read would report 7"
    );
    let rows = [
        (0, vec![Some(2.0)]),
        (10_000, vec![Some(3.0)]),
        (11_000, vec![Some(4.0)]),
    ];
    let expected = dense_sum_over_time(&rows, &outer, window);
    assert_eq!(expand(&closing.series), expected);
    evaluator.finish().unwrap();
}

#[test]
fn a_fragmented_prefix_closed_by_an_empty_chunk_equals_one_piece() {
    let outer = grid(0, 1_000, 8);
    let schema = evaluated_schema(&outer);
    let window = one_step_window(1_000);
    let labels = Labels::from([("job".to_string(), "x".to_string())]);
    let points = Points::from([
        (0, f64::to_bits(1.0)),
        (1, f64::to_bits(2.0)),
        (3, f64::to_bits(4.0)),
        (6, f64::to_bits(8.0)),
    ]);
    let sparse = sparse_series(&schema, &labels, &points).expect("four positions hold a value");
    assert_eq!(sparse.time.len(), 4);
    assert_eq!(
        sparse.time.runs().count(),
        3,
        "positions 0-1, 3 and 6 are three runs"
    );

    let mut one_piece =
        RangeEvaluator::try_new(&schema, outer.clone(), window, RangeFunction::LastOverTime)
            .unwrap();
    let whole = fold_chunks(
        &evaluate_series(&mut one_piece, &sparse),
        one_piece.output_schema(),
    )
    .expect("the series completed");
    one_piece.finish().unwrap();

    let mut composed =
        RangeEvaluator::try_new(&schema, outer.clone(), window, RangeFunction::LastOverTime)
            .unwrap();
    let mut chunks = composed
        .push_series(&sparse, false)
        .unwrap()
        .into_iter()
        .collect::<Vec<_>>();
    assert!(
        !chunks.is_empty(),
        "the valued prefix decides some points before the series ends"
    );
    assert!(
        !chunks.last().expect("a prefix chunk").is_last,
        "the prefix does not close the series"
    );
    assert_eq!(
        chunk_ranges(&chunks),
        vec![(0, 2), (3, 1), (6, 1)],
        "the prefix keeps the runs of the rows it decided"
    );
    let empty = empty_series(&schema, &outer, metric_of(&labels), 8);
    chunks.extend(composed.push_series(&empty, true).unwrap());
    let closing = chunks.last().expect("the series closes");
    assert!(closing.is_last);
    assert!(
        closing.series.time.is_empty(),
        "the empty chunk only closes the series"
    );
    assert_eq!(
        chunks.iter().filter(|chunk| chunk.is_last).count(),
        1,
        "a series closes exactly once"
    );
    let streamed = fold_chunks(&chunks, composed.output_schema()).expect("the series completed");
    assert_eq!(
        expand(&streamed),
        expand(&whole),
        "the composed series disagrees with the one-piece one"
    );
    assert_eq!(
        expand(&streamed)
            .iter()
            .filter(|row| row[0].is_some())
            .count(),
        4,
        "the four values survived the composition"
    );
    composed.finish().unwrap();
}

/// Two chained evaluators, the first streaming its chunks into the second, agree with the dense
/// reference of both stages and with a one-piece hand-over.
#[test]
fn two_composed_evaluators_agree_with_the_dense_reference() {
    let inner = grid(0, 1_000, 24);
    let outer = grid(0, 1_000, 24);
    let inner_window = RangeWindow {
        range_ms: 3_000,
        offset_ms: 0,
        anchor_ms: None,
        modifier: None,
    };
    let outer_window = RangeWindow {
        range_ms: 2_000,
        offset_ms: 0,
        anchor_ms: None,
        modifier: None,
    };
    let rows = vec![
        (0, vec![Some(1.0)]),
        (1_000, vec![Some(2.0)]),
        (10_000, vec![Some(5.0)]),
        (11_000, vec![Some(7.0)]),
        (20_000, vec![Some(11.0)]),
    ];

    // Stage one, delivered as three raw chunks so that it streams rather than evaluating at once.
    let mut stage_one = RangeEvaluator::try_new(
        &raw_schema(1),
        inner.clone(),
        inner_window,
        RangeFunction::SumOverTime,
    )
    .unwrap();
    let mut upstream: Vec<EvaluatedChunk> = Vec::new();
    let mut start = 0;
    for end in [2, 4, rows.len()] {
        let piece = chunk(&rows[start..end], 1, 0, end == rows.len());
        upstream.extend(stage_one.push(&piece).unwrap());
        start = end;
    }
    let first = fold_chunks(&upstream, stage_one.output_schema()).expect("stage one completed");
    let dense_one = dense_sum_over_time(&rows, &inner, inner_window);
    assert_eq!(
        expand(&first),
        dense_one,
        "stage one disagrees with its reference"
    );
    stage_one.finish().unwrap();
    assert!(
        upstream.len() >= 2,
        "stage one handed its rows out in several chunks, got {}",
        upstream.len()
    );

    // Stage two composed: every chunk of stage one is a delivery, the last one closing.
    let input_schema = evaluated_schema(&inner);
    let mut composed = RangeEvaluator::try_new(
        &input_schema,
        outer.clone(),
        outer_window,
        RangeFunction::SumOverTime,
    )
    .unwrap();
    let last_index = upstream.len() - 1;
    let mut chunks: Vec<EvaluatedChunk> = Vec::new();
    for (index, chunk) in upstream.iter().enumerate() {
        chunks.extend(
            composed
                .push_series(&chunk.series, index == last_index)
                .unwrap(),
        );
    }
    let streamed = fold_chunks(&chunks, composed.output_schema()).expect("the series completed");
    composed.finish().unwrap();

    let mut one_piece = RangeEvaluator::try_new(
        &input_schema,
        outer.clone(),
        outer_window,
        RangeFunction::SumOverTime,
    )
    .unwrap();
    let single = fold_chunks(
        &evaluate_series(&mut one_piece, &first),
        one_piece.output_schema(),
    )
    .expect("the series completed");
    one_piece.finish().unwrap();

    // The dense reference of both stages: stage one's rows, summed again around each outer point.
    let stage_one_rows: Vec<Row> = dense_one
        .iter()
        .enumerate()
        .filter_map(|(index, row)| {
            row[0].map(|value| (inner.timestamps().unwrap()[index], vec![Some(value)]))
        })
        .collect();
    let expected = dense_sum_over_time(&stage_one_rows, &outer, outer_window);
    assert_eq!(
        expand(&streamed),
        expected,
        "the composed pipeline disagrees with the dense reference"
    );
    assert_eq!(
        expand(&streamed),
        expand(&single),
        "chunking stage one changed the composed answer"
    );
    assert_eq!(
        expand(&streamed)
            .iter()
            .filter(|row| row[0].is_some())
            .count(),
        expected.iter().filter(|row| row[0].is_some()).count(),
        "the composition lost or invented a value"
    );
}

/// The `anchored` and `smoothed` range modifiers evaluated by the Prometheus v3.15.0 engine; see
/// the header of `modifier_cases.txt`. Each case is pushed as one chunk and as one chunk per
/// sample, so a smoothed point is only decided once the samples after its window have arrived.
#[test]
fn range_modifiers_match_prometheus() {
    let parse_points = |points: &str| -> Vec<(i64, f64)> {
        points
            .split_whitespace()
            .map(|point| {
                let (timestamp, bits) = point.split_once(':').unwrap();
                (
                    timestamp.parse().unwrap(),
                    f64::from_bits(u64::from_str_radix(bits, 16).unwrap()),
                )
            })
            .collect()
    };
    let (mut checked, mut rejected) = (0, 0);
    for line in include_str!("modifier_cases.txt").lines() {
        if line.starts_with('#') {
            continue;
        }
        let mut parts = line.split(';');
        let header: Vec<_> = parts.next().unwrap().split_whitespace().collect();
        let samples = parse_points(parts.next().unwrap());
        let result = parts.next().unwrap().trim();
        let function = range_function(header[0], &[]);
        let numbers: Vec<i64> = header[2..8].iter().map(|n| n.parse().unwrap()).collect();
        let [range_ms, offset_ms, start_ms, step_ms, points, lookback_ms] = numbers[..] else {
            panic!("bad header {line}");
        };
        let modifier = match header[1] {
            "anchored" => RangeModifier::Anchored { lookback_ms },
            "smoothed" => RangeModifier::Smoothed { lookback_ms },
            other => panic!("unknown modifier {other}"),
        };
        let window = RangeWindow {
            range_ms,
            offset_ms,
            anchor_ms: (header[8] != "-").then(|| header[8].parse().unwrap()),
            modifier: Some(modifier),
        };
        let grid = grid(start_ms, step_ms, points as u64);
        if result == "error" {
            assert!(
                RangeEvaluator::try_new(&raw_schema(1), grid, window, function).is_err(),
                "{line}"
            );
            rejected += 1;
            continue;
        }
        let mut expected = vec![vec![None]; points as usize];
        for (timestamp, value) in parse_points(result) {
            expected[((timestamp - start_ms) / step_ms) as usize][0] = Some(value);
        }
        let rows: Vec<Row> = samples
            .iter()
            .map(|(timestamp, value)| (*timestamp, vec![Some(*value)]))
            .collect();
        let one_chunk = vec![chunk(&rows, 1, 0, true)];
        let per_sample: Vec<_> = rows
            .iter()
            .enumerate()
            .map(|(index, row)| chunk(std::slice::from_ref(row), 1, 0, index + 1 == rows.len()))
            .collect();
        for pieces in [one_chunk, per_sample] {
            let mut evaluator =
                RangeEvaluator::try_new(&raw_schema(1), Arc::clone(&grid), window, function)
                    .unwrap();
            let chunks = collect_chunks(&mut evaluator, &pieces);
            let output = fold_chunks(&chunks, evaluator.output_schema());
            assert_series_eq_any_nan(
                output.as_ref(),
                &expected,
                &output_metric(function, 0),
                line,
            );
        }
        checked += 1;
    }
    assert!(checked >= 80 && rejected == 4, "{checked} {rejected}");
}

/// A smoothed window interpolates its end with the first sample after it, which can arrive in a
/// later chunk even when the chunk before ends at the point: here that chunk's last row is stale
/// and dropped, so `delta(m[2s] smoothed)` at 61s must wait for the sample at 63s and interpolate
/// 3 at the end, as Prometheus does, rather than take the 2 at 59s.
#[test]
fn smoothed_waits_for_the_sample_after_a_point_its_chunk_ended_on() {
    let window = RangeWindow {
        range_ms: 2_000,
        offset_ms: 0,
        anchor_ms: None,
        modifier: Some(RangeModifier::Smoothed { lookback_ms: 3_000 }),
    };
    let mut evaluator = RangeEvaluator::try_new(
        &raw_schema(1),
        grid(61_000, 1_000, 1),
        window,
        RangeFunction::Delta,
    )
    .unwrap();
    let first: Vec<Row> = vec![
        (57_000, vec![Some(1.0)]),
        (59_000, vec![Some(2.0)]),
        (61_000, vec![Some(stale())]),
    ];
    let pieces = [
        chunk(&first, 1, 0, false),
        chunk(&[(63_000, vec![Some(4.0)])], 1, 0, true),
    ];
    let chunks = collect_chunks(&mut evaluator, &pieces);
    let output = fold_chunks(&chunks, evaluator.output_schema());
    assert_series_eq_any_nan(
        output.as_ref(),
        &vec![vec![Some(1.0)]],
        &output_metric(RangeFunction::Delta, 0),
        "smoothed delta at 61s",
    );
}

/// `delta(m[2s] smoothed)` with a 3s lookback at 61s: floats at 59s and 61s, then `histogram` at
/// `histogram_ts`, either as one chunk or with the histogram in a closing chunk of its own.
fn smoothed_delta_with_histogram(
    histogram_ts: i64,
    one_chunk: bool,
) -> datafusion::error::Result<Vec<EvaluatedChunk>> {
    let window = RangeWindow {
        range_ms: 2_000,
        offset_ms: 0,
        anchor_ms: None,
        modifier: Some(RangeModifier::Smoothed { lookback_ms: 3_000 }),
    };
    let schema = raw_schema(1);
    let mut evaluator = RangeEvaluator::try_new(
        &schema,
        grid(61_000, 1_000, 1),
        window,
        RangeFunction::Delta,
    )
    .unwrap();
    let floats: Vec<Row> = vec![(59_000, vec![Some(2.0)]), (61_000, vec![Some(4.0)])];
    let histogram = histogram_chunk(&schema, 1, histogram_ts);
    let pieces = if one_chunk {
        let float_chunk = chunk(&floats, 1, 0, false);
        let field = Samples::try_from_chunks(vec![
            float_chunk.fields.as_slice()[0].clone(),
            histogram.fields.as_slice()[0].clone(),
        ])
        .unwrap();
        let time =
            RawTimestamps::try_new(ScalarBuffer::from(vec![59_000, 61_000, histogram_ts])).unwrap();
        vec![
            RawSeriesChunk::try_new(
                &schema,
                float_chunk.identity.primary_key().unwrap().clone(),
                float_chunk.metric.clone(),
                time,
                SeriesFields::try_from_vec(vec![field]).unwrap(),
                true,
            )
            .unwrap(),
        ]
    } else {
        let mut closing = histogram;
        closing.is_last = true;
        vec![chunk(&floats, 1, 0, false), closing]
    };
    let mut chunks = Vec::new();
    for piece in &pieces {
        chunks.extend(evaluator.push(piece)?);
    }
    Ok(chunks)
}

/// A histogram at 62s inside the extended window of the already decided point at 61s is refused
/// however the input is chunked.
#[test]
fn a_smoothed_window_refuses_a_histogram_whatever_the_chunking() {
    for one_chunk in [true, false] {
        let error = smoothed_delta_with_histogram(62_000, one_chunk).unwrap_err();
        assert!(
            matches!(error, DataFusionError::NotImplemented(_)),
            "one chunk: {one_chunk}: {error}"
        );
    }
}

/// A histogram past the extended window of every point is not read by any of them, so it is
/// accepted: the 61s window with a 3s lookback reads up to 64s.
#[test]
fn a_histogram_outside_every_smoothed_window_is_accepted() {
    for one_chunk in [true, false] {
        smoothed_delta_with_histogram(65_000, one_chunk).unwrap();
    }
}

/// One histogram sample of one field, with the reset hint, count and start timestamp the caller
/// names.
fn histogram_chunk_hinted(
    schema: &SeriesSchema,
    ts: i64,
    count: f64,
    reset_hint: CounterResetHint,
    start_timestamp: Option<i64>,
    is_last: bool,
) -> RawSeriesChunk {
    let mut builder = HistogramBatchBuilder::new();
    let index = builder
        .push(HistogramView {
            schema: 0,
            zero_threshold: 0.0,
            zero_count: 0.0,
            count,
            sum: count,
            reset_hint,
            start_timestamp,
            custom_values: &[],
            positive: BucketSideView {
                span_offsets: &[0],
                span_lengths: &[1],
                buckets: &[count],
            },
            negative: BucketSideView {
                span_offsets: &[],
                span_lengths: &[],
                buckets: &[],
            },
        })
        .unwrap();
    let samples = Samples::try_from_histogram(
        UInt32Array::from(vec![Some(index)]),
        builder.finish().unwrap(),
    )
    .unwrap();
    RawSeriesChunk::try_new(
        schema,
        Buffer::from(0u64.to_le_bytes().to_vec()),
        Some(metric(0)),
        RawTimestamps::try_new(ScalarBuffer::from(vec![ts])).unwrap(),
        SeriesFields::try_from_vec(vec![samples]).unwrap(),
        is_last,
    )
    .unwrap()
}

/// One histogram sample of one field, with the count, sum and start timestamp the caller names.
fn histogram_chunk_with(
    schema: &SeriesSchema,
    ts: i64,
    count: f64,
    start_timestamp: Option<i64>,
    is_last: bool,
) -> RawSeriesChunk {
    let offsets = [0];
    let lengths = [1];
    let buckets = [count];
    let mut builder = HistogramBatchBuilder::new();
    let index = builder
        .push(HistogramView {
            schema: 0,
            zero_threshold: 0.0,
            zero_count: 0.0,
            count,
            sum: count,
            reset_hint: CounterResetHint::Unknown,
            start_timestamp,
            custom_values: &[],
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
    let samples = Samples::try_from_histogram(
        UInt32Array::from(vec![Some(index)]),
        builder.finish().unwrap(),
    )
    .unwrap();
    RawSeriesChunk::try_new(
        schema,
        Buffer::from(0u64.to_le_bytes().to_vec()),
        Some(metric(0)),
        RawTimestamps::try_new(ScalarBuffer::from(vec![ts])).unwrap(),
        SeriesFields::try_from_vec(vec![samples]).unwrap(),
        is_last,
    )
    .unwrap()
}

/// `offset` shifts sample timestamps but not stored start timestamps; the reset check must
/// compare them on one axis. Both queries read the same window `{2s, 3s}`.
#[test]
fn offset_does_not_change_the_counter_reset_a_window_reports() {
    let schema = raw_schema(1);
    let counts = |range_ms: i64, offset_ms: i64, eval_ts: i64, function| {
        let mut evaluator = RangeEvaluator::try_new(
            &schema,
            grid(eval_ts, 1_000, 1),
            RangeWindow {
                range_ms,
                offset_ms,
                anchor_ms: None,
                modifier: None,
            },
            function,
        )
        .unwrap();
        let chunks = collect_chunks(
            &mut evaluator,
            &[
                histogram_chunk_with(&schema, 2_000, 6.0, None, false),
                histogram_chunk_with(&schema, 3_000, 7.0, Some(2_500), true),
            ],
        );
        let series = fold_chunks(&chunks, evaluator.output_schema()).unwrap();
        match series.fields.as_slice()[0].cursor().at(0) {
            SampleRef::Histogram(histogram) => histogram.count,
            other => panic!("expected a histogram, got {}", describe_sample(Some(other))),
        }
    };
    // The window has to hold both samples for the pair check to run at all: `(1000, 3000]`.
    for function in [RangeFunction::Increase, RangeFunction::Rate] {
        let unshifted = counts(2_000, 0, 3_000, function);
        let shifted = counts(2_000, 120_000, 123_000, function);
        assert!(
            (unshifted - shifted).abs() < 1e-12,
            "{function:?}: the same window answered {unshifted} unshifted and {shifted} with \
             `offset 2m`, so the reset check read two different time axes"
        );
    }
}

/// `resets` counts a start timestamp inside the window as a restart even when the counts grew.
#[test]
fn resets_counts_a_start_timestamp_restart_the_counts_do_not_show() {
    let schema = raw_schema(1);
    let resets = |chunks: &[RawSeriesChunk]| {
        let mut evaluator = RangeEvaluator::try_new(
            &schema,
            grid(3_000, 1_000, 1),
            RangeWindow {
                range_ms: 2_000,
                offset_ms: 0,
                anchor_ms: None,
                modifier: None,
            },
            RangeFunction::Resets,
        )
        .unwrap();
        let chunks = collect_chunks(&mut evaluator, chunks);
        let series = fold_chunks(&chunks, evaluator.output_schema()).unwrap();
        match series.fields.as_slice()[0].cursor().at(0) {
            SampleRef::Float(value) => value,
            other => panic!("expected a float, got {}", describe_sample(Some(other))),
        }
    };

    // Counts grow from 6 to 7, but the second sample's start of 2.5s lies inside the window.
    assert_eq!(
        resets(&[
            histogram_chunk_hinted(&schema, 2_000, 6.0, CounterResetHint::Unknown, None, false),
            histogram_chunk_hinted(
                &schema,
                3_000,
                7.0,
                CounterResetHint::Unknown,
                Some(2_500),
                true
            ),
        ]),
        1.0,
        "a start timestamp inside the window is a reset even when the counts grew"
    );

    // A gauge-to-counter edge is no reset in Prometheus (golden case `resets 25000 0`), unlike
    // the legacy planner.
    assert_eq!(
        resets(&[
            histogram_chunk_hinted(&schema, 2_000, 6.0, CounterResetHint::Gauge, None, false),
            histogram_chunk_hinted(&schema, 3_000, 7.0, CounterResetHint::Unknown, None, true),
        ]),
        0.0,
        "Prometheus counts no reset across a gauge-to-counter edge"
    );

    // Two plain counter samples that grew: no restart, so the answer stays 0.
    assert_eq!(
        resets(&[
            histogram_chunk_hinted(
                &schema,
                2_000,
                6.0,
                CounterResetHint::NotCounterReset,
                None,
                false
            ),
            histogram_chunk_hinted(
                &schema,
                3_000,
                7.0,
                CounterResetHint::NotCounterReset,
                None,
                true
            ),
        ]),
        0.0,
        "a counter that only grew did not restart"
    );
}

/// A stored start of `0` means "no start". A real start of 2500ms under `offset -2.5s` lands on
/// 0 when shifted and must still read as a start.
#[test]
fn an_offset_that_cancels_a_start_timestamp_still_reads_it_as_a_reset() {
    let schema = raw_schema(1);
    let counts = |offset_ms: i64, eval_ts: i64| {
        let mut evaluator = RangeEvaluator::try_new(
            &schema,
            grid(eval_ts, 1_000, 1),
            RangeWindow {
                range_ms: 2_000,
                offset_ms,
                anchor_ms: None,
                modifier: None,
            },
            RangeFunction::Increase,
        )
        .unwrap();
        let chunks = collect_chunks(
            &mut evaluator,
            &[
                histogram_chunk_with(&schema, 2_000, 6.0, None, false),
                // 2500ms is strictly inside the window, so it witnesses a restart.
                histogram_chunk_with(&schema, 3_000, 7.0, Some(2_500), true),
            ],
        );
        let series = fold_chunks(&chunks, evaluator.output_schema()).unwrap();
        match series.fields.as_slice()[0].cursor().at(0) {
            SampleRef::Histogram(histogram) => histogram.count,
            other => panic!("expected a histogram, got {}", describe_sample(Some(other))),
        }
    };
    let plain = counts(0, 3_000);
    // The same window, read with an offset that cancels the start timestamp onto zero.
    let cancelled = counts(-2_500, 500);
    assert!(
        (plain - cancelled).abs() < 1e-12,
        "the start timestamp of 2500ms read as {plain} with no offset and {cancelled} under \
         `offset -2.5s`, so the offset cancelled it into the no-start marker"
    );
}

/// `irate` treats a start-timestamp restart as a reset and answers the last sample, as the
/// legacy planner's `idelta_value` does.
#[test]
fn irate_reads_a_reset_the_start_timestamp_witnesses() {
    let schema = raw_schema(1);
    let mut evaluator = RangeEvaluator::try_new(
        &schema,
        grid(3_000, 1_000, 1),
        RangeWindow {
            // The window `(2000, 3000]` holds both samples.
            range_ms: 2_000,
            offset_ms: 0,
            anchor_ms: None,
            modifier: None,
        },
        RangeFunction::Irate,
    )
    .unwrap();
    let chunks = collect_chunks(
        &mut evaluator,
        &[
            histogram_chunk_with(&schema, 2_000, 6.0, None, false),
            histogram_chunk_with(&schema, 3_000, 7.0, Some(2_500), true),
        ],
    );
    let series = fold_chunks(&chunks, evaluator.output_schema()).unwrap();
    match series.fields.as_slice()[0].cursor().at(0) {
        // The reset makes the last sample the whole answer: 7 over a one second interval.
        SampleRef::Histogram(histogram) => assert!(
            (histogram.count - 7.0).abs() < 1e-12,
            "irate read the start timestamp as no reset and answered {}",
            histogram.count
        ),
        other => panic!("expected a histogram, got {}", describe_sample(Some(other))),
    }
}

/// A `rate` over gauge histograms records the flavor warning in the evaluator's collector.
#[test]
fn rate_over_gauge_histograms_records_the_flavor_warning() {
    let schema = raw_schema(1);
    let gauge_chunk = |ts: i64, count: f64, is_last: bool| {
        let offsets = [0];
        let lengths = [2];
        let buckets = [count / 2.0; 2];
        let mut builder = HistogramBatchBuilder::new();
        let index = builder
            .push(HistogramView {
                schema: 0,
                zero_threshold: 0.0,
                zero_count: 0.0,
                count,
                sum: count,
                reset_hint: CounterResetHint::Gauge,
                start_timestamp: None,
                custom_values: &[],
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
        let samples = Samples::try_from_histogram(
            UInt32Array::from(vec![Some(index)]),
            builder.finish().unwrap(),
        )
        .unwrap();
        RawSeriesChunk::try_new(
            &schema,
            Buffer::from(0u64.to_le_bytes().to_vec()),
            Some(metric(0)),
            RawTimestamps::try_new(ScalarBuffer::from(vec![ts])).unwrap(),
            SeriesFields::try_from_vec(vec![samples]).unwrap(),
            is_last,
        )
        .unwrap()
    };
    let mut evaluator = RangeEvaluator::try_new(
        &schema,
        grid(3_000, 3_000, 1),
        RangeWindow {
            range_ms: 3_000,
            offset_ms: 0,
            anchor_ms: None,
            modifier: None,
        },
        RangeFunction::Rate,
    )
    .unwrap();
    let collector = common_query::promql_annotations::PromqlAnnotationCollector::default();
    evaluator.set_annotations(Some(collector.clone()));

    let _ = collect_chunks(
        &mut evaluator,
        &[
            gauge_chunk(2_000, 2.0, false),
            gauge_chunk(3_000, 4.0, true),
        ],
    );

    let mut warnings = Vec::new();
    collector.append_to(&mut warnings, &mut Vec::new());
    assert!(
        warnings
            .iter()
            .any(|warning| warning.contains("should be a counter histogram")),
        "rate over gauge histograms recorded no flavor warning: {warnings:?}"
    );
}

/// A parent grid of no points names no child point, with or without an `@` anchor, even when the
/// anchor and offset overflow a non-empty fold offset.
#[test]
fn a_subquery_of_an_empty_parent_grid_names_no_child_point() {
    let extreme_anchor = 9_223_372_036_854_775;
    let plain = RangeWindow {
        range_ms: 120_000,
        offset_ms: 20_000,
        anchor_ms: None,
        modifier: None,
    };
    let anchored = RangeWindow {
        range_ms: 120_000,
        offset_ms: 0,
        anchor_ms: Some(600_000),
        modifier: None,
    };
    let overflowing_anchor = RangeWindow {
        range_ms: 60_000,
        offset_ms: -1,
        anchor_ms: Some(extreme_anchor),
        modifier: None,
    };
    let overflowing_offset = RangeWindow {
        range_ms: 60_000,
        offset_ms: -1,
        anchor_ms: Some(i64::MIN + 1),
        modifier: None,
    };
    for (start, window) in [
        (i64::MIN + 1, overflowing_anchor),
        (extreme_anchor, overflowing_offset),
    ] {
        assert!(
            super::fold_offset(
                GridSpec::try_new(start, 300_000, 1).expect("a one-point parent grid"),
                window
            )
            .is_err(),
            "the fixture does not overflow a non-empty fold offset"
        );
    }
    // The child grid carries the parent's start and names no point, with or without an anchor.
    for (start, window, what) in [
        (900_000, plain, "a window of an empty parent grid"),
        (900_000, anchored, "an `@` anchor"),
        (
            i64::MIN + 1,
            overflowing_anchor,
            "an `@` anchor whose fold offset overflows",
        ),
        (
            extreme_anchor,
            overflowing_offset,
            "an `@` anchor far below the parent",
        ),
    ] {
        let outer = GridSpec::try_new(start, 5_000, 0).expect("a zero-length parent grid");
        let derived = subquery_grid(outer, window, 300_000).unwrap();
        assert_eq!(derived.len, 0, "{what} produced a child point");
        assert_eq!(
            (derived.start_ms, derived.step_ms),
            (start, 300_000),
            "{what} moved the empty child grid off the parent's start"
        );
    }

    // The control: the same step over a parent holding one point does name a point.
    let parent = GridSpec::try_new(900_000, 5_000, 1).expect("a one-point parent grid");
    let plain_on_point = RangeWindow {
        range_ms: 60_000,
        offset_ms: 0,
        anchor_ms: None,
        modifier: None,
    };
    let child = subquery_grid(parent, plain_on_point, 300_000).unwrap();
    assert_eq!(
        (child.start_ms, child.step_ms, child.len),
        (900_000, 300_000, 1)
    );
}
