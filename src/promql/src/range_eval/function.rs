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

//! Float range-vector functions as window kernels. Each kernel follows the Prometheus function
//! of the same name, including its floating point operation order.

use crate::functions::{EdgeKind, count_edges, extremum, instant_delta, kahan_inc};
use crate::go_sort;
use crate::range_eval::{
    BatchKernel, CounterReset, FloatWindow, FloatWindows, RangeModifier, WindowKernel,
};

/// A PromQL range-vector function over float and native histogram samples.
#[derive(Clone, Copy, Debug, serde::Serialize, serde::Deserialize)]
pub enum RangeFunction {
    Rate,
    Increase,
    Delta,
    Irate,
    Idelta,
    AvgOverTime,
    MinOverTime,
    MaxOverTime,
    SumOverTime,
    CountOverTime,
    LastOverTime,
    PresentOverTime,
    StddevOverTime,
    StdvarOverTime,
    /// `quantile_over_time` with a constant quantile.
    QuantileOverTime(f64),
    Resets,
    Changes,
    Deriv,
    /// `predict_linear` with a constant horizon in seconds.
    PredictLinear(f64),
    /// Experimental in Prometheus: `double_exponential_smoothing` (`holt_winters`) with constant
    /// factors in `(0, 1)`.
    DoubleExponentialSmoothing {
        smoothing: f64,
        trend: f64,
    },
    FirstOverTime,
    /// Experimental in Prometheus.
    MadOverTime,
    /// Experimental in Prometheus.
    TsOfFirstOverTime,
    /// Experimental in Prometheus.
    TsOfLastOverTime,
    /// Experimental in Prometheus.
    TsOfMinOverTime,
    /// Experimental in Prometheus.
    TsOfMaxOverTime,
}

impl RangeFunction {
    /// Whether the result drops the metric name, as Prometheus does for every range function
    /// except `last_over_time` and `first_over_time`.
    pub fn drops_metric_name(self) -> bool {
        !matches!(self, Self::LastOverTime | Self::FirstOverTime)
    }

    /// The PromQL name of this function.
    pub(crate) fn name(self) -> &'static str {
        match self {
            Self::Rate => "rate",
            Self::Increase => "increase",
            Self::Delta => "delta",
            Self::Irate => "irate",
            Self::Idelta => "idelta",
            Self::AvgOverTime => "avg_over_time",
            Self::MinOverTime => "min_over_time",
            Self::MaxOverTime => "max_over_time",
            Self::SumOverTime => "sum_over_time",
            Self::CountOverTime => "count_over_time",
            Self::LastOverTime => "last_over_time",
            Self::PresentOverTime => "present_over_time",
            Self::StddevOverTime => "stddev_over_time",
            Self::StdvarOverTime => "stdvar_over_time",
            Self::QuantileOverTime(_) => "quantile_over_time",
            Self::Resets => "resets",
            Self::Changes => "changes",
            Self::Deriv => "deriv",
            Self::PredictLinear(_) => "predict_linear",
            Self::DoubleExponentialSmoothing { .. } => "double_exponential_smoothing",
            Self::FirstOverTime => "first_over_time",
            Self::MadOverTime => "mad_over_time",
            Self::TsOfFirstOverTime => "ts_of_first_over_time",
            Self::TsOfLastOverTime => "ts_of_last_over_time",
            Self::TsOfMinOverTime => "ts_of_min_over_time",
            Self::TsOfMaxOverTime => "ts_of_max_over_time",
        }
    }

    /// The function `name` denotes when it takes no argument besides the range vector.
    pub fn without_arguments(name: &str) -> Option<Self> {
        [
            Self::Rate,
            Self::Increase,
            Self::Delta,
            Self::Irate,
            Self::Idelta,
            Self::AvgOverTime,
            Self::MinOverTime,
            Self::MaxOverTime,
            Self::SumOverTime,
            Self::CountOverTime,
            Self::LastOverTime,
            Self::PresentOverTime,
            Self::StddevOverTime,
            Self::StdvarOverTime,
            Self::Resets,
            Self::Changes,
            Self::Deriv,
            Self::FirstOverTime,
            Self::MadOverTime,
            Self::TsOfFirstOverTime,
            Self::TsOfLastOverTime,
            Self::TsOfMinOverTime,
            Self::TsOfMaxOverTime,
        ]
        .into_iter()
        .find(|function| function.name() == name)
    }

    /// Whether a window holding native histograms can answer with one; every other function
    /// reduces it to a float.
    pub(crate) fn yields_histograms(self) -> bool {
        matches!(
            self,
            Self::Rate
                | Self::Increase
                | Self::Delta
                | Self::Irate
                | Self::Idelta
                | Self::AvgOverTime
                | Self::SumOverTime
                | Self::LastOverTime
                | Self::FirstOverTime
        )
    }

    /// Whether the evaluator has to index counter resets for this function. Must hold for
    /// exactly the kernels that read [`FloatWindow::counter_resets`] or
    /// [`FloatWindows::resets`]; otherwise they see no resets and silently skip corrections.
    pub(crate) fn indexes_counter_resets(self) -> bool {
        matches!(self, Self::Rate | Self::Increase)
    }

    /// The batch form of this function, when it has one; otherwise the evaluator uses
    /// [`Self::kernel`] per window.
    pub(crate) fn batch_kernel(self) -> Option<BatchKernel> {
        match self {
            Self::Rate => Some(Box::new(extrapolated_rate_batch::<true, true>)),
            Self::Increase => Some(Box::new(extrapolated_rate_batch::<true, false>)),
            Self::Delta => Some(Box::new(extrapolated_rate_batch::<false, false>)),
            Self::Irate => Some(sample_batch(last_two::<true>)),
            Self::Idelta => Some(sample_batch(last_two::<false>)),
            Self::CountOverTime => Some(sample_batch(|_, values| Some(values.len() as f64))),
            Self::PresentOverTime => Some(sample_batch(|_, _| Some(1.0))),
            Self::FirstOverTime => Some(sample_batch(|_, values| values.first().copied())),
            Self::LastOverTime => Some(sample_batch(|_, values| values.last().copied())),
            Self::SumOverTime => Some(sample_batch(|_, values| Some(sum(values)))),
            Self::AvgOverTime => Some(sample_batch(|_, values| Some(avg(values)))),
            Self::MinOverTime => Some(sample_batch(|_, values| {
                extremum(values.iter().copied(), true)
            })),
            Self::MaxOverTime => Some(sample_batch(|_, values| {
                extremum(values.iter().copied(), false)
            })),
            Self::StddevOverTime => Some(sample_batch(|_, values| Some(variance(values).sqrt()))),
            Self::StdvarOverTime => Some(sample_batch(|_, values| Some(variance(values)))),
            Self::Changes => Some(edge_batch(EdgeKind::Changes)),
            Self::Resets => Some(edge_batch(EdgeKind::Resets)),
            _ => None,
        }
    }

    /// The kernel of this function over a series of OTLP delta increments, as the existing plan
    /// computes it: `increase` sums the window's samples and `rate` divides that sum by the range in
    /// seconds. `None` for a function that reads a delta series like any other.
    pub(crate) fn delta_temporality_kernel(self, range_ms: i64) -> Option<WindowKernel> {
        let range_seconds = range_ms as f64 / 1000.0;
        match self {
            Self::Rate => Some(Box::new(move |window| {
                Some(sum(window.values) / range_seconds)
            })),
            Self::Increase => Some(Box::new(|window| Some(sum(window.values)))),
            _ => None,
        }
    }

    /// Returns the kernel computing this function over windows read with `offset_ms`.
    pub(crate) fn kernel(self, offset_ms: i64) -> WindowKernel {
        match self {
            Self::Rate => Box::new(extrapolated_rate::<true, true>),
            Self::Increase => Box::new(extrapolated_rate::<true, false>),
            Self::Delta => Box::new(extrapolated_rate::<false, false>),
            Self::Irate => Box::new(|w| last_two::<true>(w.timestamps, w.values)),
            Self::Idelta => Box::new(|w| last_two::<false>(w.timestamps, w.values)),
            Self::AvgOverTime => Box::new(|window| Some(avg(window.values))),
            Self::MinOverTime => Box::new(|window| extremum(window.values.iter().copied(), true)),
            Self::MaxOverTime => Box::new(|window| extremum(window.values.iter().copied(), false)),
            Self::SumOverTime => Box::new(|window| Some(sum(window.values))),
            Self::CountOverTime => Box::new(|window| Some(window.values.len() as f64)),
            Self::LastOverTime => Box::new(|window| window.values.last().copied()),
            Self::PresentOverTime => Box::new(|_| Some(1.0)),
            Self::StddevOverTime => Box::new(|window| Some(variance(window.values).sqrt())),
            Self::StdvarOverTime => Box::new(|window| Some(variance(window.values))),
            Self::QuantileOverTime(q) => {
                let mut scratch = Vec::new();
                Box::new(move |window| {
                    // A fold that reads its φ per grid point carries it on the window; a constant
                    // fold, and every other fold, uses the bound value.
                    let q = window.parameter.unwrap_or(q);
                    Some(quantile(q, window.values, &mut scratch))
                })
            }
            Self::Resets => {
                Box::new(|window| Some(count_edges(window.values, EdgeKind::Resets) as f64))
            }
            Self::Changes => {
                Box::new(|window| Some(count_edges(window.values, EdgeKind::Changes) as f64))
            }
            Self::Deriv => Box::new(|window| {
                (window.values.len() >= 2)
                    .then(|| linear_regression(&window, i128::from(window.timestamps[0])).0)
            }),
            // Prometheus regresses the unshifted samples around the evaluation time, which on the
            // shifted timeline is `eval_ts + offset`, taken widened: only differences are read.
            Self::PredictLinear(duration) => Box::new(move |window| {
                if window.values.len() < 2 {
                    return None;
                }
                let intercept_time = i128::from(window.eval_ts) + i128::from(offset_ms);
                let (slope, intercept) = linear_regression(&window, intercept_time);
                Some(slope * duration + intercept)
            }),
            Self::DoubleExponentialSmoothing { smoothing, trend } => Box::new(move |window| {
                double_exponential_smoothing(window.values, smoothing, trend)
            }),
            Self::FirstOverTime => Box::new(|window| window.values.first().copied()),
            Self::MadOverTime => {
                let (mut deviations, mut scratch) = (Vec::new(), Vec::new());
                Box::new(move |window| {
                    Some(median_absolute_deviation(
                        window.values,
                        &mut deviations,
                        &mut scratch,
                    ))
                })
            }
            // Window timestamps are shifted by the offset; Prometheus reports the sample's own.
            Self::TsOfFirstOverTime => {
                Box::new(move |window| Some(seconds(window.timestamps[0] - offset_ms)))
            }
            // Prometheus takes the max with the histogram timestamp, 0 when there is none, so a
            // negative timestamp reports 0.
            Self::TsOfLastOverTime => Box::new(move |window| {
                let last = window.timestamps[window.timestamps.len() - 1] - offset_ms;
                Some(seconds(last.max(0)))
            }),
            Self::TsOfMinOverTime => Box::new(move |window| {
                Some(seconds(timestamp_of_extremum(&window, false) - offset_ms))
            }),
            Self::TsOfMaxOverTime => Box::new(move |window| {
                Some(seconds(timestamp_of_extremum(&window, true) - offset_ms))
            }),
        }
    }
}

impl RangeFunction {
    /// Returns the kernel computing this function over windows read with `modifier`, for the
    /// functions the modifier is allowed with (`RangeEvaluator::try_new` checks that). The window
    /// also holds the samples the modifier reads around `(eval_ts - range_ms, eval_ts]`.
    pub(crate) fn modified_kernel(self, modifier: RangeModifier) -> WindowKernel {
        let smoothed = matches!(modifier, RangeModifier::Smoothed { .. });
        match self {
            Self::Rate => Box::new(move |window| extended_rate(&window, smoothed, true, true)),
            Self::Increase => Box::new(move |window| extended_rate(&window, smoothed, true, false)),
            Self::Delta => Box::new(move |window| extended_rate(&window, smoothed, false, false)),
            Self::Resets => Box::new(|window| {
                anchored_values(&window).map(|values| count_edges(values, EdgeKind::Resets) as f64)
            }),
            Self::Changes => Box::new(|window| {
                anchored_values(&window).map(|values| count_edges(values, EdgeKind::Changes) as f64)
            }),
            _ => unreachable!("RangeEvaluator::try_new rejects {self:?} with a range modifier"),
        }
    }
}

/// Go `sort.Search(n, predicate)`: the first index in `[0, n)` the predicate holds at, or `n`.
fn search(n: usize, predicate: impl Fn(usize) -> bool) -> usize {
    (0..n).find(|&i| predicate(i)).unwrap_or(n)
}

/// Prometheus `extendedRate`: `rate`, `increase` or `delta` over an `anchored` or `smoothed`
/// window. The value at the window start is the last sample at or before it, or for `smoothed`
/// the interpolation between it and the next one; the end is picked or interpolated the same way.
/// Nothing is extrapolated.
fn extended_rate(
    window: &FloatWindow<'_>,
    smoothed: bool,
    is_counter: bool,
    is_rate: bool,
) -> Option<f64> {
    let (timestamps, values) = (window.timestamps, window.values);
    let range_start = window.eval_ts - window.range_ms;
    let range_end = window.eval_ts;
    let mut last = timestamps.len() - 1;
    let first = search(last, |i| timestamps[i] > range_start).saturating_sub(1);
    if smoothed {
        last = search(last, |i| timestamps[i] >= range_end);
    }
    if timestamps[last] <= range_start || (smoothed && timestamps[first] > range_end) {
        return None;
    }
    let left = if smoothed && timestamps[first] < range_start {
        interpolate(window, first, range_start, is_counter)
    } else {
        values[first]
    };
    let right = if smoothed && last > 0 && timestamps[last] > range_end {
        interpolate(window, last - 1, range_end, is_counter)
    } else {
        values[last]
    };
    let mut result = right - left;
    if is_counter {
        // Prometheus `correctForCounterResets` over the samples strictly inside the window; the
        // boundary values already account for the resets at the edges.
        let inner_start = first + usize::from(timestamps[first] <= range_start);
        let inner_end = last + 1 - usize::from(timestamps[last] >= range_end);
        let mut correction = 0.0;
        let mut previous = left;
        for &value in &values[inner_start..inner_end] {
            if value < previous {
                correction += previous;
            }
            previous = value;
        }
        if right < previous {
            correction += previous;
        }
        result += correction;
    }
    if is_rate {
        result /= window.range_ms as f64 / 1000.0;
    }
    Some(result)
}

/// Prometheus `interpolate` between the samples at `index` and `index + 1`, at `t`: a counter
/// that reset between them restarts from zero.
fn interpolate(window: &FloatWindow<'_>, index: usize, t: i64, is_counter: bool) -> f64 {
    let (t1, t2) = (window.timestamps[index], window.timestamps[index + 1]);
    let (mut y1, y2) = (window.values[index], window.values[index + 1]);
    if is_counter && y2 < y1 {
        y1 = 0.0;
    }
    y1 + (y2 - y1) * (t - t1) as f64 / (t2 - t1) as f64
}

/// Prometheus `pickFirstSampleIndices` for an `anchored` window of floats: the values from the
/// last sample at or before the window start on, or `None` when no sample lies after the start.
fn anchored_values<'a>(window: &FloatWindow<'a>) -> Option<&'a [f64]> {
    let range_start = window.eval_ts - window.range_ms;
    let after = window
        .timestamps
        .partition_point(|&timestamp| timestamp <= range_start);
    if after >= window.timestamps.len() {
        return None;
    }
    Some(&window.values[after.saturating_sub(1)..])
}

/// Prometheus `funcSumOverTime`.
fn sum(values: &[f64]) -> f64 {
    let (sum, c) = values
        .iter()
        .fold((0.0, 0.0), |(sum, c), &value| kahan_inc(value, sum, c));
    sum + c
}

/// Prometheus `funcAvgOverTime`: the Kahan sum divided by the count, switching to an
/// incremental mean once the sum would overflow.
fn avg(values: &[f64]) -> f64 {
    let (mut sum, mut count) = (values[0], 1.0);
    let (mut mean, mut kahan_c) = (0.0, 0.0);
    let mut incremental_mean = false;
    for (i, &value) in values[1..].iter().enumerate() {
        count = (i + 2) as f64;
        if !incremental_mean {
            let (new_sum, new_c) = kahan_inc(value, sum, kahan_c);
            if !new_sum.is_infinite() {
                (sum, kahan_c) = (new_sum, new_c);
                continue;
            }
            incremental_mean = true;
            mean = sum / (count - 1.0);
            kahan_c /= count - 1.0;
        }
        let q = (count - 1.0) / count;
        (mean, kahan_c) = kahan_inc(value / count, q * mean, q * kahan_c);
    }
    if incremental_mean {
        mean + kahan_c
    } else {
        sum / count + kahan_c / count
    }
}

/// Prometheus `varianceOverTime`, the population variance.
fn variance(values: &[f64]) -> f64 {
    let mut count = 0.0;
    let (mut mean, mut c_mean) = (0.0, 0.0);
    let (mut aux, mut c_aux) = (0.0, 0.0);
    for &value in values {
        count += 1.0;
        let delta = value - (mean + c_mean);
        (mean, c_mean) = kahan_inc(delta / count, mean, c_mean);
        (aux, c_aux) = kahan_inc(delta * (value - (mean + c_mean)), aux, c_aux);
    }
    (aux + c_aux) / count
}

/// Prometheus `quantile`, which sorts NaN before every number.
pub(crate) fn quantile(q: f64, values: &[f64], sorted: &mut Vec<f64>) -> f64 {
    if q.is_nan() {
        return f64::NAN;
    }
    if q < 0.0 {
        return f64::NEG_INFINITY;
    }
    if q > 1.0 {
        return f64::INFINITY;
    }
    sorted.clear();
    sorted.extend_from_slice(values);
    // `sort.Sort` with `vectorByValueHeap.Less`: NaN first, +0 and -0 tie, and which zero
    // lands at the rank decides the sign of the result.
    go_sort::sort_by(sorted, |a, b| a.is_nan() || a < b);
    let n = sorted.len() as f64;
    let rank = q * (n - 1.0);
    let lower = rank.floor().max(0.0);
    let upper = (n - 1.0).min(lower + 1.0);
    let weight = rank - rank.floor();
    sorted[lower as usize] * (1.0 - weight) + sorted[upper as usize] * weight
}

/// Prometheus `extrapolatedRate` over floats.
fn extrapolated_rate<const IS_COUNTER: bool, const IS_RATE: bool>(
    window: FloatWindow<'_>,
) -> Option<f64> {
    let FloatWindow {
        timestamps,
        values,
        counter_resets,
        eval_ts,
        range_ms,
        ..
    } = window;
    let end = values.len().checked_sub(1).filter(|n| *n > 0)?;
    extrapolated_rate_of(
        (timestamps[0], timestamps[end]),
        (values[0], values[end]),
        end,
        counter_resets.iter().map(|reset| reset.previous_value),
        eval_ts,
        range_ms,
        (IS_COUNTER, IS_RATE),
    )
}

/// The arithmetic of [`extrapolated_rate`], over a window's endpoints and the previous values of
/// its resets. Shared by the per-window and batch forms so their results stay equal.
fn extrapolated_rate_of(
    timestamps: (i64, i64),
    values: (f64, f64),
    samples_minus_one: usize,
    resets: impl Iterator<Item = f64>,
    eval_ts: i64,
    range_ms: i64,
    (is_counter, is_rate): (bool, bool),
) -> Option<f64> {
    Some(extrapolated_change(
        timestamps,
        values,
        samples_minus_one,
        resets,
        is_counter,
        |span, zero| extrapolation_factor(span, eval_ts, range_ms, is_counter, is_rate, zero),
    ))
}

fn extrapolated_change(
    (first_t, last_t): (i64, i64),
    (first, last): (f64, f64),
    samples_minus_one: usize,
    resets: impl Iterator<Item = f64>,
    is_counter: bool,
    scale: impl FnOnce(ExtrapolationSpan, Option<f64>) -> f64,
) -> f64 {
    let mut result = last - first;
    if is_counter {
        // Same additions in the same order as scanning the window for resets.
        result = resets.fold(result, |result, previous_value| result + previous_value);
    }
    // With at least two gaps, a nonnegative sampled span bounds the extrapolated start gap.
    // If the first value is at least the increase, extrapolating to zero cannot shorten that gap.
    let zero_point = (is_counter
        && result > 0.0
        && first >= 0.0
        && !(first >= result && samples_minus_one >= 2 && last_t.wrapping_sub(first_t) >= 0))
        .then(|| first / result);
    let factor = scale(
        ExtrapolationSpan {
            // A float sample carries no start timestamp, so both intervals start at the first
            // sample.
            sampled_from: first_t,
            average_from: first_t,
            last: last_t,
            samples_minus_one,
        },
        zero_point,
    );
    result * factor
}

/// The batch form of [`extrapolated_rate`] over consecutive windows of one field; bit-identical
/// to calling the per-window form once per point.
pub(crate) fn extrapolated_rate_batch<const IS_COUNTER: bool, const IS_RATE: bool>(
    batch: &FloatWindows<'_>,
    out: &mut Vec<Option<f64>>,
) {
    if IS_COUNTER && !batch.resets.is_empty() {
        extrapolated_rate_batch_dispatch::<IS_COUNTER, IS_RATE, true>(batch, out);
    } else {
        extrapolated_rate_batch_dispatch::<IS_COUNTER, IS_RATE, false>(batch, out);
    }
}

fn extrapolated_rate_batch_dispatch<
    const IS_COUNTER: bool,
    const IS_RATE: bool,
    const INDEX_RESETS: bool,
>(
    batch: &FloatWindows<'_>,
    out: &mut Vec<Option<f64>>,
) {
    // A batch with frequent counter resets is more likely to need value-dependent correction.
    let rare_resets = !INDEX_RESETS || batch.resets.len() <= batch.windows.len() / 8;
    match if rare_resets {
        window_shape_period(batch)
    } else {
        0
    } {
        1 => extrapolated_rate_batch_with::<IS_COUNTER, IS_RATE, 1, INDEX_RESETS>(batch, out),
        2 => extrapolated_rate_batch_with::<IS_COUNTER, IS_RATE, 2, INDEX_RESETS>(batch, out),
        _ => extrapolated_rate_batch_with::<IS_COUNTER, IS_RATE, 0, INDEX_RESETS>(batch, out),
    }
}

/// Picks one factor slot for a repeated shape, two for alternating shapes, and zero for
/// irregular windows. Each lookup still checks the full shape before reusing a factor.
fn window_shape_period(batch: &FloatWindows<'_>) -> usize {
    if batch.windows.len() < 64 {
        return 0;
    }
    let shape_at = |index: usize| {
        let span = &batch.windows[index];
        if span.len() < 2 {
            return None;
        }
        Some(window_shape(
            batch.timestamps[span.start],
            batch.timestamps[span.end - 1],
            batch.eval_ts[index],
            batch.range_ms,
            span.len() - 1,
        ))
    };
    let middle = batch.windows.len() / 2;
    let shape = shape_at(middle);
    let previous = shape_at(middle - 1);
    if shape.is_none() || previous.is_none() {
        return 0;
    }
    let next = shape_at(middle + 1);
    if previous == shape && next == shape {
        return 1;
    }
    if previous != shape
        && next == previous
        && shape_at(middle - 2) == shape
        && shape_at(middle + 2) == shape
    {
        return 2;
    }
    0
}

fn window_shape(
    first: i64,
    last: i64,
    eval_ts: i64,
    range_ms: i64,
    samples_minus_one: usize,
) -> (i64, i64, i64, usize) {
    (
        last.wrapping_sub(first),
        first.wrapping_sub(eval_ts.wrapping_sub(range_ms)),
        eval_ts.wrapping_sub(last),
        samples_minus_one,
    )
}

fn extrapolated_rate_batch_with<
    const IS_COUNTER: bool,
    const IS_RATE: bool,
    const SHAPE_PERIOD: usize,
    const INDEX_RESETS: bool,
>(
    batch: &FloatWindows<'_>,
    out: &mut Vec<Option<f64>>,
) {
    out.clear();
    out.reserve(batch.windows.len());
    let mut factors = [None; SHAPE_PERIOD];
    let mut reset_start = 0;
    let mut reset_end = 0;
    for (index, span) in batch.windows.iter().enumerate() {
        let Some(samples_minus_one) = span.len().checked_sub(1).filter(|n| *n > 0) else {
            out.push(None);
            continue;
        };
        let (start, last) = (span.start, span.end - 1);
        // A reset contributes only when its predecessor is still in the window.
        let resets = if INDEX_RESETS {
            let first = batch.base + start as u64;
            let last = batch.base + last as u64;
            reset_start += reset_count_through(&batch.resets[reset_start..], first);
            reset_end = reset_end.max(reset_start);
            reset_end += reset_count_through(&batch.resets[reset_end..], last);
            &batch.resets[reset_start..reset_end]
        } else {
            &[]
        };
        let eval_ts = batch.eval_ts[index];
        out.push(Some(extrapolated_change(
            (batch.timestamps[start], batch.timestamps[last]),
            (batch.values[start], batch.values[last]),
            samples_minus_one,
            resets.iter().map(|reset| reset.previous_value),
            IS_COUNTER,
            |span, zero| {
                // With a fixed range, the factor uses only the relative sample positions and
                // their count. Zero extrapolation also depends on the counter values.
                if SHAPE_PERIOD == 0 || zero.is_some() {
                    return extrapolation_factor(
                        span,
                        eval_ts,
                        batch.range_ms,
                        IS_COUNTER,
                        IS_RATE,
                        zero,
                    );
                }
                let signature = window_shape(
                    span.average_from,
                    span.last,
                    eval_ts,
                    batch.range_ms,
                    span.samples_minus_one,
                );
                let entry = &mut factors[index % SHAPE_PERIOD.max(1)];
                match *entry {
                    Some((previous, factor)) if previous == signature => factor,
                    _ => {
                        let factor = extrapolation_factor(
                            span,
                            eval_ts,
                            batch.range_ms,
                            IS_COUNTER,
                            IS_RATE,
                            zero,
                        );
                        *entry = Some((signature, factor));
                        factor
                    }
                }
            },
        )));
    }
}

/// Finds the reset boundary with work proportional to the logarithm of the cursor advance.
fn reset_count_through(resets: &[CounterReset], position: u64) -> usize {
    if resets.first().is_none_or(|reset| reset.position > position) {
        return 0;
    }
    let mut upper = 1;
    while resets
        .get(upper)
        .is_some_and(|reset| reset.position <= position)
    {
        upper *= 2;
    }
    // The last probed position below the boundary was upper / 2.
    let lower = upper / 2 + 1;
    lower
        + resets[lower..upper.min(resets.len())].partition_point(|reset| reset.position <= position)
}

/// The span one window's extrapolation factor is measured over. A float window starts both
/// intervals at its first sample; a native histogram counter with a `start_timestamp` inside the
/// window starts the sampled interval at that synthetic zero instead.
pub(super) struct ExtrapolationSpan {
    /// The first sample, or a native histogram's synthetic zero.
    pub sampled_from: i64,
    /// The first sample, always.
    pub average_from: i64,
    /// The last sample.
    pub last: i64,
    /// Intervals between samples, i.e. the sample count minus one; `0` when the window has a
    /// single sample and so no average interval to measure.
    pub samples_minus_one: usize,
}

/// The factor `extrapolatedRate` scales the sampled increase by, for floats and native
/// histograms alike. `zero_point` is the first value over the increase, given only when a counter
/// is extrapolated to zero; `0` puts the zero point at `span.sampled_from`, as a synthetic zero
/// does. A zero sampled interval answers `1.0` (`1 / range` for a rate).
pub(super) fn extrapolation_factor(
    span: ExtrapolationSpan,
    eval_ts: i64,
    range_ms: i64,
    is_counter: bool,
    is_rate: bool,
    zero_point: Option<f64>,
) -> f64 {
    let ExtrapolationSpan {
        sampled_from,
        average_from,
        last,
        samples_minus_one,
    } = span;
    // Wrapping i64 arithmetic matches Go's int64 and avoids the slow i128-to-f64 conversion.
    let range_start = eval_ts.wrapping_sub(range_ms);
    let mut duration_to_start = average_from.wrapping_sub(range_start) as f64 / 1000.0;
    let mut duration_to_end = eval_ts.wrapping_sub(last) as f64 / 1000.0;
    let sampled_interval = last.wrapping_sub(sampled_from) as f64 / 1000.0;
    let average_interval = if samples_minus_one == 0 {
        0.0
    } else {
        last.wrapping_sub(average_from) as f64 / 1000.0 / samples_minus_one as f64
    };
    let threshold = average_interval * 1.1;
    if duration_to_start >= threshold {
        duration_to_start = average_interval / 2.0;
    }
    if is_counter {
        let mut duration_to_zero = duration_to_start;
        if let Some(zero_point) = zero_point {
            duration_to_zero = sampled_interval * zero_point;
        }
        if duration_to_zero < duration_to_start {
            duration_to_start = duration_to_zero;
        }
    }
    if duration_to_end >= threshold {
        duration_to_end = average_interval / 2.0;
    }
    let mut factor = 1.0;
    if sampled_interval != 0.0 {
        factor = (sampled_interval + duration_to_start + duration_to_end) / sampled_interval;
    }
    if is_rate {
        factor /= range_ms as f64 / 1000.0;
    }
    factor
}

/// An edge belongs to a window only while both endpoints are inside it. Consecutive
/// spans advance monotonically, so overlapping windows can retain their shared edges.
fn edge_batch(kind: EdgeKind) -> BatchKernel {
    Box::new(move |batch, out| {
        let mut previous = 0..0;
        let mut count = 0;
        out.clear();
        out.extend(batch.windows.iter().map(|span| {
            if span.start >= previous.end
                || span.start - previous.start >= previous.end - span.start
            {
                count = count_edges(&batch.values[span.clone()], kind);
            } else {
                count -= count_edges(&batch.values[previous.start..=span.start], kind);
                count += count_edges(&batch.values[previous.end - 1..span.end], kind);
            }
            previous = span.clone();
            (!span.is_empty()).then_some(count as f64)
        }));
    })
}

fn sample_batch(fold: impl Fn(&[i64], &[f64]) -> Option<f64> + Send + 'static) -> BatchKernel {
    Box::new(move |batch, out| {
        out.clear();
        out.extend(batch.windows.iter().map(|span| {
            // A field can be empty at a grid point where another field has samples.
            if span.is_empty() {
                None
            } else {
                fold(&batch.timestamps[span.clone()], &batch.values[span.clone()])
            }
        }));
    })
}

fn last_two<const IS_RATE: bool>(timestamps: &[i64], values: &[f64]) -> Option<f64> {
    let [.., prev_ts, last_ts] = timestamps else {
        return None;
    };
    let [.., prev, last] = values else {
        return None;
    };
    instant_delta::<IS_RATE>((*prev_ts, *prev), (*last_ts, *last))
}

/// Prometheus `linearRegression`: `(slope, intercept)` with `x` in seconds from
/// `intercept_time`. Needs at least two samples.
fn linear_regression(window: &FloatWindow<'_>, intercept_time: i128) -> (f64, f64) {
    let init_y = window.values[0];
    let mut const_y = true;
    let mut n = 0.0;
    let (mut sum_x, mut c_x) = (0.0, 0.0);
    let (mut sum_y, mut c_y) = (0.0, 0.0);
    let (mut sum_xy, mut c_xy) = (0.0, 0.0);
    let (mut sum_x2, mut c_x2) = (0.0, 0.0);
    for (i, (&t, &y)) in window.timestamps.iter().zip(window.values).enumerate() {
        if const_y && i > 0 && y != init_y {
            const_y = false;
        }
        n += 1.0;
        let x = (i128::from(t) - intercept_time) as f64 / 1e3;
        (sum_x, c_x) = kahan_inc(x, sum_x, c_x);
        (sum_y, c_y) = kahan_inc(y, sum_y, c_y);
        (sum_xy, c_xy) = kahan_inc(x * y, sum_xy, c_xy);
        (sum_x2, c_x2) = kahan_inc(x * x, sum_x2, c_x2);
    }
    if const_y {
        if init_y.is_infinite() {
            return (f64::NAN, f64::NAN);
        }
        return (0.0, init_y);
    }
    sum_x += c_x;
    sum_y += c_y;
    sum_xy += c_xy;
    sum_x2 += c_x2;
    let cov_xy = sum_xy - sum_x * sum_y / n;
    let var_x = sum_x2 - sum_x * sum_x / n;
    let slope = cov_xy / var_x;
    let intercept = sum_y / n - slope * sum_x / n;
    (slope, intercept)
}

/// Prometheus `funcDoubleExponentialSmoothing`; `RangeEvaluator` checks the factors.
fn double_exponential_smoothing(values: &[f64], sf: f64, tf: f64) -> Option<f64> {
    if values.len() < 2 {
        return None;
    }
    let (mut s0, mut s1) = (0.0, values[0]);
    let mut b = values[1] - values[0];
    for (i, &value) in values.iter().enumerate().skip(1) {
        let x = sf * value;
        b = if i == 1 {
            b
        } else {
            tf * (s1 - s0) + (1.0 - tf) * b
        };
        let y = (1.0 - sf) * (s1 + b);
        (s0, s1) = (s1, x + y);
    }
    Some(s1)
}

pub(super) fn seconds(timestamp_ms: i64) -> f64 {
    timestamp_ms as f64 / 1000.0
}

/// Prometheus `compareOverTime` returning the timestamp: the last sample holding the maximum
/// (or minimum), where a NaN so far is replaced by any later sample.
fn timestamp_of_extremum(window: &FloatWindow<'_>, max: bool) -> i64 {
    let (mut best, mut timestamp) = (window.values[0], window.timestamps[0]);
    for (&value, &ts) in window.values.iter().zip(window.timestamps) {
        let replace = if max { value >= best } else { value <= best };
        if replace || best.is_nan() {
            (best, timestamp) = (value, ts);
        }
    }
    timestamp
}

/// Prometheus `funcMadOverTime`: the median of the absolute deviations from the median; NaN
/// when any sample is NaN.
fn median_absolute_deviation(
    values: &[f64],
    deviations: &mut Vec<f64>,
    sorted: &mut Vec<f64>,
) -> f64 {
    if values.iter().any(|value| value.is_nan()) {
        return f64::NAN;
    }
    let median = quantile(0.5, values, sorted);
    deviations.clear();
    deviations.extend(values.iter().map(|value| (value - median).abs()));
    quantile(0.5, deviations, sorted)
}

impl PartialEq for RangeFunction {
    fn eq(&self, o: &Self) -> bool {
        match (self, o) {
            (Self::QuantileOverTime(a), Self::QuantileOverTime(b))
            | (Self::PredictLinear(a), Self::PredictLinear(b)) => a.to_bits() == b.to_bits(),
            (
                Self::DoubleExponentialSmoothing {
                    smoothing: a,
                    trend: b,
                },
                Self::DoubleExponentialSmoothing {
                    smoothing: c,
                    trend: d,
                },
            ) => a.to_bits() == c.to_bits() && b.to_bits() == d.to_bits(),
            _ => std::mem::discriminant(self) == std::mem::discriminant(o),
        }
    }
}
impl Eq for RangeFunction {}
impl std::hash::Hash for RangeFunction {
    fn hash<H: std::hash::Hasher>(&self, h: &mut H) {
        std::mem::discriminant(self).hash(h);
        match self {
            Self::QuantileOverTime(x) | Self::PredictLinear(x) => x.to_bits().hash(h),
            Self::DoubleExponentialSmoothing { smoothing, trend } => {
                smoothing.to_bits().hash(h);
                trend.to_bits().hash(h)
            }
            _ => (),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{
        CounterReset, ExtrapolationSpan, FloatWindows, extrapolated_rate_batch,
        extrapolated_rate_batch_with, extrapolated_rate_of, extrapolation_factor,
        reset_count_through, window_shape_period,
    };

    #[test]
    fn rate_batch_reuses_factors_only_for_the_same_time_shape() {
        let timestamps = [
            0, 1000, 2000, 5000, 6000, 7000, 10000, 11000, 12000, 15000, 15850, 17000,
        ];
        let values = [
            10.0, 12.0, 14.0, 0.25, 3.0, 4.25, 100.0, 103.0, 107.0, 200.0, 205.0, 211.0,
        ];
        let windows = [0..3, 3..6, 6..9, 9..12];
        let eval_ts = [2250, 7250, 12250, 17200];
        let range_ms = 3500;
        let batch = FloatWindows {
            timestamps: &timestamps,
            values: &values,
            resets: &[CounterReset {
                position: 3,
                previous_value: 14.0,
            }],
            base: 0,
            windows: &windows,
            eval_ts: &eval_ts,
            range_ms,
        };
        let mut actual = Vec::new();
        extrapolated_rate_batch_with::<true, true, 1, true>(&batch, &mut actual);
        for ((window, end), value) in windows.into_iter().zip(eval_ts).zip(actual) {
            let (first, last) = (window.start, window.end - 1);
            let expected = extrapolated_rate_of(
                (timestamps[first], timestamps[last]),
                (values[first], values[last]),
                last - first,
                std::iter::empty(),
                end,
                range_ms,
                (true, true),
            );
            assert_eq!(value.map(f64::to_bits), expected.map(f64::to_bits));
        }
    }

    #[test]
    fn rate_batch_checks_alternating_factors_against_each_window() {
        let timestamps: Vec<_> = (0..100)
            .map(|index| index * 30_000 + if index == 70 { 311 } else { index % 2 * 90 })
            .collect();
        let values: Vec<_> = (0..100).map(|index| 1_000.0 + f64::from(index)).collect();
        let eval_ts: Vec<_> = (10..90).map(|index| index * 30_000 + 2_000).collect();
        let range_ms = 300_000;
        let windows: Vec<_> = eval_ts
            .iter()
            .map(|eval| {
                timestamps.partition_point(|time| *time <= *eval - range_ms)
                    ..timestamps.partition_point(|time| time <= eval)
            })
            .collect();
        let batch = FloatWindows {
            timestamps: &timestamps,
            values: &values,
            windows: &windows,
            eval_ts: &eval_ts,
            range_ms,
            resets: &[],
            base: 0,
        };

        assert_eq!(window_shape_period(&batch), 2);
        let mut direct = Vec::new();
        let mut reused = Vec::new();
        extrapolated_rate_batch_with::<true, true, 0, false>(&batch, &mut direct);
        extrapolated_rate_batch::<true, true>(&batch, &mut reused);
        assert_eq!(direct.len(), reused.len());
        for (direct, reused) in direct.into_iter().zip(reused) {
            assert_eq!(direct.map(f64::to_bits), reused.map(f64::to_bits));
        }
    }

    #[test]
    fn reset_cursor_matches_partition_point() {
        let resets: Vec<_> = (1..=65)
            .map(|index| CounterReset {
                position: index * 3,
                previous_value: 0.0,
            })
            .collect();
        for len in 0..=resets.len() {
            let prefix = &resets[..len];
            for position in 0..=200 {
                let expected = prefix.partition_point(|reset| reset.position <= position);
                assert_eq!(reset_count_through(prefix, position), expected);
            }
        }
    }

    #[derive(Clone, Copy, Debug)]
    struct Window {
        sampled_from: i64,
        average_from: i64,
        last: i64,
        samples_minus_one: usize,
        eval_ts: i64,
        range_ms: i64,
        is_counter: bool,
        is_rate: bool,
        zero_point: Option<f64>,
    }

    impl Window {
        /// The float route ignores `sampled_from`: it has no start timestamp.
        fn as_float(self) -> f64 {
            extrapolation_factor(
                ExtrapolationSpan {
                    sampled_from: self.average_from,
                    average_from: self.average_from,
                    last: self.last,
                    samples_minus_one: self.samples_minus_one,
                },
                self.eval_ts,
                self.range_ms,
                self.is_counter,
                self.is_rate,
                self.zero_point,
            )
        }

        fn as_histogram(self) -> f64 {
            extrapolation_factor(
                ExtrapolationSpan {
                    sampled_from: self.sampled_from,
                    average_from: self.average_from,
                    last: self.last,
                    samples_minus_one: self.samples_minus_one,
                },
                self.eval_ts,
                self.range_ms,
                self.is_counter,
                self.is_rate,
                self.zero_point,
            )
        }
    }

    #[test]
    fn counter_start_extrapolation_keeps_close_zero_points() {
        let increase = |first, last, gaps| {
            extrapolated_rate_of(
                (0, 1_000),
                (first, last),
                gaps,
                std::iter::empty(),
                1_000,
                2_050,
                (true, false),
            )
        };
        // A two-sample window can extrapolate more than one sampled span to its start.
        assert_eq!(increase(1.0, 2.0, 1), Some(2.0));
        assert_eq!(increase(1.0, 2.0, 2), Some(1.25));
        assert_eq!(increase(0.0, 1.0, 2), Some(1.0));

        let wrapped = Window {
            sampled_from: i64::MIN,
            average_from: i64::MIN,
            last: i64::MAX,
            samples_minus_one: 2,
            eval_ts: i64::MAX,
            range_ms: 2,
            is_counter: true,
            is_rate: false,
            zero_point: Some(1.0),
        };
        let increased = extrapolated_rate_of(
            (wrapped.average_from, wrapped.last),
            (1.0, 2.0),
            wrapped.samples_minus_one,
            std::iter::empty(),
            wrapped.eval_ts,
            wrapped.range_ms,
            (true, false),
        );
        assert_eq!(increased, Some(wrapped.as_float()));
    }

    #[test]
    fn both_routes_compute_one_extrapolation_factor() {
        let windows = [
            Window {
                sampled_from: 2_000,
                average_from: 2_000,
                last: 5_000,
                samples_minus_one: 1,
                eval_ts: 6_500,
                range_ms: 6_000,
                is_counter: true,
                is_rate: false,
                zero_point: None,
            },
            Window {
                sampled_from: 2_000,
                average_from: 2_000,
                last: 5_000,
                samples_minus_one: 2,
                eval_ts: 6_500,
                range_ms: 6_000,
                is_counter: true,
                is_rate: true,
                zero_point: None,
            },
            Window {
                sampled_from: 2_000,
                average_from: 2_000,
                last: 5_000,
                samples_minus_one: 2,
                eval_ts: 6_500,
                range_ms: 6_000,
                is_counter: false,
                is_rate: false,
                zero_point: None,
            },
            // The last sample further in than the average interval allows, so both ends fall back
            // to half of it.
            Window {
                sampled_from: 4_000,
                average_from: 4_000,
                last: 4_500,
                samples_minus_one: 1,
                eval_ts: 6_500,
                range_ms: 6_000,
                is_counter: true,
                is_rate: true,
                zero_point: None,
            },
            // A single sample holds no average interval to measure.
            Window {
                sampled_from: 5_000,
                average_from: 5_000,
                last: 5_000,
                samples_minus_one: 0,
                eval_ts: 6_500,
                range_ms: 6_000,
                is_counter: true,
                is_rate: false,
                zero_point: None,
            },
        ];
        for window in windows {
            for zero_point in [None, Some(0.0), Some(0.25), Some(1.5)] {
                let window = Window {
                    zero_point,
                    ..window
                };
                assert_eq!(
                    window.as_float().to_bits(),
                    window.as_histogram().to_bits(),
                    "{window:?}"
                );
            }
        }

        // Synthetic zero at 2000ms, samples at 2500ms and 4500ms: the end falls back to half the
        // 2000ms average interval and the zero point takes the start to 0, so the histogram route
        // answers (2500 + 0 + 1000) / 2500 = 1.4 and the float route (2000 + 0 + 1000) / 2000.
        let two_anchor = Window {
            sampled_from: 2_000,
            average_from: 2_500,
            last: 4_500,
            samples_minus_one: 1,
            eval_ts: 7_000,
            range_ms: 6_000,
            is_counter: true,
            is_rate: false,
            zero_point: Some(0.0),
        };
        assert_eq!(two_anchor.as_histogram().to_bits(), 1.4f64.to_bits());
        assert_eq!(two_anchor.as_float().to_bits(), 1.5f64.to_bits());
        // Each swapped anchor gives a distinct answer: 1.5 with the average anchor read for the
        // sampled one, 2.0 the other way round (the end stays inside the wider threshold).
        assert_eq!(
            Window {
                sampled_from: two_anchor.average_from,
                ..two_anchor
            }
            .as_histogram()
            .to_bits(),
            1.5f64.to_bits()
        );
        assert_eq!(
            Window {
                average_from: two_anchor.sampled_from,
                ..two_anchor
            }
            .as_histogram()
            .to_bits(),
            2.0f64.to_bits()
        );
    }

    #[test]
    fn a_synthetic_zero_moves_only_the_sampled_anchor() {
        // Zero at 1000ms, samples at 2000ms and 3000ms: both ends fall back to half the 1000ms
        // average interval and the zero point takes the start to 0: (2000 + 0 + 500) / 2000.
        // Averaging from the zero instead gives (2000 + 0 + 1500) / 2000 = 1.75.
        let window = Window {
            sampled_from: 1_000,
            average_from: 2_000,
            last: 3_000,
            samples_minus_one: 1,
            eval_ts: 4_500,
            range_ms: 4_000,
            is_counter: true,
            is_rate: false,
            zero_point: Some(0.0),
        };
        assert_eq!(window.as_histogram().to_bits(), 1.25f64.to_bits());
        assert_eq!(
            Window {
                is_rate: true,
                ..window
            }
            .as_histogram()
            .to_bits(),
            (1.25f64 / 4.0).to_bits()
        );
        assert_eq!(
            Window {
                average_from: 1_000,
                ..window
            }
            .as_histogram()
            .to_bits(),
            1.75f64.to_bits()
        );
        assert_eq!(window.as_float().to_bits(), 1.5f64.to_bits());

        // One real sample leaves no average interval: the factor is the identity.
        let single = Window {
            sampled_from: 1_000,
            average_from: 2_000,
            last: 2_000,
            samples_minus_one: 0,
            ..window
        };
        assert_eq!(single.as_histogram().to_bits(), 1.0f64.to_bits());
        assert_eq!(
            Window {
                is_rate: true,
                ..single
            }
            .as_histogram()
            .to_bits(),
            (1.0f64 / 4.0).to_bits()
        );
    }
}
