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

//! Range functions over windows that hold native histogram samples, following the histogram
//! branches of Prometheus' range functions. Windows of floats alone never get here.

use std::borrow::Cow;
use std::cmp::Ordering;

use common_query::promql_annotations::PromqlAnnotationCollector;
use datafusion::error::Result;
use datatypes::series::histogram::CounterResetHint;

use crate::functions::{EdgeKind, count_edges, instant_delta};
use crate::grid_series::GridSample;
use crate::histogram_eval::HistogramAggregate;
use crate::histogram_eval::float_histogram::FloatHistogram;
use crate::histogram_eval::sum_or_avg;
use crate::range_eval::function::{ExtrapolationSpan, extrapolation_factor, seconds};
use crate::range_eval::{FloatWindow, RangeFunction, WindowKernel};

/// Histogram samples of one window at their shifted timestamps, in time order.
type Histograms = [(i64, FloatHistogram)];

/// Orders a window's floats and histograms finer than the millisecond timeline: the absolute
/// position of its first float, and per histogram its window time and the number of floats
/// admitted before it (`base + timestamps.len()` at insertion).
pub(super) type SampleOrder<'a> = (u64, &'a [(i64, u64)]);

/// The window of one field at `eval_ts`, holding `histograms` (not empty) and `floats` when it
/// has any float sample. `order` is present for raw input finer than a millisecond and aligned
/// with `histograms`; without it, shifted timestamps order the two kinds.
#[allow(clippy::too_many_arguments)]
pub(super) fn evaluate(
    function: RangeFunction,
    floats: Option<FloatWindow<'_>>,
    histograms: &Histograms,
    eval_ts: i64,
    range_ms: i64,
    offset_ms: i64,
    kernel: &mut WindowKernel,
    collector: Option<&PromqlAnnotationCollector>,
    order: Option<SampleOrder<'_>>,
) -> Result<Option<GridSample>> {
    use RangeFunction::*;
    if let Some((_, seen_floats)) = order {
        debug_assert_eq!(seen_floats.len(), histograms.len());
    }
    if floats.is_some()
        && !matches!(
            function,
            MinOverTime
                | MaxOverTime
                | StddevOverTime
                | StdvarOverTime
                | QuantileOverTime(_)
                | Deriv
                | PredictLinear(_)
                | DoubleExponentialSmoothing { .. }
                | MadOverTime
                | TsOfMinOverTime
                | TsOfMaxOverTime
                | CountOverTime
                | PresentOverTime
                | LastOverTime
                | FirstOverTime
                | TsOfFirstOverTime
                | TsOfLastOverTime
                | Resets
                | Changes
                | Irate
                | Idelta
        )
    {
        record_warning(
            collector,
            format!(
                "{}: encountered a mix of float and native histogram samples",
                function.name()
            ),
        );
    }
    // Float-only functions ignore the histograms of a mixed window and say so with an info, as
    // the legacy planner's `FloatOnly` set does. `mad_over_time` and `ts_of_{min,max}_over_time`
    // also ignore them but record nothing here, although Prometheus emits
    // HistogramIgnoredInMixedRange for them too (`funcMadOverTime`, `compareOverTime`).
    if floats.is_some()
        && matches!(
            function,
            MinOverTime
                | MaxOverTime
                | StddevOverTime
                | StdvarOverTime
                | QuantileOverTime(_)
                | Deriv
                | PredictLinear(_)
                | DoubleExponentialSmoothing { .. }
        )
    {
        record_info(
            collector,
            format!("{}: ignored native histogram samples", function.name()),
        );
    }
    let float = |value: f64| Some(GridSample::Float(value));
    let (last_ts, last) = &histograms[histograms.len() - 1];
    let (first_ts, first) = &histograms[0];
    Ok(match function {
        // Prometheus reads only the floats of these.
        MinOverTime
        | MaxOverTime
        | StddevOverTime
        | StdvarOverTime
        | QuantileOverTime(_)
        | Deriv
        | PredictLinear(_)
        | DoubleExponentialSmoothing { .. }
        | MadOverTime
        | TsOfMinOverTime
        | TsOfMaxOverTime => floats.and_then(kernel).map(GridSample::Float),
        CountOverTime => {
            float((floats.map_or(0, |window| window.values.len()) + histograms.len()) as f64)
        }
        PresentOverTime => float(1.0),
        LastOverTime => match floats {
            Some(window)
                if float_order(
                    order,
                    window.timestamps[window.timestamps.len() - 1],
                    window.timestamps.len() - 1,
                    *last_ts,
                    histograms.len() - 1,
                ) == Ordering::Greater =>
            {
                float(window.values[window.values.len() - 1])
            }
            _ => Some(GridSample::Histogram(Box::new(last.clone()))),
        },
        FirstOverTime => match floats {
            Some(window)
                if float_order(order, window.timestamps[0], 0, *first_ts, 0) == Ordering::Less =>
            {
                float(window.values[0])
            }
            _ => Some(GridSample::Histogram(Box::new(first.clone()))),
        },
        TsOfFirstOverTime => {
            let ts = floats.map_or(*first_ts, |window| window.timestamps[0].min(*first_ts));
            float(seconds(ts - offset_ms))
        }
        // Go takes the max with 0 for a kind of sample the window does not have.
        TsOfLastOverTime => {
            let histogram_ts = last_ts - offset_ms;
            let ts = match floats {
                Some(window) => {
                    (window.timestamps.last().expect("not empty") - offset_ms).max(histogram_ts)
                }
                None => histogram_ts.max(0),
            };
            float(seconds(ts))
        }
        Resets => float(edges(floats, histograms, EdgeKind::Resets, offset_ms, order)? as f64),
        Changes => float(edges(floats, histograms, EdgeKind::Changes, offset_ms, order)? as f64),
        SumOverTime | AvgOverTime if floats.is_none() => {
            let op = if function == SumOverTime {
                HistogramAggregate::Sum
            } else {
                HistogramAggregate::Avg
            };
            if has_contradictory_reset_hints(histograms.iter().map(|(_, h)| h)) {
                record_warning(
                    collector,
                    format!(
                        "{}: native histogram counter reset hints contradict",
                        function.name()
                    ),
                );
            }
            // `None` is the mixed-bucket drop; the flag reports a custom-bucket reconciliation.
            let (result, custom_reconciled) =
                sum_or_avg(op, histograms.iter().map(|(_, h)| Ok(h.clone())), None)?;
            if result.is_none() {
                record_warning(
                    collector,
                    format!(
                        "{}: dropped native histogram range with incompatible schemas",
                        function.name()
                    ),
                );
            }
            if custom_reconciled {
                record_info(
                    collector,
                    format!(
                        "{}: reconciled native histograms with different custom buckets",
                        function.name()
                    ),
                );
            }
            result.map(|h| GridSample::Histogram(Box::new(h)))
        }
        Rate | Increase if floats.is_none() && histograms.len() == 1 => {
            let (first_ts, first) = &histograms[0];
            let range_start = i128::from(eval_ts) - i128::from(range_ms);
            if first.start_timestamp.is_some_and(|start| {
                start != 0
                    && start.checked_add(offset_ms).is_some_and(|shifted_start| {
                        let shifted_start = i128::from(shifted_start);
                        range_start < shifted_start && shifted_start < i128::from(*first_ts)
                    })
            }) {
                record_histogram_flavor_warning(collector, function, histograms);
                let mut result = first.clone();
                let factor = if function == Rate {
                    1.0 / seconds(range_ms)
                } else {
                    1.0
                };
                result.mul(factor);
                result.reset_hint = CounterResetHint::Gauge;
                Some(GridSample::Histogram(Box::new(result)))
            } else {
                None
            }
        }
        Rate | Increase | Delta if floats.is_none() && histograms.len() > 1 => {
            let is_counter = function != Delta;
            record_histogram_flavor_warning(collector, function, histograms);
            record_histogram_pair_annotations(collector, function, histograms);
            let range_start = i128::from(eval_ts) - i128::from(range_ms);
            let synthetic_zero = is_counter
                .then_some(first.start_timestamp)
                .flatten()
                .and_then(|start| start.checked_add(offset_ms).map(|shifted| (start, shifted)))
                .filter(|(start, shifted)| {
                    *start != 0
                        && range_start < i128::from(*shifted)
                        && i128::from(*shifted) < i128::from(*first_ts)
                })
                .map(|(_, shifted)| shifted);
            let Some(mut result) = histogram_rate(histograms, is_counter, offset_ms)? else {
                record_warning(
                    collector,
                    format!(
                        "{}: dropped native histogram range with incompatible schemas",
                        function.name()
                    ),
                );
                return Ok(None);
            };
            let effective_first_ts = synthetic_zero.unwrap_or(*first_ts);
            if *last_ts <= effective_first_ts {
                return Ok(None);
            }
            // A synthetic zero is the counter's zero point, so nothing is extrapolated before it.
            let zero_point = if synthetic_zero.is_some() {
                Some(0.0)
            } else {
                (is_counter && result.count > 0.0 && first.count >= 0.0)
                    .then(|| first.count / result.count)
            };
            // The sampled interval starts at the synthetic zero; the average interval stays
            // between the real samples.
            let factor = extrapolation_factor(
                ExtrapolationSpan {
                    sampled_from: effective_first_ts,
                    average_from: *first_ts,
                    last: *last_ts,
                    samples_minus_one: histograms.len() - 1,
                },
                eval_ts,
                range_ms,
                is_counter,
                function == Rate,
                zero_point,
            );
            if synthetic_zero.is_some() && result.add(first).is_err() {
                record_warning(
                    collector,
                    format!(
                        "{}: dropped native histogram range with incompatible schemas",
                        function.name()
                    ),
                );
                return Ok(None);
            }
            result.mul(factor);
            Some(GridSample::Histogram(Box::new(result)))
        }
        Irate | Idelta => {
            let Some((previous, last)) = last_two_samples(floats, histograms, order) else {
                return Ok(None);
            };
            match (previous, last) {
                ((_, Sample::Float(_)), (_, Sample::Float(_))) => {}
                ((previous_ts, Sample::Histogram(_)), (last_ts, Sample::Histogram(_))) => {
                    let tail_histograms = &histograms[histograms.len() - 2..];
                    record_histogram_flavor_warning(collector, function, tail_histograms);
                    if last_ts > previous_ts {
                        record_histogram_pair_annotations(collector, function, tail_histograms);
                    }
                }
                _ => record_warning(
                    collector,
                    format!(
                        "{}: encountered a mix of float and native histogram samples in the last two points",
                        function.name()
                    ),
                ),
            }
            let result = if function == Irate {
                last_two::<true>(previous, last, offset_ms)?
            } else {
                last_two::<false>(previous, last, offset_ms)?
            };
            if result.is_none()
                && let (
                    (previous_ts, Sample::Histogram(previous)),
                    (last_ts, Sample::Histogram(last)),
                ) = (previous, last)
                && last_ts > previous_ts
                && previous.uses_custom_buckets() != last.uses_custom_buckets()
            {
                record_warning(
                    collector,
                    format!(
                        "{}: dropped native histogram range with incompatible schemas",
                        function.name()
                    ),
                );
            }
            result
        }
        // Mixed windows (already warned about above), and rates over too few histograms.
        SumOverTime | AvgOverTime | Rate | Increase | Delta => None,
    })
}

fn record_warning(collector: Option<&PromqlAnnotationCollector>, message: String) {
    if let Some(collector) = collector {
        collector.record_warning(message);
    }
}
fn record_info(collector: Option<&PromqlAnnotationCollector>, message: String) {
    if let Some(collector) = collector {
        collector.record_info(message);
    }
}
fn has_contradictory_reset_hints<'a>(
    samples: impl IntoIterator<Item = &'a FloatHistogram>,
) -> bool {
    let mut saw_counter = false;
    let mut saw_not_counter = false;
    for histogram in samples {
        saw_counter |= histogram.reset_hint == CounterResetHint::CounterReset;
        saw_not_counter |= histogram.reset_hint == CounterResetHint::NotCounterReset;
    }
    saw_counter && saw_not_counter
}

/// Warns when a counter function reads a gauge histogram, or a gauge function reads a counter
/// histogram at either end of the window.
fn record_histogram_flavor_warning(
    collector: Option<&PromqlAnnotationCollector>,
    function: RangeFunction,
    histograms: &Histograms,
) {
    let is_counter = matches!(
        function,
        RangeFunction::Rate | RangeFunction::Increase | RangeFunction::Irate
    );
    let wrong_flavor = if is_counter {
        histograms
            .iter()
            .any(|(_, histogram)| histogram.reset_hint == CounterResetHint::Gauge)
    } else {
        histograms
            .first()
            .is_some_and(|(_, histogram)| histogram.reset_hint != CounterResetHint::Gauge)
            || histograms
                .last()
                .is_some_and(|(_, histogram)| histogram.reset_hint != CounterResetHint::Gauge)
    };
    if wrong_flavor {
        let expected = if is_counter { "counter" } else { "gauge" };
        record_warning(
            collector,
            format!(
                "{}: native histogram input should be a {expected} histogram",
                function.name()
            ),
        );
    }
}

fn record_histogram_pair_annotations(
    collector: Option<&PromqlAnnotationCollector>,
    function: RangeFunction,
    histograms: &Histograms,
) {
    let reconciled = histograms.windows(2).any(|pair| {
        pair[0].1.uses_custom_buckets()
            && pair[1].1.uses_custom_buckets()
            && pair[0].1.custom_values != pair[1].1.custom_values
    });
    if reconciled {
        record_info(
            collector,
            format!(
                "{}: reconciled native histograms with different custom buckets",
                function.name()
            ),
        );
    }
}

/// One sample of a window, in the order Prometheus merges floats and histograms.
#[derive(Clone, Copy)]
enum Sample<'a> {
    Float(f64),
    Histogram(&'a FloatHistogram),
}

/// Orders the float at `float_index` against the histogram at `histogram_index`.
///
/// With [`SampleOrder`], a float precedes a histogram when its absolute position is below the
/// number of floats the histogram saw at insertion; equality is a float admitted after it. A
/// tie can otherwise occur only on the millisecond path, which keeps the histogram first.
fn float_order(
    order: Option<SampleOrder<'_>>,
    float_timestamp: i64,
    float_index: usize,
    histogram_timestamp: i64,
    histogram_index: usize,
) -> Ordering {
    match order {
        Some((first_float, histograms)) => {
            if first_float + (float_index as u64) < histograms[histogram_index].1 {
                Ordering::Less
            } else {
                Ordering::Greater
            }
        }
        None => float_timestamp.cmp(&histogram_timestamp),
    }
}

/// The samples of both kinds in time order.
fn merged<'a>(
    floats: Option<FloatWindow<'a>>,
    histograms: &'a Histograms,
    order: Option<SampleOrder<'a>>,
) -> impl Iterator<Item = (i64, Sample<'a>)> {
    let (float_timestamps, float_values): (&'a [i64], &'a [f64]) = match floats {
        Some(window) => (window.timestamps, window.values),
        None => (&[], &[]),
    };
    let mut float_index = 0;
    let mut histogram_index = 0;
    std::iter::from_fn(move || {
        let float = float_timestamps
            .get(float_index)
            .map(|&timestamp| (timestamp, Sample::Float(float_values[float_index])));
        let histogram = histograms
            .get(histogram_index)
            .map(|(timestamp, histogram)| (*timestamp, Sample::Histogram(histogram)));
        let take_float = match (float, histogram) {
            (Some((float_ts, _)), Some((histogram_ts, _))) => {
                float_order(order, float_ts, float_index, histogram_ts, histogram_index)
                    == Ordering::Less
            }
            (Some(_), None) => true,
            _ => false,
        };
        if take_float {
            let float = float?;
            float_index += 1;
            Some(float)
        } else {
            let histogram = histogram?;
            histogram_index += 1;
            Some(histogram)
        }
    })
}

/// Prometheus `funcResets` and `funcChanges` over floats and histograms: a change of kind
/// counts as one edge.
fn edges(
    floats: Option<FloatWindow<'_>>,
    histograms: &Histograms,
    kind: EdgeKind,
    offset_ms: i64,
    order: Option<SampleOrder<'_>>,
) -> Result<u64> {
    let mut count = 0;
    let mut previous: Option<(i64, Sample<'_>)> = None;
    for (timestamp, current) in merged(floats, histograms, order) {
        if let Some((previous_ts, previous)) = previous {
            count += match (previous, current) {
                (Sample::Float(a), Sample::Float(b)) => count_edges(&[a, b], kind),
                (Sample::Histogram(a), Sample::Histogram(b)) => u64::from(match kind {
                    // A start timestamp inside the window also witnesses a reset. A
                    // gauge-to-counter edge is not one, unlike in the legacy planner: Prometheus
                    // answers 0 for golden case `resets 25000 0` in `histogram_cases.txt`.
                    EdgeKind::Resets => {
                        b.detect_counter_reset_shifted(a, previous_ts, timestamp, offset_ms)
                    }
                    EdgeKind::Changes => !b.equals(a),
                }),
                _ => 1,
            };
        }
        previous = Some((timestamp, current));
    }
    Ok(count)
}

/// The last two samples of a window in order; `None` when it holds fewer than two. Only the last
/// two floats and histograms are merged, with `order` adjusted to the sliced indices.
fn last_two_samples<'a>(
    floats: Option<FloatWindow<'a>>,
    histograms: &'a Histograms,
    order: Option<SampleOrder<'a>>,
) -> Option<((i64, Sample<'a>), (i64, Sample<'a>))> {
    let float_start = floats
        .as_ref()
        .map_or(0, |window| window.values.len().saturating_sub(2));
    let histogram_start = histograms.len().saturating_sub(2);
    let tail_floats: Option<FloatWindow<'a>> = floats.map(|window| FloatWindow {
        timestamps: &window.timestamps[float_start..],
        values: &window.values[float_start..],
        ..window
    });
    let tail_histograms: &'a Histograms = &histograms[histogram_start..];
    let tail_order: Option<SampleOrder<'a>> = order.map(|(first_float, seen_floats)| {
        (
            first_float + float_start as u64,
            &seen_floats[histogram_start..],
        )
    });
    let mut previous = None;
    let mut last = None;
    for sample in merged(tail_floats, tail_histograms, tail_order) {
        previous = last;
        last = Some(sample);
    }
    Some((previous?, last?))
}

/// Prometheus `instantValue` over the last two samples of either kind; a float and a histogram
/// give nothing.
fn last_two<const IS_RATE: bool>(
    previous: (i64, Sample<'_>),
    last: (i64, Sample<'_>),
    offset_ms: i64,
) -> Result<Option<GridSample>> {
    Ok(match (previous, last) {
        ((prev_ts, Sample::Float(prev)), (last_ts, Sample::Float(last))) => {
            instant_delta::<IS_RATE>((prev_ts, prev), (last_ts, last)).map(GridSample::Float)
        }
        ((prev_ts, Sample::Histogram(prev)), (last_ts, Sample::Histogram(last))) => {
            let interval = last_ts - prev_ts;
            if interval == 0 {
                return Ok(None);
            }
            let mut result = last.clone();
            // On a reset (start timestamp included) `irate` takes the last histogram as is;
            // `idelta` is a plain difference.
            if !IS_RATE || !last.detect_counter_reset_shifted(prev, prev_ts, last_ts, offset_ms) {
                if result.uses_custom_buckets() != prev.uses_custom_buckets() {
                    return Ok(None);
                }
                result.sub(prev)?;
            }
            result.reset_hint = CounterResetHint::Gauge;
            result.compact();
            if IS_RATE {
                result.div(interval as f64 / 1000.0);
            }
            Some(GridSample::Histogram(Box::new(result)))
        }
        _ => None,
    })
}

/// Prometheus `histogramRate`: the increase from the first to the last histogram, adding back
/// what counter resets dropped. `None` when the histograms mix exponential and custom buckets.
fn histogram_rate(
    points: &Histograms,
    is_counter: bool,
    offset_ms: i64,
) -> Result<Option<FloatHistogram>> {
    let last = &points[points.len() - 1].1;
    let mut prev = Cow::Borrowed(&points[0].1);
    let mut uses_custom_buckets = prev.uses_custom_buckets();
    // A reset between the first two samples, by counts or start timestamps, makes the first one
    // irrelevant, layout included.
    if is_counter {
        let (second_ts, second) = &points[1];
        if second.detect_counter_reset_shifted(&prev, points[0].0, *second_ts, offset_ms) {
            prev = Cow::Owned(second.empty_like());
            uses_custom_buckets = second.uses_custom_buckets();
        }
    }
    if last.uses_custom_buckets() != uses_custom_buckets {
        return Ok(None);
    }
    let mut min_schema = last.schema.min(prev.schema);
    if is_counter {
        for (_, current) in &points[1..points.len() - 1] {
            min_schema = min_schema.min(current.schema);
            if current.uses_custom_buckets() != uses_custom_buckets {
                return Ok(None);
            }
        }
    }
    let mut result = last.copy_to_schema(min_schema)?;
    result.sub(&prev)?;
    if is_counter {
        for (index, (current_ts, current)) in points.iter().enumerate().skip(1) {
            if current.detect_counter_reset_shifted(
                &prev,
                points[index - 1].0,
                *current_ts,
                offset_ms,
            ) {
                result.add(&prev)?;
            }
            prev = Cow::Borrowed(current);
        }
    }
    result.reset_hint = CounterResetHint::Gauge;
    result.compact();
    Ok(Some(result))
}

#[cfg(test)]
mod tests {
    use datatypes::series::histogram::{BucketSideView, HistogramView};

    use super::*;

    const EVAL_TS: i64 = 3_000;
    const RANGE_MS: i64 = 3_000;

    fn histogram(schema: i32, count: f64, reset_hint: CounterResetHint) -> FloatHistogram {
        let offsets = [0];
        let lengths = [1];
        let buckets = [count];
        FloatHistogram::try_from_view(&HistogramView {
            schema,
            zero_threshold: 0.0,
            zero_count: 0.0,
            count,
            sum: count,
            reset_hint,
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
        .unwrap()
    }

    fn gauge_triple() -> [(i64, FloatHistogram); 3] {
        [
            (1_000, histogram(0, 1.0, CounterResetHint::Gauge)),
            (2_000, histogram(0, 3.0, CounterResetHint::Gauge)),
            (3_000, histogram(0, 7.0, CounterResetHint::Gauge)),
        ]
    }

    fn evaluate_with_order(
        function: RangeFunction,
        floats: Option<FloatWindow<'_>>,
        histograms: &[(i64, FloatHistogram)],
        order: Option<SampleOrder<'_>>,
    ) -> (Option<GridSample>, Vec<String>) {
        let collector = PromqlAnnotationCollector::default();
        let mut kernel: WindowKernel = Box::new(|_| None);
        let result = evaluate(
            function,
            floats,
            histograms,
            EVAL_TS,
            RANGE_MS,
            0,
            &mut kernel,
            Some(&collector),
            order,
        )
        .unwrap();
        let mut warnings = Vec::new();
        collector.append_to(&mut warnings, &mut Vec::new());
        (result, warnings)
    }

    fn evaluate_pair(
        function: RangeFunction,
        prev_ts: i64,
        last_ts: i64,
        prev: FloatHistogram,
        last: FloatHistogram,
    ) -> (Option<GridSample>, Vec<String>) {
        let histograms = [(prev_ts, prev), (last_ts, last)];
        evaluate_with_order(function, None, &histograms, None)
    }

    fn float_window<'a>(timestamps: &'a [i64], values: &'a [f64]) -> FloatWindow<'a> {
        FloatWindow {
            timestamps,
            values,
            counter_resets: &[],
            eval_ts: EVAL_TS,
            range_ms: RANGE_MS,
            parameter: None,
        }
    }

    #[test]
    fn irate_and_idelta_answer_nothing_for_same_millisecond_histograms() {
        for (function, hint) in [
            (RangeFunction::Irate, CounterResetHint::NotCounterReset),
            (RangeFunction::Idelta, CounterResetHint::Gauge),
        ] {
            let (result, warnings) = evaluate_pair(
                function,
                1_000,
                1_000,
                histogram(0, 6.0, hint),
                histogram(0, 7.0, hint),
            );
            assert!(
                result.is_none(),
                "{} answered on a zero interval",
                function.name()
            );
            assert!(
                warnings.is_empty(),
                "{} on a zero interval annotated {warnings:?}",
                function.name()
            );
        }
    }

    #[test]
    fn irate_and_idelta_keep_their_ordinary_interval_answers() {
        for (function, hint, expected) in [
            (RangeFunction::Irate, CounterResetHint::NotCounterReset, 2.0),
            (RangeFunction::Idelta, CounterResetHint::Gauge, 4.0),
        ] {
            let (result, warnings) = evaluate_pair(
                function,
                1_000,
                3_000,
                histogram(0, 3.0, hint),
                histogram(0, 7.0, hint),
            );
            assert!(
                warnings.is_empty(),
                "{} on an ordinary interval annotated {warnings:?}",
                function.name()
            );
            let Some(GridSample::Histogram(histogram)) = result else {
                panic!("{} expected a histogram answer", function.name());
            };
            assert_eq!(histogram.count, expected, "{}", function.name());
            assert_eq!(histogram.reset_hint, CounterResetHint::Gauge);
        }
    }

    #[test]
    fn incompatible_schemas_on_an_ordinary_interval_still_annotate() {
        let (result, warnings) = evaluate_pair(
            RangeFunction::Idelta,
            1_000,
            2_000,
            histogram(0, 3.0, CounterResetHint::Gauge),
            histogram(-53, 7.0, CounterResetHint::Gauge),
        );
        assert!(result.is_none());
        assert!(
            warnings
                .iter()
                .any(|warning| warning.contains("incompatible schemas")),
            "expected the schema warning, got {warnings:?}"
        );
    }

    #[test]
    fn first_and_last_follow_float_positions_when_milliseconds_tie() {
        let timestamps = [1_000];
        let values = [1.5];
        let histograms = [(1_000, histogram(0, 7.0, CounterResetHint::Gauge))];
        let earlier_seen = [(1_000, 4)];
        let float_earlier = Some((3, &earlier_seen[..]));
        let first = evaluate_with_order(
            RangeFunction::FirstOverTime,
            Some(float_window(&timestamps, &values)),
            &histograms,
            float_earlier,
        )
        .0;
        assert!(matches!(first, Some(GridSample::Float(value)) if value == 1.5));
        let last = evaluate_with_order(
            RangeFunction::LastOverTime,
            Some(float_window(&timestamps, &values)),
            &histograms,
            float_earlier,
        )
        .0;
        assert!(matches!(last, Some(GridSample::Histogram(histogram)) if histogram.count == 7.0));

        let later_seen = [(1_000, 3)];
        let float_later = Some((3, &later_seen[..]));
        let first = evaluate_with_order(
            RangeFunction::FirstOverTime,
            Some(float_window(&timestamps, &values)),
            &histograms,
            float_later,
        )
        .0;
        assert!(matches!(first, Some(GridSample::Histogram(histogram)) if histogram.count == 7.0));
        let last = evaluate_with_order(
            RangeFunction::LastOverTime,
            Some(float_window(&timestamps, &values)),
            &histograms,
            float_later,
        )
        .0;
        assert!(matches!(last, Some(GridSample::Float(value)) if value == 1.5));

        for function in [RangeFunction::FirstOverTime, RangeFunction::LastOverTime] {
            let sample = evaluate_with_order(
                function,
                Some(float_window(&timestamps, &values)),
                &histograms,
                None,
            )
            .0;
            assert!(
                matches!(sample, Some(GridSample::Histogram(histogram)) if histogram.count == 7.0)
            );
        }
    }

    #[test]
    fn edges_follow_float_positions_when_milliseconds_tie() {
        let histograms = [
            (1_000, histogram(0, 1.0, CounterResetHint::NotCounterReset)),
            (1_000, histogram(0, 1.0, CounterResetHint::NotCounterReset)),
            (1_000, histogram(0, 2.0, CounterResetHint::NotCounterReset)),
        ];
        let timestamps = [1_000];
        let values = [5.0];
        // Float at 10: after the first histogram (saw 10), before the other two (saw 11).
        let seen = [(1_000, 10), (1_000, 11), (1_000, 11)];
        let order = Some((10, &seen[..]));
        let changes = evaluate_with_order(
            RangeFunction::Changes,
            Some(float_window(&timestamps, &values)),
            &histograms,
            order,
        )
        .0;
        assert!(matches!(changes, Some(GridSample::Float(value)) if value == 3.0));
        let resets = evaluate_with_order(
            RangeFunction::Resets,
            Some(float_window(&timestamps, &values)),
            &histograms,
            order,
        )
        .0;
        assert!(matches!(resets, Some(GridSample::Float(value)) if value == 2.0));

        let changes = evaluate_with_order(
            RangeFunction::Changes,
            Some(float_window(&timestamps, &values)),
            &histograms,
            None,
        )
        .0;
        assert!(matches!(changes, Some(GridSample::Float(value)) if value == 2.0));
        let resets = evaluate_with_order(
            RangeFunction::Resets,
            Some(float_window(&timestamps, &values)),
            &histograms,
            None,
        )
        .0;
        assert!(matches!(resets, Some(GridSample::Float(value)) if value == 1.0));
    }

    #[test]
    fn last_two_adjusts_float_positions_when_slicing_the_tail() {
        let histograms = gauge_triple();
        let timestamps = [1_000, 2_000, 3_000];
        let values = [1.0, 2.0, 3.0];
        // Floats at positions 10..=12; the histograms saw 11, 12 and 13 floats.
        let seen = [(1_000, 11), (2_000, 12), (3_000, 13)];
        let order = Some((10, &seen[..]));
        let (result, warnings) = evaluate_with_order(
            RangeFunction::Idelta,
            Some(float_window(&timestamps, &values)),
            &histograms,
            order,
        );
        assert!(result.is_none());
        assert!(
            warnings
                .iter()
                .any(|warning| warning.contains("last two points")),
            "expected the mixed-tail warning, got {warnings:?}"
        );
    }

    #[test]
    fn last_two_adjusts_histogram_positions_when_slicing_the_tail() {
        let histograms = gauge_triple();
        let timestamps = [1_000, 2_000];
        let values = [1.0, 2.0];
        // Floats at 10 and 11; the histograms saw 10, 12 and 12 floats.
        let seen = [(1_000, 10), (2_000, 12), (3_000, 12)];
        let order = Some((10, &seen[..]));
        let (result, warnings) = evaluate_with_order(
            RangeFunction::Idelta,
            Some(float_window(&timestamps, &values)),
            &histograms,
            order,
        );
        assert!(
            warnings.is_empty(),
            "a histogram tail with gauge hints annotated {warnings:?}"
        );
        let Some(GridSample::Histogram(histogram)) = result else {
            panic!("expected the last two histograms to answer");
        };
        assert_eq!(histogram.count, 4.0);
    }

    #[test]
    fn annotations_read_the_actual_last_two_floats_not_histogram_hints() {
        let histograms = [
            (1_000, histogram(0, 3.0, CounterResetHint::Gauge)),
            (1_001, histogram(0, 7.0, CounterResetHint::Gauge)),
        ];
        let timestamps = [2_000, 3_000];
        let values = [1.0, 2.0];
        // Floats at 10 and 11 are after both histograms, which saw 10 floats.
        let seen = [(1_000, 10), (1_001, 10)];
        let order = Some((10, &seen[..]));
        let (result, warnings) = evaluate_with_order(
            RangeFunction::Irate,
            Some(float_window(&timestamps, &values)),
            &histograms,
            order,
        );
        assert!(
            warnings.is_empty(),
            "a float tail annotated from histogram hints: {warnings:?}"
        );
        assert!(matches!(result, Some(GridSample::Float(value)) if value == 1.0));
    }

    #[test]
    fn annotations_warn_only_about_a_mixed_last_two() {
        let histograms = [
            (1_000, histogram(0, 3.0, CounterResetHint::Gauge)),
            (3_000, histogram(0, 7.0, CounterResetHint::Gauge)),
        ];
        let timestamps = [2_000];
        let values = [1.0];
        // The float at 10 lies after the first histogram (saw 10) and before the second (saw 11).
        let seen = [(1_000, 10), (3_000, 11)];
        let order = Some((10, &seen[..]));
        let (result, warnings) = evaluate_with_order(
            RangeFunction::Irate,
            Some(float_window(&timestamps, &values)),
            &histograms,
            order,
        );
        assert!(result.is_none());
        assert_eq!(warnings.len(), 1, "unexpected annotations: {warnings:?}");
        assert!(warnings[0].contains("last two points"));
    }

    #[test]
    fn incompatible_schemas_annotate_when_the_last_two_are_histograms_in_a_mixed_window() {
        let histograms = [
            (2_000, histogram(0, 3.0, CounterResetHint::Gauge)),
            (3_000, histogram(-53, 7.0, CounterResetHint::Gauge)),
        ];
        let timestamps = [1_000];
        let values = [1.0];
        // The float at 10 precedes both histograms, which saw 11 floats.
        let seen = [(2_000, 11), (3_000, 11)];
        let order = Some((10, &seen[..]));
        let (result, warnings) = evaluate_with_order(
            RangeFunction::Idelta,
            Some(float_window(&timestamps, &values)),
            &histograms,
            order,
        );
        assert!(result.is_none());
        assert!(
            warnings
                .iter()
                .any(|warning| warning.contains("incompatible schemas")),
            "expected the schema warning, got {warnings:?}"
        );
    }
}
