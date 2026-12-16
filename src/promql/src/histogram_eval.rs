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

//! Histogram functions over evaluated series: `histogram_quantile` and `histogram_fraction` over
//! classic and native histograms (Prometheus `funcHistogramQuantile`, `funcHistogramFraction`
//! and `resetHistograms`), and `histogram_count`, `histogram_sum`, `histogram_avg`,
//! `histogram_stddev` and `histogram_stdvar` over native histograms.

mod aggregate;
mod bounds;
mod classic;
pub(crate) mod float_histogram;
pub(crate) mod legacy_bridge;
mod native;
#[cfg(test)]
mod tests;

use std::collections::HashMap;
use std::sync::Arc;

use common_query::native_histogram::NativeHistogramQuantileInfo;
use common_query::promql_annotations::PromqlAnnotationCollector;
use datafusion::error::{DataFusionError, Result};
use datatypes::series::SeriesLabels;
use datatypes::series::histogram::HistogramView;
use datatypes::series::samples::{DenseSamplesRef, RowCursor, SampleRef, Series, SeriesSchema};
use datatypes::series::time::{TimeAxis, union_positions};

pub(crate) use aggregate::{HistogramAggregate, sum_or_avg};

use crate::go_format::format_open_metrics_float;
use crate::go_sort;
use crate::grid_series::{
    GridSeriesBuilder, LabelSet, METADATA_LABELS, external, label_set, merge_same_labelset,
};
use crate::map::validate_grid_series;

pub(crate) const BUCKET_LABEL: &str = "le";

/// Labels left out of the routing key, so histogram inputs that can produce the same output meet
/// at one partition. The kernel still groups by the metadata labels before dropping them; `le` is
/// removed before grouping.
pub(crate) const HISTOGRAM_ROUTING_EXCLUDED_LABELS: [&str; 4] =
    [BUCKET_LABEL, "__name__", "__type__", "__unit__"];

/// `histogram_quantile` or `histogram_fraction` with its constant arguments.
#[derive(Debug, Clone, Copy, serde::Serialize, serde::Deserialize)]
pub enum HistogramFunction {
    /// `histogram_quantile(q, v)`.
    Quantile(f64),
    /// `histogram_fraction(lower, upper, v)`.
    Fraction { lower: f64, upper: f64 },
}

/// `histogram_quantiles(v, label, q...)`: [`evaluate_histograms`] with `Quantile(q)` for each
/// `q`, each result labelled with `label` set to `q` as Prometheus' `FormatOpenMetricsFloat`
/// writes it. Results that then share a label set merge as [`merge_same_labelset`] does, so a
/// repeated `q`, or a `label` that overwrites the label telling two histograms apart, fails at a
/// point both hold. Each `q` is a constant; a per-step quantile is not supported here.
pub fn histogram_quantiles(
    label: &str,
    quantiles: &[f64],
    schema: &Arc<SeriesSchema>,
    series: &[Series],
) -> Result<Vec<Series>> {
    let mut output = Vec::new();
    for &quantile in quantiles {
        let value: Arc<str> = Arc::from(format_open_metrics_float(quantile));
        for mut result in
            evaluate_histograms(HistogramFunction::Quantile(quantile), schema, series)?
        {
            result.metric.set(label, value.clone()).map_err(external)?;
            output.push(result);
        }
    }
    merge_same_labelset(schema, output)
}

/// Evaluates `function` over the classic and native histograms in `series`.
///
/// Float series with the same labels other than `le` form a classic histogram; a float series
/// whose `le` does not parse is ignored. Native histogram samples are evaluated one by one. At a
/// point where a native histogram and classic buckets with the same labels (`le` aside) are both
/// present, neither is evaluated. Each field is evaluated on its own. Classic results drop
/// `le`; all results drop `__name__`, `__type__` and `__unit__`. Series that then share a label
/// set are merged as [`merge_same_labelset`] does.
pub fn evaluate_histograms(
    function: HistogramFunction,
    schema: &Arc<SeriesSchema>,
    series: &[Series],
) -> Result<Vec<Series>> {
    evaluate_histograms_with_annotations(function, schema, series, None, None)
}

/// Per-grid-point arguments to a classic or native histogram function.
#[derive(Debug, Clone, Copy)]
pub struct HistogramParameters<'a> {
    pub quantile: Option<&'a [Option<f64>]>,
    pub lower: Option<&'a [Option<f64>]>,
    pub upper: Option<&'a [Option<f64>]>,
}

/// Evaluates `function` with optional per-point scalar arguments, reporting what it drops to
/// `collector`. A missing parameter value suppresses the output at that point, matching aggregate
/// quantile's missing-q behavior.
pub(crate) fn evaluate_histograms_with_annotations(
    function: HistogramFunction,
    schema: &Arc<SeriesSchema>,
    series: &[Series],
    parameters: Option<HistogramParameters<'_>>,
    collector: Option<&PromqlAnnotationCollector>,
) -> Result<Vec<Series>> {
    // Groups keep first-arrival order so the output order is deterministic.
    let mut index: HashMap<LabelSet, usize> = HashMap::new();
    let mut groups: Vec<Group<'_>> = Vec::new();
    let mut group_of = |metric: SeriesLabels| {
        *index.entry(label_set(&metric)).or_insert_with(|| {
            groups.push(Group::new(metric));
            groups.len() - 1
        })
    };
    let mut members: Vec<(usize, Option<f64>, &Series)> = Vec::new();
    for series in series {
        grid_axis(series)?;
        if let Some(upper_bound) = series
            .metric
            .get(BUCKET_LABEL)
            .and_then(classic::parse_bound)
        {
            let mut metric = series.metric.clone();
            metric.remove(BUCKET_LABEL);
            members.push((group_of(metric), Some(upper_bound), series));
        }
        if has_histograms(series) {
            members.push((group_of(series.metric.clone()), None, series));
        }
    }
    for (slot, upper_bound, series) in members {
        let group = &mut groups[slot];
        match upper_bound {
            Some(upper_bound) => group.classic.push((upper_bound, series)),
            None => {
                debug_assert!(
                    group.native.is_none(),
                    "one label set carries at most one native histogram series; a second one for \
                     the same label set means the input handed one label set over as several \
                     series, which a gap in the axis is there to avoid"
                );
                group.native = Some(series);
            }
        }
    }

    let mut output = Vec::with_capacity(groups.len());
    let mut builder = GridSeriesBuilder::try_new(schema.clone())?;
    let mut classic_buckets = Vec::new();
    let mut native_buckets = Vec::new();
    let mut values = vec![None; schema.fields.len()];
    for mut group in groups {
        builder.begin_series();
        // Visit only positions some member holds, so sparse groups cost their rows, not their
        // envelope.
        let axes = group
            .classic
            .iter()
            .map(|member| &member.1.time)
            .chain(group.native.map(|native| &native.time));
        // One forward cursor per member and field: classic members first, then the native one.
        let members = group
            .classic
            .iter()
            .map(|&(_, series)| series)
            .chain(group.native);
        let mut cursors: Vec<Vec<RowCursor<'_>>> = members
            .map(|series| series.fields.iter().map(|field| field.cursor()).collect())
            .collect();
        let classic_members = group.classic.len();
        for point in union_positions(axes) {
            for (field, value) in values.iter_mut().enumerate() {
                classic_buckets.clear();
                for (member, &(upper_bound, series)) in group.classic.iter().enumerate() {
                    let count = series.time.row_of(point).and_then(|row| {
                        match cursors[member][field].at(row) {
                            SampleRef::Float(count) => Some(count),
                            _ => None,
                        }
                    });
                    if let Some(count) = count {
                        classic_buckets.push(classic::Bucket { upper_bound, count });
                    }
                }
                // Go sorts the buckets present at each point by `<`: +0 and -0 tie and NaN
                // ties with everything, so which of them coalescing keeps and where a NaN
                // bound lands follow its sort algorithm.
                go_sort::sort_by(&mut classic_buckets, |a, b| a.upper_bound < b.upper_bound);
                let native = group.native.and_then(|series| {
                    let row = series.time.row_of(point)?;
                    match cursors[classic_members][field].at(row) {
                        SampleRef::Histogram(h) => Some(h),
                        _ => None,
                    }
                });
                let argument = |values: Option<&[Option<f64>]>, bound: f64| -> Option<f64> {
                    match values {
                        Some(values) => values.get(point).copied().flatten(),
                        None => Some(bound),
                    }
                };
                let function = match function {
                    HistogramFunction::Quantile(q) => {
                        let Some(q) = argument(parameters.and_then(|p| p.quantile), q) else {
                            *value = None;
                            continue;
                        };
                        HistogramFunction::Quantile(q)
                    }
                    HistogramFunction::Fraction { lower, upper } => {
                        let (Some(lower), Some(upper)) = (
                            argument(parameters.and_then(|p| p.lower), lower),
                            argument(parameters.and_then(|p| p.upper), upper),
                        ) else {
                            *value = None;
                            continue;
                        };
                        HistogramFunction::Fraction { lower, upper }
                    }
                };
                *value = match (native, classic_buckets.is_empty()) {
                    (Some(_), false) => {
                        if let Some(collector) = collector {
                            collector.record_warning(format!("{}: native histogram and classic buckets both present; dropping both", match function {
                                HistogramFunction::Quantile(_) => "histogram_quantile",
                                HistogramFunction::Fraction { .. } => "histogram_fraction",
                            }));
                        }
                        None
                    }
                    (None, true) => None,
                    (Some(h), true) => {
                        let estimate = match function {
                            HistogramFunction::Quantile(q) => {
                                native::quantile(q, &h, &mut native_buckets)?
                            }
                            HistogramFunction::Fraction { lower, upper } => {
                                native::fraction(lower, upper, &h, &mut native_buckets)?
                            }
                        };
                        if let Some(collector) = collector {
                            let info = match function {
                                HistogramFunction::Quantile(q) => {
                                    // A custom histogram's ±Inf bucket answers its bound before
                                    // the kernel checks the rank, so NaNResult can come with a
                                    // finite estimate.
                                    quantile_nan_info(&h, q)
                                        .filter(|info| {
                                            !matches!(info, NativeHistogramQuantileInfo::NaNResult)
                                                || estimate.is_nan()
                                        })
                                        .map(quantile_nan_info_message)
                                }
                                HistogramFunction::Fraction { lower, upper } => {
                                    fraction_excludes_nans(&h, lower, upper)
                                        .then(fraction_nan_info_message)
                                }
                            };
                            if let Some(info) = info {
                                collector.record_info(info);
                            }
                        }
                        Some(estimate)
                    }
                    (None, false) => Some(match function {
                        HistogramFunction::Quantile(q) => {
                            classic::bucket_quantile(q, &mut classic_buckets)
                        }
                        HistogramFunction::Fraction { lower, upper } => {
                            classic::bucket_fraction(lower, upper, &mut classic_buckets)
                        }
                    }),
                };
            }
            builder.push(point, &values)?;
        }
        group.metric.remove_all(&METADATA_LABELS);
        output.extend(builder.finish(group.metric)?);
    }
    merge_same_labelset(schema, output)
}

/// The NaN-observation note the kernel does not report. A NaN observation leaves the sum NaN and
/// the bucket total below the count: the estimate is NaN when the requested rank falls past the
/// bucket total, and skewed otherwise.
pub(crate) fn quantile_nan_info(
    h: &HistogramView<'_>,
    q: f64,
) -> Option<NativeHistogramQuantileInfo> {
    if h.count == 0.0 || !(0.0..=1.0).contains(&q) || !h.sum.is_nan() {
        return None;
    }
    let total = bucket_total(h);
    if total < h.count {
        Some(if total < q * h.count {
            NativeHistogramQuantileInfo::NaNResult
        } else {
            NativeHistogramQuantileInfo::NaNSkew
        })
    } else {
        None
    }
}

/// The info recorded for [`quantile_nan_info`].
pub(crate) fn quantile_nan_info_message(info: NativeHistogramQuantileInfo) -> &'static str {
    match info {
        NativeHistogramQuantileInfo::NaNSkew => {
            "input to histogram_quantile has NaN observations, result is skewed higher"
        }
        NativeHistogramQuantileInfo::NaNResult => {
            "input to histogram_quantile has NaN observations, result is NaN"
        }
    }
}

/// Whether a fraction over `[lower, upper]` excludes NaN observations: they leave the sum NaN
/// and the bucket total below the count. A degenerate fraction (empty histogram, NaN or
/// non-increasing bounds) reports nothing.
pub(crate) fn fraction_excludes_nans(h: &HistogramView<'_>, lower: f64, upper: f64) -> bool {
    h.count != 0.0
        && !lower.is_nan()
        && !upper.is_nan()
        && lower < upper
        && h.sum.is_nan()
        && bucket_total(h) < h.count
}

/// The info recorded when a fraction excludes NaN observations.
pub(crate) fn fraction_nan_info_message() -> &'static str {
    "input to histogram_fraction has NaN observations, which are excluded from all fractions"
}

/// The sum of all bucket counts, in the kernel's forward walk order so rounding matches: negative
/// buckets from the highest index down, the zero bucket, then positive buckets from the lowest up.
fn bucket_total(h: &HistogramView<'_>) -> f64 {
    let mut total = 0.0;
    for count in h.negative.buckets.iter().rev() {
        total += count;
    }
    total += h.zero_count;
    for count in h.positive.buckets {
        total += count;
    }
    total
}

/// The series of one label set (`le` aside): classic buckets, and the series of exactly that
/// label set when it holds native histograms.
struct Group<'a> {
    metric: SeriesLabels,
    classic: Vec<(f64, &'a Series)>,
    native: Option<&'a Series>,
}

impl Group<'_> {
    fn new(metric: SeriesLabels) -> Self {
        Self {
            metric,
            classic: Vec::new(),
            native: None,
        }
    }
}

/// Errors unless `series` is on a grid axis.
fn grid_axis(series: &Series) -> Result<&TimeAxis> {
    if series.time.grid().is_none() {
        return Err(DataFusionError::Execution(
            "histogram functions require evaluated series".into(),
        ));
    }
    Ok(&series.time)
}

fn has_histograms(series: &Series) -> bool {
    series.fields.iter().any(|samples| {
        samples
            .segments()
            .iter()
            .any(|segment| !matches!(segment.dense(), Some(DenseSamplesRef::Float(_))))
    })
}

/// A native histogram as Go's `FloatHistogram.String` writes it, the label value `count_values`
/// gives a histogram sample.
pub(crate) fn histogram_string(h: &HistogramView<'_>) -> Result<String> {
    native::go_string(h)
}

/// A function of one native histogram.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize, Hash)]
pub enum NativeHistogramFunction {
    Count,
    Sum,
    Avg,
    StdDev,
    StdVar,
}

/// Applies `function` to the native histogram samples of `series`; float samples are dropped and
/// so is `__name__`. `None` when the series has no histogram sample. Series that share a label
/// set once their names are dropped must then go through [`merge_same_labelset`].
pub fn map_native_histogram(
    function: NativeHistogramFunction,
    schema: &Arc<SeriesSchema>,
    series: &Series,
) -> Result<Option<Series>> {
    validate_grid_series(schema, series)?;
    let mut builder = GridSeriesBuilder::try_new(schema.clone())?;
    let mut buckets = Vec::new();
    let mut values = vec![None; schema.fields.len()];
    let mut cursors = series
        .fields
        .iter()
        .map(|field| field.cursor())
        .collect::<Vec<_>>();
    for (point, row) in series.time.positions() {
        for (field, value) in values.iter_mut().enumerate() {
            *value = match cursors[field].at(row) {
                SampleRef::Histogram(h) => Some(function.apply(&h, &mut buckets)?),
                _ => None,
            };
        }
        builder.push(point, &values)?;
    }
    let mut metric = series.metric.clone();
    // Prometheus `simpleHistogramFunc` drops only `__name__`, unlike `histogram_quantile`.
    metric.remove("__name__");
    builder.finish(metric)
}

impl NativeHistogramFunction {
    pub fn name(self) -> &'static str {
        match self {
            Self::Count => "histogram_count",
            Self::Sum => "histogram_sum",
            Self::Avg => "histogram_avg",
            Self::StdDev => "histogram_stddev",
            Self::StdVar => "histogram_stdvar",
        }
    }

    fn apply(self, h: &HistogramView<'_>, buckets: &mut Vec<native::NativeBucket>) -> Result<f64> {
        Ok(match self {
            Self::Count => h.count,
            Self::Sum => h.sum,
            Self::Avg => h.sum / h.count,
            Self::StdDev => native::variance(h, buckets)?.sqrt(),
            Self::StdVar => native::variance(h, buckets)?,
        })
    }
}

impl PartialEq for HistogramFunction {
    fn eq(&self, o: &Self) -> bool {
        match (self, o) {
            (Self::Quantile(a), Self::Quantile(b)) => a.to_bits() == b.to_bits(),
            (Self::Fraction { lower: a, upper: b }, Self::Fraction { lower: c, upper: d }) => {
                a.to_bits() == c.to_bits() && b.to_bits() == d.to_bits()
            }
            _ => false,
        }
    }
}
impl Eq for HistogramFunction {}
impl std::hash::Hash for HistogramFunction {
    fn hash<H: std::hash::Hasher>(&self, h: &mut H) {
        match self {
            Self::Quantile(x) => {
                0u8.hash(h);
                x.to_bits().hash(h)
            }
            Self::Fraction { lower, upper } => {
                1u8.hash(h);
                lower.to_bits().hash(h);
                upper.to_bits().hash(h)
            }
        }
    }
}
