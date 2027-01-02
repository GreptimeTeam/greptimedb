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

//! Operators that depend on the whole set of evaluated series at each grid point: `topk`,
//! `bottomk`, `limitk`, `limit_ratio`, `scalar`, `absent` and the instant-result sorts.
//!
//! Semantics follow Prometheus (`aggregationK`, `HashRatioSampler`, `funcScalar`, `funcAbsent`,
//! `createLabelsForAbsentFunction`, `funcSort*`). A scalar is a grid series without labels that
//! has a value at every point, so `vector(s)` is `s` itself and has no kernel.

use std::cmp::Ordering;
use std::collections::HashMap;
use std::sync::Arc;

use datafusion::arrow::array::Float64Array;
use datafusion::error::{DataFusionError, Result};
use datatypes::series::samples::{
    RowCursor, SampleRef, Samples, Series, SeriesFields, SeriesSchema,
};
use datatypes::series::time::{EvalGrid, GridRange, TimeAxis, union_positions};
use datatypes::series::{Label, SeriesLabels, UNREAD_LABELS};

use crate::go_sort;
use crate::grid_series::{GridSeriesBuilder, external};

#[cfg(test)]
mod tests;

/// The labels that form an aggregation group.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Grouping {
    /// `by(...)`: only these labels, `__name__` included when listed.
    By(Vec<Arc<str>>),
    /// `without(...)`: every label except these and `__name__`.
    Without(Vec<Arc<str>>),
}

/// The order `sort_instant` arranges an instant result in.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize, Hash)]
pub enum SortOrder {
    /// `sort`: ascending values, NaN last.
    Asc,
    /// `sort_desc`: descending values, NaN last.
    Desc,
    /// `sort_by_label`: natural order of the listed label values, then the label sets.
    ByLabel(Vec<Arc<str>>),
    /// `sort_by_label_desc`.
    ByLabelDesc(Vec<Arc<str>>),
}

/// `topk(k, ...)` (`top`) or `bottomk(k, ...)` with a constant `k`.
///
/// At every point each group keeps the `k` largest (or smallest) values, NaN ranking last for
/// both; histogram samples are ignored, as in Prometheus. Prometheus breaks ties by storage order;
/// here ties go to the series whose label set sorts first. A single-point grid orders the result as
/// Prometheus' instant vector is ordered: each group's kept series in one run, ranked by value,
/// descending for `topk` and ascending for `bottomk`; the order of the groups themselves is
/// unspecified. A grid of several points answers one series per input, in the input's order.
pub fn topk(
    k: f64,
    top: bool,
    grouping: &Grouping,
    schema: &SeriesSchema,
    series: &[Series],
) -> Result<Vec<Series>> {
    let k = k_param(k, series.len())?;
    topk_at(|_| Ok(k), top, grouping, schema, series)
}

/// `topk`/`bottomk` with `k` evaluated independently at each grid point, ordered as [`topk`] does.
pub fn topk_at(
    k_at: impl Fn(usize) -> Result<Option<usize>>,
    top: bool,
    grouping: &Grouping,
    schema: &SeriesSchema,
    series: &[Series],
) -> Result<Vec<Series>> {
    single_field(schema, "topk/bottomk")?;
    let points = grid_points(schema, series)?;
    let mut order: Vec<usize> = (0..series.len()).collect();
    // Built once per series and shared by the sort and the grouping.
    let mut label_sets: Vec<Vec<(Arc<str>, Arc<str>)>> = series
        .iter()
        .map(|item| labels_with_name(&item.metric))
        .collect();
    order.sort_by(|&a, &b| label_sets[a].cmp(&label_sets[b]));
    let mut groups: HashMap<GroupKey, Vec<usize>> = HashMap::new();
    for &index in &order {
        groups
            .entry(group_key_from(&label_sets[index], grouping))
            .or_default()
            .push(index);
    }
    label_sets.clear();
    // `order` becomes the order the result is emitted in.
    order.clear();

    let mut selected: Vec<Vec<(usize, usize)>> = vec![Vec::new(); series.len()];
    let mut candidates: Vec<(usize, usize, f64)> = Vec::new();
    let mut values: Vec<f64> = Vec::new();
    // The kept candidates of a point, in label order until they are ranked.
    let mut kept: Vec<(usize, f64)> = Vec::new();
    for members in groups.values() {
        let mut cursors: Vec<RowCursor<'_>> = members
            .iter()
            .map(|&member| series[member].fields.as_slice()[0].cursor())
            .collect();
        for point in union_positions(members.iter().map(|&member| &series[member].time)) {
            candidates.clear();
            kept.clear();
            for (slot, &member) in members.iter().enumerate() {
                let Some(row) = series[member].time.row_of(point) else {
                    continue;
                };
                if let SampleRef::Float(value) = cursors[slot].at(row) {
                    candidates.push((member, row, value));
                }
            }
            let Some(k) = k_at(point)? else {
                continue;
            };
            // Select the k-th value on a copy so `candidates` stays in label order for tie-breaking.
            let k = k.min(candidates.len());
            if k == 0 {
                continue;
            }
            let boundary = (k < candidates.len()).then(|| {
                values.clear();
                values.extend(candidates.iter().map(|candidate| candidate.2));
                values.select_nth_unstable_by(k, |a, b| rank(*a, *b, top));
                values[k]
            });
            // Values equal to the boundary inside the front are the slots left for ties; the scan
            // fills them in label order.
            let mut tied = match boundary {
                Some(boundary) => values[..k]
                    .iter()
                    .filter(|&&value| rank(value, boundary, top) == Ordering::Equal)
                    .count(),
                None => 0,
            };
            for &(member, row, value) in &candidates {
                if let Some(boundary) = boundary {
                    match rank(value, boundary, top) {
                        Ordering::Less => {}
                        Ordering::Equal if tied > 0 => tied -= 1,
                        _ => continue,
                    }
                }
                selected[member].push((point, row));
                if points == 1 {
                    kept.push((member, value));
                }
            }
            if points == 1 {
                // `candidates` is in label order, so a stable sort leaves tied values in that order.
                kept.sort_by(|(_, a), (_, b)| rank(*a, *b, top));
                order.extend(kept.iter().map(|&(member, _)| member));
            }
        }
    }
    if points != 1 {
        order.extend(0..series.len());
    }

    let output = Arc::new(schema.clone());
    let mut builder = GridSeriesBuilder::try_new(output)?;
    let mut result = Vec::new();
    for index in order {
        let points = std::mem::take(&mut selected[index]);
        if points.is_empty() {
            continue;
        }
        let mut sorted = points;
        sorted.sort_unstable();
        builder.begin_series();
        let mut cursor = series[index].fields.as_slice()[0].cursor();
        for (point, row) in sorted {
            builder.push(point, &[cursor_value(&mut cursor, row)?])?;
        }
        result.extend(builder.finish(series[index].metric.clone())?);
    }
    Ok(result)
}

/// `limitk(k, ...)` with a constant `k`.
///
/// At every point each group keeps the `k` series that hold a sample there, float or histogram, and
/// come first by the hash of their labels, ties broken by the label sets themselves. Prometheus
/// leaves the choice to storage order; deriving it from the labels alone keeps the members the same
/// however the input was gathered.
pub fn limitk(
    k: f64,
    grouping: &Grouping,
    schema: &SeriesSchema,
    series: &[Series],
) -> Result<Vec<Series>> {
    single_field(schema, "limitk")?;
    grid_points(schema, series)?;
    let Some(k) = k_param(k, series.len())? else {
        return Ok(Vec::new());
    };
    let hashes: Vec<u64> = series.iter().map(|item| label_hash(&item.metric)).collect();
    let mut order: Vec<usize> = (0..series.len()).collect();
    order.sort_unstable_by(|&a, &b| {
        hashes[a]
            .cmp(&hashes[b])
            .then_with(|| compare_labels(&series[a].metric, &series[b].metric))
    });
    let mut groups: HashMap<GroupKey, Vec<usize>> = HashMap::new();
    for &index in &order {
        groups
            .entry(group_key(&series[index].metric, grouping))
            .or_default()
            .push(index);
    }
    let mut selected: Vec<Vec<(usize, usize)>> = vec![Vec::new(); series.len()];
    for members in groups.values() {
        let mut cursors: Vec<RowCursor<'_>> = members
            .iter()
            .map(|&member| series[member].fields.as_slice()[0].cursor())
            .collect();
        for point in union_positions(members.iter().map(|&member| &series[member].time)) {
            let mut taken = 0;
            for (slot, &member) in members.iter().enumerate() {
                if taken == k {
                    break;
                }
                let Some(row) = series[member].time.row_of(point) else {
                    continue;
                };
                if !matches!(cursors[slot].at(row), SampleRef::Missing) {
                    selected[member].push((point, row));
                    taken += 1;
                }
            }
        }
    }

    let mut builder = GridSeriesBuilder::try_new(Arc::new(schema.clone()))?;
    let mut result = Vec::new();
    for &index in &order {
        let points = &selected[index];
        if points.is_empty() {
            continue;
        }
        builder.begin_series();
        let mut cursor = series[index].fields.as_slice()[0].cursor();
        for &(point, row) in points {
            let sample = cursor.at(row);
            builder.push_refs(point, &[sample])?;
        }
        result.extend(builder.finish(series[index].metric.clone())?);
    }
    Ok(result)
}

/// `limit_ratio(r, ...)` with a constant `r`.
///
/// Keeps whole series: Prometheus derives an offset in `[0, 1)` from the hash of a series' labels
/// and keeps the series when the offset is below `r`, or, for a negative `r`, at least `1 + r`.
/// The result does not depend on the grouping. The hash matches Prometheus' default `stringlabels`
/// build; other label builds hash differently.
pub fn limit_ratio(ratio: f64, schema: &SeriesSchema, series: &[Series]) -> Result<Vec<Series>> {
    grid_points(schema, series)?;
    if ratio.is_nan() {
        return Err(DataFusionError::Execution("Ratio value is NaN".into()));
    }
    let ratio = ratio.clamp(-1.0, 1.0);
    let mut builder = GridSeriesBuilder::try_new(Arc::new(schema.clone()))?;
    let mut result = Vec::new();
    let mut row: Vec<SampleRef<'_>> = Vec::with_capacity(schema.fields.len());
    for item in series {
        let offset = sample_offset(&item.metric);
        let kept = if ratio >= 0.0 {
            offset < ratio
        } else {
            offset >= 1.0 + ratio
        };
        if !kept {
            continue;
        }
        // Rebuilt rather than cloned: an input may carry rows without a value, a result may not.
        builder.begin_series();
        let mut cursors: Vec<RowCursor<'_>> =
            item.fields.iter().map(|field| field.cursor()).collect();
        for (point, index) in item.time.positions() {
            row.clear();
            for cursor in &mut cursors {
                row.push(cursor.at(index));
            }
            builder.push_refs(point, &row)?;
        }
        result.extend(builder.finish(item.metric.clone())?);
    }
    Ok(result)
}

/// Prometheus `HashRatioSampler`: the xxHash64 of the labels as `stringlabels` encodes them, each
/// name and value prefixed by its length. `limit_ratio` and `limitk` both select by it.
fn label_hash(metric: &SeriesLabels) -> u64 {
    let mut data = Vec::new();
    for (name, value) in labels_with_name(metric) {
        // Prometheus label sets hold no empty value.
        if value.is_empty() {
            continue;
        }
        for text in [&name, &value] {
            let len = text.len();
            if len < 255 {
                data.push(len as u8);
            } else {
                data.extend([255, len as u8, (len >> 8) as u8, (len >> 16) as u8]);
            }
            data.extend_from_slice(text.as_bytes());
        }
    }
    twox_hash::XxHash64::oneshot(0, &data)
}

/// Prometheus `HashRatioSampler.SampleOffset`: `label_hash` over `u64::MAX`.
fn sample_offset(metric: &SeriesLabels) -> f64 {
    label_hash(metric) as f64 / u64::MAX as f64
}

/// `scalar(v)`: the value of the only float sample present at each point, NaN otherwise.
///
/// Native histogram samples are ignored, as in Prometheus' `funcScalar`: a histogram alone answers
/// NaN, a histogram beside one float answers that float.
///
/// Costs one `f64` and one count per grid point; the caller reserves exactly that.
pub fn scalar(schema: &SeriesSchema, series: &[Series]) -> Result<Series> {
    single_field(schema, "scalar")?;
    let (grid, points) = grid_and_points(schema, series)?;
    let mut values = vec![GO_NAN; points];
    let mut counts = vec![0u8; points];
    for item in series {
        let mut field = item.fields.as_slice()[0].cursor();
        for (point, row) in item.time.positions() {
            match field.at(row) {
                SampleRef::Float(value) => {
                    let count = &mut counts[point];
                    values[point] = if *count == 0 { value } else { GO_NAN };
                    *count = count.saturating_add(1);
                }
                SampleRef::Histogram(_) | SampleRef::Missing => {}
            }
        }
    }
    drop(counts);
    let fields = SeriesFields::one(Samples::from_float(Float64Array::from(values)));
    let time = TimeAxis::Grid(GridRange::try_new(grid, 0, points).map_err(external)?);
    let empty = SeriesLabels::try_new(None, Vec::new()).map_err(external)?;
    Series::try_new(schema, empty, time, fields).map_err(external)
}

/// `absent(v)`: 1 with `labels` at every point where no series is present.
///
/// `absent_over_time(v[r])` is this over the result of `present_over_time(v[r])`. When `v[r]` is
/// a range selector, `labels` come from its matchers as for `absent(v)`; for a subquery
/// Prometheus derives no labels.
///
/// Each field is absent on its own: a field present at a point gets a null there. `None` means
/// every field is present at every point.
pub fn absent(
    schema: &SeriesSchema,
    series: &[Series],
    labels: SeriesLabels,
) -> Result<Option<Series>> {
    let points = grid_points(schema, series)?;
    let fields = schema.fields.len();
    let mut present = vec![false; points * fields];
    for item in series {
        for (field, samples) in item.fields.iter().enumerate() {
            let mut cursor = samples.cursor();
            for (point, row) in item.time.positions() {
                if !matches!(cursor.at(row), SampleRef::Missing) {
                    present[point * fields + field] = true;
                }
            }
        }
    }
    let mut builder = GridSeriesBuilder::try_new(Arc::new(schema.clone()))?;
    let mut row = vec![None; fields];
    for point in 0..points {
        for (field, value) in row.iter_mut().enumerate() {
            *value = (!present[point * fields + field]).then_some(1.0);
        }
        builder.push(point, &row)?;
    }
    builder.finish(labels)
}

/// A label matcher of the selector `absent` is applied to.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LabelMatcher {
    pub name: Arc<str>,
    pub op: MatchOp,
    pub value: Arc<str>,
    /// Whether the matcher accepts an empty value, i.e. a missing label; the caller evaluates
    /// regular expressions.
    pub matches_empty: bool,
}

/// The operator of a [`LabelMatcher`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize, Hash)]
pub enum MatchOp {
    Equal,
    NotEqual,
    Regex,
    NotRegex,
}

/// The labels of an `absent` result, as Prometheus `createLabelsForAbsentFunction` derives them:
/// the first equality matcher of a name sets that label, any other matcher of the name removes
/// it, and `__name__` is skipped.
///
/// The matchers are first reordered as TSDB's `PostingsForMatchers` does in place (narrowing
/// matchers before subtracting ones), which Prometheus shows whenever storage holds data. The order
/// matters only when a name has both an equality and another matcher.
pub fn absent_labels(matchers: &[LabelMatcher]) -> Result<SeriesLabels> {
    if matchers
        .iter()
        .any(|matcher| &*matcher.name == UNREAD_LABELS)
    {
        return Err(DataFusionError::Plan(format!(
            "invalid label name {UNREAD_LABELS:?}"
        )));
    }
    let must_be_set: Vec<&str> = matchers
        .iter()
        .filter(|matcher| !matcher.matches_empty)
        .map(|matcher| &*matcher.name)
        .collect();
    let subtracting = |matcher: &LabelMatcher| {
        !must_be_set.contains(&&*matcher.name)
            || (matches!(matcher.op, MatchOp::NotEqual | MatchOp::NotRegex)
                && matcher.matches_empty)
    };
    let ordered = matchers
        .iter()
        .filter(|matcher| !subtracting(matcher))
        .chain(matchers.iter().filter(|matcher| subtracting(matcher)));

    let mut labels: Vec<Label> = Vec::new();
    let mut set: Vec<&str> = Vec::new();
    for matcher in ordered {
        if &*matcher.name == "__name__" {
            continue;
        }
        if matcher.op == MatchOp::Equal && !set.contains(&&*matcher.name) {
            labels.retain(|label| label.name != matcher.name);
            labels.push(Label {
                name: matcher.name.clone(),
                value: matcher.value.clone(),
            });
            set.push(&matcher.name);
        } else {
            labels.retain(|label| label.name != matcher.name);
        }
    }
    labels.retain(|label| !label.value.is_empty());
    SeriesLabels::try_new(None, labels).map_err(external)
}

/// Orders the series of an instant result. A range result keeps its order: Prometheus does not
/// sort matrices.
///
/// `sort` and `sort_desc` drop histogram samples, in a range result too: Prometheus filters them
/// out at every step (`filterFloats`) before it sorts. The label sorts keep every sample.
pub fn sort_instant(
    order: &SortOrder,
    schema: &SeriesSchema,
    mut series: Vec<Series>,
) -> Result<Vec<Series>> {
    let points = grid_points(schema, &series)?;
    if matches!(order, SortOrder::Asc | SortOrder::Desc) {
        single_field(schema, "sort")?;
        let mut floats = Vec::with_capacity(series.len());
        for item in series {
            floats.extend(float_samples(schema, item)?);
        }
        series = floats;
    }
    if points != 1 {
        return Ok(series);
    }
    match order {
        SortOrder::Asc | SortOrder::Desc => {
            let mut keyed = Vec::with_capacity(series.len());
            for item in series {
                let value = value_at(&item, 0)?;
                keyed.push((value.unwrap_or(f64::NAN), item));
            }
            let descending = *order == SortOrder::Desc;
            // `sort.Sort(sort.Reverse(h))` with Prometheus' heap `Less`, which holds whenever
            // its first value is NaN.
            go_sort::sort_by(&mut keyed, |(a, _), (b, _)| {
                b.is_nan() || if descending { b < a } else { b > a }
            });
            order_equal_runs(&mut keyed);
            Ok(keyed.into_iter().map(|(_, item)| item).collect())
        }
        SortOrder::ByLabel(labels) | SortOrder::ByLabelDesc(labels) => {
            let descending = matches!(order, SortOrder::ByLabelDesc(_));
            go_sort::sort_by(&mut series, |a, b| {
                for label in labels {
                    let (a, b) = (
                        a.metric.get(label).unwrap_or(""),
                        b.metric.get(label).unwrap_or(""),
                    );
                    if a == b {
                        continue;
                    }
                    return natural_less(a, b) != descending;
                }
                let order = compare_labels(&a.metric, &b.metric);
                if descending {
                    order == Ordering::Greater
                } else {
                    order == Ordering::Less
                }
            });
            Ok(series)
        }
    }
}

/// Orders each run of equal values by the full label set: both zero signs form one run, and NaNs
/// form one too, ordered descending by label in both sort directions. Prometheus leaves a tie to
/// the storage order; the label order keeps the result from changing with the order its series
/// arrived in.
fn order_equal_runs(keyed: &mut [(f64, Series)]) {
    for run in keyed.chunk_by_mut(|(a, _), (b, _)| (a.is_nan() && b.is_nan()) || a == b) {
        let descending = run[0].0.is_nan();
        run.sort_unstable_by(|(_, a), (_, b)| {
            if descending {
                compare_labels(&b.metric, &a.metric)
            } else {
                compare_labels(&a.metric, &b.metric)
            }
        });
    }
}

/// `series` without its histogram samples, `None` when nothing else is left. One field, as `sort`
/// reads.
fn float_samples(schema: &SeriesSchema, series: Series) -> Result<Option<Series>> {
    let field = &series.fields.as_slice()[0];
    if !field
        .iter()
        .any(|sample| matches!(sample, SampleRef::Histogram(_)))
    {
        return Ok(Some(series));
    }
    let mut builder = GridSeriesBuilder::try_new(Arc::new(schema.clone()))?;
    let mut cursor = field.cursor();
    for (point, row) in series.time.positions() {
        let value = match cursor.at(row) {
            SampleRef::Float(value) => Some(value),
            SampleRef::Missing | SampleRef::Histogram(_) => None,
        };
        builder.push(point, &[value])?;
    }
    builder.finish(series.metric)
}

/// Go's `math.NaN()` bit pattern, which Prometheus returns for an undefined scalar.
const GO_NAN: f64 = f64::from_bits(0x7FF8_0000_0000_0001);

/// The order of `a` and `b` for `topk` (`top`) or `bottomk`; NaN ranks last for both.
fn rank(a: f64, b: f64, top: bool) -> Ordering {
    #[cfg(test)]
    calls::record_rank();
    match (a.is_nan(), b.is_nan()) {
        (true, true) => Ordering::Equal,
        (true, false) => Ordering::Greater,
        (false, true) => Ordering::Less,
        _ if top => b.partial_cmp(&a).expect("not NaN"),
        _ => a.partial_cmp(&b).expect("not NaN"),
    }
}

/// The `k` of `topk`, `bottomk` and `limitk` as Prometheus reads it: nothing for `k` below 1, an
/// error for NaN or a value out of int64, otherwise `k` truncated and capped at the number of
/// input series.
pub(crate) fn k_param(k: f64, series: usize) -> Result<Option<usize>> {
    if k < 1.0 {
        return Ok(None);
    }
    if k.is_nan() {
        return Err(DataFusionError::Execution("Parameter value is NaN".into()));
    }
    // Prometheus' `maxInt64`, the largest float64 below 2^63.
    if k >= 9_223_372_036_854_774_784.0 {
        return Err(DataFusionError::Execution(format!(
            "Scalar value {k} overflows int64"
        )));
    }
    Ok(Some(k.trunc().min(series as f64) as usize))
}

/// Validates the complete parameter series for Prometheus topk/bottomk/limitk semantics. Values are
/// read in place; copying them would be unaccounted memory.
pub(crate) fn validate_topk_parameters(values: &[Option<f64>]) -> Result<()> {
    // Prometheus refuses NaN even when every other value is below 1.
    let (mut max, mut min, mut nan) = (f64::NEG_INFINITY, f64::INFINITY, false);
    for value in values.iter().flatten() {
        if value.is_nan() {
            nan = true;
        } else {
            max = max.max(*value);
            min = min.min(*value);
        }
    }
    if nan {
        return Err(DataFusionError::Execution("Parameter value is NaN".into()));
    }
    // A `k` below 1 selects nothing, so a value that would not fit an int64 is never read.
    if max < 1.0 {
        return Ok(());
    }
    if min <= -9_223_372_036_854_775_808.0 {
        return Err(DataFusionError::Execution(format!(
            "Scalar value {min} underflows int64"
        )));
    }
    if max >= 9_223_372_036_854_774_784.0 {
        return Err(DataFusionError::Execution(format!(
            "Scalar value {max} overflows int64"
        )));
    }
    Ok(())
}

/// Label pairs identifying a group; empty values are absent, as in Prometheus.
type GroupKey = Vec<(Arc<str>, Arc<str>)>;

fn group_key(metric: &SeriesLabels, grouping: &Grouping) -> GroupKey {
    group_key_from(&labels_with_name(metric), grouping)
}

fn group_key_from(labels: &[(Arc<str>, Arc<str>)], grouping: &Grouping) -> GroupKey {
    let mut key: Vec<_> = labels
        .iter()
        .filter(|(name, value)| {
            !value.is_empty()
                && match grouping {
                    Grouping::By(names) => names.contains(name),
                    Grouping::Without(names) => &**name != "__name__" && !names.contains(name),
                }
        })
        .cloned()
        .collect();
    key.sort();
    key
}

/// The label pairs of `metric` with `__name__` among them, sorted by name.
fn labels_with_name(metric: &SeriesLabels) -> Vec<(Arc<str>, Arc<str>)> {
    #[cfg(test)]
    calls::record_label_list();
    let mut labels: Vec<_> = metric
        .tags()
        .iter()
        .map(|tag| (tag.name.clone(), tag.value.clone()))
        .collect();
    if let Some(name) = metric.name() {
        labels.push((Arc::from("__name__"), Arc::from(name)));
    }
    labels.sort();
    labels
}

/// Prometheus `labels.Compare`: label pairs in name order, then the shorter set first.
fn compare_labels(a: &SeriesLabels, b: &SeriesLabels) -> Ordering {
    labels_in_name_order(a).cmp(labels_in_name_order(b))
}

/// `SeriesLabels::tags` is sorted by name and excludes `__name__`.
fn labels_in_name_order(metric: &SeriesLabels) -> impl Iterator<Item = (&str, &str)> {
    let tags = metric.tags();
    let at = tags.partition_point(|tag| tag.name.as_ref() < "__name__");
    tags[..at]
        .iter()
        .map(|tag| (tag.name.as_ref(), tag.value.as_ref()))
        .chain(metric.name().map(|name| ("__name__", name)))
        .chain(
            tags[at..]
                .iter()
                .map(|tag| (tag.name.as_ref(), tag.value.as_ref())),
        )
}

/// `github.com/facette/natsort.Compare`, which `sort_by_label` uses: digit runs compare as
/// integers when both parse, other runs as strings.
fn natural_less(a: &str, b: &str) -> bool {
    let (chunks_a, chunks_b) = (chunks(a), chunks(b));
    for (i, chunk_a) in chunks_a.iter().enumerate() {
        let Some(chunk_b) = chunks_b.get(i) else {
            return false;
        };
        let equal = match (chunk_a.parse::<i64>(), chunk_b.parse::<i64>()) {
            (Ok(a), Ok(b)) if a != b => return a < b,
            (Ok(_), Ok(_)) => true,
            _ => chunk_a == chunk_b,
        };
        if !equal {
            return chunk_a < chunk_b;
        }
        if i == chunks_a.len() - 1 {
            return true;
        } else if i == chunks_b.len() - 1 {
            return false;
        }
    }
    false
}

/// Maximal runs of ASCII digits and of other characters, like the regexp `(\d+|\D+)`.
fn chunks(s: &str) -> Vec<&str> {
    let mut chunks = Vec::new();
    let mut start = 0;
    let bytes = s.as_bytes();
    for i in 1..=bytes.len() {
        if i == bytes.len() || bytes[i].is_ascii_digit() != bytes[start].is_ascii_digit() {
            chunks.push(&s[start..i]);
            start = i;
        }
    }
    chunks
}

fn single_field(schema: &SeriesSchema, operator: &str) -> Result<()> {
    if schema.fields.len() != 1 {
        return Err(DataFusionError::NotImplemented(format!(
            "{operator} over series with {} fields",
            schema.fields.len()
        )));
    }
    Ok(())
}

/// Checks every series against `schema` and returns the grid length.
fn grid_points(schema: &SeriesSchema, series: &[Series]) -> Result<usize> {
    Ok(grid_and_points(schema, series)?.1)
}

/// Checks every series against `schema` and returns the grid with its length.
fn grid_and_points(schema: &SeriesSchema, series: &[Series]) -> Result<(Arc<EvalGrid>, usize)> {
    let grid = schema.eval_grid.as_ref().ok_or_else(|| {
        DataFusionError::Execution("select operators need an evaluation grid".into())
    })?;
    for item in series {
        let matches = match item.time.grid() {
            Some(item_grid) => {
                item_grid.spec() == grid.spec() && item.fields.len() == schema.fields.len()
            }
            None => false,
        };
        if !matches {
            return Err(DataFusionError::Execution(
                "series does not match the select operator schema".into(),
            ));
        }
    }
    Ok((Arc::clone(grid), grid.spec().len as usize))
}

/// The first field's value of `series` at grid `point`; `None` when the axis does not carry it.
fn value_at(series: &Series, point: usize) -> Result<Option<f64>> {
    let Some(row) = series.time.row_of(point) else {
        return Ok(None);
    };
    into_value(series.fields.as_slice()[0].sample(row))
}

/// Callers filter histograms out first (`sort` drops them, `topk` selects only float candidates),
/// so a histogram here is a broken invariant.
fn into_value(sample: SampleRef<'_>) -> Result<Option<f64>> {
    match sample {
        SampleRef::Missing => Ok(None),
        SampleRef::Float(value) => Ok(Some(value)),
        SampleRef::Histogram(_) => Err(DataFusionError::NotImplemented(
            "select operators over histogram samples".into(),
        )),
    }
}

/// The value a forward cursor reads at compact `row`; the rows asked for only increase.
fn cursor_value(cursor: &mut RowCursor<'_>, row: usize) -> Result<Option<f64>> {
    into_value(cursor.at(row))
}

/// Per-thread counts of label lists built and candidates compared, so tests can bound `topk`'s work.
#[cfg(test)]
pub(crate) mod calls {
    use std::cell::Cell;

    thread_local! {
        static LABEL_LISTS: Cell<usize> = const { Cell::new(0) };
        static RANKS: Cell<usize> = const { Cell::new(0) };
    }

    pub(crate) fn record_label_list() {
        LABEL_LISTS.with(|lists| lists.set(lists.get() + 1));
    }

    pub(crate) fn record_rank() {
        RANKS.with(|ranks| ranks.set(ranks.get() + 1));
    }

    /// Returns and resets the count.
    pub(crate) fn take_label_lists() -> usize {
        LABEL_LISTS.with(|lists| lists.replace(0))
    }

    /// Returns and resets the count.
    pub(crate) fn take_ranks() -> usize {
        RANKS.with(|ranks| ranks.replace(0))
    }
}
