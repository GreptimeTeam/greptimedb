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

use std::ops::RangeInclusive;
use std::sync::Arc;

use common_query::prometheus::is_prometheus_stale_nan;
use datafusion::error::{DataFusionError, Result};
use datatypes::arrow::array::{Array, Float64Array};
use datatypes::arrow::buffer::NullBuffer;
use datatypes::series::SeriesLabels;
use datatypes::series::samples::{
    DenseSamplesRef, RowCursor, SampleRef, Series, SeriesFields, SeriesSchema,
};

use crate::grid_series::{GridSeriesBuilder, label_set, render_label_set};
use crate::map::drop_metric_name;

#[cfg(test)]
mod tests;

#[cfg(test)]
thread_local! {
    /// Source rows consumed by the selection cursor on this thread.
    pub(crate) static AXIS_ROWS_READ: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

fn row_read() {
    #[cfg(test)]
    AXIS_ROWS_READ.with(|count| count.set(count.get() + 1));
}

/// What one source row holds: `NULL` fields are missing samples, not zero-valued ones.
#[derive(Clone, Copy, PartialEq, Eq)]
enum RowContent {
    /// At least one field holds a sample.
    Sample,
    /// Every field is missing, so the row carries no sample at all.
    Missing,
    /// A field holds Prometheus' stale marker, which ends the lookback window at this row.
    Stale,
}

/// Reads `row` of every field. The cursors must reach the rows in ascending order.
fn row_content(samples: &mut [RowCursor<'_>], row: usize) -> Result<RowContent> {
    let mut content = RowContent::Missing;
    for field in samples {
        let sample = field.try_at(row).ok_or_else(|| {
            DataFusionError::Execution("series sample iterator ended before the time axis".into())
        })?;
        content = match sample {
            SampleRef::Float(value) if is_prometheus_stale_nan(value) => RowContent::Stale,
            SampleRef::Histogram(histogram) if is_prometheus_stale_nan(histogram.sum) => {
                RowContent::Stale
            }
            SampleRef::Float(_) | SampleRef::Histogram(_) => match content {
                RowContent::Stale => RowContent::Stale,
                _ => RowContent::Sample,
            },
            SampleRef::Missing => content,
        };
    }
    Ok(content)
}

/// The newest row below a point's candidate that holds a sample, and whether a stale marker follows
/// it. Rows are folded once, in ascending order, and only when a point asks for one.
#[derive(Default)]
struct FallbackScan {
    /// Rows before this one are folded into the fields below.
    scanned: usize,
    newest: Option<usize>,
    stale_after: bool,
}

impl FallbackScan {
    fn fold(&mut self, row: usize, content: RowContent) {
        match content {
            RowContent::Sample => {
                self.newest = Some(row);
                self.stale_after = false;
            }
            RowContent::Stale => self.stale_after = true,
            RowContent::Missing => {}
        }
        self.scanned = row + 1;
    }

    /// The row a point elects when its candidate holds no sample: the newest row this scan holds,
    /// provided no stale marker follows it and `in_window` accepts it. Otherwise the candidate
    /// stands, as it did before a fallback existed.
    fn elect(&self, candidate: usize, in_window: impl Fn(usize) -> bool) -> usize {
        match self.newest {
            // A stale marker after the newest sample ends the window at that marker, so the
            // candidate stays what the point answers.
            Some(row) if !self.stale_after && in_window(row) => row,
            _ => candidate,
        }
    }
}

/// Selects the one source row an anchored instant reads, with the lookback, offset and staleness
/// rules of [`select_instants`]: the last sample at or before `at_ms` (shifted by `offset_ms`) and
/// not more than the lookback before it, unless a stale marker is the latest sample there, or else
/// the newest older row of that window that holds a sample.
///
/// `None` means the anchor selects nothing.
pub fn select_instant_at(
    time: &(impl AsRef<[i64]> + ?Sized),
    fields: &SeriesFields,
    at_ms: i64,
    lookback_ms: i64,
    offset_ms: i64,
) -> Result<Option<u64>> {
    let (indices, _) = select_instants(time, fields, at_ms..=at_ms, 1, lookback_ms, offset_ms)?;
    Ok(indices.into_iter().next())
}

/// The candidate evaluation timestamps the instant kernel scans and reserves for.
///
/// These bounds include grid points which may select no row, including points rounded outward by
/// alignment, the exclusive lookback edge, gaps and stale samples.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct InstantCandidateSpan {
    pub(crate) start: i128,
    pub(crate) end: i128,
    pub(crate) count: i128,
}

/// Clips the candidate span using only the source axis endpoints; allocates nothing.
///
/// The caller validates `step_ms > 0`, `lookback_ms >= 0` and the ordered query range. The end is a
/// scan bound, not necessarily a grid position when the query end is not aligned to its start.
pub(crate) fn instant_candidate_span(
    endpoints: Option<(i64, i64)>,
    range: RangeInclusive<i64>,
    step_ms: i64,
    lookback_ms: i64,
    offset_ms: i64,
) -> InstantCandidateSpan {
    let empty = InstantCandidateSpan {
        start: 1,
        end: 0,
        count: 0,
    };
    let Some((first, last)) = endpoints else {
        return empty;
    };
    let first = first as i128 + offset_ms as i128;
    let last = last as i128 + offset_ms as i128;
    let useful_last = if lookback_ms == 0 {
        last
    } else {
        last + lookback_ms as i128 - 1
    };
    let query_start = *range.start() as i128;
    let query_end = *range.end() as i128;
    let step = step_ms as i128;
    let max_start = first.max(query_start);
    let min_end = useful_last.min(query_end);
    if max_start > min_end {
        return empty;
    }
    let start = query_start + (max_start - query_start) / step * step;
    let end = query_end - (query_end - min_end) / step * step;
    let count = (end - start) / step + 1;
    InstantCandidateSpan { start, end, count }
}

/// Selects source rows for an aligned PromQL instant-evaluation range.
///
/// Returns source row indices and evaluation timestamps from a complete source axis of
/// non-decreasing milliseconds. Any provided field's stale marker suppresses selection; missing
/// samples are not stale and remain selectable. A row whose fields are all missing holds no sample,
/// so a point whose candidate is that row elects the newest older row of the same window that holds
/// one, unless a stale marker follows that row; with no such row, the candidate stands. Among rows
/// sharing a millisecond, the last one is the candidate; a finer time index truncated to window
/// times produces such rows ([`crate::raw_time`]).
///
/// Allocates 16 bytes per point of the `instant_candidate_span` and reserves none of it; callers
/// grow their memory reservation before calling.
pub fn select_instants(
    time: &(impl AsRef<[i64]> + ?Sized),
    fields: &SeriesFields,
    range: RangeInclusive<i64>,
    step_ms: i64,
    lookback_ms: i64,
    offset_ms: i64,
) -> Result<(Vec<u64>, Vec<i64>)> {
    let start = *range.start();
    let end = *range.end();
    if step_ms <= 0 {
        return Err(DataFusionError::Execution(
            "InstantManipulate interval must be positive".into(),
        ));
    }
    if start > end {
        return Err(DataFusionError::Execution(
            "InstantManipulate start must not exceed end".into(),
        ));
    }
    if lookback_ms < 0 {
        return Err(DataFusionError::Execution(
            "InstantManipulate lookback must be non-negative".into(),
        ));
    }
    let timestamps = time.as_ref();
    if fields
        .as_slice()
        .iter()
        .any(|field| field.len() != timestamps.len())
    {
        return Err(DataFusionError::Execution(
            "series fields and time axis have unequal lengths".into(),
        ));
    }
    if timestamps.is_empty() {
        return Ok((Vec::new(), Vec::new()));
    }

    let span = instant_candidate_span(
        Some((timestamps[0], timestamps[timestamps.len() - 1])),
        range,
        step_ms,
        lookback_ms,
        offset_ms,
    );
    if lookback_ms == 0 {
        let mut sample_iters: Vec<_> = fields.iter().map(|field| field.iter()).collect();
        // Without a lookback a point selects only a sample exactly at it, so the samples are walked
        // instead of the points: a fine grid over a sparse series, such as the one-millisecond grid a
        // range selector's samples are answered on, would otherwise cost a step per point.
        let mut indices = Vec::new();
        let mut evaluation_timestamps = Vec::new();
        for (row, &timestamp) in timestamps.iter().enumerate() {
            let mut stale = false;
            for samples in &mut sample_iters {
                stale |= match samples.next() {
                    Some(SampleRef::Float(value)) => is_prometheus_stale_nan(value),
                    Some(SampleRef::Histogram(histogram)) => is_prometheus_stale_nan(histogram.sum),
                    Some(SampleRef::Missing) => false,
                    None => {
                        return Err(DataFusionError::Execution(
                            "series sample iterator ended before the time axis".into(),
                        ));
                    }
                };
            }
            row_read();
            let point = timestamp as i128 + offset_ms as i128;
            if !stale
                && (span.start..=span.end).contains(&point)
                && (point - span.start) % step_ms as i128 == 0
            {
                indices.push(row as u64);
                evaluation_timestamps.push(point as i64);
            }
        }
        return Ok((indices, evaluation_timestamps));
    }
    // Dense floats can check staleness directly at the selected row. Advancing the
    // timestamp cursor does not need to visit the values of the rows it skips.
    let dense_float = match fields.as_slice() {
        [field] => match field.dense() {
            Some(DenseSamplesRef::Float(values)) => Some(values),
            _ => None,
        },
        _ => None,
    };
    if let Some(values) = dense_float
        && let Some(selection) =
            select_dense_instants(timestamps, values, &span, step_ms, lookback_ms, offset_ms)
    {
        return Ok(selection);
    }
    let mut sample_cursors = if dense_float.is_some() {
        Vec::new()
    } else {
        fields.iter().map(|field| field.cursor()).collect()
    };
    // The rows a point falls back to are behind its candidate, which the cursors above cannot
    // reach again, so the fallback reads them through their own cursors.
    let mut fallback_cursors: Vec<_> = fields.iter().map(|field| field.cursor()).collect();
    let mut fallback = FallbackScan::default();
    let mut indices = Vec::with_capacity(span.count as usize);
    let mut evaluation_timestamps = Vec::with_capacity(span.count as usize);
    let mut last_checked = None;
    let mut current_content = RowContent::Missing;
    let mut cursor = 0usize;
    for expected in (span.start..=span.end).step_by(step_ms as usize) {
        let source_expected = expected - offset_ms as i128;
        while cursor < timestamps.len() && timestamps[cursor] as i128 <= source_expected {
            row_read();
            cursor += 1;
        }
        let Some(candidate) = cursor.checked_sub(1) else {
            continue;
        };
        let candidate_ts = timestamps[candidate] as i128 + offset_ms as i128;
        let lower = expected - lookback_ms as i128;
        if candidate_ts != expected && candidate_ts <= lower {
            continue;
        }
        let content = if let Some(values) = dense_float {
            if !values.is_valid(candidate) {
                RowContent::Missing
            } else if is_prometheus_stale_nan(values.value(candidate)) {
                RowContent::Stale
            } else {
                RowContent::Sample
            }
        } else {
            // Only the selected row can suppress this point. Candidate rows never go backward;
            // a repeated candidate can reuse the content it read for the previous point.
            if last_checked != Some(candidate) {
                current_content = row_content(&mut sample_cursors, candidate)?;
                last_checked = Some(candidate);
            }
            current_content
        };
        let selected = match content {
            RowContent::Stale => continue,
            RowContent::Sample => candidate,
            RowContent::Missing => {
                for row in fallback.scanned..candidate {
                    let content = row_content(&mut fallback_cursors, row)?;
                    fallback.fold(row, content);
                }
                fallback.elect(candidate, |row| {
                    let timestamp = timestamps[row] as i128 + offset_ms as i128;
                    timestamp == expected || timestamp > lower
                })
            }
        };
        indices.push(selected as u64);
        evaluation_timestamps.push(expected as i64);
    }
    Ok((indices, evaluation_timestamps))
}

/// The dense path compares in source milliseconds when the lookback and both
/// ends of the shifted span fit in i64. Other inputs use the wide comparisons.
fn select_dense_instants(
    timestamps: &[i64],
    values: &Float64Array,
    span: &InstantCandidateSpan,
    step_ms: i64,
    lookback_ms: i64,
    offset_ms: i64,
) -> Option<(Vec<u64>, Vec<i64>)> {
    let start = i64::try_from(span.start - i128::from(offset_ms)).ok()?;
    let end = i64::try_from(span.end - i128::from(offset_ms)).ok()?;
    start.checked_sub(lookback_ms)?;

    let input = DenseInstantInput {
        timestamps,
        values: values.values().as_ref(),
        nulls: values.nulls(),
        lookback_ms,
    };
    let count = usize::try_from(span.count).ok()?;
    if let Some(selection) = input.select_regular(start..=end, step_ms, offset_ms, count) {
        return Some(selection);
    }

    let mut indices = Vec::with_capacity(count);
    let mut evaluation_timestamps = Vec::with_capacity(count);
    let mut cursor = 0;
    let mut fallback = FallbackScan::default();
    for expected in (start..=end).step_by(step_ms as usize) {
        if let Some(selected) = input.select_row(expected, &mut cursor, &mut fallback) {
            indices.push(selected as u64);
            // Shifting back recovers a point within the original evaluation span.
            evaluation_timestamps.push(expected + offset_ms);
        }
    }
    Some((indices, evaluation_timestamps))
}

const INSTANT_BATCH: usize = 32;

struct DenseInstantInput<'a> {
    timestamps: &'a [i64],
    values: &'a [f64],
    nulls: Option<&'a NullBuffer>,
    lookback_ms: i64,
}

impl DenseInstantInput<'_> {
    #[inline]
    fn is_valid(&self, row: usize) -> bool {
        self.nulls.is_none_or(|valid| valid.is_valid(row))
    }

    /// What `row` holds: `values[row]` says nothing where the row is null.
    #[inline]
    fn content(&self, row: usize) -> RowContent {
        if !self.is_valid(row) {
            RowContent::Missing
        } else if is_prometheus_stale_nan(self.values[row]) {
            RowContent::Stale
        } else {
            RowContent::Sample
        }
    }

    #[inline]
    fn select_row(
        &self,
        expected: i64,
        cursor: &mut usize,
        fallback: &mut FallbackScan,
    ) -> Option<usize> {
        while *cursor < self.timestamps.len() && self.timestamps[*cursor] <= expected {
            row_read();
            *cursor += 1;
        }
        let candidate = cursor.checked_sub(1)?;
        let timestamp = self.timestamps[candidate];
        let lower = expected - self.lookback_ms;
        if timestamp != expected && timestamp <= lower {
            return None;
        }
        match self.content(candidate) {
            RowContent::Stale => None,
            RowContent::Sample => Some(candidate),
            RowContent::Missing => {
                for row in fallback.scanned..candidate {
                    let content = self.content(row);
                    fallback.fold(row, content);
                }
                Some(fallback.elect(candidate, |row| {
                    self.timestamps[row] == expected || self.timestamps[row] > lower
                }))
            }
        }
    }

    /// A block can advance the cursor without the scalar selector when its rows are
    /// spaced exactly like the grid and each is the last sample before its matching point.
    #[inline]
    fn regular_batch(&self, cursor: usize, expected: i64, step_ms: i64, batch_span: i64) -> bool {
        let past = cursor + INSTANT_BATCH;
        let Some(times): Option<&[i64; INSTANT_BATCH]> = self
            .timestamps
            .get(cursor..past)
            .and_then(|times| times.try_into().ok())
        else {
            return false;
        };
        let first = times[0];
        if first > expected
            || (first != expected && first <= expected - self.lookback_ms)
            || times[INSTANT_BATCH - 1] != first + batch_span
            || self
                .timestamps
                .get(past)
                .is_some_and(|&next| next <= expected + batch_span)
        {
            return false;
        }
        times.iter().enumerate().fold(true, |regular, (i, &time)| {
            // A null row holds no sample, so a point that reaches it falls back to an older
            // row instead of reading the row itself.
            regular
                & (time == first + i as i64 * step_ms)
                & (self.content(cursor + i) == RowContent::Sample)
        })
    }

    fn select_regular(
        &self,
        grid: RangeInclusive<i64>,
        step_ms: i64,
        offset_ms: i64,
        count: usize,
    ) -> Option<(Vec<u64>, Vec<i64>)> {
        if count < 2 * INSTANT_BATCH
            || self.timestamps.len() < INSTANT_BATCH
            || self.timestamps[0].checked_add(step_ms) != Some(self.timestamps[1])
        {
            return None;
        }
        let batch_span = step_ms.checked_mul(INSTANT_BATCH as i64 - 1)?;
        let start = *grid.start();
        let mut cursor = self
            .timestamps
            .partition_point(|&time| time <= start)
            .checked_sub(1)?;
        if !self.regular_batch(cursor, start, step_ms, batch_span) {
            return None;
        }
        #[cfg(test)]
        AXIS_ROWS_READ.with(|count| count.set(count.get() + cursor as u64));
        let mut indices = Vec::with_capacity(count);
        let mut evaluation_timestamps = Vec::with_capacity(count);
        let mut points = grid.step_by(usize::try_from(step_ms).ok()?);
        let mut remaining = count;
        let mut fallback = FallbackScan::default();
        while let Some(expected) = points.next() {
            let batch_len = remaining.min(INSTANT_BATCH);
            if batch_len == INSTANT_BATCH
                && (remaining == count || self.regular_batch(cursor, expected, step_ms, batch_span))
            {
                indices.extend(cursor as u64..(cursor + INSTANT_BATCH) as u64);
                let point = expected + offset_ms;
                evaluation_timestamps
                    .extend((0..INSTANT_BATCH).map(|i| point + i as i64 * step_ms));
                cursor += INSTANT_BATCH;
                #[cfg(test)]
                AXIS_ROWS_READ.with(|count| count.set(count.get() + INSTANT_BATCH as u64));
                points.nth(INSTANT_BATCH - 2);
            } else {
                // A gap, duplicate timestamp or stale marker can invalidate this block alone.
                for point in std::iter::once(expected).chain(points.by_ref().take(batch_len - 1)) {
                    if let Some(selected) = self.select_row(point, &mut cursor, &mut fallback) {
                        indices.push(selected as u64);
                        evaluation_timestamps.push(point + offset_ms);
                    }
                }
            }
            remaining -= batch_len;
        }
        Some((indices, evaluation_timestamps))
    }
}

/// `timestamp(v)` over an instant selector: at each point the selection holds, the original time of
/// the selected sample in seconds, not the time it was looked up at, so an offset or `@` moves
/// which sample is selected but not the time reported. The metric name, `__type__` and `__unit__`
/// are dropped.
///
/// `indices` and `evaluation_timestamps` are a selection as [`select_instants`] returns one: grid
/// positions increasing, rows not decreasing (an `@` selection repeats one row). `schema` holds the
/// evaluation grid and either one field per field of `fields`, or one field that reads a row as one
/// sample: its result holds the row's time where any field has a sample. The caller decides which
/// sample the time modifiers select; this kernel reports the selected one.
pub fn timestamp_of_selection(
    schema: &Arc<SeriesSchema>,
    metric: &SeriesLabels,
    time: &(impl AsRef<[i64]> + ?Sized),
    fields: &SeriesFields,
    indices: &[u64],
    evaluation_timestamps: &[i64],
) -> Result<Option<Series>> {
    project_selection(
        schema,
        drop_metric_name(metric)?,
        time.as_ref(),
        fields,
        indices,
        evaluation_timestamps,
        |_, time| Ok(time as f64 / 1000.0),
    )
}

/// The series `info()` reads its data labels from: at each point the selection holds, the original
/// time of the selected sample in milliseconds, as Prometheus' `evalSeries` records it for `info`.
/// The labels are kept. Info series hold float samples, so a selected native histogram fails.
///
/// Takes the same selection as [`timestamp_of_selection`].
pub fn info_sample_times(
    schema: &Arc<SeriesSchema>,
    metric: &SeriesLabels,
    time: &(impl AsRef<[i64]> + ?Sized),
    fields: &SeriesFields,
    indices: &[u64],
    evaluation_timestamps: &[i64],
) -> Result<Option<Series>> {
    project_selection(
        schema,
        metric.clone(),
        time.as_ref(),
        fields,
        indices,
        evaluation_timestamps,
        |sample, time| match sample {
            SampleRef::Histogram(_) => Err(DataFusionError::Execution(format!(
                "this should be an info metric, with float samples: {}",
                render_label_set(&label_set(metric))
            ))),
            _ => Ok(time as f64),
        },
    )
}

/// `timestamp(v)` over an evaluated `v`, such as `timestamp(abs(x))`: the evaluation time in
/// seconds at each point a field of `series` holds a value. The metric name, `__type__` and
/// `__unit__` are dropped. A `schema` of one field over a multi-field `series` holds the time where
/// any field holds a value.
pub fn timestamp_of_evaluated(
    schema: &Arc<SeriesSchema>,
    series: &Series,
) -> Result<Option<Series>> {
    let grid = schema.eval_grid.as_ref().ok_or_else(|| {
        DataFusionError::Execution("timestamp requires an evaluation grid".into())
    })?;
    if series.time.grid().map(|grid| grid.spec()) != Some(grid.spec())
        || !answers_fields(schema, series.fields.len())
    {
        return Err(DataFusionError::Execution(
            "timestamp input does not match its schema".into(),
        ));
    }
    let timestamps = grid.timestamps().map_err(crate::grid_series::external)?;
    let mut builder = GridSeriesBuilder::try_new(schema.clone())?;
    let mut cursors: Vec<_> = series.fields.iter().map(|field| field.cursor()).collect();
    let mut row = Vec::with_capacity(cursors.len());
    for (point, index) in series.time.positions() {
        let seconds = timestamps[point] as f64 / 1000.0;
        row.clear();
        for cursor in &mut cursors {
            let sample = cursor.at(index);
            row.push((!matches!(sample, SampleRef::Missing)).then_some(seconds));
        }
        builder.push(point, collapsed(schema, &mut row))?;
    }
    builder.finish(drop_metric_name(&series.metric)?)
}

/// Whether `schema` answers an input of `fields` fields: one value per field, or one value for a
/// multi-field row.
fn answers_fields(schema: &SeriesSchema, fields: usize) -> bool {
    schema.fields.len() == fields || (fields > 1 && schema.fields.len() == 1)
}

/// `row` as `schema` holds it. A one-field schema over a wider row takes the value any field holds:
/// every field of a row reports the same time.
fn collapsed<'a>(schema: &SeriesSchema, row: &'a mut Vec<Option<f64>>) -> &'a [Option<f64>] {
    if schema.fields.len() == 1 && row.len() > 1 {
        let value = row.iter().flatten().next().copied();
        row.truncate(1);
        row[0] = value;
    }
    row
}

/// One series over an instant selection, each field holding `value(sample, original time)` where
/// the selected row has a sample for it. A selection off the grid, going back, or naming a row the
/// series does not have fails.
fn project_selection(
    schema: &Arc<SeriesSchema>,
    metric: SeriesLabels,
    time: &[i64],
    fields: &SeriesFields,
    indices: &[u64],
    evaluation_timestamps: &[i64],
    value: impl Fn(SampleRef<'_>, i64) -> Result<f64>,
) -> Result<Option<Series>> {
    let grid = schema.eval_grid.as_ref().ok_or_else(|| {
        DataFusionError::Execution("an instant selection requires an evaluation grid".into())
    })?;
    if indices.len() != evaluation_timestamps.len()
        || !answers_fields(schema, fields.len())
        || fields.iter().any(|field| field.len() != time.len())
    {
        return Err(DataFusionError::Execution(
            "instant selection does not match its series or schema".into(),
        ));
    }
    let spec = grid.spec();
    let mut builder = GridSeriesBuilder::try_new(schema.clone())?;
    let mut cursors: Vec<_> = fields.iter().map(|field| field.cursor()).collect();
    // Consecutive points often select the same row; `row` is reused instead of re-read.
    let mut row: Vec<Option<f64>> = Vec::with_capacity(fields.len());
    let mut last: Option<(i128, usize)> = None;
    for (&index, &timestamp) in indices.iter().zip(evaluation_timestamps) {
        let offset = timestamp as i128 - spec.start_ms as i128;
        let position = offset / spec.step_ms as i128;
        let index = usize::try_from(index)
            .ok()
            .filter(|index| *index < time.len());
        let (Some(index), true) = (
            index,
            offset % spec.step_ms as i128 == 0
                && (0..spec.len as i128).contains(&position)
                && last.is_none_or(|(last_position, _)| last_position < position),
        ) else {
            return Err(DataFusionError::Execution(
                "instant selection points off the grid or out of the series".into(),
            ));
        };
        match last {
            Some((_, last_index)) if last_index == index => {}
            Some((_, last_index)) if last_index > index => {
                return Err(DataFusionError::Execution(
                    "instant selection rows must not go back".into(),
                ));
            }
            _ => {
                let time = time[index];
                row.clear();
                for cursor in &mut cursors {
                    let sample = cursor.at(index);
                    row.push(match sample {
                        SampleRef::Missing => None,
                        sample => Some(value(sample, time)?),
                    });
                }
            }
        }
        last = Some((position, index));
        builder.push(position as usize, collapsed(schema, &mut row))?;
    }
    builder.finish(metric)
}
