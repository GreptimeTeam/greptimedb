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

#[cfg(test)]
mod tests;

use common_query::prometheus::is_prometheus_stale_nan;
use datafusion::arrow::buffer::{Buffer, ScalarBuffer};
use datafusion_common::DataFusionError;
use datatypes::error::InvalidSeriesSnafu;
use datatypes::series::SeriesLabels;
use datatypes::series::histogram::HistogramView;
use datatypes::series::raw::{RawSeriesChunk, RawTimestamps};
use datatypes::series::samples::{SampleRef, Samples, SeriesFields, SeriesSchema};

use crate::grid_series::{label_set, render_label_set};

/// Rebuilds one raw series from every piece of one complete physical identity. Calls `reserve`
/// before each allocation, since the sizes depend on how the pieces interleave, and `shrink` once
/// the transient workspaces are freed.
pub(crate) fn merge_raw_identity_charging(
    schema: &SeriesSchema,
    chunks: &[RawSeriesChunk],
    reserve: &mut dyn FnMut(usize) -> std::result::Result<(), DataFusionError>,
    shrink: &mut dyn FnMut(usize),
) -> std::result::Result<RawSeriesChunk, DataFusionError> {
    let Some(first) = chunks.first() else {
        return Err(invalid("cannot merge an empty raw identity"));
    };
    let key = first.primary_key.clone();
    let labels = first
        .metric
        .as_ref()
        .ok_or_else(|| invalid("raw identity chunk has no explicit labels"))?
        .clone();
    for chunk in chunks {
        if chunk.primary_key != key {
            return Err(invalid("raw identity chunks have different primary keys"));
        }
        if chunk.metric.as_ref() != Some(&labels) {
            return Err(invalid(
                "raw identity chunks have different or missing labels",
            ));
        }
    }
    merge_raw_chunks(schema, chunks, key, labels, reserve, shrink)
}

/// Rebuilds one series from the pieces of every stored series whose labels make the same
/// Prometheus label set, the way Prometheus chains series with identical labels
/// (`storage.ChainedSeriesMerge`): samples in timestamp order, one per timestamp.
///
/// Prometheus keeps an arbitrary one of the samples several series hold at one timestamp. Here the
/// first sample that is not a stale marker wins, in the order of the stored primary keys, so the
/// answer does not depend on which region or partition delivered a piece first, and one series
/// going stale does not hide a live sample of another; only a timestamp every series marks stale
/// keeps the marker. The merged series is published under the smallest key and that series'
/// labels. Pieces of one stored series still have to agree at a shared timestamp, exactly as
/// [`merge_raw_identity_charging`] requires.
pub(crate) fn merge_raw_label_set_charging(
    schema: &SeriesSchema,
    chunks: &mut [RawSeriesChunk],
    reserve: &mut dyn FnMut(usize) -> std::result::Result<(), DataFusionError>,
    shrink: &mut dyn FnMut(usize),
) -> std::result::Result<RawSeriesChunk, DataFusionError> {
    // Stable, so the pieces of one stored series keep the order they arrived in.
    chunks.sort_by(|left, right| {
        left.primary_key
            .as_slice()
            .cmp(right.primary_key.as_slice())
    });
    let Some(first) = chunks.first() else {
        return Err(invalid("cannot merge an empty raw label set"));
    };
    let key = first.primary_key.clone();
    let labels = first
        .metric
        .as_ref()
        .ok_or_else(|| invalid("raw label set chunk has no explicit labels"))?
        .clone();
    let expected = label_set(&labels);
    for chunk in chunks.iter() {
        if chunk
            .metric
            .as_ref()
            .is_none_or(|metric| label_set(metric) != expected)
        {
            return Err(invalid(
                "raw label set chunks have different or missing labels",
            ));
        }
    }
    merge_raw_chunks(schema, chunks, key, labels, reserve, shrink)
}

fn invalid(reason: &str) -> DataFusionError {
    DataFusionError::External(Box::new(
        InvalidSeriesSnafu {
            reason: reason.to_string(),
        }
        .build(),
    ))
}

/// Chains `chunks` by timestamp. At a timestamp several chunks hold, the earliest chunk in `chunks`
/// whose row is not a stale marker wins, or the earliest one if every row is. Chunks of one
/// primary key have to be adjacent in `chunks` and hold the same sample there.
fn merge_raw_chunks(
    schema: &SeriesSchema,
    chunks: &[RawSeriesChunk],
    key: Buffer,
    labels: SeriesLabels,
    reserve: &mut dyn FnMut(usize) -> std::result::Result<(), DataFusionError>,
    shrink: &mut dyn FnMut(usize),
) -> std::result::Result<RawSeriesChunk, DataFusionError> {
    if schema.eval_grid.is_some() {
        return Err(invalid("raw series schema cannot have an evaluation grid"));
    }
    for chunk in chunks {
        if chunk.fields.len() != schema.fields.len()
            || chunk
                .fields
                .iter()
                .any(|field| field.len() != chunk.time.len())
        {
            return Err(invalid("raw identity chunk shape does not match schema"));
        }
    }

    let mut row_count = 0usize;
    for chunk in chunks.iter() {
        row_count = row_count.saturating_add(chunk.time.len());
    }
    let chunks_are_ordered_and_disjoint = chunks.windows(2).all(|pair| {
        pair[0]
            .time
            .as_buffer()
            .last()
            .zip(pair[1].time.as_buffer().first())
            .is_some_and(|(last, first)| last < first)
    });
    let mut transient_workspace_bytes = 0usize;
    let mut output_fields = Vec::with_capacity(schema.fields.len());
    let times = if chunks_are_ordered_and_disjoint {
        reserve(row_count.saturating_mul(std::mem::size_of::<i64>()))?;
        let mut times = Vec::with_capacity(row_count);
        for chunk in chunks {
            times.extend_from_slice(chunk.time.as_buffer());
        }
        for field_index in 0..schema.fields.len() {
            let mut parts = Vec::with_capacity(chunks.len());
            for chunk in chunks {
                let source = chunk
                    .fields
                    .get(field_index)
                    .ok_or_else(|| invalid("field index out of bounds"))?;
                reserve(std::mem::size_of::<Samples>())?;
                parts.push(
                    source
                        .slice(0, chunk.time.len())
                        .map_err(|error| DataFusionError::External(Box::new(error)))?,
                );
            }
            output_fields.push(
                Samples::try_from_chunks(parts)
                    .map_err(|error| DataFusionError::External(Box::new(error)))?,
            );
        }
        times
    } else {
        transient_workspace_bytes = row_count
            .saturating_mul(std::mem::size_of::<(i64, usize, usize)>())
            .saturating_mul(2);
        reserve(row_count.saturating_mul(std::mem::size_of::<(i64, usize, usize)>()))?;
        let mut rows = Vec::with_capacity(row_count);
        for (chunk_index, chunk) in chunks.iter().enumerate() {
            for row_index in 0..chunk.time.len() {
                rows.push((chunk.time.as_buffer()[row_index], chunk_index, row_index));
            }
        }
        rows.sort_unstable();

        reserve(
            rows.len()
                .saturating_mul(std::mem::size_of::<(i64, usize, usize)>()),
        )?;
        let mut selected = Vec::with_capacity(rows.len());
        let mut index = 0;
        while index < rows.len() {
            let mut end = index + 1;
            while end < rows.len() && rows[end].0 == rows[index].0 {
                end += 1;
            }
            // `chunks` is ordered by primary key, so the rows of one key are adjacent here.
            let mut key_first = index;
            for current in index + 1..end {
                if chunks[rows[current].1].primary_key != chunks[rows[key_first].1].primary_key {
                    key_first = current;
                    continue;
                }
                for field_index in 0..schema.fields.len() {
                    if !samples_equal(
                        field_sample(chunks, rows[key_first], field_index)?,
                        field_sample(chunks, rows[current], field_index)?,
                    ) {
                        return Err(invalid(&conflicting_samples(&labels, rows[index].0)));
                    }
                }
            }
            let mut winner = rows[index];
            if end - index > 1 {
                for &row in &rows[index..end] {
                    if !row_is_stale(chunks, row, schema.fields.len())? {
                        winner = row;
                        break;
                    }
                }
            }
            selected.push(winner);
            index = end;
        }

        reserve(selected.len().saturating_mul(std::mem::size_of::<i64>()))?;
        let mut times = Vec::with_capacity(selected.len());
        for row in &selected {
            times.push(row.0);
        }
        for field_index in 0..schema.fields.len() {
            let mut parts = Vec::new();
            let mut start = 0;
            while start < selected.len() {
                let (chunk_index, row_index) = (selected[start].1, selected[start].2);
                let mut end = start + 1;
                while end < selected.len()
                    && selected[end].1 == chunk_index
                    && selected[end].2 == selected[end - 1].2 + 1
                {
                    end += 1;
                }
                let source = chunks[chunk_index]
                    .fields
                    .get(field_index)
                    .ok_or_else(|| invalid("field index out of bounds"))?;
                reserve(std::mem::size_of::<Samples>())?;
                parts.push(
                    source
                        .slice(row_index, end - start)
                        .map_err(|error| DataFusionError::External(Box::new(error)))?,
                );
                start = end;
            }
            output_fields.push(
                Samples::try_from_chunks(parts)
                    .map_err(|error| DataFusionError::External(Box::new(error)))?,
            );
        }
        times
    };
    let result = RawSeriesChunk::try_new(
        schema,
        key,
        Some(labels),
        RawTimestamps::try_new(ScalarBuffer::from(times))
            .map_err(|error| DataFusionError::External(Box::new(error)))?,
        SeriesFields::try_from_vec(output_fields)
            .map_err(|error| DataFusionError::External(Box::new(error)))?,
        true,
    )
    .map_err(|error| DataFusionError::External(Box::new(error)))?;
    shrink(transient_workspace_bytes);
    Ok(result)
}

/// Raw timestamps strictly increase within a chunk, so the two samples come from two chunks of
/// one identity: normally two regions of a table partitioned on a non-tag column, each holding
/// one side of an overwrite. Two chunks of one region should never disagree, so the cause is
/// stated as likely.
fn conflicting_samples(labels: &SeriesLabels, timestamp: i64) -> String {
    format!(
        "series {} has two different samples at timestamp {timestamp} ms, read from different \
         regions or scan partitions. Likely cause: the table is partitioned on a non-tag column \
         and this sample was written with values on both sides of a partition bound, so each \
         region kept one version",
        render_label_set(&label_set(labels))
    )
}

fn field_sample(
    chunks: &[RawSeriesChunk],
    (_, chunk_index, row_index): (i64, usize, usize),
    field_index: usize,
) -> std::result::Result<SampleRef<'_>, DataFusionError> {
    Ok(chunks[chunk_index]
        .fields
        .get(field_index)
        .ok_or_else(|| invalid("field index out of bounds"))?
        .sample(row_index))
}

/// Matches the range and instant evaluators: a stale marker in any field makes the row stale.
fn row_is_stale(
    chunks: &[RawSeriesChunk],
    row: (i64, usize, usize),
    field_count: usize,
) -> std::result::Result<bool, DataFusionError> {
    for field_index in 0..field_count {
        let stale = match field_sample(chunks, row, field_index)? {
            SampleRef::Float(value) => is_prometheus_stale_nan(value),
            SampleRef::Histogram(histogram) => is_prometheus_stale_nan(histogram.sum),
            SampleRef::Missing => false,
        };
        if stale {
            return Ok(true);
        }
    }
    Ok(false)
}

fn samples_equal(left: SampleRef<'_>, right: SampleRef<'_>) -> bool {
    match (left, right) {
        (SampleRef::Missing, SampleRef::Missing) => true,
        (SampleRef::Float(a), SampleRef::Float(b)) => a.to_bits() == b.to_bits(),
        (SampleRef::Histogram(a), SampleRef::Histogram(b)) => histograms_equal(a, b),
        _ => false,
    }
}

fn histograms_equal(a: HistogramView<'_>, b: HistogramView<'_>) -> bool {
    a.schema == b.schema
        && a.zero_threshold.to_bits() == b.zero_threshold.to_bits()
        && a.sum.to_bits() == b.sum.to_bits()
        && a.count.to_bits() == b.count.to_bits()
        && a.zero_count.to_bits() == b.zero_count.to_bits()
        && a.reset_hint == b.reset_hint
        && a.start_timestamp == b.start_timestamp
        && float_slices_equal(a.custom_values, b.custom_values)
        && a.positive.span_offsets == b.positive.span_offsets
        && a.positive.span_lengths == b.positive.span_lengths
        && float_slices_equal(a.positive.buckets, b.positive.buckets)
        && a.negative.span_offsets == b.negative.span_offsets
        && a.negative.span_lengths == b.negative.span_lengths
        && float_slices_equal(a.negative.buckets, b.negative.buckets)
}

fn float_slices_equal(a: &[f64], b: &[f64]) -> bool {
    a.len() == b.len() && a.iter().zip(b).all(|(a, b)| a.to_bits() == b.to_bits())
}
