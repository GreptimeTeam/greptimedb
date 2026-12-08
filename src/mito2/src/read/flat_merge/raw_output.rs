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
use std::cell::Cell;
use std::time::Instant;

use async_stream::try_stream;
use datatypes::arrow::array::{
    Array, BinaryArray, Float64Array, TimestampMillisecondArray, UInt8Array, UInt64Array,
};
use datatypes::arrow::record_batch::RecordBatch;
use datatypes::arrow::{
    array::builder::Float64Builder,
    buffer::{Buffer, ScalarBuffer},
};
use datatypes::series::{
    raw::{RawSeriesChunk, RawTimestamps},
    samples::{Samples, SeriesFields},
};
use datatypes::timestamp::timestamp_array_to_primitive;
use futures::TryStreamExt;

use crate::error::{InvalidRecordBatchSnafu, Result};
use crate::metrics::COLUMNAR_READ_COUNT;
use crate::read::dedup::DedupMetrics;
use crate::read::flat_merge::{
    GenericNode, MergeAlgo, MergeMetrics, RowCursor, SortColumns, SortKeys, SortSequence,
};
use crate::read::scan_util::PartitionMetrics;
use crate::series_index::format::{
    DeferredPutSequence, FloatPutBlock, PutSequence, SampleTimeView, SampleTimestamps,
};
use crate::sst::parquet::flat_format::{primary_key_column_index, time_index_column_index};
use crate::sst::parquet::format::{FIXED_POS_COLUMN_NUM, PrimaryKeyArray};

fn invalid(reason: impl Into<String>) -> crate::error::Error {
    InvalidRecordBatchSnafu {
        reason: reason.into(),
    }
    .build()
}

pub(crate) type RawInputStream = futures::stream::BoxStream<'static, Result<RawInput>>;

pub(crate) enum RawInput {
    Flat(RecordBatch),
    Dense {
        batch: RecordBatch,
        key: Buffer,
        /// Sample value, time, sequence and operation slots in the projection.
        columns: [usize; 4],
    },
    FloatPut {
        key: Buffer,
        block: FloatPutBlock,
    },
}

/// A missing validity view means every value is present. A missing operations view means every row is a Put.
struct FloatRows<'a> {
    time: SampleTimeView<'a>,
    values: &'a [f64],
    nullable_values: Option<&'a Float64Array>,
    operations: Option<&'a [u8]>,
}

impl RawInput {
    pub(crate) fn into_flat(self) -> Result<RecordBatch> {
        match self {
            Self::Flat(batch) => Ok(batch),
            Self::Dense { .. } | Self::FloatPut { .. } => InvalidRecordBatchSnafu {
                reason: "typed samples require raw merge output".to_string(),
            }
            .fail(),
        }
    }

    fn num_rows(&self) -> usize {
        match self {
            Self::Flat(batch) | Self::Dense { batch, .. } => batch.num_rows(),
            Self::FloatPut { block, .. } => block.time.len(),
        }
    }

    fn unresolved_sequence(&self) -> Option<&DeferredPutSequence> {
        if let Self::FloatPut { block, .. } = self
            && let PutSequence::Deferred(sequence) = &block.sequence
            && sequence.values().is_none()
        {
            return Some(sequence);
        }
        None
    }

    fn uniform_bounds(&self) -> Result<Option<(&Buffer, i64, i64)>> {
        let (key, timestamps) = match self {
            Self::Flat(_) => return Ok(None),
            Self::Dense {
                batch,
                key,
                columns,
            } => {
                let time = batch
                    .column(columns[1])
                    .as_any()
                    .downcast_ref::<TimestampMillisecondArray>()
                    .ok_or_else(|| invalid("invalid raw merge timestamp"))?;
                (key, SampleTimeView::Explicit(time.values()))
            }
            Self::FloatPut { key, block } => (key, block.time.view()),
        };
        let last = timestamps
            .len()
            .checked_sub(1)
            .ok_or_else(|| invalid("empty raw merge input"))?;
        Ok(Some((
            key,
            timestamps.timestamp(0),
            timestamps.timestamp(last),
        )))
    }

    /// Resolves the new block and any live peer that can compare a sequence with it.
    /// A pair of cursors can acquire a new tie only when one loads a new block.
    fn resolve_sequences(&self, active: &[Option<Self>]) -> Result<u64> {
        let mut resolved = 0;
        if let Some(incoming) = self.unresolved_sequence() {
            // A deferred sequence belongs to one exact series. Compute its bounds once, and
            // only inspect the peer's sequence after its key and time could tie.
            let bounds = self.uniform_bounds()?;
            let mut incoming = Some(incoming);
            for peer in active.iter().flatten() {
                if let Some((key, first, last)) = bounds
                    && !peer.may_tie(key, first, last)?
                {
                    continue;
                }
                if let Some(sequence) = incoming.take() {
                    resolved += u64::from(sequence.resolve()?);
                }
                if let Some(sequence) = peer.unresolved_sequence() {
                    resolved += u64::from(sequence.resolve()?);
                }
            }
        } else {
            for peer in active.iter().flatten() {
                let Some(sequence) = peer.unresolved_sequence() else {
                    continue;
                };
                if let Some((key, first, last)) = peer.uniform_bounds()?
                    && !self.may_tie(key, first, last)?
                {
                    continue;
                }
                resolved += u64::from(sequence.resolve()?);
            }
        }
        Ok(resolved)
    }

    fn may_tie(&self, key: &Buffer, first: i64, last: i64) -> Result<bool> {
        let other = match self {
            Self::Flat(batch) => {
                return Ok(flat_may_contain_key_time(
                    batch,
                    key.as_slice(),
                    first,
                    last,
                ));
            }
            Self::Dense { key, .. } | Self::FloatPut { key, .. } => key,
        };
        if other != key {
            return Ok(false);
        }
        Ok(self
            .uniform_bounds()?
            .is_none_or(|(_, low, high)| first <= high && low <= last))
    }

    fn float_rows(&self) -> Result<FloatRows<'_>> {
        let (batch, columns) = match self {
            Self::Flat(batch) => (batch, [0, 1, 3, 4]),
            Self::Dense { batch, columns, .. } => (batch, *columns),
            Self::FloatPut { block, .. } => {
                return Ok(FloatRows {
                    time: block.time.view(),
                    values: &block.values,
                    nullable_values: None,
                    operations: None,
                });
            }
        };
        let [value, time, _, operation] = columns;
        let values = batch
            .column(value)
            .as_any()
            .downcast_ref::<Float64Array>()
            .ok_or_else(|| invalid("invalid raw merge column"))?;
        let time = batch
            .column(time)
            .as_any()
            .downcast_ref::<TimestampMillisecondArray>()
            .ok_or_else(|| invalid("invalid raw merge column"))?;
        let operations = batch
            .column(operation)
            .as_any()
            .downcast_ref::<UInt8Array>()
            .ok_or_else(|| invalid("invalid raw merge column"))?;
        Ok(FloatRows {
            time: SampleTimeView::Explicit(time.values()),
            values: values.values(),
            nullable_values: (values.null_count() != 0).then_some(values),
            operations: Some(operations.values()),
        })
    }

    fn sort_columns(&self) -> Result<SortColumns> {
        match self {
            Self::Flat(batch) => SortColumns::try_new(batch),
            Self::Dense {
                batch,
                key,
                columns,
            } => {
                let (timestamp, _) = timestamp_array_to_primitive(batch.column(columns[1]))
                    .ok_or_else(|| {
                        InvalidRecordBatchSnafu {
                            reason: "invalid prepared sample timestamp".to_string(),
                        }
                        .build()
                    })?;
                let sequence = batch
                    .column(columns[2])
                    .as_any()
                    .downcast_ref::<UInt64Array>()
                    .ok_or_else(|| {
                        InvalidRecordBatchSnafu {
                            reason: "invalid prepared sample sequence".to_string(),
                        }
                        .build()
                    })?
                    .clone();
                Ok(SortColumns {
                    keys: SortKeys::Uniform(key.clone()),
                    timestamp: SampleTimestamps::Explicit(timestamp.values().clone()),
                    sequence: SortSequence::Array(sequence),
                    #[cfg(test)]
                    primary_key_lookups: Cell::new(0),
                })
            }
            Self::FloatPut { key, block } => Ok(SortColumns {
                keys: SortKeys::Uniform(key.clone()),
                timestamp: block.time.clone(),
                sequence: match &block.sequence {
                    PutSequence::Constant(sequence) => SortSequence::Constant(*sequence),
                    PutSequence::PerRow(values) => {
                        SortSequence::Array(UInt64Array::new(values.clone(), None))
                    }
                    PutSequence::Deferred(sequence) => SortSequence::Deferred(sequence.clone()),
                },
                #[cfg(test)]
                primary_key_lookups: Cell::new(0),
            }),
        }
    }
}

/// A flat input is ordered by exact key and then time, even when its dictionary
/// stores keys in a different order. A surviving candidate must have a row in the
/// inclusive interval `[(key, first), (key, last)]`.
fn flat_may_contain_key_time(batch: &RecordBatch, key: &[u8], first: i64, last: i64) -> bool {
    let columns = batch.num_columns();
    if columns < FIXED_POS_COLUMN_NUM {
        return true;
    }
    let Some(indices) = batch
        .column(primary_key_column_index(columns))
        .as_any()
        .downcast_ref::<PrimaryKeyArray>()
    else {
        return true;
    };
    let Some(keys) = indices.values().as_any().downcast_ref::<BinaryArray>() else {
        return true;
    };
    let Some(times) = batch
        .column(time_index_column_index(columns))
        .as_any()
        .downcast_ref::<TimestampMillisecondArray>()
    else {
        return true;
    };
    if indices.null_count() != 0 || keys.null_count() != 0 || times.null_count() != 0 {
        return true;
    }

    let at = |row| {
        (
            keys.value(indices.keys().value(row) as usize),
            times.value(row),
        )
    };
    let low = (key, first);
    let high = (key, last);
    let rows = batch.num_rows();
    if rows == 0 || at(0) > high || at(rows - 1) < low {
        return false;
    }
    let (mut left, mut right) = (0, rows);
    while left < right {
        let mid = left + (right - left) / 2;
        if at(mid) < low {
            left = mid + 1;
        } else {
            right = mid;
        }
    }
    left < rows && at(left) <= high
}

type RawNode = GenericNode<RawInputStream>;

async fn advance(
    node: &mut RawNode,
    active: &[Option<RawInput>],
    has_deferred_sequences: &mut bool,
    metrics: &mut RawMergeMetrics,
) -> Result<Option<RawInput>> {
    node.cursor = None;
    while let Some(page) = node.iter.try_next().await? {
        if page.num_rows() != 0 {
            *has_deferred_sequences |= page.unresolved_sequence().is_some();
            if *has_deferred_sequences {
                metrics.sequence_decodes += page.resolve_sequences(active)?;
            }
            node.cursor = Some(RowCursor::new(page.sort_columns()?));
            return Ok(Some(page));
        }
    }
    Ok(None)
}

/// Rows from one source that the merge can consume before the next source.
struct RawRun<'a> {
    source_id: usize,
    start: usize,
    count: usize,
    remain: usize,
    retry_at: usize,
    keys: &'a SortKeys,
}

/// Returns a disjoint run or advances one row when the next source can overlap.
fn select_run(algo: &mut MergeAlgo<RawNode>) -> Result<RawRun<'_>> {
    let disjoint = algo.can_fetch_batch();
    let (winner, second) = algo.hot.winner_and_second_best();
    let winner = winner.ok_or_else(|| invalid("missing raw merge winner"))?;
    let cursor = winner.current_cursor();
    let remain = cursor.columns.num_rows() - cursor.offset;
    let mut retry_at = cursor.next_run_probe;
    let count = if disjoint {
        remain
    } else if cursor.offset >= retry_at {
        let second = second
            .ok_or_else(|| invalid("missing raw merge competitor"))?
            .current_cursor();
        let mut low = cursor.offset;
        let mut high = cursor.columns.num_rows();
        while low < high {
            let mid = low + (high - low) / 2;
            let before = cursor
                .columns
                .primary_key_at(mid)
                .cmp(second.first_primary_key())
                .then_with(|| {
                    cursor
                        .columns
                        .timestamp_at(mid)
                        .cmp(&second.first_timestamp())
                })
                .is_lt();
            if before {
                low = mid + 1;
            } else {
                high = mid;
            }
        }
        let count = low - cursor.offset;
        if count == 0 {
            retry_at = cursor.offset.saturating_add(16);
        }
        count.max(1)
    } else {
        1
    };
    Ok(RawRun {
        source_id: winner.node_index,
        start: cursor.offset,
        count,
        remain,
        retry_at,
        keys: &cursor.columns.keys,
    })
}

/// Emits the visible typed rows of a prepared single-float LastRow scan.
pub(crate) fn merge_raw_float(
    inputs: Vec<RawInputStream>,
    batch_size: usize,
    partition_metrics: Option<PartitionMetrics>,
) -> futures::stream::BoxStream<'static, Result<datatypes::series::raw::RawSeriesChunk>> {
    Box::pin(try_stream! {
        let mut metrics = RawMergeMetrics::new(partition_metrics);
        let batch_size = batch_size.max(1);
        let mut current_inputs: Vec<_> = (0..inputs.len()).map(|_| None).collect();
        let mut has_deferred_sequences = false;
        let mut nodes = Vec::with_capacity(inputs.len());
        for (node_index, iter) in inputs.into_iter().enumerate() {
            let mut node = RawNode { node_index, iter, cursor: None };
            let batch = advance(&mut node, &current_inputs, &mut has_deferred_sequences, &mut metrics).await?;
            if batch.is_some() {
                current_inputs[node_index] = batch;
                nodes.push(node);
            }
        }
        let mut algo = MergeAlgo::new(nodes);
        let mut output = RawFloatOutput::new(batch_size);
        while algo.has_rows() {
            let selected = select_run(&mut algo);
            let RawRun { source_id, start, count, remain, retry_at, keys } = selected?;
            let FloatRows { time, values, nullable_values, operations } =
                current_inputs[source_id].as_ref().ok_or_else(|| invalid("missing raw merge input"))?.float_rows()?;
            let mut row = start;
            while row < start + count {
                let (key, end) = keys.run(row, start + count);
                if output.key.as_ref().is_none_or(|current| {
                    current.as_slice() != key.as_slice()
                }) {
                    if let Some(chunk) = output.emit(true)? {
                        metrics.pause();
                        yield chunk;
                        metrics.resume();
                    }
                    output.key = Some(key);
                    output.last_timestamp = None;
                }
                if end - row >= 8
                    && output.last_timestamp != Some(time.timestamp(row))
                    && nullable_values.is_none()
                    && operations.is_none_or(|rows| rows[row..end]
                        .iter()
                        .all(|&op| op == api::v1::OpType::Put as u8))
                    && (operations.is_none() || time.strictly_increasing(row..end))
                {
                    // The winner tree already proved that this run precedes
                    // the next source. Its rows need no scalar dedup or filtering.
                    let mut next = row;
                    while next < end {
                        if let Some(chunk) = output.emit_if_full(batch_size)? {
                            metrics.pause();
                            yield chunk;
                            metrics.resume();
                        }
                        let len = (end - next).min(batch_size - output.timestamps.len());
                        let last = next + len;
                        time.append(next..last, &mut output.timestamps);
                        output.values.append_slice(&values[next..last]);
                        output.last_timestamp = Some(time.timestamp(last - 1));
                        next = last;
                    }
                    row = end;
                    continue;
                }
                for current in row..end {
                    let timestamp = time.timestamp(current);
                    if output.last_timestamp == Some(timestamp) {
                        metrics.dedup.num_unselected_rows += 1;
                        continue;
                    }
                    output.last_timestamp = Some(timestamp);
                    if operations.is_some_and(|rows| rows[current] != api::v1::OpType::Put as u8) {
                        metrics.dedup.num_unselected_rows += 1;
                        metrics.dedup.num_deleted_rows += 1;
                        continue;
                    }
                    if let Some(chunk) = output.emit_if_full(batch_size)? {
                        metrics.pause();
                        yield chunk;
                        metrics.resume();
                    }
                    output.timestamps.push(timestamp);
                    output.values.append_option(nullable_values
                        .is_none_or(|array| array.is_valid(current))
                        .then(|| values[current]));
                }
                row = end;
            }
            if count == remain {
                let mut node = algo.pop_hot_for_batch_transition().ok_or_else(|| invalid("missing raw merge winner"))?;
                current_inputs[source_id] = None;
                node.cursor = None;
                current_inputs[source_id] = advance(&mut node, &current_inputs, &mut has_deferred_sequences, &mut metrics).await?;
                algo.reheap_after_batch_transition(node);
            } else {
                let cursor = algo.hottest_mut().and_then(|node| node.cursor.as_mut()).ok_or_else(|| invalid("missing raw merge cursor"))?;
                cursor.offset += count;
                cursor.next_run_probe = retry_at;
                cursor.primary_key_range = cursor.columns.primary_key_range_at(cursor.offset);
                algo.repair_hot_root();
            }
        }
        if let Some(chunk) = output.emit(true)? {
            metrics.pause();
            yield chunk;
        }
    })
}

/// Reports fused merge time and dedup counts when the raw stream finishes or is dropped.
struct RawMergeMetrics {
    partition: Option<PartitionMetrics>,
    started: Option<Instant>,
    merge: MergeMetrics,
    dedup: DedupMetrics,
    sequence_decodes: u64,
}

impl RawMergeMetrics {
    fn new(partition: Option<PartitionMetrics>) -> Self {
        Self {
            started: partition.as_ref().map(|_| Instant::now()),
            partition,
            merge: MergeMetrics::default(),
            dedup: DedupMetrics::default(),
            sequence_decodes: 0,
        }
    }

    fn pause(&mut self) {
        if let Some(started) = self.started.take() {
            self.merge.scan_cost += started.elapsed();
        }
    }

    fn resume(&mut self) {
        self.started = self.partition.as_ref().map(|_| Instant::now());
    }
}

impl Drop for RawMergeMetrics {
    fn drop(&mut self) {
        self.pause();
        if self.sequence_decodes != 0 {
            COLUMNAR_READ_COUNT
                .with_label_values(&["float_put_sequences_resolved"])
                .inc_by(self.sequence_decodes);
        }
        if let Some(partition) = &self.partition {
            partition.merge_metrics_reporter().report(&mut self.merge);
            partition.dedup_metrics_reporter().report(&mut self.dedup);
        }
    }
}

/// Latches LastRow visibility before dropping the operation and sequence columns.
/// Input is sorted by (exact key, timestamp, descending sequence).
struct RawFloatOutput {
    key: Option<Buffer>,
    last_timestamp: Option<i64>,
    timestamps: Vec<i64>,
    values: Float64Builder,
}

impl RawFloatOutput {
    fn new(batch_rows: usize) -> Self {
        Self {
            key: None,
            last_timestamp: None,
            timestamps: Vec::new(),
            values: Float64Builder::with_capacity(batch_rows),
        }
    }

    /// Emits a full batch when more rows follow for the current series.
    fn emit_if_full(&mut self, batch_size: usize) -> Result<Option<RawSeriesChunk>> {
        if self.timestamps.len() == batch_size {
            return self.emit(false);
        }
        Ok(None)
    }

    /// Emits buffered rows. `is_last` marks the final chunk for the current series.
    fn emit(&mut self, is_last: bool) -> Result<Option<RawSeriesChunk>> {
        if self.timestamps.is_empty() {
            return Ok(None);
        }
        let time = RawTimestamps::try_new(ScalarBuffer::from(std::mem::take(&mut self.timestamps)))
            .map_err(|error| invalid(error.to_string()))?;
        let samples = Samples::from_float(self.values.finish());
        Ok(Some(RawSeriesChunk {
            primary_key: self
                .key
                .clone()
                .ok_or_else(|| invalid("missing raw merge key"))?,
            metric: None,
            time,
            fields: SeriesFields::one(samples),
            is_last,
        }))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use datatypes::arrow::array::{
        ArrayRef, BinaryArray, DictionaryArray, Float64Array, TimestampMillisecondArray,
        UInt8Array, UInt32Array, UInt64Array,
    };
    use datatypes::arrow::datatypes::UInt32Type;
    use datatypes::arrow::record_batch::RecordBatch;

    use datatypes::series::samples::DenseSamplesRef;
    use futures::stream;

    use super::*;
    use crate::series_index::format::RegularTimestamps;

    #[tokio::test]
    async fn float_put_wins_timestamp_ties_by_sequence() {
        let block = |time: SampleTimestamps, values: Vec<f64>, sequence| RawInput::FloatPut {
            key: Buffer::from(b"series".to_vec()),
            block: FloatPutBlock {
                time,
                values: values.into(),
                sequence,
            },
        };
        let inputs: Vec<RawInputStream> = [
            block(
                SampleTimestamps::Regular(RegularTimestamps::new(1, 1, 2).unwrap()),
                vec![10.0, 20.0],
                PutSequence::Constant(4),
            ),
            block(
                SampleTimestamps::Explicit(vec![2, 3].into()),
                vec![21.0, 30.0],
                PutSequence::PerRow(vec![6, 3].into()),
            ),
        ]
        .into_iter()
        .map(|page| Box::pin(stream::iter([Ok(page)])) as RawInputStream)
        .collect();
        let output = merge_raw_float(inputs, 1024, None)
            .try_collect::<Vec<_>>()
            .await
            .unwrap();

        assert_eq!(output.len(), 1);
        assert_eq!(output[0].time.as_buffer().as_ref(), &[1, 2, 3]);
        let Some(DenseSamplesRef::Float(values)) = output[0].fields.get(0).unwrap().dense() else {
            panic!("expected float values");
        };
        assert_eq!(values.values().as_ref(), &[10.0, 21.0, 30.0]);
        assert!(output[0].is_last);
    }

    #[tokio::test]
    async fn defers_sequences_until_a_later_block_can_tie() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let block = |key: &[u8],
                     time: Vec<i64>,
                     values: Vec<f64>,
                     seq: [u64; 2],
                     decodes: &Arc<AtomicUsize>| {
            let decodes = decodes.clone();
            RawInput::FloatPut {
                key: Buffer::from(key.to_vec()),
                block: FloatPutBlock {
                    time: SampleTimestamps::Explicit(time.into()),
                    values: values.into(),
                    sequence: PutSequence::Deferred(Arc::new(DeferredPutSequence::new(
                        128,
                        move || {
                            decodes.fetch_add(1, Ordering::Relaxed);
                            Ok(ScalarBuffer::from(seq.to_vec()))
                        },
                    ))),
                },
            }
        };
        let before_tie = Arc::new(AtomicUsize::new(0));
        let arrives_later = Arc::new(AtomicUsize::new(0));
        let already_live = Arc::new(AtomicUsize::new(0));
        let another_key = Arc::new(AtomicUsize::new(0));
        let inputs: Vec<RawInputStream> = [
            vec![
                block(b"a", vec![1, 2], vec![1.0, 2.0], [2, 2], &before_tie),
                block(b"a", vec![3, 5], vec![30.0, 50.0], [9, 2], &arrives_later),
            ],
            vec![block(
                b"a",
                vec![3, 6],
                vec![3.0, 6.0],
                [5, 7],
                &already_live,
            )],
            vec![block(
                b"z",
                vec![3, 6],
                vec![300.0, 600.0],
                [10, 10],
                &another_key,
            )],
        ]
        .into_iter()
        .map(|blocks| Box::pin(stream::iter(blocks.into_iter().map(Ok))) as RawInputStream)
        .collect();
        let chunks = merge_raw_float(inputs, 1024, None)
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(chunks.len(), 2);
        assert_eq!(chunks[0].time.as_buffer().as_ref(), &[1, 2, 3, 5, 6]);
        let Some(DenseSamplesRef::Float(values)) = chunks[0].fields.get(0).unwrap().dense() else {
            panic!("expected float values");
        };
        assert_eq!(values.values().as_ref(), &[1.0, 2.0, 30.0, 50.0, 6.0]);
        assert_eq!(before_tie.load(Ordering::Relaxed), 0);
        assert_eq!(another_key.load(Ordering::Relaxed), 0);
        assert_eq!(arrives_later.load(Ordering::Relaxed), 1);
        assert_eq!(already_live.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn resolves_deferred_sequences_only_for_matching_flat_rows() {
        let dictionary = DictionaryArray::<UInt32Type>::try_new(
            UInt32Array::from(vec![1, 2, 2, 0]),
            Arc::new(BinaryArray::from_iter_values([b"z", b"a", b"c"])),
        )
        .unwrap();
        let flat = RecordBatch::try_from_iter([
            (
                "value",
                Arc::new(Float64Array::from(vec![9.0, 3.0, 7.0, 1.0])) as ArrayRef,
            ),
            (
                "time",
                Arc::new(TimestampMillisecondArray::from(vec![9, 3, 7, 1])),
            ),
            ("key", Arc::new(dictionary)),
            ("sequence", Arc::new(UInt64Array::from(vec![1; 4]))),
            (
                "operation",
                Arc::new(UInt8Array::from(vec![api::v1::OpType::Put as u8; 4])),
            ),
        ])
        .unwrap();
        let deferred = |key: &[u8], time: Vec<i64>, values: Vec<f64>| {
            let sequence = Arc::new(DeferredPutSequence::new(128, || {
                Ok(ScalarBuffer::from(vec![10; 2]))
            }));
            let input = RawInput::FloatPut {
                key: Buffer::from(key.to_vec()),
                block: FloatPutBlock {
                    time: SampleTimestamps::Explicit(time.into()),
                    values: values.into(),
                    sequence: PutSequence::Deferred(sequence.clone()),
                },
            };
            (input, sequence)
        };
        let (other_time, other_time_seq) = deferred(b"a", vec![1, 7], vec![1.0, 7.0]);
        let (matching_row, matching_seq) = deferred(b"c", vec![3, 5], vec![30.0, 50.0]);
        let (absent_key, absent_key_seq) = deferred(b"d", vec![3, 7], vec![300.0, 700.0]);
        // The flat batch begins after the deferred cursors are already live.
        let inputs: Vec<RawInputStream> =
            [other_time, matching_row, absent_key, RawInput::Flat(flat)]
                .into_iter()
                .map(|page| Box::pin(stream::iter([Ok(page)])) as RawInputStream)
                .collect();
        let chunks = merge_raw_float(inputs, 1024, None)
            .try_collect::<Vec<_>>()
            .await
            .unwrap();

        assert!(other_time_seq.values().is_none());
        assert!(absent_key_seq.values().is_none());
        assert!(matching_seq.values().is_some());
        let chunk = chunks
            .iter()
            .find(|chunk| chunk.primary_key.as_slice() == b"c")
            .unwrap();
        assert_eq!(chunk.time.as_ref(), &[3, 5, 7]);
        let Some(DenseSamplesRef::Float(values)) = chunk.fields.get(0).unwrap().dense() else {
            panic!("expected float samples");
        };
        assert_eq!(values.values().as_ref(), &[30.0, 50.0, 7.0]);
    }

    #[rstest::rstest]
    #[case(false)]
    #[case(true)]
    #[tokio::test]
    async fn bulk_put_run_keeps_chunk_boundaries_and_values(#[case] regular: bool) {
        let times: Vec<_> = (0..20_i64).collect();
        let values: Vec<_> = times.iter().map(|&time| time as f64 * 0.5).collect();
        let key = Buffer::from(vec![b'a']);
        let block = if regular {
            RawInput::FloatPut {
                key,
                block: FloatPutBlock {
                    time: SampleTimestamps::Regular(
                        RegularTimestamps::new(0, 1, times.len()).unwrap(),
                    ),
                    values: values.clone().into(),
                    sequence: PutSequence::Constant(1),
                },
            }
        } else {
            let batch = RecordBatch::try_from_iter([
                (
                    "value",
                    Arc::new(Float64Array::from(values.clone())) as ArrayRef,
                ),
                (
                    "time",
                    Arc::new(TimestampMillisecondArray::from(times.clone())),
                ),
                ("sequence", Arc::new(UInt64Array::from(vec![1; 20]))),
                (
                    "operation",
                    Arc::new(UInt8Array::from(vec![api::v1::OpType::Put as u8; 20])),
                ),
            ])
            .unwrap();
            RawInput::Dense {
                batch,
                key,
                columns: [0, 1, 2, 3],
            }
        };
        let input: RawInputStream = Box::pin(stream::iter([Ok(block)]));
        let chunks: Vec<_> = merge_raw_float(vec![input], 8, None)
            .try_collect()
            .await
            .unwrap();
        assert_eq!(chunks.len(), 3);
        for (index, chunk) in chunks.iter().enumerate() {
            let range = index * 8..((index + 1) * 8).min(times.len());
            assert_eq!(chunk.primary_key.as_slice(), b"a");
            assert_eq!(chunk.time.as_buffer().as_ref(), &times[range.clone()]);
            assert_eq!(chunk.is_last, index == 2);
            let Some(DenseSamplesRef::Float(column)) = chunk.fields.as_slice()[0].dense() else {
                panic!("expected float samples");
            };
            assert_eq!(column.values().as_ref(), &values[range]);
            assert_eq!(column.null_count(), 0);
        }
    }

    #[tokio::test]
    async fn merge_dense_and_dictionary_keys_with_deletes() {
        let batch =
            |timestamps: Vec<i64>, sequence: Vec<u64>, ops: Vec<u8>, values: Vec<Option<f64>>| {
                RecordBatch::try_from_iter([
                    ("value", Arc::new(Float64Array::from(values)) as ArrayRef),
                    (
                        "time",
                        Arc::new(TimestampMillisecondArray::from(timestamps)),
                    ),
                    ("sequence", Arc::new(UInt64Array::from(sequence))),
                    ("operation", Arc::new(UInt8Array::from(ops))),
                ])
                .unwrap()
            };
        let put = api::v1::OpType::Put as u8;
        let delete = api::v1::OpType::Delete as u8;
        let dense = RawInput::Dense {
            batch: batch(
                vec![10, 20, 30],
                vec![1, 5, 1],
                vec![put, delete, put],
                vec![Some(1.), None, Some(3.)],
            ),
            key: Buffer::from(vec![b'a']),
            columns: [0, 1, 2, 3],
        };
        let page = batch(
            vec![20, 25, 1],
            vec![2, 1, 1],
            vec![put; 3],
            vec![Some(20.), Some(2.5), Some(9.)],
        );
        let keys = DictionaryArray::<UInt32Type>::new(
            UInt32Array::from(vec![0, 0, 1]),
            Arc::new(BinaryArray::from_vec(vec![
                b"a".as_slice(),
                b"b".as_slice(),
            ])),
        );
        let flat = RawInput::Flat(
            RecordBatch::try_from_iter([
                ("value", page.column(0).clone()),
                ("time", page.column(1).clone()),
                ("__primary_key", Arc::new(keys)),
                ("__sequence", page.column(2).clone()),
                ("__op_type", page.column(3).clone()),
            ])
            .unwrap(),
        );
        let inputs: Vec<RawInputStream> = vec![
            Box::pin(futures::stream::iter([Ok(dense)])),
            Box::pin(futures::stream::iter([Ok(flat)])),
        ];
        let chunks: Vec<_> = merge_raw_float(inputs, 2, None)
            .try_collect()
            .await
            .unwrap();
        assert_eq!(chunks.len(), 3);
        assert_eq!(chunks[0].primary_key.as_slice(), b"a");
        assert_eq!(chunks[0].time.as_buffer().as_ref(), &[10, 25]);
        assert!(!chunks[0].is_last);
        assert_eq!(chunks[1].time.as_buffer().as_ref(), &[30]);
        assert!(chunks[1].is_last);
        assert_eq!(chunks[2].primary_key.as_slice(), b"b");
        assert_eq!(chunks[2].time.as_buffer().as_ref(), &[1]);
        assert!(chunks[2].is_last);
    }
}
