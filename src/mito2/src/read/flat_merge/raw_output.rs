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
    Array, Float64Array, TimestampMillisecondArray, UInt8Array, UInt64Array,
};
use datatypes::arrow::record_batch::RecordBatch;
use datatypes::arrow::{array::builder::Float64Builder, buffer::ScalarBuffer};
use datatypes::series::raw::{MetricSeriesId, SeriesIdentity};
use datatypes::series::{
    raw::{RawSeriesChunk, RawTimestamps},
    samples::{Samples, SeriesFields},
};
use datatypes::timestamp::timestamp_array_to_primitive;
use futures::TryStreamExt;

use crate::error::{InvalidRecordBatchSnafu, Result};
use crate::read::dedup::DedupMetrics;
use crate::read::flat_merge::{
    GenericNode, MergeAlgo, MergeMetrics, RowCursor, SortColumns, SortKeys, SortSequence,
};
use crate::read::scan_util::PartitionMetrics;
use crate::series_index::format::{FloatPutBlock, PutSequence, SampleTimeView, SampleTimestamps};
use crate::series_index::samples::{encode_metric_prefix, series_id};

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
        key: MetricSeriesId,
        /// Sample value, time, sequence and operation slots in the projection.
        columns: [usize; 4],
    },
    FloatPut {
        key: MetricSeriesId,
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
                    keys: SortKeys::Uniform(encode_metric_prefix(*key)),
                    timestamp: SampleTimestamps::Explicit(timestamp.values().clone()),
                    sequence: SortSequence::Array(sequence),
                    #[cfg(test)]
                    primary_key_lookups: Cell::new(0),
                })
            }
            Self::FloatPut { key, block } => Ok(SortColumns {
                keys: SortKeys::Uniform(encode_metric_prefix(*key)),
                timestamp: block.time.clone(),
                sequence: match &block.sequence {
                    PutSequence::Constant(sequence) => SortSequence::Constant(*sequence),
                    PutSequence::PerRow(values) => {
                        SortSequence::Array(UInt64Array::new(values.clone(), None))
                    }
                },
                #[cfg(test)]
                primary_key_lookups: Cell::new(0),
            }),
        }
    }
}

type RawNode = GenericNode<RawInputStream>;

async fn advance(node: &mut RawNode) -> Result<Option<RawInput>> {
    node.cursor = None;
    while let Some(page) = node.iter.try_next().await? {
        if page.num_rows() != 0 {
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
    last_row_only: bool,
) -> futures::stream::BoxStream<'static, Result<datatypes::series::raw::RawSeriesChunk>> {
    Box::pin(try_stream! {
        let mut metrics = RawMergeMetrics::new(partition_metrics);
        let batch_size = batch_size.max(1);
        let mut current_inputs: Vec<_> = (0..inputs.len()).map(|_| None).collect();
        let mut nodes = Vec::with_capacity(inputs.len());
        for (node_index, iter) in inputs.into_iter().enumerate() {
            let mut node = RawNode { node_index, iter, cursor: None };
            let batch = advance(&mut node).await?;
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
                let (prefix, end) = keys.run(row, start + count);
                let key = series_id(prefix)?;
                if output.key != Some(key) {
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
                    if last_row_only {
                        let last = end - 1;
                        let timestamp = time.timestamp(last);
                        output.last_row = Some((timestamp, Some(values[last])));
                        output.last_timestamp = Some(timestamp);
                        row = end;
                        continue;
                    }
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
                    let value = nullable_values
                        .is_none_or(|array| array.is_valid(current))
                        .then(|| values[current]);
                    if last_row_only {
                        output.last_row = Some((timestamp, value));
                        continue;
                    }
                    if let Some(chunk) = output.emit_if_full(batch_size)? {
                        metrics.pause();
                        yield chunk;
                        metrics.resume();
                    }
                    output.timestamps.push(timestamp);
                    output.values.append_option(value);
                }
                row = end;
            }
            if count == remain {
                let mut node = algo.pop_hot_for_batch_transition().ok_or_else(|| invalid("missing raw merge winner"))?;
                current_inputs[source_id] = None;
                node.cursor = None;
                current_inputs[source_id] = advance(&mut node).await?;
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
}

impl RawMergeMetrics {
    fn new(partition: Option<PartitionMetrics>) -> Self {
        Self {
            started: partition.as_ref().map(|_| Instant::now()),
            partition,
            merge: MergeMetrics::default(),
            dedup: DedupMetrics::default(),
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
        if let Some(partition) = &self.partition {
            partition.merge_metrics_reporter().report(&mut self.merge);
            partition.dedup_metrics_reporter().report(&mut self.dedup);
        }
    }
}

/// Latches LastRow visibility before dropping the operation and sequence columns.
/// Input is sorted by (metric ID, timestamp, descending sequence).
struct RawFloatOutput {
    key: Option<MetricSeriesId>,
    last_timestamp: Option<i64>,
    timestamps: Vec<i64>,
    values: Float64Builder,
    last_row: Option<(i64, Option<f64>)>,
}

impl RawFloatOutput {
    fn new(batch_rows: usize) -> Self {
        Self {
            key: None,
            last_timestamp: None,
            timestamps: Vec::new(),
            values: Float64Builder::with_capacity(batch_rows),
            last_row: None,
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
        if is_last && let Some((timestamp, value)) = self.last_row.take() {
            self.timestamps.push(timestamp);
            self.values.append_option(value);
        }
        if self.timestamps.is_empty() {
            return Ok(None);
        }
        let time = RawTimestamps::try_new(ScalarBuffer::from(std::mem::take(&mut self.timestamps)))
            .map_err(|error| invalid(error.to_string()))?;
        let samples = Samples::from_float(self.values.finish());
        Ok(Some(RawSeriesChunk {
            identity: SeriesIdentity::Metric(
                self.key.ok_or_else(|| invalid("missing raw merge key"))?,
            ),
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

    use datatypes::series::samples::{DenseSamplesRef, SampleRef};
    use futures::stream;

    use super::*;
    use crate::series_index::format::RegularTimestamps;

    const A: MetricSeriesId = MetricSeriesId {
        table_id: 1,
        tsid: u64::MAX,
    };
    const B: MetricSeriesId = MetricSeriesId {
        table_id: 2,
        tsid: 0,
    };

    #[tokio::test]
    async fn float_put_wins_timestamp_ties_by_sequence() {
        let block = |time: SampleTimestamps, values: Vec<f64>, sequence| RawInput::FloatPut {
            key: A,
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
        let output = merge_raw_float(inputs, 1024, None, false)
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

    #[rstest::rstest]
    #[case(false)]
    #[case(true)]
    #[tokio::test]
    async fn bulk_put_run_keeps_chunk_boundaries_and_values(#[case] regular: bool) {
        let times: Vec<_> = (0..20_i64).collect();
        let values: Vec<_> = times.iter().map(|&time| time as f64 * 0.5).collect();
        let key = A;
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
        let chunks: Vec<_> = merge_raw_float(vec![input], 8, None, false)
            .try_collect()
            .await
            .unwrap();
        assert_eq!(chunks.len(), 3);
        for (index, chunk) in chunks.iter().enumerate() {
            let range = index * 8..((index + 1) * 8).min(times.len());
            assert_eq!(chunk.identity, SeriesIdentity::Metric(A));
            assert_eq!(chunk.time.as_buffer().as_ref(), &times[range.clone()]);
            assert_eq!(chunk.is_last, index == 2);
            let Some(DenseSamplesRef::Float(column)) = chunk.fields.as_slice()[0].dense() else {
                panic!("expected float samples");
            };
            assert_eq!(column.values().as_ref(), &values[range]);
            assert_eq!(column.null_count(), 0);
        }
    }

    fn batch(
        timestamps: Vec<i64>,
        sequence: Vec<u64>,
        ops: Vec<u8>,
        values: Vec<Option<f64>>,
    ) -> RecordBatch {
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
    }

    #[tokio::test]
    async fn merge_dense_and_dictionary_keys_with_deletes() {
        let put = api::v1::OpType::Put as u8;
        let delete = api::v1::OpType::Delete as u8;
        let dense = RawInput::Dense {
            batch: batch(
                vec![10, 20, 30],
                vec![1, 5, 1],
                vec![put, delete, put],
                vec![Some(1.), None, Some(3.)],
            ),
            key: A,
            columns: [0, 1, 2, 3],
        };
        let page = batch(
            vec![20, 25, 1],
            vec![2, 1, 1],
            vec![put; 3],
            vec![Some(20.), Some(2.5), Some(9.)],
        );
        // Dictionary ordinals are local to the page and need not follow ID order.
        let prefixes = [B, A].map(encode_metric_prefix);
        let keys = DictionaryArray::<UInt32Type>::new(
            UInt32Array::from(vec![1, 1, 0]),
            Arc::new(BinaryArray::from_iter_values(prefixes)),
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
        let chunks: Vec<_> = merge_raw_float(inputs, 2, None, false)
            .try_collect()
            .await
            .unwrap();
        assert_eq!(chunks.len(), 3);
        assert_eq!(chunks[0].identity, SeriesIdentity::Metric(A));
        assert_eq!(chunks[0].time.as_buffer().as_ref(), &[10, 25]);
        assert!(!chunks[0].is_last);
        assert_eq!(chunks[1].identity, SeriesIdentity::Metric(A));
        assert_eq!(chunks[1].time.as_buffer().as_ref(), &[30]);
        assert!(chunks[1].is_last);
        assert_eq!(chunks[2].identity, SeriesIdentity::Metric(B));
        assert_eq!(chunks[2].time.as_buffer().as_ref(), &[1]);
        assert!(chunks[2].is_last);
    }

    fn dense(key: MetricSeriesId, rows: &[(i64, u64, u8, Option<f64>)]) -> RawInput {
        let batch = batch(
            rows.iter().map(|row| row.0).collect(),
            rows.iter().map(|row| row.1).collect(),
            rows.iter().map(|row| row.2).collect(),
            rows.iter().map(|row| row.3).collect(),
        );
        RawInput::Dense {
            batch,
            key,
            columns: [0, 1, 2, 3],
        }
    }

    fn closed_rows(chunks: &[RawSeriesChunk]) -> Vec<(MetricSeriesId, i64, Option<u64>)> {
        chunks
            .iter()
            .flat_map(|chunk| {
                let SeriesIdentity::Metric(key) = chunk.identity else {
                    panic!("expected metric identity");
                };
                (0..chunk.time.len()).map(move |i| {
                    let value = match chunk.fields.get(0).unwrap().sample(i) {
                        SampleRef::Float(value) => Some(value.to_bits()),
                        SampleRef::Missing => None,
                        _ => panic!("expected float sample"),
                    };
                    (key, chunk.time.timestamp(i).unwrap(), value)
                })
            })
            .collect()
    }

    #[tokio::test]
    async fn last_row_only_tombstone_leaves_previous_candidate() {
        let put = api::v1::OpType::Put as u8;
        let delete = api::v1::OpType::Delete as u8;
        let inputs: Vec<RawInputStream> = vec![
            Box::pin(stream::iter([Ok(dense(
                A,
                &[
                    (10, 1, put, Some(1.0)),
                    (20, 3, delete, None),
                    (20, 1, put, Some(9.0)),
                    (30, 2, delete, None),
                ],
            ))])),
            Box::pin(stream::iter([Ok(dense(
                B,
                &[(5, 2, delete, None), (5, 1, put, Some(5.0))],
            ))])),
        ];
        let chunks: Vec<_> = merge_raw_float(inputs, 1, None, true)
            .try_collect()
            .await
            .unwrap();
        assert_eq!(chunks.len(), 1);
        assert!(chunks[0].is_last);
        assert_eq!(closed_rows(&chunks), vec![(A, 10, Some(1.0_f64.to_bits()))]);
    }

    #[tokio::test]
    async fn last_row_only_keeps_null_and_stale_bits_across_boundaries() {
        let put = api::v1::OpType::Put as u8;
        let stale = f64::from_bits(0x7ff0_0000_0000_0002);
        let nan_payload = f64::from_bits(0x7ff8_0000_0000_0042);
        let input1: RawInputStream = Box::pin(stream::iter([
            Ok(dense(A, &[(10, 1, put, Some(1.0))])),
            Ok(dense(A, &[(20, 1, put, None)])),
            Ok(dense(B, &[(30, 1, put, Some(nan_payload))])),
        ]));
        let input2: RawInputStream = Box::pin(stream::iter([
            Ok(dense(A, &[(15, 1, put, Some(2.0))])),
            Ok(dense(B, &[(25, 1, put, None), (30, 2, put, Some(stale))])),
        ]));
        let chunks: Vec<_> = merge_raw_float(vec![input1, input2], 1, None, true)
            .try_collect()
            .await
            .unwrap();
        assert_eq!(chunks.len(), 2);
        assert!(chunks.iter().all(|chunk| chunk.is_last));
        assert_eq!(
            closed_rows(&chunks),
            vec![(A, 20, None), (B, 30, Some(stale.to_bits()))]
        );
    }

    #[tokio::test]
    async fn last_row_only_bulk_run_uses_last_element_across_keys() {
        let put = api::v1::OpType::Put as u8;
        let delete = api::v1::OpType::Delete as u8;
        let stale = f64::from_bits(0x7ff0_0000_0000_0002);
        let mut values: Vec<f64> = (0..11).map(|i| i as f64).collect();
        values.push(stale);
        let input_a: RawInputStream = Box::pin(stream::iter([Ok(RawInput::FloatPut {
            key: A,
            block: FloatPutBlock {
                time: SampleTimestamps::Regular(
                    RegularTimestamps::new(0, 1, values.len()).unwrap(),
                ),
                values: values.into(),
                sequence: PutSequence::Constant(1),
            },
        })]));
        let input_b: RawInputStream = Box::pin(stream::iter([
            Ok(dense(B, &[(5, 1, put, Some(5.0))])),
            Ok(dense(B, &[(8, 1, delete, None)])),
        ]));
        let chunks: Vec<_> = merge_raw_float(vec![input_a, input_b], 4, None, true)
            .try_collect()
            .await
            .unwrap();
        assert_eq!(chunks.len(), 2);
        assert!(chunks.iter().all(|chunk| chunk.is_last));
        assert_eq!(
            closed_rows(&chunks),
            vec![
                (A, 11, Some(stale.to_bits())),
                (B, 5, Some(5.0_f64.to_bits()))
            ]
        );
    }
}
