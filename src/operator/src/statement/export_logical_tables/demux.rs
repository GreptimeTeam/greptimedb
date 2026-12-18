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

//! Splits batches of an unordered physical scan into the rows of each logical table.

use std::collections::{BTreeMap, BTreeSet};
use std::ops::{Add, Range};
use std::sync::Arc;

use arrow::array::{Array, AsArray, RecordBatch, UInt32Array};
use arrow::compute::take_record_batch;
use arrow::datatypes::{DataType, IntervalUnit, Schema, UInt32Type};
use snafu::{OptionExt, ResultExt, ensure};
use table::metadata::TableId;
use tokio_util::sync::CancellationToken;

use crate::error::{self, Result};
use crate::statement::export_logical_tables::memory::{
    ChargedBatch, EncodeEstimate, ExportMemory, SharedBatchPermit, batch_memory_size,
};
use crate::statement::export_logical_tables::{
    LogicalTableProjection, estimate_value_size, rows_within_budget,
};

/// Size of rows that go to one row group, or its limits.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct RowGroupSize {
    pub(crate) rows: usize,
    /// Share of the batch pool that the rows hold.
    pub(crate) memory_bytes: usize,
    /// Upper bound of the encoded values, which includes expanded dictionaries.
    pub(crate) value_bytes: usize,
}

impl RowGroupSize {
    /// Returns whether any size is over its limit.
    pub(crate) fn exceeds(&self, limits: &RowGroupSize) -> bool {
        self.rows > limits.rows
            || self.memory_bytes > limits.memory_bytes
            || self.value_bytes > limits.value_bytes
    }

    /// Returns whether any size is at its limit, so that the row group is complete.
    pub(crate) fn reaches(&self, limits: &RowGroupSize) -> bool {
        self.rows >= limits.rows
            || self.memory_bytes >= limits.memory_bytes
            || self.value_bytes >= limits.value_bytes
    }

    /// Estimates the memory to encode these rows with a logical `schema`.
    pub(crate) fn encode_estimate(&self, schema: &Schema) -> EncodeEstimate {
        let fields = schema.flattened_fields();
        let timestamps = fields
            .iter()
            .filter(|field| matches!(field.data_type(), DataType::Timestamp(_, _)))
            .count();
        // Parquet encodes timestamps and booleans without a dictionary.
        let booleans = fields
            .iter()
            .filter(|field| *field.data_type() == DataType::Boolean)
            .count();
        let dictionaries = fields.len() - timestamps - booleans;
        let dictionary_bytes = self
            .rows
            .saturating_mul(DICTIONARY_ROW_BYTES)
            .saturating_add(DICTIONARY_BASE_BYTES)
            .min(DICTIONARY_BYTES);
        // The values in a dictionary page are part of the output, but the page may have
        // room for as many more.
        let dictionary_bytes = self
            .value_bytes
            .saturating_add(dictionaries * dictionary_bytes)
            .min(dictionaries * DICTIONARY_BYTES);
        // Nested values are copied when they are converted.
        let copied_bytes = if schema.fields().iter().any(|f| f.data_type().is_nested()) {
            self.value_bytes
        } else {
            0
        };
        EncodeEstimate {
            scratch_bytes: timestamps * DELTA_BUFFER_BYTES + dictionary_bytes + copied_bytes,
            output_bytes: self.value_bytes + fields.len() * COLUMN_METADATA_BYTES,
        }
    }
}

impl Add for RowGroupSize {
    type Output = Self;

    fn add(self, other: Self) -> Self {
        Self {
            rows: self.rows + other.rows,
            memory_bytes: self.memory_bytes + other.memory_bytes,
            value_bytes: self.value_bytes + other.value_bytes,
        }
    }
}

/// Memory of a column dictionary for each row, beside the values in its page: a range
/// and a hash table slot for each value, and an index for each row, in vectors that
/// grow to twice their length.
const DICTIONARY_ROW_BYTES: usize = 64;
/// Hash table that Parquet allocates for each dictionary up front.
const DICTIONARY_BASE_BYTES: usize = 96 * 1024;
/// Most memory of one column dictionary. Parquet writes a dictionary page and falls back
/// to plain pages once the page holds 1 MiB, so that a dictionary has at most about
/// 262,000 values. Strings of 3 bytes take most, about 7 MiB.
const DICTIONARY_BYTES: usize = 8 * 1024 * 1024;
/// Buffer that Parquet allocates up front to encode the deltas of a timestamp column.
const DELTA_BUFFER_BYTES: usize = 1024 * 1024;
/// Page headers and footer entries of one column.
const COLUMN_METADATA_BYTES: usize = 4 * 1024;
/// Most bytes that Parquet adds to a value of [`parquet_width`]. Until its dictionary is
/// full, a column stores each new value in the dictionary page and an index of up to 19
/// bits in a data page, next to its definition level. Neither page may compress.
const PRIMITIVE_OVERHEAD: usize = 3;
/// Most bytes that Parquet adds to a string: its length of 4 bytes, and what it adds to
/// a primitive value.
const STRING_OVERHEAD: usize = 4 + PRIMITIVE_OVERHEAD;

/// Rows of one table that fit in a row group, projected to its columns.
pub(crate) struct TableRows {
    pub(crate) table_id: TableId,
    pub(crate) size: RowGroupSize,
    pub(crate) rows: ChargedBatch,
}

/// Rows of one scan batch by table, in scan order within each table.
pub(crate) struct DemuxedBatch {
    pub(crate) tables: Vec<TableRows>,
    /// Rows of tables that are not exported.
    pub(crate) skipped_rows: usize,
}

/// Routes scan rows to the logical table in their `__table_id` column.
pub(crate) struct PartitionDemuxer {
    tables: Arc<BTreeMap<TableId, LogicalTableProjection>>,
    limits: RowGroupSize,
    memory: Arc<ExportMemory>,
}

impl PartitionDemuxer {
    pub(crate) fn new(
        tables: Arc<BTreeMap<TableId, LogicalTableProjection>>,
        limits: RowGroupSize,
        memory: Arc<ExportMemory>,
    ) -> Self {
        Self {
            tables,
            limits,
            memory,
        }
    }

    /// Splits `batch`, whose memory `permit` covers. Its tables may be interleaved.
    /// This is CPU-bound, so async callers run it on a blocking runtime.
    pub(crate) fn split(
        &self,
        batch: RecordBatch,
        id_index: usize,
        mut permit: SharedBatchPermit,
        token: &CancellationToken,
    ) -> Result<DemuxedBatch> {
        let mut ids = batch
            .column(id_index)
            .as_primitive_opt::<UInt32Type>()
            .context(error::UnexpectedSnafu {
                violated: "__table_id must be UInt32",
            })?
            .clone();
        ensure!(
            ids.null_count() == 0,
            error::UnexpectedSnafu {
                violated: "null __table_id"
            }
        );
        // The scan returns the columns of all tables, and each table has few of them.
        let columns = table_runs(&ids)
            .filter_map(|(id, _)| self.tables.get(&id))
            .flat_map(|table| table.projection.iter().copied())
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect::<Vec<_>>();
        if columns.is_empty() {
            return Ok(DemuxedBatch {
                tables: Vec::new(),
                skipped_rows: ids.len(),
            });
        }
        let mut batch = batch.project(&columns).context(error::ProjectSchemaSnafu)?;
        if !ids.values().is_sorted() {
            let mut order = (0..ids.len() as u32).collect::<Vec<_>>();
            order.sort_by_key(|row| ids.value(*row as usize));
            ids = order.iter().map(|row| ids.value(*row as usize)).collect();
            batch = take_record_batch(&batch, &UInt32Array::from(order))
                .context(error::ComputeArrowSnafu)?;
        }
        permit.shrink_to(batch_memory_size(&batch));

        let mut demuxed = DemuxedBatch {
            tables: Vec::new(),
            skipped_rows: 0,
        };
        for (table_id, rows) in table_runs(&ids) {
            let Some(table) = self.tables.get(&table_id) else {
                demuxed.skipped_rows += rows.len();
                continue;
            };
            let projection = table
                .projection
                .iter()
                .map(|column| columns.partition_point(|used| used < column))
                .collect::<Vec<_>>();
            let projected = batch
                .project(&projection)
                .context(error::ProjectSchemaSnafu)?;
            let mut start = rows.start;
            while start < rows.end {
                let (len, value_bytes) = self.row_group_prefix(&projected, start..rows.end)?;
                let rows =
                    self.memory
                        .slice_or_compact(&projected, start..start + len, &permit, token)?;
                demuxed.tables.push(TableRows {
                    table_id,
                    size: RowGroupSize {
                        rows: len,
                        memory_bytes: rows.bytes,
                        value_bytes,
                    },
                    rows,
                });
                start += len;
            }
        }
        Ok(demuxed)
    }

    /// Returns how many of `rows` fit in one row group, and the bound of their values.
    fn row_group_prefix(&self, batch: &RecordBatch, rows: Range<usize>) -> Result<(usize, usize)> {
        let len = rows.len().min(self.limits.rows);
        let value_bytes = value_bytes_bound(&batch.slice(rows.start, len))?;
        if value_bytes <= self.limits.value_bytes {
            return Ok((len, value_bytes));
        }
        rows_within_budget(
            batch,
            rows.start,
            rows.start + len,
            self.limits.value_bytes,
            &[],
        )
    }
}

/// Yields the consecutive rows of each table. Unsorted tables have several runs.
fn table_runs(ids: &UInt32Array) -> impl Iterator<Item = (TableId, Range<usize>)> {
    let mut start = 0;
    ids.values().chunk_by(|a, b| a == b).map(move |run| {
        let rows = start..start + run.len();
        start = rows.end;
        (run[0], rows)
    })
}

/// Returns the bytes of a value of `data_type` in Parquet, if they are fixed. Parquet
/// stores small integers in 4 bytes, and intervals in 12.
fn parquet_width(data_type: &DataType) -> Option<usize> {
    match data_type {
        DataType::Int8 | DataType::Int16 | DataType::UInt8 | DataType::UInt16 => Some(4),
        DataType::Interval(IntervalUnit::YearMonth | IntervalUnit::DayTime) => Some(12),
        data_type => data_type.primitive_width(),
    }
}

/// Returns an upper bound of the encoded values of `batch`. Values of other types are
/// charged 16 bytes for levels, offsets and dictionary indices, like in
/// [`estimate_value_size`].
fn value_bytes_bound(batch: &RecordBatch) -> Result<usize> {
    batch.columns().iter().try_fold(0usize, |sum, array| {
        let values = if let Some(width) = parquet_width(array.data_type()) {
            (width + PRIMITIVE_OVERHEAD) * array.len()
        } else if let Some(dictionary) = array.as_any_dictionary_opt()
            && let Some(values) = dictionary.values().as_string_opt::<i32>()
        {
            let bytes = if values.is_empty() {
                0
            } else {
                let offsets = values.value_offsets();
                dictionary
                    .normalized_keys()
                    .into_iter()
                    .map(|key| (offsets[key + 1] - offsets[key]) as usize)
                    .sum()
            };
            bytes + STRING_OVERHEAD * array.len()
        } else if *array.data_type() == DataType::Utf8 {
            let offsets = array.as_string::<i32>().value_offsets();
            (offsets[array.len()] - offsets[0]) as usize + STRING_OVERHEAD * array.len()
        } else {
            (0..array.len()).try_fold(0usize, |sum, row| {
                let bytes = estimate_value_size(array.as_ref(), row)?;
                Ok::<_, error::Error>(sum.saturating_add(bytes))
            })?
        };
        Ok(sum.saturating_add(values))
    })
}

#[cfg(test)]
mod tests {
    use arrow::array::{
        ArrayRef, DictionaryArray, Float64Array, Int16Array, Int32Array, IntervalDayTimeArray,
        IntervalYearMonthArray, ListArray, StringArray, TimestampMillisecondArray, UInt8Array,
        new_null_array,
    };
    use arrow::datatypes::{Field, Float64Type, IntervalDayTime};
    use common_datasource::parquet_row_group::RowGroupFile;
    use common_datasource::parquet_writer::ParquetCreationPolicy;
    use object_store::ObjectStore;

    use super::*;
    use crate::statement::export_logical_tables::LogicalTableExportLimits;
    use crate::statement::export_logical_tables::memory::{
        EncodeInput, EncodeJob, ExportMemoryLimits,
    };

    /// Deterministic pseudo-random numbers.
    struct Random(u64);

    impl Random {
        fn next(&mut self) -> u64 {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            self.0
        }

        fn text(&mut self, max_len: u64) -> String {
            let len = self.next() % (max_len + 1);
            let letters = (0..len).map(|_| char::from(b' ' + (self.next() % 95) as u8));
            letters.collect()
        }
    }

    /// Returns columns whose values Parquet can hardly compress, with the types of a scan.
    fn incompressible(random: &mut Random, rows: usize) -> Vec<ArrayRef> {
        let lists = (0..rows).map(|_| {
            let len = random.next() % 4;
            Some(
                (0..len)
                    .map(|_| Some(f64::from_bits(random.next())))
                    .collect::<Vec<_>>(),
            )
        });
        let lists = ListArray::from_iter_primitive::<Float64Type, _, _>(lists.collect::<Vec<_>>());
        vec![
            Arc::new(Float64Array::from_iter_values(
                (0..rows).map(|_| f64::from_bits(random.next())),
            )),
            Arc::new(Int32Array::from_iter_values(
                (0..rows).map(|_| random.next() as i32),
            )),
            // Every value of the type, which Parquet stores in 4 bytes.
            Arc::new(Int16Array::from_iter_values(
                (0..rows).map(|row| (row as u16).wrapping_mul(40503) as i16),
            )),
            Arc::new(UInt8Array::from_iter(
                (0..rows).map(|row| (row % 3 > 0).then(|| random.next() as u8)),
            )),
            Arc::new(TimestampMillisecondArray::from_iter_values(
                (0..rows).map(|_| random.next() as i64),
            )),
            Arc::new(IntervalYearMonthArray::from_iter_values(
                (0..rows).map(|_| random.next() as i32),
            )),
            Arc::new(IntervalDayTimeArray::from_iter_values((0..rows).map(
                |_| {
                    let value = random.next();
                    IntervalDayTime::new(value as i32, (value >> 32) as i32)
                },
            ))),
            Arc::new(StringArray::from_iter_values(
                (0..rows).map(|_| random.text(3)),
            )),
            Arc::new(StringArray::from_iter_values(
                (0..rows).map(|_| random.text(40)),
            )),
            Arc::new(
                (0..rows)
                    .map(|_| random.text(12))
                    .collect::<Vec<_>>()
                    .iter()
                    .map(String::as_str)
                    .collect::<DictionaryArray<UInt32Type>>(),
            ),
            new_null_array(&DataType::Float64, rows),
            Arc::new(lists),
        ]
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn incompressible_row_groups_fit_their_reservation() {
        let store = ObjectStore::new(object_store::services::Memory::default()).unwrap();
        let writer_limits = LogicalTableExportLimits::default().writer_limits();
        let token = CancellationToken::new();
        let mut random = Random(0x9e37_79b9_7f4a_7c15);
        // Dictionaries of 4-byte values fall back to plain pages after about 260,000 rows.
        for rows in [1, 3000, 70_000, 270_000] {
            for column in incompressible(&mut random, rows) {
                let data_type = match column.data_type() {
                    DataType::Dictionary(_, value) => value.as_ref().clone(),
                    data_type => data_type.clone(),
                };
                let field = Field::new("column", data_type.clone(), true);
                let schema = Arc::new(Schema::new(vec![field]));
                let batch = RecordBatch::try_from_iter([("column", column)]).unwrap();
                let size = RowGroupSize {
                    rows,
                    memory_bytes: batch_memory_size(&batch),
                    value_bytes: value_bytes_bound(&batch).unwrap(),
                };
                let estimate = size.encode_estimate(&schema);
                // The pool has no room beyond the reservation of the row group.
                let memory = ExportMemory::new(ExportMemoryLimits {
                    batch_bytes: size.memory_bytes,
                    encode_bytes: estimate.scratch_bytes + estimate.output_bytes,
                    output_bytes: 1 << 30,
                    encode_workers: 1,
                    export_files: 4,
                    pack_files: 1,
                });
                let (file, encoder) = RowGroupFile::open_with_creation(
                    schema.clone(),
                    store.clone(),
                    "t",
                    Some(writer_limits),
                    0,
                    ParquetCreationPolicy::Overwrite,
                )
                .await
                .unwrap();
                let permit = memory.admit_batch(size.memory_bytes, &token).await;
                let job = EncodeJob {
                    table_id: 1,
                    encoder,
                    schema,
                    ordinal: 0,
                    input: EncodeInput::Memory(vec![ChargedBatch::new(batch, permit.unwrap())]),
                    memory: memory.reserve_encode(estimate, &token).await.unwrap(),
                };
                let encoded = job.run(memory.clone(), token.clone()).await;
                let encoded =
                    encoded.unwrap_or_else(|error| panic!("{rows} rows of {data_type}: {error}"));
                let encoded_bytes = memory.in_use().1;
                assert!(
                    encoded_bytes <= estimate.output_bytes,
                    "{rows} rows of {data_type}: {encoded_bytes} > {}",
                    estimate.output_bytes
                );
                drop(encoded);
                file.abort().await.unwrap();
            }
        }
    }

    /// Returns the most memory that Parquet reports while it encodes `batch` as one row
    /// group, in batches of a scan.
    async fn writer_memory(batch: &RecordBatch) -> usize {
        let store = ObjectStore::new(object_store::services::Memory::default()).unwrap();
        let (file, encoder) = RowGroupFile::open_with_creation(
            batch.schema(),
            store,
            "t",
            Some(LogicalTableExportLimits::default().writer_limits()),
            0,
            ParquetCreationPolicy::Overwrite,
        )
        .await
        .unwrap();
        let mut writer = encoder.start(0).unwrap();
        let mut memory = 0;
        for start in (0..batch.num_rows()).step_by(8192) {
            let rows = batch.slice(start, 8192.min(batch.num_rows() - start));
            writer.write_batch(&rows, None).unwrap();
            memory = memory.max(writer.memory_size());
        }
        writer.finish(None).unwrap();
        file.abort().await.unwrap();
        memory
    }

    #[tokio::test]
    async fn dictionaries_of_many_short_strings_fit_their_reservation() {
        const ALPHABET: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
        // Distinct strings of 3 bytes fill the dictionary page the most before it is full.
        let value = |row: usize| {
            let row = row % 131_073;
            [row % 64, row / 64 % 64, row / 4096]
                .map(|digit| ALPHABET[digit] as char)
                .iter()
                .collect::<String>()
        };
        let mut random = Random(0x9e37_79b9_7f4a_7c15);
        for rows in [32, 200_000] {
            let mut columns = vec![
                (
                    "ts".to_string(),
                    Arc::new(TimestampMillisecondArray::from_iter_values(
                        (0..rows as i64).map(|row| row * 1000),
                    )) as ArrayRef,
                ),
                (
                    "value".to_string(),
                    Arc::new(Float64Array::from_iter_values(
                        (0..rows).map(|_| f64::from_bits(random.next())),
                    )),
                ),
            ];
            for column in 0..8 {
                let values = StringArray::from_iter_values((0..rows).map(value));
                columns.push((format!("tag{column}"), Arc::new(values)));
            }
            let batch = RecordBatch::try_from_iter(columns).unwrap();
            let size = RowGroupSize {
                rows,
                memory_bytes: batch_memory_size(&batch),
                value_bytes: value_bytes_bound(&batch).unwrap(),
            };
            let estimate = size.encode_estimate(&batch.schema());
            let memory = writer_memory(&batch).await;
            assert!(
                estimate.scratch_bytes + estimate.output_bytes >= memory,
                "{rows} rows: {estimate:?} < {memory}"
            );
            if rows == 32 {
                assert!(estimate.scratch_bytes < 2 << 20, "{estimate:?}");
            }
        }
    }
}
