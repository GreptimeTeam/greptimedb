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
use arrow::datatypes::{DataType, Schema, UInt32Type};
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
        let columns = schema.flattened_fields().len();
        EncodeEstimate {
            // Nested values are copied when they are converted.
            scratch_bytes: if schema.fields().iter().any(|f| f.data_type().is_nested()) {
                self.value_bytes
            } else {
                self.value_bytes.min(columns * COLUMN_SCRATCH_BYTES)
            },
            output_bytes: self.value_bytes + columns * COLUMN_METADATA_BYTES,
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

/// Dictionary and unfinished pages of one column writer.
const COLUMN_SCRATCH_BYTES: usize = 4 * 1024 * 1024;
/// Page headers and footer entries of one column.
const COLUMN_METADATA_BYTES: usize = 4 * 1024;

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

/// Returns an upper bound of the encoded values of `batch`. Each value is charged 16
/// bytes for levels, offsets and dictionary indices, like in [`estimate_value_size`].
fn value_bytes_bound(batch: &RecordBatch) -> Result<usize> {
    batch.columns().iter().try_fold(0usize, |sum, array| {
        let values = if let Some(width) = array.data_type().primitive_width() {
            (width + 16) * array.len()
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
            bytes + 16 * array.len()
        } else if *array.data_type() == DataType::Utf8 {
            let offsets = array.as_string::<i32>().value_offsets();
            (offsets[array.len()] - offsets[0]) as usize + 16 * array.len()
        } else {
            (0..array.len()).try_fold(0usize, |sum, row| {
                let bytes = estimate_value_size(array.as_ref(), row)?;
                Ok::<_, error::Error>(sum.saturating_add(bytes))
            })?
        };
        Ok(sum.saturating_add(values))
    })
}
