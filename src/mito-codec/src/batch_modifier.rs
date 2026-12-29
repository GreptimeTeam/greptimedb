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

use std::any::Any;
use std::sync::Arc;

use common_error::ext::{ErrorExt, RetryHint};
use common_error::status_code::StatusCode;
use common_macro::stack_trace_debug;
use datatypes::arrow::array::{Array, ArrayRef, BinaryBuilder, UInt64Array};
use datatypes::arrow::datatypes::{DataType, Field, Schema as ArrowSchema};
use datatypes::arrow::record_batch::RecordBatch;
use datatypes::arrow_array::{is_string_null_at, string_array_value_at_index};
use snafu::{Location, ResultExt, Snafu};
use store_api::storage::ColumnId;
use store_api::storage::consts::PRIMARY_KEY_COLUMN_NAME;

use crate::row_converter::SparsePrimaryKeyCodec;
use crate::tsid::TsidHash;

/// Errors while encoding a sparse metric batch.
#[derive(Snafu)]
#[stack_trace_debug]
pub enum BatchError {
    #[snafu(display("Failed to encode primary key"))]
    EncodePrimaryKey {
        source: crate::error::Error,
        #[snafu(implicit)]
        location: Location,
    },
    #[snafu(display("Unexpected request: {}", reason))]
    UnexpectedRequest {
        reason: String,
        #[snafu(implicit)]
        location: Location,
    },
}

impl ErrorExt for BatchError {
    fn status_code(&self) -> StatusCode {
        match self {
            Self::EncodePrimaryKey { source, .. } => source.status_code(),
            Self::UnexpectedRequest { .. } => StatusCode::InvalidArguments,
        }
    }

    fn retry_hint(&self) -> RetryHint {
        match self {
            Self::EncodePrimaryKey { source, .. } => source.retry_hint(),
            Self::UnexpectedRequest { .. } => RetryHint::NonRetryable,
        }
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

type Result<T> = std::result::Result<T, BatchError>;

/// Info about a tag column for TSID computation and sparse primary key encoding.
pub struct TagColumnInfo {
    /// Column name (used for label-name hash).
    pub name: String,
    /// Column index in the RecordBatch.
    pub index: usize,
    /// Column ID in the physical region.
    pub column_id: ColumnId,
}

/// Computes the TSID for each row in a [RecordBatch].
///
/// The TSID is a stable hash of the set of labels (tags) present in each row.
/// It accounts for both the names and values of all non-null tag columns.
///
/// `tags` pairs each name with its string array in ascending name order.
/// Rows without nulls reuse the batch's label-name hash.
///
/// `tsid_hash` must be the hash of the data region the batch is written to; the caller has to
/// pass it explicitly so that no write path silently falls back to another algorithm.
pub fn compute_tsid_array<'a>(
    batch: &RecordBatch,
    tags: impl Iterator<Item = (&'a str, &'a ArrayRef)> + Clone,
    tsid_hash: TsidHash,
) -> UInt64Array {
    let num_rows = batch.num_rows();
    let label_name_hash = tsid_hash.label_name_hash(tags.clone().map(|(name, _)| name));

    let mut name_hasher = tsid_hash.builder();
    let mut value_hasher = tsid_hash.builder();
    let mut tsid_values = Vec::with_capacity(num_rows);
    for row in 0..num_rows {
        let row_label_hash = if tags.clone().any(|(_, arr)| is_string_null_at(arr, row)) {
            name_hasher.clear();
            for (name, arr) in tags.clone() {
                if !is_string_null_at(arr, row) {
                    name_hasher.write_str(name);
                }
            }
            name_hasher.finish()
        } else {
            label_name_hash
        };
        value_hasher.start_with_label_name_hash(row_label_hash);
        for (_, arr) in tags.clone() {
            if let Some(value) = string_array_value_at_index(arr, row) {
                value_hasher.write_str(value);
            }
        }
        tsid_values.push(value_hasher.finish());
    }

    UInt64Array::from(tsid_values)
}

fn build_tag_arrays<'a>(
    batch: &'a RecordBatch,
    sorted_tag_columns: &[TagColumnInfo],
) -> Result<Vec<&'a ArrayRef>> {
    sorted_tag_columns
        .iter()
        .map(|tc| {
            let array = batch.column(tc.index);
            match array.data_type() {
                DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => Ok(array),
                DataType::Dictionary(key_type, value_type)
                    if key_type.is_integer() && value_type.is_string() =>
                {
                    Ok(array)
                }
                data_type => UnexpectedRequestSnafu {
                    reason: format!(
                        "Tag column '{}' must be a string, given: {data_type}",
                        tc.name
                    ),
                }
                .fail(),
            }
        })
        .collect()
}

/// Modifies a [RecordBatch] to include a sparse primary key column.
///
/// This function transforms the input `batch` into a new `RecordBatch` where the first column
/// is the generated primary key (named [PRIMARY_KEY_COLUMN_NAME]), followed by columns
/// indicated by `extra_column_indices`.
///
/// The primary key uses a "sparse" encoding, which compactly represents the row's identity
/// by only including non-null tag values. The encoding, handled by [SparsePrimaryKeyCodec],
/// consists of:
/// 1. The `table_id`.
/// 2. A `tsid` (Time Series ID), which is a hash of the present tags.
/// 3. The actual non-null tag values paired with their `column_id`.
///
/// # Parameters
/// - `batch`: The source [RecordBatch].
/// - `table_id`: The ID of the table.
/// - `sorted_tag_columns`: Metadata for tag columns, used for both TSID computation and PK encoding.
/// - `extra_column_indices`: Indices of columns from the original batch to keep in the output
///   (typically the timestamp and value fields).
/// - `tsid_hash`: The hash of the data region the batch is written to.
pub fn modify_batch_sparse(
    batch: RecordBatch,
    table_id: u32,
    sorted_tag_columns: &[TagColumnInfo],
    extra_column_indices: &[usize],
    tsid_hash: TsidHash,
) -> Result<RecordBatch> {
    modify_batch_sparse_with_tsids(
        batch,
        table_id,
        sorted_tag_columns,
        extra_column_indices,
        tsid_hash,
    )
    .map(|(batch, _, _)| batch)
}

/// Like [`modify_batch_sparse`], also returns the TSIDs encoded into the keys in row order
/// so partition routing can reuse them without hashing the labels again.
/// The final flag is true if every key retained all non-null tags.
pub fn modify_batch_sparse_with_tsids(
    batch: RecordBatch,
    table_id: u32,
    sorted_tag_columns: &[TagColumnInfo],
    extra_column_indices: &[usize],
    tsid_hash: TsidHash,
) -> Result<(RecordBatch, UInt64Array, bool)> {
    let num_rows = batch.num_rows();
    let codec = SparsePrimaryKeyCodec::schemaless();
    let tag_arrays = build_tag_arrays(&batch, sorted_tag_columns)?;
    let tags = sorted_tag_columns
        .iter()
        .map(|tag| tag.name.as_str())
        .zip(tag_arrays.iter().copied());
    let tsid_array = compute_tsid_array(&batch, tags, tsid_hash);

    let mut pk_builder = BinaryBuilder::with_capacity(num_rows, 0);
    let mut complete = true;
    let mut buffer = Vec::new();
    for row in 0..num_rows {
        buffer.clear();
        let tags = sorted_tag_columns
            .iter()
            .zip(tag_arrays.iter())
            .filter_map(|(tc, arr)| {
                string_array_value_at_index(arr, row).map(|value| (tc.column_id, value.as_bytes()))
            });
        complete &= codec
            .encode_raw_with_coverage(table_id, tsid_array.value(row), tags, &mut buffer)
            .context(EncodePrimaryKeySnafu)?;

        pk_builder.append_value(&buffer);
    }

    let pk_array = pk_builder.finish();

    let mut fields = vec![Arc::new(Field::new(
        PRIMARY_KEY_COLUMN_NAME,
        DataType::Binary,
        false,
    ))];
    let mut columns: Vec<Arc<dyn Array>> = vec![Arc::new(pk_array)];

    for &idx in extra_column_indices {
        fields.push(batch.schema().fields()[idx].clone());
        columns.push(batch.column(idx).clone());
    }

    let new_schema = Arc::new(ArrowSchema::new(fields));
    let modified = RecordBatch::try_new(new_schema, columns).map_err(|e| {
        UnexpectedRequestSnafu {
            reason: format!("Failed to build modified sparse RecordBatch: {e}"),
        }
        .build()
    })?;
    Ok((modified, tsid_array, complete))
}
