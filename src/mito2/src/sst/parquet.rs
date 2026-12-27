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

//! SST in parquet format.

use std::collections::BTreeMap;
use std::sync::Arc;

use api::v1::SemanticType;
use common_base::readable_size::ReadableSize;
use datatypes::arrow::array::{AsArray, OffsetSizeTrait};
use datatypes::arrow::datatypes::DataType;
use datatypes::arrow::record_batch::RecordBatch;
use datatypes::json::JsonSettings;
use datatypes::schema::ColumnEncoding;
use parquet::arrow::parquet_to_arrow_schema;
use parquet::basic::{Compression, Encoding, ZstdLevel};
use parquet::file::metadata::{KeyValue, ParquetMetaData};
use parquet::file::properties::{
    DEFAULT_DICTIONARY_PAGE_SIZE_LIMIT, EnabledStatistics, WriterPropertiesBuilder,
};
use parquet::schema::types::ColumnPath;
use snafu::ResultExt;
use store_api::metadata::RegionMetadataRef;
use store_api::mito_engine_options::FloatFieldEncoding;
use store_api::storage::consts::{OP_TYPE_COLUMN_NAME, SEQUENCE_COLUMN_NAME};
use store_api::storage::{ColumnId, FileId};

use crate::error::{CompressionOptionsSnafu, Result, WriteParquetSnafu};
use crate::sst::DEFAULT_WRITE_BUFFER_SIZE;
use crate::sst::file::{FileFormat, FileTimeRange};
use crate::sst::index::IndexOutput;
use crate::sst::parquet::parallel_writer::EncodeRuntime;

pub mod file_range;
pub mod flat_format;
pub mod float_nan;
pub mod format;
pub(crate) mod json_align;
pub mod metadata;
pub mod parallel_writer;
pub mod prefilter;
pub mod push_decoder;
pub mod read_columns;
pub mod reader;
pub mod row_group;
pub mod row_selection;
pub(crate) mod stats;
pub mod writer;

/// Key of metadata in parquet SST.
pub const PARQUET_METADATA_KEY: &str = "greptime:metadata";

/// Default batch size to read parquet files.
///
/// This is a runtime-only scan granularity, so we align it with DataFusion's
/// default execution batch size to reduce rebatching and concatenation in the
/// query pipeline.
pub(crate) const DEFAULT_READ_BATCH_SIZE: usize = 8 * 1024;

/// JSON2 physical layouts requested by a compaction read.
pub(crate) type Json2RewriteTargets = Arc<BTreeMap<ColumnId, Json2TargetLayout>>;

/// Fixed JSON2 physical layout used while rewriting compaction input.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Json2TargetLayout {
    /// Logical JSON2 extension metadata attached to the rewritten field.
    pub(crate) extension_metadata: String,
    /// Settings used to build the fixed physical layout.
    pub(crate) target_layout: JsonSettings,
}

/// Default row group size for parquet files.
///
/// Keep the existing persisted/on-disk default stable. It intentionally stays
/// decoupled from [`DEFAULT_READ_BATCH_SIZE`] so we can tune runtime scan
/// batching without changing the row group layout of newly written SSTs.
pub const DEFAULT_ROW_GROUP_SIZE: usize = 100 * 1024;

/// Truncation length of min/max values in the parquet column index.
///
/// Mito never reads the column index (it is skipped or stripped on load), so truncating
/// it is safe. Chunk statistics stay untruncated because pruning decodes primary keys
/// from them. Without truncation every page of a large string column stores its whole
/// min and max values, uncompressed.
///
/// Truncated values are only bounds: code that starts reading the column index must not
/// decode primary keys from it.
pub(crate) const COLUMN_INDEX_TRUNCATE_LENGTH: Option<usize> =
    parquet::file::properties::DEFAULT_COLUMN_INDEX_TRUNCATE_LENGTH;

/// Applies the encodings of the time index and internal columns shared by every SST writer.
pub(crate) fn apply_internal_column_encoding(
    builder: WriterPropertiesBuilder,
    metadata: &RegionMetadataRef,
) -> WriterPropertiesBuilder {
    let ts_col = ColumnPath::new(vec![
        metadata.time_index_column().column_schema.name.clone(),
    ]);
    let seq_col = ColumnPath::new(vec![SEQUENCE_COLUMN_NAME.to_string()]);
    let op_type_col = ColumnPath::new(vec![OP_TYPE_COLUMN_NAME.to_string()]);
    builder
        .set_column_encoding(seq_col.clone(), Encoding::DELTA_BINARY_PACKED)
        .set_column_dictionary_enabled(seq_col, false)
        .set_column_encoding(ts_col.clone(), Encoding::DELTA_BINARY_PACKED)
        .set_column_dictionary_enabled(ts_col, false)
        .set_column_compression(op_type_col, Compression::UNCOMPRESSED)
}

/// Average uncompressed bytes in one row group that [row_group_size_for] aims at.
///
/// Writers buffer a whole row group before writing it, so with megabyte-sized values a
/// row-count limit alone does not bound writer memory.
const TARGET_ROW_GROUP_BYTES: u64 = 128 * 1024 * 1024;

/// Returns the row group size for data of `rows` rows and `bytes` uncompressed bytes.
///
/// The size comes from the average row width of the whole input, so a few wide rows at the
/// start of a file do not shrink the row groups of the rest. Rows wider than the average can
/// still make single row groups larger than the target.
pub(crate) fn row_group_size_for(rows: u64, bytes: u64, configured: usize) -> usize {
    if rows == 0 || bytes == 0 {
        return configured;
    }
    let row_width = bytes.div_ceil(rows);
    (TARGET_ROW_GROUP_BYTES / row_width).clamp(1, configured as u64) as usize
}

/// Returns the rows and the decoded bytes of the SSTs with `footers`, for [row_group_size_for].
///
/// Bytes are the largest decoded row group times the number of row groups, an upper bound, so
/// skewed inputs only make output row groups smaller.
pub(crate) fn decoded_input_size<'a>(
    footers: impl IntoIterator<Item = &'a ParquetMetaData>,
) -> (u64, u64) {
    footers.into_iter().fold((0, 0), |(rows, bytes), footer| {
        (
            rows + footer.file_metadata().num_rows() as u64,
            bytes + max_row_group_decoded_size(footer) * footer.num_row_groups() as u64,
        )
    })
}

/// Returns the bytes of string and binary values in `batch` once decoded.
///
/// Encoded parquet sizes undercount these values when dictionary encoding stores repeated
/// values once. Dictionary-typed arrays are skipped: readers decode them as dictionaries too.
pub(crate) fn var_len_value_bytes(batch: &RecordBatch) -> u64 {
    fn span<O: OffsetSizeTrait>(offsets: &[O]) -> u64 {
        match (offsets.first(), offsets.last()) {
            (Some(first), Some(last)) => (last.as_usize() - first.as_usize()) as u64,
            _ => 0,
        }
    }

    batch
        .columns()
        .iter()
        .map(|array| match array.data_type() {
            DataType::Binary => span(array.as_binary::<i32>().value_offsets()),
            DataType::LargeBinary => span(array.as_binary::<i64>().value_offsets()),
            DataType::Utf8 => span(array.as_string::<i32>().value_offsets()),
            DataType::LargeUtf8 => span(array.as_string::<i64>().value_offsets()),
            DataType::BinaryView => array
                .as_binary_view()
                .views()
                .iter()
                .map(|view| *view as u32 as u64)
                .sum(),
            DataType::Utf8View => array
                .as_string_view()
                .views()
                .iter()
                .map(|view| *view as u32 as u64)
                .sum(),
            _ => 0,
        })
        .sum()
}

/// Footer key holding the decoded bytes of string and binary values in the row group with the
/// most such bytes.
pub const MAX_ROW_GROUP_VALUE_BYTES_KEY: &str = "greptime:max_row_group_value_bytes";
/// Footer key holding the largest average decoded bytes of string and binary values per row
/// within one row group.
pub const MAX_ROW_VALUE_WIDTH_KEY: &str = "greptime:max_row_value_width";

/// Tracks, over the row groups of a file, the largest [var_len_value_bytes] of a row group and
/// the largest of those bytes per row. Row groups are cut every `row_group_rows` rows from the
/// start of the file like the parquet writers do; the last one may be shorter.
#[derive(Debug)]
pub struct RowGroupValueBytes {
    row_group_rows: usize,
    rows_in_current: usize,
    /// Number of row groups finished so far, which is also the index of the current one.
    finished_row_groups: usize,
    current: u64,
    max_bytes: u64,
    max_width: u64,
}

impl RowGroupValueBytes {
    pub fn new(row_group_rows: usize) -> Self {
        Self {
            row_group_rows: row_group_rows.max(1),
            rows_in_current: 0,
            finished_row_groups: 0,
            current: 0,
            max_bytes: 0,
            max_width: 0,
        }
    }

    /// Adds the next batch written to the file.
    pub fn update(&mut self, batch: &RecordBatch) {
        self.update_with(batch, |_, _| {});
    }

    /// Adds the next batch written to the file and calls `visit` with the rows of `batch` in
    /// each row group and that row group's index.
    fn update_with(
        &mut self,
        batch: &RecordBatch,
        mut visit: impl FnMut(std::ops::Range<usize>, usize),
    ) {
        let mut offset = 0;
        while offset < batch.num_rows() {
            let len = (self.row_group_rows - self.rows_in_current).min(batch.num_rows() - offset);
            self.current += var_len_value_bytes(&batch.slice(offset, len));
            visit(offset..offset + len, self.finished_row_groups);
            self.rows_in_current += len;
            offset += len;
            if self.rows_in_current == self.row_group_rows {
                self.finished_row_groups += 1;
                self.finish_row_group();
            }
        }
    }

    /// Returns the number of row groups that hold the rows added so far.
    fn row_group_count(&self) -> usize {
        self.finished_row_groups + usize::from(self.rows_in_current > 0)
    }

    fn finish_row_group(&mut self) {
        if self.rows_in_current > 0 {
            self.max_bytes = self.max_bytes.max(self.current);
            self.max_width = self
                .max_width
                .max(self.current.div_ceil(self.rows_in_current as u64));
        }
        self.current = 0;
        self.rows_in_current = 0;
    }

    /// Returns the footer entries, or nothing when the file has no such values.
    pub fn into_key_values(mut self) -> Vec<KeyValue> {
        self.finish_row_group();
        if self.max_bytes == 0 {
            return Vec::new();
        }
        vec![
            KeyValue::new(
                MAX_ROW_GROUP_VALUE_BYTES_KEY.to_string(),
                self.max_bytes.to_string(),
            ),
            KeyValue::new(
                MAX_ROW_VALUE_WIDTH_KEY.to_string(),
                self.max_width.to_string(),
            ),
        ]
    }
}

/// Tracks the footer entries that depend on how a file is cut into row groups: the decoded
/// value sizes of [RowGroupValueBytes] and the row groups with NaN of [FloatNanTracker].
///
/// Writers keep one tracker, so the row groups are sliced once and both kinds of entries are
/// written together.
#[derive(Debug)]
pub(crate) struct FooterTracker {
    value_bytes: RowGroupValueBytes,
    float_nans: float_nan::FloatNanTracker,
}

impl FooterTracker {
    /// Creates a tracker for a file of the region with `metadata` whose batches have the
    /// `schema`.
    pub(crate) fn new(
        metadata: &store_api::metadata::RegionMetadata,
        schema: &datatypes::arrow::datatypes::Schema,
        row_group_rows: usize,
    ) -> Self {
        Self {
            value_bytes: RowGroupValueBytes::new(row_group_rows),
            float_nans: float_nan::FloatNanTracker::new(metadata, schema),
        }
    }

    /// Adds the next batch written to the file.
    pub(crate) fn update(&mut self, batch: &RecordBatch) {
        let float_nans = &mut self.float_nans;
        self.value_bytes.update_with(batch, |rows, row_group| {
            float_nans.scan(batch, rows, row_group);
        });
    }

    /// Returns the number of row groups that hold the rows added so far.
    pub(crate) fn row_group_count(&self) -> usize {
        self.value_bytes.row_group_count()
    }

    /// Returns the footer entries: the decoded value sizes, if the file has any, and the row
    /// groups with NaN, if the file has any.
    pub(crate) fn into_key_values(self) -> Vec<KeyValue> {
        let row_groups = self.row_group_count();
        let mut key_values = self.value_bytes.into_key_values();
        key_values.extend(self.float_nans.into_key_value(row_groups));
        key_values
    }
}

/// Returns the uncompressed size of the largest row group of `metadata`, summed over its column
/// chunks.
///
/// This is the value of `FileMeta::max_row_group_uncompressed_size`. Writers and the verifier of
/// compaction outputs, including older versions, compute it the same way.
pub(crate) fn max_row_group_uncompressed_size(metadata: &ParquetMetaData) -> u64 {
    metadata
        .row_groups()
        .iter()
        .map(|row_group| {
            row_group
                .columns()
                .iter()
                .map(|column| column.uncompressed_size() as u64)
                .sum::<u64>()
        })
        .max()
        .unwrap_or(0)
}

/// Returns the size of the largest row group of `metadata`, counting string and binary values
/// at their decoded size (see [max_row_group_value_bytes]).
pub fn max_row_group_decoded_size(metadata: &ParquetMetaData) -> u64 {
    max_row_group_uncompressed_size(metadata).max(max_row_group_value_bytes(metadata))
}

/// Returns the [MAX_ROW_GROUP_VALUE_BYTES_KEY] value of the footer, or the same quantity derived
/// from the column chunk size statistics when the footer predates the key.
pub(crate) fn max_row_group_value_bytes(metadata: &ParquetMetaData) -> u64 {
    footer_u64(metadata, MAX_ROW_GROUP_VALUE_BYTES_KEY).unwrap_or_else(|| {
        row_group_value_bytes_from_size_statistics(metadata)
            .into_iter()
            .map(|(_, bytes)| bytes)
            .max()
            .unwrap_or(0)
    })
}

/// Returns the [MAX_ROW_VALUE_WIDTH_KEY] value of the footer, or the same quantity derived from
/// the column chunk size statistics when the footer predates the key.
pub(crate) fn max_row_value_width(metadata: &ParquetMetaData) -> u64 {
    footer_u64(metadata, MAX_ROW_VALUE_WIDTH_KEY).unwrap_or_else(|| {
        row_group_value_bytes_from_size_statistics(metadata)
            .into_iter()
            .filter(|(rows, _)| *rows > 0)
            .map(|(rows, bytes)| bytes.div_ceil(rows))
            .max()
            .unwrap_or(0)
    })
}

/// Returns the value of `key`, or `None` when the footer has no parseable value for it.
fn footer_u64(metadata: &ParquetMetaData, key: &str) -> Option<u64> {
    metadata
        .file_metadata()
        .key_value_metadata()?
        .iter()
        .find(|kv| kv.key == key)?
        .value
        .as_deref()?
        .parse()
        .ok()
}

/// Returns `(num_rows, value_bytes)` of each row group, where `value_bytes` sums the
/// `unencoded_byte_array_data_bytes` size statistic of the column chunks that
/// [var_len_value_bytes] counts: top-level string and binary columns that readers do not decode
/// as dictionaries.
///
/// This stands in for [MAX_ROW_GROUP_VALUE_BYTES_KEY] in footers written without it. Parquet
/// writers record the statistic per value, so repeated dictionary-encoded values count every
/// time. Column chunks written with statistics disabled lack the statistic and count as 0.
fn row_group_value_bytes_from_size_statistics(metadata: &ParquetMetaData) -> Vec<(u64, u64)> {
    let file = metadata.file_metadata();
    let Ok(arrow_schema) = parquet_to_arrow_schema(file.schema_descr(), file.key_value_metadata())
    else {
        return Vec::new();
    };
    let counted: Vec<bool> = file
        .schema_descr()
        .columns()
        .iter()
        .enumerate()
        .map(|(leaf, column)| {
            if column.path().parts().len() != 1 {
                return false;
            }
            let root = file.schema_descr().get_column_root_idx(leaf);
            arrow_schema.fields().get(root).is_some_and(|field| {
                matches!(
                    field.data_type(),
                    DataType::Binary
                        | DataType::LargeBinary
                        | DataType::Utf8
                        | DataType::LargeUtf8
                        | DataType::BinaryView
                        | DataType::Utf8View
                )
            })
        })
        .collect();

    metadata
        .row_groups()
        .iter()
        .map(|row_group| {
            let bytes = row_group
                .columns()
                .iter()
                .zip(&counted)
                .filter(|(_, counted)| **counted)
                .map(|(column, _)| {
                    column.unencoded_byte_array_data_bytes().unwrap_or(0).max(0) as u64
                })
                .sum();
            (row_group.num_rows().max(0) as u64, bytes)
        })
        .collect()
}

/// Values at least this long make min/max statistics of a field column useless for pruning,
/// while untruncated statistics copy two whole values per row group into the footer.
const LARGE_VALUE_STATS_THRESHOLD: usize = 64 * 1024;

/// Returns string and binary field columns whose longest value in `batch` reaches
/// [LARGE_VALUE_STATS_THRESHOLD].
///
/// Primary key and tag columns keep exact statistics: pruning decodes primary keys from them.
pub(crate) fn large_value_fields(metadata: &RegionMetadataRef, batch: &RecordBatch) -> Vec<String> {
    fn max_len<O: OffsetSizeTrait>(offsets: &[O]) -> usize {
        offsets
            .windows(2)
            .map(|w| w[1].as_usize() - w[0].as_usize())
            .max()
            .unwrap_or(0)
    }
    fn max_view_len(views: &[u128]) -> usize {
        views
            .iter()
            .map(|view| *view as u32 as usize)
            .max()
            .unwrap_or(0)
    }

    metadata
        .field_columns()
        .filter_map(|column| {
            let name = &column.column_schema.name;
            let array = batch.column_by_name(name)?;
            let max_len = match array.data_type() {
                DataType::Binary => max_len(array.as_binary::<i32>().value_offsets()),
                DataType::LargeBinary => max_len(array.as_binary::<i64>().value_offsets()),
                DataType::Utf8 => max_len(array.as_string::<i32>().value_offsets()),
                DataType::LargeUtf8 => max_len(array.as_string::<i64>().value_offsets()),
                DataType::BinaryView => max_view_len(array.as_binary_view().views()),
                DataType::Utf8View => max_view_len(array.as_string_view().views()),
                _ => 0,
            };
            (max_len >= LARGE_VALUE_STATS_THRESHOLD).then(|| name.clone())
        })
        .collect()
}

/// Disables min/max statistics of `columns`.
pub(crate) fn skip_statistics(
    builder: WriterPropertiesBuilder,
    columns: &[String],
) -> WriterPropertiesBuilder {
    columns.iter().fold(builder, |builder, name| {
        builder.set_column_statistics_enabled(
            ColumnPath::new(vec![name.clone()]),
            EnabledStatistics::None,
        )
    })
}

/// Applies the per-column options declared with `COMPRESSION WITH (...)`.
pub(crate) fn apply_column_compression(
    mut builder: WriterPropertiesBuilder,
    metadata: &RegionMetadataRef,
) -> Result<WriterPropertiesBuilder> {
    for column in &metadata.column_metadatas {
        let Some(options) =
            column
                .column_schema
                .compression_options()
                .context(CompressionOptionsSnafu {
                    column_name: &column.column_schema.name,
                })?
        else {
            continue;
        };
        let path = ColumnPath::new(vec![column.column_schema.name.clone()]);
        if let Some(encoding) = options.encoding {
            let encoding = match encoding {
                ColumnEncoding::Plain => Encoding::PLAIN,
                ColumnEncoding::DeltaBinaryPacked => Encoding::DELTA_BINARY_PACKED,
            };
            builder = builder
                .set_column_dictionary_enabled(path.clone(), false)
                .set_column_encoding(path.clone(), encoding);
        }
        if let Some(level) = options.level {
            let level = ZstdLevel::try_new(level).context(WriteParquetSnafu)?;
            builder = builder.set_column_compression(path.clone(), Compression::ZSTD(level));
        }
        if let Some(page_size) = options.page_size {
            let page_size = page_size.as_bytes() as usize;
            builder = builder.set_column_data_page_size_limit(path.clone(), page_size);
            // While dictionary encoding, parquet sizes write batches by the dictionary page
            // budget and keeps that size for the rest of the batch after falling back to plain
            // encoding, so a data page limit below the dictionary limit would be ignored.
            if page_size < DEFAULT_DICTIONARY_PAGE_SIZE_LIMIT {
                builder = builder.set_column_dictionary_page_size_limit(path, page_size);
            }
        }
    }
    Ok(builder)
}

/// Applies the configured encoding to direct floating-point field columns.
pub(crate) fn apply_float_field_encoding(
    mut builder: WriterPropertiesBuilder,
    metadata: &RegionMetadataRef,
    encoding: FloatFieldEncoding,
) -> WriterPropertiesBuilder {
    if encoding == FloatFieldEncoding::ByteStreamSplit {
        for column in &metadata.column_metadatas {
            if column.semantic_type == SemanticType::Field
                && column.column_schema.data_type.is_float()
            {
                let path = ColumnPath::new(vec![column.column_schema.name.clone()]);
                builder = builder
                    .set_column_encoding(path.clone(), parquet::basic::Encoding::BYTE_STREAM_SPLIT)
                    .set_column_dictionary_enabled(path, false);
            }
        }
    }
    builder
}

/// Parquet write options.
#[derive(Debug, Clone)]
pub struct WriteOptions {
    /// Buffer size for async writer.
    pub write_buffer_size: ReadableSize,
    /// Row group size.
    pub row_group_size: usize,
    /// Max single output file size.
    /// Note: This is not a hard limit as we can only observe the file size when
    /// ArrowWrite writes to underlying writers.
    pub max_file_size: Option<usize>,
    /// Encoding policy for direct floating-point field columns.
    pub float_field_encoding: FloatFieldEncoding,
    /// Maximum number of blocking tasks that encode the columns of a row group.
    /// Values below 2 encode on the writing task.
    pub encode_parallelism: usize,
    /// Runtime whose blocking pool runs the parallel column encoding.
    pub encode_runtime: EncodeRuntime,
}

impl Default for WriteOptions {
    fn default() -> Self {
        WriteOptions {
            write_buffer_size: DEFAULT_WRITE_BUFFER_SIZE,
            row_group_size: DEFAULT_ROW_GROUP_SIZE,
            max_file_size: None,
            float_field_encoding: FloatFieldEncoding::default(),
            encode_parallelism: 1,
            encode_runtime: EncodeRuntime::default(),
        }
    }
}

/// Parquet SST info returned by the writer.
#[derive(Debug, Default)]
pub struct SstInfo {
    /// SST file id.
    pub file_id: FileId,
    /// Time range of the SST. The timestamps have the same time unit as the
    /// data in the SST.
    pub time_range: FileTimeRange,
    /// File size in bytes.
    pub file_size: u64,
    /// Maximum uncompressed row group size in bytes. 0 if unknown.
    pub max_row_group_uncompressed_size: u64,
    /// Maximum row group size in bytes with string and binary values counted decoded. 0 if
    /// unknown.
    pub max_row_group_decoded_size: u64,
    /// Number of rows.
    pub num_rows: usize,
    /// Number of row groups
    pub num_row_groups: u64,
    /// File Meta Data
    pub file_metadata: Option<Arc<ParquetMetaData>>,
    /// Index Meta Data
    pub index_metadata: IndexOutput,
    /// Number of series
    pub num_series: u64,
    /// Physical encoding and inventory of the finalized output.
    pub format: FileFormat,
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;
    use std::sync::Arc;

    use api::v1::{OpType, SemanticType};
    use bytes::Bytes;
    use common_base::readable_size::ReadableSize;
    use common_function::function::FunctionRef;
    use common_function::function_factory::ScalarFunctionFactory;
    use common_function::scalars::matches_term::MatchesTermFunction;
    use common_recordbatch::QueryMemoryTracker;
    use common_time::Timestamp;
    use datafusion::physical_plan::expressions::{
        Column as PhysicalColumn, DynamicFilterPhysicalExpr, lit as physical_lit,
    };
    use datafusion_common::{Column, ScalarValue};
    use datafusion_expr::expr::ScalarFunction;
    use datafusion_expr::{BinaryExpr, Expr, Literal, Operator, col, lit};
    use datatypes::arrow;
    use datatypes::arrow::array::{
        Array, ArrayRef, AsArray, BinaryArray, BinaryDictionaryBuilder, DictionaryArray,
        Float32Array, Float64Array, Int32Array, RecordBatch, StringArray, StringDictionaryBuilder,
        StructArray, TimestampMillisecondArray, UInt8Array, UInt32Array, UInt64Array,
    };
    use datatypes::arrow::datatypes::{DataType, Field, Schema, TimeUnit, UInt32Type};
    use datatypes::arrow::util::pretty::pretty_format_batches;
    use datatypes::prelude::ConcreteDataType;
    use datatypes::schema::{
        CompressionOptions, FulltextAnalyzer, FulltextBackend, FulltextOptions,
    };
    use index::target::IndexTarget;
    use object_store::ObjectStore;
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    use parquet::arrow::{ArrowWriter, AsyncArrowWriter};
    use parquet::basic::{Compression, Encoding, ZstdLevel};
    use parquet::file::metadata::{FileMetaData, KeyValue, PageIndexPolicy, ParquetMetaDataReader};
    use parquet::file::properties::WriterProperties;
    use parquet::schema::types::ColumnPath;
    use store_api::codec::PrimaryKeyEncoding;
    use store_api::metadata::{ColumnMetadata, RegionMetadata, RegionMetadataBuilder};
    use store_api::mito_engine_options::FloatFieldEncoding;
    use store_api::region_request::PathType;
    use store_api::storage::consts::PRIMARY_KEY_COLUMN_NAME;
    use store_api::storage::{ColumnSchema, RegionId};
    use table::predicate::Predicate;
    use tokio_util::compat::FuturesAsyncWriteCompatExt;

    use super::*;
    use crate::access_layer::{FilePathProvider, Metrics, RegionFilePathFactory, WriteType};
    use crate::batch_size::{estimate_batch_size, widest_row_group_statistic};
    use crate::cache::index::result_cache::PredicateKey;
    use crate::cache::test_util::assert_parquet_metadata_equal;
    use crate::cache::{CacheManager, CacheStrategy};
    use crate::config::IndexConfig;
    use crate::read::FlatSource;
    use crate::region::options::{IndexOptions, InvertedIndexOptions};
    use crate::sst::file::{FileHandle, FileMeta, RegionFileId, RegionIndexId};
    use crate::sst::file_purger::NoopFilePurger;
    use crate::sst::index::bloom_filter::applier::BloomFilterIndexApplierBuilder;
    use crate::sst::index::fulltext_index::applier::builder::FulltextIndexApplierBuilder;
    use crate::sst::index::inverted_index::applier::builder::InvertedIndexApplierBuilder;
    use crate::sst::index::{IndexBuildType, Indexer, IndexerBuilder, IndexerBuilderImpl};
    use crate::sst::parquet::file_range::FileRange;
    use crate::sst::parquet::flat_format::{FlatWriteFormat, time_index_column_index};
    use crate::sst::parquet::float_nan::PARQUET_FLOAT_NAN_ROW_GROUPS_KEY;
    use crate::sst::parquet::metadata::{MetadataLoader, extract_primary_key_range};
    use crate::sst::parquet::reader::{ParquetReader, ParquetReaderBuilder, ReaderMetrics};
    use crate::sst::parquet::row_selection::RowGroupSelection;
    use crate::sst::parquet::writer::ParquetWriter;
    use crate::sst::{
        DEFAULT_WRITE_CONCURRENCY, FlatSchemaOptions, location, to_flat_sst_arrow_schema,
    };
    use crate::test_util::TestEnv;
    use crate::test_util::sst_util::{
        WriteChunkRecorder, build_test_binary_test_region_metadata, float_region_metadata,
        new_flat_source_from_record_batches, new_float_record_batch, new_primary_key,
        new_record_batch_by_range, new_record_batch_with_binary_values,
        new_record_batch_with_custom_sequence, new_sparse_primary_key, sst_file_handle,
        sst_file_handle_with_file_id, sst_region_metadata, sst_region_metadata_with_encoding,
        to_f32,
    };

    const FILE_DIR: &str = "/";
    const REGION_ID: RegionId = RegionId::new(0, 0);

    #[test]
    fn test_float_field_encoding_properties_and_roundtrip() {
        let mut metadata_builder = RegionMetadataBuilder::new(REGION_ID);
        metadata_builder
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new("f32", ConcreteDataType::float32_datatype(), true),
                semantic_type: SemanticType::Field,
                column_id: 0,
            })
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new("f64", ConcreteDataType::float64_datatype(), true),
                semantic_type: SemanticType::Field,
                column_id: 1,
            })
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new("tag", ConcreteDataType::float32_datatype(), true),
                semantic_type: SemanticType::Tag,
                column_id: 2,
            })
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new("i32", ConcreteDataType::int32_datatype(), true),
                semantic_type: SemanticType::Field,
                column_id: 3,
            })
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new(
                    "ts",
                    ConcreteDataType::timestamp_millisecond_datatype(),
                    false,
                ),
                semantic_type: SemanticType::Timestamp,
                column_id: 4,
            });
        metadata_builder.primary_key(vec![2]);
        let metadata = Arc::new(metadata_builder.build().unwrap());

        let f32_values = [
            Some(1.5_f32),
            Some(2.0),
            Some(0.0),
            Some(-0.0),
            Some(f32::INFINITY),
            Some(f32::from_bits(0x7fc0_1234)),
            None,
        ];
        let f64_values = [
            Some(1.5_f64),
            Some(2.0),
            Some(0.0),
            Some(-0.0),
            Some(f64::NEG_INFINITY),
            Some(f64::from_bits(0x7ff8_0000_0000_1234)),
            None,
        ];
        let schema = Arc::new(Schema::new(vec![
            Field::new("f32", DataType::Float32, true),
            Field::new("f64", DataType::Float64, true),
            Field::new("tag", DataType::Float32, true),
            Field::new("i32", DataType::Int32, true),
            Field::new(
                "ts",
                DataType::Timestamp(TimeUnit::Millisecond, None),
                false,
            ),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Float32Array::from(f32_values.to_vec())) as ArrayRef,
                Arc::new(Float64Array::from(f64_values.to_vec())) as ArrayRef,
                Arc::new(Float32Array::from(vec![
                    Some(1.0),
                    None,
                    Some(-0.0),
                    Some(2.0),
                    Some(3.0),
                    Some(4.0),
                    None,
                ])),
                Arc::new(Int32Array::from(vec![
                    Some(1),
                    None,
                    Some(3),
                    Some(4),
                    Some(5),
                    Some(6),
                    None,
                ])),
                Arc::new(TimestampMillisecondArray::from_iter_values(0..7)),
            ],
        )
        .unwrap();

        let path = |name: &str| ColumnPath::new(vec![name.to_string()]);
        let bss = apply_float_field_encoding(
            WriterProperties::builder(),
            &metadata,
            FloatFieldEncoding::ByteStreamSplit,
        );
        assert_eq!(
            Some(Encoding::BYTE_STREAM_SPLIT),
            bss.clone().build().encoding(&path("f32"))
        );
        assert_eq!(
            Some(Encoding::BYTE_STREAM_SPLIT),
            bss.clone().build().encoding(&path("f64"))
        );
        assert!(!bss.clone().build().dictionary_enabled(&path("f32")));
        assert!(!bss.clone().build().dictionary_enabled(&path("f64")));
        assert_eq!(None, bss.clone().build().encoding(&path("i32")));
        assert!(bss.clone().build().dictionary_enabled(&path("tag")));

        let default = apply_float_field_encoding(
            WriterProperties::builder().set_encoding(Encoding::PLAIN),
            &metadata,
            FloatFieldEncoding::Default,
        )
        .build();
        assert_eq!(Some(Encoding::PLAIN), default.encoding(&path("f32")));
        assert!(default.dictionary_enabled(&path("f32")));
        assert!(default.dictionary_enabled(&path("f64")));

        let mut bytes = Vec::new();
        let mut writer = ArrowWriter::try_new(&mut bytes, schema, Some(bss.build())).unwrap();
        writer.write(&batch).unwrap();
        let footer = writer.finish().unwrap();
        drop(writer);
        for name in ["f32", "f64"] {
            let column = footer.row_groups()[0]
                .columns()
                .iter()
                .find(|column| column.column_path().string() == name)
                .unwrap();
            assert!(
                column
                    .encodings()
                    .any(|encoding| encoding == Encoding::BYTE_STREAM_SPLIT)
            );
        }
        let mut reader = ParquetRecordBatchReaderBuilder::try_new(Bytes::from(bytes))
            .unwrap()
            .build()
            .unwrap();
        let actual = reader.next().unwrap().unwrap();
        let actual_f32 = actual
            .column(0)
            .as_any()
            .downcast_ref::<Float32Array>()
            .unwrap();
        let actual_f64 = actual
            .column(1)
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap();
        for (index, value) in f32_values.into_iter().enumerate() {
            assert_eq!(value.is_none(), actual_f32.is_null(index));
            if let Some(value) = value {
                assert_eq!(value.to_bits(), actual_f32.value(index).to_bits());
            }
        }
        for (index, value) in f64_values.into_iter().enumerate() {
            assert_eq!(value.is_none(), actual_f64.is_null(index));
            if let Some(value) = value {
                assert_eq!(value.to_bits(), actual_f64.value(index).to_bits());
            }
        }
        assert!(actual.column(2).is_null(1));
        assert!(actual.column(3).is_null(1));
    }

    #[derive(Clone)]
    struct FixedPathProvider {
        region_file_id: RegionFileId,
    }

    impl FilePathProvider for FixedPathProvider {
        fn build_index_file_path(&self, _file_id: RegionFileId) -> String {
            location::index_file_path_legacy(FILE_DIR, self.region_file_id, PathType::Bare)
        }

        fn build_index_file_path_with_version(&self, index_id: RegionIndexId) -> String {
            location::index_file_path(FILE_DIR, index_id, PathType::Bare)
        }

        fn build_sst_file_path(&self, _file_id: RegionFileId) -> String {
            location::sst_file_path(FILE_DIR, self.region_file_id, PathType::Bare)
        }
    }

    /// Builds an indexer with no enabled indexes for SST writer tests.
    pub(crate) struct NoopIndexBuilder;

    #[async_trait::async_trait]
    impl IndexerBuilder for NoopIndexBuilder {
        async fn build(
            &self,
            _file_id: RegionFileId,
            _index_version: u64,
            _row_group_size: Option<usize>,
        ) -> Indexer {
            Indexer::default()
        }
    }

    #[tokio::test]
    async fn test_parallel_encoding_writes_identical_file() {
        let mut env = TestEnv::new().await;
        let object_store = env.init_object_store_manager();
        let metadata = Arc::new(sst_region_metadata());
        let mut contents = Vec::new();
        for encode_parallelism in [1, 3] {
            let handle = sst_file_handle(0, 1000);
            let file_path = FixedPathProvider {
                region_file_id: handle.file_id(),
            };
            let path = file_path.build_sst_file_path(handle.file_id());
            let source = new_flat_source_from_record_batches(vec![
                new_record_batch_by_range(&["a", "d"], 0, 60),
                new_record_batch_by_range(&["b", "f"], 0, 40),
                new_record_batch_by_range(&["b", "h"], 100, 200),
            ]);
            let write_opts = WriteOptions {
                row_group_size: 50,
                encode_parallelism,
                ..Default::default()
            };

            let mut metrics = Metrics::new(WriteType::Flush);
            let mut writer = ParquetWriter::new_with_object_store(
                object_store.clone(),
                metadata.clone(),
                IndexConfig::default(),
                NoopIndexBuilder,
                file_path,
                &mut metrics,
            )
            .await;
            let info = writer
                .write_all_flat(source, None, &write_opts)
                .await
                .unwrap()
                .remove(0);
            assert_eq!(200, info.num_rows);
            assert_eq!(4, info.num_row_groups);
            contents.push(object_store.read(&path).await.unwrap().to_vec());
        }
        assert!(
            contents[0] == contents[1],
            "parallel encoding changed the SST"
        );
    }

    #[tokio::test]
    async fn test_write_read() {
        let mut env = TestEnv::new().await;
        let object_store = env.init_object_store_manager();
        let handle = sst_file_handle(0, 1000);
        let file_path = FixedPathProvider {
            region_file_id: handle.file_id(),
        };
        let metadata = Arc::new(sst_region_metadata());
        let source = new_flat_source_from_record_batches(vec![
            new_record_batch_by_range(&["a", "d"], 0, 60),
            new_record_batch_by_range(&["b", "f"], 0, 40),
            new_record_batch_by_range(&["b", "h"], 100, 200),
        ]);
        // Use a small row group size for test.
        let write_opts = WriteOptions {
            row_group_size: 50,
            ..Default::default()
        };

        let mut metrics = Metrics::new(WriteType::Flush);
        let mut writer = ParquetWriter::new_with_object_store(
            object_store.clone(),
            metadata.clone(),
            IndexConfig::default(),
            NoopIndexBuilder,
            file_path,
            &mut metrics,
        )
        .await;

        let info = writer
            .write_all_flat_as_primary_key(source, None, &write_opts)
            .await
            .unwrap()
            .remove(0);
        assert_eq!(200, info.num_rows);
        assert!(info.file_size > 0);
        assert_eq!(
            (
                Timestamp::new_millisecond(0),
                Timestamp::new_millisecond(199)
            ),
            info.time_range
        );

        let builder = ParquetReaderBuilder::new(
            FILE_DIR.to_string(),
            PathType::Bare,
            handle.clone(),
            object_store,
        );
        let mut reader = builder.build().await.unwrap().unwrap();
        check_record_batch_reader_result(
            &mut reader,
            &[
                new_record_batch_by_range(&["a", "d"], 0, 50),
                new_record_batch_by_range(&["a", "d"], 50, 60),
                new_record_batch_by_range(&["b", "f"], 0, 40),
                new_record_batch_by_range(&["b", "h"], 100, 150),
                new_record_batch_by_range(&["b", "h"], 150, 200),
            ],
        )
        .await;
    }

    #[tokio::test]
    async fn test_read_with_cache() {
        let mut env = TestEnv::new().await;
        let object_store = env.init_object_store_manager();
        let handle = sst_file_handle(0, 1000);
        let metadata = Arc::new(sst_region_metadata());
        let source = new_flat_source_from_record_batches(vec![
            new_record_batch_by_range(&["a", "d"], 0, 60),
            new_record_batch_by_range(&["b", "f"], 0, 40),
            new_record_batch_by_range(&["b", "h"], 100, 200),
        ]);
        // Use a small row group size for test.
        let write_opts = WriteOptions {
            row_group_size: 50,
            ..Default::default()
        };
        // Prepare data.
        let mut metrics = Metrics::new(WriteType::Flush);
        let mut writer = ParquetWriter::new_with_object_store(
            object_store.clone(),
            metadata.clone(),
            IndexConfig::default(),
            NoopIndexBuilder,
            FixedPathProvider {
                region_file_id: handle.file_id(),
            },
            &mut metrics,
        )
        .await;

        let sst_info = writer
            .write_all_flat_as_primary_key(source, None, &write_opts)
            .await
            .unwrap()
            .remove(0);

        // Enable page cache.
        let cache = CacheStrategy::EnableAll(Arc::new(
            CacheManager::builder()
                .page_cache_size(64 * 1024 * 1024)
                .build(),
        ));
        let builder = ParquetReaderBuilder::new(
            FILE_DIR.to_string(),
            PathType::Bare,
            handle.clone(),
            object_store,
        )
        .cache(cache.clone());
        for _ in 0..3 {
            let mut reader = builder.build().await.unwrap().unwrap();
            check_record_batch_reader_result(
                &mut reader,
                &[
                    new_record_batch_by_range(&["a", "d"], 0, 50),
                    new_record_batch_by_range(&["a", "d"], 50, 60),
                    new_record_batch_by_range(&["b", "f"], 0, 40),
                    new_record_batch_by_range(&["b", "h"], 100, 150),
                    new_record_batch_by_range(&["b", "h"], 150, 200),
                ],
            )
            .await;
        }

        let parquet_meta = sst_info.file_metadata.unwrap();
        let get_ranges = |row_group_idx: usize| {
            let row_group = parquet_meta.row_group(row_group_idx);
            let mut ranges = Vec::with_capacity(row_group.num_columns());
            for i in 0..row_group.num_columns() {
                let (start, length) = row_group.column(i).byte_range();
                ranges.push(start..start + length);
            }

            ranges
        };

        // Every byte block touched by the four row groups is retained. Blocks
        // are shared across row groups, while file identity remains isolated.
        let pages = cache.sst_page_cache().unwrap();
        for i in 0..4 {
            for range in get_ranges(i) {
                for page in range.start / pages.page_size()..=(range.end - 1) / pages.page_size() {
                    assert!(pages.contains_parquet_page(handle.file_id(), page).await);
                }
            }
        }
        let other =
            crate::sst::file::RegionFileId::new(handle.file_id().region_id(), FileId::random());
        assert!(!pages.contains_parquet_page(other, 0).await);
    }

    #[tokio::test]
    async fn test_parquet_metadata_eq() {
        // create test env
        let mut env = crate::test_util::TestEnv::new().await;
        let object_store = env.init_object_store_manager();
        let handle = sst_file_handle(0, 1000);
        let metadata = Arc::new(sst_region_metadata());
        let source = new_flat_source_from_record_batches(vec![
            new_record_batch_by_range(&["a", "d"], 0, 60),
            new_record_batch_by_range(&["b", "f"], 0, 40),
            new_record_batch_by_range(&["b", "h"], 100, 200),
        ]);
        let write_opts = WriteOptions {
            row_group_size: 50,
            ..Default::default()
        };

        // write the sst file and get sst info
        // sst info contains the parquet metadata, which is converted from FileMetaData
        let mut metrics = Metrics::new(WriteType::Flush);
        let mut writer = ParquetWriter::new_with_object_store(
            object_store.clone(),
            metadata.clone(),
            IndexConfig::default(),
            NoopIndexBuilder,
            FixedPathProvider {
                region_file_id: handle.file_id(),
            },
            &mut metrics,
        )
        .await;

        let sst_info = writer
            .write_all_flat_as_primary_key(source, None, &write_opts)
            .await
            .unwrap()
            .remove(0);
        let writer_metadata = sst_info.file_metadata.unwrap();

        // read the sst file metadata
        let builder = ParquetReaderBuilder::new(
            FILE_DIR.to_string(),
            PathType::Bare,
            handle.clone(),
            object_store,
        )
        .page_index_policy(PageIndexPolicy::Optional);
        let reader = builder.build().await.unwrap().unwrap();
        let reader_metadata = reader.parquet_metadata();
        let cached_writer_metadata =
            crate::cache::CachedSstMeta::try_new("test.sst", Arc::unwrap_or_clone(writer_metadata))
                .unwrap()
                .parquet_metadata();

        assert_parquet_metadata_equal(cached_writer_metadata, reader_metadata);
    }

    #[tokio::test]
    async fn test_read_with_tag_filter() {
        let mut env = TestEnv::new().await;
        let object_store = env.init_object_store_manager();
        let handle = sst_file_handle(0, 1000);
        let metadata = Arc::new(sst_region_metadata());
        let source = new_flat_source_from_record_batches(vec![
            new_record_batch_by_range(&["a", "d"], 0, 60),
            new_record_batch_by_range(&["b", "f"], 0, 40),
            new_record_batch_by_range(&["b", "h"], 100, 200),
        ]);
        // Use a small row group size for test.
        let write_opts = WriteOptions {
            row_group_size: 50,
            ..Default::default()
        };
        // Prepare data.
        let mut metrics = Metrics::new(WriteType::Flush);
        let mut writer = ParquetWriter::new_with_object_store(
            object_store.clone(),
            metadata.clone(),
            IndexConfig::default(),
            NoopIndexBuilder,
            FixedPathProvider {
                region_file_id: handle.file_id(),
            },
            &mut metrics,
        )
        .await;
        writer
            .write_all_flat_as_primary_key(source, None, &write_opts)
            .await
            .unwrap()
            .remove(0);

        // Predicate
        let predicate = Some(Predicate::new(vec![Expr::BinaryExpr(BinaryExpr {
            left: Box::new(Expr::Column(Column::from_name("tag_0"))),
            op: Operator::Eq,
            right: Box::new("a".lit()),
        })]));

        let builder = ParquetReaderBuilder::new(
            FILE_DIR.to_string(),
            PathType::Bare,
            handle.clone(),
            object_store,
        )
        .predicate(predicate);
        let mut reader = builder.build().await.unwrap().unwrap();
        check_record_batch_reader_result(
            &mut reader,
            &[
                new_record_batch_by_range(&["a", "d"], 0, 50),
                new_record_batch_by_range(&["a", "d"], 50, 60),
            ],
        )
        .await;
    }

    #[tokio::test]
    async fn test_read_empty_batch() {
        let mut env = TestEnv::new().await;
        let object_store = env.init_object_store_manager();
        let handle = sst_file_handle(0, 1000);
        let metadata = Arc::new(sst_region_metadata());
        let source = new_flat_source_from_record_batches(vec![
            new_record_batch_by_range(&["a", "z"], 0, 0),
            new_record_batch_by_range(&["a", "z"], 100, 100),
            new_record_batch_by_range(&["a", "z"], 200, 230),
        ]);
        // Use a small row group size for test.
        let write_opts = WriteOptions {
            row_group_size: 50,
            ..Default::default()
        };
        // Prepare data.
        let mut metrics = Metrics::new(WriteType::Flush);
        let mut writer = ParquetWriter::new_with_object_store(
            object_store.clone(),
            metadata.clone(),
            IndexConfig::default(),
            NoopIndexBuilder,
            FixedPathProvider {
                region_file_id: handle.file_id(),
            },
            &mut metrics,
        )
        .await;
        writer
            .write_all_flat_as_primary_key(source, None, &write_opts)
            .await
            .unwrap()
            .remove(0);

        let builder = ParquetReaderBuilder::new(
            FILE_DIR.to_string(),
            PathType::Bare,
            handle.clone(),
            object_store,
        );
        let mut reader = builder.build().await.unwrap().unwrap();
        check_record_batch_reader_result(
            &mut reader,
            &[new_record_batch_by_range(&["a", "z"], 200, 230)],
        )
        .await;
    }

    #[tokio::test]
    async fn test_read_with_field_filter() {
        let mut env = TestEnv::new().await;
        let object_store = env.init_object_store_manager();
        let handle = sst_file_handle(0, 1000);
        let metadata = Arc::new(sst_region_metadata());
        let source = new_flat_source_from_record_batches(vec![
            new_record_batch_by_range(&["a", "d"], 0, 60),
            new_record_batch_by_range(&["b", "f"], 0, 40),
            new_record_batch_by_range(&["b", "h"], 100, 200),
        ]);
        // Use a small row group size for test.
        let write_opts = WriteOptions {
            row_group_size: 50,
            ..Default::default()
        };
        // Prepare data.
        let mut metrics = Metrics::new(WriteType::Flush);
        let mut writer = ParquetWriter::new_with_object_store(
            object_store.clone(),
            metadata.clone(),
            IndexConfig::default(),
            NoopIndexBuilder,
            FixedPathProvider {
                region_file_id: handle.file_id(),
            },
            &mut metrics,
        )
        .await;

        writer
            .write_all_flat_as_primary_key(source, None, &write_opts)
            .await
            .unwrap()
            .remove(0);

        // Predicate
        let predicate = Some(Predicate::new(vec![Expr::BinaryExpr(BinaryExpr {
            left: Box::new(Expr::Column(Column::from_name("field_0"))),
            op: Operator::GtEq,
            right: Box::new(150u64.lit()),
        })]));

        let builder = ParquetReaderBuilder::new(
            FILE_DIR.to_string(),
            PathType::Bare,
            handle.clone(),
            object_store,
        )
        .predicate(predicate);
        let mut reader = builder.build().await.unwrap().unwrap();
        check_record_batch_reader_result(
            &mut reader,
            &[new_record_batch_by_range(&["b", "h"], 150, 200)],
        )
        .await;
    }

    #[tokio::test]
    async fn test_column_compression_options() {
        // Text-like values: pseudo-random words from a small vocabulary, so zstd levels
        // compress differently and the dictionary falls back to plain encoding.
        let words: Vec<String> = (0..256).map(|i| format!("word{i:03}")).collect();
        let mut seed = 42u64;
        let values: Vec<Vec<u8>> = (0..2048)
            .map(|_| {
                (0..250)
                    .map(|_| {
                        seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
                        words[(seed >> 33) as usize % words.len()].as_str()
                    })
                    .collect::<Vec<_>>()
                    .join(" ")
                    .into_bytes()
            })
            .collect();

        async fn write(
            values: &[Vec<u8>],
            compression: Option<CompressionOptions>,
        ) -> (usize, usize, bool) {
            let mut metadata = (*build_test_binary_test_region_metadata()).clone();
            if let Some(options) = compression {
                let column = &mut metadata.column_metadatas[1];
                assert_eq!("field_0", column.column_schema.name);
                column.column_schema = column
                    .column_schema
                    .clone()
                    .with_compression_options(options)
                    .unwrap();
            }
            let metadata = Arc::new(metadata);
            let flat_schema = to_flat_sst_arrow_schema(&metadata, &FlatSchemaOptions::default());
            let num_rows = values.len();
            let pk = new_primary_key(&["a"]);
            let mut tags = StringDictionaryBuilder::<UInt32Type>::new();
            let mut pks = BinaryDictionaryBuilder::<UInt32Type>::new();
            for _ in 0..num_rows {
                tags.append_value("a");
                pks.append(&pk).unwrap();
            }
            let batch = RecordBatch::try_new(
                flat_schema,
                vec![
                    Arc::new(tags.finish()),
                    Arc::new(datatypes::arrow::array::BinaryArray::from_iter_values(
                        values.iter().map(|v| v.as_slice()),
                    )),
                    Arc::new(TimestampMillisecondArray::from_iter_values(
                        0..num_rows as i64,
                    )),
                    Arc::new(pks.finish()),
                    Arc::new(UInt64Array::from_value(1000, num_rows)),
                    Arc::new(UInt8Array::from_value(OpType::Put as u8, num_rows)),
                ],
            )
            .unwrap();

            let mut env = TestEnv::new().await;
            let object_store = env.init_object_store_manager();
            let handle = sst_file_handle(0, 1000);
            let mut metrics = Metrics::new(WriteType::Flush);
            let mut writer = ParquetWriter::new_with_object_store(
                object_store.clone(),
                metadata,
                IndexConfig::default(),
                NoopIndexBuilder,
                FixedPathProvider {
                    region_file_id: handle.file_id(),
                },
                &mut metrics,
            )
            .await;
            writer
                .write_all_flat_as_primary_key(
                    new_flat_source_from_record_batches(vec![batch]),
                    None,
                    &WriteOptions::default(),
                )
                .await
                .unwrap();

            let bytes = object_store
                .read(&handle.file_path(FILE_DIR, PathType::Bare))
                .await
                .unwrap()
                .to_bytes();
            let options = parquet::arrow::arrow_reader::ArrowReaderOptions::new()
                .with_page_index_policy(PageIndexPolicy::Required);
            let builder =
                ParquetRecordBatchReaderBuilder::try_new_with_options(bytes, options).unwrap();
            let schema = builder.metadata().file_metadata().schema_descr();
            let field = (0..schema.num_columns())
                .find(|i| schema.column(*i).name() == "field_0")
                .unwrap();
            let pages = builder.metadata().offset_index().unwrap()[0][field]
                .page_locations()
                .len();
            let chunk = builder.metadata().row_group(0).column(field);
            (
                chunk.compressed_size() as usize,
                pages,
                chunk.dictionary_page_offset().is_some(),
            )
        }

        let (default_size, default_pages, default_dict) = write(&values, None).await;
        let (level_size, level_pages, _) = write(
            &values,
            Some(CompressionOptions {
                level: Some(19),
                ..Default::default()
            }),
        )
        .await;
        let (_, pages, _) = write(
            &values,
            Some(CompressionOptions {
                page_size: Some(ReadableSize::kb(64)),
                ..Default::default()
            }),
        )
        .await;
        let (_, _, plain_dict) = write(
            &values,
            Some(CompressionOptions {
                encoding: Some(ColumnEncoding::Plain),
                ..Default::default()
            }),
        )
        .await;

        assert!(default_pages > 1, "{default_pages}");
        assert_eq!(default_pages, level_pages);
        assert!(level_size < default_size, "{level_size} >= {default_size}");
        assert!(pages > default_pages, "{pages} <= {default_pages}");
        assert!(default_dict);
        assert!(!plain_dict);
    }

    #[tokio::test]
    async fn test_read_large_binary() {
        let mut env = TestEnv::new().await;
        let object_store = env.init_object_store_manager();
        let handle = sst_file_handle(0, 1000);
        let file_path = handle.file_path(FILE_DIR, PathType::Bare);

        let write_opts = WriteOptions {
            row_group_size: 50,
            ..Default::default()
        };

        let metadata = build_test_binary_test_region_metadata();
        let json = metadata.to_json().unwrap();
        let key_value_meta = KeyValue::new(PARQUET_METADATA_KEY.to_string(), json);

        let props_builder = WriterProperties::builder()
            .set_key_value_metadata(Some(vec![key_value_meta]))
            .set_compression(Compression::ZSTD(ZstdLevel::default()))
            .set_encoding(Encoding::PLAIN)
            .set_max_row_group_row_count(Some(write_opts.row_group_size));

        let writer_props = props_builder.build();

        let write_format = FlatWriteFormat::new(metadata, &FlatSchemaOptions::default());
        let fields: Vec<_> = write_format
            .arrow_schema()
            .fields()
            .into_iter()
            .map(|field| {
                let data_type = field.data_type().clone();
                if data_type == DataType::Binary {
                    Field::new(field.name(), DataType::LargeBinary, field.is_nullable())
                } else {
                    Field::new(field.name(), data_type, field.is_nullable())
                }
            })
            .collect();

        let arrow_schema = Arc::new(Schema::new(fields));

        // Ensures field_0 has LargeBinary type.
        assert_eq!(
            &DataType::LargeBinary,
            arrow_schema.field_with_name("field_0").unwrap().data_type()
        );
        let mut writer = AsyncArrowWriter::try_new(
            object_store
                .writer_with(&file_path)
                .concurrent(DEFAULT_WRITE_CONCURRENCY)
                .await
                .map(|w| w.into_futures_async_write().compat_write())
                .unwrap(),
            arrow_schema.clone(),
            Some(writer_props),
        )
        .unwrap();

        let batch = new_record_batch_with_binary(&["a"], 0, 60);
        let arrays: Vec<_> = batch
            .columns()
            .iter()
            .map(|array| {
                let data_type = array.data_type().clone();
                if data_type == DataType::Binary {
                    arrow::compute::cast(array, &DataType::LargeBinary).unwrap()
                } else {
                    array.clone()
                }
            })
            .collect();
        let result = RecordBatch::try_new(arrow_schema, arrays).unwrap();

        writer.write(&result).await.unwrap();
        writer.close().await.unwrap();

        let builder = ParquetReaderBuilder::new(
            FILE_DIR.to_string(),
            PathType::Bare,
            handle.clone(),
            object_store,
        );
        let mut reader = builder.build().await.unwrap().unwrap();
        check_record_batch_reader_result(
            &mut reader,
            &[
                new_record_batch_with_binary(&["a"], 0, 50),
                new_record_batch_with_binary(&["a"], 50, 60),
            ],
        )
        .await;
    }

    #[tokio::test]
    async fn test_column_index_truncates_large_field_values() {
        let mut env = TestEnv::new().await;
        let object_store = env.init_object_store_manager();
        let handle = sst_file_handle(0, 1000);
        let file_path = FixedPathProvider {
            region_file_id: handle.file_id(),
        };
        let metadata = build_test_binary_test_region_metadata();
        // A tag long enough that the encoded primary key exceeds the 64-byte truncation length.
        let tag = "t".repeat(100);
        let values: Vec<Vec<u8>> = (0..64)
            .map(|i| format!("{i:08}").into_bytes().repeat(4 * 1024))
            .collect();
        let batch = new_record_batch_with_binary_values(&tag, &values);
        let mut metrics = Metrics::new(WriteType::Flush);
        let mut writer = ParquetWriter::new_with_object_store(
            object_store.clone(),
            metadata.clone(),
            IndexConfig::default(),
            NoopIndexBuilder,
            file_path,
            &mut metrics,
        )
        .await;
        writer
            .write_all_flat_as_primary_key(
                new_flat_source_from_record_batches(vec![batch]),
                None,
                &WriteOptions::default(),
            )
            .await
            .unwrap();

        let path = handle.file_path(FILE_DIR, PathType::Bare);
        let bytes = object_store.read(&path).await.unwrap().to_bytes();
        let options = parquet::arrow::arrow_reader::ArrowReaderOptions::new()
            .with_page_index_policy(PageIndexPolicy::Required);
        let builder =
            ParquetRecordBatchReaderBuilder::try_new_with_options(bytes, options).unwrap();
        let parquet_meta = builder.metadata().clone();
        let schema = parquet_meta.file_metadata().schema_descr();
        let column = |name: &str| {
            (0..schema.num_columns())
                .find(|i| schema.column(*i).name() == name)
                .unwrap()
        };

        let field_index = &parquet_meta.column_index().unwrap()[0][column("field_0")];
        let parquet::file::page_index::column_index::ColumnIndexMetaData::BYTE_ARRAY(field_index) =
            field_index
        else {
            panic!("unexpected column index: {field_index:?}");
        };
        let mut pages = 0;
        for (min, max) in field_index
            .min_values_iter()
            .zip(field_index.max_values_iter())
        {
            assert!(min.unwrap().len() <= 64);
            assert!(max.unwrap().len() <= 64);
            pages += 1;
        }
        assert!(pages > 1, "values should span several pages");

        // Chunk statistics keep exact primary keys; pruning decodes them.
        let pk_stats = parquet_meta
            .row_group(0)
            .column(column(PRIMARY_KEY_COLUMN_NAME))
            .statistics()
            .unwrap();
        let pk = new_primary_key(&[&tag]);
        assert!(pk.len() > 64);
        assert_eq!(pk_stats.max_bytes_opt().unwrap(), pk.as_slice());
    }

    #[test]
    fn test_large_view_values_skip_statistics() {
        let metadata = build_test_binary_test_region_metadata();
        let large = "x".repeat(LARGE_VALUE_STATS_THRESHOLD);
        let columns: [ArrayRef; 2] = [
            Arc::new(arrow::array::StringViewArray::from_iter_values([
                "a", &large,
            ])),
            Arc::new(arrow::array::BinaryViewArray::from_iter_values([
                b"a".as_slice(),
                large.as_bytes(),
            ])),
        ];
        for array in columns {
            let schema = Schema::new(vec![Field::new("field_0", array.data_type().clone(), true)]);
            let batch = RecordBatch::try_new(Arc::new(schema), vec![array]).unwrap();
            assert_eq!(large_value_fields(&metadata, &batch), ["field_0"]);
        }
    }

    #[tokio::test]
    async fn test_large_field_values_skip_chunk_statistics() {
        let mut env = TestEnv::new().await;
        let object_store = env.init_object_store_manager();
        let handle = sst_file_handle(0, 1000);
        let file_path = FixedPathProvider {
            region_file_id: handle.file_id(),
        };
        let metadata = build_test_binary_test_region_metadata();
        let tag = "t".repeat(100);
        let values: Vec<Vec<u8>> = (0..8)
            .map(|i| format!("{i:08}").into_bytes().repeat(32 * 1024))
            .collect();
        let batch = new_record_batch_with_binary_values(&tag, &values);
        let mut metrics = Metrics::new(WriteType::Flush);
        let mut writer = ParquetWriter::new_with_object_store(
            object_store.clone(),
            metadata.clone(),
            IndexConfig::default(),
            NoopIndexBuilder,
            file_path,
            &mut metrics,
        )
        .await;
        let info = writer
            .write_all_flat_as_primary_key(
                new_flat_source_from_record_batches(vec![batch.slice(0, 0), batch]),
                None,
                &WriteOptions::default(),
            )
            .await
            .unwrap()
            .remove(0);
        let parquet_meta = info.file_metadata.unwrap();
        let schema = parquet_meta.file_metadata().schema_descr();
        let column = |name: &str| {
            (0..schema.num_columns())
                .find(|i| schema.column(*i).name() == name)
                .unwrap()
        };
        let row_group = parquet_meta.row_group(0);
        assert!(row_group.column(column("field_0")).statistics().is_none());
        // Primary keys keep exact statistics for pruning.
        let pk_stats = row_group
            .column(column(PRIMARY_KEY_COLUMN_NAME))
            .statistics()
            .unwrap();
        assert_eq!(
            pk_stats.max_bytes_opt().unwrap(),
            new_primary_key(&[&tag]).as_slice()
        );
    }

    async fn read_ahead_test_ranges(
        object_store: ObjectStore,
        value_bytes: usize,
        tracker: Option<QueryMemoryTracker>,
    ) -> smallvec::SmallVec<[file_range::FileRange; 2]> {
        use crate::read::range::FileRangeBuilder;

        let handle = sst_file_handle(0, 1000);
        let file_path = FixedPathProvider {
            region_file_id: handle.file_id(),
        };
        let mut seed = 1u64;
        let values = (0..256)
            .map(|_| {
                (0..value_bytes)
                    .map(|_| {
                        seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
                        (seed >> 56) as u8
                    })
                    .collect::<Vec<_>>()
            })
            .collect::<Vec<_>>();
        let batch = new_record_batch_with_binary_values("a", &values);
        let mut metrics = Metrics::new(WriteType::Flush);
        let mut writer = ParquetWriter::new_with_object_store(
            object_store.clone(),
            build_test_binary_test_region_metadata(),
            IndexConfig::default(),
            NoopIndexBuilder,
            file_path,
            &mut metrics,
        )
        .await;
        writer
            .write_all_flat_as_primary_key(
                new_flat_source_from_record_batches(vec![batch]),
                None,
                &WriteOptions {
                    row_group_size: 64,
                    ..Default::default()
                },
            )
            .await
            .unwrap();

        // No page cache: the reader gets the bytes read ahead only by handoff.
        let (context, selection) =
            ParquetReaderBuilder::new(FILE_DIR.to_string(), PathType::Bare, handle, object_store)
                .memory_tracker(tracker)
                .cache(CacheStrategy::Disabled)
                .build_reader_input(&mut ReaderMetrics::default())
                .await
                .unwrap()
                .unwrap();
        let mut ranges = smallvec::SmallVec::new();
        FileRangeBuilder::new(Arc::new(context), selection).build_ranges(-1, &mut ranges);
        ranges
    }

    #[tokio::test]
    async fn test_read_ahead_hands_the_reader_its_first_fetch() {
        use crate::read::read_ahead::ReadAhead;
        use crate::sst::parquet::file_range::FileRange;
        use crate::sst::parquet::row_group::ParquetFetchMetrics;

        // Counts storage reads independently of the fetch metrics under test.
        let reads = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counter = reads.clone();
        let layer = object_store::layers::mock::MockLayerBuilder::default()
            .reader_factory(Arc::new(move |_, _, inner| {
                counter.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                inner
            }))
            .build()
            .unwrap();
        let mut env = TestEnv::new().await.with_mock_layer(layer);
        let object_store = env.init_object_store_manager();
        let ranges = read_ahead_test_ranges(object_store, 2048, None).await;
        assert_eq!(ranges.len(), 4);

        // A new read-ahead keeps one row group ahead, so a scan that stops early
        // wastes at most one row group.
        let mut read_ahead = ReadAhead::default();
        assert!(read_ahead.try_read(2, &ranges[2]));
        assert!(!read_ahead.try_read(3, &ranges[3]));

        // The row group read ahead reads nothing more from storage; the others do.
        // The read ahead still shows in the metrics of the reader that uses it.
        async fn read(
            range: &FileRange,
            prefetched: Option<crate::sst::parquet::push_decoder::PrefetchedRanges>,
            reads: &std::sync::atomic::AtomicUsize,
        ) -> (Vec<RecordBatch>, usize, usize) {
            if let Some(prefetched) = &prefetched {
                prefetched.clone().load().await;
            }
            let reads_before = reads.load(std::sync::atomic::Ordering::Relaxed);
            let fetch_metrics = ParquetFetchMetrics::default();
            let mut reader = range
                .flat_reader_with_prefetched(None, Some(&fetch_metrics), prefetched)
                .await
                .unwrap()
                .unwrap();
            let mut batches = Vec::new();
            while let Some(batch) = reader.next_batch().await.unwrap() {
                batches.push(batch);
            }
            let store_pages = fetch_metrics.data.lock().unwrap().pages_to_fetch_store;
            let reads = reads.load(std::sync::atomic::Ordering::Relaxed) - reads_before;
            (batches, reads, store_pages)
        }
        for (i, range) in ranges.iter().enumerate() {
            let prefetched = if i == 2 { read_ahead.take(2) } else { None };
            let (_, storage_reads, store_pages) = read(range, prefetched, &reads).await;
            assert_eq!(storage_reads == 0, i == 2, "row group {i}");
            assert!(store_pages > 0, "row group {i}");
        }

        // Bytes read ahead for another row group are not used.
        let mut read_ahead = ReadAhead::default();
        assert!(read_ahead.try_read(2, &ranges[2]));
        let (batches, storage_reads, _) = read(&ranges[3], read_ahead.take(2), &reads).await;
        assert!(storage_reads > 0);
        assert_eq!(batches, read(&ranges[3], None, &reads).await.0);
    }

    #[tokio::test]
    async fn test_read_ahead_uses_its_own_memory_share() {
        use crate::read::read_ahead::ReadAhead;

        let mut env = TestEnv::new().await;
        let store = env.init_object_store_manager();
        let tracker = QueryMemoryTracker::builder(4 * 1024 * 1024)
            .optional_percent(50)
            .build();
        let ranges = read_ahead_test_ranges(store, 2048, Some(tracker.clone())).await;

        // Required work holding its whole share doesn't stop reading ahead.
        let required = tracker.reserve(tracker.limit()).unwrap();
        let mut read_ahead = ReadAhead::default();
        assert!(read_ahead.try_read(1, &ranges[1]));
        let charged = tracker.optional_current();
        assert!(charged > 0);
        drop(required);

        // A finished read handed to its reader stays charged to the window until the
        // reader drops it; then its memory is released.
        let read = read_ahead.take(1).unwrap();
        read.clone().load().await;
        assert!(read_ahead.live_bytes() >= read.len());
        drop(read);
        drop(read_ahead);
        assert_eq!(tracker.optional_current(), 0);

        // A used-up share declines the read.
        let optional = tracker
            .try_reserve_optional(2 * 1024 * 1024 - charged / 2)
            .unwrap();
        assert!(!ReadAhead::default().try_read(2, &ranges[2]));
        drop(optional);
    }

    #[tokio::test]
    async fn test_dictionary_encoded_values_keep_file_meta_size_and_record_decoded_size() {
        let mut env = TestEnv::new().await;
        let object_store = env.init_object_store_manager();
        let handle = sst_file_handle(0, 1000);
        let file_path = FixedPathProvider {
            region_file_id: handle.file_id(),
        };
        let metadata = build_test_binary_test_region_metadata();
        // 2048 copies of one 64 KiB value decode to 128 MiB but dictionary-encode to one value.
        let values = vec![vec![7u8; 64 * 1024]; 2048];
        let batch = new_record_batch_with_binary_values("a", &values);
        let sst_path = file_path.build_sst_file_path(handle.file_id());
        let mut metrics = Metrics::new(WriteType::Flush);
        let mut writer = ParquetWriter::new_with_object_store(
            object_store.clone(),
            metadata,
            IndexConfig::default(),
            NoopIndexBuilder,
            file_path,
            &mut metrics,
        )
        .await;
        let info = writer
            .write_all_flat_as_primary_key(
                new_flat_source_from_record_batches(vec![batch]),
                None,
                &WriteOptions::default(),
            )
            .await
            .unwrap()
            .remove(0);
        let parquet_meta = info.file_metadata.as_ref().unwrap();
        let schema = parquet_meta.file_metadata().schema_descr();
        let field = (0..schema.num_columns())
            .find(|i| schema.column(*i).name() == "field_0")
            .unwrap();
        assert!(parquet_meta.row_group(0).column(field).uncompressed_size() < 1024 * 1024);
        let footer = MetadataLoader::new(object_store, &sst_path, info.file_size)
            .load(&mut Default::default())
            .await
            .unwrap();
        // Verifiers of compaction outputs, including older versions, sum the column chunk sizes
        // of the stored footer and require the file metadata to match.
        let column_chunk_sum = footer
            .row_groups()
            .iter()
            .map(|rg| {
                rg.columns()
                    .iter()
                    .map(|c| c.uncompressed_size() as u64)
                    .sum::<u64>()
            })
            .max()
            .unwrap();
        assert_eq!(column_chunk_sum, info.max_row_group_uncompressed_size);
        // Row group sizing reads the decoded size from the footer, and compaction admission from
        // the file metadata.
        assert!(max_row_group_decoded_size(&footer) >= 2048 * 64 * 1024);
        assert_eq!(
            max_row_group_decoded_size(&footer),
            info.max_row_group_decoded_size
        );
        // Readers size batches by the decoded 64 KiB values, not the dictionary-encoded size.
        assert_eq!(
            1024,
            estimate_batch_size(widest_row_group_statistic(&footer))
        );
    }

    #[tokio::test]
    async fn test_row_group_statistics_follow_a_short_wide_tail_row_group() {
        let mut env = TestEnv::new().await;
        let object_store = env.init_object_store_manager();
        let handle = sst_file_handle(0, 1000);
        let file_path = FixedPathProvider {
            region_file_id: handle.file_id(),
        };
        let metadata = build_test_binary_test_region_metadata();
        // Nine row groups of short values, then a two-row tail of repeated 64 KiB values that
        // dictionary-encode to a single value.
        let short = new_record_batch_with_binary_values("a", &vec![b"short".to_vec(); 72]);
        let wide = new_record_batch_with_binary_values("a", &vec![vec![7u8; 64 * 1024]; 2]);
        let ts_index = time_index_column_index(wide.num_columns());
        let mut columns = wide.columns().to_vec();
        columns[ts_index] = Arc::new(TimestampMillisecondArray::from_iter_values(72..74));
        let wide = RecordBatch::try_new(wide.schema(), columns).unwrap();
        let mut metrics = Metrics::new(WriteType::Flush);
        let mut writer = ParquetWriter::new_with_object_store(
            object_store,
            metadata,
            IndexConfig::default(),
            NoopIndexBuilder,
            file_path,
            &mut metrics,
        )
        .await;
        let info = writer
            .write_all_flat_as_primary_key(
                new_flat_source_from_record_batches(vec![short, wide]),
                None,
                &WriteOptions {
                    row_group_size: 8,
                    ..Default::default()
                },
            )
            .await
            .unwrap()
            .remove(0);
        assert_eq!(10, info.num_row_groups);
        // The tail holds 64 KiB rows although the full row groups have eight rows.
        let footer = info.file_metadata.as_ref().unwrap();
        assert_eq!(
            1024,
            estimate_batch_size(widest_row_group_statistic(footer))
        );
    }

    #[tokio::test]
    async fn test_decoded_size_without_value_bytes_keys_uses_size_statistics() {
        let mut env = TestEnv::new().await;
        let object_store = env.init_object_store_manager();
        let handle = sst_file_handle(0, 1000);
        let file_path = FixedPathProvider {
            region_file_id: handle.file_id(),
        };
        let metadata = build_test_binary_test_region_metadata();
        // 256 copies of one 32 KiB value decode to 8 MiB but dictionary-encode to one value. They
        // stay below LARGE_VALUE_STATS_THRESHOLD, so the column keeps its size statistics like
        // the files written before the footer keys existed. The long tag gives the primary key,
        // which readers decode as a dictionary, size statistics as well.
        let tag = "t".repeat(1024);
        let values = vec![vec![7u8; 32 * 1024]; 256];
        let batch = new_record_batch_with_binary_values(&tag, &values);
        let mut metrics = Metrics::new(WriteType::Flush);
        let mut writer = ParquetWriter::new_with_object_store(
            object_store,
            metadata,
            IndexConfig::default(),
            NoopIndexBuilder,
            file_path,
            &mut metrics,
        )
        .await;
        let info = writer
            .write_all_flat_as_primary_key(
                new_flat_source_from_record_batches(vec![batch]),
                None,
                &WriteOptions::default(),
            )
            .await
            .unwrap()
            .remove(0);
        let footer = info.file_metadata.as_ref().unwrap();
        let file = footer.file_metadata();
        let key_value_metadata: Vec<_> = file
            .key_value_metadata()
            .unwrap()
            .iter()
            .filter(|kv| {
                kv.key != MAX_ROW_GROUP_VALUE_BYTES_KEY && kv.key != MAX_ROW_VALUE_WIDTH_KEY
            })
            .cloned()
            .collect();
        assert_eq!(
            file.key_value_metadata().unwrap().len(),
            key_value_metadata.len() + 2
        );
        let with_key_value_metadata = |key_value_metadata| {
            ParquetMetaData::new(
                FileMetaData::new(
                    file.version(),
                    file.num_rows(),
                    file.created_by().map(str::to_string),
                    Some(key_value_metadata),
                    file.schema_descr_ptr(),
                    file.column_orders().cloned(),
                ),
                footer.row_groups().to_vec(),
            )
        };
        let mut malformed_key_value_metadata = key_value_metadata.clone();
        for key in [MAX_ROW_GROUP_VALUE_BYTES_KEY, MAX_ROW_VALUE_WIDTH_KEY] {
            malformed_key_value_metadata.push(KeyValue::new(key.to_string(), String::new()));
        }
        let legacy = with_key_value_metadata(key_value_metadata);
        let malformed = with_key_value_metadata(malformed_key_value_metadata);

        assert!(max_row_group_uncompressed_size(&legacy) < 1024 * 1024);
        assert_eq!(256 * 32 * 1024, max_row_group_decoded_size(&legacy));
        assert_eq!(
            max_row_group_decoded_size(footer),
            max_row_group_decoded_size(&legacy)
        );
        assert_eq!(
            2048,
            estimate_batch_size(widest_row_group_statistic(&legacy))
        );
        // Keys without a parseable value fall back like absent ones.
        assert_eq!(
            max_row_group_decoded_size(&legacy),
            max_row_group_decoded_size(&malformed)
        );
        assert_eq!(
            max_row_value_width(&legacy),
            max_row_value_width(&malformed)
        );
    }

    #[test]
    fn test_size_statistics_fallback_counts_only_top_level_var_len_columns() {
        // Like the footer keys, the fallback skips dictionary columns, which readers decode as
        // dictionaries, and leaves nested in a struct, such as JSON2 columns.
        let rows = 256;
        let value = vec![7u8; 32 * 1024];
        let text = "s".repeat(32 * 1024);
        let binary: ArrayRef = Arc::new(BinaryArray::from_iter_values(
            (0..rows).map(|_| value.as_slice()),
        ));
        let dictionary: ArrayRef = Arc::new(DictionaryArray::<UInt32Type>::new(
            UInt32Array::from(vec![0; rows]),
            Arc::new(BinaryArray::from_iter_values([value.as_slice()])),
        ));
        let nested: ArrayRef = Arc::new(StructArray::from(vec![(
            Arc::new(Field::new("s", DataType::Utf8, false)),
            Arc::new(StringArray::from_iter_values(
                (0..rows).map(|_| text.as_str()),
            )) as ArrayRef,
        )]));
        let batch = RecordBatch::try_from_iter([
            ("binary", binary),
            ("dictionary", dictionary),
            ("nested", nested),
        ])
        .unwrap();
        let mut writer = ArrowWriter::try_new(Vec::new(), batch.schema(), None).unwrap();
        writer.write(&batch).unwrap();
        let footer = ParquetMetaDataReader::new()
            .parse_and_finish(&Bytes::from(writer.into_inner().unwrap()))
            .unwrap();

        assert!(max_row_group_uncompressed_size(&footer) < 1024 * 1024);
        assert_eq!(256 * 32 * 1024, max_row_group_decoded_size(&footer));
        assert_eq!(
            2048,
            estimate_batch_size(widest_row_group_statistic(&footer))
        );
    }

    #[test]
    fn test_row_group_size_for_uses_average_width() {
        // 64 rows of 4 MiB fill two 128 MiB row groups.
        assert_eq!(32, row_group_size_for(64, 256 << 20, 102_400));
        // A few wide rows next to many narrow ones must not shrink the row groups.
        assert_eq!(
            102_400,
            row_group_size_for((10 << 20) + 2, (10 << 20) * 100 + (100 << 20), 102_400)
        );
        assert_eq!(102_400, row_group_size_for(0, 0, 102_400));
    }

    #[rstest::rstest]
    #[tokio::test]
    async fn test_write_multiple_files(#[values(1024, 4096)] write_buffer_size: usize) {
        common_telemetry::init_default_ut_logging();
        // create test env
        let mut env = TestEnv::new().await;
        let chunks = WriteChunkRecorder::default();
        let object_store = env.init_object_store_manager().layer(chunks.layer());
        let metadata = Arc::new(sst_region_metadata());
        let batches = vec![
            new_record_batch_by_range(&["a", "a"], 0, 1000),
            new_record_batch_by_range(&["b", "b"], 0, 1000),
            new_record_batch_by_range(&["c", "c"], 0, 1000),
            new_record_batch_by_range(&["d", "d"], 100, 200),
            new_record_batch_by_range(&["d", "d"], 200, 300),
            new_record_batch_by_range(&["d", "d"], 300, 1000),
            new_record_batch_by_range(&["e", "e"], 0, 100),
        ];
        let total_rows: usize = batches.iter().map(|batch| batch.num_rows()).sum();

        let source = new_flat_source_from_record_batches(batches);
        let write_opts = WriteOptions {
            write_buffer_size: ReadableSize(write_buffer_size as u64),
            row_group_size: 50,
            max_file_size: Some(1024 * 16),
            ..Default::default()
        };

        let path_provider = RegionFilePathFactory {
            table_dir: "test".to_string(),
            path_type: PathType::Bare,
        };
        let mut metrics = Metrics::new(WriteType::Flush);
        let mut writer = ParquetWriter::new_with_object_store(
            object_store.clone(),
            metadata.clone(),
            IndexConfig::default(),
            NoopIndexBuilder,
            path_provider.clone(),
            &mut metrics,
        )
        .await;

        let files = writer
            .write_all_flat_as_primary_key(source, None, &write_opts)
            .await
            .unwrap();
        assert_eq!(2, files.len());

        // The configured buffer size must reach every writer, including split files.
        assert_eq!(files.len(), chunks.num_files());

        let mut rows_read = 0;
        for f in &files {
            assert!(f.file_size > write_buffer_size as u64);
            chunks.assert_chunks(
                &path_provider
                    .build_sst_file_path(RegionFileId::new(metadata.region_id, f.file_id)),
                write_buffer_size,
                f.file_size as usize,
            );
            let file_handle = sst_file_handle_with_file_id(
                f.file_id,
                f.time_range.0.value(),
                f.time_range.1.value(),
            );
            let builder = ParquetReaderBuilder::new(
                "test".to_string(),
                PathType::Bare,
                file_handle,
                object_store.clone(),
            );
            let mut reader = builder.build().await.unwrap().unwrap();
            while let Some(batch) = reader.next_record_batch().await.unwrap() {
                rows_read += batch.num_rows();
            }
        }
        assert_eq!(total_rows, rows_read);
    }

    #[tokio::test]
    async fn test_split_file_at_series_boundary_inside_batch() {
        let mut env = TestEnv::new().await;
        let object_store = env.init_object_store_manager();
        let metadata = Arc::new(sst_region_metadata());
        let first_batch_rows = (0..1000).map(|ts| ("a", "a", ts)).collect::<Vec<_>>();
        let second_batch_rows = (0..1000).map(|ts| ("b", "b", ts)).collect::<Vec<_>>();
        let mut third_batch_rows = (1000..2000).map(|ts| ("b", "b", ts)).collect::<Vec<_>>();
        third_batch_rows.extend((0..1000).map(|ts| ("c", "c", ts)));
        let batches = vec![
            new_record_batch_from_rows(&first_batch_rows),
            new_record_batch_from_rows(&second_batch_rows),
            new_record_batch_from_rows(&third_batch_rows),
        ];
        let total_rows = batches.iter().map(RecordBatch::num_rows).sum::<usize>();
        let source = new_flat_source_from_record_batches(batches);
        let write_opts = WriteOptions {
            row_group_size: 50,
            max_file_size: Some(1),
            ..Default::default()
        };
        let path_provider = RegionFilePathFactory {
            table_dir: "test_series_boundary".to_string(),
            path_type: PathType::Bare,
        };
        let mut metrics = Metrics::new(WriteType::Compaction);
        let mut writer = ParquetWriter::new_with_object_store(
            object_store,
            metadata.clone(),
            IndexConfig::default(),
            NoopIndexBuilder,
            path_provider,
            &mut metrics,
        )
        .await;

        let files = writer
            .write_all_flat(source, None, &write_opts)
            .await
            .unwrap();

        assert!(files.len() > 1);
        assert_eq!(
            total_rows,
            files.iter().map(|file| file.num_rows).sum::<usize>()
        );
        let primary_key_ranges = files
            .iter()
            .map(|file| {
                extract_primary_key_range(file.file_metadata.as_ref().unwrap(), metadata.as_ref())
                    .unwrap()
            })
            .collect::<Vec<_>>();
        assert!(
            primary_key_ranges
                .windows(2)
                .all(|ranges| ranges[0].1 < ranges[1].0)
        );
    }

    #[tokio::test]
    async fn test_oversized_single_series_stays_in_one_file() {
        let mut env = TestEnv::new().await;
        let object_store = env.init_object_store_manager();
        let metadata = Arc::new(sst_region_metadata());
        let first_batch_rows = (0..1000).map(|ts| ("a", "a", ts)).collect::<Vec<_>>();
        let second_batch_rows = (1000..2000).map(|ts| ("a", "a", ts)).collect::<Vec<_>>();
        let third_batch_rows = (2000..3000).map(|ts| ("a", "a", ts)).collect::<Vec<_>>();
        let batches = vec![
            new_record_batch_from_rows(&first_batch_rows),
            new_record_batch_from_rows(&second_batch_rows),
            new_record_batch_from_rows(&third_batch_rows),
        ];
        let total_rows = batches.iter().map(RecordBatch::num_rows).sum::<usize>();
        let source = new_flat_source_from_record_batches(batches);
        let write_opts = WriteOptions {
            row_group_size: 50,
            max_file_size: Some(1),
            ..Default::default()
        };
        let path_provider = RegionFilePathFactory {
            table_dir: "test_oversized_series".to_string(),
            path_type: PathType::Bare,
        };
        let mut metrics = Metrics::new(WriteType::Compaction);
        let mut writer = ParquetWriter::new_with_object_store(
            object_store,
            metadata,
            IndexConfig::default(),
            NoopIndexBuilder,
            path_provider,
            &mut metrics,
        )
        .await;

        let files = writer
            .write_all_flat_as_primary_key(source, None, &write_opts)
            .await
            .unwrap();

        assert_eq!(1, files.len());
        assert_eq!(total_rows, files[0].num_rows);
        assert!(files[0].file_size > write_opts.max_file_size.unwrap() as u64);
    }

    #[tokio::test]
    async fn test_write_multiple_files_without_primary_key() {
        let mut env = TestEnv::new().await;
        let object_store = env.init_object_store_manager();
        let metadata = Arc::new(sst_region_metadata_without_primary_key());
        let batch_rows = 1000;
        let batches = vec![
            new_record_batch_without_primary_key(0, batch_rows),
            new_record_batch_without_primary_key(batch_rows, 2 * batch_rows),
            new_record_batch_without_primary_key(2 * batch_rows, 3 * batch_rows),
        ];
        let total_rows = batches.iter().map(RecordBatch::num_rows).sum::<usize>();
        let source = new_flat_source_from_record_batches(batches);
        let write_opts = WriteOptions {
            row_group_size: 50,
            max_file_size: Some(1),
            ..Default::default()
        };
        let path_provider = RegionFilePathFactory {
            table_dir: "test_no_primary_key".to_string(),
            path_type: PathType::Bare,
        };
        let mut metrics = Metrics::new(WriteType::Compaction);
        let mut writer = ParquetWriter::new_with_object_store(
            object_store,
            metadata,
            IndexConfig::default(),
            NoopIndexBuilder,
            path_provider,
            &mut metrics,
        )
        .await;

        let files = writer
            .write_all_flat(source, None, &write_opts)
            .await
            .unwrap();

        // Regions without a primary key keep splitting at batch boundaries:
        // the limit produces multiple files and no batch is sliced.
        assert!(files.len() > 1);
        assert!(files.iter().all(|file| file.num_rows % batch_rows == 0));
        assert_eq!(
            total_rows,
            files.iter().map(|file| file.num_rows).sum::<usize>()
        );
    }

    async fn assert_inverted_and_bloom_artifacts(
        manager: &crate::sst::index::puffin_manager::SstPuffinManager,
        region_id: RegionId,
        info: &SstInfo,
    ) {
        use crate::sst::file::{IndexType, RegionFileId, RegionIndexId};
        use index::bloom_filter::reader::{BloomFilterReader, BloomFilterReaderImpl};
        use index::inverted_index::format::reader::{InvertedIndexBlobReader, InvertedIndexReader};
        use puffin::puffin_manager::{PuffinManager, PuffinReader};

        let targets = |kind| {
            info.index_metadata
                .entries
                .iter()
                .filter(|entry| entry.kind.index_type() == kind)
                .map(|entry| entry.target.clone())
                .collect::<Vec<_>>()
        };
        assert_eq!(
            targets(IndexType::InvertedIndex),
            vec![IndexTarget::ColumnId(0)]
        );
        assert_eq!(
            targets(IndexType::BloomFilterIndex),
            vec![IndexTarget::ColumnId(1)]
        );
        let reader = manager
            .reader(&RegionIndexId::new(
                RegionFileId::new(region_id, info.file_id),
                info.index_metadata.version,
            ))
            .await
            .unwrap();
        let blob = reader.blob("greptime-inverted-index-v1").await.unwrap();
        assert!(blob.metadata().length > 0);
        let inverted = InvertedIndexBlobReader::new(blob.reader().await.unwrap());
        let metadata = inverted.metadata(None).await.unwrap();
        assert_eq!(metadata.total_row_count, 200);
        assert_eq!(
            metadata.metas.keys().cloned().collect::<Vec<_>>(),
            vec!["0".to_string()]
        );
        let blob = reader.blob("greptime-bloom-filter-v1-1").await.unwrap();
        assert!(blob.metadata().length > 0);
        let bloom = BloomFilterReaderImpl::new(blob.reader().await.unwrap());
        assert_eq!(bloom.metadata(None).await.unwrap().row_count, 200);
    }

    #[tokio::test]
    async fn test_write_read_with_index() {
        let mut env = TestEnv::new().await;
        let object_store = env.init_object_store_manager();
        let file_path = RegionFilePathFactory::new(FILE_DIR.to_string(), PathType::Bare);
        let metadata = Arc::new(sst_region_metadata());
        let row_group_size = 50;

        let source = new_flat_source_from_record_batches(vec![
            new_record_batch_by_range(&["a", "d"], 0, 20),
            new_record_batch_by_range(&["b", "d"], 0, 20),
            new_record_batch_by_range(&["c", "d"], 0, 20),
            new_record_batch_by_range(&["c", "f"], 0, 40),
            new_record_batch_by_range(&["c", "h"], 100, 200),
        ]);
        // Use a small row group size for test.
        let write_opts = WriteOptions {
            row_group_size,
            ..Default::default()
        };

        let puffin_manager = env
            .get_puffin_manager()
            .build(object_store.clone(), file_path.clone());
        let intermediate_manager = env.get_intermediate_manager();

        let indexer_builder = IndexerBuilderImpl {
            index_build_inputs: None,
            build_type: IndexBuildType::Flush,
            metadata: metadata.clone(),
            puffin_manager,
            write_cache_enabled: false,
            intermediate_manager,
            index_options: IndexOptions {
                inverted_index: InvertedIndexOptions {
                    segment_row_count: 1,
                    ..Default::default()
                },
            },
            registry: Arc::new(crate::sst::index::registry::IndexRegistry::new(
                Default::default(),
                Default::default(),
                Default::default(),
            )),
        };

        let mut metrics = Metrics::new(WriteType::Flush);
        let mut writer = ParquetWriter::new_with_object_store(
            object_store.clone(),
            metadata.clone(),
            IndexConfig::default(),
            indexer_builder,
            file_path.clone(),
            &mut metrics,
        )
        .await;

        let info = writer
            .write_all_flat_as_primary_key(source, None, &write_opts)
            .await
            .unwrap()
            .remove(0);
        assert_eq!(200, info.num_rows);
        assert!(info.file_size > 0);
        assert!(info.index_metadata.file_size > 0);

        assert_inverted_and_bloom_artifacts(
            &env.get_puffin_manager()
                .build(object_store.clone(), file_path.clone()),
            metadata.region_id,
            &info,
        )
        .await;

        assert_eq!(
            (
                Timestamp::new_millisecond(0),
                Timestamp::new_millisecond(199)
            ),
            info.time_range
        );

        let handle = FileHandle::new(
            FileMeta {
                region_id: metadata.region_id,
                file_id: info.file_id,
                time_range: info.time_range,
                level: 0,
                file_size: info.file_size,
                max_row_group_uncompressed_size: info.max_row_group_uncompressed_size,
                available_indexes: info.index_metadata.build_available_indexes(),
                indexes: info.index_metadata.build_indexes().unwrap(),
                index_file_size: info.index_metadata.file_size,
                index_version: 0,
                num_row_groups: info.num_row_groups,
                num_rows: info.num_rows as u64,
                sequence: None,
                partition_expr: match &metadata.partition_expr {
                    Some(json_str) => partition::expr::PartitionExpr::from_json_str(json_str)
                        .expect("partition expression should be valid JSON")
                        .map(Into::into),
                    None => None,
                },
                num_series: 0,
                ..Default::default()
            },
            Arc::new(NoopFilePurger),
        );

        let cache = Arc::new(
            CacheManager::builder()
                .index_result_cache_size(1024 * 1024)
                .index_metadata_size(1024 * 1024)
                .index_content_page_size(1024 * 1024)
                .index_content_size(1024 * 1024)
                .puffin_metadata_size(1024 * 1024)
                .build(),
        );
        let index_result_cache = cache.index_result_cache().unwrap();

        let build_inverted_index_applier = |exprs: &[Expr]| {
            InvertedIndexApplierBuilder::new(
                FILE_DIR.to_string(),
                PathType::Bare,
                object_store.clone(),
                &metadata,
                HashSet::from_iter([0]),
                env.get_puffin_manager(),
            )
            .with_puffin_metadata_cache(cache.puffin_metadata_cache().cloned())
            .with_inverted_index_cache(cache.inverted_index_cache().cloned())
            .build(exprs)
            .unwrap()
            .map(Arc::new)
        };

        let build_bloom_filter_applier = |exprs: &[Expr]| {
            BloomFilterIndexApplierBuilder::new(
                FILE_DIR.to_string(),
                PathType::Bare,
                object_store.clone(),
                &metadata,
                env.get_puffin_manager(),
            )
            .with_puffin_metadata_cache(cache.puffin_metadata_cache().cloned())
            .with_bloom_filter_index_cache(cache.bloom_filter_index_cache().cloned())
            .build(exprs)
            .unwrap()
            .map(Arc::new)
        };

        // Data: ts tag_0 tag_1
        // Data: 0-20 [a, d]
        //       0-20 [b, d]
        //       0-20 [c, d]
        //       0-40 [c, f]
        //    100-200 [c, h]
        //
        // Pred: tag_0 = "b"
        //
        // Row groups & rows pruning:
        //
        // Row Groups:
        // - min-max: filter out row groups 1..=3
        //
        // Rows:
        // - inverted index: hit row group 0, hit 20 rows
        let preds = vec![col("tag_0").eq(lit("b"))];
        let inverted_index_applier = build_inverted_index_applier(&preds);
        let bloom_filter_applier = build_bloom_filter_applier(&preds);

        let builder = ParquetReaderBuilder::new(
            FILE_DIR.to_string(),
            PathType::Bare,
            handle.clone(),
            object_store.clone(),
        )
        .predicate(Some(Predicate::new(preds)))
        .inverted_index_appliers([inverted_index_applier.clone(), None])
        .bloom_filter_index_appliers([bloom_filter_applier.clone(), None])
        .cache(CacheStrategy::EnableAll(cache.clone()));

        let mut metrics = ReaderMetrics::default();
        let (context, selection) = builder
            .build_reader_input(&mut metrics)
            .await
            .unwrap()
            .unwrap();
        let mut reader = ParquetReader::new(Arc::new(context), selection)
            .await
            .unwrap();
        check_record_batch_reader_result(
            &mut reader,
            &[new_record_batch_by_range(&["b", "d"], 0, 20)],
        )
        .await;

        assert_eq!(metrics.filter_metrics.rg_total, 4);
        assert_eq!(metrics.filter_metrics.rg_minmax_filtered, 3);
        assert_eq!(metrics.filter_metrics.rg_inverted_filtered, 0);
        assert_eq!(metrics.filter_metrics.rows_inverted_filtered, 30);
        let plan = inverted_index_applier
            .as_ref()
            .unwrap()
            .plan_for_sst(&metadata)
            .unwrap()
            .unwrap();
        let cached = index_result_cache
            .get(&plan.predicate_key, handle.file_id().file_id())
            .await
            .unwrap();
        // inverted index will search all row groups
        assert!(cached.contains_row_group(0));
        assert!(cached.contains_row_group(1));
        assert!(cached.contains_row_group(2));
        assert!(cached.contains_row_group(3));

        // Data: ts tag_0 tag_1
        // Data: 0-20 [a, d]
        //       0-20 [b, d]
        //       0-20 [c, d]
        //       0-40 [c, f]
        //    100-200 [c, h]
        //
        // Pred: 50 <= ts && ts < 200 && tag_1 = "d"
        //
        // Row groups & rows pruning:
        //
        // Row Groups:
        // - min-max: filter out row groups 0..=1
        // - bloom filter: filter out row groups 2..=3
        let preds = vec![
            col("ts").gt_eq(lit(ScalarValue::TimestampMillisecond(Some(50), None))),
            col("ts").lt(lit(ScalarValue::TimestampMillisecond(Some(200), None))),
            col("tag_1").eq(lit("d")),
        ];
        let inverted_index_applier = build_inverted_index_applier(&preds);
        let bloom_filter_applier = build_bloom_filter_applier(&preds);

        let builder = ParquetReaderBuilder::new(
            FILE_DIR.to_string(),
            PathType::Bare,
            handle.clone(),
            object_store.clone(),
        )
        .predicate(Some(Predicate::new(preds)))
        .inverted_index_appliers([inverted_index_applier.clone(), None])
        .bloom_filter_index_appliers([bloom_filter_applier.clone(), None])
        .cache(CacheStrategy::EnableAll(cache.clone()));

        let mut metrics = ReaderMetrics::default();
        let read_input = builder.build_reader_input(&mut metrics).await.unwrap();
        assert!(read_input.is_none());

        assert_eq!(metrics.filter_metrics.rg_total, 4);
        assert_eq!(metrics.filter_metrics.rg_minmax_filtered, 2);
        assert_eq!(metrics.filter_metrics.rg_bloom_filtered, 2);
        assert_eq!(metrics.filter_metrics.rows_bloom_filtered, 100);
        let bloom_predicates = bloom_filter_applier
            .as_ref()
            .unwrap()
            .compatible_predicate_for_sst(&metadata)
            .unwrap();
        let bloom_predicate_key = PredicateKey::new_bloom(bloom_predicates);
        let cached = index_result_cache
            .get(&bloom_predicate_key, handle.file_id().file_id())
            .await
            .unwrap();
        assert!(cached.contains_row_group(2));
        assert!(cached.contains_row_group(3));
        assert!(!cached.contains_row_group(0));
        assert!(!cached.contains_row_group(1));

        // Remove the pred of `ts`, continue to use the pred of `tag_1`
        // to test if cache works.

        // Data: ts tag_0 tag_1
        // Data: 0-20 [a, d]
        //       0-20 [b, d]
        //       0-20 [c, d]
        //       0-40 [c, f]
        //    100-200 [c, h]
        //
        // Pred: tag_1 = "d"
        //
        // Row groups & rows pruning:
        //
        // Row Groups:
        // - bloom filter: filter out row groups 2..=3
        //
        // Rows:
        // - bloom filter: hit row group 0, hit 50 rows
        //                 hit row group 1, hit 10 rows
        let preds = vec![col("tag_1").eq(lit("d"))];
        let inverted_index_applier = build_inverted_index_applier(&preds);
        let bloom_filter_applier = build_bloom_filter_applier(&preds);

        let builder = ParquetReaderBuilder::new(
            FILE_DIR.to_string(),
            PathType::Bare,
            handle.clone(),
            object_store.clone(),
        )
        .predicate(Some(Predicate::new(preds)))
        .inverted_index_appliers([inverted_index_applier.clone(), None])
        .bloom_filter_index_appliers([bloom_filter_applier.clone(), None])
        .cache(CacheStrategy::EnableAll(cache.clone()));

        let mut metrics = ReaderMetrics::default();
        let (context, selection) = builder
            .build_reader_input(&mut metrics)
            .await
            .unwrap()
            .unwrap();
        let mut reader = ParquetReader::new(Arc::new(context), selection)
            .await
            .unwrap();
        check_record_batch_reader_result(
            &mut reader,
            &[
                new_record_batch_by_range(&["a", "d"], 0, 20),
                new_record_batch_by_range(&["b", "d"], 0, 20),
                new_record_batch_by_range(&["c", "d"], 0, 10),
                new_record_batch_by_range(&["c", "d"], 10, 20),
            ],
        )
        .await;

        assert_eq!(metrics.filter_metrics.rg_total, 4);
        assert_eq!(metrics.filter_metrics.rg_minmax_filtered, 0);
        assert_eq!(metrics.filter_metrics.rg_bloom_filtered, 2);
        assert_eq!(metrics.filter_metrics.rows_bloom_filtered, 140);
        let bloom_predicates = bloom_filter_applier
            .as_ref()
            .unwrap()
            .compatible_predicate_for_sst(&metadata)
            .unwrap();
        let bloom_predicate_key = PredicateKey::new_bloom(bloom_predicates);
        let cached = index_result_cache
            .get(&bloom_predicate_key, handle.file_id().file_id())
            .await
            .unwrap();
        assert!(cached.contains_row_group(0));
        assert!(cached.contains_row_group(1));
        assert!(cached.contains_row_group(2));
        assert!(cached.contains_row_group(3));
    }

    fn new_record_batch_with_binary(tags: &[&str], start: usize, end: usize) -> RecordBatch {
        assert!(end >= start);
        let metadata = build_test_binary_test_region_metadata();
        let flat_schema = to_flat_sst_arrow_schema(&metadata, &FlatSchemaOptions::default());

        let num_rows = end - start;
        let mut columns = Vec::new();

        let mut tag_0_builder = StringDictionaryBuilder::<UInt32Type>::new();
        for _ in 0..num_rows {
            tag_0_builder.append_value(tags[0]);
        }
        columns.push(Arc::new(tag_0_builder.finish()) as ArrayRef);

        let values = (0..num_rows)
            .map(|_| "some data".as_bytes())
            .collect::<Vec<_>>();
        columns.push(
            Arc::new(datatypes::arrow::array::BinaryArray::from_iter_values(
                values,
            )) as ArrayRef,
        );

        let timestamps: Vec<i64> = (start..end).map(|v| v as i64).collect();
        columns.push(Arc::new(TimestampMillisecondArray::from(timestamps)));

        let pk = new_primary_key(tags);
        let mut pk_builder = BinaryDictionaryBuilder::<UInt32Type>::new();
        for _ in 0..num_rows {
            pk_builder.append(&pk).unwrap();
        }
        columns.push(Arc::new(pk_builder.finish()));

        columns.push(Arc::new(UInt64Array::from_value(1000, num_rows)));
        columns.push(Arc::new(UInt8Array::from_value(
            OpType::Put as u8,
            num_rows,
        )));

        RecordBatch::try_new(flat_schema, columns).unwrap()
    }

    async fn check_record_batch_reader_result(
        reader: &mut ParquetReader,
        expected: &[RecordBatch],
    ) {
        let mut actual = Vec::new();
        while let Some(batch) = reader.next_record_batch().await.unwrap() {
            actual.push(batch);
        }
        assert_eq!(
            pretty_format_batches(expected).unwrap().to_string(),
            pretty_format_batches(&actual).unwrap().to_string()
        );
        assert!(reader.next_record_batch().await.unwrap().is_none());
    }

    /// Creates a new region metadata without primary key for testing SSTs.
    ///
    /// Schema: field_0, ts
    fn sst_region_metadata_without_primary_key() -> RegionMetadata {
        let mut builder = RegionMetadataBuilder::new(REGION_ID);
        builder
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new(
                    "field_0".to_string(),
                    ConcreteDataType::uint64_datatype(),
                    true,
                ),
                semantic_type: SemanticType::Field,
                column_id: 0,
            })
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new(
                    "ts".to_string(),
                    ConcreteDataType::timestamp_millisecond_datatype(),
                    false,
                ),
                semantic_type: SemanticType::Timestamp,
                column_id: 1,
            })
            .primary_key(vec![]);
        builder.build().unwrap()
    }

    /// Creates a flat format RecordBatch for regions without a primary key.
    fn new_record_batch_without_primary_key(start: usize, end: usize) -> RecordBatch {
        assert!(end >= start);
        let metadata = Arc::new(sst_region_metadata_without_primary_key());
        let flat_schema = to_flat_sst_arrow_schema(&metadata, &FlatSchemaOptions::default());

        let num_rows = end - start;
        let mut pk_builder = BinaryDictionaryBuilder::<UInt32Type>::new();
        // Regions without a primary key encode it as empty bytes.
        for _ in 0..num_rows {
            pk_builder.append([]).unwrap();
        }

        RecordBatch::try_new(
            flat_schema,
            vec![
                Arc::new(UInt64Array::from_iter_values(start as u64..end as u64)) as ArrayRef,
                Arc::new(TimestampMillisecondArray::from_iter_values(
                    start as i64..end as i64,
                )) as ArrayRef,
                Arc::new(pk_builder.finish()) as ArrayRef,
                Arc::new(UInt64Array::from_value(1000, num_rows)) as ArrayRef,
                Arc::new(UInt8Array::from_value(OpType::Put as u8, num_rows)) as ArrayRef,
            ],
        )
        .unwrap()
    }

    fn new_record_batch_from_rows(rows: &[(&str, &str, i64)]) -> RecordBatch {
        let metadata = Arc::new(sst_region_metadata());
        let flat_schema = to_flat_sst_arrow_schema(&metadata, &FlatSchemaOptions::default());

        let mut tag_0_builder = StringDictionaryBuilder::<UInt32Type>::new();
        let mut tag_1_builder = StringDictionaryBuilder::<UInt32Type>::new();
        let mut pk_builder = BinaryDictionaryBuilder::<UInt32Type>::new();
        let mut field_values = Vec::with_capacity(rows.len());
        let mut timestamps = Vec::with_capacity(rows.len());

        for (tag_0, tag_1, ts) in rows {
            tag_0_builder.append_value(*tag_0);
            tag_1_builder.append_value(*tag_1);
            pk_builder.append(new_primary_key(&[tag_0, tag_1])).unwrap();
            field_values.push(*ts as u64);
            timestamps.push(*ts);
        }

        RecordBatch::try_new(
            flat_schema,
            vec![
                Arc::new(tag_0_builder.finish()) as ArrayRef,
                Arc::new(tag_1_builder.finish()) as ArrayRef,
                Arc::new(UInt64Array::from(field_values)) as ArrayRef,
                Arc::new(TimestampMillisecondArray::from(timestamps)) as ArrayRef,
                Arc::new(pk_builder.finish()) as ArrayRef,
                Arc::new(UInt64Array::from_value(1000, rows.len())) as ArrayRef,
                Arc::new(UInt8Array::from_value(OpType::Put as u8, rows.len())) as ArrayRef,
            ],
        )
        .unwrap()
    }

    /// Creates a flat format RecordBatch for testing with sparse primary key encoding.
    /// Similar to `new_record_batch_by_range` but without individual primary key columns.
    fn new_record_batch_by_range_sparse(
        tags: &[&str],
        start: usize,
        end: usize,
        metadata: &Arc<RegionMetadata>,
    ) -> RecordBatch {
        assert!(end >= start);
        let flat_schema = to_flat_sst_arrow_schema(
            metadata,
            &FlatSchemaOptions::from_encoding(PrimaryKeyEncoding::Sparse),
        );

        let num_rows = end - start;
        let mut columns: Vec<ArrayRef> = Vec::new();

        // NOTE: Individual primary key columns (tag_0, tag_1) are NOT included in sparse format

        // Add field column (field_0)
        let field_values: Vec<u64> = (start..end).map(|v| v as u64).collect();
        columns.push(Arc::new(UInt64Array::from(field_values)) as ArrayRef);

        // Add time index column (ts)
        let timestamps: Vec<i64> = (start..end).map(|v| v as i64).collect();
        columns.push(Arc::new(TimestampMillisecondArray::from(timestamps)) as ArrayRef);

        // Add encoded primary key column using sparse encoding
        let table_id = 1u32; // Test table ID
        let tsid = 100u64; // Base TSID
        let pk = new_sparse_primary_key(tags, metadata, table_id, tsid);

        let mut pk_builder = BinaryDictionaryBuilder::<UInt32Type>::new();
        for _ in 0..num_rows {
            pk_builder.append(&pk).unwrap();
        }
        columns.push(Arc::new(pk_builder.finish()) as ArrayRef);

        // Add sequence column
        columns.push(Arc::new(UInt64Array::from_value(1000, num_rows)) as ArrayRef);

        // Add op_type column
        columns.push(Arc::new(UInt8Array::from_value(OpType::Put as u8, num_rows)) as ArrayRef);

        RecordBatch::try_new(flat_schema, columns).unwrap()
    }

    /// Helper function to create IndexerBuilderImpl for tests.
    fn create_test_indexer_builder(
        env: &TestEnv,
        object_store: ObjectStore,
        file_path: RegionFilePathFactory,
        metadata: Arc<RegionMetadata>,
    ) -> IndexerBuilderImpl {
        let puffin_manager = env.get_puffin_manager().build(object_store, file_path);
        let intermediate_manager = env.get_intermediate_manager();

        IndexerBuilderImpl {
            index_build_inputs: None,
            build_type: IndexBuildType::Flush,
            metadata,
            puffin_manager,
            write_cache_enabled: false,
            intermediate_manager,
            index_options: IndexOptions {
                inverted_index: InvertedIndexOptions {
                    segment_row_count: 1,
                    ..Default::default()
                },
            },
            registry: Arc::new(crate::sst::index::registry::IndexRegistry::new(
                Default::default(),
                Default::default(),
                Default::default(),
            )),
        }
    }

    /// Helper function to write flat SST and return SstInfo.
    async fn write_flat_sst(
        object_store: ObjectStore,
        metadata: Arc<RegionMetadata>,
        indexer_builder: IndexerBuilderImpl,
        file_path: RegionFilePathFactory,
        flat_source: FlatSource,
        write_opts: &WriteOptions,
    ) -> SstInfo {
        let mut metrics = Metrics::new(WriteType::Flush);
        let mut writer = ParquetWriter::new_with_object_store(
            object_store,
            metadata,
            IndexConfig::default(),
            indexer_builder,
            file_path,
            &mut metrics,
        )
        .await;

        writer
            .write_all_flat(flat_source, None, write_opts)
            .await
            .unwrap()
            .remove(0)
    }

    /// Helper function to create FileHandle from SstInfo.
    fn create_file_handle_from_sst_info(
        info: &SstInfo,
        metadata: &Arc<RegionMetadata>,
    ) -> FileHandle {
        FileHandle::new(
            FileMeta {
                region_id: metadata.region_id,
                file_id: info.file_id,
                time_range: info.time_range,
                level: 0,
                file_size: info.file_size,
                max_row_group_uncompressed_size: info.max_row_group_uncompressed_size,
                available_indexes: info.index_metadata.build_available_indexes(),
                indexes: info.index_metadata.build_indexes().unwrap(),
                index_file_size: info.index_metadata.file_size,
                index_version: 0,
                num_row_groups: info.num_row_groups,
                num_rows: info.num_rows as u64,
                sequence: None,
                partition_expr: match &metadata.partition_expr {
                    Some(json_str) => partition::expr::PartitionExpr::from_json_str(json_str)
                        .expect("partition expression should be valid JSON")
                        .map(Into::into),
                    None => None,
                },
                num_series: 0,
                ..Default::default()
            },
            Arc::new(NoopFilePurger),
        )
    }

    /// Helper function to create test cache with standard settings.
    fn create_test_cache() -> Arc<CacheManager> {
        Arc::new(
            CacheManager::builder()
                .index_result_cache_size(1024 * 1024)
                .index_metadata_size(1024 * 1024)
                .index_content_page_size(1024 * 1024)
                .index_content_size(1024 * 1024)
                .puffin_metadata_size(1024 * 1024)
                .build(),
        )
    }

    #[tokio::test]
    async fn test_write_flat_with_index() {
        let mut env = TestEnv::new().await;
        let object_store = env.init_object_store_manager();
        let file_path = RegionFilePathFactory::new(FILE_DIR.to_string(), PathType::Bare);
        let metadata = Arc::new(sst_region_metadata());
        let row_group_size = 50;

        // Create flat format RecordBatches
        let flat_batches = vec![
            new_record_batch_by_range(&["a", "d"], 0, 20),
            new_record_batch_by_range(&["b", "d"], 0, 20),
            new_record_batch_by_range(&["c", "d"], 0, 20),
            new_record_batch_by_range(&["c", "f"], 0, 40),
            new_record_batch_by_range(&["c", "h"], 100, 200),
        ];

        let flat_source = new_flat_source_from_record_batches(flat_batches);

        let write_opts = WriteOptions {
            row_group_size,
            ..Default::default()
        };

        let puffin_manager = env
            .get_puffin_manager()
            .build(object_store.clone(), file_path.clone());
        let intermediate_manager = env.get_intermediate_manager();

        let indexer_builder = IndexerBuilderImpl {
            index_build_inputs: None,
            build_type: IndexBuildType::Flush,
            metadata: metadata.clone(),
            puffin_manager,
            write_cache_enabled: false,
            intermediate_manager,
            index_options: IndexOptions {
                inverted_index: InvertedIndexOptions {
                    segment_row_count: 1,
                    ..Default::default()
                },
            },
            registry: Arc::new(crate::sst::index::registry::IndexRegistry::new(
                Default::default(),
                Default::default(),
                Default::default(),
            )),
        };

        let mut metrics = Metrics::new(WriteType::Flush);
        let mut writer = ParquetWriter::new_with_object_store(
            object_store.clone(),
            metadata.clone(),
            IndexConfig::default(),
            indexer_builder,
            file_path.clone(),
            &mut metrics,
        )
        .await;

        let info = writer
            .write_all_flat(flat_source, None, &write_opts)
            .await
            .unwrap()
            .remove(0);
        assert_eq!(200, info.num_rows);
        assert!(info.file_size > 0);
        assert!(info.index_metadata.file_size > 0);

        assert_inverted_and_bloom_artifacts(
            &env.get_puffin_manager()
                .build(object_store.clone(), file_path.clone()),
            metadata.region_id,
            &info,
        )
        .await;

        assert_eq!(
            (
                Timestamp::new_millisecond(0),
                Timestamp::new_millisecond(199)
            ),
            info.time_range
        );
    }

    #[tokio::test]
    async fn test_read_skips_fixed_columns_unless_compat_needs_them() {
        use crate::read::read_columns::ReadColumns;

        let mut env = TestEnv::new().await;
        let object_store = env.init_object_store_manager();
        let metadata = Arc::new(sst_region_metadata());
        // The physical sequence is zero and the file meta has one, so a read
        // overrides the sequence column unless it skips it.
        let mut file_meta = sst_file_handle(0, 1000).meta_ref().clone();
        file_meta.sequence = std::num::NonZeroU64::new(7);
        let handle = FileHandle::new(file_meta, Arc::new(NoopFilePurger));
        let mut metrics = Metrics::new(WriteType::Flush);
        let mut writer = ParquetWriter::new_with_object_store(
            object_store.clone(),
            metadata.clone(),
            IndexConfig::default(),
            NoopIndexBuilder,
            FixedPathProvider {
                region_file_id: handle.file_id(),
            },
            &mut metrics,
        )
        .await;
        writer
            .write_all_flat(
                new_flat_source_from_record_batches(vec![
                    new_record_batch_with_custom_sequence(&["a", "d"], 0, 60, 0),
                    new_record_batch_with_custom_sequence(&["b", "f"], 0, 40, 0),
                ]),
                None,
                &WriteOptions {
                    row_group_size: 50,
                    ..Default::default()
                },
            )
            .await
            .unwrap();

        let read = |expected: RegionMetadataRef, column_ids: Vec<u32>, skip: bool| {
            let builder = ParquetReaderBuilder::new(
                FILE_DIR.to_string(),
                PathType::Bare,
                handle.clone(),
                object_store.clone(),
            )
            .projection(Some(ReadColumns::new(column_ids.clone())))
            .expected_metadata(Some(expected.clone()))
            .skip_fixed_columns(skip.then(|| {
                let projection = column_ids
                    .iter()
                    .map(|id| expected.column_index_by_id(*id).unwrap())
                    .collect();
                Arc::new(
                    crate::read::flat_projection::FlatProjectionMapper::new_with_read_columns(
                        &expected,
                        projection,
                        ReadColumns::new(column_ids),
                    )
                    .unwrap(),
                )
            }));
            async move {
                let mut reader = builder.build().await.unwrap().unwrap();
                let mut batches = Vec::new();
                while let Some(batch) = reader.next_record_batch().await.unwrap() {
                    batches.push(batch);
                }
                batches
            }
        };
        let field_0 = metadata.column_by_name("field_0").unwrap().column_id;

        let full = read(metadata.clone(), vec![field_0], false).await;
        let skipped = read(metadata.clone(), vec![field_0], true).await;
        assert!(full.iter().all(|batch| batch.num_columns() == 5));
        assert!(skipped.iter().all(|batch| batch.num_columns() == 1));
        let values = |batches: &[RecordBatch]| {
            batches
                .iter()
                .flat_map(|batch| {
                    let values = batch
                        .column(0)
                        .as_primitive::<datatypes::arrow::datatypes::UInt64Type>();
                    values.values().to_vec()
                })
                .collect::<Vec<_>>()
        };
        assert_eq!(values(&full), values(&skipped));

        // A projected column missing from the file needs schema compatibility, which
        // reads the fixed columns.
        let mut builder = RegionMetadataBuilder::from_existing(metadata.as_ref().clone());
        builder.push_column_metadata(ColumnMetadata {
            column_schema: ColumnSchema::new("field_1", ConcreteDataType::uint64_datatype(), true),
            semantic_type: SemanticType::Field,
            column_id: 100,
        });
        let altered = Arc::new(builder.build().unwrap());
        let batches = read(altered, vec![field_0, 100], true).await;
        assert!(batches.iter().all(|batch| batch.num_columns() == 5));

        // A projection with the time index keeps the fixed columns.
        let ts = metadata.time_index_column().column_id;
        let batches = read(metadata.clone(), vec![field_0, ts], true).await;
        assert!(batches.iter().all(|batch| batch.num_columns() == 5));
    }

    #[tokio::test]
    async fn test_read_with_override_sequence() {
        test_read_with_override_sequence_with_format(false).await;
        test_read_with_override_sequence_with_format(true).await;
    }

    async fn test_read_with_override_sequence_with_format(flat_format: bool) {
        let mut env = TestEnv::new().await;
        let object_store = env.init_object_store_manager();
        let metadata = Arc::new(sst_region_metadata());

        async fn read_sequences(builder: ParquetReaderBuilder) -> Vec<u64> {
            let mut reader = builder.build().await.unwrap().unwrap();
            let mut sequences = Vec::new();
            while let Some(batch) = reader.next_record_batch().await.unwrap() {
                let sequence = batch
                    .column(batch.num_columns() - 2)
                    .as_primitive::<datatypes::arrow::datatypes::UInt64Type>();
                sequences.extend((0..sequence.len()).map(|idx| sequence.value(idx)));
            }
            sequences
        }

        async fn write_sst(
            object_store: ObjectStore,
            metadata: Arc<RegionMetadata>,
            handle: FileHandle,
            flat_format: bool,
            sequence: u64,
        ) {
            let file_path = FixedPathProvider {
                region_file_id: handle.file_id(),
            };
            let source = new_flat_source_from_record_batches(vec![
                new_record_batch_with_custom_sequence(&["a", "d"], 0, 60, sequence),
                new_record_batch_with_custom_sequence(&["b", "f"], 0, 40, sequence),
            ]);
            let write_opts = WriteOptions {
                row_group_size: 50,
                ..Default::default()
            };
            let mut metrics = Metrics::new(WriteType::Flush);
            let mut writer = ParquetWriter::new_with_object_store(
                object_store,
                metadata,
                IndexConfig::default(),
                NoopIndexBuilder,
                file_path,
                &mut metrics,
            )
            .await;
            if flat_format {
                writer
                    .write_all_flat(source, None, &write_opts)
                    .await
                    .unwrap();
            } else {
                writer
                    .write_all_flat_as_primary_key(source, None, &write_opts)
                    .await
                    .unwrap();
            }
        }

        fn handle_with_meta(
            handle: &FileHandle,
            sequence: Option<u64>,
            preserve_row_sequence: bool,
        ) -> FileHandle {
            let mut file_meta = handle.meta_ref().clone();
            file_meta.sequence = sequence.and_then(std::num::NonZeroU64::new);
            file_meta.preserve_row_sequence = preserve_row_sequence;
            FileHandle::new(file_meta, Arc::new(NoopFilePurger))
        }

        let custom_sequence = 12345;
        let local_zero_handle = sst_file_handle(0, 1000);
        let local_nonzero_handle = sst_file_handle(0, 1000);
        write_sst(
            object_store.clone(),
            metadata.clone(),
            local_zero_handle.clone(),
            flat_format,
            0,
        )
        .await;
        write_sst(
            object_store.clone(),
            metadata.clone(),
            local_nonzero_handle.clone(),
            flat_format,
            7,
        )
        .await;

        let local_zero_none = read_sequences(
            ParquetReaderBuilder::new(
                FILE_DIR.to_string(),
                PathType::Bare,
                local_zero_handle.clone(),
                object_store.clone(),
            )
            .expected_metadata(Some(metadata.clone())),
        )
        .await;
        assert!(local_zero_none.iter().all(|sequence| *sequence == 0));

        // Legacy local all-zero files use the FileMeta sequence compatibility override.
        let local_zero_override = read_sequences(
            ParquetReaderBuilder::new(
                FILE_DIR.to_string(),
                PathType::Bare,
                handle_with_meta(&local_zero_handle, Some(custom_sequence), false),
                object_store.clone(),
            )
            .expected_metadata(Some(metadata.clone())),
        )
        .await;
        assert!(
            local_zero_override
                .iter()
                .all(|sequence| *sequence == custom_sequence)
        );

        // Local nonzero physical sequences must not be replaced by a legacy barrier.
        let local_nonzero_override = read_sequences(
            ParquetReaderBuilder::new(
                FILE_DIR.to_string(),
                PathType::Bare,
                handle_with_meta(&local_nonzero_handle, Some(custom_sequence), false),
                object_store.clone(),
            )
            .expected_metadata(Some(metadata.clone())),
        )
        .await;
        assert!(local_nonzero_override.iter().all(|sequence| *sequence == 7));

        let local_nonzero_none = read_sequences(
            ParquetReaderBuilder::new(
                FILE_DIR.to_string(),
                PathType::Bare,
                local_nonzero_handle.clone(),
                object_store.clone(),
            )
            .expected_metadata(Some(metadata.clone())),
        )
        .await;
        assert!(local_nonzero_none.iter().all(|sequence| *sequence == 7));

        // The trusted marker preserves physical sequences, including explicit all-zero data.
        let local_trusted_nonzero = read_sequences(
            ParquetReaderBuilder::new(
                FILE_DIR.to_string(),
                PathType::Bare,
                handle_with_meta(&local_nonzero_handle, Some(custom_sequence), true),
                object_store.clone(),
            )
            .expected_metadata(Some(metadata.clone())),
        )
        .await;
        assert!(local_trusted_nonzero.iter().all(|sequence| *sequence == 7));

        let local_trusted_zero = read_sequences(
            ParquetReaderBuilder::new(
                FILE_DIR.to_string(),
                PathType::Bare,
                handle_with_meta(&local_zero_handle, Some(custom_sequence), true),
                object_store.clone(),
            )
            .expected_metadata(Some(metadata.clone())),
        )
        .await;
        assert!(local_trusted_zero.iter().all(|sequence| *sequence == 0));

        let mut target_metadata = (*metadata).clone();
        target_metadata.region_id = RegionId::new(0, 1);
        let target_metadata = Arc::new(target_metadata);

        // A foreign file always uses the target-local barrier, regardless of its marker.
        let foreign_marked = read_sequences(
            ParquetReaderBuilder::new(
                FILE_DIR.to_string(),
                PathType::Bare,
                handle_with_meta(&local_nonzero_handle, Some(custom_sequence), true),
                object_store.clone(),
            )
            .expected_metadata(Some(target_metadata.clone())),
        )
        .await;
        assert!(
            foreign_marked
                .iter()
                .all(|sequence| *sequence == custom_sequence)
        );

        let foreign_unmarked = read_sequences(
            ParquetReaderBuilder::new(
                FILE_DIR.to_string(),
                PathType::Bare,
                handle_with_meta(&local_nonzero_handle, Some(custom_sequence), false),
                object_store.clone(),
            )
            .expected_metadata(Some(target_metadata.clone())),
        )
        .await;
        assert!(
            foreign_unmarked
                .iter()
                .all(|sequence| *sequence == custom_sequence)
        );

        // A foreign handle without a barrier leaves physical sequences untouched.
        let foreign_none = read_sequences(
            ParquetReaderBuilder::new(
                FILE_DIR.to_string(),
                PathType::Bare,
                handle_with_meta(&local_nonzero_handle, None, false),
                object_store,
            )
            .expected_metadata(Some(target_metadata)),
        )
        .await;
        assert!(foreign_none.iter().all(|sequence| *sequence == 7));
    }

    #[tokio::test]
    async fn test_write_flat_read_with_inverted_index() {
        let mut env = TestEnv::new().await;
        let object_store = env.init_object_store_manager();
        let file_path = RegionFilePathFactory::new(FILE_DIR.to_string(), PathType::Bare);
        let metadata = Arc::new(sst_region_metadata());
        let row_group_size = 100;

        // Create flat format RecordBatches with non-overlapping timestamp ranges
        // Each batch becomes one row group (row_group_size = 100)
        // Data: ts tag_0 tag_1
        // RG 0:   0-50  [a, d]
        // RG 0:  50-100 [b, d]
        // RG 1: 100-150 [c, d]
        // RG 1: 150-200 [c, f]
        let flat_batches = vec![
            new_record_batch_by_range(&["a", "d"], 0, 50),
            new_record_batch_by_range(&["b", "d"], 50, 100),
            new_record_batch_by_range(&["c", "d"], 100, 150),
            new_record_batch_by_range(&["c", "f"], 150, 200),
        ];

        let flat_source = new_flat_source_from_record_batches(flat_batches);

        let write_opts = WriteOptions {
            row_group_size,
            ..Default::default()
        };

        let indexer_builder = create_test_indexer_builder(
            &env,
            object_store.clone(),
            file_path.clone(),
            metadata.clone(),
        );

        let info = write_flat_sst(
            object_store.clone(),
            metadata.clone(),
            indexer_builder,
            file_path.clone(),
            flat_source,
            &write_opts,
        )
        .await;
        assert_eq!(200, info.num_rows);
        assert!(info.file_size > 0);
        assert!(info.index_metadata.file_size > 0);

        let handle = create_file_handle_from_sst_info(&info, &metadata);

        let cache = create_test_cache();

        // Test 1: Filter by tag_0 = "b"
        // Expected: Only rows with tag_0="b"
        let preds = vec![col("tag_0").eq(lit("b"))];
        let inverted_index_applier = InvertedIndexApplierBuilder::new(
            FILE_DIR.to_string(),
            PathType::Bare,
            object_store.clone(),
            &metadata,
            HashSet::from_iter([0]),
            env.get_puffin_manager(),
        )
        .with_puffin_metadata_cache(cache.puffin_metadata_cache().cloned())
        .with_inverted_index_cache(cache.inverted_index_cache().cloned())
        .build(&preds)
        .unwrap()
        .map(Arc::new);

        let builder = ParquetReaderBuilder::new(
            FILE_DIR.to_string(),
            PathType::Bare,
            handle.clone(),
            object_store.clone(),
        )
        .predicate(Some(Predicate::new(preds)))
        .inverted_index_appliers([inverted_index_applier.clone(), None])
        .cache(CacheStrategy::EnableAll(cache.clone()));

        let mut metrics = ReaderMetrics::default();
        let (_context, selection) = builder
            .build_reader_input(&mut metrics)
            .await
            .unwrap()
            .unwrap();

        // Verify selection contains only RG 0 (tag_0="b", ts 0-100)
        assert_eq!(selection.row_group_count(), 1);
        assert_eq!(50, selection.get(0).unwrap().row_count());

        // Verify filtering metrics
        assert_eq!(metrics.filter_metrics.rg_total, 2);
        assert_eq!(metrics.filter_metrics.rg_minmax_filtered, 1);
        assert_eq!(metrics.filter_metrics.rg_inverted_filtered, 0);
        assert_eq!(metrics.filter_metrics.rows_inverted_filtered, 50);
    }

    #[tokio::test]
    async fn test_write_flat_read_with_bloom_filter() {
        let mut env = TestEnv::new().await;
        let object_store = env.init_object_store_manager();
        let file_path = RegionFilePathFactory::new(FILE_DIR.to_string(), PathType::Bare);
        let metadata = Arc::new(sst_region_metadata());
        let row_group_size = 100;

        // Create flat format RecordBatches with non-overlapping timestamp ranges
        // Each batch becomes one row group (row_group_size = 100)
        // Data: ts tag_0 tag_1
        // RG 0:   0-50  [a, d]
        // RG 0:  50-100 [b, e]
        // RG 1: 100-150 [c, d]
        // RG 1: 150-200 [c, f]
        let flat_batches = vec![
            new_record_batch_by_range(&["a", "d"], 0, 50),
            new_record_batch_by_range(&["b", "e"], 50, 100),
            new_record_batch_by_range(&["c", "d"], 100, 150),
            new_record_batch_by_range(&["c", "f"], 150, 200),
        ];

        let flat_source = new_flat_source_from_record_batches(flat_batches);

        let write_opts = WriteOptions {
            row_group_size,
            ..Default::default()
        };

        let indexer_builder = create_test_indexer_builder(
            &env,
            object_store.clone(),
            file_path.clone(),
            metadata.clone(),
        );

        let info = write_flat_sst(
            object_store.clone(),
            metadata.clone(),
            indexer_builder,
            file_path.clone(),
            flat_source,
            &write_opts,
        )
        .await;
        assert_eq!(200, info.num_rows);
        assert!(info.file_size > 0);
        assert!(info.index_metadata.file_size > 0);

        let handle = create_file_handle_from_sst_info(&info, &metadata);

        let cache = create_test_cache();

        // Filter by ts >= 50 AND ts < 200 AND tag_1 = "d"
        // Expected: RG 0 (ts 0-100) and RG 1 (ts 100-200), both have tag_1="d"
        let preds = vec![
            col("ts").gt_eq(lit(ScalarValue::TimestampMillisecond(Some(50), None))),
            col("ts").lt(lit(ScalarValue::TimestampMillisecond(Some(200), None))),
            col("tag_1").eq(lit("d")),
        ];
        let bloom_filter_applier = BloomFilterIndexApplierBuilder::new(
            FILE_DIR.to_string(),
            PathType::Bare,
            object_store.clone(),
            &metadata,
            env.get_puffin_manager(),
        )
        .with_puffin_metadata_cache(cache.puffin_metadata_cache().cloned())
        .with_bloom_filter_index_cache(cache.bloom_filter_index_cache().cloned())
        .build(&preds)
        .unwrap()
        .map(Arc::new);

        let builder = ParquetReaderBuilder::new(
            FILE_DIR.to_string(),
            PathType::Bare,
            handle.clone(),
            object_store.clone(),
        )
        .predicate(Some(Predicate::new(preds)))
        .bloom_filter_index_appliers([None, bloom_filter_applier.clone()])
        .cache(CacheStrategy::EnableAll(cache.clone()));

        let mut metrics = ReaderMetrics::default();
        let (_context, selection) = builder
            .build_reader_input(&mut metrics)
            .await
            .unwrap()
            .unwrap();

        // Verify selection contains RG 0 and RG 1
        assert_eq!(selection.row_group_count(), 2);
        assert_eq!(50, selection.get(0).unwrap().row_count());
        assert_eq!(50, selection.get(1).unwrap().row_count());

        // Verify filtering metrics
        assert_eq!(metrics.filter_metrics.rg_total, 2);
        assert_eq!(metrics.filter_metrics.rg_minmax_filtered, 0);
        assert_eq!(metrics.filter_metrics.rg_bloom_filtered, 0);
        assert_eq!(metrics.filter_metrics.rows_bloom_filtered, 100);
    }

    /// An anchored-prefix regex prunes row groups through the min/max statistics of the column it
    /// matches: `tag_0 =~ '^mmm.*'` only matches values starting with `mmm`, so the row groups
    /// holding `aaa` and `zzz` cannot contain a matching row.
    #[tokio::test]
    async fn test_write_flat_read_with_regex_prefix_pruning() {
        let mut env = TestEnv::new().await;
        let object_store = env.init_object_store_manager();
        let file_path = RegionFilePathFactory::new(FILE_DIR.to_string(), PathType::Bare);
        let metadata = Arc::new(sst_region_metadata());

        // One row group per tag value.
        let flat_source = new_flat_source_from_record_batches(vec![
            new_record_batch_by_range(&["aaa", "d"], 0, 50),
            new_record_batch_by_range(&["mmm", "d"], 50, 100),
            new_record_batch_by_range(&["zzz", "d"], 100, 150),
        ]);
        let write_opts = WriteOptions {
            row_group_size: 50,
            ..Default::default()
        };
        let indexer_builder = create_test_indexer_builder(
            &env,
            object_store.clone(),
            file_path.clone(),
            metadata.clone(),
        );
        let info = write_flat_sst(
            object_store.clone(),
            metadata.clone(),
            indexer_builder,
            file_path,
            flat_source,
            &write_opts,
        )
        .await;
        assert_eq!(150, info.num_rows);
        let handle = create_file_handle_from_sst_info(&info, &metadata);

        // The answer without pruning, one batch per row group.
        let mut all_reader = ParquetReaderBuilder::new(
            FILE_DIR.to_string(),
            PathType::Bare,
            handle.clone(),
            object_store.clone(),
        )
        .build()
        .await
        .unwrap()
        .unwrap();
        let mut all_batches = Vec::new();
        while let Some(batch) = all_reader.next_record_batch().await.unwrap() {
            all_batches.push(batch);
        }
        assert_eq!(3, all_batches.len());

        let preds = vec![Expr::BinaryExpr(BinaryExpr {
            left: Box::new(col("tag_0")),
            op: Operator::RegexMatch,
            right: Box::new(lit("^mmm.*")),
        })];
        let builder =
            ParquetReaderBuilder::new(FILE_DIR.to_string(), PathType::Bare, handle, object_store)
                .predicate(Some(Predicate::new(preds)));
        let mut metrics = ReaderMetrics::default();
        let (context, selection) = builder
            .build_reader_input(&mut metrics)
            .await
            .unwrap()
            .unwrap();
        let mut reader = ParquetReader::new(Arc::new(context), selection)
            .await
            .unwrap();
        check_record_batch_reader_result(&mut reader, &all_batches[1..2]).await;

        assert_eq!(metrics.filter_metrics.rg_total, 3);
        assert_eq!(metrics.filter_metrics.rg_minmax_filtered, 2);
    }

    #[tokio::test]
    async fn test_reader_prefilter_with_outer_selection_and_trailing_filtered_rows() {
        let mut env = TestEnv::new().await;
        let object_store = env.init_object_store_manager();
        let file_path = RegionFilePathFactory::new(FILE_DIR.to_string(), PathType::Bare);
        let metadata = Arc::new(sst_region_metadata());
        let row_group_size = 10;

        let flat_source = new_flat_source_from_record_batches(vec![
            new_record_batch_by_range(&["a", "d"], 0, 3),
            new_record_batch_by_range(&["b", "d"], 3, 10),
        ]);
        let write_opts = WriteOptions {
            row_group_size,
            ..Default::default()
        };
        let indexer_builder = create_test_indexer_builder(
            &env,
            object_store.clone(),
            file_path.clone(),
            metadata.clone(),
        );
        let info = write_flat_sst(
            object_store.clone(),
            metadata.clone(),
            indexer_builder,
            file_path,
            flat_source,
            &write_opts,
        )
        .await;
        let handle = create_file_handle_from_sst_info(&info, &metadata);

        let builder =
            ParquetReaderBuilder::new(FILE_DIR.to_string(), PathType::Bare, handle, object_store)
                .predicate(Some(Predicate::new(vec![col("tag_0").eq(lit("a"))])));

        let mut metrics = ReaderMetrics::default();
        let (context, _) = builder
            .build_reader_input(&mut metrics)
            .await
            .unwrap()
            .unwrap();
        let selection = RowGroupSelection::from_row_ranges(
            vec![(0, std::iter::once(0..6).collect())],
            row_group_size,
        );

        let mut reader = ParquetReader::new(Arc::new(context), selection)
            .await
            .unwrap();
        check_record_batch_reader_result(
            &mut reader,
            &[new_record_batch_by_range(&["a", "d"], 0, 3)],
        )
        .await;
    }

    #[tokio::test]
    async fn test_reader_prefilter_with_outer_selection_disjoint_matches_and_trailing_gap() {
        let mut env = TestEnv::new().await;
        let object_store = env.init_object_store_manager();
        let file_path = RegionFilePathFactory::new(FILE_DIR.to_string(), PathType::Bare);
        let metadata = Arc::new(sst_region_metadata());
        let row_group_size = 8;

        let flat_source = new_flat_source_from_record_batches(vec![
            new_record_batch_by_range(&["a", "d"], 0, 2),
            new_record_batch_by_range(&["b", "d"], 2, 4),
            new_record_batch_by_range(&["a", "d"], 4, 6),
            new_record_batch_by_range(&["c", "d"], 6, 8),
        ]);
        let write_opts = WriteOptions {
            row_group_size,
            ..Default::default()
        };
        let indexer_builder = create_test_indexer_builder(
            &env,
            object_store.clone(),
            file_path.clone(),
            metadata.clone(),
        );
        let info = write_flat_sst(
            object_store.clone(),
            metadata.clone(),
            indexer_builder,
            file_path,
            flat_source,
            &write_opts,
        )
        .await;
        let handle = create_file_handle_from_sst_info(&info, &metadata);

        let builder =
            ParquetReaderBuilder::new(FILE_DIR.to_string(), PathType::Bare, handle, object_store)
                .predicate(Some(Predicate::new(vec![col("tag_0").eq(lit("a"))])));

        let mut metrics = ReaderMetrics::default();
        let (context, _) = builder
            .build_reader_input(&mut metrics)
            .await
            .unwrap()
            .unwrap();
        let selection = RowGroupSelection::from_row_ranges(
            vec![(0, std::iter::once(0..8).collect())],
            row_group_size,
        );

        let mut reader = ParquetReader::new(Arc::new(context), selection)
            .await
            .unwrap();
        check_record_batch_reader_result(
            &mut reader,
            &[new_record_batch_from_rows(&[
                ("a", "d", 0),
                ("a", "d", 1),
                ("a", "d", 4),
                ("a", "d", 5),
            ])],
        )
        .await;
    }

    #[tokio::test]
    async fn test_write_flat_read_with_inverted_index_sparse() {
        common_telemetry::init_default_ut_logging();

        let mut env = TestEnv::new().await;
        let object_store = env.init_object_store_manager();
        let file_path = RegionFilePathFactory::new(FILE_DIR.to_string(), PathType::Bare);
        let metadata = Arc::new(sst_region_metadata_with_encoding(
            PrimaryKeyEncoding::Sparse,
        ));
        let row_group_size = 100;

        // Create flat format RecordBatches with non-overlapping timestamp ranges
        // Each batch becomes one row group (row_group_size = 100)
        // Data: ts tag_0 tag_1
        // RG 0:   0-50  [a, d]
        // RG 0:  50-100 [b, d]
        // RG 1: 100-150 [c, d]
        // RG 1: 150-200 [c, f]
        let flat_batches = vec![
            new_record_batch_by_range_sparse(&["a", "d"], 0, 50, &metadata),
            new_record_batch_by_range_sparse(&["b", "d"], 50, 100, &metadata),
            new_record_batch_by_range_sparse(&["c", "d"], 100, 150, &metadata),
            new_record_batch_by_range_sparse(&["c", "f"], 150, 200, &metadata),
        ];

        let flat_source = new_flat_source_from_record_batches(flat_batches);

        let write_opts = WriteOptions {
            row_group_size,
            ..Default::default()
        };

        let indexer_builder = create_test_indexer_builder(
            &env,
            object_store.clone(),
            file_path.clone(),
            metadata.clone(),
        );

        let info = write_flat_sst(
            object_store.clone(),
            metadata.clone(),
            indexer_builder,
            file_path.clone(),
            flat_source,
            &write_opts,
        )
        .await;
        assert_eq!(200, info.num_rows);
        assert!(info.file_size > 0);
        assert!(info.index_metadata.file_size > 0);

        let handle = create_file_handle_from_sst_info(&info, &metadata);

        let cache = create_test_cache();

        // Test 1: Filter by tag_0 = "b"
        // Expected: Only rows with tag_0="b"
        let preds = vec![col("tag_0").eq(lit("b"))];
        let inverted_index_applier = InvertedIndexApplierBuilder::new(
            FILE_DIR.to_string(),
            PathType::Bare,
            object_store.clone(),
            &metadata,
            HashSet::from_iter([0]),
            env.get_puffin_manager(),
        )
        .with_puffin_metadata_cache(cache.puffin_metadata_cache().cloned())
        .with_inverted_index_cache(cache.inverted_index_cache().cloned())
        .build(&preds)
        .unwrap()
        .map(Arc::new);

        let builder = ParquetReaderBuilder::new(
            FILE_DIR.to_string(),
            PathType::Bare,
            handle.clone(),
            object_store.clone(),
        )
        .predicate(Some(Predicate::new(preds)))
        .inverted_index_appliers([inverted_index_applier.clone(), None])
        .cache(CacheStrategy::EnableAll(cache.clone()));

        let mut metrics = ReaderMetrics::default();
        let (_context, selection) = builder
            .build_reader_input(&mut metrics)
            .await
            .unwrap()
            .unwrap();

        // RG 0 has 50 matching rows (tag_0="b")
        assert_eq!(selection.row_group_count(), 1);
        assert_eq!(50, selection.get(0).unwrap().row_count());

        // Verify filtering metrics
        // Note: With sparse encoding, tag columns aren't stored separately,
        // so minmax filtering on tags doesn't work (only inverted index)
        assert_eq!(metrics.filter_metrics.rg_total, 2);
        assert_eq!(metrics.filter_metrics.rg_minmax_filtered, 0); // No minmax stats for tags in sparse format
        assert_eq!(metrics.filter_metrics.rg_inverted_filtered, 1);
        assert_eq!(metrics.filter_metrics.rows_inverted_filtered, 150);
    }

    #[tokio::test]
    async fn test_write_flat_read_with_bloom_filter_sparse() {
        let mut env = TestEnv::new().await;
        let object_store = env.init_object_store_manager();
        let file_path = RegionFilePathFactory::new(FILE_DIR.to_string(), PathType::Bare);
        let metadata = Arc::new(sst_region_metadata_with_encoding(
            PrimaryKeyEncoding::Sparse,
        ));
        let row_group_size = 100;

        // Create flat format RecordBatches with non-overlapping timestamp ranges
        // Each batch becomes one row group (row_group_size = 100)
        // Data: ts tag_0 tag_1
        // RG 0:   0-50  [a, d]
        // RG 0:  50-100 [b, e]
        // RG 1: 100-150 [c, d]
        // RG 1: 150-200 [c, f]
        let flat_batches = vec![
            new_record_batch_by_range_sparse(&["a", "d"], 0, 50, &metadata),
            new_record_batch_by_range_sparse(&["b", "e"], 50, 100, &metadata),
            new_record_batch_by_range_sparse(&["c", "d"], 100, 150, &metadata),
            new_record_batch_by_range_sparse(&["c", "f"], 150, 200, &metadata),
        ];

        let flat_source = new_flat_source_from_record_batches(flat_batches);

        let write_opts = WriteOptions {
            row_group_size,
            ..Default::default()
        };

        let indexer_builder = create_test_indexer_builder(
            &env,
            object_store.clone(),
            file_path.clone(),
            metadata.clone(),
        );

        let info = write_flat_sst(
            object_store.clone(),
            metadata.clone(),
            indexer_builder,
            file_path.clone(),
            flat_source,
            &write_opts,
        )
        .await;
        assert_eq!(200, info.num_rows);
        assert!(info.file_size > 0);
        assert!(info.index_metadata.file_size > 0);

        let handle = create_file_handle_from_sst_info(&info, &metadata);

        let cache = create_test_cache();

        // Filter by ts >= 50 AND ts < 200 AND tag_1 = "d"
        // Expected: RG 0 (ts 0-100) and RG 1 (ts 100-200), both have tag_1="d"
        let preds = vec![
            col("ts").gt_eq(lit(ScalarValue::TimestampMillisecond(Some(50), None))),
            col("ts").lt(lit(ScalarValue::TimestampMillisecond(Some(200), None))),
            col("tag_1").eq(lit("d")),
        ];
        let bloom_filter_applier = BloomFilterIndexApplierBuilder::new(
            FILE_DIR.to_string(),
            PathType::Bare,
            object_store.clone(),
            &metadata,
            env.get_puffin_manager(),
        )
        .with_puffin_metadata_cache(cache.puffin_metadata_cache().cloned())
        .with_bloom_filter_index_cache(cache.bloom_filter_index_cache().cloned())
        .build(&preds)
        .unwrap()
        .map(Arc::new);

        let builder = ParquetReaderBuilder::new(
            FILE_DIR.to_string(),
            PathType::Bare,
            handle.clone(),
            object_store.clone(),
        )
        .predicate(Some(Predicate::new(preds)))
        .bloom_filter_index_appliers([None, bloom_filter_applier.clone()])
        .cache(CacheStrategy::EnableAll(cache.clone()));

        let mut metrics = ReaderMetrics::default();
        let (_context, selection) = builder
            .build_reader_input(&mut metrics)
            .await
            .unwrap()
            .unwrap();

        // Verify selection contains RG 0 and RG 1
        assert_eq!(selection.row_group_count(), 2);
        assert_eq!(50, selection.get(0).unwrap().row_count());
        assert_eq!(50, selection.get(1).unwrap().row_count());

        // Verify filtering metrics
        assert_eq!(metrics.filter_metrics.rg_total, 2);
        assert_eq!(metrics.filter_metrics.rg_minmax_filtered, 0);
        assert_eq!(metrics.filter_metrics.rg_bloom_filtered, 0);
        assert_eq!(metrics.filter_metrics.rows_bloom_filtered, 100);
    }

    /// Creates region metadata for testing fulltext indexes.
    /// Schema: tag_0, text_bloom, text_tantivy, field_0, ts
    fn fulltext_region_metadata() -> RegionMetadata {
        let mut builder = RegionMetadataBuilder::new(REGION_ID);
        builder
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new(
                    "tag_0".to_string(),
                    ConcreteDataType::string_datatype(),
                    true,
                ),
                semantic_type: SemanticType::Tag,
                column_id: 0,
            })
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new(
                    "text_bloom".to_string(),
                    ConcreteDataType::string_datatype(),
                    true,
                )
                .with_fulltext_options(FulltextOptions {
                    enable: true,
                    analyzer: FulltextAnalyzer::English,
                    case_sensitive: false,
                    backend: FulltextBackend::Bloom,
                    granularity: 1,
                    false_positive_rate_in_10000: 50,
                })
                .unwrap(),
                semantic_type: SemanticType::Field,
                column_id: 1,
            })
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new(
                    "text_tantivy".to_string(),
                    ConcreteDataType::string_datatype(),
                    true,
                )
                .with_fulltext_options(FulltextOptions {
                    enable: true,
                    analyzer: FulltextAnalyzer::English,
                    case_sensitive: false,
                    backend: FulltextBackend::Tantivy,
                    granularity: 1,
                    false_positive_rate_in_10000: 50,
                })
                .unwrap(),
                semantic_type: SemanticType::Field,
                column_id: 2,
            })
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new(
                    "field_0".to_string(),
                    ConcreteDataType::uint64_datatype(),
                    true,
                ),
                semantic_type: SemanticType::Field,
                column_id: 3,
            })
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new(
                    "ts".to_string(),
                    ConcreteDataType::timestamp_millisecond_datatype(),
                    false,
                ),
                semantic_type: SemanticType::Timestamp,
                column_id: 4,
            })
            .primary_key(vec![0]);
        builder.build().unwrap()
    }

    /// Creates a flat format RecordBatch with string fields for fulltext testing.
    fn new_fulltext_record_batch_by_range(
        tag: &str,
        text_bloom: &str,
        text_tantivy: &str,
        start: usize,
        end: usize,
    ) -> RecordBatch {
        assert!(end >= start);
        let metadata = Arc::new(fulltext_region_metadata());
        let flat_schema = to_flat_sst_arrow_schema(&metadata, &FlatSchemaOptions::default());

        let num_rows = end - start;
        let mut columns = Vec::new();

        // Add primary key column (tag_0) as dictionary array
        let mut tag_builder = StringDictionaryBuilder::<UInt32Type>::new();
        for _ in 0..num_rows {
            tag_builder.append_value(tag);
        }
        columns.push(Arc::new(tag_builder.finish()) as ArrayRef);

        // Add text_bloom field (fulltext with bloom backend)
        let text_bloom_values: Vec<_> = (0..num_rows).map(|_| text_bloom).collect();
        columns.push(Arc::new(StringArray::from(text_bloom_values)));

        // Add text_tantivy field (fulltext with tantivy backend)
        let text_tantivy_values: Vec<_> = (0..num_rows).map(|_| text_tantivy).collect();
        columns.push(Arc::new(StringArray::from(text_tantivy_values)));

        // Add field column (field_0)
        let field_values: Vec<u64> = (start..end).map(|v| v as u64).collect();
        columns.push(Arc::new(UInt64Array::from(field_values)));

        // Add time index column (ts)
        let timestamps: Vec<i64> = (start..end).map(|v| v as i64).collect();
        columns.push(Arc::new(TimestampMillisecondArray::from(timestamps)));

        // Add encoded primary key column
        let pk = new_primary_key(&[tag]);
        let mut pk_builder = BinaryDictionaryBuilder::<UInt32Type>::new();
        for _ in 0..num_rows {
            pk_builder.append(&pk).unwrap();
        }
        columns.push(Arc::new(pk_builder.finish()));

        // Add sequence column
        columns.push(Arc::new(UInt64Array::from_value(1000, num_rows)));

        // Add op_type column
        columns.push(Arc::new(UInt8Array::from_value(
            OpType::Put as u8,
            num_rows,
        )));

        RecordBatch::try_new(flat_schema, columns).unwrap()
    }

    #[tokio::test]
    async fn test_write_flat_read_with_fulltext_index() {
        let mut env = TestEnv::new().await;
        let object_store = env.init_object_store_manager();
        let file_path = RegionFilePathFactory::new(FILE_DIR.to_string(), PathType::Bare);
        let metadata = Arc::new(fulltext_region_metadata());
        let row_group_size = 50;

        // Create flat format RecordBatches with different text content
        // RG 0:   0-50  tag="a", bloom="hello world", tantivy="quick brown fox"
        // RG 1:  50-100 tag="b", bloom="hello world", tantivy="quick brown fox"
        // RG 2: 100-150 tag="c", bloom="goodbye world", tantivy="lazy dog"
        // RG 3: 150-200 tag="d", bloom="goodbye world", tantivy="lazy dog"
        let flat_batches = vec![
            new_fulltext_record_batch_by_range("a", "hello world", "quick brown fox", 0, 50),
            new_fulltext_record_batch_by_range("b", "hello world", "quick brown fox", 50, 100),
            new_fulltext_record_batch_by_range("c", "goodbye world", "lazy dog", 100, 150),
            new_fulltext_record_batch_by_range("d", "goodbye world", "lazy dog", 150, 200),
        ];

        let flat_source = new_flat_source_from_record_batches(flat_batches);

        let write_opts = WriteOptions {
            row_group_size,
            ..Default::default()
        };

        let indexer_builder = create_test_indexer_builder(
            &env,
            object_store.clone(),
            file_path.clone(),
            metadata.clone(),
        );

        let info = write_flat_sst(
            object_store.clone(),
            metadata.clone(),
            indexer_builder,
            file_path.clone(),
            flat_source,
            &write_opts,
        )
        .await;
        assert_eq!(200, info.num_rows);
        assert!(info.file_size > 0);
        assert!(info.index_metadata.file_size > 0);

        // Verify both persisted backends, not just their output descriptors.
        use crate::sst::file::{RegionFileId, RegionIndexId};
        use crate::sst::index::kind::IndexKind;
        use index::bloom_filter::reader::{BloomFilterReader, BloomFilterReaderImpl};
        use puffin::puffin_manager::{PuffinManager, PuffinReader};
        let mut targets = info
            .index_metadata
            .entries
            .iter()
            .filter(|entry| entry.kind == IndexKind::Fulltext)
            .map(|entry| entry.target.clone())
            .collect::<Vec<_>>();
        targets.sort_unstable();
        assert_eq!(
            targets,
            vec![IndexTarget::ColumnId(1), IndexTarget::ColumnId(2)]
        );
        let manager = env
            .get_puffin_manager()
            .build(object_store.clone(), file_path.clone());
        let reader = manager
            .reader(&RegionIndexId::new(
                RegionFileId::new(metadata.region_id, info.file_id),
                info.index_metadata.version,
            ))
            .await
            .unwrap();
        let footer = reader.metadata().await.unwrap();
        for key in [
            "greptime-fulltext-index-bloom-v2-1",
            "greptime-fulltext-index-native-v1-2",
        ] {
            assert!(
                footer
                    .blobs
                    .iter()
                    .any(|blob| blob.blob_type == key && blob.length > 0)
            );
        }
        let blob = reader
            .blob("greptime-fulltext-index-bloom-v2-1")
            .await
            .unwrap();
        let bloom = BloomFilterReaderImpl::new(blob.reader().await.unwrap());
        assert_eq!(bloom.metadata(None).await.unwrap().row_count, 200);
        // The following query assertions exercise both backends against all 200 rows.

        assert_eq!(
            (
                Timestamp::new_millisecond(0),
                Timestamp::new_millisecond(199)
            ),
            info.time_range
        );

        let handle = create_file_handle_from_sst_info(&info, &metadata);

        let cache = create_test_cache();

        // Helper functions to create fulltext function expressions
        let matches_term_func = || {
            Arc::new(
                ScalarFunctionFactory::from(
                    Arc::new(MatchesTermFunction::default()) as FunctionRef,
                )
                .provide(Default::default()),
            )
        };

        // Test 1: Filter by text_bloom field using matches_term (bloom backend)
        // Expected: RG 0 and RG 1 (rows 0-100) which have "hello" term
        let preds = vec![Expr::ScalarFunction(ScalarFunction {
            args: vec![col("text_bloom"), "hello".lit()],
            func: matches_term_func(),
        })];

        let fulltext_applier = FulltextIndexApplierBuilder::new(
            FILE_DIR.to_string(),
            PathType::Bare,
            object_store.clone(),
            env.get_puffin_manager(),
            &metadata,
        )
        .with_puffin_metadata_cache(cache.puffin_metadata_cache().cloned())
        .with_bloom_filter_cache(cache.bloom_filter_index_cache().cloned())
        .build(&preds)
        .unwrap()
        .map(Arc::new);

        let builder = ParquetReaderBuilder::new(
            FILE_DIR.to_string(),
            PathType::Bare,
            handle.clone(),
            object_store.clone(),
        )
        .predicate(Some(Predicate::new(preds)))
        .fulltext_index_appliers([None, fulltext_applier.clone()])
        .cache(CacheStrategy::EnableAll(cache.clone()));

        let mut metrics = ReaderMetrics::default();
        let (_context, selection) = builder
            .build_reader_input(&mut metrics)
            .await
            .unwrap()
            .unwrap();

        // Verify selection contains RG 0 and RG 1 (text_bloom="hello world")
        assert_eq!(selection.row_group_count(), 2);
        assert_eq!(50, selection.get(0).unwrap().row_count());
        assert_eq!(50, selection.get(1).unwrap().row_count());

        // Verify filtering metrics
        assert_eq!(metrics.filter_metrics.rg_total, 4);
        assert_eq!(metrics.filter_metrics.rg_minmax_filtered, 0);
        assert_eq!(metrics.filter_metrics.rg_fulltext_filtered, 2);
        assert_eq!(metrics.filter_metrics.rows_fulltext_filtered, 100);

        // Test 2: Native postings prune the tantivy-backend column. This is the
        // form `matches(text_tantivy, 'lazy')` is planned into.
        let preds = vec![Expr::ScalarFunction(ScalarFunction {
            args: vec![
                datafusion::functions::string::expr_fn::lower(col("text_tantivy")),
                "lazy".lit(),
            ],
            func: matches_term_func(),
        })];

        let fulltext_applier = FulltextIndexApplierBuilder::new(
            FILE_DIR.to_string(),
            PathType::Bare,
            object_store.clone(),
            env.get_puffin_manager(),
            &metadata,
        )
        .with_puffin_metadata_cache(cache.puffin_metadata_cache().cloned())
        .with_bloom_filter_cache(cache.bloom_filter_index_cache().cloned())
        .build(&preds)
        .unwrap()
        .map(Arc::new);

        let builder = ParquetReaderBuilder::new(
            FILE_DIR.to_string(),
            PathType::Bare,
            handle.clone(),
            object_store.clone(),
        )
        .predicate(Some(Predicate::new(preds)))
        .fulltext_index_appliers([None, fulltext_applier.clone()])
        .cache(CacheStrategy::EnableAll(cache.clone()));

        let mut metrics = ReaderMetrics::default();
        let (_context, selection) = builder
            .build_reader_input(&mut metrics)
            .await
            .unwrap()
            .unwrap();

        // RG 2 and RG 3 hold "lazy dog".
        assert!(fulltext_applier.is_some());
        assert_eq!(selection.row_group_count(), 2);
        assert_eq!(50, selection.get(2).unwrap().row_count());
        assert_eq!(50, selection.get(3).unwrap().row_count());
        assert_eq!(metrics.filter_metrics.rg_fulltext_filtered, 2);
        assert_eq!(metrics.filter_metrics.rows_fulltext_filtered, 100);
    }

    /// Builds the fulltext bloom applier for `preds` and returns the row groups the reader
    /// keeps, or `None` if every row group is pruned.
    #[allow(clippy::too_many_arguments)]
    async fn fulltext_row_group_selection(
        env: &TestEnv,
        object_store: &ObjectStore,
        metadata: &Arc<RegionMetadata>,
        handle: &FileHandle,
        cache: &Arc<CacheManager>,
        preds: Vec<Expr>,
        metrics: &mut ReaderMetrics,
    ) -> Option<RowGroupSelection> {
        let fulltext_applier = FulltextIndexApplierBuilder::new(
            FILE_DIR.to_string(),
            PathType::Bare,
            object_store.clone(),
            env.get_puffin_manager(),
            metadata,
        )
        .with_puffin_metadata_cache(cache.puffin_metadata_cache().cloned())
        .with_bloom_filter_cache(cache.bloom_filter_index_cache().cloned())
        .build(&preds)
        .unwrap()
        .map(Arc::new);
        let builder = ParquetReaderBuilder::new(
            FILE_DIR.to_string(),
            PathType::Bare,
            handle.clone(),
            object_store.clone(),
        )
        .predicate(Some(Predicate::new(preds)))
        .fulltext_index_appliers([None, fulltext_applier])
        .cache(CacheStrategy::EnableAll(cache.clone()));

        builder
            .build_reader_input(metrics)
            .await
            .unwrap()
            .map(|(_, selection)| selection)
    }

    #[tokio::test]
    async fn test_write_flat_read_with_fulltext_or_index() {
        let mut env = TestEnv::new().await;
        let object_store = env.init_object_store_manager();
        let file_path = RegionFilePathFactory::new(FILE_DIR.to_string(), PathType::Bare);
        let metadata = Arc::new(fulltext_region_metadata());
        let row_group_size = 50;

        // Each row group repeats one text: only rg0 has "alpha", only rg2 has "beta",
        // only rg4 has "connection", and only rg5 has "timeout".
        let flat_batches = vec![
            new_fulltext_record_batch_by_range("a", "alpha zero", "quick brown fox", 0, 50),
            new_fulltext_record_batch_by_range("b", "gamma zero", "quick brown fox", 50, 100),
            new_fulltext_record_batch_by_range("c", "beta zero", "lazy dog", 100, 150),
            new_fulltext_record_batch_by_range("d", "delta zero", "lazy dog", 150, 200),
            new_fulltext_record_batch_by_range("e", "connection reset", "lazy dog", 200, 250),
            new_fulltext_record_batch_by_range(
                "f",
                "timeout while connecting",
                "lazy dog",
                250,
                300,
            ),
        ];
        let flat_source = new_flat_source_from_record_batches(flat_batches);
        let write_opts = WriteOptions {
            row_group_size,
            ..Default::default()
        };
        let indexer_builder = create_test_indexer_builder(
            &env,
            object_store.clone(),
            file_path.clone(),
            metadata.clone(),
        );
        let info = write_flat_sst(
            object_store.clone(),
            metadata.clone(),
            indexer_builder,
            file_path.clone(),
            flat_source,
            &write_opts,
        )
        .await;
        let handle = create_file_handle_from_sst_info(&info, &metadata);
        let cache = create_test_cache();

        let matches_term_func = || {
            Arc::new(
                ScalarFunctionFactory::from(
                    Arc::new(MatchesTermFunction::default()) as FunctionRef,
                )
                .provide(Default::default()),
            )
        };
        let term = |name: &str| {
            Expr::ScalarFunction(ScalarFunction {
                args: vec![col("text_bloom"), name.lit()],
                func: matches_term_func(),
            })
        };
        // `matches_term(text_bloom, 'alpha') OR matches_term(text_bloom, 'beta')` keeps
        // the row groups of both branches.
        let mut metrics = ReaderMetrics::default();
        let selection = fulltext_row_group_selection(
            &env,
            &object_store,
            &metadata,
            &handle,
            &cache,
            vec![term("alpha").or(term("beta"))],
            &mut metrics,
        )
        .await
        .unwrap();
        assert_eq!(selection.row_group_count(), 2);
        assert_eq!(50, selection.get(0).unwrap().row_count());
        assert_eq!(50, selection.get(2).unwrap().row_count());
        assert_eq!(metrics.filter_metrics.rg_total, 6);
        assert_eq!(metrics.filter_metrics.rg_minmax_filtered, 0);
        assert_eq!(metrics.filter_metrics.rg_fulltext_filtered, 4);
        assert_eq!(metrics.filter_metrics.rows_fulltext_filtered, 200);

        // Under `AND` no row group holds both terms, so every row group is pruned.
        let mut metrics = ReaderMetrics::default();
        assert!(
            fulltext_row_group_selection(
                &env,
                &object_store,
                &metadata,
                &handle,
                &cache,
                vec![term("alpha"), term("beta")],
                &mut metrics,
            )
            .await
            .is_none()
        );
        assert_eq!(metrics.filter_metrics.rg_total, 6);
        assert_eq!(metrics.filter_metrics.rg_fulltext_filtered, 6);
        assert_eq!(metrics.filter_metrics.rows_fulltext_filtered, 300);

        // A branch of two probes needs both of them, so
        // `matches_term(text_bloom, 'connection refused') OR
        // matches_term(text_bloom, 'timeout')` prunes rg4, which holds only
        // "connection", while rg5 holds "timeout".
        let mut metrics = ReaderMetrics::default();
        let selection = fulltext_row_group_selection(
            &env,
            &object_store,
            &metadata,
            &handle,
            &cache,
            vec![term("connection refused").or(term("timeout"))],
            &mut metrics,
        )
        .await
        .unwrap();
        assert_eq!(selection.row_group_count(), 1);
        assert_eq!(50, selection.get(5).unwrap().row_count());
        assert_eq!(metrics.filter_metrics.rg_total, 6);
        assert_eq!(metrics.filter_metrics.rg_fulltext_filtered, 5);
        assert_eq!(metrics.filter_metrics.rows_fulltext_filtered, 250);
    }

    #[tokio::test]
    async fn test_write_flat_read_with_fulltext_or_conjunction_index() {
        let mut env = TestEnv::new().await;
        let object_store = env.init_object_store_manager();
        let file_path = RegionFilePathFactory::new(FILE_DIR.to_string(), PathType::Bare);
        let metadata = Arc::new(fulltext_region_metadata());
        let row_group_size = 50;

        // rg0 holds "alpha", rg1 only "beta", rg2 both "beta" and "gamma", and rg3
        // only "gamma".
        let flat_batches = vec![
            new_fulltext_record_batch_by_range("a", "alpha zero", "quick brown fox", 0, 50),
            new_fulltext_record_batch_by_range("b", "beta zero", "quick brown fox", 50, 100),
            new_fulltext_record_batch_by_range("c", "gamma beta zero", "lazy dog", 100, 150),
            new_fulltext_record_batch_by_range("d", "gamma zero", "lazy dog", 150, 200),
        ];
        let flat_source = new_flat_source_from_record_batches(flat_batches);
        let write_opts = WriteOptions {
            row_group_size,
            ..Default::default()
        };
        let indexer_builder = create_test_indexer_builder(
            &env,
            object_store.clone(),
            file_path.clone(),
            metadata.clone(),
        );
        let info = write_flat_sst(
            object_store.clone(),
            metadata.clone(),
            indexer_builder,
            file_path.clone(),
            flat_source,
            &write_opts,
        )
        .await;
        let handle = create_file_handle_from_sst_info(&info, &metadata);
        let cache = create_test_cache();

        let matches_term_func = || {
            Arc::new(
                ScalarFunctionFactory::from(
                    Arc::new(MatchesTermFunction::default()) as FunctionRef,
                )
                .provide(Default::default()),
            )
        };
        let term = |name: &str| {
            Expr::ScalarFunction(ScalarFunction {
                args: vec![col("text_bloom"), name.lit()],
                func: matches_term_func(),
            })
        };

        // `matches_term(text_bloom, 'alpha') OR (matches_term(text_bloom, 'beta') AND
        // matches_term(text_bloom, 'gamma'))` needs both probes of its conjunction, so
        // rg1 holds "beta" without "gamma" and is pruned. A disjunction of its three
        // leaves would keep rg1 and rg3.
        let mut metrics = ReaderMetrics::default();
        let selection = fulltext_row_group_selection(
            &env,
            &object_store,
            &metadata,
            &handle,
            &cache,
            vec![term("alpha").or(term("beta").and(term("gamma")))],
            &mut metrics,
        )
        .await
        .unwrap();
        assert_eq!(selection.row_group_count(), 2);
        assert_eq!(50, selection.get(0).unwrap().row_count());
        assert_eq!(50, selection.get(2).unwrap().row_count());
        assert_eq!(metrics.filter_metrics.rg_total, 4);
        assert_eq!(metrics.filter_metrics.rg_minmax_filtered, 0);
        assert_eq!(metrics.filter_metrics.rg_fulltext_filtered, 2);
        assert_eq!(metrics.filter_metrics.rows_fulltext_filtered, 100);
    }

    #[tokio::test]
    async fn test_write_flat_read_with_fulltext_regex_index() {
        let mut env = TestEnv::new().await;
        let object_store = env.init_object_store_manager();
        let file_path = RegionFilePathFactory::new(FILE_DIR.to_string(), PathType::Bare);
        let metadata = Arc::new(fulltext_region_metadata());
        let row_group_size = 50;

        // Only rg0 holds `alpha`; every row group holds `code` and `status`.
        let flat_batches = vec![
            new_fulltext_record_batch_by_range("a", "code=alpha status", "quick brown fox", 0, 50),
            new_fulltext_record_batch_by_range(
                "b",
                "code=gamma status",
                "quick brown fox",
                50,
                100,
            ),
            new_fulltext_record_batch_by_range("c", "code=beta status", "lazy dog", 100, 150),
        ];
        let flat_source = new_flat_source_from_record_batches(flat_batches);
        let write_opts = WriteOptions {
            row_group_size,
            ..Default::default()
        };
        let indexer_builder = create_test_indexer_builder(
            &env,
            object_store.clone(),
            file_path.clone(),
            metadata.clone(),
        );
        let info = write_flat_sst(
            object_store.clone(),
            metadata.clone(),
            indexer_builder,
            file_path.clone(),
            flat_source,
            &write_opts,
        )
        .await;
        let handle = create_file_handle_from_sst_info(&info, &metadata);
        let cache = create_test_cache();

        let regex = |pattern: &str| {
            Expr::BinaryExpr(BinaryExpr {
                left: Box::new(col("text_bloom")),
                op: Operator::RegexMatch,
                right: Box::new(pattern.lit()),
            })
        };

        // The pattern's own `=` and ` ` bracket `alpha`, so it is the only probe:
        // rg1 and rg2 hold neither it nor a match. The class repetition keeps the
        // predicate a regex: `SimplifyExpressions` turns a literal pattern such as
        // `code=alpha status` into `LIKE '%code=alpha status%'` before the scan.
        let mut metrics = ReaderMetrics::default();
        let selection = fulltext_row_group_selection(
            &env,
            &object_store,
            &metadata,
            &handle,
            &cache,
            vec![regex("code=alpha [a-z]+")],
            &mut metrics,
        )
        .await
        .unwrap();
        assert_eq!(selection.row_group_count(), 1);
        assert_eq!(50, selection.get(0).unwrap().row_count());
        assert_eq!(metrics.filter_metrics.rg_total, 3);
        assert_eq!(metrics.filter_metrics.rg_fulltext_filtered, 2);
        assert_eq!(metrics.filter_metrics.rows_fulltext_filtered, 100);

        // `~ 'alpha'` can match with `alpha` inside a longer token, so it yields no
        // probe and no request, and every row group is read.
        let mut metrics = ReaderMetrics::default();
        let selection = fulltext_row_group_selection(
            &env,
            &object_store,
            &metadata,
            &handle,
            &cache,
            vec![regex("alpha")],
            &mut metrics,
        )
        .await
        .unwrap();
        assert_eq!(selection.row_group_count(), 3);
        assert_eq!(metrics.filter_metrics.rg_total, 3);
        assert_eq!(metrics.filter_metrics.rg_fulltext_filtered, 0);
        assert_eq!(metrics.filter_metrics.rows_fulltext_filtered, 0);
    }

    const POS_NAN: f64 = f64::from_bits(0x7ff8_0000_0000_0000);
    const NEG_NAN: f64 = f64::from_bits(0xfff8_0000_0000_0000);

    /// Rows of an SST with row groups of 4 rows.
    const FLOAT_NAN_VALUES: [f64; 18] = [
        // Row group 0 has no NaN.
        1.0, 2.0, 3.0, 4.0, //
        // Row groups 1 and 2 have a positive and a negative NaN.
        1.0, POS_NAN, 2.0, 3.0, //
        1.0, NEG_NAN, 2.0, 3.0, //
        // Row group 3 has only NaN values, so it has no min and max.
        POS_NAN, POS_NAN, POS_NAN, POS_NAN, //
        // Row group 4 is short and has no NaN.
        1.0, 2.0,
    ];

    /// Footer value of an SST with [FLOAT_NAN_VALUES] in the columns 1 and 2.
    const FLOAT_NAN_ROW_GROUPS: &str = concat!(
        r#"{"v":1,"row_groups":5,"#,
        r#""pos":{"1":[[1,1],[3,3]],"2":[[1,1],[3,3]]},"#,
        r#""neg":{"1":[[2,2]],"2":[[2,2]]}}"#
    );

    /// Writes rows of [float_region_metadata] to SSTs with row groups of 4 rows.
    async fn write_float_ssts(
        object_store: &ObjectStore,
        batches: Vec<RecordBatch>,
        flat_format: bool,
        write_opts: WriteOptions,
    ) -> Vec<SstInfo> {
        let write_opts = WriteOptions {
            row_group_size: 4,
            ..write_opts
        };
        let mut metrics = Metrics::new(WriteType::Flush);
        let mut writer = ParquetWriter::new_with_object_store(
            object_store.clone(),
            Arc::new(float_region_metadata()),
            IndexConfig::default(),
            NoopIndexBuilder,
            RegionFilePathFactory::new(FILE_DIR.to_string(), PathType::Bare),
            &mut metrics,
        )
        .await;
        let source = new_flat_source_from_record_batches(batches);
        let ssts = if flat_format {
            writer.write_all_flat(source, None, &write_opts).await
        } else {
            writer
                .write_all_flat_as_primary_key(source, None, &write_opts)
                .await
        };
        ssts.unwrap().into_iter().collect()
    }

    /// Splits `FLOAT_NAN_VALUES` into batches that don't line up with the row groups.
    fn float_nan_batches() -> Vec<RecordBatch> {
        let batch = new_float_record_batch("a", 0, &FLOAT_NAN_VALUES);
        vec![batch.slice(0, 3), batch.slice(3, 10), batch.slice(13, 5)]
    }

    /// Returns the values of the key that lists the row groups with NaN.
    fn float_nan_footer_values(metadata: &ParquetMetaData) -> Vec<Option<String>> {
        metadata
            .file_metadata()
            .key_value_metadata()
            .unwrap()
            .iter()
            .filter(|kv| kv.key == PARQUET_FLOAT_NAN_ROW_GROUPS_KEY)
            .map(|kv| kv.value.clone())
            .collect()
    }

    /// Row groups of an SST that a scan reads and the rows it returns.
    #[derive(Debug, PartialEq, Eq)]
    struct FloatScan {
        row_groups: Vec<usize>,
        rg_minmax_filtered: usize,
        num_rows: usize,
    }

    impl FloatScan {
        /// Scan of an SST with `total` row groups that must prune all except `row_groups`.
        fn new(total: usize, row_groups: &[usize], num_rows: usize) -> Self {
            Self {
                row_groups: row_groups.to_vec(),
                rg_minmax_filtered: total - row_groups.len(),
                num_rows,
            }
        }
    }

    async fn scan_float_sst(
        object_store: &ObjectStore,
        info: &SstInfo,
        filters: Vec<Expr>,
    ) -> FloatScan {
        let builder = ParquetReaderBuilder::new(
            FILE_DIR.to_string(),
            PathType::Bare,
            create_file_handle_from_sst_info(info, &Arc::new(float_region_metadata())),
            object_store.clone(),
        )
        .predicate(Some(Predicate::new(filters)));
        let mut metrics = ReaderMetrics::default();
        let input = builder.build_reader_input(&mut metrics).await.unwrap();

        let mut row_groups = Vec::new();
        let mut num_rows = 0;
        if let Some((context, selection)) = input {
            row_groups.extend(selection.iter().map(|(row_group, _)| *row_group));
            let mut reader = ParquetReader::new(Arc::new(context), selection)
                .await
                .unwrap();
            while let Some(batch) = reader.next_record_batch().await.unwrap() {
                num_rows += batch.num_rows();
            }
        }
        FloatScan {
            row_groups,
            rg_minmax_filtered: metrics.filter_metrics.rg_minmax_filtered,
            num_rows,
        }
    }

    /// Returns a literal of the type of the float field `column`.
    fn float_lit(column: &str, value: f64) -> Expr {
        match column {
            "f32" => lit(to_f32(value)),
            _ => lit(value),
        }
    }

    /// Only the row groups that hold a NaN lose the bound that the NaN exceeds. The others are
    /// pruned as usual.
    #[tokio::test]
    async fn test_float_nan_row_group_pruning() {
        let mut env = TestEnv::new().await;
        let object_store = env.init_object_store_manager();
        for (flat_format, encode_parallelism) in [(false, 1), (false, 4), (true, 1), (true, 4)] {
            let write_opts = WriteOptions {
                encode_parallelism,
                ..Default::default()
            };
            let ssts =
                write_float_ssts(&object_store, float_nan_batches(), flat_format, write_opts).await;
            assert_eq!(1, ssts.len());
            let info = &ssts[0];
            assert_eq!(5, info.num_row_groups);
            assert_eq!(
                vec![Some(FLOAT_NAN_ROW_GROUPS.to_string())],
                float_nan_footer_values(info.file_metadata.as_ref().unwrap())
            );

            for name in ["f32", "f64"] {
                let value = |value| float_lit(name, value);
                for (filters, expected) in [
                    // Positive NaN is above every other value.
                    (
                        vec![col(name).gt(value(10.0))],
                        FloatScan::new(5, &[1, 3], 5),
                    ),
                    (
                        vec![col(name).eq(value(POS_NAN))],
                        FloatScan::new(5, &[1, 3], 5),
                    ),
                    (
                        vec![col(name).gt_eq(value(4.0))],
                        FloatScan::new(5, &[0, 1, 3], 6),
                    ),
                    // Negative NaN is below every other value.
                    (
                        vec![col(name).lt(value(0.0))],
                        FloatScan::new(5, &[2, 3], 1),
                    ),
                    // The other bound of a row group with a NaN still prunes it.
                    (
                        vec![col(name).gt(value(3.5)), col(name).lt(value(3.8))],
                        FloatScan::new(5, &[0, 1, 3], 0),
                    ),
                ] {
                    let actual = scan_float_sst(&object_store, info, filters.clone()).await;
                    assert_eq!(
                        expected, actual,
                        "flat: {flat_format}, parallelism: {encode_parallelism}, {filters:?}"
                    );
                }
            }
        }
    }

    /// A file without NaN has no footer key, and all of its row groups can be pruned.
    #[tokio::test]
    async fn test_float_nan_absent_row_group_pruning() {
        let mut env = TestEnv::new().await;
        let object_store = env.init_object_store_manager();
        let batch = new_float_record_batch("a", 0, &[1.0, 2.0, 3.0, 4.0, -0.0, 5.0, 6.0, 7.0]);
        for (flat_format, encode_parallelism) in [(false, 1), (false, 4), (true, 1), (true, 4)] {
            let write_opts = WriteOptions {
                encode_parallelism,
                ..Default::default()
            };
            let ssts =
                write_float_ssts(&object_store, vec![batch.clone()], flat_format, write_opts).await;
            let info = &ssts[0];
            assert!(float_nan_footer_values(info.file_metadata.as_ref().unwrap()).is_empty());

            for name in ["f32", "f64"] {
                for (filter, expected) in [
                    (
                        col(name).gt(float_lit(name, 10.0)),
                        FloatScan::new(2, &[], 0),
                    ),
                    (
                        col(name).lt(float_lit(name, -1.0)),
                        FloatScan::new(2, &[], 0),
                    ),
                    (
                        col(name).gt(float_lit(name, 4.0)),
                        FloatScan::new(2, &[1], 3),
                    ),
                ] {
                    let actual = scan_float_sst(&object_store, info, vec![filter]).await;
                    assert_eq!(expected, actual, "flat: {flat_format}, column: {name}");
                }
            }
        }
    }

    /// Each file lists only its own row groups, which are numbered from its start.
    #[tokio::test]
    async fn test_float_nan_row_groups_of_multiple_files() {
        let mut env = TestEnv::new().await;
        let object_store = env.init_object_store_manager();
        for flat_format in [false, true] {
            let batches = vec![
                new_float_record_batch("a", 0, &[1.0, 1.0, 1.0, 1.0, 1.0, POS_NAN, 1.0, 1.0]),
                new_float_record_batch("b", 0, &[1.0; 8]),
                new_float_record_batch("c", 0, &[NEG_NAN, 1.0, 1.0, 1.0, 1.0, 1.0]),
            ];
            let write_opts = WriteOptions {
                max_file_size: Some(0),
                ..Default::default()
            };
            let ssts = write_float_ssts(&object_store, batches, flat_format, write_opts).await;
            assert_eq!(3, ssts.len());

            let footers: Vec<_> = ssts
                .iter()
                .flat_map(|info| {
                    let values = float_nan_footer_values(info.file_metadata.as_ref().unwrap());
                    assert!(values.len() <= 1);
                    [values.into_iter().next().flatten()]
                })
                .collect();
            assert_eq!(
                vec![
                    Some(
                        r#"{"v":1,"row_groups":2,"pos":{"1":[[1,1]],"2":[[1,1]]},"neg":{}}"#
                            .to_string()
                    ),
                    None,
                    Some(
                        r#"{"v":1,"row_groups":2,"pos":{},"neg":{"1":[[0,0]],"2":[[0,0]]}}"#
                            .to_string()
                    ),
                ],
                footers
            );

            for (info, above, below) in [
                (
                    &ssts[0],
                    FloatScan::new(2, &[1], 1),
                    FloatScan::new(2, &[], 0),
                ),
                (
                    &ssts[1],
                    FloatScan::new(2, &[], 0),
                    FloatScan::new(2, &[], 0),
                ),
                (
                    &ssts[2],
                    FloatScan::new(2, &[], 0),
                    FloatScan::new(2, &[0], 1),
                ),
            ] {
                let filters = vec![col("f64").gt(lit(10.0))];
                assert_eq!(above, scan_float_sst(&object_store, info, filters).await);
                let filters = vec![col("f64").lt(lit(0.0))];
                assert_eq!(below, scan_float_sst(&object_store, info, filters).await);
            }
        }
    }

    /// Replaces the footer value that lists the row groups with NaN, or removes the key.
    async fn replace_float_nan_footer(
        object_store: &ObjectStore,
        info: &mut SstInfo,
        value: Option<&str>,
    ) {
        let handle = create_file_handle_from_sst_info(info, &Arc::new(float_region_metadata()));
        let path = handle.file_path(FILE_DIR, PathType::Bare);
        let input = object_store.read(&path).await.unwrap().to_bytes();
        let reader = ParquetRecordBatchReaderBuilder::try_new(input).unwrap();
        let mut key_values = reader
            .metadata()
            .file_metadata()
            .key_value_metadata()
            .unwrap()
            .clone();
        key_values.retain(|kv| kv.key != PARQUET_FLOAT_NAN_ROW_GROUPS_KEY);
        if let Some(value) = value {
            key_values.push(KeyValue::new(
                PARQUET_FLOAT_NAN_ROW_GROUPS_KEY.to_string(),
                value.to_string(),
            ));
        }
        let props = WriterProperties::builder()
            .set_key_value_metadata(Some(key_values))
            .set_max_row_group_row_count(Some(4))
            .set_statistics_truncate_length(None)
            .build();
        let schema = reader.schema().clone();
        let mut output = Vec::new();
        let mut writer = ArrowWriter::try_new(&mut output, schema, Some(props)).unwrap();
        for batch in reader.build().unwrap() {
            writer.write(&batch.unwrap()).unwrap();
        }
        writer.close().unwrap();

        info.file_size = output.len() as u64;
        object_store.write(&path, output).await.unwrap();
    }

    /// Files written before the footer key was introduced are pruned as they always were, which
    /// loses the NaN of a row group with other values.
    #[tokio::test]
    async fn test_float_nan_missing_key_keeps_pruning() {
        let mut env = TestEnv::new().await;
        let object_store = env.init_object_store_manager();
        for flat_format in [false, true] {
            let mut ssts = write_float_ssts(
                &object_store,
                float_nan_batches(),
                flat_format,
                Default::default(),
            )
            .await;
            replace_float_nan_footer(&object_store, &mut ssts[0], None).await;

            for (filter, expected) in [
                (col("f64").gt(lit(10.0)), FloatScan::new(5, &[3], 4)),
                (col("f64").lt(lit(0.0)), FloatScan::new(5, &[3], 0)),
                (col("f64").gt_eq(lit(4.0)), FloatScan::new(5, &[0, 3], 5)),
            ] {
                let actual = scan_float_sst(&object_store, &ssts[0], vec![filter]).await;
                assert_eq!(expected, actual, "flat: {flat_format}");
            }
        }
    }

    /// If the row groups with NaN are not known, float columns prune nothing while the other
    /// columns still do.
    #[tokio::test]
    async fn test_float_nan_unusable_key_stops_float_pruning() {
        let mut env = TestEnv::new().await;
        let object_store = env.init_object_store_manager();
        for flat_format in [false, true] {
            for value in [
                "not json",
                r#"{"v":2,"row_groups":5,"pos":{},"neg":{}}"#,
                r#"{"v":1,"row_groups":4,"pos":{},"neg":{}}"#,
            ] {
                let mut ssts = write_float_ssts(
                    &object_store,
                    float_nan_batches(),
                    flat_format,
                    Default::default(),
                )
                .await;
                replace_float_nan_footer(&object_store, &mut ssts[0], Some(value)).await;

                let ts = |ts| lit(ScalarValue::TimestampMillisecond(Some(ts), None));
                for (filters, expected) in [
                    (
                        vec![col("f64").gt(lit(10.0))],
                        FloatScan::new(5, &[0, 1, 2, 3, 4], 5),
                    ),
                    (
                        vec![col("f32").lt(lit(0.0f32))],
                        FloatScan::new(5, &[0, 1, 2, 3, 4], 1),
                    ),
                    (vec![col("ts").lt(ts(8))], FloatScan::new(5, &[0, 1], 8)),
                    (
                        vec![col("f64").gt(lit(10.0)), col("ts").lt(ts(8))],
                        FloatScan::new(5, &[0, 1], 1),
                    ),
                ] {
                    let actual = scan_float_sst(&object_store, &ssts[0], filters.clone()).await;
                    assert_eq!(
                        expected, actual,
                        "flat: {flat_format}, footer: {value}, {filters:?}"
                    );
                }
            }
        }
    }

    /// A dynamic filter prunes one row group at a time, so it must look up the NaN values of the
    /// right row group.
    #[tokio::test]
    async fn test_float_nan_dynamic_filter_pruning() {
        let mut env = TestEnv::new().await;
        let object_store = env.init_object_store_manager();
        let metadata = Arc::new(float_region_metadata());
        let schema = metadata.schema.arrow_schema();
        for flat_format in [false, true] {
            let batches = vec![new_float_record_batch(
                "a",
                0,
                &[
                    1.0, 2.0, 3.0, 4.0, 1.0, POS_NAN, 2.0, 3.0, 1.0, 2.0, 3.0, 4.0,
                ],
            )];
            let ssts =
                write_float_ssts(&object_store, batches, flat_format, Default::default()).await;

            let index = schema.index_of("f64").unwrap();
            let dynamic_filter = Arc::new(DynamicFilterPhysicalExpr::new(
                vec![Arc::new(PhysicalColumn::new("f64", index))],
                physical_lit(true),
            ));
            let builder = ParquetReaderBuilder::new(
                FILE_DIR.to_string(),
                PathType::Bare,
                create_file_handle_from_sst_info(&ssts[0], &metadata),
                object_store.clone(),
            )
            .predicate(Some(Predicate::with_dyn_filters(
                vec![],
                vec![dynamic_filter.clone()],
            )));
            let mut metrics = ReaderMetrics::default();
            let (context, selection) = builder
                .build_reader_input(&mut metrics)
                .await
                .unwrap()
                .unwrap();
            // The filter keeps everything until it is updated.
            assert_eq!(3, selection.row_group_count());

            let context = Arc::new(context);
            for (filter, expected) in [
                (col("f64").gt(lit(10.0)), [false, true, false]),
                (col("f64").lt(lit(0.0)), [false, false, false]),
                (col("f64").gt(lit(3.0)), [true, true, true]),
            ] {
                let expr = Predicate::to_physical_expr(&filter, schema).unwrap();
                dynamic_filter.update(expr).unwrap();
                let mut kept = Vec::new();
                for row_group in 0..3 {
                    let range = FileRange::new(context.clone(), row_group, None);
                    kept.push(range.flat_reader(None, None).await.unwrap().is_some());
                }
                assert_eq!(
                    expected.as_slice(),
                    kept,
                    "flat: {flat_format}, filter: {filter}"
                );
            }
        }
    }
}
