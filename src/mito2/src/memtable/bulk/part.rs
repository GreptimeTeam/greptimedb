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

//! Bulk part encoder/decoder.

use std::collections::{HashMap, HashSet};
use std::ops::RangeInclusive;
use std::sync::Arc;
use std::time::{Duration, Instant};

use api::helper::{ColumnDataTypeWrapper, to_grpc_value};
use api::v1::bulk_wal_entry::Body;
use api::v1::{ArrowIpc, BulkWalEntry, Mutation, OpType, SemanticType};
use bytes::Bytes;
use common_grpc::flight::{FlightDecoder, FlightEncoder, FlightMessage};
use common_recordbatch::DfRecordBatch as RecordBatch;
use common_time::Timestamp;
use datafusion_common::Column;
use datafusion_common::pruning::PruningStatistics;
use datafusion_expr::utils::expr_to_columns;
use datatypes::arrow;
use datatypes::arrow::array::{
    Array, ArrayData, ArrayRef, BinaryArray, BooleanArray, DictionaryArray, MAX_INLINE_VIEW_LEN,
    OffsetSizeTrait, StringDictionaryBuilder, TimestampMicrosecondArray, TimestampMillisecondArray,
    TimestampNanosecondArray, TimestampSecondArray, UInt8Array, UInt32Array, UInt64Array,
};
use datatypes::arrow::compute::{SortColumn, SortOptions, concat_batches};
use datatypes::arrow::datatypes::{
    DataType as ArrowDataType, Field, Schema, SchemaRef, TimeUnit, UInt32Type,
};
use datatypes::data_type::DataType;
use datatypes::extension::json::align_schema_with_json_array;
use datatypes::prelude::{MutableVector, Vector};
use datatypes::value::ValueRef;
use datatypes::vectors::Helper;
use datatypes::vectors::json::{
    strip_remainder_shape_schema, strip_remainder_shapes, stripped_remainder_shapes,
};
use mito_codec::key_values::{KeyValue, KeyValues};
use mito_codec::row_converter::sparse::SparsePrimaryKeyValidator;
use mito_codec::row_converter::{PrimaryKeyCodec, SortField, build_primary_key_codec_with_fields};
use parquet::arrow::ArrowWriter;
use parquet::basic::{Compression, ZstdLevel};
use parquet::file::metadata::ParquetMetaData;
use parquet::file::properties::WriterProperties;
use smallvec::SmallVec;
use snafu::{OptionExt, ResultExt, ensure};
use store_api::codec::PrimaryKeyEncoding;
use store_api::metadata::{RegionMetadata, RegionMetadataRef};
use store_api::mito_engine_options::FloatFieldEncoding;
use store_api::storage::consts::PRIMARY_KEY_COLUMN_NAME;
use store_api::storage::{ColumnId, FileId, SequenceNumber, SequenceRange};

use crate::compaction::{collect_json2_rewrite_plans, rewrite_json2_batch, rewrite_json2_schema};
use crate::error::{
    self, ColumnNotFoundSnafu, ComputeArrowSnafu, CreateDefaultSnafu, DataTypeMismatchSnafu,
    EncodeMemtableSnafu, EncodeSnafu, InvalidMetadataSnafu, InvalidRequestSnafu,
    NewRecordBatchSnafu, Result,
};
use crate::memtable::bulk::context::{BulkIterContext, BulkIterContextRef};
use crate::memtable::bulk::part_reader::{BatchSource, BulkPartBatchIter, ParquetBulkPartIter};
use crate::memtable::bulk::tracked::{
    Derivation, MemoryUsage, TrackedRecordBatch, batches_estimated_size,
};
use crate::memtable::time_series::{ValueBuilder, Values};
use crate::memtable::{
    AllocTracker, BoxedRecordBatchIterator, EncodedData, MemScanMetrics, MemtableStats,
};
use crate::region::options::MergeMode;
use crate::sst::SeriesEstimator;
use crate::sst::file::{FileFormat, NarthexSamplePartMeta, NarthexSamplesMeta};
use crate::sst::index::IndexOutput;
use crate::sst::parquet::flat_format::primary_key_column_index;
use crate::sst::parquet::format::{PrimaryKeyArray, PrimaryKeyArrayBuilder};
use crate::sst::parquet::metadata::deduped_sst_marker;
use crate::sst::parquet::{
    COLUMN_INDEX_TRUNCATE_LENGTH, PARQUET_METADATA_KEY, RowGroupValueBytes, SstInfo,
    apply_column_compression, apply_float_field_encoding, apply_internal_column_encoding,
    large_value_fields, max_row_group_decoded_size, max_row_group_uncompressed_size,
    skip_statistics,
};

const INIT_DICT_VALUE_CAPACITY: usize = 8;

/// A raw bulk part in the memtable.
#[derive(Clone)]
pub struct BulkPart {
    pub batch: RecordBatch,
    pub max_timestamp: i64,
    pub min_timestamp: i64,
    /// Uniform sequence for external bulk writes, or the maximum row sequence
    /// for parts produced by [`BulkPartConverter`]. Rows need not share it.
    pub sequence: u64,
    /// Lower bound of row sequences. Slices may inherit a lower bound from
    /// their parent part rather than recomputing an exact minimum.
    pub min_sequence: SequenceNumber,
    pub timestamp_index: usize,
    pub raw_data: Option<ArrowIpc>,
}

impl TryFrom<BulkWalEntry> for BulkPart {
    type Error = error::Error;

    fn try_from(value: BulkWalEntry) -> std::result::Result<Self, Self::Error> {
        match value.body.expect("Entry payload should be present") {
            Body::ArrowIpc(ipc) => {
                let mut decoder = FlightDecoder::try_from_schema_bytes(&ipc.schema)
                    .context(error::ConvertBulkWalEntrySnafu)?;
                let batch = decoder
                    .try_decode_record_batch(&ipc.data_header, &ipc.payload)
                    .context(error::ConvertBulkWalEntrySnafu)?;
                Ok(Self {
                    batch,
                    max_timestamp: value.max_ts,
                    min_timestamp: value.min_ts,
                    sequence: value.sequence,
                    // Bulk WAL entries represent uniform-sequence external writes.
                    // Row mutations reconstruct their bounds through BulkPartConverter.
                    min_sequence: value.sequence,
                    timestamp_index: value.timestamp_index as usize,
                    raw_data: Some(ipc),
                })
            }
        }
    }
}

impl TryFrom<&BulkPart> for BulkWalEntry {
    type Error = error::Error;

    fn try_from(value: &BulkPart) -> Result<Self> {
        // A marked shape is the writer's, so the original IPC bytes of a client may carry a
        // forged one and can only be reused when the batch has no shape.
        let stripped = stripped_remainder_shapes(&value.batch).context(ComputeArrowSnafu)?;
        if stripped.is_none()
            && let Some(ipc) = &value.raw_data
        {
            return Ok(BulkWalEntry {
                sequence: value.sequence,
                max_ts: value.max_timestamp,
                min_ts: value.min_timestamp,
                timestamp_index: value.timestamp_index as u32,
                body: Some(Body::ArrowIpc(ipc.clone())),
            });
        }
        let batch = stripped.unwrap_or_else(|| value.batch.clone());
        let mut encoder = FlightEncoder::default();
        let schema_bytes = encoder.encode_schema(batch.schema().as_ref()).data_header;
        let [rb_data] = encoder
            .encode(FlightMessage::RecordBatch(batch))
            .try_into()
            .map_err(|_| {
                error::UnsupportedOperationSnafu {
                    err_msg: "create BulkWalEntry from RecordBatch with dictionary arrays",
                }
                .build()
            })?;
        Ok(BulkWalEntry {
            sequence: value.sequence,
            max_ts: value.max_timestamp,
            min_ts: value.min_timestamp,
            timestamp_index: value.timestamp_index as u32,
            body: Some(Body::ArrowIpc(ArrowIpc {
                schema: schema_bytes,
                data_header: rb_data.data_header,
                payload: rb_data.data_body,
            })),
        })
    }
}

impl BulkPart {
    /// Drops the in-memory JSON2 remainder shapes, if any.
    pub(crate) fn without_remainder_shapes(mut self) -> Result<Self> {
        if let Some(batch) = stripped_remainder_shapes(&self.batch).context(ComputeArrowSnafu)? {
            self.batch = batch;
            self.raw_data = None;
        }
        Ok(self)
    }

    pub(crate) fn schema(&self) -> SchemaRef {
        self.batch.schema()
    }

    pub(crate) fn estimated_size(&self) -> usize {
        record_batch_estimated_size(&self.batch)
    }

    pub(super) fn retained_size(&self) -> usize {
        batches_estimated_size(std::slice::from_ref(&self.batch))
    }

    pub(super) fn decoded_size(&self) -> usize {
        batch_decoded_size(&self.batch)
    }

    /// Returns the estimated series count in this BulkPart.
    /// This is calculated from the dictionary values count of the PrimaryKeyArray.
    pub fn estimated_series_count(&self) -> usize {
        let pk_column_idx = primary_key_column_index(self.batch.num_columns());
        let pk_column = self.batch.column(pk_column_idx);
        if let Some(dict_array) = pk_column.as_any().downcast_ref::<PrimaryKeyArray>() {
            dict_array.values().len()
        } else {
            0
        }
    }

    /// Creates MemtableStats from this BulkPart.
    pub fn to_memtable_stats(&self, region_metadata: &RegionMetadataRef) -> MemtableStats {
        self.stats_with_sizes(region_metadata, self.retained_size(), self.decoded_size())
    }

    pub(super) fn stats_with_sizes(
        &self,
        region_metadata: &RegionMetadataRef,
        estimated_bytes: usize,
        decoded_bytes: usize,
    ) -> MemtableStats {
        let ts_type = region_metadata.time_index_type();
        let min_ts = ts_type.create_timestamp(self.min_timestamp);
        let max_ts = ts_type.create_timestamp(self.max_timestamp);

        MemtableStats {
            estimated_bytes,
            decoded_bytes: Some(decoded_bytes),
            time_range: Some((min_ts, max_ts)),
            num_rows: self.num_rows(),
            num_ranges: 1,
            max_sequence: self.sequence,
            min_sequence: self.min_sequence,
            series_count: self.estimated_series_count(),
            put_only: false,
        }
    }

    /// Extracts inclusive bounds of the leading dense primary key column using `converter`.
    pub(crate) fn first_dense_pk_bounds_with_codec(
        &self,
        metadata: &RegionMetadata,
        converter: &dyn PrimaryKeyCodec,
    ) -> Option<(datatypes::value::Value, datatypes::value::Value)> {
        if metadata.primary_key_encoding != PrimaryKeyEncoding::Dense {
            return None;
        }
        let pk_index = primary_key_column_index(self.batch.num_columns());
        let (low, high) = BatchStats::extract_first_tag_bounds(&self.batch, pk_index, converter)?;
        crate::memtable::cmp_partition_values(&low, &high)?
            .is_le()
            .then_some((low, high))
    }

    /// Fills missing columns in the BulkPart batch with default values.
    ///
    /// This function checks if the batch schema matches the region metadata schema,
    /// and if there are missing columns, it fills them with default values (or null
    /// for nullable columns).
    ///
    /// # Arguments
    ///
    /// * `region_metadata` - The region metadata containing the expected schema
    pub fn fill_missing_columns(&mut self, region_metadata: &RegionMetadata) -> Result<()> {
        // Builds a map of existing columns in the batch
        let batch_schema = self.batch.schema();
        let batch_columns: HashSet<_> = batch_schema
            .fields()
            .iter()
            .map(|f| f.name().as_str())
            .collect();

        // Finds columns that need to be filled
        let mut columns_to_fill = Vec::new();
        for column_meta in &region_metadata.column_metadatas {
            // Sparse bulk batches already carry tags in the encoded primary key.
            if batch_columns.contains(PRIMARY_KEY_COLUMN_NAME)
                && column_meta.semantic_type == SemanticType::Tag
            {
                continue;
            }
            // TODO(yingwen): Returns error if it is impure default after we support filling
            // bulk insert request in the frontend
            if !batch_columns.contains(column_meta.column_schema.name.as_str()) {
                columns_to_fill.push(column_meta);
            }
        }

        if columns_to_fill.is_empty() {
            return Ok(());
        }

        let num_rows = self.batch.num_rows();

        let mut new_columns = Vec::new();
        let mut new_fields = Vec::new();

        // First, adds all existing columns
        new_fields.extend(batch_schema.fields().iter().cloned());
        new_columns.extend_from_slice(self.batch.columns());

        let region_id = region_metadata.region_id;
        // Then adds the missing columns with default values
        for column_meta in columns_to_fill {
            let default_vector = column_meta
                .column_schema
                .create_default_vector_for_write(num_rows)
                .context(CreateDefaultSnafu {
                    region_id,
                    column: &column_meta.column_schema.name,
                })?
                .with_context(|| InvalidRequestSnafu {
                    region_id,
                    reason: format!(
                        "column {} does not have default value",
                        column_meta.column_schema.name
                    ),
                })?;
            let arrow_array = default_vector.to_arrow_array();
            new_fields.push(Arc::new(
                Field::new(
                    column_meta.column_schema.name.clone(),
                    arrow_array.data_type().clone(),
                    column_meta.column_schema.is_nullable(),
                )
                .with_metadata(column_meta.column_schema.metadata().clone()),
            ));
            new_columns.push(arrow_array);
        }

        // Create a new schema and batch with the filled columns
        let new_schema = Arc::new(Schema::new(new_fields));
        let new_batch =
            RecordBatch::try_new(new_schema, new_columns).context(NewRecordBatchSnafu)?;

        // Update the batch
        self.batch = new_batch;

        // The raw data no longer matches the batch after filling missing
        // columns. Clears it so the WAL entry is re-encoded from the filled
        // batch, otherwise replaying the entry restores a batch without the
        // filled columns and the memtable rejects it.
        self.raw_data = None;

        Ok(())
    }

    /// Converts [BulkPart] to [Mutation] for fallback `write_bulk` implementation.
    pub(crate) fn to_mutation(&self, region_metadata: &RegionMetadataRef) -> Result<Mutation> {
        let batch = strip_remainder_shapes(self.batch.clone()).context(ComputeArrowSnafu)?;
        let vectors = region_metadata
            .schema
            .column_schemas()
            .iter()
            .map(|col| match batch.column_by_name(&col.name) {
                None => Ok(None),
                Some(col) => Helper::try_into_vector(col).map(Some),
            })
            .collect::<datatypes::error::Result<Vec<_>>>()
            .context(error::ComputeVectorSnafu)?;

        let rows = (0..self.num_rows())
            .map(|row_idx| {
                // `vectors` follows the region metadata order, which is also the order of the
                // row schema built below. The flat batch additionally carries the encoded
                // primary key, sequence and op type columns, which are not part of it.
                let values = vectors
                    .iter()
                    .map(|vector| match vector {
                        Some(vector) => to_grpc_value(vector.get(row_idx)),
                        None => api::v1::Value { value_data: None },
                    })
                    .collect::<Vec<_>>();
                api::v1::Row { values }
            })
            .collect::<Vec<_>>();

        let schema = region_metadata
            .column_metadatas
            .iter()
            .map(|c| {
                let (datatype, datatype_extension) =
                    ColumnDataTypeWrapper::try_from(c.column_schema.data_type.clone())?.to_parts();
                Ok(api::v1::ColumnSchema {
                    column_name: c.column_schema.name.clone(),
                    datatype: datatype as i32,
                    semantic_type: c.semantic_type as i32,
                    datatype_extension,
                    ..Default::default()
                })
            })
            .collect::<api::error::Result<Vec<_>>>()
            .context(error::ConvertColumnDataTypeSnafu {
                reason: "failed to convert region metadata to column schema",
            })?;

        let rows = api::v1::Rows { schema, rows };

        Ok(Mutation {
            op_type: OpType::Put as i32,
            sequence: self.sequence,
            rows: Some(rows),
            write_hint: None,
        })
    }

    pub fn timestamps(&self) -> &ArrayRef {
        self.batch.column(self.timestamp_index)
    }

    pub fn num_rows(&self) -> usize {
        self.batch.num_rows()
    }
}

/// Number of pushed parts [`UnorderedPart::coalesce_pending`] merges into one.
///
/// Every query concatenates all buffered parts across all columns, so its cost grows
/// with the part count. Small writes to a table with many regions leave each region
/// with thousands of tiny fragments before `compact_threshold` rows seal them; merging
/// every this many keeps the count near `compact_threshold / 64 + 64` or below.
const UNORDERED_COALESCE_PARTS: usize = 64;

/// Default row count below which a memtable can buffer a part in an [UnorderedPart].
pub(crate) const UNORDERED_PART_THRESHOLD: usize = 1024;

/// Default row count from which an [UnorderedPart] is merged into a sorted part.
pub(crate) const UNORDERED_COMPACT_THRESHOLD: usize = 4096;

/// A collection of small unordered bulk parts.
/// Used to batch small parts together before merging them into a sorted part.
pub struct UnorderedPart {
    /// Small bulk parts, each sorted, in no order relative to each other. The first
    /// `num_coalesced` parts are merges of pushed parts.
    parts: Vec<TrackedRecordBatch>,
    num_coalesced: usize,
    /// Total number of rows across all parts.
    total_rows: usize,
    pub(super) usage: MemoryUsage,
    /// Minimum timestamp across all parts.
    min_timestamp: i64,
    /// Maximum timestamp across all parts.
    max_timestamp: i64,
    /// Maximum sequence number across all parts.
    max_sequence: u64,
    /// Minimum sequence lower bound across all parts.
    min_sequence: SequenceNumber,
    /// Row count threshold for accepting parts (default: 1024).
    threshold: usize,
    /// Row count threshold for compacting (default: 4096).
    compact_threshold: usize,
}

impl Default for UnorderedPart {
    fn default() -> Self {
        Self::new()
    }
}

impl UnorderedPart {
    /// Creates a new empty UnorderedPart.
    pub fn new() -> Self {
        Self {
            parts: Vec::new(),
            num_coalesced: 0,
            total_rows: 0,
            usage: MemoryUsage::default(),
            min_timestamp: i64::MAX,
            max_timestamp: i64::MIN,
            max_sequence: 0,
            min_sequence: SequenceNumber::MAX,
            threshold: UNORDERED_PART_THRESHOLD,
            compact_threshold: UNORDERED_COMPACT_THRESHOLD,
        }
    }

    /// Sets the threshold for accepting parts into unordered_part.
    pub fn set_threshold(&mut self, threshold: usize) {
        self.threshold = threshold;
    }

    /// Sets the threshold for compacting unordered_part.
    pub fn set_compact_threshold(&mut self, compact_threshold: usize) {
        self.compact_threshold = compact_threshold;
    }

    /// Returns the threshold for accepting parts.
    pub fn threshold(&self) -> usize {
        self.threshold
    }

    /// Returns the compact threshold.
    pub fn compact_threshold(&self) -> usize {
        self.compact_threshold
    }

    /// Returns true if this part should accept the given row count.
    pub fn should_accept(&self, num_rows: usize) -> bool {
        num_rows < self.threshold
    }

    /// Returns true if this part should be compacted by row count.
    pub fn should_compact(&self) -> bool {
        self.total_rows >= self.compact_threshold
    }

    /// Returns the total estimated uncompressed bytes across all parts.
    pub(crate) fn estimated_bytes(&self) -> usize {
        self.usage.bytes
    }

    /// Returns the sequence interval occupied by pending small writes.
    pub(crate) fn sequence_bounds(&self) -> Option<(SequenceNumber, SequenceNumber)> {
        (!self.is_empty()).then_some((self.min_sequence, self.max_sequence))
    }

    /// Adds a BulkPart to this unordered collection.
    pub fn push(&mut self, part: BulkPart) {
        self.push_tracked(TrackedRecordBatch::new(
            part,
            &Arc::new(AllocTracker::new(None)),
            &mut Derivation::default(),
        ));
    }

    pub(super) fn push_tracked(&mut self, tracked: TrackedRecordBatch) {
        let part = &tracked.part;
        self.total_rows += part.num_rows();
        self.usage.add(&tracked.memory);
        self.min_timestamp = self.min_timestamp.min(part.min_timestamp);
        self.max_timestamp = self.max_timestamp.max(part.max_timestamp);
        self.max_sequence = self.max_sequence.max(part.sequence);
        self.min_sequence = self.min_sequence.min(part.min_sequence);
        self.parts.push(tracked);
    }

    /// Returns the total number of rows across all parts.
    pub fn num_rows(&self) -> usize {
        self.total_rows
    }

    /// Returns true if there are no parts.
    pub fn is_empty(&self) -> bool {
        self.parts.is_empty()
    }

    /// Returns the number of parts in this collection.
    pub fn num_parts(&self) -> usize {
        self.parts.len()
    }

    /// Returns true if enough parts were pushed since the last merge to merge them.
    pub(crate) fn should_coalesce(&self) -> bool {
        self.parts.len() - self.num_coalesced >= UNORDERED_COALESCE_PARTS
    }

    /// Merges the parts pushed since the last merge into one sorted part.
    pub(super) fn coalesce_pending(
        &mut self,
        metadata: &RegionMetadataRef,
        tracker: &Arc<AllocTracker>,
    ) -> Result<()> {
        debug_assert!(self.should_coalesce());
        let pending = &self.parts[self.num_coalesced..];
        let batch = concat_and_sort_parts(pending, metadata)?;
        // Safety: should_coalesce requires at least 64 pending parts.
        let part = BulkPart {
            batch,
            max_timestamp: pending.iter().map(|x| x.part.max_timestamp).max().unwrap(),
            min_timestamp: pending.iter().map(|x| x.part.min_timestamp).min().unwrap(),
            sequence: pending.iter().map(|x| x.part.sequence).max().unwrap(),
            min_sequence: pending.iter().map(|x| x.part.min_sequence).min().unwrap(),
            timestamp_index: pending[0].part.timestamp_index,
            raw_data: None,
        };
        let tracked = TrackedRecordBatch::new(part, tracker, &mut Derivation::unordered(pending));
        for input in pending {
            self.usage.remove(&input.memory);
        }
        self.usage.add(&tracked.memory);
        self.parts.truncate(self.num_coalesced);
        self.parts.push(tracked);
        self.num_coalesced += 1;
        Ok(())
    }

    /// Concatenates and sorts all parts into a single RecordBatch.
    /// Returns None if the collection is empty.
    pub fn concat_and_sort(&self, metadata: &RegionMetadataRef) -> Result<Option<RecordBatch>> {
        if self.parts.is_empty() {
            return Ok(None);
        }
        concat_and_sort_parts(&self.parts, metadata).map(Some)
    }

    /// Converts all parts into a single sorted BulkPart.
    /// Returns None if the collection is empty.
    pub fn to_bulk_part(&self, metadata: &RegionMetadataRef) -> Result<Option<BulkPart>> {
        let Some(sorted_batch) = self.concat_and_sort(metadata)? else {
            return Ok(None);
        };

        let timestamp_index = self.parts[0].part.timestamp_index;

        Ok(Some(BulkPart {
            batch: sorted_batch,
            max_timestamp: self.max_timestamp,
            min_timestamp: self.min_timestamp,
            sequence: self.max_sequence,
            min_sequence: self.min_sequence,
            timestamp_index,
            raw_data: None,
        }))
    }

    /// Returns the buffered parts in push order.
    pub(super) fn parts(&self) -> &[TrackedRecordBatch] {
        &self.parts
    }

    /// Clears all parts from this collection.
    pub fn clear(&mut self) {
        self.parts.clear();
        self.num_coalesced = 0;
        self.total_rows = 0;
        self.usage = MemoryUsage::default();
        self.min_timestamp = i64::MAX;
        self.max_timestamp = i64::MIN;
        self.max_sequence = 0;
        self.min_sequence = SequenceNumber::MAX;
    }
}

/// Concatenates non-empty sorted `parts` and sorts the result.
fn concat_and_sort_parts(
    parts: &[TrackedRecordBatch],
    metadata: &RegionMetadataRef,
) -> Result<RecordBatch> {
    if parts.len() == 1 {
        // If there's only one part, return its batch directly
        return Ok(parts[0].part.batch.clone());
    }

    let batches = parts
        .iter()
        .map(|part| {
            stripped_remainder_shapes(&part.part.batch)
                .map(|batch| batch.unwrap_or_else(|| part.part.batch.clone()))
                .context(ComputeArrowSnafu)
        })
        .collect::<Result<Vec<_>>>()?;
    let schemas = batches
        .iter()
        .map(|batch| (batch.schema(), batch.num_rows() as u64))
        .collect::<Vec<_>>();
    let plans = collect_json2_rewrite_plans(metadata, &schemas)?;

    debug_assert!(
        batches
            .windows(2)
            .all(|w| rewrite_json2_schema(&w[0].schema(), &plans)
                == rewrite_json2_schema(&w[1].schema(), &plans))
    );
    let schema = rewrite_json2_schema(&batches[0].schema(), &plans);

    let batches = batches
        .into_iter()
        .map(|batch| rewrite_json2_batch(batch, &plans))
        .collect::<Result<Vec<_>>>()?;
    let concatenated = concat_batches(&schema, &batches).context(ComputeArrowSnafu)?;

    // Sort the concatenated batch
    sort_primary_key_record_batch(&concatenated)
}

/// More accurate estimation of the size of a record batch.
pub fn record_batch_estimated_size(batch: &RecordBatch) -> usize {
    batch
        .columns()
        .iter()
        // If can not get slice memory size, assume 0 here.
        .map(|c| c.to_data().get_slice_memory_size().unwrap_or(0))
        .sum()
}

// A filtered view can retain a whole IPC buffer. Size reads by the selected values,
// counting repeated references once per row and inline bytes only in the descriptor.
fn batch_decoded_size(batch: &RecordBatch) -> usize {
    batch
        .columns()
        .iter()
        .map(|column| decoded_size(&column.to_data()))
        .sum()
}

pub(super) fn decoded_size(data: &ArrayData) -> usize {
    let validity = data.nulls().map_or(0, |_| data.len().div_ceil(8));
    if let Some(width) = data.data_type().primitive_width() {
        return validity + width * data.len();
    }

    match data.data_type() {
        ArrowDataType::Utf8View | ArrowDataType::BinaryView => {
            let mut bytes = validity + 16 * data.len();
            // Inline-only views (often Variant metadata) have no payload to scan.
            if data.buffers().len() == 1 {
                return bytes;
            }

            let views = &data.buffer::<u128>(0)[..data.len()];
            if let Some(nulls) = data.nulls().filter(|n| n.null_count() != 0) {
                for i in nulls.valid_indices() {
                    let len = views[i] as u32;
                    if len > MAX_INLINE_VIEW_LEN {
                        bytes += len as usize;
                    }
                }
            } else {
                // Keep the common loop free of validity checks so it can vectorize.
                for &view in views {
                    let len = view as u32;
                    if len > MAX_INLINE_VIEW_LEN {
                        bytes += len as usize;
                    }
                }
            }
            bytes
        }
        ArrowDataType::Struct(_) => {
            validity + data.child_data().iter().map(decoded_size).sum::<usize>()
        }
        ArrowDataType::List(_) | ArrowDataType::Map(_, _) => validity + list_bytes::<i32>(data),
        ArrowDataType::LargeList(_) => validity + list_bytes::<i64>(data),
        ArrowDataType::FixedSizeList(_, width) => {
            let width = *width as usize;
            validity
                + decoded_size(
                    &data.child_data()[0].slice(data.offset() * width, data.len() * width),
                )
        }
        ArrowDataType::ListView(_) => validity + list_view_bytes::<i32>(data),
        ArrowDataType::LargeListView(_) => validity + list_view_bytes::<i64>(data),
        ArrowDataType::Dictionary(key, value)
            if **key == ArrowDataType::UInt32
                && matches!(**value, ArrowDataType::Binary | ArrowDataType::Utf8) =>
        {
            validity + 4 * data.len() + selected_dictionary_bytes(data)
        }
        _ => data.get_slice_memory_size().unwrap_or(0),
    }
}

// Slicing a list leaves its child array unsliced.
fn list_bytes<O: OffsetSizeTrait>(data: &ArrayData) -> usize {
    let offsets = data.buffer::<O>(0);
    let start = offsets[0].as_usize();
    let len = offsets[data.len()].as_usize() - start;
    size_of::<O>() * (data.len() + 1) + decoded_size(&data.child_data()[0].slice(start, len))
}

fn list_view_bytes<O: OffsetSizeTrait>(data: &ArrayData) -> usize {
    let offsets = data.buffer::<O>(0);
    let sizes = data.buffer::<O>(1);
    let child = &data.child_data()[0];
    let mut bytes = 2 * size_of::<O>() * data.len();
    // Views may repeat or reorder children. Batch adjacent ranges into one slice.
    let mut start = 0;
    let mut end = 0;
    for i in 0..data.len() {
        if data.is_null(i) || sizes[i].as_usize() == 0 {
            continue;
        }
        let offset = offsets[i].as_usize();
        if offset != end {
            if end > start {
                bytes += decoded_size(&child.slice(start, end - start));
            }
            start = offset;
        }
        end = offset + sizes[i].as_usize();
    }
    if end > start {
        bytes += decoded_size(&child.slice(start, end - start));
    }
    bytes
}

// Filtering a tag or encoded primary key retains the entire dictionary. Size the
// compact dictionary used by this fragment, including its final offset.
fn selected_dictionary_bytes(data: &ArrayData) -> usize {
    let values = &data.child_data()[0];
    if data.null_count() == data.len() {
        return 4;
    }
    let offsets = values.buffer::<i32>(0);
    let keys = &data.buffer::<u32>(0)[..data.len()];
    let (count, payload) = if values.len() == 1 {
        (1, (offsets[1] - offsets[0]) as usize)
    } else if data.null_count() == 0 && dictionary_keys_strictly_increasing(keys) {
        let start = keys[0] as usize;
        let end = keys[keys.len() - 1] as usize + 1;
        let bytes = if end - start == keys.len() {
            (offsets[end] - offsets[start]) as usize
        } else {
            keys.iter()
                .map(|&key| dictionary_value_len(offsets, key))
                .sum()
        };
        (keys.len(), bytes)
    } else {
        distinct_dictionary_bytes(data, keys, offsets)
    };
    let validity = if values.nulls().is_some() {
        count.div_ceil(8)
    } else {
        0
    };
    validity + 4 * (count + 1) + payload
}

fn dictionary_value_len(offsets: &[i32], key: u32) -> usize {
    let i = key as usize;
    (offsets[i + 1] - offsets[i]) as usize
}

// Reject repeated ranges cheaply. A non-short-circuit reduction lets LLVM
// vectorize the check for ordered, high-cardinality keys.
fn dictionary_keys_strictly_increasing(keys: &[u32]) -> bool {
    (keys[keys.len() - 1] as usize).saturating_sub(keys[0] as usize) >= keys.len() - 1
        && keys
            .windows(2)
            .fold(true, |sorted, pair| sorted & (pair[0] < pair[1]))
}

fn distinct_dictionary_bytes(data: &ArrayData, keys: &[u32], offsets: &[i32]) -> (usize, usize) {
    let cardinality = data.child_data()[0].len();
    let mut seen = SmallVec::<[u64; 4]>::from_elem(0, cardinality.div_ceil(64));
    let mut count = 0;
    let mut bytes = 0;
    for (i, &key) in keys.iter().enumerate() {
        if data.is_null(i) {
            continue;
        }
        let word = &mut seen[key as usize / 64];
        let bit = 1u64 << (key % 64);
        if *word & bit == 0 {
            *word |= bit;
            bytes += dictionary_value_len(offsets, key);
            count += 1;
            if count == cardinality {
                break;
            }
        }
    }
    (count, bytes)
}

/// Primary key column builder for handling strings specially.
enum PrimaryKeyColumnBuilder {
    /// String dictionary builder for string types.
    StringDict(StringDictionaryBuilder<UInt32Type>),
    /// Generic mutable vector for other types.
    Vector(Box<dyn MutableVector>),
}

impl PrimaryKeyColumnBuilder {
    /// Appends a value to the builder.
    fn push_value_ref(&mut self, value: ValueRef) -> Result<()> {
        match self {
            PrimaryKeyColumnBuilder::StringDict(builder) => {
                if let Some(s) = value.try_into_string().context(DataTypeMismatchSnafu)? {
                    // We know the value is a string.
                    builder.append_value(s);
                } else {
                    builder.append_null();
                }
            }
            PrimaryKeyColumnBuilder::Vector(builder) => {
                builder.push_value_ref(&value);
            }
        }
        Ok(())
    }

    /// Converts the builder to an ArrayRef.
    fn into_arrow_array(self) -> ArrayRef {
        match self {
            PrimaryKeyColumnBuilder::StringDict(mut builder) => Arc::new(builder.finish()),
            PrimaryKeyColumnBuilder::Vector(mut builder) => builder.to_vector().to_arrow_array(),
        }
    }
}

/// Converter that converts structs into [BulkPart].
pub struct BulkPartConverter {
    /// Schema of the converted batch.
    schema: SchemaRef,
    /// Primary key codec for encoding keys
    primary_key_codec: Arc<dyn PrimaryKeyCodec>,
    /// Buffer for encoding primary key.
    key_buf: Vec<u8>,
    /// Primary key array builder.
    key_array_builder: PrimaryKeyArrayBuilder,
    /// Whether any input key was supplied pre-encoded and still needs validation.
    has_pre_encoded_keys: bool,
    /// Builders for non-primary key columns.
    value_builder: ValueBuilder,
    /// Builders for individual primary key columns.
    /// The order of builders is the same as the order of primary key columns in the region metadata.
    primary_key_column_builders: Vec<PrimaryKeyColumnBuilder>,

    /// Max timestamp value.
    max_ts: i64,
    /// Min timestamp value.
    min_ts: i64,
    /// Max sequence number.
    max_sequence: SequenceNumber,
    /// Min sequence number.
    min_sequence: SequenceNumber,
}

impl BulkPartConverter {
    /// Creates a new converter.
    ///
    /// If `store_primary_key_columns` is true and the encoding is not sparse encoding, it
    /// stores primary key columns in arrays additionally.
    pub fn new(
        region_metadata: &RegionMetadataRef,
        schema: SchemaRef,
        capacity: usize,
        primary_key_codec: Arc<dyn PrimaryKeyCodec>,
        store_primary_key_columns: bool,
    ) -> Self {
        debug_assert_eq!(
            region_metadata.primary_key_encoding,
            primary_key_codec.encoding()
        );

        let primary_key_column_builders = if store_primary_key_columns
            && region_metadata.primary_key_encoding != PrimaryKeyEncoding::Sparse
        {
            new_primary_key_column_builders(region_metadata, capacity)
        } else {
            Vec::new()
        };

        Self {
            schema,
            primary_key_codec,
            key_buf: Vec::new(),
            key_array_builder: PrimaryKeyArrayBuilder::new(),
            has_pre_encoded_keys: false,
            value_builder: ValueBuilder::new(region_metadata, capacity),
            primary_key_column_builders,
            min_ts: i64::MAX,
            max_ts: i64::MIN,
            max_sequence: SequenceNumber::MIN,
            min_sequence: SequenceNumber::MAX,
        }
    }

    /// Enables remainder shape capture on JSON2 fields with a paths index.
    pub(crate) fn enable_indexed_json2_remainder_shape_capture(&mut self) {
        self.value_builder.enable_json2_remainder_shape_capture();
    }

    #[cfg(test)]
    pub(crate) fn enable_json2_remainder_shape_capture(&mut self) {
        self.value_builder
            .enable_json2_remainder_shape_capture_for_all_fields();
    }

    /// Appends a [KeyValues] into the converter.
    pub fn append_key_values(&mut self, key_values: &KeyValues) -> Result<()> {
        for kv in key_values.iter() {
            self.append_key_value(&kv)?;
        }

        Ok(())
    }

    /// Appends a [KeyValue] to builders.
    ///
    /// Metric-sparse hints carry encoded keys; raw tags use the destination codec.
    fn append_key_value(&mut self, kv: &KeyValue) -> Result<()> {
        // Handles primary key based on encoding type
        if kv.primary_key_encoding() == PrimaryKeyEncoding::Sparse {
            ensure!(
                self.primary_key_codec.encoding() == PrimaryKeyEncoding::Sparse,
                error::InvalidRecordBatchSnafu {
                    reason: "pre-encoded primary keys require a sparse destination layout",
                }
            );
            // For sparse encoding, the primary key is already encoded in the KeyValue
            // Gets the first (and only) primary key value which contains the encoded key
            let mut primary_keys = kv.primary_keys();
            if let Some(encoded) = primary_keys
                .next()
                .context(ColumnNotFoundSnafu {
                    column: PRIMARY_KEY_COLUMN_NAME,
                })?
                .try_into_binary()
                .context(DataTypeMismatchSnafu)?
            {
                self.key_array_builder
                    .append(encoded)
                    .context(ComputeArrowSnafu)?;
                self.has_pre_encoded_keys = true;
            } else {
                return error::InvalidRecordBatchSnafu {
                    reason: "encoded metric primary key must not be null",
                }
                .fail();
            }
        } else {
            // Encode raw primary key columns with the destination codec.
            self.key_buf.clear();
            self.primary_key_codec
                .encode_key_value(kv, &mut self.key_buf)
                .context(EncodeSnafu)?;
            self.key_array_builder
                .append(&self.key_buf)
                .context(ComputeArrowSnafu)?;
        };

        // If storing primary key columns, append values to individual builders
        if !self.primary_key_column_builders.is_empty() {
            for (builder, pk_value) in self
                .primary_key_column_builders
                .iter_mut()
                .zip(kv.primary_keys())
            {
                builder.push_value_ref(pk_value)?;
            }
        }

        // Pushes other columns.
        self.value_builder.push(
            kv.timestamp(),
            kv.sequence(),
            kv.op_type() as u8,
            kv.fields(),
        );

        // Updates statistics
        // Safety: timestamp of kv must be both present and a valid timestamp value.
        let ts = kv
            .timestamp()
            .try_into_timestamp()
            .unwrap()
            .unwrap()
            .value();
        self.min_ts = self.min_ts.min(ts);
        self.max_ts = self.max_ts.max(ts);
        self.max_sequence = self.max_sequence.max(kv.sequence());
        self.min_sequence = self.min_sequence.min(kv.sequence());

        Ok(())
    }

    /// Converts buffered content into a [BulkPart].
    ///
    /// It sorts the record batch by (primary key, timestamp, sequence desc).
    pub fn convert(mut self) -> Result<BulkPart> {
        let values = Values::from(self.value_builder);
        let mut columns =
            Vec::with_capacity(4 + values.fields.len() + self.primary_key_column_builders.len());

        // Build primary key column arrays if enabled.
        for builder in self.primary_key_column_builders {
            columns.push(builder.into_arrow_array());
        }
        // Then fields columns.
        columns.extend(values.fields.iter().map(|field| field.to_arrow_array()));
        // Time index.
        let timestamp_index = columns.len();
        columns.push(values.timestamp.to_arrow_array());
        // Primary key.
        let pk_array = self.key_array_builder.finish();
        if self.has_pre_encoded_keys {
            validate_sparse_dictionary(&pk_array)?;
        }
        columns.push(Arc::new(pk_array));
        // Sequence and op type.
        columns.push(values.sequence.to_arrow_array());
        columns.push(values.op_type.to_arrow_array());

        // The actual datatype of JSON array is data oriented, not to be derived from the Region
        // metadata, which is static. So here we have to align the schema.
        let schema = align_schema_with_json_array(self.schema, &columns);
        let batch = RecordBatch::try_new(schema, columns).context(NewRecordBatchSnafu)?;
        // Sorts the record batch.
        let batch = sort_primary_key_record_batch(&batch)?;

        Ok(BulkPart {
            batch,
            max_timestamp: self.max_ts,
            min_timestamp: self.min_ts,
            sequence: self.max_sequence,
            min_sequence: self.min_sequence,
            timestamp_index,
            raw_data: None,
        })
    }
}

/// Validates each referenced key once; sliced dictionaries may retain unused invalid values.
fn validate_sparse_dictionary(keys: &PrimaryKeyArray) -> Result<()> {
    let values = keys
        .values()
        .as_any()
        .downcast_ref::<BinaryArray>()
        .context(error::InvalidRecordBatchSnafu {
            reason: "encoded primary keys must be binary",
        })?;
    ensure!(
        keys.logical_null_count() == 0,
        error::InvalidRecordBatchSnafu {
            reason: "encoded primary key must not be null",
        }
    );
    let mut validated = vec![false; values.len()];
    let mut validator = SparsePrimaryKeyValidator::default();
    for &index in keys.keys().values() {
        let index = index as usize;
        if !validated[index] {
            validator
                .validate(values.value(index))
                .context(EncodeSnafu)?;
            validated[index] = true;
        }
    }
    Ok(())
}

fn new_primary_key_column_builders(
    metadata: &RegionMetadata,
    capacity: usize,
) -> Vec<PrimaryKeyColumnBuilder> {
    metadata
        .primary_key_columns()
        .map(|col| {
            if col.column_schema.data_type.is_string() {
                PrimaryKeyColumnBuilder::StringDict(StringDictionaryBuilder::with_capacity(
                    capacity,
                    INIT_DICT_VALUE_CAPACITY,
                    capacity,
                ))
            } else {
                PrimaryKeyColumnBuilder::Vector(
                    col.column_schema.data_type.create_mutable_vector(capacity),
                )
            }
        })
        .collect()
}

/// Sorts the record batch with primary key format.
pub fn sort_primary_key_record_batch(batch: &RecordBatch) -> Result<RecordBatch> {
    let indices = if let Some(indices) = try_sort_primary_key_indices(batch)? {
        indices
    } else {
        lexsort_primary_key_indices(batch)?
    };

    datatypes::arrow::compute::take_record_batch(batch, &indices).context(ComputeArrowSnafu)
}

/// Sorts the known, non-null primary-key layout without comparing encoded keys for every row.
///
/// Returns `None` if the batch does not have the exact layout supported by this fast path.
fn try_sort_primary_key_indices(batch: &RecordBatch) -> Result<Option<UInt32Array>> {
    let total_columns = batch.num_columns();
    let timestamp = batch.column(total_columns - 4);
    let primary_key = batch.column(total_columns - 3);
    let sequence = batch.column(total_columns - 2);

    let Some(primary_key) = primary_key
        .as_any()
        .downcast_ref::<DictionaryArray<UInt32Type>>()
    else {
        return Ok(None);
    };
    let Some(sequence) = sequence.as_any().downcast_ref::<UInt64Array>() else {
        return Ok(None);
    };

    if batch.num_rows() > u32::MAX as usize
        || primary_key.null_count() != 0
        || primary_key.values().data_type() != &ArrowDataType::Binary
        || primary_key.values().null_count() != 0
        || primary_key.values().len() > batch.num_rows()
        || timestamp.null_count() != 0
        || sequence.null_count() != 0
    {
        return Ok(None);
    }

    let indices = match timestamp.data_type() {
        ArrowDataType::Timestamp(TimeUnit::Second, _) => timestamp
            .as_any()
            .downcast_ref::<TimestampSecondArray>()
            .map(|timestamp| sort_primary_key_indices(primary_key, timestamp.values(), sequence)),
        ArrowDataType::Timestamp(TimeUnit::Millisecond, _) => timestamp
            .as_any()
            .downcast_ref::<TimestampMillisecondArray>()
            .map(|timestamp| sort_primary_key_indices(primary_key, timestamp.values(), sequence)),
        ArrowDataType::Timestamp(TimeUnit::Microsecond, _) => timestamp
            .as_any()
            .downcast_ref::<TimestampMicrosecondArray>()
            .map(|timestamp| sort_primary_key_indices(primary_key, timestamp.values(), sequence)),
        ArrowDataType::Timestamp(TimeUnit::Nanosecond, _) => timestamp
            .as_any()
            .downcast_ref::<TimestampNanosecondArray>()
            .map(|timestamp| sort_primary_key_indices(primary_key, timestamp.values(), sequence)),
        _ => None,
    };

    indices.transpose()
}

/// Computes sorted row indices by ranking dictionary values, scattering rows into primary-key
/// buckets, and sorting only buckets that are not already ordered by time and sequence.
fn sort_primary_key_indices(
    primary_key: &PrimaryKeyArray,
    timestamps: &[i64],
    sequences: &UInt64Array,
) -> Result<UInt32Array> {
    debug_assert_eq!(primary_key.len(), timestamps.len());
    debug_assert_eq!(primary_key.len(), sequences.len());
    debug_assert_eq!(primary_key.null_count(), 0);
    debug_assert_eq!(primary_key.values().null_count(), 0);
    debug_assert_eq!(sequences.null_count(), 0);

    // Ranks compare in the same order as the dictionary values. Equal dictionary values receive
    // the same rank, which is required because Arrow dictionary concatenation only deduplicates
    // values on a best-effort basis.
    let value_ranks = datatypes::arrow::compute::rank(
        primary_key.values().as_ref(),
        Some(SortOptions {
            descending: false,
            nulls_first: true,
        }),
    )
    .context(ComputeArrowSnafu)?;

    // A rank is at most the number of dictionary values. It is not necessarily dense when the
    // dictionary contains duplicate values, so keep one extra slot and allow empty buckets.
    let mut counts = vec![0usize; value_ranks.len() + 1];
    for &key in primary_key.keys().values() {
        counts[value_ranks[key as usize] as usize] += 1;
    }

    let mut bucket_offsets = vec![0usize; counts.len()];
    let mut offset = 0;
    for (bucket_offset, &count) in bucket_offsets.iter_mut().zip(&counts) {
        *bucket_offset = offset;
        offset += count;
    }

    // Scatter in input order. This preserves already sorted runs within each primary key.
    let mut next_offsets = bucket_offsets.clone();
    let mut indices = vec![0u32; primary_key.len()];
    for (row, &key) in primary_key.keys().values().iter().enumerate() {
        let rank = value_ranks[key as usize] as usize;
        indices[next_offsets[rank]] = row as u32;
        next_offsets[rank] += 1;
    }

    let sequences = sequences.values();
    for (&start, count) in bucket_offsets.iter().zip(counts) {
        let end = start + count;
        let bucket = &mut indices[start..end];
        if !bucket.is_sorted_by(|left, right| {
            compare_time_sequence(timestamps, sequences, *left, *right).is_le()
        }) {
            bucket.sort_unstable_by(|left, right| {
                compare_time_sequence(timestamps, sequences, *left, *right)
            });
        }
    }

    Ok(UInt32Array::from(indices))
}

#[inline]
fn compare_time_sequence(
    timestamps: &[i64],
    sequences: &[u64],
    left: u32,
    right: u32,
) -> std::cmp::Ordering {
    let left = left as usize;
    let right = right as usize;
    timestamps[left]
        .cmp(&timestamps[right])
        .then_with(|| sequences[right].cmp(&sequences[left]))
}

fn lexsort_primary_key_indices(batch: &RecordBatch) -> Result<UInt32Array> {
    let total_columns = batch.num_columns();
    let sort_columns = vec![
        // Primary key column (ascending)
        SortColumn {
            values: batch.column(total_columns - 3).clone(),
            options: Some(SortOptions {
                descending: false,
                nulls_first: true,
            }),
        },
        // Time index column (ascending)
        SortColumn {
            values: batch.column(total_columns - 4).clone(),
            options: Some(SortOptions {
                descending: false,
                nulls_first: true,
            }),
        },
        // Sequence column (descending)
        SortColumn {
            values: batch.column(total_columns - 2).clone(),
            options: Some(SortOptions {
                descending: true,
                nulls_first: true,
            }),
        },
    ];

    datatypes::arrow::compute::lexsort_to_indices(&sort_columns, None).context(ComputeArrowSnafu)
}

/// Converts an unordered `BulkPart` with raw tags or encoded primary keys into a `BulkPart`
/// with the same format as produced by [BulkPartConverter].
///
/// This function takes a `BulkPart` where:
/// - Raw primary key columns are stored individually and encoded with the destination codec
/// - Sparse destinations also accept encoded keys in a `__primary_key` column
/// - The batch may not be sorted
///
/// And produces a `BulkPart` where:
/// - Primary key columns are optionally stored (depending on `store_primary_key_columns` and encoding)
/// - An encoded `__primary_key` dictionary column is present
/// - The batch is sorted by (primary_key, timestamp, sequence desc)
///
/// # Arguments
///
/// * `part` - The input `BulkPart` to convert
/// * `region_metadata` - Region metadata containing schema information
/// * `primary_key_codec` - Codec for encoding primary keys
/// * `schema` - Target schema for the output batch
/// * `store_primary_key_columns` - If true and encoding is not sparse, stores individual primary key columns
///
/// # Returns
///
/// Returns `None` if the input part has no rows, otherwise returns a new `BulkPart` with
/// encoded primary keys and sorted data.
pub fn convert_bulk_part(
    part: BulkPart,
    region_metadata: &RegionMetadataRef,
    primary_key_codec: Arc<dyn PrimaryKeyCodec>,
    schema: SchemaRef,
    store_primary_key_columns: bool,
) -> Result<Option<BulkPart>> {
    if part.num_rows() == 0 {
        return Ok(None);
    }

    let num_rows = part.num_rows();
    let is_sparse = region_metadata.primary_key_encoding == PrimaryKeyEncoding::Sparse;

    // Builds a column name-to-index map for efficient lookups
    let input_schema = part.batch.schema();
    let column_indices: HashMap<&str, usize> = input_schema
        .fields()
        .iter()
        .enumerate()
        .map(|(idx, field)| (field.name().as_str(), idx))
        .collect();

    // Determines the structure of the input batch by looking up columns by name
    let mut output_columns = Vec::new();

    // Encoded input is explicit; otherwise encode raw tags with the destination codec.
    let pk_dictionary: ArrayRef = if column_indices.contains_key(PRIMARY_KEY_COLUMN_NAME) {
        ensure!(
            is_sparse,
            error::InvalidRecordBatchSnafu {
                reason: "pre-encoded bulk keys require a sparse destination layout"
            }
        );
        let column = part.batch.column(column_indices[PRIMARY_KEY_COLUMN_NAME]);
        ensure!(
            column.data_type() == &ArrowDataType::Binary
                || matches!(column.data_type(), ArrowDataType::Dictionary(_, value) if value.as_ref() == &ArrowDataType::Binary),
            error::InvalidRecordBatchSnafu {
                reason: "encoded primary keys must be binary"
            }
        );
        let target_type = ArrowDataType::Dictionary(
            Box::new(ArrowDataType::UInt32),
            Box::new(ArrowDataType::Binary),
        );
        let column = arrow::compute::cast(column, &target_type).context(ComputeArrowSnafu)?;
        let keys = column.as_any().downcast_ref::<PrimaryKeyArray>().context(
            error::InvalidRecordBatchSnafu {
                reason: "encoded primary keys must be a UInt32 binary dictionary",
            },
        )?;
        validate_sparse_dictionary(keys)?;
        column
    } else {
        // Extract and encode primary key columns by name.
        let pk_vectors: Result<Vec<_>> = region_metadata
            .primary_key_columns()
            .map(|col_meta| {
                let col_idx = column_indices
                    .get(col_meta.column_schema.name.as_str())
                    .context(ColumnNotFoundSnafu {
                        column: &col_meta.column_schema.name,
                    })?;
                let col = part.batch.column(*col_idx);
                Helper::try_into_vector(col).context(error::ComputeVectorSnafu)
            })
            .collect();
        let pk_vectors = pk_vectors?;

        let mut key_array_builder = PrimaryKeyArrayBuilder::new();
        let mut encode_buf = Vec::new();

        for row_idx in 0..num_rows {
            encode_buf.clear();

            // Collects primary key values with column IDs for this row
            let pk_values_with_ids: Vec<_> = region_metadata
                .primary_key
                .iter()
                .zip(pk_vectors.iter())
                .map(|(col_id, vector)| (*col_id, vector.get_ref(row_idx)))
                .collect();

            // Encodes the primary key
            primary_key_codec
                .encode_value_refs(&pk_values_with_ids, &mut encode_buf)
                .context(EncodeSnafu)?;

            key_array_builder
                .append(&encode_buf)
                .context(ComputeArrowSnafu)?;
        }

        Arc::new(key_array_builder.finish())
    };

    // Adds primary key columns if storing them (only for dense encoding)
    if store_primary_key_columns && !is_sparse {
        for col_meta in region_metadata.primary_key_columns() {
            let col_idx = column_indices
                .get(col_meta.column_schema.name.as_str())
                .context(ColumnNotFoundSnafu {
                    column: &col_meta.column_schema.name,
                })?;
            let col = part.batch.column(*col_idx);

            // Converts to dictionary if needed for string types
            let col = if col_meta.column_schema.data_type.is_string() {
                let target_type = ArrowDataType::Dictionary(
                    Box::new(ArrowDataType::UInt32),
                    Box::new(ArrowDataType::Utf8),
                );
                arrow::compute::cast(col, &target_type).context(ComputeArrowSnafu)?
            } else {
                col.clone()
            };
            output_columns.push(col);
        }
    }

    // Adds field columns
    for col_meta in region_metadata.field_columns() {
        let col_idx = column_indices
            .get(col_meta.column_schema.name.as_str())
            .context(ColumnNotFoundSnafu {
                column: &col_meta.column_schema.name,
            })?;
        output_columns.push(part.batch.column(*col_idx).clone());
    }

    // Adds timestamp column
    let new_timestamp_index = output_columns.len();
    let ts_col_idx = column_indices
        .get(
            region_metadata
                .time_index_column()
                .column_schema
                .name
                .as_str(),
        )
        .context(ColumnNotFoundSnafu {
            column: &region_metadata.time_index_column().column_schema.name,
        })?;
    output_columns.push(part.batch.column(*ts_col_idx).clone());

    // Adds encoded primary key dictionary column
    output_columns.push(pk_dictionary);

    let sequence_array = UInt64Array::from(vec![part.sequence; num_rows]);
    output_columns.push(Arc::new(sequence_array) as ArrayRef);

    let op_type_array = UInt8Array::from(vec![OpType::Put as u8; num_rows]);
    output_columns.push(Arc::new(op_type_array) as ArrayRef);

    // JSON2 arrays carry a data-dependent shape and their own physical layout version.
    // Keep that layout metadata while retaining the destination's column IDs.
    let schema = if region_metadata
        .field_columns()
        .any(|c| c.column_schema.data_type.is_json2())
    {
        let fields = schema
            .fields()
            .iter()
            .map(|field| {
                if !datatypes::extension::json::is_json2_extension_type(field) {
                    return field.clone();
                }
                let source = input_schema.field(column_indices[field.name().as_str()]);
                let mut metadata = field.metadata().clone();
                if datatypes::extension::json::is_json2_extension_type(source) {
                    for key in [
                        arrow_schema::extension::EXTENSION_TYPE_NAME_KEY,
                        arrow_schema::extension::EXTENSION_TYPE_METADATA_KEY,
                    ] {
                        if let Some(value) = source.metadata().get(key) {
                            metadata.insert(key.to_string(), value.clone());
                        } else {
                            metadata.remove(key);
                        }
                    }
                }
                Arc::new(
                    field
                        .as_ref()
                        .clone()
                        .with_data_type(source.data_type().clone())
                        .with_metadata(metadata),
                )
            })
            .collect::<Vec<_>>();
        Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone()))
    } else {
        schema
    };
    let batch = RecordBatch::try_new(schema, output_columns).context(NewRecordBatchSnafu)?;

    // Sorts the batch by (primary_key, timestamp, sequence desc)
    let sorted_batch = sort_primary_key_record_batch(&batch)?;

    Ok(Some(BulkPart {
        batch: sorted_batch,
        max_timestamp: part.max_timestamp,
        min_timestamp: part.min_timestamp,
        sequence: part.sequence,
        min_sequence: part.sequence,
        timestamp_index: new_timestamp_index,
        raw_data: None,
    }))
}

#[derive(Debug, Clone)]
pub struct EncodedBulkPart {
    payload: EncodedBulkPayload,
    metadata: BulkPartMeta,
    /// Cached Arrow schema to avoid rebuilding it from parquet metadata.
    schema: SchemaRef,
}

#[derive(Debug, Clone)]
enum EncodedBulkPayload {
    Parquet(ParquetBulkPart),
    Narthex(crate::series_index::samples::bulk::NarthexBulkPart),
}

/// Encoded Parquet bytes and their corresponding file metadata.
#[derive(Debug, Clone)]
pub struct ParquetBulkPart {
    pub(crate) data: Bytes,
    pub(crate) metadata: Arc<ParquetMetaData>,
}

impl EncodedBulkPart {
    /// Returns the Parquet payload, if this part uses Parquet encoding.
    pub fn parquet_part(&self) -> Option<&ParquetBulkPart> {
        match &self.payload {
            EncodedBulkPayload::Parquet(part) => Some(part),
            EncodedBulkPayload::Narthex(_) => None,
        }
    }

    pub fn parquet_metadata(&self) -> Option<&Arc<ParquetMetaData>> {
        match &self.payload {
            EncodedBulkPayload::Parquet(part) => Some(&part.metadata),
            EncodedBulkPayload::Narthex(_) => None,
        }
    }

    pub fn metadata(&self) -> &BulkPartMeta {
        &self.metadata
    }

    pub(crate) fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    /// Dictionary encoding can hide repeated nested values in the uncompressed chunks.
    pub(crate) fn decoded_size(&self) -> u64 {
        let encoded: u64 = self
            .parquet_metadata()
            .map_or(self.size_bytes() as u64, |metadata| {
                metadata
                    .row_groups()
                    .iter()
                    .flat_map(|row_group| row_group.columns())
                    .map(|column| column.uncompressed_size() as u64)
                    .sum()
            });
        encoded.max(self.metadata.decoded_bytes)
    }

    /// Returns the size of the encoded data in bytes
    pub(crate) fn size_bytes(&self) -> usize {
        match &self.payload {
            EncodedBulkPayload::Parquet(part) => part.data.len(),
            EncodedBulkPayload::Narthex(part) => part.size_bytes(),
        }
    }

    /// Returns the single encoded object for a Parquet part.
    pub fn data(&self) -> Option<&Bytes> {
        match &self.payload {
            EncodedBulkPayload::Parquet(part) => Some(&part.data),
            EncodedBulkPayload::Narthex(_) => None,
        }
    }

    /// Creates MemtableStats from this EncodedBulkPart.
    pub fn to_memtable_stats(&self) -> MemtableStats {
        let meta = &self.metadata;
        let ts_type = meta.region_metadata.time_index_type();
        let min_ts = ts_type.create_timestamp(meta.min_timestamp);
        let max_ts = ts_type.create_timestamp(meta.max_timestamp);

        MemtableStats {
            estimated_bytes: self.size_bytes(),
            decoded_bytes: Some(self.decoded_size() as usize),
            time_range: Some((min_ts, max_ts)),
            num_rows: meta.num_rows,
            num_ranges: 1,
            max_sequence: meta.max_sequence,
            min_sequence: meta.min_sequence,
            series_count: meta.num_series as usize,
            put_only: false,
        }
    }

    /// Extracts inclusive bounds of the leading dense primary key column from Parquet metadata.
    pub(crate) fn first_dense_pk_bounds_with_codec(
        &self,
        metadata: &RegionMetadata,
        converter: &dyn PrimaryKeyCodec,
    ) -> Option<(datatypes::value::Value, datatypes::value::Value)> {
        if metadata.primary_key_encoding != PrimaryKeyEncoding::Dense {
            return None;
        }
        let parquet_meta = self.parquet_metadata()?;
        let (min_bytes, max_bytes) =
            crate::sst::parquet::metadata::extract_primary_key_range(parquet_meta, metadata)?;
        if min_bytes > max_bytes {
            return None;
        }
        let low = converter.decode_leftmost(&min_bytes).ok()??;
        let high = converter.decode_leftmost(&max_bytes).ok()??;
        crate::memtable::cmp_partition_values(&low, &high)?
            .is_le()
            .then_some((low, high))
    }

    pub(crate) fn encoded_data(&self) -> EncodedData {
        match &self.payload {
            EncodedBulkPayload::Parquet(part) => EncodedData::Parquet(part.data.clone()),
            EncodedBulkPayload::Narthex(part) => EncodedData::Narthex(part.clone()),
        }
    }

    pub(crate) fn to_sst_info(&self, file_id: FileId) -> Option<SstInfo> {
        if let EncodedBulkPayload::Narthex(part) = &self.payload {
            let unit = self.metadata.region_metadata.time_index_type().unit();
            let parts = part
                .parts()
                .iter()
                .map(NarthexSamplePartMeta::from)
                .collect::<smallvec::SmallVec<[_; 1]>>();

            return Some(SstInfo {
                file_id: part.file_id(),
                time_range: (
                    Timestamp::new(self.metadata.min_timestamp, unit),
                    Timestamp::new(self.metadata.max_timestamp, unit),
                ),
                file_size: parts.iter().map(|part| part.file_size).sum(),
                num_rows: self.metadata.num_rows,
                num_series: self.metadata.num_series,
                format: FileFormat::NarthexSamples(Box::new(NarthexSamplesMeta { parts })),
                ..Default::default()
            });
        }
        let parquet_metadata = self.parquet_metadata()?;
        let unit = self.metadata.region_metadata.time_index_type().unit();
        let max_row_group_uncompressed_size = max_row_group_uncompressed_size(parquet_metadata);
        let max_row_group_decoded_size = max_row_group_decoded_size(parquet_metadata);
        Some(SstInfo {
            file_id,
            time_range: (
                Timestamp::new(self.metadata.min_timestamp, unit),
                Timestamp::new(self.metadata.max_timestamp, unit),
            ),
            file_size: self.size_bytes() as u64,
            max_row_group_uncompressed_size,
            max_row_group_decoded_size,
            num_rows: self.metadata.num_rows,
            num_row_groups: parquet_metadata.num_row_groups() as u64,
            file_metadata: Some(parquet_metadata.clone()),
            index_metadata: IndexOutput::default(),
            num_series: self.metadata.num_series,
            format: Default::default(),
        })
    }

    pub(super) fn read_narthex(
        &self,
        context: BulkIterContextRef,
        sequence: Option<SequenceRange>,
        mem_scan_metrics: Option<MemScanMetrics>,
        selection: crate::series_index::format::SampleSelection,
    ) -> Option<BoxedRecordBatchIterator> {
        let EncodedBulkPayload::Narthex(part) = &self.payload else {
            return None;
        };
        let mut blocks = part.blocks(self.schema.clone());
        blocks.selection = selection;
        Some(Box::new(BulkPartBatchIter::with_source(
            BatchSource::Narthex(blocks),
            context,
            sequence,
            self.metadata.num_series as usize,
            mem_scan_metrics,
        )))
    }

    pub(crate) fn read(
        &self,
        context: BulkIterContextRef,
        sequence: Option<SequenceRange>,
        mem_scan_metrics: Option<MemScanMetrics>,
    ) -> Result<Option<BoxedRecordBatchIterator>> {
        let EncodedBulkPayload::Parquet(parquet_part) = &self.payload else {
            return Ok(self.read_narthex(context, sequence, mem_scan_metrics, Default::default()));
        };
        let parquet_metadata = &parquet_part.metadata;
        // Compute skip_fields for row group pruning from the configured pre-filter mode.
        let skip_fields_for_pruning = context.pre_filter_mode().skip_fields();

        // use predicate to find row groups to read.
        let row_groups_to_read =
            context.row_groups_to_read(parquet_metadata, skip_fields_for_pruning);

        if row_groups_to_read.is_empty() {
            // All row groups are filtered.
            return Ok(None);
        }

        let iter = ParquetBulkPartIter::try_new(
            parquet_part,
            self.metadata.num_series as usize,
            context,
            row_groups_to_read,
            sequence,
            mem_scan_metrics,
        )?;
        Ok(Some(Box::new(iter) as BoxedRecordBatchIterator))
    }
}

// TODO(yingwen): max_sequence
#[derive(Debug, Clone)]
pub struct BulkPartMeta {
    /// Total rows in part.
    pub num_rows: usize,
    /// Max timestamp in part.
    pub max_timestamp: i64,
    /// Min timestamp in part.
    pub min_timestamp: i64,
    /// Part region schema.
    pub region_metadata: RegionMetadataRef,
    /// Number of series.
    pub num_series: u64,
    /// Lower bound of input sequences, including rows removed by deduplication.
    pub min_sequence: SequenceNumber,
    /// Maximum sequence number in part.
    pub max_sequence: u64,
    /// Decoded Arrow bytes before encoding, including nested view payloads.
    pub decoded_bytes: u64,
}

/// Metrics for encoding a part.
#[derive(Default, Debug)]
pub struct BulkPartEncodeMetrics {
    /// Cost of iterating over the data.
    pub iter_cost: Duration,
    /// Cost of writing the data.
    pub write_cost: Duration,
    /// Size of data before encoding.
    pub raw_size: usize,
    /// Size of data after encoding.
    pub encoded_size: usize,
    /// Number of rows in part.
    pub num_rows: usize,
}

pub struct BulkPartEncoder {
    metadata: RegionMetadataRef,
    writer_props: Option<WriterProperties>,
    narthex_format: bool,
    dedup_mode: Option<MergeMode>,
}

impl BulkPartEncoder {
    pub fn new(metadata: RegionMetadataRef, row_group_size: usize) -> Result<BulkPartEncoder> {
        Self::new_with_float_field_encoding(metadata, row_group_size, FloatFieldEncoding::default())
    }

    pub(crate) fn new_with_float_field_encoding(
        metadata: RegionMetadataRef,
        row_group_size: usize,
        float_field_encoding: FloatFieldEncoding,
    ) -> Result<BulkPartEncoder> {
        // TODO(yingwen): Skip arrow schema if needed.
        let json = metadata.to_json().context(InvalidMetadataSnafu)?;
        let key_value_meta =
            parquet::file::metadata::KeyValue::new(PARQUET_METADATA_KEY.to_string(), json);

        let mut props = WriterProperties::builder()
            .set_key_value_metadata(Some(vec![key_value_meta]))
            .set_write_batch_size(row_group_size)
            .set_max_row_group_row_count(Some(row_group_size))
            .set_compression(Compression::ZSTD(ZstdLevel::default()))
            .set_column_index_truncate_length(COLUMN_INDEX_TRUNCATE_LENGTH)
            .set_statistics_truncate_length(None);
        props = apply_internal_column_encoding(props, &metadata);
        props = apply_float_field_encoding(props, &metadata, float_field_encoding);
        props = apply_column_compression(props, &metadata)?;
        let writer_props = Some(props.build());

        Ok(Self {
            metadata,
            writer_props,
            narthex_format: false,
            dedup_mode: None,
        })
    }
}

impl BulkPartEncoder {
    pub(crate) fn with_dedup_mode(mut self, mode: Option<MergeMode>) -> Self {
        self.dedup_mode = mode;
        self
    }

    pub(crate) fn with_narthex_format(mut self, narthex_format: bool) -> Self {
        self.narthex_format = narthex_format;
        self
    }

    /// Returns a tracker cutting row groups like a writer using `props`.
    fn row_group_value_bytes(props: &Option<WriterProperties>) -> RowGroupValueBytes {
        RowGroupValueBytes::new(
            props
                .as_ref()
                .and_then(WriterProperties::max_row_group_row_count)
                .unwrap_or(usize::MAX),
        )
    }

    /// Returns writer properties for a part whose first batch is `batch`.
    fn writer_props_for(&self, batch: &RecordBatch) -> Option<WriterProperties> {
        let large_value_columns = large_value_fields(&self.metadata, batch);
        if large_value_columns.is_empty() {
            return self.writer_props.clone();
        }
        self.writer_props
            .clone()
            .map(|props| skip_statistics(props.into_builder(), &large_value_columns).build())
    }

    /// Encodes [BoxedRecordBatchIterator] into [EncodedBulkPart] with min/max timestamps.
    pub fn encode_record_batch_iter(
        &self,
        mut iter: BoxedRecordBatchIterator,
        arrow_schema: SchemaRef,
        min_timestamp: i64,
        max_timestamp: i64,
        sequence_bounds: RangeInclusive<SequenceNumber>,
        metrics: &mut BulkPartEncodeMetrics,
    ) -> Result<Option<EncodedBulkPart>> {
        let arrow_schema = strip_remainder_shape_schema(&arrow_schema);
        let initial_raw_size = metrics.raw_size;
        if self.narthex_format {
            let mut part = crate::series_index::samples::writer::SamplesWriter::memory(
                self.metadata.clone(),
                Default::default(),
            )?;
            let mut total_rows = 0;
            for batch in iter {
                let batch = strip_remainder_shapes(batch?).context(ComputeArrowSnafu)?;
                if batch.num_rows() == 0 {
                    continue;
                }
                metrics.raw_size += batch_decoded_size(&batch);
                let start = Instant::now();
                total_rows += part.push_memory(&batch)?;
                metrics.write_cost += start.elapsed();
            }
            if total_rows == 0 {
                return Ok(None);
            }
            let start = Instant::now();
            let part = part.finish_memory()?;
            metrics.write_cost += start.elapsed();
            let num_series = part.series_count();
            metrics.encoded_size += part.size_bytes();
            metrics.num_rows += total_rows;
            return Ok(Some(EncodedBulkPart {
                payload: EncodedBulkPayload::Narthex(part),
                metadata: BulkPartMeta {
                    num_rows: total_rows,
                    decoded_bytes: (metrics.raw_size - initial_raw_size) as u64,
                    min_timestamp,
                    max_timestamp,
                    region_metadata: self.metadata.clone(),
                    num_series,
                    min_sequence: *sequence_bounds.start(),
                    max_sequence: *sequence_bounds.end(),
                },
                schema: arrow_schema,
            }));
        }
        let mut iter_start = Instant::now();
        // The first non-empty batch decides which columns skip statistics.
        let first = loop {
            match iter.next() {
                None => return Ok(None),
                Some(batch) => {
                    let batch = strip_remainder_shapes(batch?).context(ComputeArrowSnafu)?;
                    if batch.num_rows() > 0 {
                        break batch;
                    }
                }
            }
        };
        let mut buf = Vec::with_capacity(4096);
        let props = self.writer_props_for(&first);
        let mut row_group_value_bytes = Self::row_group_value_bytes(&props);
        let mut writer = ArrowWriter::try_new(&mut buf, arrow_schema.clone(), props)
            .context(EncodeMemtableSnafu)?;
        let mut total_rows = 0;
        let mut series_estimator = SeriesEstimator::default();

        for batch_result in std::iter::once(Ok(first)).chain(iter) {
            metrics.iter_cost += iter_start.elapsed();
            let batch = strip_remainder_shapes(batch_result?).context(ComputeArrowSnafu)?;
            if batch.num_rows() == 0 {
                continue;
            }

            series_estimator.update_flat(&batch);
            row_group_value_bytes.update(&batch);
            metrics.raw_size += batch_decoded_size(&batch);
            let write_start = Instant::now();
            writer.write(&batch).context(EncodeMemtableSnafu)?;
            metrics.write_cost += write_start.elapsed();
            total_rows += batch.num_rows();
            iter_start = Instant::now();
        }
        metrics.iter_cost += iter_start.elapsed();

        let close_start = Instant::now();
        for kv in row_group_value_bytes.into_key_values() {
            writer.append_key_value_metadata(kv);
        }
        if self.dedup_mode == Some(MergeMode::LastNonNull) {
            // The final row group must also participate in the delete check.
            writer.flush().context(EncodeMemtableSnafu)?;
        }
        if let Some(marker) = deduped_sst_marker(self.dedup_mode, writer.flushed_row_groups()) {
            writer.append_key_value_metadata(marker);
        }
        let file_metadata = writer.close().context(EncodeMemtableSnafu)?;
        metrics.write_cost += close_start.elapsed();
        metrics.encoded_size += buf.len();
        metrics.num_rows += total_rows;

        let buf = Bytes::from(buf);
        let parquet_metadata = Arc::new(file_metadata);
        let num_series = series_estimator.finish();

        Ok(Some(EncodedBulkPart {
            payload: EncodedBulkPayload::Parquet(ParquetBulkPart {
                data: buf,
                metadata: parquet_metadata,
            }),
            metadata: BulkPartMeta {
                num_rows: total_rows,
                max_timestamp,
                min_timestamp,
                region_metadata: self.metadata.clone(),
                num_series,
                min_sequence: *sequence_bounds.start(),
                max_sequence: *sequence_bounds.end(),
                decoded_bytes: (metrics.raw_size - initial_raw_size) as u64,
            },
            schema: arrow_schema,
        }))
    }

    /// Encodes bulk part to a [EncodedBulkPart], returns the encoded data.
    pub fn encode_part(&self, part: &BulkPart) -> Result<Option<EncodedBulkPart>> {
        if part.batch.num_rows() == 0 {
            return Ok(None);
        }

        if self.narthex_format {
            return self.encode_record_batch_iter(
                Box::new(std::iter::once(Ok(part.batch.clone()))),
                part.batch.schema(),
                part.min_timestamp,
                part.max_timestamp,
                part.min_sequence..=part.sequence,
                &mut BulkPartEncodeMetrics::default(),
            );
        }
        let stripped_batch = stripped_remainder_shapes(&part.batch).context(ComputeArrowSnafu)?;
        let batch = stripped_batch.as_ref().unwrap_or(&part.batch);
        let mut buf = Vec::with_capacity(4096);
        let arrow_schema = batch.schema();

        let file_metadata = {
            let props = self.writer_props_for(batch);
            let mut row_group_value_bytes = Self::row_group_value_bytes(&props);
            let mut writer = ArrowWriter::try_new(&mut buf, arrow_schema.clone(), props)
                .context(EncodeMemtableSnafu)?;
            writer.write(batch).context(EncodeMemtableSnafu)?;
            row_group_value_bytes.update(batch);
            for kv in row_group_value_bytes.into_key_values() {
                writer.append_key_value_metadata(kv);
            }
            writer.finish().context(EncodeMemtableSnafu)?
        };

        let buf = Bytes::from(buf);
        let parquet_metadata = Arc::new(file_metadata);

        Ok(Some(EncodedBulkPart {
            payload: EncodedBulkPayload::Parquet(ParquetBulkPart {
                data: buf,
                metadata: parquet_metadata,
            }),
            metadata: BulkPartMeta {
                num_rows: part.batch.num_rows(),
                max_timestamp: part.max_timestamp,
                min_timestamp: part.min_timestamp,
                region_metadata: self.metadata.clone(),
                num_series: part.estimated_series_count() as u64,
                max_sequence: part.sequence,
                min_sequence: part.min_sequence,
                decoded_bytes: part.decoded_size() as u64,
            },
            schema: arrow_schema,
        }))
    }
}

/// Per-batch min/max statistics for the first tag column in a `MultiBulkPart`.
///
/// Since batches are sorted by primary key, we can extract the min/max of the first tag
/// from the first/last row's encoded primary key in each batch. These statistics enable
/// batch-level pruning using predicates, analogous to row-group pruning in parquet.
#[derive(Debug, Clone)]
struct BatchStats {
    /// Number of batches.
    num_batches: usize,
    /// Column id of the first tag.
    first_tag_id: ColumnId,
    /// Min values of the first tag, one element per batch.
    min_values: ArrayRef,
    /// Max values of the first tag, one element per batch.
    max_values: ArrayRef,
}

impl BatchStats {
    /// Computes batch statistics from a slice of record batches.
    ///
    /// Returns `None` if there is no primary key (no first tag to collect stats for)
    /// or if extracting statistics fails.
    fn compute(batches: &[RecordBatch], metadata: &RegionMetadata) -> Option<Self> {
        // `primary_key.first()` is correct for both dense and sparse encodings.
        // For dense, values follow the order of `metadata.primary_key`.
        // For sparse, `decode_leftmost` decodes the first value which also
        // corresponds to `primary_key.first()`. See `SparsePrimaryKeyCodec` for format details.
        let first_tag_id = *metadata.primary_key.first()?;
        let first_tag_column = metadata.column_by_id(first_tag_id)?;
        let data_type = &first_tag_column.column_schema.data_type;

        let converter = build_primary_key_codec_with_fields(
            metadata.primary_key_encoding,
            [(first_tag_id, SortField::new(data_type.clone()))].into_iter(),
        );
        let pk_index = primary_key_column_index(batches.first()?.num_columns());

        let mut min_builder = data_type.create_mutable_vector(batches.len());
        let mut max_builder = data_type.create_mutable_vector(batches.len());

        for batch in batches {
            match Self::extract_first_tag_bounds(batch, pk_index, &*converter) {
                Some((min_val, max_val)) => {
                    min_builder.push_value_ref(&min_val.as_value_ref());
                    max_builder.push_value_ref(&max_val.as_value_ref());
                }
                None => {
                    min_builder.push_null();
                    max_builder.push_null();
                }
            }
        }

        Some(Self {
            num_batches: batches.len(),
            first_tag_id,
            min_values: min_builder.to_vector().to_arrow_array(),
            max_values: max_builder.to_vector().to_arrow_array(),
        })
    }

    /// Extracts the first tag value from the first and last rows of a batch.
    fn extract_first_tag_bounds(
        batch: &RecordBatch,
        pk_index: usize,
        converter: &dyn PrimaryKeyCodec,
    ) -> Option<(datatypes::value::Value, datatypes::value::Value)> {
        if batch.num_rows() == 0 {
            return None;
        }

        let pk_dict = batch
            .column(pk_index)
            .as_any()
            .downcast_ref::<PrimaryKeyArray>()?;
        if pk_dict.logical_null_count() != 0 {
            return None;
        }
        let pk_values = pk_dict.values().as_any().downcast_ref::<BinaryArray>()?;

        let keys = pk_dict.keys();
        let min_key = keys.value(0);
        let max_key = keys.value(batch.num_rows() - 1);
        let min_bytes = pk_values.value(min_key as usize);
        let max_bytes = pk_values.value(max_key as usize);
        if min_bytes > max_bytes {
            return None;
        }

        Some((
            converter.decode_leftmost(min_bytes).ok()??,
            converter.decode_leftmost(max_bytes).ok()??,
        ))
    }
}

/// Adapter implementing `PruningStatistics` for `BatchStats`.
///
/// Used with `Predicate::prune_with_stats()` to skip batches whose first-tag
/// min/max range does not match the query predicate.
struct BatchPruningStats<'a> {
    stats: &'a BatchStats,
    metadata: &'a RegionMetadataRef,
}

impl PruningStatistics for BatchPruningStats<'_> {
    fn min_values(&self, column: &Column) -> Option<ArrayRef> {
        let col = self.metadata.column_by_name(&column.name)?;
        if col.column_id == self.stats.first_tag_id {
            Some(self.stats.min_values.clone())
        } else {
            None
        }
    }

    fn max_values(&self, column: &Column) -> Option<ArrayRef> {
        let col = self.metadata.column_by_name(&column.name)?;
        if col.column_id == self.stats.first_tag_id {
            Some(self.stats.max_values.clone())
        } else {
            None
        }
    }

    fn num_containers(&self) -> usize {
        self.stats.num_batches
    }

    fn null_counts(&self, _column: &Column) -> Option<ArrayRef> {
        None
    }

    fn row_counts(&self) -> Option<ArrayRef> {
        None
    }

    fn contained(
        &self,
        _column: &Column,
        _values: &std::collections::HashSet<datafusion_common::ScalarValue>,
    ) -> Option<BooleanArray> {
        None
    }
}

/// Returns true if the predicate references the given column name.
fn predicate_references_column(predicate: &table::predicate::Predicate, column_name: &str) -> bool {
    let mut columns = HashSet::new();
    for expr in predicate.exprs() {
        let _ = expr_to_columns(expr, &mut columns);
    }
    columns.iter().any(|col| col.name == column_name)
}

/// Returns true if the batch should be pruned (skipped) based on the first-tag min/max
/// statistics and the predicate in the context. Returns false if no pruning is possible
/// (no primary key, no predicate, or the batch matches the predicate).
pub(crate) fn should_prune_bulk_part(
    batch: &RecordBatch,
    context: &BulkIterContext,
    metadata: &RegionMetadata,
) -> bool {
    let predicate = match &context.predicate {
        Some(p) => p,
        None => return false,
    };
    // Check if the predicate references the first tag column to avoid computing
    // expensive batch statistics when they won't help with pruning.
    let first_tag_id = match metadata.primary_key.first() {
        Some(id) => *id,
        None => return false,
    };
    // Safety: `first_tag_id` comes from `metadata.primary_key` so the column always exists.
    let first_tag_name = &metadata
        .column_by_id(first_tag_id)
        .unwrap()
        .column_schema
        .name;
    if !predicate_references_column(predicate, first_tag_name) {
        return false;
    }
    let stats = match BatchStats::compute(std::slice::from_ref(batch), metadata) {
        Some(s) => s,
        None => return false,
    };
    let region_meta = context.read_format().metadata();
    let pruning_stats = BatchPruningStats {
        stats: &stats,
        metadata: region_meta,
    };
    let mask = predicate.prune_with_stats(&pruning_stats, region_meta.schema.arrow_schema());
    !mask.first().copied().unwrap_or(true)
}

/// A collection of ordered RecordBatches representing a bulk part without parquet encoding.
///
/// Similar to `EncodedBulkPart` but stores raw RecordBatches instead of encoded parquet data.
/// The RecordBatches must be ordered by (primary key, timestamp, sequence desc).
/// Uses SmallVec to optimize for the common case of few batches while avoiding heap allocation.
#[derive(Debug, Clone)]
pub struct MultiBulkPart {
    /// Ordered record batches. SmallVec optimized for up to 4 batches inline.
    pub(super) batches: SmallVec<[RecordBatch; 4]>,
    /// Total rows across all batches.
    total_rows: usize,
    /// Max timestamp in part.
    max_timestamp: i64,
    /// Min timestamp in part.
    min_timestamp: i64,
    /// Lower bound of input sequences, including rows removed by deduplication.
    min_sequence: SequenceNumber,
    /// Max sequence number in part.
    max_sequence: SequenceNumber,
    /// Number of series.
    series_count: usize,
    /// Pre-computed per-batch statistics for the first tag column.
    /// `None` if there is no primary key.
    batch_stats: Option<BatchStats>,
}

impl MultiBulkPart {
    pub(crate) fn primary_keys(&self) -> Option<crate::memtable::BoxedPrimaryKeyIterator> {
        let iterators = self
            .batches
            .iter()
            .map(|batch| bulk_primary_keys(batch, None))
            .collect::<Option<Vec<_>>>()?;
        Some(Box::new(iterators.into_iter().flatten()))
    }

    /// Creates a new MultiBulkPart from a single BulkPart.
    pub fn from_bulk_part(part: BulkPart, metadata: &RegionMetadata) -> Self {
        let num_rows = part.num_rows();
        let series_count = part.estimated_series_count();
        let batch_stats = BatchStats::compute(std::slice::from_ref(&part.batch), metadata);
        let mut batches = SmallVec::new();
        batches.push(part.batch);

        Self {
            batches,
            total_rows: num_rows,
            max_timestamp: part.max_timestamp,
            min_timestamp: part.min_timestamp,
            min_sequence: part.min_sequence,
            max_sequence: part.sequence,
            series_count,
            batch_stats,
        }
    }

    /// Creates a new MultiBulkPart from multiple ordered RecordBatches.
    ///
    /// # Arguments
    /// * `batches` - Ordered record batches
    /// * `min_timestamp` - Minimum timestamp across all batches
    /// * `max_timestamp` - Maximum timestamp across all batches
    /// * `min_sequence` - Lower bound of input sequences
    /// * `max_sequence` - Maximum sequence number across all batches
    /// * `series_count` - Number of series in the batches
    /// * `metadata` - Region metadata for computing batch statistics
    ///
    /// # Panics
    /// Panics if batches is empty.
    pub fn new(
        batches: Vec<RecordBatch>,
        min_timestamp: i64,
        max_timestamp: i64,
        min_sequence: SequenceNumber,
        max_sequence: SequenceNumber,
        series_count: usize,
        metadata: &RegionMetadata,
    ) -> Self {
        assert!(!batches.is_empty(), "batches must not be empty");

        let total_rows = batches.iter().map(|b| b.num_rows()).sum();
        let batch_stats = BatchStats::compute(&batches, metadata);

        Self {
            batches: SmallVec::from_vec(batches),
            total_rows,
            max_timestamp,
            min_timestamp,
            min_sequence,
            max_sequence,
            series_count,
            batch_stats,
        }
    }

    /// Returns the total number of rows across all batches.
    pub fn num_rows(&self) -> usize {
        self.total_rows
    }

    /// Extracts inclusive bounds of the leading dense primary key column across all batches.
    pub(crate) fn first_dense_pk_bounds_with_codec(
        &self,
        metadata: &RegionMetadata,
        converter: &dyn PrimaryKeyCodec,
    ) -> Option<(datatypes::value::Value, datatypes::value::Value)> {
        if metadata.primary_key_encoding != PrimaryKeyEncoding::Dense {
            return None;
        }
        let mut bounds: Option<(datatypes::value::Value, datatypes::value::Value)> = None;
        for batch in &self.batches {
            if batch.num_rows() == 0 {
                continue;
            }
            let pk_index = primary_key_column_index(batch.num_columns());
            let (low, high) = BatchStats::extract_first_tag_bounds(batch, pk_index, converter)?;
            if !crate::memtable::cmp_partition_values(&low, &high)?.is_le() {
                return None;
            }
            bounds = Some(match bounds {
                Some((cur_low, cur_high)) => {
                    let next_low = if crate::memtable::cmp_partition_values(&low, &cur_low)?.is_lt()
                    {
                        low
                    } else {
                        cur_low
                    };
                    let next_high =
                        if crate::memtable::cmp_partition_values(&high, &cur_high)?.is_gt() {
                            high
                        } else {
                            cur_high
                        };
                    (next_low, next_high)
                }
                None => (low, high),
            });
        }
        bounds
    }

    pub(crate) fn schemas(&self) -> impl Iterator<Item = SchemaRef> + '_ {
        self.batches.iter().map(|batch| batch.schema())
    }

    /// Returns the minimum timestamp.
    pub fn min_timestamp(&self) -> i64 {
        self.min_timestamp
    }

    /// Returns the maximum timestamp.
    pub fn max_timestamp(&self) -> i64 {
        self.max_timestamp
    }

    /// Returns the lower bound of input sequences.
    pub fn min_sequence(&self) -> SequenceNumber {
        self.min_sequence
    }

    /// Returns the maximum sequence number.
    pub fn max_sequence(&self) -> SequenceNumber {
        self.max_sequence
    }

    /// Returns the number of series.
    pub fn series_count(&self) -> usize {
        self.series_count
    }

    /// Returns the number of record batches in this part.
    pub fn num_batches(&self) -> usize {
        self.batches.len()
    }

    // These arrays are built independently of the row batches and never shared with merge outputs.
    pub(super) fn stats_size(&self) -> usize {
        self.batch_stats.as_ref().map_or(0, |stats| {
            stats.min_values.get_buffer_memory_size() + stats.max_values.get_buffer_memory_size()
        })
    }

    /// Returns the estimated memory size of all batches and their pruning statistics.
    pub(crate) fn estimated_size(&self) -> usize {
        batches_estimated_size(&self.batches) + self.stats_size()
    }

    pub(super) fn decoded_size(&self) -> usize {
        self.batches.iter().map(batch_decoded_size).sum()
    }

    /// Reads data from this part with the given context and filters.
    ///
    /// If batch-level statistics are available and a predicate is set, prunes
    /// batches whose first-tag min/max range doesn't match the predicate before
    /// creating the iterator.
    pub(crate) fn read(
        &self,
        context: BulkIterContextRef,
        sequence: Option<SequenceRange>,
        mem_scan_metrics: Option<MemScanMetrics>,
    ) -> Result<Option<BoxedRecordBatchIterator>> {
        if self.batches.is_empty() {
            return Ok(None);
        }

        let batches_to_read = self.prune_batches(&context);

        if batches_to_read.is_empty() {
            return Ok(None);
        }

        let iter = crate::memtable::bulk::part_reader::BulkPartBatchIter::new(
            batches_to_read,
            context,
            sequence,
            self.series_count,
            mem_scan_metrics,
        );
        Ok(Some(Box::new(iter) as BoxedRecordBatchIterator))
    }

    /// Prunes batches using the first-tag min/max statistics and the predicate.
    /// Returns all batches if no stats or no predicate is available.
    fn prune_batches(&self, context: &BulkIterContextRef) -> Vec<RecordBatch> {
        if let Some(stats) = &self.batch_stats
            && let Some(predicate) = &context.predicate
        {
            let region_meta = context.read_format().metadata();
            let pruning_stats = BatchPruningStats {
                stats,
                metadata: region_meta,
            };
            let mask =
                predicate.prune_with_stats(&pruning_stats, region_meta.schema.arrow_schema());
            self.batches
                .iter()
                .zip(mask.iter())
                .filter_map(
                    |(batch, &selected)| {
                        if selected { Some(batch.clone()) } else { None }
                    },
                )
                .collect()
        } else {
            self.batches.iter().cloned().collect()
        }
    }

    /// Converts this `MultiBulkPart` to `MemtableStats`.
    pub fn to_memtable_stats(&self, region_metadata: &RegionMetadataRef) -> MemtableStats {
        self.stats_with_sizes(region_metadata, self.estimated_size(), self.decoded_size())
    }

    pub(super) fn stats_with_sizes(
        &self,
        region_metadata: &RegionMetadataRef,
        estimated_bytes: usize,
        decoded_bytes: usize,
    ) -> MemtableStats {
        let ts_type = region_metadata.time_index_type();
        let min_ts = ts_type.create_timestamp(self.min_timestamp);
        let max_ts = ts_type.create_timestamp(self.max_timestamp);

        MemtableStats {
            estimated_bytes,
            decoded_bytes: Some(decoded_bytes),
            time_range: Some((min_ts, max_ts)),
            num_rows: self.num_rows(),
            num_ranges: 1,
            max_sequence: self.max_sequence,
            min_sequence: self.min_sequence,
            series_count: self.series_count,
            put_only: false,
        }
    }
}

/// Reads only the primary-key array of an already materialized bulk batch.
pub(crate) fn bulk_primary_keys(
    batch: &RecordBatch,
    sequence: Option<SequenceRange>,
) -> Option<crate::memtable::BoxedPrimaryKeyIterator> {
    use store_api::storage::consts::{PRIMARY_KEY_COLUMN_NAME, SEQUENCE_COLUMN_NAME};

    let column = batch.column_by_name(PRIMARY_KEY_COLUMN_NAME)?;
    let filtered;
    let column = if let Some(sequence) = sequence {
        let mask = sequence
            .filter(batch.column_by_name(SEQUENCE_COLUMN_NAME)?)
            .ok()?;
        filtered = datatypes::arrow::compute::filter(column.as_ref(), &mask).ok()?;
        &filtered
    } else {
        column
    };
    let (values, indices) =
        if let Some(dictionary) = column.as_any().downcast_ref::<PrimaryKeyArray>() {
            (
                dictionary
                    .values()
                    .as_any()
                    .downcast_ref::<BinaryArray>()?
                    .clone(),
                Some(dictionary.keys().clone()),
            )
        } else {
            (column.as_any().downcast_ref::<BinaryArray>()?.clone(), None)
        };
    // Narthex discovery can borrow the original buffers. Only read the fixed
    // prefix to skip repetitions, even when the dictionary repeats a value.
    let buffer = datatypes::arrow::buffer::ScalarBuffer::<u8>::from(values.values().clone());
    let data = bytes::Bytes::from_owner(buffer);
    let rows = column.len();
    let mut row = 0;
    Some(Box::new(std::iter::from_fn(move || {
        if row == rows {
            return None;
        }
        let index = |row| {
            indices
                .as_ref()
                .map_or(row, |keys| keys.value(row) as usize)
        };
        let first = index(row);
        let id =
            mito_codec::row_converter::sparse::read_prevalidated_series_ids(values.value(first));
        row += 1;
        while row < rows {
            let next = index(row);
            if next != first
                && (id.is_none()
                    || mito_codec::row_converter::sparse::read_prevalidated_series_ids(
                        values.value(next),
                    ) != id)
            {
                break;
            }
            row += 1;
        }
        let offsets = values.value_offsets();
        Some(data.slice(offsets[first] as usize..offsets[first + 1] as usize))
    })))
}

#[cfg(test)]
mod tests {
    use std::error::Error;

    use api::helper::encode_json_value;
    use api::v1::value::ValueData;
    use api::v1::{Row, WriteHint};
    use datafusion_common::ScalarValue;
    use datatypes::arrow::array::{
        BinaryArray, BinaryViewBuilder, DictionaryArray, FixedSizeListArray, Float64Array,
        LargeListArray, LargeListViewArray, ListBuilder, ListViewArray, StringArray,
        StringViewArray, StringViewBuilder, StructArray, TimestampMillisecondArray,
    };
    use datatypes::arrow::buffer::OffsetBuffer;
    use datatypes::arrow::datatypes::UInt32Type;
    use datatypes::arrow::ipc::{reader::StreamReader, writer::StreamWriter};
    use datatypes::extension::json::{Json2ExtensionType, JsonMetadata};
    use datatypes::json::JsonSettings;
    use datatypes::json::value::JsonValue;
    use datatypes::prelude::{ConcreteDataType, Value};
    use datatypes::schema::ColumnSchema;
    use datatypes::types::json_type::JsonNativeType;
    use datatypes::vectors::json::remainder_shape;
    use mito_codec::row_converter::build_primary_key_codec;
    use rand::rngs::StdRng;
    use rand::{Rng, SeedableRng};
    use store_api::metadata::{ColumnMetadata, RegionMetadataBuilder};
    use store_api::storage::RegionId;
    use store_api::storage::consts::ReservedColumnId;
    use table::predicate::Predicate;

    use super::*;
    use crate::memtable::bulk::context::BulkIterContext;
    use crate::sst::{FlatSchemaOptions, to_flat_sst_arrow_schema};
    use crate::test_util::memtable_util::{
        build_key_values_with_ts_seq_values, metadata_for_test, region_metadata_to_row_schema,
    };

    struct MutationInput<'a> {
        k0: &'a str,
        k1: u32,
        timestamps: &'a [i64],
        v1: &'a [Option<f64>],
        sequence: u64,
    }

    #[test]
    fn test_to_mutation_keeps_list_type_extension() {
        let list_type =
            ConcreteDataType::list_datatype(Arc::new(ConcreteDataType::int32_datatype()));
        let mut builder = RegionMetadataBuilder::new(RegionId::new(1, 1));
        builder
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new(
                    "ts",
                    ConcreteDataType::timestamp_millisecond_datatype(),
                    false,
                ),
                semantic_type: SemanticType::Timestamp,
                column_id: 0,
            })
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new("l", list_type.clone(), true),
                semantic_type: SemanticType::Field,
                column_id: 1,
            })
            .primary_key(vec![]);
        let metadata = Arc::new(builder.build().unwrap());

        let list_value = Value::List(datatypes::value::ListValue::new(
            vec![Value::Int32(1), Value::Int32(2)],
            Arc::new(ConcreteDataType::int32_datatype()),
        ));
        let mut list_builder = list_type.create_mutable_vector(1);
        list_builder.push_value_ref(&list_value.as_value_ref());
        let batch = RecordBatch::try_new(
            metadata.schema.arrow_schema().clone(),
            vec![
                Arc::new(TimestampMillisecondArray::from(vec![1])),
                list_builder.to_vector().to_arrow_array(),
            ],
        )
        .unwrap();
        let part = BulkPart {
            batch,
            max_timestamp: 1,
            min_timestamp: 1,
            sequence: 1,
            min_sequence: 1,
            timestamp_index: 0,
            raw_data: None,
        };

        // `TimeSeriesMemtable::write_bulk` decodes the rows of this mutation.
        let mutation = part.to_mutation(&metadata).unwrap();
        let key_values = KeyValues::new(&metadata, mutation).unwrap();
        let fields: Vec<_> = key_values
            .iter()
            .map(|kv| kv.fields().map(Value::from).collect::<Vec<_>>())
            .collect();
        assert_eq!(vec![vec![list_value]], fields);
    }

    #[test]
    fn test_sort_primary_key_record_batch_with_duplicate_dictionary_values() {
        // Dictionary keys 1 and 2 both represent "series_a". This can happen after Arrow
        // concatenates dictionaries because dictionary deduplication is best-effort.
        let primary_key = DictionaryArray::try_new(
            UInt32Array::from(vec![0, 1, 0, 2, 2]),
            Arc::new(BinaryArray::from_vec(vec![
                b"series_b".as_slice(),
                b"series_a".as_slice(),
                b"series_a".as_slice(),
            ])),
        )
        .unwrap();
        let timestamps = TimestampMillisecondArray::from(vec![20, 30, 10, 30, 10]);
        let sequences = UInt64Array::from(vec![5, 6, 4, 8, 9]);
        let row_ids = UInt32Array::from_iter_values(0..5);
        let op_types = UInt8Array::from_value(OpType::Put as u8, 5);
        let schema = Arc::new(Schema::new(vec![
            Field::new("row_id", ArrowDataType::UInt32, false),
            Field::new(
                "ts",
                ArrowDataType::Timestamp(TimeUnit::Millisecond, None),
                false,
            ),
            Field::new(
                PRIMARY_KEY_COLUMN_NAME,
                ArrowDataType::Dictionary(
                    Box::new(ArrowDataType::UInt32),
                    Box::new(ArrowDataType::Binary),
                ),
                false,
            ),
            Field::new("__sequence", ArrowDataType::UInt64, false),
            Field::new("__op_type", ArrowDataType::UInt8, false),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(row_ids),
                Arc::new(timestamps),
                Arc::new(primary_key),
                Arc::new(sequences),
                Arc::new(op_types),
            ],
        )
        .unwrap();

        let expected_indices = lexsort_primary_key_indices(&batch).unwrap();
        let expected =
            datatypes::arrow::compute::take_record_batch(&batch, &expected_indices).unwrap();
        let actual = sort_primary_key_record_batch(&batch).unwrap();

        let expected_row_ids = expected
            .column(0)
            .as_any()
            .downcast_ref::<UInt32Array>()
            .unwrap();
        let actual_row_ids = actual
            .column(0)
            .as_any()
            .downcast_ref::<UInt32Array>()
            .unwrap();
        assert_eq!(expected_row_ids, actual_row_ids);
        assert_eq!(actual_row_ids.values(), &[4, 3, 1, 2, 0]);
    }

    #[test]
    fn test_sort_primary_key_record_batch_against_lexsort() {
        let mut rng = StdRng::seed_from_u64(0x5eed);
        for _ in 0..100 {
            let num_rows = rng.random_range(0..128);
            let keys = UInt32Array::from_iter_values((0..num_rows).map(|_| rng.random_range(0..8)));
            let primary_key = DictionaryArray::try_new(
                keys,
                Arc::new(BinaryArray::from_vec(vec![
                    b"d".as_slice(),
                    b"a".as_slice(),
                    b"c".as_slice(),
                    b"b".as_slice(),
                    b"a".as_slice(),
                    b"d".as_slice(),
                    b"b".as_slice(),
                    b"c".as_slice(),
                ])),
            )
            .unwrap();
            let timestamps = TimestampMillisecondArray::from_iter_values(
                (0..num_rows).map(|_| rng.random_range(-1000..1000)),
            );
            // Unique sequences ensure that the oracle and fast path have no fully equal sort keys.
            let sequences = UInt64Array::from_iter_values(0..num_rows as u64);
            let row_ids = UInt32Array::from_iter_values(0..num_rows as u32);
            let op_types = UInt8Array::from_value(OpType::Put as u8, num_rows);
            let schema = Arc::new(Schema::new(vec![
                Field::new("row_id", ArrowDataType::UInt32, false),
                Field::new(
                    "ts",
                    ArrowDataType::Timestamp(TimeUnit::Millisecond, None),
                    false,
                ),
                Field::new(
                    PRIMARY_KEY_COLUMN_NAME,
                    ArrowDataType::Dictionary(
                        Box::new(ArrowDataType::UInt32),
                        Box::new(ArrowDataType::Binary),
                    ),
                    false,
                ),
                Field::new("__sequence", ArrowDataType::UInt64, false),
                Field::new("__op_type", ArrowDataType::UInt8, false),
            ]));
            let batch = RecordBatch::try_new(
                schema,
                vec![
                    Arc::new(row_ids),
                    Arc::new(timestamps),
                    Arc::new(primary_key),
                    Arc::new(sequences),
                    Arc::new(op_types),
                ],
            )
            .unwrap();

            let expected_indices = lexsort_primary_key_indices(&batch).unwrap();
            let expected =
                datatypes::arrow::compute::take_record_batch(&batch, &expected_indices).unwrap();
            let actual = sort_primary_key_record_batch(&batch).unwrap();
            assert_eq!(expected.column(0), actual.column(0));
        }
    }

    #[test]
    fn test_decoded_dictionary_counts_only_selected_entries() -> Result<(), Box<dyn Error>> {
        let long = "x".repeat(64 * 1024);
        let entries = ["skip", long.as_str(), "a", "bb"];
        let strings = StringArray::from_iter_values(entries);
        let binary = BinaryArray::from_iter_values(entries.map(str::as_bytes));
        for values in [Arc::new(strings) as ArrayRef, Arc::new(binary) as ArrayRef] {
            for (keys, distinct, payload) in [
                (vec![2, 3], 2, 3),
                (vec![0, 2, 3], 3, 7),
                (vec![0, 0, 3], 2, 6),
                (vec![3, 2], 2, 3),
            ] {
                let dict = DictionaryArray::try_new(UInt32Array::from(keys), values.clone())?;
                assert_eq!(
                    4 * (dict.len() + distinct + 1) + payload,
                    decoded_size(&dict.to_data())
                );
            }
            let keys = UInt32Array::from(vec![Some(0), Some(1), None, Some(2), Some(1)]);
            let dict = DictionaryArray::try_new(keys, values.slice(1, 3))?;
            let data = dict.to_data();
            // Four keys, one validity byte, three offsets and two distinct short values.
            assert_eq!(16 + 1 + 12 + 3, decoded_size(&data.slice(1, 4)));
            assert_eq!(4 + 1 + 4, decoded_size(&data.slice(2, 1)));
            assert_eq!(20 + 1 + 16 + long.len() + 3, decoded_size(&data));
        }
        let values = StringArray::from_iter_values((0..300).map(|_| "key"));
        let keys = UInt32Array::from(vec![299, 0, 64, 299, 63]);
        let dict = DictionaryArray::try_new(keys, Arc::new(values))?;
        assert_eq!(5 * 4 + 5 * 4 + 4 * 3, decoded_size(&dict.to_data()));
        Ok(())
    }

    #[test]
    fn test_decoded_size_of_sliced_view_list() {
        let mut lists = ListBuilder::new(StringViewBuilder::new());
        lists.values().append_value("x".repeat(64 * 1024));
        lists.append(true);
        lists.values().append_value("inline");
        lists.values().append_value("y".repeat(13));
        lists.append(true);
        let selected = lists.finish().slice(1, 1);
        // Two list offsets, two descriptors, and only the non-inline payload.
        assert_eq!(decoded_size(&selected.to_data()), 8 + 32 + 13);
    }

    #[test]
    fn test_nested_view_payloads_in_sliced_lists() -> Result<(), Box<dyn Error>> {
        let long = "x".repeat(64 * 1024);
        let values: ArrayRef = Arc::new(StringViewArray::from(vec![
            "inline",
            long.as_str(),
            "unused",
        ]));
        let field = Arc::new(Field::new_list_field(ArrowDataType::Utf8View, false));
        let offsets = OffsetBuffer::new(vec![0_i64, 1, 2, 3].into());
        let large = LargeListArray::try_new(field.clone(), offsets, values.clone(), None)?;
        let fixed = FixedSizeListArray::try_new(field.clone(), 1, values.clone(), None)?;
        let payload = 16 + long.len();
        assert_eq!(16 + payload, decoded_size(&large.to_data().slice(1, 1)));
        assert_eq!(payload, decoded_size(&fixed.to_data().slice(1, 1)));

        let views = ListViewArray::try_new(
            field.clone(),
            vec![2, 1, 1].into(),
            vec![1, 1, 1].into(),
            values.clone(),
            None,
        )?;
        let large_views = LargeListViewArray::try_new(
            field,
            vec![2, 1, 0].into(),
            vec![1, 1, 1].into(),
            values,
            None,
        )?;
        assert_eq!(16 + 2 * payload, decoded_size(&views.to_data().slice(1, 2)));
        assert_eq!(
            32 + payload + 16,
            decoded_size(&large_views.to_data().slice(1, 2))
        );
        Ok(())
    }

    #[test]
    fn test_ipc_view_allocation_counted_once() -> std::result::Result<(), Box<dyn std::error::Error>>
    {
        let mut builder = BinaryViewBuilder::new();
        let block = builder.append_block(arrow::buffer::Buffer::from(vec![1u8; 1024]));
        builder.append_null();
        for _ in 1..1000 {
            builder.try_append_view(block, 0, 1024)?;
        }
        let batch = RecordBatch::try_from_iter([
            ("payload", Arc::new(builder.finish()) as ArrayRef),
            (
                "id",
                Arc::new(UInt32Array::from_iter_values(0..1000)) as ArrayRef,
            ),
        ])?;
        let mut writer = StreamWriter::try_new(Vec::new(), &batch.schema())?;
        writer.write(&batch)?;
        let bytes = writer.into_inner()?;
        let decoded = StreamReader::try_new(bytes.as_slice(), None)?
            .next()
            .ok_or("missing batch")??;
        let data = decoded.column(0).to_data();
        // One null, 999 references to the same payload, and a sibling UInt32 column.
        assert_eq!(
            batch_decoded_size(&decoded),
            1000 * (16 + 4) + 125 + 999 * 1024
        );
        assert_eq!(batch_decoded_size(&decoded.slice(1, 1)), 16 + 4 + 1024);
        assert_eq!(
            batches_estimated_size(&[decoded.slice(0, 1), decoded.slice(1, 999)]),
            batches_estimated_size(std::slice::from_ref(&decoded))
        );
        assert_eq!(data.buffers()[0].data_ptr(), data.buffers()[1].data_ptr());
        assert_eq!(
            batches_estimated_size(std::slice::from_ref(&decoded)),
            data.buffers()[1].capacity()
        );
        Ok(())
    }

    #[test]
    fn test_unordered_part_tracks_estimated_bytes() {
        let mut part = UnorderedPart::new();
        let bulk_part = BulkPart {
            batch: RecordBatch::new_empty(Arc::new(arrow::datatypes::Schema::empty())),
            max_timestamp: 0,
            min_timestamp: 0,
            sequence: 0,
            min_sequence: 0,
            timestamp_index: 0,
            raw_data: None,
        };
        let estimated_size = bulk_part.estimated_size();

        part.push(bulk_part);
        assert_eq!(estimated_size, part.estimated_bytes());
        part.clear();
        assert_eq!(0, part.estimated_bytes());
        assert!(part.is_empty());
    }

    #[test]
    fn test_unordered_part_should_accept() {
        let mut part = UnorderedPart::new();
        part.set_threshold(10);
        assert!(part.should_accept(9));
        assert!(!part.should_accept(10));
    }

    fn encode(input: &[MutationInput]) -> EncodedBulkPart {
        let metadata = metadata_for_test();
        let kvs = input
            .iter()
            .map(|m| {
                build_key_values_with_ts_seq_values(
                    &metadata,
                    m.k0.to_string(),
                    m.k1,
                    m.timestamps.iter().copied(),
                    m.v1.iter().copied(),
                    m.sequence,
                )
            })
            .collect::<Vec<_>>();
        let schema = to_flat_sst_arrow_schema(&metadata, &FlatSchemaOptions::default());
        let primary_key_codec = build_primary_key_codec(&metadata);
        let mut converter = BulkPartConverter::new(&metadata, schema, 64, primary_key_codec, true);
        for kv in kvs {
            converter.append_key_values(&kv).unwrap();
        }
        let part = converter.convert().unwrap();
        let encoder = BulkPartEncoder::new(metadata, 1024).unwrap();
        encoder.encode_part(&part).unwrap().unwrap()
    }

    #[test]
    fn test_write_and_read_part_projection() {
        let part = encode(&[
            MutationInput {
                k0: "a",
                k1: 0,
                timestamps: &[1],
                v1: &[Some(0.1)],
                sequence: 0,
            },
            MutationInput {
                k0: "b",
                k1: 0,
                timestamps: &[1],
                v1: &[Some(0.0)],
                sequence: 0,
            },
            MutationInput {
                k0: "a",
                k1: 0,
                timestamps: &[2],
                v1: &[Some(0.2)],
                sequence: 1,
            },
        ]);

        let projection = &[4u32];
        let reader = part
            .read(
                Arc::new(
                    BulkIterContext::new(
                        part.metadata.region_metadata.clone(),
                        Some(projection.as_slice()),
                        None,
                        false,
                        crate::sst::parquet::DEFAULT_READ_BATCH_SIZE,
                    )
                    .unwrap(),
                ),
                None,
                None,
            )
            .unwrap()
            .expect("expect at least one row group");

        let mut total_rows_read = 0;
        let mut field: Vec<f64> = vec![];
        for res in reader {
            let batch = res.unwrap();
            assert_eq!(5, batch.num_columns());
            field.extend_from_slice(
                batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Float64Array>()
                    .unwrap()
                    .values(),
            );
            total_rows_read += batch.num_rows();
        }
        assert_eq!(3, total_rows_read);
        assert_eq!(vec![0.1, 0.2, 0.0], field);
    }

    fn prepare(key_values: Vec<(&str, u32, (i64, i64), u64)>) -> EncodedBulkPart {
        let metadata = metadata_for_test();
        let kvs = key_values
            .into_iter()
            .map(|(k0, k1, (start, end), sequence)| {
                let ts = start..end;
                let v1 = (start..end).map(|_| None);
                build_key_values_with_ts_seq_values(&metadata, k0.to_string(), k1, ts, v1, sequence)
            })
            .collect::<Vec<_>>();
        let schema = to_flat_sst_arrow_schema(&metadata, &FlatSchemaOptions::default());
        let primary_key_codec = build_primary_key_codec(&metadata);
        let mut converter = BulkPartConverter::new(&metadata, schema, 64, primary_key_codec, true);
        for kv in kvs {
            converter.append_key_values(&kv).unwrap();
        }
        let part = converter.convert().unwrap();
        let encoder = BulkPartEncoder::new(metadata, 1024).unwrap();
        encoder.encode_part(&part).unwrap().unwrap()
    }

    fn check_prune_row_group(
        part: &EncodedBulkPart,
        predicate: Option<Predicate>,
        expected_rows: usize,
    ) {
        let context = Arc::new(
            BulkIterContext::new(
                part.metadata.region_metadata.clone(),
                None,
                predicate,
                false,
                crate::sst::parquet::DEFAULT_READ_BATCH_SIZE,
            )
            .unwrap(),
        );
        let reader = part
            .read(context, None, None)
            .unwrap()
            .expect("expect at least one row group");
        let mut total_rows_read = 0;
        for res in reader {
            let batch = res.unwrap();
            total_rows_read += batch.num_rows();
        }
        // Should only read row group 1.
        assert_eq!(expected_rows, total_rows_read);
    }

    #[test]
    fn test_prune_row_groups() {
        let part = prepare(vec![
            ("a", 0, (0, 40), 1),
            ("a", 1, (0, 60), 1),
            ("b", 0, (0, 100), 2),
            ("b", 1, (100, 180), 3),
            ("b", 1, (180, 210), 4),
        ]);

        let context = Arc::new(
            BulkIterContext::new(
                part.metadata.region_metadata.clone(),
                None,
                Some(Predicate::new(vec![datafusion_expr::col("ts").eq(
                    datafusion_expr::lit(ScalarValue::TimestampMillisecond(Some(300), None)),
                )])),
                false,
                crate::sst::parquet::DEFAULT_READ_BATCH_SIZE,
            )
            .unwrap(),
        );
        assert!(part.read(context, None, None).unwrap().is_none());

        check_prune_row_group(&part, None, 310);

        check_prune_row_group(
            &part,
            Some(Predicate::new(vec![
                datafusion_expr::col("k0").eq(datafusion_expr::lit("a")),
                datafusion_expr::col("k1").eq(datafusion_expr::lit(0u32)),
            ])),
            40,
        );

        check_prune_row_group(
            &part,
            Some(Predicate::new(vec![
                datafusion_expr::col("k0").eq(datafusion_expr::lit("a")),
                datafusion_expr::col("k1").eq(datafusion_expr::lit(1u32)),
            ])),
            60,
        );

        check_prune_row_group(
            &part,
            Some(Predicate::new(vec![
                datafusion_expr::col("k0").eq(datafusion_expr::lit("a")),
            ])),
            100,
        );

        check_prune_row_group(
            &part,
            Some(Predicate::new(vec![
                datafusion_expr::col("k0").eq(datafusion_expr::lit("b")),
                datafusion_expr::col("k1").eq(datafusion_expr::lit(0u32)),
            ])),
            100,
        );

        // Predicates over field column can do precise filtering.
        check_prune_row_group(
            &part,
            Some(Predicate::new(vec![
                datafusion_expr::col("v0").eq(datafusion_expr::lit(150i64)),
            ])),
            1,
        );
    }

    fn json2_shape_test_metadata(legacy: bool) -> RegionMetadataRef {
        let settings = JsonSettings::try_new(vec![], Some(0)).unwrap();
        let json_metadata = if legacy {
            JsonMetadata::new_v1(settings)
        } else {
            JsonMetadata::new(settings)
        };
        let mut column = ColumnSchema::new(
            "data",
            ConcreteDataType::json2(JsonNativeType::object()),
            true,
        );
        column.with_extension_type(&Json2ExtensionType::new(Arc::new(json_metadata)));
        let mut builder = RegionMetadataBuilder::new(RegionId::new(1, 2));
        builder
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new(
                    "ts",
                    ConcreteDataType::timestamp_millisecond_datatype(),
                    false,
                ),
                semantic_type: SemanticType::Timestamp,
                column_id: 0,
            })
            .push_column_metadata(ColumnMetadata {
                column_schema: column,
                semantic_type: SemanticType::Field,
                column_id: 1,
            })
            .primary_key(vec![]);
        Arc::new(builder.build().unwrap())
    }

    fn json2_shape_test_part(
        metadata: &RegionMetadataRef,
        rows: &[(i64, Option<serde_json::Value>)],
        capture: bool,
    ) -> BulkPart {
        let schema = to_flat_sst_arrow_schema(
            metadata,
            &FlatSchemaOptions::from_encoding(metadata.primary_key_encoding),
        );
        let mut converter = BulkPartConverter::new(
            metadata,
            schema,
            rows.len(),
            build_primary_key_codec(metadata),
            true,
        );
        if capture {
            converter.enable_json2_remainder_shape_capture();
        }
        let rows = rows
            .iter()
            .map(|(ts, value)| Row {
                values: vec![
                    api::v1::Value {
                        value_data: Some(ValueData::TimestampMillisecondValue(*ts)),
                    },
                    api::v1::Value {
                        value_data: value.as_ref().map(|value| {
                            ValueData::JsonValue(encode_json_value(JsonValue::from(value.clone())))
                        }),
                    },
                ],
            })
            .collect();
        let mutation = Mutation {
            op_type: OpType::Put as i32,
            sequence: 1,
            rows: Some(api::v1::Rows {
                schema: region_metadata_to_row_schema(metadata),
                rows,
            }),
            write_hint: None,
        };
        let values = KeyValues::new(metadata, mutation).unwrap();
        converter.append_key_values(&values).unwrap();
        converter.convert().unwrap()
    }

    fn json2_shape_values(part: &BulkPart) -> Vec<Option<Vec<u8>>> {
        let root = part
            .batch
            .column_by_name("data")
            .unwrap()
            .as_any()
            .downcast_ref::<StructArray>()
            .unwrap();
        let shape = remainder_shape(root).unwrap();
        let values = shape
            .values()
            .as_any()
            .downcast_ref::<BinaryArray>()
            .unwrap();
        shape
            .keys()
            .iter()
            .map(|key| key.map(|key| values.value(key as usize).to_vec()))
            .collect()
    }

    #[test]
    fn test_bulk_part_json2_capture_across_sort_batches_and_strip() {
        let metadata = json2_shape_test_metadata(false);
        let rows = vec![
            (40, Some(serde_json::json!({"a": 1}))),
            (10, Some(serde_json::json!({"a": {"b": 2}}))),
            (30, None),
            (20, Some(serde_json::json!({"a": 3}))),
        ];
        let without_capture = json2_shape_test_part(&metadata, &rows, false);
        let root = without_capture
            .batch
            .column_by_name("data")
            .unwrap()
            .as_any()
            .downcast_ref::<StructArray>()
            .unwrap();
        assert!(remainder_shape(root).is_none());
        let mut unchanged = without_capture;
        unchanged.raw_data = Some(ArrowIpc::default());
        let columns_ptr = unchanged.batch.columns().as_ptr();
        let unchanged = unchanged.without_remainder_shapes().unwrap();
        assert_eq!(columns_ptr, unchanged.batch.columns().as_ptr());
        assert!(unchanged.raw_data.is_some());

        let part = json2_shape_test_part(&metadata, &rows, true);
        let expected = [1, 3, 2, 0].map(|index| {
            rows[index].1.as_ref().map(|_| {
                json2_shape_values(&json2_shape_test_part(
                    &metadata,
                    &rows[index..=index],
                    true,
                ))[0]
                    .clone()
                    .unwrap()
            })
        });
        let shapes = json2_shape_values(&part);
        assert_eq!(expected.as_slice(), shapes);
        let timestamps = part
            .timestamps()
            .as_any()
            .downcast_ref::<TimestampMillisecondArray>()
            .unwrap();
        assert_eq!(vec![10, 20, 30, 40], timestamps.values().to_vec());
        let root = part
            .batch
            .column_by_name("data")
            .unwrap()
            .as_any()
            .downcast_ref::<StructArray>()
            .unwrap();
        let remainder = root
            .column_by_name(datatypes::extension::json::JSON2_REMAINDER_FIELD_NAME)
            .unwrap();
        assert_eq!(
            vec![
                Some(serde_json::json!({"a": {"b": 2}})),
                Some(serde_json::json!({"a": 3})),
                None,
                Some(serde_json::json!({"a": 1})),
            ],
            datatypes::vectors::json::variant::variant_to_json_values(remainder).unwrap()
        );
        assert_eq!(shapes[1], shapes[3]);
        assert_ne!(shapes[0], shapes[1]);
        assert_eq!(shapes[2], None);

        let filtered = crate::memtable::time_partition::filter_record_batch(&part, 15, 35)
            .unwrap()
            .unwrap();
        assert_eq!(
            vec![shapes[1].clone(), shapes[2].clone()],
            json2_shape_values(&filtered)
        );
        let mut stripped = part.clone();
        stripped.raw_data = Some(ArrowIpc::default());
        let stripped = stripped.without_remainder_shapes().unwrap();
        assert!(stripped.raw_data.is_none());
        assert_eq!(stripped.batch.num_rows(), part.num_rows());

        let mut unordered = UnorderedPart::new();
        unordered.push(part.clone());
        let single = unordered.to_bulk_part(&metadata).unwrap().unwrap();
        assert_eq!(shapes, json2_shape_values(&single));
        unordered.push(part);
        let merged = unordered.to_bulk_part(&metadata).unwrap().unwrap();
        let root = merged
            .batch
            .column_by_name("data")
            .unwrap()
            .as_any()
            .downcast_ref::<StructArray>()
            .unwrap();
        assert!(remainder_shape(root).is_none());
    }

    #[test]
    fn test_bulk_part_json2_capture_all_null_legacy_and_encoder_strips() {
        let metadata = json2_shape_test_metadata(false);
        let all_null = json2_shape_test_part(&metadata, &[(1, None), (2, None)], true);
        assert_eq!(2, all_null.num_rows());
        let all_null = all_null
            .batch
            .column_by_name("data")
            .unwrap()
            .as_any()
            .downcast_ref::<StructArray>()
            .unwrap();
        assert!(remainder_shape(all_null).is_none());

        let legacy = json2_shape_test_part(
            &json2_shape_test_metadata(true),
            &[(1, Some(serde_json::json!({"a": 1})))],
            true,
        );
        let root = legacy
            .batch
            .column_by_name("data")
            .unwrap()
            .as_any()
            .downcast_ref::<StructArray>()
            .unwrap();
        assert!(remainder_shape(root).is_none());

        let part = json2_shape_test_part(
            &metadata,
            &[
                (1, Some(serde_json::json!({"a": 1}))),
                (2, Some(serde_json::json!({"a": 2, "b": [true]}))),
            ],
            true,
        );
        let root = part
            .batch
            .column_by_name("data")
            .unwrap()
            .as_any()
            .downcast_ref::<StructArray>()
            .unwrap();
        assert!(remainder_shape(root).is_some());
        let encoder = BulkPartEncoder::new(metadata.clone(), 1024).unwrap();
        let encoded = encoder.encode_part(&part).unwrap().unwrap();
        let schema = encoded.schema();
        assert_eq!(
            datatypes::vectors::json::strip_remainder_shape_schema(&schema),
            schema
        );
        let encoded = encoder
            .encode_record_batch_iter(
                Box::new(std::iter::once(Ok(part.batch.clone()))),
                part.batch.schema(),
                part.min_timestamp,
                part.max_timestamp,
                part.min_sequence..=part.sequence,
                &mut BulkPartEncodeMetrics::default(),
            )
            .unwrap()
            .unwrap();
        let schema = encoded.schema();
        assert_eq!(
            datatypes::vectors::json::strip_remainder_shape_schema(&schema),
            schema
        );

        let mutation = part.to_mutation(&metadata).unwrap();
        assert_eq!(mutation.rows.as_ref().unwrap().rows.len(), 2);
        // Rows follow the declared row schema, not the flat batch column layout.
        let rows = mutation.rows.as_ref().unwrap();
        let ts_index = rows
            .schema
            .iter()
            .position(|col| col.column_name == "ts")
            .unwrap();
        let timestamps = part
            .batch
            .column_by_name("ts")
            .unwrap()
            .as_any()
            .downcast_ref::<TimestampMillisecondArray>()
            .unwrap();
        for (row, ts) in rows.rows.iter().zip(timestamps.values()) {
            assert_eq!(rows.schema.len(), row.values.len());
            assert_eq!(
                Some(ValueData::TimestampMillisecondValue(*ts)),
                row.values[ts_index].value_data
            );
        }

        // The flat primary-key column is a dictionary, which the IPC encoder rejects.
        let mut wal_part = part.clone();
        wal_part.batch = wal_part.batch.project(&[0, 1]).unwrap();
        let entry = BulkWalEntry::try_from(&wal_part).unwrap();
        let replayed = BulkPart::try_from(entry).unwrap();
        let root = replayed
            .batch
            .column_by_name("data")
            .unwrap()
            .as_any()
            .downcast_ref::<StructArray>()
            .unwrap();
        assert!(remainder_shape(root).is_none());
        assert_eq!(
            datatypes::vectors::json::variant::variant_to_json_values(
                root.column_by_name(datatypes::extension::json::JSON2_REMAINDER_FIELD_NAME)
                    .unwrap()
            )
            .unwrap(),
            vec![
                Some(serde_json::json!({"a": 1})),
                Some(serde_json::json!({"a": 2, "b": [true]})),
            ]
        );
    }

    #[test]
    fn test_bulk_wal_entry_never_carries_a_forged_shape() -> Result<(), Box<dyn Error>> {
        let metadata = json2_shape_test_metadata(false);
        let mut part =
            json2_shape_test_part(&metadata, &[(1, Some(serde_json::json!({"a": 1})))], true);
        // The flat primary-key dictionary cannot be encoded into a single IPC frame.
        part.batch = part.batch.project(&[0, 1])?;
        // A client's IPC bytes can end in a fully marked shape.
        part.raw_data = Some(ArrowIpc::default());
        let root = part
            .batch
            .column_by_name("data")
            .unwrap()
            .as_any()
            .downcast_ref::<StructArray>()
            .unwrap();
        assert!(remainder_shape(root).is_some());

        let replayed = BulkPart::try_from(BulkWalEntry::try_from(&part)?)?;
        let root = replayed
            .batch
            .column_by_name("data")
            .unwrap()
            .as_any()
            .downcast_ref::<StructArray>()
            .unwrap();
        assert!(remainder_shape(root).is_none());
        assert_eq!(
            vec![Some(serde_json::json!({"a": 1}))],
            datatypes::vectors::json::variant::variant_to_json_values(
                root.column_by_name(datatypes::extension::json::JSON2_REMAINDER_FIELD_NAME)
                    .unwrap()
            )?
        );
        Ok(())
    }

    #[test]
    fn test_bulk_part_converter_append_and_convert() {
        let metadata = metadata_for_test();
        let capacity = 100;
        let primary_key_codec = build_primary_key_codec(&metadata);
        let schema = to_flat_sst_arrow_schema(
            &metadata,
            &FlatSchemaOptions::from_encoding(metadata.primary_key_encoding),
        );

        let mut converter =
            BulkPartConverter::new(&metadata, schema, capacity, primary_key_codec, true);

        let key_values1 = build_key_values_with_ts_seq_values(
            &metadata,
            "key1".to_string(),
            1u32,
            vec![1000, 2000].into_iter(),
            vec![Some(1.0), Some(2.0)].into_iter(),
            1,
        );

        let key_values2 = build_key_values_with_ts_seq_values(
            &metadata,
            "key2".to_string(),
            2u32,
            vec![1500].into_iter(),
            vec![Some(3.0)].into_iter(),
            2,
        );

        converter.append_key_values(&key_values1).unwrap();
        converter.append_key_values(&key_values2).unwrap();

        let bulk_part = converter.convert().unwrap();

        assert_eq!(bulk_part.num_rows(), 3);
        assert_eq!(bulk_part.min_timestamp, 1000);
        assert_eq!(bulk_part.max_timestamp, 2000);
        assert_eq!(bulk_part.sequence, 2);
        assert_eq!(bulk_part.timestamp_index, bulk_part.batch.num_columns() - 4);

        // Validate primary key columns are stored
        // Schema should include primary key columns k0 and k1 at the beginning
        let schema = bulk_part.batch.schema();
        let field_names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
        assert_eq!(
            field_names,
            vec![
                "k0",
                "k1",
                "v0",
                "v1",
                "ts",
                "__primary_key",
                "__sequence",
                "__op_type"
            ]
        );
    }

    #[test]
    fn test_bulk_part_converter_sorting() {
        let metadata = metadata_for_test();
        let capacity = 100;
        let primary_key_codec = build_primary_key_codec(&metadata);
        let schema = to_flat_sst_arrow_schema(
            &metadata,
            &FlatSchemaOptions::from_encoding(metadata.primary_key_encoding),
        );

        let mut converter =
            BulkPartConverter::new(&metadata, schema, capacity, primary_key_codec, true);

        let key_values1 = build_key_values_with_ts_seq_values(
            &metadata,
            "z_key".to_string(),
            3u32,
            vec![3000].into_iter(),
            vec![Some(3.0)].into_iter(),
            3,
        );

        let key_values2 = build_key_values_with_ts_seq_values(
            &metadata,
            "a_key".to_string(),
            1u32,
            vec![1000].into_iter(),
            vec![Some(1.0)].into_iter(),
            1,
        );

        let key_values3 = build_key_values_with_ts_seq_values(
            &metadata,
            "m_key".to_string(),
            2u32,
            vec![2000].into_iter(),
            vec![Some(2.0)].into_iter(),
            2,
        );

        converter.append_key_values(&key_values1).unwrap();
        converter.append_key_values(&key_values2).unwrap();
        converter.append_key_values(&key_values3).unwrap();

        let bulk_part = converter.convert().unwrap();

        assert_eq!(bulk_part.num_rows(), 3);

        let ts_column = bulk_part.batch.column(bulk_part.timestamp_index);
        let seq_column = bulk_part.batch.column(bulk_part.batch.num_columns() - 2);

        let ts_array = ts_column
            .as_any()
            .downcast_ref::<TimestampMillisecondArray>()
            .unwrap();
        let seq_array = seq_column.as_any().downcast_ref::<UInt64Array>().unwrap();

        assert_eq!(ts_array.values(), &[1000, 2000, 3000]);
        assert_eq!(seq_array.values(), &[1, 2, 3]);

        // Validate primary key columns are stored
        let schema = bulk_part.batch.schema();
        let field_names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
        assert_eq!(
            field_names,
            vec![
                "k0",
                "k1",
                "v0",
                "v1",
                "ts",
                "__primary_key",
                "__sequence",
                "__op_type"
            ]
        );
    }

    #[test]
    fn test_bulk_part_converter_empty() {
        let metadata = metadata_for_test();
        let capacity = 10;
        let primary_key_codec = build_primary_key_codec(&metadata);
        let schema = to_flat_sst_arrow_schema(
            &metadata,
            &FlatSchemaOptions::from_encoding(metadata.primary_key_encoding),
        );

        let converter =
            BulkPartConverter::new(&metadata, schema, capacity, primary_key_codec, true);

        let bulk_part = converter.convert().unwrap();

        assert_eq!(bulk_part.num_rows(), 0);
        assert_eq!(bulk_part.min_timestamp, i64::MAX);
        assert_eq!(bulk_part.max_timestamp, i64::MIN);
        assert_eq!(bulk_part.sequence, SequenceNumber::MIN);

        // Validate primary key columns are present in schema even for empty batch
        let schema = bulk_part.batch.schema();
        let field_names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
        assert_eq!(
            field_names,
            vec![
                "k0",
                "k1",
                "v0",
                "v1",
                "ts",
                "__primary_key",
                "__sequence",
                "__op_type"
            ]
        );
    }

    #[test]
    fn test_bulk_part_converter_without_primary_key_columns() {
        let metadata = metadata_for_test();
        let primary_key_codec = build_primary_key_codec(&metadata);
        let schema = to_flat_sst_arrow_schema(
            &metadata,
            &FlatSchemaOptions {
                raw_pk_columns: false,
                string_pk_use_dict: true,
                ..Default::default()
            },
        );

        let capacity = 100;
        let mut converter =
            BulkPartConverter::new(&metadata, schema, capacity, primary_key_codec, false);

        let key_values1 = build_key_values_with_ts_seq_values(
            &metadata,
            "key1".to_string(),
            1u32,
            vec![1000, 2000].into_iter(),
            vec![Some(1.0), Some(2.0)].into_iter(),
            1,
        );

        let key_values2 = build_key_values_with_ts_seq_values(
            &metadata,
            "key2".to_string(),
            2u32,
            vec![1500].into_iter(),
            vec![Some(3.0)].into_iter(),
            2,
        );

        converter.append_key_values(&key_values1).unwrap();
        converter.append_key_values(&key_values2).unwrap();

        let bulk_part = converter.convert().unwrap();

        assert_eq!(bulk_part.num_rows(), 3);
        assert_eq!(bulk_part.min_timestamp, 1000);
        assert_eq!(bulk_part.max_timestamp, 2000);
        assert_eq!(bulk_part.sequence, 2);
        assert_eq!(bulk_part.timestamp_index, bulk_part.batch.num_columns() - 4);

        // Validate primary key columns are NOT stored individually
        let schema = bulk_part.batch.schema();
        let field_names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
        assert_eq!(
            field_names,
            vec!["v0", "v1", "ts", "__primary_key", "__sequence", "__op_type"]
        );
    }

    #[allow(clippy::too_many_arguments)]
    fn build_key_values_with_sparse_encoding(
        metadata: &RegionMetadataRef,
        table_id: u32,
        tsid: u64,
        k0: String,
        k1: String,
        timestamps: impl Iterator<Item = i64>,
        values: impl Iterator<Item = Option<f64>>,
        sequence: SequenceNumber,
    ) -> KeyValues {
        // Encode the primary key (__table_id, __tsid, k0, k1) into binary format using the sparse codec
        let pk_values = vec![
            (ReservedColumnId::table_id(), Value::UInt32(table_id)),
            (ReservedColumnId::tsid(), Value::UInt64(tsid)),
            (0, Value::String(k0.clone().into())),
            (1, Value::String(k1.clone().into())),
        ];
        let mut encoded_key = Vec::new();
        mito_codec::row_converter::SparsePrimaryKeyCodec::schemaless()
            .encode_values(&pk_values, &mut encoded_key)
            .unwrap();
        assert!(!encoded_key.is_empty());

        // Create schema for sparse encoding: __primary_key, ts, v0, v1
        let column_schema = vec![
            api::v1::ColumnSchema {
                column_name: PRIMARY_KEY_COLUMN_NAME.to_string(),
                datatype: api::helper::ColumnDataTypeWrapper::try_from(
                    ConcreteDataType::binary_datatype(),
                )
                .unwrap()
                .datatype() as i32,
                semantic_type: api::v1::SemanticType::Tag as i32,
                ..Default::default()
            },
            api::v1::ColumnSchema {
                column_name: "ts".to_string(),
                datatype: api::helper::ColumnDataTypeWrapper::try_from(
                    ConcreteDataType::timestamp_millisecond_datatype(),
                )
                .unwrap()
                .datatype() as i32,
                semantic_type: api::v1::SemanticType::Timestamp as i32,
                ..Default::default()
            },
            api::v1::ColumnSchema {
                column_name: "v0".to_string(),
                datatype: api::helper::ColumnDataTypeWrapper::try_from(
                    ConcreteDataType::int64_datatype(),
                )
                .unwrap()
                .datatype() as i32,
                semantic_type: api::v1::SemanticType::Field as i32,
                ..Default::default()
            },
            api::v1::ColumnSchema {
                column_name: "v1".to_string(),
                datatype: api::helper::ColumnDataTypeWrapper::try_from(
                    ConcreteDataType::float64_datatype(),
                )
                .unwrap()
                .datatype() as i32,
                semantic_type: api::v1::SemanticType::Field as i32,
                ..Default::default()
            },
        ];

        let rows = timestamps
            .zip(values)
            .map(|(ts, v)| Row {
                values: vec![
                    api::v1::Value {
                        value_data: Some(api::v1::value::ValueData::BinaryValue(
                            encoded_key.clone(),
                        )),
                    },
                    api::v1::Value {
                        value_data: Some(api::v1::value::ValueData::TimestampMillisecondValue(ts)),
                    },
                    api::v1::Value {
                        value_data: Some(api::v1::value::ValueData::I64Value(ts)),
                    },
                    api::v1::Value {
                        value_data: v.map(api::v1::value::ValueData::F64Value),
                    },
                ],
            })
            .collect();

        let mutation = api::v1::Mutation {
            op_type: 1,
            sequence,
            rows: Some(api::v1::Rows {
                schema: column_schema,
                rows,
            }),
            write_hint: Some(WriteHint {
                primary_key_encoding: api::v1::PrimaryKeyEncoding::Sparse.into(),
            }),
        };
        KeyValues::new(metadata.as_ref(), mutation).unwrap()
    }

    fn sparse_metadata_for_test() -> RegionMetadataRef {
        let mut metadata = metadata_for_test().as_ref().clone();
        metadata.column_metadatas[1].column_schema.data_type = ConcreteDataType::string_datatype();
        let mut builder = RegionMetadataBuilder::from_existing(metadata);
        let reserved = crate::test_util::sst_util::sst_region_metadata_with_encoding(
            PrimaryKeyEncoding::Sparse,
        );
        for column in reserved.column_metadatas.into_iter().take(2) {
            builder.push_column_metadata(column);
        }
        builder
            .primary_key(vec![
                ReservedColumnId::table_id(),
                ReservedColumnId::tsid(),
                0,
                1,
            ])
            .primary_key_encoding(PrimaryKeyEncoding::Sparse);
        Arc::new(builder.build().unwrap())
    }

    #[test]
    fn test_bulk_part_converter_sparse_primary_key_encoding() {
        let metadata = sparse_metadata_for_test();

        let primary_key_codec = build_primary_key_codec(&metadata);
        let schema = to_flat_sst_arrow_schema(
            &metadata,
            &FlatSchemaOptions::from_encoding(metadata.primary_key_encoding),
        );

        assert_eq!(metadata.primary_key_encoding, PrimaryKeyEncoding::Sparse);
        assert_eq!(primary_key_codec.encoding(), PrimaryKeyEncoding::Sparse);

        let capacity = 100;
        let mut converter = BulkPartConverter::new(
            &metadata,
            schema.clone(),
            capacity,
            primary_key_codec.clone(),
            true,
        );

        let key_values1 = build_key_values_with_sparse_encoding(
            &metadata,
            2048u32, // table_id
            100u64,  // tsid
            "key11".to_string(),
            "key21".to_string(),
            vec![1000, 2000].into_iter(),
            vec![Some(1.0), Some(2.0)].into_iter(),
            1,
        );

        let mut key_values2 = build_key_values_with_sparse_encoding(
            &metadata,
            4096u32, // table_id
            200u64,  // tsid
            "key12".to_string(),
            "key22".to_string(),
            vec![1500].into_iter(),
            vec![Some(3.0)].into_iter(),
            2,
        );
        key_values2.mutation.op_type = OpType::Delete as i32;

        let mut raw_mutation = key_values1.mutation.clone();
        raw_mutation.write_hint = None;
        let rows = raw_mutation.rows.as_mut().unwrap();
        rows.schema.splice(
            0..1,
            ["k0", "k1"].map(|name| api::v1::ColumnSchema {
                column_name: name.to_string(),
                datatype: api::v1::ColumnDataType::String as i32,
                semantic_type: SemanticType::Tag as i32,
                ..Default::default()
            }),
        );
        for row in &mut rows.rows {
            row.values.splice(
                0..1,
                ["raw🦀", ""]
                    .map(|value| api::v1::value::ValueData::StringValue(value.to_string()).into()),
            );
        }
        rows.schema.extend(
            [
                ("__table_id", api::v1::ColumnDataType::Uint32),
                ("__tsid", api::v1::ColumnDataType::Uint64),
            ]
            .map(|(name, datatype)| api::v1::ColumnSchema {
                column_name: name.into(),
                datatype: datatype as i32,
                semantic_type: SemanticType::Tag as i32,
                ..Default::default()
            }),
        );
        for row in &mut rows.rows {
            row.values.extend([
                api::v1::value::ValueData::U32Value(2048).into(),
                api::v1::value::ValueData::U64Value(100).into(),
            ]);
        }
        let raw = KeyValues::new(&metadata, raw_mutation).unwrap();
        let mut raw_converter = BulkPartConverter::new(
            &metadata,
            schema.clone(),
            capacity,
            primary_key_codec.clone(),
            true,
        );
        raw_converter.append_key_values(&raw).unwrap();
        let raw_part = raw_converter.convert().unwrap();
        assert_eq!(2, raw_part.num_rows());
        let keys = arrow::compute::cast(
            raw_part
                .batch
                .column_by_name(PRIMARY_KEY_COLUMN_NAME)
                .unwrap(),
            &ArrowDataType::Binary,
        )
        .unwrap();
        let keys = keys.as_any().downcast_ref::<BinaryArray>().unwrap();
        for key in keys.iter().flatten() {
            let decoded = primary_key_codec.decode(key).unwrap().into_sparse();
            assert_eq!(
                Some(&Value::UInt32(2048)),
                decoded.get(&ReservedColumnId::table_id())
            );
            assert_eq!(
                Some(&Value::UInt64(100)),
                decoded.get(&ReservedColumnId::tsid())
            );
            assert_eq!(Some(&Value::from("raw🦀")), decoded.get(&0));
            assert_eq!(Some(&Value::from("")), decoded.get(&1));
        }

        for op_type in [OpType::Put, OpType::Delete] {
            let mut mutation = key_values1.mutation.clone();
            mutation.op_type = op_type as i32;
            mutation.rows.as_mut().unwrap().rows[1].values[0].value_data = Some(
                api::v1::value::ValueData::BinaryValue(b"truncated".to_vec()),
            );
            let invalid = KeyValues::new(&metadata, mutation).unwrap();
            // Raw rows before or after encoded input must not disable its validation.
            for batches in [vec![&invalid], vec![&raw, &invalid], vec![&invalid, &raw]] {
                let mut invalid_converter = BulkPartConverter::new(
                    &metadata,
                    schema.clone(),
                    capacity,
                    primary_key_codec.clone(),
                    true,
                );
                for batch in batches {
                    invalid_converter.append_key_values(batch).unwrap();
                }
                assert!(invalid_converter.convert().is_err());
            }
        }

        converter.append_key_values(&key_values1).unwrap();
        converter.append_key_values(&key_values2).unwrap();

        let bulk_part = converter.convert().unwrap();

        assert_eq!(bulk_part.num_rows(), 3);
        assert_eq!(bulk_part.min_timestamp, 1000);
        assert_eq!(bulk_part.max_timestamp, 2000);
        assert_eq!(bulk_part.sequence, 2);
        assert_eq!(bulk_part.timestamp_index, bulk_part.batch.num_columns() - 4);
        assert_eq!(
            bulk_part
                .batch
                .column_by_name("__sequence")
                .unwrap()
                .as_ref(),
            &UInt64Array::from(vec![1, 2, 2]) as &dyn Array,
        );
        assert_eq!(
            bulk_part
                .batch
                .column_by_name("__op_type")
                .unwrap()
                .as_ref(),
            &UInt8Array::from(vec![
                OpType::Put as u8,
                OpType::Put as u8,
                OpType::Delete as u8
            ]) as &dyn Array,
        );

        // For sparse encoding, primary key columns should NOT be stored individually
        // even when store_primary_key_columns is true, because sparse encoding
        // stores the encoded primary key in the __primary_key column
        let schema = bulk_part.batch.schema();
        let field_names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
        assert_eq!(
            field_names,
            vec!["v0", "v1", "ts", "__primary_key", "__sequence", "__op_type"]
        );

        // Verify the __primary_key column contains encoded sparse keys
        let primary_key_column = bulk_part.batch.column_by_name("__primary_key").unwrap();
        let dict_array = primary_key_column
            .as_any()
            .downcast_ref::<DictionaryArray<UInt32Type>>()
            .unwrap();

        // Should have non-zero entries indicating encoded primary keys
        assert!(!dict_array.is_empty());
        assert_eq!(dict_array.len(), 3); // 3 rows total

        // Verify values are properly encoded binary data (not empty)
        let values = dict_array
            .values()
            .as_any()
            .downcast_ref::<BinaryArray>()
            .unwrap();
        for i in 0..values.len() {
            assert!(
                !values.value(i).is_empty(),
                "Encoded primary key should not be empty"
            );
        }
    }

    #[test]
    fn test_convert_bulk_part_empty() {
        let metadata = metadata_for_test();
        let schema = to_flat_sst_arrow_schema(
            &metadata,
            &FlatSchemaOptions::from_encoding(metadata.primary_key_encoding),
        );
        let primary_key_codec = build_primary_key_codec(&metadata);

        // Create empty batch
        let empty_batch = RecordBatch::new_empty(schema.clone());
        let empty_part = BulkPart {
            batch: empty_batch,
            max_timestamp: 0,
            min_timestamp: 0,
            sequence: 0,
            min_sequence: 0,
            timestamp_index: 0,
            raw_data: None,
        };

        let result =
            convert_bulk_part(empty_part, &metadata, primary_key_codec, schema, true).unwrap();
        assert!(result.is_none());
    }

    #[test]
    fn test_convert_bulk_part_dense_with_pk_columns() {
        let metadata = metadata_for_test();
        let primary_key_codec = build_primary_key_codec(&metadata);

        let k0_array = Arc::new(arrow::array::StringArray::from(vec![
            "key1", "key2", "key1",
        ]));
        let k1_array = Arc::new(arrow::array::UInt32Array::from(vec![1, 2, 1]));
        let v0_array = Arc::new(arrow::array::Int64Array::from(vec![100, 200, 300]));
        let v1_array = Arc::new(arrow::array::Float64Array::from(vec![1.0, 2.0, 3.0]));
        let ts_array = Arc::new(TimestampMillisecondArray::from(vec![1000, 2000, 1500]));

        let input_schema = Arc::new(Schema::new(vec![
            Field::new("k0", ArrowDataType::Utf8, false),
            Field::new("k1", ArrowDataType::UInt32, false),
            Field::new("v0", ArrowDataType::Int64, true),
            Field::new("v1", ArrowDataType::Float64, true),
            Field::new(
                "ts",
                ArrowDataType::Timestamp(arrow::datatypes::TimeUnit::Millisecond, None),
                false,
            ),
        ]));

        let input_batch = RecordBatch::try_new(
            input_schema,
            vec![k0_array, k1_array, v0_array, v1_array, ts_array],
        )
        .unwrap();

        let part = BulkPart {
            batch: input_batch,
            max_timestamp: 2000,
            min_timestamp: 1000,
            sequence: 5,
            min_sequence: 5,
            timestamp_index: 4,
            raw_data: None,
        };

        let output_schema = to_flat_sst_arrow_schema(
            &metadata,
            &FlatSchemaOptions::from_encoding(metadata.primary_key_encoding),
        );

        let result = convert_bulk_part(
            part,
            &metadata,
            primary_key_codec,
            output_schema,
            true, // store primary key columns
        )
        .unwrap();

        let converted = result.unwrap();

        assert_eq!(converted.num_rows(), 3);
        assert_eq!(converted.max_timestamp, 2000);
        assert_eq!(converted.min_timestamp, 1000);
        assert_eq!(converted.sequence, 5);
        assert_eq!(converted.min_sequence, 5);

        let schema = converted.batch.schema();
        let field_names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
        assert_eq!(
            field_names,
            vec![
                "k0",
                "k1",
                "v0",
                "v1",
                "ts",
                "__primary_key",
                "__sequence",
                "__op_type"
            ]
        );

        let k0_col = converted.batch.column_by_name("k0").unwrap();
        assert!(matches!(
            k0_col.data_type(),
            ArrowDataType::Dictionary(_, _)
        ));

        let pk_col = converted.batch.column_by_name("__primary_key").unwrap();
        let dict_array = pk_col
            .as_any()
            .downcast_ref::<DictionaryArray<UInt32Type>>()
            .unwrap();
        let keys = dict_array.keys();

        assert_eq!(keys.len(), 3);
    }

    #[test]
    fn test_convert_bulk_part_dense_without_pk_columns() {
        let metadata = metadata_for_test();
        let primary_key_codec = build_primary_key_codec(&metadata);

        // Create input batch with primary key columns (k0, k1)
        let k0_array = Arc::new(arrow::array::StringArray::from(vec!["key1", "key2"]));
        let k1_array = Arc::new(arrow::array::UInt32Array::from(vec![1, 2]));
        let v0_array = Arc::new(arrow::array::Int64Array::from(vec![100, 200]));
        let v1_array = Arc::new(arrow::array::Float64Array::from(vec![1.0, 2.0]));
        let ts_array = Arc::new(TimestampMillisecondArray::from(vec![1000, 2000]));

        let input_schema = Arc::new(Schema::new(vec![
            Field::new("k0", ArrowDataType::Utf8, false),
            Field::new("k1", ArrowDataType::UInt32, false),
            Field::new("v0", ArrowDataType::Int64, true),
            Field::new("v1", ArrowDataType::Float64, true),
            Field::new(
                "ts",
                ArrowDataType::Timestamp(arrow::datatypes::TimeUnit::Millisecond, None),
                false,
            ),
        ]));

        let input_batch = RecordBatch::try_new(
            input_schema,
            vec![k0_array, k1_array, v0_array, v1_array, ts_array],
        )
        .unwrap();

        let part = BulkPart {
            batch: input_batch,
            max_timestamp: 2000,
            min_timestamp: 1000,
            sequence: 3,
            min_sequence: 3,
            timestamp_index: 4,
            raw_data: None,
        };

        let output_schema = to_flat_sst_arrow_schema(
            &metadata,
            &FlatSchemaOptions {
                raw_pk_columns: false,
                string_pk_use_dict: true,
                ..Default::default()
            },
        );

        let result = convert_bulk_part(
            part,
            &metadata,
            primary_key_codec,
            output_schema,
            false, // don't store primary key columns
        )
        .unwrap();

        let converted = result.unwrap();

        assert_eq!(converted.num_rows(), 2);
        assert_eq!(converted.max_timestamp, 2000);
        assert_eq!(converted.min_timestamp, 1000);
        assert_eq!(converted.sequence, 3);

        // Verify schema does NOT include individual primary key columns
        let schema = converted.batch.schema();
        let field_names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
        assert_eq!(
            field_names,
            vec!["v0", "v1", "ts", "__primary_key", "__sequence", "__op_type"]
        );

        // Verify __primary_key column is present and is a dictionary
        let pk_col = converted.batch.column_by_name("__primary_key").unwrap();
        assert!(matches!(
            pk_col.data_type(),
            ArrowDataType::Dictionary(_, _)
        ));
    }

    #[test]
    fn test_convert_bulk_part_sparse_encoding() {
        let metadata = sparse_metadata_for_test();

        let primary_key_codec = build_primary_key_codec(&metadata);

        // Create input batch with __primary_key column (sparse encoding)
        let keys = (1..=2)
            .map(|tsid| {
                let mut key = Vec::new();
                mito_codec::row_converter::SparsePrimaryKeyCodec::schemaless()
                    .encode_internal(123, tsid, &mut key)
                    .unwrap();
                key
            })
            .collect::<Vec<_>>();
        let pk_array = Arc::new(BinaryArray::from_iter_values(&keys));
        let v0_array = Arc::new(arrow::array::Int64Array::from(vec![100, 200]));
        let v1_array = Arc::new(arrow::array::Float64Array::from(vec![1.0, 2.0]));
        let ts_array = Arc::new(TimestampMillisecondArray::from(vec![1000, 2000]));

        let input_schema = Arc::new(Schema::new(vec![
            Field::new("__primary_key", ArrowDataType::Binary, false),
            Field::new("v0", ArrowDataType::Int64, true),
            Field::new("v1", ArrowDataType::Float64, true),
            Field::new(
                "ts",
                ArrowDataType::Timestamp(arrow::datatypes::TimeUnit::Millisecond, None),
                false,
            ),
            Field::new("__table_id", ArrowDataType::UInt32, false),
        ]));

        let input_batch = RecordBatch::try_new(
            input_schema,
            vec![
                pk_array,
                v0_array,
                v1_array,
                ts_array,
                Arc::new(UInt32Array::from(vec![123, 123])),
            ],
        )
        .unwrap();

        // Partition expressions may need a materialized table ID alongside the key.
        // Sparse conversion must keep using the encoded key and omit companion tags.
        assert!(!crate::request::check_bulk_insert_batch(&metadata, &input_batch).unwrap());

        let part = BulkPart {
            batch: input_batch,
            max_timestamp: 2000,
            min_timestamp: 1000,
            sequence: 7,
            min_sequence: 7,
            timestamp_index: 3,
            raw_data: None,
        };

        let output_schema = to_flat_sst_arrow_schema(
            &metadata,
            &FlatSchemaOptions::from_encoding(metadata.primary_key_encoding),
        );

        let dictionary_values = Arc::new(BinaryArray::from(vec![
            Some(keys[0].as_slice()),
            Some(keys[1].as_slice()),
            Some(b"truncated".as_slice()),
            None,
            Some(keys[0].as_slice()),
        ]));
        let with_keys = |keys: ArrayRef| {
            let mut input = part.clone();
            let mut fields = input.batch.schema().fields().to_vec();
            fields[0] = Arc::new(Field::new(
                PRIMARY_KEY_COLUMN_NAME,
                keys.data_type().clone(),
                true,
            ));
            let mut columns = input.batch.columns().to_vec();
            columns[0] = keys;
            input.batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap();
            input
        };
        // Slicing retains malformed/null dictionary values outside the selected rows.
        let sliced = DictionaryArray::try_new(
            UInt32Array::from(vec![2, 0, 1, 3]),
            dictionary_values.clone(),
        )
        .unwrap()
        .slice(1, 2);
        for key_type in [
            ArrowDataType::Int8,
            ArrowDataType::Int16,
            ArrowDataType::Int32,
            ArrowDataType::Int64,
            ArrowDataType::UInt8,
            ArrowDataType::UInt16,
            ArrowDataType::UInt32,
            ArrowDataType::UInt64,
        ] {
            let keys = arrow::compute::cast(
                &sliced,
                &ArrowDataType::Dictionary(Box::new(key_type), Box::new(ArrowDataType::Binary)),
            )
            .unwrap();
            let converted = convert_bulk_part(
                with_keys(keys),
                &metadata,
                primary_key_codec.clone(),
                output_schema.clone(),
                true,
            )
            .unwrap()
            .unwrap();
            let keys = arrow::compute::cast(
                converted
                    .batch
                    .column_by_name(PRIMARY_KEY_COLUMN_NAME)
                    .unwrap(),
                &ArrowDataType::Binary,
            )
            .unwrap();
            assert_eq!(keys.as_ref(), part.batch.column(0).as_ref());
            for (name, index) in [("v0", 1), ("v1", 2), ("ts", 3)] {
                assert_eq!(
                    converted.batch.column_by_name(name).unwrap().as_ref(),
                    part.batch.column(index).as_ref()
                );
            }
            assert_eq!(
                converted
                    .batch
                    .column_by_name("__sequence")
                    .unwrap()
                    .as_ref(),
                &UInt64Array::from(vec![7, 7]) as &dyn Array
            );
            assert_eq!(
                converted
                    .batch
                    .column_by_name("__op_type")
                    .unwrap()
                    .as_ref(),
                &UInt8Array::from(vec![OpType::Put as u8; 2]) as &dyn Array
            );
        }
        // Equal bytes under distinct dictionary slots remain separate observations.
        let repeated =
            DictionaryArray::try_new(UInt32Array::from(vec![0, 4]), dictionary_values.clone())
                .unwrap();
        assert_eq!(
            convert_bulk_part(
                with_keys(Arc::new(repeated)),
                &metadata,
                primary_key_codec.clone(),
                output_schema.clone(),
                true
            )
            .unwrap()
            .unwrap()
            .num_rows(),
            2
        );
        for indices in [
            vec![Some(0), Some(2)],
            vec![Some(0), Some(3)],
            vec![Some(0), None],
        ] {
            let dictionary =
                DictionaryArray::try_new(UInt32Array::from(indices), dictionary_values.clone())
                    .unwrap();
            assert!(
                convert_bulk_part(
                    with_keys(Arc::new(dictionary)),
                    &metadata,
                    primary_key_codec.clone(),
                    output_schema.clone(),
                    true
                )
                .is_err()
            );
        }

        for invalid_keys in [
            Arc::new(arrow::array::StringArray::from(vec!["invalid"; 2])) as ArrayRef,
            Arc::new(BinaryArray::from(vec![None::<&[u8]>; 2])),
            Arc::new(BinaryArray::from_iter_values([b"truncated"; 2])),
        ] {
            let mut invalid = part.clone();
            let mut fields = invalid.batch.schema().fields().to_vec();
            fields[0] = Arc::new(Field::new(
                PRIMARY_KEY_COLUMN_NAME,
                invalid_keys.data_type().clone(),
                true,
            ));
            let mut columns = invalid.batch.columns().to_vec();
            columns[0] = invalid_keys;
            invalid.batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap();
            assert!(
                convert_bulk_part(
                    invalid,
                    &metadata,
                    primary_key_codec.clone(),
                    output_schema.clone(),
                    true,
                )
                .is_err()
            );
        }

        let result = convert_bulk_part(
            part,
            &metadata,
            primary_key_codec,
            output_schema,
            true, // store_primary_key_columns (ignored for sparse)
        )
        .unwrap();

        let converted = result.unwrap();

        assert_eq!(converted.num_rows(), 2);
        assert_eq!(converted.max_timestamp, 2000);
        assert_eq!(converted.min_timestamp, 1000);
        assert_eq!(converted.sequence, 7);

        // Verify schema does NOT include individual primary key columns (sparse encoding)
        let schema = converted.batch.schema();
        let field_names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
        assert_eq!(
            field_names,
            vec!["v0", "v1", "ts", "__primary_key", "__sequence", "__op_type"]
        );

        // Verify __primary_key is dictionary encoded
        let pk_col = converted.batch.column_by_name("__primary_key").unwrap();
        assert!(matches!(
            pk_col.data_type(),
            ArrowDataType::Dictionary(_, _)
        ));
    }

    #[test]
    fn test_convert_bulk_part_sorting_with_multiple_series() {
        let metadata = metadata_for_test();
        let primary_key_codec = build_primary_key_codec(&metadata);

        // Create unsorted batch with multiple series and timestamps
        let k0_array = Arc::new(arrow::array::StringArray::from(vec![
            "series_b", "series_a", "series_b", "series_a",
        ]));
        let k1_array = Arc::new(arrow::array::UInt32Array::from(vec![2, 1, 2, 1]));
        let v0_array = Arc::new(arrow::array::Int64Array::from(vec![200, 100, 400, 300]));
        let v1_array = Arc::new(arrow::array::Float64Array::from(vec![2.0, 1.0, 4.0, 3.0]));
        let ts_array = Arc::new(TimestampMillisecondArray::from(vec![
            2000, 1000, 4000, 3000,
        ]));

        let input_schema = Arc::new(Schema::new(vec![
            Field::new("k0", ArrowDataType::Utf8, false),
            Field::new("k1", ArrowDataType::UInt32, false),
            Field::new("v0", ArrowDataType::Int64, true),
            Field::new("v1", ArrowDataType::Float64, true),
            Field::new(
                "ts",
                ArrowDataType::Timestamp(arrow::datatypes::TimeUnit::Millisecond, None),
                false,
            ),
        ]));

        let input_batch = RecordBatch::try_new(
            input_schema,
            vec![k0_array, k1_array, v0_array, v1_array, ts_array],
        )
        .unwrap();

        let part = BulkPart {
            batch: input_batch,
            max_timestamp: 4000,
            min_timestamp: 1000,
            sequence: 10,
            min_sequence: 10,
            timestamp_index: 4,
            raw_data: None,
        };

        let output_schema = to_flat_sst_arrow_schema(
            &metadata,
            &FlatSchemaOptions::from_encoding(metadata.primary_key_encoding),
        );

        let result =
            convert_bulk_part(part, &metadata, primary_key_codec, output_schema, true).unwrap();

        let converted = result.unwrap();

        assert_eq!(converted.num_rows(), 4);

        // Verify data is sorted by (primary_key, timestamp, sequence desc)
        let ts_col = converted.batch.column(converted.timestamp_index);
        let ts_array = ts_col
            .as_any()
            .downcast_ref::<TimestampMillisecondArray>()
            .unwrap();

        // After sorting by (pk, ts), we should have:
        // series_a,1: ts=1000, 3000
        // series_b,2: ts=2000, 4000
        let timestamps: Vec<i64> = ts_array.values().to_vec();
        assert_eq!(timestamps, vec![1000, 3000, 2000, 4000]);
    }

    /// Helper to create a converted BulkPart (with __primary_key column) from MutationInputs.
    fn build_converted_bulk_part(inputs: &[MutationInput]) -> BulkPart {
        let metadata = metadata_for_test();
        let kvs = inputs
            .iter()
            .map(|m| {
                build_key_values_with_ts_seq_values(
                    &metadata,
                    m.k0.to_string(),
                    m.k1,
                    m.timestamps.iter().copied(),
                    m.v1.iter().copied(),
                    m.sequence,
                )
            })
            .collect::<Vec<_>>();
        let schema = to_flat_sst_arrow_schema(&metadata, &FlatSchemaOptions::default());
        let primary_key_codec = build_primary_key_codec(&metadata);
        let mut converter = BulkPartConverter::new(&metadata, schema, 64, primary_key_codec, true);
        for kv in kvs {
            converter.append_key_values(&kv).unwrap();
        }
        converter.convert().unwrap()
    }

    #[test]
    fn test_min_sequence_survives_slicing_and_unordered_part_reuse() {
        let metadata = metadata_for_test();
        let make_part = |sequence| {
            build_converted_bulk_part(&[MutationInput {
                k0: "a",
                k1: 0,
                timestamps: &[2000, 1000],
                v1: &[Some(1.0), Some(2.0)],
                sequence,
            }])
        };
        let original = make_part(100);
        let sliced = crate::memtable::time_partition::filter_record_batch(&original, 1000, 1001)
            .unwrap()
            .unwrap();
        // The remaining row has sequence 101. Inheriting 100 is conservative
        // and avoids rescanning the sequence column after each partition split.
        assert_eq!(1, sliced.num_rows());
        assert_eq!(100, sliced.min_sequence);
        assert_eq!(101, sliced.sequence);

        let mut unordered = UnorderedPart::new();
        unordered.push(sliced.clone());
        unordered.push(make_part(10));
        let merged = unordered.to_bulk_part(&metadata).unwrap().unwrap();
        assert_eq!(3, merged.num_rows());
        assert_eq!(10, merged.min_sequence);
        assert_eq!(101, merged.sequence);
        assert_eq!(10, merged.to_memtable_stats(&metadata).min_sequence);

        unordered.clear();
        unordered.push(sliced);
        let reused = unordered.to_bulk_part(&metadata).unwrap().unwrap();
        assert_eq!(1, reused.num_rows());
        assert_eq!(100, reused.min_sequence);
    }

    /// Helper to create a MultiBulkPart where each group becomes a separate batch.
    fn build_multi_bulk_part(groups: &[&[MutationInput]]) -> (MultiBulkPart, RegionMetadataRef) {
        let metadata = metadata_for_test();
        let mut all_batches = Vec::new();
        let mut min_ts = i64::MAX;
        let mut max_ts = i64::MIN;
        let mut min_seq = u64::MAX;
        let mut max_seq = 0u64;

        for inputs in groups {
            let part = build_converted_bulk_part(inputs);
            min_ts = min_ts.min(part.min_timestamp);
            max_ts = max_ts.max(part.max_timestamp);
            min_seq = min_seq.min(part.min_sequence);
            max_seq = max_seq.max(part.sequence);
            all_batches.push(part.batch);
        }

        let multi = MultiBulkPart::new(
            all_batches,
            min_ts,
            max_ts,
            min_seq,
            max_seq,
            groups.len(),
            &metadata,
        );
        (multi, metadata)
    }

    #[test]
    fn test_multi_bulk_part_prune_batches() {
        // Three batches with distinct k0 ranges: ["a"], ["m"], ["z"].
        let (multi, metadata) = build_multi_bulk_part(&[
            &[MutationInput {
                k0: "a",
                k1: 0,
                timestamps: &[1, 2],
                v1: &[Some(1.0), Some(2.0)],
                sequence: 0,
            }],
            &[MutationInput {
                k0: "m",
                k1: 0,
                timestamps: &[3, 4],
                v1: &[Some(3.0), Some(4.0)],
                sequence: 1,
            }],
            &[MutationInput {
                k0: "z",
                k1: 0,
                timestamps: &[5, 6],
                v1: &[Some(5.0), Some(6.0)],
                sequence: 2,
            }],
        ]);
        assert_eq!(multi.num_rows(), 6);
        assert_eq!(multi.num_batches(), 3);

        // k0 = "m" => only middle batch (2 rows).
        let context = Arc::new(
            BulkIterContext::new(
                metadata.clone(),
                None,
                Some(Predicate::new(vec![
                    datafusion_expr::col("k0").eq(datafusion_expr::lit("m")),
                ])),
                false,
                crate::sst::parquet::DEFAULT_READ_BATCH_SIZE,
            )
            .unwrap(),
        );
        let reader = multi
            .read(context, None, None)
            .unwrap()
            .expect("should have results");
        let total_rows: usize = reader.map(|r| r.unwrap().num_rows()).sum();
        assert_eq!(total_rows, 2);

        // k0 = "nonexistent" => all pruned, returns None.
        let context = Arc::new(
            BulkIterContext::new(
                metadata.clone(),
                None,
                Some(Predicate::new(vec![
                    datafusion_expr::col("k0").eq(datafusion_expr::lit("nonexistent")),
                ])),
                false,
                crate::sst::parquet::DEFAULT_READ_BATCH_SIZE,
            )
            .unwrap(),
        );
        assert!(multi.read(context, None, None).unwrap().is_none());

        // No predicate => all 6 rows.
        let context = Arc::new(
            BulkIterContext::new(
                metadata.clone(),
                None,
                None,
                false,
                crate::sst::parquet::DEFAULT_READ_BATCH_SIZE,
            )
            .unwrap(),
        );
        let reader = multi
            .read(context, None, None)
            .unwrap()
            .expect("should have results");
        let total_rows: usize = reader.map(|r| r.unwrap().num_rows()).sum();
        assert_eq!(total_rows, 6);
    }

    #[test]
    fn test_fill_missing_columns_resets_raw_data() {
        let metadata = metadata_for_test();

        // A batch missing the `v1` field column, e.g. built against an older
        // schema before `v1` was added.
        let k0_array = Arc::new(arrow::array::StringArray::from(vec!["key1", "key2"]));
        let k1_array = Arc::new(arrow::array::UInt32Array::from(vec![1u32, 2]));
        let v0_array = Arc::new(arrow::array::Int64Array::from(vec![100i64, 200]));
        let ts_array = Arc::new(TimestampMillisecondArray::from(vec![1000i64, 2000]));
        let input_schema = Arc::new(Schema::new(vec![
            Field::new("k0", ArrowDataType::Utf8, false),
            Field::new("k1", ArrowDataType::UInt32, false),
            Field::new("v0", ArrowDataType::Int64, true),
            Field::new(
                "ts",
                ArrowDataType::Timestamp(arrow::datatypes::TimeUnit::Millisecond, None),
                false,
            ),
        ]));
        let batch =
            RecordBatch::try_new(input_schema, vec![k0_array, k1_array, v0_array, ts_array])
                .unwrap();

        // Encodes the batch as raw data like the bulk insert request does.
        let mut encoder = FlightEncoder::default();
        let schema_bytes = encoder.encode_schema(batch.schema().as_ref()).data_header;
        let [flight_data] = encoder
            .encode(FlightMessage::RecordBatch(batch.clone()))
            .try_into()
            .unwrap();
        let mut part = BulkPart {
            batch,
            max_timestamp: 2000,
            min_timestamp: 1000,
            sequence: 5,
            min_sequence: 5,
            timestamp_index: 3,
            raw_data: Some(ArrowIpc {
                schema: schema_bytes,
                data_header: flight_data.data_header,
                payload: flight_data.data_body,
            }),
        };

        part.fill_missing_columns(&metadata).unwrap();
        assert!(part.batch.column_by_name("v1").is_some());
        // The raw data no longer matches the batch after filling missing
        // columns and must be cleared, otherwise the WAL entry built from
        // this part loses the filled columns.
        assert!(part.raw_data.is_none());

        // The WAL entry round trip keeps the filled column.
        let entry = BulkWalEntry::try_from(&part).unwrap();
        let replayed = BulkPart::try_from(entry).unwrap();
        assert_eq!(part.sequence, replayed.min_sequence);
        assert_eq!(2, replayed.num_rows());
        assert!(replayed.batch.column_by_name("v1").is_some());
    }

    #[test]
    fn test_extract_first_tag_bounds_rejects_null_dictionary_keys_before_indexing() {
        let metadata = metadata_for_test();
        let first_tag_id = metadata.primary_key[0];
        let first_tag_col = metadata.column_by_id(first_tag_id).unwrap();
        let converter = build_primary_key_codec_with_fields(
            PrimaryKeyEncoding::Dense,
            [(
                first_tag_id,
                SortField::new(first_tag_col.column_schema.data_type.clone()),
            )]
            .into_iter(),
        );

        let ts_array = Arc::new(TimestampMillisecondArray::from(vec![1000i64, 2000]));
        let null_keys = UInt32Array::from(vec![None, None]);
        let empty_values: ArrayRef = Arc::new(BinaryArray::from_vec(Vec::<&[u8]>::new()));
        let pk_dict: ArrayRef = Arc::new(DictionaryArray::new(null_keys, empty_values));
        let seq_array = Arc::new(UInt64Array::from(vec![1u64, 2]));
        let op_array = Arc::new(UInt8Array::from(vec![1u8, 1]));
        let schema = Arc::new(Schema::new(vec![
            Field::new(
                "ts",
                ArrowDataType::Timestamp(arrow::datatypes::TimeUnit::Millisecond, None),
                false,
            ),
            Field::new(
                PRIMARY_KEY_COLUMN_NAME,
                ArrowDataType::Dictionary(
                    Box::new(ArrowDataType::UInt32),
                    Box::new(ArrowDataType::Binary),
                ),
                true,
            ),
            Field::new("__sequence", ArrowDataType::UInt64, false),
            Field::new("__op_type", ArrowDataType::UInt8, false),
        ]));
        let batch =
            RecordBatch::try_new(schema, vec![ts_array, pk_dict, seq_array, op_array]).unwrap();
        let part = BulkPart {
            batch,
            max_timestamp: 2000,
            min_timestamp: 1000,
            sequence: 2,
            min_sequence: 1,
            timestamp_index: 0,
            raw_data: None,
        };

        assert_eq!(
            part.first_dense_pk_bounds_with_codec(&metadata, &*converter),
            None
        );
    }
}
