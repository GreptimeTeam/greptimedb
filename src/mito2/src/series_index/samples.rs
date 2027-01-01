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

//! Narthex samples files. Wire contract: `docs/formats/mito-samples.md`.

pub(crate) mod bulk;
mod cached_page;
pub(crate) use cached_page::CachedPage;
mod codec;
mod histogram;
mod ipc_pages;
pub(crate) use ipc_pages::PAGE_ROWS;
mod key_pages;
mod metadata;
#[cfg(test)]
pub(crate) use histogram::tests::{TestHistogram, histogram_array};
pub(crate) use metadata::{Group, HEADER_SIZE, PageReference, PartTailIndex};
pub(crate) mod reader;
#[cfg(test)]
mod tests;
pub(crate) mod writer;

use bytes::Bytes;
use std::collections::HashSet;
use std::sync::{Arc, Mutex};

use common_query::native_histogram::{is_native_histogram_value_type, native_histogram_value_type};
use datatypes::arrow::array::{Array, BinaryArray, DictionaryArray, UInt32Array};
use datatypes::arrow::datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit, UInt32Type};
use datatypes::data_type::DataType as _;

use serde::{Deserialize, Serialize};

use store_api::storage::FileId;

use crate::error::Result;
use crate::region::WriteGuardToken;
use crate::series_index::columnar::{invalid, require, unsupported};
use crate::series_index::{MetricSeriesId, TABLE_ID_COLUMN, TSID_COLUMN};
use crate::sst::file::{FileMeta, NarthexSamplePartMeta};
use crate::sst::index::IndexOutput;

/// Reject unsupported narthex schemas before accepting mutations that cannot flush.
pub(crate) fn validate_narthex_metadata(
    metadata: &store_api::metadata::RegionMetadata,
) -> Result<()> {
    crate::series_index::writer::validate_metadata(metadata)?;
    require(
        matches!(
            metadata
                .time_index_column()
                .column_schema
                .data_type
                .as_arrow_type(),
            DataType::Timestamp(_, None)
        ),
        "narthex samples require a timestamp time index",
    )?;
    for column in metadata.field_columns() {
        require(
            ValueColumn::new(column).is_ok() && column.column_schema.is_nullable(),
            "Narthex samples require nullable Float64 or native histogram fields",
        )?;
    }
    Ok(())
}

/// Rejects native histogram samples a Narthex region could not store, before the write is
/// accepted: every sample must fit one samples chunk on its own.
pub(crate) fn check_histogram_rows(
    metadata: &store_api::metadata::RegionMetadata,
    rows: &api::v1::Rows,
) -> Result<()> {
    use api::v1::value::ValueData;

    for (index, column) in rows.schema.iter().enumerate() {
        if !metadata
            .column_by_name(&column.column_name)
            .is_some_and(|c| is_native_histogram_value_type(&c.column_schema.data_type))
        {
            continue;
        }
        for row in &rows.rows {
            let Some(ValueData::StructValue(value)) =
                row.values.get(index).and_then(|v| v.value_data.as_ref())
            else {
                continue;
            };
            let list_items = value
                .items
                .iter()
                .map(|item| match &item.value_data {
                    Some(ValueData::ListValue(list)) => list.items.len(),
                    _ => 0,
                })
                .sum();
            histogram::check_sample_size(value.items.len(), list_items)?;
        }
    }
    Ok(())
}

/// [`check_histogram_rows`] for a bulk write batch.
pub(crate) fn check_histogram_batch(
    batch: &datatypes::arrow::record_batch::RecordBatch,
) -> Result<()> {
    use datatypes::arrow::array::AsArray;

    batch
        .columns()
        .iter()
        .filter_map(|column| column.as_struct_opt())
        .try_for_each(histogram::check_array_sample_sizes)
}

const MANIFEST_LIMIT: usize = 64 * 1024 * 1024;
/// Maximum rows of a sample block that readers accept.
const MAX_ROWS: usize = 8192;
/// Maximum rows of a sample block that writers produce. Readers fetch and decompress whole
/// blocks, so this bounds what a short query pays per series in a file covering a long range.
const WRITE_BLOCK_ROWS: usize = 2048;
const MAX_FIELDS: usize = 1024;
const BLOCK_BYTES: usize = 256 * 1024;
const SEQUENCE: &str = "__sequence";
const OPERATION: &str = "__op_type";
/// Output column naming the exact series key that owns each returned sample row.
const PRIMARY_KEY: &str = store_api::storage::consts::PRIMARY_KEY_COLUMN_NAME;

/// Internal packing knobs; the backend is disabled unless selected explicitly.
#[derive(Debug, Clone)]
pub(crate) struct ColumnarSamplesFormat {
    pub(crate) ipc_pages: bool,
    /// The producer requests the file's admission sequence for every row.
    pub(crate) use_file_sequence: bool,
    pub(crate) block_rows: usize,
    pub(crate) part_bytes: u64,
    pub(crate) metadata_bytes: usize,
    pub(crate) page_bytes: usize,
    pub(crate) root_capacity: usize,
}
impl Default for ColumnarSamplesFormat {
    fn default() -> Self {
        Self {
            ipc_pages: false,
            use_file_sequence: false,
            block_rows: WRITE_BLOCK_ROWS,
            part_bytes: 512 * 1024 * 1024,
            metadata_bytes: 4 * 1024 * 1024,
            page_bytes: metadata::PAGE_LIMIT,
            root_capacity: metadata::ROOT_CAPACITY,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct TimestampColumn {
    column_id: u32,
    name: String,
    unit: TimestampUnit,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
enum TimestampUnit {
    Second,
    Millisecond,
    Microsecond,
    Nanosecond,
}
impl TimestampUnit {
    fn arrow(self) -> TimeUnit {
        match self {
            Self::Second => TimeUnit::Second,
            Self::Millisecond => TimeUnit::Millisecond,
            Self::Microsecond => TimeUnit::Microsecond,
            Self::Nanosecond => TimeUnit::Nanosecond,
        }
    }
    fn from_arrow(unit: &TimeUnit) -> Self {
        match unit {
            TimeUnit::Second => Self::Second,
            TimeUnit::Millisecond => Self::Millisecond,
            TimeUnit::Microsecond => Self::Microsecond,
            TimeUnit::Nanosecond => Self::Nanosecond,
        }
    }
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct ValueColumn {
    column_id: u32,
    name: String,
    #[serde(rename = "type")]
    data_type: String,
}
const FLOAT64_TYPE: &str = "float64";
const NATIVE_HISTOGRAM_TYPE: &str = "native_histogram";
/// Sample column encoding ID of a nullable Float64 field.
const FLOAT64_ENCODING: u16 = 5;
/// Sample column encoding ID for Float64 bits stored in eight byte planes.
const SHUFFLED_FLOAT64_ENCODING: u16 = 9;
/// Sample column encoding ID for Float64 values stored as bit-packed decimal deltas.
const DECIMAL_FLOAT64_ENCODING: u16 = 10;
/// Sample column encoding ID for Float64 values stored as byte planes of decimal deltas.
const DECIMAL_PLANES_ENCODING: u16 = 12;
/// Sample column encoding ID for timestamps stored as a grid and the rows that miss it.
const GRID_TIME_ENCODING: u16 = 11;

/// Whether a payload of `encoding` holds a null-free Float64 block that decodes into any row range.
fn is_dense_float(encoding: u16) -> bool {
    matches!(
        encoding,
        SHUFFLED_FLOAT64_ENCODING | DECIMAL_FLOAT64_ENCODING | DECIMAL_PLANES_ENCODING
    )
}
impl ValueColumn {
    fn new(column: &store_api::metadata::ColumnMetadata) -> Result<Self> {
        let data_type = &column.column_schema.data_type;
        let data_type = if data_type.as_arrow_type() == DataType::Float64 {
            FLOAT64_TYPE
        } else if is_native_histogram_value_type(data_type) {
            NATIVE_HISTOGRAM_TYPE
        } else {
            return Err(invalid(
                "samples support only Float64 and native histogram fields",
            ));
        };
        Ok(Self {
            column_id: column.column_id,
            name: column.column_schema.name.clone(),
            data_type: data_type.to_string(),
        })
    }

    fn is_histogram(&self) -> bool {
        self.data_type == NATIVE_HISTOGRAM_TYPE
    }

    /// The default column encoding for this field type.
    fn encoding(&self) -> Result<u16> {
        match self.data_type.as_str() {
            FLOAT64_TYPE => Ok(FLOAT64_ENCODING),
            NATIVE_HISTOGRAM_TYPE => Ok(histogram::ENCODING),
            _ => Err(invalid("unsupported samples field type")),
        }
    }

    fn arrow_type(&self) -> DataType {
        if self.is_histogram() {
            native_histogram_value_type().as_arrow_type()
        } else {
            DataType::Float64
        }
    }
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct Part {
    part_id: u32,
    first: MetricSeriesId,
    last: MetricSeriesId,
    min_timestamp: i64,
    max_timestamp: i64,
}
impl Part {
    fn from_groups(part_id: u32, groups: &[metadata::Group]) -> Result<Self> {
        let mut bounds = groups
            .first()
            .ok_or_else(|| invalid("empty sample part"))?
            .root
            .bounds;
        for group in groups {
            bounds.extend(group.root.bounds);
        }
        Ok(Self {
            part_id,
            first: bounds.first,
            last: bounds.last,
            min_timestamp: bounds.min,
            max_timestamp: bounds.max,
        })
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum SamplesLayout {
    SeriesBlocks,
    ArrowIpc,
    SeriesBlocksId,
    ArrowIpcId,
}

impl SamplesLayout {
    fn by_id(self) -> bool {
        matches!(self, Self::SeriesBlocksId | Self::ArrowIpcId)
    }
    fn ipc(self) -> bool {
        matches!(self, Self::ArrowIpc | Self::ArrowIpcId)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct SamplesSchema {
    layout: SamplesLayout,
    timestamp: TimestampColumn,
    fields: Vec<ValueColumn>,
}

/// The writer borrows the samples schema to serialize it without cloning.
/// The reader deserializes the same descriptor with an owned schema.
#[derive(Debug, Serialize, Deserialize)]
struct PartDescriptor<S> {
    file_id: FileId,
    #[serde(flatten)]
    schema: S,
    part: Part,
    /// The producer repeats this file-wide choice in every part.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    use_file_sequence: bool,
}

#[derive(Debug, Clone)]
struct Manifest {
    file_id: FileId,
    schema: SamplesSchema,
    files: Vec<Part>,
}

#[derive(Debug)]
pub(crate) struct MemorySamplePart {
    pub(crate) bytes: Bytes,
    pub(crate) tail_size: u64,
}

impl From<&MemorySamplePart> for NarthexSamplePartMeta {
    fn from(part: &MemorySamplePart) -> Self {
        Self {
            file_size: part.bytes.len() as u64,
            tail_size: part.tail_size,
        }
    }
}

#[derive(Debug)]
pub(crate) struct MemoryArtifact {
    file_id: FileId,
    /// Artifacts one attempt produced for this encoded part, reused by a retry.
    flush_outputs: Mutex<Option<NarthexFlushOutputs>>,
    /// Keeps GC away from this artifact across retries until its last owner drops.
    write_guard: Mutex<Option<WriteGuardToken>>,
    parts: Vec<MemorySamplePart>,
    series: crate::series_index::columnar::writer::EncodedSeries,
    blocks: Vec<(usize, metadata::Block)>,
    fields: Vec<ValueColumn>,
}

/// Everything one encoded-part attempt publishes beyond the samples bytes.
///
/// The two artifacts are cached together because a retry must reuse exactly what the
/// attempt that uploaded the part produced: the series index it wrote, and the sidecar
/// of the samples part itself, including an explicitly empty one.
#[derive(Debug, Clone, Default)]
pub(crate) struct NarthexFlushOutputs {
    pub(crate) series_index: Option<FileMeta>,
    pub(crate) samples_index: Option<IndexOutput>,
    /// Rows the attempt wrote into the series index, committed once the edit is applied.
    ///
    /// A retry reuses an index an earlier attempt may already have published, so it also has to
    /// carry the rows that edit still has to install in the cache.
    pub(crate) delta: Option<Arc<crate::series_index::cache::WrittenSeriesDelta>>,
}

/// Clears the reuse record of one encoded part from outside the write path.
///
/// A retry may reuse the artifacts an earlier attempt produced, so the record outlives the
/// attempt that created it. Whoever deletes those files, or publishes the edit that references
/// them, drops the record through this handle: a record that outlives its files would let a
/// later retry publish a missing object.
#[derive(Debug, Clone)]
pub(crate) struct NarthexFlushOutputsHandle(Arc<MemoryArtifact>);

impl NarthexFlushOutputsHandle {
    pub(crate) fn new(artifact: Arc<MemoryArtifact>) -> Self {
        Self(artifact)
    }

    /// Drops the record, releasing the rows it keeps and any reservation they still hold.
    pub(crate) fn clear(&self) {
        *self
            .0
            .flush_outputs
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = None;
    }
}

impl Manifest {
    fn retained_size(&self) -> usize {
        std::mem::size_of::<Self>()
            + self.schema.timestamp.name.capacity()
            + self.files.capacity() * std::mem::size_of::<Part>()
            + self.schema.fields.capacity() * std::mem::size_of::<ValueColumn>()
            + self
                .schema
                .fields
                .iter()
                .map(|field| field.name.capacity() + field.data_type.capacity())
                .sum::<usize>()
    }

    fn validate_schema(&self) -> Result<()> {
        require(
            (1..=MAX_FIELDS).contains(&self.schema.fields.len()),
            "invalid samples field count",
        )?;
        let mut names = HashSet::from([
            TABLE_ID_COLUMN,
            TSID_COLUMN,
            SEQUENCE,
            OPERATION,
            PRIMARY_KEY,
        ]);
        require(
            names.insert(&self.schema.timestamp.name),
            "duplicate samples timestamp name",
        )?;
        let mut ids = HashSet::from([self.schema.timestamp.column_id]);
        for field in &self.schema.fields {
            require(field.encoding().is_ok(), "unsupported samples field type")?;
            require(
                names.insert(&field.name) && ids.insert(field.column_id),
                "duplicate samples field name/id",
            )?;
        }
        Ok(())
    }
    fn schema(&self) -> SchemaRef {
        let mut fields = vec![
            Field::new(TABLE_ID_COLUMN, DataType::UInt32, false),
            Field::new(TSID_COLUMN, DataType::UInt64, false),
            crate::sst::with_field_id(
                Field::new(
                    &self.schema.timestamp.name,
                    DataType::Timestamp(self.schema.timestamp.unit.arrow(), None),
                    false,
                ),
                self.schema.timestamp.column_id,
            ),
            Field::new(SEQUENCE, DataType::UInt64, false),
            Field::new(OPERATION, DataType::UInt8, false),
        ];
        fields.extend(self.schema.fields.iter().map(|f| {
            crate::sst::with_field_id(Field::new(&f.name, f.arrow_type(), true), f.column_id)
        }));
        // Appended after the data fields so stored row indices stay stable. The column is the
        // artifact's exact-identity marker: readers attribute every row of a batch by the key
        // they return with it and never project this column.
        fields.push(Field::new(PRIMARY_KEY, DataType::Binary, false));
        Arc::new(Schema::new(fields))
    }

    /// Index of the exact series key column in [`Self::schema`].
    fn primary_key_index(&self) -> usize {
        5 + self.schema.fields.len()
    }
}

fn valid_rows(rows: usize, fields: usize) -> bool {
    (1..=MAX_ROWS).contains(&rows)
        && (1..=MAX_FIELDS).contains(&fields)
        && rows * (17 + 8 * fields) + fields * rows.div_ceil(8) <= BLOCK_BYTES
}

/// Encodes only the order-preserving sparse prefix for a flat dictionary entry.
pub(crate) fn encode_metric_prefix(id: MetricSeriesId) -> [u8; 22] {
    mito_codec::row_converter::sparse::encode_series_prefix(id.table_id, id.tsid)
}

pub(crate) fn series_id(key: &[u8]) -> Result<MetricSeriesId> {
    let (table_id, tsid) = mito_codec::row_converter::sparse::read_prevalidated_series_ids(key)
        .ok_or_else(|| invalid("truncated sample key prefix"))?;
    Ok(MetricSeriesId { table_id, tsid })
}

/// Borrows the sparse keys of a raw write batch or a flat compaction batch.
pub(crate) struct SampleIds<'a> {
    values: &'a BinaryArray,
    indices: Option<&'a UInt32Array>,
}

impl<'a> SampleIds<'a> {
    pub(crate) fn new(keys: &'a dyn Array) -> Result<Self> {
        require(keys.null_count() == 0, "null sample primary key")?;
        let dict = keys.as_any().downcast_ref::<DictionaryArray<UInt32Type>>();
        let values = dict
            .map_or(keys, |d| d.values().as_ref())
            .as_any()
            .downcast_ref()
            .ok_or_else(|| invalid("unsupported sample primary key"))?;
        Ok(Self {
            values,
            indices: dict.map(|d| d.keys()),
        })
    }

    pub(crate) fn bytes(&self, row: usize) -> Result<&'a [u8]> {
        let index = self.indices.map_or(row, |keys| keys.value(row) as usize);
        require(
            index < self.values.len() && self.values.is_valid(index),
            "invalid sample dictionary entry",
        )?;
        Ok(self.values.value(index))
    }

    pub(crate) fn id(&self, row: usize) -> Result<MetricSeriesId> {
        series_id(self.bytes(row)?)
    }

    /// Returns the series and exclusive end of its run. Different dictionary
    /// entries can encode the same ID, including keys with different tag bytes.
    pub(crate) fn run(&self, row: usize, end: usize) -> Result<(MetricSeriesId, usize)> {
        let id = self.id(row)?;
        let mut next = row + 1;
        while next < end {
            if let Some(indices) = self.indices {
                let index = indices.value(next - 1);
                while next < end && indices.value(next) == index {
                    next += 1;
                }
            }
            if next == end || self.id(next)? != id {
                break;
            }
            next += 1;
        }
        Ok((id, next))
    }
}
