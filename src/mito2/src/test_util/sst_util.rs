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

//! Utilities for testing SSTs.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use api::v1::{OpType, SemanticType};
use arrow_schema::Schema;
use common_time::Timestamp;
use datatypes::arrow::array::{
    ArrayRef, BinaryArray, BinaryDictionaryBuilder, Float32Array, Float64Array, RecordBatch,
    StringDictionaryBuilder, TimestampMillisecondArray, UInt8Array, UInt64Array,
};
use datatypes::arrow::array::{Int64Array, StructArray};
use datatypes::arrow::datatypes::UInt32Type;
use datatypes::arrow::datatypes::{DataType, Field};
use datatypes::extension::json::{Json2ExtensionType, JsonMetadata};
use datatypes::json::JsonSettings;
use datatypes::prelude::ConcreteDataType;
use datatypes::schema::{ColumnSchema, SkippingIndexOptions};
use datatypes::types::json_type::JsonNativeType;
use datatypes::value::ValueRef;
use datatypes::vectors::json::array::JsonArray;
use mito_codec::row_converter::{DensePrimaryKeyCodec, PrimaryKeyCodecExt, SortField};
use object_store::ObjectStore;
use object_store::layers::mock::{self, MockLayer, MockLayerBuilder, oio};
use store_api::metadata::{
    ColumnMetadata, RegionMetadata, RegionMetadataBuilder, RegionMetadataRef,
};
use store_api::metric_engine_consts::{
    DATA_SCHEMA_TABLE_ID_COLUMN_NAME, DATA_SCHEMA_TSID_COLUMN_NAME,
};
use store_api::storage::consts::ReservedColumnId;
use store_api::storage::{FileId, RegionId};

use crate::read::{Batch, FlatSource};
use crate::sst::file::{FileHandle, FileMeta};
use crate::sst::{FlatSchemaOptions, to_flat_sst_arrow_schema};
use crate::test_util::{new_batch_builder, new_noop_file_purger};

/// Builds a current-layout JSON2 flat batch with two timestamps in one series.
pub(crate) fn new_json2_record_batch()
-> Result<(RegionMetadataRef, RecordBatch), Box<dyn std::error::Error>> {
    let values: ArrayRef = Arc::new(Int64Array::from_iter_values([1, 2]));
    let root = StructArray::from(vec![(
        Arc::new(Field::new("a", DataType::Int64, true)),
        values,
    )]);
    new_json2_record_batch_with_settings(JsonSettings::default(), root)
}

pub(crate) fn new_json2_record_batch_with_settings(
    settings: JsonSettings,
    root: StructArray,
) -> Result<(RegionMetadataRef, RecordBatch), Box<dyn std::error::Error>> {
    let legacy: ArrayRef = Arc::new(root);
    let field = Field::new("j", legacy.data_type().clone(), true)
        .with_extension_type(Json2ExtensionType::default());
    let physical = JsonArray::from(&legacy).rewrite_to_v2(&field, &settings, &settings)?;
    let mut column_schema =
        ColumnSchema::new("j", ConcreteDataType::json2(JsonNativeType::object()), true);
    column_schema.with_extension_type(&Json2ExtensionType::new(Arc::new(JsonMetadata::new(
        settings,
    ))));
    let mut metadata = RegionMetadataBuilder::new(RegionId::new(1024, 0));
    metadata
        .push_column_metadata(ColumnMetadata {
            column_schema,
            semantic_type: SemanticType::Field,
            column_id: 0,
        })
        .push_column_metadata(ColumnMetadata {
            column_schema: ColumnSchema::new(
                "ts",
                ConcreteDataType::timestamp_millisecond_datatype(),
                false,
            ),
            semantic_type: SemanticType::Timestamp,
            column_id: 1,
        });
    let metadata = Arc::new(metadata.build()?);
    let mut options = FlatSchemaOptions::default();
    options
        .concretized_json_types
        .insert("j".to_string(), physical.data_type().clone());
    let mut keys = BinaryDictionaryBuilder::<UInt32Type>::new();
    keys.append(b"series")?;
    keys.append(b"series")?;
    let input = RecordBatch::try_new(
        to_flat_sst_arrow_schema(&metadata, &options),
        vec![
            physical,
            Arc::new(TimestampMillisecondArray::from(vec![1, 2])),
            Arc::new(keys.finish()),
            Arc::new(UInt64Array::from_value(1, 2)),
            Arc::new(UInt8Array::from_value(OpType::Put as u8, 2)),
        ],
    )?;
    Ok((metadata, input))
}

/// Test region id.
const REGION_ID: RegionId = RegionId::new(0, 0);

/// Records object-store reads, including the path and the requested byte range.
#[derive(Clone, Default)]
pub(crate) struct ReadRangeRecorder {
    ranges: Arc<Mutex<Vec<(String, mock::BytesRange)>>>,
}

impl ReadRangeRecorder {
    /// Discards reads recorded so far.
    pub(crate) fn clear(&self) {
        self.ranges.lock().unwrap().clear();
    }

    /// Returns all recorded reads and resets the recorder.
    pub(crate) fn take(&self) -> Vec<(String, mock::BytesRange)> {
        std::mem::take(&mut *self.ranges.lock().unwrap())
    }
}

/// Records reads while forwarding each request to the underlying store.
pub(crate) fn record_reads(store: ObjectStore) -> (ObjectStore, ReadRangeRecorder) {
    record_reads_with(store, |_| {})
}

/// Also observes reader creation, which can be shared across multiple range reads.
pub(crate) fn record_reads_with(
    store: ObjectStore,
    on_create: impl Fn(&str) + Send + Sync + 'static,
) -> (ObjectStore, ReadRangeRecorder) {
    let reads = ReadRangeRecorder::default();
    let observed = reads.clone();
    let layer = MockLayerBuilder::default()
        .reader_factory(Arc::new(move |path, _, inner| {
            on_create(path);
            Box::new(RangeRecordingReader {
                inner,
                path: path.into(),
                reads: observed.clone(),
            })
        }))
        .build()
        .unwrap();
    (store.layer(layer), reads)
}

struct RangeRecordingReader {
    inner: oio::Reader,
    path: String,
    reads: ReadRangeRecorder,
}

impl mock::Read for RangeRecordingReader {
    async fn open(
        &self,
        range: mock::BytesRange,
    ) -> mock::Result<(mock::RpRead, Box<dyn oio::ReadStreamDyn>)> {
        self.reads
            .ranges
            .lock()
            .unwrap()
            .push((self.path.clone(), range));
        self.inner.open(range).await
    }

    async fn read(&self, range: mock::BytesRange) -> mock::Result<(mock::RpRead, mock::Buffer)> {
        self.reads
            .ranges
            .lock()
            .unwrap()
            .push((self.path.clone(), range));
        self.inner.read(range).await
    }
}

/// Records write chunks at the object-store boundary without replacing filesystem I/O.
#[derive(Default)]
pub(crate) struct WriteChunkRecorder {
    chunk_sizes: Arc<Mutex<HashMap<String, Vec<usize>>>>,
}

impl WriteChunkRecorder {
    pub(crate) fn layer(&self) -> MockLayer {
        let chunk_sizes = self.chunk_sizes.clone();
        MockLayerBuilder::default()
            .writer_factory(Arc::new(move |path, _, inner| {
                Box::new(ChunkRecordingWriter {
                    inner,
                    path: path.to_string(),
                    chunk_sizes: chunk_sizes.clone(),
                })
            }))
            .build()
            .unwrap()
    }

    pub(crate) fn num_files(&self) -> usize {
        self.chunk_sizes.lock().unwrap().len()
    }

    pub(crate) fn assert_chunks(&self, path: &str, chunk_size: usize, file_size: usize) {
        let mut expected = vec![chunk_size; file_size / chunk_size];
        let remainder = file_size % chunk_size;
        if remainder > 0 {
            expected.push(remainder);
        }
        assert_eq!(
            self.chunk_sizes.lock().unwrap().get(path),
            Some(&expected),
            "unexpected write chunks for {path}"
        );
    }
}

struct ChunkRecordingWriter {
    inner: oio::Writer,
    path: String,
    chunk_sizes: Arc<Mutex<HashMap<String, Vec<usize>>>>,
}

impl oio::Write for ChunkRecordingWriter {
    async fn write(&mut self, buffer: mock::Buffer) -> mock::Result<()> {
        let size = buffer.len();
        self.inner.write(buffer).await?;
        self.chunk_sizes
            .lock()
            .unwrap()
            .entry(self.path.clone())
            .or_default()
            .push(size);
        Ok(())
    }

    async fn close(&mut self) -> mock::Result<mock::Metadata> {
        self.inner.close().await
    }

    async fn abort(&mut self) -> mock::Result<()> {
        self.inner.abort().await
    }
}

/// Creates a new region metadata for testing SSTs with specified encoding.
///
/// Dense schema: tag_0, tag_1, field_0, ts
/// Sparse schema: __table_id, __tsid, tag_0, tag_1, field_0, ts
pub fn sst_region_metadata_with_encoding(
    encoding: store_api::codec::PrimaryKeyEncoding,
) -> RegionMetadata {
    let mut builder = RegionMetadataBuilder::new(REGION_ID);

    // For sparse encoding, add internal columns first
    if encoding == store_api::codec::PrimaryKeyEncoding::Sparse {
        builder
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new(
                    DATA_SCHEMA_TABLE_ID_COLUMN_NAME.to_string(),
                    ConcreteDataType::uint32_datatype(),
                    false,
                )
                .with_skipping_options(SkippingIndexOptions {
                    granularity: 1,
                    ..Default::default()
                })
                .unwrap(),
                semantic_type: SemanticType::Tag,
                column_id: ReservedColumnId::table_id(),
            })
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new(
                    DATA_SCHEMA_TSID_COLUMN_NAME.to_string(),
                    ConcreteDataType::uint64_datatype(),
                    false,
                ),
                semantic_type: SemanticType::Tag,
                column_id: ReservedColumnId::tsid(),
            });
    }

    // Add user-defined columns (tag_0, tag_1, field_0, ts)
    builder
        .push_column_metadata(ColumnMetadata {
            column_schema: ColumnSchema::new(
                "tag_0".to_string(),
                ConcreteDataType::string_datatype(),
                true,
            )
            .with_inverted_index(true),
            semantic_type: SemanticType::Tag,
            column_id: 0,
        })
        .push_column_metadata(ColumnMetadata {
            column_schema: ColumnSchema::new(
                "tag_1".to_string(),
                ConcreteDataType::string_datatype(),
                true,
            )
            .with_skipping_options(SkippingIndexOptions {
                granularity: 1,
                ..Default::default()
            })
            .unwrap(),
            semantic_type: SemanticType::Tag,
            column_id: 1,
        })
        .push_column_metadata(ColumnMetadata {
            column_schema: ColumnSchema::new(
                "field_0".to_string(),
                ConcreteDataType::uint64_datatype(),
                true,
            ),
            semantic_type: SemanticType::Field,
            column_id: 2,
        })
        .push_column_metadata(ColumnMetadata {
            column_schema: ColumnSchema::new(
                "ts".to_string(),
                ConcreteDataType::timestamp_millisecond_datatype(),
                false,
            ),
            semantic_type: SemanticType::Timestamp,
            column_id: 3,
        });

    // Set primary key based on encoding
    if encoding == store_api::codec::PrimaryKeyEncoding::Sparse {
        builder.primary_key(vec![
            ReservedColumnId::table_id(),
            ReservedColumnId::tsid(),
            0, // tag_0
            1, // tag_1
        ]);
    } else {
        builder.primary_key(vec![0, 1]); // Dense: just user tags
    }

    builder.primary_key_encoding(encoding);
    builder.build().unwrap()
}

/// Creates a new region metadata for testing SSTs.
///
/// Schema: tag_0, tag_1, field_0, ts
pub fn sst_region_metadata() -> RegionMetadata {
    sst_region_metadata_with_encoding(store_api::codec::PrimaryKeyEncoding::Dense)
}

/// Encodes a primary key for specific tags using dense encoding.
pub fn new_primary_key(tags: &[&str]) -> Vec<u8> {
    let fields = (0..tags.len())
        .map(|idx| {
            (
                idx as u32,
                SortField::new(ConcreteDataType::string_datatype()),
            )
        })
        .collect();
    let converter = DensePrimaryKeyCodec::with_fields(fields);
    converter
        .encode(tags.iter().map(|tag| ValueRef::String(tag)))
        .unwrap()
}

/// Encodes a primary key for specific tags using sparse encoding.
/// Includes internal columns (table_id, tsid) required by sparse format.
pub fn new_sparse_primary_key(
    tags: &[&str],
    metadata: &Arc<RegionMetadata>,
    table_id: u32,
    tsid: u64,
) -> Vec<u8> {
    let codec = mito_codec::row_converter::SparsePrimaryKeyCodec::new(metadata);

    // Sparse encoding requires internal columns first, then user tags
    let mut buffer = Vec::new();
    codec.encode_internal(table_id, tsid, &mut buffer).unwrap();
    codec
        .encode_to_vec(
            tags.iter().enumerate().map(|(i, tag)| {
                let id = metadata
                    .column_by_name(&format!("tag_{i}"))
                    .unwrap()
                    .column_id;
                (id, ValueRef::String(tag))
            }),
            &mut buffer,
        )
        .unwrap();
    buffer
}

/// Creates a SST file handle with provided file id
pub fn sst_file_handle_with_file_id(file_id: FileId, start_ms: i64, end_ms: i64) -> FileHandle {
    let file_purger = new_noop_file_purger();
    FileHandle::new(
        FileMeta {
            region_id: REGION_ID,
            file_id,
            time_range: (
                Timestamp::new_millisecond(start_ms),
                Timestamp::new_millisecond(end_ms),
            ),
            level: 0,
            file_size: 0,
            max_row_group_uncompressed_size: 0,
            available_indexes: Default::default(),
            indexes: Default::default(),
            index_file_size: 0,
            index_version: 0,
            num_rows: 0,
            num_row_groups: 0,
            num_series: 0,
            sequence: None,
            partition_expr: None,
            ..Default::default()
        },
        file_purger,
    )
}

/// Creates a new [FileHandle] for a SST.
pub fn sst_file_handle(start_ms: i64, end_ms: i64) -> FileHandle {
    sst_file_handle_with_file_id(FileId::random(), start_ms, end_ms)
}

/// Creates a new batch with custom sequence for testing.
pub fn new_batch_with_custom_sequence(
    tags: &[&str],
    start: usize,
    end: usize,
    sequence: u64,
) -> Batch {
    assert!(end >= start);
    let pk = new_primary_key(tags);
    let timestamps: Vec<_> = (start..end).map(|v| v as i64).collect();
    let sequences = vec![sequence; end - start];
    let op_types = vec![OpType::Put; end - start];
    let field: Vec<_> = (start..end).map(|v| v as u64).collect();
    new_batch_builder(&pk, &timestamps, &sequences, &op_types, 2, &field)
        .build()
        .unwrap()
}

pub fn new_batch_by_range(tags: &[&str], start: usize, end: usize) -> Batch {
    new_batch_with_custom_sequence(tags, start, end, 1000)
}

/// Creates a flat format RecordBatch for testing.
/// Similar to `new_batch_by_range` but returns a RecordBatch in flat format.
pub fn new_record_batch_by_range(tags: &[&str], start: usize, end: usize) -> RecordBatch {
    new_record_batch_with_custom_sequence(tags, start, end, 1000)
}

/// Creates a flat format RecordBatch for testing with a custom sequence.
pub fn new_record_batch_with_custom_sequence(
    tags: &[&str],
    start: usize,
    end: usize,
    sequence: u64,
) -> RecordBatch {
    assert!(end >= start);
    let metadata = Arc::new(sst_region_metadata());
    let flat_schema = to_flat_sst_arrow_schema(&metadata, &FlatSchemaOptions::default());

    let num_rows = end - start;
    let mut columns = Vec::new();

    // Add primary key columns (tag_0, tag_1) as dictionary arrays
    let mut tag_0_builder = StringDictionaryBuilder::<UInt32Type>::new();
    let mut tag_1_builder = StringDictionaryBuilder::<UInt32Type>::new();

    for _ in 0..num_rows {
        tag_0_builder.append_value(tags[0]);
        tag_1_builder.append_value(tags[1]);
    }

    columns.push(Arc::new(tag_0_builder.finish()) as ArrayRef);
    columns.push(Arc::new(tag_1_builder.finish()) as ArrayRef);

    // Add field column (field_0)
    let field_values: Vec<u64> = (start..end).map(|v| v as u64).collect();
    columns.push(Arc::new(UInt64Array::from(field_values)));

    // Add time index column (ts)
    let timestamps: Vec<i64> = (start..end).map(|v| v as i64).collect();
    columns.push(Arc::new(TimestampMillisecondArray::from(timestamps)));

    // Add encoded primary key column
    let pk = new_primary_key(tags);
    let mut pk_builder = BinaryDictionaryBuilder::<UInt32Type>::new();
    for _ in 0..num_rows {
        pk_builder.append(&pk).unwrap();
    }
    columns.push(Arc::new(pk_builder.finish()));

    // Add sequence column
    columns.push(Arc::new(UInt64Array::from_value(sequence, num_rows)));

    // Add op_type column
    columns.push(Arc::new(UInt8Array::from_value(
        OpType::Put as u8,
        num_rows,
    )));
    RecordBatch::try_new(flat_schema, columns).unwrap()
}

/// Creates metadata of a region with float fields.
///
/// Schema: tag_0, f32, f64, ts
pub fn float_region_metadata() -> RegionMetadata {
    let mut builder = RegionMetadataBuilder::new(REGION_ID);
    for (column_id, (name, data_type, semantic_type)) in [
        (
            "tag_0",
            ConcreteDataType::string_datatype(),
            SemanticType::Tag,
        ),
        (
            "f32",
            ConcreteDataType::float32_datatype(),
            SemanticType::Field,
        ),
        (
            "f64",
            ConcreteDataType::float64_datatype(),
            SemanticType::Field,
        ),
        (
            "ts",
            ConcreteDataType::timestamp_millisecond_datatype(),
            SemanticType::Timestamp,
        ),
    ]
    .into_iter()
    .enumerate()
    {
        builder.push_column_metadata(ColumnMetadata {
            column_schema: ColumnSchema::new(
                name,
                data_type,
                semantic_type != SemanticType::Timestamp,
            ),
            semantic_type,
            column_id: column_id as u32,
        });
    }
    builder.primary_key(vec![0]);
    builder.build().unwrap()
}

/// Converts `value` to a [f32], keeping the sign of a NaN.
pub fn to_f32(value: f64) -> f32 {
    if value.is_nan() {
        let sign = (value.to_bits() >> 63) as u32;
        f32::from_bits((sign << 31) | 0x7fc0_0000)
    } else {
        value as f32
    }
}

/// Creates a flat format [RecordBatch] of [float_region_metadata] with one series.
///
/// Row `i` has the timestamp `start_ts + i` and `values[i]` in both float fields.
pub fn new_float_record_batch(tag: &str, start_ts: i64, values: &[f64]) -> RecordBatch {
    let num_rows = values.len();
    let mut tags = StringDictionaryBuilder::<UInt32Type>::new();
    let mut primary_keys = BinaryDictionaryBuilder::<UInt32Type>::new();
    let primary_key = new_primary_key(&[tag]);
    for _ in 0..num_rows {
        tags.append_value(tag);
        primary_keys.append(&primary_key).unwrap();
    }
    let columns: Vec<ArrayRef> = vec![
        Arc::new(tags.finish()),
        Arc::new(Float32Array::from_iter_values(
            values.iter().map(|value| to_f32(*value)),
        )),
        Arc::new(Float64Array::from(values.to_vec())),
        Arc::new(TimestampMillisecondArray::from_iter_values(
            start_ts..start_ts + num_rows as i64,
        )),
        Arc::new(primary_keys.finish()),
        Arc::new(UInt64Array::from_value(1, num_rows)),
        Arc::new(UInt8Array::from_value(OpType::Put as u8, num_rows)),
    ];
    let schema = to_flat_sst_arrow_schema(&float_region_metadata(), &FlatSchemaOptions::default());
    RecordBatch::try_new(schema, columns).unwrap()
}

/// Creates a FlatSource from flat format RecordBatches.
pub(crate) fn new_flat_source_from_record_batches(batches: Vec<RecordBatch>) -> FlatSource {
    FlatSource::new_iter(
        batches
            .first()
            .map(|x| x.schema())
            .unwrap_or_else(|| Arc::new(Schema::empty())),
        Box::new(batches.into_iter().map(Ok)),
    )
}

/// Creates a flat SST batch for [build_test_binary_test_region_metadata] with one series and
/// the given `field_0` values.
pub fn new_record_batch_with_binary_values(tag: &str, values: &[Vec<u8>]) -> RecordBatch {
    let metadata = build_test_binary_test_region_metadata();
    let flat_schema = to_flat_sst_arrow_schema(&metadata, &FlatSchemaOptions::default());
    let num_rows = values.len();
    let mut tag_0_builder = StringDictionaryBuilder::<UInt32Type>::new();
    let mut pk_builder = BinaryDictionaryBuilder::<UInt32Type>::new();
    let pk = new_primary_key(&[tag]);
    for _ in 0..num_rows {
        tag_0_builder.append_value(tag);
        pk_builder.append(&pk).unwrap();
    }
    let columns: Vec<ArrayRef> = vec![
        Arc::new(tag_0_builder.finish()),
        Arc::new(BinaryArray::from_iter_values(
            values.iter().map(|v| v.as_slice()),
        )),
        Arc::new(TimestampMillisecondArray::from_iter_values(
            0..num_rows as i64,
        )),
        Arc::new(pk_builder.finish()),
        Arc::new(UInt64Array::from_value(1000, num_rows)),
        Arc::new(UInt8Array::from_value(OpType::Put as u8, num_rows)),
    ];
    RecordBatch::try_new(flat_schema, columns).unwrap()
}

/// Creates a new region metadata for testing SSTs with binary datatype.
///
/// Schema: tag_0(string), field_0(binary), ts
pub fn build_test_binary_test_region_metadata() -> RegionMetadataRef {
    let mut builder = RegionMetadataBuilder::new(RegionId::new(1, 1));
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
            column_schema: ColumnSchema::new("field_0", ConcreteDataType::binary_datatype(), true),
            semantic_type: SemanticType::Field,
            column_id: 1,
        })
        .push_column_metadata(ColumnMetadata {
            column_schema: ColumnSchema::new(
                "ts",
                ConcreteDataType::timestamp_millisecond_datatype(),
                false,
            ),
            semantic_type: SemanticType::Timestamp,
            column_id: 2,
        })
        .primary_key(vec![0]);
    Arc::new(builder.build().unwrap())
}
