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

//! Codec correctness, corruption handling, range selection and artifact lifecycle.

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

use api::v1::SemanticType;
use common_recordbatch::filter::SimpleFilterEvaluator;
use common_time::Timestamp;
use common_time::range::TimestampRange;
use datafusion_expr::Operator;
use datatypes::arrow::array::{
    Array, ArrayRef, BinaryArray, BinaryDictionaryBuilder, DictionaryArray, StringArray,
    UInt8Array, UInt32Array, UInt64Array,
};
use datatypes::arrow::datatypes::{DataType, Field, Schema, UInt32Type};
use datatypes::arrow::record_batch::RecordBatch;
use datatypes::prelude::ConcreteDataType;
use datatypes::schema::ColumnSchema;
use futures::TryStreamExt;
use object_store::ObjectStore;
use store_api::codec::PrimaryKeyEncoding;
use store_api::metadata::{ColumnMetadata, RegionMetadataBuilder, RegionMetadataRef};
use store_api::region_request::PathType;
use store_api::storage::FileId;

use super::codec::{self, Compression};
use super::metadata::{self, PayloadReference, Trailer};
use super::writer::ColumnarWriterOutput;
use super::{Catalog, ColumnarSeriesFormat};
use crate::access_layer::AccessLayer;
use crate::cache::columnar::{NarthexCache, SliceKind};
use crate::cache::{CacheManager, CacheStrategy};
use crate::series_index::format::SeriesReadRequest;
use crate::series_index::format::{FormatReader, FormatWriter, TableIdSelection};
use crate::series_index::{MetricSeriesId, ROW_COUNT_COLUMN, TABLE_ID_COLUMN, TSID_COLUMN};
use crate::sst::file::{FileFormat, FileHandle, FileMeta, NarthexPartMeta, NarthexSeriesIndexMeta};
use crate::sst::narthex;
use crate::test_util::sst_util::{
    new_sparse_primary_key, record_reads, sst_region_metadata_with_encoding,
};
use crate::test_util::{TestEnv, new_noop_file_purger};

#[test]
fn reuse_only_small_level_one_encoders() {
    assert_eq!(ColumnarSeriesFormat::default().zstd_level, 1);
    let limit = codec::REUSABLE_INPUT_BYTES;
    let before = codec::encoders_built();
    for (level, len, created) in [
        (3, 1024, 0),
        (1, limit + 1, 0),
        (1, 1024, 1),
        (1, limit, 1),
        (3, 1024, 1),
        (1, limit + 1, 1),
        (1, 0, 1),
        (1, 1024, 1),
    ] {
        let input = vec![42; len];
        let frame = codec::compress(&input, Compression::Zstd, level).unwrap();
        assert_eq!(codec::encoders_built(), before + created);
        assert_eq!(frame[4] & 4, 0, "unexpected checksum");
        assert_eq!(
            zstd::zstd_safe::get_frame_content_size(&frame).unwrap(),
            Some(len as u64)
        );
        assert_eq!(zstd::stream::decode_all(&frame[..]).unwrap(), input);
    }
}

#[test]
fn varint_boundaries_and_truncated_values() {
    let mut encoded = Vec::new();
    let mut values = vec![0, u64::MAX];
    for shift in (7..64).step_by(7) {
        values.extend([(1 << shift) - 1, 1 << shift]);
    }
    for &value in &values {
        codec::put_varint(&mut encoded, value);
    }
    let mut cursor = codec::Cursor::new(&encoded);
    for value in values {
        assert_eq!(cursor.varint().unwrap(), value);
    }
    cursor.end().unwrap();

    for len in 0..10 {
        assert!(codec::Cursor::new(&[0x80; 10][..len]).varint().is_err());
    }
    for last in [2, 0x80, 0xff] {
        let mut overflow = [0x80; 10];
        overflow[9] = last;
        assert!(codec::Cursor::new(&overflow).varint().is_err());
    }
    assert_eq!(codec::Cursor::new(&[0x80, 0]).varint().unwrap(), 0);
}

fn metadata() -> RegionMetadataRef {
    Arc::new(sst_region_metadata_with_encoding(
        PrimaryKeyEncoding::Sparse,
    ))
}
fn store() -> ObjectStore {
    ObjectStore::new(object_store::services::Memory::default()).unwrap()
}

fn entry() -> FileMeta {
    FileMeta {
        region_id: metadata().region_id,
        file_id: FileId::random(),
        time_range: (
            common_time::Timestamp::new_second(0),
            common_time::Timestamp::new_second(100),
        ),
        ..Default::default()
    }
}

fn region_dir() -> String {
    format!("{}/series", metadata().region_id.as_u64())
}

impl ColumnarSeriesFormat {
    async fn writer(
        &self,
        metadata: RegionMetadataRef,
        store: ObjectStore,
        file: &FileMeta,
    ) -> crate::error::Result<Box<dyn FormatWriter<Output = ColumnarWriterOutput>>> {
        Ok(self.narthex_writer(metadata, store, file.file_id, &region_dir())?)
    }

    async fn reader(
        &self,
        store: ObjectStore,
        file: FileHandle,
    ) -> crate::error::Result<Box<dyn FormatReader>> {
        Ok(Box::new(
            super::reader::ColumnarReader::open(store, file, &region_dir()).await?,
        ))
    }
}

fn index_meta(file: &mut FileMeta) -> &mut NarthexSeriesIndexMeta {
    let FileFormat::NarthexSeriesIndex(index) = &mut file.format else {
        panic!("expected series index");
    };
    index
}

fn finished_file(mut file: FileMeta, output: ColumnarWriterOutput) -> FileHandle {
    file.file_size = output.file_size;
    file.format = FileFormat::NarthexSeriesIndex(Box::new(output.meta));
    FileHandle::new(file, new_noop_file_purger())
}
fn batch(keys: &[Vec<u8>], dictionary: bool, timestamp: i64) -> RecordBatch {
    let keys: ArrayRef = if dictionary {
        let mut builder = BinaryDictionaryBuilder::<UInt32Type>::new();
        for key in keys {
            builder.append(key).unwrap();
        }
        Arc::new(builder.finish())
    } else {
        Arc::new(BinaryArray::from_iter_values(keys))
    };
    let schema = Arc::new(Schema::new(vec![
        Field::new(
            "ts",
            DataType::Timestamp(datatypes::arrow::datatypes::TimeUnit::Millisecond, None),
            false,
        ),
        Field::new("__primary_key", keys.data_type().clone(), false),
        Field::new("__sequence", DataType::UInt64, false),
        Field::new("__op_type", DataType::UInt8, false),
    ]));
    let n = keys.len();
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(datatypes::arrow::array::TimestampMillisecondArray::from(
                vec![timestamp; n],
            )),
            keys,
            Arc::new(UInt64Array::from(vec![1; n])),
            Arc::new(UInt8Array::from(vec![0; n])),
        ],
    )
    .unwrap()
}
async fn build(
    format: &ColumnarSeriesFormat,
    store: &ObjectStore,
    batches: &[RecordBatch],
) -> FileHandle {
    let meta = metadata();
    let entry = entry();
    let mut writer = format
        .writer(meta.clone(), store.clone(), &entry)
        .await
        .unwrap();
    for batch in batches {
        writer.write(batch).await.unwrap();
    }
    let artifact = writer.finish().await.unwrap();
    finished_file(entry, artifact)
}
async fn manifest(store: &ObjectStore, handle: &FileHandle) -> Catalog {
    super::reader::ColumnarReader::open(store.clone(), handle.clone(), &region_dir())
        .await
        .unwrap()
        .catalog()
        .clone()
}
fn part_path(handle: &FileHandle, ordinal: u32) -> String {
    handle
        .meta_ref()
        .narthex_objects(&region_dir())
        .unwrap()
        .swap_remove(ordinal as usize)
        .0
}

fn request(names: &[&str]) -> SeriesReadRequest {
    SeriesReadRequest {
        projection: names.iter().map(|n| (*n).to_owned()).collect(),
        ..Default::default()
    }
}

#[test]
fn sparse_dictionary_reuse_preserves_null_runs_and_bounds() {
    let mut builder = codec::DictionaryBuilder::default();
    let mut out = Vec::new();
    builder.append(1, "z");
    builder.append(3, "");
    builder.append(4, "z");
    assert_eq!(builder.bounds().unwrap(), Some(("", "z")));
    assert_eq!(builder.null_count(7), 4);
    builder.encode(7, &mut out).unwrap();
    let decoded = codec::decode_dictionary(&out, 7).unwrap();
    assert_eq!(decoded.codes, [0, 1, 0, 2, 1, 0, 0]);
    assert_eq!(
        decoded.values.iter().collect::<Vec<_>>(),
        [None, Some("z"), Some("")]
    );

    builder.clear();
    assert_eq!(builder.bounds().unwrap(), None);
    builder.append(0, "a");
    builder.encode(1, &mut out).unwrap();
    let decoded = codec::decode_dictionary(&out, 1).unwrap();
    assert_eq!(decoded.codes, [1]);
    assert_eq!(decoded.values.iter().collect::<Vec<_>>(), [None, Some("a")]);
}

#[test]
fn dictionary_offsets_survive_growth_and_repeated_values() {
    let mut builder = codec::DictionaryBuilder::default();
    for row in 0..512 {
        assert_eq!(
            builder.append(row, &format!("tag-{row:03}-λ")),
            row as u32 + 1
        );
    }
    for row in 0..512 {
        let index = 511 - row;
        assert_eq!(
            builder.append(row + 512, &format!("tag-{index:03}-λ")),
            index as u32 + 1
        );
    }
    assert_eq!(builder.bounds().unwrap(), Some(("tag-000-λ", "tag-511-λ")));
    let mut bytes = Vec::new();
    builder.encode(1024, &mut bytes).unwrap();
    let decoded = codec::decode_dictionary(&bytes, 1024).unwrap();
    assert_eq!(decoded.len(), 513);
    assert_eq!(decoded.codes[512], 512);
    assert_eq!(decoded.codes[1023], 1);
}

#[test]
fn dictionary_column_validates_referenced_bounds_and_nulls() {
    // Hand-encoded because the writer never emits unreferenced values: slots are
    // null, "b", "a", "zz", and the rows reference "b", null and "a".
    let mut dictionary = (4u64).to_le_bytes().to_vec();
    dictionary.push(0);
    for value in ["b", "a", "zz"] {
        dictionary.push(1);
        dictionary.extend_from_slice(&(value.len() as u64).to_le_bytes());
        dictionary.extend_from_slice(value.as_bytes());
    }
    let mut bytes = vec![dictionary.len() as u8];
    bytes.extend_from_slice(&dictionary);
    bytes.extend_from_slice(&[1, 0, 2]);
    let (payload, stored) =
        metadata::pack(&bytes, 0, codec::DICTIONARY, Compression::None, 0, false).unwrap();
    let decode = |null_count, lower: &str, upper: &str| {
        let column = metadata::Column {
            name: "tag_0".into(),
            ordinal: Some(0),
            payload,
            null_count,
            bounds: Some((lower.to_owned(), upper.to_owned())),
        };
        super::reader::decode_column_bytes(&column, 3, 0, 0, &stored)
    };
    assert!(decode(1, "a", "b").is_ok());
    assert!(decode(1, "a", "zz").is_err());
    assert!(decode(0, "a", "b").is_err());
}

#[test]
fn integer_and_dictionary_wire() {
    let values = [0, 1, u64::MAX, 0, 1 << 63, 7, 7];
    let bytes = codec::encode_integers(&values);
    assert_eq!(
        codec::decode_integers(&bytes, values.len()).unwrap(),
        values
    );
    assert_eq!(codec::encode_integers(&[1, 3, 2]), [2, 4, 1]);
    assert!(codec::decode_integers(&[255; 10], 1).is_err());
    assert!(codec::decode_integers(&[0], 2).is_err());
    assert!(codec::decode_integers(&[0, 0], 1).is_err());
    let values = vec![None, Some(""), Some("a"), None, Some("a")];
    let decoded = codec::decode_dictionary(&codec::encode_dictionary(&values).unwrap(), 5).unwrap();
    assert_eq!(decoded.codes, [0, 1, 2, 0, 2]);
    assert_eq!(
        decoded.values.iter().collect::<Vec<_>>(),
        [None, Some(""), Some("a")]
    );
    let mut bytes = codec::encode_dictionary(&values).unwrap();
    *bytes.last_mut().unwrap() = 127;
    assert!(codec::decode_dictionary(&bytes, 5).is_err());
    assert!(codec::decode_dictionary(&[255; 32], usize::MAX).is_err());
}

#[test]
fn dictionary_rejects_malformed_entries() {
    let mut bytes = codec::encode_dictionary(&[Some("a"), Some("b")]).unwrap();
    // Removing the last row code leaves two distinct strings for a single row.
    assert!(codec::decode_dictionary(&bytes[..bytes.len() - 1], 1).is_err());

    let second = bytes.iter().position(|&byte| byte == b'b').unwrap();
    for invalid in [b'a', 0xff] {
        bytes[second] = invalid;
        assert!(codec::decode_dictionary(&bytes, 2).is_err());
    }
}

#[test]
fn references_beyond_four_gib_and_bounded_decode() {
    let offset = (1u64 << 32) + 19;
    let decoded = [42u8; metadata::MIN_ZSTD_COLUMN_BYTES];
    for compression in [Compression::None, Compression::Zstd] {
        let (reference, bytes) =
            metadata::pack(&decoded, offset, 1, compression, 9, false).unwrap();
        assert_eq!(reference.compression, compression as u16);
        assert_eq!(reference.unpack(&bytes).unwrap(), decoded);
        reference
            .validate(metadata::HEADER_SIZE, reference.end().unwrap(), false)
            .unwrap();
        let mut encoded = Vec::new();
        reference.encode(&mut encoded);
        assert_eq!(encoded.len(), 24);
        assert_eq!(
            PayloadReference::decode(&mut codec::Cursor::new(&encoded))
                .unwrap()
                .offset,
            offset
        );
        let mut invalid = reference;
        invalid.offset = u64::MAX;
        assert!(invalid.end().is_err());
        invalid = reference;
        invalid.decoded = u32::MAX;
        assert!(invalid.validate(0, u64::MAX, false).is_err());
        invalid = reference;
        invalid.decoded = 1;
        assert!(invalid.unpack(&bytes).is_err());
        invalid = reference;
        invalid.compression = 42;
        assert!(invalid.unpack(&bytes).is_err());
    }

    let bomb = codec::compress(&vec![0; 1024 * 1024], Compression::Zstd, 3).unwrap();
    assert_eq!(bomb[4] & 4, 0, "Zstd frame content checksum flag");
    assert!(codec::decompress(&bomb, 1, 16).is_err());
}

#[test]
fn zstd_threshold_applies_to_columns_but_not_pages() {
    for (len, expected) in [
        (191, Compression::None),
        (192, Compression::Zstd),
        (193, Compression::Zstd),
    ] {
        let decoded = vec![7; len];
        for (page, compression) in [(false, expected), (true, Compression::Zstd)] {
            let (reference, bytes) =
                metadata::pack(&decoded, 0, 1, Compression::Zstd, 1, page).unwrap();
            assert_eq!(
                reference.compression, compression as u16,
                "len {len}, page {page}"
            );
            assert_eq!(reference.unpack(&bytes).unwrap(), decoded);
        }
    }
}

#[tokio::test]
async fn full_key_reader_reconstructs_sparse_keys_and_counts() {
    let store = store();
    let mut meta = metadata();
    // Physical tag chunks are in primary-key order; exact keys are in label-name order.
    Arc::make_mut(&mut meta).primary_key.swap(2, 3);
    let format = ColumnarSeriesFormat {
        block_rows: 3,
        ..Default::default()
    };
    let entry = entry();
    let mut writer = format
        .writer(meta.clone(), store.clone(), &entry)
        .await
        .unwrap();
    let keys = [
        new_sparse_primary_key(&[], &meta, 1, 7),
        new_sparse_primary_key(&[""], &meta, 1, 8),
        new_sparse_primary_key(&["", "west"], &meta, 1, 9),
        // The next table has a whole block without a tag_1 chunk.
        new_sparse_primary_key(&["api"], &meta, 2, 7),
    ];
    for (i, key) in keys.iter().enumerate() {
        writer
            .write(&batch(&vec![key.clone(); i + 1], false, 0))
            .await
            .unwrap();
    }
    let handle = handle_of(entry, writer).await;
    let reader = super::reader::ColumnarReader::open(store, handle, &region_dir())
        .await
        .unwrap();
    let mut stream = reader.read_full_keys(self::entry().time_range);
    drop(reader);
    for (i, key) in keys.iter().enumerate() {
        let (actual, count, _, _) = stream.try_next().await.unwrap().unwrap();
        assert_eq!(actual.bytes(), key);
        assert_eq!(count, (i + 1) as u64);
    }
    assert!(stream.try_next().await.unwrap().is_none());
}

#[tokio::test]
async fn aggregation_projection_and_independent_reads() {
    let store = store();
    let meta = metadata();
    let format = ColumnarSeriesFormat {
        block_rows: 2,
        ..Default::default()
    };
    let a = new_sparse_primary_key(&["", "x"], &meta, 1, 10);
    let b = new_sparse_primary_key(&["b", "y"], &meta, 1, 20);
    let c = new_sparse_primary_key(&["c", "z"], &meta, 2, 10);
    let handle = build(
        &format,
        &store,
        &[
            batch(&[a.clone(), a.clone()], true, 1),
            batch(&[a, b, c], false, 999),
        ],
    )
    .await;
    let reader = format.reader(store.clone(), handle.clone()).await.unwrap();
    assert_eq!(reader.schema().fields().len(), 5);
    assert!(reader.schema().index_of("__series_min_ts").is_err());
    let req = request(&[TABLE_ID_COLUMN, TSID_COLUMN, ROW_COUNT_COLUMN, "tag_0"]);
    let one = reader.read(req.clone()).unwrap();
    let two = reader.read(req).unwrap();
    drop(reader);
    let contexts = codec::contexts_built();
    let one = one.try_collect::<Vec<_>>().await.unwrap();
    let two = two.try_collect::<Vec<_>>().await.unwrap();
    assert_eq!(one, two);
    assert_eq!(
        codec::contexts_built(),
        contexts + 1,
        "both series scans share one zstd context for pages and column chunks"
    );
    assert_eq!(one.iter().map(|b| b.num_rows()).sum::<usize>(), 3);
    assert_eq!(
        one[0]
            .column(2)
            .as_any()
            .downcast_ref::<UInt64Array>()
            .unwrap()
            .values(),
        &[3, 1]
    );
    assert_eq!(
        one[1]
            .column(0)
            .as_any()
            .downcast_ref::<UInt32Array>()
            .unwrap()
            .value(0),
        2
    );
    let reader = format.reader(store.clone(), handle).await.unwrap();
    let mut req = request(&["tag_0", ROW_COUNT_COLUMN]);
    req.filters
        .push(SimpleFilterEvaluator::new("tag_0".into(), "b", Operator::Eq).unwrap());
    let batches = reader
        .read(req)
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert_eq!(batches.len(), 1);
    assert_eq!(batches[0].num_rows(), 1);
    assert_eq!(
        batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .value(0),
        "b"
    );
    let mut req = request(&[]);
    req.ids = Some(BTreeSet::from([MetricSeriesId {
        table_id: 2,
        tsid: 10,
    }]));
    let batches = reader
        .read(req)
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert_eq!(batches[0].num_columns(), 0);
    assert_eq!(batches[0].num_rows(), 1);
    let mut req = request(&[]);
    req.ids = Some(BTreeSet::new());
    assert!(
        reader
            .read(req)
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap()
            .is_empty()
    );
    assert!(reader.read(request(&["missing"])).is_err());
    let mut req = request(&[]);
    req.filters
        .push(SimpleFilterEvaluator::new("__series_min_ts".into(), 1i64, Operator::Eq).unwrap());
    assert!(reader.read(req).is_err());
}

#[tokio::test]
async fn reordered_repeated_projection_keeps_requested_order() {
    let store = store();
    let meta = metadata();
    let format = ColumnarSeriesFormat {
        block_rows: 2,
        ..Default::default()
    };
    let a = new_sparse_primary_key(&["", "x"], &meta, 1, 10);
    let b = new_sparse_primary_key(&["b", "y"], &meta, 1, 20);
    let handle = build(&format, &store, &[batch(&[a, b], false, 0)]).await;
    let reader = format.reader(store, handle).await.unwrap();
    let projection = ["tag_1", TABLE_ID_COLUMN, "tag_1", TSID_COLUMN, "tag_0"];
    let batches = reader
        .read(request(&projection))
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    let mut rows = Vec::new();
    for batch in &batches {
        assert_eq!(
            batch
                .schema()
                .fields()
                .iter()
                .map(|field| field.name().as_str())
                .collect::<Vec<_>>(),
            projection.to_vec()
        );
        let tag_1 = batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let repeated_tag_1 = batch
            .column(2)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let table_id = batch
            .column(1)
            .as_any()
            .downcast_ref::<UInt32Array>()
            .unwrap();
        let tsid = batch
            .column(3)
            .as_any()
            .downcast_ref::<UInt64Array>()
            .unwrap();
        let tag_0 = batch
            .column(4)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        for row in 0..batch.num_rows() {
            assert_eq!(tag_1.value(row), repeated_tag_1.value(row));
            rows.push((
                tag_1.value(row).to_owned(),
                tag_0.value(row).to_owned(),
                table_id.value(row),
                tsid.value(row),
            ));
        }
    }
    rows.sort_unstable();
    assert_eq!(
        rows,
        vec![
            ("x".to_owned(), "".to_owned(), 1, 10),
            ("y".to_owned(), "b".to_owned(), 1, 20),
        ]
    );
}

#[tokio::test]
async fn wide_projection_handles_sparse_tags_filters_and_cache_keys() {
    use datatypes::value::ValueRef;
    use mito_codec::row_converter::SparsePrimaryKeyCodec;

    let store = store();
    let mut meta = metadata().as_ref().clone();
    for id in 4..84 {
        meta.column_metadatas.push(ColumnMetadata {
            column_schema: ColumnSchema::new(
                format!("label_{id:03}"),
                ConcreteDataType::string_datatype(),
                true,
            ),
            semantic_type: SemanticType::Tag,
            column_id: id,
        });
        meta.primary_key.push(id);
    }
    meta.primary_key[2..].reverse();
    let meta = Arc::new(RegionMetadataBuilder::from_existing(meta).build().unwrap());
    let codec = SparsePrimaryKeyCodec::new(&meta);
    let keys: Vec<_> = (0_u64..4)
        .map(|row| {
            let mut key = Vec::new();
            codec.encode_internal(1, row + 1, &mut key).unwrap();
            let filter_value = if row % 2 == 0 { "keep" } else { "drop" };
            let values = (4_u32..84)
                .filter(|id| !(id + (row / 2) as u32).is_multiple_of(8))
                .map(|id| (id, format!("value_{id:03}_row_{row}")))
                .collect::<Vec<_>>();
            assert!(values.len() > 65);
            codec
                .encode_to_vec(
                    std::iter::once((0, ValueRef::String(filter_value))).chain(
                        values
                            .iter()
                            .map(|(id, value)| (*id, ValueRef::String(value))),
                    ),
                    &mut key,
                )
                .unwrap();
            key
        })
        .collect();
    let format = ColumnarSeriesFormat {
        block_rows: 2,
        ..Default::default()
    };
    let file = entry();
    let mut writer = format
        .writer(meta.clone(), store.clone(), &file)
        .await
        .unwrap();
    writer.write(&batch(&keys, false, 0)).await.unwrap();
    let handle = handle_of(file, writer).await;

    let mut evolved = meta.as_ref().clone();
    evolved.column_metadatas.push(ColumnMetadata {
        column_schema: ColumnSchema::new("added", ConcreteDataType::string_datatype(), true),
        semantic_type: SemanticType::Tag,
        column_id: 84,
    });
    evolved.primary_key.push(84);
    let evolved = RegionMetadataBuilder::from_existing(evolved)
        .build()
        .unwrap();
    let mut projection = (4..84)
        .rev()
        .map(|id| format!("label_{id:03}"))
        .collect::<Vec<_>>();
    projection.extend(
        [
            "tag_0",
            "tag_1",
            "added",
            TABLE_ID_COLUMN,
            TSID_COLUMN,
            ROW_COUNT_COLUMN,
            "tag_0",
        ]
        .into_iter()
        .map(str::to_owned),
    );
    let mut req = SeriesReadRequest {
        projection: projection.clone(),
        ..Default::default()
    };
    req.filters
        .push(SimpleFilterEvaluator::new("tag_0".into(), "keep", Operator::Eq).unwrap());
    req.filter_exprs = vec![datafusion_expr::col("tag_0").eq(datafusion_expr::lit("keep"))].into();
    req.time_range = TimestampRange::new(
        Timestamp::new_millisecond(0),
        Timestamp::new_millisecond(1000),
    );

    let strategy = CacheStrategy::EnableAll(Arc::new(
        CacheManager::builder()
            .sst_meta_cache_size(1024 * 1024)
            .index_result_cache_size(8 * 1024 * 1024)
            .prefilter_result_cache_size(1024 * 1024)
            .build(),
    ));
    let (store, reads) = record_reads(store);
    for cache in [None, strategy.narthex_cache()] {
        let cached = cache.is_some();
        let mut reader = super::reader::ColumnarReader::open_cached(
            store.clone(),
            handle.clone(),
            &region_dir(),
            cache,
        )
        .await
        .unwrap();
        reader.adapt_tags(&evolved).unwrap();
        for warm in [false, true] {
            reads.clear();
            let batches = reader
                .read(req.clone())
                .unwrap()
                .try_collect::<Vec<_>>()
                .await
                .unwrap();
            let observed_reads = reads.take();
            assert_eq!(observed_reads.is_empty(), cached && warm);
            let mut rows = 0;
            for batch in &batches {
                let schema = batch.schema();
                assert_eq!(
                    schema
                        .fields()
                        .iter()
                        .map(|field| field.name())
                        .collect::<Vec<_>>(),
                    projection.iter().collect::<Vec<_>>()
                );
                let tsids = batch
                    .column_by_name(TSID_COLUMN)
                    .unwrap()
                    .as_any()
                    .downcast_ref::<UInt64Array>()
                    .unwrap();
                for row in 0..batch.num_rows() {
                    let tsid = tsids.value(row);
                    assert_eq!(tsid, (rows + row) as u64 * 2 + 1);
                    for (name, column) in projection.iter().zip(batch.columns()) {
                        match name.as_str() {
                            TABLE_ID_COLUMN => assert_eq!(
                                column
                                    .as_any()
                                    .downcast_ref::<UInt32Array>()
                                    .unwrap()
                                    .value(row),
                                1
                            ),
                            TSID_COLUMN => (),
                            ROW_COUNT_COLUMN => assert_eq!(
                                column
                                    .as_any()
                                    .downcast_ref::<UInt64Array>()
                                    .unwrap()
                                    .value(row),
                                1
                            ),
                            "tag_0" => assert_eq!(
                                column
                                    .as_any()
                                    .downcast_ref::<StringArray>()
                                    .unwrap()
                                    .value(row),
                                "keep"
                            ),
                            "tag_1" | "added" => assert!(column.is_null(row)),
                            _ => {
                                let id: u64 = name[6..].parse().unwrap();
                                let values = column.as_any().downcast_ref::<StringArray>().unwrap();
                                if (id + (tsid - 1) / 2).is_multiple_of(8) {
                                    assert!(values.is_null(row), "{name}, TSID {tsid}");
                                } else {
                                    assert_eq!(
                                        values.value(row),
                                        format!("value_{id:03}_row_{}", tsid - 1),
                                        "{name}, TSID {tsid}"
                                    );
                                }
                            }
                        }
                    }
                }
                rows += batch.num_rows();
            }
            assert_eq!(rows, 2);
        }
    }
}

/// Extra sparse tags appended to [`metadata`], so one series block stores 129 tags:
/// two full 64-column groups and a single-tag tail group.
const WIDE_EXTRA_TAGS: u32 = 128;

/// [`metadata`] plus [`WIDE_EXTRA_TAGS`] tags. `tag_1` stays in the catalog without
/// being stored by any row, so the block's tag ordinals are sparse.
fn wide_metadata() -> RegionMetadataRef {
    let mut meta = metadata().as_ref().clone();
    for id in 4..4 + WIDE_EXTRA_TAGS {
        meta.column_metadatas.push(ColumnMetadata {
            column_schema: ColumnSchema::new(
                format!("label_{id:03}"),
                ConcreteDataType::string_datatype(),
                true,
            ),
            semantic_type: SemanticType::Tag,
            column_id: id,
        });
        meta.primary_key.push(id);
    }
    Arc::new(RegionMetadataBuilder::from_existing(meta).build().unwrap())
}

/// Tags row `row` stores as `(column id, value)`. One id in 32 is absent from each
/// row, so every extra tag is still stored by another row of the block.
fn wide_row(row: usize) -> Vec<(u32, String)> {
    let mut tags = vec![(0, if row % 2 == 0 { "keep" } else { "drop" }.to_owned())];
    tags.extend(
        (4..4 + WIDE_EXTRA_TAGS)
            .filter(|id| !(id + 7 * row as u32).is_multiple_of(32))
            .map(|id| (id, format!("v{id:03}@{row}"))),
    );
    tags
}

fn wide_rows() -> Vec<Vec<(u32, String)>> {
    (0..4).map(wide_row).collect()
}

/// One sparse key per wide row, whose TSID is its row index plus one.
fn wide_keys(meta: &RegionMetadataRef, rows: &[Vec<(u32, String)>]) -> Vec<Vec<u8>> {
    use datatypes::value::ValueRef;
    use mito_codec::row_converter::SparsePrimaryKeyCodec;

    let codec = SparsePrimaryKeyCodec::new(meta);
    rows.iter()
        .enumerate()
        .map(|(row, tags)| {
            let mut key = Vec::new();
            codec.encode_internal(1, row as u64 + 1, &mut key).unwrap();
            codec
                .encode_to_vec(
                    tags.iter()
                        .map(|(id, value)| (*id, ValueRef::String(value))),
                    &mut key,
                )
                .unwrap();
            key
        })
        .collect()
}

/// Publishes the wide fixture as one series index with a single block.
async fn build_wide(
    format: &ColumnarSeriesFormat,
    store: &ObjectStore,
    meta: RegionMetadataRef,
    keys: &[Vec<u8>],
) -> FileHandle {
    let entry = entry();
    let mut writer = format.writer(meta, store.clone(), &entry).await.unwrap();
    writer.write(&batch(keys, false, 0)).await.unwrap();
    handle_of(entry, writer).await
}

/// Column id of a projected tag name.
fn tag_id(name: &str) -> u32 {
    match name {
        "tag_0" => 0,
        "tag_1" => 1,
        _ => name[6..].parse().unwrap(),
    }
}

/// One tag value of a projected column, expanding dictionary output.
fn tag_value<'a>(column: &'a ArrayRef, row: usize) -> Option<&'a str> {
    if matches!(column.data_type(), DataType::Dictionary(..)) {
        let dictionary = column
            .as_any()
            .downcast_ref::<DictionaryArray<UInt32Type>>()
            .unwrap();
        let keys = dictionary.keys();
        if keys.is_null(row) {
            return None;
        }
        let values = dictionary
            .values()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        return Some(values.value(keys.value(row) as usize));
    }
    let values = column.as_any().downcast_ref::<StringArray>().unwrap();
    (!values.is_null(row)).then(|| values.value(row))
}

/// Checks every cell of a wide read against `rows` and returns its row count.
fn check_wide_rows(
    batches: &[RecordBatch],
    rows: &[Vec<(u32, String)>],
    projection: &[&str],
) -> usize {
    let mut seen = 0;
    for batch in batches {
        assert_eq!(
            batch
                .schema()
                .fields()
                .iter()
                .map(|field| field.name().as_str())
                .collect::<Vec<_>>(),
            projection.to_vec()
        );
        let tsids = batch
            .column_by_name(TSID_COLUMN)
            .unwrap()
            .as_any()
            .downcast_ref::<UInt64Array>()
            .unwrap();
        for row in 0..batch.num_rows() {
            let tsid = tsids.value(row);
            let stored = &rows[tsid as usize - 1];
            for (name, column) in projection.iter().zip(batch.columns()) {
                match *name {
                    TABLE_ID_COLUMN => assert_eq!(
                        column
                            .as_any()
                            .downcast_ref::<UInt32Array>()
                            .unwrap()
                            .value(row),
                        1
                    ),
                    TSID_COLUMN => (),
                    _ => {
                        let expected = stored
                            .iter()
                            .find(|(id, _)| *id == tag_id(name))
                            .map(|(_, value)| value.as_str());
                        assert_eq!(tag_value(column, row), expected, "{name} at TSID {tsid}");
                    }
                }
            }
            seen += 1;
        }
    }
    seen
}

/// Name and payload range of every column the file's blocks store.
async fn stored_payload_ranges(
    store: &ObjectStore,
    handle: &FileHandle,
) -> Vec<(String, std::ops::Range<u64>)> {
    use super::metadata::Page;

    let catalog = manifest(store, handle).await;
    let trailer = catalog.final_trailer;
    let bytes = store.read(&part_path(handle, 0)).await.unwrap().to_bytes();
    let mut ranges = Vec::new();
    let mut pages = vec![(trailer.root.clone(), trailer.depth)];
    while let Some((reference, depth)) = pages.pop() {
        let page_bytes = reference
            .payload
            .unpack(
                &bytes
                    [reference.payload.offset as usize..reference.payload.end().unwrap() as usize],
            )
            .unwrap();
        let page = Page::decode(
            &page_bytes,
            &reference,
            depth,
            trailer.payload_end,
            &catalog.tags,
            catalog.time_bounds.is_some(),
        )
        .unwrap();
        match page {
            Page::Leaf(blocks) => ranges.extend(blocks.iter().flat_map(|block| {
                block.columns.iter().map(|column| {
                    (
                        column.name.to_string(),
                        column.payload.offset..column.payload.end().unwrap(),
                    )
                })
            })),
            Page::Internal(children) => {
                pages.extend(children.into_iter().map(|child| (child, depth - 1)));
            }
        }
    }
    ranges
}

/// A block that stores more than 64 tags is cached in fixed 64-column groups, so a
/// complete wide read warms every group, and shuffled partial projections, another
/// predicate and dictionary output reuse them without new payload reads.
#[tokio::test]
async fn wide_grouped_projection_serves_shuffled_partial_reads() {
    let meta = wide_metadata();
    let rows = wide_rows();
    let keys = wide_keys(&meta, &rows);
    let store = store();
    let format = ColumnarSeriesFormat {
        block_rows: rows.len(),
        ..Default::default()
    };
    let handle = build_wide(&format, &store, meta, &keys).await;
    let catalog = manifest(&store, &handle).await;
    let tags = catalog
        .tags
        .iter()
        .map(|tag| tag.name.to_string())
        .collect::<Vec<_>>();
    assert_eq!(tags.len(), WIDE_EXTRA_TAGS as usize + 2);
    assert_eq!(1, catalog.files.len());
    // No page cache: payload reads reach the object store, so the recorded reads show
    // what the grouped caches fetched. Decoded index entries stay cached.
    let strategy = CacheStrategy::EnableAll(Arc::new(
        CacheManager::builder()
            .sst_meta_cache_size(1024 * 1024)
            .index_result_cache_size(8 * 1024 * 1024)
            .build(),
    ));
    let (store, reads) = record_reads(store);
    let reader = super::reader::ColumnarReader::open_cached(
        store,
        handle.clone(),
        &region_dir(),
        strategy.narthex_cache(),
    )
    .await
    .unwrap();
    let complete = std::iter::once(TABLE_ID_COLUMN)
        .chain(std::iter::once(TSID_COLUMN))
        .chain(tags.iter().map(String::as_str))
        .collect::<Vec<_>>();
    reads.clear();
    let batches = reader
        .read(request(&complete))
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert_eq!(check_wide_rows(&batches, &rows, &complete), rows.len());
    // The complete read fetches its tags group by group, not once per tag: one read per
    // group plus the metadata pages and the TSID's own entry.
    let part = part_path(&handle, 0);
    let part_reads = reads
        .take()
        .into_iter()
        .filter(|(path, _)| *path == part)
        .count();
    let groups = tags.len().div_ceil(64);
    assert!(
        part_reads <= groups + 4,
        "a wide read of {} tags in {groups} groups issued {part_reads} part reads",
        tags.len()
    );
    // A cross-group subset with a tag no row stores and tags one row omits.
    let partial = [
        vec![
            "label_131",
            "tag_1",
            "label_032",
            TSID_COLUMN,
            TABLE_ID_COLUMN,
            "label_067",
        ],
        vec!["label_099", "label_025", TSID_COLUMN],
    ];
    for projection in partial {
        let batches = reader
            .read(request(&projection))
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(check_wide_rows(&batches, &rows, &projection), rows.len());
        assert!(
            reads.take().is_empty(),
            "{projection:?} read payloads again"
        );
    }
    // Another predicate selects rows from the same cached groups, including its filter column.
    let predicate = [TSID_COLUMN, "label_100", "label_131", TABLE_ID_COLUMN];
    let mut req = request(&predicate);
    req.filters
        .push(SimpleFilterEvaluator::new("tag_0".into(), "keep", Operator::Eq).unwrap());
    let batches = reader
        .read(req)
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert_eq!(check_wide_rows(&batches, &rows, &predicate), 2);
    assert!(reads.take().is_empty(), "the predicate read payloads again");
    // Switching the predicate reuses the filter column and the groups.
    let mut req = request(&predicate);
    req.filters
        .push(SimpleFilterEvaluator::new("tag_0".into(), "drop", Operator::Eq).unwrap());
    let batches = reader
        .read(req)
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert_eq!(check_wide_rows(&batches, &rows, &predicate), 2);
    assert!(
        reads.take().is_empty(),
        "the switched predicate read payloads again"
    );
    // Dictionary output comes from the same cached groups.
    let dictionary = [TSID_COLUMN, "tag_0", "label_129", "label_131"];
    let mut req = request(&dictionary);
    req.dictionary_labels = true;
    let batches = reader
        .read(req)
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    for batch in &batches {
        for (index, field) in batch.schema().fields().iter().enumerate() {
            if index == 0 {
                assert_eq!(field.data_type(), &DataType::UInt64);
            } else {
                assert!(
                    matches!(field.data_type(), DataType::Dictionary(..)),
                    "{} is not dictionary encoded",
                    field.name()
                );
            }
        }
    }
    assert_eq!(check_wide_rows(&batches, &rows, &dictionary), rows.len());
    assert!(
        reads.take().is_empty(),
        "the dictionary read payloads again"
    );
}

/// A partial projection that misses the column cache reads only its own columns: a
/// group the cache does not hold is not loaded, so an independent read keeps its
/// narrow footprint and a repeat is served by the columns it cached.
#[tokio::test]
async fn independent_partial_read_does_not_load_uncached_groups() {
    let meta = wide_metadata();
    let rows = wide_rows();
    let keys = wide_keys(&meta, &rows);
    let store = store();
    let format = ColumnarSeriesFormat {
        block_rows: rows.len(),
        ..Default::default()
    };
    let handle = build_wide(&format, &store, meta, &keys).await;
    // One block stores `tag_0` and every extra tag: 129 tags, so two full groups
    // and a single-tag tail group.
    let stored = stored_payload_ranges(&store, &handle).await;
    assert_eq!(
        stored
            .iter()
            .filter(|(name, _)| name.starts_with("label_"))
            .count(),
        WIDE_EXTRA_TAGS as usize
    );
    assert_eq!(stored.len(), 4 + WIDE_EXTRA_TAGS as usize + 1);
    assert!(stored.iter().all(|(name, _)| name != "tag_1"));
    let strategy = CacheStrategy::EnableAll(Arc::new(
        CacheManager::builder()
            .sst_meta_cache_size(1024 * 1024)
            .index_result_cache_size(8 * 1024 * 1024)
            .build(),
    ));
    let (store, reads) = record_reads(store);
    let reader = super::reader::ColumnarReader::open_cached(
        store,
        handle.clone(),
        &region_dir(),
        strategy.narthex_cache(),
    )
    .await
    .unwrap();
    // The first column of the second group and the one tag of the tail group.
    let partial = [TSID_COLUMN, "label_067", "label_131"];
    reads.clear();
    let batches = reader
        .read(request(&partial))
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert_eq!(check_wide_rows(&batches, &rows, &partial), rows.len());
    let part = part_path(&handle, 0);
    for (path, range) in reads.take() {
        if path != part {
            continue;
        }
        let start = range.offset();
        let end = start + range.size().unwrap();
        for (name, payload) in &stored {
            if partial.contains(&name.as_str()) {
                continue;
            }
            assert!(
                start >= payload.end || end <= payload.start,
                "a partial read {start}..{end} widened into {name}"
            );
        }
    }
    let batches = reader
        .read(request(&partial))
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert_eq!(check_wide_rows(&batches, &rows, &partial), rows.len());
    assert!(
        reads.take().is_empty(),
        "the repeated partial read fetched payloads again"
    );
}

/// Reads every series row as `(tsid, row count, tag_0)` in artifact order.
async fn read_rows(
    format: &ColumnarSeriesFormat,
    store: &ObjectStore,
    handle: FileHandle,
) -> Vec<(u64, u64, String)> {
    let batches = format
        .reader(store.clone(), handle)
        .await
        .unwrap()
        .read(request(&[TSID_COLUMN, ROW_COUNT_COLUMN, "tag_0"]))
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    let mut rows = Vec::new();
    for batch in &batches {
        let ids = batch
            .column(0)
            .as_any()
            .downcast_ref::<UInt64Array>()
            .unwrap();
        let counts = batch
            .column(1)
            .as_any()
            .downcast_ref::<UInt64Array>()
            .unwrap();
        let labels = batch
            .column(2)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        for row in 0..batch.num_rows() {
            rows.push((
                ids.value(row),
                counts.value(row),
                labels.value(row).to_owned(),
            ));
        }
    }
    rows
}

/// Publishes a writer that was created from the returned `entry`.
async fn handle_of(
    entry: FileMeta,
    writer: Box<dyn FormatWriter<Output = ColumnarWriterOutput>>,
) -> FileHandle {
    let artifact = writer.finish().await.unwrap();
    finished_file(entry, artifact)
}

/// Narthex assumes TSIDs are unique within a table. A collision is deliberately
/// indistinguishable from repeated rows, and the first label set wins.
#[tokio::test]
async fn equal_series_ids_aggregate_without_comparing_labels() {
    let store = store();
    let meta = metadata();
    let format = ColumnarSeriesFormat::default();
    let first = new_sparse_primary_key(&["host-020078", "z"], &meta, 1, 7);
    let partner = new_sparse_primary_key(&["host-029838", "z"], &meta, 1, 7);
    for dictionary in [false, true] {
        let entry = entry();
        let mut writer = format
            .writer(meta.clone(), store.clone(), &entry)
            .await
            .unwrap();
        for timestamp in [100, 200] {
            writer
                .write(&batch(
                    &[first.clone(), first.clone()],
                    dictionary,
                    timestamp,
                ))
                .await
                .unwrap();
        }
        // The partner restarts its timestamps and shares the tsid.
        for timestamp in [100, 200] {
            writer
                .write(&batch(
                    &[partner.clone(), partner.clone()],
                    dictionary,
                    timestamp,
                ))
                .await
                .unwrap();
        }
        let handle = handle_of(entry, writer).await;
        assert_eq!(
            read_rows(&format, &store, handle).await,
            vec![(7, 8, "host-020078".to_owned())]
        );
    }
}

/// Distinct identifiers keep every series, with or without a collision in the input.
#[tokio::test]
async fn distinct_identifiers_keep_every_series() {
    let store = store();
    let meta = metadata();
    let format = ColumnarSeriesFormat::default();
    let keys: Vec<_> = (0..16)
        .map(|tsid| new_sparse_primary_key(&["a", "x"], &meta, 1, tsid))
        .collect();
    for dictionary in [false, true] {
        let handle = build(&format, &store, &[batch(&keys, dictionary, 0)]).await;
        let rows = read_rows(&format, &store, handle).await;
        assert_eq!(rows.len(), keys.len());
        for (tsid, row) in rows.iter().enumerate() {
            assert_eq!(*row, (tsid as u64, 1, "a".to_owned()));
        }
    }
}

/// One exact series continuing across input batches, blocks, leaves and parts keeps
/// aggregating into a single row with its labels.
#[tokio::test]
async fn same_exact_series_continues_across_batches_leaves_and_parts() {
    let store = store();
    let meta = metadata();
    // One row per block, one descriptor per leaf, two leaves per root.
    let format = ColumnarSeriesFormat {
        block_rows: 1,
        page_bytes: 64,
        root_capacity: 2,
        compression: Compression::None,
        ..Default::default()
    };
    let anchor = new_sparse_primary_key(&["a", "x"], &meta, 1, 0);
    let rest: Vec<_> = (1..5)
        .map(|tsid| new_sparse_primary_key(&["a", "x"], &meta, 1, tsid))
        .collect();
    let entry = entry();
    let mut writer = format
        .writer(meta.clone(), store.clone(), &entry)
        .await
        .unwrap();
    for timestamp in [100, 200, 300] {
        writer
            .write(&batch(&[anchor.clone(), anchor.clone()], false, timestamp))
            .await
            .unwrap();
    }
    for (index, key) in rest.iter().enumerate() {
        writer
            .write(&batch(std::slice::from_ref(key), true, 100 + index as i64))
            .await
            .unwrap();
    }
    let artifact = writer.finish().await.unwrap();
    assert_eq!(artifact.num_series, 1 + rest.len() as u64);
    let handle = finished_file(entry, artifact);
    assert!(manifest(&store, &handle).await.files.len() > 1);
    let batches = format
        .reader(store.clone(), handle)
        .await
        .unwrap()
        .read(request(&[TSID_COLUMN, ROW_COUNT_COLUMN, "tag_0"]))
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    let mut rows = Vec::new();
    for batch in &batches {
        let ids = batch
            .column(0)
            .as_any()
            .downcast_ref::<UInt64Array>()
            .unwrap();
        let counts = batch
            .column(1)
            .as_any()
            .downcast_ref::<UInt64Array>()
            .unwrap();
        let labels = batch
            .column(2)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        for row in 0..batch.num_rows() {
            rows.push((
                ids.value(row),
                counts.value(row),
                labels.value(row).to_owned(),
            ));
        }
    }
    assert_eq!(
        rows[0],
        (0, 6, "a".to_owned()),
        "the anchor series aggregates across batches"
    );
    assert_eq!(rows.len(), 5);
    for (index, row) in rows[1..].iter().enumerate() {
        assert_eq!(*row, ((index + 1) as u64, 1, "a".to_owned()));
    }
}

/// Regressions in sparse-key order are refused instead of opening a second row for
/// a series that was already emitted.
#[tokio::test]
async fn out_of_order_series_are_refused() {
    let store = store();
    let meta = metadata();
    let format = ColumnarSeriesFormat::default();
    let first = new_sparse_primary_key(&["a", "x"], &meta, 1, 1);
    let second = new_sparse_primary_key(&["a", "x"], &meta, 1, 2);
    let mut writer = format
        .writer(meta.clone(), store.clone(), &entry())
        .await
        .unwrap();
    writer
        .write(&batch(&[first.clone(), second], false, 0))
        .await
        .unwrap();
    let error = writer
        .write(&batch(&[first], false, 1))
        .await
        .unwrap_err()
        .to_string();
    assert!(error.contains("not sorted by primary key"), "{error}");
    writer.abort().await.unwrap();
}

#[tokio::test]
async fn inconsistent_object_sizes_are_rejected() {
    let store = store();
    let meta = metadata();
    let format = ColumnarSeriesFormat::default();
    let handle = build(
        &format,
        &store,
        &[batch(
            &[new_sparse_primary_key(&["a", "x"], &meta, 1, 1)],
            false,
            0,
        )],
    )
    .await;
    for case in 0..4 {
        let mut file = handle.meta_ref().clone();
        let index = index_meta(&mut file);
        match case {
            0 => index.parts.push(index.parts[0].clone()),
            1 => index.parts[0].file_size += 1,
            2 => index.catalog_tail_size = u64::MAX,
            3 => file.file_size += 1,
            _ => unreachable!(),
        }
        let invalid = FileHandle::new(file, new_noop_file_purger());
        assert!(
            format.reader(store.clone(), invalid).await.is_err(),
            "case {case}"
        );
    }
}

#[tokio::test]
async fn truncated_objects_are_rejected() {
    let store = store();
    let meta = metadata();
    let format = ColumnarSeriesFormat::default();
    let handle = build(
        &format,
        &store,
        &[batch(
            &[new_sparse_primary_key(&["a", "x"], &meta, 1, 1)],
            false,
            0,
        )],
    )
    .await;
    let objects = handle.meta_ref().narthex_objects(&region_dir()).unwrap();
    let (path, _) = &objects[0];
    let bytes = store.read(path).await.unwrap().to_bytes();
    store
        .write(path, bytes.slice(..bytes.len() - 1))
        .await
        .unwrap();
    assert!(format.reader(store, handle).await.is_err());
}

#[tokio::test]
async fn empty_nullable_and_block_row_options() {
    use datatypes::value::ValueRef;
    use mito_codec::row_converter::PrimaryKeyCodec;
    use mito_codec::row_converter::SparsePrimaryKeyCodec;
    use store_api::storage::consts::ReservedColumnId;
    let meta = metadata();
    let store = store();
    let format = ColumnarSeriesFormat::default();
    let empty = build(&format, &store, &[]).await;
    let catalog = manifest(&store, &empty).await;
    assert_eq!(catalog.files.len(), 1);
    assert_eq!(catalog.files[0].num_series, 0);
    assert_eq!(catalog.final_trailer.depth, 0);
    assert_eq!(
        empty
            .meta_ref()
            .narthex_objects(&region_dir())
            .unwrap()
            .len(),
        1
    );
    assert!(
        format
            .reader(store.clone(), empty)
            .await
            .unwrap()
            .read(request(&[]))
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap()
            .is_empty()
    );
    let codec = SparsePrimaryKeyCodec::new(&meta);
    let mut key = Vec::new();
    codec
        .encode_value_refs(
            &[
                (ReservedColumnId::table_id(), ValueRef::UInt32(1)),
                (ReservedColumnId::tsid(), ValueRef::UInt64(1)),
                (0, ValueRef::String("")),
            ],
            &mut key,
        )
        .unwrap();
    let handle = build(&format, &store, &[batch(&[key], false, 0)]).await;
    let reader = format.reader(store.clone(), handle).await.unwrap();
    let batches = reader
        .read(request(&["tag_0", "tag_1"]))
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert_eq!(batches[0].column(0).null_count(), 0);
    assert_eq!(batches[0].column(1).null_count(), 1);
    let mut req = request(&[]);
    req.filters
        .push(SimpleFilterEvaluator::new("tag_1".into(), "", Operator::Eq).unwrap());
    assert!(
        reader
            .read(req)
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap()
            .is_empty()
    );
    for block_rows in [1, 16384] {
        let format = ColumnarSeriesFormat {
            block_rows,
            compression: Compression::None,
            ..Default::default()
        };
        let n = if block_rows == 1 { 3 } else { 16385 };
        let keys: Vec<_> = (0..n)
            .map(|tsid| new_sparse_primary_key(&["a", "x"], &meta, 1, tsid))
            .collect();
        let handle = build(&format, &store, &[batch(&keys, false, 0)]).await;
        let batches = format
            .reader(store.clone(), handle)
            .await
            .unwrap()
            .read(request(&[TSID_COLUMN]))
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(
            batches.iter().map(|b| b.num_rows()).sum::<usize>(),
            n as usize
        );
        assert_eq!(batches[0].num_rows(), block_rows);
    }
}

#[tokio::test]
async fn two_levels_rollover_and_corrupt_framing() {
    let store = store();
    let meta = metadata();
    // One descriptor per leaf and two leaves per root force rollover before depth 3.
    let format = ColumnarSeriesFormat {
        block_rows: 1,
        page_bytes: 64,
        root_capacity: 2,
        compression: Compression::None,
        ..Default::default()
    };
    let keys: Vec<_> = (0..5)
        .map(|tsid| new_sparse_primary_key(&["a", "x"], &meta, 1, tsid))
        .collect();
    let handle = build(&format, &store, &[batch(&keys, false, 0)]).await;
    let manifest = manifest(&store, &handle).await;
    assert_eq!(manifest.files.len(), 3);
    assert_eq!(
        handle
            .meta_ref()
            .narthex_objects(&region_dir())
            .unwrap()
            .len(),
        3
    );
    for part in &manifest.files {
        let bytes = store
            .read(&part_path(&handle, part.part_id))
            .await
            .unwrap()
            .to_bytes();
        let trailer = Trailer::decode(
            &bytes[bytes.len() - super::metadata::TRAILER_SIZE as usize..],
            bytes.len() as u64,
        )
        .unwrap();
        assert_eq!(&bytes[..12], b"GTSERIES\x02\0\0\0");
        assert!(bytes.ends_with(b"NXSERIES"));
        assert_eq!(trailer.generation, handle.meta_ref().file_id);
        assert_eq!(trailer.part_id, part.part_id);
        assert_eq!(trailer.metadata_size > 0, part.part_id == 2);
        assert_eq!(trailer.depth, if part.part_id == 2 { 1 } else { 2 });
        for depth in [0u32, 3] {
            let mut tail = bytes[bytes.len() - super::metadata::TRAILER_SIZE as usize..].to_vec();
            tail[68..72].copy_from_slice(&depth.to_le_bytes());
            assert!(Trailer::decode(&tail, bytes.len() as u64).is_err());
        }
        for length in 0..super::metadata::TRAILER_SIZE as usize {
            assert!(Trailer::decode(&bytes[bytes.len() - length..], bytes.len() as u64).is_err());
        }
    }
    let reader = format.reader(store.clone(), handle.clone()).await.unwrap();
    assert_eq!(
        reader
            .read(request(&[TSID_COLUMN]))
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap()
            .len(),
        5
    );
    let path = part_path(&handle, 0);
    let mut bytes = store.read(&path).await.unwrap().to_vec();
    // Overflow the first integer varint. Unrequested payloads are skipped.
    bytes[16] = 0xff;
    store.write(&path, bytes).await.unwrap();
    assert!(
        reader
            .read(request(&[TSID_COLUMN]))
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .is_err()
    );
    // Corrupt unrequested integer bytes do not cause unrelated projected columns to decode.
    assert!(
        reader
            .read(request(&["tag_0"]))
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .is_ok()
    );
}

#[tokio::test]
async fn explicit_abort_drop_and_failed_finish_cleanup() {
    let store = store();
    let meta = metadata();
    let format = ColumnarSeriesFormat {
        block_rows: 1,
        part_bytes: 1,
        ..Default::default()
    };
    let keys: Vec<_> = (0..3)
        .map(|tsid| new_sparse_primary_key(&["a", "x"], &meta, 1, tsid))
        .collect();
    for drop_writer in [false, true] {
        let entry = entry();
        let prefix = crate::sst::location::narthex_series_index_dir(&region_dir(), entry.file_id);
        let mut writer = format
            .writer(meta.clone(), store.clone(), &entry)
            .await
            .unwrap();
        writer.write(&batch(&keys, false, 0)).await.unwrap();
        assert!(
            store
                .exists(&format!("{prefix}part-0.series"))
                .await
                .unwrap()
        );
        if drop_writer {
            drop(writer);
        } else {
            writer.abort().await.unwrap();
        }
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if store
                    .list_with(&prefix)
                    .recursive(true)
                    .await
                    .unwrap()
                    .iter()
                    .all(|e| e.metadata().is_dir())
                {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
    }
    let entry = entry();
    let prefix = crate::sst::location::narthex_series_index_dir(&region_dir(), entry.file_id);
    let mut writer = format.writer(meta, store.clone(), &entry).await.unwrap();
    writer.write(&batch(&keys, false, 0)).await.unwrap();
    assert!(writer.write(&batch(&keys, false, 0)).await.is_err());
    assert!(writer.finish().await.is_err());
    assert!(
        store
            .list_with(&prefix)
            .recursive(true)
            .await
            .unwrap()
            .iter()
            .all(|e| e.metadata().is_dir())
    );
}

#[tokio::test]
async fn selective_io_and_pinned_stream_retirement() {
    let store = store();
    let meta = metadata();
    let format = ColumnarSeriesFormat {
        page_bytes: 64,
        ..Default::default()
    };
    let a = new_sparse_primary_key(&["a", "x"], &meta, 7, 10);
    let b = new_sparse_primary_key(&["", "x"], &meta, 7, 11);
    let c = new_sparse_primary_key(&["é", "x"], &meta, 9, 5);
    let built = build(
        &format,
        &store,
        &[batch(&[a.clone(), a, b.clone(), b.clone(), b, c], false, 0)],
    )
    .await;
    let handle = built;
    let (store, reads) = record_reads(store);
    let reader = format.reader(store.clone(), handle.clone()).await.unwrap();
    assert_eq!(reads.take().len(), 2, "one header read and one tail read");
    let all = reader
        .read(request(&[
            TABLE_ID_COLUMN,
            TSID_COLUMN,
            ROW_COUNT_COLUMN,
            "tag_0",
            "tag_1",
        ]))
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert_eq!(all.len(), 2);
    assert_eq!(
        all[0]
            .column(1)
            .as_any()
            .downcast_ref::<UInt64Array>()
            .unwrap()
            .values(),
        &[10, 11]
    );
    assert_eq!(
        all[0]
            .column(2)
            .as_any()
            .downcast_ref::<UInt64Array>()
            .unwrap()
            .values(),
        &[2, 3]
    );
    assert_eq!(
        all[0]
            .column(3)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap(),
        &StringArray::from(vec![Some("a"), Some("")])
    );
    assert_eq!(
        all[1]
            .column(3)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .value(0),
        "é"
    );
    assert_eq!(all[0].column(4).null_count(), 0);
    let strategy = crate::cache::CacheStrategy::EnableAll(Arc::new(
        crate::cache::CacheManager::builder()
            .page_cache_size(1024 * 1024)
            .sst_meta_cache_size(1024 * 1024)
            .build(),
    ));
    for warm in [false, true] {
        reads.clear();
        let cached = super::reader::ColumnarReader::open_cached(
            store.clone(),
            handle.clone(),
            &region_dir(),
            strategy.narthex_cache(),
        )
        .await
        .unwrap();
        let batches = cached
            .read(request(&["tag_0"]))
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(batches.len(), all.len());
        assert_eq!(reads.take().is_empty(), warm);
    }
    reads.clear();
    let mut req = request(&["tag_0"]);
    req.table_ids = TableIdSelection::Singleton(9);
    let stream = reader.read(req).unwrap();

    drop(handle);
    drop(reader);

    let result = stream.try_collect::<Vec<_>>().await.unwrap();
    assert_eq!(result.len(), 1);

    // The open validated the final trailer. Fetch the root, one leaf, and one tag payload.
    let reads = reads.take();
    assert_eq!(
        reads.iter().filter(|(p, _)| p.ends_with(".series")).count(),
        3
    );
}

async fn table_tag_rows(
    reader: &dyn FormatReader,
    request: SeriesReadRequest,
) -> Vec<(u32, String)> {
    let batches = reader
        .read(request)
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    let mut rows = Vec::new();
    for batch in batches {
        let table = batch
            .column_by_name(TABLE_ID_COLUMN)
            .unwrap()
            .as_any()
            .downcast_ref::<UInt32Array>()
            .unwrap();
        let tag = batch
            .column_by_name("tag_0")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        rows.extend((0..batch.num_rows()).map(|row| (table.value(row), tag.value(row).to_owned())));
    }
    rows
}

#[tokio::test]
async fn table_id_in_list_prunes_unrelated_blocks_and_keeps_output() {
    use super::metadata::Page;

    let store = store();
    let meta = metadata();
    let format = ColumnarSeriesFormat {
        block_rows: 1,
        page_bytes: 64,
        ..Default::default()
    };
    let keys = [
        new_sparse_primary_key(&["a", "x"], &meta, 7, 1),
        new_sparse_primary_key(&["b", "x"], &meta, 9, 1),
        new_sparse_primary_key(&["c", "x"], &meta, 11, 1),
    ];
    let handle = build(&format, &store, &[batch(&keys, false, 0)]).await;
    let manifest = manifest(&store, &handle).await;
    assert_eq!(1, manifest.files.len());
    let path = part_path(&handle, 0);
    let bytes = store.read(&path).await.unwrap().to_bytes();
    let trailer = Trailer::decode(
        &bytes[bytes.len() - super::metadata::TRAILER_SIZE as usize..],
        bytes.len() as u64,
    )
    .unwrap();
    let root_bytes = trailer
        .root
        .payload
        .unpack(
            &bytes[trailer.root.payload.offset as usize..trailer.catalog_start().unwrap() as usize],
        )
        .unwrap();
    let Page::Internal(children) = Page::decode(
        &root_bytes,
        &trailer.root,
        trailer.depth,
        trailer.payload_end,
        &manifest.tags,
        manifest.time_bounds.is_some(),
    )
    .unwrap() else {
        panic!("expected internal series root");
    };
    assert_eq!(3, children.len());
    let foreign = children
        .iter()
        .find(|child| child.first.table_id == 9)
        .unwrap();
    assert_eq!(9, foreign.last.table_id);
    let foreign_page = Page::decode(
        &foreign
            .payload
            .unpack(
                &bytes[foreign.payload.offset as usize..foreign.payload.end().unwrap() as usize],
            )
            .unwrap(),
        foreign,
        1,
        trailer.payload_end,
        &manifest.tags,
        manifest.time_bounds.is_some(),
    )
    .unwrap();
    let Page::Leaf(blocks) = foreign_page else {
        panic!("expected leaf series page");
    };
    let mut foreign_ranges = vec![(foreign.payload.offset, foreign.payload.end().unwrap())];
    for block in &blocks {
        assert_eq!(9, block.table_id);
        foreign_ranges.extend(
            block
                .columns
                .iter()
                .map(|column| (column.payload.offset, column.payload.end().unwrap())),
        );
    }

    let reader = format.reader(store.clone(), handle.clone()).await.unwrap();
    let all = table_tag_rows(reader.as_ref(), request(&[TABLE_ID_COLUMN, "tag_0"])).await;
    assert_eq!(3, all.len());
    let expected: Vec<_> = all
        .into_iter()
        .filter(|(table_id, _)| *table_id == 7 || *table_id == 11)
        .collect();

    let (store, reads) = record_reads(store);
    let reader = super::reader::ColumnarReader::open(store, handle, &region_dir())
        .await
        .unwrap();
    reads.clear();
    let mut restricted = request(&[TABLE_ID_COLUMN, "tag_0"]);
    restricted.table_ids = TableIdSelection::only([11, 7]);
    let actual = table_tag_rows(&reader, restricted).await;
    assert_eq!(expected, actual);
    let reads = reads.take();
    assert!(
        reads.iter().any(|(read_path, _)| read_path == &path),
        "expected reads from the series part"
    );
    for (read_path, range) in reads.iter() {
        if read_path != &path {
            continue;
        }
        let start = range.offset();
        let end = start + range.size().unwrap();
        for &(first, last) in &foreign_ranges {
            assert!(
                !(start < last && end > first),
                "read {start}..{end} overlapped unrelated table 9 range {first}..{last}"
            );
        }
    }
}

struct FailedOutput {
    inner: object_store::layers::mock::oio::Writer,
    fail_write: bool,
}
impl object_store::layers::mock::Write for FailedOutput {
    async fn write(&mut self, buffer: object_store::Buffer) -> object_store::Result<()> {
        if self.fail_write {
            return Err(object_store::Error::new(
                object_store::ErrorKind::Unexpected,
                "injected series write failure",
            ));
        }
        self.inner.write(buffer).await
    }
    async fn close(&mut self) -> object_store::Result<object_store::layers::mock::Metadata> {
        Err(object_store::Error::new(
            object_store::ErrorKind::Unexpected,
            "injected series close failure",
        ))
    }
    async fn abort(&mut self) -> object_store::Result<()> {
        self.inner.abort().await
    }
}

#[tokio::test]
async fn opendal_write_and_close_failures() {
    use object_store::layers::mock::MockLayerBuilder;
    let meta = metadata();
    let keys: Vec<_> = (0..3)
        .map(|tsid| new_sparse_primary_key(&["a", "x"], &meta, 1, tsid))
        .collect();
    for (final_only, fail_write) in [(false, true), (false, false), (true, false)] {
        let store = store();
        let layer = MockLayerBuilder::default()
            .writer_factory(Arc::new(move |path, _, inner| {
                if !final_only || path.ends_with("part-2.series") {
                    Box::new(FailedOutput { inner, fail_write })
                } else {
                    inner
                }
            }))
            .build()
            .unwrap();
        let entry = entry();
        let prefix = crate::sst::location::narthex_series_index_dir(&region_dir(), entry.file_id);
        let format = ColumnarSeriesFormat {
            block_rows: 1,
            part_bytes: 1,
            ..Default::default()
        };
        let mut writer = format
            .writer(meta.clone(), store.clone().layer(layer), &entry)
            .await
            .unwrap();
        let _ = writer.write(&batch(&keys, false, 0)).await;
        assert!(writer.finish().await.is_err());
        assert!(
            store
                .list_with(&prefix)
                .recursive(true)
                .await
                .unwrap()
                .iter()
                .all(|e| e.metadata().is_dir())
        );
    }
}

#[tokio::test]
async fn filesystem_drop_cleans_only_owned_atomic_output() {
    let directory = common_test_util::temp_dir::create_temp_dir("columnar-files");
    let root = directory.path().to_str().unwrap();
    let temporary = directory.path().join("tmp");
    let store = ObjectStore::new(
        object_store::services::Fs::default()
            .root(root)
            .atomic_write_dir(temporary.to_str().unwrap()),
    )
    .unwrap();
    let meta = metadata();
    // Exceed OpenDAL's 8 MiB buffer so both physical temporary files exist.
    let label = "x".repeat(16 * 1024);
    let keys: Vec<_> = (0..1025)
        .map(|tsid| new_sparse_primary_key(&[&format!("{tsid:04}{label}"), "x"], &meta, 1, tsid))
        .collect();
    let format = ColumnarSeriesFormat {
        block_rows: 1024,
        compression: Compression::None,
        ..Default::default()
    };
    let mut first = format
        .writer(meta.clone(), store.clone(), &entry())
        .await
        .unwrap();
    let second_file = entry();
    let mut second = format
        .writer(meta, store.clone(), &second_file)
        .await
        .unwrap();
    first.write(&batch(&keys, false, 0)).await.unwrap();
    second.write(&batch(&keys, false, 0)).await.unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if std::fs::read_dir(&temporary).unwrap().count() == 2 {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    drop(first);
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if std::fs::read_dir(&temporary).unwrap().count() == 1 {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let handle = finished_file(second_file, second.finish().await.unwrap());
    for (path, _) in handle.meta_ref().narthex_objects(&region_dir()).unwrap() {
        assert!(store.exists(&path).await.unwrap());
    }
    assert_eq!(std::fs::read_dir(&temporary).unwrap().count(), 0);
}

#[tokio::test]
async fn unknown_column_codec_can_only_be_skipped() {
    let store = store();
    let meta = metadata();
    let format = ColumnarSeriesFormat {
        compression: Compression::None,
        ..Default::default()
    };
    let handle = build(
        &format,
        &store,
        &[batch(
            &[new_sparse_primary_key(&["a", "x"], &meta, 1, 1)],
            false,
            0,
        )],
    )
    .await;
    let path = part_path(&handle, 0);
    let mut bytes = store.read(&path).await.unwrap().to_vec();
    let trailer_start = bytes.len() - super::metadata::TRAILER_SIZE as usize;
    let trailer = Trailer::decode(&bytes[trailer_start..], bytes.len() as u64).unwrap();
    assert_eq!(trailer.depth, 1);
    // Leaf prefix + block prefix + encoding offset in PayloadReference.
    let encoding = trailer.root.payload.offset as usize + 12 + 28 + 16;
    bytes[encoding..encoding + 2].copy_from_slice(&99u16.to_le_bytes());
    store.write(&path, bytes).await.unwrap();
    let reader = format.reader(store, handle).await.unwrap();
    assert!(
        reader
            .read(request(&["tag_0"]))
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .is_ok()
    );
    let error = reader
        .read(request(&[TSID_COLUMN]))
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap_err();
    assert!(error.to_string().contains("encoding 99"), "{error}");
}

#[tokio::test]
async fn malformed_catalog_and_key_encoding_independence() {
    let store = store();
    let meta = metadata();
    let format = ColumnarSeriesFormat::default();
    let keys = vec![new_sparse_primary_key(&["a", "x"], &meta, 1, 1)];
    let first = build(&format, &store, &[batch(&keys, false, -999)]).await;
    let second = build(&format, &store, &[batch(&keys, true, -999)]).await;
    let manifest = manifest(&store, &first).await;
    let trailer = manifest.final_trailer;
    let path = part_path(&first, 0);
    let first_bytes = store.read(&path).await.unwrap().to_vec();
    let second_bytes = store.read(&part_path(&second, 0)).await.unwrap().to_vec();
    let trailer_start = first_bytes.len() - metadata::TRAILER_SIZE as usize;
    assert_eq!(
        &first_bytes[..trailer_start],
        &second_bytes[..trailer_start]
    );
    let mapping_start = trailer.catalog_start().unwrap() as usize;
    let json_start = mapping_start + trailer.mapping_size as usize;
    let actual: serde_json::Value =
        serde_json::from_slice(&first_bytes[json_start..trailer_start]).unwrap();
    let expected: serde_json::Value = serde_json::from_str(include_str!(
        "../../../../../tests/compatibility/manifest/narthex/series-catalog.json"
    ))
    .unwrap();
    assert_eq!(actual, expected);
    for (case, offset, replacement) in [
        ("malformed descriptor", json_start, b'['),
        ("empty mapping page", mapping_start, 0),
        (
            "wrong file UUID",
            trailer_start + 48,
            first_bytes[trailer_start + 48] ^ 1,
        ),
        ("descriptor outside tail", trailer_start + 111, 0xff),
    ] {
        let mut bytes = first_bytes.clone();
        bytes[offset] = replacement;
        store.write(&path, bytes).await.unwrap();
        assert!(
            format.reader(store.clone(), first.clone()).await.is_err(),
            "{case}"
        );
    }

    let mut descriptor: serde_json::Value =
        serde_json::from_slice(&first_bytes[json_start..trailer_start]).unwrap();
    descriptor["future_field"] = serde_json::json!("a".repeat(super::catalog::IO_CHUNK as usize));
    let descriptor = serde_json::to_vec(&descriptor).unwrap();
    let extension = [7; 13];
    let growth = (descriptor.len() + extension.len()) as u64 - trailer.metadata_size;
    let trailer = Trailer {
        metadata_size: descriptor.len() as u64,
        extension_size: extension.len() as u64,
        file_length: trailer.file_length + growth,
        ..trailer
    };
    let mut bytes = first_bytes[..json_start].to_vec();
    bytes.extend(descriptor);
    bytes.extend(extension);
    bytes.extend(trailer.encode());
    store.write(&path, bytes).await.unwrap();
    let mut file = first.meta_ref().clone();
    file.file_size += growth;
    let index = index_meta(&mut file);
    index.parts[0].file_size += growth;
    index.catalog_tail_size += growth;
    let handle = FileHandle::new(file, new_noop_file_purger());
    assert!(format.reader(store.clone(), handle).await.is_ok());
    let mut file = second.meta_ref().clone();
    index_meta(&mut file)
        .parts
        .push(NarthexPartMeta { file_size: 0 });
    let handle = FileHandle::new(file, new_noop_file_purger());
    assert!(format.reader(store, handle).await.is_err());
}

struct PausedClose {
    inner: object_store::layers::mock::oio::Writer,
    closing: Arc<tokio::sync::Notify>,
}
impl object_store::layers::mock::Write for PausedClose {
    async fn write(&mut self, buffer: object_store::Buffer) -> object_store::Result<()> {
        self.inner.write(buffer).await
    }
    async fn close(&mut self) -> object_store::Result<object_store::layers::mock::Metadata> {
        self.closing.notify_one();
        futures::future::pending().await
    }
    async fn abort(&mut self) -> object_store::Result<()> {
        self.inner.abort().await
    }
}
#[tokio::test]
async fn cancelled_finish_aborts_live_writer() {
    use object_store::layers::mock::MockLayerBuilder;
    let store = store();
    let meta = metadata();
    let entry = entry();
    let prefix = crate::sst::location::narthex_series_index_dir(&region_dir(), entry.file_id);
    let closing = Arc::new(tokio::sync::Notify::new());
    let observed = closing.clone();
    let layer = MockLayerBuilder::default()
        .writer_factory(Arc::new(move |_, _, inner| {
            Box::new(PausedClose {
                inner,
                closing: observed.clone(),
            })
        }))
        .build()
        .unwrap();
    let format = ColumnarSeriesFormat::default();
    let mut writer = format
        .writer(meta.clone(), store.clone().layer(layer), &entry)
        .await
        .unwrap();
    writer
        .write(&batch(
            &[new_sparse_primary_key(&["a", "x"], &meta, 1, 1)],
            false,
            0,
        ))
        .await
        .unwrap();
    let task = tokio::spawn(async move { writer.finish().await });
    tokio::time::timeout(Duration::from_secs(5), closing.notified())
        .await
        .unwrap();
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if store
                .list_with(&prefix)
                .recursive(true)
                .await
                .unwrap()
                .iter()
                .all(|e| e.metadata().is_dir())
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn opendal_reads_sparse_part_beyond_four_gib() {
    use super::metadata::Page;
    use std::io::{Seek, SeekFrom, Write};
    let directory = common_test_util::temp_dir::create_temp_dir("columnar-files");
    let store = ObjectStore::new(
        object_store::services::Fs::default().root(directory.path().to_str().unwrap()),
    )
    .unwrap();
    let meta = metadata();
    let format = ColumnarSeriesFormat {
        compression: Compression::None,
        ..Default::default()
    };
    let handle = build(
        &format,
        &store,
        &[batch(
            &[new_sparse_primary_key(&["a", "x"], &meta, 1, 1)],
            false,
            0,
        )],
    )
    .await;
    let manifest = manifest(&store, &handle).await;
    let path = part_path(&handle, 0);
    let bytes = store.read(&path).await.unwrap().to_bytes();
    let mut trailer = Trailer::decode(
        &bytes[bytes.len() - super::metadata::TRAILER_SIZE as usize..],
        bytes.len() as u64,
    )
    .unwrap();
    let root_bytes = trailer
        .root
        .payload
        .unpack(
            &bytes[trailer.root.payload.offset as usize..trailer.catalog_start().unwrap() as usize],
        )
        .unwrap();
    let Page::Leaf(mut blocks) = Page::decode(
        &root_bytes,
        &trailer.root,
        1,
        trailer.payload_end,
        &manifest.tags,
        true,
    )
    .unwrap() else {
        panic!("expected leaf");
    };
    let shift = 1u64 << 32;
    for block in &mut blocks {
        for column in &mut block.columns {
            column.payload.offset += shift;
        }
    }
    let leaf = Page::Leaf(blocks).encode();
    let catalog_start = trailer.catalog_start().unwrap() as usize;
    trailer.root.payload.offset += shift;
    let old_payload_end = trailer.payload_end as usize;
    trailer.payload_end += shift;
    trailer.file_length += shift;
    // A sparse hole uses no 4 GiB allocation. All reads below go through OpenDAL.
    let mut file = std::fs::File::create(directory.path().join(&path)).unwrap();
    file.write_all(&bytes[..16]).unwrap();
    file.seek(SeekFrom::Start(shift + 16)).unwrap();
    file.write_all(&bytes[16..old_payload_end]).unwrap();
    file.write_all(&leaf).unwrap();
    file.write_all(&bytes[catalog_start..bytes.len() - super::metadata::TRAILER_SIZE as usize])
        .unwrap();
    file.write_all(&trailer.encode()).unwrap();
    drop(file);
    let mut file = handle.meta_ref().clone();
    file.file_size += shift;
    index_meta(&mut file).parts[0].file_size += shift;
    let handle = FileHandle::new(file, new_noop_file_purger());
    let batches = format
        .reader(store, handle)
        .await
        .unwrap()
        .read(request(&[TSID_COLUMN, "tag_0"]))
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert_eq!(
        batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<UInt64Array>()
            .unwrap()
            .value(0),
        1
    );
    assert_eq!(
        batches[0]
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .value(0),
        "a"
    );
}

/// Holds reads of `gated` offsets until the gate opens.
struct GatedRead {
    inner: object_store::layers::mock::oio::Reader,
    gated: std::ops::Range<u64>,
    waiting: Arc<tokio::sync::Notify>,
    gate: Arc<tokio::sync::Semaphore>,
}
impl GatedRead {
    async fn wait(&self, range: object_store::layers::mock::BytesRange) {
        if self.gated.contains(&range.offset()) {
            self.waiting.notify_one();
            drop(self.gate.acquire().await.unwrap());
        }
    }
}
impl object_store::layers::mock::Read for GatedRead {
    async fn open(
        &self,
        range: object_store::layers::mock::BytesRange,
    ) -> object_store::Result<(
        object_store::layers::mock::RpRead,
        Box<dyn object_store::layers::mock::oio::ReadStreamDyn>,
    )> {
        self.wait(range).await;
        self.inner.open(range).await
    }
    async fn read(
        &self,
        range: object_store::layers::mock::BytesRange,
    ) -> object_store::Result<(object_store::layers::mock::RpRead, object_store::Buffer)> {
        self.wait(range).await;
        self.inner.read(range).await
    }
}

/// Blocks loaded ahead hold cache initializers, so they must finish without their stream.
#[tokio::test]
async fn paused_stream_does_not_stall_other_readers() {
    use object_store::layers::mock::MockLayerBuilder;

    let store = store();
    let meta = metadata();
    let keys = (0..4)
        .map(|tsid| new_sparse_primary_key(&["a", "x"], &meta, 1, tsid))
        .collect::<Vec<_>>();
    let format = ColumnarSeriesFormat {
        block_rows: 1,
        ..Default::default()
    };
    let handle = build(&format, &store, &[batch(&keys, false, 0)]).await;
    let catalog = manifest(&store, &handle).await;
    let bytes = store.read(&part_path(&handle, 0)).await.unwrap().to_bytes();
    let trailer = Trailer::decode(
        &bytes[bytes.len() - metadata::TRAILER_SIZE as usize..],
        bytes.len() as u64,
    )
    .unwrap();
    let root = &trailer.root.payload;
    let page = metadata::Page::decode(
        &root
            .unpack(&bytes[root.offset as usize..root.end().unwrap() as usize])
            .unwrap(),
        &trailer.root,
        1,
        trailer.payload_end,
        &catalog.tags,
        true,
    )
    .unwrap();
    let second_block = page.blocks().unwrap()[1]
        .columns
        .iter()
        .map(|column| column.payload.offset)
        .min()
        .unwrap();

    let waiting = Arc::new(tokio::sync::Notify::new());
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    let layer = MockLayerBuilder::default()
        .reader_factory({
            let (waiting, gate) = (waiting.clone(), gate.clone());
            let gated = second_block..trailer.payload_end;
            Arc::new(move |_, _, inner| {
                Box::new(GatedRead {
                    inner,
                    gated: gated.clone(),
                    waiting: waiting.clone(),
                    gate: gate.clone(),
                })
            })
        })
        .build()
        .unwrap();
    let strategy = CacheStrategy::EnableAll(Arc::new(
        CacheManager::builder()
            .index_result_cache_size(1024 * 1024)
            .build(),
    ));
    let reader = super::reader::ColumnarReader::open_cached(
        store.layer(layer),
        handle,
        &region_dir(),
        strategy.narthex_cache(),
    )
    .await
    .unwrap();
    // Without a permit, only the block in use is read.
    let budget = &super::reader::READ_AHEAD_PERMITS;
    let permits = budget
        .acquire_many(budget.available_permits() as u32)
        .await
        .unwrap();
    let mut limited = reader.read(request(&[TSID_COLUMN])).unwrap();
    assert_eq!(1, limited.try_next().await.unwrap().unwrap().num_rows());
    tokio::time::timeout(Duration::from_millis(100), waiting.notified())
        .await
        .expect_err("a block must not be read ahead without a permit");
    drop((limited, permits));

    let mut paused = reader.read(request(&[TSID_COLUMN])).unwrap();
    assert_eq!(1, paused.try_next().await.unwrap().unwrap().num_rows());
    tokio::time::timeout(Duration::from_secs(5), waiting.notified())
        .await
        .expect("the next block must be read ahead");
    gate.add_permits(1);

    let batches = tokio::time::timeout(
        Duration::from_secs(5),
        reader
            .read(request(&[TSID_COLUMN]))
            .unwrap()
            .try_collect::<Vec<_>>(),
    )
    .await
    .expect("a paused stream must not block another reader")
    .unwrap();
    assert_eq!(4, batches.iter().map(RecordBatch::num_rows).sum::<usize>());
}

#[tokio::test]
async fn repeated_tag_projection_counts_each_copy_toward_batch_size() {
    let store = store();
    let meta = metadata();
    let format = ColumnarSeriesFormat {
        block_rows: 5000,
        ..Default::default()
    };
    let label = "x".repeat(1024);
    let keys: Vec<_> = (0..5000)
        .map(|tsid| new_sparse_primary_key(&[&label, ""], &meta, 1, tsid))
        .collect();
    let handle = build(&format, &store, &[batch(&keys, false, 0)]).await;
    let reader = format.reader(store, handle).await.unwrap();
    // Each projected string costs its bytes plus an offset and a validity byte.
    let split = 8 * 1024 * 1024 / (2 * (label.len() + 5));
    for (projection, sizes) in [
        (vec!["tag_0"], vec![5000]),
        (vec!["tag_0", "tag_0"], vec![split, 5000 - split]),
    ] {
        let mut batches = reader.read(request(&projection)).unwrap();
        for size in sizes {
            let batch = batches.try_next().await.unwrap().unwrap();
            assert_eq!(batch.num_rows(), size);
            assert_eq!(batch.num_columns(), projection.len());
            for column in batch.columns() {
                let tags = column.as_any().downcast_ref::<StringArray>().unwrap();
                assert!(tags.iter().all(|tag| tag == Some(label.as_str())));
            }
        }
        assert!(batches.try_next().await.unwrap().is_none());
    }
}

#[tokio::test]
async fn filtered_label_reads_share_dictionary_buffers() {
    let store = store();
    let meta = metadata();
    let format = ColumnarSeriesFormat::default();
    let keys = [
        new_sparse_primary_key(&["a"], &meta, 1, 0),
        new_sparse_primary_key(&["a", ""], &meta, 1, 1),
        new_sparse_primary_key(&["b", "other"], &meta, 1, 2),
        new_sparse_primary_key(&["a", "last"], &meta, 1, 3),
    ];
    let handle = build(&format, &store, &[batch(&keys, false, 0)]).await;
    let strategy = crate::cache::CacheStrategy::EnableAll(Arc::new(
        crate::cache::CacheManager::builder()
            .index_result_cache_size(1024 * 1024)
            .build(),
    ));
    let reader = super::reader::ColumnarReader::open_cached(
        store,
        handle,
        &region_dir(),
        strategy.narthex_cache(),
    )
    .await
    .unwrap();
    let mut req = request(&["tag_1"]);
    let plain = reader
        .read(req.clone())
        .unwrap()
        .try_next()
        .await
        .unwrap()
        .unwrap();
    assert_eq!(plain.column(0).data_type(), &DataType::Utf8);
    req.dictionary_labels = true;
    let read = async |req| {
        let batch = reader.read(req).unwrap().try_next().await.unwrap().unwrap();
        batch
            .column(0)
            .as_any()
            .downcast_ref::<DictionaryArray<UInt32Type>>()
            .unwrap()
            .clone()
    };
    let full = read(req.clone()).await;
    let mut prefix = req.clone();
    prefix.ids = Some(
        (0..2)
            .map(|tsid| MetricSeriesId { table_id: 1, tsid })
            .collect(),
    );
    let prefix = read(prefix).await;
    assert_eq!(
        full.keys().values().as_ptr(),
        prefix.keys().values().as_ptr()
    );
    assert_eq!(prefix.len(), 2);
    assert!(prefix.is_null(0));
    assert!(prefix.is_valid(1));
    req.filters
        .push(SimpleFilterEvaluator::new("tag_0".into(), "a", Operator::Eq).unwrap());
    let gathered = read(req).await;
    assert!(Arc::ptr_eq(full.values(), gathered.values()));
    let values = gathered
        .values()
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    assert_eq!(
        gathered
            .keys_iter()
            .map(|key| key.map(|k| values.value(k)))
            .collect::<Vec<_>>(),
        [None, Some(""), Some("last")]
    );
}

#[tokio::test]
async fn dictionary_expansion_is_batched_and_empty_string_filter_is_exact() {
    let store = store();
    let meta = metadata();
    let label = "x".repeat(1024);
    let format = ColumnarSeriesFormat {
        block_rows: 16384,
        ..Default::default()
    };
    let keys: Vec<_> = (0..16384)
        .map(|tsid| new_sparse_primary_key(&[&label, ""], &meta, 1, tsid))
        .collect();
    let handle = build(&format, &store, &[batch(&keys, false, 0)]).await;
    let reader = format.reader(store, handle).await.unwrap();
    let batches = reader
        .read(request(&["tag_0"]))
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert!(batches.len() > 1);
    assert_eq!(batches.iter().map(|b| b.num_rows()).sum::<usize>(), 16384);
    assert!(
        batches
            .iter()
            .all(|b| b.num_rows() * 1029 <= 8 * 1024 * 1024)
    );
    // Empty strings remain non-null and match equality exactly.
    let mut req = request(&[]);
    req.filters
        .push(SimpleFilterEvaluator::new("tag_1".into(), "", Operator::Eq).unwrap());
    assert_eq!(
        reader
            .read(req)
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap()
            .iter()
            .map(|b| b.num_rows())
            .sum::<usize>(),
        16384
    );
}

#[tokio::test]
async fn large_repeated_tags_across_small_batches() {
    let store = store();
    let meta = metadata();
    let format = ColumnarSeriesFormat::default();
    let label = "x".repeat(1024 * 1024);
    let entry = entry();
    let mut writer = format
        .writer(meta.clone(), store.clone(), &entry)
        .await
        .unwrap();
    for tsid in 0..20 {
        let key = new_sparse_primary_key(&[&label, "x"], &meta, 1, tsid);
        // Duplicate series cross batch boundaries and must still aggregate correctly.
        for _ in 0..2 {
            writer
                .write(&batch(std::slice::from_ref(&key), false, 0))
                .await
                .unwrap();
        }
    }
    let artifact = writer.finish().await.unwrap();
    let handle = finished_file(entry, artifact);
    let batches = format
        .reader(store.clone(), handle)
        .await
        .unwrap()
        .read(request(&[TSID_COLUMN, ROW_COUNT_COLUMN, "tag_0"]))
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert!(batches.len() >= 3);
    assert_eq!(batches.iter().map(|b| b.num_rows()).sum::<usize>(), 20);
    let mut expected_tsid = 0;
    for batch in batches {
        assert!(batch.num_rows() <= 7);
        let labels = batch
            .column(2)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert!(labels.iter().all(|value| value == Some(label.as_str())));
        let ids = batch
            .column(0)
            .as_any()
            .downcast_ref::<UInt64Array>()
            .unwrap();
        let counts = batch
            .column(1)
            .as_any()
            .downcast_ref::<UInt64Array>()
            .unwrap();
        for (id, count) in ids.values().iter().zip(counts.values()) {
            assert_eq!(*id, expected_tsid);
            assert_eq!(*count, 2);
            expected_tsid += 1;
        }
    }
}

#[test]
fn reusable_payload_decoder_preserves_bounds_and_recovers_after_errors() {
    let mut decoder = codec::PayloadDecoder::default();
    // A preceding test cannot affect the first decode on this thread.
    let contexts = codec::contexts_built();
    let plain = b"already uncompressed";
    let borrowed = decoder.decompress(plain, 0, plain.len()).unwrap();
    assert_eq!(borrowed.as_ptr(), plain.as_ptr());
    assert!(decoder.decompress(plain, 0, plain.len() - 1).is_err());
    assert!(decoder.decompress(plain, 42, plain.len()).is_err());
    assert!(decoder.decompress(plain, 1, usize::MAX).is_err());
    assert_eq!(
        contexts,
        codec::contexts_built(),
        "uncompressed and rejected payloads build no context"
    );

    let first = vec![7; 4096];
    let compressed = codec::compress(&first, Compression::Zstd, 3).unwrap();
    let pointer = {
        let decoded = decoder.decompress(&compressed, 1, first.len()).unwrap();
        assert_eq!(decoded, first);
        decoded.as_ptr()
    };
    let smaller = vec![3; 1024];
    let smaller_frame = codec::compress(&smaller, Compression::Zstd, 3).unwrap();
    let decoded = decoder
        .decompress(&smaller_frame, 1, smaller.len())
        .unwrap();
    assert_eq!(decoded, smaller);
    assert_eq!(pointer, decoded.as_ptr());

    assert!(decoder.decompress(&compressed, 1, 16).is_err());
    assert!(decoder.decompress(&compressed, 1, first.len() + 1).is_err());
    assert!(
        decoder
            .decompress(&compressed[..compressed.len() - 1], 1, first.len())
            .is_err()
    );
    assert!(decoder.decompress(b"invalid frame", 1, 10).is_err());
    assert_eq!(
        decoder
            .decompress(&smaller_frame, 1, smaller.len())
            .unwrap(),
        smaller
    );

    // The writer emits one modern frame per payload. Reject an extra frame before decompression.
    let mut concatenated = compressed.clone();
    concatenated.extend_from_slice(&smaller_frame);
    let expected = [first.as_slice(), smaller.as_slice()].concat();
    let error = decoder
        .decompress(&concatenated, 1, expected.len())
        .expect_err("a second frame is invalid");
    assert!(error.to_string().contains("one zstd frame"), "{error}");
    concatenated.push(255);
    assert!(
        decoder
            .decompress(&concatenated, 1, expected.len())
            .is_err()
    );
    assert_eq!(
        decoder.decompress(&compressed, 1, first.len()).unwrap(),
        first
    );
    assert_eq!(
        contexts + 1,
        codec::contexts_built(),
        "one thread builds one context for all its blocks"
    );
}

/// A legacy frame is refused before it reaches the context, because the context cannot describe it.
///
/// This build of zstd decodes legacy frames, and their decompressor buffers by the window the frame
/// declares before any window cap applies, outside the size `DCtx::sizeof` reports. The writer emits
/// modern frames only, so a legacy frame here is malformed input rather than a compatibility need, and
/// so is a legacy frame appended after a modern one.
#[test]
fn legacy_frames_are_refused_before_they_reach_the_context() {
    let mut decoder = codec::PayloadDecoder::default();
    let contexts = codec::contexts_built();
    // A v0.7 frame declaring a 16 MiB window: decoding it would buffer far more than the context
    // reports, so the frame's magic has to be refused first.
    let legacy = [
        0x27, 0xb5, 0x2f, 0xfd, 0x00, 0x70, 0x40, 0x00, 0x01, 0x07, 0xc0, 0x00, 0x00,
    ];
    let error = decoder
        .decompress(&legacy, 1, legacy.len())
        .expect_err("a legacy frame is not a payload this reader decodes");
    assert!(error.to_string().contains("modern zstd frame"), "{error}");

    let plain = vec![7_u8; 4096];
    let modern = codec::compress(&plain, Compression::Zstd, 3).unwrap();
    let mut mixed = modern.clone();
    mixed.extend_from_slice(&legacy);
    let error = decoder
        .decompress(&mixed, 1, plain.len() + legacy.len())
        .expect_err("a legacy frame after a modern one is refused too");
    assert!(error.to_string().contains("one zstd frame"), "{error}");
    // Neither refusal built a context, and the decoder still decodes what it accepts.
    assert_eq!(
        contexts,
        codec::contexts_built(),
        "a refused payload builds no context"
    );
    assert_eq!(decoder.decompress(&modern, 1, plain.len()).unwrap(), plain);
}

#[test]
fn payload_decoders_share_thread_context_and_release_large_output() {
    let mut first = codec::PayloadDecoder::default();
    let mut second = codec::PayloadDecoder::default();
    let contexts = codec::contexts_built();
    first.decompress(b"plain", 0, 5).unwrap();
    assert_eq!(contexts, codec::contexts_built());

    let large = vec![7u8; 4 * 1024 * 1024];
    let frame = codec::compress(&large, Compression::Zstd, 3).unwrap();
    assert_eq!(first.decompress(&frame, 1, large.len()).unwrap(), large);
    assert_eq!(contexts + 1, codec::contexts_built());
    assert!(first.retained_output_bytes() > codec::RELEASED_OUTPUT_BYTES);
    first.release();
    assert!(first.retained_output_bytes() <= codec::RELEASED_OUTPUT_BYTES);

    let small = vec![3u8; 1024];
    let frame = codec::compress(&small, Compression::Zstd, 3).unwrap();
    assert_eq!(second.decompress(&frame, 1, small.len()).unwrap(), small);
    assert_eq!(contexts + 1, codec::contexts_built());
    let retained = second.retained_output_bytes();
    assert!(retained >= small.len());
    second.release();
    assert_eq!(retained, second.retained_output_bytes());
}

#[tokio::test]
async fn compressed_mapping_pages_round_trip() {
    let original = metadata();
    let template = original.primary_key_columns().nth(2).unwrap();
    let mut builder = RegionMetadataBuilder::from_existing(original.as_ref().clone());
    let mut primary_key = original.primary_key.clone();
    let suffix = "x".repeat(20 * 1024);
    let mut expected = crate::series_index::writer::tag_columns(&original);
    for id in 1000..1064 {
        let mut tag = template.clone();
        tag.column_id = id;
        tag.column_schema.name = format!("label_{id}_{suffix}");
        expected.push((id, Arc::from(tag.column_schema.name.as_str())));
        builder.push_column_metadata(tag);
        primary_key.push(id);
    }
    builder.primary_key(primary_key);
    let meta = Arc::new(builder.build().unwrap());
    let store = store();
    let file = entry();
    let writer = ColumnarSeriesFormat::default()
        .writer(meta, store.clone(), &file)
        .await
        .unwrap();
    let handle = finished_file(file, writer.finish().await.unwrap());
    let reader = super::reader::ColumnarReader::open(store.clone(), handle.clone(), &region_dir())
        .await
        .unwrap();
    let catalog = reader.catalog();
    let actual: Vec<_> = catalog
        .tags
        .iter()
        .map(|tag| (tag.column_id, tag.name.clone()))
        .collect();
    assert_eq!(actual, expected);

    let trailer = catalog.final_trailer;
    let start = trailer.catalog_start().unwrap();
    let bytes = store
        .read_with(&part_path(&handle, trailer.part_id))
        .range(start..start + trailer.mapping_size)
        .await
        .unwrap()
        .to_bytes();
    let mut pages = codec::Cursor::new(&bytes);
    let mut count = 0;
    while pages.remaining() > 0 {
        assert!(pages.u64().unwrap() > 1);
        assert_eq!(pages.u64().unwrap(), Compression::Zstd as u64);
        let stored = pages.length().unwrap();
        let decoded = pages.length().unwrap();
        assert!(stored < decoded);
        pages.take(stored).unwrap();
        count += 1;
    }
    assert!(count >= 2);
}

#[tokio::test]
async fn oversized_mapping_reopens_with_bounded_reads() {
    let original = metadata();
    let keys = [
        new_sparse_primary_key(&["first"], &original, 1, 1),
        new_sparse_primary_key(&["second"], &original, 1, 2),
    ];
    let mut meta = original.as_ref().clone();
    let tag = meta
        .column_metadatas
        .iter_mut()
        .find(|column| column.column_schema.name == "tag_0")
        .unwrap();
    let bytes = 64 * 1024 * 1024 + 8;
    tag.column_schema.name = "é".repeat(bytes / 2);
    let store = store();
    let file = entry();
    let format = ColumnarSeriesFormat {
        block_rows: 1,
        ..Default::default()
    };
    let mut writer = format
        .writer(Arc::new(meta), store.clone(), &file)
        .await
        .unwrap();
    writer.write(&batch(&keys, false, 0)).await.unwrap();
    let handle = finished_file(file, writer.finish().await.unwrap());
    let objects = handle.meta_ref().narthex_objects(&region_dir()).unwrap();
    assert_eq!(objects.len(), 1);
    let FileFormat::NarthexSeriesIndex(index) = &handle.meta_ref().format else {
        panic!("expected series index");
    };
    assert!(index.catalog_tail_size > bytes as u64);
    let (observed, reads) = record_reads(store.clone());
    let reader = super::reader::ColumnarReader::open(observed, handle, &region_dir())
        .await
        .unwrap();
    let catalog = reader.catalog();
    assert_eq!(catalog.tags[0].name.len(), bytes);
    assert_eq!(catalog.tags[1].name.as_ref(), "tag_1");
    let trailer = catalog.final_trailer;
    let payload = trailer.root.payload;
    let root = store
        .read_with(&objects[0].0)
        .range(payload.offset..payload.end().unwrap())
        .await
        .unwrap()
        .to_bytes();
    let page = super::Page::decode(
        &payload.unpack(&root).unwrap(),
        &trailer.root,
        1,
        trailer.payload_end,
        &catalog.tags,
        true,
    )
    .unwrap();
    let blocks = page.blocks().unwrap();
    assert_eq!(blocks.len(), 2);
    for block in blocks {
        assert!(Arc::ptr_eq(&block.columns[4].name, &catalog.tags[0].name));
    }
    let exact = reader
        .read_full_keys(self::entry().time_range)
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert_eq!(exact.len(), keys.len());
    for ((key, count, _, _), expected) in exact.iter().zip(&keys) {
        assert_eq!(key.bytes(), expected.as_slice());
        assert_eq!(*count, 1);
    }
    assert!(reads.take().iter().all(|(_, range)| {
        range
            .size()
            .is_some_and(|size| size <= super::catalog::IO_CHUNK)
    }));
}

#[tokio::test]
async fn time_range_prunes_series_by_min_max() {
    let store = store();
    let meta = metadata();
    let format = ColumnarSeriesFormat::default();
    // Times are in minutes. tsid 1 has a gap: samples at 10 and 50, none in between.
    const M: i64 = 60_000;
    let k1 = new_sparse_primary_key(&["a"], &meta, 1, 1);
    let k2 = new_sparse_primary_key(&["b"], &meta, 1, 2);
    let k3 = new_sparse_primary_key(&["c"], &meta, 1, 3);
    let k4 = new_sparse_primary_key(&["d"], &meta, 1, 4);
    let handle = build(
        &format,
        &store,
        &[
            batch(std::slice::from_ref(&k1), false, 10 * M),
            batch(std::slice::from_ref(&k1), false, 50 * M),
            batch(std::slice::from_ref(&k2), false, 100 * M),
            batch(std::slice::from_ref(&k3), false, 20 * M),
            batch(std::slice::from_ref(&k4), false, 200 * M + 1),
        ],
    )
    .await;
    let reader = format.reader(store.clone(), handle).await.unwrap();
    let tsids = |range| tsids_in(reader.as_ref(), range);
    let ms = Timestamp::new_millisecond;
    let range = |start: i64, end: i64| TimestampRange::new(ms(start), ms(end));
    assert_eq!(tsids(None).await, [1, 2, 3, 4]);
    // Min/max is a hull: the gap in tsid 1 still matches.
    assert_eq!(tsids(range(30 * M, 40 * M)).await, [1]);
    assert_eq!(tsids(range(15 * M, 25 * M)).await, [1, 3]);
    // The end bound is exclusive and the start bound inclusive.
    assert!(tsids(range(51 * M, 100 * M)).await.is_empty());
    assert_eq!(
        tsids(Some(TimestampRange::from_start(ms(100 * M)))).await,
        [2, 4]
    );
    assert_eq!(
        tsids(Some(TimestampRange::until_end(ms(11 * M), false))).await,
        [1]
    );
    // Bounds are stored in whole minutes: the sample at 200 min + 1 ms keeps tsid 4 for
    // the rest of that minute.
    assert_eq!(tsids(range(200 * M + 30_000, 201 * M)).await, [4]);
    // A finer query unit is rounded outward to the stored bounds: a range starting
    // 1 us after 50 min still overlaps the sample at 50 min.
    let us = Timestamp::new_microsecond;
    assert_eq!(
        tsids(TimestampRange::new(
            us(50 * M * 1000 + 1),
            us(50 * M * 1000 + 2)
        ))
        .await,
        [1]
    );
}

#[tokio::test]
async fn series_runs_keep_interior_time_bounds_across_key_encodings() {
    let store = store();
    let meta = metadata();
    let a = new_sparse_primary_key(&["a"], &meta, 1, 7);
    let alias = new_sparse_primary_key(&["different"], &meta, 1, 7);
    let b = new_sparse_primary_key(&["b"], &meta, 2, 7);
    let first = batch(
        &[a.clone(), alias.clone(), alias.clone(), a.clone()],
        false,
        0,
    );
    let mut columns = first.columns().to_vec();
    columns[0] = Arc::new(datatypes::arrow::array::TimestampMillisecondArray::from(
        vec![70_000, 1_000, 170_000, 80_000],
    ));
    let first = RecordBatch::try_new(first.schema(), columns).unwrap();
    let second = batch(&[alias, a.clone(), b.clone()], true, 90_000);
    let handle = build(&ColumnarSeriesFormat::default(), &store, &[first, second]).await;
    let reader = super::reader::ColumnarReader::open(store, handle, &region_dir())
        .await
        .unwrap();
    let rows = reader
        .read_full_keys(entry().time_range)
        .map_ok(|(key, count, min, max)| (key.bytes().to_vec(), count, min, max))
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    let ms = Timestamp::new_millisecond;
    assert_eq!(
        rows,
        [(a, 6, ms(0), ms(180_000)), (b, 1, ms(60_000), ms(120_000))]
    );
}

#[tokio::test]
async fn appended_time_bounds_merge_into_the_writer_unit() {
    let store = store();
    let meta = metadata();
    let entry = entry();
    let mut writer = ColumnarSeriesFormat::default()
        .narthex_writer(meta.clone(), store.clone(), entry.file_id, &region_dir())
        .unwrap();
    let k1 = new_sparse_primary_key(&["a"], &meta, 1, 1);
    let k2 = new_sparse_primary_key(&["b"], &meta, 1, 2);
    let (ms, us) = (Timestamp::new_millisecond, Timestamp::new_microsecond);
    // Index merges append one row per source; equal keys widen the hull, which is rounded
    // outward to the writer unit and to whole minutes.
    writer
        .append_key(&k1, 1, ms(70_000), ms(80_000))
        .await
        .unwrap();
    writer
        .append_key(&k1, 2, us(130_000_000), us(150_000_001))
        .await
        .unwrap();
    writer
        .append_key(&k2, 1, Timestamp::new_second(1), Timestamp::new_second(1))
        .await
        .unwrap();
    let handle = handle_of(entry, writer).await;
    let reader = super::reader::ColumnarReader::open(store, handle, &region_dir())
        .await
        .unwrap();
    let rows = reader
        .read_full_keys(self::entry().time_range)
        .map_ok(|(key, count, min, max)| (key.bytes().to_vec(), count, min, max))
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert_eq!(
        rows,
        [(k1, 3, ms(60_000), ms(180_000)), (k2, 1, ms(0), ms(60_000))]
    );
}

#[tokio::test]
async fn reversed_time_bounds_fail_the_read() {
    let store = store();
    let meta = metadata();
    let entry = entry();
    let format = ColumnarSeriesFormat {
        compression: Compression::None,
        ..Default::default()
    };
    let mut writer = format
        .narthex_writer(meta.clone(), store.clone(), entry.file_id, &region_dir())
        .unwrap();
    let key = new_sparse_primary_key(&["a"], &meta, 1, 1);
    let minute = |m: i64| Timestamp::new_millisecond(m * 60_000);
    let error = writer
        .append_key(&key, 1, minute(2), minute(1))
        .await
        .unwrap_err();
    assert!(
        error.to_string().contains("reversed series time bounds"),
        "{error}"
    );

    // Swap the stored bounds in the uncompressed part to get a corrupt index.
    let (low, high) = (0x0123_4567, 0x0765_4321);
    writer
        .append_key(&key, 1, minute(low), minute(high))
        .await
        .unwrap();
    let handle = handle_of(entry, writer).await;
    let (path, _) = handle
        .meta_ref()
        .narthex_objects(&region_dir())
        .unwrap()
        .swap_remove(0);
    let mut bytes = store.read(&path).await.unwrap().to_vec();
    let low_bytes = codec::encode_integers(&[low as u64]);
    let high_bytes = codec::encode_integers(&[high as u64]);
    let stored = [low_bytes.as_slice(), high_bytes.as_slice()].concat();
    let at: Vec<_> = bytes
        .windows(stored.len())
        .enumerate()
        .filter(|(_, w)| *w == stored)
        .map(|(i, _)| i)
        .collect();
    assert_eq!(at.len(), 1);
    bytes[at[0]..at[0] + stored.len()].copy_from_slice(&[high_bytes, low_bytes].concat());
    put_part(&store, &handle, &region_dir(), bytes).await;

    let reader = super::reader::ColumnarReader::open(store, handle, &region_dir())
        .await
        .unwrap();
    let mut req = request(&[TSID_COLUMN]);
    req.time_range = TimestampRange::new(minute(low), minute(low + 1));
    let error = reader
        .read(req)
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap_err();
    assert!(
        error.to_string().contains("reversed series time bounds"),
        "{error}"
    );
    let error = reader
        .read_full_keys(self::entry().time_range)
        .try_collect::<Vec<_>>()
        .await
        .unwrap_err();
    assert!(
        error.to_string().contains("reversed series time bounds"),
        "{error}"
    );
}

async fn tsids_in(reader: &dyn FormatReader, range: Option<TimestampRange>) -> Vec<u64> {
    let mut req = request(&[TSID_COLUMN]);
    req.time_range = range;
    let batches = reader
        .read(req)
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    batches
        .iter()
        .flat_map(|b| {
            b.column(0)
                .as_any()
                .downcast_ref::<UInt64Array>()
                .unwrap()
                .values()
                .to_vec()
        })
        .collect()
}

/// Region metadata with tags added after the series file was written.
fn evolved(tags: &[(&str, u32, bool)]) -> RegionMetadataRef {
    let mut meta = metadata().as_ref().clone();
    for &(name, id, nullable) in tags {
        meta.column_metadatas.push(ColumnMetadata {
            column_schema: ColumnSchema::new(name, ConcreteDataType::string_datatype(), nullable),
            semantic_type: SemanticType::Tag,
            column_id: id,
        });
        meta.primary_key.push(id);
    }
    Arc::new(RegionMetadataBuilder::from_existing(meta).build().unwrap())
}

/// Reads the single series row of the projected string columns.
async fn string_row(reader: &dyn FormatReader, names: &[&str]) -> Vec<Option<String>> {
    let batches = reader
        .read(request(names))
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
    (0..names.len())
        .map(|index| {
            let values = batches[0]
                .column(index)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            (!values.is_null(0)).then(|| values.value(0).to_owned())
        })
        .collect()
}

async fn put_part(store: &ObjectStore, handle: &FileHandle, region_dir: &str, bytes: Vec<u8>) {
    let (path, _) = handle
        .meta_ref()
        .narthex_objects(region_dir)
        .unwrap()
        .swap_remove(0);
    store.write(&path, bytes).await.unwrap();
}

fn series_layer(env: &TestEnv, store: ObjectStore) -> AccessLayer {
    AccessLayer::new(
        "test/",
        PathType::Data,
        store,
        env.get_puffin_manager(),
        env.get_intermediate_manager(),
    )
}

#[tokio::test]
async fn version_1_index_reads_unpruned_and_merges_into_version_2() {
    use common_time::timestamp::TimeUnit;

    let env = TestEnv::new().await;
    let store = store();
    let layer = series_layer(&env, store.clone());
    let meta = metadata();
    let dir = layer.build_region_dir(meta.region_id);
    let ms = Timestamp::new_millisecond;
    // Written before per-series time bounds existed: tags `a` (TSID 1) and `b` (TSID 2),
    // one row each, file time range [0 s, 100 s].
    let v1 = FileHandle::new(
        serde_json::from_str::<FileMeta>(include_str!(
            "../../../../../tests/compatibility/manifest/narthex/series-v1-meta.json"
        ))
        .unwrap(),
        new_noop_file_purger(),
    );
    put_part(
        &store,
        &v1,
        &dir,
        include_bytes!("../../../../../tests/compatibility/manifest/narthex/series-v1.part")
            .to_vec(),
    )
    .await;
    let reader = super::reader::ColumnarReader::open(store.clone(), v1.clone(), &dir)
        .await
        .unwrap();
    assert_eq!(reader.catalog().time_bounds, None);
    assert_eq!(
        tsids_in(&reader, TimestampRange::new(ms(70_000), ms(80_000))).await,
        [1, 2]
    );
    let k1 = new_sparse_primary_key(&["a"], &meta, 1, 1);
    let k2 = new_sparse_primary_key(&["b"], &meta, 1, 2);
    let k3 = new_sparse_primary_key(&["c"], &meta, 1, 3);
    let format = ColumnarSeriesFormat::default();
    let v2 = build(
        &format,
        &store,
        &[batch(&[k1.clone(), k3.clone()], false, 50_000)],
    )
    .await;
    let bytes = store.read(&part_path(&v2, 0)).await.unwrap().to_vec();
    put_part(&store, &v2, &dir, bytes).await;
    let merged = narthex::write_series(&layer, None, meta.clone(), &[v1, v2])
        .await
        .unwrap();
    let reader = super::reader::ColumnarReader::open(
        store.clone(),
        FileHandle::new(merged, new_noop_file_purger()),
        &dir,
    )
    .await
    .unwrap();
    assert_eq!(
        reader.catalog().time_bounds,
        Some(super::TimeBounds::new(TimeUnit::Millisecond))
    );
    let rows = reader
        .read_full_keys(self::entry().time_range)
        .map_ok(|(key, count, min, max)| (key.bytes().to_vec(), count, min, max))
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    // Series from the version 1 input take its file range as their bounds.
    assert_eq!(
        rows,
        [
            (k1, 2, ms(0), ms(120_000)),
            (k2, 1, ms(0), ms(120_000)),
            (k3, 1, ms(0), ms(60_000)),
        ]
    );
    assert_eq!(
        tsids_in(&reader, TimestampRange::new(ms(70_000), ms(80_000))).await,
        [1, 2]
    );
}

type SeriesRow = (Vec<u8>, u64, Timestamp, Timestamp);

/// Only the inputs use `format`; the production merge chooses its own block boundaries.
async fn merged_rows(
    meta: &RegionMetadataRef,
    format: &ColumnarSeriesFormat,
    sources: impl IntoIterator<Item = (RegionMetadataRef, Vec<SeriesRow>)>,
) -> crate::error::Result<Vec<SeriesRow>> {
    let env = TestEnv::new().await;
    let store = store();
    let layer = series_layer(&env, store.clone());
    let dir = layer.build_region_dir(meta.region_id);
    let mut inputs = Vec::new();
    for (schema, rows) in sources {
        let mut file = entry();
        file.time_range = (
            rows.iter().map(|row| row.2).min().unwrap(),
            rows.iter().map(|row| row.3).max().unwrap(),
        );
        let mut writer = format
            .narthex_writer(schema, store.clone(), file.file_id, &dir)
            .unwrap();
        for (key, count, min, max) in rows {
            writer.append_key(&key, count, min, max).await.unwrap();
        }
        inputs.push(handle_of(file, writer).await);
    }
    let merged = narthex::write_series(&layer, None, meta.clone(), &inputs).await?;
    read_merged_rows(store, &dir, merged).await
}

async fn read_merged_rows(
    store: ObjectStore,
    dir: &str,
    merged: FileMeta,
) -> crate::error::Result<Vec<SeriesRow>> {
    let range = merged.time_range;
    let handle = FileHandle::new(merged, new_noop_file_purger());
    let reader = super::reader::ColumnarReader::open(store, handle, dir).await?;
    reader
        .read_full_keys(range)
        .map_ok(|(key, count, min, max)| (key.bytes().to_vec(), count, min, max))
        .try_collect()
        .await
}

#[tokio::test]
async fn series_merge_combines_equal_ids_across_parts() {
    let mut old = metadata();
    Arc::make_mut(&mut old).primary_key.swap(2, 3);
    let meta = evolved(&[("tag_2", 4, true)]);
    let key = |tsid, tags: &[&str]| new_sparse_primary_key(tags, &meta, 1, tsid);
    let minute = |m: i64| Timestamp::new_millisecond(m * 60_000);
    // Each pair is a separate part. In the second left part,
    // tag_0 code 1 means "a"; in the first right part it means "" and "a" is code 2.
    let format = ColumnarSeriesFormat {
        block_rows: 2,
        part_bytes: 1,
        ..Default::default()
    };
    let left = vec![
        (key(0, &[]), 1, minute(0), minute(0)),
        (key(1, &[""]), 2, minute(1), minute(2)),
        (key(3, &["a", "z"]), 3, minute(2), minute(4)),
        (key(5, &["b", "x"]), 4, minute(-3), minute(-2)),
    ];
    let right = vec![
        (key(2, &["", "z"]), 5, minute(3), minute(3)),
        (key(3, &["a", "z"]), 6, minute(-1), minute(1)),
        (key(4, &["a", "z", "rack"]), 7, minute(0), minute(1)),
        (key(5, &["b", "x"]), 8, minute(1), minute(2)),
    ];
    let inputs = [(old, left), (meta.clone(), right)];
    // Both matching IDs survive the filter. ID 3 combines counts and bounds from both inputs.
    let mut child = meta.clone();
    let rule = partition::expr::col("tag_0").eq(datatypes::value::Value::String("a".into()));
    Arc::make_mut(&mut child).set_partition_expr(Some(rule.as_json_str().unwrap()));
    assert_eq!(
        merged_rows(&child, &format, inputs.clone()).await.unwrap(),
        [
            (key(3, &["a", "z"]), 9, minute(-1), minute(4)),
            (key(4, &["a", "z", "rack"]), 7, minute(0), minute(1)),
        ]
    );
    assert_eq!(
        merged_rows(&meta, &format, inputs).await.unwrap(),
        [
            (key(0, &[]), 1, minute(0), minute(0)),
            (key(1, &[""]), 2, minute(1), minute(2)),
            (key(2, &["", "z"]), 5, minute(3), minute(3)),
            (key(3, &["a", "z"]), 9, minute(-1), minute(4)),
            (key(4, &["a", "z", "rack"]), 7, minute(0), minute(1)),
            (key(5, &["b", "x"]), 12, minute(-3), minute(2)),
        ]
    );
}

#[tokio::test]
async fn wide_series_merge_combines_all_equal_heads() {
    let meta = metadata();
    let key = new_sparse_primary_key(&["x", "y"], &meta, 1, 7);
    let time = Timestamp::new_millisecond(0);
    let inputs = (1..=6).map(|count| (meta.clone(), vec![(key.clone(), count, time, time)]));
    let rows = merged_rows(&meta, &ColumnarSeriesFormat::default(), inputs)
        .await
        .unwrap();
    assert_eq!(rows, [(key, 21, time, time)]);
}

#[tokio::test]
async fn series_merge_uses_ids_across_dictionary_boundaries() {
    let meta = metadata();
    let format = ColumnarSeriesFormat {
        block_rows: 1,
        ..Default::default()
    };
    let key = |id, tag| new_sparse_primary_key(&[tag, "y"], &meta, 1, id);
    let time = Timestamp::new_millisecond(0);
    let inputs = [
        (
            meta.clone(),
            vec![(key(1, "z"), 1, time, time), (key(2, "a"), 2, time, time)],
        ),
        (meta.clone(), vec![(key(2, "a"), 3, time, time)]),
    ];
    assert_eq!(
        merged_rows(&meta, &format, inputs).await.unwrap(),
        [(key(1, "z"), 1, time, time), (key(2, "a"), 5, time, time)]
    );
}

#[tokio::test]
async fn series_merge_remaps_repeated_tags_across_output_blocks() {
    let meta = metadata();
    let format = ColumnarSeriesFormat::default();
    let end = format.block_rows as u64 + 6;
    // Both input dictionaries span the output boundary. At TSID 8192 the output
    // dictionary starts with c, a, b instead of a, b, c.
    let row = |tsid: u64| {
        let tag = ["a", "b", "c"][(tsid % 3) as usize];
        let key = new_sparse_primary_key(&[tag], &meta, 1, tsid);
        let time = Timestamp::new_millisecond((tsid % 2) as i64 * 60_000);
        (key, tsid + 1, time, time)
    };
    let inputs = [0, 1].map(|start| {
        let rows = (start..end).step_by(2).map(row).collect();
        (meta.clone(), rows)
    });
    let rows = merged_rows(&meta, &format, inputs).await.unwrap();
    assert_eq!(rows.len(), end as usize);
    for (tsid, actual) in rows.into_iter().enumerate() {
        assert_eq!(actual, row(tsid as u64), "TSID {tsid}");
    }
}

#[tokio::test]
async fn series_merge_rejects_duplicate_key_count_overflow() {
    let meta = metadata();
    let key = new_sparse_primary_key(&["a"], &meta, 1, 7);
    let time = Timestamp::new_millisecond(0);
    let inputs = [u64::MAX, 1].map(|count| (meta.clone(), vec![(key.clone(), count, time, time)]));
    let error = merged_rows(&meta, &ColumnarSeriesFormat::default(), inputs)
        .await
        .unwrap_err();
    assert!(error.to_string().contains("row count overflow"), "{error}");
}

#[tokio::test]
async fn schema_evolution_appends_missing_tags_in_primary_key_order() {
    let meta = metadata();
    let store = store();
    let format = ColumnarSeriesFormat::default();
    // The key omits the nullable tag_1, so that label is absent from the file.
    let key = new_sparse_primary_key(&["a"], &meta, 1, 1);
    let handle = build(&format, &store, &[batch(&[key], false, 0)]).await;
    let mut reader = super::reader::ColumnarReader::open(store, handle, &region_dir())
        .await
        .unwrap();
    assert!(reader.read(request(&["zeta"])).is_err());
    let before = string_row(&reader, &["tag_0", "tag_1"]).await;
    assert_eq!(before, vec![Some("a".to_string()), None]);

    let evolved_meta = evolved(&[
        ("zeta", 4, true),
        ("atlas", 5, true),
        ("bravo", 6, true),
        ("yankee", 7, true),
    ]);
    reader.adapt_tags(&evolved_meta).unwrap();

    let schema = reader.schema();
    let names: Vec<_> = schema
        .fields()
        .iter()
        .map(|field| field.name().clone())
        .collect();
    assert_eq!(
        names,
        [
            TABLE_ID_COLUMN,
            TSID_COLUMN,
            ROW_COUNT_COLUMN,
            "tag_0",
            "tag_1",
            "zeta",
            "atlas",
            "bravo",
            "yankee",
        ]
    );
    for (name, id) in [("zeta", 4), ("atlas", 5), ("bravo", 6), ("yankee", 7)] {
        let field = schema.field_with_name(name).unwrap();
        assert_eq!(
            crate::series_index::format::field_id(field).unwrap(),
            id,
            "{name}"
        );
    }
    assert_eq!(string_row(&reader, &["tag_0", "tag_1"]).await, before);
    assert_eq!(
        string_row(&reader, &["zeta", "atlas", "bravo", "yankee"]).await,
        vec![None, None, None, None]
    );

    reader.adapt_tags(&evolved_meta).unwrap();
    assert_eq!(reader.schema().fields().len(), names.len());
}

#[tokio::test]
async fn schema_evolution_rejects_non_nullable_and_renamed_tags() {
    let meta = metadata();
    let store = store();
    let format = ColumnarSeriesFormat::default();
    let key = new_sparse_primary_key(&["a", "x"], &meta, 1, 1);
    let handle = build(&format, &store, &[batch(&[key], false, 0)]).await;
    let mut reader = super::reader::ColumnarReader::open(store, handle, &region_dir())
        .await
        .unwrap();

    let error = reader
        .adapt_tags(&evolved(&[("tag_2", 4, false)]))
        .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("missing series tag must be nullable without a default"),
        "{error}"
    );
    assert_eq!(reader.schema().fields().len(), 5);

    let mut renamed = meta.as_ref().clone();
    for column in &mut renamed.column_metadatas {
        if column.column_id == 1 {
            column.column_schema.name = "tag_1x".to_string();
        }
    }
    let renamed = Arc::new(
        RegionMetadataBuilder::from_existing(renamed)
            .build()
            .unwrap(),
    );
    let error = reader.adapt_tags(&renamed).unwrap_err();
    assert!(
        error.to_string().contains("rebuild series indexes"),
        "{error}"
    );
}

/// A shared-cache-only series read takes its metadata and index slices from the
/// cache, keeps no local file cache, and never asks for a data slice.
#[cfg(feature = "enterprise")]
#[tokio::test]
async fn remote_only_series_read_uses_metadata_and_index_slices() {
    use crate::cache::remote_cache::{CacheSlice, ObjectKind, RemoteReadContext};
    use crate::cache::test_util::{InMemoryRemoteCache, test_narthex_object};

    let store = store();
    let meta = metadata();
    let dir = region_dir();
    let keys = [
        new_sparse_primary_key(&["a", "west"], &meta, 1, 1),
        new_sparse_primary_key(&["b", "east"], &meta, 2, 2),
    ];
    let handle = build(
        &ColumnarSeriesFormat::default(),
        &store,
        &[batch(&keys, false, 0)],
    )
    .await;
    let request = request(&[TSID_COLUMN, ROW_COUNT_COLUMN, "tag_0"]);
    let expected = super::reader::ColumnarReader::open(store.clone(), handle.clone(), &dir)
        .await
        .unwrap()
        .read(request.clone())
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();

    let remote = Arc::new(InMemoryRemoteCache::default());
    for (path, size) in handle.meta_ref().narthex_objects(&dir).unwrap() {
        let bytes = store.read(&path).await.unwrap().to_bytes();
        let object = test_narthex_object(&path, size, ObjectKind::NarthexSeriesIndex);
        remote.insert(&object, bytes);
    }
    let cache = NarthexCache::with_remote(
        None,
        Some(remote.clone()),
        RemoteReadContext {
            storage_name: None,
            time_window_size: Some(60),
            logical_region_id: Some(meta.region_id),
        },
    );

    let (store, reads) = record_reads(store);
    let reader = super::reader::ColumnarReader::open_cached(store, handle, &dir, cache)
        .await
        .unwrap();
    let batches = reader
        .read(request)
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert_eq!(batches, expected);
    assert!(
        reads.take().is_empty(),
        "a full shared-cache hit must not read the object store"
    );

    let slices = remote
        .reads()
        .into_iter()
        .flat_map(|read| read.slices)
        .collect::<Vec<_>>();
    assert!(slices.iter().any(|s| matches!(s, CacheSlice::Metadata(_))));
    assert!(slices.iter().any(|s| matches!(s, CacheSlice::Index(_))));
    assert!(
        !slices.iter().any(|s| matches!(s, CacheSlice::Data(_))),
        "a series part carries no data slices"
    );
}

/// A merge can borrow the query's payload page, but its own sequential scan must
/// leave a cold page cold. Replacing the input must also change the page identity.
#[tokio::test]
async fn series_merge_reuses_only_query_warmed_payload_pages() {
    let env = TestEnv::new().await;
    let (store, reads) = record_reads(store());
    let layer = series_layer(&env, store.clone());
    let meta = metadata();
    let dir = layer.build_region_dir(meta.region_id);
    let manager = Arc::new(
        CacheManager::builder()
            .page_cache_size(1024 * 1024)
            .sst_meta_cache_size(1024 * 1024)
            .build(),
    );
    let merge = NarthexCache::series_merge(&manager).unwrap();
    let query = CacheStrategy::EnableAll(manager);
    let ts = Timestamp::new_millisecond(0);
    for label in ["old", "new"] {
        let key = new_sparse_primary_key(&[label, "west"], &meta, 1, 1);
        let file = entry();
        let mut writer = ColumnarSeriesFormat::default()
            .narthex_writer(meta.clone(), store.clone(), file.file_id, &dir)
            .unwrap();
        writer.append_key(&key, 7, ts, ts).await.unwrap();
        let input = handle_of(file, writer).await;
        let reader = super::reader::ColumnarReader::open_cached(
            store.clone(),
            input.clone(),
            &dir,
            query.narthex_cache(),
        )
        .await
        .unwrap();
        let end = reader.catalog().final_trailer.payload_end;
        let merge_input = async |access: &AccessLayer| {
            narthex::write_series(
                access,
                Some(&merge),
                meta.clone(),
                std::slice::from_ref(&input),
            )
            .await
        };

        // Retry the same generation against a healthy store after a corrupt
        // payload. Even a failed scan must leave no pages behind.
        let damaged = self::store();
        let (path, _) = input
            .meta_ref()
            .narthex_objects(&dir)
            .unwrap()
            .swap_remove(0);
        let mut bytes = store.read(&path).await.unwrap().to_vec();
        bytes[metadata::HEADER_SIZE as usize..end as usize].fill(0);
        put_part(&damaged, &input, &dir, bytes).await;
        assert!(merge_input(&series_layer(&env, damaged)).await.is_err());

        for warm in [false, false, true] {
            if warm {
                for cold in [true, false] {
                    let metrics = crate::read::scan_util::PartitionMetrics::new(
                        meta.region_id,
                        0,
                        "test",
                        std::time::Instant::now(),
                        true,
                        &Default::default(),
                    );
                    let mut req = request(&["tag_0"]);
                    req.metrics = Some(metrics.clone());
                    reads.clear();
                    let mut stream = reader.read(req).unwrap();
                    assert!(stream.try_next().await.unwrap().is_some());
                    // A partial consumer must publish completed fetches on drop.
                    drop(stream);
                    let report: serde_json::Value =
                        serde_json::from_str(&format!("{metrics:?}")).unwrap();
                    let io = &report["metrics"]["narthex_metrics"];
                    let counts = &io["counts"];
                    assert_eq!(
                        cold,
                        counts["series_payload_cache_misses"].is_number(),
                        "{report}"
                    );
                    assert_eq!(
                        !cold,
                        counts["series_payload_cache_hits"].is_number(),
                        "{report}"
                    );
                    assert_eq!(cold, io["bytes"]["series_store"].is_number(), "{report}");
                    assert_eq!(
                        cold,
                        io["elapsed"]["series_store_fetch_elapsed"].is_string()
                    );
                    assert_eq!(cold, !reads.take().is_empty());
                    assert!(io["bytes"]["samples_store"].is_null());
                }
            }
            reads.clear();
            let merged = merge_input(&layer).await.unwrap();
            let fetched = reads.take();
            // The single-page fixture always reads metadata. Only a cold
            // merge should issue the separate payload read.
            assert!(!fetched.is_empty());
            let payload = fetched
                .iter()
                .filter(|(_, r)| (metadata::HEADER_SIZE..end).contains(&r.offset()))
                .map(|(_, r)| (r.offset(), r.size().unwrap()))
                .collect::<Vec<_>>();
            if warm {
                assert!(payload.is_empty());
            } else {
                assert_eq!(
                    payload,
                    [(metadata::HEADER_SIZE, end - metadata::HEADER_SIZE)]
                );
            }
            let rows = read_merged_rows(store.clone(), &dir, merged).await.unwrap();
            assert_eq!(rows, [(key.clone(), 7, ts, ts)]);
        }
    }
}

/// One local read covers both misses. After eviction the remote reader skips
/// the cached gap only if it spans at least one 256 KiB read chunk.
#[rstest::rstest]
#[case::small_gap(1, 1, true)]
#[case::one_chunk(1, 4, false)]
#[case::large_gap(2, 10, false)]
#[tokio::test]
async fn series_merge_batches_misses_across_file_cache_eviction(
    #[case] edge_pages: u64,
    #[case] gap_pages: u64,
    #[case] coalesce_remote: bool,
) {
    use common_base::readable_size::ReadableSize;

    use crate::cache::columnar::{NarthexPartKey, ObjectReader, PartArea};
    use crate::cache::file_cache::{FileType, IndexKey};
    use crate::cache::sst_page;

    let env = TestEnv::new().await;
    let (local, local_reads) = record_reads(store());
    let (remote, remote_reads) = record_reads(store());
    let cache = env
        .create_write_cache(local.clone(), ReadableSize::mb(8))
        .await;
    let disk = cache.file_cache();
    let manager = Arc::new(
        CacheManager::builder()
            .write_cache(Some(cache))
            .build_with_page_cache(2 << 20, sst_page::PAGE_SIZE),
    );
    let file = entry();
    let key = IndexKey::new(file.region_id, file.file_id, FileType::Series(0));
    let handle = FileHandle::new(file, new_noop_file_purger());
    // A cached prefix, a miss, a cached gap and another miss.
    let edge = edge_pages * sst_page::PAGE_SIZE;
    let size = 3 * edge + gap_pages * sst_page::PAGE_SIZE;
    let bytes: Vec<_> = (0..size).map(|i| (i / sst_page::PAGE_SIZE) as u8).collect();
    remote.write("part", bytes.clone()).await.unwrap();
    assert!(disk.download(key, "part", &remote, size).await.unwrap());

    let area = async |cache: NarthexCache| {
        let reader = ObjectReader::open(
            Some(&cache),
            Some(&handle),
            key.file_type,
            &remote,
            "part",
            size,
        )
        .await
        .unwrap();
        let part = NarthexPartKey {
            generation: key.file_id,
            part_id: 0,
            samples_location: None,
        };
        PartArea::new(reader, Some(cache), part, 0..size, SliceKind::Index)
    };
    let query = area(
        CacheStrategy::EnableAll(manager.clone())
            .narthex_cache()
            .unwrap(),
    )
    .await;
    let merge = area(NarthexCache::series_merge(&manager).unwrap()).await;
    // An unaligned window must bypass the cache to avoid re-reading its neighbors.
    for range in [1..size, 0..size - 1] {
        assert!(
            merge
                .cached_ranges(std::slice::from_ref(&range), None)
                .await
                .unwrap()
                .is_none()
        );
    }
    let middle = 2 * edge..size - edge;
    query
        .cached_ranges(&[0..edge, middle.clone()], None)
        .await
        .unwrap()
        .unwrap();

    for resident in [true, false] {
        if !resident {
            local.delete(&disk.cache_file_path(key)).await.unwrap();
        }
        // A cached edge shortens the read. A fully cached range skips storage.
        for (window, expected) in [
            (middle.start..size, edge),
            (edge..middle.end, edge),
            (middle.clone(), 0),
        ] {
            let (result, fetched) = merge.read_payload(window.clone()).await.unwrap();
            assert!(
                result.as_ref() == &bytes[window.start as usize..window.end as usize],
                "wrong payload for {window:?} with resident={resident}"
            );
            assert_eq!(fetched, expected);
        }

        // With a cached prefix the page reader coalesces both holes locally.
        // Without the prefix the local reader serves the whole window directly.
        for start in [0, edge] {
            local_reads.clear();
            remote_reads.clear();
            let mut merge = merge.clone();
            let io = crate::read::scan_util::SourceIoRef::default();
            merge.reader = merge.reader.with_io(Some(io.clone()));
            let (result, fetched) = merge.read_payload(start..size).await.unwrap();
            let io = io.lock().unwrap();
            assert_eq!(io.write_cache.bytes, if resident { fetched } else { 0 });
            assert_eq!(io.store.bytes, if resident { 0 } else { fetched });
            assert_eq!(io.page_hits > 0, !resident || start == 0);
            assert_eq!(io.page_misses > 0, !resident || start == 0);
            assert!(
                result.as_ref() == &bytes[start as usize..],
                "wrong payload from {start} with resident={resident}"
            );
            let direct = resident && start == edge;
            assert_eq!(fetched, if direct { size - edge } else { 2 * edge });
            if resident {
                let local = local_reads.take();
                assert_eq!(local.len(), 1);
                let range = local[0].1;
                assert_eq!((range.offset(), range.size()), (edge, Some(size - edge)));
                assert!(remote_reads.take().is_empty());
            } else {
                let mut ranges = remote_reads
                    .take()
                    .iter()
                    .map(|(_, r)| (r.offset(), r.size().unwrap()))
                    .collect::<Vec<_>>();
                ranges.sort_unstable();
                if coalesce_remote {
                    assert_eq!(ranges, [(edge, size - edge)]);
                } else {
                    assert_eq!(ranges, [(edge, edge), (middle.end, edge)]);
                }
            }
        }
    }
}

/// A merge consumes every chunk of every part, and a part's chunks are contiguous, so the
/// exact-key stream reads payload windows: store reads must track the payload size, not
/// the number of column chunks.
#[tokio::test]
async fn full_key_reader_reads_payload_windows_not_column_chunks() {
    let store = store();
    let meta = metadata();
    let format = ColumnarSeriesFormat {
        block_rows: 1,
        ..Default::default()
    };
    // 40 single-row blocks with six chunks each: TSID, row count, both time bounds and
    // both tags. Reading per chunk would cost 40 x 6 store reads.
    let keys: Vec<_> = (0..40)
        .map(|i| new_sparse_primary_key(&[&format!("host-{i:03}"), "west"], &meta, 1, i))
        .collect();
    let handle = build(&format, &store, &[batch(&keys, false, 0)]).await;

    let (store, reads) = record_reads(store);
    let reader = super::reader::ColumnarReader::open(store, handle, &region_dir())
        .await
        .unwrap();
    let exact = reader
        .read_full_keys(entry().time_range)
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert_eq!(exact.len(), keys.len());
    for ((key, count, _, _), expected) in exact.iter().zip(&keys) {
        assert_eq!(key.bytes(), expected.as_slice());
        assert_eq!(*count, 1);
    }
    // One payload window plus the part's framing and root page.
    let reads = reads.take();
    assert!(
        reads.len() <= 6,
        "expected payload windows instead of per-chunk reads, got {} reads for {} blocks",
        reads.len(),
        keys.len()
    );
}

#[tokio::test]
async fn series_merge_fetches_all_leaves_per_part() {
    let store = store();
    let meta = metadata();
    let format = ColumnarSeriesFormat {
        block_rows: 1,
        page_bytes: 64,
        compression: Compression::None,
        ..Default::default()
    };
    // The first leaf stores the long label in both bounds. Each later key has a small leaf.
    let mut keys: Vec<_> = (0..128)
        .map(|i| new_sparse_primary_key(&[&format!("host-{i:040}"), "west"], &meta, 1, i))
        .collect();
    let host = "x".repeat(1024 * 1024);
    keys[0] = new_sparse_primary_key(&[&host, "west"], &meta, 1, 0);
    let handle = build(&format, &store, &[batch(&keys, false, 0)]).await;

    let (observed, reads) = record_reads(store);
    let reader = super::reader::ColumnarReader::open(observed, handle, &region_dir())
        .await
        .unwrap();
    let catalog = reader.catalog();
    assert_eq!(catalog.files.len(), 1);
    let trailer = catalog.final_trailer;
    let leaves = trailer.payload_end..trailer.root.payload.offset;
    assert!(leaves.end - leaves.start > 2 * 1024 * 1024);
    reads.clear();
    let mut recorded = Vec::new();
    let mut stream = reader.read_full_keys(entry().time_range);
    for (i, expected) in keys.iter().enumerate() {
        let (key, rows, _, _) = stream.try_next().await.unwrap().unwrap();
        assert_eq!(key.bytes(), expected.as_slice());
        assert_eq!(rows, 1);
        if i == 0 {
            // All leaf bytes are available before the merge yields its first key.
            recorded.extend(reads.take());
            assert_reads_tile(&recorded, leaves.clone());
        }
    }
    assert!(stream.try_next().await.unwrap().is_none());
    recorded.extend(reads.take());
    assert_reads_tile(&recorded, leaves.clone());
    assert!(
        recorded
            .iter()
            .filter(|(_, r)| leaves.contains(&r.offset()))
            .count()
            < keys.len()
    );
}

/// A chunk that straddles a read window must be transferred once: the resident prefix is
/// reused and only the missing tail is read.
#[tokio::test]
async fn full_key_reader_reads_a_straddling_chunk_once() {
    let store = store();
    let meta = metadata();
    // One block whose tag chunk is larger than the read window, stored uncompressed so the
    // chunk size is predictable.
    let format = ColumnarSeriesFormat {
        block_rows: 8192,
        compression: codec::Compression::None,
        ..Default::default()
    };
    let keys: Vec<_> = (0..8192)
        .map(|i| {
            let label = format!("{i:08}{}", "y".repeat(192));
            new_sparse_primary_key(&[&label, ""], &meta, 1, i)
        })
        .collect();
    let handle = build(&format, &store, &[batch(&keys, false, 0)]).await;
    let catalog = manifest(&store, &handle).await;
    let payload = catalog.final_trailer.payload_end - super::metadata::HEADER_SIZE;
    // Well past the read window, so the tag chunk cannot fit in one fetch.
    assert!(payload > 1536 * 1024, "fixture payload is only {payload}");

    let manager = Arc::new(CacheManager::builder().page_cache_size(2 << 20).build());
    for cache in [None, NarthexCache::series_merge(&manager)] {
        let (store, reads) = record_reads(store.clone());
        let reader =
            super::reader::ColumnarReader::open_cached(store, handle.clone(), &region_dir(), cache)
                .await
                .unwrap();
        let exact = reader
            .read_full_keys(entry().time_range)
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(exact.len(), keys.len());
        for ((key, count, _, _), expected) in exact.iter().zip(&keys) {
            assert_eq!(key.bytes(), expected.as_slice());
            assert_eq!(*count, 1);
        }
        let end = catalog.final_trailer.payload_end;
        assert_reads_tile(&reads.take(), metadata::HEADER_SIZE..end);
    }
}

/// Checks that reads cover the requested area exactly once, regardless of completion order.
/// Excludes framing reads starting at offset zero, which can span the whole object.
fn assert_reads_tile(
    reads: &[(String, object_store::layers::mock::BytesRange)],
    area: std::ops::Range<u64>,
) {
    let mut ranges: Vec<std::ops::Range<u64>> = reads
        .iter()
        .filter(|(_, range)| range.offset() > 0)
        .map(|(_, range)| {
            let size = range
                .size()
                .unwrap_or_else(|| panic!("read without an explicit size: {range:?}"));
            let start = range.offset().max(area.start);
            start..(range.offset() + size).min(area.end)
        })
        .filter(|range| !range.is_empty())
        .collect();
    ranges.sort_unstable_by_key(|range| range.start);
    let mut cursor = area.start;
    for range in &ranges {
        assert_eq!(
            range.start, cursor,
            "ranges overlap or skip bytes at {cursor}: {ranges:?}"
        );
        cursor = range.end;
    }
    assert_eq!(cursor, area.end, "incomplete coverage: {ranges:?}");
}

#[tokio::test]
async fn small_multi_table_blocks_use_uncompressed_columns_and_round_trip() {
    let meta = metadata();
    let store = store();
    let format = ColumnarSeriesFormat::default();
    let file = entry();
    let dir = &region_dir();
    let ts = Timestamp::new_millisecond(1_000);
    let mut writer = format
        .narthex_writer(meta.clone(), store.clone(), file.file_id, dir)
        .unwrap();

    // 40 tiny per-table micro-blocks (3 series each -> inline DictionaryBuilder + Compression::None)
    // followed by 1 larger table block (200 series -> spills DictionaryBuilder + uses Compression::Zstd).
    let mut expected_rows = Vec::new();
    for table_id in 1..=40u32 {
        for tsid in 1..=3u64 {
            let tag0 = format!("h{tsid}");
            let tag1 = format!("e{}", table_id % 5);
            let key = new_sparse_primary_key(&[&tag0, &tag1], &meta, table_id, tsid);
            writer.append_key(&key, 2, ts, ts).await.unwrap();
            expected_rows.push((table_id, tsid, tag0, tag1));
        }
    }
    for tsid in 1..=200u64 {
        let tag0 = format!("host-large-{tsid:04}");
        let tag1 = format!("env-large-{:02}", tsid % 16);
        let key = new_sparse_primary_key(&[&tag0, &tag1], &meta, 100, tsid);
        writer.append_key(&key, 5, ts, ts).await.unwrap();
        expected_rows.push((100, tsid, tag0, tag1));
    }

    let handle = handle_of(file, writer).await;
    let reader = super::reader::ColumnarReader::open(store.clone(), handle.clone(), dir)
        .await
        .unwrap();

    // Tiny per-table blocks keep raw columns; the 200-series block crosses
    // MIN_ZSTD_COLUMN_BYTES and keeps Zstd. Both are decoded from the same leaf.
    let catalog = reader.catalog();
    let bytes = store.read(&part_path(&handle, 0)).await.unwrap().to_bytes();
    let trailer = catalog.final_trailer;
    let root = trailer.root.payload;
    let page = metadata::Page::decode(
        &root
            .unpack(&bytes[root.offset as usize..root.end().unwrap() as usize])
            .unwrap(),
        &trailer.root,
        trailer.depth,
        trailer.payload_end,
        &catalog.tags,
        catalog.time_bounds.is_some(),
    )
    .unwrap();
    let blocks = page.blocks().unwrap();
    assert_eq!(blocks.len(), 41);
    for block in blocks {
        let expected = if block.table_id == 100 {
            Compression::Zstd
        } else {
            Compression::None
        };
        for column in &block.columns {
            assert_eq!(
                column.payload.compression, expected as u16,
                "table {} column {}",
                block.table_id, column.name
            );
        }
    }

    let mut actual_rows = Vec::new();
    let mut stream = reader
        .read(request(&[
            crate::series_index::TABLE_ID_COLUMN,
            TSID_COLUMN,
            "tag_0",
            "tag_1",
        ]))
        .unwrap();
    while let Some(batch) = stream.try_next().await.unwrap() {
        let table_ids = batch
            .column(0)
            .as_any()
            .downcast_ref::<datatypes::arrow::array::UInt32Array>()
            .unwrap();
        let tsids = batch
            .column(1)
            .as_any()
            .downcast_ref::<datatypes::arrow::array::UInt64Array>()
            .unwrap();
        let tag0 = batch
            .column(2)
            .as_any()
            .downcast_ref::<datatypes::arrow::array::StringArray>()
            .unwrap();
        let tag1 = batch
            .column(3)
            .as_any()
            .downcast_ref::<datatypes::arrow::array::StringArray>()
            .unwrap();
        for row in 0..batch.num_rows() {
            actual_rows.push((
                table_ids.value(row),
                tsids.value(row),
                tag0.value(row).to_string(),
                tag1.value(row).to_string(),
            ));
        }
    }
    assert_eq!(actual_rows, expected_rows);
}

/// Synthetic tag-decode benchmark: four overlapping inputs with high-cardinality
/// tags and 1% churn each. Run explicitly with --ignored --nocapture.
#[tokio::test]
#[ignore]
async fn benchmark_tag_dictionary_decode() {
    common_telemetry::init_default_ut_logging();
    const SERIES: u64 = 200_000;
    let meta = metadata();
    let env = TestEnv::new().await;
    let store = store();
    let layer = series_layer(&env, store.clone());
    let dir = layer.build_region_dir(meta.region_id);
    let format = ColumnarSeriesFormat::default();
    let ts = Timestamp::new_millisecond(0);
    let mut inputs = Vec::new();
    for input in 0..4 {
        let first = input * SERIES / 100;
        let file = entry();
        let mut writer = format
            .narthex_writer(meta.clone(), store.clone(), file.file_id, &dir)
            .unwrap();
        for id in first..first + SERIES {
            let host = format!("host-{:06}.cluster.local:9100", id / 4);
            let pod = format!("app-{:08x}-{id}", id.wrapping_mul(0x9e37_79b9));
            let key = new_sparse_primary_key(&[&host, &pod], &meta, 1, id);
            writer.append_key(&key, 1, ts, ts).await.unwrap();
        }
        inputs.push(handle_of(file, writer).await);
    }

    let runs = 7;
    let mut merge = Vec::with_capacity(runs);
    let mut read = Vec::with_capacity(runs);
    for _ in 0..runs {
        let started = std::time::Instant::now();
        narthex::write_series(&layer, None, meta.clone(), &inputs)
            .await
            .unwrap();
        merge.push(started.elapsed());

        let started = std::time::Instant::now();
        for input in &inputs {
            let reader = super::reader::ColumnarReader::open(store.clone(), input.clone(), &dir)
                .await
                .unwrap();
            let rows = reader
                .read(request(&[TSID_COLUMN, "tag_0", "tag_1"]))
                .unwrap()
                .try_fold(0, |rows, batch| async move { Ok(rows + batch.num_rows()) })
                .await
                .unwrap();
            assert_eq!(rows, SERIES as usize);
        }
        read.push(started.elapsed());
    }
    merge.sort();
    read.sort();
    common_telemetry::info!(
        "merge 4x{SERIES} p50={:?}, read 4x{SERIES} with tags p50={:?}",
        merge[runs / 2],
        read[runs / 2]
    );
}
