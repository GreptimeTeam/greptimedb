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

//! Lossless codecs, selective time navigation, corruption and artifact lifecycle.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use datatypes::arrow::array::{
    Array, ArrayRef, BinaryArray, BinaryDictionaryBuilder, Float64Array, UInt8Array, UInt64Array,
};
use datatypes::arrow::datatypes::{DataType, Field, Schema, UInt32Type};
use datatypes::arrow::record_batch::RecordBatch;
use datatypes::prelude::ConcreteDataType;
use futures::TryStreamExt;
use object_store::ObjectStore;
use object_store::layers::mock::{self, MockLayerBuilder, oio};
use store_api::codec::PrimaryKeyEncoding;
use store_api::metadata::RegionMetadataRef;
use store_api::storage::{FileId, RegionId};

use super::metadata::{Bounds, Group, HEADER_SIZE, Page, PayloadReference, TAIL_TRAILER_SIZE};
use super::*;
#[cfg(feature = "enterprise")]
use crate::cache::columnar::SliceKind;
#[cfg(feature = "enterprise")]
use crate::cache::remote_cache::CacheSlice;
use crate::series_index::columnar::codec as columnar_codec;
use crate::series_index::format::{
    FormatWriter, MergeSamples, PutSequence, SampleSelection, SampleTimestamps, SamplesBatch,
    SamplesFormatReader, SamplesReadRequest,
};
use crate::series_index::identity::ExactSeriesKey;
use crate::sst::file::{
    FileFormat, FileHandle, FileMeta, NarthexSamplePartMeta, NarthexSamplesMeta, RegionFileId,
};
use crate::sst::location;
use crate::test_util::new_noop_file_purger;
use crate::test_util::sst_util::{
    ReadRangeRecorder, new_sparse_primary_key, record_reads, record_reads_with,
    sst_region_metadata_with_encoding,
};

type Sample = (u32, u64, i64, u64, u8, Option<u64>);
fn metadata() -> RegionMetadataRef {
    let mut m = sst_region_metadata_with_encoding(PrimaryKeyEncoding::Sparse);
    m.column_metadatas
        .iter_mut()
        .find(|c| c.column_id == 2)
        .unwrap()
        .column_schema
        .data_type = ConcreteDataType::float64_datatype();
    Arc::new(m)
}

#[test]
fn sample_id_runs_compare_ids_across_dictionary_entries() {
    let a = MetricSeriesId {
        table_id: 1,
        tsid: 7,
    };
    let b = MetricSeriesId {
        table_id: 2,
        tsid: 7,
    };
    let values = BinaryArray::from_iter_values([a, a, b].map(encode_metric_prefix));
    let ids = SampleIds::new(&values).unwrap();
    assert_eq!(ids.run(0, 3).unwrap(), (a, 2));
    let keys = DictionaryArray::<UInt32Type>::new(
        UInt32Array::from(vec![1, 1, 0, 0, 2]),
        Arc::new(values),
    );
    let ids = SampleIds::new(&keys).unwrap();
    assert_eq!(ids.run(0, 5).unwrap(), (a, 4));
    assert_eq!(ids.run(1, 3).unwrap(), (a, 3));
    assert_eq!(ids.run(4, 5).unwrap(), (b, 5));

    // A dictionary index change must still validate its referenced value.
    let prefix = encode_metric_prefix(a);
    for invalid in [None, Some(&prefix[..prefix.len() - 1])] {
        let keys = DictionaryArray::<UInt32Type>::new(
            UInt32Array::from(vec![0, 0, 1]),
            Arc::new(BinaryArray::from(vec![Some(prefix.as_slice()), invalid])),
        );
        let ids = SampleIds::new(&keys).unwrap();
        assert_eq!(ids.run(0, 2).unwrap(), (a, 2));
        assert!(ids.run(0, 3).is_err());
    }
}

#[test]
fn test_narthex_requires_one_value_field() {
    use crate::region::options::RegionOptions;
    use crate::sst::FormatType;

    for field_count in [0, 1, 2] {
        let mut metadata = metadata().as_ref().clone();
        let field = metadata.field_columns().next().unwrap().clone();
        metadata
            .column_metadatas
            .retain(|column| column.semantic_type != api::v1::SemanticType::Field);
        for i in 0..field_count {
            let mut column = field.clone();
            column.column_id = 100 + i;
            column.column_schema.name = format!("value_{i}");
            metadata.column_metadatas.push(column);
        }
        let metadata = store_api::metadata::RegionMetadataBuilder::from_existing(metadata)
            .build()
            .unwrap();
        let options = RegionOptions {
            sst_format: Some(FormatType::Narthex),
            ..Default::default()
        };
        let result = options.validate_schema(&metadata);
        if field_count == 1 {
            result.unwrap();
        } else {
            assert!(
                result
                    .unwrap_err()
                    .to_string()
                    .contains("exactly one value field")
            );
        }
        let parquet_options = RegionOptions {
            sst_format: Some(FormatType::Flat),
            ..Default::default()
        };
        parquet_options.validate_schema(&metadata).unwrap();
    }
}

/// A row-level rewrite needs the counts, bounds and labels of a decoded block together.
///
/// Reading only the identities leaves `counts` empty and `bounds` absent, which panicked the
/// first filtered bulk flush that had to rebuild a block.
#[test]
fn bulk_series_block_exposes_counts_bounds_and_labels() {
    let metadata = metadata();
    let keys = vec![
        new_sparse_primary_key(&["a", "x"], &metadata, 1, 11),
        new_sparse_primary_key(&["b", "y"], &metadata, 1, 12),
    ];
    let times = vec![3_600_000, 3_660_000];
    let batch = keyed_batch(&metadata, &keys, &times, true);
    let mut writer = writer::SamplesWriter::memory(metadata.clone(), Default::default()).unwrap();
    writer.push_memory(&batch).unwrap();
    let part = writer.finish_memory().unwrap();

    let decoded = part.series().block(0).unwrap();
    assert_eq!(vec![11, 12], decoded.tsids);
    assert_eq!(vec![1, 1], decoded.counts);
    assert_eq!(
        (
            common_time::Timestamp::new(3_600_000, common_time::timestamp::TimeUnit::Millisecond),
            common_time::Timestamp::new(3_600_000, common_time::timestamp::TimeUnit::Millisecond)
        ),
        decoded.time_range(0)
    );
    assert_eq!(
        (
            common_time::Timestamp::new(3_660_000, common_time::timestamp::TimeUnit::Millisecond),
            common_time::Timestamp::new(3_660_000, common_time::timestamp::TimeUnit::Millisecond)
        ),
        decoded.time_range(1)
    );
    assert_eq!(keys[0], decoded.sparse_key(0).unwrap());
    assert_eq!(keys[1], decoded.sparse_key(1).unwrap());
}

#[tokio::test]
async fn encoded_bulk_accepts_appended_tags_but_not_reordered_tags() {
    use store_api::metadata::RegionMetadataBuilder;

    use crate::series_index::columnar::writer::ColumnarWriter;

    let old = metadata();
    let key = new_sparse_primary_key(&["a", "x"], &old, 1, 11);
    let batch = keyed_batch(&old, &[key], &[1000], true);
    let mut samples = writer::SamplesWriter::memory(old.clone(), Default::default()).unwrap();
    samples.push_memory(&batch).unwrap();
    let part = samples.finish_memory().unwrap();

    let mut tag = old.column_by_id(0).unwrap().clone();
    tag.column_id = 42;
    tag.column_schema.name = "new_label".to_string();
    let mut pk = old.primary_key.clone();
    pk.push(tag.column_id);
    let mut builder = RegionMetadataBuilder::from_existing((*old).clone());
    builder.push_column_metadata(tag).primary_key(pk);
    let mut extended = builder.build().unwrap();
    let writer = |meta| {
        ColumnarWriter::new(
            Default::default(),
            Arc::new(meta),
            store(),
            FileId::random(),
            "test",
        )
        .unwrap()
    };
    writer(extended.clone())
        .append_blocks(part.series())
        .await
        .unwrap();
    extended.primary_key.swap(2, 3);
    assert!(writer(extended).append_blocks(part.series()).await.is_err());
}

/// A block that mixes a covered series with a new one is rebuilt row by row.
#[tokio::test]
async fn bulk_series_rewrites_a_mixed_part() {
    use crate::access_layer::AccessLayer;
    use crate::series_index::cache::{
        SeriesIndexCache, SeriesSelection, SeriesWriteDecision, SeriesWriteFilter,
    };
    use crate::sst::file::UncommittedSsts;
    use crate::test_util::TestEnv;
    use store_api::region_request::PathType;

    let mut env = TestEnv::new().await;
    let layer = std::sync::Arc::new(AccessLayer::new(
        "test",
        PathType::Bare,
        env.init_object_store_manager(),
        env.get_puffin_manager(),
        env.get_intermediate_manager(),
    ));
    let metadata = metadata();
    let keys = vec![
        new_sparse_primary_key(&["a", "x"], &metadata, 1, 11),
        new_sparse_primary_key(&["b", "y"], &metadata, 1, 12),
    ];
    let base = 1_000;
    let batch = keyed_batch(&metadata, &keys, &[base, base], true);
    let mut writer = writer::SamplesWriter::memory(metadata.clone(), Default::default()).unwrap();
    writer.push_memory(&batch).unwrap();
    let part = writer.finish_memory().unwrap();
    let time_range = (
        common_time::Timestamp::new(base, common_time::timestamp::TimeUnit::Millisecond),
        common_time::Timestamp::new(base, common_time::timestamp::TimeUnit::Millisecond),
    );

    // The first series already covers the bucket, so only the second one is written.
    let cache = SeriesIndexCache::new(1 << 20, 21_600, "datanode").unwrap();
    let bounds = cache
        .bucket()
        .bounds(0, common_time::timestamp::TimeUnit::Millisecond)
        .unwrap();
    let scope = cache.acquire_scope(7, 0, 0).unwrap();
    let filter = SeriesWriteFilter::new(cache.clone(), scope, bounds);
    let mut delta = filter.new_delta();
    filter.record(
        &mut delta,
        crate::series_index::MetricSeriesId {
            table_id: 1,
            tsid: 11,
        },
        SeriesWriteDecision::WriteCover,
    );
    cache.commit_written(&delta);

    let guard = UncommittedSsts::new(metadata.region_id, layer.clone(), None);
    let output = crate::sst::narthex::write_bulk_series(
        &layer,
        None,
        metadata,
        &part,
        time_range,
        &guard,
        SeriesSelection::new(filter),
        #[cfg(feature = "enterprise")]
        None,
        #[cfg(feature = "enterprise")]
        None,
    )
    .await
    .unwrap();

    let index = output.series.expect("the new series keeps an index");
    assert_eq!(1, index.num_series);
    let delta = output.delta.expect("the new series is recorded");
    assert!(delta.covered().is_empty());
    assert_eq!(
        vec![crate::series_index::MetricSeriesId {
            table_id: 1,
            tsid: 12
        }],
        delta.tight()
    );
}

/// A staged bulk part shorter than the encoder announced fails its upload before the
/// object becomes authoritative, and nothing reaches the shared cache.
#[cfg(feature = "enterprise")]
#[tokio::test]
async fn bulk_upload_rejects_a_short_staged_part() {
    use crate::cache::file_cache::{FileType, IndexKey};
    use crate::cache::remote_cache::RemoteWriteContext;
    use crate::cache::test_util::{InMemoryRemoteCache, finished_size};
    use crate::test_util::TestEnv;

    let env = TestEnv::new().await;
    let metadata = metadata();
    let rows = [(1, 1, 1_000, 1, 1, Some(1))];
    let mut writer = writer::SamplesWriter::memory(metadata.clone(), Default::default()).unwrap();
    writer.push_memory(&batch(&metadata, &rows, true)).unwrap();
    let part = writer.finish_memory().unwrap();
    assert_eq!(1, part.parts().len());
    let expected = part.parts()[0].bytes.len() as u64;
    let key = IndexKey::new(metadata.region_id, part.file_id(), FileType::Samples(0));

    // Only the staged object of this key is shortened; any other stat stays untouched.
    let local = ObjectStore::new(object_store::services::Memory::default()).unwrap();
    let truncating = local.clone();
    let filename = key.to_string();
    let layer = MockLayerBuilder::default()
        .stat_interceptor(Arc::new(move |path: &str| {
            let truncate = path.ends_with(&filename);
            let store = truncating.clone();
            let path = path.to_string();
            Box::pin(async move {
                if truncate {
                    store
                        .write(&path, bytes::Bytes::from_static(b"short"))
                        .await
                        .unwrap();
                }
            }) as std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>>
        }))
        .build()
        .unwrap();
    let write_cache = env
        .create_write_cache(
            local.clone().layer(layer),
            common_base::readable_size::ReadableSize::mb(8),
        )
        .await;
    let cache_path = write_cache.file_cache().cache_file_path(key);

    // The shared cache authorizes this file's window, so the part is offered to it too.
    let end = common_time::Timestamp::new_millisecond(59_999);
    let memory = Arc::new(InMemoryRemoteCache::default());
    let ctx = RemoteWriteContext::for_narthex_at(memory.clone(), None, metadata.region_id, 60, end)
        .unwrap();
    let remote = store();
    let prefix = location::narthex_samples_dir(REGION_DIR, part.file_id());
    let error = part
        .upload(
            &remote,
            &prefix,
            metadata.region_id,
            Some(write_cache.as_ref()),
            false,
            Some(bulk::NarthexPartWriteThrough {
                ctx: &ctx,
                file_time_end: end,
                cancellation: None,
            }),
        )
        .await
        .expect_err("a short staged part must fail its upload");
    match error {
        crate::error::Error::Upload { error, .. } => {
            assert_eq!(std::io::ErrorKind::InvalidData, error.kind());
            assert!(
                error.to_string().contains(&format!("5 of {expected}")),
                "{error}"
            );
        }
        other => panic!("unexpected error: {other}"),
    }

    // The shared copy was offered, then settled without finishing, and nothing was shared.
    assert!(
        memory.opened_streams() > 0,
        "the upload must offer the part to the cache"
    );
    memory.assert_nothing_published().await;
    assert!(
        memory
            .streams()
            .iter()
            .all(|stream| finished_size(stream).is_none()),
        "an unverified part must never finish its shared copy"
    );
    let path = location::narthex_part_path(&prefix, 0, "samples");
    assert!(!remote.exists(&path).await.unwrap());
    assert!(!write_cache.file_cache().contains_key(&key));
    assert!(
        !local.exists(&cache_path).await.unwrap(),
        "the known-bad staged copy is gone"
    );
}

/// A cancelled resident upload still reaches the store, but its shared copy ends without a
/// `Finish`, so the cache never publishes the part.
#[cfg(feature = "enterprise")]
#[tokio::test]
async fn bulk_upload_cancels_its_resident_cache_copy() {
    use crate::cache::remote_cache::RemoteWriteContext;
    use crate::cache::test_util::{InMemoryRemoteCache, finished_size};
    use tokio_util::sync::CancellationToken;

    let metadata = metadata();
    let rows = [(1, 1, 1_000, 1, 1, Some(1))];
    let mut writer = writer::SamplesWriter::memory(metadata.clone(), Default::default()).unwrap();
    writer.push_memory(&batch(&metadata, &rows, true)).unwrap();
    let part = writer.finish_memory().unwrap();
    assert_eq!(1, part.parts().len());

    let end = common_time::Timestamp::new_millisecond(59_999);
    let memory = Arc::new(InMemoryRemoteCache::default());
    let cancellation = CancellationToken::new();
    // The stream is cancelled as soon as it opens, so the upload below finishes the part in
    // the store and then finds its copy already cancelled.
    memory.cancel_when_a_stream_opens(cancellation.clone());
    let ctx = RemoteWriteContext::for_narthex_at(memory.clone(), None, metadata.region_id, 60, end)
        .unwrap();
    let remote = store();
    let prefix = location::narthex_samples_dir(REGION_DIR, part.file_id());

    // Awaiting the upload directly guarantees the post-upload check runs.
    part.upload(
        &remote,
        &prefix,
        metadata.region_id,
        None,
        false,
        Some(bulk::NarthexPartWriteThrough {
            ctx: &ctx,
            file_time_end: end,
            cancellation: Some(&cancellation),
        }),
    )
    .await
    .unwrap();

    let path = location::narthex_part_path(&prefix, 0, "samples");
    // The store accepted the part even though its shared copy was cancelled.
    assert!(remote.exists(&path).await.unwrap());
    assert_eq!(memory.opened_streams(), 1);
    memory.assert_nothing_published().await;
    assert_eq!(
        memory.take_bypass_outcomes(),
        vec![("narthex_samples", "cancelled")]
    );
    for stream in memory.streams() {
        assert_eq!(finished_size(&stream), None);
    }
}

#[test]
fn bulk_part_skips_blocks_rejected_by_primary_key() {
    use crate::memtable::MemScanMetrics;
    use crate::memtable::bulk::context::BulkIterContext;
    use crate::memtable::bulk::part_reader::{BatchSource, BulkPartBatchIter};

    let metadata = metadata();

    let mut keys = Vec::new();
    let mut times = Vec::new();
    for (tsid, tags, rows) in [
        (1, ["a", "x"], 40),
        (2, ["b", "x"], 100),
        (3, ["a", "y"], 60),
    ] {
        let key = new_sparse_primary_key(&tags, &metadata, 1, tsid);
        keys.extend(std::iter::repeat_n(key, rows));
        times.extend(0..rows as i64);
    }
    let batch = keyed_batch(&metadata, &keys, &times, true);
    let mut writer = writer::SamplesWriter::memory(metadata.clone(), Default::default()).unwrap();
    writer.push_memory(&batch).unwrap();
    let mut part = writer.finish_memory().unwrap();
    // An unknown value encoding makes the block fail to decode, so reading succeeds only
    // if the filter skips it before decoding.
    let artifact = Arc::get_mut(&mut part.0).unwrap();
    let corrupted = artifact
        .blocks
        .iter_mut()
        .filter(|(_, block)| block.id.tsid == 2)
        .flat_map(|(_, block)| block.columns.iter_mut().filter(|c| c.role == 4))
        .map(|column| column.payload.encoding = u16::MAX)
        .count();
    assert_eq!(1, corrupted);

    let read = |tag_0: Option<&str>| {
        let predicate = tag_0.map(|v| {
            table::predicate::Predicate::new(vec![
                datafusion_expr::col("tag_0").eq(datafusion_expr::lit(v)),
            ])
        });
        let context = Arc::new(
            BulkIterContext::new(
                metadata.clone(),
                None,
                predicate,
                false,
                crate::sst::parquet::DEFAULT_READ_BATCH_SIZE,
            )
            .unwrap(),
        );
        let metrics = MemScanMetrics::default();
        let rows = BulkPartBatchIter::with_source(
            BatchSource::Narthex(part.blocks(batch.schema())),
            context,
            None,
            3,
            Some(metrics.clone()),
        )
        .map(|batch| batch.map(|batch| batch.num_rows()))
        .sum::<crate::error::Result<usize>>();
        (rows.ok(), metrics.data().prefilter_rows_filtered)
    };

    assert_eq!((Some(100), 100), read(Some("a")));
    assert_eq!((Some(0), 200), read(Some("c")));
    assert_eq!(None, read(Some("b")).0);
    assert_eq!(None, read(None).0);
}

#[test]
fn bulk_blocks_seek_moves_past_a_filter_error() {
    let metadata = metadata();
    let mut keys = vec![new_sparse_primary_key(&["a", "x"], &metadata, 1, 1); 40];
    keys.extend(vec![
        new_sparse_primary_key(&["b", "x"], &metadata, 1, 2);
        100
    ]);
    let times = (0..40).chain(0..100).collect::<Vec<i64>>();
    let batch = keyed_batch(&metadata, &keys, &times, true);
    let mut writer = writer::SamplesWriter::memory(metadata, Default::default()).unwrap();
    writer.push_memory(&batch).unwrap();
    let mut blocks = writer.finish_memory().unwrap().blocks(batch.schema());

    blocks
        .seek(&mut |_, _| Err(crate::series_index::columnar::invalid("filter error")))
        .unwrap_err();
    assert!(blocks.seek(&mut |_, _| Ok(true)).unwrap());
    assert_eq!(100, blocks.decode().unwrap().num_rows());
    assert!(!blocks.seek(&mut |_, _| Ok(true)).unwrap());
}

#[test]
fn encoded_bulk_preserves_sparse_label_order_for_raw_consumers() {
    let metadata = metadata();
    // The first series has only tag_1. A newly encountered tag_0 precedes it
    // when the generic bulk iterator needs a raw dictionary for the second row.
    let mut first = Vec::new();
    mito_codec::row_converter::SparsePrimaryKeyCodec::schemaless()
        .encode_raw(1, 1, [(1, b"b".as_slice())], &mut first)
        .unwrap();
    let second = new_sparse_primary_key(&["a", "b"], &metadata, 1, 2);
    let batch = keyed_batch(&metadata, &[first, second.clone()], &[1, 2], true);
    let mut writer = writer::SamplesWriter::memory(metadata, Default::default()).unwrap();
    writer.push_memory(&batch).unwrap();
    let part = writer.finish_memory().unwrap();
    assert_eq!(
        part.series()
            .raw_key(part.0.blocks[1].1.id, &mut None)
            .unwrap(),
        second
    );
    assert!(part.0.blocks.iter().all(|(_, block)| block.key.length == 0));
}

#[test]
fn encoded_bulk_retains_only_table_local_tag_columns() {
    let metadata = metadata();
    let codec = mito_codec::row_converter::SparsePrimaryKeyCodec::schemaless();
    let mut keys = Vec::new();
    // Disjoint tag sets on two logical tables sharing a physical schema.
    for table in 1..=2 {
        for tsid in 0..256 {
            let mut key = Vec::new();
            let label = format!("instance-{tsid:04}.example.internal");
            codec
                .encode_raw(table, tsid, [(table - 1, label.as_bytes())], &mut key)
                .unwrap();
            keys.push(key);
        }
    }
    let batch = keyed_batch(&metadata, &keys, &vec![1; keys.len()], true);
    let mut writer = writer::SamplesWriter::memory(metadata, Default::default()).unwrap();
    writer.push_memory(&batch).unwrap();
    let part = writer.finish_memory().unwrap();
    let retained = part.series().size_bytes();
    let raw = keys.iter().map(Vec::len).sum::<usize>();
    assert!(
        retained < raw,
        "encoded series retain {retained} bytes for {raw} bytes of sparse keys"
    );
}

#[test]
fn memory_block_keeps_one_large_label_and_materializes_a_raw_dictionary_on_demand() {
    use datatypes::arrow::array::{DictionaryArray, UInt32Array};
    use datatypes::arrow::compute::take_record_batch;

    let metadata = metadata();
    let tag = "x".repeat(256 * 1024);
    let key = new_sparse_primary_key(&[&tag, "b"], &metadata, 1, 42);
    let row = keyed_batch(&metadata, std::slice::from_ref(&key), &[0], true);
    let half = take_record_batch(&row, &UInt32Array::from(vec![0; 4096])).unwrap();
    let format = ColumnarSamplesFormat {
        block_rows: MAX_ROWS,
        ..Default::default()
    };
    let mut writer = writer::SamplesWriter::memory(metadata, format).unwrap();
    writer.push_memory(&half).unwrap();
    writer.push_memory(&half).unwrap();
    let part = writer.finish_memory().unwrap();
    let batches = part.read(row.schema()).collect::<Result<Vec<_>>>().unwrap();
    let [block] = batches.as_slice() else {
        panic!("expected one block");
    };
    let keys = block
        .column(2)
        .as_any()
        .downcast_ref::<DictionaryArray<UInt32Type>>()
        .unwrap();
    assert_eq!(8192, keys.len());
    let values = keys
        .values()
        .as_any()
        .downcast_ref::<BinaryArray>()
        .unwrap();
    assert_eq!(1, values.len());
    assert_eq!(key.as_slice(), values.value(0));
}

fn store() -> ObjectStore {
    ObjectStore::new(object_store::services::Memory::default()).unwrap()
}
fn batch(meta: &RegionMetadataRef, rows: &[Sample], dictionary: bool) -> RecordBatch {
    let keys: Vec<_> = rows
        .iter()
        .map(|r| new_sparse_primary_key(&["a", "b"], meta, r.0, r.1))
        .collect();
    sample_batch(
        meta,
        &keys,
        rows.iter().map(|r| r.2).collect(),
        rows.iter().map(|r| r.3).collect(),
        rows.iter().map(|r| r.4).collect(),
        rows.iter().map(|r| r.5.map(f64::from_bits)).collect(),
        dictionary,
    )
}

/// Builds one sample batch from explicit sparse keys, so a test can give two
/// distinct series the same `tsid` and different labels.
fn keyed_batch(
    meta: &RegionMetadataRef,
    keys: &[Vec<u8>],
    times: &[i64],
    dictionary: bool,
) -> RecordBatch {
    sample_batch(
        meta,
        keys,
        times.to_vec(),
        vec![1; keys.len()],
        vec![0; keys.len()],
        vec![Some(0.0); keys.len()],
        dictionary,
    )
}

fn sample_batch(
    meta: &RegionMetadataRef,
    keys: &[Vec<u8>],
    times: Vec<i64>,
    sequences: Vec<u64>,
    operations: Vec<u8>,
    values: Vec<Option<f64>>,
    dictionary: bool,
) -> RecordBatch {
    let keys: ArrayRef = if dictionary {
        let mut builder = BinaryDictionaryBuilder::<UInt32Type>::new();
        for key in keys {
            builder.append(key).unwrap();
        }
        Arc::new(builder.finish())
    } else {
        Arc::new(BinaryArray::from_iter_values(
            keys.iter().map(Vec::as_slice),
        ))
    };
    let unit = meta
        .time_index_column()
        .column_schema
        .data_type
        .as_timestamp()
        .unwrap()
        .unit();
    let ts: ArrayRef = match unit {
        common_time::timestamp::TimeUnit::Second => {
            Arc::new(datatypes::arrow::array::TimestampSecondArray::from_iter_values(times))
        }
        common_time::timestamp::TimeUnit::Millisecond => {
            Arc::new(datatypes::arrow::array::TimestampMillisecondArray::from_iter_values(times))
        }
        common_time::timestamp::TimeUnit::Microsecond => {
            Arc::new(datatypes::arrow::array::TimestampMicrosecondArray::from_iter_values(times))
        }
        common_time::timestamp::TimeUnit::Nanosecond => {
            Arc::new(datatypes::arrow::array::TimestampNanosecondArray::from_iter_values(times))
        }
    };
    RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("field_0", DataType::Float64, true),
            Field::new("ts", ts.data_type().clone(), false),
            Field::new("__primary_key", keys.data_type().clone(), false),
            Field::new(SEQUENCE, DataType::UInt64, false),
            Field::new(OPERATION, DataType::UInt8, false),
        ])),
        vec![
            Arc::new(Float64Array::from_iter(values)),
            ts,
            keys,
            Arc::new(UInt64Array::from_iter_values(sequences)),
            Arc::new(UInt8Array::from_iter_values(operations)),
        ],
    )
    .unwrap()
}
const REGION_DIR: &str = "table/region/";

impl ColumnarSamplesFormat {
    pub(crate) fn writer(
        &self,
        metadata: RegionMetadataRef,
        store: ObjectStore,
        prefix: &str,
        file_id: FileId,
    ) -> Result<Box<dyn FormatWriter<Output = (u64, NarthexSamplesMeta)>>> {
        Ok(Box::new(writer::SamplesWriter::new(
            self.clone(),
            metadata,
            store,
            prefix,
            file_id,
        )?))
    }

    async fn reader(
        &self,
        store: ObjectStore,
        handle: FileHandle,
    ) -> Result<Box<dyn SamplesFormatReader>> {
        Ok(Box::new(
            reader::SamplesReader::open(store, handle, REGION_DIR).await?,
        ))
    }
}

fn samples_handle(
    id: RegionFileId,
    parts: smallvec::SmallVec<[NarthexSamplePartMeta; 1]>,
) -> FileHandle {
    FileHandle::new(
        FileMeta {
            region_id: id.region_id(),
            file_id: id.file_id(),
            file_size: parts.iter().map(|p| p.file_size).sum(),
            format: FileFormat::NarthexSamples(Box::new(NarthexSamplesMeta { parts })),
            ..Default::default()
        },
        new_noop_file_purger(),
    )
}

fn sample_parts(handle: &FileHandle) -> &smallvec::SmallVec<[NarthexSamplePartMeta; 1]> {
    match &handle.meta_ref().format {
        FileFormat::NarthexSamples(meta) => &meta.parts,
        _ => panic!("expected samples"),
    }
}

async fn build(
    format: &ColumnarSamplesFormat,
    store: &ObjectStore,
    meta: RegionMetadataRef,
    batches: &[RecordBatch],
) -> FileHandle {
    build_samples(format, store, meta, batches, false).await
}

async fn build_legacy(
    format: &ColumnarSamplesFormat,
    store: &ObjectStore,
    meta: RegionMetadataRef,
    batches: &[RecordBatch],
) -> FileHandle {
    build_samples(format, store, meta, batches, true).await
}

async fn build_samples(
    format: &ColumnarSamplesFormat,
    store: &ObjectStore,
    meta: RegionMetadataRef,
    batches: &[RecordBatch],
    legacy: bool,
) -> FileHandle {
    let file_id = FileId::random();
    let prefix = location::narthex_samples_dir(REGION_DIR, file_id);
    let new = if legacy {
        writer::SamplesWriter::legacy
    } else {
        writer::SamplesWriter::new
    };
    let mut writer = Box::new(
        new(
            format.clone(),
            meta.clone(),
            store.clone(),
            &prefix,
            file_id,
        )
        .unwrap(),
    );
    for batch in batches {
        writer.write(batch).await.unwrap();
    }
    let (file_size, samples) = writer.finish().await.unwrap();
    let handle = samples_handle(RegionFileId::new(meta.region_id, file_id), samples.parts);
    assert_eq!(file_size, handle.meta_ref().file_size);
    handle
}

async fn upload_memory_part(
    store: &ObjectStore,
    region_id: RegionId,
    part: &super::bulk::NarthexBulkPart,
) -> FileHandle {
    let prefix = location::narthex_samples_dir(REGION_DIR, part.file_id());
    part.upload(
        store,
        &prefix,
        region_id,
        None,
        false,
        #[cfg(feature = "enterprise")]
        None,
    )
    .await
    .unwrap();
    samples_handle(
        RegionFileId::new(region_id, part.file_id()),
        part.parts()
            .iter()
            .map(NarthexSamplePartMeta::from)
            .collect(),
    )
}

fn part_tail_size(bytes: &[u8]) -> usize {
    let (index, descriptor) =
        metadata::decode_tail_trailer(&bytes[bytes.len() - TAIL_TRAILER_SIZE..]).unwrap();
    index as usize + descriptor as usize + TAIL_TRAILER_SIZE
}

fn encode_tail(manifest: &Manifest, part: u32, groups: &[Group]) -> Vec<u8> {
    let descriptor = super::PartDescriptor {
        file_id: manifest.file_id,
        schema: &manifest.schema,
        part: manifest.files[part as usize].clone(),
        use_file_sequence: false,
    };
    metadata::encode_part_tail(groups, &serde_json::to_vec(&descriptor).unwrap())
}

/// Replaces a single part and updates its recorded sizes.
async fn rewrite_part(store: &ObjectStore, handle: FileHandle, bytes: Vec<u8>) -> FileHandle {
    rewrite_numbered_part(store, handle, 0, bytes).await
}

async fn rewrite_numbered_part(
    store: &ObjectStore,
    handle: FileHandle,
    part: u32,
    bytes: Vec<u8>,
) -> FileHandle {
    let mut parts = sample_parts(&handle).clone();
    parts[part as usize] = NarthexSamplePartMeta {
        file_size: bytes.len() as u64,
        tail_size: part_tail_size(&bytes) as u64,
    };
    store
        .write(&sample_part_path(&handle, part), bytes)
        .await
        .unwrap();
    samples_handle(handle.file_id(), parts)
}

/// Return the logical bytes indexed by descriptor offsets in this fixture.
fn logical_key_area(group: &Group, bytes: &[u8]) -> Vec<u8> {
    let mut logical = bytes[..group.payload_end as usize].to_vec();
    let remaining = group.logical_key_end - group.payload_end;
    let count = remaining.div_ceil(super::key_pages::PAGE_BYTES as u64) as usize;
    let start = group.payload_end as usize;
    let sizes = &bytes[start..start + 4 * count];
    let mut position = start + sizes.len();
    for &entry in sizes.as_chunks::<4>().0 {
        let stored = u32::from_le_bytes(entry) as usize;
        let raw = &bytes[position..position + stored];
        let decoded =
            (group.logical_key_end as usize - logical.len()).min(super::key_pages::PAGE_BYTES);
        if stored == decoded {
            logical.extend_from_slice(raw);
        } else {
            logical.extend(zstd::bulk::decompress(raw, decoded).unwrap());
        }
        position += stored;
    }
    assert_eq!(group.key_end as usize, position);
    logical
}

fn part_groups(bytes: &[u8]) -> Vec<Group> {
    let start = bytes.len() - part_tail_size(bytes);
    let (directory, _) = metadata::decode_part_tail(&bytes[start..]).unwrap();
    metadata::decode_groups(directory, start as u64).unwrap()
}

/// Reads the descriptor and root page of a one-part artifact, plus the part's bytes. Tests
/// use it to inspect what the reader decodes and to rewrite a stored page.
async fn root_page(store: &ObjectStore, handle: &FileHandle) -> (Manifest, Group, Page, Vec<u8>) {
    let manifest = manifest(store, handle).await;
    assert_eq!(
        1,
        manifest.files.len(),
        "one part keeps the root page addressable"
    );
    let bytes = store
        .read(&sample_part_path(handle, 0))
        .await
        .unwrap()
        .to_bytes()
        .to_vec();
    let [trailer]: [Group; 1] = part_groups(&bytes).try_into().unwrap();
    assert_eq!(1, trailer.depth, "one leaf keeps the root page addressable");
    let start = trailer.root.payload.offset as usize;
    let stored = &bytes[start..start + trailer.root.payload.stored as usize];
    let page = Page::decode(
        &trailer.root.payload.unpack(stored).unwrap(),
        &trailer.root,
        trailer.depth,
        trailer.areas(),
        &manifest,
    )
    .unwrap();
    (manifest, trailer, page, bytes)
}

#[tokio::test]
async fn cached_sample_tails_resolve_parts_in_the_current_directory() {
    let store = store();
    let meta = metadata();
    let rows = [(1, 1, 0, 1, 1, Some(42))];
    let handle = build(
        &ColumnarSamplesFormat::default(),
        &store,
        meta.clone(),
        &[batch(&meta, &rows, true)],
    )
    .await;
    let strategy = crate::cache::CacheStrategy::EnableAll(Arc::new(
        crate::cache::CacheManager::builder()
            .sst_meta_cache_size(1024 * 1024)
            .build(),
    ));
    reader::SamplesReader::open_cached(
        store.clone(),
        handle.clone(),
        REGION_DIR,
        strategy.narthex_cache(),
    )
    .await
    .unwrap();

    let source = sample_part_path(&handle, 0);
    let other_dir = "other-region/";
    let target = location::narthex_part_path(
        &location::narthex_samples_dir(other_dir, handle.meta_ref().file_id),
        0,
        "samples",
    );
    store
        .write(&target, store.read(&source).await.unwrap().to_bytes())
        .await
        .unwrap();
    store.delete(&source).await.unwrap();

    let (store, reads) = record_reads(store);
    let reader =
        reader::SamplesReader::open_cached(store, handle, other_dir, strategy.narthex_cache())
            .await
            .unwrap();
    assert!(reads.take().is_empty(), "the tail should come from cache");
    let batches = reader
        .read(full_request())
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert_eq!(rows.as_slice(), collect_rows(&batches));
    assert!(reads.take().iter().all(|(path, _)| path == &target));
}

fn sample_part_path(handle: &FileHandle, part: u32) -> String {
    let prefix = location::narthex_samples_dir(REGION_DIR, handle.meta_ref().file_id);
    location::narthex_part_path(&prefix, part as usize, "samples")
}

async fn manifest(store: &ObjectStore, handle: &FileHandle) -> Manifest {
    let prefix = location::narthex_samples_dir(REGION_DIR, handle.meta_ref().file_id);
    let mut result: Option<Manifest> = None;
    for (index, part) in sample_parts(handle).iter().enumerate() {
        let path = location::narthex_part_path(&prefix, index, "samples");
        let bytes = store
            .read_with(&path)
            .range(part.file_size - part.tail_size..part.file_size)
            .await
            .unwrap()
            .to_bytes();
        let (_, json) = metadata::decode_part_tail(&bytes).unwrap();
        let descriptor: super::PartDescriptor<super::SamplesSchema> =
            serde_json::from_slice(json).unwrap();
        if let Some(result) = &mut result {
            result.files.push(descriptor.part);
        } else {
            result = Some(Manifest {
                file_id: descriptor.file_id,
                schema: descriptor.schema,
                files: vec![descriptor.part],
            });
        }
    }
    result.unwrap()
}
fn request(names: &[&str]) -> SamplesReadRequest {
    SamplesReadRequest {
        selection: SampleSelection::LegacyKeys,
        projection: names.iter().map(|n| n.to_string()).collect(),
        ..Default::default()
    }
}
fn full_request() -> SamplesReadRequest {
    request(&[
        TABLE_ID_COLUMN,
        TSID_COLUMN,
        "ts",
        SEQUENCE,
        OPERATION,
        "field_0",
    ])
}
async fn read_with_tail(
    rows: &[Sample],
    format: ColumnarSamplesFormat,
    legacy: bool,
) -> Vec<Sample> {
    let store = store();
    let meta = metadata();
    let input = batch(&meta, rows, true);
    let handle = if legacy {
        build_legacy(&format, &store, meta, &[input]).await
    } else {
        build(&format, &store, meta, &[input]).await
    };
    let reader = format.reader(store, handle).await.unwrap();
    let mut request = full_request();
    request.selection = select_ids(1, [7]);
    request.last_row_block_tail = true;
    let batches = reader
        .read(request)
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    collect_rows(&batches)
}

fn collect_rows(batches: &[SamplesBatch]) -> Vec<Sample> {
    batches
        .iter()
        .flat_map(|b| {
            let ids = b
                .column(0)
                .as_any()
                .downcast_ref::<datatypes::arrow::array::UInt32Array>()
                .unwrap();
            let tsids = b.column(1).as_any().downcast_ref::<UInt64Array>().unwrap();
            let (times, _) =
                datatypes::timestamp::timestamp_array_to_primitive(b.column(2)).unwrap();
            let seq = b.column(3).as_any().downcast_ref::<UInt64Array>().unwrap();
            let op = b.column(4).as_any().downcast_ref::<UInt8Array>().unwrap();
            let values = b.column(5).as_any().downcast_ref::<Float64Array>().unwrap();
            (0..b.num_rows())
                .map(|i| {
                    (
                        ids.value(i),
                        tsids.value(i),
                        times.value(i),
                        seq.value(i),
                        op.value(i),
                        if values.is_null(i) {
                            None
                        } else {
                            Some(values.value(i).to_bits())
                        },
                    )
                })
                .collect::<Vec<_>>()
        })
        .collect()
}

#[test]
fn sample_codecs_preserve_bits_and_reject_corruption() {
    for times in [
        vec![0],
        vec![1, 1, 1],
        vec![-10, -5, 0],
        vec![i64::MIN, i64::MAX],
        vec![i64::MIN, -1, i64::MAX - 1],
        vec![-100, 0, 1, 999],
    ] {
        let (id, bytes) = codec::encode_time(&times);
        assert_eq!(
            codec::decode_numbers(&bytes, id, times.len())
                .unwrap()
                .iter()
                .map(|v| *v as i64)
                .collect::<Vec<_>>(),
            times
        );
        assert!(codec::decode_numbers(&bytes[..bytes.len() - 1], id, times.len()).is_err());
    }
    for seq in [vec![0, 0, 0], vec![u64::MAX, 0, 1 << 63, 3, 2]] {
        let (id, bytes) = codec::encode_sequence(&seq);
        assert_eq!(codec::decode_numbers(&bytes, id, seq.len()).unwrap(), seq);
    }
    assert_eq!(
        codec::encode_sequence(&[10, 9, 7]),
        (4, vec![10, 0, 0, 0, 0, 0, 0, 0, 1, 3])
    );
    let bits = vec![
        Some(0),
        None,
        Some(1 << 63),
        Some(0x7ff8000000000042),
        None,
        Some(u64::MAX),
        Some(1),
    ];
    let bytes = codec::encode_float(&bits);
    assert_eq!(codec::decode_float(&bytes, bits.len(), 2).unwrap(), bits);
    let mut bad = bytes.clone();
    bad[1] |= 128;
    assert!(codec::decode_float(&bad, bits.len(), 2).is_err());
    assert!(codec::decode_float(&bytes, bits.len(), 1).is_err());
    let mut bad = bytes.clone();
    bad.push(0);
    assert!(codec::decode_float(&bad, bits.len(), 2).is_err());
    assert!(codec::decode_numbers(&[255; 18], 4, 2).is_err());
    assert!(codec::decode_operations(&[2], 6, 2).is_err());
    assert!(codec::decode_operations(&[1], 7, 2).is_err());
    assert!(codec::decode_float(&[0], 8193, 0).is_err());
    for ops in [vec![1, 1], vec![0, 1, 0]] {
        let (id, bytes) = codec::encode_operations(&ops);
        assert_eq!(
            codec::decode_operations(&bytes, id, ops.len())
                .unwrap()
                .values()
                .as_ref(),
            ops.as_slice()
        );
    }
}
#[test]
fn frozen_shuffled_float_byte_planes() {
    let fixture = "ef4200cd0000ab000089000067000045000023f800017f80";
    let bytes = (0..fixture.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&fixture[i..i + 2], 16).unwrap())
        .collect::<Vec<_>>();
    let bits = [0x0123_4567_89ab_cdef, 0x7ff8_0000_0000_0042, 1 << 63];
    let mut encoded = vec![42];
    codec::append_shuffled_float(&bits.map(f64::from_bits), &mut encoded);
    assert_eq!(encoded[0], 42);
    assert_eq!(encoded[1..], bytes);
    let decoded = codec::decode_shuffled_float(&bytes, bits.len(), 0..bits.len()).unwrap();
    assert_eq!(
        decoded.into_iter().map(f64::to_bits).collect::<Vec<_>>(),
        bits
    );
    let clipped = codec::decode_shuffled_float(&bytes, bits.len(), 1..bits.len() - 1).unwrap();
    assert_eq!(
        clipped.into_iter().map(f64::to_bits).collect::<Vec<_>>(),
        bits[1..bits.len() - 1],
    );
    assert!(codec::decode_shuffled_float(&bytes, bits.len(), 0..bits.len() + 1).is_err());
    assert!(codec::decode_shuffled_float(&bytes[1..], bits.len(), 0..bits.len()).is_err());
    assert!(codec::decode_shuffled_float(&encoded, bits.len(), 0..bits.len()).is_err());
}

#[test]
fn frozen_grid_time_bytes() {
    // One row in 34 is 3 ms late and the last one 5 ms, so the distances take two bits.
    let mut times: Vec<_> = (0..34).map(|row| 1_000 + row * 15_000).collect();
    times[9] += 3;
    times[33] += 5;
    let (encoding, bytes) = codec::encode_time(&times);
    let expected = [
        &15_000i64.to_le_bytes()[..],
        &1_000i64.to_le_bytes(),
        &[2],
        &3i64.to_le_bytes(),
        &[0, 2, 0, 0, 2],
        &[0b1000],
    ]
    .concat();
    assert_eq!((GRID_TIME_ENCODING, expected), (encoding, bytes));
}

#[test]
fn grid_times_round_trip_and_refuse_damage() {
    let grid = |rows: i64| (0..rows).map(|row| row * 15_000).collect::<Vec<_>>();
    let jitter = |row: usize| {
        let mixed = (row * row + row) as i64;
        mixed.wrapping_mul(0x9e37_79b9_7f4a_7c15u64 as i64) >> 60
    };
    let mut late = grid(700);
    late.iter_mut().step_by(7).for_each(|time| *time += 12);
    let mut shaken = grid(700);
    for (row, time) in shaken.iter_mut().enumerate() {
        *time += jitter(row);
    }
    let mut first_off = grid(513);
    first_off[0] -= 40;
    first_off[512] += 9;
    // The gap moves later rows of its run off the grid and leaves the next run on it.
    let mut gap = grid(700);
    gap.drain(250..253);
    for times in [late, shaken, first_off, gap] {
        let (encoding, bytes) = codec::encode_time(&times);
        assert_eq!(GRID_TIME_ENCODING, encoding);
        let decode = |bytes: &[u8]| codec::decode_numbers(bytes, encoding, times.len());
        assert_eq!(
            times,
            decode(&bytes)
                .unwrap()
                .into_iter()
                .map(|time| time as i64)
                .collect::<Vec<_>>()
        );
        assert!(decode(&bytes[..bytes.len() - 1]).is_err());
        assert!(decode(&[&bytes[..], &[0]].concat()).is_err());
        let run = bytes[16] as usize;
        for (at, value) in [
            // A step of about -2^62 breaks the order, 57 bits exceed the widest distance.
            (7, 0xc0),
            (16, if run == 0xff { 0xfe } else { 57 }),
        ] {
            let mut damaged = bytes.clone();
            damaged[at] = value;
            assert!(decode(&damaged).is_err());
        }
    }
    // With a zero step these times stay in order and keep both ends of the block.
    let mut times: Vec<_> = (0..256).collect();
    times.push(300);
    let (encoding, mut bytes) = codec::encode_time(&times);
    assert_eq!(GRID_TIME_ENCODING, encoding);
    bytes[0] = 0;
    assert!(codec::decode_numbers(&bytes, encoding, times.len()).is_err());
    // Times without a grid keep the older encoding.
    let bursts: Vec<_> = (0..700i64).map(|row| row * row * 977).collect();
    assert_eq!(2, codec::encode_time(&bursts).0);
}

fn pack_decimal(values: &[f64]) -> Option<Vec<u8>> {
    let mut packer = codec::DecimalPacker::default();
    let size = packer.prepare(values)?;
    let mut bytes = Vec::new();
    packer.append(&mut bytes);
    assert_eq!(size, bytes.len());
    Some(bytes)
}

fn decimal_planes(values: &[f64]) -> Vec<u8> {
    let mut packer = codec::DecimalPacker::default();
    packer.prepare(values).unwrap();
    let mut bytes = Vec::new();
    packer.append_planes(&mut bytes);
    bytes
}

#[test]
fn frozen_decimal_float_bytes() {
    let header = |first: i64, min: i64, bits: u8| {
        [&first.to_le_bytes()[..], &min.to_le_bytes(), &[bits]].concat()
    };
    let cases = [
        (
            vec![100.0, 150.0, 201.0, 250.0],
            [vec![0, 0], header(100, 49, 2), vec![0x09]].concat(),
        ),
        (
            vec![8193.0, 12289.0, 4097.0],
            [vec![0, 12], header(8193, -2, 2), vec![0x03]].concat(),
        ),
        (
            vec![0.75, 0.5, 0.25],
            [vec![0x80 | 2], header(75, -25, 0)].concat(),
        ),
    ];
    for (values, bytes) in cases {
        assert_eq!(Some(&bytes), pack_decimal(&values).as_ref());
        assert_eq!(
            values,
            codec::decode_decimal_float(&bytes, values.len(), 0..values.len())
                .unwrap()
                .0
        );
    }
}

#[test]
fn frozen_decimal_planes_bytes() {
    let values = [81.93, 122.89, 40.97, 10526.73];
    let bytes = [&[2, 12, 2][..], &8193i64.to_le_bytes(), &[2, 3, 0, 0, 0, 2]].concat();
    assert_eq!(bytes, decimal_planes(&values));
    assert_eq!(
        values.to_vec(),
        codec::decode_decimal_planes(&bytes, 4, 0..4).unwrap()
    );
}

#[test]
fn decimal_float_restores_every_range() {
    let counter = |i: i64| (300_000 + i * 50 + (i * i) % 97) as f64;
    let bits = |values: &[f64]| values.iter().map(|v| v.to_bits()).collect::<Vec<_>>();
    let cases: [(&str, Vec<f64>); 8] = [
        (
            "whole pages above an odd start",
            (0..700)
                .map(|i| (7 + (i * i % 89 - 40) * 4096) as f64)
                .collect(),
        ),
        ("counter", (0..700).map(counter).collect()),
        (
            "falling gauge",
            (0..700).map(|i| (i % 13 * 3 - i) as f64 / 100.0).collect(),
        ),
        (
            "nine digits",
            (0..700).map(|i| (i * i % 89) as f64 / 1e9).collect(),
        ),
        ("reset", (0..700).map(|i| counter(i % 300)).collect()),
        ("constant", vec![0.25; 700]),
        ("last run holds one row", (0..513).map(counter).collect()),
        (
            "widest deltas in one run",
            (0..768)
                .map(|i| {
                    if i < 256 {
                        [8.9e15, -8.9e15, 0.0][i % 3]
                    } else {
                        i as f64
                    }
                })
                .collect(),
        ),
    ];
    for (name, values) in cases {
        let bytes = pack_decimal(&values).expect(name);
        let rows = values.len();
        let linear = bytes[0] & 0x80 != 0;
        let planes = (!linear).then(|| decimal_planes(&values));
        if name.starts_with("widest") {
            assert_eq!(55, bytes[18]);
        }
        for selected in [0..rows, 0..1, 255..257, 200..rows - 1, rows - 1..rows, 5..5] {
            let (decoded, _) = codec::decode_decimal_float(&bytes, rows, selected.clone()).unwrap();
            assert_eq!(bits(&values[selected.clone()]), bits(&decoded), "{name}");
            if let Some(planes) = &planes {
                let decoded = codec::decode_decimal_planes(planes, rows, selected.clone()).unwrap();
                assert_eq!(bits(&values[selected]), bits(&decoded), "{name}");
            }
        }
        // Damage is refused whichever rows are selected.
        for damaged in [&bytes[..bytes.len() - 1], &[&bytes[..], &[0]].concat()] {
            assert!(
                codec::decode_decimal_float(damaged, rows, 0..1).is_err(),
                "{name}"
            );
        }
        // Exponent, high bytes of the first value and of the smallest delta, bit width. A block
        // with a constant delta has no shift before them.
        let header = usize::from(!linear);
        for (at, value) in [
            (0, bytes[0] | 0x7f),
            (header + 8, 0x40),
            (header + 16, 0x40),
            (header + 17, 57),
        ] {
            let mut damaged = bytes.clone();
            damaged[at] = value;
            assert!(
                codec::decode_decimal_float(&damaged, rows, 0..1).is_err(),
                "{name} at {at}"
            );
        }
        if let Some(planes) = planes {
            for damaged in [&planes[..planes.len() - 1], &[&planes[..], &[0]].concat()] {
                assert!(
                    codec::decode_decimal_planes(damaged, rows, 0..1).is_err(),
                    "{name}"
                );
            }
            // Exponent, shift, number of planes, high byte of the first value.
            for (at, value) in [(0, 13), (1, 56), (2, 8), (10, 0x40)] {
                let mut damaged = planes.clone();
                damaged[at] = value;
                assert!(
                    codec::decode_decimal_planes(&damaged, rows, 0..1).is_err(),
                    "{name} at {at}"
                );
            }
        }
    }
    // The smallest delta is in range, the values it leads to are not.
    let values: Vec<_> = (0..32).map(|i| f64::from(i + i / 2)).collect();
    let mut bytes = pack_decimal(&values).unwrap();
    bytes[16] ^= 0x10;
    assert!(codec::decode_decimal_float(&bytes, 32, 2..3).is_err());
    let mut planes = decimal_planes(&values);
    planes[1] = 53;
    assert!(codec::decode_decimal_planes(&planes, 32, 2..3).is_err());
    // A larger shift drops the high bits of the deltas and leaves values that are in range.
    let wide = 1u64 << 32;
    let values: Vec<_> = (0..64).map(|i| (i * wide + i / 2) as f64).collect();
    let mut bytes = pack_decimal(&values).unwrap();
    assert_eq!(0, std::mem::replace(&mut bytes[1], 32));
    assert!(codec::decode_decimal_float(&bytes, 64, 0..64).is_err());
    let values: Vec<_> = (0..64).map(|i| (i % 2 * (wide + 1)) as f64).collect();
    let mut planes = decimal_planes(&values);
    assert_eq!(0, std::mem::replace(&mut planes[1], 32));
    assert!(codec::decode_decimal_planes(&planes, 64, 0..64).is_err());
    // Each field is in range, the last value is not.
    let linear = pack_decimal(&[0.0, 1e15]).unwrap();
    assert!(codec::decode_decimal_float(&linear, 10, 0..1).is_err());
}

#[test]
fn values_without_a_short_decimal_are_rejected() {
    let stale = f64::from_bits(0x7ff0_0000_0000_0002);
    for value in [
        -0.0,
        f64::NAN,
        stale,
        f64::INFINITY,
        1.0 / 3.0,
        1e16,
        5e-324,
    ] {
        let mut values = vec![1.0; 64];
        values[40] = value;
        assert_eq!(None, pack_decimal(&values));
    }
}

#[test]
fn shuffled_float_transpose_preserves_clipped_values_and_tail() {
    let bits: Vec<_> = (1..=267u64)
        .map(|i| 0x9e37_79b9_7f4a_7c15u64.wrapping_mul(i))
        .collect();
    let mut encoded = vec![42];
    codec::append_shuffled_float(
        &bits.iter().copied().map(f64::from_bits).collect::<Vec<_>>(),
        &mut encoded,
    );
    assert_eq!(encoded.remove(0), 42);
    // The decoder shares the encoder's transpose, so check the planes without it.
    let planes = (0..8).flat_map(|byte| bits.iter().map(move |v| v.to_le_bytes()[byte]));
    assert!(planes.eq(encoded.iter().copied()));
    for selected in [0..267, 1..129, 4..131, 5..150, 5..37, 9..40, 267..267] {
        let decoded = codec::decode_shuffled_float(&encoded, bits.len(), selected.clone()).unwrap();
        assert!(
            decoded
                .into_iter()
                .map(f64::to_bits)
                .eq(bits[selected].iter().copied())
        );
    }
}

#[tokio::test]
async fn clipped_nullable_float_reads_keep_sequence_and_value_alignment() {
    let store = store();
    let metadata = metadata();
    let format = ColumnarSamplesFormat::default();
    let put = api::v1::OpType::Put as u8;
    let rows = [
        (1, 7, 0, 11, put, Some(1.0_f64.to_bits())),
        (1, 7, 1, 22, put, Some(0x7ff8_0000_0000_0042)),
        (1, 7, 2, 33, put, None),
        (1, 7, 3, 44, put, Some((-0.0_f64).to_bits())),
        (1, 7, 4, 55, put, Some(2.0_f64.to_bits())),
    ];
    let input = batch(&metadata, &rows, true);
    let handle = build(&format, &store, metadata, &[input]).await;
    let (_, _, page, _) = root_page(&store, &handle).await;
    let Page::Leaf(blocks) = page else {
        panic!("expected a leaf");
    };
    assert_eq!(blocks.len(), 1);
    assert_eq!(blocks[0].columns[3].payload.encoding, FLOAT64_ENCODING);
    let cached = super::CachedPage::new(Page::Leaf(blocks));
    assert!(matches!(cached, super::CachedPage::Packed(_)));

    let strategy = crate::cache::CacheStrategy::EnableAll(Arc::new(
        crate::cache::CacheManager::builder()
            .sst_meta_cache_size(1024 * 1024)
            .build(),
    ));
    // Plain pages without a cache, then packed ones from a cold and a warm cache.
    for cache in [None, strategy.narthex_cache(), strategy.narthex_cache()] {
        let reader =
            reader::SamplesReader::open_cached(store.clone(), handle.clone(), REGION_DIR, cache)
                .await
                .unwrap();
        let full = reader
            .read(full_request())
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        let mut request = full_request();
        request.start = Some(1);
        request.end = Some(4);
        let clipped = reader
            .read(request)
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        let full = collect_rows(&full);
        assert_eq!(full, rows);
        assert_eq!(collect_rows(&clipped), full[1..4]);
    }
}

#[tokio::test]
async fn decimal_float_sst_round_trip() {
    let mixed = |i: i64| {
        let x = (i as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15);
        ((x ^ (x >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9) >> 44) as i64
    };
    let counter: Vec<_> = (0..2048i64).map(|i| i * 50 + i * i % 97).collect();
    let random_steps: Vec<_> = (0..2048i64)
        .scan(1_000_000_000, |value, i| {
            *value += mixed(i) / 256;
            Some(*value)
        })
        .collect();
    for (values, encoding) in [
        (counter, DECIMAL_PLANES_ENCODING),
        (random_steps, DECIMAL_FLOAT64_ENCODING),
    ] {
        let store = store();
        let meta = metadata();
        let format = ColumnarSamplesFormat::default();
        let rows: Vec<Sample> = values
            .iter()
            .enumerate()
            .map(|(i, &v)| (1, 7, i as i64, 1, 1, Some((v as f64).to_bits())))
            .collect();
        let handle = build(&format, &store, meta.clone(), &[batch(&meta, &rows, true)]).await;
        let (_, _, page, _) = root_page(&store, &handle).await;
        let Page::Leaf(blocks) = page else {
            panic!("expected a leaf");
        };
        assert_eq!(encoding, blocks[0].columns[3].payload.encoding);

        let reader = format.reader(store, handle).await.unwrap();
        for (start, end) in [(0, 2048), (300, 1301)] {
            let mut request = full_request();
            request.start = Some(start);
            request.end = Some(end);
            let batches = reader
                .read(request)
                .unwrap()
                .try_collect::<Vec<_>>()
                .await
                .unwrap();
            assert_eq!(rows[start as usize..end as usize], collect_rows(&batches));
        }
    }
}

#[tokio::test]
async fn shuffled_float_sst_and_bulk_round_trip() {
    let store = store();
    let m = metadata();
    let format = ColumnarSamplesFormat::default();
    let bits = [
        0,
        1 << 63,
        0x7ff8_0000_0000_0042,
        1,
        f64::INFINITY.to_bits(),
    ];
    let rows = [(31, 0), (32, 0), (32, 1), (32, 32)]
        .into_iter()
        .enumerate()
        .flat_map(|(series, (count, nulls))| {
            (0..count).map(move |row| {
                (
                    1,
                    series as u64,
                    row as i64,
                    1,
                    1,
                    (row >= nulls).then_some(bits[row % bits.len()]),
                )
            })
        })
        .collect::<Vec<Sample>>();
    let input = batch(&m, &rows, true);

    let mut writer = writer::SamplesWriter::memory(m.clone(), format.clone()).unwrap();
    writer.push_memory(&input).unwrap();
    let part = writer.finish_memory().unwrap();
    let bulk_values = part
        .read(input.schema())
        .flat_map(|b| {
            let batch = b.unwrap();
            batch
                .column(0)
                .as_any()
                .downcast_ref::<Float64Array>()
                .unwrap()
                .iter()
                .map(|v| v.map(f64::to_bits))
                .collect::<Vec<_>>()
        })
        .collect::<Vec<_>>();
    assert_eq!(
        bulk_values,
        rows.iter().map(|row| row.5).collect::<Vec<_>>()
    );

    let handle = build_legacy(&format, &store, m, &[input]).await;
    let (mut manifest, group, page, _) = root_page(&store, &handle).await;
    let Page::Leaf(mut blocks) = page else {
        panic!("expected leaf");
    };
    assert_eq!(blocks.len(), 4);
    assert_eq!(blocks[0].columns[3].payload.encoding, FLOAT64_ENCODING);
    assert_eq!(
        blocks[1].columns[3].payload.encoding,
        SHUFFLED_FLOAT64_ENCODING
    );
    assert_eq!(blocks[1].columns[3].payload.compression, 1);
    assert_eq!(blocks[2].columns[3].payload.encoding, FLOAT64_ENCODING);
    assert_eq!(blocks[3].columns.len(), 3);

    for (nulls, decoded) in [(1, 256), (0, 255)] {
        blocks[1].columns[3].nulls = nulls;
        blocks[1].columns[3].payload.decoded = decoded;
        let malformed = Page::Leaf(blocks.clone()).encode();
        assert!(
            Page::decode(
                &malformed,
                &group.root,
                group.depth,
                group.areas(),
                &manifest
            )
            .is_err()
        );
    }

    blocks[1].columns[3].payload.decoded = 256;
    blocks[0].columns[3].payload.encoding = histogram::ENCODING;
    blocks[2].columns[3].payload.encoding = histogram::ENCODING;
    manifest.schema.fields[0].data_type = NATIVE_HISTOGRAM_TYPE.to_string();
    let malformed = Page::Leaf(blocks).encode();
    assert!(
        Page::decode(
            &malformed,
            &group.root,
            group.depth,
            group.areas(),
            &manifest,
        )
        .is_err()
    );

    let reader = format.reader(store, handle).await.unwrap();
    let mut clipped = full_request();
    clipped.start = Some(1);
    clipped.end = Some(30);
    let actual = reader
        .read(clipped)
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert_eq!(
        collect_rows(&actual),
        rows.into_iter()
            .filter(|row| (1..30).contains(&row.2))
            .collect::<Vec<_>>()
    );
}

#[rstest::rstest]
#[case(31, FLOAT64_ENCODING, false, false)]
#[case(32, SHUFFLED_FLOAT64_ENCODING, false, false)]
#[case(31, FLOAT64_ENCODING, true, false)]
#[case(32, SHUFFLED_FLOAT64_ENCODING, true, true)]
#[tokio::test]
async fn float_put_matches_generic_float_reads(
    #[case] count: usize,
    #[case] encoding: u16,
    #[case] per_row_sequence: bool,
    #[case] irregular_timestamps: bool,
) {
    use crate::series_index::format::PutSequence;

    let store = store();
    let metadata = metadata();
    let format = ColumnarSamplesFormat::default();
    let bits = [
        0,
        1 << 63,
        0x7ff8_0000_0000_0042,
        1,
        f64::INFINITY.to_bits(),
    ];
    let rows = (0..count)
        .map(|index| {
            (
                1,
                7,
                (index + if irregular_timestamps { index / 3 } else { 0 }) as i64,
                if per_row_sequence {
                    index as u64 + 1
                } else {
                    1
                },
                api::v1::OpType::Put as u8,
                Some(bits[index % bits.len()]),
            )
        })
        .collect::<Vec<Sample>>();
    let input = batch(&metadata, &rows, true);
    let handle = build(&format, &store, metadata, &[input]).await;
    let (_, _, page, _) = root_page(&store, &handle).await;
    let Page::Leaf(blocks) = page else {
        panic!("expected a leaf");
    };
    assert_eq!(blocks[0].columns[3].payload.encoding, encoding);
    let reader = format.reader(store, handle).await.unwrap();
    let mut request = full_request();
    request.start = Some(1);
    request.end = Some(30);
    let generic = reader
        .read(request.clone())
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    let mut scalar = reader.read_for_merge(request, true).unwrap();
    let Some(MergeSamples::FloatPut { block, .. }) = scalar.try_next().await.unwrap() else {
        panic!("expected a float Put block");
    };
    let mut timestamps = Vec::new();
    block
        .time
        .view()
        .append(0..block.time.len(), &mut timestamps);
    let actual = timestamps
        .into_iter()
        .zip(block.values.iter().map(|value| value.to_bits()))
        .collect::<Vec<_>>();
    let expected = collect_rows(&generic);
    assert!(
        actual
            .into_iter()
            .eq(expected.iter().map(|row| (row.2, row.5.unwrap())))
    );
    match block.sequence {
        PutSequence::Constant(sequence) => {
            assert!(!per_row_sequence);
            assert!(expected.iter().all(|row| row.3 == sequence));
        }
        PutSequence::PerRow(sequences) => {
            assert!(per_row_sequence);
            assert!(
                sequences
                    .iter()
                    .copied()
                    .eq(expected.iter().map(|row| row.3))
            );
        }
    }
    assert!(scalar.try_next().await.unwrap().is_none());
}

#[tokio::test]
async fn last_row_tail_reduces_strict_shuffled_blocks() {
    let store = store();
    let meta = metadata();
    let format = ColumnarSamplesFormat {
        block_rows: 32,
        ..Default::default()
    };
    let bits = |index: usize| -> u64 {
        [
            0,
            1 << 63,
            0x7ff8_0000_0000_0042,
            f64::INFINITY.to_bits(),
            1,
        ][index % 5]
    };
    let rows: Vec<Sample> = (0..96)
        .map(|index| {
            (
                1,
                7,
                index as i64,
                1,
                api::v1::OpType::Put as u8,
                Some(bits(index)),
            )
        })
        .collect();
    let handle = build(&format, &store, meta.clone(), &[batch(&meta, &rows, true)]).await;
    let (_, _, page, _) = root_page(&store, &handle).await;
    let Page::Leaf(blocks) = page else {
        panic!("expected a leaf");
    };
    assert_eq!(
        blocks[0].columns[3].payload.encoding,
        SHUFFLED_FLOAT64_ENCODING
    );
    let cached = super::CachedPage::new(Page::Leaf(blocks));
    assert!(matches!(cached, super::CachedPage::Packed(_)));
    let strategy = crate::cache::CacheStrategy::EnableAll(Arc::new(
        crate::cache::CacheManager::builder()
            .sst_meta_cache_size(1024 * 1024)
            .build(),
    ));
    // A plain page without a cache, then a packed one.
    for cache in [None, strategy.narthex_cache()] {
        let reader =
            reader::SamplesReader::open_cached(store.clone(), handle.clone(), REGION_DIR, cache)
                .await
                .unwrap();
        let mut request = full_request();
        request.selection = select_ids(1, [7]);
        let mut narrowed_request = request.clone();
        narrowed_request.last_row_block_tail = true;
        let narrowed = reader
            .read(narrowed_request)
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        let narrowed_rows = collect_rows(&narrowed);
        assert!(
            !narrowed_rows.is_empty() && narrowed_rows.len() <= 2,
            "only the final tail may remain: {narrowed_rows:?}"
        );
        let tail = &rows[rows.len() - 2..];
        assert_eq!(narrowed_rows.last(), tail.last());
        assert!(
            narrowed_rows.iter().all(|row| tail.contains(row)),
            "{narrowed_rows:?}"
        );
        let all = reader
            .read(request)
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(collect_rows(&all), rows);
    }
}

#[tokio::test]
async fn last_row_tail_skips_earlier_block_value_payloads() {
    let store = store();
    let meta = metadata();
    const BLOCK_ROWS: usize = 40;
    const BLOCKS: usize = 4;
    let format = ColumnarSamplesFormat {
        block_rows: BLOCK_ROWS,
        ..Default::default()
    };
    let bits = |index: usize| -> u64 {
        [
            1,
            f64::INFINITY.to_bits(),
            0,
            1 << 63,
            0x7ff8_0000_0000_0042,
        ][index % 5]
    };
    let rows: Vec<Sample> = (0..BLOCK_ROWS * BLOCKS)
        .map(|index| {
            (
                1,
                7,
                index as i64,
                1,
                api::v1::OpType::Put as u8,
                Some(bits(index)),
            )
        })
        .collect();
    let handle = build(&format, &store, meta.clone(), &[batch(&meta, &rows, true)]).await;
    let (_, _, page, _) = root_page(&store, &handle).await;
    let Page::Leaf(blocks) = page else {
        panic!("expected a leaf");
    };
    assert_eq!(BLOCKS, blocks.len());
    for (ordinal, block) in blocks.iter().enumerate() {
        assert_eq!(
            block.id,
            MetricSeriesId {
                table_id: 1,
                tsid: 7,
            }
        );
        assert_eq!(block.ordinal, ordinal as u64);
        assert_eq!(block.rows, BLOCK_ROWS as u32);
        assert_eq!(block.min, (ordinal * BLOCK_ROWS) as i64);
        assert_eq!(block.max, ((ordinal + 1) * BLOCK_ROWS - 1) as i64);
        assert_eq!(block.columns.len(), 4);
        assert_eq!(block.columns[1].payload.encoding, 3);
        assert_eq!(block.columns[2].payload.encoding, 6);
        assert_eq!(block.columns[3].nulls, 0);
        assert_eq!(block.columns[3].payload.encoding, SHUFFLED_FLOAT64_ENCODING);
    }
    let value_ranges: Vec<_> = blocks
        .iter()
        .map(|block| {
            let payload = &block.columns[3].payload;
            payload.offset..payload.end().unwrap()
        })
        .collect();

    // The reader runs without a cache, so the mock records the direct half-open
    // reads; metadata and tail reads fall outside the value payload ranges.
    let (recorded, reads) = record_reads(store);
    let path = sample_part_path(&handle, 0);
    let overlaps = |range: &mock::BytesRange, payload: &std::ops::Range<u64>| {
        let start = range.offset();
        let end = start + range.size().expect("bounded read");
        start < payload.end && end > payload.start
    };

    let mut hinted = full_request();
    hinted.selection = select_ids(1, [7]);
    hinted.last_row_block_tail = true;
    let reader = format
        .reader(recorded.clone(), handle.clone())
        .await
        .unwrap();
    reads.clear();
    let narrowed = reader
        .read(hinted.clone())
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    let narrowed_rows = collect_rows(&narrowed);
    assert!(
        !narrowed_rows.is_empty() && narrowed_rows.len() <= 2,
        "only the final tail may remain: {narrowed_rows:?}"
    );
    let final_tail = &rows[rows.len() - 2..];
    assert_eq!(narrowed_rows.last(), final_tail.last());
    assert!(
        narrowed_rows.iter().all(|row| final_tail.contains(row)),
        "{narrowed_rows:?}"
    );
    {
        let reads = reads.take();
        assert!(
            reads
                .iter()
                .any(|(file, range)| file == &path
                    && overlaps(range, value_ranges.last().unwrap())),
            "the final value payload must be read: {reads:?}"
        );
        for payload in &value_ranges[..BLOCKS - 1] {
            assert!(
                !reads.iter().any(|(_, range)| overlaps(range, payload)),
                "earlier value payload {payload:?} must not be read: {reads:?}"
            );
        }
    }

    let control = format
        .reader(recorded.clone(), handle.clone())
        .await
        .unwrap();
    reads.clear();
    let mut request = hinted.clone();
    request.last_row_block_tail = false;
    let all = control
        .read(request)
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert_eq!(collect_rows(&all), rows);
    {
        let reads = reads.take();
        for payload in &value_ranges[..BLOCKS - 1] {
            assert!(
                reads.iter().any(|(_, range)| overlaps(range, payload)),
                "the full scan must read earlier value payload {payload:?}: {reads:?}"
            );
        }
    }

    // A clipped range drops future blocks and rows; the last selected block still
    // supplies the tail without reading earlier blocks' value payloads.
    let clipped_end = rows[2 * BLOCK_ROWS + 7].2;
    let mut clipped = hinted;
    clipped.end = Some(clipped_end);
    let clipped_reader = format.reader(recorded, handle.clone()).await.unwrap();
    reads.clear();
    let clipped = clipped_reader
        .read(clipped)
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    let clipped_rows = collect_rows(&clipped);
    assert!(
        !clipped_rows.is_empty() && clipped_rows.len() <= 2,
        "only the clipped tail may remain: {clipped_rows:?}"
    );
    let clipped_tail = &rows[2 * BLOCK_ROWS + 5..2 * BLOCK_ROWS + 7];
    assert_eq!(clipped_rows.last(), clipped_tail.last());
    assert!(
        clipped_rows.iter().all(|row| clipped_tail.contains(row)),
        "{clipped_rows:?}"
    );
    let reads = reads.take();
    assert!(
        reads
            .iter()
            .any(|(_, range)| overlaps(range, &value_ranges[BLOCKS - 2])),
        "the clipped tail value payload must be read: {reads:?}"
    );
    for payload in &value_ranges[..2] {
        assert!(
            !reads.iter().any(|(_, range)| overlaps(range, payload)),
            "clipped earlier value payload {payload:?} must not be read: {reads:?}"
        );
    }
    assert!(
        !reads
            .iter()
            .any(|(_, range)| overlaps(range, &value_ranges[BLOCKS - 1])),
        "the clipped future block must not be read: {reads:?}"
    );
}

#[tokio::test]
async fn last_row_tail_compacts_two_row_outputs() {
    let store = store();
    let meta = metadata();
    const ROWS: usize = 5760;
    const COMPACT_BYTES: usize = 32;
    // A legacy-sized block: readers accept up to MAX_ROWS, writers now stop at WRITE_BLOCK_ROWS.
    let format = ColumnarSamplesFormat {
        block_rows: ROWS,
        ..Default::default()
    };
    let rows: Vec<Sample> = (0..ROWS)
        .map(|index| {
            (
                1,
                7,
                index as i64 * 10 + (index as i64 % 7),
                (index as u64 * 7) % 97 + 1,
                api::v1::OpType::Put as u8,
                Some(0x3ff0_0000_0000_0000u64 | index as u64),
            )
        })
        .collect();
    let handle = build(&format, &store, meta.clone(), &[batch(&meta, &rows, true)]).await;
    let (_, _, page, _) = root_page(&store, &handle).await;
    let Page::Leaf(blocks) = page else {
        panic!("expected a leaf");
    };
    assert_eq!(1, blocks.len());
    assert_eq!(ROWS as u32, blocks[0].rows);
    assert_eq!(blocks[0].columns[0].payload.encoding, 2);
    assert_eq!(blocks[0].columns[1].payload.encoding, 4);
    assert_eq!(blocks[0].columns[2].payload.encoding, 6);
    assert_eq!(
        blocks[0].columns[3].payload.encoding,
        SHUFFLED_FLOAT64_ENCODING
    );

    let reader = format.reader(store, handle).await.unwrap();
    let mut request = full_request();
    request.selection = select_ids(1, [7]);
    request.last_row_block_tail = true;
    let arrow = reader
        .read(request.clone())
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert_eq!(1, arrow.len());
    assert_eq!(2, arrow[0].num_rows());
    assert_eq!(collect_rows(&arrow), rows[ROWS - 2..].to_vec());
    let arrow_sequence = arrow[0]
        .column(3)
        .as_any()
        .downcast_ref::<UInt64Array>()
        .unwrap();
    assert_eq!(
        arrow_sequence.values().as_ref(),
        &[rows[ROWS - 2].3, rows[ROWS - 1].3]
    );
    assert!(
        arrow_sequence.values().inner().capacity() <= COMPACT_BYTES,
        "two-row tail retained {} sequence bytes",
        arrow_sequence.values().inner().capacity()
    );
    let arrow_operations = arrow[0]
        .column(4)
        .as_any()
        .downcast_ref::<UInt8Array>()
        .unwrap();
    assert_eq!(
        arrow_operations.values().as_ref(),
        &[api::v1::OpType::Put as u8; 2]
    );
    assert!(
        arrow_operations.values().inner().capacity() <= COMPACT_BYTES,
        "two-row tail retained {} operation bytes",
        arrow_operations.values().inner().capacity()
    );

    let mut scalar = reader.read_for_merge(request, true).unwrap();
    let Some(MergeSamples::FloatPut { id, block }) = scalar.try_next().await.unwrap() else {
        panic!("expected a float Put block");
    };
    assert_eq!(
        id,
        MetricSeriesId {
            table_id: 1,
            tsid: 7,
        }
    );
    let mut timestamps = Vec::new();
    block
        .time
        .view()
        .append(0..block.time.len(), &mut timestamps);
    assert_eq!(timestamps, vec![rows[ROWS - 2].2, rows[ROWS - 1].2]);
    assert!(matches!(&block.time, SampleTimestamps::Explicit(_)));
    assert!(
        block.time.buffer_capacity() <= COMPACT_BYTES,
        "two-row explicit tail retained {} timestamp bytes",
        block.time.buffer_capacity()
    );
    let values: Vec<u64> = block.values.iter().map(|value| value.to_bits()).collect();
    assert_eq!(
        values,
        vec![rows[ROWS - 2].5.unwrap(), rows[ROWS - 1].5.unwrap()]
    );
    assert!(block.values.inner().capacity() <= COMPACT_BYTES);
    let sequences = match block.sequence {
        PutSequence::PerRow(sequences) => sequences,
        PutSequence::Constant(_) => panic!("varying sequences must stay per-row"),
    };
    assert_eq!(
        sequences.iter().copied().collect::<Vec<_>>(),
        vec![rows[ROWS - 2].3, rows[ROWS - 1].3]
    );
    assert!(
        sequences.inner().capacity() <= COMPACT_BYTES,
        "two-row per-row tail retained {} sequence bytes",
        sequences.inner().capacity()
    );
    assert!(scalar.try_next().await.unwrap().is_none());
}

#[tokio::test]
async fn last_row_tail_single_selected_block_per_series_keeps_prefetch_coalescing() {
    let store = store();
    let meta = metadata();
    const BLOCK_ROWS: usize = 32;
    const BLOCKS_PER_SERIES: usize = 2;
    const IDS: [u64; 2] = [7, 8];
    let format = ColumnarSamplesFormat {
        block_rows: BLOCK_ROWS,
        ..Default::default()
    };
    let rows: Vec<Sample> = IDS
        .into_iter()
        .flat_map(|tsid| {
            (0..BLOCK_ROWS * BLOCKS_PER_SERIES).map(move |index| {
                (
                    1,
                    tsid,
                    index as i64,
                    1,
                    api::v1::OpType::Put as u8,
                    Some(0x3ff0_0000_0000_0000u64 | index as u64),
                )
            })
        })
        .collect();
    let handle = build(&format, &store, meta.clone(), &[batch(&meta, &rows, true)]).await;
    let (_, _, page, _) = root_page(&store, &handle).await;
    let Page::Leaf(blocks) = page else {
        panic!("expected a leaf");
    };
    assert_eq!(IDS.len() * BLOCKS_PER_SERIES, blocks.len());
    for (id_pos, tsid) in IDS.into_iter().enumerate() {
        for ordinal in 0..BLOCKS_PER_SERIES {
            let block = &blocks[id_pos * BLOCKS_PER_SERIES + ordinal];
            assert_eq!(block.id.tsid, tsid);
            assert_eq!(block.ordinal, ordinal as u64);
            assert_eq!(block.rows, BLOCK_ROWS as u32);
        }
    }
    let selected: Vec<_> = blocks
        .iter()
        .filter(|block| block.max >= BLOCK_ROWS as i64)
        .collect();
    assert_eq!(IDS.len(), selected.len());
    let selected_start = selected
        .iter()
        .flat_map(|block| block.columns.iter().map(|column| column.payload.offset))
        .min()
        .unwrap();
    let selected_end = selected
        .iter()
        .flat_map(|block| {
            block
                .columns
                .iter()
                .map(|column| column.payload.end().unwrap())
        })
        .max()
        .unwrap();
    let path = sample_part_path(&handle, 0);
    let (recorded, reads) = record_reads(store);
    let reader = format.reader(recorded, handle).await.unwrap();
    let mut hinted = full_request();
    hinted.selection = select_ids(1, IDS);
    hinted.start = Some(BLOCK_ROWS as i64);
    hinted.last_row_block_tail = true;
    reads.clear();
    let hinted_batches = reader
        .read(hinted.clone())
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    let hinted_reads = reads.take();
    assert_eq!(IDS.len(), hinted_batches.len());
    assert_eq!(
        4,
        hinted_batches
            .iter()
            .map(|batch| batch.num_rows())
            .sum::<usize>()
    );

    let mut control = hinted;
    control.last_row_block_tail = false;
    reads.clear();
    let control_batches = reader
        .read(control)
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    let control_reads = reads.take();
    assert_eq!(
        IDS.len() * BLOCK_ROWS,
        control_batches
            .iter()
            .map(|batch| batch.num_rows())
            .sum::<usize>()
    );
    let payload_requests = |reads: &[(String, mock::BytesRange)]| {
        reads
            .iter()
            .filter_map(|(file, range)| {
                let size = range.size()?;
                let start = range.offset();
                let end = start + size;
                (file == &path && start < selected_end && end > selected_start)
                    .then_some((start, end))
            })
            .collect::<Vec<_>>()
    };
    let hinted_requests = payload_requests(&hinted_reads);
    let control_requests = payload_requests(&control_reads);
    assert_eq!(
        control_requests, hinted_requests,
        "one selected block per series must keep ordinary read-ahead: {hinted_requests:?}"
    );
    assert!(
        hinted_requests
            .iter()
            .any(|&(start, end)| start <= selected_start && end >= selected_end),
        "the single selected block per series must coalesce into one read-ahead window: {hinted_requests:?}"
    );
}

#[tokio::test]
async fn last_row_tail_unsupported_descriptor_keeps_normal_prefetch() {
    let store = store();
    let meta = metadata();
    const BLOCK_ROWS: usize = 40;
    const BLOCKS: usize = 4;
    let format = ColumnarSamplesFormat {
        block_rows: BLOCK_ROWS,
        ..Default::default()
    };
    let bits = |index: usize| -> u64 {
        [
            1,
            f64::INFINITY.to_bits(),
            0,
            1 << 63,
            0x7ff8_0000_0000_0042,
        ][index % 5]
    };
    let rows: Vec<Sample> = (0..BLOCK_ROWS * BLOCKS)
        .map(|index| {
            let value = if index == (BLOCKS - 1) * BLOCK_ROWS + 5 {
                None
            } else {
                Some(bits(index))
            };
            (1, 7, index as i64, 1, api::v1::OpType::Put as u8, value)
        })
        .collect();
    let handle = build(&format, &store, meta.clone(), &[batch(&meta, &rows, true)]).await;
    let (_, _, page, _) = root_page(&store, &handle).await;
    let Page::Leaf(blocks) = page else {
        panic!("expected a leaf");
    };
    assert_eq!(BLOCKS, blocks.len());
    assert_eq!(
        blocks[0].columns[3].payload.encoding,
        SHUFFLED_FLOAT64_ENCODING
    );
    assert_eq!(blocks[BLOCKS - 1].columns[3].nulls, 1);
    assert_eq!(
        blocks[BLOCKS - 1].columns[3].payload.encoding,
        FLOAT64_ENCODING
    );
    let value_ranges: Vec<_> = blocks
        .iter()
        .map(|block| {
            let payload = &block.columns[3].payload;
            payload.offset..payload.end().unwrap()
        })
        .collect();

    let (recorded, reads) = record_reads(store);
    let reader = format.reader(recorded, handle).await.unwrap();
    let mut request = full_request();
    request.selection = select_ids(1, [7]);
    request.last_row_block_tail = true;
    reads.clear();
    let batches = reader
        .read(request)
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    let mut expected = Vec::new();
    for block in 0..BLOCKS - 1 {
        let end = (block + 1) * BLOCK_ROWS;
        expected.extend_from_slice(&rows[end - 2..end]);
    }
    expected.extend_from_slice(&rows[(BLOCKS - 1) * BLOCK_ROWS..]);
    assert_eq!(collect_rows(&batches), expected);
    let reads = reads.take();
    for payload in &value_ranges {
        assert_eq!(
            1,
            reads
                .iter()
                .filter(|(_, range)| {
                    let start = range.offset();
                    let end = start + range.size().expect("bounded read");
                    start < payload.end && end > payload.start
                })
                .count(),
            "unsupported descriptor must not be probed and double-read: {reads:?}"
        );
    }
}

#[tokio::test]
async fn last_row_tail_clips_selected_rows_for_arrow_and_float_put() {
    let store = store();
    let meta = metadata();
    let format = ColumnarSamplesFormat {
        block_rows: 64,
        ..Default::default()
    };
    let bits = |index: usize| -> u64 { (index as u64).wrapping_mul(0x0101_0000_0000_0001) };
    let rows: Vec<Sample> = (0..40)
        .map(|index| {
            (
                1,
                7,
                index as i64,
                1,
                api::v1::OpType::Put as u8,
                Some(bits(index)),
            )
        })
        .collect();
    let handle = build(&format, &store, meta.clone(), &[batch(&meta, &rows, true)]).await;
    let reader = format.reader(store, handle).await.unwrap();
    let mut request = full_request();
    request.selection = select_ids(1, [7]);
    request.start = Some(5);
    request.end = Some(35);
    let baseline = reader
        .read(request.clone())
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert_eq!(collect_rows(&baseline), rows[5..35]);
    let mut narrowed = request;
    narrowed.last_row_block_tail = true;
    let batches = reader
        .read(narrowed.clone())
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert_eq!(collect_rows(&batches), rows[33..35]);
    let mut scalar = reader.read_for_merge(narrowed, true).unwrap();
    let Some(MergeSamples::FloatPut { block, .. }) = scalar.try_next().await.unwrap() else {
        panic!("expected a float Put block");
    };
    let mut timestamps = Vec::new();
    block
        .time
        .view()
        .append(0..block.time.len(), &mut timestamps);
    assert_eq!(timestamps, vec![33, 34]);
    let values = block
        .values
        .iter()
        .map(|value| value.to_bits())
        .collect::<Vec<_>>();
    assert_eq!(
        values,
        rows[33..35]
            .iter()
            .map(|row| row.5.unwrap())
            .collect::<Vec<_>>()
    );
    assert!(scalar.try_next().await.unwrap().is_none());
}

#[tokio::test]
async fn last_row_tail_declines_ties_non_put_nullable_small_legacy_and_ipc() {
    let format = ColumnarSamplesFormat {
        block_rows: 64,
        ..Default::default()
    };
    let base: Vec<Sample> = (0..40i64)
        .map(|index| {
            (
                1,
                7,
                index,
                1,
                api::v1::OpType::Put as u8,
                Some(index as u64),
            )
        })
        .collect();
    let mut tied = Vec::with_capacity(80);
    for row in &base {
        for sequence in [2u64, 1] {
            tied.push((row.0, row.1, row.2, sequence, row.4, row.5));
        }
    }
    let read = read_with_tail(&tied, format.clone(), false).await;
    assert_eq!(read, tied);
    let deletes: Vec<Sample> = base
        .iter()
        .map(|row| {
            (
                row.0,
                row.1,
                row.2,
                row.3,
                api::v1::OpType::Delete as u8,
                row.5,
            )
        })
        .collect();
    let read = read_with_tail(&deletes, format.clone(), false).await;
    assert_eq!(read, deletes);
    let nullable: Vec<Sample> = base
        .iter()
        .enumerate()
        .map(|(index, row)| {
            (
                row.0,
                row.1,
                row.2,
                row.3,
                row.4,
                (index % 2 == 0).then_some(index as u64),
            )
        })
        .collect();
    let read = read_with_tail(&nullable, format.clone(), false).await;
    assert_eq!(read, nullable);
    let small = base[..16].to_vec();
    let read = read_with_tail(&small, format.clone(), false).await;
    assert_eq!(read, small);
    let strict = base;
    let read = read_with_tail(&strict, format.clone(), true).await;
    assert_eq!(read, strict);
    let ipc = ColumnarSamplesFormat {
        ipc_pages: true,
        ..Default::default()
    };
    let read = read_with_tail(&strict, ipc, false).await;
    assert_eq!(read, strict);
}

#[test]
fn constant_operation_arrays_share_buffers() {
    for operation in [0, 1] {
        let first = codec::decode_operations(&[operation], 6, 31).unwrap();
        let second = codec::decode_operations(&[operation], 6, 32).unwrap();
        assert_eq!(first.values().as_ptr(), second.values().as_ptr());
        assert_eq!(first.values().as_ref(), &[operation; 31]);
        let largest = codec::decode_operations(&[operation], 6, MAX_ROWS).unwrap();
        assert_eq!(largest.len(), MAX_ROWS);
        assert_eq!(largest.value(MAX_ROWS - 1), operation);
    }
    assert!(codec::decode_operations(&[1], 6, 0).is_err());
    assert!(codec::decode_operations(&[1], 6, MAX_ROWS + 1).is_err());
    assert!(codec::decode_operations(&[], 6, 1).is_err());
    assert!(codec::decode_operations(&[0, 2], 7, 2).is_err());
}

#[tokio::test]
async fn operation_array_clipping_keeps_row_order() {
    let store = store();
    let m = metadata();
    let format = ColumnarSamplesFormat::default();
    let rows = [[1, 1, 1, 1, 1], [0, 0, 0, 0, 0], [1, 0, 1, 0, 0]]
        .into_iter()
        .enumerate()
        .flat_map(|(series, ops)| {
            ops.into_iter()
                .enumerate()
                .map(move |(row, operation)| (1, series as u64, row as i64, 1, operation, Some(0)))
        })
        .collect::<Vec<Sample>>();
    let input = batch(&m, &rows, true);
    let handle = build(&format, &store, m, &[input]).await;
    let reader = format.reader(store, handle).await.unwrap();
    let mut clipped = full_request();
    clipped.start = Some(1);
    clipped.end = Some(4);
    let actual = reader
        .read(clipped)
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert_eq!(
        collect_rows(&actual),
        rows.into_iter()
            .filter(|row| (1..4).contains(&row.2))
            .collect::<Vec<_>>()
    );
}

#[rstest::rstest]
#[tokio::test]
async fn lossless_round_trip_all_units_and_input_batches(#[values(false, true)] direct: bool) {
    for timestamp_type in [
        ConcreteDataType::timestamp_second_datatype(),
        ConcreteDataType::timestamp_millisecond_datatype(),
        ConcreteDataType::timestamp_microsecond_datatype(),
        ConcreteDataType::timestamp_nanosecond_datatype(),
    ] {
        let mut m = (*metadata()).clone();
        m.column_metadatas
            .iter_mut()
            .find(|c| c.column_id == 3)
            .unwrap()
            .column_schema
            .data_type = timestamp_type;
        let m = Arc::new(m);
        let store = store();
        let format = ColumnarSamplesFormat {
            block_rows: 2,
            ..Default::default()
        };
        let rows = vec![
            (1, 42, -1, 9, 1, Some(1 << 63)),
            (1, 42, 0, 8, 0, None),
            (1, 42, 0, 8, 1, Some(0x7ff8000000000042)),
            (1, 42, 0, 7, 1, Some(u64::MAX)),
            (2, 42, 5, u64::MAX, 1, None),
        ];
        let batches = [batch(&m, &rows[..2], false), batch(&m, &rows[2..], true)];
        let handle = if direct {
            let mut writer = super::writer::SamplesWriter::memory(
                m.clone(),
                ColumnarSamplesFormat {
                    part_bytes: 1,
                    ..format.clone()
                },
            )
            .unwrap();
            for batch in &batches {
                writer.push_memory(batch).unwrap();
            }
            let part = writer.finish_memory().unwrap();
            assert!(part.parts().len() > 1);
            assert_eq!(part.series_count(), 2);
            assert!(part.0.blocks.iter().all(|(_, block)| block.key.length == 0));
            upload_memory_part(&store, m.region_id, &part).await
        } else {
            build(&format, &store, m.clone(), &batches).await
        };
        let reader = format.reader(store.clone(), handle.clone()).await.unwrap();
        let result = reader
            .read(full_request())
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(collect_rows(&result), rows);
        assert!(result.iter().all(|b| b.num_rows() <= 2));
        let no_columns = reader
            .read(request(&[]))
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(
            no_columns.iter().map(|b| b.num_rows()).sum::<usize>(),
            rows.len()
        );
        for (path, size) in handle.meta_ref().narthex_objects(REGION_DIR).unwrap() {
            assert_eq!(store.read(&path).await.unwrap().len() as u64, size);
        }
    }
}
#[tokio::test]
async fn equal_timestamps_cross_leaves_and_parts() {
    let store = store();
    let m = metadata();
    let format = ColumnarSamplesFormat {
        block_rows: 1,
        // One block descriptor plus header; a block now also stores its exact series key.
        page_bytes: 288,
        root_capacity: 2,
        part_bytes: 450,
        ..Default::default()
    };
    let rows: Vec<_> = (0..7)
        .map(|i| (7, 42, 100, 100 - i, 1, Some(i)))
        .chain([(7, 43, 50, 1, 1, Some(9)), (8, 42, 100, 1, 1, None)])
        .collect();
    let handle = build(&format, &store, m.clone(), &[batch(&m, &rows, true)]).await;
    let manifest = manifest(&store, &handle).await;
    assert!(manifest.files.len() >= 2);
    let first = store
        .read(&sample_part_path(&handle, 0))
        .await
        .unwrap()
        .to_bytes();
    let groups = part_groups(&first);
    assert!(groups.len() >= 2);
    assert_eq!(groups[0].depth, 2);
    let reader = format.reader(store, handle).await.unwrap();
    for (start, end) in [(99, 100), (100, 101), (101, 102), (50, 101)] {
        let mut req = full_request();
        req.selection = select_ids(7, [42]);
        req.start = Some(start);
        req.end = Some(end);
        let out = reader
            .read(req)
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(
            collect_rows(&out),
            rows.iter()
                .copied()
                .filter(|r| r.0 == 7 && r.1 == 42 && r.2 >= start && r.2 < end)
                .collect::<Vec<_>>()
        );
    }
    let mut req = request(&["field_0", TSID_COLUMN]);
    req.table_id = Some(8);
    let out = reader
        .read(req)
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert_eq!(out.len(), 1);
    assert_eq!(out[0].column(0).null_count(), 1);
}

/// A long series spans several blocks, so a short range reads only the blocks it overlaps.
#[tokio::test]
async fn short_range_reads_part_of_a_long_series() {
    let m = metadata();
    let rows: Vec<_> = (0..2 * WRITE_BLOCK_ROWS as i64 + 1)
        .map(|i| {
            let value = (i as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15);
            (7, 42, i, 1, 0, Some(value))
        })
        .collect();
    let format = ColumnarSamplesFormat::default();
    let (store, reads) = record_reads(store());
    let handle = build(&format, &store, m.clone(), &[batch(&m, &rows, true)]).await;
    let reader = format.reader(store, handle).await.unwrap();

    let mut read_bytes = Vec::new();
    for (range, blocks) in [
        (0..rows.len(), 3),
        (WRITE_BLOCK_ROWS..2 * WRITE_BLOCK_ROWS, 1),
        (WRITE_BLOCK_ROWS - 1..WRITE_BLOCK_ROWS + 1, 2),
    ] {
        let mut req = full_request();
        req.start = Some(range.start as i64);
        req.end = Some(range.end as i64);
        reads.take();
        let batches = reader
            .read(req)
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(blocks, batches.len());
        assert_eq!(rows[range], collect_rows(&batches));
        let bytes: u64 = reads.take().iter().filter_map(|(_, r)| r.size()).sum();
        read_bytes.push(bytes);
    }
    assert!(read_bytes[1] < read_bytes[0] * 2 / 3, "{read_bytes:?}");
}
/// Wraps one encoded primary key in the canonical exact identity.
fn exact(meta: &RegionMetadataRef, tags: &[&str; 2], table_id: u32, tsid: u64) -> ExactSeriesKey {
    let mut offsets = mito_codec::row_converter::SparseOffsetsCache::new();
    ExactSeriesKey::from_sparse_key(
        &new_sparse_primary_key(tags, meta, table_id, tsid),
        &mut offsets,
    )
    .unwrap()
}

fn select_ids(table_id: u32, ids: impl IntoIterator<Item = u64>) -> SampleSelection {
    SampleSelection::from_sorted_ids(
        ids.into_iter()
            .map(|tsid| MetricSeriesId { table_id, tsid }),
    )
}

/// A key whose label is long enough to push the encoded key past 8 KiB round-trips like any
/// other: the writer and the reader agree because neither imposes a length cap.
#[tokio::test]
async fn long_keys_round_trip() {
    let store = store();
    let meta = metadata();
    let format = ColumnarSamplesFormat::default();
    let label = "x".repeat(8 * 1024);
    let key = new_sparse_primary_key(&[label.as_str(), "z"], &meta, 1, 7);
    assert!(key.len() > 8 * 1024, "{}", key.len());
    let handle = build_legacy(
        &format,
        &store,
        meta.clone(),
        &[keyed_batch(
            &meta,
            &[key.clone(), key.clone()],
            &[100, 200],
            false,
        )],
    )
    .await;
    let reader = format.reader(store.clone(), handle.clone()).await.unwrap();
    let selection = exact(&meta, &[label.as_str(), "z"], 1, 7);
    assert_eq!(selection.bytes(), key.as_slice());
    assert_eq!(
        collect_rows(
            &reader
                .read(full_request())
                .unwrap()
                .try_collect::<Vec<_>>()
                .await
                .unwrap()
        ),
        vec![(1, 7, 100, 1, 0, Some(0)), (1, 7, 200, 1, 0, Some(0)),]
    );
    // The key area keeps the key byte for byte, so a read returns the same bytes the writer
    // received; the descriptor only references it.
    let (_, trailer, page, bytes) = root_page(&store, &handle).await;
    let Page::Leaf(blocks) = page else {
        panic!("one leaf page holds the fixture")
    };
    assert_eq!(1, blocks.len());
    let reference = blocks[0].key;
    reference.validate(trailer.keys()).unwrap();
    let end = reference.offset + u64::from(reference.length);
    let bytes = logical_key_area(&trailer, &bytes);
    assert_eq!(
        key.as_slice(),
        &bytes[reference.offset as usize..end as usize]
    );
}

/// ID selection returns both legacy runs even when timestamps restart.
#[rstest::rstest]
#[case::grouped(false)]
#[case::ipc(true)]
#[tokio::test]
async fn id_selection_reads_all_legacy_runs_with_the_same_id(#[case] ipc_pages: bool) {
    let store = store();
    let meta = metadata();
    let format = ColumnarSamplesFormat {
        ipc_pages,
        ..Default::default()
    };
    let first = new_sparse_primary_key(&["host-020078", "z"], &meta, 1, 7);
    let partner = new_sparse_primary_key(&["host-029838", "z"], &meta, 1, 7);
    for dictionary in [false, true] {
        let handle = build_legacy(
            &format,
            &store,
            meta.clone(),
            &[
                keyed_batch(
                    &meta,
                    &[first.clone(), first.clone()],
                    &[100, 200],
                    dictionary,
                ),
                keyed_batch(
                    &meta,
                    &[partner.clone(), partner.clone()],
                    &[100, 200],
                    dictionary,
                ),
            ],
        )
        .await;
        let reader = format.reader(store.clone(), handle).await.unwrap();
        let mut req = full_request();
        req.selection = select_ids(1, [7]);
        let out = reader
            .read(req)
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(
            collect_rows(&out),
            [(1, 7, 100, 1, 0, Some(0)), (1, 7, 200, 1, 0, Some(0))].repeat(2)
        );
    }
}

/// Legacy files retain the distinct sparse keys even when their TSIDs collide.
#[rstest::rstest]
#[case::one_batch(8, 8)]
#[case::split(2, 1)]
#[tokio::test]
async fn legacy_collisions_keep_distinct_keys(#[case] count: usize, #[case] batch_size: usize) {
    let store = store();
    let meta = metadata();
    let format = ColumnarSamplesFormat::default();
    let keys: Vec<_> = (0..count)
        .map(|i| new_sparse_primary_key(&[&format!("host-{i}"), "z"], &meta, 1, 5))
        .collect();
    let times: Vec<_> = (0..count).map(|i| 100 + i as i64).collect();
    for dictionary in [false, true] {
        let batches = keys
            .chunks(batch_size)
            .zip(times.chunks(batch_size))
            .map(|(k, t)| keyed_batch(&meta, k, t, dictionary))
            .collect::<Vec<_>>();
        let handle = build_legacy(&format, &store, meta.clone(), &batches).await;
        let reader = format.reader(store.clone(), handle).await.unwrap();
        let all = reader
            .read(full_request())
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(all.len(), keys.len());
        for (batch, key) in all.iter().zip(&keys) {
            assert_eq!(batch.key().bytes(), key);
        }
        assert_eq!(
            collect_rows(&all)
                .iter()
                .map(|row| row.2)
                .collect::<Vec<_>>(),
            times
        );
    }
}

/// A regression in sparse-key order is refused; the same rules that guard one series
/// still apply to a stream of distinct series.
#[tokio::test]
async fn out_of_order_series_are_refused() {
    let store = store();
    let meta = metadata();
    let format = ColumnarSamplesFormat::default();
    let first = new_sparse_primary_key(&["a", "b"], &meta, 1, 1);
    let second = new_sparse_primary_key(&["a", "b"], &meta, 1, 2);
    let file_id = FileId::random();
    let prefix = format!("{}/samples/{file_id}/", meta.region_id.as_u64());
    let mut writer = format
        .writer(meta.clone(), store.clone(), &prefix, file_id)
        .unwrap();
    writer
        .write(&keyed_batch(
            &meta,
            &[first.clone(), second.clone()],
            &[100, 200],
            false,
        ))
        .await
        .unwrap();
    let error = writer
        .write(&keyed_batch(&meta, &[first], &[300], false))
        .await
        .unwrap_err()
        .to_string();
    assert!(error.contains("not sorted by primary key"), "{error}");
    writer.abort().await.unwrap();
}

#[tokio::test]
async fn empty_selection_and_validation() {
    let store = store();
    let m = metadata();
    let format = ColumnarSamplesFormat::default();
    let empty = build(&format, &store, m.clone(), &[]).await;
    assert!(
        empty
            .meta_ref()
            .narthex_objects(REGION_DIR)
            .unwrap()
            .is_empty()
    );
    let handle = build(
        &format,
        &store,
        m.clone(),
        &[batch(&m, &[(1, 1, 0, 1, 1, Some(42))], false)],
    )
    .await;
    let reader = format.reader(store, handle).await.unwrap();
    assert!(reader.read(request(&["unknown"])).is_err());
    assert!(reader.read(request(&["ts", "ts"])).is_err());
    let mut req = request(&[]);
    req.start = Some(2);
    req.end = Some(1);
    assert!(reader.read(req).is_err());
    let mut req = request(&[]);
    req.selection = SampleSelection::from_sorted_ids([]);
    assert!(
        reader
            .read(req)
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap()
            .is_empty()
    );
}
#[tokio::test]
async fn failed_writer_and_abort_remove_outputs() {
    let store = store();
    let m = metadata();
    let format = ColumnarSamplesFormat {
        block_rows: 1,
        part_bytes: 1,
        ..Default::default()
    };
    for drop_writer in [false, true] {
        let file_id = FileId::random();
        let prefix = format!("{}/samples/{file_id}/", m.region_id.as_u64());
        let mut writer = format
            .writer(m.clone(), store.clone(), &prefix, file_id)
            .unwrap();
        writer
            .write(&batch(
                &m,
                &[(1, 2, 1, 1, 1, None), (1, 2, 2, 1, 1, Some(1))],
                false,
            ))
            .await
            .unwrap();
        if drop_writer {
            drop(writer);
        } else {
            assert!(
                writer
                    .write(&batch(&m, &[(1, 1, 0, 1, 1, None)], false))
                    .await
                    .is_err()
            );
            assert!(writer.finish().await.is_err());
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
    assert!(format.writer(m, store, "wrong", FileId::random()).is_err());
}

// Neither read can complete until the other one starts.
struct PairedRead {
    inner: oio::Reader,
    offsets: [u64; 2],
    barrier: Arc<tokio::sync::Barrier>,
    seen: Arc<std::sync::atomic::AtomicU8>,
}

impl PairedRead {
    async fn rendezvous(&self, range: mock::BytesRange) {
        if let Some(i) = self
            .offsets
            .iter()
            .position(|&offset| offset == range.offset())
        {
            let bit = 1 << i;
            let previous = self
                .seen
                .fetch_or(bit, std::sync::atomic::Ordering::Relaxed);
            assert_eq!(previous & bit, 0, "duplicate read at {}", range.offset());
            self.barrier.wait().await;
        }
    }
}

impl mock::Read for PairedRead {
    async fn open(
        &self,
        range: mock::BytesRange,
    ) -> mock::Result<(mock::RpRead, Box<dyn oio::ReadStreamDyn>)> {
        self.rendezvous(range).await;
        self.inner.open(range).await
    }

    async fn read(&self, range: mock::BytesRange) -> mock::Result<(mock::RpRead, mock::Buffer)> {
        self.rendezvous(range).await;
        self.inner.read(range).await
    }
}

#[rstest::rstest]
#[case::group_roots(false)]
#[case::ipc_samples_and_keys(true)]
#[tokio::test]
async fn overlaps_selected_sample_reads(#[case] ipc_pages: bool) {
    let store = store();
    let meta = metadata();
    let format = ColumnarSamplesFormat {
        ipc_pages,
        block_rows: 1,
        metadata_bytes: 256,
        ..Default::default()
    };
    let rows = [
        (1, 7, 10, 1, 0, Some(7)),
        (2, 8, 20, 1, 0, Some(8)),
        (2, 9, 30, 1, 0, Some(9)),
    ];
    let handle = build_legacy(&format, &store, meta.clone(), &[batch(&meta, &rows, true)]).await;
    let path = sample_part_path(&handle, 0);
    let groups = part_groups(&store.read(&path).await.unwrap().to_bytes());
    let mut request = full_request();
    let (offsets, expected) = if ipc_pages {
        assert_eq!(groups.len(), 1);
        // Select a subset of runs so the reader fetches samples and keys separately.
        request.table_id = Some(1);
        ([groups[0].start, groups[0].payload_end], vec![rows[0]])
    } else {
        assert_eq!(groups.len(), 3);
        request.selection = SampleSelection::from_sorted_ids([
            MetricSeriesId {
                table_id: 1,
                tsid: 7,
            },
            MetricSeriesId {
                table_id: 2,
                tsid: 9,
            },
        ]);
        (
            [groups[0].root.payload.offset, groups[2].root.payload.offset],
            vec![rows[0], rows[2]],
        )
    };
    let seen = Arc::new(std::sync::atomic::AtomicU8::new(0));
    let observed = seen.clone();
    let barrier = Arc::new(tokio::sync::Barrier::new(2));
    let layer = MockLayerBuilder::default()
        .reader_factory(Arc::new(move |_, _, inner| {
            Box::new(PairedRead {
                inner,
                offsets,
                barrier: barrier.clone(),
                seen: observed.clone(),
            })
        }))
        .build()
        .unwrap();
    let reader = format.reader(store.layer(layer), handle).await.unwrap();
    let stream = reader.read(request).unwrap();
    let batches = tokio::time::timeout(Duration::from_secs(5), stream.try_collect::<Vec<_>>())
        .await
        .expect("selected reads must overlap")
        .unwrap();
    assert_eq!(seen.load(std::sync::atomic::Ordering::Relaxed), 3);
    assert_eq!(collect_rows(&batches), expected);
}

#[tokio::test]
async fn legacy_group_pruning_preserves_colliding_keys_and_skips_unselected_ranges() {
    let store = store();
    let meta = metadata();
    let format = ColumnarSamplesFormat {
        block_rows: 1,
        metadata_bytes: 256,
        ..Default::default()
    };
    let selected = exact(&meta, &["a", "b"], 1, 7);
    let partner = exact(&meta, &["a", "c"], 1, 7);
    let other = exact(&meta, &["a", "d"], 1, 8);
    let keys = [&selected, &selected, &partner, &other].map(|key| key.bytes().to_vec());
    let batch = keyed_batch(&meta, &keys, &[10, 50, 50, 50], true);
    let handle = build_legacy(&format, &store, meta, &[batch]).await;
    let manifest = manifest(&store, &handle).await;
    assert_eq!(1, manifest.files.len());
    let path = sample_part_path(&handle, 0);
    let bytes = store.read(&path).await.unwrap().to_bytes();
    let groups = part_groups(&bytes);
    assert_eq!(4, groups.len());
    let (observed, reads) = record_reads(store.clone());
    let reader = format.reader(observed, handle.clone()).await.unwrap();
    let mut req = full_request();
    req.selection = select_ids(1, [7]);
    req.start = Some(50);
    let batches = reader
        .read(req)
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    let rows = collect_rows(&batches);
    assert_eq!(rows.len(), 2);
    assert!(rows.iter().all(|row| row.2 == 50));
    // Group 0 misses on time and group 3 misses on ID. Both matching groups survive.
    {
        let reads = reads.take();
        let touched: Vec<_> = groups
            .iter()
            .map(|group| {
                let end = group.root.payload.end().unwrap();
                reads.iter().any(|(file, range)| {
                    file == &path
                        && range.offset() < end
                        && range.offset() + range.size().unwrap() > group.start
                })
            })
            .collect();
        assert_eq!(touched, [false, true, true, false]);
    }

    // Each group starts at relative offset zero in its cache extent. Reopening
    // the reader must retrieve the correct key and payload for every group.
    let env = crate::test_util::TestEnv::new().await;
    let write_cache = env
        .create_write_cache(
            super::tests::store(),
            common_base::readable_size::ReadableSize::mb(8),
        )
        .await;
    let strategy = crate::cache::CacheStrategy::EnableAll(Arc::new(
        crate::cache::CacheManager::builder()
            .write_cache(Some(write_cache.clone()))
            .page_cache_size(1024 * 1024)
            .sst_meta_cache_size(1024 * 1024)
            .build(),
    ));
    let cold = reader::SamplesReader::open_cached(
        store.clone(),
        handle.clone(),
        REGION_DIR,
        strategy.narthex_cache(),
    )
    .await
    .unwrap();
    let mut pruned = full_request();
    pruned.start = Some(20);
    pruned.end = Some(30);
    assert!(
        cold.read(pruned)
            .unwrap()
            .try_next()
            .await
            .unwrap()
            .is_none()
    );

    // Queue an independent download behind any part refill so we can observe the FIFO worker.
    use crate::cache::file_cache::{FileType, IndexKey};
    let disk = write_cache.file_cache();
    let barrier_key = IndexKey::new(handle.region_id(), FileId::random(), FileType::Samples(0));
    let FileFormat::NarthexSamples(meta) = &handle.meta_ref().format else {
        unreachable!()
    };
    disk.queue_download(
        barrier_key,
        path.clone(),
        store.clone(),
        meta.parts[0].file_size,
        Some(handle.clone()),
    );
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while !disk.contains_key(&barrier_key) {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(!disk.contains_key(&IndexKey::new(
        handle.region_id(),
        manifest.file_id,
        FileType::Samples(0)
    )));

    for change_tail_size in [false, true] {
        let mut conflict = handle.meta_ref().clone();
        if change_tail_size {
            let FileFormat::NarthexSamples(samples) = &mut conflict.format else {
                unreachable!()
            };
            samples.parts[0].tail_size += 1;
        } else {
            conflict.file_size += 1;
        }
        let bad_size = FileHandle::new(conflict, new_noop_file_purger());
        assert!(
            reader::SamplesReader::open_cached(
                store.clone(),
                bad_size,
                REGION_DIR,
                strategy.narthex_cache()
            )
            .await
            .is_err()
        );
    }
    let expected = format
        .reader(store.clone(), handle.clone())
        .await
        .unwrap()
        .read(full_request())
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    for _ in 0..2 {
        let reader = reader::SamplesReader::open_cached(
            store.clone(),
            handle.clone(),
            REGION_DIR,
            strategy.narthex_cache(),
        )
        .await
        .unwrap();
        let actual = reader
            .read(full_request())
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(collect_rows(&actual), collect_rows(&expected));
        assert_eq!(
            actual.iter().map(|b| b.key()).collect::<Vec<_>>(),
            expected.iter().map(|b| b.key()).collect::<Vec<_>>()
        );
    }

    // A key area cannot start in the previous group.
    let directory_start = groups.last().unwrap().root.payload.end().unwrap() as usize;
    let mut bad = groups;
    bad[1].payload_end = bad[0].payload_end;
    let mut rewritten = bytes[..directory_start].to_vec();
    rewritten.extend(encode_tail(&manifest, 0, &bad));
    store.write(&path, rewritten).await.unwrap();
    let reader = format.reader(store, handle).await.unwrap();
    let err = reader
        .read(full_request())
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap_err();
    assert!(
        err.to_string().contains("invalid sample group boundaries"),
        "{err}"
    );
}

#[tokio::test]
async fn selective_reads_pin_the_artifact() {
    let store = store();
    let m = metadata();
    let format = ColumnarSamplesFormat::default();
    let handle = build_legacy(
        &format,
        &store,
        m.clone(),
        &[batch(
            &m,
            &[(1, 1, 0, 1, 1, Some(7)), (2, 1, 10, 1, 1, None)],
            false,
        )],
    )
    .await;
    let (observed, reads) = record_reads(store);
    let tail_size = sample_parts(&handle)[0].tail_size;
    let reader = format.reader(observed, handle.clone()).await.unwrap();
    let mut req = request(&["field_0"]);
    req.table_id = Some(2);
    let stream = reader.read(req).unwrap();

    drop(handle);
    drop(reader);

    let result = stream.try_collect::<Vec<_>>().await.unwrap();
    assert_eq!(result.len(), 1);
    assert_eq!(result[0].column(0).null_count(), 1);
    // One tail, one leaf/root and the selected key frame. The all-null field has no payload.
    let reads = reads.take();
    assert_eq!(reads.len(), 4);
    assert!(
        reads
            .iter()
            .any(|(_, range)| range.size() == Some(tail_size)),
        "the cold scan must fetch the directory and footer together"
    );
}
#[test]
fn payload_limits_and_timestamp_envelopes() {
    assert!(valid_rows(8192, 1));
    assert!(!valid_rows(8193, 1));
    assert!(valid_rows(31, 1024));
    assert!(!valid_rows(32, 1024));
    let mut bounds = Bounds {
        first: MetricSeriesId {
            table_id: 1,
            tsid: 1,
        },
        last: MetricSeriesId {
            table_id: 1,
            tsid: 1,
        },
        min: 100,
        max: 200,
    };
    bounds.extend(Bounds {
        first: MetricSeriesId {
            table_id: 1,
            tsid: 2,
        },
        last: MetricSeriesId {
            table_id: 1,
            tsid: 2,
        },
        min: 0,
        max: 50,
    });
    assert_eq!((bounds.min, bounds.max), (0, 200));
    let mut compressor = zstd::bulk::Compressor::new(1).unwrap();
    let mut scratch = Vec::new();
    let mut bytes = vec![1, 2, 3];
    let mut reference =
        metadata::pack_chunk_tail(&mut compressor, &mut bytes, &mut scratch, 0, 1).unwrap();
    reference.offset = (1u64 << 32) + 5;
    reference
        .validate(16, reference.end().unwrap(), false)
        .unwrap();
    assert_eq!(reference.unpack(&bytes).unwrap(), [1, 2, 3]);
    reference.offset = u64::MAX;
    assert!(reference.end().is_err());
    let mut bytes = vec![0; 1024];
    let mut reference =
        metadata::pack_chunk_tail(&mut compressor, &mut bytes, &mut scratch, 0, 1).unwrap();
    reference.decoded = 1000;
    assert!(reference.unpack(&bytes).is_err());
}
#[tokio::test]
async fn malformed_framing_and_payload_corruption() {
    let store = store();
    let m = metadata();
    let format = ColumnarSamplesFormat::default();
    let handle = build_legacy(
        &format,
        &store,
        m.clone(),
        &[batch(&m, &[(1, 1, 0, 1, 1, Some(42))], false)],
    )
    .await;
    let manifest = manifest(&store, &handle).await;
    let path = sample_part_path(&handle, 0);
    let original = store.read(&path).await.unwrap().to_vec();
    let trailer = part_groups(&original).remove(0);
    let end = trailer.root.payload.end().unwrap() as usize;
    let (_, json) = metadata::decode_part_tail(&original[end..]).unwrap();
    let actual: serde_json::Value = serde_json::from_slice(json).unwrap();
    let mut expected: serde_json::Value = serde_json::from_str(include_str!(
        "../../../../../tests/compatibility/manifest/narthex/samples-descriptor.json"
    ))
    .unwrap();
    expected["file_id"] = serde_json::json!(handle.meta_ref().file_id);
    assert_eq!(actual, expected);

    for (field, replacement) in [
        ("file_id", serde_json::json!(FileId::default())),
        ("part_id", serde_json::json!(1)),
    ] {
        let mut bad = actual.clone();
        if field == "part_id" {
            bad["part"][field] = replacement;
        } else {
            bad[field] = replacement;
        }
        let tail = metadata::encode_part_tail(
            std::slice::from_ref(&trailer),
            &serde_json::to_vec(&bad).unwrap(),
        );
        let mut bytes = original[..end].to_vec();
        bytes.extend(tail);
        let bad_handle = rewrite_part(&store, handle.clone(), bytes).await;
        assert!(format.reader(store.clone(), bad_handle).await.is_err());
    }
    store.write(&path, original.clone()).await.unwrap();
    for (encoding, compression) in [(99, 0), (1, 99)] {
        let mut bad = trailer.clone();
        bad.root.payload.encoding = encoding;
        bad.root.payload.compression = compression;
        let tail = encode_tail(&manifest, 0, &[bad]);
        let (entries, _) = metadata::decode_part_tail(&tail).unwrap();
        assert!(metadata::decode_groups(entries, end as u64).is_err());
    }
    let decoded = trailer
        .root
        .payload
        .unpack(&original[trailer.root.payload.offset as usize..end])
        .unwrap();
    let Page::Leaf(blocks) =
        Page::decode(&decoded, &trailer.root, 1, trailer.areas(), &manifest).unwrap()
    else {
        panic!()
    };
    let reader = format.reader(store.clone(), handle.clone()).await.unwrap();
    let mut bad = original.clone();
    bad[blocks[0].columns[3].payload.offset as usize] ^= 1;
    store.write(&path, bad).await.unwrap();
    assert!(
        reader
            .read(request(&[TABLE_ID_COLUMN]))
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .is_ok()
    );
    assert!(
        reader
            .read(request(&["field_0"]))
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .is_err()
    );
    for offset in [
        end + 64,
        original.len() - TAIL_TRAILER_SIZE,
        original.len() - 8,
    ] {
        let mut bad = original.clone();
        bad[offset] ^= 3;
        store.write(&path, bad).await.unwrap();
        let result = async {
            let reader = format.reader(store.clone(), handle.clone()).await?;
            reader.read(full_request())?.try_collect::<Vec<_>>().await
        }
        .await;
        assert!(result.is_err());
    }
    for length in 0..decoded.len() {
        assert!(
            Page::decode(
                &decoded[..length],
                &trailer.root,
                1,
                trailer.areas(),
                &manifest
            )
            .is_err()
        );
    }
    let mut file = handle.meta_ref().clone();
    let FileFormat::NarthexSamples(samples) = &mut file.format else {
        unreachable!()
    };
    samples.parts.clear();
    let bad = FileHandle::new(file, new_noop_file_purger());
    assert!(format.reader(store, bad).await.is_err());
}

/// Rewrites the stored root page with edited blocks, and returns a handle whose descriptor sizes
/// match the rewritten bytes. Everything else stays valid.
async fn rewrite_blocks(
    store: &ObjectStore,
    handle: FileHandle,
    edit: impl FnOnce(&mut [metadata::Block]),
) -> FileHandle {
    let (manifest, mut trailer, page, mut bytes) = root_page(store, &handle).await;
    let Page::Leaf(mut blocks) = page else {
        panic!("the root page must be a leaf")
    };
    edit(&mut blocks);
    let start = trailer.root.payload.offset as usize;
    let encoded = Page::Leaf(blocks).encode();
    bytes.truncate(start);
    bytes.extend_from_slice(&encoded);
    trailer.root.payload = PayloadReference {
        offset: start as u64,
        stored: encoded.len() as u32,
        decoded: encoded.len() as u32,
        encoding: 1,
        compression: 0,
    };
    // The payload area ends where the pages begin, so only the page's own reference and the
    // file length change.
    bytes.extend_from_slice(&encode_tail(&manifest, 0, &[trailer]));
    rewrite_part(store, handle, bytes).await
}

/// A column whose codec the format does not know can only be skipped: a query that does not
/// project it reads normally, and projecting it is an error rather than silent garbage.
#[tokio::test]
async fn unknown_field_codec_can_only_be_skipped() {
    let store = store();
    let m = metadata();
    let format = ColumnarSamplesFormat::default();
    let handle = build_legacy(
        &format,
        &store,
        m.clone(),
        &[batch(&m, &[(1, 1, 100, 1, 1, Some(7))], false)],
    )
    .await;
    let handle = rewrite_blocks(&store, handle, |blocks| {
        let mut fields = blocks
            .iter_mut()
            .flat_map(|block| block.columns.iter_mut())
            .filter(|column| column.role == 4);
        fields.next().unwrap().payload.encoding = 99;
        assert!(fields.next().is_none());
    })
    .await;
    let reader = format.reader(store, handle).await.unwrap();
    let timestamps = reader
        .read(request(&["ts"]))
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert_eq!(1, timestamps.iter().map(|b| b.num_rows()).sum::<usize>());
    let error = reader
        .read(request(&["field_0"]))
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap_err();
    assert!(
        error.to_string().contains("samples column encoding"),
        "{error}"
    );
}

fn leaf_blocks(page: Page) -> Vec<metadata::Block> {
    match page {
        Page::Leaf(blocks) => blocks,
        Page::Internal(_) => panic!("the root page must be a leaf"),
    }
}

#[tokio::test]
async fn equal_timestamps_share_one_payload() {
    let store = store();
    let m = metadata();
    let format = ColumnarSamplesFormat::default();
    // Series 2 differs from the others in one timestamp that the lookup hash does not cover.
    let rows = (0..3)
        .flat_map(|id| {
            (0..1024).map(move |i| {
                let ts = i * 10 + i64::from(i % 7 == 0 || id == 2 && i == 1);
                (1, id, ts, 1, 1, Some(id * 10_000 + i as u64))
            })
        })
        .collect::<Vec<_>>();
    let written = crate::metrics::NARTHEX_REUSED_TIMESTAMPS.get();
    let mut handles = Vec::new();
    for legacy in [false, true] {
        let input = [batch(&m, &rows, true)];
        let handle = build_samples(&format, &store, m.clone(), &input, legacy).await;
        let (_, _, page, _) = root_page(&store, &handle).await;
        let blocks = leaf_blocks(page);
        assert!(blocks.iter().all(|block| block.shares_time()));
        let times = blocks.iter().map(|block| block.columns[0].payload.offset);
        let times = times.collect::<Vec<_>>();
        assert_eq!(times[0], times[1]);
        assert_ne!(times[0], times[2]);
        assert_ne!(1, blocks[0].columns[0].payload.encoding);
        handles.push(handle);
    }
    assert!(crate::metrics::NARTHEX_REUSED_TIMESTAMPS.get() >= written + 2);
    let metrics = crate::read::scan_util::PartitionMetrics::new(
        m.region_id,
        0,
        "test",
        std::time::Instant::now(),
        true,
        &Default::default(),
    );
    let reader = format.reader(store.clone(), handles[0].clone()).await;
    let mut request = full_request();
    request.metrics = Some(metrics.clone());
    let batches = reader.unwrap().read(request).unwrap();
    batches.try_collect::<Vec<_>>().await.unwrap();
    let report = format!("{metrics:?}");
    for count in ["\"shared_times_decoded\": 2", "\"shared_times_reused\": 1"] {
        assert!(report.contains(count), "{report}");
    }
    // One block per part: the parts have different timestamps at the same offset.
    let parts = ColumnarSamplesFormat {
        part_bytes: 1,
        ..Default::default()
    };
    handles.push(build(&parts, &store, m.clone(), &[batch(&m, &rows, true)]).await);

    for handle in handles {
        let reader = format.reader(store.clone(), handle).await.unwrap();
        for (start, end) in [(None, None), (Some(5), Some(5000))] {
            let mut request = full_request();
            (request.start, request.end) = (start, end);
            let batches = reader.read(request).unwrap();
            let batches = batches.try_collect::<Vec<_>>().await.unwrap();
            let expected = rows.iter().copied().filter(|row| {
                start.is_none_or(|start| row.2 >= start) && end.is_none_or(|end| row.2 < end)
            });
            assert_eq!(expected.collect::<Vec<_>>(), collect_rows(&batches));
        }
    }
}

#[tokio::test]
async fn timestamps_beyond_the_shared_limit_stay_with_their_block() {
    use rand::rngs::StdRng;
    use rand::{Rng, SeedableRng};

    let store = store();
    let m = metadata();
    let format = ColumnarSamplesFormat::default();
    let mut rng = StdRng::seed_from_u64(42);
    let mut rows = Vec::new();
    for id in 0..100 {
        let mut ts = 0;
        for i in 0..2048 {
            ts += rng.random_range(1..1i64 << 50);
            rows.push((1, id, ts, 1, 1, Some(i)));
        }
    }
    let handle = build(&format, &store, m.clone(), &[batch(&m, &rows, true)]).await;
    let (_, _, page, _) = root_page(&store, &handle).await;
    let blocks = leaf_blocks(page);
    let shared = blocks.iter().filter(|block| block.shares_time()).count();
    assert!(0 < shared && shared < blocks.len(), "{shared}");

    let reader = format.reader(store, handle).await.unwrap();
    let batches = reader.read(full_request()).unwrap();
    let batches = batches.try_collect::<Vec<_>>().await.unwrap();
    assert!(rows == collect_rows(&batches));
}

#[tokio::test]
async fn damaged_shared_timestamp_references_are_errors() {
    let store = store();
    let m = metadata();
    let format = ColumnarSamplesFormat::default();
    let rows = (0..3)
        .flat_map(|id| {
            let points = if id == 2 { 20 } else { 40 };
            (0..points).map(move |i| (1, id, i * i, 1, 1, Some(id)))
        })
        .collect::<Vec<_>>();
    type Edit = fn(&mut [metadata::Block]);
    let edits: [(&str, Edit); 7] = [
        ("none", |_| {}),
        ("own column", |b| {
            b[1].columns[0].payload.offset = b[1].columns[3].payload.offset
        }),
        ("column of the next block", |b| {
            b[1].columns[0].payload.offset = b[2].columns[1].payload.offset
        }),
        ("other timestamps", |b| {
            b[1].columns[0].payload = b[2].columns[0].payload
        }),
        ("more timestamps with equal bounds", |b| {
            b[2].columns[0].payload = b[0].columns[0].payload
        }),
        ("unknown compression", |b| {
            b[1].columns[0].payload.compression = 99
        }),
        ("behind the payloads", |b| {
            b[1].columns[0].payload.offset += 1 << 20
        }),
    ];
    for (name, edit) in edits {
        let handle = build_legacy(&format, &store, m.clone(), &[batch(&m, &rows, true)]).await;
        let handle = rewrite_blocks(&store, handle, edit).await;
        let result = async {
            let reader = format.reader(store.clone(), handle).await?;
            reader.read(full_request())?.try_collect::<Vec<_>>().await
        }
        .await;
        match result {
            Ok(batches) => {
                assert_eq!("none", name);
                assert_eq!(rows, collect_rows(&batches));
            }
            Err(_) => assert_ne!("none", name),
        }
    }
}

/// Some bytes decode as sequences and as timestamps. A query for one series does not see that they
/// belong to the block of another.
#[tokio::test]
async fn shared_timestamps_cannot_refer_to_other_columns() {
    let store = store();
    let m = metadata();
    let format = ColumnarSamplesFormat::default();
    let times = [1, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12];
    let sequences = [1, 2, 3, 2, 2, 2, 2, 2, 2, 2, 2];
    let rows = std::iter::zip(times, [1; 11])
        .map(|(time, sequence)| (1, 0, time, sequence, 1, Some(0)))
        .chain(std::iter::zip(times, sequences).map(|(time, seq)| (1, 1, time, seq, 1, Some(0))))
        .collect::<Vec<_>>();
    let handle = build_legacy(&format, &store, m.clone(), &[batch(&m, &rows, true)]).await;
    let handle = rewrite_blocks(&store, handle, |blocks| {
        let sequence = blocks[1].columns[1].payload;
        let time = &mut blocks[0].columns[0].payload;
        assert_eq!((2, 4), (time.encoding, sequence.encoding));
        assert_eq!(
            (time.stored, time.decoded, time.compression),
            (sequence.stored, sequence.decoded, sequence.compression)
        );
        time.offset = sequence.offset;
    })
    .await;
    let mut request = full_request();
    request.selection = SampleSelection::from_sorted_ids([MetricSeriesId {
        table_id: 1,
        tsid: 0,
    }]);
    let reader = format.reader(store, handle).await.unwrap();
    let result = reader.read(request).unwrap().try_collect::<Vec<_>>().await;
    let error = result.map(|b| collect_rows(&b)).unwrap_err().to_string();
    assert!(error.contains("sample timestamps overlap"), "{error}");
}

/// The blocks of other pages are not known when a page is decoded.
#[rstest::rstest]
#[case(0, 1)]
#[case(1, 0)]
#[tokio::test]
async fn timestamps_cannot_refer_to_blocks_of_other_pages(
    #[case] page: usize,
    #[case] other: usize,
) {
    let store = store();
    let m = metadata();
    let format = ColumnarSamplesFormat {
        page_bytes: 1024,
        ..Default::default()
    };
    let rows = scraped_rows(20, 2, 32);
    let handle = build_legacy(&format, &store, m.clone(), &[batch(&m, &rows, true)]).await;
    let manifest = manifest(&store, &handle).await;
    let bytes = store.read(&sample_part_path(&handle, 0)).await.unwrap();
    let bytes = bytes.to_vec();
    let [group]: [Group; 1] = part_groups(&bytes).try_into().unwrap();
    let load = |page: &metadata::PageReference, depth| {
        let start = page.payload.offset as usize;
        let stored = &bytes[start..start + page.payload.stored as usize];
        let decoded = page.payload.unpack(stored).unwrap();
        Page::decode(&decoded, page, depth, group.areas(), &manifest).unwrap()
    };
    let Page::Internal(pages) = load(&group.root, 2) else {
        panic!("expected several leaves")
    };
    let (Page::Leaf(mut blocks), Page::Leaf(others)) =
        (load(&pages[page], 1), load(&pages[other], 1))
    else {
        panic!()
    };
    blocks[0].columns[0].payload.offset = others[0].columns[1].payload.offset;
    let encoded = Page::Leaf(blocks).encode();
    let error = Page::decode(&encoded, &pages[page], 1, group.areas(), &manifest)
        .unwrap_err()
        .to_string();
    assert!(error.contains("sample timestamps overlap"), "{error}");
}

/// Rows of `series` series with incompressible values that use `targets` different irregular
/// timestamps in turn.
fn scraped_rows(series: u64, targets: u64, points: i64) -> Vec<Sample> {
    (0..series)
        .flat_map(|id| {
            let target = (id * 37 % targets) as i64;
            (0..points).map(move |i| {
                let jitter = i64::from((i * 31 + target) % 11 == 0);
                let value = (id * 1_000_003 + i as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15);
                (1, id, i * 1000 + target + jitter, 1, 1, Some(value))
            })
        })
        .collect()
}

#[rstest::rstest]
// More targets than a stream keeps decoded, used again in later prefetch windows. The blocks keep
// the first window too far from the shared timestamps to read what lies between.
#[case(scraped_rows(400, 100, 256))]
// Small blocks: one read could span a window, the blocks of all later ones and its timestamps.
#[case(scraped_rows(1024, 1024, 1))]
#[tokio::test]
async fn full_scan_reads_payloads_once(#[case] rows: Vec<Sample>) {
    let store = store();
    let m = metadata();
    let format = ColumnarSamplesFormat::default();
    let handle = build(&format, &store, m.clone(), &[batch(&m, &rows, true)]).await;
    let (store, reads) = record_reads(store);
    let path = sample_part_path(&handle, 0);
    let group = part_groups(&store.read(&path).await.unwrap().to_vec()).remove(0);
    let reader = format.reader(store, handle).await.unwrap();
    reads.clear();
    let batches = reader.read(full_request()).unwrap();
    let batches = batches.try_collect::<Vec<_>>().await.unwrap();
    assert!(rows == collect_rows(&batches));
    // Payloads cover the area without gaps, so reading each once adds up to its size.
    let areas = group.areas();
    let payload_bytes = reads
        .take()
        .iter()
        .map(|(_, range)| (range.offset(), range.offset() + range.size().unwrap()))
        .filter(|(start, _)| (areas.payload_start..areas.payload_end).contains(start))
        .map(|(start, end)| end.min(areas.payload_end) - start)
        .sum::<u64>();
    assert_eq!(areas.payload_end - areas.payload_start, payload_bytes);
}

/// Reads a part written before encodings 10 to 12, with the timestamps in front of each block.
#[tokio::test]
async fn frozen_timestamps_first_part_is_readable() {
    use crate::cache::{CacheManager, CacheStrategy};

    let bytes =
        include_bytes!("../../../../../tests/compatibility/manifest/narthex/samples-v1.part")
            .to_vec();
    // Series 1 and 2 have the same irregular timestamps, those of series 3 are regular.
    let rows = (1..=3)
        .flat_map(|id| {
            (0..3000i64).map(move |i| {
                let ts = i * 1000 + i64::from(id < 3 && i % 7 == 0);
                let value = (i % 50 != 0).then_some((i as f64 / 4.0).to_bits());
                (1, id, ts, 1, 1, value)
            })
        })
        .collect::<Vec<Sample>>();
    let store = store();
    let file_id = FileId::parse_str("00000000-0000-0000-0000-000000000001").unwrap();
    let handle = samples_handle(
        RegionFileId::new(metadata().region_id, file_id),
        smallvec::smallvec![NarthexSamplePartMeta {
            file_size: bytes.len() as u64,
            tail_size: part_tail_size(&bytes) as u64,
        }],
    );
    store
        .write(&sample_part_path(&handle, 0), bytes)
        .await
        .unwrap();
    let (_, _, page, _) = root_page(&store, &handle).await;
    let blocks = leaf_blocks(page);
    assert!(blocks.len() > 3 && blocks.iter().all(|block| !block.shares_time()));

    let cached = CacheStrategy::EnableAll(Arc::new(
        CacheManager::builder()
            .page_cache_size(1024 * 1024)
            .sst_meta_cache_size(1024 * 1024)
            .build(),
    ));
    // The second read with caches finds the metadata pages there.
    for cache in [None, cached.narthex_cache(), cached.narthex_cache()] {
        let reader =
            reader::SamplesReader::open_cached(store.clone(), handle.clone(), REGION_DIR, cache)
                .await
                .unwrap();
        for (start, end) in [(None, None), (Some(500_000), Some(2_500_001))] {
            let mut request = full_request();
            (request.start, request.end) = (start, end);
            let batches = reader.read(request).unwrap();
            let batches = batches.try_collect::<Vec<_>>().await.unwrap();
            let expected = rows.iter().copied().filter(|row| {
                start.is_none_or(|start| row.2 >= start) && end.is_none_or(|end| row.2 < end)
            });
            assert_eq!(expected.collect::<Vec<_>>(), collect_rows(&batches));
        }
    }
}

#[rstest::rstest]
#[case(scraped_rows(100, 80, 512))]
// Every block and its timestamps lie within a small gap of each other.
#[case(scraped_rows(128, 128, 1))]
#[tokio::test]
async fn small_memory_pools_neither_fail_admitted_scans_nor_multiply_reads(
    #[case] rows: Vec<Sample>,
) {
    use datafusion::execution::memory_pool::{GreedyMemoryPool, MemoryPool};

    let store = store();
    let m = metadata();
    let format = ColumnarSamplesFormat::default();
    let handle = build(&format, &store, m.clone(), &[batch(&m, &rows, true)]).await;
    let (_, group, page, _) = root_page(&store, &handle).await;
    let blocks = leaf_blocks(page);
    let areas = group.areas();
    let (store, reads) = record_reads(store);
    let reader = format.reader(store, handle).await.unwrap();
    for names in [&["ts"][..], &["ts", "field_0"]] {
        // What the blocks would read if none of them shared its timestamps.
        let unshared = blocks
            .iter()
            .flat_map(|block| &block.columns)
            .filter(|column| column.role == 1 || column.role == 4 && names.len() > 1)
            .map(|column| u64::from(column.payload.stored))
            .sum::<u64>();
        let mut admitted = false;
        let metrics = crate::read::scan_util::PartitionMetrics::new(
            m.region_id,
            0,
            "test",
            std::time::Instant::now(),
            true,
            &Default::default(),
        );
        for capacity in (1024..1024 * 1024).step_by(7 * 1024) {
            let pool = Arc::new(GreedyMemoryPool::new(capacity));
            let mut request = request(names);
            request.memory_pool = Some(pool.clone());
            request.metrics = Some(metrics.clone());
            reads.clear();
            let result = reader.read(request).unwrap();
            let result = result.try_collect::<Vec<_>>().await;
            assert_eq!(0, pool.reserved());
            assert!(result.is_ok() || !admitted, "{names:?} {capacity}");
            admitted |= result.is_ok();
            let bytes = reads
                .take()
                .iter()
                .filter(|(_, range)| {
                    (areas.payload_start..areas.payload_end).contains(&range.offset())
                })
                .map(|(_, range)| range.size().unwrap())
                .sum::<u64>();
            // Windows given up under memory pressure are read again block by block.
            let limit = areas.payload_end - areas.payload_start + unshared;
            assert!(bytes <= limit, "{names:?} {capacity}: {bytes} of {limit}");
        }
        assert!(admitted, "{names:?}");
        let report = format!("{metrics:?}");
        assert!(report.contains("\"prefetch_refused\""), "{report}");
    }
}

#[tokio::test]
async fn kept_timestamps_do_not_displace_read_ahead() {
    use datafusion::execution::memory_pool::GreedyMemoryPool;
    use rand::rngs::StdRng;
    use rand::{Rng, SeedableRng};

    let store = store();
    let m = metadata();
    let format = ColumnarSamplesFormat::default();
    // Large timestamps that no other series has, so keeping them never pays off.
    let mut rng = StdRng::seed_from_u64(42);
    let mut rows = Vec::new();
    for id in 0..150 {
        let mut ts = 0;
        for _ in 0..1024 {
            ts += rng.random_range(1..1i64 << 50);
            rows.push((1, id, ts, 1, 1, Some(rng.random::<u64>() >> 2)));
        }
    }
    let handle = build(&format, &store, m.clone(), &[batch(&m, &rows, true)]).await;
    let (store, reads) = record_reads(store);
    let reader = format.reader(store, handle).await.unwrap();
    let mut expected = None;
    for capacity in [
        None,
        Some(4096),
        Some(2560),
        Some(1792),
        Some(1280),
        Some(1024),
    ] {
        let mut request = full_request();
        request.memory_pool = capacity.map(|kib| Arc::new(GreedyMemoryPool::new(kib * 1024)) as _);
        reads.clear();
        let batches = reader.read(request).unwrap();
        let batches = batches.try_collect::<Vec<_>>().await.unwrap();
        assert_eq!(
            rows.len(),
            batches.iter().map(|b| b.num_rows()).sum::<usize>()
        );
        let reads = reads.take();
        let bytes = reads
            .iter()
            .map(|(_, range)| range.size().unwrap())
            .sum::<u64>();
        let expected = *expected.get_or_insert((reads.len(), bytes));
        assert_eq!(expected, (reads.len(), bytes), "{capacity:?}");
    }
}

#[tokio::test]
async fn wide_schema_byte_bound_and_unsupported_input() {
    use datatypes::schema::ColumnSchema;
    use store_api::metadata::{ColumnMetadata, RegionMetadataBuilder};
    let m = metadata();
    let store = store();
    let format = ColumnarSamplesFormat::default();
    let mut builder = RegionMetadataBuilder::from_existing((*m).clone());
    for i in 1..1024 {
        builder.push_column_metadata(ColumnMetadata {
            column_id: 100 + i,
            semantic_type: api::v1::SemanticType::Field,
            column_schema: ColumnSchema::new(
                format!("field_{i}"),
                ConcreteDataType::float64_datatype(),
                true,
            ),
        });
    }
    let wide = Arc::new(builder.build().unwrap());
    let rows: Vec<_> = (0..65).map(|i| (1, 1, i, 1, 1, Some(i as u64))).collect();
    let input = batch(&wide, &rows, false);
    let mut fields = input.schema().fields().to_vec();
    let mut arrays = input.columns().to_vec();
    for i in 1..1024 {
        fields.insert(
            i,
            Arc::new(Field::new(format!("field_{i}"), DataType::Float64, true)),
        );
        arrays.insert(i, input.column(0).clone());
    }
    let input = RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays).unwrap();
    let handle = build(&format, &store, wide, &[input]).await;
    let batches = format
        .reader(store.clone(), handle)
        .await
        .unwrap()
        .read(request(&["field_1023", "ts"]))
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert_eq!(
        batches.iter().map(|b| b.num_rows()).collect::<Vec<_>>(),
        vec![31, 31, 3]
    );
    let wrong = Arc::new(sst_region_metadata_with_encoding(
        PrimaryKeyEncoding::Sparse,
    ));
    let file_id = FileId::random();
    let prefix = format!("{}/samples/{file_id}/", m.region_id.as_u64());
    assert!(
        format
            .writer(wrong, store.clone(), &prefix, file_id)
            .is_err()
    );
    let mut writer = format.writer(m.clone(), store, &prefix, file_id).unwrap();
    let mut bad = (*m).clone();
    bad.column_metadatas
        .iter_mut()
        .find(|c| c.column_id == 3)
        .unwrap()
        .column_schema
        .data_type = ConcreteDataType::timestamp_second_datatype();
    assert!(
        writer
            .write(&batch(&Arc::new(bad), &rows, false))
            .await
            .is_err()
    );
    writer.abort().await.unwrap();
}

struct FaultyWriter {
    inner: oio::Writer,
    fail_write: bool,
    closing: Option<Arc<tokio::sync::Notify>>,
}
impl mock::Write for FaultyWriter {
    async fn write(&mut self, buffer: mock::Buffer) -> mock::Result<()> {
        if self.fail_write {
            return Err(object_store::Error::new(
                object_store::ErrorKind::Unexpected,
                "injected sample write failure",
            ));
        }
        self.inner.write(buffer).await
    }
    async fn close(&mut self) -> mock::Result<mock::Metadata> {
        if let Some(closing) = &self.closing {
            closing.notify_one();
            std::future::pending::<()>().await;
        }
        Err(object_store::Error::new(
            object_store::ErrorKind::Unexpected,
            "injected sample close failure",
        ))
    }
    async fn abort(&mut self) -> mock::Result<()> {
        self.inner.abort().await
    }
}

/// The samples and the series index finalize concurrently, so either side can finish or fail
/// while the other is still in flight.
#[rstest::rstest]
#[case::success(false, true)]
#[case::series_close_error(true, true)]
#[case::row_sequences(false, false)]
#[tokio::test]
async fn external_narthex_pair(#[case] fail_series: bool, #[case] use_file_sequence: bool) {
    use crate::access_layer;
    use crate::test_util::sst_util::new_flat_source_from_record_batches;

    let store = store().layer(
        MockLayerBuilder::default()
            .writer_factory(Arc::new(move |path, _, inner| {
                if fail_series && path.ends_with(".series") {
                    Box::new(FaultyWriter {
                        inner,
                        fail_write: false,
                        closing: None,
                    })
                } else {
                    inner
                }
            }))
            .build()
            .unwrap(),
    );
    let metadata = metadata();
    let source = new_flat_source_from_record_batches(vec![batch(
        &metadata,
        &[(1, 1, 0, 1, 1, Some(7)), (1, 2, 1, 1, 1, Some(8))],
        false,
    )]);
    let result =
        access_layer::write_narthex_pair(&store, REGION_DIR, metadata, source, use_file_sequence)
            .await;
    let objects = region_files(&store).await;
    if fail_series || !use_file_sequence {
        assert!(result.is_err());
        assert!(
            objects.is_empty(),
            "unpublished parts left behind: {objects:?}"
        );
    } else {
        let (samples, index) = result.unwrap();
        assert_eq!((samples.num_rows, samples.num_series), (2, 2));
        assert_eq!(samples.time_range, index.time_range);
        assert!(matches!(index.format, FileFormat::NarthexSeriesIndex(_)));
        let samples_dir = location::narthex_samples_dir(REGION_DIR, samples.file_id);
        let index_dir = location::narthex_series_index_dir(REGION_DIR, index.file_id);
        assert_eq!(objects.len(), 2);
        assert!(objects.contains(&location::narthex_part_path(&samples_dir, 0, "samples")));
        assert!(objects.contains(&location::narthex_part_path(&index_dir, 0, "series")));
    }
}

#[rstest::rstest]
#[case::series_first(".samples", ".series")]
#[case::samples_first(".series", ".samples")]
#[tokio::test]
async fn cancelled_external_narthex_pair_cleans_up_finished_peer(
    #[case] stalled_suffix: &'static str,
    #[case] finished_suffix: &str,
) {
    use crate::access_layer;
    use crate::test_util::sst_util::new_flat_source_from_record_batches;

    let closing = Arc::new(tokio::sync::Notify::new());
    let stalled = closing.clone();
    let store = store().layer(
        MockLayerBuilder::default()
            .writer_factory(Arc::new(move |path, _, inner| {
                if path.ends_with(stalled_suffix) {
                    Box::new(FaultyWriter {
                        inner,
                        fail_write: false,
                        closing: Some(stalled.clone()),
                    })
                } else {
                    inner
                }
            }))
            .build()
            .unwrap(),
    );
    let metadata = metadata();
    let source = new_flat_source_from_record_batches(vec![batch(
        &metadata,
        &[(1, 1, 0, 1, 1, Some(7)), (1, 2, 1, 1, 1, Some(8))],
        false,
    )]);
    let mut write = Box::pin(access_layer::write_narthex_pair(
        &store, REGION_DIR, metadata, source, true,
    ));

    // Poll the pair until one close is blocked and the other object is visible.
    let peer_uploaded = async {
        closing.notified().await;
        while !region_files(&store)
            .await
            .iter()
            .any(|path| path.ends_with(finished_suffix))
        {
            tokio::task::yield_now().await;
        }
    };
    tokio::select! {
        _ = &mut write => panic!("{stalled_suffix} close should be pending"),
        uploaded = tokio::time::timeout(Duration::from_secs(5), peer_uploaded) => uploaded.expect("peer upload"),
    }
    drop(write);

    tokio::time::timeout(Duration::from_secs(5), async {
        while !region_files(&store).await.is_empty() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("cancelling the pair must clean up the finished object");
}

async fn region_files(store: &ObjectStore) -> Vec<String> {
    store
        .list_with(REGION_DIR)
        .recursive(true)
        .await
        .unwrap()
        .into_iter()
        .filter(|entry| entry.metadata().is_file())
        .map(|entry| entry.path().to_string())
        .collect()
}

#[rstest::rstest]
#[case::import(false)]
#[case::versioned_ingest(true)]
#[tokio::test]
async fn local_narthex_pair_uses_admission_sequence_for_reads_and_compaction(#[case] ingest: bool) {
    use crate::access_layer;
    use crate::manifest::action::RegionEdit;
    use crate::test_util::{
        TestEnv, flush_region, sparse_metric_create_request, sparse_metric_put,
        sst_util::new_flat_source_from_record_batches,
    };
    use common_recordbatch::RecordBatches;
    use store_api::{
        region_engine::RegionEngine, region_request::RegionRequest, storage::ScanRequest,
    };

    let mut env = TestEnv::new().await;
    let engine = env.create_engine(Default::default()).await;
    let id = RegionId::new(1024, 0);
    engine
        .handle_request(
            id,
            RegionRequest::Create(sparse_metric_create_request("narthex")),
        )
        .await
        .unwrap();
    let region = engine.find_region(id).unwrap();
    let metadata = region.metadata();
    let key = new_sparse_primary_key(&["api"], &metadata, 42, 7);
    engine
        .handle_request(id, sparse_metric_put(key.clone(), 1000, Some(11.0)))
        .await
        .unwrap();
    flush_region(&engine, id, None).await;
    let before_admission = region.version_control.committed_sequence();

    // One row overwrites the earlier put; the other is visible only after admission.
    let batch = sample_batch(
        &metadata,
        &[key.clone(), key],
        vec![1000, 2000],
        // Neither physical sequence determines visibility when the producer opts in.
        vec![0, 42],
        vec![api::v1::OpType::Put as u8; 2],
        vec![Some(22.0), Some(33.0)],
        false,
    );
    let source = new_flat_source_from_record_batches(vec![batch]);
    let version = metadata.partition_expr_version;
    let layer = &region.access_layer;
    let (samples, index) = if ingest {
        access_layer::write_narthex_pair(
            layer.object_store(),
            &layer.build_region_dir(id),
            metadata,
            source,
            true,
        )
        .await
    } else {
        layer.write_narthex_pair(metadata, source, true).await
    }
    .unwrap();
    let samples = FileMeta {
        region_id: id,
        file_id: samples.file_id,
        file_size: samples.file_size,
        num_rows: samples.num_rows as u64,
        num_series: samples.num_series,
        format: samples.format,
        time_range: samples.time_range,
        ..Default::default()
    };
    if ingest {
        engine
            .ingest_samples_with_series_index(id, samples, index, version)
            .await
            .unwrap();
    } else {
        engine
            .edit_region(
                id,
                RegionEdit {
                    files_to_add: vec![samples.into()],
                    series_indexes_to_add: vec![index.into()],
                    ..Default::default()
                },
            )
            .await
            .unwrap();
    }

    let values = |request| {
        let engine = &engine;
        async move {
            let rows =
                RecordBatches::try_collect(engine.scan_to_stream(id, request).await.unwrap())
                    .await
                    .unwrap();
            rows.iter()
                .flat_map(|batch| {
                    batch
                        .df_record_batch()
                        .column_by_name("field_0")
                        .unwrap()
                        .as_any()
                        .downcast_ref::<Float64Array>()
                        .unwrap()
                        .values()
                        .iter()
                        .copied()
                })
                .collect::<Vec<_>>()
        }
    };
    assert_eq!(values(ScanRequest::default()).await, [22.0, 33.0]);
    assert_eq!(
        values(ScanRequest {
            snapshot_on_scan: true,
            memtable_max_sequence: Some(before_admission),
            ..Default::default()
        })
        .await,
        [11.0]
    );
    crate::engine::compaction_test::compact(&engine, id).await;
    assert_eq!(region.version().ssts.levels()[1].files.len(), 1);
    assert_eq!(values(ScanRequest::default()).await, [22.0, 33.0]);
    engine.stop().await.unwrap();
}

/// Compaction gives the old row the file's largest sequence, above the one stored in the
/// imported update. Only the import's admission sequence orders the two.
#[rstest::rstest]
#[case::local_import(false)]
#[case::foreign_file(true)]
#[tokio::test]
async fn narthex_copy_keeps_imported_rows_above_compacted_ones(#[case] foreign: bool) {
    use common_recordbatch::RecordBatches;
    use datatypes::arrow::array::AsArray;
    use datatypes::arrow::datatypes::Float64Type;
    use store_api::region_engine::{MitoCopyRegionFromRequest, RegionEngine};
    use store_api::region_request::RegionRequest;
    use store_api::storage::ScanRequest;

    use crate::access_layer;
    use crate::config::MitoConfig;
    use crate::engine::compaction_test::compact;
    use crate::manifest::action::RegionEdit;
    use crate::test_util::sst_util::new_flat_source_from_record_batches;
    use crate::test_util::{
        TestEnv, flush_region, sparse_metric_create_request, sparse_metric_put,
    };

    let mut env = TestEnv::new().await;
    let engine = env
        .create_engine(MitoConfig {
            min_compaction_interval: std::time::Duration::from_secs(3600),
            schedule_compaction_after_edit: false,
            ..Default::default()
        })
        .await;
    let [source, copy, second_copy, other] = [0, 1, 2, 3].map(|n| RegionId::new(1024, n));
    let mut create = sparse_metric_create_request("narthex");
    for (key, value) in [("type", "twcs"), ("twcs.time_window", "1h")] {
        create
            .options
            .insert(format!("compaction.{key}"), value.to_string());
    }
    for id in [source, copy, second_copy, other] {
        engine
            .handle_request(id, RegionRequest::Create(create.clone()))
            .await
            .unwrap();
    }
    let region = engine.find_region(source).unwrap();
    let metadata = region.metadata();
    let key = new_sparse_primary_key(&["api"], &metadata, 42, 7);
    let put = async |id, ts, value| {
        engine
            .handle_request(id, sparse_metric_put(key.clone(), ts, Some(value)))
            .await
            .unwrap();
    };
    for ts in [1000, 2000, 3000, 4000] {
        put(source, ts, 1.0).await;
        flush_region(&engine, source, None).await;
    }
    compact(&engine, source).await;

    // The update of ts 2000 is stored with sequence 3.
    if foreign {
        for (ts, value) in [(1000, 1.0), (3000, 1.0), (2000, 20.0)] {
            put(other, ts, value).await;
        }
        flush_region(&engine, other, None).await;
        let manifest = engine
            .find_region(other)
            .unwrap()
            .region_ctx
            .manifest()
            .await;
        let edit = RegionEdit {
            files_to_add: manifest.files.values().cloned().collect(),
            series_indexes_to_add: manifest.series_indexes.values().cloned().collect(),
            ..Default::default()
        };
        engine.edit_region(source, edit).await.unwrap();
    } else {
        let batch = sample_batch(
            &metadata,
            std::slice::from_ref(&key),
            vec![2000],
            vec![3],
            vec![api::v1::OpType::Put as u8],
            vec![Some(20.0)],
            false,
        );
        let version = metadata.partition_expr_version;
        let layer = &region.access_layer;
        let (samples, index) = access_layer::write_narthex_pair(
            layer.object_store(),
            &layer.build_region_dir(source),
            metadata.clone(),
            new_flat_source_from_record_batches(vec![batch]),
            true,
        )
        .await
        .unwrap();
        let samples = FileMeta {
            region_id: source,
            file_id: samples.file_id,
            file_size: samples.file_size,
            num_rows: samples.num_rows as u64,
            num_series: samples.num_series,
            format: samples.format,
            time_range: samples.time_range,
            ..Default::default()
        };
        engine
            .ingest_samples_with_series_index(source, samples, index, version)
            .await
            .unwrap();
    }

    let values = async |id| {
        let stream = engine
            .scan_to_stream(id, ScanRequest::default())
            .await
            .unwrap();
        let mut values = RecordBatches::try_collect(stream)
            .await
            .unwrap()
            .iter()
            .flat_map(|batch| {
                batch
                    .df_record_batch()
                    .column_by_name("field_0")
                    .unwrap()
                    .as_primitive::<Float64Type>()
                    .values()
                    .to_vec()
            })
            .collect::<Vec<_>>();
        values.sort_by(f64::total_cmp);
        values
    };
    let expected = vec![1.0, 1.0, 1.0, 20.0];
    assert_eq!(expected, values(source).await);
    for (from, to) in [(source, copy), (copy, second_copy)] {
        engine
            .copy_region_from(
                to,
                MitoCopyRegionFromRequest {
                    source_region_id: from,
                    parallelism: 2,
                },
            )
            .await
            .unwrap();
        assert_eq!(expected, values(to).await, "copy of {from}");
    }
    compact(&engine, second_copy).await;
    assert_eq!(expected, values(second_copy).await);
    engine.stop().await.unwrap();
}

#[tokio::test]
async fn legacy_narthex_sample_tail_keeps_physical_sequences() {
    let meta = metadata();
    let store = store();
    let file = build_legacy(
        &ColumnarSamplesFormat::default(),
        &store,
        meta.clone(),
        &[batch(&meta, &[(1, 1, 0, 0, 1, Some(42))], false)],
    )
    .await;
    let mut bytes = store
        .read(&sample_part_path(&file, 0))
        .await
        .unwrap()
        .to_vec();
    let groups = part_groups(&bytes);
    let start = bytes.len() - part_tail_size(&bytes);
    let (_, descriptor) = metadata::decode_part_tail(&bytes[start..]).unwrap();
    let actual: serde_json::Value = serde_json::from_slice(descriptor).unwrap();
    let mut legacy: serde_json::Value = serde_json::from_str(include_str!(
        "../../../../../tests/compatibility/manifest/narthex/samples-descriptor.json"
    ))
    .unwrap();
    legacy["file_id"] = serde_json::json!(file.meta_ref().file_id);
    assert_eq!(actual, legacy);
    // A legacy descriptor never opts in, even if every physical sequence is zero.
    bytes.truncate(start);
    bytes.extend(metadata::encode_part_tail(
        &groups,
        &serde_json::to_vec(&legacy).unwrap(),
    ));
    let file = rewrite_part(&store, file, bytes).await;
    let handle = FileHandle::new(
        FileMeta {
            sequence: std::num::NonZeroU64::new(7),
            ..file.meta_ref().clone()
        },
        new_noop_file_purger(),
    );
    let reader = reader::SamplesReader::open(store, handle, REGION_DIR)
        .await
        .unwrap();
    assert_eq!(reader.sequence_override(meta.region_id), None);
}

#[rstest::rstest]
#[tokio::test]
async fn narthex_sequence_override_uses_producer_choice(
    #[values(false, true)] ipc_pages: bool,
    #[values(false, true)] use_file_sequence: bool,
) {
    let metadata = metadata();
    let owner = metadata.region_id;
    let foreign = RegionId::new(owner.table_id(), owner.region_number() + 1);
    let format = ColumnarSamplesFormat {
        ipc_pages,
        use_file_sequence,
        part_bytes: 1,
        block_rows: 1,
        ..Default::default()
    };
    let store = store();
    for sequences in [[0, 0], [3, 7]] {
        let batches = sequences
            .into_iter()
            .enumerate()
            .map(|(time, seq)| batch(&metadata, &[(1, 1, time as i64, seq, 1, Some(42))], false))
            .collect::<Vec<_>>();
        let file = build(&format, &store, metadata.clone(), &batches).await;
        assert_eq!(sample_parts(&file).len(), 2);
        for (preserve_row_sequence, inherits_source_sequence) in
            [(false, false), (false, true), (true, false), (true, true)]
        {
            let handle = FileHandle::new(
                FileMeta {
                    sequence: std::num::NonZeroU64::new(7),
                    preserve_row_sequence,
                    inherits_source_sequence,
                    ..file.meta_ref().clone()
                },
                new_noop_file_purger(),
            );
            let reader = reader::SamplesReader::open(store.clone(), handle, REGION_DIR)
                .await
                .unwrap();
            let local = (!preserve_row_sequence && use_file_sequence).then_some(7);
            assert_eq!(reader.sequence_override(owner), local);
            // A split target reads a file that it took over like the source does.
            let expected = if inherits_source_sequence {
                local
            } else {
                Some(7)
            };
            assert_eq!(reader.sequence_override(foreign), expected);
        }
    }
}

#[rstest::rstest]
#[tokio::test]
async fn output_failures_and_cancelled_finish_clean_up(#[values(false, true)] direct: bool) {
    let m = metadata();
    let format = ColumnarSamplesFormat {
        part_bytes: 1,
        ..Default::default()
    };
    for (second_part_only, fail_write, cancel) in [
        (false, true, false),
        (false, false, false),
        (true, false, false),
        (false, false, true),
        (true, false, true),
    ] {
        let store = store();
        let closing = Arc::new(tokio::sync::Notify::new());
        let observed = closing.clone();
        let layer = MockLayerBuilder::default()
            .writer_factory(Arc::new(move |path, _, inner| {
                if !second_part_only || path.ends_with("part-1.samples") {
                    Box::new(FaultyWriter {
                        inner,
                        fail_write,
                        closing: cancel.then(|| observed.clone()),
                    })
                } else {
                    inner
                }
            }))
            .build()
            .unwrap();
        let file_id = FileId::random();
        let prefix = format!("{}/samples/{file_id}/", m.region_id.as_u64());
        let target = store.clone().layer(layer);
        let batch = batch(
            &m,
            &[(1, 1, 0, 1, 1, Some(7)), (1, 2, 0, 2, 0, None)],
            false,
        );
        let prefix_for_write = prefix.clone();
        let metadata = m.clone();
        let format = format.clone();
        let write = async move {
            if direct {
                let region_id = metadata.region_id;
                let mut writer = super::writer::SamplesWriter::memory(
                    metadata,
                    ColumnarSamplesFormat {
                        part_bytes: 1,
                        ..Default::default()
                    },
                )?;
                writer.push_memory(&batch)?;
                let part = writer.finish_memory()?;
                assert_eq!(part.parts().len(), 2);
                part.upload(
                    &target,
                    &prefix_for_write,
                    region_id,
                    None,
                    false,
                    #[cfg(feature = "enterprise")]
                    None,
                )
                .await
            } else {
                let mut writer = format.writer(metadata, target, &prefix_for_write, file_id)?;
                writer.write(&batch).await?;
                writer.finish().await.map(|_| ())
            }
        };
        if cancel {
            let task = tokio::spawn(write);
            tokio::time::timeout(Duration::from_secs(5), closing.notified())
                .await
                .unwrap();
            task.abort();
            assert!(task.await.unwrap_err().is_cancelled());
            if direct {
                // Flush owns the final objects when it cancels a direct upload.
                continue;
            }
        } else {
            assert!(write.await.is_err());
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
}

fn record_sample_io(store: ObjectStore) -> (ObjectStore, ReadRangeRecorder, Arc<AtomicUsize>) {
    let creations = Arc::new(AtomicUsize::new(0));
    let opened = creations.clone();
    let (store, reads) = record_reads_with(store, move |path| {
        if path.ends_with(".samples") {
            opened.fetch_add(1, Ordering::Relaxed);
        }
    });
    (store, reads, creations)
}

#[tokio::test]
async fn batches_column_io_reuses_readers_and_releases_reservations() {
    use datafusion::execution::memory_pool::{GreedyMemoryPool, MemoryPool};

    let store = store();
    let m = metadata();
    let format = ColumnarSamplesFormat {
        block_rows: 2,
        ..Default::default()
    };
    let input = vec![
        (1, 1, 0, 4, 1, Some(7)),
        (1, 1, 10, 3, 1, Some(8)),
        (1, 1, 20, 2, 1, Some(9)),
        (1, 1, 30, 1, 1, Some(10)),
    ];
    let handle = build_legacy(&format, &store, m.clone(), &[batch(&m, &input, false)]).await;
    let FileFormat::NarthexSamples(samples) = &handle.meta_ref().format else {
        unreachable!()
    };
    let part_size = samples.parts[0].file_size;
    let tail_size = samples.parts[0].tail_size;
    let (store, reads, creations) = record_sample_io(store);
    let reader = format.reader(store, handle).await.unwrap();
    reads.clear();
    let left = reader.read(full_request()).unwrap().try_collect::<Vec<_>>();
    let right = reader.read(full_request()).unwrap().try_collect::<Vec<_>>();
    let (left, right) = tokio::join!(left, right);
    let left = left.unwrap();
    assert_eq!(input, collect_rows(&left));
    assert_eq!(left, right.unwrap());
    assert_eq!(1, creations.load(Ordering::Relaxed));
    {
        let reads = reads.take();
        // Both streams reuse the tail, then read the root, payload, and key frames.
        assert_eq!(8, reads.len());
        assert_eq!(
            2 * (part_size - HEADER_SIZE - tail_size),
            reads
                .iter()
                .map(|(_, range)| range.size().unwrap())
                .sum::<u64>()
        );
    }
    reads.clear();
    let sparse = reader
        .read(request(&["field_0"]))
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert_eq!(4, sparse.iter().map(|b| b.num_rows()).sum::<usize>());
    assert!(
        reads
            .take()
            .iter()
            .map(|(_, range)| range.size().unwrap())
            .sum::<u64>()
            < part_size
    );
    assert_eq!(1, creations.load(Ordering::Relaxed));

    let pool = Arc::new(GreedyMemoryPool::new(1024 * 1024));
    let mut request = full_request();
    request.memory_pool = Some(pool.clone());
    let mut stream = reader.read(request).unwrap();
    assert!(stream.try_next().await.unwrap().is_some());
    assert!(pool.reserved() > 0);
    drop(stream);
    assert_eq!(0, pool.reserved());
    let pool = Arc::new(GreedyMemoryPool::new(1));
    let mut request = full_request();
    request.memory_pool = Some(pool.clone());
    let error = reader.read(request).unwrap().try_next().await.unwrap_err();
    assert_eq!(
        common_error::ext::ErrorExt::status_code(&error),
        common_error::status_code::StatusCode::RuntimeResourcesExhausted
    );
    assert_eq!(0, pool.reserved());
}

#[tokio::test]
async fn boundary_blocks_fetch_remaining_columns_only_for_selected_rows() {
    let store = store();
    let m = metadata();
    let format = ColumnarSamplesFormat {
        block_rows: 3,
        part_bytes: 1,
        ..Default::default()
    };
    let input = vec![
        (1, 1, 0, 6, 1, Some(7)),
        (1, 1, 10, 5, 1, Some(8)),
        (1, 1, 20, 4, 1, Some(9)),
        (1, 1, 30, 3, 1, Some(10)),
        (1, 1, 40, 2, 1, Some(11)),
        (1, 1, 50, 1, 1, Some(12)),
    ];
    let handle = build_legacy(&format, &store, m.clone(), &[batch(&m, &input, false)]).await;
    assert_eq!(2, manifest(&store, &handle).await.files.len());
    let (store, reads, creations) = record_sample_io(store);
    let reader = format.reader(store, handle).await.unwrap();
    reads.clear();
    let mut empty = full_request();
    empty.start = Some(1);
    empty.end = Some(9);
    let batches = reader
        .read(empty)
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert!(batches.is_empty());
    assert_eq!(2, creations.load(Ordering::Relaxed));
    {
        let reads = reads.take();
        // Only the first part reads its root, key frames, and timestamps. The other columns
        // start at the payload header.
        assert_eq!(4, reads.len());
        assert!(reads.iter().all(|(_, range)| range.offset() != HEADER_SIZE));
    }

    reads.clear();
    let mut partial = full_request();
    partial.start = Some(5);
    partial.end = Some(45);
    let batches = reader
        .read(partial)
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert_eq!(input[1..5], collect_rows(&batches));
    assert_eq!(2, creations.load(Ordering::Relaxed));
    let partial_reads = reads.take();
    // Both blocks are fetched whole.
    assert_eq!(8, partial_reads.len());
    let payloads = partial_reads
        .iter()
        .filter(|(_, range)| range.offset() == HEADER_SIZE);
    assert_eq!(2, payloads.count());

    // Pools that admit the prefetch but not the decoded block fall back to reading it again.
    use datafusion::execution::memory_pool::{GreedyMemoryPool, MemoryPool};
    let mut refetched = false;
    for capacity in (256..16 * 1024).step_by(64) {
        reads.clear();
        let pool = Arc::new(GreedyMemoryPool::new(capacity));
        let mut request = full_request();
        request.start = Some(5);
        request.end = Some(45);
        request.memory_pool = Some(pool.clone());
        let result = reader.read(request).unwrap().try_collect::<Vec<_>>().await;
        assert_eq!(0, pool.reserved());
        if let Ok(batches) = result {
            assert_eq!(input[1..5], collect_rows(&batches));
            let mut payloads = HashSet::new();
            refetched |= reads
                .take()
                .iter()
                .filter(|(_, range)| range.offset() == HEADER_SIZE)
                .any(|(path, _)| !payloads.insert(path.clone()));
        }
    }
    assert!(refetched);
}

#[tokio::test]
async fn projected_prefetch_merges_across_values_only_for_full_scans() {
    use rand::rngs::StdRng;
    use rand::{Rng, SeedableRng};

    let store = store();
    let m = metadata();
    let format = ColumnarSamplesFormat::default();
    // Incompressible values separate consecutive sequence chunks by more
    // than the selective read gap.
    let mut rng = StdRng::seed_from_u64(42);
    let mut rows = Vec::new();
    for id in 0..4 {
        for ts in 0..1024 {
            rows.push((1, id, ts, 1, 1, Some(rng.random())));
        }
    }
    let handle = build(&format, &store, m.clone(), &[batch(&m, &rows, true)]).await;
    let (store, reads) = record_reads(store);
    let reader = format.reader(store, handle).await.unwrap();

    let all = request(&["ts", SEQUENCE]);
    let mut bounded = all.clone();
    bounded.start = Some(0);
    bounded.end = Some(1024);
    let mut partial = bounded.clone();
    partial.end = Some(1023);
    let mut table = all.clone();
    table.table_id = Some(1);
    let mut selected = all.clone();
    selected.selection = select_ids(1, [0, 3]);
    let first_read_size = async |req, series: usize, points: i64| {
        reads.clear();
        let batches = reader
            .read(req)
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(batches.len(), series);
        for batch in batches {
            let (times, _) =
                datatypes::timestamp::timestamp_array_to_primitive(batch.column(0)).unwrap();
            assert!(times.values().iter().copied().eq(0..points));
        }
        let reads = reads.take();
        let first = reads
            .iter()
            .find(|(_, range)| range.offset() == HEADER_SIZE)
            .unwrap();
        first.1.size().unwrap()
    };

    // A selective read stops after the first sequence chunk. A full
    // scan reaches the next block in that same physical read.
    let selective_size = first_read_size(table, 4, 1024).await;
    for (req, series, points, coalesced) in [
        (selected, 2, 1024, false),
        (partial, 4, 1023, false),
        (all, 4, 1024, true),
        (bounded, 4, 1024, true),
    ] {
        let size = first_read_size(req, series, points).await;
        assert_eq!(size > selective_size, coalesced);
    }
}

#[tokio::test]
async fn blocks_cut_by_the_window_share_reads_unless_it_may_miss_their_samples() {
    let store = store();
    let m = metadata();
    let format = ColumnarSamplesFormat::default();
    let regular = (0..100)
        .flat_map(|id| (0..20).map(move |i| (1, id, i * 10, 1, 1, Some(id))))
        .collect::<Vec<_>>();
    // Each series has dense samples, a long gap and a last sample. The values compress poorly,
    // so they keep the timestamps of adjacent blocks too far apart to share a read.
    let gapped = |in_gap: Option<i64>| {
        (0..20)
            .flat_map(|id| {
                (0..1000).chain(in_gap).chain([1_000_000]).map(move |ts| {
                    let noise =
                        (id * 1_000_003 + ts as u64 + 1).wrapping_mul(0x9e37_79b9_7f4a_7c15);
                    (1, id, ts, 1, 1, Some(1.0f64.to_bits() | noise >> 12))
                })
            })
            .collect::<Vec<_>>()
    };
    let value_bytes = 20 * 1000 * 8;
    for (input, start, end, max_reads, max_bytes) in [
        (regular, 50, 100, 4, u64::MAX),
        (gapped(None), 500_000, 500_100, usize::MAX, value_bytes / 4),
        (
            gapped(Some(500_050)),
            500_000,
            500_100,
            usize::MAX,
            u64::MAX,
        ),
        // Reaches the first or the last sample, so no block needs a second read.
        (gapped(None), -10, 1, 24, u64::MAX),
        (gapped(None), 999_999, 1_000_100, 24, u64::MAX),
    ] {
        let handle = build(&format, &store, m.clone(), &[batch(&m, &input, true)]).await;
        let (recorded, reads, _) = record_sample_io(store.clone());
        let reader = format.reader(recorded, handle).await.unwrap();
        reads.clear();
        let mut window = full_request();
        window.start = Some(start);
        window.end = Some(end);
        let output = reader
            .read(window)
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        let expected = input
            .iter()
            .filter(|row| (start..end).contains(&row.2))
            .cloned()
            .collect::<Vec<_>>();
        assert_eq!(expected, collect_rows(&output));
        let reads = reads.take();
        let bytes = reads.iter().map(|(_, r)| r.size().unwrap()).sum::<u64>();
        assert!(reads.len() <= max_reads, "{} reads", reads.len());
        assert!(bytes <= max_bytes, "{bytes} bytes");
    }
}

#[tokio::test]
async fn series_read_windows_are_bounded_and_gap_rows_are_not_returned() {
    let store = store();
    let m = metadata();
    let format = ColumnarSamplesFormat::default();
    let input = (0..260)
        .map(|id| (1, id, 0, 1, 1, Some(id)))
        .collect::<Vec<_>>();
    let handle = build_legacy(&format, &store, m.clone(), &[batch(&m, &input, false)]).await;
    let (store, reads) = record_reads(store);
    let reader = format.reader(store, handle).await.unwrap();
    reads.clear();
    let all = reader
        .read(full_request())
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert_eq!(input, collect_rows(&all));
    let (full_bytes, first_window_bytes) = {
        let reads = reads.take();
        // One root, three payload windows, and the selected keys. The tail was read at open.
        assert_eq!(6, reads.len());
        // The initial read-ahead window is the first read of block 0's first column: it starts
        // at the payload header, while the header, trailer, and page reads do not. Anchor on
        // that range rather than on an index so a reordered traversal cannot point the
        // assertions below at some later window.
        let (_, window) = reads
            .iter()
            .find(|(_, range)| range.offset() == HEADER_SIZE)
            .expect("the initial payload window must be read");
        let window_size = window.size().unwrap() as usize;
        // One row per block and three payload columns: 8 + 1 + 8 bytes each. A read that
        // spans the whole 128-block window is far larger than a single block's columns.
        assert!(
            window_size >= 128 * (8 + 1 + 8),
            "the anchored read must be the initial 128-block window, not one block: {window_size}"
        );
        (
            reads.iter().map(|(_, r)| r.size().unwrap()).sum::<u64>(),
            window_size,
        )
    };
    reads.clear();
    let mut request = full_request();
    request.selection = select_ids(1, [0, 259]);
    let selected = reader
        .read(request)
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert_eq!(vec![input[0], input[259]], collect_rows(&selected));
    assert!(
        reads
            .take()
            .iter()
            .map(|(_, r)| r.size().unwrap())
            .sum::<u64>()
            < full_bytes
    );

    reads.clear();
    let mut request = full_request();
    request.selection = select_ids(1, [0, 2]);
    let selected = reader
        .read(request)
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert_eq!(vec![input[0], input[2]], collect_rows(&selected));
    // The intervening series is read as a gap, but never decoded or returned: only the
    // leaf that owns both selected blocks, one payload window and the shared timestamps behind
    // all blocks are fetched.
    assert_eq!(3, reads.take().len());

    use datafusion::execution::memory_pool::{GreedyMemoryPool, MemoryPool};
    // The first pool rejects read-ahead outright. The second admits the first window, three columns
    // of 128 blocks and 16 bytes of shared timestamps, but leaves no room for block decoding. Both
    // also hold the part's retained exact keys, which are charged to the scan pool before the
    // window is attempted: 260 series x (key bytes + the struct + allocator rounding).
    let keys_bytes = 260 * (new_sparse_primary_key(&["a", "b"], &m, 1, 0).len() + 32 + 64);
    for capacity in [
        64 * 1024,
        2 * (first_window_bytes + 16) + (128 * 3 + 1) * 256 + keys_bytes,
    ] {
        reads.clear();
        let pool = Arc::new(GreedyMemoryPool::new(capacity));
        let mut request = full_request();
        request.memory_pool = Some(pool.clone());
        let all = reader
            .read(request.clone())
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(input, collect_rows(&all));
        assert_eq!(0, pool.reserved());
        {
            let reads = reads.take();
            assert!(reads.len() > 6);
            // The fallback reads that same first column one block at a time, so only the larger
            // pool's first payload read spans the whole window. Read order depends on the pool,
            // which is why the anchor is the range rather than an index.
            let initial = reads
                .iter()
                .find(|(_, range)| range.offset() == HEADER_SIZE)
                .map(|(_, range)| range.size().unwrap() as usize);
            assert_eq!(
                capacity != 64 * 1024,
                initial == Some(first_window_bytes),
                "only the larger pool should admit the initial 128-block prefetch: {initial:?}"
            );
        }
        let mut stream = reader.read(request).unwrap();
        assert!(stream.try_next().await.unwrap().is_some());
        drop(stream);
        assert_eq!(0, pool.reserved());
    }
}

/// Keys live in the part's key area, not in the metadata pages: a page keeps a fixed-size
/// reference whatever the key length is, and the area holds one copy per covered series.
#[tokio::test]
async fn keys_are_kept_out_of_metadata_pages() {
    let store = store();
    let meta = metadata();
    let format = ColumnarSamplesFormat::default();
    let label = "x".repeat(1024);
    let keys = (0..3)
        .map(|tsid| new_sparse_primary_key(&[label.as_str(), "z"], &meta, 1, tsid))
        .collect::<Vec<_>>();
    let handle = build_legacy(
        &format,
        &store,
        meta.clone(),
        &[keyed_batch(&meta, &keys, &[100, 100, 100], false)],
    )
    .await;
    let (_, trailer, page, _) = root_page(&store, &handle).await;
    assert!(
        page.retained_size() < 3 * 1024,
        "retained size {} still stores the keys in the page",
        page.retained_size()
    );
    assert_eq!(
        keys.iter().map(|key| key.len() as u64).sum::<u64>(),
        trailer.logical_key_end - trailer.payload_end,
        "the key area holds one copy of each key"
    );
}

/// One stream builds one decoder and one scratch, however many compressed blocks it reads.
///
/// Nothing else observes that reuse: a fresh decoder or scratch per block returns the same
/// rows, so the codec's context counter and the scratch counter are what pin it.
#[tokio::test]
async fn stream_reuses_one_decoder_and_scratch_across_compressed_blocks() {
    let store = store();
    let meta = metadata();
    // Four blocks of one series, each with a payload large enough to be stored compressed.
    let format = ColumnarSamplesFormat {
        block_rows: 1024,
        ..Default::default()
    };
    // Not a short decimal, which would be bit-packed instead of compressed.
    let value = (1.0f64 / 3.0).to_bits();
    let rows: Vec<_> = (0..4096)
        .map(|index| (1, 7, index as i64, 1, 1, Some(value)))
        .collect();
    let handle = build(&format, &store, meta.clone(), &[batch(&meta, &rows, false)]).await;
    let manifest = manifest(&store, &handle).await;
    assert_eq!(1, manifest.files.len());
    // Inspecting the root page can already populate the thread's decompression context.
    let contexts = columnar_codec::contexts_built();
    // Every block must decode a compressed payload, or a decoder rebuilt per block would build
    // no context and the assertion below could not fail.
    let (_, _, page, _) = root_page(&store, &handle).await;
    let Page::Leaf(blocks) = page else {
        panic!("one leaf page holds every block");
    };
    assert_eq!(4, blocks.len());
    assert!(blocks.iter().all(|block| {
        block
            .columns
            .iter()
            .any(|column| column.payload.compression == 1)
    }));
    let reader = format.reader(store, handle).await.unwrap();

    let scratches = reader::scratches_built();
    let batches = reader
        .read(full_request())
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();

    // Every block was read once, and all of them shared the stream's single decoder.
    assert_eq!(4, batches.len());
    assert_eq!(rows, collect_rows(&batches));
    assert_eq!(
        contexts + 1,
        columnar_codec::contexts_built(),
        "the root page and all sample blocks must share one zstd context"
    );
    assert_eq!(
        scratches + 1,
        reader::scratches_built(),
        "a stream must build its scratch once, not once per block"
    );
}

/// Streams own separate output scratch and reuse the decoding thread's context.
#[tokio::test]
async fn streams_reuse_the_thread_context_and_keep_separate_output_scratch() {
    let store = store();
    let meta = metadata();
    let format = ColumnarSamplesFormat {
        block_rows: 1024,
        ..Default::default()
    };
    let rows: Vec<_> = (0..2048)
        .map(|index| (1, 7, index as i64, 1, 1, Some(0)))
        .collect();
    let handle = build(&format, &store, meta.clone(), &[batch(&meta, &rows, false)]).await;
    let reader = format.reader(store, handle).await.unwrap();
    let contexts = columnar_codec::contexts_built();
    let scratches = reader::scratches_built();
    let first = reader
        .read(full_request())
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    let second = reader
        .read(full_request())
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert_eq!(2, first.len());
    assert_eq!(first.len(), second.len());
    assert_eq!(collect_rows(&first), collect_rows(&second));
    assert_eq!(contexts + 1, columnar_codec::contexts_built());
    assert_eq!(scratches + 2, reader::scratches_built());
}

/// A block belongs to exactly one exact series, so its key is emitted once per batch. The
/// scan reservation therefore budgets one key per block instead of one per row: a block of
/// 8192 rows with a 1 KiB key costs 1 KiB of identity, not 8 MiB.
#[tokio::test]
async fn exact_key_is_emitted_once_per_batch() {
    use datafusion::execution::memory_pool::{GreedyMemoryPool, MemoryPool};

    let store = store();
    let m = metadata();
    let format = ColumnarSamplesFormat {
        block_rows: MAX_ROWS,
        ..Default::default()
    };
    let label = "x".repeat(1024);
    let keys = vec![new_sparse_primary_key(&[label.as_str(), "z"], &m, 1, 7); 8192];
    let times = (0..8192_i64).collect::<Vec<_>>();
    let handle = build_legacy(
        &format,
        &store,
        m.clone(),
        &[keyed_batch(&m, &keys, &times, false)],
    )
    .await;
    let reader = format.reader(store, handle).await.unwrap();
    let mut request = request(&[TABLE_ID_COLUMN, TSID_COLUMN, "ts"]);
    // A pooled read that only has to hold one key per batch succeeds; a per-row key column of
    // 8 MiB would not fit here.
    let pool = Arc::new(GreedyMemoryPool::new(4 * 1024 * 1024));
    request.memory_pool = Some(pool.clone());
    let batches = reader
        .read(request)
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert_eq!(8192, batches.iter().map(|b| b.num_rows()).sum::<usize>());
    let expected = exact(&m, &[label.as_str(), "z"], 1, 7);
    assert!(batches.iter().all(|batch| batch.key() == &expected));
    // The key is the batch's, not a column: the artifact schema keeps it, output batches do not.
    assert!(
        batches
            .iter()
            .all(|batch| batch.column_by_name(PRIMARY_KEY).is_none())
    );
    assert_eq!(0, pool.reserved());
}

/// The reservation must cover what a batch actually retains, and identity must not be charged
/// per row: 2135 rows under a 1 KiB key would be over 2 MiB of keys alone.
#[tokio::test]
async fn exact_key_output_reservation_covers_the_retained_array() {
    use datafusion::execution::memory_pool::{GreedyMemoryPool, MemoryPool};

    let store = store();
    let m = metadata();
    let format = ColumnarSamplesFormat {
        block_rows: MAX_ROWS,
        ..Default::default()
    };
    let label = "x".repeat(1024);
    let rows = 2135;
    let keys = vec![new_sparse_primary_key(&[label.as_str(), "z"], &m, 1, 7); rows];
    let key_len = keys[0].len();
    let times = (0..rows as i64).collect::<Vec<_>>();
    let handle = build_legacy(
        &format,
        &store,
        m.clone(),
        &[keyed_batch(&m, &keys, &times, false)],
    )
    .await;
    let reader = format.reader(store.clone(), handle).await.unwrap();
    // The key is returned with the batch, so projecting it as a column is refused instead of
    // silently repeating it once per row.
    assert!(
        reader
            .read(SamplesReadRequest {
                projection: vec![PRIMARY_KEY.to_string()],
                ..Default::default()
            })
            .is_err()
    );
    let pool = Arc::new(GreedyMemoryPool::new(128 * 1024 * 1024));
    let mut request = request(&[TABLE_ID_COLUMN, TSID_COLUMN, "ts"]);
    request.memory_pool = Some(pool.clone());
    let mut stream = reader.read(request).unwrap();
    let batch = stream.try_next().await.unwrap().expect("one batch");
    assert_eq!(rows, batch.num_rows());
    // The batch is yielded while its reservation is still held, so the two are comparable.
    let retained = batch.get_array_memory_size();
    let reserved = pool.reserved();
    assert!(
        reserved >= retained,
        "reservation {reserved} is below the {retained} bytes the yielded batch retains"
    );
    // No per-row identity term survives: the estimate is far below one key per row, and the
    // key itself is retained once rather than once per row.
    assert!(
        reserved < rows * key_len,
        "reservation {reserved} still charges {rows} keys of {key_len} bytes"
    );
    assert!(
        reserved < retained + rows * key_len,
        "reservation {reserved} dwarfs the {retained} bytes retained"
    );
    drop(batch);
    drop(stream);
    assert_eq!(0, pool.reserved());
}

/// Sparse selections must bound aligned cache reads as well as selected column bytes.
#[rstest::rstest]
#[case(1024 * 1024)]
#[case(128 * 1024)]
#[case(64 * 1024)]
#[tokio::test]
async fn sparse_cached_reads_fit_the_scan_pool(#[case] capacity: usize) {
    use crate::cache::{CacheManager, CacheStrategy};
    use datafusion::execution::memory_pool::{GreedyMemoryPool, MemoryPool};
    let store = store();
    let m = metadata();
    let input = (0..256_u64)
        .flat_map(|id| {
            let count = if id % 2 == 0 { 1 } else { 2000 };
            (0..count).map(move |t| {
                (
                    1,
                    id,
                    t,
                    1,
                    1,
                    Some((t as u64).wrapping_mul(0x9e3779b97f4a7c15)),
                )
            })
        })
        .collect::<Vec<_>>();
    let handle = build(
        &ColumnarSamplesFormat::default(),
        &store,
        m.clone(),
        &[batch(&m, &input, false)],
    )
    .await;
    let strategy = CacheStrategy::EnableAll(Arc::new(
        CacheManager::builder().page_cache_size(1024 * 1024).build(),
    ));
    let reader =
        reader::SamplesReader::open_cached(store, handle, REGION_DIR, strategy.narthex_cache())
            .await
            .unwrap();
    let pool = Arc::new(GreedyMemoryPool::new(capacity));
    let mut request = full_request();
    request.memory_pool = Some(pool.clone());
    request.selection = select_ids(1, (0..256).step_by(2));
    let rows = reader
        .read(request.clone())
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert_eq!(
        collect_rows(&rows),
        input
            .iter()
            .copied()
            .filter(|r| r.1 % 2 == 0)
            .collect::<Vec<_>>()
    );
    assert_eq!(pool.reserved(), 0);
}

#[tokio::test]
async fn aligned_payload_cache_reuses_gap_bytes_across_readers() {
    use crate::cache::{CacheManager, CacheStrategy};
    use datafusion::execution::memory_pool::{GreedyMemoryPool, MemoryPool};

    let store = store();
    let m = metadata();
    let input = (1..=2)
        .flat_map(|id| (0..3).map(move |t| (1, id, t, 1, 1, Some(t as u64))))
        .collect::<Vec<_>>();
    let handle = build(
        &ColumnarSamplesFormat::default(),
        &store,
        m.clone(),
        &[batch(&m, &input, false)],
    )
    .await;
    let (store, reads) = record_reads(store);
    let strategy = CacheStrategy::EnableAll(Arc::new(
        CacheManager::builder()
            .page_cache_size(1024 * 1024)
            .sst_meta_cache_size(1024 * 1024)
            .build(),
    ));
    for id in [1, 2] {
        reads.clear();
        let reader = reader::SamplesReader::open_cached(
            store.clone(),
            handle.clone(),
            REGION_DIR,
            strategy.narthex_cache(),
        )
        .await
        .unwrap();
        let mut request = full_request();
        request.selection = select_ids(1, [id]);
        request.start = Some(1);
        request.end = Some(3);
        let rows = reader
            .read(request)
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(
            input
                .iter()
                .copied()
                .filter(|r| r.1 == id && r.2 >= 1)
                .collect::<Vec<_>>(),
            collect_rows(&rows)
        );
        if id == 2 {
            assert!(
                reads.take().is_empty(),
                "a different series must reuse the aligned over-read, including boundary values"
            );
        }
    }
    let reader =
        reader::SamplesReader::open_cached(store, handle, REGION_DIR, strategy.narthex_cache())
            .await
            .unwrap();
    let pool = Arc::new(GreedyMemoryPool::new(1024 * 1024));
    let mut request = full_request();
    request.memory_pool = Some(pool.clone());
    let mut stream = reader.read(request).unwrap();
    assert!(stream.try_next().await.unwrap().is_some());
    assert!(pool.reserved() > 0);
    drop(stream);
    assert_eq!(0, pool.reserved());
    let pool = Arc::new(GreedyMemoryPool::new(1));
    let mut request = full_request();
    request.memory_pool = Some(pool.clone());
    assert!(reader.read(request).unwrap().try_next().await.is_err());
    assert_eq!(0, pool.reserved());
}

/// The pieces of `range` under the fixed boundary table a reader used to build per
/// stream: the header, then the data and index area of every group, then the tail.
#[cfg(feature = "enterprise")]
fn table_pieces(
    groups: &[Group],
    tail_start: u64,
    range: std::ops::Range<u64>,
) -> Vec<(SliceKind, std::ops::Range<u64>)> {
    let mut spans = vec![(0, SliceKind::Metadata)];
    for group in groups {
        spans.push((group.start, SliceKind::Data));
        spans.push((group.payload_end, SliceKind::Index));
    }
    spans.push((tail_start, SliceKind::Metadata));
    let mut pieces = Vec::new();
    let mut index = spans.partition_point(|(start, _)| *start <= range.start);
    let mut position = range.start;
    while position < range.end {
        let kind = spans[index - 1].1;
        let end = spans
            .get(index)
            .map_or(range.end, |(next, _)| (*next).min(range.end));
        pieces.push((kind, position..end));
        position = end;
        index += 1;
    }
    pieces
}

/// The purpose and range of every slice a part read asked the shared cache for.
#[cfg(feature = "enterprise")]
fn slice_pieces(slices: &[CacheSlice]) -> Vec<(SliceKind, std::ops::Range<u64>)> {
    slices
        .iter()
        .map(|slice| match slice {
            CacheSlice::Metadata(Some(range)) => (SliceKind::Metadata, range.clone()),
            CacheSlice::Index(range) => (SliceKind::Index, range.clone()),
            CacheSlice::Data(Some(range)) => (SliceKind::Data, range.clone()),
            // A part read always names its range; only a whole-object read omits it.
            CacheSlice::Metadata(None) | CacheSlice::Data(None) => {
                panic!("a part read names its range")
            }
        })
        .collect()
}

/// A scanner with no local write cache reads an IPC part from the shared cache
/// alone, asking for one slice per purpose and never touching the store.
#[cfg(feature = "enterprise")]
#[tokio::test]
async fn remote_only_scan_reads_ipc_parts_through_the_shared_cache() {
    use crate::cache::columnar::NarthexCache;
    use crate::cache::remote_cache::{CacheSlice, ObjectKind, RemoteReadContext};
    use crate::cache::test_util::{InMemoryRemoteCache, test_narthex_object};

    let store = store();
    let m = metadata();
    let input = (0..4)
        .flat_map(|id| (0..2).map(move |t| (1, id, t, 1, 1, Some(t as u64))))
        .collect::<Vec<_>>();
    let format = ColumnarSamplesFormat {
        ipc_pages: true,
        ..Default::default()
    };
    let handle = build(&format, &store, m.clone(), &[batch(&m, &input, false)]).await;
    let direct = reader::SamplesReader::open(store.clone(), handle.clone(), REGION_DIR)
        .await
        .unwrap();
    let expected = collect_rows(
        &direct
            .read(full_request())
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap(),
    );
    let path = sample_part_path(&handle, 0);
    let bytes = store.read(&path).await.unwrap().to_bytes();
    let groups = part_groups(&bytes);
    let tail_start = bytes.len() as u64 - part_tail_size(&bytes) as u64;

    let remote = Arc::new(InMemoryRemoteCache::default());
    let object = test_narthex_object(&path, bytes.len() as u64, ObjectKind::NarthexSamples);
    remote.insert(&object, bytes);
    let cache = NarthexCache::with_remote(
        None,
        Some(remote.clone()),
        RemoteReadContext {
            storage_name: None,
            time_window_size: Some(60),
            logical_region_id: Some(m.region_id),
        },
    );

    let (store, reads) = record_reads(store);
    let reader = reader::SamplesReader::open_cached(store, handle, REGION_DIR, cache)
        .await
        .unwrap();
    let batches = reader
        .read(full_request())
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert_eq!(collect_rows(&batches), expected);
    assert!(
        reads.take().is_empty(),
        "a full shared-cache hit must not read the object store"
    );

    let slices = remote
        .reads()
        .into_iter()
        .flat_map(|read| read.slices)
        .collect::<Vec<_>>();
    // The tail is metadata, the IPC read-ahead window splits into payload data
    // and the group's metadata pages, which are index bytes.
    assert!(slices.iter().any(|s| matches!(s, CacheSlice::Metadata(_))));
    assert!(slices.iter().any(|s| matches!(s, CacheSlice::Data(_))));
    assert!(slices.iter().any(|s| matches!(s, CacheSlice::Index(_))));
    // Every read of this multi-ID scan is classified from the shared groups alone,
    // so it splits exactly where the fixed per-stream table used to split it.
    for read in remote.reads() {
        let pieces = slice_pieces(&read.slices);
        let range = pieces
            .first()
            .expect("a read never asks for nothing")
            .1
            .start..pieces.last().unwrap().1.end;
        assert_eq!(
            pieces,
            table_pieces(&groups, tail_start, range),
            "{:?}",
            read.slices
        );
    }
}

/// A multi-ID read has no per-stream group subset, so it classifies against the shared
/// group list. Every read still splits where the fixed table split and returns the bytes
/// the store holds.
#[cfg(feature = "enterprise")]
#[tokio::test]
async fn multi_id_reads_split_on_the_shared_group_boundaries() {
    use crate::cache::columnar::{
        NarthexCache, NarthexPartKey, ObjectReader, PartArea, SliceSpans,
    };
    use crate::cache::file_cache::FileType;
    use crate::cache::remote_cache::{ObjectKind, RemoteReadContext};
    use crate::cache::test_util::{InMemoryRemoteCache, test_narthex_object};

    let store = store();
    let (m, handle, bytes, groups, _, _) = ipc_point_fixture(&store).await;
    let path = sample_part_path(&handle, 0);
    let len = bytes.len() as u64;
    let tail_size = part_tail_size(&bytes) as u64;
    let tail_start = len - tail_size;
    let remote = Arc::new(InMemoryRemoteCache::default());
    let object = test_narthex_object(&path, len, ObjectKind::NarthexSamples);
    remote.insert(&object, bytes.clone());
    let cache = NarthexCache::with_remote(
        None,
        Some(remote.clone()),
        RemoteReadContext {
            storage_name: None,
            time_window_size: Some(60),
            logical_region_id: Some(m.region_id),
        },
    );
    let (store, reads) = record_reads(store);
    let reader = ObjectReader::open(
        cache.as_ref(),
        Some(&handle),
        FileType::Samples(0),
        &store,
        &path,
        len,
    )
    .await
    .unwrap();
    let area = PartArea::with_spans(
        reader,
        cache,
        NarthexPartKey {
            samples_location: None,
            generation: handle.file_id().file_id(),
            part_id: 0,
        },
        0..len,
        SliceSpans::Groups(Arc::new(groups.clone())),
    );

    // Every group and part boundary, so most reads cross one.
    let mut offsets = vec![0, 1, HEADER_SIZE - 1, HEADER_SIZE, tail_start, len];
    for group in &groups {
        offsets.extend([
            group.start,
            group.payload_end,
            group.root.payload.end().unwrap(),
        ]);
    }
    offsets.sort_unstable();
    offsets.dedup();
    for &start in &offsets {
        for &end in offsets.iter().filter(|&&end| end > start) {
            let taken = remote.reads().len();
            assert_eq!(
                area.read(start..end).await.unwrap(),
                bytes.slice(start as usize..end as usize),
                "{start}..{end}"
            );
            let recorded = remote.reads();
            assert_eq!(recorded.len(), taken + 1, "{start}..{end}");
            assert_eq!(
                slice_pieces(&recorded[taken].slices),
                table_pieces(&groups, tail_start, start..end),
                "{start}..{end}"
            );
        }
    }
    assert!(
        reads.take().is_empty(),
        "a full shared-cache hit must not read the object store"
    );

    // Several ranges in one request keep their own bytes and their request order.
    let ranges = vec![
        groups[1].start..groups[2].payload_end,
        tail_start..len,
        groups[0].start..groups[0].payload_end,
    ];
    let taken = remote.reads().len();
    let fetched = area.fetch(ranges.clone()).await.unwrap();
    for (part, range) in fetched.iter().zip(&ranges) {
        assert_eq!(*part, bytes.slice(range.start as usize..range.end as usize));
    }
    let recorded = remote.reads();
    assert_eq!(recorded.len(), taken + 1);
    let expected = ranges
        .iter()
        .flat_map(|range| table_pieces(&groups, tail_start, range.clone()))
        .collect::<Vec<_>>();
    assert_eq!(slice_pieces(&recorded[taken].slices), expected);
}

/// Scan partitions select different series from the same small IPC page.
#[tokio::test]
async fn concurrent_ipc_reads_share_cached_pages() {
    use crate::cache::{CacheManager, CacheStrategy};
    use crate::read::scan_util::PartitionMetrics;
    use datafusion::execution::memory_pool::{GreedyMemoryPool, MemoryPool};

    let store = store();
    let m = metadata();
    let input = (0..16)
        .flat_map(|id| (0..3).map(move |t| (1, id, t, 1, 1, Some(t as u64))))
        .collect::<Vec<_>>();
    let format = ColumnarSamplesFormat {
        ipc_pages: true,
        ..Default::default()
    };
    let handle = build(&format, &store, m.clone(), &[batch(&m, &input, false)]).await;
    let bytes = store.read(&sample_part_path(&handle, 0)).await.unwrap();
    let [group]: [Group; 1] = part_groups(&bytes.to_bytes()).try_into().unwrap();
    let metrics = || {
        PartitionMetrics::new(
            m.region_id,
            0,
            "test",
            std::time::Instant::now(),
            true,
            &Default::default(),
        )
    };
    // Without a time filter, one series reads its whole group in a single window.
    let whole_group = || {
        let mut request = full_request();
        request.selection = select_ids(1, [0]);
        request
    };
    let direct = reader::SamplesReader::open(store.clone(), handle.clone(), REGION_DIR)
        .await
        .unwrap();
    let direct_metrics = metrics();
    let mut request = whole_group();
    request.metrics = Some(direct_metrics.clone());
    let rows = direct.read(request).unwrap().try_collect::<Vec<_>>();
    assert_eq!(collect_rows(&rows.await.unwrap()), input[..3]);
    let report = format!("{direct_metrics:?}");
    let payload = group.root.payload.offset - group.start;
    assert!(
        report.contains(&format!("\"fetched\": {payload}")),
        "{payload} {report}"
    );

    let (store, reads) = record_reads(store);
    let strategy = CacheStrategy::EnableAll(Arc::new(
        CacheManager::builder()
            .page_cache_size(1024 * 1024)
            .sst_meta_cache_size(1024 * 1024)
            .build(),
    ));
    let reader =
        reader::SamplesReader::open_cached(store, handle, REGION_DIR, strategy.narthex_cache())
            .await
            .unwrap();
    reads.clear();
    let pool = Arc::new(GreedyMemoryPool::new(1024 * 1024));
    for expected_reads in [1, 0] {
        let round = metrics();
        let partitions = (0..4).map(|partition| {
            let mut request = full_request();
            request.selection = select_ids(1, [partition, partition + 8]);
            request.start = Some(1);
            request.memory_pool = Some(pool.clone());
            request.metrics = Some(round.clone());
            let rows = reader.read(request).unwrap().try_collect::<Vec<_>>();
            async move { (partition, rows.await.unwrap()) }
        });
        for (partition, rows) in futures::future::join_all(partitions).await {
            assert_eq!(
                collect_rows(&rows),
                input
                    .iter()
                    .copied()
                    .filter(|r| r.1 % 8 == partition && r.1 / 8 < 2 && r.2 >= 1)
                    .collect::<Vec<_>>()
            );
        }
        assert_eq!(expected_reads, reads.take().len());
        // One directory read loads the page with every sample, so the payload only hits it.
        let report = format!("{round:?}");
        let json: serde_json::Value = serde_json::from_str(&report).unwrap();
        let io = &json["metrics"]["narthex_metrics"];
        assert_eq!(
            io["counts"]["samples_store_ranges"].as_u64(),
            (expected_reads == 1).then_some(1)
        );
        assert_eq!(
            io["bytes"]["samples_store"].as_u64(),
            (expected_reads == 1).then_some(bytes.len() as u64)
        );
        assert!(io["bytes"]["series_store"].is_null());
        let directory = group.root.payload.end().unwrap() - group.root.payload.offset;
        let fetched = format!("\"fetched\": {}", bytes.len() as u64 - directory);
        assert_eq!(expected_reads == 1, report.contains(&fetched), "{report}");
        assert_eq!(
            expected_reads == 1,
            report.contains("\"payload_cache_misses\""),
            "{report}"
        );
        assert!(report.contains("\"payload_cache_hits\""), "{report}");
    }

    let warm = metrics();
    let mut request = whole_group();
    request.memory_pool = Some(pool.clone());
    request.metrics = Some(warm.clone());
    let rows = reader.read(request).unwrap().try_collect::<Vec<_>>();
    assert_eq!(collect_rows(&rows.await.unwrap()), input[..3]);
    let report = format!("{warm:?}");
    assert!(report.contains("\"payload_cache_hits\""), "{report}");
    for loaded in ["payload_cache_misses", "payload_reads", "fetched"] {
        assert!(!report.contains(&format!("\"{loaded}\"")), "{report}");
    }
    assert_eq!(0, pool.reserved());
}

mod keys;

/// One IPC part with one small group per series, so a single part holds several.
async fn ipc_point_part(
    store: &ObjectStore,
    series: u64,
) -> (RegionMetadataRef, FileHandle, Vec<Sample>) {
    let meta = metadata();
    let rows =
        |id: u64| -> [Sample; 2] { [(1, id + 1, 0, 1, 1, Some(0)), (1, id + 1, 1, 1, 1, Some(1))] };
    let format = ColumnarSamplesFormat {
        ipc_pages: true,
        ..Default::default()
    };
    let batches = (0..series)
        .map(|id| batch(&meta, &rows(id), false))
        .collect::<Vec<_>>();
    let handle = build(&format, store, meta.clone(), &batches).await;
    let input = (0..series).flat_map(rows).collect();
    (meta, handle, input)
}

/// A group offset that cannot be added to its page length is an error, not a panic.
#[tokio::test]
async fn sample_tail_offsets_are_checked() {
    let store = store();
    let (_, handle, _) = ipc_point_part(&store, 2).await;
    let bytes = store
        .read(&sample_part_path(&handle, 0))
        .await
        .unwrap()
        .to_bytes();
    let manifest = manifest(&store, &handle).await;
    let tail_start = bytes.len() - part_tail_size(&bytes);
    let (directory, _) = metadata::decode_part_tail(&bytes[tail_start..]).unwrap();
    let mut directory = directory.to_vec();
    // The first group's metadata page now ends past `u64::MAX`.
    directory[40..48].copy_from_slice(&u64::MAX.to_le_bytes());
    let index =
        metadata::PartTailIndex::new(directory.into(), tail_start as u64, &manifest.files[0])
            .unwrap();
    let error = index
        .groups_from(0)
        .err()
        .expect("a corrupt offset must fail the directory walk");
    assert!(error.to_string().contains("offset overflow"), "{error}");
}

/// A small IPC part, its groups, and the second group's series and rows.
#[cfg(feature = "enterprise")]
async fn ipc_point_fixture(
    store: &ObjectStore,
) -> (
    RegionMetadataRef,
    FileHandle,
    bytes::Bytes,
    Vec<Group>,
    MetricSeriesId,
    Vec<Sample>,
) {
    let (meta, handle, input) = ipc_point_part(store, 4).await;
    let bytes = store
        .read(&sample_part_path(&handle, 0))
        .await
        .unwrap()
        .to_bytes();
    let groups = part_groups(&bytes);
    assert_eq!(4, groups.len(), "one group per batch");
    let target = groups[1].root.bounds.first;
    let rows = input
        .iter()
        .copied()
        .filter(|r| r.0 == target.table_id && r.1 == target.tsid)
        .collect::<Vec<_>>();
    assert_eq!(2, rows.len(), "the selected group holds one series");
    (meta, handle, bytes, groups, target, rows)
}

/// A page as large as the part makes a single-ID read classify every group its
/// aligned read covers, including the neighbours around the selected one.
#[cfg(feature = "enterprise")]
#[tokio::test]
async fn ipc_point_read_classifies_page_aligned_neighbour_spans() {
    use crate::cache::columnar::NarthexCache;
    use crate::cache::remote_cache::{ObjectKind, RemoteReadContext};
    use crate::cache::test_util::{InMemoryRemoteCache, test_narthex_object};
    use crate::cache::{CacheManager, CacheStrategy};

    let store = store();
    let (m, handle, bytes, groups, target, expected_rows) = ipc_point_fixture(&store).await;
    let path = sample_part_path(&handle, 0);
    let len = bytes.len() as u64;
    // The areas a read of the whole part must report, straight from the group offsets.
    let mut expected = vec![CacheSlice::Metadata(Some(0..groups[0].start))];
    for group in &groups {
        let end = group.root.payload.end().unwrap();
        expected.push(CacheSlice::Data(Some(group.start..group.payload_end)));
        expected.push(CacheSlice::Index(group.payload_end..end));
    }
    expected.push(CacheSlice::Metadata(Some(
        groups.last().unwrap().root.payload.end().unwrap()..len,
    )));

    let remote = Arc::new(InMemoryRemoteCache::default());
    let object = test_narthex_object(&path, len, ObjectKind::NarthexSamples);
    remote.insert(&object, bytes);
    let manager = CacheManager::builder()
        .sst_meta_cache_size(1024 * 1024)
        .build_with_page_cache(1024 * 1024, len);
    let cache = NarthexCache::with_remote(
        CacheStrategy::EnableAll(Arc::new(manager)).narthex_cache(),
        Some(remote.clone()),
        RemoteReadContext {
            storage_name: None,
            time_window_size: Some(60),
            logical_region_id: Some(m.region_id),
        },
    );

    let (store, reads) = record_reads(store);
    let reader = reader::SamplesReader::open_cached(store, handle, REGION_DIR, cache)
        .await
        .unwrap();
    let mut request = full_request();
    request.selection = select_ids(target.table_id, [target.tsid]);
    let batches = reader
        .read(request)
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert_eq!(collect_rows(&batches), expected_rows);
    assert!(
        reads.take().is_empty(),
        "a full shared-cache hit must not read the object store"
    );

    // One aligned page covers the part, so its pieces must be exactly the areas its
    // own group offsets describe, neighbours included.
    let page = remote
        .reads()
        .into_iter()
        .find(|read| {
            read.slices
                .iter()
                .any(|slice| matches!(slice, CacheSlice::Metadata(Some(range)) if range.start == 0))
        })
        .expect("the aligned page read starts at the part header");
    assert_eq!(page.slices, expected);
}

/// A single-ID read decodes only the groups that hold the ID, so an entry it never
/// visits must not fail it, while the full-directory scan still rejects it.
#[cfg(feature = "enterprise")]
#[tokio::test]
async fn ipc_point_read_skips_an_invalid_unvisited_directory_entry() {
    use super::metadata::GROUP_BYTES;
    use crate::cache::columnar::NarthexCache;
    use crate::cache::remote_cache::{ObjectKind, RemoteReadContext};
    use crate::cache::test_util::{InMemoryRemoteCache, test_narthex_object};

    let store = store();
    let (m, handle, bytes, groups, target, expected) = ipc_point_fixture(&store).await;
    let path = sample_part_path(&handle, 0);

    // Reject the last group's depth, which the selected group never reaches.
    let last = groups.len() - 1;
    assert_ne!(groups[last].root.bounds.first, target);
    let entry = bytes.len() - part_tail_size(&bytes) + last * GROUP_BYTES;
    let mut corrupted = bytes.to_vec();
    corrupted[entry + 64..entry + 68].fill(0);
    let remote = Arc::new(InMemoryRemoteCache::default());
    let object = test_narthex_object(&path, corrupted.len() as u64, ObjectKind::NarthexSamples);
    remote.insert(&object, corrupted.clone().into());
    let handle = rewrite_part(&store, handle, corrupted).await;
    let cache = NarthexCache::with_remote(
        None,
        Some(remote),
        RemoteReadContext {
            storage_name: None,
            time_window_size: Some(60),
            logical_region_id: Some(m.region_id),
        },
    );

    let (store, reads) = record_reads(store);
    let reader = reader::SamplesReader::open_cached(store, handle, REGION_DIR, cache)
        .await
        .unwrap();
    let mut request = full_request();
    request.selection = select_ids(target.table_id, [target.tsid]);
    let batches = reader
        .read(request)
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert_eq!(collect_rows(&batches), expected);
    assert!(
        reads.take().is_empty(),
        "a full shared-cache hit must not read the object store"
    );
    let error = reader
        .read(full_request())
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .expect_err("the full directory must reject the invalid entry");
    assert!(error.to_string().contains("sample group"), "{error}");
}

/// One damaged directory entry of a samples part.
#[cfg(feature = "enterprise")]
#[derive(Clone, Copy, Debug)]
enum DamagedEntry {
    /// The payload reference points past `u64::MAX`.
    PayloadOffset,
    /// The group depth is not a metadata page depth.
    Depth,
}

#[cfg(feature = "enterprise")]
impl DamagedEntry {
    /// Returns `bytes` with one directory entry of `group` damaged.
    fn apply(self, bytes: &bytes::Bytes, group: usize) -> Vec<u8> {
        use super::metadata::GROUP_BYTES;

        let entry = bytes.len() - part_tail_size(bytes) + group * GROUP_BYTES;
        let mut damaged = bytes.to_vec();
        match self {
            // Keep the nonzero length: only the reference itself becomes invalid.
            Self::PayloadOffset => {
                damaged[entry + 40..entry + 48].copy_from_slice(&u64::MAX.to_le_bytes())
            }
            Self::Depth => damaged[entry + 64..entry + 68].fill(0),
        }
        damaged
    }

    /// Failure a full scan reports. A damaged reference already fails while decoding the
    /// entry, before the group boundaries are checked.
    fn full_scan_error(self) -> &'static str {
        match self {
            Self::PayloadOffset => "sample payload offset overflow",
            Self::Depth => "sample group",
        }
    }
}

/// A point read whose page spans a damaged neighbour still returns the selected series,
/// with and without a shared route, while a full scan still rejects the directory.
#[cfg(feature = "enterprise")]
#[rstest::rstest]
#[case::bad_payload_offset(DamagedEntry::PayloadOffset, false)]
#[case::bad_depth(DamagedEntry::Depth, true)]
#[tokio::test]
async fn ipc_point_read_survives_a_damaged_neighbour_entry(
    #[case] damage: DamagedEntry,
    // A whole-part page makes the aligned read classify the damaged neighbour too.
    #[case] page_cache: bool,
) {
    use crate::cache::columnar::NarthexCache;
    use crate::cache::remote_cache::{ObjectKind, RemoteReadContext};
    use crate::cache::test_util::{InMemoryRemoteCache, test_narthex_object};
    use crate::cache::{CacheManager, CacheStrategy};

    let store = store();
    let (m, handle, bytes, groups, target, expected_rows) = ipc_point_fixture(&store).await;
    let path = sample_part_path(&handle, 0);
    let len = bytes.len() as u64;
    // The third group is a neighbour of the selected one.
    assert_ne!(groups[2].root.bounds.first, target);
    let damaged = damage.apply(&bytes, 2);
    let handle = rewrite_part(&store, handle, damaged.clone()).await;

    // Without a route the reader classifies nothing.
    let plain = reader::SamplesReader::open(store.clone(), handle.clone(), REGION_DIR)
        .await
        .unwrap();
    let mut request = full_request();
    request.selection = select_ids(target.table_id, [target.tsid]);
    let rows = plain
        .read(request)
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert_eq!(collect_rows(&rows), expected_rows, "{damage:?}");

    let cache = page_cache.then(|| {
        let manager = CacheManager::builder()
            .sst_meta_cache_size(1024 * 1024)
            .build_with_page_cache(1024 * 1024, len);
        CacheStrategy::EnableAll(Arc::new(manager)).narthex_cache()
    });
    let remote = Arc::new(InMemoryRemoteCache::default());
    let object = test_narthex_object(&path, len, ObjectKind::NarthexSamples);
    remote.insert(&object, bytes::Bytes::from(damaged));
    let cache = NarthexCache::with_remote(
        cache.flatten(),
        Some(remote),
        RemoteReadContext {
            storage_name: None,
            time_window_size: Some(60),
            logical_region_id: Some(m.region_id),
        },
    );
    let reader = reader::SamplesReader::open_cached(store, handle, REGION_DIR, cache)
        .await
        .unwrap();
    let mut request = full_request();
    request.selection = select_ids(target.table_id, [target.tsid]);
    let rows = reader
        .read(request)
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert_eq!(
        collect_rows(&rows),
        expected_rows,
        "{damage:?} through a shared route"
    );
    let error = reader
        .read(full_request())
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .expect_err("a full scan must reject the damaged directory");
    // The metadata cache wraps loader failures in `LoadSstMeta`.
    let cause = match &error {
        crate::error::Error::LoadSstMeta { source, .. } => source.as_ref(),
        other => other,
    };
    assert!(
        cause.to_string().contains(damage.full_scan_error()),
        "{error:?}"
    );
}

/// A directory the classifier cannot read costs only the classification: the request is
/// served directly, in order, duplicates and empty ranges included.
#[cfg(feature = "enterprise")]
#[rstest::rstest]
#[case::bad_payload_offset(DamagedEntry::PayloadOffset)]
#[case::bad_depth(DamagedEntry::Depth)]
#[tokio::test]
async fn unreadable_directory_falls_back_to_direct_reads(#[case] damage: DamagedEntry) {
    use crate::cache::columnar::{
        NarthexCache, NarthexPartKey, ObjectReader, PartArea, SliceSpans,
    };
    use crate::cache::file_cache::FileType;
    use crate::cache::remote_cache::{ObjectKind, RemoteReadContext};
    use crate::cache::test_util::{InMemoryRemoteCache, test_narthex_object};

    let store = store();
    let (m, handle, bytes, _, _, _) = ipc_point_fixture(&store).await;
    let len = bytes.len() as u64;
    let tail_start = len - part_tail_size(&bytes) as u64;
    let manifest = manifest(&store, &handle).await;
    let damaged = damage.apply(&bytes, 2);
    let (directory, _) = metadata::decode_part_tail(&damaged[tail_start as usize..]).unwrap();
    let index = metadata::PartTailIndex::new(
        bytes::Bytes::copy_from_slice(directory),
        tail_start,
        &manifest.files[0],
    )
    .unwrap();
    // The cache holds other bytes, so serving a classified piece from it would show.
    let remote = Arc::new(InMemoryRemoteCache::default());
    let path = sample_part_path(&handle, 0);
    let object = test_narthex_object(&path, len, ObjectKind::NarthexSamples);
    remote.insert(&object, bytes::Bytes::from(vec![0; len as usize]));
    let cache = NarthexCache::with_remote(
        None,
        Some(remote.clone()),
        RemoteReadContext {
            storage_name: None,
            time_window_size: Some(60),
            logical_region_id: Some(m.region_id),
        },
    );
    let reader = ObjectReader::open(
        cache.as_ref(),
        Some(&handle),
        FileType::Samples(0),
        &store,
        &path,
        len,
    )
    .await
    .unwrap();
    let area = PartArea::with_spans(
        reader,
        cache,
        NarthexPartKey {
            samples_location: None,
            generation: handle.file_id().file_id(),
            part_id: 0,
        },
        0..len,
        SliceSpans::Directory(index),
    );

    // The tail classifies without a search, the next range crosses the damaged entry.
    let ranges = vec![tail_start..len, 0..tail_start, tail_start..len, 0..0];
    let fetched = area.fetch(ranges.clone()).await.unwrap();
    let expected = ranges
        .iter()
        .map(|range| bytes.slice(range.start as usize..range.end as usize))
        .collect::<Vec<_>>();
    assert_eq!(fetched, expected, "{damage:?}");
    assert!(
        remote.reads().is_empty(),
        "a fallback must not consult the shared cache"
    );
}

/// Cached `SamplesDescriptor` metadata must not retain the backing buffer of a
/// zero-copy tail slice returned by a shared cache.
#[cfg(feature = "enterprise")]
#[tokio::test]
async fn cached_tail_descriptor_detaches_remote_buffer_owner() {
    use std::sync::Mutex;

    use crate::cache::columnar::NarthexCache;
    use crate::cache::remote_cache::{
        BoxBytesStream, BoxWriteFrameStream, CacheObject, RemoteCache, RemoteCacheRef,
        RemoteReadContext,
    };
    use crate::cache::{CacheManager, CacheStrategy};

    struct OwnedPart {
        bytes: Vec<u8>,
        _token: Arc<()>,
    }

    impl AsRef<[u8]> for OwnedPart {
        fn as_ref(&self) -> &[u8] {
            &self.bytes
        }
    }

    struct OwnedRemoteCache {
        part: Mutex<Option<bytes::Bytes>>,
        batch_calls: AtomicUsize,
    }

    #[async_trait::async_trait]
    impl RemoteCache for OwnedRemoteCache {
        async fn get(&self, _obj: &CacheObject<'_>, _slice: &CacheSlice) -> Option<bytes::Bytes> {
            None
        }

        async fn get_batch(
            &self,
            _obj: &CacheObject<'_>,
            slices: &[CacheSlice],
            _prefetch: &[CacheSlice],
        ) -> Vec<Option<bytes::Bytes>> {
            self.batch_calls.fetch_add(1, Ordering::Relaxed);
            let Some(part) = self.part.lock().unwrap().clone() else {
                return vec![None; slices.len()];
            };
            slices
                .iter()
                .map(|slice| {
                    let range = match slice {
                        CacheSlice::Metadata(Some(range)) | CacheSlice::Data(Some(range)) => {
                            range.clone()
                        }
                        CacheSlice::Index(range) => range.clone(),
                        CacheSlice::Metadata(None) | CacheSlice::Data(None) => 0..part.len() as u64,
                    };
                    (range.end <= part.len() as u64)
                        .then(|| part.slice(range.start as usize..range.end as usize))
                })
                .collect()
        }

        async fn get_stream(
            &self,
            _obj: &CacheObject<'_>,
            _slice: &CacheSlice,
        ) -> Option<BoxBytesStream> {
            None
        }

        async fn put(&self, _obj: &CacheObject<'_>, _slice: &CacheSlice, _value: bytes::Bytes) {}

        async fn put_object(&self, _obj: &CacheObject<'_>, _frames: BoxWriteFrameStream) {}
    }

    let store = store();
    let (m, handle, bytes, _, target, expected) = ipc_point_fixture(&store).await;
    let token = Arc::new(());
    let owned = bytes::Bytes::from_owner(OwnedPart {
        bytes: bytes.to_vec(),
        _token: token.clone(),
    });
    let remote = Arc::new(OwnedRemoteCache {
        part: Mutex::new(Some(owned)),
        batch_calls: AtomicUsize::new(0),
    });
    let remote_ref: RemoteCacheRef = remote.clone();
    let manager = Arc::new(
        CacheManager::builder()
            .sst_meta_cache_size(1024 * 1024)
            .build(),
    );
    let cache = NarthexCache::with_remote(
        CacheStrategy::EnableAll(manager.clone()).narthex_cache(),
        Some(remote_ref),
        RemoteReadContext {
            storage_name: None,
            time_window_size: Some(60),
            logical_region_id: Some(m.region_id),
        },
    );

    let first = reader::SamplesReader::open_cached(
        store.clone(),
        handle.clone(),
        REGION_DIR,
        cache.clone(),
    )
    .await
    .unwrap();
    assert_eq!(remote.batch_calls.load(Ordering::Relaxed), 1);

    // Drop the remote cache's copy of the whole part while the metadata cache and
    // opened reader stay alive.
    *remote.part.lock().unwrap() = None;
    assert_eq!(
        Arc::strong_count(&token),
        1,
        "cached PartTailIndex must not retain the remote tail buffer owner"
    );

    // A second open hits the cached descriptor and still reads rows accurately.
    let second = reader::SamplesReader::open_cached(store, handle, REGION_DIR, cache)
        .await
        .unwrap();
    assert_eq!(
        remote.batch_calls.load(Ordering::Relaxed),
        1,
        "second open must reuse the cached descriptor"
    );
    let mut request = full_request();
    request.selection = select_ids(target.table_id, [target.tsid]);
    let batches = second
        .read(request)
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert_eq!(collect_rows(&batches), expected);
    drop(first);
    drop(manager);
}

/// Multi-group IPC read-ahead accounts for temporary split-piece reassembly when
/// routing through a shared cache, and falls back to a direct contiguous read
/// when a tight pool only fits a single copy.
#[cfg(feature = "enterprise")]
#[tokio::test]
async fn ipc_mixed_range_join_accounts_for_reassembly_and_falls_back_on_tight_pool() {
    use datafusion::execution::memory_pool::{GreedyMemoryPool, MemoryPool, MemoryReservation};

    use crate::cache::columnar::NarthexCache;
    use crate::cache::remote_cache::{ObjectKind, RemoteReadContext};
    use crate::cache::test_util::{InMemoryRemoteCache, test_narthex_object};

    #[derive(Debug)]
    struct PeakPool {
        inner: GreedyMemoryPool,
        peak: AtomicUsize,
    }
    impl std::fmt::Display for PeakPool {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "peak")
        }
    }
    impl MemoryPool for PeakPool {
        fn name(&self) -> &str {
            "peak"
        }
        fn grow(&self, reservation: &MemoryReservation, additional: usize) {
            self.inner.grow(reservation, additional);
            self.peak
                .fetch_max(self.inner.reserved(), Ordering::Relaxed);
        }
        fn shrink(&self, reservation: &MemoryReservation, shrink: usize) {
            self.inner.shrink(reservation, shrink);
        }
        fn try_grow(
            &self,
            reservation: &MemoryReservation,
            additional: usize,
        ) -> datafusion::common::Result<()> {
            self.inner.try_grow(reservation, additional)?;
            self.peak
                .fetch_max(self.inner.reserved(), Ordering::Relaxed);
            Ok(())
        }
        fn reserved(&self) -> usize {
            self.inner.reserved()
        }
    }

    let store = store();
    let (meta, handle, expected) = ipc_point_part(&store, 16).await;
    let path = sample_part_path(&handle, 0);
    let bytes = store.read(&path).await.unwrap().to_bytes();
    let groups = part_groups(&bytes);
    assert_eq!(groups.len(), 16);
    let window_start = groups[0].start;
    let window_end = groups.last().unwrap().root.payload.end().unwrap();
    let coalesced_window_len = (window_end - window_start) as usize;
    assert!(
        window_end - window_start <= ipc_pages::MAX_COALESCED_GROUP,
        "all groups must fit in one read-ahead window"
    );

    // Measure the single-copy peak reservation on an unrouted scan of the same part.
    let unrouted_peak = Arc::new(PeakPool {
        inner: GreedyMemoryPool::new(usize::MAX),
        peak: AtomicUsize::new(0),
    });
    let unrouted_reader = reader::SamplesReader::open(store.clone(), handle.clone(), REGION_DIR)
        .await
        .unwrap();
    let mut unrouted_req = full_request();
    unrouted_req.memory_pool = Some(unrouted_peak.clone());
    let unrouted_batches = unrouted_reader
        .read(unrouted_req)
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert_eq!(collect_rows(&unrouted_batches), expected);
    drop(unrouted_batches);
    assert_eq!(unrouted_peak.reserved(), 0);
    let single_copy_peak = unrouted_peak.peak.load(Ordering::Relaxed);
    assert!(
        single_copy_peak < 2 * coalesced_window_len,
        "single-copy peak ({single_copy_peak}) must leave room below 2x window ({})",
        2 * coalesced_window_len
    );

    // Route through the shared cache with no page cache or local write cache.
    let remote = Arc::new(InMemoryRemoteCache::default());
    let object = test_narthex_object(&path, bytes.len() as u64, ObjectKind::NarthexSamples);
    remote.insert(&object, bytes);
    let cache = NarthexCache::with_remote(
        None,
        Some(remote),
        RemoteReadContext {
            storage_name: None,
            time_window_size: Some(60),
            logical_region_id: Some(meta.region_id),
        },
    );
    let (origin_store, origin_reads) = record_reads(store);
    let routed_reader = reader::SamplesReader::open_cached(origin_store, handle, REGION_DIR, cache)
        .await
        .unwrap();
    assert!(
        origin_reads.take().is_empty(),
        "opening the tail must hit the shared cache"
    );

    // (a) With an unbounded peak-tracking pool, the routed scan hits the shared cache,
    // accounts for temporary 2x reassembly scratch, and returns to 0 reserved at completion.
    let routed_peak = Arc::new(PeakPool {
        inner: GreedyMemoryPool::new(usize::MAX),
        peak: AtomicUsize::new(0),
    });
    let mut routed_req = full_request();
    routed_req.memory_pool = Some(routed_peak.clone());
    let routed_batches = routed_reader
        .read(routed_req)
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert_eq!(collect_rows(&routed_batches), expected);
    assert!(
        origin_reads.take().is_empty(),
        "shared cache must serve the full scan without reading origin"
    );
    assert!(
        routed_peak.peak.load(Ordering::Relaxed) >= 2 * coalesced_window_len,
        "routed peak ({}) must account for 2x coalesced window ({})",
        routed_peak.peak.load(Ordering::Relaxed),
        2 * coalesced_window_len
    );
    drop(routed_batches);
    assert_eq!(routed_peak.reserved(), 0);

    // (b) With a tight pool sized for the single-copy peak (< 2x coalesced window),
    // split-piece reassembly falls back to a direct contiguous origin read instead of
    // failing with ScanMemoryExhausted.
    let tight_pool = Arc::new(GreedyMemoryPool::new(single_copy_peak));
    let mut tight_req = full_request();
    tight_req.memory_pool = Some(tight_pool.clone());
    let tight_batches = routed_reader
        .read(tight_req)
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert_eq!(collect_rows(&tight_batches), expected);
    let fallback_reads = origin_reads.take();
    assert_eq!(
        fallback_reads.len(),
        1,
        "tight pool must fall back to one direct contiguous origin read"
    );
    assert_eq!(
        (
            fallback_reads[0].1.offset(),
            fallback_reads[0].1.size().unwrap()
        ),
        (window_start, window_end - window_start)
    );
    drop(tight_batches);
    assert_eq!(tight_pool.reserved(), 0);
}

/// Narthex readers pin the samples SST until the stream is dropped.
#[tokio::test]
async fn narthex_file_reader_pins_sst_lifetime() {
    use crate::sst::file_purger::FilePurger;

    #[derive(Debug)]
    struct CountingPurger(Arc<AtomicUsize>);
    impl FilePurger for CountingPurger {
        fn purge_file(&self, _: FileMeta) {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }
    let store = store();
    let meta = metadata();
    let rows = vec![
        (1, 2, 100, 7, 0, Some(1.5f64.to_bits())),
        (1, 2, 101, 8, 0, None),
    ];
    let built = build(
        &ColumnarSamplesFormat::default(),
        &store,
        meta.clone(),
        &[batch(&meta, &rows, false)],
    )
    .await;
    let file_meta = built.meta_ref();
    let restored: FileMeta =
        serde_json::from_str(&serde_json::to_string(file_meta).unwrap()).unwrap();
    assert_eq!(file_meta, &restored);
    drop(built);
    let purged = Arc::new(AtomicUsize::new(0));
    let file = FileHandle::new(restored, Arc::new(CountingPurger(purged.clone())));
    let reader = reader::SamplesReader::open(store, file.clone(), REGION_DIR)
        .await
        .unwrap();
    file.mark_deleted();
    drop(file);
    let stream = reader.read(full_request()).unwrap();
    drop(reader);
    assert_eq!(0, purged.load(Ordering::Relaxed));
    let batches: Vec<_> = stream.try_collect().await.unwrap();
    assert_eq!(rows, collect_rows(&batches));
    assert_eq!(1, purged.load(Ordering::Relaxed));
}

#[test]
fn narthex_region_schema_rejected_before_writes() {
    let options = crate::region::options::RegionOptions {
        sst_format: Some(crate::sst::FormatType::Narthex),
        ..Default::default()
    };
    options.validate_schema(&metadata()).unwrap();
    let unsupported_field = sst_region_metadata_with_encoding(PrimaryKeyEncoding::Sparse);
    assert!(options.validate_schema(&unsupported_field).is_err());
    let dense = sst_region_metadata_with_encoding(PrimaryKeyEncoding::Dense);
    assert!(options.validate_schema(&dense).is_err());
}

#[cfg(feature = "enterprise")]
#[tokio::test]
async fn rolled_samples_wait_for_the_logical_file_window() {
    use crate::cache::remote_cache::{ObjectKind, RemoteWriteContext};
    use crate::cache::remote_write::RemoteParts;
    use crate::cache::test_util::InMemoryRemoteCache;
    use common_time::Timestamp;

    let store = store();
    let metadata = metadata();
    let id = FileId::random();
    let prefix = location::narthex_samples_dir(REGION_DIR, id);
    let format = ColumnarSamplesFormat {
        block_rows: 1,
        part_bytes: 1,
        ..Default::default()
    };
    let mut writer = Box::new(
        writer::SamplesWriter::new(format, metadata.clone(), store.clone(), &prefix, id).unwrap(),
    );
    let remote = Arc::new(InMemoryRemoteCache::default());
    let end = Timestamp::new_millisecond(60_000);
    let ctx = RemoteWriteContext::for_narthex_at(remote.clone(), None, metadata.region_id, 60, end)
        .unwrap();
    writer.set_remote_write(RemoteParts::new(
        ctx,
        metadata.region_id,
        ObjectKind::NarthexSamples,
        None,
    ));
    for ts in [59_999, 60_000] {
        writer
            .write(&batch(&metadata, &[(1, 1, ts, 1, 1, Some(42))], false))
            .await
            .unwrap();
    }
    assert!(remote.published().is_empty());
    writer.set_time_end(end);
    let (_, inventory) = writer.finish().await.unwrap();
    assert_eq!(2, inventory.parts.len());
    remote.wait_published(2).await;
    for (path, bytes) in remote.published() {
        assert!(path.starts_with(&prefix));
        assert_eq!(bytes, store.read(&path).await.unwrap().to_bytes());
    }
}

#[tokio::test]
async fn narthex_write_error_cleans_completed_parts_before_returning() {
    let store = store();
    let metadata = metadata();
    let format = ColumnarSamplesFormat {
        block_rows: 1,
        part_bytes: 1,
        ..Default::default()
    };
    let mut writer = format
        .writer(
            metadata.clone(),
            store.clone(),
            "narthex-error/",
            FileId::random(),
        )
        .unwrap();
    writer
        .write(&batch(
            &metadata,
            &[
                (1, 1, 1000, 1, 0, Some(1.0_f64.to_bits())),
                (1, 2, 1000, 1, 0, Some(2.0_f64.to_bits())),
                (1, 3, 1000, 1, 0, Some(3.0_f64.to_bits())),
            ],
            true,
        ))
        .await
        .unwrap();
    assert!(
        !store
            .list_with("narthex-error/")
            .recursive(true)
            .await
            .unwrap()
            .is_empty()
    );
    let error = crate::series_index::columnar::invalid("injected source error");
    let error = crate::sst::narthex::abort_narthex_write(writer, error).await;
    assert!(error.to_string().contains("injected source error"));
    assert!(
        store
            .list_with("narthex-error/")
            .recursive(true)
            .await
            .unwrap()
            .is_empty()
    );
}

/// Native histogram fields round-trip through an artifact. A block ends before its histogram
/// chunk would outgrow the chunk limit, and the stored chunk is only readable as the field type
/// the manifest records.
#[rstest::rstest]
#[case::series_blocks(false)]
#[case::ipc_retry(true)]
#[tokio::test]
async fn native_histogram_fields_round_trip_and_split_by_chunk_limit(#[case] ipc_pages: bool) {
    use datatypes::arrow::compute::concat;

    use super::histogram::tests::{TestHistogram, fixture, histogram_array};

    let mut m = sst_region_metadata_with_encoding(PrimaryKeyEncoding::Sparse);
    m.column_metadatas
        .iter_mut()
        .find(|c| c.column_id == 2)
        .unwrap()
        .column_schema
        .data_type = native_histogram_value_type().clone();
    let m = Arc::new(m);
    let small = histogram_array(&fixture());
    // Bucket counts whose XOR deltas stay wide, so the rows together encode past one chunk.
    let large = histogram_array(
        &(0..24)
            .map(|i| {
                Some(TestHistogram {
                    sum: i as f64,
                    positive_spans: vec![(0, 8000)],
                    floats: Some((
                        8000.0,
                        0.0,
                        (0..8000).map(|j| ((i * 8000 + j) as f64).sqrt()).collect(),
                        vec![],
                    )),
                    ..Default::default()
                })
            })
            .collect::<Vec<_>>(),
    );
    let mut large_bytes = Vec::new();
    histogram::encode(&large, &mut large_bytes).unwrap();
    assert!(large_bytes.len() > metadata::CHUNK_LIMIT);
    let values = concat(&[&small as &dyn Array, &large]).unwrap();
    let keys = (0..values.len())
        .map(|i| new_sparse_primary_key(&["a", "b"], &m, 1, if i < small.len() { 1 } else { 2 }))
        .collect::<Vec<_>>();
    let times = (0..small.len() as i64)
        .chain(0..large.len() as i64)
        .collect::<Vec<_>>();
    let input = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("field_0", values.data_type().clone(), true),
            Field::new(
                "ts",
                DataType::Timestamp(datatypes::arrow::datatypes::TimeUnit::Millisecond, None),
                false,
            ),
            Field::new("__primary_key", DataType::Binary, false),
            Field::new(SEQUENCE, DataType::UInt64, false),
            Field::new(OPERATION, DataType::UInt8, false),
        ])),
        vec![
            values.clone(),
            Arc::new(datatypes::arrow::array::TimestampMillisecondArray::from(
                times,
            )),
            Arc::new(BinaryArray::from_iter_values(
                keys.iter().map(Vec::as_slice),
            )),
            Arc::new(UInt64Array::from(vec![1; values.len()])),
            Arc::new(UInt8Array::from(vec![1; values.len()])),
        ],
    )
    .unwrap();
    if ipc_pages {
        let store = store();
        let format = ColumnarSamplesFormat {
            ipc_pages: true,
            ..Default::default()
        };
        let file_id = FileId::random();
        let prefix = location::narthex_samples_dir(REGION_DIR, file_id);
        let mut writer = writer::SamplesWriter::legacy(
            format.clone(),
            m.clone(),
            store.clone(),
            &prefix,
            file_id,
        )
        .unwrap();
        // The first attempt crosses the series boundary and exceeds the cap.
        // Each individual row fits, so nothing should be lost during retry.
        writer.set_ipc_sample_bytes_limit(256 * 1024);
        writer.write(&input).await.unwrap();
        let (_, samples) = Box::new(writer).finish().await.unwrap();
        let handle = samples_handle(RegionFileId::new(m.region_id, file_id), samples.parts);
        let bytes = store
            .read(&sample_part_path(&handle, 0))
            .await
            .unwrap()
            .to_vec();
        assert!(part_groups(&bytes).len() > 1);
        let batches = format
            .reader(store, handle)
            .await
            .unwrap()
            .read(request(&["field_0", "ts"]))
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        let decoded = concat(
            &batches
                .iter()
                .map(|batch| batch.column(0).as_ref())
                .collect::<Vec<_>>(),
        )
        .unwrap();
        assert_eq!(&values, &decoded);
        let decoded_time = concat(
            &batches
                .iter()
                .map(|batch| batch.column(1).as_ref())
                .collect::<Vec<_>>(),
        )
        .unwrap();
        assert_eq!(input.column_by_name("ts").unwrap(), &decoded_time);
        return;
    }

    let mut bulk = super::writer::SamplesWriter::memory(m.clone(), Default::default()).unwrap();
    bulk.push_memory(&input).unwrap();
    let encoded = bulk.finish_memory().unwrap();
    let batches = encoded
        .read(input.schema())
        .collect::<crate::error::Result<Vec<_>>>()
        .unwrap();
    assert_eq!(
        input,
        datatypes::arrow::compute::concat_batches(&input.schema(), &batches).unwrap()
    );
    let store = store();
    let format = ColumnarSamplesFormat::default();
    // Two input batches, so a block also concatenates rows borrowed from different batches.
    let handle = build(
        &format,
        &store,
        m.clone(),
        &[input.slice(0, 10), input.slice(10, input.num_rows() - 10)],
    )
    .await;
    let read = |handle: FileHandle| {
        let store = store.clone();
        let format = format.clone();
        async move {
            format
                .reader(store, handle)
                .await
                .unwrap()
                .read(request(&["field_0"]))
                .unwrap()
                .try_collect::<Vec<_>>()
                .await
        }
    };
    let batches = read(handle.clone()).await.unwrap();
    assert!(
        batches.len() > 2,
        "the large series spans more than one block"
    );
    let decoded = concat(
        &batches
            .iter()
            .map(|b| b.column(0).as_ref())
            .collect::<Vec<_>>(),
    )
    .unwrap();
    assert_eq!(&values, &decoded);

    let mut stored = manifest(&store, &handle).await;
    stored.schema.fields[0].data_type = FLOAT64_TYPE.to_string();
    let bytes = store
        .read(&sample_part_path(&handle, 0))
        .await
        .unwrap()
        .to_vec();
    let groups = part_groups(&bytes);
    let mut rewritten = bytes[..bytes.len() - part_tail_size(&bytes)].to_vec();
    rewritten.extend(encode_tail(&stored, 0, &groups));
    let handle = rewrite_part(&store, handle, rewritten).await;
    let error = read(handle).await.unwrap_err();
    assert!(
        error.to_string().contains("does not match its field type"),
        "{error}"
    );
}

/// Read-ahead must not fail a histogram block that fits the pool on its own. The histogram
/// reservation is only known once the chunk header is read, after the block's first reservation.
#[tokio::test]
async fn histogram_reservation_releases_read_ahead() {
    use datafusion::execution::memory_pool::{GreedyMemoryPool, MemoryPool, MemoryReservation};

    #[derive(Debug)]
    struct PeakPool {
        inner: GreedyMemoryPool,
        peak: AtomicUsize,
    }
    impl std::fmt::Display for PeakPool {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "peak")
        }
    }
    impl MemoryPool for PeakPool {
        fn name(&self) -> &str {
            "peak"
        }
        fn grow(&self, reservation: &MemoryReservation, additional: usize) {
            self.inner.grow(reservation, additional);
            self.peak
                .fetch_max(self.inner.reserved(), Ordering::Relaxed);
        }
        fn shrink(&self, reservation: &MemoryReservation, shrink: usize) {
            self.inner.shrink(reservation, shrink);
        }
        fn try_grow(
            &self,
            reservation: &MemoryReservation,
            additional: usize,
        ) -> datafusion::common::Result<()> {
            self.inner.try_grow(reservation, additional)?;
            self.peak
                .fetch_max(self.inner.reserved(), Ordering::Relaxed);
            Ok(())
        }
        fn reserved(&self) -> usize {
            self.inner.reserved()
        }
    }

    let mut m = sst_region_metadata_with_encoding(PrimaryKeyEncoding::Sparse);
    m.column_metadatas
        .iter_mut()
        .find(|c| c.column_id == 2)
        .unwrap()
        .column_schema
        .data_type = native_histogram_value_type().clone();
    let m = Arc::new(m);
    // Equal, compressible rows: several equal blocks whose chunks all fit one read-ahead window.
    let values = histogram_array(
        &(0..300)
            .map(|_| {
                Some(TestHistogram {
                    positive_spans: vec![(0, 1000)],
                    floats: Some((1000.0, 0.0, vec![1.0; 1000], vec![])),
                    ..Default::default()
                })
            })
            .collect::<Vec<_>>(),
    );
    let store = store();
    let format = ColumnarSamplesFormat::default();
    let rows = values.len();
    let key = new_sparse_primary_key(&["a", "b"], &m, 1, 1);
    let input = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("field_0", values.data_type().clone(), true),
            Field::new(
                "ts",
                DataType::Timestamp(datatypes::arrow::datatypes::TimeUnit::Millisecond, None),
                false,
            ),
            Field::new("__primary_key", DataType::Binary, false),
            Field::new(SEQUENCE, DataType::UInt64, false),
            Field::new(OPERATION, DataType::UInt8, false),
        ])),
        vec![
            Arc::new(values.clone()),
            Arc::new(
                datatypes::arrow::array::TimestampMillisecondArray::from_iter_values(
                    0..rows as i64,
                ),
            ),
            Arc::new(BinaryArray::from_iter_values(vec![key.as_slice(); rows])),
            Arc::new(UInt64Array::from(vec![1; rows])),
            Arc::new(UInt8Array::from(vec![1; rows])),
        ],
    )
    .unwrap();
    let handle = build(&format, &store, m.clone(), &[input]).await;
    let reader = format.reader(store, handle).await.unwrap();
    let read = |pool: Arc<dyn MemoryPool>| {
        let mut request = request(&["field_0"]);
        request.memory_pool = Some(pool);
        reader.read(request).unwrap().try_collect::<Vec<_>>()
    };
    let peak = Arc::new(PeakPool {
        inner: GreedyMemoryPool::new(usize::MAX),
        peak: AtomicUsize::new(0),
    });
    assert!(read(peak.clone()).await.unwrap().len() > 2);
    // The peak decodes a block while the window is held. The same block needs less without the
    // window, so a pool one byte smaller must still read everything.
    let pool = Arc::new(GreedyMemoryPool::new(peak.peak.load(Ordering::Relaxed) - 1));
    let batches = read(pool.clone()).await.unwrap();
    let decoded = datatypes::arrow::compute::concat(
        &batches
            .iter()
            .map(|b| b.column(0).as_ref())
            .collect::<Vec<_>>(),
    )
    .unwrap();
    assert_eq!(&values as &dyn Array, decoded.as_ref());
    drop(batches);
    assert_eq!(0, pool.reserved());
}

#[test]
fn small_chunk_threshold_and_raw_fallback() {
    let mut compressor = zstd::bulk::Compressor::new(1).unwrap();
    let mut scratch = Vec::new();
    for (input, compression) in [
        (vec![0; 127], 0),
        (vec![0; 128], 0),
        (vec![0; 129], 1),
        ((0..=128).collect(), 0),
    ] {
        let mut bytes = vec![42; 13];
        bytes.extend_from_slice(&input);
        let reference =
            metadata::pack_chunk_tail(&mut compressor, &mut bytes, &mut scratch, 13, 1).unwrap();
        assert_eq!(reference.compression, compression);
        assert_eq!(&bytes[..13], &[42; 13]);
        assert_eq!(reference.unpack(&bytes[13..]).unwrap(), input);
    }
}

#[tokio::test]
async fn samples_preserve_opaque_label_suffix() {
    let meta = metadata();
    let store = store();
    let format = ColumnarSamplesFormat::default();
    let mut key = new_sparse_primary_key(&["host", "z"], &meta, 1, 7);
    key.truncate(23);
    let input = keyed_batch(&meta, std::slice::from_ref(&key), &[100], false);
    let handle = build_legacy(&format, &store, meta, &[input]).await;
    let batches = format
        .reader(store, handle)
        .await
        .unwrap()
        .read(full_request())
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert_eq!(batches[0].key().bytes(), key);
    assert!(ExactSeriesKey::from_prevalidated_sparse_key(&key[..21]).is_none());
}

#[rstest::rstest]
#[tokio::test]
async fn ipc_page_decisions_span_input_batches(#[values(15, 16)] series: u64) {
    use crate::access_layer::{NarthexSeriesCacheOptions, write_narthex_pair_with_cache};
    use crate::series_index::cache::{SeriesIndexCache, SeriesWriteDecision};
    use crate::test_util::sst_util::new_flat_source_from_record_batches;

    let id = |tsid| MetricSeriesId { table_id: 1, tsid };
    let cache = SeriesIndexCache::new(1 << 20, 21_600, "datanode").unwrap();
    let mut committed = cache.new_delta(cache.acquire_scope(1, 0, 0).unwrap());
    cache.record(&mut committed, id(1), SeriesWriteDecision::WriteCover);
    cache.record(&mut committed, id(2), SeriesWriteDecision::WriteTight);
    cache.commit_written(&committed);

    // The first page straddles the batching threshold across cases. Its last
    // series continues into a small page and must be recorded only once.
    let meta = metadata();
    let first = (1..=series)
        .map(|i| (1, i, 1, 1, 1, Some(i)))
        .collect::<Vec<_>>();
    let second = [
        (1, series, 2, 1, 1, Some(series)),
        (1, series + 1, 1, 1, 1, Some(series + 1)),
    ];
    let source = new_flat_source_from_record_batches(vec![
        batch(&meta, &first, false),
        batch(&meta, &second, false),
    ]);
    let options = NarthexSeriesCacheOptions {
        cache,
        owner: 1,
        version: 0,
        time_range: None,
    };
    let output =
        write_narthex_pair_with_cache(&store(), REGION_DIR, meta, source, true, Some(options))
            .await
            .unwrap();
    assert_eq!(output.samples.num_series, series + 1);
    assert_eq!(output.series.unwrap().num_series, series);
    let delta = output.delta.unwrap();
    assert_eq!(delta.covered(), &[id(2)]);
    assert_eq!(delta.tight(), (3..=series + 1).map(id).collect::<Vec<_>>());
}

#[tokio::test]
async fn ipc_pages_round_trip_with_series_spanning_parts() {
    let store = store();
    let meta = metadata();
    let format = ColumnarSamplesFormat {
        ipc_pages: true,
        part_bytes: 1,
        ..Default::default()
    };
    let mut rows: Vec<_> = (0..1100)
        .map(|i| (1, 7, i, 2, (i % 2) as u8, (i % 3 != 0).then_some(i as u64)))
        .collect();
    rows.push((1, 8, 0, 1, 0, Some(99)));
    let handle = build(&format, &store, meta.clone(), &[batch(&meta, &rows, true)]).await;
    let objects = handle.meta_ref().narthex_objects(REGION_DIR).unwrap();
    assert_eq!(2, objects.len());
    let reader = format.reader(store, handle).await.unwrap();
    let batches = reader
        .read(full_request())
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert_eq!(collect_rows(&batches), rows);
    let request = SamplesReadRequest {
        selection: select_ids(1, [7]),
        start: Some(1023),
        end: Some(1025),
        ..full_request()
    };
    let filtered = reader
        .read(request)
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert_eq!(collect_rows(&filtered), rows[1023..1025]);

    let pages = reader
        .read(SamplesReadRequest {
            page_batches: true,
            ..full_request()
        })
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert_eq!(collect_rows(&pages), rows);
    assert!(
        pages
            .iter()
            .all(|batch| matches!(batch, SamplesBatch::Page(_)))
    );
}

#[tokio::test]
async fn ipc_id_selection_interns_one_prefix_per_series() {
    let store = store();
    let meta = metadata();
    let format = ColumnarSamplesFormat {
        ipc_pages: true,
        ..Default::default()
    };
    // Two legacy runs share an ID. Time clipping removes the first row of the first run.
    let a = new_sparse_primary_key(&["a", "x"], &meta, 1, u64::MAX);
    let b = new_sparse_primary_key(&["b", "x"], &meta, 1, u64::MAX);
    let c = new_sparse_primary_key(&["c", "x"], &meta, 2, 0);
    let input = keyed_batch(&meta, &[a.clone(), a, b, c], &[0, 1, 2, 3], true);
    let handle = build_legacy(&format, &store, meta.clone(), &[input]).await;
    let ids = [
        MetricSeriesId {
            table_id: 1,
            tsid: u64::MAX,
        },
        MetricSeriesId {
            table_id: 2,
            tsid: 0,
        },
    ];
    let pages = format
        .reader(store, handle)
        .await
        .unwrap()
        .read(SamplesReadRequest {
            selection: SampleSelection::from_sorted_ids(ids),
            page_batches: true,
            start: Some(1),
            ..full_request()
        })
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    let [SamplesBatch::Page(page)] = pages.as_slice() else {
        panic!("expected one IPC page")
    };
    let keys = page
        .column_by_name(PRIMARY_KEY)
        .unwrap()
        .as_any()
        .downcast_ref::<DictionaryArray<UInt32Type>>()
        .unwrap();
    assert_eq!(keys.keys().values().as_ref(), &[0, 0, 1]);
    let values = keys
        .values()
        .as_any()
        .downcast_ref::<BinaryArray>()
        .unwrap();
    assert_eq!(values.len(), 2);
    for (i, id) in ids.into_iter().enumerate() {
        assert_eq!(
            values.value(i),
            new_sparse_primary_key(&[], &meta, id.table_id, id.tsid)
        );
    }
}

/// Exercise the production writer at the cutoff with a series split between batches.
async fn write_compaction_sst(
    env: &mut crate::test_util::TestEnv,
    metadata: &RegionMetadataRef,
    batches: Vec<RecordBatch>,
    series: usize,
) -> reader::SamplesReader {
    use crate::access_layer::{AccessLayer, Metrics, OperationType, SstWriteRequest, WriteType};
    use crate::cache::CacheManager;
    use crate::sst::FormatType;
    use crate::sst::parquet::WriteOptions;
    use crate::test_util::sst_util::new_flat_source_from_record_batches;
    use store_api::region_request::PathType;

    let access_layer = AccessLayer::new(
        "test",
        PathType::Bare,
        env.init_object_store_manager(),
        env.get_puffin_manager(),
        env.get_intermediate_manager(),
    );
    let rows = batches.iter().map(RecordBatch::num_rows).sum::<usize>();
    let source = new_flat_source_from_record_batches(batches);
    let files = access_layer
        .write_sst(
            SstWriteRequest {
                index_build_inputs: None,
                op_type: OperationType::Compact,
                metadata: metadata.clone(),
                source,
                cache_manager: Arc::new(CacheManager::builder().build()),
                max_sequence: None,
                sst_write_format: FormatType::Narthex,
                preserve_row_sequence: true,
                index_options: Default::default(),
                index_config: Default::default(),
                inverted_index_config: Default::default(),
                fulltext_index_config: Default::default(),
                bloom_filter_index_config: Default::default(),
            },
            &WriteOptions::default(),
            &mut Metrics::new(WriteType::Compaction),
        )
        .await
        .unwrap();
    let [file] = files.as_slice() else {
        panic!("expected one samples SST")
    };
    assert_eq!(series, file.num_series as usize);
    assert_eq!(rows, file.num_rows);
    let handle = FileHandle::new(
        FileMeta {
            region_id: metadata.region_id,
            file_id: file.file_id,
            file_size: file.file_size,
            format: file.format.clone(),
            ..Default::default()
        },
        new_noop_file_purger(),
    );
    reader::SamplesReader::open(
        access_layer.object_store().clone(),
        handle,
        &access_layer.build_region_dir(metadata.region_id),
    )
    .await
    .unwrap()
}

#[tokio::test]
async fn streamed_sst_selects_ipc_at_short_series_cutoff() {
    let metadata = metadata();
    for (points, expect_ipc) in [(7, true), (8, true), (9, false)] {
        let rows = (1..=3)
            .flat_map(|id| (0..points).map(move |time| (1, id, time, 2, 1, Some(id))))
            .collect::<Vec<_>>();
        let split = points as usize + 1;
        let mut env = crate::test_util::TestEnv::new().await;
        let reader = write_compaction_sst(
            &mut env,
            &metadata,
            vec![
                batch(&metadata, &rows[..split], true),
                batch(&metadata, &rows[split..], true),
            ],
            3,
        )
        .await;
        assert_eq!(expect_ipc, reader.supports_page_batches());
        let batches = reader
            .read(full_request())
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(rows, collect_rows(&batches));
    }
}

#[tokio::test]
async fn compaction_packs_single_series_fragments_into_ipc_pages() {
    let meta = metadata();
    let rows: Vec<Sample> = (0..2051u64)
        .map(|id| {
            (
                1,
                id,
                42,
                id + 1,
                (id % 2) as u8,
                (id % 3 != 0).then_some(id),
            )
        })
        .collect();
    // Each input has its own dictionary with a different key at index zero.
    let fragments = rows.chunks(1).map(|row| batch(&meta, row, true)).collect();
    let mut env = crate::test_util::TestEnv::new().await;
    let reader = write_compaction_sst(&mut env, &meta, fragments, rows.len()).await;
    assert!(reader.supports_page_batches());
    let pages = reader
        .read(SamplesReadRequest {
            page_batches: true,
            ..full_request()
        })
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert_eq!(
        pages.iter().map(|p| p.num_rows()).collect::<Vec<_>>(),
        [1024, 1024, 3]
    );
    assert_eq!(collect_rows(&pages), rows);
}

#[tokio::test]
async fn compaction_propagates_source_error_before_flushing_partial_page() {
    let fragment = batch(&metadata(), &[(1, 1, 1, 1, 1, None)], true);
    let source = crate::read::FlatSource::new_iter(
        fragment.schema(),
        Box::new([Ok(fragment), Err(invalid("failed merge"))].into_iter()),
    );
    let mut packed = writer::coalesce_compaction_batches(source);
    let error = packed.next_batch().await.unwrap_err();
    assert!(error.to_string().contains("failed merge"));
}

#[rstest::rstest]
#[tokio::test]
async fn narthex_id_layout_and_legacy_selection(#[values(false, true)] ipc_pages: bool) {
    let store = store();
    let meta = metadata();
    let format = ColumnarSamplesFormat {
        ipc_pages,
        ..Default::default()
    };
    let rows = [(1, 1, 0, 1, 1, Some(42))];
    let input = batch(&meta, &rows, true);
    let id = MetricSeriesId {
        table_id: 1,
        tsid: 1,
    };
    for legacy in [false, true] {
        let file_id = FileId::random();
        let prefix = location::narthex_samples_dir(REGION_DIR, file_id);
        let mut writer = if legacy {
            writer::SamplesWriter::legacy(
                format.clone(),
                meta.clone(),
                store.clone(),
                &prefix,
                file_id,
            )
        } else {
            writer::SamplesWriter::new(
                format.clone(),
                meta.clone(),
                store.clone(),
                &prefix,
                file_id,
            )
        }
        .unwrap();
        writer.write(&input).await.unwrap();
        let (_, samples) = Box::new(writer).finish().await.unwrap();
        let handle = samples_handle(RegionFileId::new(meta.region_id, file_id), samples.parts);
        let path = sample_part_path(&handle, 0);
        let mut bytes = store.read(&path).await.unwrap().to_vec();
        let group = part_groups(&bytes).remove(0);
        if legacy {
            // Poison just the historical key frames. An ID scan must never decode them.
            assert!(group.payload_end < group.key_end);
            bytes[group.payload_end as usize..group.key_end as usize].fill(0xff);
            store.write(&path, bytes).await.unwrap();
        } else {
            assert_eq!(group.payload_end, group.key_end);
            assert_eq!(group.payload_end, group.logical_key_end);
            let start = bytes.len() - part_tail_size(&bytes);
            let (_, descriptor) = metadata::decode_part_tail(&bytes[start..]).unwrap();
            let actual: serde_json::Value = serde_json::from_slice(descriptor).unwrap();
            let fixture = if ipc_pages {
                include_str!(
                    "../../../../../tests/compatibility/manifest/narthex/arrow_ipc_id.json"
                )
            } else {
                include_str!(
                    "../../../../../tests/compatibility/manifest/narthex/series_blocks_id.json"
                )
            };
            let mut expected: serde_json::Value = serde_json::from_str(fixture).unwrap();
            expected["file_id"] = serde_json::json!(file_id);
            assert_eq!(actual, expected);
        }
        let reader = format.reader(store.clone(), handle).await.unwrap();
        // Compaction has no candidate list, even for legacy files with unreadable key frames.
        let all = reader
            .read(SamplesReadRequest {
                selection: SampleSelection::AllIds,
                ..full_request()
            })
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(collect_rows(&all), rows);
        assert!(matches!(&all[..], [SamplesBatch::Metric { id: actual, .. }] if *actual == id));
        let mut req = full_request();
        req.selection = SampleSelection::from_sorted_ids([id]);
        let batches = reader
            .read(req)
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(collect_rows(&batches), rows);
        assert!(matches!(&batches[..], [SamplesBatch::Metric { id: actual, .. }] if *actual == id));
    }
}

#[rstest::rstest]
#[tokio::test]
async fn id_collision_skips_only_out_of_order_rows(
    #[values(false, true)] ipc_pages: bool,
    #[values(false, true)] dictionary: bool,
    #[values(false, true)] split: bool,
) {
    let store = store();
    let meta = metadata();
    let format = ColumnarSamplesFormat {
        ipc_pages,
        block_rows: 1,
        ..Default::default()
    };
    let first = new_sparse_primary_key(&["a", "z"], &meta, 1, 7);
    let partner = new_sparse_primary_key(&["b", "z"], &meta, 1, 7);
    let next = new_sparse_primary_key(&["c", "z"], &meta, 1, 8);
    let input = sample_batch(
        &meta,
        &[
            first.clone(),
            first,
            partner.clone(),
            partner.clone(),
            partner.clone(),
            partner,
            next,
        ],
        vec![100, 200, 100, 200, 200, 300, 1],
        vec![1, 2, 1, 3, 1, 1, 1],
        vec![0; 7],
        vec![Some(0.0); 7],
        dictionary,
    );
    let file_id = FileId::random();
    let prefix = location::narthex_samples_dir(REGION_DIR, file_id);
    let mut writer = writer::SamplesWriter::new(
        format.clone(),
        meta.clone(),
        store.clone(),
        &prefix,
        file_id,
    )
    .unwrap();
    let batches = if split {
        vec![input.slice(0, 2), input.slice(2, 2), input.slice(4, 3)]
    } else {
        vec![input]
    };
    for batch in &batches {
        writer.write(batch).await.unwrap();
    }
    assert_eq!(writer.num_series(), 2);
    let (_, samples) = Box::new(writer).finish().await.unwrap();
    let handle = samples_handle(RegionFileId::new(meta.region_id, file_id), samples.parts);
    let reader = format.reader(store, handle).await.unwrap();
    let out = reader
        .read(SamplesReadRequest {
            selection: SampleSelection::AllIds,
            ..full_request()
        })
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert_eq!(
        collect_rows(&out),
        [
            (1, 7, 100, 1, 0, Some(0)),
            (1, 7, 200, 2, 0, Some(0)),
            (1, 7, 200, 1, 0, Some(0)),
            (1, 7, 300, 1, 0, Some(0)),
            (1, 8, 1, 1, 0, Some(0)),
        ]
    );
    if !ipc_pages {
        let mut memory = writer::SamplesWriter::memory(meta, format).unwrap();
        let mut count = 0;
        for batch in &batches {
            count += memory.push_memory(batch).unwrap();
        }
        assert_eq!(count, 5);
        assert_eq!(memory.finish_memory().unwrap().series_count(), 2);
    }
}

#[tokio::test]
async fn collision_filter_applies_before_pair_statistics() {
    use crate::access_layer;
    use crate::test_util::sst_util::new_flat_source_from_record_batches;

    let meta = metadata();
    let first = new_sparse_primary_key(&["a", "z"], &meta, 1, 7);
    let other = new_sparse_primary_key(&["b", "z"], &meta, 1, 7);
    let source = new_flat_source_from_record_batches(vec![
        keyed_batch(&meta, &[first], &[100], true),
        keyed_batch(&meta, &[other.clone(), other], &[10, 200], true),
    ]);
    let (samples, index) =
        access_layer::write_narthex_pair(&store(), REGION_DIR, meta, source, true)
            .await
            .unwrap();
    assert_eq!((samples.num_rows, samples.num_series), (2, 1));
    assert_eq!(samples.time_range.0.value(), 100);
    assert_eq!(samples.time_range.1.value(), 200);
    assert_eq!(samples.time_range, index.time_range);
    assert_eq!(index.num_series, 1);
}

#[tokio::test]
async fn independent_windows_share_labels_across_sample_layouts() {
    use crate::access_layer::{self, NarthexSeriesWriter};
    use crate::test_util::{
        TestEnv, sparse_metric_create_request, sst_util::new_flat_source_from_record_batches,
    };
    use common_recordbatch::RecordBatches;
    use common_time::Timestamp;
    use store_api::{
        region_engine::RegionEngine, region_request::RegionRequest, storage::ScanRequest,
    };

    let mut env = TestEnv::new().await;
    let engine = env.create_engine(Default::default()).await;
    let id = RegionId::new(1024, 0);
    engine
        .handle_request(
            id,
            RegionRequest::Create(sparse_metric_create_request("narthex")),
        )
        .await
        .unwrap();
    let region = engine.find_region(id).unwrap();
    let meta = region.metadata();
    let layer = &region.access_layer;
    let dir = layer.build_region_dir(id);
    let key = new_sparse_primary_key(&["api"], &meta, 42, 7);
    let mut files = vec![];
    for (base, n) in [(0, 2usize), (7200000, 240)] {
        let batch = sample_batch(
            &meta,
            &vec![key.clone(); n],
            (base..base + n as i64).collect(),
            vec![0; n],
            vec![api::v1::OpType::Put as u8; n],
            vec![Some(3.0); n],
            true,
        );
        let source = new_flat_source_from_record_batches(vec![batch]);
        files.push(
            access_layer::write_narthex_samples(layer.object_store(), &dir, meta.clone(), source)
                .await
                .unwrap(),
        );
    }
    let mut writer = NarthexSeriesWriter::new(layer.object_store(), &dir, meta.clone())
        .await
        .unwrap();
    writer
        .append(
            &key,
            242,
            Timestamp::new_millisecond(0),
            Timestamp::new_millisecond(7200239),
        )
        .await
        .unwrap();
    let index = writer.finish().await.unwrap();
    engine
        .ingest_narthex_group(id, files, index, meta.partition_expr_version)
        .await
        .unwrap();
    let rows = RecordBatches::try_collect(
        engine
            .scan_to_stream(id, ScanRequest::default())
            .await
            .unwrap(),
    )
    .await
    .unwrap();
    let count: usize = rows.iter().map(|b| b.df_record_batch().num_rows()).sum();
    assert_eq!(242, count);
    engine.stop().await.unwrap();
}

fn sample_partition_metrics(meta: &RegionMetadataRef) -> crate::read::scan_util::PartitionMetrics {
    crate::read::scan_util::PartitionMetrics::new(
        meta.region_id,
        0,
        "test",
        std::time::Instant::now(),
        true,
        &Default::default(),
    )
}

fn narthex_sample_counts(metrics: &crate::read::scan_util::PartitionMetrics) -> serde_json::Value {
    let report = format!("{metrics:?}");
    let json: serde_json::Value = serde_json::from_str(&report).unwrap();
    json["metrics"]["narthex_metrics"]["counts"].clone()
}

fn assert_sample_count(counts: &serde_json::Value, name: &str, expected: u64) {
    assert_eq!(counts[name].as_u64(), Some(expected), "{name} in {counts}");
}

/// `expected_tail` is the expected value-decoding row count when the block hits the tail, or
/// `None` when the request must not hit it.
async fn check_tail_metrics(
    name: &str,
    values: Vec<f64>,
    encoding: u16,
    operation: u8,
    expected_tail: Option<u64>,
    end: Option<i64>,
) {
    let store = store();
    let meta = metadata();
    let rows: Vec<Sample> = values
        .into_iter()
        .enumerate()
        .map(|(index, value)| (1, 7, index as i64, 1, operation, Some(value.to_bits())))
        .collect();
    let format = ColumnarSamplesFormat::default();
    let handle = build(&format, &store, meta.clone(), &[batch(&meta, &rows, true)]).await;
    let (_, _, page, _) = root_page(&store, &handle).await;
    let Page::Leaf(blocks) = page else {
        panic!("expected a leaf");
    };
    assert_eq!(1, blocks.len(), "{name}");
    assert_eq!(blocks[0].columns[3].payload.encoding, encoding, "{name}");
    let reader = format.reader(store, handle).await.unwrap();
    let expected_output = expected_tail.map_or(rows.len(), |_| 2);
    for float_put in [false, true] {
        let metrics = sample_partition_metrics(&meta);
        let mut request = full_request();
        request.selection = select_ids(1, [7]);
        request.end = end;
        request.last_row_block_tail = true;
        request.metrics = Some(metrics.clone());
        if float_put {
            let mut stream = reader.read_for_merge(request, true).unwrap();
            let mut output = 0;
            while let Some(sample) = stream.try_next().await.unwrap() {
                output += match sample {
                    MergeSamples::Batch(batch) => batch.num_rows(),
                    MergeSamples::FloatPut { block, .. } => block.time.len(),
                };
            }
            assert_eq!(expected_output, output, "{name} float_put");
        } else {
            let batches = reader
                .read(request)
                .unwrap()
                .try_collect::<Vec<_>>()
                .await
                .unwrap();
            assert_eq!(
                expected_output,
                collect_rows(&batches).len(),
                "{name} arrow"
            );
        }
        let counts = narthex_sample_counts(&metrics);
        assert_sample_count(&counts, "blocks", 1);
        assert_sample_count(&counts, "batches", 1);
        assert_sample_count(&counts, "decoded_rows", rows.len() as u64);
        assert_sample_count(&counts, "output_rows", expected_output as u64);
        assert_sample_count(&counts, "shared_times_decoded", 1);
        assert_eq!(
            counts["last_row_tail_blocks"].as_u64(),
            expected_tail.map(|_| 1),
            "{name} {counts}"
        );
        assert_eq!(
            counts["last_row_tail_value_decoded_rows"].as_u64(),
            expected_tail,
            "{name} {counts}"
        );
        assert_eq!(
            counts["float_put_blocks"].as_u64(),
            (float_put && expected_tail.is_some()).then_some(1),
            "{name} {counts}"
        );
    }
}

#[tokio::test]
async fn last_row_tail_metrics_follow_real_value_decoders() {
    let noisy = |index: i64| {
        let x = (index as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15);
        ((x ^ (x >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9) >> 44) as i64
    };
    let runs: Vec<f64> = (0..2048i64)
        .scan(1_000_000_000, |value, index| {
            *value += noisy(index) / 256;
            Some(*value as f64)
        })
        .collect();
    let bits = [
        0,
        1 << 63,
        0x7ff8_0000_0000_0042,
        f64::INFINITY.to_bits(),
        1,
    ];
    let shuffled: Vec<f64> = (0..2048)
        .map(|index| f64::from_bits(bits[index % bits.len()]))
        .collect();
    let linear: Vec<f64> = (0..2048).map(|index| index as f64 * 0.25).collect();
    let planes: Vec<f64> = (0..2048i64)
        .map(|index| (index * 50 + index * index % 97) as f64)
        .collect();
    let put = api::v1::OpType::Put as u8;
    type TailCase = (&'static str, Vec<f64>, u16, u8, Option<u64>, Option<i64>);
    let cases: [TailCase; 6] = [
        (
            "linear decimal",
            linear,
            DECIMAL_FLOAT64_ENCODING,
            put,
            Some(2),
            None,
        ),
        (
            "packed decimal runs",
            runs,
            DECIMAL_FLOAT64_ENCODING,
            put,
            Some(codec::DECIMAL_RUN as u64),
            None,
        ),
        (
            "decimal planes",
            planes.clone(),
            DECIMAL_PLANES_ENCODING,
            put,
            Some((8 * codec::DECIMAL_RUN) as u64),
            None,
        ),
        (
            "decimal planes clipped",
            planes,
            DECIMAL_PLANES_ENCODING,
            put,
            Some((6 * codec::DECIMAL_RUN) as u64),
            Some(1500),
        ),
        (
            "shuffled byte planes",
            shuffled,
            SHUFFLED_FLOAT64_ENCODING,
            put,
            Some(2),
            None,
        ),
        (
            "tail miss",
            vec![0.25; 2048],
            DECIMAL_FLOAT64_ENCODING,
            api::v1::OpType::Delete as u8,
            None,
            None,
        ),
    ];
    for (name, values, encoding, operation, expected_tail, end) in cases {
        check_tail_metrics(name, values, encoding, operation, expected_tail, end).await;
    }
}
