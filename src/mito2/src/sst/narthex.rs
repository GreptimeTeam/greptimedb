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

//! Narthex sample and series-index writers.

use std::cmp::Reverse;
use std::collections::{BinaryHeap, VecDeque};
use std::sync::Arc;
use std::time::Instant;

use datatypes::arrow::array::{Array, BinaryArray, DictionaryArray};
use datatypes::arrow::compute::{cast, max, min};
use datatypes::arrow::datatypes::{DataType, UInt32Type};
use datatypes::arrow::record_batch::RecordBatch;
use futures::stream::BoxStream;
use futures::{StreamExt, TryStreamExt};
use snafu::ResultExt;
use store_api::metadata::RegionMetadata;
use store_api::storage::{FileId, SequenceNumber};

use crate::access_layer::{AccessLayer, SstWriteRequest};
use crate::access_layer::{OperationType, SstInfoArray};
use crate::cache::file_cache::{FileType, IndexKey};
use crate::cache::write_cache::{NarthexUpload, WriteCacheRef};
use crate::error::{ComputeArrowSnafu, InvalidRecordBatchSnafu, Result};
use crate::metrics::SERIES_INDEX_BUILD_ELAPSED;
use crate::read::FlatSource;
use crate::series_index::columnar::reader::ColumnarReader;
use crate::series_index::columnar::{ColumnarSeriesFormat, invalid, require};
use crate::series_index::format::{FormatWriter, SamplesFormatReader};
use crate::series_index::identity::ExactSeriesKey;
use crate::series_index::samples::ColumnarSamplesFormat;
use crate::series_index::samples::reader::SamplesReader;
use crate::sst::file::{
    FileFormat, FileHandle, FileMeta, NarthexPartMeta, NarthexSamplePartMeta, NarthexSamplesMeta,
    NarthexSeriesIndexMeta, RegionFileId,
};
use crate::sst::location;
use crate::sst::parquet::SstInfo;
use crate::sst::parquet::flat_format::replace_sequence_column;
use crate::sst::parquet::writer::SstWriteGuard;

/// Counts changes in a sorted key stream, including across independent Arrow dictionaries.
fn count_series(keys: &dyn Array, previous_key: &mut Vec<u8>) -> Result<u64> {
    let mut count = 0;
    let mut count_key = |key: &[u8]| {
        if key != previous_key.as_slice() {
            count += 1;
            previous_key.clear();
            previous_key.extend_from_slice(key);
        }
    };
    if let Some(dictionary) = keys.as_any().downcast_ref::<DictionaryArray<UInt32Type>>()
        && let Some(values) = dictionary.values().as_any().downcast_ref::<BinaryArray>()
    {
        // Indices only carry meaning within this batch. Distinct indices may also hold
        // equal bytes, so check the bytes at each transition.
        let mut previous_index = None;
        for index in dictionary.keys().iter().flatten() {
            if previous_index == Some(index) {
                continue;
            }
            previous_index = Some(index);
            let index = index as usize;
            if index >= values.len() {
                return Err(invalid("invalid narthex dictionary key index"));
            }
            if values.is_valid(index) {
                count_key(values.value(index));
            }
        }
    } else if let Some(keys) = keys.as_any().downcast_ref::<BinaryArray>() {
        keys.iter().flatten().for_each(count_key);
    } else {
        let binary = cast(keys, &DataType::Binary).context(ComputeArrowSnafu)?;
        let keys = binary
            .as_any()
            .downcast_ref::<BinaryArray>()
            .ok_or_else(|| {
                InvalidRecordBatchSnafu {
                    reason: "invalid narthex primary key".to_string(),
                }
                .build()
            })?;
        keys.iter().flatten().for_each(count_key);
    }
    Ok(count)
}

const LAYOUT_SAMPLE_ROWS: usize = 4096;
const IPC_MAX_POINTS_PER_SERIES: u64 = 8;

async fn next_samples_batch(
    source: &mut FlatSource,
    cancellation: Option<&tokio_util::sync::CancellationToken>,
) -> Result<Option<RecordBatch>> {
    let next = source.next_batch();
    if let Some(signal) = cancellation {
        tokio::select! {
            biased;
            _ = signal.cancelled() => crate::error::CompactionCancelledSnafu.fail(),
            batch = next => batch,
        }
    } else {
        next.await
    }
}

fn sample_primary_keys(batch: &RecordBatch) -> Result<&dyn Array> {
    batch
        .column_by_name("__primary_key")
        .map(|keys| keys.as_ref())
        .ok_or_else(|| invalid("narthex samples lack primary key"))
}

/// Reuses the narthex codec and the caller's merged, sequence-normalized source.
pub(crate) async fn write_samples(
    layer: &AccessLayer,
    mut request: SstWriteRequest,
    override_sequence: Option<SequenceNumber>,
    guard: Option<Arc<dyn SstWriteGuard>>,
    cancellation: Option<tokio_util::sync::CancellationToken>,
) -> Result<SstInfoArray> {
    let mut buffered = VecDeque::new();
    let mut exhausted = false;
    let mut sampled_rows = 0usize;
    let mut sampled_series = 0u64;
    let mut sampled_key = Vec::new();
    while sampled_rows < LAYOUT_SAMPLE_ROWS {
        let Some(batch) = next_samples_batch(&mut request.source, cancellation.as_ref()).await?
        else {
            exhausted = true;
            break;
        };
        if batch.num_rows() == 0 {
            continue;
        }
        let take = batch.num_rows().min(LAYOUT_SAMPLE_ROWS - sampled_rows);
        let keys = sample_primary_keys(&batch)?.slice(0, take);
        sampled_series += count_series(keys.as_ref(), &mut sampled_key)?;
        sampled_rows += take;
        buffered.push_back(batch);
    }
    if buffered.is_empty() {
        return Ok(Default::default());
    }
    let ipc_pages = sampled_rows as u64 <= sampled_series * IPC_MAX_POINTS_PER_SERIES;
    let id = FileId::random();
    let region_id = request.metadata.region_id;
    if let Some(guard) = guard {
        guard
            .before_create_narthex(RegionFileId::new(region_id, id))
            .await?;
    }
    let prefix = location::narthex_file_dir(&layer.build_region_dir(region_id), id);
    let cache = request.cache_manager.write_cache();
    let store = cache.map_or_else(
        || layer.object_store().clone(),
        |cache| cache.file_cache().local_store(),
    );
    let mut writer = Box::new(crate::series_index::samples::writer::SamplesWriter::new(
        ColumnarSamplesFormat {
            ipc_pages,
            ..Default::default()
        },
        request.metadata.clone(),
        store,
        &prefix,
        id,
        id,
    )?);
    if let Some(cache) = cache {
        writer.set_upload(NarthexUpload::new(
            cache,
            layer.object_store(),
            prefix,
            IndexKey::new(region_id, id, FileType::Samples(None)),
            request.op_type,
            cancellation.clone(),
        ));
    }
    let mut rows = 0;
    let mut series = 0;
    let mut previous_key = Vec::new();
    let mut lower = i64::MAX;
    let mut upper = i64::MIN;
    let timestamp = &request.metadata.time_index_column().column_schema.name;
    let write_result: Result<()> = async {
        loop {
            let batch = match buffered.pop_front() {
                Some(batch) => Some(batch),
                None if exhausted => None,
                None => next_samples_batch(&mut request.source, cancellation.as_ref()).await?,
            };
            let Some(batch) = batch else { break };
            if cancellation
                .as_ref()
                .is_some_and(|signal| signal.is_cancelled())
            {
                return crate::error::CompactionCancelledSnafu.fail();
            }
            if batch.num_rows() == 0 {
                continue;
            }
            let ts = batch.column_by_name(timestamp).ok_or_else(|| {
                InvalidRecordBatchSnafu {
                    reason: "narthex samples lack timestamp".to_string(),
                }
                .build()
            })?;
            let (values, _) =
                datatypes::timestamp::timestamp_array_to_primitive(ts).ok_or_else(|| {
                    InvalidRecordBatchSnafu {
                        reason: "invalid narthex timestamp".to_string(),
                    }
                    .build()
                })?;
            lower = lower.min(min(&values).unwrap_or(lower));
            upper = upper.max(max(&values).unwrap_or(upper));
            series += count_series(sample_primary_keys(&batch)?, &mut previous_key)?;
            rows += batch.num_rows();
            let batch = match override_sequence {
                Some(sequence) => replace_sequence_column(&batch, sequence)?,
                None => batch,
            };
            writer.write(&batch).await?;
        }
        SERIES_INDEX_BUILD_ELAPSED
            .with_label_values(&[operation, "merge_and_write"])
            .observe(merge_and_write.elapsed().as_secs_f64());
        Ok(())
    }
    .await;
    if let Err(error) = write_result {
        return Err(abort_narthex_write(writer, error).await);
    }
    if rows == 0 {
        writer.abort().await?;
        return Ok(Default::default());
    }
    let artifact = writer.finish().await?;
    let unit = request.metadata.time_index_type().unit();
    let info = SstInfo {
        file_id: id,
        time_range: (
            common_time::Timestamp::new(lower, unit),
            common_time::Timestamp::new(upper, unit),
        ),
        file_size: artifact.file_size,
        num_rows: rows,
        num_series: series,
        num_row_groups: 0,
        max_row_group_uncompressed_size: 0,
        max_row_group_decoded_size: 0,
        file_metadata: None,
        index_metadata: Default::default(),
        format: FileFormat::NarthexSamples(Box::new(NarthexSamplesMeta {
            parts: artifact
                .objects
                .iter()
                .map(NarthexSamplePartMeta::try_from)
                .collect::<Result<_>>()?,
        })),
    };
    Ok(smallvec::smallvec![info])
}

/// Reconstruct the canonical sparse key from a Narthex series row, in SST order.
async fn series_keys(
    layer: &AccessLayer,
    cache: Option<&WriteCacheRef>,
    source: &FileHandle,
    metadata: &RegionMetadata,
) -> Result<BoxStream<'static, Result<(ExactSeriesKey, u64)>>> {
    let mut reader = ColumnarReader::open_cached(
        layer.object_store().clone(),
        source.clone(),
        &layer.build_region_dir(source.region_id()),
        crate::cache::columnar::MetadataCache::maintenance(cache),
    )
    .await?;
    reader.adapt_tags(metadata)?;
    Ok(reader.read_full_keys())
}

/// Merge sorted sample keys or stored index rows. A separate manifest edit publishes the index.
pub(crate) async fn write_series(
    layer: &AccessLayer,
    cache: Option<&WriteCacheRef>,
    metadata: store_api::metadata::RegionMetadataRef,
    sources: &[FileHandle],
    window: crate::sst::file::WindowSequence,
) -> Result<crate::sst::file::FileMeta> {
    require(!sources.is_empty(), "narthex series index requires inputs")?;
    let operation = if matches!(
        sources[0].meta_ref().format,
        FileFormat::NarthexSeriesIndex(_)
    ) {
        "merge"
    } else {
        "build"
    };
    let id = FileId::random();
    let prefix = location::narthex_file_dir(&layer.build_region_dir(metadata.region_id), id);
    let mut file = FileMeta {
        region_id: metadata.region_id,
        file_id: id,
        time_range: sources
            .iter()
            .map(|file| file.meta_ref().time_range)
            .reduce(|left, right| (left.0.min(right.0), left.1.max(right.1)))
            .ok_or_else(|| {
                crate::series_index::columnar::invalid("empty narthex index source set")
            })?,
        format: FileFormat::NarthexSeriesIndex(Box::new(NarthexSeriesIndexMeta {
            manifest_size: 0,
            parts: Default::default(),
            window,
        })),
        ..Default::default()
    };
    let mut writer = ColumnarSeriesFormat::default().narthex_writer(
        metadata.clone(),
        cache.map_or_else(
            || layer.object_store().clone(),
            |cache| cache.file_cache().local_store(),
        ),
        &file,
        prefix.clone(),
    )?;
    if let Some(cache) = cache {
        writer.set_upload(NarthexUpload::new(
            cache,
            layer.object_store(),
            prefix,
            IndexKey::new(metadata.region_id, id, FileType::Series(None)),
            OperationType::Compact,
            None,
        ));
    }
    let write_result: Result<()> = async {
        let open_sources = Instant::now();
        let mut streams = Vec::with_capacity(sources.len());
        let mut heads = BinaryHeap::new();
        for source in sources {
            let mut stream = match &source.meta_ref().format {
                FileFormat::NarthexSeriesIndex(_) => {
                    series_keys(layer, cache, source, &metadata).await?
                }
                FileFormat::NarthexSamples(_) => SamplesReader::open_cached(
                    layer.object_store().clone(),
                    source.clone(),
                    &layer.build_region_dir(source.region_id()),
                    crate::cache::columnar::MetadataCache::maintenance(cache),
                )
                .await?
                .read(Default::default())?
                .map(|block| {
                    let block = block?;
                    let rows = block.num_rows() as u64;
                    let key = block
                        .into_key()
                        .ok_or_else(|| invalid("expected a series maintenance key"))?;
                    Ok((key, rows))
                })
                .boxed(),
                FileFormat::Parquet => {
                    return Err(invalid("expected Narthex series or samples"));
                }
            };
            if let Some((key, rows)) = stream.try_next().await? {
                heads.push(Reverse((key, streams.len(), rows)));
            }
            streams.push(stream);
        }
        SERIES_INDEX_BUILD_ELAPSED
            .with_label_values(&[operation, "open_sources"])
            .observe(open_sources.elapsed().as_secs_f64());
        let merge_and_write = Instant::now();
        while let Some(Reverse((key, index, rows))) = heads.pop() {
            writer.append_key(key.bytes(), rows).await?;
            if let Some((key, rows)) = streams[index].try_next().await? {
                heads.push(Reverse((key, index, rows)));
            }
        }
        SERIES_INDEX_BUILD_ELAPSED
            .with_label_values(&[operation, "merge_and_write"])
            .observe(merge_and_write.elapsed().as_secs_f64());
        Ok(())
    }
    .await;
    if let Err(error) = write_result {
        return Err(abort_narthex_write(writer, error).await);
    }
    let finish = Instant::now();
    let artifact = writer.finish().await?;
    SERIES_INDEX_BUILD_ELAPSED
        .with_label_values(&[operation, "finish"])
        .observe(finish.elapsed().as_secs_f64());
    file.file_size = artifact.file_size;
    if let FileFormat::NarthexSeriesIndex(index) = &mut file.format {
        // The series codec returns its manifest after the ordered parts.
        let (manifest, parts) = artifact.objects.split_last().ok_or_else(|| {
            crate::series_index::columnar::invalid("missing Narthex series manifest")
        })?;
        index.manifest_size = manifest.file_size;
        index.parts = parts
            .iter()
            .map(|part| NarthexPartMeta {
                file_size: part.file_size,
            })
            .collect();
    }
    Ok(file)
}

/// Complete cleanup before reporting a failed write. Drop cleanup remains a fallback
/// for cancellation, but can race runtime shutdown after an ordinary returned error.
pub(crate) async fn abort_narthex_write(
    writer: Box<dyn crate::series_index::format::FormatWriter>,
    error: crate::error::Error,
) -> crate::error::Error {
    if let Err(cleanup_error) = writer.abort().await {
        common_telemetry::warn!(cleanup_error; "Failed to abort unpublished narthex artifact");
    }
    error
}

#[cfg(test)]
mod key_count_tests {
    use datatypes::arrow::array::UInt32Array;

    use super::*;

    #[test]
    fn counts_runs_across_dictionary_changes() {
        let first = DictionaryArray::<UInt32Type>::new(
            UInt32Array::from(vec![0, 0, 1, 2, 2]),
            Arc::new(BinaryArray::from_vec(vec![b"a", b"a", b"b"])),
        );
        let second = DictionaryArray::<UInt32Type>::new(
            UInt32Array::from(vec![0, 0, 1]),
            Arc::new(BinaryArray::from_vec(vec![b"b", b"c"])),
        );
        let mut previous = Vec::new();
        assert_eq!(count_series(&first, &mut previous).unwrap(), 2);
        assert_eq!(count_series(&second, &mut previous).unwrap(), 1);
        assert_eq!(previous, b"c");
    }
}
