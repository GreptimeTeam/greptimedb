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
use futures::{StreamExt, TryStreamExt};
use snafu::{ResultExt, ensure};
use store_api::metadata::RegionMetadata;
use store_api::storage::{FileId, SequenceNumber};

use crate::access_layer::{AccessLayer, EncodedSstIndexBuildParams, SstWriteRequest};
use crate::access_layer::{OperationType, SstInfoArray};
use crate::cache::write_cache::{NarthexUpload, WriteCacheRef};
use crate::error::{ComputeArrowSnafu, InvalidRecordBatchSnafu, InvalidRequestSnafu, Result};
use crate::metrics::SERIES_INDEX_BUILD_ELAPSED;
use crate::read::FlatSource;
use crate::series_index::columnar::reader::ColumnarReader;
use crate::series_index::columnar::{ColumnarSeriesFormat, invalid, require};
use crate::series_index::format::{FormatWriter, SamplesFormatReader};
use crate::series_index::samples::ColumnarSamplesFormat;
use crate::series_index::samples::bulk::NarthexBulkPart;
use crate::series_index::samples::reader::SamplesReader;
use crate::sst::file::{
    FileFormat, FileHandle, FileMeta, FileTimeRange, NarthexFileKind, RegionFileId,
};
use crate::sst::index::build::IndexBuildInputs;
use crate::sst::index::{IndexBuildType, IndexOutput, Indexer, IndexerBuilder};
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

async fn sample_indexer(
    layer: &AccessLayer,
    request: &mut SstWriteRequest,
    id: RegionFileId,
) -> Indexer {
    let Some(inputs) = request.index_build_inputs.take() else {
        return Indexer::default();
    };
    let params = EncodedSstIndexBuildParams {
        metadata: request.metadata.clone(),
        index_options: request.index_options.clone(),
        inverted_index_config: request.inverted_index_config.clone(),
        fulltext_index_config: request.fulltext_index_config.clone(),
        bloom_filter_index_config: request.bloom_filter_index_config.clone(),
    };
    build_sample_indexer(layer, params, inputs, id, request.op_type.into()).await
}

async fn build_sample_indexer(
    layer: &AccessLayer,
    params: EncodedSstIndexBuildParams,
    inputs: IndexBuildInputs,
    id: RegionFileId,
    build_type: IndexBuildType,
) -> Indexer {
    if inputs.plan.is_empty() {
        return Indexer::default();
    }
    let mut builder = params.indexer_builder(
        layer.build_puffin_manager(),
        false,
        layer.intermediate_manager().clone(),
    );
    builder.build_type = build_type;
    builder.index_build_inputs = Some(inputs);
    builder.build(id, 0, None).await
}

/// Builds a series index's sidecar from the resident samples before publication.
pub(crate) async fn build_part_indexes(
    layer: &AccessLayer,
    params: EncodedSstIndexBuildParams,
    inputs: IndexBuildInputs,
    id: RegionFileId,
    part: &NarthexBulkPart,
) -> Result<IndexOutput> {
    let metadata = params.metadata.clone();
    let mut indexer = build_sample_indexer(layer, params, inputs, id, IndexBuildType::Flush).await;
    if indexer.requires_row_scan() {
        for batch in part.read(crate::sst::to_sst_arrow_schema(&metadata)) {
            match batch {
                Ok(batch) => indexer.update_flat(&batch).await,
                Err(error) => {
                    indexer.abort().await;
                    return Err(error);
                }
            }
        }
    }
    Ok(indexer.finish().await)
}

/// Imports persisted extension sketches from the complete set of series merge inputs.
pub(crate) async fn merge_series_sidecars(
    layer: &AccessLayer,
    metadata: store_api::metadata::RegionMetadataRef,
    index_options: crate::region::options::IndexOptions,
    plan: crate::sst::index::registry::IndexBuildPlan,
    sources: &[FileHandle],
    output: &mut FileMeta,
) -> Result<()> {
    let scope =
        crate::region::parse_partition_expr(metadata.partition_expr.as_deref())?.map(Into::into);
    // A sketch covering only some inputs cannot describe the merged series index.
    if sources.iter().any(|source| {
        source.meta_ref().partition_expr != scope || !source.meta_ref().exists_index()
    }) {
        return Ok(());
    }
    let inputs = IndexBuildInputs {
        plan: Arc::new(plan),
        inputs: Arc::from(sources),
        input_puffin_manager: layer.build_puffin_manager(),
        can_merge_inputs: true,
        memory_limit: None,
        output_rows: None,
    };
    let params = EncodedSstIndexBuildParams {
        metadata,
        index_options,
        inverted_index_config: Default::default(),
        fulltext_index_config: Default::default(),
        bloom_filter_index_config: Default::default(),
    };
    let mut indexer = build_sample_indexer(
        layer,
        params,
        inputs,
        output.file_id(),
        IndexBuildType::Compact,
    )
    .await;
    indexer.finish().await.apply_to(output)?;
    output.partition_expr = scope;
    Ok(())
}

/// Reuses the narthex codec and the caller's merged, sequence-normalized source.
pub(crate) async fn write_samples(
    layer: &AccessLayer,
    mut request: SstWriteRequest,
    override_sequence: Option<SequenceNumber>,
    guard: Option<Arc<dyn SstWriteGuard>>,
    cancellation: Option<tokio_util::sync::CancellationToken>,
    build_series: bool,
    use_file_sequence: bool,
) -> Result<(SstInfoArray, Option<FileMeta>)> {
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
    if let Some(guard) = &guard {
        guard
            .before_create_narthex(RegionFileId::new(region_id, id), NarthexFileKind::Samples)
            .await?;
    }
    let prefix = location::narthex_samples_dir(&layer.build_region_dir(region_id), id);
    let cache = request.cache_manager.write_cache();
    let store = cache.map_or_else(
        || layer.object_store().clone(),
        |cache| cache.file_cache().local_store(),
    );
    let mut writer = Box::new(crate::series_index::samples::writer::SamplesWriter::new(
        ColumnarSamplesFormat {
            ipc_pages,
            use_file_sequence,
            ..Default::default()
        },
        request.metadata.clone(),
        store,
        &prefix,
        id,
    )?);
    if let Some(cache) = cache {
        writer.set_upload(NarthexUpload::new(
            cache,
            layer.object_store(),
            prefix,
            RegionFileId::new(region_id, id),
            request.op_type,
            cancellation.clone(),
        ));
    }
    let mut index = if build_series {
        Some(
            SeriesSstWriter::new(
                layer,
                cache,
                request.metadata.clone(),
                OperationType::Flush,
                guard.as_deref(),
            )
            .await?,
        )
    } else {
        None
    };
    let mut series_indexes = match &index {
        Some(index) => sample_indexer(layer, &mut request, index.file.file_id()).await,
        None => Indexer::default(),
    };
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
            if let Some(index) = &mut index {
                index.writer.write(&batch).await?;
            }
            writer.write(&batch).await?;
            series_indexes.update_flat(&batch).await;
        }
        Ok(())
    }
    .await;
    if let Err(error) = write_result {
        series_indexes.abort().await;
        if let Some(index) = index {
            let _ = index.writer.abort().await;
        }
        return Err(abort_narthex_write(writer, error).await);
    }
    if rows == 0 {
        series_indexes.abort().await;
        writer.abort().await?;
        return Ok(Default::default());
    }
    let (file_size, meta) = match writer.finish().await {
        Ok(result) => result,
        Err(error) => {
            series_indexes.abort().await;
            if let Some(index) = index {
                let _ = index.writer.abort().await;
            }
            return Err(error);
        }
    };
    let unit = request.metadata.time_index_type().unit();
    let time_range = (
        common_time::Timestamp::new(lower, unit),
        common_time::Timestamp::new(upper, unit),
    );
    let info = SstInfo {
        file_id: id,
        time_range,
        file_size,
        num_rows: rows,
        num_series: series,
        num_row_groups: 0,
        max_row_group_uncompressed_size: 0,
        max_row_group_decoded_size: 0,
        file_metadata: None,
        index_metadata: Default::default(),
        format: FileFormat::NarthexSamples(Box::new(meta)),
    };
    if let Some(guard) = guard {
        guard.narthex_samples_written(&info);
    }
    let index = match index {
        Some(index) => {
            let mut file = index.finish(time_range).await?;
            file.num_rows = rows as u64;
            series_indexes.finish().await.apply_to(&mut file)?;
            Some(file)
        }
        None => None,
    };
    Ok((smallvec::smallvec![info], index))
}

/// Writes a nonempty window of flat batches sorted by encoded primary key and timestamp.
/// `time_range` is the inclusive timestamp range of the input rows.
///
/// Returns the sample file and its companion series index for
/// [`MitoEngine::ingest_samples_with_series_index`](crate::engine::MitoEngine::ingest_samples_with_series_index).
/// On a publication retry, reuse both descriptors from the original write.
pub async fn write_ingest_window(
    store: &object_store::ObjectStore,
    region_dir: &str,
    metadata: store_api::metadata::RegionMetadataRef,
    file_id: FileId,
    time_range: FileTimeRange,
    batches: &[RecordBatch],
) -> Result<(FileMeta, FileMeta)> {
    let region_id = metadata.region_id;
    ensure!(
        batches.iter().any(|batch| batch.num_rows() > 0),
        InvalidRequestSnafu {
            region_id,
            reason: "Narthex ingest window has no rows",
        }
    );
    let prefix = location::narthex_samples_dir(region_dir, file_id);
    let mut writer = Box::new(crate::series_index::samples::writer::SamplesWriter::new(
        ColumnarSamplesFormat::default(),
        metadata.clone(),
        store.clone(),
        &prefix,
        file_id,
    )?);
    let mut index =
        SeriesSstWriter::from_store(store.clone(), region_dir, metadata, FileId::random())?;
    let mut previous_key = Vec::new();
    let mut num_rows = 0;
    let mut num_series = 0;
    let result: Result<()> = async {
        for batch in batches {
            if batch.num_rows() == 0 {
                continue;
            }
            num_series += count_series(sample_primary_keys(batch)?, &mut previous_key)?;
            num_rows += batch.num_rows() as u64;
            index.writer.write(batch).await?;
            writer.write(batch).await?;
        }
        Ok(())
    }
    .await;
    if let Err(error) = result {
        let _ = index.writer.abort().await;
        return Err(abort_narthex_write(writer, error).await);
    }
    let (file_size, parts) = match writer.finish().await {
        Ok(result) => result,
        Err(error) => return Err(abort_narthex_write(index.writer, error).await),
    };
    let mut series_index = match index.finish(time_range).await {
        Ok(file) => file,
        Err(error) => {
            if let Err(cleanup) = store.delete_with(&prefix).recursive(true).await {
                common_telemetry::warn!(cleanup; "Cleaning unpublished Narthex samples {prefix}");
            }
            return Err(error);
        }
    };
    series_index.num_rows = num_rows;
    Ok((
        FileMeta {
            region_id,
            file_id,
            time_range,
            file_size,
            num_rows,
            num_series,
            format: FileFormat::NarthexSamples(Box::new(parts)),
            ..Default::default()
        },
        series_index,
    ))
}

/// Open an index and adapt its tags to the region's current schema.
pub(crate) async fn open_series(
    layer: &AccessLayer,
    cache: Option<&WriteCacheRef>,
    source: &FileHandle,
    metadata: &RegionMetadata,
) -> Result<ColumnarReader> {
    let mut reader = ColumnarReader::open_cached(
        layer.object_store().clone(),
        source.clone(),
        &layer.build_region_dir(source.region_id()),
        crate::cache::columnar::MetadataCache::maintenance(cache),
    )
    .await?;
    reader.adapt_tags(metadata)?;
    Ok(reader)
}

struct SeriesSstWriter {
    file: FileMeta,
    writer: Box<crate::series_index::columnar::writer::ColumnarWriter>,
}

impl SeriesSstWriter {
    async fn new(
        layer: &AccessLayer,
        cache: Option<&WriteCacheRef>,
        metadata: store_api::metadata::RegionMetadataRef,
        op_type: OperationType,
        guard: Option<&dyn SstWriteGuard>,
    ) -> Result<Self> {
        let id = FileId::random();
        let region_id = metadata.region_id;
        if let Some(guard) = guard {
            guard
                .before_create_narthex(
                    RegionFileId::new(region_id, id),
                    NarthexFileKind::SeriesIndex,
                )
                .await?;
        }
        let region_dir = layer.build_region_dir(region_id);
        let store = cache.map_or_else(
            || layer.object_store().clone(),
            |cache| cache.file_cache().local_store(),
        );
        let mut index = Self::from_store(store, &region_dir, metadata, id)?;
        if let Some(cache) = cache {
            index.writer.set_upload(NarthexUpload::new(
                cache,
                layer.object_store(),
                location::narthex_series_index_dir(&region_dir, id),
                RegionFileId::new(region_id, id),
                op_type,
                None,
            ));
        }
        Ok(index)
    }

    fn from_store(
        store: object_store::ObjectStore,
        region_dir: &str,
        metadata: store_api::metadata::RegionMetadataRef,
        file_id: FileId,
    ) -> Result<Self> {
        let file = FileMeta {
            region_id: metadata.region_id,
            file_id,
            ..Default::default()
        };
        let writer =
            ColumnarSeriesFormat::default().narthex_writer(metadata, store, file_id, region_dir)?;
        Ok(Self { file, writer })
    }

    async fn finish(mut self, time_range: FileTimeRange) -> Result<FileMeta> {
        self.file.time_range = time_range;
        let (file_size, meta) = self.writer.finish().await?;
        self.file.file_size = file_size;
        self.file.format = FileFormat::NarthexSeriesIndex(Box::new(meta));
        Ok(self.file)
    }
}

/// Writes the series index for a direct flush from the encoded sample blocks.
pub(crate) async fn write_bulk_series(
    layer: &AccessLayer,
    cache: Option<&WriteCacheRef>,
    metadata: store_api::metadata::RegionMetadataRef,
    part: &crate::series_index::samples::bulk::NarthexBulkPart,
    time_range: FileTimeRange,
    guard: &dyn SstWriteGuard,
) -> Result<FileMeta> {
    let mut index =
        SeriesSstWriter::new(layer, cache, metadata, OperationType::Flush, Some(guard)).await?;
    for (key, count) in part.series_keys() {
        if let Err(error) = index.writer.append_key(&key, count).await {
            return Err(abort_narthex_write(index.writer, error).await);
        }
    }
    index.finish(time_range).await
}

/// Merges sorted sample keys or index rows into one series index.
pub(crate) async fn write_series(
    layer: &AccessLayer,
    cache: Option<&WriteCacheRef>,
    metadata: store_api::metadata::RegionMetadataRef,
    sources: &[FileHandle],
) -> Result<FileMeta> {
    require(!sources.is_empty(), "narthex series index requires inputs")?;
    let operation = if matches!(
        sources[0].meta_ref().format,
        FileFormat::NarthexSeriesIndex(_)
    ) {
        "merge"
    } else {
        "build"
    };
    let time_range = sources
        .iter()
        .map(FileHandle::time_range)
        .reduce(|left, right| (left.0.min(right.0), left.1.max(right.1)))
        .ok_or_else(|| invalid("empty narthex index source set"))?;
    let mut index =
        SeriesSstWriter::new(layer, cache, metadata.clone(), OperationType::Compact, None).await?;
    let write_result: Result<()> = async {
        let open_sources = Instant::now();
        let mut streams = Vec::with_capacity(sources.len());
        let mut heads = BinaryHeap::new();
        for source in sources {
            let mut stream = match &source.meta_ref().format {
                FileFormat::NarthexSeriesIndex(_) => open_series(layer, cache, source, &metadata)
                    .await?
                    .read_full_keys(),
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
        while let Some(Reverse((key, source_index, rows))) = heads.pop() {
            index.writer.append_key(key.bytes(), rows).await?;
            if let Some((key, rows)) = streams[source_index].try_next().await? {
                heads.push(Reverse((key, source_index, rows)));
            }
        }
        SERIES_INDEX_BUILD_ELAPSED
            .with_label_values(&[operation, "merge_and_write"])
            .observe(merge_and_write.elapsed().as_secs_f64());
        Ok(())
    }
    .await;
    if let Err(error) = write_result {
        return Err(abort_narthex_write(index.writer, error).await);
    }
    let finish = Instant::now();
    let file = index.finish(time_range).await?;
    SERIES_INDEX_BUILD_ELAPSED
        .with_label_values(&[operation, "finish"])
        .observe(finish.elapsed().as_secs_f64());
    Ok(file)
}

/// Complete cleanup before reporting a failed write. Drop cleanup remains a fallback
/// for cancellation, but can race runtime shutdown after an ordinary returned error.
pub(crate) async fn abort_narthex_write(
    writer: Box<impl FormatWriter + ?Sized>,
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
