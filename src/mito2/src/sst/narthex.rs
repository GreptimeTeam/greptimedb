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
use std::collections::{BinaryHeap, HashMap, HashSet, VecDeque};
use std::sync::Arc;
use std::time::Instant;

use common_time::Timestamp;
use common_time::timestamp::TimeUnit;
use datatypes::arrow::array::{
    Array, ArrayRef, BinaryArray, DictionaryArray, UInt32Array, new_null_array,
};
use datatypes::arrow::buffer::OffsetBuffer;
use datatypes::arrow::compute::{cast, max, min};
use datatypes::arrow::datatypes::{DataType, SchemaRef, UInt32Type};
use datatypes::arrow::record_batch::RecordBatch;
use datatypes::prelude::ConcreteDataType;
use futures::stream::BoxStream;
use futures::{StreamExt, TryStreamExt};
use mito_codec::row_converter::SparsePrimaryKeyCodec;
use object_store::{ErrorKind, ObjectStore};
use snafu::ResultExt;
use store_api::metadata::{RegionMetadata, RegionMetadataRef};
use store_api::storage::{FileId, SequenceNumber};

use crate::access_layer::{
    AccessLayer, EncodedSstIndexBuildParams, OperationType, SstInfoArray, SstWriteRequest,
};
use crate::cache::write_cache::{NarthexUpload, WriteCacheRef};
use crate::error::{ComputeArrowSnafu, InvalidRecordBatchSnafu, NewRecordBatchSnafu, Result};
use crate::metrics::SERIES_INDEX_BUILD_ELAPSED;
use crate::read::FlatSource;
use crate::read::read_columns::ReadColumns;
use crate::series_index::columnar::reader::ColumnarReader;
use crate::series_index::columnar::writer::{MergeCursor, timestamp_values};
use crate::series_index::columnar::{ColumnarSeriesFormat, invalid, require};
use crate::series_index::format::{
    self, FormatWriter, SamplesBatch, SamplesFormatReader, SamplesReadRequest,
};
use crate::series_index::identity::ExactSeriesKey;
use crate::series_index::samples::ColumnarSamplesFormat;
use crate::series_index::samples::bulk::NarthexBulkPart;
use crate::series_index::samples::reader::SamplesReader;
use crate::sst::file::{
    FileFormat, FileHandle, FileMeta, FileTimeRange, NarthexFileKind, RegionFileId,
};
use crate::sst::index::build::IndexBuildInputs;
use crate::sst::index::registry::IndexBuildPlan;
use crate::sst::index::{IndexBuildType, IndexOutput, Indexer, IndexerBuilder};
use crate::sst::location;
use crate::sst::parquet::SstInfo;
use crate::sst::parquet::file_range::{PartitionFilterContext, PreFilterMode, RangeBase};
use crate::sst::parquet::flat_format::{self, FlatReadFormat, replace_sequence_column};
use crate::sst::parquet::writer::{SstWriteContext, SstWriteGuard};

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

/// Only engine writes with configured extension indexes need the index managers.
struct SampleIndexBuild<'a> {
    layer: &'a AccessLayer,
    params: EncodedSstIndexBuildParams,
    inputs: IndexBuildInputs,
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

/// How a series maintenance task supplies index updates.
pub(crate) enum SeriesIndexMode<'a> {
    ReplaySamples,
    WeightedKeysOnly,
    ReuseSidecars(&'a [FileHandle]),
}

/// Builds the indexer for the selected series maintenance mode.
pub(crate) async fn series_indexer(
    layer: &AccessLayer,
    metadata: RegionMetadataRef,
    index_options: crate::region::options::IndexOptions,
    mut plan: IndexBuildPlan,
    mode: SeriesIndexMode<'_>,
    output: RegionFileId,
) -> Indexer {
    let sources: &[FileHandle] = match mode {
        SeriesIndexMode::ReplaySamples => &[],
        SeriesIndexMode::WeightedKeysOnly => {
            plan.retain_series_updates();
            &[]
        }
        SeriesIndexMode::ReuseSidecars(inputs) => inputs,
    };
    if plan.is_empty() {
        return Indexer::default();
    }
    let inputs = IndexBuildInputs {
        plan: Arc::new(plan),
        inputs: Arc::from(sources),
        input_puffin_manager: layer.build_puffin_manager(),
        can_merge_inputs: !sources.is_empty(),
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
    build_sample_indexer(layer, params, inputs, output, IndexBuildType::Compact).await
}

#[derive(Clone, Copy)]
struct NarthexTarget<'a> {
    store: &'a ObjectStore,
    region_dir: &'a str,
    cache: Option<&'a WriteCacheRef>,
}

impl NarthexTarget<'_> {
    fn write_store(&self) -> ObjectStore {
        self.cache.map_or_else(
            || self.store.clone(),
            |cache| cache.file_cache().local_store(),
        )
    }
}

struct SamplesWriteOptions<'a> {
    samples_id: FileId,
    series_id: Option<FileId>,
    index_build: Option<SampleIndexBuild<'a>>,
    op_type: OperationType,
    override_sequence: Option<SequenceNumber>,
    use_file_sequence: bool,
    context: SstWriteContext,
}

/// Writes one nonempty, sorted flat source directly to the destination region directory.
/// `region_dir` is the full region path, not the table directory. Set `use_file_sequence`
/// to read every row at the destination's admission sequence. On success the caller owns
/// both artifacts and must publish them together.
pub async fn write_narthex_pair(
    store: &ObjectStore,
    region_dir: &str,
    metadata: RegionMetadataRef,
    source: FlatSource,
    use_file_sequence: bool,
) -> Result<(SstInfo, FileMeta)> {
    let region_id = metadata.region_id;
    let samples_id = FileId::random();
    let series_id = FileId::random();
    let target = NarthexTarget {
        store,
        region_dir,
        cache: None,
    };
    let options = SamplesWriteOptions {
        samples_id,
        series_id: Some(series_id),
        index_build: None,
        op_type: OperationType::Flush,
        override_sequence: None,
        use_file_sequence,
        context: SstWriteContext::default(),
    };
    match write_samples_inner(target, metadata, source, options).await {
        Ok((mut samples, Some(index))) if samples.len() == 1 => Ok((samples.remove(0), index)),
        Ok(_) => crate::error::InvalidRequestSnafu {
            region_id,
            reason: "expected a nonempty Narthex sample/index pair",
        }
        .fail(),
        Err(error) => {
            // The samples may already be finalized when the series writer fails.
            for dir in [
                location::narthex_samples_dir(region_dir, samples_id),
                location::narthex_series_index_dir(region_dir, series_id),
            ] {
                if let Err(cleanup) = delete_narthex_dir(store, &dir).await {
                    common_telemetry::warn!(cleanup; "Failed to clean unpublished Narthex directory {dir}");
                }
            }
            Err(error)
        }
    }
}

/// Deletes the directory of an exclusively owned or fenced artifact.
pub(crate) async fn delete_narthex_dir(store: &ObjectStore, dir: &str) -> Result<()> {
    match store.delete_with(dir).recursive(true).await {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error).context(crate::error::OpenDalSnafu),
    }
}

/// Reuses the narthex codec and the caller's merged, sequence-normalized source.
pub(crate) async fn write_samples(
    layer: &AccessLayer,
    request: SstWriteRequest,
    context: SstWriteContext,
    build_series: bool,
) -> Result<(SstInfoArray, Option<FileMeta>)> {
    let target = NarthexTarget {
        store: layer.object_store(),
        region_dir: &layer.build_region_dir(request.metadata.region_id),
        cache: request.cache_manager.write_cache(),
    };
    let options = SamplesWriteOptions {
        samples_id: FileId::random(),
        series_id: build_series.then(FileId::random),
        op_type: request.op_type,
        override_sequence: request.sequence_override(),
        index_build: request.index_build_inputs.map(|inputs| SampleIndexBuild {
            layer,
            inputs,
            params: EncodedSstIndexBuildParams {
                metadata: request.metadata.clone(),
                index_options: request.index_options,
                inverted_index_config: request.inverted_index_config,
                fulltext_index_config: request.fulltext_index_config,
                bloom_filter_index_config: request.bloom_filter_index_config,
            },
        }),
        use_file_sequence: false,
        context,
    };
    write_samples_inner(target, request.metadata, request.source, options).await
}

async fn write_samples_inner(
    target: NarthexTarget<'_>,
    metadata: RegionMetadataRef,
    mut source: FlatSource,
    options: SamplesWriteOptions<'_>,
) -> Result<(SstInfoArray, Option<FileMeta>)> {
    let SstWriteContext {
        guard,
        cancellation,
    } = options.context;
    let mut buffered = VecDeque::new();
    let mut exhausted = false;
    let mut sampled_rows = 0usize;
    let mut sampled_series = 0u64;
    let mut sampled_key = Vec::new();
    while sampled_rows < LAYOUT_SAMPLE_ROWS {
        let Some(batch) = next_samples_batch(&mut source, cancellation.as_ref()).await? else {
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
    let id = options.samples_id;
    let region_id = metadata.region_id;
    if let Some(guard) = &guard {
        guard
            .before_create_narthex(RegionFileId::new(region_id, id), NarthexFileKind::Samples)
            .await?;
    }
    let prefix = location::narthex_samples_dir(target.region_dir, id);
    let mut writer = Box::new(crate::series_index::samples::writer::SamplesWriter::new(
        ColumnarSamplesFormat {
            ipc_pages,
            use_file_sequence: options.use_file_sequence,
            ..Default::default()
        },
        metadata.clone(),
        target.write_store(),
        &prefix,
        id,
    )?);
    if let Some(cache) = target.cache {
        writer.set_upload(NarthexUpload::new(
            cache,
            target.store,
            prefix,
            RegionFileId::new(region_id, id),
            options.op_type,
            cancellation.clone(),
        ));
    }
    let mut index = if let Some(series_id) = options.series_id {
        Some(
            SeriesSstWriter::new(
                target,
                series_id,
                metadata.clone(),
                Default::default(),
                OperationType::Flush,
                guard.as_deref(),
            )
            .await?,
        )
    } else {
        None
    };
    let mut series_indexes = match (&index, options.index_build) {
        (Some(index), Some(build)) => {
            build_sample_indexer(
                build.layer,
                build.params,
                build.inputs,
                index.file.file_id(),
                options.op_type.into(),
            )
            .await
        }
        _ => Indexer::default(),
    };
    let mut rows = 0;
    let mut series = 0;
    let mut previous_key = Vec::new();
    let mut lower = i64::MAX;
    let mut upper = i64::MIN;
    let timestamp = &metadata.time_index_column().column_schema.name;
    let write_result: Result<()> = async {
        loop {
            let batch = match buffered.pop_front() {
                Some(batch) => Some(batch),
                None if exhausted => None,
                None => next_samples_batch(&mut source, cancellation.as_ref()).await?,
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
            let batch = match options.override_sequence {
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
    let unit = metadata.time_index_type().unit();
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
            series_indexes.finish().await.apply_to(&mut file)?;
            Some(file)
        }
        None => None,
    };
    Ok((smallvec::smallvec![info], index))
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
        target: NarthexTarget<'_>,
        id: FileId,
        metadata: RegionMetadataRef,
        time_range: FileTimeRange,
        op_type: OperationType,
        guard: Option<&dyn SstWriteGuard>,
    ) -> Result<Self> {
        let region_id = metadata.region_id;
        if let Some(guard) = guard {
            guard
                .before_create_narthex(
                    RegionFileId::new(region_id, id),
                    NarthexFileKind::SeriesIndex,
                )
                .await?;
        }
        let file = FileMeta {
            region_id,
            file_id: id,
            time_range,
            ..Default::default()
        };
        let mut writer = ColumnarSeriesFormat::default().narthex_writer(
            metadata,
            target.write_store(),
            id,
            target.region_dir,
        )?;
        if let Some(cache) = target.cache {
            writer.set_upload(NarthexUpload::new(
                cache,
                target.store,
                location::narthex_series_index_dir(target.region_dir, id),
                RegionFileId::new(region_id, id),
                op_type,
                None,
            ));
        }
        Ok(Self { file, writer })
    }

    async fn finish(mut self, time_range: FileTimeRange) -> Result<FileMeta> {
        self.file.time_range = time_range;
        let output = self.writer.finish().await?;
        self.file.file_size = output.file_size;
        // Each index row represents one distinct series, regardless of its sample count.
        self.file.num_rows = output.num_series;
        self.file.num_series = output.num_series;
        self.file.format = FileFormat::NarthexSeriesIndex(Box::new(output.meta));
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
    let unit = metadata.time_index_type().unit();
    let mut index = SeriesSstWriter::new(
        NarthexTarget {
            store: layer.object_store(),
            region_dir: &layer.build_region_dir(metadata.region_id),
            cache,
        },
        FileId::random(),
        metadata,
        time_range,
        OperationType::Flush,
        Some(guard),
    )
    .await?;
    // The part was encoded under the same metadata, so its block bounds use this unit.
    for (key, count, min, max) in part.series_keys() {
        let (min, max) = (Timestamp::new(min, unit), Timestamp::new(max, unit));
        if let Err(error) = index.writer.append_key(&key, count, min, max).await {
            return Err(abort_narthex_write(index.writer, error).await);
        }
    }
    index.finish(time_range).await
}

/// Time bounds of the retained rows of one series block.
fn time_bounds(time: &ArrayRef) -> Result<FileTimeRange> {
    let (values, unit) = timestamp_values(time)?;
    let min = datatypes::arrow::compute::min(&values)
        .ok_or_else(|| invalid("empty samples series block"))?;
    let max = datatypes::arrow::compute::max(&values)
        .ok_or_else(|| invalid("empty samples series block"))?;
    Ok((Timestamp::new(min, unit), Timestamp::new(max, unit)))
}

async fn open_samples(
    layer: &AccessLayer,
    cache: Option<&WriteCacheRef>,
    source: &FileHandle,
) -> Result<SamplesReader> {
    SamplesReader::open_cached(
        layer.object_store().clone(),
        source.clone(),
        &layer.build_region_dir(source.region_id()),
        crate::cache::columnar::MetadataCache::maintenance(cache),
    )
    .await
}

/// The inclusive rebuild range and the pinned samples that overlap it.
pub(crate) struct SeriesRebuild<'a> {
    pub(crate) range: FileTimeRange,
    pub(crate) plan: &'a IndexBuildPlan,
    pub(crate) samples: &'a [FileHandle],
}

/// Rebuilds the series file and its sidecars from the same retained sample rows.
pub(crate) async fn rebuild_series(
    layer: &AccessLayer,
    cache: Option<&WriteCacheRef>,
    metadata: RegionMetadataRef,
    id: FileId,
    rebuild: SeriesRebuild<'_>,
    indexer: &mut Indexer,
) -> Result<Option<FileMeta>> {
    let SeriesRebuild {
        range,
        plan,
        samples,
    } = rebuild;
    let scope = crate::region::parse_partition_expr(metadata.partition_expr.as_deref())?;
    let rule = scope.as_ref().filter(|rule| {
        samples
            .iter()
            .any(|source| source.meta_ref().partition_expr.as_deref() != Some(*rule))
    });
    let mut names = HashSet::new();
    if let Some(rule) = rule {
        rule.collect_column_names(&mut names);
    }
    let columns = ReadColumns::new(
        plan.entries().map(|entry| entry.column_id).chain(
            metadata
                .field_columns()
                .filter(|column| names.contains(&column.column_schema.name))
                .map(|column| column.column_id),
        ),
    );
    // Use the sparse scan layout and its exact partition filter. Only tags
    // referenced by the predicate are decoded, not the region's full label set.
    let read_format = FlatReadFormat::new(metadata.clone(), columns, None, "narthex", true)?;
    let schema = read_format.output_arrow_schema()?;
    let filter = if let Some(rule) = rule {
        let columns = metadata
            .column_metadatas
            .iter()
            .filter(|column| names.contains(&column.column_schema.name))
            .map(|column| {
                let mut field = column.column_schema.clone();
                if metadata.primary_key_index(column.column_id).is_some()
                    && field.data_type.is_string()
                {
                    field.data_type = ConcreteDataType::dictionary_datatype(
                        ConcreteDataType::uint32_datatype(),
                        field.data_type,
                    );
                }
                field
            })
            .collect();
        let partition_schema = Arc::new(datatypes::schema::Schema::new(columns));
        let region_partition_physical_expr = rule
            .try_as_physical_expr(partition_schema.arrow_schema())
            .map_err(|error| invalid(error.to_string()))?;
        Some(RangeBase {
            filters: Vec::new(),
            dyn_filters: Vec::new(),
            read_format,
            expected_metadata: None,
            prune_schema: metadata.schema.clone(),
            codec: Arc::new(SparsePrimaryKeyCodec::schemaless()),
            compat_batch: None,
            pre_filter_mode: PreFilterMode::All,
            partition_filter: Some(PartitionFilterContext {
                region_partition_physical_expr,
                partition_schema,
            }),
        })
    } else {
        None
    };

    let mut index = SeriesSstWriter::new(
        NarthexTarget {
            store: layer.object_store(),
            region_dir: &layer.build_region_dir(metadata.region_id),
            cache,
        },
        id,
        metadata,
        range,
        OperationType::Compact,
        None,
    )
    .await?;
    let mut retained: Option<FileTimeRange> = None;
    let write_result: Result<()> = async {
        // A rebuild can span many more files than a regular merge. It primes one
        // reader at a time and keeps only its key and aggregate in the heap.
        let mut streams = Vec::with_capacity(samples.len());
        let mut heads = BinaryHeap::new();
        for (position, source) in samples.iter().enumerate() {
            let reader = open_samples(layer, cache, source).await?;
            let filter = filter
                .as_ref()
                .filter(|_| source.meta_ref().partition_expr.as_deref() != scope.as_ref());
            let mut stream = ReplayStream::new(reader, &schema, filter, range)?;
            if let Some((key, rows, min, max)) = stream.next(indexer).await? {
                heads.push(Reverse((key, position, rows, min, max)));
            }
            streams.push(stream);
        }
        while let Some(Reverse((key, position, rows, min, max))) = heads.pop() {
            index.writer.append_key(key.bytes(), rows, min, max).await?;
            let bounds = retained.get_or_insert((min, max));
            bounds.0 = bounds.0.min(min);
            bounds.1 = bounds.1.max(max);
            if let Some((key, rows, min, max)) = streams[position].next(indexer).await? {
                heads.push(Reverse((key, position, rows, min, max)));
            }
        }
        Ok(())
    }
    .await;
    if let Err(error) = write_result {
        return Err(abort_narthex_write(index.writer, error).await);
    }
    let Some(bounds) = retained else {
        index.writer.abort().await?;
        return Ok(None);
    };
    index.finish(bounds).await.map(Some)
}

/// Maps a file's projected samples into the current sparse flat layout.
struct ReplayStream<'a> {
    batches: BoxStream<'static, Result<SamplesBatch>>,
    schema: &'a SchemaRef,
    projection: Vec<Option<usize>>,
    filter: Option<&'a RangeBase>,
}

impl<'a> ReplayStream<'a> {
    fn new(
        reader: SamplesReader,
        schema: &'a SchemaRef,
        filter: Option<&'a RangeBase>,
        range: FileTimeRange,
    ) -> Result<Self> {
        let source = reader.schema();
        // Resolve fields by ID so a dropped and re-created field of the same
        // name does not inherit the old values. Added nullable fields read null.
        let by_id = source
            .fields()
            .iter()
            .filter(|field| {
                field
                    .metadata()
                    .contains_key(crate::sst::PARQUET_FIELD_ID_KEY)
            })
            .map(|field| Ok((format::field_id(field)?, field)))
            .collect::<Result<HashMap<_, _>>>()?;
        let time = flat_format::time_index_column_index(schema.fields().len());
        let mut request = SamplesReadRequest::default();
        let mut projection = Vec::with_capacity(schema.fields().len());
        for (index, field) in schema.fields().iter().enumerate() {
            let name = if index <= time {
                let Some(stored) = by_id.get(&format::field_id(field)?) else {
                    require(field.is_nullable(), "missing non-null sample column")?;
                    projection.push(None);
                    continue;
                };
                if index == time {
                    let DataType::Timestamp(unit, _) = stored.data_type() else {
                        return Err(invalid("invalid sample time column"));
                    };
                    // The samples reader clips [start, end) in the stored unit.
                    let unit = TimeUnit::from(unit);
                    request.start = range.0.convert_to_ceil(unit).map(|t| t.value());
                    request.end = range
                        .1
                        .convert_to(unit)
                        .and_then(|t| t.value().checked_add(1));
                }
                stored.name()
            } else if index == time + 1 {
                projection.push(None);
                continue;
            } else {
                field.name()
            };
            projection.push(Some(request.projection.len()));
            request.projection.push(name.clone());
        }
        Ok(Self {
            batches: reader.read(request)?,
            schema,
            projection,
            filter,
        })
    }

    async fn next(
        &mut self,
        indexer: &mut Indexer,
    ) -> Result<Option<(ExactSeriesKey, u64, Timestamp, Timestamp)>> {
        let pk = flat_format::primary_key_column_index(self.projection.len());
        while let Some(block) = self.batches.try_next().await? {
            let SamplesBatch::Series { batch, key } = block else {
                return Err(invalid("expected a series maintenance key"));
            };
            let mut columns: Vec<ArrayRef> = Vec::with_capacity(self.projection.len());
            for (index, (slot, field)) in
                self.projection.iter().zip(self.schema.fields()).enumerate()
            {
                columns.push(match slot {
                    Some(i) if batch.column(*i).data_type() == field.data_type() => {
                        batch.column(*i).clone()
                    }
                    Some(i) => {
                        cast(batch.column(*i), field.data_type()).context(ComputeArrowSnafu)?
                    }
                    None if index == pk => {
                        let len = i32::try_from(key.bytes().len())
                            .map_err(|_| invalid("series key exceeds Arrow offset limit"))?;
                        let values = BinaryArray::new(
                            OffsetBuffer::new(vec![0, len].into()),
                            key.buffer(),
                            None,
                        );
                        Arc::new(DictionaryArray::<UInt32Type>::new(
                            UInt32Array::from_value(0, batch.num_rows()),
                            Arc::new(values),
                        ))
                    }
                    None => new_null_array(field.data_type(), batch.num_rows()),
                });
            }
            let mut flat =
                RecordBatch::try_new(self.schema.clone(), columns).context(NewRecordBatchSnafu)?;
            if let Some(filter) = self.filter {
                let Some(filtered) = filter.precise_filter_flat(flat, false, false)? else {
                    continue;
                };
                flat = filtered;
            }
            let time = flat_format::time_index_column_index(flat.num_columns());
            let (min, max) = time_bounds(flat.column(time))?;
            indexer.update_flat(&flat).await;
            return Ok(Some((key, flat.num_rows() as u64, min, max)));
        }
        Ok(None)
    }
}

/// Merges sorted sample keys or index rows into one series index.
#[cfg(test)]
pub(crate) async fn write_series(
    layer: &AccessLayer,
    cache: Option<&WriteCacheRef>,
    metadata: store_api::metadata::RegionMetadataRef,
    sources: &[FileHandle],
) -> Result<FileMeta> {
    let scope =
        crate::region::parse_partition_expr(metadata.partition_expr.as_deref())?.map(Into::into);
    merge_series(
        layer,
        cache,
        metadata,
        sources,
        FileId::random(),
        scope.as_ref(),
        &mut Indexer::default(),
    )
    .await?
    .ok_or_else(|| invalid("empty series output"))
}

pub(crate) async fn merge_series(
    layer: &AccessLayer,
    cache: Option<&WriteCacheRef>,
    metadata: store_api::metadata::RegionMetadataRef,
    sources: &[FileHandle],
    id: FileId,
    scope: Option<&crate::sst::file::PartitionExprRef>,
    indexer: &mut Indexer,
) -> Result<Option<FileMeta>> {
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
    let mut index = SeriesSstWriter::new(
        NarthexTarget {
            store: layer.object_store(),
            region_dir: &layer.build_region_dir(metadata.region_id),
            cache,
        },
        id,
        metadata.clone(),
        time_range,
        OperationType::Compact,
        None,
    )
    .await?;
    let record = |stage: &str, started: Instant| {
        SERIES_INDEX_BUILD_ELAPSED
            .with_label_values(&[operation, stage])
            .observe(started.elapsed().as_secs_f64());
    };
    let filter = scope.filter(|rule| {
        sources
            .iter()
            .any(|file| file.meta_ref().partition_expr.as_ref() != Some(*rule))
    });
    let scan = indexer.requires_series_scan();
    let mut retained: Option<FileTimeRange> = None;
    let write_result: Result<()> = async {
        let open_sources = Instant::now();
        if filter.is_none()
            && !scan
            && sources
                .iter()
                .all(|source| matches!(source.meta_ref().format, FileFormat::NarthexSeriesIndex(_)))
        {
            let schema = &metadata;
            let cursors = futures::future::try_join_all(sources.iter().map(|source| async move {
                let reader = open_series(layer, cache, source, schema).await?;
                MergeCursor::open(reader, source.time_range()).await
            }))
            .await?;
            record("open_sources", open_sources);
            let merge_and_write = Instant::now();
            index
                .writer
                .merge_series(cursors.into_iter().flatten().collect())
                .await?;
            record("merge_and_write", merge_and_write);
            return Ok(());
        }

        // Filtering and weighted sketch updates use the same ordered key stream
        // as initial construction. Maintenance supplies series files exclusively.
        let opened = futures::future::try_join_all(sources.iter().map(|source| {
            let metadata = metadata.clone();
            async move {
                let mut stream = match &source.meta_ref().format {
                    FileFormat::NarthexSeriesIndex(_) => {
                        let reader = open_series(layer, cache, source, &metadata).await?;
                        if let Some(rule) = filter
                            .filter(|rule| source.meta_ref().partition_expr.as_ref() != Some(*rule))
                        {
                            reader.read_partition_keys(source.time_range(), Some(rule.clone()))
                        } else {
                            reader.read_full_keys(source.time_range())
                        }
                    }
                    FileFormat::NarthexSamples(_) => open_samples(layer, cache, source)
                        .await?
                        .read(SamplesReadRequest {
                            projection: vec![
                                metadata.time_index_column().column_schema.name.clone(),
                            ],
                            ..Default::default()
                        })?
                        .map(|block| {
                            let block = block?;
                            let rows = block.num_rows() as u64;
                            let (min, max) = time_bounds(block.column(0))?;
                            let key = block
                                .into_key()
                                .ok_or_else(|| invalid("expected a series maintenance key"))?;
                            Ok((key, rows, min, max))
                        })
                        .boxed(),
                    FileFormat::Parquet => {
                        return Err(invalid("expected Narthex series or samples"));
                    }
                };
                let head = stream.try_next().await?;
                Ok::<_, crate::error::Error>((stream, head))
            }
        }))
        .await?;
        let mut streams = Vec::with_capacity(opened.len());
        let mut heads = BinaryHeap::new();
        for (index, (stream, head)) in opened.into_iter().enumerate() {
            if let Some((key, rows, min, max)) = head {
                heads.push(Reverse((key, index, rows, min, max)));
            }
            streams.push(stream);
        }
        record("open_sources", open_sources);
        let merge_and_write = Instant::now();
        while let Some(Reverse((key, source_index, rows, min, max))) = heads.pop() {
            index.writer.append_key(key.bytes(), rows, min, max).await?;
            if scan {
                indexer.update_series(key.bytes(), rows).await?;
            }
            if filter.is_some() {
                // Series bounds are rounded out to minutes. The original file
                // range is a tighter bound at the edges.
                let range = sources[source_index].time_range();
                let lo = min.max(range.0);
                let hi = max.min(range.1);
                let bounds = retained.get_or_insert((lo, hi));
                bounds.0 = bounds.0.min(lo);
                bounds.1 = bounds.1.max(hi);
            }
            if let Some((key, rows, min, max)) = streams[source_index].try_next().await? {
                heads.push(Reverse((key, source_index, rows, min, max)));
            }
        }
        record("merge_and_write", merge_and_write);
        Ok(())
    }
    .await;
    if let Err(error) = write_result {
        return Err(abort_narthex_write(index.writer, error).await);
    }
    let finish = Instant::now();
    if filter.is_some() && retained.is_none() {
        index.writer.abort().await?;
        return Ok(None);
    }
    let file = index.finish(retained.unwrap_or(time_range)).await?;
    record("finish", finish);
    Ok(Some(file))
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
