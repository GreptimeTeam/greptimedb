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

use async_trait::async_trait;
use common_telemetry::warn;
use datatypes::arrow::array::{Array, ArrayRef, UInt32Array, UInt64Array};
#[cfg(test)]
use datatypes::arrow::array::{BinaryArray, DictionaryArray};
use datatypes::arrow::compute::{cast, max, min};
#[cfg(test)]
use datatypes::arrow::datatypes::UInt32Type;
use datatypes::arrow::datatypes::{Field, Schema};
use datatypes::arrow::record_batch::RecordBatch;
use datatypes::data_type::DataType as _;
use futures::TryStreamExt;
use object_store::{ErrorKind, ObjectStore};
use snafu::{ResultExt, ensure};
use store_api::metadata::{RegionMetadata, RegionMetadataRef};
use store_api::storage::consts::ReservedColumnId;
use store_api::storage::{FileId, SequenceNumber};

use crate::access_layer::{
    AccessLayer, EncodedSstIndexBuildParams, OperationType, SstInfoArray, SstWriteRequest,
};
use crate::cache::columnar::NarthexCache;
#[cfg(feature = "enterprise")]
use crate::cache::remote_cache::{ObjectKind, RemoteWriteContext};
#[cfg(feature = "enterprise")]
use crate::cache::remote_write::RemoteParts;
use crate::cache::write_cache::{NarthexUpload, WriteCacheRef};
use crate::error::{
    ComputeArrowSnafu, InvalidRecordBatchSnafu, InvalidRequestSnafu, NewRecordBatchSnafu, Result,
};
use crate::metrics::SERIES_INDEX_BUILD_ELAPSED;
use crate::read::FlatSource;
use crate::series_index::MetricSeriesId;
use crate::series_index::artifact_writer::PairWriteMetrics;
use crate::series_index::cache::{
    SeriesIndexCache, SeriesSelection, SeriesWriteDecision, SeriesWriteFilter, WrittenSeriesDelta,
};
use crate::series_index::columnar::reader::ColumnarReader;
use crate::series_index::columnar::writer::MergeCursor;
use crate::series_index::columnar::{ColumnarSeriesFormat, invalid, require};
use crate::series_index::format::FormatWriter;
use crate::series_index::format::{SampleSelection, SamplesBatch, SamplesReadRequest};
use crate::series_index::samples::ColumnarSamplesFormat;
use crate::series_index::samples::bulk::NarthexBulkPart;
use crate::sst::file::{
    FileFormat, FileHandle, FileMeta, FileTimeRange, NarthexFileKind, RegionFileId, RegionIndexId,
};
use crate::sst::index::build::IndexBuildInputs;
use crate::sst::index::{IndexBuildType, IndexOutput, Indexer, IndexerBuilder};
use crate::sst::location;
use crate::sst::parquet::SstInfo;
use crate::sst::parquet::flat_format::replace_sequence_column;
use crate::sst::parquet::writer::{SstWriteContext, SstWriteGuard};

/// Counts changes in a sorted key stream, including across independent Arrow dictionaries.
fn count_series(keys: &dyn Array, previous: &mut Option<MetricSeriesId>) -> Result<u64> {
    let mut count = 0;
    let ids = crate::series_index::samples::SampleIds::new(keys)?;
    let mut row = 0;
    while row < keys.len() {
        let (id, end) = ids.run(row, keys.len())?;
        if Some(id) != *previous {
            count += 1;
            *previous = Some(id);
        }
        row = end;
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

/// Builds a samples file's sidecar from the resident encoded blocks before publication.
///
/// Only the timestamp column is decoded. Each block states its own series identity, which
/// supplies the sketch target columns, so the build reads no labels and requires no series
/// index even when a concurrent write published no series rows for this batch.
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
        let timestamp = metadata.time_index_column();
        let schema = Arc::new(Schema::new(vec![Field::new(
            &timestamp.column_schema.name,
            timestamp.column_schema.data_type.as_arrow_type(),
            false,
        )]));
        let selected = part.selected(
            schema,
            SamplesReadRequest {
                selection: SampleSelection::AllIds,
                ..Default::default()
            },
        );
        for batch in selected {
            let SamplesBatch::Metric { batch, id: series } = (match batch {
                Ok(batch) => batch,
                Err(error) => {
                    indexer.abort().await;
                    return Err(error);
                }
            }) else {
                indexer.abort().await;
                return Err(invalid("expected encoded sample identities"));
            };
            let sketch = match sketch_batch(&metadata, &batch, series) {
                Ok(sketch) => sketch,
                Err(error) => {
                    indexer.abort().await;
                    return Err(error);
                }
            };
            indexer.update_flat(&sketch).await;
        }
    }
    Ok(finalize_sample_index(layer, id, &mut indexer).await)
}

/// Adds the identity columns one encoded sample block stands for to its timestamp column.
///
/// Passing the values as columns keeps the sketch on the same encoding path as a parsed
/// batch; deriving them from the block identity avoids decoding the stored labels.
fn sketch_batch(
    metadata: &RegionMetadata,
    batch: &RecordBatch,
    id: MetricSeriesId,
) -> Result<RecordBatch> {
    let rows = batch.num_rows();
    let mut fields: Vec<Field> = batch
        .schema()
        .fields()
        .iter()
        .map(|f| f.as_ref().clone())
        .collect();
    let mut columns: Vec<ArrayRef> = batch.columns().to_vec();
    for column in &metadata.column_metadatas {
        let raw: ArrayRef = if column.column_id == ReservedColumnId::table_id() {
            Arc::new(UInt32Array::from(vec![id.table_id; rows]))
        } else if column.column_id == ReservedColumnId::tsid() {
            Arc::new(UInt64Array::from(vec![id.tsid; rows]))
        } else {
            continue;
        };
        let data_type = column.column_schema.data_type.as_arrow_type();
        let array = if raw.data_type() == &data_type {
            raw
        } else {
            cast(&raw, &data_type).context(ComputeArrowSnafu)?
        };
        fields.push(Field::new(&column.column_schema.name, data_type, false));
        columns.push(array);
    }
    RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).context(NewRecordBatchSnafu)
}

/// Receives the sample batches a writer accepted, for a caller that owns the sidecar.
///
/// The writer applies its own ordering filter before this point, so an observer sees
/// exactly the rows the file stores.
#[async_trait]
pub trait SamplesRowObserver: Send {
    /// Updates state for one accepted, nonempty batch.
    async fn observe(&mut self, batch: &RecordBatch) -> Result<()>;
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
    pair_metrics: Option<Arc<PairWriteMetrics>>,
    samples_id: FileId,
    series_id: Option<FileId>,
    index_build: Option<SampleIndexBuild<'a>>,
    /// Receives every batch the writer accepts, for a caller that builds the index itself.
    ///
    /// Set it only when the caller owns the index; this module then builds no sidecar and
    /// reports no descriptors for the file.
    row_observer: Option<&'a mut dyn SamplesRowObserver>,
    op_type: OperationType,
    override_sequence: Option<SequenceNumber>,
    use_file_sequence: bool,
    context: SstWriteContext,
    cache: Option<NarthexSeriesCacheOptions>,
}

/// Cache wiring of a direct Narthex pair write.
#[derive(Clone)]
pub struct NarthexSeriesCacheOptions {
    /// Cache shared by this write path.
    pub cache: std::sync::Arc<SeriesIndexCache>,
    /// Owner key of the target region.
    pub owner: u64,
    /// Routing version of the target region.
    pub version: u64,
    /// Inclusive range of the source, when the caller already knows it.
    pub time_range: Option<FileTimeRange>,
}

impl NarthexSeriesCacheOptions {
    /// Runs the static gates and acquires the window of `range`.
    ///
    /// Returns `None` when the range spans two buckets or the path already holds as many
    /// buckets as it keeps; the caller then writes every row with its actual range.
    fn filter(
        &self,
        range: FileTimeRange,
        unit: common_time::timestamp::TimeUnit,
    ) -> Option<SeriesWriteFilter> {
        let bounds = self.cache.bucket().single_bucket(range, unit)?;
        let scope = self
            .cache
            .acquire_scope(self.owner, self.version, bounds.id)?;
        Some(SeriesWriteFilter::new(self.cache.clone(), scope, bounds))
    }

    /// Selection for a source whose range the caller already knows.
    ///
    /// Returns a disabled selection when the range cannot be cached, so the caller can pass
    /// the result unconditionally.
    pub(crate) fn selection(&self, unit: common_time::timestamp::TimeUnit) -> SeriesSelection {
        let Some(range) = self.time_range else {
            return SeriesSelection::disabled();
        };
        self.filter(range, unit)
            .map_or_else(SeriesSelection::disabled, SeriesSelection::new)
    }
}

/// Artifacts and cache rows of one streamed Narthex write.
#[derive(Default)]
pub(crate) struct NarthexSamplesOutput {
    pub(crate) samples: SstInfoArray,
    pub(crate) series: Option<FileMeta>,
    pub(crate) delta: Option<WrittenSeriesDelta>,
}

/// Artifacts and cache rows of a direct Narthex pair write.
pub struct NarthexPairWriteOutput {
    /// The sample file the caller owns.
    pub samples: SstInfo,
    /// The index that covers it, or `None` when every row was already covered.
    pub series: Option<FileMeta>,
    /// Rows to commit after the pair is published.
    pub delta: Option<WrittenSeriesDelta>,
}

/// Streams sorted samples into one multipart file using the admission sequence.
/// The caller owns the unpublished file and must publish it with a covering series index.
///
/// `region_dir` is the full region path for `metadata.region_id`, including the region
/// directory below the table directory. For offline builds, a private staging
/// store rooted at the region directory can use an empty `region_dir`. The caller
/// can discard the staging store if a later write fails. A timed-out ingest may
/// have committed, so keep the destination objects until the outcome is known.
pub async fn write_narthex_samples(
    store: &ObjectStore,
    region_dir: &str,
    metadata: RegionMetadataRef,
    source: FlatSource,
) -> Result<FileMeta> {
    let region_id = metadata.region_id;
    let target = NarthexTarget {
        store,
        region_dir,
        cache: None,
    };
    let options = SamplesWriteOptions {
        pair_metrics: None,
        samples_id: FileId::random(),
        series_id: None,
        index_build: None,
        row_observer: None,
        op_type: OperationType::Flush,
        override_sequence: None,
        use_file_sequence: true,
        context: SstWriteContext::default(),
        cache: None,
    };
    let output = write_samples_inner(target, metadata, source, options).await?;
    let mut files = output.samples;
    let Some(info) = files.pop() else {
        return InvalidRequestSnafu {
            region_id,
            reason: "empty Narthex sample file",
        }
        .fail();
    };
    Ok(FileMeta {
        region_id,
        file_id: info.file_id,
        time_range: info.time_range,
        file_size: info.file_size,
        num_rows: info.num_rows as u64,
        num_series: info.num_series,
        format: info.format,
        ..Default::default()
    })
}

/// Streaming writer for one index spanning multiple sample files.
pub struct NarthexSeriesWriter {
    inner: SeriesSstWriter,
    bounds: Option<FileTimeRange>,
}

impl NarthexSeriesWriter {
    /// Opens a new index under the destination region directory.
    ///
    /// `region_dir` is the full region path for `metadata.region_id`, including the region
    /// directory below the table directory. The staging and ownership rules of
    /// [`write_narthex_samples`] also apply to the finished index.
    pub async fn new(
        store: &ObjectStore,
        region_dir: &str,
        metadata: RegionMetadataRef,
    ) -> Result<Self> {
        let target = NarthexTarget {
            store,
            region_dir,
            cache: None,
        };
        let inner = SeriesSstWriter::new(
            target,
            FileId::random(),
            metadata,
            Default::default(),
            OperationType::Flush,
            None,
        )
        .await?;
        Ok(Self {
            inner,
            bounds: None,
        })
    }

    /// Appends each sorted sparse key once, with its total count and inclusive extrema.
    ///
    /// # Errors and cancellation
    ///
    /// An append can start flushing a block before it completes. If it returns
    /// an error or its future is cancelled, call [`Self::abort`] and rebuild the
    /// index. Do not append more keys or call [`Self::finish`] on that writer.
    pub async fn append(
        &mut self,
        key: &[u8],
        count: u64,
        first: common_time::Timestamp,
        last: common_time::Timestamp,
    ) -> Result<()> {
        self.inner
            .writer
            .append_key(key, count, first, last)
            .await?;
        let (lo, hi) = self.bounds.get_or_insert((first, last));
        *lo = (*lo).min(first);
        *hi = (*hi).max(last);
        Ok(())
    }

    /// Aborts the unfinished index and waits for cleanup of its parts.
    /// Dropping the writer without aborting only schedules best-effort cleanup.
    pub async fn abort(self) -> Result<()> {
        self.inner.writer.abort().await
    }

    /// Finalizes the multipart index. The caller owns the unpublished objects.
    ///
    /// Call this only if every [`Self::append`] completed successfully.
    pub async fn finish(self) -> Result<FileMeta> {
        let Some(bounds) = self.bounds else {
            let region_id = self.inner.file.region_id;
            self.abort().await?;
            return InvalidRequestSnafu {
                region_id,
                reason: "empty Narthex index",
            }
            .fail();
        };
        self.inner.finish(bounds).await
    }
}

/// Writes one nonempty, sorted flat source directly to the destination region directory.
/// `region_dir` is the full region path, not the table directory. On success the caller owns
/// both artifacts and must publish them together.
///
/// `use_file_sequence` must be true, otherwise the call fails before writing anything, so that
/// every row is read at the destination's admission sequence. Flush and compaction can give all
/// rows of a file its largest sequence, so rows admitted later with their own lower sequences would
/// lose to older versions.
pub async fn write_narthex_pair(
    store: &ObjectStore,
    region_dir: &str,
    metadata: RegionMetadataRef,
    source: FlatSource,
    use_file_sequence: bool,
) -> Result<(SstInfo, FileMeta)> {
    write_narthex_pair_with_observer(store, region_dir, metadata, source, use_file_sequence, None)
        .await
}

/// Writes one nonempty, sorted flat source with a caller-owned row observer.
/// `use_file_sequence` must be true, see [`write_narthex_pair`].
///
/// The enterprise bulk Remote Write frontend calls this API directly or via
/// [`write_narthex_pair`]. The frontend exports `greptime_mito_narthex_pair_stage_seconds`.
/// Ordinary engine flush and compaction use a different entry point and do not
/// contribute to this histogram.
///
/// `row_observer` receives every batch `SamplesWriter::write_with_index` accepts, so a
/// caller outside the engine can build an index over exactly the rows the file stores.
/// This helper builds no samples sidecar, so the returned samples info carries no index
/// descriptors whether or not an observer is used.
pub async fn write_narthex_pair_with_observer(
    store: &ObjectStore,
    region_dir: &str,
    metadata: RegionMetadataRef,
    source: FlatSource,
    use_file_sequence: bool,
    row_observer: Option<&mut dyn SamplesRowObserver>,
) -> Result<(SstInfo, FileMeta)> {
    let region_id = metadata.region_id;
    let output = write_narthex_pair_with_observer_and_cache(
        store,
        region_dir,
        metadata,
        source,
        use_file_sequence,
        row_observer,
        None,
    )
    .await?;
    match output.series {
        Some(index) => Ok((output.samples, index)),
        None => InvalidRequestSnafu {
            region_id,
            reason: "expected a nonempty Narthex sample/index pair",
        }
        .fail(),
    }
}

/// Writes one pair with a caller-owned row observer and the series index cache.
///
/// The observer sees every batch the writer accepts, so a caller outside the engine can describe
/// exactly the rows the file stores, including a sketch that belongs to the samples file. With
/// `cache` the series index omits every row a published index already covers, so the result may
/// carry no index at all; the caller publishes the two together and commits
/// [`NarthexPairWriteOutput::delta`] only after that edit is applied.
pub async fn write_narthex_pair_with_observer_and_cache(
    store: &ObjectStore,
    region_dir: &str,
    metadata: RegionMetadataRef,
    source: FlatSource,
    use_file_sequence: bool,
    row_observer: Option<&mut dyn SamplesRowObserver>,
    cache: Option<NarthexSeriesCacheOptions>,
) -> Result<NarthexPairWriteOutput> {
    write_narthex_pair_with_remote_cache(
        store,
        region_dir,
        metadata,
        source,
        use_file_sequence,
        row_observer,
        cache,
        #[cfg(feature = "enterprise")]
        None,
    )
    .await
}

/// Writes a sample file and the series index that covers it.
///
/// With `cache` the index omits every row that a published index already covers, so the result
/// may carry no index at all. The sample file is always returned; the caller publishes the two
/// together and commits [`NarthexPairWriteOutput::delta`] only after that edit is applied.
///
/// Dropping the result before publishing leaves the cache untouched: the delta records rows a
/// file is about to publish and is not applied on its own.
pub async fn write_narthex_pair_with_cache(
    store: &ObjectStore,
    region_dir: &str,
    metadata: RegionMetadataRef,
    source: FlatSource,
    use_file_sequence: bool,
    cache: Option<NarthexSeriesCacheOptions>,
) -> Result<NarthexPairWriteOutput> {
    write_narthex_pair_with_observer_and_cache(
        store,
        region_dir,
        metadata,
        source,
        use_file_sequence,
        None,
        cache,
    )
    .await
}

/// Like [`write_narthex_pair_with_observer_and_cache`], with optional write-through
/// of immutable parts. The caller still publishes the edit before applying the delta.
#[allow(clippy::too_many_arguments)]
pub async fn write_narthex_pair_with_remote_cache(
    store: &ObjectStore,
    region_dir: &str,
    metadata: RegionMetadataRef,
    source: FlatSource,
    use_file_sequence: bool,
    row_observer: Option<&mut dyn SamplesRowObserver>,
    cache: Option<NarthexSeriesCacheOptions>,
    #[cfg(feature = "enterprise")] remote_write: Option<Arc<RemoteWriteContext>>,
) -> Result<NarthexPairWriteOutput> {
    let region_id = metadata.region_id;
    ensure!(
        use_file_sequence,
        InvalidRequestSnafu {
            region_id,
            reason: "imported Narthex samples must use the admission sequence",
        }
    );
    let samples_id = FileId::random();
    let series_id = FileId::random();
    let target = NarthexTarget {
        store,
        region_dir,
        cache: None,
    };
    let metrics = Arc::new(PairWriteMetrics::default());
    let options = SamplesWriteOptions {
        pair_metrics: Some(metrics.clone()),
        samples_id,
        series_id: Some(series_id),
        index_build: None,
        row_observer,
        op_type: OperationType::Flush,
        override_sequence: None,
        use_file_sequence,
        context: SstWriteContext {
            #[cfg(feature = "enterprise")]
            remote_write,
            ..Default::default()
        },
        cache,
    };
    let mut pair = UnpublishedPair {
        store,
        region_dir,
        samples_id,
        series_id,
        armed: true,
    };
    let start = Instant::now();
    let result = write_samples_inner(target, metadata, source, options).await;
    metrics.observe(start.elapsed());
    let result = result.and_then(|mut output| {
        ensure!(
            output.samples.len() == 1,
            InvalidRequestSnafu {
                region_id,
                reason: "expected a nonempty Narthex sample/index pair",
            }
        );
        Ok(NarthexPairWriteOutput {
            samples: output.samples.remove(0),
            series: output.series,
            delta: output.delta,
        })
    });
    if result.is_err() {
        pair.cleanup().await;
    }
    pair.armed = false;
    result
}

/// Direct writes have no flush guard. A finished writer no longer owns its files,
/// so the pair owns both directories until it hands them to the caller.
struct UnpublishedPair<'a> {
    store: &'a ObjectStore,
    region_dir: &'a str,
    samples_id: FileId,
    series_id: FileId,
    armed: bool,
}

impl UnpublishedPair<'_> {
    fn cleanup(&self) -> impl Future<Output = ()> + Send + use<> {
        let store = self.store.clone();
        let dirs = [
            location::narthex_samples_dir(self.region_dir, self.samples_id),
            location::narthex_series_index_dir(self.region_dir, self.series_id),
        ];
        async move {
            for dir in dirs {
                if let Err(cleanup) = delete_narthex_dir(&store, &dir).await {
                    warn!(cleanup; "Failed to clean unpublished Narthex directory {dir}");
                }
            }
        }
    }
}

impl Drop for UnpublishedPair<'_> {
    fn drop(&mut self) {
        if self.armed {
            common_runtime::spawn_compact(self.cleanup());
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
    cache: Option<NarthexSeriesCacheOptions>,
) -> Result<NarthexSamplesOutput> {
    let target = NarthexTarget {
        store: layer.object_store(),
        region_dir: &layer.build_region_dir(request.metadata.region_id),
        cache: request.cache_manager.write_cache(),
    };
    let options = SamplesWriteOptions {
        pair_metrics: None,
        samples_id: FileId::random(),
        series_id: build_series.then(FileId::random),
        op_type: request.op_type,
        override_sequence: request.sequence_override(),
        row_observer: None,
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
        cache,
    };
    write_samples_inner(target, request.metadata, request.source, options).await
}

async fn write_samples_inner(
    target: NarthexTarget<'_>,
    metadata: RegionMetadataRef,
    mut source: FlatSource,
    options: SamplesWriteOptions<'_>,
) -> Result<NarthexSamplesOutput> {
    #[cfg(feature = "enterprise")]
    let bypass_cancellation = options.context.bypass_cancellation();
    let SstWriteContext {
        guard,
        cancellation,
        #[cfg(feature = "enterprise")]
        remote_write,
        #[cfg(feature = "enterprise")]
            remote_write_cancellation: _,
    } = options.context;
    if options.op_type == OperationType::Compact {
        source = crate::series_index::samples::writer::coalesce_compaction_batches(source);
    }
    let cache = options.cache;
    let mut buffered = VecDeque::new();
    let mut exhausted = false;
    let mut sampled_rows = 0usize;
    let mut sampled_series = 0u64;
    let mut sampled_id = None;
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
        sampled_series += count_series(keys.as_ref(), &mut sampled_id)?;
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
    #[cfg(feature = "enterprise")]
    if let Some(context) = &remote_write {
        writer.set_remote_write(RemoteParts::new(
            context.clone(),
            region_id,
            ObjectKind::NarthexSamples,
            bypass_cancellation.clone(),
        ));
    }
    let time_column = metadata.time_index_column().column_schema.name.clone();
    let selection = match &cache {
        Some(wiring) => {
            let unit = metadata.time_index_type().unit();
            let range = wiring.time_range.or_else(|| {
                buffered
                    .front()
                    .and_then(|batch| batch_time_range(batch, &time_column))
            });
            range
                .and_then(|range| wiring.filter(range, unit))
                .map_or_else(SeriesSelection::disabled, SeriesSelection::new)
        }
        None => SeriesSelection::disabled(),
    };
    writer.set_series_selection(selection);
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
    #[cfg(feature = "enterprise")]
    if let Some(index) = &mut index {
        index.set_remote_write(remote_write, bypass_cancellation);
    }
    if let Some(metrics) = &options.pair_metrics {
        writer.set_pair_metrics(metrics.clone());
        if let Some(index) = &mut index {
            index.writer.set_pair_metrics(metrics.clone());
        }
    }
    let (index_layer, mut sample_indexes) = match options.index_build {
        Some(SampleIndexBuild {
            layer,
            params,
            inputs,
        }) => (
            Some(layer),
            build_sample_indexer(
                layer,
                params,
                inputs,
                RegionFileId::new(region_id, id),
                options.op_type.into(),
            )
            .await,
        ),
        None => (None, Indexer::default()),
    };
    let mut row_observer = options.row_observer;
    let mut rows = 0;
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
            let batch = match options.override_sequence {
                Some(sequence) => replace_sequence_column(&batch, sequence)?,
                None => batch,
            };
            let batch = {
                let _timer = options.pair_metrics.as_ref().map(|m| m.samples());
                writer
                    .write_with_index(&batch, index.as_mut().map(|index| index.writer.as_mut()))
                    .await?
            };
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
            rows += batch.num_rows();
            sample_indexes.update_flat(&batch).await;
            if let Some(observer) = row_observer.as_deref_mut() {
                observer.observe(&batch).await?;
            }
        }
        Ok(())
    }
    .await;
    if let Err(error) = write_result {
        sample_indexes.abort().await;
        if let Some(index) = index {
            let _ = index.writer.abort().await;
        }
        return Err(abort_narthex_write(writer, error).await);
    }
    if rows == 0 {
        sample_indexes.abort().await;
        writer.abort().await?;
        return Ok(Default::default());
    }
    let series = writer.num_series();
    let index_rows = writer.index_rows();
    let selection = writer.take_selection();
    let unit = metadata.time_index_type().unit();
    let time_range = (
        common_time::Timestamp::new(lower, unit),
        common_time::Timestamp::new(upper, unit),
    );
    #[cfg(feature = "enterprise")]
    writer.set_time_end(time_range.1);
    let selection_role = selection.role();
    let pair_metrics = options.pair_metrics.as_ref();

    // Transfer each part inventory before the other close or the sidecar can suspend.
    // Once finish succeeds, dropping the writer no longer removes its write-cache entries.
    let finish_samples = async {
        let _timer = pair_metrics.map(|m| m.samples());
        let (file_size, meta) = writer.finish().await?;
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
        if let Some(guard) = &guard {
            guard.narthex_samples_written(&info);
        }
        Ok::<_, crate::error::Error>(info)
    };
    let finish_series_index = async {
        let Some(index) = index else {
            return Ok(None);
        };
        if index_rows == 0 {
            // Every row is already covered by a published index.
            if let Err(err) = index.writer.abort().await {
                warn!(err; "Failed to abort empty Narthex series writer");
            }
            return Ok(None);
        }
        // A covering row stands for the whole bucket, so the file has to span it too.
        let range = if selection.covers_bucket() {
            selection
                .bounds()
                .map_or(time_range, |bounds| bounds.union(time_range))
        } else {
            time_range
        };
        let _timer = pair_metrics.map(|m| m.series());
        let file = index.finish(range).await?;
        if let Some(guard) = &guard {
            guard.narthex_series_index_written(&file);
        }
        Ok(Some(file))
    };
    let (mut info, series_index) = match futures::join!(finish_samples, finish_series_index) {
        (Ok(info), Ok(index)) => (info, index),
        (Err(error), _) | (_, Err(error)) => {
            sample_indexes.abort().await;
            return Err(error);
        }
    };
    let delta = series_index.as_ref().and_then(|_| selection.into_delta());
    // The samples file owns its sidecar, so the descriptors are published with the data and no
    // longer depend on the series writer that may accompany this write.
    if let Some(layer) = index_layer {
        info.index_metadata =
            finalize_sample_index(layer, RegionFileId::new(region_id, id), &mut sample_indexes)
                .await;
    }
    // One terminal action per index file: written, or omitted because a published row covers it.
    // A file the cache could not admit at all counts as bypassed.
    if let Some(role) = cache.as_ref().map(|wiring| wiring.cache.role()) {
        crate::metrics::NARTHEX_SERIES_CACHE_FILES_TOTAL
            .with_label_values(&[
                role,
                match (selection_role, series_index.is_some()) {
                    (None, _) => "bypass",
                    (Some(_), true) => "written",
                    (Some(_), false) => "skipped",
                },
            ])
            .inc();
    }
    Ok(NarthexSamplesOutput {
        samples: smallvec::smallvec![info],
        series: series_index,
        delta,
    })
}

/// Inclusive timestamp range of one input batch.
fn batch_time_range(batch: &RecordBatch, column: &str) -> Option<FileTimeRange> {
    let (values, unit) =
        crate::series_index::columnar::writer::timestamp_values(batch.column_by_name(column)?)
            .ok()?;
    let mut values = values.values().iter();
    let first = *values.next()?;
    let (lower, upper) = values.fold((first, first), |(lower, upper), &value| {
        (lower.min(value), upper.max(value))
    });
    Some((
        common_time::Timestamp::new(lower, unit),
        common_time::Timestamp::new(upper, unit),
    ))
}

/// Open an index and adapt its tags to the region's current schema.
pub(crate) async fn open_series(
    layer: &AccessLayer,
    cache: Option<&NarthexCache>,
    source: &FileHandle,
    metadata: &RegionMetadata,
) -> Result<ColumnarReader> {
    let mut reader = ColumnarReader::open_cached(
        layer.object_store().clone(),
        source.clone(),
        &layer.build_region_dir(source.region_id()),
        cache.cloned(),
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

    #[cfg(feature = "enterprise")]
    fn set_remote_write(
        &mut self,
        context: Option<Arc<RemoteWriteContext>>,
        cancellation: Option<tokio_util::sync::CancellationToken>,
    ) {
        if let Some(context) = context {
            self.writer.set_remote_write(RemoteParts::new(
                context,
                self.file.region_id,
                ObjectKind::NarthexSeriesIndex,
                cancellation,
            ));
        }
    }

    async fn finish(mut self, time_range: FileTimeRange) -> Result<FileMeta> {
        self.file.time_range = time_range;
        #[cfg(feature = "enterprise")]
        self.writer.set_time_end(time_range.1);
        let output = self.writer.finish().await?;
        self.file.file_size = output.file_size;
        // Each index row represents one distinct series, regardless of its sample count.
        self.file.num_rows = output.num_series;
        self.file.num_series = output.num_series;
        self.file.format = FileFormat::NarthexSeriesIndex(Box::new(output.meta));
        Ok(self.file)
    }
}

/// Artifacts and cache rows of a direct flush from encoded bulk blocks.
pub(crate) struct NarthexBulkOutput {
    pub(crate) series: Option<FileMeta>,
    pub(crate) delta: Option<WrittenSeriesDelta>,
}

/// Writes the series index for a direct flush from the encoded sample blocks.
///
/// The encoded blocks stay intact for memtable queries and retries; the filter only decides
/// which rows reach the new index. A block whose rows are all skipped is not copied, and the
/// file is omitted when nothing has to be written.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn write_bulk_series(
    layer: &AccessLayer,
    cache: Option<&WriteCacheRef>,
    metadata: store_api::metadata::RegionMetadataRef,
    part: &crate::series_index::samples::bulk::NarthexBulkPart,
    time_range: FileTimeRange,
    guard: &dyn SstWriteGuard,
    mut selection: SeriesSelection,
    #[cfg(feature = "enterprise")] remote_write: Option<Arc<RemoteWriteContext>>,
    #[cfg(feature = "enterprise")] cancellation: Option<tokio_util::sync::CancellationToken>,
) -> Result<NarthexBulkOutput> {
    let series = part.series();
    if selection.bounds().is_none() {
        // Nothing decides anything, so the compressed blocks are written as they are. This is the
        // default path while the cache is disabled.
        return write_bulk_series_blocks(
            layer,
            cache,
            metadata,
            part,
            time_range,
            guard,
            #[cfg(feature = "enterprise")]
            remote_write,
            #[cfg(feature = "enterprise")]
            cancellation,
        )
        .await;
    }
    let mut decisions = Vec::with_capacity(series.block_count());
    let (mut any_tight, mut any_cover) = (false, false);
    let mut all_tight = true;
    let mut all_cover = true;
    for block in 0..series.block_count() {
        let rows = series.block_rows(block)?;
        let mut decided = Vec::with_capacity(rows.len());
        let (mut tight, mut cover, mut skip) = (0usize, 0usize, 0usize);
        for row in &rows {
            let id = MetricSeriesId {
                table_id: row.table_id,
                tsid: row.tsid,
            };
            // The block stores bounds already rounded outward, so a row in the last
            // index granularity of the bucket reports the bucket end itself.
            let decision = selection.decide_rounded(id, (row.min, row.max));
            match decision {
                SeriesWriteDecision::WriteTight => tight += 1,
                SeriesWriteDecision::WriteCover => cover += 1,
                SeriesWriteDecision::Skip => skip += 1,
            }
            decided.push(decision);
        }
        all_tight &= skip == 0 && cover == 0;
        all_cover &= skip == 0 && tight == 0;
        any_tight |= tight > 0;
        any_cover |= cover > 0;
        decisions.push(decided);
    }
    let role = selection.role();
    if !(any_tight || any_cover) {
        // Every row is already covered by a published index.
        if let Some(role) = role {
            crate::metrics::NARTHEX_SERIES_CACHE_FILES_TOTAL
                .with_label_values(&[role, "skipped"])
                .inc();
        }
        return Ok(NarthexBulkOutput {
            series: None,
            delta: None,
        });
    }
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
    // Every write decision is made, so the final file range is known before the
    // index opens a write stream: a stream that could not publish would only
    // reserve staging slots. `finish` still checks the range as a backstop.
    let range = if selection.covers_bucket() {
        selection
            .bounds()
            .map_or(time_range, |bounds| bounds.union(time_range))
    } else {
        time_range
    };
    #[cfg(feature = "enterprise")]
    index.set_remote_write(
        remote_write.filter(|ctx| ctx.matches_window(range.1)),
        cancellation,
    );
    let written = if all_tight {
        index.writer.append_blocks(series).await
    } else if all_cover {
        match selection.bounds() {
            Some(bounds) => index.writer.append_covered_blocks(series, bounds).await,
            None => index.writer.append_blocks(series).await,
        }
    } else {
        rebuild_bulk_series(&mut index.writer, series, &decisions, selection.bounds()).await
    };
    if let Err(error) = written {
        return Err(abort_narthex_write(index.writer, error).await);
    }
    let series_index = index.finish(range).await?;
    if let Some(role) = role {
        crate::metrics::NARTHEX_SERIES_CACHE_FILES_TOTAL
            .with_label_values(&[role, "written"])
            .inc();
    }
    Ok(NarthexBulkOutput {
        series: Some(series_index),
        delta: selection.into_delta(),
    })
}

/// Writes every block of `part` unchanged, without deciding anything per row.
#[allow(clippy::too_many_arguments)]
async fn write_bulk_series_blocks(
    layer: &AccessLayer,
    cache: Option<&WriteCacheRef>,
    metadata: store_api::metadata::RegionMetadataRef,
    part: &NarthexBulkPart,
    time_range: FileTimeRange,
    guard: &dyn SstWriteGuard,
    #[cfg(feature = "enterprise")] remote_write: Option<Arc<RemoteWriteContext>>,
    #[cfg(feature = "enterprise")] cancellation: Option<tokio_util::sync::CancellationToken>,
) -> Result<NarthexBulkOutput> {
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
    #[cfg(feature = "enterprise")]
    index.set_remote_write(
        remote_write.filter(|ctx| ctx.matches_window(time_range.1)),
        cancellation,
    );
    if let Err(error) = index.writer.append_blocks(part.series()).await {
        return Err(abort_narthex_write(index.writer, error).await);
    }
    let series_index = index.finish(time_range).await?;
    Ok(NarthexBulkOutput {
        series: Some(series_index),
        delta: None,
    })
}

/// Rewrites the kept rows of every block through the sparse-key path.
///
/// A block keeps its order, so the destination still receives series IDs in ascending order.
/// Rows that are skipped or that need their labels are rare in steady state: they appear only
/// when a bucket gains new series.
async fn rebuild_bulk_series(
    writer: &mut crate::series_index::columnar::writer::ColumnarWriter,
    series: &crate::series_index::columnar::writer::EncodedSeries,
    decisions: &[Vec<SeriesWriteDecision>],
    bounds: Option<crate::series_index::coverage::BucketBounds>,
) -> Result<()> {
    for (block, decided) in decisions.iter().enumerate() {
        if decided
            .iter()
            .all(|decision| *decision == SeriesWriteDecision::Skip)
        {
            continue;
        }
        let decoded = series.block(block)?;
        for (row, decision) in decided.iter().enumerate() {
            let (lower, upper) = match decision {
                SeriesWriteDecision::Skip => continue,
                SeriesWriteDecision::WriteTight => decoded.time_range(row),
                SeriesWriteDecision::WriteCover => match bounds {
                    Some(bounds) => (bounds.start, bounds.end_inclusive),
                    None => decoded.time_range(row),
                },
            };
            let key = decoded.sparse_key(row)?;
            writer
                .append_key(&key, decoded.counts[row], lower, upper)
                .await?;
        }
    }
    Ok(())
}

/// Merge existing series indexes without secondary indexes.
#[cfg(test)]
pub(crate) async fn write_series(
    layer: &AccessLayer,
    cache: Option<&NarthexCache>,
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
        #[cfg(feature = "enterprise")]
        None,
        #[cfg(feature = "enterprise")]
        None,
    )
    .await?
    .ok_or_else(|| invalid("empty series output"))
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn merge_series(
    layer: &AccessLayer,
    cache: Option<&NarthexCache>,
    metadata: store_api::metadata::RegionMetadataRef,
    sources: &[FileHandle],
    id: FileId,
    scope: Option<&crate::sst::file::PartitionExprRef>,
    #[cfg(feature = "enterprise")] remote_write: Option<Arc<RemoteWriteContext>>,
    #[cfg(feature = "enterprise")] cancellation: Option<tokio_util::sync::CancellationToken>,
) -> Result<Option<FileMeta>> {
    require(!sources.is_empty(), "narthex series index requires inputs")?;
    require(
        sources
            .iter()
            .all(|file| matches!(file.meta_ref().format, FileFormat::NarthexSeriesIndex(_))),
        "expected Narthex series indexes",
    )?;
    let time_range = sources
        .iter()
        .map(FileHandle::time_range)
        .reduce(|left, right| (left.0.min(right.0), left.1.max(right.1)))
        .ok_or_else(|| invalid("empty narthex index source set"))?;
    let mut index = SeriesSstWriter::new(
        NarthexTarget {
            store: layer.object_store(),
            region_dir: &layer.build_region_dir(metadata.region_id),
            cache: cache.and_then(NarthexCache::write_cache),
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
            .with_label_values(&["merge", stage])
            .observe(started.elapsed().as_secs_f64());
    };
    let filter = scope.filter(|rule| {
        sources
            .iter()
            .any(|file| file.meta_ref().partition_expr.as_ref() != Some(*rule))
    });
    // A re-partitioned merge may discard the newest row. Only unfiltered
    // merges can use the input union for early admission.
    #[cfg(feature = "enterprise")]
    index.set_remote_write(
        remote_write.filter(|ctx| filter.is_some() || ctx.matches_window(time_range.1)),
        cancellation,
    );
    let mut retained: Option<FileTimeRange> = None;
    let write_result: Result<()> = async {
        let open_sources = Instant::now();
        if filter.is_none() {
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

        // Rescoping consumes ordered index rows.
        let opened = futures::future::try_join_all(sources.iter().map(|source| {
            let metadata = metadata.clone();
            async move {
                let reader = open_series(layer, cache, source, &metadata).await?;
                let mut stream = if let Some(rule) =
                    filter.filter(|rule| source.meta_ref().partition_expr.as_ref() != Some(*rule))
                {
                    reader.read_partition_keys(source.time_range(), Some(rule.clone()))
                } else {
                    reader.read_full_keys(source.time_range())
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

/// Finalizes a sidecar and removes an artifact that carries no descriptors.
///
/// A degraded build can finish with no entries while still writing a Puffin footer, and
/// a failed close leaves an object behind while reporting no size. Publishing
/// descriptors for either output would advertise statistics that do not exist, so the
/// artifact is removed and the caller receives an empty output.
pub(crate) async fn finalize_sample_index(
    layer: &AccessLayer,
    target_file_id: RegionFileId,
    indexer: &mut Indexer,
) -> IndexOutput {
    let output = indexer.finish().await;
    if output.entries.is_empty() && (output.puffin_created || output.file_size > 0) {
        let region_id = target_file_id.region_id();
        let index_id = RegionIndexId::new(target_file_id, output.version);
        if let Err(error) = layer.delete_index(index_id).await {
            warn!(
                error;
                "Failed to delete empty index sidecar for region {region_id}, file_id {}",
                target_file_id.file_id()
            );
        }
        return IndexOutput::default();
    }
    output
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

/// Streams sparse keys from a single immutable series index in metric ID order.
/// The caller keeps the parts alive and supplies the creating region's directory.
/// Apply the target region's tag partition when reading shared files.
pub async fn read_narthex_keys(
    store: ObjectStore,
    region_dir: &str,
    file: FileMeta,
    metadata: RegionMetadataRef,
    partition: Option<crate::sst::file::PartitionExprRef>,
) -> Result<futures::stream::BoxStream<'static, Result<Vec<u8>>>> {
    let keys = read_narthex_keys_with_bounds(store, region_dir, file, metadata, partition).await?;
    Ok(Box::pin(keys.map_ok(|(key, _)| key)))
}

/// Like [`read_narthex_keys`], with inclusive time bounds for each series.
/// Bounds are rounded outwards and fall back to the file range for older indexes.
pub async fn read_narthex_keys_with_bounds(
    store: ObjectStore,
    region_dir: &str,
    file: FileMeta,
    metadata: RegionMetadataRef,
    partition: Option<crate::sst::file::PartitionExprRef>,
) -> Result<futures::stream::BoxStream<'static, Result<(Vec<u8>, crate::sst::file::FileTimeRange)>>>
{
    let bounds = file.time_range;
    let handle = FileHandle::new(file, Arc::new(crate::sst::file_purger::NoopFilePurger));
    let mut reader = ColumnarReader::open_cached(store, handle, region_dir, None).await?;
    reader.adapt_tags(&metadata)?;
    Ok(Box::pin(
        reader
            .read_partition_keys(bounds, partition)
            .map_ok(|(key, _, min, max)| (key.bytes().to_vec(), (min, max))),
    ))
}

/// Reads raw rows for strictly increasing IDs from one immutable samples file.
/// This applies no cross-file visibility or deduplication. The caller pins the
/// parts and supplies the creating region's directory and half-open time range.
pub async fn read_narthex_samples(
    store: ObjectStore,
    region_dir: &str,
    file: FileMeta,
    ids: Arc<[MetricSeriesId]>,
    range: std::ops::Range<i64>,
    projection: Vec<String>,
) -> Result<futures::stream::BoxStream<'static, Result<(MetricSeriesId, RecordBatch)>>> {
    use crate::series_index::format::SamplesFormatReader;
    use crate::series_index::samples::reader::SamplesReader;
    require(
        !ids.is_empty() && ids.windows(2).all(|p| p[0] < p[1]),
        "expected sorted distinct IDs",
    )?;
    require(range.start < range.end, "expected nonempty time range")?;
    let handle = FileHandle::new(file, Arc::new(crate::sst::file_purger::NoopFilePurger));
    let reader = SamplesReader::open_cached(store, handle, region_dir, None).await?;
    let rows = reader.read(SamplesReadRequest {
        selection: SampleSelection::SelectedIds(ids),
        start: Some(range.start),
        end: Some(range.end),
        projection,
        ..Default::default()
    })?;
    Ok(Box::pin(rows.and_then(|batch| async move {
        match batch {
            SamplesBatch::Metric { id, batch } => Ok((id, batch)),
            _ => Err(invalid("expected metric sample batch")),
        }
    })))
}

#[cfg(test)]
mod key_count_tests {
    use datatypes::arrow::array::UInt32Array;

    use super::*;

    #[tokio::test]
    async fn selected_sample_reader_rejects_invalid_requests_before_io() {
        let store = ObjectStore::new(object_store::services::Memory::default()).unwrap();
        let id = MetricSeriesId {
            table_id: 7,
            tsid: 1,
        };
        for (ids, range, reason) in [
            (vec![], 0..1, "sorted distinct IDs"),
            (vec![id, id], 0..1, "sorted distinct IDs"),
            (vec![id], 1..1, "nonempty time range"),
        ] {
            let result = read_narthex_samples(
                store.clone(),
                "test/",
                FileMeta::default(),
                ids.into(),
                range,
                vec![],
            )
            .await;
            assert!(result.err().unwrap().to_string().contains(reason));
        }
    }

    #[test]
    fn counts_runs_across_dictionary_changes() {
        let key = |tsid| {
            let mut bytes = Vec::new();
            mito_codec::row_converter::SparsePrimaryKeyCodec::schemaless()
                .encode_internal(7, tsid, &mut bytes)
                .unwrap();
            bytes
        };
        let (a, b, c) = (key(1), key(2), key(3));
        let first = DictionaryArray::<UInt32Type>::new(
            UInt32Array::from(vec![0, 0, 1, 2, 2]),
            Arc::new(BinaryArray::from_vec(vec![a.as_slice(), &a, &b])),
        );
        let second = DictionaryArray::<UInt32Type>::new(
            UInt32Array::from(vec![0, 0, 1]),
            Arc::new(BinaryArray::from_vec(vec![b.as_slice(), &c])),
        );
        let mut previous = None;
        assert_eq!(count_series(&first, &mut previous).unwrap(), 2);
        assert_eq!(count_series(&second, &mut previous).unwrap(), 1);
        assert_eq!(previous.unwrap().tsid, 3);
    }
}

#[cfg(test)]
mod sidecar_tests {
    use std::collections::HashMap;
    use std::sync::Arc;

    use async_trait::async_trait;
    use common_error::ext::BoxedError;
    use datatypes::arrow::record_batch::RecordBatch;
    use futures::io::Cursor;
    use object_store::ObjectStore;
    use object_store::services::Memory;
    use puffin::puffin_manager::{PuffinWriter, PutOptions};
    use store_api::region_request::PathType;

    use super::*;
    use crate::access_layer::AccessLayer;
    use crate::config::MitoConfig;
    use crate::read::Batch;
    use crate::sst::file::{RegionFileId, RegionIndexId};
    use crate::sst::index::handler::{
        BuildContext, IndexCreator, IndexKindHandler, IndexKindProvider, PlanContext, PlanEntry,
        PlannedIndex,
    };
    use crate::sst::index::kind::{ExtensionIndexKind, IndexKind};
    use crate::sst::index::registry::IndexRegistry;
    use crate::sst::index::{CompletedEntry, IndexBuildType};
    use crate::sst::location;
    use crate::test_util::TestEnv;

    #[derive(Debug)]
    struct EmptySidecarProvider;

    #[derive(Debug)]
    struct EmptySidecarHandler;

    #[derive(Debug)]
    struct EmptySidecarPlan {
        entries: [PlanEntry; 1],
        kinds: [IndexKind; 1],
    }

    #[derive(Debug)]
    struct EmptySidecarCreator;

    impl IndexKindProvider for EmptySidecarProvider {
        fn handlers(&self) -> Vec<Arc<dyn IndexKindHandler>> {
            vec![Arc::new(EmptySidecarHandler)]
        }
    }

    impl IndexKindHandler for EmptySidecarHandler {
        fn kinds(&self) -> &[IndexKind] {
            &[IndexKind::Extension(ExtensionIndexKind::Hll)]
        }

        fn validate(&self, _context: &PlanContext<'_>) -> Result<(), BoxedError> {
            Ok(())
        }

        fn plan(
            &self,
            _context: &PlanContext<'_>,
        ) -> Result<Option<Arc<dyn PlannedIndex>>, BoxedError> {
            Ok(Some(Arc::new(EmptySidecarPlan {
                entries: [PlanEntry {
                    column_id: 0,
                    kind: IndexKind::Extension(ExtensionIndexKind::Hll),
                    format_version: 1,
                }],
                kinds: [IndexKind::Extension(ExtensionIndexKind::Hll)],
            })))
        }
    }

    #[async_trait]
    impl PlannedIndex for EmptySidecarPlan {
        fn kinds(&self) -> &[IndexKind] {
            &self.kinds
        }

        fn entries(&self) -> &[PlanEntry] {
            &self.entries
        }

        async fn build(
            &self,
            _context: &BuildContext<'_>,
        ) -> Result<Option<Box<dyn IndexCreator>>, BoxedError> {
            Ok(Some(Box::new(EmptySidecarCreator)))
        }

        fn is_current(&self, _file: &FileMeta, _context: &PlanContext<'_>) -> bool {
            false
        }
    }

    #[async_trait]
    impl IndexCreator for EmptySidecarCreator {
        async fn update(&mut self, _batch: &mut Batch) -> Result<(), BoxedError> {
            Ok(())
        }

        async fn update_flat(&mut self, _batch: &RecordBatch) -> Result<(), BoxedError> {
            Ok(())
        }

        async fn finish(
            &mut self,
            writer: &mut crate::sst::index::puffin_manager::SstPuffinWriter,
        ) -> Result<Vec<CompletedEntry>, BoxedError> {
            // Finalizing a writer with no entries leaves a non-empty Puffin file.
            writer
                .put_blob(
                    "empty",
                    Cursor::new(vec![1u8]),
                    PutOptions::default(),
                    HashMap::new(),
                )
                .await
                .map_err(BoxedError::new)?;
            Ok(Vec::new())
        }

        async fn abort(&mut self) -> Result<(), BoxedError> {
            Ok(())
        }

        fn memory_usage(&self) -> usize {
            0
        }

        fn requires_row_scan(&self) -> bool {
            false
        }
    }

    /// Records the order of the writer's cleanup registration and the sidecar finish.
    #[derive(Debug, Default)]
    struct OrderGuard {
        events: Arc<std::sync::Mutex<Vec<&'static str>>>,
    }

    #[async_trait]
    impl SstWriteGuard for OrderGuard {
        async fn before_create(&self, _file_id: RegionFileId) -> Result<()> {
            self.events.lock().unwrap().push("before_create");
            Ok(())
        }

        async fn before_create_narthex(
            &self,
            _file_id: RegionFileId,
            _kind: NarthexFileKind,
        ) -> Result<()> {
            self.events.lock().unwrap().push("before_create_narthex");
            Ok(())
        }

        fn narthex_samples_written(&self, _info: &SstInfo) {
            self.events.lock().unwrap().push("parts");
        }
    }

    /// Sketch target of the ordering provider: the `__table_id` identity column.
    const ORDER_TARGET: store_api::storage::ColumnId =
        store_api::storage::consts::ReservedColumnId::table_id();

    #[derive(Debug, Clone, Default)]
    struct OrderProvider {
        events: Arc<std::sync::Mutex<Vec<&'static str>>>,
    }

    #[derive(Debug)]
    struct OrderPlan {
        events: Arc<std::sync::Mutex<Vec<&'static str>>>,
    }

    #[derive(Debug)]
    struct OrderCreator {
        events: Arc<std::sync::Mutex<Vec<&'static str>>>,
    }

    impl IndexKindProvider for OrderProvider {
        fn handlers(&self) -> Vec<Arc<dyn IndexKindHandler>> {
            vec![Arc::new(self.clone())]
        }
    }

    impl IndexKindHandler for OrderProvider {
        fn kinds(&self) -> &[IndexKind] {
            &[IndexKind::Extension(ExtensionIndexKind::Hll)]
        }

        fn validate(&self, _context: &PlanContext<'_>) -> Result<(), BoxedError> {
            Ok(())
        }

        fn plan(
            &self,
            _context: &PlanContext<'_>,
        ) -> Result<Option<Arc<dyn PlannedIndex>>, BoxedError> {
            Ok(Some(Arc::new(OrderPlan {
                events: Arc::clone(&self.events),
            })))
        }
    }

    #[async_trait]
    impl PlannedIndex for OrderPlan {
        fn kinds(&self) -> &[IndexKind] {
            &[IndexKind::Extension(ExtensionIndexKind::Hll)]
        }

        fn entries(&self) -> &[PlanEntry] {
            &[PlanEntry {
                column_id: ORDER_TARGET,
                kind: IndexKind::Extension(ExtensionIndexKind::Hll),
                format_version: 1,
            }]
        }

        async fn build(
            &self,
            _context: &BuildContext<'_>,
        ) -> Result<Option<Box<dyn IndexCreator>>, BoxedError> {
            Ok(Some(Box::new(OrderCreator {
                events: Arc::clone(&self.events),
            })))
        }

        fn is_current(&self, _file: &FileMeta, _context: &PlanContext<'_>) -> bool {
            false
        }
    }

    #[async_trait]
    impl IndexCreator for OrderCreator {
        async fn update(&mut self, _batch: &mut Batch) -> Result<(), BoxedError> {
            Ok(())
        }

        async fn update_flat(&mut self, _batch: &RecordBatch) -> Result<(), BoxedError> {
            Ok(())
        }

        async fn finish(
            &mut self,
            writer: &mut crate::sst::index::puffin_manager::SstPuffinWriter,
        ) -> Result<Vec<CompletedEntry>, BoxedError> {
            self.events.lock().unwrap().push("finish");
            writer
                .put_blob(
                    "order",
                    Cursor::new(vec![1u8]),
                    PutOptions::default(),
                    HashMap::new(),
                )
                .await
                .map_err(BoxedError::new)?;
            Ok(vec![CompletedEntry {
                fulltext_positions: false,
                target: index::target::IndexTarget::ColumnId(ORDER_TARGET),
                kind: IndexKind::Extension(ExtensionIndexKind::Hll),
                format_version: 1,
            }])
        }

        async fn abort(&mut self) -> Result<(), BoxedError> {
            Ok(())
        }

        fn memory_usage(&self) -> usize {
            0
        }

        fn requires_row_scan(&self) -> bool {
            true
        }
    }

    /// A Narthex-valid schema: one nullable Float64 field and a sparse identity.
    fn sparse_sample_metadata() -> Arc<RegionMetadata> {
        let mut metadata = crate::test_util::sst_util::sst_region_metadata_with_encoding(
            store_api::codec::PrimaryKeyEncoding::Sparse,
        );
        let field = metadata
            .column_metadatas
            .iter_mut()
            .find(|column| column.column_schema.name == "field_0")
            .unwrap();
        field.column_schema.data_type = datatypes::prelude::ConcreteDataType::float64_datatype();
        Arc::new(metadata)
    }

    fn sparse_sample_batch(table_id: u32, tsid: u64, times: &[i64]) -> RecordBatch {
        use datatypes::arrow::array::{
            ArrayRef, BinaryArray, DictionaryArray, Float64Array, StringArray,
            TimestampMillisecondArray, UInt8Array, UInt32Array, UInt64Array,
        };
        use datatypes::arrow::datatypes::UInt32Type;
        use store_api::storage::consts::{
            OP_TYPE_COLUMN_NAME, PRIMARY_KEY_COLUMN_NAME, SEQUENCE_COLUMN_NAME,
        };

        let mut key = Vec::new();
        mito_codec::row_converter::SparsePrimaryKeyCodec::schemaless()
            .encode_internal(table_id, tsid, &mut key)
            .unwrap();
        let rows = times.len();
        let keys = DictionaryArray::<UInt32Type>::new(
            UInt32Array::from(vec![0u32; rows]),
            Arc::new(BinaryArray::from_iter_values([key])),
        );
        RecordBatch::try_from_iter([
            (PRIMARY_KEY_COLUMN_NAME, Arc::new(keys) as ArrayRef),
            (
                SEQUENCE_COLUMN_NAME,
                Arc::new(UInt64Array::from(vec![0u64; rows])) as ArrayRef,
            ),
            (
                OP_TYPE_COLUMN_NAME,
                Arc::new(UInt8Array::from(vec![0u8; rows])) as ArrayRef,
            ),
            (
                "tag_0",
                Arc::new(StringArray::from(vec![Some("a"); rows])) as ArrayRef,
            ),
            (
                "tag_1",
                Arc::new(StringArray::from(vec![Some("b"); rows])) as ArrayRef,
            ),
            (
                "field_0",
                Arc::new(Float64Array::from(vec![1.0f64; rows])) as ArrayRef,
            ),
            (
                "ts",
                Arc::new(TimestampMillisecondArray::from(times.to_vec())) as ArrayRef,
            ),
        ])
        .unwrap()
    }

    #[rstest::rstest]
    #[case::samples_fail(".samples")]
    #[case::series_fail(".series")]
    #[tokio::test]
    async fn flush_removes_cached_parts_when_peer_upload_fails(#[case] failed: &'static str) {
        use common_base::readable_size::ReadableSize;
        use object_store::layers::mock::MockLayerBuilder;

        use crate::cache::CacheManager;
        use crate::cache::file_cache::{FileType, IndexKey};
        use crate::sst::file::UncommittedSsts;
        use crate::test_util::FailedWriter;

        let env = TestEnv::new().await;
        let fault = MockLayerBuilder::default()
            .writer_factory(Arc::new(move |path, _, inner| {
                if path.ends_with(failed) {
                    Box::new(FailedWriter(ErrorKind::Unexpected))
                } else {
                    inner
                }
            }))
            .build()
            .unwrap();
        let store = ObjectStore::new(Memory::default()).unwrap().layer(fault);
        let layer = Arc::new(AccessLayer::new(
            "test/",
            PathType::Bare,
            store.clone(),
            env.get_puffin_manager(),
            env.get_intermediate_manager(),
        ));
        let local = env.data_home().join("write-cache");
        let cache = env
            .create_write_cache_from_path(local.to_str().unwrap(), ReadableSize::mb(8))
            .await;
        let manager = CacheManager::builder()
            .write_cache(Some(cache.clone()))
            .build();
        let metadata = sparse_sample_metadata();
        let region_id = metadata.region_id;
        let dir = layer.build_region_dir(region_id);
        let guard = Arc::new(UncommittedSsts::new(
            region_id,
            layer,
            Some(Arc::new(manager)),
        ));
        let samples = FileId::random();
        let series = FileId::random();
        let batch = sparse_sample_batch(42, 7, &[1000, 2000]);
        let source = FlatSource::new_iter(batch.schema(), Box::new(std::iter::once(Ok(batch))));
        let result = write_samples_inner(
            NarthexTarget {
                store: &store,
                region_dir: &dir,
                cache: Some(&cache),
            },
            metadata,
            source,
            SamplesWriteOptions {
                pair_metrics: None,
                samples_id: samples,
                series_id: Some(series),
                index_build: None,
                row_observer: None,
                op_type: OperationType::Flush,
                override_sequence: None,
                use_file_sequence: false,
                context: SstWriteContext {
                    guard: Some(guard.clone()),
                    ..Default::default()
                },
                cache: None,
            },
        )
        .await;
        assert!(matches!(result, Err(crate::error::Error::Upload { .. })));

        // The successful writer has committed its cache entry. Only the flush guard owns it now.
        let disk = cache.file_cache();
        let sample_key = IndexKey::new(region_id, samples, FileType::Samples(0));
        let series_key = IndexKey::new(region_id, series, FileType::Series(0));
        assert!(disk.contains_key(if failed == ".samples" {
            &series_key
        } else {
            &sample_key
        }));
        guard.cleanup_for_test().await.unwrap();
        for key in [sample_key, series_key] {
            assert!(!disk.contains_key(&key));
            assert!(
                !disk
                    .local_store()
                    .exists(&disk.cache_file_path(key))
                    .await
                    .unwrap()
            );
        }
        let objects = store.list_with(&dir).recursive(true).await.unwrap();
        assert!(
            objects.iter().all(|entry| entry.metadata().is_dir()),
            "{objects:?}"
        );
    }

    /// An abort during sidecar finalization must still find the samples write-cache
    /// entries, so the parts are registered before the sidecar is finalized.
    #[tokio::test]
    async fn samples_parts_are_registered_before_the_sidecar_finishes() {
        let env = TestEnv::new().await;
        let layer = AccessLayer::new(
            "test/",
            PathType::Bare,
            ObjectStore::new(Memory::default()).unwrap(),
            env.get_puffin_manager(),
            env.get_intermediate_manager(),
        );
        let metadata = sparse_sample_metadata();
        let events = Arc::new(std::sync::Mutex::new(Vec::new()));
        let registry = IndexRegistry::from_config(
            &MitoConfig::default(),
            Some(Arc::new(OrderProvider {
                events: Arc::clone(&events),
            })),
        )
        .unwrap();
        let plan = registry.plan_narthex_sample_indexes(
            &metadata,
            &crate::region::options::IndexOptions::default(),
            IndexBuildType::Flush,
        );
        assert!(!plan.is_empty());
        let batch = sparse_sample_batch(42, 7, &[1000, 2000]);
        let source = FlatSource::new_iter(batch.schema(), Box::new(std::iter::once(Ok(batch))));
        let region_id = metadata.region_id;
        let result = write_samples_inner(
            NarthexTarget {
                store: layer.object_store(),
                region_dir: &layer.build_region_dir(region_id),
                cache: None,
            },
            metadata,
            source,
            SamplesWriteOptions {
                pair_metrics: None,
                samples_id: store_api::storage::FileId::random(),
                series_id: None,
                index_build: Some(SampleIndexBuild {
                    layer: &layer,
                    params: EncodedSstIndexBuildParams {
                        metadata: sparse_sample_metadata(),
                        index_options: Default::default(),
                        inverted_index_config: Default::default(),
                        fulltext_index_config: Default::default(),
                        bloom_filter_index_config: Default::default(),
                    },
                    inputs: IndexBuildInputs {
                        plan: Arc::new(plan),
                        inputs: Arc::from([]),
                        input_puffin_manager: layer.build_puffin_manager(),
                        can_merge_inputs: false,
                        memory_limit: None,
                        output_rows: None,
                    },
                }),
                row_observer: None,
                op_type: OperationType::Flush,
                override_sequence: None,
                use_file_sequence: true,
                context: SstWriteContext {
                    guard: Some(Arc::new(OrderGuard {
                        events: Arc::clone(&events),
                    })),
                    ..Default::default()
                },
                cache: None,
            },
        )
        .await
        .unwrap();
        assert_eq!(result.samples[0].index_metadata.entries.len(), 1);
        let events = events.lock().unwrap().clone();
        let parts = events
            .iter()
            .position(|event| *event == "parts")
            .expect("the guard recorded the samples parts");
        let finish = events
            .iter()
            .position(|event| *event == "finish")
            .expect("the sidecar creator finished");
        assert!(
            parts < finish,
            "parts must be registered before the sidecar finishes: {events:?}"
        );
    }

    /// A samples file whose sidecar has no descriptors must publish nothing.
    #[tokio::test]
    async fn empty_sketch_output_is_degraded_without_publishing_descriptors() {
        let env = TestEnv::new().await;
        let layer = AccessLayer::new(
            "test/",
            PathType::Bare,
            ObjectStore::new(Memory::default()).unwrap(),
            env.get_puffin_manager(),
            env.get_intermediate_manager(),
        );
        let metadata = crate::test_util::memtable_util::metadata_for_test();
        let registry = IndexRegistry::from_config(
            &MitoConfig::default(),
            Some(Arc::new(EmptySidecarProvider)),
        )
        .unwrap();
        let plan = registry.plan_narthex_sample_indexes(
            &metadata,
            &crate::region::options::IndexOptions::default(),
            IndexBuildType::Flush,
        );
        assert!(!plan.is_empty());
        let samples_id =
            RegionFileId::new(metadata.region_id, store_api::storage::FileId::random());
        let mut indexer = build_sample_indexer(
            &layer,
            EncodedSstIndexBuildParams {
                metadata,
                index_options: Default::default(),
                inverted_index_config: Default::default(),
                fulltext_index_config: Default::default(),
                bloom_filter_index_config: Default::default(),
            },
            IndexBuildInputs {
                plan: Arc::new(plan),
                inputs: Arc::from([]),
                input_puffin_manager: layer.build_puffin_manager(),
                can_merge_inputs: false,
                memory_limit: None,
                output_rows: None,
            },
            samples_id,
            IndexBuildType::Flush,
        )
        .await;
        let output = finalize_sample_index(&layer, samples_id, &mut indexer).await;
        assert!(output.entries.is_empty());
        assert_eq!(output.file_size, 0);
        let object_path = location::index_file_path(
            layer.table_dir(),
            RegionIndexId::new(samples_id, 0),
            layer.path_type(),
        );
        assert!(!layer.object_store().exists(&object_path).await.unwrap());
    }
}
