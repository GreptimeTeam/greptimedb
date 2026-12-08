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

//! Authoritative narthex inputs for scanner-wide series preparation.

use std::collections::{BTreeMap, BTreeSet};
use std::mem::size_of;
use std::sync::Arc;

use api::v1::SemanticType;
use datafusion::execution::memory_pool::MemoryConsumer;
use datatypes::arrow::array::{ArrayBuilder, ArrayRef, StringBuilder, UInt32Array, UInt64Array};
use datatypes::arrow::compute::filter_record_batch;
use datatypes::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datatypes::arrow::record_batch::RecordBatch;
use datatypes::value::Value;
use futures::{TryStreamExt, stream::BoxStream};
use mito_codec::row_converter::sparse::SparsePrimaryKeyView;
use mito_codec::row_converter::{PrimaryKeyCodec, SparseOffsetsCache, SparsePrimaryKeyCodec};
use snafu::ResultExt;
use store_api::metadata::RegionMetadataRef;
use store_api::region_engine::PartitionRange;
use store_api::storage::consts::{ReservedColumnId, SEQUENCE_COLUMN_NAME};

use crate::cache::columnar::{
    SAMPLE_DISCOVERY_MAX_CAPTURE_BYTES, SampleDiscoveryCache, SampleDiscoveryLookup,
};
use crate::error::{ComputeArrowSnafu, DecodeSnafu, NewRecordBatchSnafu, RecordBatchSnafu, Result};
use crate::read::scan_region::StreamContext;
use crate::read::series_scan::prepared::{PreparedSamplesSource, SeriesDiscovery, invalid};
use crate::series_index::ROW_COUNT_COLUMN;
use crate::series_index::format::{
    FormatReader, MergeSamples, PutSequence, SamplesBatch, SamplesFormatReader, SamplesReadRequest,
    SeriesReadRequest,
};
use crate::series_index::identity::ExactSeriesKey;
use crate::series_index::samples::reader::SamplesReader;
use crate::sst::file::{FileFormat, WindowSequence};
use store_api::metric_engine_consts::{
    DATA_SCHEMA_TABLE_ID_COLUMN_NAME as TABLE_ID_COLUMN,
    DATA_SCHEMA_TSID_COLUMN_NAME as TSID_COLUMN,
};

/// Validates every assignment before opening authoritative objects. Missing support is an
/// error, never permission to read narthex files through the legacy adapter.
fn file_indices(context: &StreamContext, ranges: &[PartitionRange]) -> Result<BTreeSet<usize>> {
    let mut files = BTreeSet::new();
    for range in ranges {
        let range = context
            .ranges
            .get(range.identifier)
            .ok_or_else(|| invalid("invalid narthex prepared scan range"))?;
        for index in &range.row_group_indices {
            if context.is_mem_range_index(*index) {
                continue;
            }
            if !context.is_file_range_index(*index) {
                return Err(invalid(
                    "Narthex prepared scans support only SST and memtable ranges",
                ));
            }
            let i = index.index - context.input.num_memtables();
            if index.row_group_index != -1 {
                return Err(invalid(
                    "narthex preparation requires a complete samples assignment",
                ));
            }
            files.insert(i);
        }
    }
    Ok(files)
}

impl SeriesDiscovery {
    pub(crate) fn fallback_to_samples(
        &mut self,
        window: WindowSequence,
        samples: &[PreparedSamplesSource],
        metadata: &RegionMetadataRef,
        pool: &Arc<dyn datafusion::execution::memory_pool::MemoryPool>,
    ) -> Result<()> {
        self.readers
            .retain(|(_, coverage)| coverage.is_none_or(|w| w.start != window.start));
        // A sample spanning multiple failed windows needs only one discovery pass.
        for (_, i) in self
            .covered_samples
            .extract_if(.., |(range, _)| window.intersects(*range))
        {
            let reader = NarthexSeriesReader::new(
                metadata.clone(),
                samples[i].reader.clone(),
                pool.clone(),
            )?;
            self.readers.push_back((Box::new(reader), None));
        }
        Ok(())
    }
}

pub(crate) async fn open_sources(
    context: &StreamContext,
    ranges: &[PartitionRange],
    pool: &Arc<dyn datafusion::execution::memory_pool::MemoryPool>,
) -> Result<(Vec<PreparedSamplesSource>, SeriesDiscovery)> {
    let mut samples = Vec::new();
    let mut series = SeriesDiscovery::default();
    let indices = file_indices(context, ranges)?;
    let mut windows = BTreeMap::new();
    let mut unavailable = BTreeSet::new();
    for file in &context.input.narthex_series_indexes {
        let FileFormat::NarthexSeriesIndex(index) = &file.meta_ref().format else {
            continue;
        };
        let window = index.window;
        if file.region_id() != context.input.region_metadata().region_id
            || !indices
                .iter()
                .any(|i| window.intersects(context.input.files[*i].time_range()))
        {
            continue;
        }
        let opened = async {
            let mut reader = crate::series_index::columnar::reader::ColumnarReader::open_cached(
                context.input.access_layer.object_store().clone(),
                file.clone(),
                &context
                    .input
                    .access_layer
                    .build_region_dir(file.region_id()),
                context.input.cache_strategy.columnar_metadata(),
            )
            .await?;
            reader.adapt_tags(context.input.region_metadata())?;
            Ok::<_, crate::error::Error>(reader)
        }
        .await;
        let reader = match opened {
            Ok(reader) => reader,
            Err(error) => {
                common_telemetry::warn!(
                    ?error,
                    ?window,
                    "Failed to open series index, discovering keys from samples"
                );
                unavailable.insert(window.start);
                continue;
            }
        };
        let current = windows.entry(window.start).or_insert(window);
        current.max_sequence = current.max_sequence.max(window.max_sequence);
        series.readers.push_back((Box::new(reader), Some(window)));
    }
    series
        .readers
        .retain(|(_, window)| window.is_none_or(|w| !unavailable.contains(&w.start)));
    windows.retain(|start, _| !unavailable.contains(start));
    for i in indices {
        let file = &context.input.files[i];
        let reader = SamplesReader::open_cached(
            context.input.access_layer.object_store().clone(),
            file.clone(),
            &context
                .input
                .access_layer
                .build_region_dir(file.region_id()),
            context.input.cache_strategy.columnar_metadata(),
        )
        .await?;
        // Match Parquet: foreign SSTs use the destination admission sequence,
        // while local SSTs retain their encoded row sequences. A local file's
        // sequence metadata is only a bound, not a replacement for every row.
        let sequence = if file.region_id() != context.input.region_metadata().region_id {
            file.meta_ref().sequence.map(|sequence| sequence.get())
        } else {
            None
        };
        let reader: Arc<dyn SamplesFormatReader> =
            Arc::new(NarthexSamplesReader { reader, sequence });
        if !crate::sst::file::series_windows_cover(&windows, file.meta_ref()) {
            series.readers.push_back((
                Box::new(NarthexSeriesReader::new(
                    context.input.region_metadata().clone(),
                    reader.clone(),
                    pool.clone(),
                )?),
                None,
            ));
        } else {
            series
                .covered_samples
                .push((file.time_range(), samples.len()));
        }
        samples.push(PreparedSamplesSource {
            reader,
            clips_time_range: true,
            file_time_range: Some(file.time_range()),
        });
    }
    let mut seen = BTreeSet::new();
    for range in ranges {
        for index in &context.ranges[range.identifier].row_group_indices {
            if !context.is_mem_range_index(*index) || !seen.insert(index.index) {
                continue;
            }
            for range in context.input.build_mem_ranges(*index) {
                let reader: Arc<dyn SamplesFormatReader> = Arc::new(NarthexMemtableReader {
                    range,
                    schema: context.input.mapper.input_arrow_schema(false),
                });
                series.readers.push_back((
                    Box::new(NarthexSeriesReader::new(
                        context.input.region_metadata().clone(),
                        reader.clone(),
                        pool.clone(),
                    )?),
                    None,
                ));
                samples.push(PreparedSamplesSource {
                    reader,
                    clips_time_range: false,
                    file_time_range: None,
                });
            }
        }
    }
    Ok((samples, series))
}

/// Applies COPY admission sequences before snapshot visibility and deduplication.
struct NarthexSamplesReader {
    reader: SamplesReader,
    sequence: Option<u64>,
}

impl SamplesFormatReader for NarthexSamplesReader {
    fn sample_discovery_cache(
        &self,
        table_id: Option<u32>,
        predicates: Vec<(u32, Box<str>)>,
    ) -> Option<SampleDiscoveryCache> {
        self.reader.sample_discovery_cache(table_id, predicates)
    }

    fn supports_page_batches(&self) -> bool {
        self.reader.supports_page_batches()
    }

    fn schema(&self) -> SchemaRef {
        self.reader.schema()
    }

    fn read(
        &self,
        request: SamplesReadRequest,
    ) -> Result<BoxStream<'static, Result<SamplesBatch>>> {
        let stream = self.read_for_merge(request, false)?;
        Ok(Box::pin(stream.and_then(|samples| async move {
            match samples {
                MergeSamples::Batch(batch) => Ok(batch),
                MergeSamples::FloatPut { .. } | MergeSamples::Key(_) => {
                    Err(invalid("expected Arrow samples"))
                }
            }
        })))
    }

    fn read_series_keys(
        &self,
        table_id: Option<u32>,
        memory_pool: Option<Arc<dyn datafusion::execution::memory_pool::MemoryPool>>,
    ) -> Result<BoxStream<'static, Result<ExactSeriesKey>>> {
        self.reader.read_series_keys(table_id, memory_pool)
    }

    fn read_for_merge(
        &self,
        request: SamplesReadRequest,
        allow_float_put: bool,
    ) -> Result<BoxStream<'static, Result<MergeSamples>>> {
        let stream = self.reader.read_for_merge(request, allow_float_put)?;
        let Some(sequence) = self.sequence else {
            return Ok(stream);
        };
        Ok(Box::pin(stream.and_then(move |mut samples| async move {
            match &mut samples {
                MergeSamples::Batch(batch) => {
                    if let Ok(index) = batch.schema().index_of(SEQUENCE_COLUMN_NAME) {
                        let mut columns = batch.columns().to_vec();
                        columns[index] =
                            Arc::new(UInt64Array::from(vec![sequence; batch.num_rows()]));
                        *batch.batch_mut() = RecordBatch::try_new(batch.schema(), columns)
                            .context(NewRecordBatchSnafu)?;
                    }
                }
                MergeSamples::FloatPut { block, .. } => {
                    block.sequence = PutSequence::Constant(sequence)
                }
                MergeSamples::Key(_) => return Err(invalid("unexpected discovery key")),
            }
            Ok(samples)
        })))
    }
}

/// A series index is optional: sample metadata already owns the full exact key. Empty
/// projection discovers keys without reading sample payloads. Actual sample reads enforce
/// time/sequence visibility, so discovery may conservatively retain empty series.
struct NarthexSeriesReader {
    metadata: RegionMetadataRef,
    pool: Arc<dyn datafusion::execution::memory_pool::MemoryPool>,
    schema: SchemaRef,
    tags: Vec<(u32, String)>,
    samples: Arc<dyn SamplesFormatReader>,
}

impl NarthexSeriesReader {
    fn new(
        metadata: RegionMetadataRef,
        samples: Arc<dyn SamplesFormatReader>,
        pool: Arc<dyn datafusion::execution::memory_pool::MemoryPool>,
    ) -> Result<Self> {
        let tags: Vec<_> = metadata
            .primary_key_columns()
            .filter(|column| {
                ![ReservedColumnId::table_id(), ReservedColumnId::tsid()]
                    .contains(&column.column_id)
            })
            .map(|column| (column.column_id, column.column_schema.name.clone()))
            .collect();
        let mut fields = vec![
            Field::new(TABLE_ID_COLUMN, DataType::UInt32, false),
            Field::new(TSID_COLUMN, DataType::UInt64, false),
            Field::new(ROW_COUNT_COLUMN, DataType::UInt64, false),
        ];
        fields.extend(tags.iter().map(|(id, name)| {
            crate::sst::with_field_id(Field::new(name, DataType::Utf8, true), *id)
        }));
        let schema = Arc::new(Schema::new(fields));
        Ok(Self {
            metadata,
            schema,
            tags,
            samples,
            pool,
        })
    }

    fn discovery_cache(
        &self,
        request: &SeriesReadRequest,
        key_filters: &[common_recordbatch::filter::SimpleFilterEvaluator],
    ) -> Option<SampleDiscoveryCache> {
        if request.ids.is_some() || key_filters.is_empty() {
            return None;
        }
        // The reader filter compiles equality according to the stored primary key column.
        let predicates = key_filters
            .iter()
            .map(|filter| {
                let column = self.metadata.column_by_name(filter.column_name())?;
                if column.semantic_type != SemanticType::Tag {
                    return None;
                }
                self.metadata.primary_key_index(column.column_id)?;
                let Value::String(value) = filter.literal_value()? else {
                    return None;
                };
                Some((column.column_id, value.as_utf8().into()))
            })
            .collect::<Option<Vec<_>>>()?;
        self.samples
            .sample_discovery_cache(request.table_id, predicates)
    }
}

impl FormatReader for NarthexSeriesReader {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    fn read(&self, request: SeriesReadRequest) -> Result<BoxStream<'static, Result<RecordBatch>>> {
        let schema = self.schema.clone();
        let tags = self.tags.clone();
        // Equality on stored string tags can reject sparse keys before decoding the label set.
        // Keep the Arrow predicates for the surviving keys and for other filter types.
        let key_filters = request
            .filters
            .iter()
            .filter(|filter| {
                filter.is_eq()
                    && matches!(filter.literal_value(), Some(Value::String(_)))
                    && self
                        .metadata
                        .column_by_name(filter.column_name())
                        .is_some_and(|column| column.column_schema.data_type.is_string())
            })
            .cloned()
            .collect::<Vec<_>>();
        let cache = self.discovery_cache(&request, &key_filters);
        let metadata = self.metadata.clone();
        let samples = self.samples.clone();
        let pool = self.pool.clone();
        Ok(Box::pin(async_stream::try_stream! {
            let reservation = cache.as_ref().map(|_| MemoryConsumer::new("NarthexSampleDiscovery").register(&pool));
            let (cached, mut capture) = if let Some((cache, reservation)) = cache.as_ref().zip(reservation.as_ref()) {
                match cache.get(reservation).await {
                    SampleDiscoveryLookup::Keys(keys) => (Some(keys), None),
                    SampleDiscoveryLookup::Miss => (None, Some((Vec::new(), 0_usize))),
                    SampleDiscoveryLookup::SkipCapture => (None, None),
                }
            } else {
                (None, None)
            };
            let mut key_filter = (cached.is_none() && !key_filters.is_empty()).then(|| {
                SparsePrimaryKeyCodec::schemaless().primary_key_filter(&metadata, Arc::new(key_filters))
            });
            let mut stream: BoxStream<'static, Result<ExactSeriesKey>> = if let Some(cached) = cached {
                Box::pin(futures::stream::iter((0..cached.len()).map(move |i| Ok(cached[i].clone()))))
            } else {
                samples.read_series_keys(request.table_id, Some(pool))?
            };
            let mut previous: Option<ExactSeriesKey> = None;
            let mut keys = Vec::with_capacity(1024);
            let mut duplicates = 0;
            while let Some(key) = stream.try_next().await? {
                if previous.as_ref() == Some(&key) { continue; }
                previous = Some(key.clone());
                if request.ids.as_ref().is_some_and(|ids| !ids.contains(&key.id())) { continue; }
                let duplicate = already_discovered(&key, request.discovered_keys.as_deref());
                if duplicate {
                    duplicates += 1;
                    if capture.is_none() { continue; }
                }
                if let Some(filter) = &mut key_filter {
                    match filter.matches(key.bytes()) {
                        Ok(true) => {}
                        Ok(false) => continue,
                        // A scan normally skips this key. Preserve that behavior and drop
                        // the incomplete cache entry.
                        Err(_) if duplicate => {
                            capture = None;
                            crate::metrics::COLUMNAR_READ_COUNT
                                .with_label_values(&["prepare_discovery_cache_key_decode"])
                                .inc();
                            if let Some(reservation) = &reservation { reservation.free(); }
                            continue;
                        }
                        Err(error) => Err(error).context(DecodeSnafu)?,
                    }
                }
                if let Some(((matches, bytes), reservation)) = capture.as_mut().zip(reservation.as_ref()) {
                    let key_bytes = key.bytes().len() + size_of::<ExactSeriesKey>() + 4 * size_of::<usize>();
                    // Charge the spare Vec slots and the eventual Arc slice while both exist.
                    let scan_bytes = key_bytes + 2 * size_of::<ExactSeriesKey>();
                    let too_large = bytes.saturating_add(key_bytes) > SAMPLE_DISCOVERY_MAX_CAPTURE_BYTES;
                    let rejection = if too_large {
                        Some("prepare_discovery_cache_capture_too_large")
                    } else if reservation.try_grow(scan_bytes).is_err() {
                        Some("prepare_discovery_cache_capture_reservation")
                    } else {
                        None
                    };
                    if let Some(rejection) = rejection {
                        capture = None;
                        reservation.free();
                        crate::metrics::COLUMNAR_READ_COUNT
                            .with_label_values(&[rejection])
                            .inc();
                        if too_large && let Some(cache) = &cache {
                            cache.record_oversized().await;
                        }
                    } else {
                        matches.push(key.detached());
                        *bytes += key_bytes;
                    }
                }
                if duplicate { continue; }
                keys.push(key);
                if keys.len() == 1024 {
                    yield series_batch(&schema, &tags, &keys, &request)?;
                    keys.clear();
                }
            }
            if !keys.is_empty() { yield series_batch(&schema, &tags, &keys, &request)?; }
            if let Some(((cache, (matches, bytes)), reservation)) = cache.zip(capture).zip(reservation.as_ref()) {
                cache.insert(matches, bytes, reservation).await;
            }
            if duplicates != 0 {
                crate::metrics::COLUMNAR_READ_COUNT
                    .with_label_values(&["prepare_fallback_duplicate_keys"])
                    .inc_by(duplicates);
            }
        }))
    }
}

fn already_discovered(key: &ExactSeriesKey, selected: Option<&[ExactSeriesKey]>) -> bool {
    selected.is_some_and(|selected| {
        selected
            .binary_search(key)
            .is_ok_and(|index| selected[index].id() == key.id())
    })
}

fn series_batch(
    schema: &SchemaRef,
    tags: &[(u32, String)],
    keys: &[ExactSeriesKey],
    request: &SeriesReadRequest,
) -> Result<RecordBatch> {
    let positions: BTreeMap<_, _> = tags
        .iter()
        .enumerate()
        .map(|(position, (id, _))| (*id, position))
        .collect();
    let mut values: Vec<_> = tags
        .iter()
        .map(|_| StringBuilder::with_capacity(keys.len(), 0))
        .collect();
    let mut offsets = SparseOffsetsCache::new();
    let mut value = Vec::new();
    for (row, key) in keys.iter().enumerate() {
        let mut view = SparsePrimaryKeyView::new(key.bytes(), &mut offsets).context(DecodeSnafu)?;
        view.visit_labels(&mut value, |id, value| {
            if let Some(&position) = positions.get(&id) {
                values[position].append_option(value);
            }
        })
        .context(DecodeSnafu)?;
        for column in &mut values {
            if column.len() == row {
                column.append_null();
            }
        }
    }
    let mut columns: Vec<ArrayRef> = vec![
        Arc::new(UInt32Array::from(
            keys.iter().map(|key| key.id().table_id).collect::<Vec<_>>(),
        )),
        Arc::new(UInt64Array::from(
            keys.iter().map(|key| key.id().tsid).collect::<Vec<_>>(),
        )),
        Arc::new(UInt64Array::from(vec![1; keys.len()])),
    ];
    columns.extend(
        values
            .iter_mut()
            .map(|column| Arc::new(column.finish()) as ArrayRef),
    );
    let mut batch = RecordBatch::try_new(schema.clone(), columns).context(NewRecordBatchSnafu)?;
    for filter in &request.filters {
        let column = batch
            .column_by_name(filter.column_name())
            .ok_or_else(|| invalid("unknown narthex series filter"))?;
        let mask = filter.evaluate_array(column).context(RecordBatchSnafu)?;
        batch = filter_record_batch(
            &batch,
            &datatypes::arrow::array::BooleanArray::new(mask, None),
        )
        .context(ComputeArrowSnafu)?;
    }
    let projection = request
        .projection
        .iter()
        .map(|name| {
            schema
                .index_of(name)
                .map_err(|error| invalid(error.to_string()))
        })
        .collect::<Result<Vec<_>>>()?;
    batch.project(&projection).context(ComputeArrowSnafu)
}

/// Reopens the pinned memtable range for independent selected-series reads. Discovery
/// projects only keys at this boundary; no rows are merged or deduplicated before the
/// prepared source combines memory and persisted samples.
struct NarthexMemtableReader {
    range: crate::memtable::MemtableRange,
    schema: SchemaRef,
}

impl SamplesFormatReader for NarthexMemtableReader {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    fn read(
        &self,
        request: SamplesReadRequest,
    ) -> Result<BoxStream<'static, Result<SamplesBatch>>> {
        if request.projection.is_empty()
            && let Some(keys) = self.range.primary_keys()
        {
            return Ok(Box::pin(async_stream::try_stream! {
                let mut offsets = mito_codec::row_converter::SparseOffsetsCache::new();
                let schema = Arc::new(Schema::empty());
                for bytes in keys {
                    let key = ExactSeriesKey::from_sparse_key(&bytes, &mut offsets)?;
                    if request.table_id.is_none_or(|table| key.id().table_id == table)
                        && request.keys.as_ref().is_none_or(|keys| keys.keys().contains(&key)) {
                        let batch = RecordBatch::try_new_with_options(schema.clone(), vec![],
                            &datatypes::arrow::record_batch::RecordBatchOptions::new().with_row_count(Some(1)))
                            .context(NewRecordBatchSnafu)?;
                        yield SamplesBatch::Series { batch, key };
                    }
                }
            }));
        }
        let iter = self.range.build_record_batch_iter(None, None)?;
        Ok(Box::pin(async_stream::try_stream! {
            use datatypes::arrow::array::{Array, BinaryArray};
            use crate::sst::parquet::format::PrimaryKeyArray;
            let mut offsets = mito_codec::row_converter::SparseOffsetsCache::new();
            for batch in iter {
                let batch = batch?;
                let keys = batch.column_by_name(store_api::storage::consts::PRIMARY_KEY_COLUMN_NAME)
                    .and_then(|array| array.as_any().downcast_ref::<PrimaryKeyArray>())
                    .ok_or_else(|| invalid("narthex memtable requires dictionary primary keys"))?;
                let values = keys.values().as_any().downcast_ref::<BinaryArray>()
                    .ok_or_else(|| invalid("narthex memtable requires binary primary keys"))?;
                let projection = request.projection.iter().map(|name| batch.schema().index_of(name).map_err(|error| invalid(error.to_string()))).collect::<Result<Vec<_>>>()?;
                let projected = batch.project(&projection).context(ComputeArrowSnafu)?;
                let mut start = 0;
                while start < batch.num_rows() {
                    let bytes = values.value(keys.keys().value(start) as usize);
                    let mut end = start + 1;
                    while end < batch.num_rows() && values.value(keys.keys().value(end) as usize) == bytes { end += 1; }
                    let key = ExactSeriesKey::from_sparse_key(bytes, &mut offsets)?;
                    if request.table_id.is_none_or(|table| key.id().table_id == table)
                        && request.keys.as_ref().is_none_or(|keys| keys.keys().contains(&key)) {
                        yield SamplesBatch::Series { batch: projected.slice(start, end-start), key };
                    }
                    start = end;
                }
            }
        }))
    }
}

#[cfg(test)]
mod tests {
    use api::v1::value::ValueData;
    use datatypes::arrow::array::AsArray;
    use datatypes::arrow::datatypes::UInt64Type;
    use store_api::region_engine::RegionEngine;
    use store_api::region_request::RegionRequest;
    use store_api::storage::RegionId;
    use store_api::storage::consts::OP_TYPE_COLUMN_NAME;

    use super::*;
    use crate::config::MitoConfig;
    use crate::test_util::sst_util::new_sparse_primary_key;
    use crate::test_util::{
        TestEnv, flush_region, sparse_metric_create_request, sparse_metric_put,
    };

    #[test]
    fn fallback_excludes_only_previously_discovered_exact_keys() {
        use crate::series_index::MetricSeriesId;

        let key = |tsid, bytes: &'static [u8]| {
            ExactSeriesKey::from_ipc_directory(
                MetricSeriesId { table_id: 3, tsid },
                bytes::Bytes::from_static(bytes),
            )
        };
        let discovered = [key(7, b"a"), key(7, b"c"), key(9, b"d")];
        assert!(already_discovered(&key(7, b"a"), Some(&discovered)));
        assert!(!already_discovered(&key(7, b"b"), Some(&discovered)));
        assert!(!already_discovered(&key(8, b"a"), Some(&discovered)));
        assert!(!already_discovered(&key(7, b"a"), None));
    }

    #[tokio::test]
    async fn narthex_prepared_raw_reader_applies_admission_sequence_to_both_output_forms() {
        let mut env = TestEnv::new().await;
        let engine = env.create_engine(MitoConfig::default()).await;
        let region_id = RegionId::new(10835, 0);
        let mut create = sparse_metric_create_request("narthex");
        create
            .options
            .insert("memtable.bulk.encode_row_threshold".into(), "1000".into());
        create.options.insert(
            "memtable.bulk.encode_bytes_threshold".into(),
            "1000000".into(),
        );
        engine
            .handle_request(region_id, RegionRequest::Create(create))
            .await
            .unwrap();
        let region = engine.get_region(region_id).unwrap();
        let key = new_sparse_primary_key(&["api"], &region.metadata(), 42, 7);
        let RegionRequest::Put(mut put) = sparse_metric_put(key, 0, Some(-0.0)) else {
            unreachable!();
        };
        let template = put.rows.rows.pop().unwrap();
        put.rows.rows.extend((0..32).map(|millis| {
            let mut row = template.clone();
            row.values[1].value_data = Some(ValueData::TimestampMillisecondValue(millis));
            row
        }));
        engine
            .handle_request(region_id, RegionRequest::Put(put))
            .await
            .unwrap();
        flush_region(&engine, region_id, None).await;

        let version = region.version();
        let file = version.ssts.levels()[0].files().next().unwrap().clone();
        let reader = SamplesReader::open(
            region.access_layer.object_store().clone(),
            file,
            &region.access_layer.build_region_dir(region_id),
        )
        .await
        .unwrap();
        let reader = NarthexSamplesReader {
            reader,
            sequence: Some(200),
        };
        let request = SamplesReadRequest {
            projection: vec![
                "ts".to_string(),
                SEQUENCE_COLUMN_NAME.to_string(),
                OP_TYPE_COLUMN_NAME.to_string(),
                "field_0".to_string(),
            ],
            start: Some(3),
            end: Some(28),
            ..Default::default()
        };

        let mut scalar = reader.read_for_merge(request.clone(), true).unwrap();
        let Some(MergeSamples::FloatPut { block, .. }) = scalar.try_next().await.unwrap() else {
            panic!("expected a float Put block from the dense SST");
        };
        assert!(matches!(block.sequence, PutSequence::Constant(200)));
        assert!(matches!(
            &block.time,
            crate::series_index::format::SampleTimestamps::Regular(_)
        ));
        let mut timestamps = Vec::new();
        block
            .time
            .view()
            .append(0..block.time.len(), &mut timestamps);
        assert_eq!(timestamps, (3..28).collect::<Vec<_>>());
        assert!(
            block
                .values
                .iter()
                .all(|value| value.to_bits() == (-0.0_f64).to_bits())
        );
        assert!(scalar.try_next().await.unwrap().is_none());

        let mut generic = reader.read(request).unwrap();
        let batch = generic.try_next().await.unwrap().unwrap();
        assert_eq!(
            batch
                .column(1)
                .as_primitive::<UInt64Type>()
                .values()
                .as_ref(),
            &[200; 25]
        );
        assert!(generic.try_next().await.unwrap().is_none());
        engine.stop().await.unwrap();
    }
}
