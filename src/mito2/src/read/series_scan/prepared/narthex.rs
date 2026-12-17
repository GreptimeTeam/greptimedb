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

use std::collections::{BTreeSet, HashSet};
use std::sync::Arc;

use api::v1::SemanticType;
use common_recordbatch::filter::SimpleFilterEvaluator;
use datafusion_expr::Expr;
use datatypes::arrow::array::{ArrayRef, StringBuilder, UInt32Array, UInt64Array};
use datatypes::arrow::compute::filter_record_batch;
use datatypes::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datatypes::arrow::record_batch::RecordBatch;
use datatypes::prelude::ConcreteDataType;
use datatypes::value::Value;
use futures::{StreamExt, TryStreamExt, stream, stream::BoxStream};
use mito_codec::row_converter::{CompositeValues, PrimaryKeyCodec, SparsePrimaryKeyCodec};
use snafu::ResultExt;
use store_api::metadata::RegionMetadataRef;
use store_api::region_engine::{
    LiveSeriesTagBatch, LiveSeriesTagBatches, LiveSeriesTagReservation, PartitionRange,
};
use store_api::storage::consts::{ReservedColumnId, SEQUENCE_COLUMN_NAME};
use store_api::storage::{ColumnId, TableId};

use crate::error::{ComputeArrowSnafu, DecodeSnafu, NewRecordBatchSnafu, RecordBatchSnafu, Result};
use crate::read::range::RowGroupIndex;
use crate::read::scan_region::StreamContext;
use crate::read::series_scan::prepared::{PreparedSamplesSource, SeriesDiscovery, invalid};
use crate::series_index::ROW_COUNT_COLUMN;
use crate::series_index::columnar::reader::ColumnarReader;
use crate::series_index::format::{
    FormatReader, MergeSamples, PutSequence, SamplesBatch, SamplesFormatReader, SamplesReadRequest,
    SeriesReadRequest,
};
use crate::series_index::identity::ExactSeriesKey;
use crate::series_index::samples::reader::SamplesReader;
use crate::sst::file::overlaps;
use store_api::metric_engine_consts::{
    DATA_SCHEMA_TABLE_ID_COLUMN_NAME as TABLE_ID_COLUMN,
    DATA_SCHEMA_TSID_COLUMN_NAME as TSID_COLUMN,
};

/// Returns the non-empty allowed table ids of an exact `__table_id` equality,
/// equality-OR, or standalone non-negated native IN restriction expression,
/// refusing every other shape.
fn table_id_restriction_ids(expr: &Expr) -> Option<Vec<TableId>> {
    let filter = SimpleFilterEvaluator::try_new_with_column_type(expr, &|name| {
        (name == TABLE_ID_COLUMN).then_some(DataType::UInt32)
    })?;
    if filter.column_name() != TABLE_ID_COLUMN {
        return None;
    }
    let values = if filter.is_eq() {
        vec![filter.literal_value()?]
    } else {
        filter.literal_list_values()?
    };
    if values.is_empty() {
        return None;
    }
    let mut ids = Vec::with_capacity(values.len());
    for value in values {
        let Value::UInt32(id) = value else {
            return None;
        };
        ids.push(id);
    }
    Some(ids)
}

fn predicate_table_id_restriction(context: &StreamContext) -> Option<Vec<TableId>> {
    let predicate = context.input.predicate_group().predicate()?;
    let mut ids = None;
    for expr in super::predicate_conjuncts(Some(predicate)) {
        let references_table_id = expr
            .column_refs()
            .iter()
            .any(|column| column.name.as_str() == TABLE_ID_COLUMN);
        if !references_table_id {
            continue;
        }
        if ids.is_some() {
            return None;
        }
        ids = Some(table_id_restriction_ids(expr)?);
    }
    ids
}

/// Whether the scanner predicate constrains `__table_id` to exactly `table_id`.
pub(crate) fn has_exact_table_id_filter(context: &StreamContext, table_id: TableId) -> bool {
    predicate_table_id_restriction(context).is_some_and(|ids| ids.as_slice() == [table_id])
}

/// Whether the scanner predicate carries an exact non-empty `__table_id`
/// restriction equivalent to `allowed_table_ids`.
pub(crate) fn has_allowed_table_id_filter(
    context: &StreamContext,
    allowed_table_ids: &[TableId],
) -> bool {
    let mut expected = allowed_table_ids.to_vec();
    expected.sort_unstable();
    expected.dedup();
    if expected.is_empty() {
        return false;
    }
    let Some(mut ids) = predicate_table_id_restriction(context) else {
        return false;
    };
    ids.sort_unstable();
    ids.dedup();
    ids == expected
}

/// Validates every assignment before opening authoritative objects. Missing support is an
/// error, never permission to read narthex files through the legacy adapter.
pub(crate) fn file_indices(
    context: &StreamContext,
    ranges: &[PartitionRange],
) -> Result<BTreeSet<usize>> {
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

/// Reads a metadata-only tag projection from the live Narthex series indexes and
/// selected memtable key metadata assigned to `ranges`, without opening sample
/// readers or reading memtable sample rows.
///
/// Returns `None` when the sources cannot answer the scan completely and exactly:
/// missing or unreadable coverage, partial file assignments, unsupported memtable
/// key metadata, unmodeled predicates, or requested tags outside the primary-key
/// strings. Time-only conjuncts are accepted only when the scan's proven
/// `input.time_range` implies them; intersecting index windows and memtable
/// key metadata then act as the Prometheus-compatible approximate superset.
/// Accepted tag and `__table_id` predicates are evaluated exactly by the index
/// reader and decoded memtable keys. Every returned batch contains the actual
/// `__table_id` followed by `tag_ids` in request order; an empty batch list is a
/// proven empty result. A caller that replays residual predicates itself must keep
/// `__table_id` and request the predicate's tag columns in `tag_ids`. Accepting the
/// index-window superset for time-only conjuncts requires the caller's trusted
/// opt-in; ordinary SQL and PromQL must not call this path.
pub(crate) async fn read_live_series_tags(
    context: &StreamContext,
    ranges: &[PartitionRange],
    tag_ids: &[ColumnId],
    memory_pool: &Arc<dyn datafusion::execution::memory_pool::MemoryPool>,
    max_bytes: usize,
) -> Result<Option<LiveSeriesTagBatches>> {
    let input = &context.input;
    if !input.narthex_format || input.compaction {
        return Ok(None);
    }
    if input.snapshot_sequence.is_some()
        || input.sequence_range.is_some()
        || input.has_extension_ranges()
        || !input.filter_deleted
        || input.series_row_selector.is_some()
        || input.predicate_group().region_partition_expr().is_some()
        || input
            .predicate_group()
            .predicate()
            .is_some_and(|predicate| !predicate.dyn_filters().is_empty())
    {
        return Ok(None);
    }
    let metadata = input.region_metadata();
    let mut names = Vec::with_capacity(tag_ids.len());
    let mut seen = BTreeSet::new();
    let mut fields = vec![Field::new(TABLE_ID_COLUMN, DataType::UInt32, false)];
    for &id in tag_ids {
        if !seen.insert(id) || ReservedColumnId::is_reserved(id) {
            return Ok(None);
        }
        let Some(column) = metadata.column_by_id(id) else {
            return Ok(None);
        };
        if column.semantic_type != SemanticType::Tag
            || column.column_schema.data_type != ConcreteDataType::string_datatype()
            || !metadata.primary_key.contains(&id)
        {
            return Ok(None);
        }
        names.push(column.column_schema.name.clone());
        fields.push(crate::sst::with_field_id(
            Field::new(&column.column_schema.name, DataType::Utf8, true),
            id,
        ));
    }
    let expected_schema = Arc::new(Schema::new(fields));
    let mut projection = Vec::with_capacity(names.len() + 1);
    projection.push(TABLE_ID_COLUMN.to_string());
    projection.extend(names);

    let mut indices = BTreeSet::new();
    let mut mem_indices = BTreeSet::new();
    for range in ranges {
        let range = context
            .ranges
            .get(range.identifier)
            .ok_or_else(|| invalid("invalid narthex metadata scan range"))?;
        for index in &range.row_group_indices {
            if context.is_mem_range_index(*index) {
                mem_indices.insert(index.index);
                continue;
            }
            if !context.is_file_range_index(*index) {
                return Err(invalid(
                    "Narthex metadata scans support only SST and memtable ranges",
                ));
            }
            if index.row_group_index != -1 {
                return Ok(None);
            }
            indices.insert(index.index - input.num_memtables());
        }
    }
    let reservation = LiveSeriesTagReservation::new(memory_pool, max_bytes);
    if indices.is_empty() && mem_indices.is_empty() {
        return Ok(Some(LiveSeriesTagBatches {
            batches: Vec::new(),
            reservation,
        }));
    }
    // Prepared scans assume live series files contain all live sample keys and read the
    // union of series files whose time bounds overlap the assigned sample SSTs. Open every
    // live index overlapping a selected SST, then require each selected SST to be covered
    // by at least one opened index; a gap in any window must fall back.
    let mut readers = Vec::new();
    for file in &input.narthex_series_indexes {
        let index_range = file.time_range();
        if !indices
            .iter()
            .any(|i| overlaps(&index_range, &input.files[*i].time_range()))
        {
            continue;
        }
        let opened = ColumnarReader::open_cached(
            input.access_layer.object_store().clone(),
            file.clone(),
            &input.access_layer.build_region_dir(file.region_id()),
            input.cache_strategy.columnar_metadata(),
        )
        .await
        .and_then(|mut reader| {
            reader.adapt_tags(metadata)?;
            Ok(reader)
        });
        match opened {
            Ok(reader) => readers.push((index_range, reader)),
            Err(error) => {
                common_telemetry::warn!(
                    ?error,
                    index = ?file.file_id(),
                    "Failed to open live series index for metadata-only scan"
                );
                return Ok(None);
            }
        }
    }
    for i in &indices {
        let sample_range = input.files[*i].time_range();
        if !readers
            .iter()
            .any(|(index_range, _)| overlaps(index_range, &sample_range))
        {
            return Ok(None);
        }
    }

    let metadata_tags = metadata
        .primary_key_columns()
        .filter(|column| {
            ![ReservedColumnId::table_id(), ReservedColumnId::tsid()].contains(&column.column_id)
        })
        .map(|column| (column.column_id, column.column_schema.name.clone()))
        .collect::<Vec<_>>();
    let mut meta_fields = vec![
        Field::new(TABLE_ID_COLUMN, DataType::UInt32, false),
        Field::new(TSID_COLUMN, DataType::UInt64, false),
        Field::new(ROW_COUNT_COLUMN, DataType::UInt64, false),
    ];
    meta_fields.extend(
        metadata_tags.iter().map(|(id, name)| {
            crate::sst::with_field_id(Field::new(name, DataType::Utf8, true), *id)
        }),
    );
    let meta_schema = Arc::new(Schema::new(meta_fields));
    let conjuncts = super::predicate_conjuncts(input.predicate_group().predicate());
    let time_index_name = metadata.time_index_column().column_schema.name.clone();
    let (mut request, accepted) = super::series_read_request(&meta_schema, &conjuncts);
    let mut time_only = Vec::new();
    for (expr, accepted) in conjuncts.iter().zip(&accepted) {
        if *accepted {
            continue;
        }
        let columns = expr.column_refs();
        if columns.is_empty() || !columns.iter().all(|column| column.name == time_index_name) {
            return Ok(None);
        }
        time_only.push(*expr);
    }
    if !time_only.is_empty() && !super::scan_range_implies_time_conjuncts(context, &time_only) {
        return Ok(None);
    }
    request.projection = projection.clone();
    let mut batches = Vec::new();
    let mem_ranges = mem_indices
        .into_iter()
        .flat_map(|index| {
            input.build_mem_ranges(RowGroupIndex {
                index,
                row_group_index: -1,
            })
        })
        .collect::<Vec<_>>();
    let mut mem_keys = Vec::with_capacity(mem_ranges.len());
    for range in &mem_ranges {
        let Some(keys) = range.primary_keys() else {
            return Ok(None);
        };
        mem_keys.push(keys);
    }
    for (_, reader) in &readers {
        let reader_schema = reader.schema();
        let mut projection_indices = Vec::with_capacity(projection.len());
        for name in &projection {
            let Ok(index) = reader_schema.index_of(name) else {
                return Ok(None);
            };
            projection_indices.push(index);
        }
        let Ok(projected) = reader_schema.project(&projection_indices) else {
            return Ok(None);
        };
        if &projected != expected_schema.as_ref() {
            return Ok(None);
        }
        let mut stream = reader.read(request.clone())?;
        while let Some(batch) = stream.try_next().await? {
            let charged_bytes = batch.get_array_memory_size();
            if !reservation.try_charge(charged_bytes) {
                return Ok(None);
            }
            batches.push(LiveSeriesTagBatch {
                batch,
                charged_bytes,
            });
        }
    }
    for keys_iter in mem_keys {
        let mut offsets = mito_codec::row_converter::SparseOffsetsCache::new();
        let mut keys = Vec::with_capacity(1024);
        for bytes in keys_iter {
            let key = ExactSeriesKey::from_sparse_key(&bytes, &mut offsets)?;
            if request
                .table_id
                .is_some_and(|table_id| key.id().table_id != table_id)
            {
                continue;
            }
            keys.push(key);
            if keys.len() == 1024 {
                let batch = series_batch(&meta_schema, &metadata_tags, &keys, &request)?;
                keys.clear();
                if batch.num_rows() == 0 {
                    continue;
                }
                let charged_bytes = batch.get_array_memory_size();
                if !reservation.try_charge(charged_bytes) {
                    return Ok(None);
                }
                batches.push(LiveSeriesTagBatch {
                    batch,
                    charged_bytes,
                });
            }
        }
        if !keys.is_empty() {
            let batch = series_batch(&meta_schema, &metadata_tags, &keys, &request)?;
            if batch.num_rows() > 0 {
                let charged_bytes = batch.get_array_memory_size();
                if !reservation.try_charge(charged_bytes) {
                    return Ok(None);
                }
                batches.push(LiveSeriesTagBatch {
                    batch,
                    charged_bytes,
                });
            }
        }
    }
    Ok(Some(LiveSeriesTagBatches {
        batches,
        reservation,
    }))
}

pub(crate) async fn open_sources(
    context: &StreamContext,
    ranges: &[PartitionRange],
    pool: &Arc<dyn datafusion::execution::memory_pool::MemoryPool>,
) -> Result<(Vec<PreparedSamplesSource>, SeriesDiscovery)> {
    let mut samples = Vec::new();
    let mut series = SeriesDiscovery::default();
    let mut indices = file_indices(context, ranges)?;
    for file in &context.input.narthex_series_indexes {
        let index_range = file.time_range();
        if !indices
            .iter()
            .any(|i| overlaps(&index_range, &context.input.files[*i].time_range()))
        {
            continue;
        }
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
        series.push_back((Box::new(reader), Some(index_range)));
    }
    // Only the index discovers persisted series. An empty partition rebuild
    // can leave sample files behind, even when the region ID was reused.
    if series.is_empty() {
        indices.clear();
    }
    const MAX_CONCURRENT_SAMPLE_OPENS: usize = 4;
    // Consume readers in input order to preserve source order during the merge.
    let mut opened = stream::iter(indices)
        .map(|i| open_samples(context, &context.input.files[i]))
        .buffered(MAX_CONCURRENT_SAMPLE_OPENS);
    while let Some(reader) = opened.try_next().await? {
        samples.push(PreparedSamplesSource {
            reader: Arc::new(reader),
            clips_time_range: true,
        });
    }
    let mut seen = BTreeSet::new();
    for range in ranges {
        for index in &context.ranges[range.identifier].row_group_indices {
            if !context.is_mem_range_index(*index) || !seen.insert(index.index) {
                continue;
            }
            for range in context.input.build_mem_ranges(*index) {
                let encoded = match range.encoded().map(|range| range.data) {
                    Some(crate::memtable::EncodedData::Narthex(part)) => Some(part),
                    _ => None,
                };
                let reader = Arc::new(NarthexMemtableReader {
                    range,
                    encoded,
                    schema: context.input.mapper.input_arrow_schema(false),
                });
                let discovery = MemtableSeriesReader::new(
                    context.input.region_metadata().clone(),
                    reader.clone(),
                    pool.clone(),
                )?;
                series.push_back((Box::new(discovery), None));
                samples.push(PreparedSamplesSource {
                    reader,
                    clips_time_range: false,
                });
            }
        }
    }
    Ok((samples, series))
}

pub(super) async fn open_samples(
    context: &StreamContext,
    file: &crate::sst::file::FileHandle,
) -> Result<NarthexSamplesReader> {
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
    let sequence = reader.sequence_override(context.input.region_metadata().region_id);
    Ok(NarthexSamplesReader { reader, sequence })
}

/// Applies COPY admission sequences before snapshot visibility and deduplication.
pub(super) struct NarthexSamplesReader {
    reader: SamplesReader,
    sequence: Option<u64>,
}

impl SamplesFormatReader for NarthexSamplesReader {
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
        Ok(Box::pin(
            self.read_for_merge(request, false)?
                .map(|result| result.and_then(MergeSamples::into_batch)),
        ))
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
            }
            Ok(samples)
        })))
    }
}

/// Discovers labels in raw and encoded memtables before flush publishes a series index.
struct MemtableSeriesReader {
    metadata: RegionMetadataRef,
    pool: Arc<dyn datafusion::execution::memory_pool::MemoryPool>,
    schema: SchemaRef,
    samples: Arc<NarthexMemtableReader>,
}

impl MemtableSeriesReader {
    fn new(
        metadata: RegionMetadataRef,
        samples: Arc<NarthexMemtableReader>,
        pool: Arc<dyn datafusion::execution::memory_pool::MemoryPool>,
    ) -> Result<Self> {
        let tags = metadata
            .primary_key_columns()
            .filter(|column| {
                ![ReservedColumnId::table_id(), ReservedColumnId::tsid()]
                    .contains(&column.column_id)
            })
            .map(|column| {
                crate::sst::with_field_id(
                    Field::new(&column.column_schema.name, DataType::Utf8, true),
                    column.column_id,
                )
            });
        let mut fields = vec![
            Field::new(TABLE_ID_COLUMN, DataType::UInt32, false),
            Field::new(TSID_COLUMN, DataType::UInt64, false),
            Field::new(ROW_COUNT_COLUMN, DataType::UInt64, false),
        ];
        fields.extend(tags);
        let schema = Arc::new(Schema::new(fields));
        Ok(Self {
            metadata,
            schema,
            samples,
            pool,
        })
    }
}

fn projection_indices(schema: &Schema, names: &[String]) -> Result<Vec<usize>> {
    names
        .iter()
        .map(|name| schema.index_of(name).map_err(|e| invalid(e.to_string())))
        .collect()
}

impl FormatReader for MemtableSeriesReader {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    fn read(&self, request: SeriesReadRequest) -> Result<BoxStream<'static, Result<RecordBatch>>> {
        let schema = self.schema.clone();
        if let Some(part) = &self.samples.encoded {
            let part = part.clone();
            return Ok(Box::pin(async_stream::try_stream! {
                let projection = projection_indices(&schema, &request.projection)?;
                let schema = Arc::new(schema.project(&projection).context(ComputeArrowSnafu)?);
                for batch in part.series().read_memory(&schema,&request) {
                    let batch=batch?;
                    if batch.num_rows()>0 {yield batch;}
                }
            }));
        }
        let (schema, tags) = sparse_projection(&schema, &request)?;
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
        let codec = SparsePrimaryKeyCodec::schemaless();
        let mut key_filter = (!key_filters.is_empty())
            .then(|| codec.primary_key_filter(&self.metadata, Arc::new(key_filters)));
        let mut stream = self
            .samples
            .read_series_keys(request.table_id, Some(self.pool.clone()))?;
        Ok(Box::pin(async_stream::try_stream! {
            let mut previous = None;
            let mut keys = Vec::with_capacity(1024);
            let mut duplicates = 0;
            while let Some(key) = stream.try_next().await? {
                if previous == Some(key.id()) { continue; }
                previous = Some(key.id());
                if request.ids.as_ref().is_some_and(|ids| !ids.contains(&key.id())) { continue; }
                if request.discovered_ids.as_ref().is_some_and(|keys| keys.binary_search(&key.id()).is_ok()) {
                    duplicates += 1;
                    continue;
                }
                if let Some(filter) = &mut key_filter
                    && !filter.matches(key.bytes()).context(DecodeSnafu)?
                {
                    continue;
                }
                keys.push(key);
                if keys.len() == 1024 {
                    yield series_batch(&schema, &tags, &keys, &request)?;
                    keys.clear();
                }
            }
            if !keys.is_empty() { yield series_batch(&schema, &tags, &keys, &request)?; }
            if duplicates != 0 {
                crate::metrics::COLUMNAR_READ_COUNT
                    .with_label_values(&["prepare_fallback_duplicate_keys"])
                    .inc_by(duplicates);
            }
        }))
    }
}

fn sparse_projection(
    schema: &Schema,
    request: &SeriesReadRequest,
) -> Result<(SchemaRef, Vec<u32>)> {
    // Sparse keys belong to a physical region. Materialize only the tags
    // needed by this logical scan, including filters dropped from its output.
    let required = request
        .projection
        .iter()
        .map(String::as_str)
        .chain(request.filters.iter().map(|filter| filter.column_name()))
        .collect::<HashSet<_>>();
    let mut projection = vec![0, 1, 2];
    let mut tags = Vec::new();
    for (index, field) in schema.fields().iter().enumerate().skip(3) {
        if required.contains(field.name().as_str()) {
            projection.push(index);
            tags.push(crate::series_index::format::field_id(field)?);
        }
    }
    let schema = Arc::new(schema.project(&projection).context(ComputeArrowSnafu)?);
    Ok((schema, tags))
}

fn series_batch(
    schema: &SchemaRef,
    tags: &[u32],
    keys: &[ExactSeriesKey],
    request: &SeriesReadRequest,
) -> Result<RecordBatch> {
    let codec = SparsePrimaryKeyCodec::schemaless();
    let mut values: Vec<_> = tags
        .iter()
        .map(|_| StringBuilder::with_capacity(keys.len(), 0))
        .collect();
    for key in keys {
        let CompositeValues::Sparse(decoded) = codec.decode(key.bytes()).context(DecodeSnafu)?
        else {
            return Err(invalid("narthex series requires sparse keys"));
        };
        for (id, column) in tags.iter().zip(&mut values) {
            match decoded.get_or_null(*id) {
                Value::String(value) => column.append_value(value.as_utf8()),
                Value::Null => column.append_null(),
                _ => return Err(invalid("narthex series requires string tags")),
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
    let batch = RecordBatch::try_new(schema.clone(), columns).context(NewRecordBatchSnafu)?;
    project_series(batch, request)
}

fn project_series(mut batch: RecordBatch, request: &SeriesReadRequest) -> Result<RecordBatch> {
    let schema = batch.schema();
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
    let projection = projection_indices(&schema, &request.projection)?;
    batch.project(&projection).context(ComputeArrowSnafu)
}

/// Reopens the pinned memtable range for independent selected-series reads. Discovery
/// projects only keys at this boundary; no rows are merged or deduplicated before the
/// prepared source combines memory and persisted samples.
struct NarthexMemtableReader {
    encoded: Option<crate::series_index::samples::bulk::NarthexBulkPart>,
    range: crate::memtable::MemtableRange,
    schema: SchemaRef,
}

impl NarthexMemtableReader {
    /// Reads candidate series keys without applying sample row visibility.
    fn read_series_keys(
        &self,
        table_id: Option<u32>,
        memory_pool: Option<Arc<dyn datafusion::execution::memory_pool::MemoryPool>>,
    ) -> Result<BoxStream<'static, Result<ExactSeriesKey>>> {
        let stream = self.read(SamplesReadRequest {
            selection: crate::series_index::format::SampleSelection::LegacyKeys,
            table_id,
            memory_pool,
            ..Default::default()
        })?;
        Ok(Box::pin(stream.and_then(|batch| async move {
            batch
                .into_key()
                .ok_or_else(|| invalid("expected a series discovery key"))
        })))
    }
}

impl SamplesFormatReader for NarthexMemtableReader {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    fn read(
        &self,
        request: SamplesReadRequest,
    ) -> Result<BoxStream<'static, Result<SamplesBatch>>> {
        if let Some(part) = &self.encoded {
            let projection = projection_indices(&self.schema, &request.projection)?;
            let schema = Arc::new(
                self.schema
                    .project(&projection)
                    .context(ComputeArrowSnafu)?,
            );
            return Ok(Box::pin(futures::stream::iter(
                part.selected(schema, request),
            )));
        }
        if request.projection.is_empty()
            && let Some(keys) = self.range.primary_keys()
        {
            return Ok(Box::pin(async_stream::try_stream! {
                let schema = Arc::new(Schema::empty());
                for bytes in keys {
                    let (table_id, tsid) = mito_codec::row_converter::sparse::read_prevalidated_series_ids(&bytes)
                        .ok_or_else(|| invalid("truncated raw series ID"))?;
                    let key = ExactSeriesKey::from_encoded(crate::series_index::MetricSeriesId { table_id, tsid }, bytes);
                    if request.includes(key.id()) {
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
            for batch in iter {
                let batch = batch?;
                let keys = batch.column_by_name(store_api::storage::consts::PRIMARY_KEY_COLUMN_NAME)
                    .ok_or_else(|| invalid("narthex memtable requires a primary key"))?;
                let ids = crate::series_index::samples::SampleIds::new(keys.as_ref())?;
                let projection = projection_indices(batch.schema_ref(), &request.projection)?;
                let projected = batch.project(&projection).context(ComputeArrowSnafu)?;
                let mut start = 0;
                while start < batch.num_rows() {
                    let (id, end) = ids.run(start, batch.num_rows())?;
                    if request.includes(id) {
                        yield SamplesBatch::Metric { batch: projected.slice(start, end-start), id };
                    }
                    start = end;
                }
            }
        }))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, Mutex};

    use api::v1::value::ValueData;
    use datafusion::execution::memory_pool::{GreedyMemoryPool, MemoryPool};
    use datatypes::arrow::array::AsArray;
    use datatypes::arrow::datatypes::UInt64Type;
    use object_store::layers::mock::{self, MockLayerBuilder, oio};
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
    fn sparse_projection_keeps_filter_tags_only_until_filtering() {
        use common_recordbatch::filter::SimpleFilterEvaluator;
        use datafusion_expr::{col, lit};
        let tag = |name, id| crate::sst::with_field_id(Field::new(name, DataType::Utf8, true), id);
        let schema = Schema::new(vec![
            Field::new(TABLE_ID_COLUMN, DataType::UInt32, false),
            Field::new(TSID_COLUMN, DataType::UInt64, false),
            Field::new(ROW_COUNT_COLUMN, DataType::UInt64, false),
            tag("unused", 0),
            tag("host", 1),
            tag("zone", 2),
        ]);
        let request = SeriesReadRequest {
            projection: vec!["host".into(), TSID_COLUMN.into()],
            filters: vec![SimpleFilterEvaluator::try_new(&col("zone").eq(lit("west"))).unwrap()],
            ..Default::default()
        };
        let (schema, tags) = sparse_projection(&schema, &request).unwrap();
        assert_eq!(tags, [1, 2]);
        assert!(schema.index_of("unused").is_err());
        let keys = ["east", "west"]
            .into_iter()
            .enumerate()
            .map(|(i, zone)| {
                let mut bytes = Vec::new();
                SparsePrimaryKeyCodec::schemaless()
                    .encode_raw(
                        10,
                        i as u64,
                        [(1, b"api".as_slice()), (2, zone.as_bytes())],
                        &mut bytes,
                    )
                    .unwrap();
                ExactSeriesKey::from_sparse_key(
                    &bytes,
                    &mut mito_codec::row_converter::SparseOffsetsCache::new(),
                )
                .unwrap()
            })
            .collect::<Vec<_>>();
        let batch = series_batch(&schema, &tags, &keys, &request).unwrap();
        assert_eq!(batch.num_columns(), 2);
        assert_eq!(batch.num_rows(), 1);
        assert_eq!(batch.column(1).as_primitive::<UInt64Type>().value(0), 1);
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

    #[tokio::test]
    async fn metadata_only_tags_evaluate_live_indexes_and_fall_back_incompletely() {
        use common_time::Timestamp;
        use common_time::range::TimestampRange;
        use datafusion_common::ScalarValue;
        use datafusion_expr::{Operator, binary_expr, col, lit};
        use datatypes::arrow::array::StringArray;
        use store_api::storage::ColumnId;

        use crate::read::flat_projection::FlatProjectionMapper;
        use crate::read::scan_region::{PredicateGroup, ScanInput};

        let reads = Arc::new(Mutex::new(Vec::new()));
        let deny_samples = Arc::new(AtomicBool::new(false));
        let observed = reads.clone();
        let deny = deny_samples.clone();
        let layer = MockLayerBuilder::default()
            .reader_factory(Arc::new(move |path, _, inner| {
                observed.lock().unwrap().push(path.to_owned());
                if deny.load(Ordering::SeqCst) && path.ends_with(".samples") {
                    Box::new(DeniedRead)
                } else {
                    inner
                }
            }))
            .build()
            .unwrap();
        let mut env = TestEnv::new().await.with_mock_layer(layer);
        let engine = env
            .create_engine(MitoConfig {
                experimental_series_index_maintenance_interval: std::time::Duration::from_secs(
                    3600,
                ),
                min_compaction_interval: std::time::Duration::from_secs(3600),
                ..Default::default()
            })
            .await;
        let region_id = RegionId::new(10836, 0);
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
        let metadata = region.version().metadata.clone();
        let write = |table: u32, tsid: u64, tag: &str, ts: i64| {
            let key = new_sparse_primary_key(&[tag], &metadata, table, tsid);
            let RegionRequest::Put(put) = sparse_metric_put(key, ts, Some(1.0)) else {
                unreachable!();
            };
            put
        };
        for (table, tsid, tag, ts) in [
            (10u32, 1u64, "a", 1000i64),
            (11, 2, "b", 1000),
            (12, 4, "d", 1000),
        ] {
            let put = write(table, tsid, tag, ts);
            engine
                .handle_request(region_id, RegionRequest::Put(put))
                .await
                .unwrap();
        }
        flush_region(&engine, region_id, None).await;
        for (table, tsid, tag, ts) in [(10u32, 3u64, "c", 5000i64), (13, 5, "c", 5000)] {
            let put = write(table, tsid, tag, ts);
            engine
                .handle_request(region_id, RegionRequest::Put(put))
                .await
                .unwrap();
        }
        flush_region(&engine, region_id, None).await;
        let version = region.version();
        let files = version
            .ssts
            .levels()
            .iter()
            .flat_map(|level| level.files())
            .cloned()
            .collect::<Vec<_>>();
        assert_eq!(2, files.len());
        let indexes = version
            .ssts
            .series_indexes()
            .values()
            .cloned()
            .collect::<Vec<_>>();
        assert_eq!(2, indexes.len());
        deny_samples.store(true, Ordering::SeqCst);
        reads.lock().unwrap().clear();
        let time_name = metadata.time_index_column().column_schema.name.clone();
        let time_lit = |value: i64| lit(ScalarValue::TimestampMillisecond(Some(value), None));
        let time_range = TimestampRange::new_inclusive(
            Some(Timestamp::new_millisecond(1000)),
            Some(Timestamp::new_millisecond(5000)),
        );
        let tag_id: ColumnId = metadata.column_by_name("tag_0").unwrap().column_id;
        let make_context = |predicates: Vec<datafusion_expr::Expr>,
                            indexes: Vec<crate::sst::file::FileHandle>| {
            let mapper = FlatProjectionMapper::new(&metadata, vec![]).unwrap();
            let input = ScanInput::builder(region.access_layer.clone(), mapper)
                .with_files(files.clone())
                .with_merge_mode(version.options.merge_mode())
                .with_narthex_format(true)
                .with_narthex_series_indexes(indexes)
                .with_time_range(Some(time_range))
                .with_predicate(PredicateGroup::new(&metadata, &predicates).unwrap())
                .build();
            StreamContext::seq_scan_ctx(input)
        };
        let tag_rows = |batches: &[LiveSeriesTagBatch]| {
            let mut rows = Vec::new();
            for materialized in batches {
                let batch = &materialized.batch;
                let tables = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<UInt32Array>()
                    .unwrap();
                let tags = batch
                    .column(1)
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap();
                for row in 0..batch.num_rows() {
                    rows.push((tables.value(row), tags.value(row).to_string()));
                }
            }
            rows
        };
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(1024 * 1024));
        let max_bytes = 1024 * 1024;

        let context = make_context(
            vec![
                col(time_name.as_str()).gt_eq(time_lit(1000)),
                col(time_name.as_str()).lt_eq(time_lit(5000)),
                col("tag_0").eq(lit("a")),
            ],
            indexes.clone(),
        );
        let ranges = context.partition_ranges();
        let materialized = read_live_series_tags(&context, &ranges, &[tag_id], &pool, max_bytes)
            .await
            .unwrap()
            .expect("both windows are covered by live indexes");
        assert_eq!(pool.reserved(), materialized.reservation.size());
        assert!(materialized.reservation.size() > 0);
        let LiveSeriesTagBatches {
            batches,
            reservation,
        } = materialized;
        assert_eq!(vec![(10, "a".to_string())], tag_rows(&batches));
        drop(batches);
        drop(reservation);
        assert_eq!(0, pool.reserved());
        assert!(
            read_live_series_tags(&context, &ranges, &[tag_id], &pool, 1)
                .await
                .unwrap()
                .is_none(),
            "the materialization cap must refuse before retaining"
        );
        assert_eq!(0, pool.reserved());
        let tiny: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(1));
        assert!(
            read_live_series_tags(&context, &ranges, &[tag_id], &tiny, max_bytes)
                .await
                .unwrap()
                .is_none(),
            "a bounded pool must refuse before retaining"
        );
        assert_eq!(0, tiny.reserved());

        let context = make_context(
            vec![
                col(time_name.as_str()).gt_eq(time_lit(1000)),
                col(time_name.as_str()).lt_eq(time_lit(5000)),
                col(TABLE_ID_COLUMN).eq(lit(10u32)),
            ],
            indexes.clone(),
        );
        let ranges = context.partition_ranges();
        let materialized = read_live_series_tags(&context, &ranges, &[tag_id], &pool, max_bytes)
            .await
            .unwrap()
            .expect("table filter is evaluated from the index");
        let LiveSeriesTagBatches {
            batches,
            reservation,
        } = materialized;
        assert_eq!(pool.reserved(), reservation.size());
        let mut rows = tag_rows(&batches);
        rows.sort_unstable();
        assert_eq!(vec![(10, "a".to_string()), (10, "c".to_string())], rows);
        drop(batches);
        drop(reservation);
        assert_eq!(0, pool.reserved());

        let context = make_context(
            vec![
                col(time_name.as_str()).gt_eq(time_lit(1000)),
                col(time_name.as_str()).lt_eq(time_lit(5000)),
                col(TABLE_ID_COLUMN)
                    .eq(lit(10u32))
                    .or(col(TABLE_ID_COLUMN).eq(lit(11u32))),
            ],
            indexes.clone(),
        );
        assert!(has_allowed_table_id_filter(&context, &[10, 11]));
        assert!(!has_allowed_table_id_filter(&context, &[10]));
        assert!(!has_allowed_table_id_filter(&context, &[]));
        assert!(!has_allowed_table_id_filter(&context, &[10, 11, 12]));
        assert!(!has_exact_table_id_filter(&context, 10));
        let ranges = context.partition_ranges();
        let materialized = read_live_series_tags(&context, &ranges, &[tag_id], &pool, max_bytes)
            .await
            .unwrap()
            .expect("allowed table ids are evaluated from the index");
        let LiveSeriesTagBatches {
            batches,
            reservation,
        } = materialized;
        assert_eq!(pool.reserved(), reservation.size());
        let mut rows = tag_rows(&batches);
        rows.sort_unstable();
        assert_eq!(
            vec![
                (10, "a".to_string()),
                (10, "c".to_string()),
                (11, "b".to_string())
            ],
            rows,
            "the excluded third table must not leave the index read"
        );
        drop(batches);
        drop(reservation);
        assert_eq!(0, pool.reserved());

        let context = make_context(
            vec![
                col(time_name.as_str()).gt_eq(time_lit(1000)),
                col(time_name.as_str()).lt_eq(time_lit(5000)),
                col(TABLE_ID_COLUMN).in_list(
                    vec![lit(10u32), lit(11u32), lit(12u32), lit(14u32), lit(15u32)],
                    false,
                ),
            ],
            indexes.clone(),
        );
        assert!(has_allowed_table_id_filter(&context, &[10, 11, 12, 14, 15]));
        assert!(!has_allowed_table_id_filter(&context, &[10, 11, 12]));
        assert!(!has_allowed_table_id_filter(&context, &[]));
        assert!(!has_allowed_table_id_filter(
            &context,
            &[10, 11, 12, 13, 14, 15]
        ));
        assert!(!has_exact_table_id_filter(&context, 10));
        let ranges = context.partition_ranges();
        let materialized = read_live_series_tags(&context, &ranges, &[tag_id], &pool, max_bytes)
            .await
            .unwrap()
            .expect("native IN lists are evaluated from the index");
        let LiveSeriesTagBatches {
            batches,
            reservation,
        } = materialized;
        assert_eq!(pool.reserved(), reservation.size());
        let mut rows = tag_rows(&batches);
        rows.sort_unstable();
        assert_eq!(
            vec![
                (10, "a".to_string()),
                (10, "c".to_string()),
                (11, "b".to_string()),
                (12, "d".to_string())
            ],
            rows,
            "the excluded same-tag third table must not leave the index read"
        );
        drop(batches);
        drop(reservation);
        assert_eq!(0, pool.reserved());

        let context = make_context(
            vec![
                col(time_name.as_str()).gt_eq(time_lit(1000)),
                col(time_name.as_str()).lt_eq(time_lit(5000)),
                col("tag_0").eq(lit("c")),
                col(TABLE_ID_COLUMN).in_list(
                    vec![lit(10u32), lit(11u32), lit(12u32), lit(14u32), lit(15u32)],
                    false,
                ),
            ],
            indexes.clone(),
        );
        assert!(has_allowed_table_id_filter(&context, &[10, 11, 12, 14, 15]));
        let ranges = context.partition_ranges();
        let materialized = read_live_series_tags(&context, &ranges, &[tag_id], &pool, max_bytes)
            .await
            .unwrap()
            .expect("native IN lists share the label filter on the index");
        let LiveSeriesTagBatches {
            batches,
            reservation,
        } = materialized;
        assert_eq!(pool.reserved(), reservation.size());
        assert_eq!(vec![(10, "c".to_string())], tag_rows(&batches));
        drop(batches);
        drop(reservation);
        assert_eq!(0, pool.reserved());

        let context = make_context(
            vec![
                col(time_name.as_str()).gt_eq(time_lit(1000)),
                col(time_name.as_str()).lt_eq(time_lit(5000)),
                col(TABLE_ID_COLUMN).in_list(vec![lit(10u32)], false),
            ],
            indexes.clone(),
        );
        assert!(has_exact_table_id_filter(&context, 10));
        assert!(!has_exact_table_id_filter(&context, 11));

        for filters in [
            vec![col(TABLE_ID_COLUMN).in_list(vec![lit(10u32), lit(11u32)], true)],
            vec![col(TABLE_ID_COLUMN).in_list(Vec::<Expr>::new(), false)],
            vec![
                col(TABLE_ID_COLUMN)
                    .in_list(vec![lit(10u32), lit(ScalarValue::UInt32(None))], false),
            ],
            vec![col(TABLE_ID_COLUMN).in_list(vec![lit(10u32), lit(11i64)], false)],
            vec![col(TABLE_ID_COLUMN).in_list(vec![lit(10u32), col("tag_0")], false)],
            vec![
                col(TABLE_ID_COLUMN)
                    .in_list(vec![lit(10u32), lit(11u32)], false)
                    .or(col("tag_0").eq(lit("a"))),
            ],
        ] {
            let mut predicates = vec![
                col(time_name.as_str()).gt_eq(time_lit(1000)),
                col(time_name.as_str()).lt_eq(time_lit(5000)),
            ];
            predicates.extend(filters.clone());
            let context = make_context(predicates, indexes.clone());
            assert!(
                !has_allowed_table_id_filter(&context, &[10, 11]),
                "{filters:?}"
            );
            assert!(!has_exact_table_id_filter(&context, 10), "{filters:?}");
            let ranges = context.partition_ranges();
            assert!(
                read_live_series_tags(&context, &ranges, &[tag_id], &pool, max_bytes)
                    .await
                    .unwrap()
                    .is_none(),
                "unsupported native IN shapes must fall back to the ordinary scan: {filters:?}"
            );
        }
        for filters in [
            vec![
                col(TABLE_ID_COLUMN).in_list(vec![lit(10u32), lit(11u32)], false),
                col(TABLE_ID_COLUMN).eq(lit(12u32)),
            ],
            vec![
                col(TABLE_ID_COLUMN)
                    .in_list(vec![lit(10u32), lit(11u32)], false)
                    .or(col(TABLE_ID_COLUMN).eq(lit(12u32))),
            ],
        ] {
            let mut predicates = vec![
                col(time_name.as_str()).gt_eq(time_lit(1000)),
                col(time_name.as_str()).lt_eq(time_lit(5000)),
            ];
            predicates.extend(filters.clone());
            let context = make_context(predicates, indexes.clone());
            assert!(
                !has_allowed_table_id_filter(&context, &[10, 11]),
                "{filters:?}"
            );
            assert!(!has_exact_table_id_filter(&context, 10), "{filters:?}");
        }
        assert_eq!(0, pool.reserved());

        let context = make_context(
            vec![
                col(time_name.as_str()).gt_eq(time_lit(1000)),
                col(time_name.as_str()).lt_eq(time_lit(5000)),
                col(TABLE_ID_COLUMN).eq(lit(10u32)),
                col(TABLE_ID_COLUMN).eq(lit(10u32)),
            ],
            indexes.clone(),
        );
        assert!(!has_exact_table_id_filter(&context, 10));
        assert!(!has_allowed_table_id_filter(&context, &[10]));

        let context = make_context(
            vec![
                col(time_name.as_str()).gt_eq(time_lit(1000)),
                col(time_name.as_str()).lt_eq(time_lit(5000)),
                binary_expr(col("tag_0"), Operator::RegexMatch, lit("^(a|b)$")),
            ],
            indexes.clone(),
        );
        let ranges = context.partition_ranges();
        let materialized = read_live_series_tags(&context, &ranges, &[tag_id], &pool, max_bytes)
            .await
            .unwrap()
            .expect("one tag predicate matches both logical tables from the index");
        let LiveSeriesTagBatches {
            batches,
            reservation,
        } = materialized;
        assert_eq!(pool.reserved(), reservation.size());
        assert!(reservation.size() > 0);
        let mut rows = tag_rows(&batches);
        rows.sort_unstable();
        assert_eq!(vec![(10, "a".to_string()), (11, "b".to_string())], rows);
        drop(batches);
        drop(reservation);
        assert_eq!(0, pool.reserved());

        let context = make_context(
            vec![
                col(time_name.as_str()).gt_eq(time_lit(1000)),
                col(time_name.as_str()).lt_eq(time_lit(5000)),
                col("field_0").gt(lit(0.0)),
            ],
            indexes.clone(),
        );
        let ranges = context.partition_ranges();
        assert!(
            read_live_series_tags(&context, &ranges, &[tag_id], &pool, max_bytes)
                .await
                .unwrap()
                .is_none()
        );
        assert_eq!(0, pool.reserved());

        let context = make_context(
            vec![
                col(time_name.as_str()).gt_eq(time_lit(1000)),
                col(time_name.as_str()).lt_eq(time_lit(5000)),
            ],
            vec![indexes[0].clone()],
        );
        let ranges = context.partition_ranges();
        assert!(
            read_live_series_tags(&context, &ranges, &[tag_id], &pool, max_bytes)
                .await
                .unwrap()
                .is_none(),
            "an uncovered sample window must fall back"
        );
        assert_eq!(0, pool.reserved());

        {
            let paths = reads.lock().unwrap();
            assert!(
                paths.iter().any(|path| path.ends_with(".series")),
                "the metadata-only read must reach the live series index: {paths:?}"
            );
            assert!(
                paths.iter().all(|path| !path.ends_with(".samples")),
                "metadata-only tag evaluation must not read samples: {paths:?}"
            );
        }
        let store = region.access_layer.object_store().clone();
        let region_dir = region.access_layer.build_region_dir(region_id);
        let error = SamplesReader::open(store.clone(), files[0].clone(), &region_dir)
            .await
            .err()
            .expect("the guard must reject a sample open");
        assert!(
            matches!(
                &error,
                crate::error::Error::OpenDal { error, .. }
                    if error.kind() == object_store::ErrorKind::PermissionDenied
            ),
            "unexpected sample open error: {error:?}"
        );
        assert!(
            reads
                .lock()
                .unwrap()
                .iter()
                .any(|path| path.ends_with(".samples")),
            "the guard must observe the rejected sample open"
        );
        deny_samples.store(false, Ordering::SeqCst);
        SamplesReader::open(store, files[0].clone(), &region_dir)
            .await
            .expect("the flushed sample artifact is readable once the guard is lifted");
        engine.stop().await.unwrap();
    }

    #[tokio::test]
    async fn metadata_only_tags_read_selected_memtable_keys_without_samples() {
        use datafusion_common::ScalarValue;
        use datafusion_expr::{Operator, binary_expr, col, lit};
        use datatypes::arrow::array::{Array, StringArray, UInt32Array};
        use store_api::region_engine::RegionScanner;
        use store_api::storage::ScanRequest;

        let reads = Arc::new(Mutex::new(Vec::new()));
        let deny_samples = Arc::new(AtomicBool::new(false));
        let observed = reads.clone();
        let deny = deny_samples.clone();
        let layer = MockLayerBuilder::default()
            .reader_factory(Arc::new(move |path, _, inner| {
                observed.lock().unwrap().push(path.to_owned());
                if deny.load(Ordering::SeqCst) && path.ends_with(".samples") {
                    Box::new(DeniedRead)
                } else {
                    inner
                }
            }))
            .build()
            .unwrap();
        let mut env = TestEnv::new().await.with_mock_layer(layer);
        let engine = env
            .create_engine(MitoConfig {
                experimental_series_index_maintenance_interval: std::time::Duration::from_secs(
                    3600,
                ),
                min_compaction_interval: std::time::Duration::from_secs(3600),
                ..Default::default()
            })
            .await;
        let region_id = RegionId::new(10837, 0);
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
        let metadata = region.version().metadata.clone();
        let write = |table: u32, tsid: u64, tags: &[&str], ts: i64| {
            let key = new_sparse_primary_key(tags, &metadata, table, tsid);
            let RegionRequest::Put(put) = sparse_metric_put(key, ts, Some(1.0)) else {
                unreachable!();
            };
            put
        };
        for (table, tsid, tags, ts) in [
            (10u32, 1u64, &["a"][..], 1000i64),
            (11, 2, &["a"][..], 1000),
        ] {
            let put = write(table, tsid, tags, ts);
            engine
                .handle_request(region_id, RegionRequest::Put(put))
                .await
                .unwrap();
        }
        flush_region(&engine, region_id, None).await;
        deny_samples.store(true, Ordering::SeqCst);
        reads.lock().unwrap().clear();
        for (table, tsid, tags, ts) in [
            (10u32, 3u64, &["c"][..], 2000i64),
            (10, 4, &[] as &[&str], 2000),
            (11, 5, &["c"][..], 2000),
        ] {
            let put = write(table, tsid, tags, ts);
            engine
                .handle_request(region_id, RegionRequest::Put(put))
                .await
                .unwrap();
        }
        let tag_id: ColumnId = metadata.column_by_name("tag_0").unwrap().column_id;
        let time_name = metadata.time_index_column().column_schema.name.clone();
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(1024 * 1024));
        let max_bytes = 1024 * 1024;
        let tag_rows = |batches: &[LiveSeriesTagBatch]| {
            let mut rows = Vec::new();
            for materialized in batches {
                let batch = &materialized.batch;
                let tables = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<UInt32Array>()
                    .unwrap();
                let tags = batch
                    .column(1)
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap();
                for row in 0..batch.num_rows() {
                    rows.push((
                        tables.value(row),
                        (!tags.is_null(row)).then(|| tags.value(row).to_string()),
                    ));
                }
            }
            rows
        };

        let mut scanner = engine
            .handle_query(
                region_id,
                ScanRequest {
                    filters: vec![col(TABLE_ID_COLUMN).eq(lit(10u32))],
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        scanner.set_logical_region(true);
        let materialized = scanner
            .read_live_series_tags(&[tag_id], 10, &pool, max_bytes)
            .await
            .unwrap()
            .expect("flushed indexes and unflushed memtable keys answer the metadata scan");
        let LiveSeriesTagBatches {
            batches,
            reservation,
        } = materialized;
        assert_eq!(pool.reserved(), reservation.size());
        let mut rows = tag_rows(&batches);
        rows.sort();
        assert_eq!(
            vec![
                (10u32, None),
                (10, Some("a".to_string())),
                (10, Some("c".to_string()))
            ],
            rows,
            "unflushed keys and the flushed index answer together; the other table is not selected"
        );
        drop(batches);
        drop(reservation);
        assert_eq!(0, pool.reserved());

        let mut scanner = engine
            .handle_query(
                region_id,
                ScanRequest {
                    filters: vec![
                        col(TABLE_ID_COLUMN).eq(lit(10u32)),
                        col("tag_0").is_null().or(col("tag_0").not_eq(lit("a"))),
                    ],
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        scanner.set_logical_region(true);
        let materialized = scanner
            .read_live_series_tags(&[tag_id], 10, &pool, max_bytes)
            .await
            .unwrap()
            .expect("the matcher accepts the missing tag");
        let LiveSeriesTagBatches {
            batches,
            reservation,
        } = materialized;
        assert_eq!(pool.reserved(), reservation.size());
        let mut rows = tag_rows(&batches);
        rows.sort();
        assert_eq!(vec![(10u32, None), (10, Some("c".to_string()))], rows);
        drop(batches);
        drop(reservation);
        assert_eq!(0, pool.reserved());

        let mut scanner = engine
            .handle_query(
                region_id,
                ScanRequest {
                    filters: vec![
                        col(TABLE_ID_COLUMN).eq(lit(10u32)),
                        col("tag_0").not_eq(lit("a")),
                    ],
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        scanner.set_logical_region(true);
        let materialized = scanner
            .read_live_series_tags(&[tag_id], 10, &pool, max_bytes)
            .await
            .unwrap()
            .expect("a bare inequality keeps SQL null semantics for the missing tag");
        let LiveSeriesTagBatches {
            batches,
            reservation,
        } = materialized;
        let rows = tag_rows(&batches);
        assert_eq!(vec![(10u32, Some("c".to_string()))], rows);
        drop(batches);
        drop(reservation);
        assert_eq!(0, pool.reserved());

        let mut scanner = engine
            .handle_query(
                region_id,
                ScanRequest {
                    filters: vec![
                        col(TABLE_ID_COLUMN).eq(lit(10u32)),
                        binary_expr(col("tag_0"), Operator::RegexMatch, lit("^(a|c)$")),
                    ],
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        scanner.set_logical_region(true);
        let materialized = scanner
            .read_live_series_tags(&[tag_id], 10, &pool, max_bytes)
            .await
            .unwrap()
            .expect("the regex matcher evaluates the decoded memtable tags");
        let LiveSeriesTagBatches {
            batches,
            reservation,
        } = materialized;
        let mut rows = tag_rows(&batches);
        rows.sort();
        assert_eq!(
            vec![(10u32, Some("a".to_string())), (10, Some("c".to_string()))],
            rows
        );
        drop(batches);
        drop(reservation);
        assert_eq!(0, pool.reserved());

        let mut scanner = engine
            .handle_query(
                region_id,
                ScanRequest {
                    filters: vec![col(TABLE_ID_COLUMN).eq(lit(10u32))],
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        scanner.set_logical_region(true);
        let materialized = scanner
            .read_live_series_tags(&[], 10, &pool, max_bytes)
            .await
            .unwrap()
            .expect("zero tags project the table id from both sources");
        let LiveSeriesTagBatches {
            batches,
            reservation,
        } = materialized;
        assert!(
            batches
                .iter()
                .all(|batch| batch.batch.schema().fields().len() == 1)
        );
        let mut count = 0;
        for materialized in &batches {
            let batch = &materialized.batch;
            let tables = batch
                .column(0)
                .as_any()
                .downcast_ref::<UInt32Array>()
                .unwrap();
            for row in 0..batch.num_rows() {
                assert_eq!(tables.value(row), 10);
                count += 1;
            }
        }
        assert_eq!(3, count);
        drop(batches);
        drop(reservation);
        assert_eq!(0, pool.reserved());

        let mut scanner = engine
            .handle_query(
                region_id,
                ScanRequest {
                    filters: vec![col(TABLE_ID_COLUMN).eq(lit(10u32))],
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        scanner.set_logical_region(true);
        assert!(
            scanner
                .read_live_series_tags(&[tag_id], 10, &pool, 1)
                .await
                .unwrap()
                .is_none(),
            "the cap must refuse retained memtable tag batches"
        );
        assert_eq!(0, pool.reserved());
        let tiny: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(1));
        assert!(
            scanner
                .read_live_series_tags(&[tag_id], 10, &tiny, max_bytes)
                .await
                .unwrap()
                .is_none(),
            "a bounded pool must refuse before retaining memtable tag batches"
        );
        assert_eq!(0, tiny.reserved());

        let time_filter =
            col(time_name.as_str()).not_eq(lit(ScalarValue::TimestampMillisecond(Some(0), None)));
        let mut scanner = engine
            .handle_query(
                region_id,
                ScanRequest {
                    filters: vec![col(TABLE_ID_COLUMN).eq(lit(10u32)), time_filter],
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        scanner.set_logical_region(true);
        assert!(
            scanner
                .read_live_series_tags(&[tag_id], 10, &pool, max_bytes)
                .await
                .unwrap()
                .is_none(),
            "an unproven time-only conjunct must refuse even with memtable sources"
        );
        assert_eq!(0, pool.reserved());

        let mut scanner = engine
            .handle_query(
                region_id,
                ScanRequest {
                    filters: vec![
                        col(TABLE_ID_COLUMN).in_list(vec![lit(10u32), lit(11u32)], false),
                    ],
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        scanner.set_logical_region(true);
        let materialized = scanner
            .read_live_series_tags_by_table_ids(&[tag_id], &[10u32, 11u32], &pool, max_bytes)
            .await
            .unwrap()
            .expect("native UInt32 IN answer from indexes and memtable keys");
        let LiveSeriesTagBatches {
            batches,
            reservation,
        } = materialized;
        assert_eq!(pool.reserved(), reservation.size());
        let mut rows = tag_rows(&batches);
        rows.sort();
        assert_eq!(
            vec![
                (10u32, None),
                (10, Some("a".to_string())),
                (10, Some("c".to_string())),
                (11, Some("a".to_string())),
                (11, Some("c".to_string()))
            ],
            rows
        );
        drop(batches);
        drop(reservation);
        assert_eq!(0, pool.reserved());
        assert!(
            scanner
                .read_live_series_tags_by_table_ids(&[tag_id], &[10u32], &pool, max_bytes)
                .await
                .unwrap()
                .is_none(),
            "an allowed table id set that does not match the IN restriction must refuse"
        );
        assert_eq!(0, pool.reserved());

        {
            let paths = reads.lock().unwrap();
            assert!(
                paths.iter().any(|path| path.ends_with(".series")),
                "the mixed metadata read must reach the live series index: {paths:?}"
            );
            assert!(
                paths.iter().all(|path| !path.ends_with(".samples")),
                "the mixed metadata read must not read samples: {paths:?}"
            );
        }
        deny_samples.store(false, Ordering::SeqCst);
        engine.stop().await.unwrap();
    }

    struct DeniedRead;

    impl mock::Read for DeniedRead {
        async fn open(
            &self,
            _: mock::BytesRange,
        ) -> mock::Result<(mock::RpRead, Box<dyn oio::ReadStreamDyn>)> {
            Err(mock::Error::new(
                mock::ErrorKind::PermissionDenied,
                "test guard denies .samples reads",
            ))
        }

        async fn read(&self, _: mock::BytesRange) -> mock::Result<(mock::RpRead, mock::Buffer)> {
            Err(mock::Error::new(
                mock::ErrorKind::PermissionDenied,
                "test guard denies .samples reads",
            ))
        }
    }
}
