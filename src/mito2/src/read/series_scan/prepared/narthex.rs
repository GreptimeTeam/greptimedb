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

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::Arc;

use api::v1::SemanticType;
use datatypes::arrow::array::{ArrayRef, BooleanArray, StringArray, UInt32Array, UInt64Array};
use datatypes::arrow::compute::{cast, filter_record_batch};
use datatypes::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datatypes::arrow::record_batch::RecordBatch;
use datatypes::value::Value;
use futures::{TryStreamExt, stream::BoxStream};
use mito_codec::row_converter::{CompositeValues, PrimaryKeyCodec, SparsePrimaryKeyCodec};
use snafu::ResultExt;
use store_api::metadata::RegionMetadataRef;
use store_api::region_engine::PartitionRange;
use store_api::storage::consts::{ReservedColumnId, SEQUENCE_COLUMN_NAME};

use crate::error::{ComputeArrowSnafu, DecodeSnafu, NewRecordBatchSnafu, RecordBatchSnafu, Result};
use crate::read::scan_region::StreamContext;
use crate::read::series_scan::prepared::{PreparedSamplesSource, SeriesDiscovery, invalid};
use crate::series_index::ROW_COUNT_COLUMN;
use crate::series_index::format::{
    FormatReader, MergeSamples, SamplesBatch, SamplesFormatReader, SamplesReadRequest,
    SeriesReadRequest,
};
use crate::series_index::identity::ExactSeriesKey;
use crate::series_index::samples::reader::SamplesReader;
use crate::sst::file::{FileFormat, FileMeta, WindowSequence};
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
        // The samples cover the whole object; a reference the repartition narrowed may
        // read less, and the range travels with this handle rather than the object.
        let owned_range = file
            .meta_ref()
            .owned_range
            .as_deref()
            .filter(|range| !range_covers_object(file.meta_ref(), range))
            .map(|range| OwnedRangeFilter::try_new(range, context.input.region_metadata()))
            .transpose()?;
        let reader: Arc<dyn SamplesFormatReader> = Arc::new(NarthexSamplesReader {
            reader,
            sequence,
            owned_range,
        });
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
    /// The rows of this object the reference being read may see.
    owned_range: Option<OwnedRangeFilter>,
}

/// Applies one reference's `owned_range` to the batches read from its own object.
///
/// The samples cover every row of the object, while a repartition narrows the range of a
/// reference without rewriting it. The range therefore belongs to the handle being read,
/// not to the object: two regions may hold the same file under different ranges, so the
/// filter is built per reference and applied before several files' samples merge.
#[derive(Clone)]
struct OwnedRangeFilter {
    /// The columns the range references, typed as the region declares them.
    schema: SchemaRef,
    /// Where each schema field's values come from.
    inputs: Vec<OwnedRangeInput>,
    expr: Arc<dyn datafusion::physical_plan::PhysicalExpr>,
}

#[derive(Clone)]
enum OwnedRangeInput {
    /// The logical table id of the series, which samples keep outside their columns.
    TableId,
    /// A tag column, carried by the series key rather than by the sample rows.
    Tag(u32),
    /// A column the sample rows carry.
    Column(String),
}

impl OwnedRangeFilter {
    fn try_new(
        range: &partition::expr::PartitionExpr,
        metadata: &RegionMetadataRef,
    ) -> Result<Self> {
        let mut names = HashSet::new();
        range.collect_column_names(&mut names);
        let mut names = names.into_iter().collect::<Vec<_>>();
        names.sort_unstable();
        let mut fields = Vec::with_capacity(names.len());
        let mut inputs = Vec::with_capacity(names.len());
        for name in names {
            let column = metadata
                .column_by_name(&name)
                .ok_or_else(|| invalid(format!("unknown owned-range column {name}")))?;
            fields.push(Field::new(
                name.as_str(),
                datatypes::data_type::DataType::as_arrow_type(&column.column_schema.data_type),
                true,
            ));
            inputs.push(if column.column_id == ReservedColumnId::table_id() {
                OwnedRangeInput::TableId
            } else if column.semantic_type == SemanticType::Tag {
                OwnedRangeInput::Tag(column.column_id)
            } else {
                OwnedRangeInput::Column(name)
            });
        }
        let schema = Arc::new(Schema::new(fields));
        let expr = range
            .try_as_physical_expr(&schema)
            .map_err(|error| invalid(error.to_string()))?;
        Ok(Self {
            schema,
            inputs,
            expr,
        })
    }

    /// Drops the rows of `batch`, all of series `key`, that the reference does not own.
    fn filter(&self, batch: RecordBatch, key: &ExactSeriesKey) -> Result<RecordBatch> {
        // An empty projection is a discovery read: it exposes no sample columns, and the
        // rows it would carry are never returned to a caller.
        if batch.num_columns() == 0 {
            return Ok(batch);
        }
        let rows = batch.num_rows();
        let decoded = if self
            .inputs
            .iter()
            .any(|input| !matches!(input, OwnedRangeInput::Column(_)))
        {
            let codec = SparsePrimaryKeyCodec::schemaless();
            match codec.decode(key.bytes()).context(DecodeSnafu)? {
                CompositeValues::Sparse(values) => Some(values),
                _ => return Err(invalid("narthex samples require sparse keys")),
            }
        } else {
            None
        };
        let columns = self
            .schema
            .fields()
            .iter()
            .zip(&self.inputs)
            .map(|(field, input)| match input {
                OwnedRangeInput::TableId => {
                    Ok(Arc::new(UInt32Array::from(vec![key.id().table_id; rows])) as ArrayRef)
                }
                OwnedRangeInput::Tag(column_id) => {
                    let value = match decoded
                        .as_ref()
                        .map(|values| values.get_or_null(*column_id))
                    {
                        Some(Value::String(value)) => Some(value.as_utf8().to_owned()),
                        Some(Value::Null) | None => None,
                        Some(_) => return Err(invalid("narthex tags must be strings")),
                    };
                    Ok(Arc::new(StringArray::from(vec![value.as_deref(); rows])) as ArrayRef)
                }
                OwnedRangeInput::Column(name) => {
                    let array = batch.column_by_name(name).ok_or_else(|| {
                        invalid(format!("samples lack owned-range column {name}"))
                    })?;
                    if array.data_type() == field.data_type() {
                        Ok(array.clone())
                    } else {
                        cast(array, field.data_type()).context(ComputeArrowSnafu)
                    }
                }
            })
            .collect::<Result<Vec<_>>>()?;
        let columns = RecordBatch::try_new_with_options(
            self.schema.clone(),
            columns,
            &datatypes::arrow::record_batch::RecordBatchOptions::new().with_row_count(Some(rows)),
        )
        .context(NewRecordBatchSnafu)?;
        let mask = self
            .expr
            .evaluate(&columns)
            .and_then(|value| value.into_array(rows))
            .map_err(|error| invalid(error.to_string()))?;
        let mask = mask
            .as_any()
            .downcast_ref::<BooleanArray>()
            .ok_or_else(|| invalid("owned range must evaluate to booleans"))?;
        filter_record_batch(&batch, mask).context(ComputeArrowSnafu)
    }
}

/// Whether `range` admits every row the object holds, i.e. it repeats the file's own
/// domain: such a reference reads the whole object and needs no filter.
fn range_covers_object(file: &FileMeta, range: &partition::expr::PartitionExpr) -> bool {
    file.partition_expr
        .as_deref()
        .is_some_and(|domain| domain.exact_key() == range.exact_key())
}

impl SamplesFormatReader for NarthexSamplesReader {
    fn supports_page_batches(&self) -> bool {
        // A page batch carries its keys in a dictionary, so a per-reference range
        // cannot be applied row by row: a narrowed reference reads series blocks.
        self.owned_range.is_none() && self.reader.supports_page_batches()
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
                MergeSamples::ScalarPut { .. } => Err(invalid("unexpected scalar samples")),
            }
        })))
    }

    fn read_for_merge(
        &self,
        request: SamplesReadRequest,
        allow_scalar_put: bool,
    ) -> Result<BoxStream<'static, Result<MergeSamples>>> {
        // A narrowed reference filters the samples it reads by its own range, and a scalar
        // block carries no columns to filter row by row: like a page batch, it is only
        // readable by a reference that owns the whole object.
        let allow_scalar_put = allow_scalar_put && self.owned_range.is_none();
        let stream = self.reader.read_for_merge(request, allow_scalar_put)?;
        let sequence = self.sequence;
        let owned_range = self.owned_range.clone();
        if sequence.is_none() && owned_range.is_none() {
            return Ok(stream);
        }
        Ok(Box::pin(stream.and_then(move |mut samples| {
            let owned_range = owned_range.clone();
            async move {
                match &mut samples {
                    MergeSamples::Batch(batch) => {
                        if let Some(sequence) = sequence
                            && let Ok(index) = batch.schema().index_of(SEQUENCE_COLUMN_NAME)
                        {
                            let mut columns = batch.columns().to_vec();
                            columns[index] =
                                Arc::new(UInt64Array::from(vec![sequence; batch.num_rows()]));
                            *batch.batch_mut() = RecordBatch::try_new(batch.schema(), columns)
                                .context(NewRecordBatchSnafu)?;
                        }
                        if let Some(owned_range) = &owned_range
                            && let SamplesBatch::Series { batch: series, key } = batch
                        {
                            *series = owned_range.filter(series.clone(), key)?;
                        }
                    }
                    MergeSamples::ScalarPut { block, .. } => {
                        if owned_range.is_some() {
                            return Err(invalid("narrowed reference read scalar samples"));
                        }
                        if let Some(sequence) = sequence {
                            block.sequence = sequence;
                        }
                    }
                }
                Ok(samples)
            }
        })))
    }
}

/// A series index is optional: sample metadata already owns the full exact key. Empty
/// projection discovers keys without reading sample payloads. Actual sample reads enforce
/// time/sequence visibility, so discovery may conservatively retain empty series.
struct NarthexSeriesReader {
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
            schema,
            tags,
            samples,
            pool,
        })
    }
}

impl FormatReader for NarthexSeriesReader {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    fn read(&self, request: SeriesReadRequest) -> Result<BoxStream<'static, Result<RecordBatch>>> {
        let schema = self.schema.clone();
        let tags = self.tags.clone();
        let mut stream = self.samples.read(SamplesReadRequest {
            table_id: request.table_id,
            memory_pool: Some(self.pool.clone()),
            ..Default::default()
        })?;
        Ok(Box::pin(async_stream::try_stream! {
            let mut previous: Option<ExactSeriesKey> = None;
            let mut keys = Vec::with_capacity(1024);
            while let Some(samples) = stream.try_next().await? {
                let key = samples.into_key().ok_or_else(|| invalid("expected a series discovery key"))?;
                if previous.as_ref() == Some(&key) { continue; }
                previous = Some(key.clone());
                if request.ids.as_ref().is_some_and(|ids| !ids.contains(&key.id())) { continue; }
                keys.push(key);
                if keys.len() == 1024 {
                    yield series_batch(&schema, &tags, &keys, &request)?;
                    keys.clear();
                }
            }
            if !keys.is_empty() { yield series_batch(&schema, &tags, &keys, &request)?; }
        }))
    }
}

fn series_batch(
    schema: &SchemaRef,
    tags: &[(u32, String)],
    keys: &[ExactSeriesKey],
    request: &SeriesReadRequest,
) -> Result<RecordBatch> {
    let codec = SparsePrimaryKeyCodec::schemaless();
    let mut values = HashMap::<u32, Vec<Option<String>>>::new();
    for (id, _) in tags {
        values.insert(*id, Vec::with_capacity(keys.len()));
    }
    for key in keys {
        let CompositeValues::Sparse(decoded) = codec.decode(key.bytes()).context(DecodeSnafu)?
        else {
            return Err(invalid("narthex series requires sparse keys"));
        };
        for (id, column) in &mut values {
            column.push(match decoded.get_or_null(*id) {
                Value::String(value) => Some(value.as_utf8().to_owned()),
                Value::Null => None,
                _ => return Err(invalid("narthex series requires string tags")),
            });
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
    for (id, _) in tags {
        columns.push(Arc::new(StringArray::from(
            values
                .remove(id)
                .ok_or_else(|| invalid("missing narthex series tag"))?,
        )));
    }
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
                        && request.keys.as_ref().is_none_or(|keys| keys.contains(&key)) {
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
                        && request.keys.as_ref().is_none_or(|keys| keys.contains(&key)) {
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
            owned_range: None,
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
        let Some(MergeSamples::ScalarPut { block, .. }) = scalar.try_next().await.unwrap() else {
            panic!("expected a scalar Put block from the dense SST");
        };
        assert_eq!(block.sequence, 200);
        assert_eq!(block.time.as_ref(), &(3..28).collect::<Vec<_>>());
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
