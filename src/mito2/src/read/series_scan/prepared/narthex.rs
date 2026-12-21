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

use datatypes::arrow::array::{ArrayRef, StringBuilder, UInt32Array, UInt64Array};
use datatypes::arrow::compute::filter_record_batch;
use datatypes::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datatypes::arrow::record_batch::RecordBatch;
use datatypes::value::Value;
use futures::{StreamExt, TryStreamExt, stream, stream::BoxStream};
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
    FormatReader, MergeSamples, PutSequence, SamplesBatch, SamplesFormatReader, SamplesReadRequest,
    SeriesReadRequest, TableIdSelection,
};
use crate::series_index::identity::ExactSeriesKey;
use crate::series_index::samples::reader::SamplesReader;
use crate::sst::file::overlaps;
use store_api::metric_engine_consts::{
    DATA_SCHEMA_TABLE_ID_COLUMN_NAME as TABLE_ID_COLUMN,
    DATA_SCHEMA_TSID_COLUMN_NAME as TSID_COLUMN,
};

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
            .read_series_keys(request.table_ids.clone(), Some(self.pool.clone()))?;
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
        table_ids: TableIdSelection,
        memory_pool: Option<Arc<dyn datafusion::execution::memory_pool::MemoryPool>>,
    ) -> Result<BoxStream<'static, Result<ExactSeriesKey>>> {
        let stream = self.read(SamplesReadRequest {
            selection: crate::series_index::format::SampleSelection::LegacyKeys,
            table_ids,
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
    use api::v1::value::ValueData;
    use datafusion_expr::{col, lit};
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

    fn series_schema() -> Schema {
        Schema::new(vec![
            Field::new(TABLE_ID_COLUMN, DataType::UInt32, false),
            Field::new(TSID_COLUMN, DataType::UInt64, false),
            Field::new(ROW_COUNT_COLUMN, DataType::UInt64, false),
            Field::new("tag_0", DataType::Utf8, true),
        ])
    }

    #[test]
    fn table_id_in_list_extracts_exact_table_restriction_for_both_expression_forms() {
        use datafusion_common::ScalarValue;

        let schema = series_schema();
        let table_id = col(TABLE_ID_COLUMN);
        let raw_in = table_id
            .clone()
            .in_list(vec![lit(11u32), lit(7u32), lit(11u32)], false);
        let rewritten = table_id
            .clone()
            .eq(lit(7u32))
            .or(table_id.clone().eq(lit(11u32)));
        let admitted = |request: &SeriesReadRequest| {
            [3u32, 7, 9, 11]
                .into_iter()
                .filter(|&table_id| request.table_ids.contains(table_id))
                .collect::<Vec<_>>()
        };

        for expr in [&raw_in, &rewritten] {
            let (request, _) = super::super::series_read_request(&schema, &[expr]);
            assert_eq!(vec![7, 11], admitted(&request));
        }

        for single in [
            table_id.clone().in_list(vec![lit(7u32)], false),
            table_id.clone().eq(lit(7u32)),
        ] {
            let (request, _) = super::super::series_read_request(&schema, &[&single]);
            assert_eq!(vec![7], admitted(&request));
        }

        for residual in [
            table_id.clone().in_list(Vec::new(), false),
            table_id
                .clone()
                .in_list(vec![lit(7u32), lit(ScalarValue::UInt32(None))], false),
        ] {
            let (request, accepted) = super::super::series_read_request(&schema, &[&residual]);
            assert_eq!(vec![3, 7, 9, 11], admitted(&request));
            assert_eq!(vec![false], accepted);
            assert!(request.filters.is_empty());
        }

        for unrestricted in [
            table_id.clone().in_list(vec![lit(7u32), lit(11u32)], true),
            table_id.clone().in_list(vec![col("tag_0")], false),
            col("tag_0").in_list(vec![lit("a")], false),
        ] {
            let (request, _) = super::super::series_read_request(&schema, &[&unrestricted]);
            assert_eq!(vec![3, 7, 9, 11], admitted(&request));
        }
    }

    #[test]
    fn table_id_in_list_does_not_widen_equality_in_either_order() {
        let schema = series_schema();
        let table_id = col(TABLE_ID_COLUMN);
        let equality = table_id.clone().eq(lit(7u32));
        let in_list = table_id
            .clone()
            .in_list(vec![lit(7u32), lit(9u32), lit(11u32)], false);
        for conjuncts in [[&equality, &in_list], [&in_list, &equality]] {
            let (request, accepted) = super::super::series_read_request(&schema, &conjuncts);
            assert_eq!(TableIdSelection::Singleton(7), request.table_ids);
            assert_eq!(vec![true, true], accepted);
            assert_eq!(2, request.filters.len());
            assert_eq!(2, request.filter_exprs.len());
            assert!(request.filter_exprs.contains(&equality));
            assert!(request.filter_exprs.contains(&in_list));
        }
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
