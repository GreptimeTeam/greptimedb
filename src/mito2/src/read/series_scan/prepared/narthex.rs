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

use std::collections::BTreeSet;
use std::sync::Arc;

use datatypes::arrow::array::{ArrayRef, StringBuilder, UInt32Array, UInt64Array};
use datatypes::arrow::compute::filter_record_batch;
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
    FormatReader, MergeSamples, PutSequence, SamplesBatch, SamplesFormatReader, SamplesReadRequest,
    SeriesReadRequest, TableIdSelection,
};
use crate::series_index::identity::ExactSeriesKey;
use crate::series_index::samples::reader::SamplesReader;
use crate::sst::file::{FileTimeRange, overlaps};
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
        failed_range: FileTimeRange,
        samples: &[PreparedSamplesSource],
        metadata: &RegionMetadataRef,
        pool: &Arc<dyn datafusion::execution::memory_pool::MemoryPool>,
    ) -> Result<()> {
        // Several broken indexes can intersect the same samples file.
        for (_, i) in self
            .covered_samples
            .extract_if(.., |(range, _)| overlaps(&failed_range, range))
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
    let mut opened_ranges = Vec::new();
    let mut failed_ranges = Vec::new();
    for file in &context.input.narthex_series_indexes {
        let index_range = file.time_range();
        if !indices
            .iter()
            .any(|i| overlaps(&index_range, &context.input.files[*i].time_range()))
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
        match opened {
            Ok(reader) => {
                opened_ranges.push(index_range);
                series
                    .readers
                    .push_back((Box::new(reader), Some(index_range)));
            }
            Err(error) => {
                common_telemetry::warn!(
                    ?error,
                    index = ?file.file_id(),
                    "Failed to open series index, discovering keys from samples"
                );
                failed_ranges.push(index_range);
            }
        }
    }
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
        let sequence = reader.sequence_override(context.input.region_metadata().region_id);
        let reader: Arc<dyn SamplesFormatReader> =
            Arc::new(NarthexSamplesReader { reader, sequence });
        let range = file.time_range();
        if !opened_ranges.iter().any(|index| overlaps(index, &range))
            || failed_ranges.iter().any(|index| overlaps(index, &range))
        {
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
        table_ids: TableIdSelection,
        memory_pool: Option<Arc<dyn datafusion::execution::memory_pool::MemoryPool>>,
    ) -> Result<BoxStream<'static, Result<ExactSeriesKey>>> {
        self.reader.read_series_keys(table_ids, memory_pool)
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
        let codec = SparsePrimaryKeyCodec::schemaless();
        let mut key_filter = (!key_filters.is_empty())
            .then(|| codec.primary_key_filter(&self.metadata, Arc::new(key_filters)));
        let mut stream = self
            .samples
            .read_series_keys(request.table_ids.clone(), Some(self.pool.clone()))?;
        Ok(Box::pin(async_stream::try_stream! {
            let mut previous: Option<ExactSeriesKey> = None;
            let mut keys = Vec::with_capacity(1024);
            let mut duplicates = 0;
            while let Some(key) = stream.try_next().await? {
                if previous.as_ref() == Some(&key) { continue; }
                previous = Some(key.clone());
                if request.ids.as_ref().is_some_and(|ids| !ids.contains(&key.id())) { continue; }
                if request.discovered_keys.as_ref().is_some_and(|keys| keys.binary_search(&key).is_ok()) {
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

fn series_batch(
    schema: &SchemaRef,
    tags: &[(u32, String)],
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
        for ((id, _), column) in tags.iter().zip(&mut values) {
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
                    if request.table_ids.contains(key.id().table_id)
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
                    if request.table_ids.contains(key.id().table_id)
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
    fn table_id_in_list_extracts_exact_table_restriction_for_both_expression_forms() {
        use datafusion_common::ScalarValue;

        let schema = Schema::new(vec![
            Field::new(TABLE_ID_COLUMN, DataType::UInt32, false),
            Field::new(TSID_COLUMN, DataType::UInt64, false),
            Field::new(ROW_COUNT_COLUMN, DataType::UInt64, false),
            Field::new("tag_0", DataType::Utf8, true),
        ]);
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
        let schema = Schema::new(vec![
            Field::new(TABLE_ID_COLUMN, DataType::UInt32, false),
            Field::new(TSID_COLUMN, DataType::UInt64, false),
            Field::new(ROW_COUNT_COLUMN, DataType::UInt64, false),
            Field::new("tag_0", DataType::Utf8, true),
        ]);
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
