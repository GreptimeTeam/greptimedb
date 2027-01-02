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

use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::Arc;
use std::time::Instant;

use api::v1::SemanticType;
use bytes::Bytes;
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryPool, MemoryReservation};
use datafusion_expr::Expr;
use datatypes::arrow::array::{
    ArrayBuilder, ArrayRef, StringBuilder, UInt32Array, UInt64Array, new_null_array,
};
use datatypes::arrow::compute::filter_record_batch;
use datatypes::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datatypes::arrow::record_batch::RecordBatch;
use datatypes::prelude::ConcreteDataType;
use datatypes::value::Value;
use futures::{StreamExt, TryStreamExt, stream, stream::BoxStream};
use itertools::Itertools;
use mito_codec::row_converter::{CompositeValues, PrimaryKeyCodec, SparsePrimaryKeyCodec};
use snafu::ResultExt;
use store_api::metadata::RegionMetadataRef;
use store_api::region_engine::PartitionRange;
use store_api::storage::consts::{ReservedColumnId, SEQUENCE_COLUMN_NAME, is_internal_column};
use store_api::storage::{MetadataTagScan, TableId};
use tokio::sync::OnceCell;

use crate::cache::columnar::NarthexCache;
use crate::error::{
    ComputeArrowSnafu, DecodeSnafu, NewRecordBatchSnafu, RecordBatchSnafu, Result,
    ScanMemoryExhaustedSnafu,
};
#[cfg(feature = "enterprise")]
use crate::extension::{ExtensionRange, NarthexReadRequest, NarthexReader};
use crate::read::range::RowGroupIndex;
use crate::read::scan_region::{ScanInput, StreamContext};
use crate::read::scan_util::PartitionMetrics;
use crate::read::series_scan::prepared::{PreparedSamplesSource, SeriesDiscovery, invalid};
use crate::series_index::ROW_COUNT_COLUMN;
use crate::series_index::columnar::reader::ColumnarReader;
use crate::series_index::format::{
    FormatReader, MergeSamples, PutSequence, SamplesBatch, SamplesFormatReader, SamplesReadRequest,
    SeriesReadRequest, TableIdSelection,
};
use crate::series_index::identity::ExactSeriesKey;
use crate::series_index::samples::reader::SamplesReader;
use crate::sst::file::{FileTimeRange, overlaps};
use store_api::metric_engine_consts::{
    DATA_SCHEMA_TABLE_ID_COLUMN_NAME as TABLE_ID_COLUMN,
    DATA_SCHEMA_TSID_COLUMN_NAME as TSID_COLUMN, is_metric_engine_internal_column,
};

/// Narthex read caches of this scan, including the shared-cache route it carries.
///
/// The scan knows the storage alias, the region's window width and the logical
/// region; merging them here keeps one selection for discovery and for reads.
fn narthex_cache(input: &ScanInput) -> Option<NarthexCache> {
    #[cfg(feature = "enterprise")]
    if let Some(context) = input.remote_read.as_deref() {
        return NarthexCache::with_remote(
            input.cache_strategy.narthex_cache(),
            input.cache_strategy.remote_cache().cloned(),
            context.clone(),
        );
    }
    input.cache_strategy.narthex_cache()
}

fn is_memtable(context: &StreamContext, index: RowGroupIndex) -> bool {
    #[cfg(feature = "enterprise")]
    if matches!(
        context.input.extension_range(index.index),
        Some(ExtensionRange::Narthex(_))
    ) {
        return true;
    }
    context.is_mem_range_index(index)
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
            if is_memtable(context, *index) {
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

/// Validated per-partition projection of live Narthex series indexes and selected
/// memtable keys without opening sample readers or reading memtable sample rows.
///
/// The output schema follows the scan's transformed physical projection. Missing
/// or unreadable coverage, partial file assignments, unsupported memtable key
/// metadata, unmodeled predicates, or unsupported projection columns are errors;
/// this path never falls back to sample reads. Time-only conjuncts are accepted
/// only when the scan's proven `input.time_range` implies them; intersecting index
/// windows and memtable key metadata then act as the Prometheus-compatible
/// approximate superset. Accepted tag and `__table_id` predicates are evaluated
/// exactly by the index reader and decoded memtable keys. Each live index file and
/// memtable source is streamed by exactly one partition.
pub(crate) struct MetadataTagPlan {
    context: Arc<StreamContext>,
    output_schema: datatypes::schema::SchemaRef,
    raw_schema: SchemaRef,
    request: SeriesReadRequest,
    output_columns: Vec<usize>,
    index_files: Vec<usize>,
    mem_ranges: Vec<MemtableSource>,
    meta_schema: SchemaRef,
    metadata_tags: Vec<u32>,
    partition_filter: Option<Arc<dyn datafusion::physical_plan::PhysicalExpr>>,
}

fn partition_on_time_index_only(rule: &partition::expr::PartitionExpr, time_index: &str) -> bool {
    let mut columns = HashSet::new();
    rule.collect_column_names(&mut columns);
    columns.len() == 1 && columns.contains(time_index)
}

fn source_slice(len: usize, partition: usize, num_partitions: usize) -> std::ops::Range<usize> {
    let num_partitions = num_partitions.max(1) as u128;
    let start = (len as u128 * partition as u128 / num_partitions) as usize;
    let end = (len as u128 * (partition as u128 + 1) / num_partitions) as usize;
    start.min(len)..end.min(len)
}

impl MetadataTagPlan {
    pub(crate) fn new(
        context: Arc<StreamContext>,
        hint: &MetadataTagScan,
        ranges: &[PartitionRange],
        partition: usize,
        num_partitions: usize,
        ranges_narrowed: bool,
        logical_region: bool,
    ) -> Result<Self> {
        let input = &context.input;
        if input.compaction {
            return Err(invalid(
                "metadata tag scans require a non-compaction Narthex region",
            ));
        }
        if input.has_flat_extension_ranges() || !input.filter_deleted {
            return Err(invalid(
                "metadata tag scans cannot carry flat extensions or deletion semantics",
            ));
        }
        if ranges_narrowed {
            return Err(invalid(
                "metadata tag scans require unchanged partition ranges",
            ));
        }

        let metadata = input.region_metadata();
        let time_index_name = metadata.time_index_column().column_schema.name.clone();
        let rule = super::narthex_partition_filter(metadata.partition_expr.as_deref(), None)?;
        let series_partition = match rule {
            Some(rule) if super::partition_on_tags_only(&rule, metadata) => Some(rule),
            // A pure time-index rule constrains samples, not series keys, and shared
            // files can hold keys whose samples lie outside this time partition. Only
            // this key-level partition filter is omitted; that temporal superset of
            // keys is accepted.
            Some(rule) if partition_on_time_index_only(&rule, &time_index_name) => None,
            Some(_) => {
                return Err(invalid(
                    "metadata tag scans require a tag-only or pure time-index region partition expression",
                ));
            }
            None => None,
        };
        let output_schema = input.mapper.output_schema();
        let mut output_columns = Vec::with_capacity(output_schema.num_columns());
        let mut tag_ids = Vec::new();
        let mut tag_names = Vec::new();
        let mut seen = BTreeSet::new();
        let mut table_id_columns = 0usize;
        for column in output_schema.column_schemas() {
            let Some(metadata_column) = metadata.column_by_name(&column.name) else {
                return Err(invalid(
                    "metadata tag scan projection column is missing from the region metadata",
                ));
            };
            if !seen.insert(metadata_column.column_id) {
                return Err(invalid(
                    "metadata tag scan projection contains duplicate columns",
                ));
            }
            if metadata_column.column_id == ReservedColumnId::table_id() {
                if column.name.as_str() != TABLE_ID_COLUMN
                    || metadata_column.semantic_type != SemanticType::Tag
                    || metadata_column.column_schema.data_type
                        != ConcreteDataType::uint32_datatype()
                    || metadata_column.column_schema.is_nullable()
                    || column.data_type != ConcreteDataType::uint32_datatype()
                    || column.is_nullable()
                {
                    return Err(invalid(
                        "metadata tag scan has an unsupported __table_id projection column",
                    ));
                }
                table_id_columns += 1;
                output_columns.push(0);
                continue;
            }
            let supported_tag_type = column.data_type == ConcreteDataType::string_datatype()
                || column.data_type
                    == ConcreteDataType::dictionary_datatype(
                        ConcreteDataType::uint32_datatype(),
                        ConcreteDataType::string_datatype(),
                    );
            if metadata_column.semantic_type != SemanticType::Tag
                || ReservedColumnId::is_reserved(metadata_column.column_id)
                || is_internal_column(column.name.as_str())
                || is_metric_engine_internal_column(column.name.as_str())
                || !metadata.primary_key.contains(&metadata_column.column_id)
                || metadata_column.column_schema.data_type != ConcreteDataType::string_datatype()
                || !supported_tag_type
                || column.is_nullable() != metadata_column.column_schema.is_nullable()
            {
                return Err(invalid(
                    "metadata tag scan has an unsupported projection column",
                ));
            }
            let raw_index = tag_ids.len();
            tag_ids.push(metadata_column.column_id);
            tag_names.push(metadata_column.column_schema.name.clone());
            output_columns.push(1 + raw_index);
        }

        let metadata_tags = metadata
            .primary_key_columns()
            .filter(|column| {
                ![ReservedColumnId::table_id(), ReservedColumnId::tsid()]
                    .contains(&column.column_id)
            })
            .map(|column| (column.column_id, column.column_schema.name.clone()))
            .collect::<Vec<_>>();
        let mut tsid_partition = false;
        if let Some(rule) = &series_partition {
            let mut columns = HashSet::new();
            rule.collect_column_names(&mut columns);
            let mut columns = columns.into_iter().collect::<Vec<_>>();
            columns.sort_unstable();
            for name in columns {
                if name == TABLE_ID_COLUMN {
                    continue;
                }
                let Some(column) = metadata.column_by_name(&name) else {
                    return Err(invalid(format!(
                        "metadata tag scan partition column {name} is unknown"
                    )));
                };
                if column.column_id == ReservedColumnId::tsid() {
                    tsid_partition = true;
                    continue;
                }
                if ReservedColumnId::is_reserved(column.column_id)
                    || !metadata.primary_key.contains(&column.column_id)
                    || column.column_schema.data_type != ConcreteDataType::string_datatype()
                {
                    return Err(invalid(format!(
                        "metadata tag scan partition column {name} is not a supported primary string tag"
                    )));
                }
                if !tag_names.contains(&name) {
                    tag_ids.push(column.column_id);
                    tag_names.push(column.column_schema.name.clone());
                }
            }
        }
        let mut raw_fields = Vec::with_capacity(tag_ids.len() + 1 + usize::from(tsid_partition));
        raw_fields.push(Field::new(TABLE_ID_COLUMN, DataType::UInt32, false));
        for (id, name) in tag_ids.iter().zip(&tag_names) {
            raw_fields.push(crate::sst::with_field_id(
                Field::new(name, DataType::Utf8, true),
                *id,
            ));
        }
        if tsid_partition {
            raw_fields.push(Field::new(TSID_COLUMN, DataType::UInt64, false));
        }
        let raw_schema = Arc::new(Schema::new(raw_fields));
        let partition_filter = series_partition
            .as_ref()
            .map(|rule| {
                rule.try_as_physical_expr(&raw_schema)
                    .map_err(|error| invalid(error.to_string()))
            })
            .transpose()?;

        let mut all_meta_fields = vec![
            Field::new(TABLE_ID_COLUMN, DataType::UInt32, false),
            Field::new(TSID_COLUMN, DataType::UInt64, false),
            Field::new(ROW_COUNT_COLUMN, DataType::UInt64, false),
        ];
        all_meta_fields.extend(metadata_tags.iter().map(|(id, name)| {
            crate::sst::with_field_id(Field::new(name, DataType::Utf8, true), *id)
        }));
        let all_meta_schema = Arc::new(Schema::new(all_meta_fields));

        let conjuncts =
            super::predicate_conjuncts(input.predicate_group().predicate_without_region());
        let (mut request, accepted) = super::series_read_request(&all_meta_schema, &conjuncts);
        let expected_table_id = match hint {
            MetadataTagScan::Logical(table_id) => Some(*table_id),
            MetadataTagScan::Physical => None,
        };
        fn matches_table_id(value: &Value, expected: Option<u32>) -> bool {
            matches!(value, Value::UInt32(id) if expected.is_none_or(|expected| *id == expected))
        }
        let table_id_filter = {
            let mut table_filters = request
                .filters
                .iter()
                .filter(|filter| filter.column_name() == TABLE_ID_COLUMN);
            match (table_filters.next(), table_filters.next()) {
                (Some(filter), None) => Some(filter),
                _ => None,
            }
        };
        let has_exact_table_id_restriction = table_id_filter.is_some_and(|filter| {
            if filter.is_eq() {
                filter
                    .literal_value()
                    .as_ref()
                    .is_some_and(|value| matches_table_id(value, expected_table_id))
            } else {
                filter.literal_list_values().is_some_and(|values| {
                    !values.is_empty()
                        && values
                            .iter()
                            .all(|value| matches_table_id(value, expected_table_id))
                        && expected_table_id.is_none_or(|_| values.len() == 1)
                })
            }
        });
        match hint {
            MetadataTagScan::Logical(_) => {
                if table_id_columns != 0 {
                    return Err(invalid(
                        "logical metadata tag scans cannot project __table_id",
                    ));
                }
                if !logical_region || !has_exact_table_id_restriction {
                    return Err(invalid(
                        "logical metadata tag scan requires a logical region with an exact table id restriction",
                    ));
                }
            }
            MetadataTagScan::Physical => {
                if table_id_columns != 1 {
                    return Err(invalid(
                        "physical metadata tag scans must project __table_id exactly once",
                    ));
                }
                if !has_exact_table_id_restriction {
                    return Err(invalid(
                        "physical metadata tag scan requires an exact table id restriction",
                    ));
                }
            }
        }
        let mut time_only = Vec::new();
        for (expr, accepted) in conjuncts.iter().zip(&accepted) {
            if *accepted {
                continue;
            }
            let columns = expr.column_refs();
            if columns.is_empty() || !columns.iter().all(|column| column.name == time_index_name) {
                return Err(invalid(
                    "metadata tag scan cannot evaluate an unsupported predicate",
                ));
            }
            time_only.push(*expr);
        }
        if !time_only.is_empty() && !super::scan_range_implies_time_conjuncts(input, &time_only) {
            return Err(invalid(
                "metadata tag scan time predicate is not implied by the scan range",
            ));
        }
        request.projection = raw_schema
            .fields()
            .iter()
            .map(|field| field.name().clone())
            .collect();
        request.time_range = input.time_range;
        let mut needed_tags = raw_schema
            .fields()
            .iter()
            .map(|field| field.name().clone())
            .collect::<HashSet<_>>();
        needed_tags.extend(
            request
                .filters
                .iter()
                .map(|filter| filter.column_name().to_string()),
        );
        let metadata_tags = metadata_tags
            .into_iter()
            .filter(|(_, name)| needed_tags.contains(name))
            .collect::<Vec<_>>();
        let mut meta_fields = vec![
            Field::new(TABLE_ID_COLUMN, DataType::UInt32, false),
            Field::new(TSID_COLUMN, DataType::UInt64, false),
            Field::new(ROW_COUNT_COLUMN, DataType::UInt64, false),
        ];
        meta_fields.extend(metadata_tags.iter().map(|(id, name)| {
            crate::sst::with_field_id(Field::new(name, DataType::Utf8, true), *id)
        }));
        let meta_schema = Arc::new(Schema::new(meta_fields));
        let metadata_tags = metadata_tags
            .into_iter()
            .map(|(id, _)| id)
            .collect::<Vec<_>>();

        let mut selected_files = BTreeSet::new();
        for range in ranges {
            let range = context
                .ranges
                .get(range.identifier)
                .ok_or_else(|| invalid("invalid Narthex metadata scan range"))?;
            for index in &range.row_group_indices {
                if is_memtable(&context, *index) {
                    continue;
                }
                if !context.is_file_range_index(*index) {
                    return Err(invalid(
                        "Narthex metadata scans support only SST and memtable ranges",
                    ));
                }
                if index.row_group_index != -1 {
                    return Err(invalid(
                        "Narthex metadata scans require complete SST assignments",
                    ));
                }
                selected_files.insert(index.index - input.num_memtables());
            }
        }

        // Scan-wide sources are split across output partitions by ordinal,
        // matching prepared series scans without per-partition ownership
        // reconstruction.
        let index_files = source_slice(
            input.narthex_series_indexes.len(),
            partition,
            num_partitions,
        )
        .filter(|index_file| {
            let file = &input.narthex_series_indexes[*index_file];
            let range = file.time_range();
            input
                .files
                .iter()
                .any(|sample| overlaps(&range, &sample.time_range()))
        })
        .collect::<Vec<_>>();
        for i in &selected_files {
            let sample_range = input.files[*i].time_range();
            if !input
                .narthex_series_indexes
                .iter()
                .any(|file| overlaps(&file.time_range(), &sample_range))
            {
                return Err(invalid(
                    "Narthex metadata scan lacks live series index coverage for a selected sample file",
                ));
            }
        }

        let mut mem_ranges = Vec::new();
        for index in source_slice(input.num_memtables(), partition, num_partitions) {
            if input.memtables[index].stats().time_range().is_none() {
                continue;
            }
            for range in input.build_mem_ranges(RowGroupIndex {
                index,
                row_group_index: -1,
            }) {
                mem_ranges.push(MemtableSource::Local(range));
            }
        }

        #[cfg(feature = "enterprise")]
        for index in source_slice(input.extension_ranges().len(), partition, num_partitions) {
            let ExtensionRange::Narthex(reader) = &input.extension_ranges()[index] else {
                return Err(invalid("Narthex metadata scan requires series keys"));
            };
            mem_ranges.push(MemtableSource::Remote(reader.clone()));
        }

        Ok(Self {
            context,
            output_schema,
            raw_schema,
            request,
            output_columns,
            index_files,
            mem_ranges,
            meta_schema,
            metadata_tags,
            partition_filter,
        })
    }

    pub(crate) fn into_stream(
        self,
        memory_pool: Arc<dyn MemoryPool>,
        metrics: PartitionMetrics,
    ) -> BoxStream<'static, Result<common_recordbatch::RecordBatch>> {
        let Self {
            context,
            output_schema,
            raw_schema,
            mut request,
            output_columns,
            index_files,
            mem_ranges,
            meta_schema,
            metadata_tags,
            partition_filter,
        } = self;
        Box::pin(async_stream::try_stream! {
            metrics.on_first_poll();
            request.metrics = Some(metrics.clone());
            let reservation = MemoryConsumer::new("NarthexMetadataTags").register(&memory_pool);
            // Keep the output charged across yield, including when the stream is cancelled.
            let convert = |raw: &RecordBatch| {
                convert_metadata_batch(
                    &output_schema,
                    &output_columns,
                    raw,
                    partition_filter.as_ref(),
                    reservation.new_empty(),
                )
            };
            for index_file in index_files {
                let (reader, _) = open_series_index(&context, index_file, Some(&metrics)).await?;
                let reader_schema = reader.schema();
                let indices = projection_indices(&reader_schema, &request.projection)?;
                let projected = reader_schema
                    .project(&indices)
                    .map_err(|error| invalid(error.to_string()))?;
                if &projected != raw_schema.as_ref() {
                    Err(invalid(
                        "live Narthex series index schema does not match the metadata tag projection",
                    ))?;
                }
                let mut stream = reader.read(request.clone())?;
                while let Some(raw) = stream.try_next().await? {
                    if let Some((output, _charge)) = convert(&raw)? {
                        yield output;
                    }
                }
            }
            for source in &mem_ranges {
                #[cfg(not(feature = "enterprise"))]
                let MemtableSource::Local(range) = source;
                #[cfg(feature = "enterprise")]
                let range = match source {
                    MemtableSource::Local(range) => range,
                    MemtableSource::Remote(reader) => {
                        let mut stream = reader
                            .clone()
                            .read(NarthexReadRequest::Series(request.projection.clone()));
                        while let Some(raw) = stream.try_next().await? {
                            if let Some((output, _charge)) = convert(&raw)? {
                                yield output;
                            }
                        }
                        continue;
                    }
                };
                if let Some(encoded) = range.encoded()
                    && let crate::memtable::EncodedData::Narthex(part) = encoded.data
                {
                    for raw in part.series().read_memory(&raw_schema, &request) {
                        let raw = raw?;
                        if let Some((output, _charge)) = convert(&raw)? {
                            yield output;
                        }
                    }
                    continue;
                }
                let mut keys_iter = range.primary_keys().ok_or_else(|| {
                    invalid("Narthex metadata scan requires memtable key metadata")
                })?;
                let mut offsets = mito_codec::row_converter::SparseOffsetsCache::new();
                let mut exhausted = false;
                while !exhausted {
                    let mut keys = Vec::with_capacity(1024);
                    let mut consumed = 0usize;
                    for bytes in keys_iter.by_ref().take(1024) {
                        consumed += 1;
                        let key = ExactSeriesKey::from_sparse_key(&bytes, &mut offsets)?;
                        if !request.table_ids.contains(key.id().table_id) {
                            continue;
                        }
                        keys.push(key);
                    }
                    exhausted = consumed < 1024;
                    if keys.is_empty() {
                        continue;
                    }
                    let raw = series_batch(&meta_schema, &metadata_tags, &keys, &request)?;
                    if raw.num_rows() == 0 {
                        continue;
                    }
                    if let Some((output, _charge)) = convert(&raw)? {
                        yield output;
                    }
                }
            }
            metrics.on_finish();
        })
    }
}

fn convert_metadata_batch(
    output_schema: &datatypes::schema::SchemaRef,
    output_columns: &[usize],
    raw: &RecordBatch,
    partition_filter: Option<&Arc<dyn datafusion::physical_plan::PhysicalExpr>>,
    reservation: MemoryReservation,
) -> Result<Option<(common_recordbatch::RecordBatch, MemoryReservation)>> {
    let raw_bytes = raw.get_array_memory_size();
    reservation
        .try_grow(raw_bytes)
        .context(ScanMemoryExhaustedSnafu)?;
    let filtered = partition_filter
        .map(|filter| {
            common_recordbatch::filter::batch_filter(raw, filter)
                .map_err(|error| invalid(error.to_string()))
        })
        .transpose()?;
    let raw = filtered.as_ref().unwrap_or(raw);
    let output = convert_batch(output_schema, output_columns, raw)?;
    let output_bytes = output.logical_slice_memory_size();
    reservation
        .try_grow(output_bytes)
        .context(ScanMemoryExhaustedSnafu)?;
    reservation.shrink(raw_bytes);
    Ok((output.num_rows() > 0).then_some((output, reservation)))
}

fn convert_batch(
    output_schema: &datatypes::schema::SchemaRef,
    output_columns: &[usize],
    raw: &RecordBatch,
) -> Result<common_recordbatch::RecordBatch> {
    let num_rows = raw.num_rows();
    let arrow_schema = output_schema.arrow_schema();
    let mut columns = Vec::with_capacity(output_columns.len());
    for (field, &raw_index) in arrow_schema.fields().iter().zip(output_columns) {
        let source = raw.column(raw_index);
        let array: ArrayRef = if source.data_type() == field.data_type() {
            ArrayRef::clone(source)
        } else if matches!(field.data_type(), DataType::Dictionary(_, _)) {
            datatypes::arrow::compute::cast(source.as_ref(), field.data_type())
                .context(ComputeArrowSnafu)?
        } else {
            return Err(invalid(
                "metadata tag scan batch column type does not match the output schema",
            ));
        };
        columns.push(array);
    }
    let df_batch = RecordBatch::try_new_with_options(
        arrow_schema.clone(),
        columns,
        &datatypes::arrow::record_batch::RecordBatchOptions::new().with_row_count(Some(num_rows)),
    )
    .context(NewRecordBatchSnafu)?;
    Ok(common_recordbatch::RecordBatch::from_df_record_batch(
        output_schema.clone(),
        df_batch,
    ))
}

const MAX_CONCURRENT_OPENS: usize = 16;

/// Opens the sample and series sources of a scan. Memtable series sources expose only the tags in
/// `columns` or read by `conjuncts`; series indexes keep their stored schema.
pub(crate) async fn open_sources(
    context: &StreamContext,
    ranges: &[PartitionRange],
    columns: &HashSet<String>,
    conjuncts: &[&Expr],
    metrics: Option<&crate::read::scan_util::PartitionMetrics>,
    pool: &Arc<dyn datafusion::execution::memory_pool::MemoryPool>,
) -> Result<(Vec<PreparedSamplesSource>, SeriesDiscovery)> {
    let mut indices = file_indices(context, ranges)?;
    let mut indexes = covering_series_indexes(context, &indices);
    // Discovery skips the series that it already has, so the index that covers the most goes first.
    let files = &context.input.narthex_series_indexes;
    indexes.sort_by_key(|i| std::cmp::Reverse(files[*i].num_rows()));
    // Only the index discovers persisted series. An empty partition rebuild
    // can leave sample files behind, even when the region ID was reused.
    if indexes.is_empty() {
        indices.clear();
    }
    // Consume readers in input order to preserve source order during the merge.
    let (indexes, mut samples) = futures::try_join!(
        open_series_indexes(context, indexes, metrics),
        stream::iter(indices)
            .map(|i| async move {
                let file = &context.input.files[i];
                open_samples(context, file, metrics)
                    .await
                    .map(|reader| PreparedSamplesSource {
                        reader: Arc::new(reader),
                        file_id: Some(file.file_id()),
                        time_range: Some(file.time_range()),
                    })
            })
            .buffered(MAX_CONCURRENT_OPENS)
            .try_collect::<Vec<_>>(),
    )?;
    let mut series = SeriesDiscovery::default();
    for (reader, range) in indexes {
        series.push_back((Box::new(reader), Some(range)));
    }
    for (discovery, time_range) in open_memtables(context, ranges, columns, conjuncts, pool) {
        samples.push(PreparedSamplesSource {
            reader: discovery.samples.clone(),
            file_id: None,
            time_range,
        });
        series.push_back((Box::new(discovery), None));
    }
    Ok((samples, series))
}

/// Opens the series sources of a scan to look up series by ID. A series has the same tags in every
/// source, so the sources that hold the latest series come first and the memtables come last.
pub(super) async fn open_series(
    context: &StreamContext,
    ranges: &[PartitionRange],
    table_id: TableId,
    columns: &HashSet<String>,
    metrics: Option<&PartitionMetrics>,
    pool: &Arc<dyn MemoryPool>,
) -> Result<Vec<Box<dyn FormatReader>>> {
    let indexes = covering_series_indexes(context, &file_indices(context, ranges)?);
    let mut indexes = open_series_indexes(context, indexes, metrics).await?;
    indexes.sort_by_key(|(_, (_, end))| std::cmp::Reverse(*end));
    let mut series: Vec<Box<dyn FormatReader>> = Vec::new();
    for (reader, _) in indexes {
        series.push(Box::new(reader));
    }
    let mut raw = Vec::new();
    for (reader, _) in open_memtables(context, ranges, columns, &[], pool) {
        // Encoded memtables find a series by the ID ranges of their blocks.
        match reader.samples.encoded.is_some() {
            true => series.push(Box::new(reader)),
            false => raw.push(reader),
        }
    }
    if let Some(reader) = raw.first() {
        series.push(Box::new(RawSeriesLookup {
            schema: reader.schema.clone(),
            keys: Arc::new(RawSeriesKeys {
                table_id,
                memtables: raw.into_iter().map(|reader| reader.samples).collect(),
                pool: pool.clone(),
                keys: OnceCell::new(),
            }),
        }));
    }
    Ok(series)
}

/// Returns the series indexes that overlap any of the sample files in `files`.
fn covering_series_indexes(context: &StreamContext, files: &BTreeSet<usize>) -> Vec<usize> {
    context
        .input
        .narthex_series_indexes
        .iter()
        .positions(|index| {
            let index_range = index.time_range();
            files
                .iter()
                .any(|i| overlaps(&index_range, &context.input.files[*i].time_range()))
        })
        .collect()
}

async fn open_series_indexes(
    context: &StreamContext,
    indexes: Vec<usize>,
    metrics: Option<&PartitionMetrics>,
) -> Result<Vec<(ColumnarReader, FileTimeRange)>> {
    stream::iter(indexes)
        .map(|i| open_series_index(context, i, metrics))
        .buffered(MAX_CONCURRENT_OPENS)
        .try_collect()
        .await
}

fn open_memtables(
    context: &StreamContext,
    ranges: &[PartitionRange],
    columns: &HashSet<String>,
    conjuncts: &[&Expr],
    pool: &Arc<dyn MemoryPool>,
) -> Vec<(MemtableSeriesReader, Option<FileTimeRange>)> {
    let mut readers = Vec::new();
    let mut seen = BTreeSet::new();
    let mut series_schema = None;
    for range in ranges {
        for index in &context.ranges[range.identifier].row_group_indices {
            if context.is_file_range_index(*index) || !seen.insert(index.index) {
                continue;
            }
            let mut add_source = |source: MemtableSource, time_range: Option<FileTimeRange>| {
                let schema = series_schema
                    .get_or_insert_with(|| {
                        memtable_series_schema(context.input.region_metadata(), columns, conjuncts)
                    })
                    .clone();
                let reader =
                    MemtableSeriesReader::new(&context.input, source, schema, pool.clone());
                readers.push((reader, time_range));
            };
            #[cfg(feature = "enterprise")]
            if let Some(ExtensionRange::Narthex(reader)) =
                context.input.extension_range(index.index)
            {
                add_source(MemtableSource::Remote(reader.clone()), None);
                continue;
            }
            let time_range = context.input.memtables[index.index].container_time_range();
            for range in context.input.build_mem_ranges(*index) {
                add_source(MemtableSource::Local(range), time_range);
            }
        }
    }
    readers
}

async fn open_series_index(
    context: &StreamContext,
    index: usize,
    metrics: Option<&crate::read::scan_util::PartitionMetrics>,
) -> Result<(ColumnarReader, FileTimeRange)> {
    let input = &context.input;
    let file = &input.narthex_series_indexes[index];
    let mut reader = ColumnarReader::open_for_scan(
        input.access_layer.object_store().clone(),
        file.clone(),
        &input.access_layer.build_region_dir(file.region_id()),
        narthex_cache(input),
        metrics.cloned(),
    )
    .await?;
    reader.adapt_tags(input.region_metadata())?;
    Ok((reader, file.time_range()))
}

/// Reads only the leader's pinned memtable ranges. A part spanning the read
/// fence may already have deduplicated an older value against a later write.
#[cfg(feature = "enterprise")]
pub(crate) fn leader_tail(
    input: ScanInput,
    upper: u64,
    read: NarthexReadRequest,
) -> Result<crate::read::stream::ScanBatchStream> {
    use crate::read::stream::ScanBatch;

    let mut ranges = Vec::new();
    for index in 0..input.num_memtables() {
        for range in input.build_mem_ranges(RowGroupIndex {
            index,
            row_group_index: -1,
        }) {
            if range.stats().min_sequence > upper {
                continue;
            }
            if range.stats().max_sequence > upper && !range.filters_unmerged_versions() {
                return crate::error::StaleLeaderViewSnafu {
                    region_id: input.region_metadata().region_id,
                }
                .fail();
            }
            ranges.push(range);
        }
    }
    Ok(Box::pin(async_stream::try_stream! {
        match read {
            NarthexReadRequest::Series(columns) => {
                let pool = store_api::region_engine::QueryScanContext::default().memory_pool;
                let conjuncts = super::predicate_conjuncts(input.predicate_group().predicate());
                let needed = columns.iter().cloned().collect();
                let schema = memtable_series_schema(input.region_metadata(), &needed, &conjuncts);
                for range in ranges {
                    let source = MemtableSource::Local(range);
                    let discovery =
                        MemtableSeriesReader::new(&input, source, schema.clone(), pool.clone());
                    let (mut request, _) =
                        super::series_read_request(&discovery.schema, &conjuncts);
                    request.projection.clone_from(&columns);
                    request.time_range = input.time_range;
                    let mut batches = discovery.read(request)?;
                    while let Some(batch) = batches.try_next().await? {
                        yield ScanBatch::RecordBatch(batch);
                    }
                }
            }
            NarthexReadRequest::Samples(ids) => {
                // A single remote merge input must stay ordered even when writes
                // overlap. Keep all versions, sequence numbers and delete markers.
                let batches = selected_ranges(&input, ranges, ids)?;
                for batch in batches {
                    let batch = batch?;
                    let size = input.batch_size();
                    for offset in (0..batch.num_rows()).step_by(size) {
                        let len = size.min(batch.num_rows() - offset);
                        yield ScanBatch::RecordBatch(batch.slice(offset, len));
                    }
                }
            }
        }
    }))
}

/// Applies the selection to each source before merging. Otherwise every
/// partition would merge all series and drop most of the merged rows.
#[cfg(feature = "enterprise")]
fn selected_ranges(
    input: &ScanInput,
    ranges: Vec<crate::memtable::MemtableRange>,
    ids: Vec<crate::series_index::MetricSeriesId>,
) -> Result<crate::memtable::BoxedRecordBatchIterator> {
    use crate::memtable::BoxedRecordBatchIterator;
    use crate::read::flat_merge::FlatMergeIterator;

    let schema = input.mapper.input_arrow_schema(false);
    let projection: Vec<_> = schema
        .fields()
        .iter()
        .enumerate()
        .filter(|(_, field)| {
            input
                .region_metadata()
                .column_by_name(field.name())
                .is_none_or(|c| c.semantic_type != SemanticType::Tag)
        })
        .map(|(index, _)| index)
        .collect();
    let schema = Arc::new(schema.project(&projection).context(ComputeArrowSnafu)?);
    let columns: Arc<Vec<_>> = Arc::new(
        schema
            .fields()
            .iter()
            .map(|field| field.name().clone())
            .collect(),
    );
    let ids: Arc<[_]> = ids.into();
    let mut iters = Vec::<BoxedRecordBatchIterator>::with_capacity(ranges.len());
    for range in ranges {
        let iter = range.build_selected_iter(ids.clone())?;
        let columns = columns.clone();
        let selection = crate::series_index::format::SampleSelection::SelectedIds(ids.clone());
        iters.push(Box::new(iter.filter_map(move |batch| {
            batch
                .and_then(|batch| {
                    let projection = projection_indices(batch.schema_ref(), &columns)?;
                    let batch = batch.project(&projection).context(ComputeArrowSnafu)?;
                    select_samples(batch, &selection)
                })
                .transpose()
        })));
    }
    if iters.len() == 1 {
        return Ok(iters.remove(0));
    }
    Ok(Box::new(FlatMergeIterator::new(
        schema,
        iters,
        input.batch_size(),
    )?))
}

#[cfg(feature = "enterprise")]
fn select_samples(
    batch: RecordBatch,
    selection: &crate::series_index::format::SampleSelection,
) -> Result<Option<RecordBatch>> {
    use crate::series_index::samples::{SampleIds, encode_metric_prefix};
    use crate::sst::parquet::flat_format::primary_key_column_index;
    use datatypes::arrow::array::{
        BinaryBuilder, BooleanArray, BooleanBufferBuilder, DictionaryArray,
    };
    use datatypes::arrow::datatypes::UInt32Type;

    // Labels were resolved during series discovery. Keep only the native
    // identity prefix in the dictionary sent across the wire.
    let key_index = primary_key_column_index(batch.num_columns());
    let ids = SampleIds::new(batch.column(key_index).as_ref())?;
    let mut mask = BooleanBufferBuilder::new(batch.num_rows());
    let mut keys = BinaryBuilder::new();
    let mut indices = Vec::new();
    let mut start = 0;
    while start < batch.num_rows() {
        let (id, end) = ids.run(start, batch.num_rows())?;
        let selected = selection.includes(id);
        mask.append_n(end - start, selected);
        if selected {
            indices.extend(std::iter::repeat_n(keys.len() as u32, end - start));
            keys.append_value(encode_metric_prefix(id));
        }
        start = end;
    }
    if indices.is_empty() {
        return Ok(None);
    }
    let batch = if indices.len() == batch.num_rows() {
        batch
    } else {
        filter_record_batch(&batch, &BooleanArray::new(mask.finish(), None))
            .context(ComputeArrowSnafu)?
    };
    let mut columns = batch.columns().to_vec();
    columns[key_index] = Arc::new(
        DictionaryArray::<UInt32Type>::try_new(UInt32Array::from(indices), Arc::new(keys.finish()))
            .context(ComputeArrowSnafu)?,
    );
    RecordBatch::try_new(batch.schema(), columns)
        .context(NewRecordBatchSnafu)
        .map(Some)
}

pub(super) async fn open_samples(
    context: &StreamContext,
    file: &crate::sst::file::FileHandle,
    metrics: Option<&crate::read::scan_util::PartitionMetrics>,
) -> Result<NarthexSamplesReader> {
    let reader = SamplesReader::open_for_scan(
        context.input.access_layer.object_store().clone(),
        file.clone(),
        &context
            .input
            .access_layer
            .build_region_dir(file.region_id()),
        narthex_cache(&context.input),
        metrics.cloned(),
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
        input: &ScanInput,
        source: MemtableSource,
        schema: SchemaRef,
        pool: Arc<dyn datafusion::execution::memory_pool::MemoryPool>,
    ) -> Self {
        Self {
            metadata: input.region_metadata().clone(),
            schema,
            samples: Arc::new(NarthexMemtableReader::new(source, input)),
            pool,
        }
    }
}

/// Schema of the series rows discovered in memtables. A physical table can have thousands of
/// tags and a scan opens one reader per memtable part, so readers of a scan share a schema that
/// holds only the tags in `columns` or read by `conjuncts`.
fn memtable_series_schema(
    metadata: &RegionMetadataRef,
    columns: &HashSet<String>,
    conjuncts: &[&Expr],
) -> SchemaRef {
    let filter_columns = conjuncts
        .iter()
        .flat_map(|expr| expr.column_refs())
        .map(|column| column.name.as_str())
        .collect::<HashSet<_>>();
    let mut fields = vec![
        Field::new(TABLE_ID_COLUMN, DataType::UInt32, false),
        Field::new(TSID_COLUMN, DataType::UInt64, false),
        Field::new(ROW_COUNT_COLUMN, DataType::UInt64, false),
    ];
    fields.extend(
        metadata
            .primary_key_columns()
            .filter(|column| {
                ![ReservedColumnId::table_id(), ReservedColumnId::tsid()]
                    .contains(&column.column_id)
                    && (columns.contains(&column.column_schema.name)
                        || filter_columns.contains(column.column_schema.name.as_str()))
            })
            .map(|column| {
                crate::sst::with_field_id(
                    Field::new(&column.column_schema.name, DataType::Utf8, true),
                    column.column_id,
                )
            }),
    );
    Arc::new(Schema::new(fields))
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
        #[cfg(feature = "enterprise")]
        if let MemtableSource::Remote(reader) = &self.samples.source {
            return Ok(reader
                .clone()
                .read(NarthexReadRequest::Series(request.projection)));
        }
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
        let mut stream = self.samples.read_series_keys(
            request.table_ids.clone(),
            Some(self.pool.clone()),
            request.metrics.clone(),
        )?;
        Ok(Box::pin(async_stream::try_stream! {
            let mut previous = None;
            let mut keys = Vec::with_capacity(1024);
            let mut duplicates = 0;
            while let Some(key) = stream.try_next().await? {
                if previous == Some(key.id()) { continue; }
                previous = Some(key.id());
                if request.ids.as_ref().is_some_and(|ids| !ids.contains(&key.id())) { continue; }
                if request.discovered.as_ref().is_some_and(|ids| ids.contains(&key.id())) {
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
                let mut reporter = crate::read::scan_util::PreparationMetrics::for_scan(request.metrics.as_ref());
                let metrics = &mut reporter.data;
                metrics.prepare_fallback_duplicate_keys += duplicates;
            }
        }))
    }
}

/// Finds series of raw memtables by ID.
struct RawSeriesLookup {
    schema: SchemaRef,
    keys: Arc<RawSeriesKeys>,
}

impl FormatReader for RawSeriesLookup {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    fn read(&self, request: SeriesReadRequest) -> Result<BoxStream<'static, Result<RecordBatch>>> {
        let (schema, tags) = sparse_projection(&self.schema, &request)?;
        let keys = self.keys.clone();
        let table_id = keys.table_id;
        Ok(Box::pin(async_stream::try_stream! {
            let ids = request
                .ids
                .as_ref()
                .ok_or_else(|| invalid("a series lookup without IDs"))?;
            let keys = keys.get(request.metrics.clone()).await?;
            let found = ids
                .iter()
                .filter(|id| id.table_id == table_id)
                .filter_map(|id| {
                    let key = keys.by_tsid.get(&id.tsid)?;
                    Some(ExactSeriesKey::from_encoded(*id, key.clone()))
                })
                .collect::<Vec<_>>();
            for found in found.chunks(1024) {
                yield series_batch(&schema, &tags, found, &request)?;
            }
        }))
    }
}

/// The keys of one table in raw memtables, which have no order to find a series by. The first lookup
/// reads them all, so that lookups in many small batches do not.
struct RawSeriesKeys {
    table_id: TableId,
    memtables: Vec<Arc<NarthexMemtableReader>>,
    pool: Arc<dyn MemoryPool>,
    keys: OnceCell<KeysByTsid>,
}

struct KeysByTsid {
    /// The keys borrow the buffers of the memtables.
    by_tsid: HashMap<u64, Bytes>,
    _reservation: MemoryReservation,
}

impl RawSeriesKeys {
    /// Upper bound of the heap per slot of the map: an entry and its control byte, at a load of 7/8.
    const SLOT_BYTES: usize = (size_of::<(u64, Bytes)>() + 1) * 8 / 7 + 1;

    async fn get(&self, metrics: Option<PartitionMetrics>) -> Result<&KeysByTsid> {
        self.keys.get_or_try_init(|| self.read(metrics)).await
    }

    async fn read(&self, metrics: Option<PartitionMetrics>) -> Result<KeysByTsid> {
        let reservation = MemoryConsumer::new("RawSeriesKeys").register(&self.pool);
        let mut by_tsid = HashMap::<u64, Bytes>::new();
        for memtable in &self.memtables {
            let mut keys = memtable.read_series_keys(
                TableIdSelection::Singleton(self.table_id),
                Some(self.pool.clone()),
                metrics.clone(),
            )?;
            while let Some(key) = keys.try_next().await? {
                if by_tsid.len() == by_tsid.capacity() {
                    let additional = by_tsid.len().max(1024);
                    reservation
                        .try_grow(additional * Self::SLOT_BYTES)
                        .context(ScanMemoryExhaustedSnafu)?;
                    by_tsid.reserve(additional);
                    reservation
                        .try_resize(by_tsid.capacity() * Self::SLOT_BYTES)
                        .context(ScanMemoryExhaustedSnafu)?;
                }
                by_tsid
                    .entry(key.id().tsid)
                    .or_insert_with(|| key.into_bytes());
            }
        }
        Ok(KeysByTsid {
            by_tsid,
            _reservation: reservation,
        })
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
    let positions: HashMap<u32, usize> = tags.iter().copied().zip(0..).collect();
    // A key has a few of the tags that a physical table can have thousands of, so a column exists
    // once a key has its tag.
    let mut values: Vec<Option<StringBuilder>> = tags.iter().map(|_| None).collect();
    for (row, key) in keys.iter().enumerate() {
        let CompositeValues::Sparse(decoded) = codec.decode(key.bytes()).context(DecodeSnafu)?
        else {
            return Err(invalid("narthex series requires sparse keys"));
        };
        for (id, value) in decoded.iter() {
            let Some(position) = positions.get(id) else {
                continue;
            };
            let value = match value {
                Value::String(value) => value.as_utf8(),
                Value::Null => continue,
                _ => return Err(invalid("narthex series requires string tags")),
            };
            let column = values[*position]
                .get_or_insert_with(|| StringBuilder::with_capacity(keys.len(), 0));
            column.append_nulls(row - column.len());
            column.append_value(value);
        }
    }
    let nulls = new_null_array(&DataType::Utf8, keys.len());
    let mut columns: Vec<ArrayRef> = vec![
        Arc::new(UInt32Array::from(
            keys.iter().map(|key| key.id().table_id).collect::<Vec<_>>(),
        )),
        Arc::new(UInt64Array::from(
            keys.iter().map(|key| key.id().tsid).collect::<Vec<_>>(),
        )),
        Arc::new(UInt64Array::from(vec![1; keys.len()])),
    ];
    columns.extend(values.into_iter().map(|column| match column {
        Some(mut column) => {
            column.append_nulls(keys.len() - column.len());
            Arc::new(column.finish()) as ArrayRef
        }
        None => nulls.clone(),
    }));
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

enum MemtableSource {
    Local(crate::memtable::MemtableRange),
    #[cfg(feature = "enterprise")]
    Remote(Arc<dyn NarthexReader>),
}

/// Reopens the pinned memtable range for independent selected-series reads. Discovery
/// projects only keys at this boundary; no rows are merged or deduplicated before the
/// prepared source combines memory and persisted samples.
struct NarthexMemtableReader {
    encoded: Option<crate::series_index::samples::bulk::NarthexBulkPart>,
    source: MemtableSource,
    schema: SchemaRef,
}

struct MemReport(
    Option<(
        crate::read::scan_util::PartitionMetrics,
        crate::memtable::MemScanMetrics,
    )>,
);

impl Drop for MemReport {
    fn drop(&mut self) {
        if let Some((partition, metrics)) = &self.0 {
            partition.report_mem_scan_metrics(&metrics.data());
        }
    }
}

/// Encoded blocks bypass the ordinary memtable iterator. Local totals survive early stream drops.
struct EncodedMemIter<I> {
    batches: I,
    partition: crate::read::scan_util::PartitionMetrics,
    data: crate::memtable::MemScanMetricsData,
}

impl<I: Iterator<Item = Result<SamplesBatch>>> Iterator for EncodedMemIter<I> {
    type Item = Result<SamplesBatch>;

    fn next(&mut self) -> Option<Self::Item> {
        let start = Instant::now();
        let next = self.batches.next();
        self.data.scan_cost += start.elapsed();
        if let Some(Ok(batch)) = &next {
            self.data.num_rows += batch.num_rows();
            self.data.num_batches += 1;
        }
        next
    }
}

impl<I> Drop for EncodedMemIter<I> {
    fn drop(&mut self) {
        self.partition.report_mem_scan_metrics(&self.data);
    }
}

impl NarthexMemtableReader {
    fn new(source: MemtableSource, input: &ScanInput) -> Self {
        let encoded = match &source {
            MemtableSource::Local(range) => match range.encoded().map(|range| range.data) {
                Some(crate::memtable::EncodedData::Narthex(part)) => Some(part),
                _ => None,
            },
            #[cfg(feature = "enterprise")]
            MemtableSource::Remote(_) => None,
        };
        Self {
            source,
            encoded,
            schema: input.mapper.input_arrow_schema(false),
        }
    }

    /// Reads candidate series keys without applying sample row visibility.
    fn read_series_keys(
        &self,
        table_ids: TableIdSelection,
        memory_pool: Option<Arc<dyn datafusion::execution::memory_pool::MemoryPool>>,
        metrics: Option<crate::read::scan_util::PartitionMetrics>,
    ) -> Result<BoxStream<'static, Result<ExactSeriesKey>>> {
        let stream = self.read(SamplesReadRequest {
            selection: crate::series_index::format::SampleSelection::LegacyKeys,
            table_id: table_ids.as_singleton(),
            memory_pool,
            metrics,
            ..Default::default()
        })?;
        let keys = stream.and_then(|batch| async move {
            batch
                .into_key()
                .ok_or_else(|| invalid("expected a series discovery key"))
        });
        Ok(Box::pin(keys.try_filter(move |key| {
            std::future::ready(table_ids.contains(key.id().table_id))
        })))
    }
}

impl SamplesFormatReader for NarthexMemtableReader {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    fn read(
        &self,
        mut request: SamplesReadRequest,
    ) -> Result<BoxStream<'static, Result<SamplesBatch>>> {
        if let Some(part) = &self.encoded {
            let projection = projection_indices(&self.schema, &request.projection)?;
            let schema = Arc::new(
                self.schema
                    .project(&projection)
                    .context(ComputeArrowSnafu)?,
            );
            let partition = request.metrics.take();
            let batches = part.selected(schema, request);
            let Some(partition) = partition else {
                return Ok(Box::pin(stream::iter(batches)));
            };
            let measured = EncodedMemIter {
                batches,
                partition,
                data: Default::default(),
            };
            return Ok(Box::pin(stream::iter(measured)));
        }
        #[cfg(not(feature = "enterprise"))]
        let MemtableSource::Local(range) = &self.source;
        #[cfg(feature = "enterprise")]
        let range = match &self.source {
            MemtableSource::Local(range) => range,
            MemtableSource::Remote(reader) => {
                let reader = reader.clone();
                let selection = request.selection.clone();
                let batches = async_stream::try_stream! {
                    let ids = selection.ids().ok_or_else(|| invalid("unselected remote samples"))?;
                    // Consecutive chunks preserve merge order and bound each request.
                    for chunk in ids.chunks(crate::sst::parquet::DEFAULT_READ_BATCH_SIZE) {
                        let mut stream = reader.clone().read(NarthexReadRequest::Samples(chunk.to_vec()));
                        while let Some(batch) = stream.try_next().await? {
                            yield batch;
                        }
                    };
                };
                return Ok(selected_samples(Box::pin(batches), request, None));
            }
        };
        // This shortcut emits synthetic rows for series identities, so it contributes
        // to discovery time without counting them as memtable samples.
        if request.projection.is_empty()
            && let Some(keys) = range.primary_keys()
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
        let mem_metrics = request
            .metrics
            .as_ref()
            .map(|_| crate::memtable::MemScanMetrics::default());
        let iter = range.build_record_batch_iter(None, mem_metrics.clone())?;
        Ok(selected_samples(stream::iter(iter), request, mem_metrics))
    }
}

fn selected_samples(
    mut batches: impl futures::Stream<Item = Result<RecordBatch>> + Send + Unpin + 'static,
    request: SamplesReadRequest,
    mem_metrics: Option<crate::memtable::MemScanMetrics>,
) -> BoxStream<'static, Result<SamplesBatch>> {
    Box::pin(async_stream::try_stream! {
        let _report = MemReport(request.metrics.clone().zip(mem_metrics));
        while let Some(batch) = batches.try_next().await? {
            let keys = batch.column_by_name(store_api::storage::consts::PRIMARY_KEY_COLUMN_NAME)
                .ok_or_else(|| invalid("narthex memtable requires a primary key"))?;
            let ids = crate::series_index::samples::SampleIds::new(keys.as_ref())?;
            let projection = projection_indices(batch.schema_ref(), &request.projection)?;
            let projected = batch.project(&projection).context(ComputeArrowSnafu)?;
            let mut start = 0;
            while start < batch.num_rows() {
                let (id, end) = ids.run(start, batch.num_rows())?;
                if request.includes(id) {
                    yield SamplesBatch::Metric {
                        batch: projected.slice(start, end - start),
                        id,
                    };
                }
                start = end;
            }
        }
    })
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, Mutex};

    use api::v1::value::ValueData;
    use datafusion::execution::memory_pool::{GreedyMemoryPool, MemoryPool};
    use datatypes::arrow::array::{Array, AsArray, DictionaryArray, StringArray, UInt32Array};
    use datatypes::arrow::datatypes::{UInt32Type, UInt64Type};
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

    #[cfg(feature = "enterprise")]
    #[tokio::test]
    async fn remote_sample_requests_are_lazy_and_bounded() {
        use common_time::Timestamp;
        use datatypes::arrow::array::BinaryArray;
        use store_api::storage::consts::PRIMARY_KEY_COLUMN_NAME;

        use crate::extension::{InclusiveTimeRange, RangeInfo};
        use crate::series_index::MetricSeriesId;
        use crate::series_index::format::SampleSelection;
        use crate::series_index::samples::encode_metric_prefix;
        use crate::sst::parquet::DEFAULT_READ_BATCH_SIZE;

        #[derive(Debug, Default)]
        struct Reader(Mutex<Vec<Vec<MetricSeriesId>>>);

        impl RangeInfo for Reader {
            fn num_rows(&self) -> u64 {
                0
            }
            fn time_range(&self) -> InclusiveTimeRange {
                (Timestamp::new_millisecond(0), Timestamp::new_millisecond(1))
            }
            fn num_row_groups(&self) -> u64 {
                1
            }
        }

        impl NarthexReader for Reader {
            fn read(
                self: Arc<Self>,
                request: NarthexReadRequest,
            ) -> crate::read::BoxedRecordBatchStream {
                let NarthexReadRequest::Samples(ids) = request else {
                    panic!("expected selected samples");
                };
                let key = encode_metric_prefix(ids[0]);
                self.0.lock().unwrap().push(ids);
                let keys = BinaryArray::from(vec![key.as_slice()]);
                let batch = RecordBatch::try_from_iter([
                    (PRIMARY_KEY_COLUMN_NAME, Arc::new(keys) as ArrayRef),
                    ("value", Arc::new(UInt64Array::from(vec![1])) as ArrayRef),
                ])
                .unwrap();
                stream::iter([Ok(batch.clone()), Ok(batch)]).boxed()
            }
        }

        let remote = Arc::new(Reader::default());
        let reader = NarthexMemtableReader {
            source: MemtableSource::Remote(remote.clone()),
            encoded: None,
            schema: Arc::new(Schema::empty()),
        };
        let selection = SampleSelection::from_sorted_ids(
            (0..=DEFAULT_READ_BATCH_SIZE as u64).map(|tsid| MetricSeriesId { table_id: 1, tsid }),
        );
        let request = SamplesReadRequest {
            projection: vec!["value".to_string()],
            selection: selection.clone(),
            ..Default::default()
        };
        let mut first = reader.read(request.clone()).unwrap();
        assert!(remote.0.lock().unwrap().is_empty());
        let Some(SamplesBatch::Metric { batch, id }) = first.try_next().await.unwrap() else {
            panic!("expected a sample");
        };
        assert_eq!(id.tsid, 0);
        assert_eq!(batch.num_columns(), 1);
        drop(first);
        let expected = selection
            .ids()
            .unwrap()
            .chunks(DEFAULT_READ_BATCH_SIZE)
            .collect::<Vec<_>>();
        assert_eq!(remote.0.lock().unwrap().as_slice(), &expected[..1]);

        // An independent read starts at the first ID and drains each chunk in order.
        remote.0.lock().unwrap().clear();
        let batches = reader
            .read(request)
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(batches.len(), 4);
        assert_eq!(remote.0.lock().unwrap().as_slice(), expected);
    }

    fn metadata_tags_stream(
        context: Arc<StreamContext>,
        hint: &MetadataTagScan,
        ranges: Vec<PartitionRange>,
        partition: usize,
        num_partitions: usize,
        logical_region: bool,
        pool: Arc<dyn MemoryPool>,
    ) -> Result<futures::stream::BoxStream<'static, Result<common_recordbatch::RecordBatch>>> {
        let metrics_set = datafusion::physical_plan::metrics::ExecutionPlanMetricsSet::default();
        let metrics = PartitionMetrics::new(
            context.input.region_metadata().region_id,
            partition,
            "SeriesScan",
            std::time::Instant::now(),
            false,
            &metrics_set,
        );
        let plan = MetadataTagPlan::new(
            context,
            hint,
            &ranges,
            partition,
            num_partitions,
            false,
            logical_region,
        )?;
        Ok(plan.into_stream(pool, metrics))
    }

    async fn collect_metadata_tags(
        context: Arc<StreamContext>,
        hint: &MetadataTagScan,
        ranges: Vec<PartitionRange>,
        partition: usize,
        num_partitions: usize,
        logical_region: bool,
        pool: Arc<dyn MemoryPool>,
    ) -> Result<Vec<common_recordbatch::RecordBatch>> {
        let mut stream = metadata_tags_stream(
            context,
            hint,
            ranges,
            partition,
            num_partitions,
            logical_region,
            pool,
        )?;
        let mut batches = Vec::new();
        while let Some(batch) = stream.try_next().await? {
            batches.push(batch);
        }
        Ok(batches)
    }

    async fn collect_single_partition(
        context: Arc<StreamContext>,
        hint: MetadataTagScan,
        logical_region: bool,
        pool: Arc<dyn MemoryPool>,
    ) -> Result<Vec<common_recordbatch::RecordBatch>> {
        let ranges = context.partition_ranges();
        collect_metadata_tags(context, &hint, ranges, 0, 1, logical_region, pool).await
    }

    fn physical_tag_rows(
        batches: &[common_recordbatch::RecordBatch],
    ) -> Vec<(u32, Option<String>)> {
        let mut rows = Vec::new();
        for batch in batches {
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
    }

    fn logical_tag_rows(batches: &[common_recordbatch::RecordBatch]) -> Vec<Option<String>> {
        let mut rows = Vec::new();
        for batch in batches {
            let tags = batch
                .column(0)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            for row in 0..batch.num_rows() {
                rows.push((!tags.is_null(row)).then(|| tags.value(row).to_string()));
            }
        }
        rows
    }

    async fn scan_metadata_partitions(
        scanner: &dyn store_api::region_engine::RegionScanner,
        pool: Arc<dyn MemoryPool>,
    ) -> Vec<common_recordbatch::RecordBatch> {
        use datafusion::physical_plan::metrics::ExecutionPlanMetricsSet;
        use store_api::region_engine::QueryScanContext;

        let metrics_set = ExecutionPlanMetricsSet::default();
        let ctx = QueryScanContext {
            explain_verbose: false,
            memory_pool: pool,
        };
        let mut batches = Vec::new();
        for partition in 0..scanner.properties().num_partitions() {
            let mut stream = scanner
                .scan_partition(&ctx, &metrics_set, partition)
                .unwrap();
            while let Some(batch) = stream.try_next().await.unwrap() {
                batches.push(batch);
            }
        }
        batches
    }

    #[tokio::test]
    async fn metadata_only_tags_stream_live_indexes_and_reject_uncovered_or_unsupported() {
        use common_time::Timestamp;
        use common_time::range::TimestampRange;
        use datafusion_common::ScalarValue;
        use datafusion_expr::{Operator, binary_expr, col, lit};
        use store_api::storage::MetadataTagScan;

        use crate::read::flat_projection::FlatProjectionMapper;
        use crate::read::scan_region::{PredicateGroup, ScanInput};

        let reads = Arc::new(Mutex::new(Vec::new()));
        let deny_samples = Arc::new(AtomicBool::new(false));
        let marked: Arc<Mutex<Option<(String, u64, u64)>>> = Arc::new(Mutex::new(None));
        let observed = reads.clone();
        let deny = deny_samples.clone();
        let marked_read = marked.clone();
        let layer = MockLayerBuilder::default()
            .reader_factory(Arc::new(move |path, _, inner: oio::Reader| {
                observed.lock().unwrap().push(path.to_owned());
                if deny.load(Ordering::SeqCst) && path.ends_with(".samples") {
                    Box::new(DeniedRead)
                } else {
                    Box::new(MarkedRead {
                        inner,
                        path: path.to_owned(),
                        marked: marked_read.clone(),
                    })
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
        let mut indexes = version
            .ssts
            .series_indexes()
            .values()
            .cloned()
            .collect::<Vec<_>>();
        indexes.sort_by_key(|handle| handle.time_range().0);
        assert_eq!(2, indexes.len());
        deny_samples.store(true, Ordering::SeqCst);
        reads.lock().unwrap().clear();
        let time_name = metadata.time_index_column().column_schema.name.clone();
        let time_lit = |value: i64| lit(ScalarValue::TimestampMillisecond(Some(value), None));
        let time_range = TimestampRange::new_inclusive(
            Some(Timestamp::new_millisecond(1000)),
            Some(Timestamp::new_millisecond(5000)),
        );
        let table_index = metadata.column_index_by_name(TABLE_ID_COLUMN).unwrap();
        let tag_index = metadata.column_index_by_name("tag_0").unwrap();
        let make_context = |predicates: Vec<datafusion_expr::Expr>,
                            indexes: Vec<crate::sst::file::FileHandle>,
                            projection: Vec<usize>| {
            let mapper = FlatProjectionMapper::new(&metadata, projection).unwrap();
            let input = ScanInput::builder(region.access_layer.clone(), mapper)
                .with_files(files.clone())
                .with_merge_mode(version.options.merge_mode())
                .with_narthex_format(true)
                .with_narthex_series_indexes(indexes)
                .with_time_range(Some(time_range))
                .with_predicate(PredicateGroup::new(&metadata, &predicates).unwrap())
                .build();
            Arc::new(StreamContext::seq_scan_ctx(input))
        };
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(1024 * 1024));
        let time_filters = || {
            vec![
                col(time_name.as_str()).gt_eq(time_lit(1000)),
                col(time_name.as_str()).lt_eq(time_lit(5000)),
            ]
        };

        let mut predicates = time_filters();
        predicates.push(col(TABLE_ID_COLUMN).eq(lit(10u32)));
        predicates.push(col("tag_0").eq(lit("a")));
        let context = make_context(predicates, indexes.clone(), vec![tag_index]);
        let batches =
            collect_single_partition(context, MetadataTagScan::Logical(10), true, pool.clone())
                .await
                .unwrap();
        assert_eq!(vec![Some("a".to_string())], logical_tag_rows(&batches));
        assert_eq!(0, pool.reserved());

        let mut predicates = time_filters();
        predicates.push(
            col(TABLE_ID_COLUMN)
                .eq(lit(10u32))
                .or(col(TABLE_ID_COLUMN).eq(lit(11u32))),
        );
        let context = make_context(predicates, indexes.clone(), vec![table_index, tag_index]);
        let batches =
            collect_single_partition(context, MetadataTagScan::Physical, false, pool.clone())
                .await
                .unwrap();
        let mut rows = physical_tag_rows(&batches);
        rows.sort();
        assert_eq!(
            vec![
                (10, Some("a".to_string())),
                (10, Some("c".to_string())),
                (11, Some("b".to_string()))
            ],
            rows
        );
        assert_eq!(0, pool.reserved());

        let mut predicates = time_filters();
        predicates.push(col(TABLE_ID_COLUMN).in_list(
            vec![lit(10u32), lit(11u32), lit(12u32), lit(14u32), lit(15u32)],
            false,
        ));
        predicates.push(col("tag_0").eq(lit("c")));
        let context = make_context(predicates, indexes.clone(), vec![table_index, tag_index]);
        let batches =
            collect_single_partition(context, MetadataTagScan::Physical, false, pool.clone())
                .await
                .unwrap();
        assert_eq!(
            vec![(10, Some("c".to_string()))],
            physical_tag_rows(&batches)
        );
        assert_eq!(0, pool.reserved());

        let mut predicates = time_filters();
        predicates.push(col(TABLE_ID_COLUMN).in_list(vec![lit(10u32), lit(11u32)], false));
        predicates.push(binary_expr(
            col("tag_0"),
            Operator::RegexMatch,
            lit("^(a|b)$"),
        ));
        let context = make_context(predicates, indexes.clone(), vec![table_index, tag_index]);
        let batches =
            collect_single_partition(context, MetadataTagScan::Physical, false, pool.clone())
                .await
                .unwrap();
        let mut rows = physical_tag_rows(&batches);
        rows.sort();
        assert_eq!(
            vec![(10, Some("a".to_string())), (11, Some("b".to_string()))],
            rows
        );
        assert_eq!(0, pool.reserved());

        let mut predicates = time_filters();
        predicates.push(col(TABLE_ID_COLUMN).eq(lit(10u32)));
        predicates.push(col("tag_0").eq(lit("a")));
        let mapper = FlatProjectionMapper::new(&metadata, vec![tag_index])
            .unwrap()
            .with_pk_dictionary_encoding();
        let input = ScanInput::builder(region.access_layer.clone(), mapper)
            .with_files(files.clone())
            .with_merge_mode(version.options.merge_mode())
            .with_narthex_format(true)
            .with_narthex_series_indexes(indexes.clone())
            .with_time_range(Some(time_range))
            .with_predicate(PredicateGroup::new(&metadata, &predicates).unwrap())
            .build();
        let context = Arc::new(StreamContext::seq_scan_ctx(input));
        let batches =
            collect_single_partition(context, MetadataTagScan::Logical(10), true, pool.clone())
                .await
                .unwrap();
        let mut rows = Vec::new();
        for batch in &batches {
            let dictionary = batch
                .column(0)
                .as_any()
                .downcast_ref::<DictionaryArray<UInt32Type>>()
                .unwrap();
            let values = dictionary
                .values()
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            for row in 0..batch.num_rows() {
                rows.push(
                    values
                        .value(dictionary.keys().value(row) as usize)
                        .to_string(),
                );
            }
        }
        assert_eq!(vec!["a".to_string()], rows);
        assert_eq!(0, pool.reserved());

        let mut predicates = time_filters();
        predicates.push(col(TABLE_ID_COLUMN).eq(lit(10u32)));
        let context = make_context(predicates, indexes.clone(), vec![tag_index, table_index]);
        let batches =
            collect_single_partition(context, MetadataTagScan::Physical, false, pool.clone())
                .await
                .unwrap();
        let mut rows = Vec::new();
        for batch in &batches {
            let tags = batch
                .column(0)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            let tables = batch
                .column(1)
                .as_any()
                .downcast_ref::<UInt32Array>()
                .unwrap();
            for row in 0..batch.num_rows() {
                rows.push((tags.value(row).to_string(), tables.value(row)));
            }
        }
        rows.sort();
        assert_eq!(
            vec![("a".to_string(), 10u32), ("c".to_string(), 10u32)],
            rows
        );
        assert_eq!(0, pool.reserved());

        let mut predicates = time_filters();
        predicates.push(col(TABLE_ID_COLUMN).eq(lit(10u32)));
        let context = make_context(predicates, indexes.clone(), vec![]);
        let batches =
            collect_single_partition(context, MetadataTagScan::Logical(10), true, pool.clone())
                .await
                .unwrap();
        assert!(
            batches
                .iter()
                .all(|batch| batch.schema.arrow_schema().fields().is_empty())
        );
        assert_eq!(
            2,
            batches.iter().map(|batch| batch.num_rows()).sum::<usize>()
        );
        assert_eq!(0, pool.reserved());

        let mut predicates = time_filters();
        predicates.push(col(TABLE_ID_COLUMN).in_list(vec![lit(10u32), lit(11u32)], false));
        let context = make_context(predicates, indexes.clone(), vec![table_index, tag_index]);
        let single = collect_single_partition(
            context.clone(),
            MetadataTagScan::Physical,
            false,
            pool.clone(),
        )
        .await
        .unwrap();
        let ranges = context.partition_ranges();
        assert_eq!(2, ranges.len());
        let partitions = [vec![ranges[0]], vec![ranges[1]]];
        let hint = MetadataTagScan::Physical;
        let mut combined = Vec::new();
        for partition in 0..2 {
            combined.extend(
                collect_metadata_tags(
                    context.clone(),
                    &hint,
                    partitions[partition].clone(),
                    partition,
                    partitions.len(),
                    false,
                    pool.clone(),
                )
                .await
                .unwrap(),
            );
        }
        let mut single_rows = physical_tag_rows(&single);
        single_rows.sort();
        let mut combined_rows = physical_tag_rows(&combined);
        combined_rows.sort();
        assert_eq!(single_rows, combined_rows);
        assert_eq!(
            vec![
                (10, Some("a".to_string())),
                (10, Some("c".to_string())),
                (11, Some("b".to_string()))
            ],
            combined_rows
        );
        assert_eq!(0, pool.reserved());

        let mut predicates = time_filters();
        predicates.push(col(TABLE_ID_COLUMN).eq(lit(10u32)));
        predicates.push(col("tag_0").eq(lit("a")));
        let context = make_context(predicates, indexes.clone(), vec![tag_index]);
        assert!(
            collect_single_partition(context, MetadataTagScan::Logical(11), true, pool.clone())
                .await
                .is_err(),
            "a mismatched logical table id must be rejected"
        );

        let mut predicates = time_filters();
        predicates.push(col(TABLE_ID_COLUMN).eq(lit(10u32)));
        predicates.push(col("field_0").gt(lit(0.0)));
        let context = make_context(predicates, indexes.clone(), vec![tag_index]);
        assert!(
            collect_single_partition(context, MetadataTagScan::Logical(10), true, pool.clone())
                .await
                .is_err(),
            "a field predicate must be rejected instead of falling back"
        );

        let predicates = vec![
            col(time_name.as_str()).gt_eq(time_lit(6000)),
            col(TABLE_ID_COLUMN).eq(lit(10u32)),
        ];
        let context = make_context(predicates, indexes.clone(), vec![tag_index]);
        assert!(
            collect_single_partition(context, MetadataTagScan::Logical(10), true, pool.clone())
                .await
                .is_err(),
            "an unimplied time conjunct must be rejected"
        );

        let mut predicates = time_filters();
        predicates.push(col(TABLE_ID_COLUMN).in_list(vec![lit(10u32), lit(11u32)], false));
        let context = make_context(
            predicates,
            vec![indexes[0].clone()],
            vec![table_index, tag_index],
        );
        assert!(
            collect_single_partition(context, MetadataTagScan::Physical, false, pool.clone())
                .await
                .is_err(),
            "an uncovered sample window must be rejected"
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
        SamplesReader::open(store.clone(), files[0].clone(), &region_dir)
            .await
            .expect("the flushed sample artifact is readable once the guard is lifted");

        let path = indexes[1]
            .meta_ref()
            .narthex_objects(&region_dir)
            .unwrap()
            .swap_remove(0)
            .0;
        let reader = ColumnarReader::open(store.clone(), indexes[1].clone(), &region_dir)
            .await
            .unwrap();
        let catalog = reader.catalog();
        let trailer = catalog.final_trailer;
        let bytes = store.read(&path).await.unwrap().to_bytes();
        let stored = &bytes[trailer.root.payload.offset as usize
            ..(trailer.root.payload.offset + u64::from(trailer.root.payload.stored)) as usize];
        let page = crate::series_index::columnar::Page::decode(
            &trailer.root.payload.unpack(stored).unwrap(),
            &trailer.root,
            trailer.depth,
            trailer.payload_end,
            &catalog.tags,
            catalog.time_bounds.is_some(),
        )
        .unwrap();
        let blocks = page.blocks().unwrap();
        assert_eq!([10, 13], [blocks[0].table_id, blocks[1].table_id]);
        let column = blocks[1]
            .columns
            .iter()
            .find(|column| column.name.as_ref() == "tag_0")
            .unwrap();
        *marked.lock().unwrap() =
            Some((path, column.payload.offset, column.payload.end().unwrap()));
        reads.lock().unwrap().clear();

        let predicates = vec![col(TABLE_ID_COLUMN).in_list(vec![lit(10u32), lit(13u32)], false)];
        let context = make_context(predicates, indexes.clone(), vec![table_index, tag_index]);
        let ranges = context.partition_ranges();
        let mut stream = metadata_tags_stream(
            context,
            &MetadataTagScan::Physical,
            ranges,
            0,
            1,
            false,
            pool.clone(),
        )
        .unwrap();
        let mut rows = 0usize;
        let error = loop {
            match stream.try_next().await {
                Ok(Some(batch)) => rows += batch.num_rows(),
                Ok(None) => panic!("the marked series block must fail the metadata read"),
                Err(error) => break error,
            }
        };
        assert_eq!(
            2, rows,
            "both readable blocks must arrive before the late error"
        );
        assert!(
            matches!(
                &error,
                crate::error::Error::OpenDal { error, .. }
                    if error.kind() == object_store::ErrorKind::Unexpected
            ),
            "unexpected error: {error:?}"
        );
        drop(stream);
        assert!(
            reads
                .lock()
                .unwrap()
                .iter()
                .all(|path| !path.ends_with(".samples")),
            "the marked metadata read must not fall back to samples"
        );
        assert_eq!(0, pool.reserved());
        engine.stop().await.unwrap();
    }

    #[tokio::test]
    async fn metadata_only_tags_read_selected_memtable_keys_without_samples() {
        use datafusion_common::ScalarValue;
        use datafusion_expr::{Operator, binary_expr, col, lit};
        use store_api::region_engine::QueryScanContext;
        use store_api::storage::{MetadataTagScan, ScanRequest};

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
        let table_index = metadata.column_index_by_name(TABLE_ID_COLUMN).unwrap();
        let tag_index = metadata.column_index_by_name("tag_0").unwrap();
        let time_name = metadata.time_index_column().column_schema.name.clone();
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(1024 * 1024));

        let mut scanner = engine
            .handle_query(
                region_id,
                ScanRequest {
                    projection: Some(vec![tag_index]),
                    filters: vec![col(TABLE_ID_COLUMN).eq(lit(10u32))],
                    metadata_tag_scan: Some(MetadataTagScan::Logical(10)),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        scanner.set_logical_region(true);
        let batches = scan_metadata_partitions(scanner.as_ref(), pool.clone()).await;
        let mut rows = logical_tag_rows(&batches);
        rows.sort();
        assert_eq!(
            vec![None, Some("a".to_string()), Some("c".to_string())],
            rows,
            "unflushed keys and the flushed index answer together"
        );
        assert_eq!(0, pool.reserved());

        let mut scanner = engine
            .handle_query(
                region_id,
                ScanRequest {
                    projection: Some(vec![tag_index]),
                    filters: vec![
                        col(TABLE_ID_COLUMN).eq(lit(10u32)),
                        col("tag_0").is_null().or(col("tag_0").not_eq(lit("a"))),
                    ],
                    metadata_tag_scan: Some(MetadataTagScan::Logical(10)),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        scanner.set_logical_region(true);
        let batches = scan_metadata_partitions(scanner.as_ref(), pool.clone()).await;
        let mut rows = logical_tag_rows(&batches);
        rows.sort();
        assert_eq!(vec![None, Some("c".to_string())], rows);
        assert_eq!(0, pool.reserved());

        let mut scanner = engine
            .handle_query(
                region_id,
                ScanRequest {
                    projection: Some(vec![tag_index]),
                    filters: vec![
                        col(TABLE_ID_COLUMN).eq(lit(10u32)),
                        col("tag_0").not_eq(lit("a")),
                    ],
                    metadata_tag_scan: Some(MetadataTagScan::Logical(10)),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        scanner.set_logical_region(true);
        let batches = scan_metadata_partitions(scanner.as_ref(), pool.clone()).await;
        assert_eq!(vec![Some("c".to_string())], logical_tag_rows(&batches));
        assert_eq!(0, pool.reserved());

        let mut scanner = engine
            .handle_query(
                region_id,
                ScanRequest {
                    projection: Some(vec![tag_index]),
                    filters: vec![
                        col(TABLE_ID_COLUMN).eq(lit(10u32)),
                        binary_expr(col("tag_0"), Operator::RegexMatch, lit("^(a|c)$")),
                    ],
                    metadata_tag_scan: Some(MetadataTagScan::Logical(10)),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        scanner.set_logical_region(true);
        let batches = scan_metadata_partitions(scanner.as_ref(), pool.clone()).await;
        let mut rows = logical_tag_rows(&batches);
        rows.sort();
        assert_eq!(vec![Some("a".to_string()), Some("c".to_string())], rows);
        assert_eq!(0, pool.reserved());

        let mut scanner = engine
            .handle_query(
                region_id,
                ScanRequest {
                    projection: Some(vec![]),
                    filters: vec![col(TABLE_ID_COLUMN).eq(lit(10u32))],
                    metadata_tag_scan: Some(MetadataTagScan::Logical(10)),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        scanner.set_logical_region(true);
        let batches = scan_metadata_partitions(scanner.as_ref(), pool.clone()).await;
        assert!(
            batches
                .iter()
                .all(|batch| batch.schema.arrow_schema().fields().is_empty())
        );
        assert_eq!(
            3,
            batches.iter().map(|batch| batch.num_rows()).sum::<usize>()
        );
        assert_eq!(0, pool.reserved());

        let tiny: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(1));
        let mut scanner = engine
            .handle_query(
                region_id,
                ScanRequest {
                    projection: Some(vec![tag_index]),
                    filters: vec![col(TABLE_ID_COLUMN).eq(lit(10u32))],
                    metadata_tag_scan: Some(MetadataTagScan::Logical(10)),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        scanner.set_logical_region(true);
        let metrics_set = datafusion::physical_plan::metrics::ExecutionPlanMetricsSet::default();
        let ctx = QueryScanContext {
            explain_verbose: false,
            memory_pool: tiny.clone(),
        };
        let mut stream = scanner.scan_partition(&ctx, &metrics_set, 0).unwrap();
        assert!(
            stream.try_next().await.is_err(),
            "a bounded pool must refuse metadata tag batches"
        );
        drop(stream);
        assert_eq!(0, tiny.reserved());

        let time_filter =
            col(time_name.as_str()).not_eq(lit(ScalarValue::TimestampMillisecond(Some(0), None)));
        let mut scanner = engine
            .handle_query(
                region_id,
                ScanRequest {
                    projection: Some(vec![tag_index]),
                    filters: vec![col(TABLE_ID_COLUMN).eq(lit(10u32)), time_filter],
                    metadata_tag_scan: Some(MetadataTagScan::Logical(10)),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        scanner.set_logical_region(true);
        let metrics_set = datafusion::physical_plan::metrics::ExecutionPlanMetricsSet::default();
        let ctx = QueryScanContext::default();
        assert!(
            scanner.scan_partition(&ctx, &metrics_set, 0).is_err(),
            "an unproven time-only conjunct must be rejected even with memtable sources"
        );
        assert_eq!(0, pool.reserved());

        let scanner = engine
            .handle_query(
                region_id,
                ScanRequest {
                    projection: Some(vec![table_index, tag_index]),
                    filters: vec![
                        col(TABLE_ID_COLUMN).in_list(vec![lit(10u32), lit(11u32)], false),
                    ],
                    metadata_tag_scan: Some(MetadataTagScan::Physical),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let batches = scan_metadata_partitions(scanner.as_ref(), pool.clone()).await;
        let mut rows = physical_tag_rows(&batches);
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
        assert_eq!(0, pool.reserved());

        for filters in [
            vec![col("tag_0").eq(lit("a"))],
            vec![col(TABLE_ID_COLUMN).not_eq(lit(10u32))],
            vec![col(TABLE_ID_COLUMN).eq(lit(10i64))],
            vec![
                col(TABLE_ID_COLUMN).eq(lit(10u32)),
                col(TABLE_ID_COLUMN).in_list(vec![lit(10u32), lit(11u32)], false),
            ],
        ] {
            let scanner = engine
                .handle_query(
                    region_id,
                    ScanRequest {
                        projection: Some(vec![table_index, tag_index]),
                        filters,
                        metadata_tag_scan: Some(MetadataTagScan::Physical),
                        ..Default::default()
                    },
                )
                .await
                .unwrap();
            let metrics_set =
                datafusion::physical_plan::metrics::ExecutionPlanMetricsSet::default();
            let ctx = QueryScanContext::default();
            assert!(
                scanner.scan_partition(&ctx, &metrics_set, 0).is_err(),
                "physical metadata tag scans require an exact table id restriction"
            );
        }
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

    #[tokio::test]
    async fn metadata_only_tags_filter_tag_only_region_partition_and_reject_sample_rules()
    -> std::result::Result<(), Box<dyn std::error::Error>> {
        use datafusion::physical_plan::metrics::ExecutionPlanMetricsSet;
        use datafusion_expr::{col, lit};
        use store_api::region_engine::QueryScanContext;
        use store_api::storage::{MetadataTagScan, ScanRequest};

        let deny_samples = Arc::new(AtomicBool::new(false));
        let deny = deny_samples.clone();
        let layer = MockLayerBuilder::default()
            .reader_factory(Arc::new(move |path, _, inner| {
                if deny.load(Ordering::SeqCst) && path.ends_with(".samples") {
                    Box::new(DeniedRead)
                } else {
                    inner
                }
            }))
            .build()?;
        let mut env = TestEnv::new().await.with_mock_layer(layer);
        let engine = env.create_engine(MitoConfig::default()).await;
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(1024 * 1024));

        for (region_num, partition_expr, expected_ids) in [
            (
                10838u32,
                partition::expr::col(TABLE_ID_COLUMN)
                    .lt(Value::UInt32(11))
                    .and(partition::expr::col("tag_0").lt(Value::from("m"))),
                vec![10u32],
            ),
            (
                10840,
                partition::expr::col("ts").lt(Value::Timestamp(
                    common_time::Timestamp::new_millisecond(2000),
                )),
                vec![10u32, 10, 11],
            ),
            (
                10842,
                partition::expr::col(TSID_COLUMN).lt(Value::UInt64(3)),
                vec![10u32, 10],
            ),
        ] {
            let region_id = RegionId::new(region_num, 0);
            let mut create = sparse_metric_create_request("narthex");
            create.partition_expr_json = Some(partition_expr.as_json_str()?);
            engine
                .handle_request(region_id, RegionRequest::Create(create))
                .await?;
            let region = engine
                .get_region(region_id)
                .ok_or_else(|| invalid("test region must exist"))?;
            let metadata = region.version().metadata.clone();
            for (table, tsid, tag, ts) in [
                (10u32, 1u64, "a", 1000i64),
                (10, 2, "z", 3000),
                (11, 3, "a", 3000),
            ] {
                let key = new_sparse_primary_key(&[tag], &metadata, table, tsid);
                engine
                    .handle_request(region_id, sparse_metric_put(key, ts, Some(1.0)))
                    .await?;
            }
            let table_index = metadata
                .column_index_by_name(TABLE_ID_COLUMN)
                .ok_or_else(|| invalid("test region must have a table id column"))?;
            let scan_table_ids =
                async || -> std::result::Result<Vec<u32>, Box<dyn std::error::Error>> {
                    let scanner = engine
                        .handle_query(
                            region_id,
                            ScanRequest {
                                projection: Some(vec![table_index]),
                                filters: vec![
                                    col(TABLE_ID_COLUMN)
                                        .in_list(vec![lit(10u32), lit(11u32)], false),
                                ],
                                metadata_tag_scan: Some(MetadataTagScan::Physical),
                                ..Default::default()
                            },
                        )
                        .await?;
                    let batches = scan_metadata_partitions(scanner.as_ref(), pool.clone()).await;
                    let mut ids: Vec<u32> = batches
                        .iter()
                        .flat_map(|batch| {
                            batch
                                .column(0)
                                .as_any()
                                .downcast_ref::<UInt32Array>()
                                .into_iter()
                                .flat_map(|array| array.iter().flatten())
                        })
                        .collect();
                    ids.sort_unstable();
                    Ok(ids)
                };
            deny_samples.store(true, Ordering::SeqCst);
            assert_eq!(expected_ids, scan_table_ids().await?);
            assert_eq!(0, pool.reserved());
            deny_samples.store(false, Ordering::SeqCst);

            let scanner = engine
                .handle_query(
                    region_id,
                    ScanRequest {
                        projection: Some(vec![table_index]),
                        metadata_tag_scan: Some(MetadataTagScan::Physical),
                        ..Default::default()
                    },
                )
                .await?;
            let metrics_set =
                datafusion::physical_plan::metrics::ExecutionPlanMetricsSet::default();
            let ctx = QueryScanContext::default();
            let error = scanner
                .scan_partition(&ctx, &metrics_set, 0)
                .err()
                .ok_or_else(|| invalid("partition rule must not replace the table id filter"))?;
            assert!(
                error
                    .to_string()
                    .contains("physical metadata tag scan requires an exact table id restriction"),
                "{error}"
            );
            assert_eq!(0, pool.reserved());

            flush_region(&engine, region_id, None).await;
            deny_samples.store(true, Ordering::SeqCst);
            assert_eq!(expected_ids, scan_table_ids().await?);
            assert_eq!(0, pool.reserved());
            deny_samples.store(false, Ordering::SeqCst);
        }

        let region_id = RegionId::new(10839, 0);
        let mut create = sparse_metric_create_request("narthex");
        create.partition_expr_json = Some(
            partition::expr::col("field_0")
                .gt_eq(Value::from(0.0f64))
                .as_json_str()?,
        );
        engine
            .handle_request(region_id, RegionRequest::Create(create))
            .await?;
        let region = engine
            .get_region(region_id)
            .ok_or_else(|| invalid("test region must exist"))?;
        let metadata = region.version().metadata.clone();
        let key = new_sparse_primary_key(&["a"], &metadata, 10, 3);
        engine
            .handle_request(region_id, sparse_metric_put(key, 2000, Some(1.0)))
            .await?;
        let tag_index = metadata
            .column_index_by_name("tag_0")
            .ok_or_else(|| invalid("test region must have a tag column"))?;
        let mut scanner = engine
            .handle_query(
                region_id,
                ScanRequest {
                    projection: Some(vec![tag_index]),
                    filters: vec![col(TABLE_ID_COLUMN).eq(lit(10u32))],
                    metadata_tag_scan: Some(MetadataTagScan::Logical(10)),
                    ..Default::default()
                },
            )
            .await?;
        scanner.set_logical_region(true);
        let metrics_set = ExecutionPlanMetricsSet::default();
        let ctx = QueryScanContext::default();
        let error = scanner
            .scan_partition(&ctx, &metrics_set, 0)
            .err()
            .ok_or_else(|| invalid("a non-tag partition rule must be rejected"))?;
        assert!(
            error.to_string().contains(
                "metadata tag scans require a tag-only or pure time-index region partition expression"
            ),
            "{error}"
        );
        engine.stop().await?;
        Ok(())
    }

    struct MarkedRead {
        inner: oio::Reader,
        path: String,
        marked: Arc<Mutex<Option<(String, u64, u64)>>>,
    }

    impl MarkedRead {
        fn marked_range(&self, range: mock::BytesRange) -> bool {
            self.marked
                .lock()
                .unwrap()
                .as_ref()
                .is_some_and(|(path, start, end)| {
                    *path == self.path
                        && range.offset() < *end
                        && range
                            .size()
                            .is_none_or(|size| range.offset() + size > *start)
                })
        }
    }

    impl mock::Read for MarkedRead {
        async fn open(
            &self,
            range: mock::BytesRange,
        ) -> mock::Result<(mock::RpRead, Box<dyn oio::ReadStreamDyn>)> {
            if self.marked_range(range) {
                return Err(mock::Error::new(
                    mock::ErrorKind::Unexpected,
                    "test guard rejects the marked series block",
                ));
            }
            self.inner.open(range).await
        }

        async fn read(
            &self,
            range: mock::BytesRange,
        ) -> mock::Result<(mock::RpRead, mock::Buffer)> {
            if self.marked_range(range) {
                return Err(mock::Error::new(
                    mock::ErrorKind::Unexpected,
                    "test guard rejects the marked series block",
                ));
            }
            self.inner.read(range).await
        }
    }

    #[tokio::test]
    async fn metadata_only_tags_reads_compacted_encoded_memtable_series()
    -> std::result::Result<(), Box<dyn std::error::Error>> {
        use datafusion_expr::{col, lit};
        use store_api::storage::{MetadataTagScan, ScanRequest};

        let deny_samples = Arc::new(AtomicBool::new(false));
        let deny = deny_samples.clone();
        let layer = MockLayerBuilder::default()
            .reader_factory(Arc::new(move |path, _, inner| {
                if deny.load(Ordering::SeqCst) && path.ends_with(".samples") {
                    Box::new(DeniedRead)
                } else {
                    inner
                }
            }))
            .build()?;
        let mut env = TestEnv::new().await.with_mock_layer(layer);
        let engine = env.create_engine(MitoConfig::default()).await;
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(1024 * 1024));
        let region_id = RegionId::new(10841, 0);
        let mut create = sparse_metric_create_request("narthex");
        create
            .options
            .insert("memtable.bulk.merge_threshold".into(), "5".into());
        create.partition_expr_json = Some(
            partition::expr::col(TSID_COLUMN)
                .lt(Value::UInt64(6))
                .and(partition::expr::col("tag_0").lt(Value::from("m")))
                .as_json_str()?,
        );
        engine
            .handle_request(region_id, RegionRequest::Create(create))
            .await?;
        let region = engine
            .get_region(region_id)
            .ok_or_else(|| invalid("test region must exist"))?;
        let metadata = region.version().metadata.clone();
        for (table, tsid, tag, ts) in [
            (10u32, 1u64, "a", 1000i64),
            (10, 6, "b", 3000),
            (11, 3, "b", 3000),
            (11, 4, "z", 3000),
            (12, 5, "b", 3000),
        ] {
            let key = new_sparse_primary_key(&[tag], &metadata, table, tsid);
            engine
                .handle_request(region_id, sparse_metric_put(key, ts, Some(1.0)))
                .await?;
        }
        for memtable in region.version().memtables.list_memtables() {
            memtable.compact(false)?;
        }
        let mut encoded_ranges = 0;
        let mut total_ranges = 0;
        for memtable in region.version().memtables.list_memtables() {
            for range in memtable
                .ranges(
                    None,
                    crate::memtable::RangesOptions::default().with_keys_only(true),
                )?
                .ranges
                .into_values()
            {
                total_ranges += 1;
                if let Some(encoded) = range.encoded() {
                    assert!(matches!(
                        encoded.data,
                        crate::memtable::EncodedData::Narthex(_)
                    ));
                    assert!(range.primary_keys().is_none());
                    encoded_ranges += 1;
                }
            }
        }
        assert_eq!(1, total_ranges);
        assert_eq!(1, encoded_ranges);

        let table_index = metadata
            .column_index_by_name(TABLE_ID_COLUMN)
            .ok_or_else(|| invalid("test region must have a table id column"))?;
        let tag_index = metadata
            .column_index_by_name("tag_0")
            .ok_or_else(|| invalid("test region must have a tag column"))?;
        deny_samples.store(true, Ordering::SeqCst);
        let scanner = engine
            .handle_query(
                region_id,
                ScanRequest {
                    projection: Some(vec![table_index, tag_index]),
                    filters: vec![
                        col(TABLE_ID_COLUMN).in_list(vec![lit(10u32), lit(11u32)], false),
                        col("tag_0").not_eq(lit("a")),
                    ],
                    metadata_tag_scan: Some(MetadataTagScan::Physical),
                    ..Default::default()
                },
            )
            .await?;
        let batches = scan_metadata_partitions(scanner.as_ref(), pool.clone()).await;
        let mut rows = physical_tag_rows(&batches);
        rows.sort();
        assert_eq!(vec![(11u32, Some("b".to_string()))], rows);
        assert_eq!(0, pool.reserved());
        deny_samples.store(false, Ordering::SeqCst);
        engine.stop().await?;
        Ok(())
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

    #[cfg(feature = "enterprise")]
    #[tokio::test]
    async fn narthex_mixed_extension_scan() -> std::result::Result<(), Box<dyn std::error::Error>> {
        use common_recordbatch::QueryMemoryTracker;
        use common_time::range::TimestampRange;
        use datatypes::arrow::datatypes::Float64Type;
        use store_api::region_engine::{QueryScanContext, RegionScanner};
        use store_api::storage::ScanRequest;

        use crate::cache::CacheStrategy;
        use crate::extension::{
            ExtensionRangeProvider, ExtensionSources, InclusiveTimeRange, MemtableTail, RangeInfo,
        };
        use crate::read::scan_region::ScanRegion;
        use crate::read::stream::ScanBatch;
        use crate::region::MitoRegionRef;
        use crate::sst::FormatType;

        struct Provider(MitoRegionRef);

        #[derive(Debug)]
        struct Tail {
            region: MitoRegionRef,
            tail: MemtableTail,
            flushed: u64,
            upper: u64,
            schema: u64,
        }

        impl RangeInfo for Tail {
            fn time_range(&self) -> InclusiveTimeRange {
                self.tail.time_range
            }

            fn num_rows(&self) -> u64 {
                self.tail.num_rows
            }

            fn num_row_groups(&self) -> u64 {
                1
            }
        }

        impl NarthexReader for Tail {
            fn read(
                self: Arc<Self>,
                read: NarthexReadRequest,
            ) -> crate::read::BoxedRecordBatchStream {
                let request = ScanRequest {
                    memtable_max_sequence: Some(self.upper),
                    ..Default::default()
                };
                Box::pin(async_stream::try_stream! {
                    let mut stream = self.region
                        .scan_leader_tail(request, self.flushed, self.schema, read)
                        .await?;
                    while let Some(batch) = stream.try_next().await? {
                        let ScanBatch::RecordBatch(batch) = batch else {
                            panic!("expected a leader tail record batch");
                        };
                        yield batch;
                    }
                })
            }
        }

        #[async_trait::async_trait]
        impl ExtensionRangeProvider for Provider {
            async fn find_sources(
                &self,
                _format: FormatType,
                _flushed: u64,
                time: TimestampRange,
                _request: &ScanRequest,
            ) -> Result<ExtensionSources> {
                let sources = self.0.capture_narthex_sources(time)?;
                let (flushed, upper, schema) = (
                    sources.flushed_sequence,
                    sources.committed_sequence,
                    sources.schema_version,
                );
                Ok(self.0.narthex_scan_sources(sources, |tail| {
                    Arc::new(Tail {
                        region: self.0.clone(),
                        tail,
                        flushed,
                        upper,
                        schema,
                    })
                }))
            }
        }

        let mut env = TestEnv::new().await;
        let engine = env.create_engine(MitoConfig::default()).await;
        let id = RegionId::new(10844, 0);
        engine
            .handle_request(
                id,
                RegionRequest::Create(sparse_metric_create_request("narthex")),
            )
            .await?;
        let region = engine.get_region(id).unwrap();
        let put = |tsid, tag| {
            let key = new_sparse_primary_key(&[tag], &region.metadata(), 10, tsid);
            engine.handle_request(id, sparse_metric_put(key, 1000, Some(tsid as f64)))
        };
        let follower_version = region.version();
        put(1, "sst").await?;
        flush_region(&engine, id, None).await;
        let scan = |limit| {
            let mut scan = ScanRegion::new(
                follower_version.clone(),
                region.access_layer(),
                ScanRequest::default(),
                CacheStrategy::Disabled,
            )
            .with_max_concurrent_scan_files(1)
            .with_scan_memory_tracker(QueryMemoryTracker::builder(limit).build());
            scan.set_extension_range_provider(Box::new(Provider(region.clone())));
            scan
        };
        let mut sources = region.capture_narthex_sources(TimestampRange::min_to_max())?;
        sources.schema_version += 1;
        let ExtensionSources::Narthex(stale) =
            region.narthex_scan_sources(sources, |_| unreachable!())
        else {
            unreachable!()
        };
        assert!(matches!(
            stale.prepare(&mut region.version(), &ScanRequest::default()),
            Err(crate::error::Error::StaleLeaderView { .. })
        ));
        scan(1 << 24).series_scan().await?.check_scan_limit()?;
        put(2, "tail").await?;
        assert!(matches!(
            scan(0).series_scan().await?.check_scan_limit(),
            Err(crate::error::Error::TooManyFilesToRead { .. })
        ));
        let scanner = scan(1 << 24).series_scan().await?;
        let mut stream = scanner.build_stream().await?;
        let mut values = vec![];
        while let Some(batch) = stream.try_next().await? {
            let data = batch.df_record_batch();
            values.extend_from_slice(
                data.column_by_name("field_0")
                    .unwrap()
                    .as_primitive::<Float64Type>()
                    .values(),
            );
        }
        values.sort_by(f64::total_cmp);
        assert_eq!(values, [1.0, 2.0]);
        scanner.check_scan_limit()?;

        let tiny = Arc::new(GreedyMemoryPool::new(1));
        let ctx = QueryScanContext {
            memory_pool: tiny.clone(),
            ..Default::default()
        };
        let scanner = scan(1 << 24).series_scan().await?;
        let mut stream = scanner.scan_partition(&ctx, &Default::default(), 0)?;
        assert!(stream.try_next().await.is_err());
        drop(stream);
        assert_eq!(tiny.reserved(), 0);
        Ok(())
    }

    #[cfg(feature = "enterprise")]
    #[tokio::test]
    async fn leader_tail_series_at_coalesced_boundary()
    -> std::result::Result<(), Box<dyn std::error::Error>> {
        use common_time::range::TimestampRange;
        use store_api::storage::ScanRequest;

        use crate::read::stream::ScanBatch;

        let mut env = TestEnv::new().await;
        let engine = env.create_engine(MitoConfig::default()).await;
        let id = RegionId::new(10843, 0);
        let mut create = sparse_metric_create_request("narthex");
        // Keep the small writes in raw fragments until they coalesce.
        create
            .options
            .remove("memtable.bulk.encode_bytes_threshold");
        create.options.remove("memtable.bulk.encode_row_threshold");
        create.options.remove("memtable.bulk.merge_threshold");
        engine
            .handle_request(id, RegionRequest::Create(create))
            .await?;
        let region = engine.get_region(id).unwrap();
        let put = |tsid, tag, ts| {
            let key = new_sparse_primary_key(&[tag], &region.metadata(), 10, tsid);
            engine.handle_request(id, sparse_metric_put(key, ts, Some(1.0)))
        };
        put(1, "old", 1000).await?;
        let view = region.capture_narthex_sources(TimestampRange::min_to_max())?;
        // The 64th small write coalesces the raw fragments across the fence.
        put(1, "old", 1001).await?;
        for ts in 1002..1064 {
            put(2, "new", ts).await?;
        }
        let memtables = region.version().memtables.list_memtables();
        let ranges = memtables[0].ranges(
            None,
            crate::memtable::RangesOptions::default().with_keys_only(true),
        )?;
        assert_eq!(ranges.ranges.len(), 1);
        let raw = ranges.ranges.values().next().unwrap();
        assert_eq!(raw.primary_keys().unwrap().count(), 2);
        assert!(!raw.filters_unmerged_versions());
        assert!(raw.stats().max_sequence > view.committed_sequence);
        let mut stream = region
            .scan_leader_tail(
                ScanRequest {
                    memtable_max_sequence: Some(view.committed_sequence),
                    ..Default::default()
                },
                view.flushed_sequence,
                view.schema_version,
                NarthexReadRequest::Series(vec![TSID_COLUMN.to_string()]),
            )
            .await?;
        let mut ids = vec![];
        while let Some(ScanBatch::RecordBatch(batch)) = stream.try_next().await? {
            ids.extend_from_slice(batch.column(0).as_primitive::<UInt64Type>().values());
        }
        assert_eq!(ids, [1]);
        Ok(())
    }

    #[cfg(feature = "enterprise")]
    #[tokio::test]
    async fn leader_tail_selects_encoded_blocks_before_decoding()
    -> std::result::Result<(), Box<dyn std::error::Error>> {
        use common_time::range::TimestampRange;
        use datatypes::arrow::datatypes::Float64Type;
        use store_api::storage::ScanRequest;
        use store_api::storage::consts::PRIMARY_KEY_COLUMN_NAME;

        use crate::read::stream::ScanBatch;
        use crate::series_index::MetricSeriesId;
        use crate::series_index::samples::SampleIds;
        use crate::series_index::samples::reader::DECODED_MEMTABLE_ROWS;

        let mut env = TestEnv::new().await;
        let engine = env.create_engine(MitoConfig::default()).await;
        let region_id = RegionId::new(10842, 0);
        let mut create = sparse_metric_create_request("narthex");
        create
            .options
            .insert("memtable.bulk.merge_threshold".into(), "4".into());
        engine
            .handle_request(region_id, RegionRequest::Create(create))
            .await?;
        let region = engine.get_region(region_id).unwrap();
        let mut ids = Vec::new();
        for tsid in 1..=4 {
            let key = new_sparse_primary_key(&[&tsid.to_string()], &region.metadata(), 10, tsid);
            engine
                .handle_request(region_id, sparse_metric_put(key, 1000, Some(tsid as f64)))
                .await?;
            ids.push(MetricSeriesId { table_id: 10, tsid });
        }
        for memtable in region.version().memtables.list_memtables() {
            memtable.compact(false)?;
        }
        let view = region.capture_narthex_sources(TimestampRange::min_to_max())?;
        let mut decoded = Vec::new();
        for size in [4, 2, 1] {
            let before = DECODED_MEMTABLE_ROWS.get();
            let mut actual = Vec::new();
            for chunk in ids.chunks(size) {
                let mut stream = region
                    .scan_leader_tail(
                        ScanRequest {
                            memtable_max_sequence: Some(view.committed_sequence),
                            ..Default::default()
                        },
                        view.flushed_sequence,
                        view.schema_version,
                        NarthexReadRequest::Samples(chunk.to_vec()),
                    )
                    .await?;
                while let Some(ScanBatch::RecordBatch(batch)) = stream.try_next().await? {
                    let keys = SampleIds::new(
                        batch
                            .column_by_name(PRIMARY_KEY_COLUMN_NAME)
                            .unwrap()
                            .as_ref(),
                    )?;
                    let values = batch
                        .column_by_name("field_0")
                        .unwrap()
                        .as_primitive::<Float64Type>();
                    for row in 0..batch.num_rows() {
                        let id = keys.id(row)?;
                        assert_eq!(values.value(row), id.tsid as f64);
                        actual.push(id);
                    }
                }
            }
            assert_eq!(actual, ids);
            decoded.push(DECODED_MEMTABLE_ROWS.get() - before);
        }
        assert_eq!(decoded, [4, 4, 4]);
        Ok(())
    }

    #[cfg(feature = "enterprise")]
    #[tokio::test]
    async fn leader_tail_reads_at_discovery_or_requests_a_new_view()
    -> std::result::Result<(), Box<dyn std::error::Error>> {
        use common_time::range::TimestampRange;
        use datafusion_expr::{col, lit};
        use datatypes::arrow::datatypes::Float64Type;
        use store_api::region_engine::RegionRole;
        use store_api::storage::consts::PRIMARY_KEY_COLUMN_NAME;
        use store_api::storage::{MetadataTagScan, ScanRequest};

        use crate::read::stream::{ScanBatch, ScanBatchStream};
        use crate::series_index::MetricSeriesId;
        use crate::series_index::samples::SampleIds;

        let mut env = TestEnv::new().await;
        let engine = env.create_engine(MitoConfig::default()).await;
        let region_id = RegionId::new(10838, 0);
        let mut create = sparse_metric_create_request("narthex");
        create
            .options
            .insert("memtable.bulk.merge_threshold".into(), "3".into());
        engine
            .handle_request(region_id, RegionRequest::Create(create))
            .await?;
        let region = engine.get_region(region_id).unwrap();
        let id = MetricSeriesId {
            table_id: 10,
            tsid: 1,
        };
        let put = |tsid, tag, value| {
            let key = new_sparse_primary_key(&[tag], &region.metadata(), id.table_id, tsid);
            engine.handle_request(region_id, sparse_metric_put(key, 1000, Some(value)))
        };
        put(id.tsid, "a", 1.0).await?;
        let view = region.capture_narthex_sources(TimestampRange::min_to_max())?;
        let scan = |upper| {
            region.scan_leader_tail(
                ScanRequest {
                    memtable_max_sequence: Some(upper),
                    ..Default::default()
                },
                view.flushed_sequence,
                view.schema_version,
                NarthexReadRequest::Samples(vec![id]),
            )
        };
        let check = async |mut stream: ScanBatchStream, value: f64| -> Result<()> {
            let Some(ScanBatch::RecordBatch(batch)) = stream.try_next().await? else {
                panic!("expected a selected sample");
            };
            assert_eq!(1, batch.num_rows());
            let keys = batch.column_by_name(PRIMARY_KEY_COLUMN_NAME).unwrap();
            assert_eq!(id, SampleIds::new(keys.as_ref())?.id(0)?);
            let values = batch
                .column_by_name("field_0")
                .unwrap()
                .as_primitive::<Float64Type>();
            assert_eq!(value, values.value(0));
            assert!(stream.try_next().await?.is_none());
            Ok(())
        };

        // Raw writes still contain the earlier version of the same point.
        put(id.tsid, "a", 2.0).await?;
        check(scan(view.committed_sequence).await?, 1.0).await?;

        // Compaction can discard it. A successful empty stream would lose data.
        put(2, "b", 3.0).await?;
        for memtable in region.version().memtables.list_memtables() {
            memtable.compact(false)?;
        }
        assert!(matches!(
            scan(view.committed_sequence).await,
            Err(crate::error::Error::StaleLeaderView { .. })
        ));
        let fresh = region.capture_narthex_sources(TimestampRange::min_to_max())?;
        check(scan(fresh.committed_sequence).await?, 2.0).await?;
        let mut series = region
            .scan_leader_tail(
                ScanRequest {
                    metadata_tag_scan: Some(MetadataTagScan::Logical(id.table_id)),
                    filters: vec![col("tag_0").eq(lit("a"))],
                    memtable_max_sequence: Some(fresh.committed_sequence),
                    ..Default::default()
                },
                fresh.flushed_sequence,
                fresh.schema_version,
                NarthexReadRequest::Series(vec![TSID_COLUMN.to_string()]),
            )
            .await?;
        let Some(ScanBatch::RecordBatch(batch)) = series.try_next().await? else {
            panic!("expected a matching series");
        };
        assert_eq!(batch.num_rows(), 1);
        assert_eq!(
            batch.column(0).as_primitive::<UInt64Type>().value(0),
            id.tsid
        );
        assert!(series.try_next().await?.is_none());

        // The captured sequence and schema still match after a demotion.
        engine.set_region_role(region_id, RegionRole::Follower)?;
        assert!(matches!(
            scan(fresh.committed_sequence).await,
            Err(crate::error::Error::StaleLeaderView { .. })
        ));

        Ok(())
    }

    #[cfg(feature = "enterprise")]
    #[tokio::test]
    async fn narthex_sources_keep_series_indexes_across_a_compacted_time_gap()
    -> std::result::Result<(), Box<dyn std::error::Error>> {
        use common_time::Timestamp;
        use common_time::range::TimestampRange;
        use store_api::region_engine::RegionRole;

        let mut env = TestEnv::new().await;
        let engine = env.create_engine(MitoConfig::default()).await;
        let id = RegionId::new(10839, 0);
        let create = sparse_metric_create_request("narthex");
        engine
            .handle_request(id, RegionRequest::Create(create))
            .await?;
        let region = engine.get_region(id).unwrap();
        for (tsid, tag, ts) in [(1, "left", 1000), (2, "right", 5000)] {
            let key = new_sparse_primary_key(&[tag], &region.metadata(), 10, tsid);
            engine
                .handle_request(id, sparse_metric_put(key, ts, Some(1.0)))
                .await?;
            flush_region(&engine, id, None).await;
        }

        let instant = Some(Timestamp::new_millisecond(3000));
        let gap = TimestampRange::new_inclusive(instant, instant);
        let before = region.capture_narthex_sources(gap)?;
        assert!(before.files.is_empty());
        assert!(before.series_indexes.is_empty());

        let compact = store_api::region_request::RegionCompactRequest {
            options: api::v1::region::compact_request::Options::StrictWindow(
                api::v1::region::StrictWindow { window_seconds: 60 },
            ),
            ..Default::default()
        };
        engine
            .handle_request(id, RegionRequest::Compact(compact))
            .await?;
        let after = region.capture_narthex_sources(gap)?;
        assert_eq!(1, after.files.len());
        // Neither index overlaps the query, but both cover the new sample file.
        assert_eq!(2, after.series_indexes.len());
        assert!(after.tail.is_none());

        engine.set_region_role(id, RegionRole::Follower)?;
        assert!(matches!(
            region.capture_narthex_sources(gap),
            Err(crate::error::Error::StaleLeaderView { .. })
        ));
        engine.stop().await?;
        Ok(())
    }

    #[tokio::test]
    async fn metadata_only_tags_prune_v2_index_by_scan_time_range() {
        use common_time::Timestamp;
        use common_time::range::TimestampRange;
        use datafusion_expr::{col, lit};

        use crate::read::flat_projection::FlatProjectionMapper;
        use crate::read::scan_region::{PredicateGroup, ScanInput};

        let mut env = TestEnv::new().await;
        let engine = env
            .create_engine(MitoConfig {
                experimental_series_index_maintenance_interval: std::time::Duration::from_secs(
                    3600,
                ),
                min_compaction_interval: std::time::Duration::from_secs(3600),
                ..Default::default()
            })
            .await;
        let region_id = RegionId::new(10838, 0);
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
        let put = |table: u32, tsid: u64, tag: &str, ts: i64| {
            let key = new_sparse_primary_key(&[tag], &metadata, table, tsid);
            let RegionRequest::Put(put) = sparse_metric_put(key, ts, Some(1.0)) else {
                unreachable!();
            };
            put
        };
        for (table, tsid, tag, ts) in [
            (10u32, 1u64, "old_same_bucket", 1_000i64),
            (10, 2, "recent_same_bucket", 5_000),
            (10, 3, "older_bucket", -120_000),
            (10, 4, "future_bucket", 120_000),
        ] {
            let put = put(table, tsid, tag, ts);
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
        let indexes = version
            .ssts
            .series_indexes()
            .values()
            .cloned()
            .collect::<Vec<_>>();
        let time_range = TimestampRange::new_inclusive(
            Some(Timestamp::new_millisecond(1_000)),
            Some(Timestamp::new_millisecond(6_000)),
        );
        let table_index = metadata.column_index_by_name(TABLE_ID_COLUMN).unwrap();
        let tag_index = metadata.column_index_by_name("tag_0").unwrap();
        let predicates = vec![col(TABLE_ID_COLUMN).eq(lit(10u32))];
        let mapper = FlatProjectionMapper::new(&metadata, vec![table_index, tag_index]).unwrap();
        let input = ScanInput::builder(region.access_layer.clone(), mapper)
            .with_files(files)
            .with_merge_mode(version.options.merge_mode())
            .with_narthex_format(true)
            .with_narthex_series_indexes(indexes)
            .with_time_range(Some(time_range))
            .with_predicate(PredicateGroup::new(&metadata, &predicates).unwrap())
            .build();
        let context = Arc::new(StreamContext::seq_scan_ctx(input));
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(1024 * 1024));
        let batches =
            collect_single_partition(context, MetadataTagScan::Physical, false, pool.clone())
                .await
                .unwrap();
        let mut rows = physical_tag_rows(&batches);
        rows.sort();
        assert_eq!(
            vec![
                (10, Some("old_same_bucket".to_string())),
                (10, Some("recent_same_bucket".to_string()))
            ],
            rows
        );
        assert_eq!(0, pool.reserved());
        engine.stop().await.unwrap();
    }

    #[tokio::test]
    async fn metadata_time_range_keeps_v1_series_without_bounds() {
        use common_time::Timestamp;
        use common_time::range::TimestampRange;
        use datatypes::arrow::array::UInt64Array;

        use crate::sst::file::{FileHandle, FileMeta};
        use crate::test_util::new_noop_file_purger;

        let store =
            object_store::ObjectStore::new(object_store::services::Memory::default()).unwrap();
        let handle = FileHandle::new(
            serde_json::from_str::<FileMeta>(include_str!(
                "../../../../../../tests/compatibility/manifest/narthex/series-v1-meta.json"
            ))
            .unwrap(),
            new_noop_file_purger(),
        );
        let dir = "compat-v1-series";
        let (path, _) = handle
            .meta_ref()
            .narthex_objects(dir)
            .unwrap()
            .swap_remove(0);
        store
            .write(
                &path,
                include_bytes!(
                    "../../../../../../tests/compatibility/manifest/narthex/series-v1.part"
                )
                .to_vec(),
            )
            .await
            .unwrap();
        let reader = ColumnarReader::open(store, handle, dir).await.unwrap();
        let request = SeriesReadRequest {
            projection: vec![TSID_COLUMN.to_string()],
            time_range: TimestampRange::new(
                Timestamp::new_millisecond(70_000),
                Timestamp::new_millisecond(80_000),
            ),
            ..Default::default()
        };
        let mut stream = reader.read(request).unwrap();
        let mut tsids = Vec::new();
        while let Some(batch) = stream.try_next().await.unwrap() {
            tsids.extend(
                batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<UInt64Array>()
                    .unwrap()
                    .values()
                    .iter()
                    .copied(),
            );
        }
        assert_eq!(tsids, [1, 2]);
    }
}
