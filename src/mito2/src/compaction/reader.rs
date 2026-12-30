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

use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;

use arrow_schema::extension::EXTENSION_TYPE_METADATA_KEY;
use common_telemetry::error;
use common_time::Timestamp;
use common_time::range::TimestampRange;
use common_time::timestamp::TimeUnit;
use datafusion_common::ScalarValue;
use datafusion_expr::Expr;
use datatypes::arrow::array::{AsArray, UInt64Array};
use datatypes::arrow::datatypes::UInt64Type;
use datatypes::arrow::record_batch::RecordBatch;
use datatypes::timestamp::timestamp_array_to_primitive;
use futures::{FutureExt, StreamExt, TryStreamExt};
use parquet::file::metadata::{PageIndexPolicy, ParquetMetaData};
use snafu::{OptionExt, ResultExt};
use store_api::metadata::RegionMetadataRef;
use store_api::storage::SequenceNumber;

use crate::access_layer::AccessLayerRef;
use crate::batch_size::{estimate_batch_size, row_group_statistics};
#[cfg(feature = "enterprise")]
use crate::cache::remote_cache::RemoteReadContext;
use crate::cache::{CacheManagerRef, CacheStrategy};
use crate::compaction::json2::{
    Json2RewritePlans, collect_json2_rewrite_plans_from_parquet, rewrite_json2_schema,
};
use crate::error::{
    InvalidRecordBatchSnafu, NewRecordBatchSnafu, Result, TimeRangePredicateOverflowSnafu,
};
use crate::read::FlatSource;
use crate::read::flat_projection::FlatProjectionMapper;
use crate::read::read_columns::ReadColumns;
use crate::read::scan_region::{PredicateGroup, ScanInput};
use crate::read::seq_scan::SeqScan;
use crate::read::stream::spawn_compact_stream;
use crate::region::options::MergeMode;
use crate::sst::file::{FileHandle, FileTimeRange};
use crate::sst::parquet::flat_format::{sequence_column_index, time_index_column_index};
use crate::sst::parquet::json_align;
use crate::sst::parquet::reader::MetadataCacheMetrics;
use crate::sst::parquet::{Json2RewriteTargets, Json2TargetLayout};
use crate::sst::parquet::{decoded_input_size, row_group_size_for};

/// Builders to create [BoxedRecordBatchStream] for compaction.
pub(crate) struct CompactionSstReaderBuilder<'a> {
    pub(crate) metadata: RegionMetadataRef,
    pub(crate) sst_layer: AccessLayerRef,
    pub(crate) cache: CacheManagerRef,
    pub(crate) inputs: &'a [FileHandle],
    pub(crate) append_mode: bool,
    pub(crate) narthex_format: bool,
    pub(crate) filter_deleted: bool,
    pub(crate) time_range: Option<TimestampRange>,
    pub(crate) merge_mode: MergeMode,
    /// Max number of inputs decoded concurrently ahead of the merge.
    pub(crate) read_parallelism: usize,
    /// Remote-cache settings of the merge, absent when the inputs stay local.
    #[cfg(feature = "enterprise")]
    pub(crate) remote_read: Option<Arc<RemoteReadContext>>,
    /// Reads a missing input as an empty range instead of failing the merge.
    ///
    /// The edit a successful merge publishes removes every input from the manifest, so enabling
    /// this drops the rows of the missing input. It mirrors the emergency switch the query path
    /// honors and exists to keep a datanode usable until the object is restored.
    pub(crate) ignore_file_not_found: bool,
}

/// Decides once whether a compaction captures JSON2 remainder shapes.
///
/// Shapes are only safe where the whole compaction stays in the flat layout and no row is ever
/// folded into another: `narthex` reads samples instead of flat Parquet, a primary-key output
/// converts a different batch layout, and `append` mode is the only merge mode that never fills
/// a field from an older version of the same row.
fn capture_json2_shapes(append_mode: bool, flat_output: bool, narthex_format: bool) -> bool {
    append_mode && flat_output && !narthex_format
}

impl CompactionSstReaderBuilder<'_> {
    /// Build a [FlatSource] that yields Arrow `RecordBatch`s from reading all the input SST files,
    /// for compaction. The schema of the [FlatSource] is unified.
    ///
    /// This test-only entry captures nothing: only a compaction that states its output layout
    /// can decide that its rows keep their shapes.
    #[cfg(test)]
    pub(crate) async fn build_flat_sst_reader(self) -> Result<FlatSource> {
        let parquet_metadata = self.collect_parquet_metadata().await?;
        self.build_flat_sst_reader_from(parquet_metadata, false)
            .await
    }

    /// Like [Self::build_flat_sst_reader], and also returns the output row group size for
    /// `configured` from the decoded value bytes that the input footers record.
    ///
    /// `flat_output` states whether the compaction writes the flat layout, which this read must
    /// know before it decides whether its rows can carry JSON2 remainder shapes.
    pub(crate) async fn build_flat_sst_reader_and_row_group_size(
        self,
        configured: usize,
        flat_output: bool,
    ) -> Result<(FlatSource, usize)> {
        let parquet_metadata = self.collect_parquet_metadata().await?;
        let (rows, bytes) = decoded_input_size(parquet_metadata.iter().map(Arc::as_ref));
        let source = self
            .build_flat_sst_reader_from(parquet_metadata, flat_output)
            .await?;
        Ok((source, row_group_size_for(rows, bytes, configured)))
    }

    async fn build_flat_sst_reader_from(
        self,
        parquet_metadata: Vec<Arc<ParquetMetaData>>,
        flat_output: bool,
    ) -> Result<FlatSource> {
        let plans = collect_json2_rewrite_plans_from_parquet(&self.metadata, &parquet_metadata)?;
        let capture_shape =
            capture_json2_shapes(self.append_mode, flat_output, self.narthex_format);
        let targets = json2_rewrite_targets(&self.metadata, &plans, capture_shape)?;
        // The one shape decision of this compaction, applied to the source schema below.
        let shaped_columns = shaped_columns(&self.metadata, &targets);
        let scan_input = self.build_scan_input(&parquet_metadata, targets)?;

        let schema = scan_input.mapper.output_schema();
        let schema = rewrite_json2_schema(schema.arrow_schema(), &plans);
        // Shapes are writer-internal: they stay in this stream to the shared SST writer, which
        // strips them before the physical write, and no query reads this schema.
        let schema = json_align::with_shaped_columns(schema, &shaped_columns);

        // Erase the nested scan future before embedding it in the compaction task.
        let stream = SeqScan::new(scan_input)
            .build_flat_reader_for_compaction()
            .boxed()
            .await?;
        Ok(FlatSource::new_stream(schema, stream))
    }

    fn build_scan_input(
        self,
        parquet_metadata: &[Arc<ParquetMetaData>],
        targets: Json2RewriteTargets,
    ) -> Result<ScanInput> {
        let batch_size = estimate_batch_size(
            parquet_metadata
                .iter()
                .flat_map(|metadata| row_group_statistics(metadata)),
        );

        let projection = (0..self.metadata.column_metadatas.len()).collect();
        let read_column_ids = self
            .metadata
            .column_metadatas
            .iter()
            .map(|x| x.column_id)
            .collect::<Vec<_>>();

        let read_columns = ReadColumns::new(read_column_ids);
        let mapper = FlatProjectionMapper::new_with_json2_rewrite_targets(
            &self.metadata,
            projection,
            read_columns,
            &targets,
        )?;

        let scan_input = ScanInput::builder(self.sst_layer, mapper)
            .with_json2_rewrite_targets(targets)
            .with_files(self.inputs.to_vec())
            .with_compaction(true)
            .with_narthex_format(self.narthex_format)
            .with_compaction_read_parallelism(self.read_parallelism)
            .with_batch_size(batch_size)
            .with_append_mode(self.append_mode);
        // We use special cache strategy for compaction.
        let scan_input = scan_input.with_cache(CacheStrategy::Compaction(self.cache));
        #[cfg(feature = "enterprise")]
        let scan_input = scan_input.with_remote_read(self.remote_read.clone());
        let mut scan_input = scan_input
            .with_filter_deleted(self.filter_deleted)
            // A missing input fails the merge by default: the published edit removes every
            // input, so reading it as an empty range would delete its rows. The emergency
            // switch shared with the query path makes that loss an explicit operator choice.
            .with_ignore_file_not_found(self.ignore_file_not_found)
            .with_merge_mode(self.merge_mode);

        // Narthex prepared reads take sample time bounds from ScanInput::time_range;
        // setting only the predicate below does not populate those bounds. Pass the
        // half-open compaction window explicitly so an SST spanning multiple windows
        // contributes only rows belonging to this output window.
        if self.narthex_format {
            scan_input = scan_input.with_time_range(self.time_range);
        }
        // This serves as a workaround of https://github.com/GreptimeTeam/greptimedb/issues/3944
        // by converting time ranges into predicate.
        if let Some(time_range) = self.time_range {
            scan_input =
                scan_input.with_predicate(time_range_to_predicate(time_range, &self.metadata)?);
        }

        Ok(scan_input.build())
    }

    /// Reads the footers of all inputs concurrently, keeping the input order.
    ///
    /// A file that cannot be read fails the whole merge: footers not only size the output row
    /// groups and drive JSON2 schema planning, the published edit removes every input regardless,
    /// so skipping an unreadable file drops its rows. Only an operator who enables
    /// [`CompactionSstReaderBuilder::ignore_file_not_found`] accepts that loss.
    async fn collect_parquet_metadata(&self) -> Result<Vec<Arc<ParquetMetaData>>> {
        if self.narthex_format {
            return Ok(Vec::new());
        }
        let reads: Vec<_> = self
            .inputs
            .iter()
            .map(|file_handle| self.read_parquet_metadata(file_handle))
            .collect();
        let metadata: Vec<Option<_>> = futures::stream::iter(reads)
            .buffered(MAX_CONCURRENT_METADATA_READS)
            .try_collect()
            .await?;
        Ok(metadata.into_iter().flatten().collect())
    }

    /// Reads the parquet metadata of `file_handle`, or `None` when the object is gone and
    /// skipping is enabled.
    async fn read_parquet_metadata(
        &self,
        file_handle: &FileHandle,
    ) -> Result<Option<Arc<ParquetMetaData>>> {
        let file_path =
            file_handle.file_path(self.sst_layer.table_dir(), self.sst_layer.path_type());
        let file_size = file_handle.meta_ref().file_size;
        let metadata = self
            .sst_layer
            .read_sst(file_handle.clone())
            .cache(CacheStrategy::Compaction(self.cache.clone()))
            .read_parquet_metadata(
                &file_path,
                file_size,
                &mut MetadataCacheMetrics::default(),
                PageIndexPolicy::default(),
            )
            .await;
        match metadata {
            Ok(metadata) => Ok(Some(metadata.parquet_metadata())),
            Err(error) if self.ignore_file_not_found && error.is_object_not_found() => {
                error!(
                    error; "Compaction input is missing and is read as empty; its rows are lost when the edit commits, file: {}",
                    file_handle.file_id().file_id()
                );
                Ok(None)
            }
            Err(error) => Err(error),
        }
    }
}

/// Names of the JSON2 columns whose compaction rows carry remainder shapes.
fn shaped_columns(metadata: &RegionMetadataRef, targets: &Json2RewriteTargets) -> HashSet<String> {
    targets
        .iter()
        .filter(|(_, layout)| layout.capture_shape)
        .filter_map(|(column_id, _)| metadata.column_by_id(*column_id))
        .map(|column| column.column_schema.name.clone())
        .collect()
}

/// Resolve shared physical layouts before constructing any per-file readers.
pub(crate) fn json2_rewrite_targets(
    metadata: &RegionMetadataRef,
    plans: &Json2RewritePlans,
    capture_shape: bool,
) -> Result<Json2RewriteTargets> {
    let mut json2_target_layouts = BTreeMap::new();
    for (name, plan) in plans {
        let Some(column) = metadata.column_by_name(name) else {
            continue;
        };
        let extension_metadata = column
            .column_schema
            .metadata()
            .get(EXTENSION_TYPE_METADATA_KEY)
            .cloned()
            .with_context(|| InvalidRecordBatchSnafu {
                reason: format!("JSON2 target column '{name}' has no extension metadata"),
            })?;
        json2_target_layouts.insert(
            column.column_id,
            Json2TargetLayout {
                extension_metadata,
                target_layout: plan.target_layout.clone(),
                capture_shape: capture_shape
                    && column.semantic_type == api::v1::SemanticType::Field
                    && column.column_schema.data_type.is_json2()
                    && matches!(column.column_schema.path_index_options(), Ok(Some(_))),
            },
        );
    }
    Ok(Arc::new(json2_target_layouts))
}

/// Max number of input footers read at the same time.
const MAX_CONCURRENT_METADATA_READS: usize = 8;

/// Number of merged batches buffered between the merge task and the SST writer.
pub(crate) const MERGED_BATCH_CHANNEL_SIZE: usize = 2;

/// Reads and merges `source` on a separate task, so the SST writer can encode
/// merged batches while the next ones are being read and merged.
pub(crate) fn spawn_merge(source: FlatSource) -> FlatSource {
    let schema = source.schema().clone();
    let stream = spawn_compact_stream(source.into_stream(), MERGED_BATCH_CHANNEL_SIZE, None);
    FlatSource::new_stream(schema, stream)
}

/// Sets the sequence of every row outside `ranges` to `sequence`. The ranges are sorted, disjoint
/// and inclusive. `unit` is the unit of the time index column.
pub(crate) fn replace_sequences_outside(
    source: FlatSource,
    unit: TimeUnit,
    sequence: SequenceNumber,
    ranges: &[FileTimeRange],
) -> FlatSource {
    let schema = source.schema().clone();
    // Rounds outwards. A bound that does not fit the unit extends its range.
    let ranges = ranges
        .iter()
        .map(|(start, end)| {
            (
                start.convert_to(unit).map_or(i64::MIN, |ts| ts.value()),
                end.convert_to_ceil(unit).map_or(i64::MAX, |ts| ts.value()),
            )
        })
        .collect::<Vec<_>>();
    let stream = source.into_stream().map(move |batch| {
        let batch = batch?;
        replace_batch_sequences_outside(&batch, sequence, &ranges)
    });
    FlatSource::new_stream(schema, stream.boxed())
}

/// `ranges` are in the unit of the time index column.
fn replace_batch_sequences_outside(
    batch: &RecordBatch,
    sequence: SequenceNumber,
    ranges: &[(i64, i64)],
) -> Result<RecordBatch> {
    let (timestamps, _) =
        timestamp_array_to_primitive(batch.column(time_index_column_index(batch.num_columns())))
            .context(InvalidRecordBatchSnafu {
                reason: "invalid time index column",
            })?;
    let sequence_index = sequence_column_index(batch.num_columns());
    let sequences = batch
        .column(sequence_index)
        .as_primitive_opt::<UInt64Type>()
        .context(InvalidRecordBatchSnafu {
            reason: "invalid sequence column",
        })?;
    let replaced =
        UInt64Array::from_iter_values(timestamps.values().iter().zip(sequences.values()).map(
            |(ts, original)| {
                let next = ranges.partition_point(|(_, end)| end < ts);
                match ranges.get(next) {
                    Some((start, _)) if start <= ts => *original,
                    _ => sequence,
                }
            },
        ));
    let mut columns = batch.columns().to_vec();
    columns[sequence_index] = Arc::new(replaced);
    RecordBatch::try_new(batch.schema(), columns).context(NewRecordBatchSnafu)
}

/// Converts time range to predicates so that rows outside the range will be filtered.
fn time_range_to_predicate(
    range: TimestampRange,
    metadata: &RegionMetadataRef,
) -> Result<PredicateGroup> {
    let ts_col = metadata.time_index_column();

    // safety: time index column's type must be a valid timestamp type.
    let ts_col_unit = ts_col
        .column_schema
        .data_type
        .as_timestamp()
        .unwrap()
        .unit();

    // These are schema column names, not SQL identifiers: `col` would re-parse and
    // lowercase them, so a mixed-case time index column would not be found.
    let exprs = match (range.start(), range.end()) {
        (Some(start), Some(end)) => {
            vec![
                datafusion_expr::ident(ts_col.column_schema.name.clone())
                    .gt_eq(ts_to_lit(*start, ts_col_unit)?),
                datafusion_expr::ident(ts_col.column_schema.name.clone())
                    .lt(ts_to_lit(*end, ts_col_unit)?),
            ]
        }
        (Some(start), None) => {
            vec![
                datafusion_expr::ident(ts_col.column_schema.name.clone())
                    .gt_eq(ts_to_lit(*start, ts_col_unit)?),
            ]
        }

        (None, Some(end)) => {
            vec![
                datafusion_expr::ident(ts_col.column_schema.name.clone())
                    .lt(ts_to_lit(*end, ts_col_unit)?),
            ]
        }
        (None, None) => {
            return Ok(PredicateGroup::default());
        }
    };

    let predicate = PredicateGroup::new(metadata, &exprs)?;
    Ok(predicate)
}

fn ts_to_lit(ts: Timestamp, ts_col_unit: TimeUnit) -> Result<Expr> {
    let ts = ts
        .convert_to(ts_col_unit)
        .context(TimeRangePredicateOverflowSnafu {
            timestamp: ts,
            unit: ts_col_unit,
        })?;
    let val = ts.value();
    let scalar_value = match ts_col_unit {
        TimeUnit::Second => ScalarValue::TimestampSecond(Some(val), None),
        TimeUnit::Millisecond => ScalarValue::TimestampMillisecond(Some(val), None),
        TimeUnit::Microsecond => ScalarValue::TimestampMicrosecond(Some(val), None),
        TimeUnit::Nanosecond => ScalarValue::TimestampNanosecond(Some(val), None),
    };
    Ok(datafusion_expr::lit(scalar_value))
}

#[cfg(test)]
mod tests {
    use api::v1::Rows;
    use common_recordbatch::RecordBatches;
    use datatypes::arrow::array::{
        Array, ArrayRef, AsArray, StructArray, TimestampMillisecondArray,
    };
    use datatypes::arrow::datatypes::{Field, SchemaRef, TimestampMillisecondType};
    use datatypes::json::JsonSettings;
    use store_api::region_engine::RegionEngine;
    use store_api::region_request::{
        RegionCompactRequest, RegionCreateRequest, RegionFlushRequest, RegionRequest,
    };
    use store_api::storage::{RegionId, ScanRequest};

    use super::*;
    use crate::test_util::{
        CreateRequestBuilder, TestEnv, build_rows_for_key, put_rows, rows_schema,
    };

    #[test]
    fn test_capture_json2_shapes_needs_append_flat_output_and_no_narthex() {
        // Only an append compaction that writes flat SSTs captures shapes.
        assert!(capture_json2_shapes(true, true, false));
        for (append_mode, flat_output, narthex_format) in [
            (false, true, false),
            (true, false, false),
            (true, true, true),
            (false, false, true),
            (false, false, false),
        ] {
            assert!(
                !capture_json2_shapes(append_mode, flat_output, narthex_format),
                "append: {append_mode}, flat output: {flat_output}, narthex: {narthex_format}"
            );
        }
    }

    #[test]
    fn test_json2_rewrite_targets_capture_only_indexed_columns() {
        use api::v1::SemanticType;
        use datatypes::extension::json::{Json2ExtensionType, JsonMetadata};
        use datatypes::prelude::ConcreteDataType;
        use datatypes::schema::{ColumnSchema, SkippingIndexOptions};
        use datatypes::types::json_type::JsonNativeType;
        use store_api::metadata::{ColumnMetadata, RegionMetadataBuilder};

        let json_column = |name: &str| {
            let mut column = ColumnSchema::new(
                name,
                ConcreteDataType::json2(JsonNativeType::object()),
                true,
            );
            column.with_extension_type(&Json2ExtensionType::new(Arc::new(JsonMetadata::new(
                JsonSettings::default(),
            ))));
            column
        };
        let mut plain = json_column("plain");
        plain
            .set_skipping_options(&SkippingIndexOptions::default())
            .unwrap();
        let mut indexed = json_column("indexed");
        indexed
            .set_path_index_options(&SkippingIndexOptions::default())
            .unwrap();
        let mut malformed = json_column("malformed");
        malformed.mut_metadata().insert(
            datatypes::schema::PATH_INDEX_KEY.to_string(),
            "invalid".to_string(),
        );
        let mut builder = RegionMetadataBuilder::new(RegionId::new(1024, 0));
        for (column_schema, semantic_type, column_id) in [
            (plain, SemanticType::Field, 42),
            (
                ColumnSchema::new(
                    "ts",
                    ConcreteDataType::timestamp_millisecond_datatype(),
                    false,
                ),
                SemanticType::Timestamp,
                7,
            ),
            (
                ColumnSchema::new("ordinary", ConcreteDataType::int64_datatype(), true),
                SemanticType::Field,
                12,
            ),
            (indexed, SemanticType::Field, 99),
            (malformed, SemanticType::Field, 3),
        ] {
            builder.push_column_metadata(ColumnMetadata {
                column_schema,
                semantic_type,
                column_id,
            });
        }
        let metadata = Arc::new(builder.build().unwrap());
        let plans = crate::compaction::json2::collect_json2_rewrite_plans(&metadata, &[]).unwrap();

        let targets = json2_rewrite_targets(&metadata, &plans, true).unwrap();
        assert!(!targets[&42].capture_shape);
        assert!(targets[&99].capture_shape);
        assert!(!targets[&3].capture_shape);
        assert!(!targets.contains_key(&12));
        assert_eq!(
            shaped_columns(&metadata, &targets),
            HashSet::from(["indexed".to_string()])
        );
        let targets = json2_rewrite_targets(&metadata, &plans, false).unwrap();
        assert!(targets.values().all(|target| !target.capture_shape));
        assert!(shaped_columns(&metadata, &targets).is_empty());
    }

    fn json2_merge_metadata() -> RegionMetadataRef {
        use api::v1::SemanticType;
        use datatypes::extension::json::{Json2ExtensionType, JsonMetadata};
        use datatypes::prelude::ConcreteDataType;
        use datatypes::schema::ColumnSchema;
        use datatypes::types::json_type::JsonNativeType;
        use store_api::metadata::{ColumnMetadata, RegionMetadataBuilder};

        let mut column =
            ColumnSchema::new("j", ConcreteDataType::json2(JsonNativeType::object()), true);
        column.with_extension_type(&Json2ExtensionType::new(Arc::new(JsonMetadata::new(
            JsonSettings::default(),
        ))));
        let mut builder = RegionMetadataBuilder::new(RegionId::new(1024, 0));
        builder
            .push_column_metadata(ColumnMetadata {
                column_schema: column,
                semantic_type: SemanticType::Field,
                column_id: 0,
            })
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new(
                    "ts",
                    ConcreteDataType::timestamp_millisecond_datatype(),
                    false,
                ),
                semantic_type: SemanticType::Timestamp,
                column_id: 1,
            });
        Arc::new(builder.build().unwrap())
    }

    /// One flat compaction source holding `rows` in `metadata`'s JSON2 column.
    ///
    /// `capture` builds the column the compaction rewrite produces: captured shapes for a
    /// re-encoded source, or the all-unknown shape of a source that needed no re-encode.
    fn json2_source_batch(
        metadata: &RegionMetadataRef,
        layout: &JsonSettings,
        capture: bool,
        rows: &[(i64, serde_json::Value)],
    ) -> (RecordBatch, SchemaRef) {
        use crate::sst::{FlatSchemaOptions, to_flat_sst_arrow_schema};
        use api::v1::OpType;
        use datatypes::arrow::array::{
            BinaryArray, BinaryDictionaryBuilder, UInt8Array, UInt64Array,
        };
        use datatypes::arrow::datatypes::UInt32Type;
        use datatypes::extension::json::Json2ExtensionType;
        use datatypes::json::TypeHintMismatchPolicy;
        use datatypes::types::json_type::JsonStringEncoding;
        use datatypes::types::parse_string_to_jsonb;
        use datatypes::vectors::json::array::{JsonArray, with_unknown_remainder_shape};

        // A v1 JSONB column: the rewrite below encodes it into the compaction target layout.
        let jsonb = rows
            .iter()
            .map(|(_, value)| {
                let text = serde_json::to_string(value).unwrap();
                Some(parse_string_to_jsonb(&text).unwrap())
            })
            .collect::<Vec<_>>();
        let source: ArrayRef = Arc::new(BinaryArray::from_iter(
            jsonb.iter().map(|value| value.as_deref()),
        ));
        let source_field = Field::new("j", source.data_type().clone(), true)
            .with_extension_type(Json2ExtensionType::default());
        let logical = JsonSettings::default();
        let column = if capture {
            JsonArray::from(&source)
                .rewrite_with_string_encoding_and_shape(
                    &source_field,
                    &logical,
                    layout,
                    TypeHintMismatchPolicy::CoerceOrNull,
                    JsonStringEncoding::Utf8View,
                )
                .unwrap()
                .expect("expected a captured remainder shape")
        } else {
            let encoded = JsonArray::from(&source)
                .rewrite_to_v2(&source_field, &logical, layout)
                .unwrap();
            with_unknown_remainder_shape(&encoded).expect("expected a JSON2 value struct")
        };

        let mut options = FlatSchemaOptions::default();
        options
            .concretized_json_types
            .insert("j".to_string(), column.data_type().clone());
        let schema = to_flat_sst_arrow_schema(metadata, &options);
        let mut keys = BinaryDictionaryBuilder::<UInt32Type>::new();
        for _ in rows {
            keys.append(b"series").unwrap();
        }
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                column,
                Arc::new(TimestampMillisecondArray::from_iter_values(
                    rows.iter().map(|(ts, _)| *ts),
                )),
                Arc::new(keys.finish()),
                Arc::new(UInt64Array::from_value(1, rows.len())),
                Arc::new(UInt8Array::from_value(OpType::Put as u8, rows.len())),
            ],
        )
        .unwrap();
        (batch, schema)
    }

    #[tokio::test]
    async fn test_merge_interleaves_captured_and_unknown_json2_shapes() {
        use crate::read::BoxedRecordBatchStream;
        use crate::read::flat_merge::FlatMergeReader;
        use crate::sst::index::json_path::{BatchPathTerms, PathTermsStats, row_terms};
        use datatypes::vectors::json::array::JsonArray;
        use datatypes::vectors::json::{remainder_shape, strip_remainder_shapes};

        let metadata = json2_merge_metadata();
        let layout = JsonSettings::try_new(vec![], Some(0)).unwrap();

        // The two sources have different shape dictionaries and different values: the first
        // re-encoded its rows into the target layout, the second reused its layout untouched.
        let (captured, schema) = json2_source_batch(
            &metadata,
            &layout,
            true,
            &[
                (1, serde_json::json!({"extra": {"leaf": [1, true]}})),
                (3, serde_json::json!({"other": {"flag": false}})),
            ],
        );
        let (unknown, unknown_schema) = json2_source_batch(
            &metadata,
            &layout,
            false,
            &[
                (2, serde_json::json!({"extra": {"leaf": [2, false]}})),
                (4, serde_json::json!({"other": {"flag": true}})),
            ],
        );
        assert_eq!(schema, unknown_schema);

        let sources: Vec<BoxedRecordBatchStream> = vec![
            Box::pin(futures::stream::iter(Some(Ok(captured)))),
            Box::pin(futures::stream::iter(Some(Ok(unknown)))),
        ];
        let reader = FlatMergeReader::new(schema.clone(), sources, 1024, None)
            .await
            .unwrap();
        let mut stream = Box::pin(reader.into_stream());
        let mut batches = Vec::new();
        while let Some(batch) = stream.next().await {
            let batch = batch.unwrap();
            assert_eq!(schema, batch.schema());
            assert!(batch.num_rows() > 0, "the merge yields no empty batch");
            batches.push(batch);
        }
        // `batch_size` is only a hint: the merge flushes its buffered rows as soon as the hot
        // window narrows to one node, so a source's batch transition can end an output batch
        // early. The merged rows and their order are the contract, not where they are split.
        let expected = [
            serde_json::json!({"extra": {"leaf": [1, true]}}),
            serde_json::json!({"extra": {"leaf": [2, false]}}),
            serde_json::json!({"other": {"flag": false}}),
            serde_json::json!({"other": {"flag": true}}),
        ];
        assert_eq!(
            expected.len(),
            batches.iter().map(|batch| batch.num_rows()).sum::<usize>(),
            "every row of both sources is merged"
        );

        let mut shape_nulls = Vec::new();
        let mut timestamps = Vec::new();
        let mut stats = PathTermsStats::default();
        for merged in &batches {
            let first_row = shape_nulls.len();

            let root = merged
                .column(0)
                .as_any()
                .downcast_ref::<StructArray>()
                .unwrap();
            let shape = remainder_shape(root).expect("expected a shape child");
            shape_nulls.extend((0..root.len()).map(|row| shape.is_null(row)));
            timestamps.extend(
                merged
                    .column_by_name("ts")
                    .expect("time index column")
                    .as_primitive::<TimestampMillisecondType>()
                    .iter()
                    .map(|ts| ts.expect("the time index is not null")),
            );

            // The captured shape answers exactly like the Variant walk, row by row.
            let mut terms = BatchPathTerms::new(root, 0, root.len()).unwrap();
            for row in 0..root.len() {
                let shaped_terms = terms.terms(row).cloned();
                assert_eq!(
                    &row_terms(root, row),
                    &shaped_terms,
                    "row {}",
                    first_row + row
                );
            }
            stats += terms.stats();

            // Every merged row still decodes to the value of the row its source wrote.
            let stripped = strip_remainder_shapes((*merged).clone()).unwrap();
            let decoded = JsonArray::from(stripped.column(0))
                .project_to_v2(
                    stripped.schema_ref().field(0),
                    &datatypes::arrow::datatypes::DataType::Binary,
                )
                .unwrap();
            for row in 0..decoded.len() {
                assert_eq!(
                    &expected[first_row + row],
                    &JsonArray::from(&decoded).try_get_value(row).unwrap(),
                    "row {}",
                    first_row + row
                );
            }
        }

        // Rows of the captured source keep their own shape through the interleave; rows of the
        // other source stay unknown so their consumers keep walking the Variant remainder.
        assert_eq!(vec![false, true, false, true], shape_nulls);
        assert_eq!(vec![1, 2, 3, 4], timestamps);
        assert_eq!(4, stats.rows);
        assert_eq!(2, stats.shaped_rows);
        assert_eq!(2, stats.fallback_rows);
        assert_eq!(0, stats.unknown_rows);
    }

    fn rename_time_index_column(
        mut request: RegionCreateRequest,
        name: &str,
    ) -> RegionCreateRequest {
        use api::v1::SemanticType;

        request
            .column_metadatas
            .iter_mut()
            .find(|column| column.semantic_type == SemanticType::Timestamp)
            .unwrap()
            .column_schema
            .name = name.to_string();
        request
    }

    /// One row per timestamp, all under tag `"a"`.
    fn rows_at(timestamps_millis: &[i64]) -> Vec<api::v1::Row> {
        use api::v1::helper::row;
        use api::v1::value::ValueData;

        timestamps_millis
            .iter()
            .map(|ts| {
                row(vec![
                    ValueData::StringValue("a".to_string()),
                    ValueData::F64Value(1.0),
                    ValueData::TimestampMillisecondValue(*ts),
                ])
            })
            .collect()
    }

    /// Reads one flushed SST once per window and asserts each read returns only its window.
    async fn assert_window_reads_split_by_ts_name(ts_name: &str) {
        let mut env = TestEnv::new().await;
        let engine = env.create_engine(Default::default()).await;
        let region_id = RegionId::new(1, 1);
        let request = rename_time_index_column(CreateRequestBuilder::new().build(), ts_name);
        let schema = rows_schema(&request);
        engine
            .handle_request(region_id, RegionRequest::Create(request))
            .await
            .unwrap();
        // 3599s and 3600s, in one row group.
        put_rows(
            &engine,
            region_id,
            Rows {
                schema,
                rows: rows_at(&[3_599_000, 3_600_000]),
            },
        )
        .await;
        engine
            .handle_request(
                region_id,
                RegionRequest::Flush(RegionFlushRequest::default()),
            )
            .await
            .unwrap();

        let region = engine.get_region(region_id).unwrap();
        let version = region.version();
        let inputs: Vec<_> = version.ssts.levels()[0].files().cloned().collect();
        assert_eq!(1, inputs.len());
        assert_eq!(1, inputs[0].meta_ref().num_row_groups);

        for (window, expected) in [((0, 3_600), vec![3_599]), ((3_600, 7_200), vec![3_600])] {
            let mut source = CompactionSstReaderBuilder {
                #[cfg(feature = "enterprise")]
                remote_read: None,
                metadata: version.metadata.clone(),
                sst_layer: region.access_layer.clone(),
                cache: engine.cache_manager(),
                inputs: &inputs,
                append_mode: false,
                filter_deleted: true,
                time_range: TimestampRange::new(
                    Timestamp::new_second(window.0),
                    Timestamp::new_second(window.1),
                ),
                merge_mode: MergeMode::LastRow,
                read_parallelism: 1,
                narthex_format: false,
                ignore_file_not_found: false,
            }
            .build_flat_sst_reader()
            .await
            .unwrap();

            let mut seconds = Vec::new();
            while let Some(batch) = source.next_batch().await.unwrap() {
                let ts_col = batch
                    .column_by_name(ts_name)
                    .unwrap()
                    .as_primitive::<TimestampMillisecondType>();
                seconds.extend(ts_col.values().iter().map(|value| value / 1_000));
            }
            assert_eq!(
                expected, seconds,
                "window {window:?} of a time index column named {ts_name}"
            );
        }
    }

    #[tokio::test]
    async fn test_compaction_reader_window_bounds_mixed_case_ts_name() {
        assert_window_reads_split_by_ts_name("ARCHITeCTO").await;
    }

    #[tokio::test]
    async fn test_strict_window_outputs_are_disjoint() {
        const HOUR_MILLIS: i64 = 3_600_000;
        let mut env = TestEnv::new().await;
        let engine = env.create_engine(Default::default()).await;
        let region_id = RegionId::new(1, 1);
        let request = rename_time_index_column(
            CreateRequestBuilder::new()
                .insert_option("append_mode", "true")
                .build(),
            "ARCHITeCTO",
        );
        let schema = rows_schema(&request);
        engine
            .handle_request(region_id, RegionRequest::Create(request))
            .await
            .unwrap();
        // 10:10, 11:10 and 12:10 UTC in one flushed SST.
        let keys = [36_600_000_i64, 40_200_000, 43_800_000];
        put_rows(
            &engine,
            region_id,
            Rows {
                schema,
                rows: rows_at(&keys),
            },
        )
        .await;
        engine
            .handle_request(
                region_id,
                RegionRequest::Flush(RegionFlushRequest::default()),
            )
            .await
            .unwrap();
        let region = engine.get_region(region_id).unwrap();
        assert_eq!(1, region.version().ssts.levels()[0].files().count());

        engine
            .handle_request(
                region_id,
                RegionRequest::Compact(RegionCompactRequest {
                    options: api::v1::region::compact_request::Options::StrictWindow(
                        api::v1::region::StrictWindow {
                            window_seconds: 3_600,
                        },
                    ),
                    ..Default::default()
                }),
            )
            .await
            .unwrap();

        let version = region.version();
        assert!(version.ssts.levels()[0].files.is_empty());
        let outputs: Vec<_> = version.ssts.levels()[1].files().cloned().collect();
        assert_eq!(3, outputs.len(), "{outputs:?}");
        let mut hours = Vec::with_capacity(outputs.len());
        let mut ranges = Vec::with_capacity(outputs.len());
        for file in &outputs {
            let (min, max) = file.time_range();
            let min = min.convert_to(TimeUnit::Millisecond).unwrap().value();
            let max = max.convert_to(TimeUnit::Millisecond).unwrap().value();
            assert_eq!(
                min.div_euclid(HOUR_MILLIS),
                max.div_euclid(HOUR_MILLIS),
                "{file:?} spans two window hours"
            );
            hours.push(min.div_euclid(HOUR_MILLIS));
            ranges.push((min, max));
        }
        hours.sort_unstable();
        assert_eq!(vec![10, 11, 12], hours, "each output holds one hour");
        ranges.sort_unstable();
        assert!(
            ranges.windows(2).all(|pair| pair[0].1 <= pair[1].0),
            "output windows overlap: {ranges:?}"
        );

        let stream = engine
            .scan_to_stream(region_id, ScanRequest::default())
            .await
            .unwrap();
        let batches = RecordBatches::try_collect(stream).await.unwrap();
        let mut read_back = Vec::new();
        for batch in batches {
            let tags = batch.column_by_name("tag_0").unwrap();
            let ts_col = batch
                .column_by_name("ARCHITeCTO")
                .unwrap()
                .as_primitive::<TimestampMillisecondType>();
            for row in 0..batch.num_rows() {
                read_back.push((
                    datatypes::arrow_array::string_array_value_at_index(tags, row)
                        .unwrap()
                        .to_string(),
                    ts_col.value(row),
                ));
            }
        }
        read_back.sort_unstable();
        let mut expected: Vec<_> = keys.iter().map(|ts| ("a".to_string(), *ts)).collect();
        expected.sort_unstable();
        assert_eq!(expected, read_back, "each key must be read back once");
    }

    #[tokio::test]
    async fn test_compaction_reader_keeps_short_series_batches_whole() {
        let mut env = TestEnv::new().await;
        let engine = env.create_engine(Default::default()).await;
        let region_id = RegionId::new(1, 1);
        let request = CreateRequestBuilder::new().build();
        let schema = rows_schema(&request);
        engine
            .handle_request(region_id, RegionRequest::Create(request))
            .await
            .unwrap();
        // Each file has 100 short series, which queries split for merging.
        for file in 0..2 {
            let rows = (0..100)
                .flat_map(|series| {
                    build_rows_for_key(&format!("key-{series:03}"), file * 10, file * 10 + 10, 0)
                })
                .collect();
            put_rows(
                &engine,
                region_id,
                Rows {
                    schema: schema.clone(),
                    rows,
                },
            )
            .await;
            engine
                .handle_request(
                    region_id,
                    RegionRequest::Flush(RegionFlushRequest::default()),
                )
                .await
                .unwrap();
        }
        let region = engine.get_region(region_id).unwrap();
        let version = region.version();
        let inputs: Vec<_> = version.ssts.levels()[0].files().cloned().collect();
        assert_eq!(2, inputs.len());

        let mut source = CompactionSstReaderBuilder {
            #[cfg(feature = "enterprise")]
            remote_read: None,
            metadata: version.metadata.clone(),
            sst_layer: region.access_layer.clone(),
            cache: engine.cache_manager(),
            inputs: &inputs,
            append_mode: false,
            filter_deleted: true,
            time_range: None,
            merge_mode: MergeMode::LastRow,
            read_parallelism: 1,
            narthex_format: false,
            ignore_file_not_found: false,
        }
        .build_flat_sst_reader()
        .await
        .unwrap();
        let mut num_batches = 0;
        let mut num_rows = 0;
        while let Some(batch) = source.next_batch().await.unwrap() {
            num_batches += 1;
            num_rows += batch.num_rows();
        }

        // Splitting by series would yield a batch per series and file, 200 in total.
        assert_eq!(2000, num_rows);
        assert!(num_batches < 20, "got {num_batches} batches");
    }

    #[tokio::test]
    async fn test_compaction_counts_decoded_values() {
        use api::v1::SemanticType;
        use api::v1::helper::row;
        use api::v1::value::ValueData;
        use datatypes::prelude::ConcreteDataType;

        let mut env = TestEnv::new().await;
        let engine = env.create_engine(Default::default()).await;
        let region_id = RegionId::new(1, 1);
        let mut request = CreateRequestBuilder::new().tag_num(1).field_num(1).build();
        request
            .column_metadatas
            .iter_mut()
            .find(|c| c.semantic_type == SemanticType::Field)
            .unwrap()
            .column_schema
            .data_type = ConcreteDataType::string_datatype();
        let schema = rows_schema(&request);
        engine
            .handle_request(region_id, RegionRequest::Create(request))
            .await
            .unwrap();
        // One 64 KiB value repeated: tiny once dictionary-encoded, 64 KiB per row decoded.
        let value = "v".repeat(64 * 1024);
        for file in 0..2i64 {
            let rows = (0..256)
                .map(|i| {
                    row(vec![
                        ValueData::StringValue("a".to_string()),
                        ValueData::StringValue(value.clone()),
                        ValueData::TimestampMillisecondValue(file * 1_000_000 + i * 1000),
                    ])
                })
                .collect();
            put_rows(
                &engine,
                region_id,
                Rows {
                    schema: schema.clone(),
                    rows,
                },
            )
            .await;
            engine
                .handle_request(
                    region_id,
                    RegionRequest::Flush(RegionFlushRequest::default()),
                )
                .await
                .unwrap();
        }
        let region = engine.get_region(region_id).unwrap();
        let version = region.version();
        let inputs: Vec<_> = version.ssts.levels()[0].files().cloned().collect();
        assert_eq!(2, inputs.len());
        // File metadata holds the dictionary-encoded size, which would allow full row groups.
        let encoded = inputs
            .iter()
            .map(|f| f.meta_ref().max_row_group_uncompressed_size)
            .max()
            .unwrap();
        assert!(encoded < 1024 * 1024, "{encoded}");

        let (_, row_group_size) = CompactionSstReaderBuilder {
            #[cfg(feature = "enterprise")]
            remote_read: None,
            metadata: version.metadata.clone(),
            sst_layer: region.access_layer.clone(),
            cache: engine.cache_manager(),
            inputs: &inputs,
            append_mode: false,
            filter_deleted: true,
            time_range: None,
            merge_mode: MergeMode::LastRow,
            read_parallelism: 1,
            narthex_format: false,
            ignore_file_not_found: false,
        }
        .build_flat_sst_reader_and_row_group_size(102_400, true)
        .await
        .unwrap();
        // 128 MiB of 64 KiB rows.
        assert_eq!(2048, row_group_size);

        // The output records its decoded size for compaction memory admission.
        engine
            .handle_request(
                region_id,
                RegionRequest::Compact(store_api::region_request::RegionCompactRequest {
                    options: api::v1::region::compact_request::Options::StrictWindow(
                        api::v1::region::StrictWindow {
                            window_seconds: 3600,
                        },
                    ),
                    ..Default::default()
                }),
            )
            .await
            .unwrap();
        let version = region.version();
        assert!(version.ssts.levels()[0].files.is_empty());
        let outputs: Vec<_> = version.ssts.levels()[1].files().collect();
        assert_eq!(1, outputs.len());
        let output = outputs[0].meta_ref();
        assert!(
            output.max_row_group_uncompressed_size < 1024 * 1024,
            "{output:?}"
        );
        assert!(
            output.max_row_group_decoded_size >= 512 * 64 * 1024,
            "{output:?}"
        );
    }

    /// An input that disappears after its footer was read must fail the stream. The compaction
    /// edit removes every input, so returning the remaining rows would delete this file's rows.
    #[rstest::rstest]
    #[case::primary_key(false)]
    #[case::flat(true)]
    #[tokio::test]
    async fn test_compaction_reader_fails_when_input_disappears(#[case] flat_format: bool) {
        let mut env = TestEnv::new().await;
        let engine = env
            .create_engine(crate::config::MitoConfig {
                default_flat_format: flat_format,
                ..Default::default()
            })
            .await;
        let region_id = RegionId::new(1, 1);
        let request = CreateRequestBuilder::new().build();
        let schema = rows_schema(&request);
        engine
            .handle_request(region_id, RegionRequest::Create(request))
            .await
            .unwrap();
        put_rows(
            &engine,
            region_id,
            Rows {
                schema,
                rows: rows_at(&[1_000, 2_000]),
            },
        )
        .await;
        engine
            .handle_request(
                region_id,
                RegionRequest::Flush(RegionFlushRequest::default()),
            )
            .await
            .unwrap();

        let region = engine.get_region(region_id).unwrap();
        let version = region.version();
        let inputs: Vec<_> = version.ssts.levels()[0].files().cloned().collect();
        assert_eq!(1, inputs.len());
        let built = CompactionSstReaderBuilder {
            #[cfg(feature = "enterprise")]
            remote_read: None,
            metadata: version.metadata.clone(),
            sst_layer: region.access_layer.clone(),
            cache: engine.cache_manager(),
            inputs: &inputs,
            append_mode: false,
            filter_deleted: true,
            time_range: None,
            merge_mode: MergeMode::LastRow,
            read_parallelism: 1,
            narthex_format: false,
            ignore_file_not_found: false,
        }
        .build_flat_sst_reader()
        .await;

        // Remove the object once the footers are resolved; only the data ranges remain.
        let path = inputs[0].file_path(
            region.access_layer.table_dir(),
            region.access_layer.path_type(),
        );
        region
            .access_layer
            .object_store()
            .delete(&path)
            .await
            .unwrap();

        let err = match built {
            Err(e) => e,
            Ok(mut source) => loop {
                match source.next_batch().await {
                    Ok(Some(_)) => {}
                    Ok(None) => panic!("reader finished without reporting the missing input"),
                    Err(e) => break e,
                }
            },
        };
        assert!(err.is_object_not_found(), "{err:?}");
    }

    /// The emergency switch shared with the query path also applies to compaction: a missing
    /// input is read as an empty range and the merge keeps going. The edit it then publishes
    /// removes that input, so this is an accepted loss, not a repair.
    #[rstest::rstest]
    #[case::primary_key(false)]
    #[case::flat(true)]
    #[tokio::test]
    async fn test_compaction_skips_missing_input_when_configured(#[case] flat_format: bool) {
        use datatypes::arrow::array::AsArray;
        use datatypes::arrow::datatypes::TimestampMillisecondType;

        use crate::cache::CacheManager;

        let mut env = TestEnv::new().await;
        let engine = env
            .create_engine(crate::config::MitoConfig {
                default_flat_format: flat_format,
                ..Default::default()
            })
            .await;
        let region_id = RegionId::new(1, 1);
        let request = CreateRequestBuilder::new().build();
        let schema = rows_schema(&request);
        engine
            .handle_request(region_id, RegionRequest::Create(request))
            .await
            .unwrap();
        for ts in [1_000, 3_000] {
            put_rows(
                &engine,
                region_id,
                Rows {
                    schema: schema.clone(),
                    rows: rows_at(&[ts]),
                },
            )
            .await;
            engine
                .handle_request(
                    region_id,
                    RegionRequest::Flush(RegionFlushRequest::default()),
                )
                .await
                .unwrap();
        }

        let region = engine.get_region(region_id).unwrap();
        let version = region.version();
        let mut inputs: Vec<_> = version.ssts.levels()[0].files().cloned().collect();
        assert_eq!(2, inputs.len());
        inputs.sort_unstable_by_key(|file| file.meta_ref().sequence);
        let path = inputs[1].file_path(
            region.access_layer.table_dir(),
            region.access_layer.path_type(),
        );
        region
            .access_layer
            .object_store()
            .delete(&path)
            .await
            .unwrap();

        // A fresh cache reads the footer from the store instead of the one flush cached.
        let mut source = CompactionSstReaderBuilder {
            #[cfg(feature = "enterprise")]
            remote_read: None,
            metadata: version.metadata.clone(),
            sst_layer: region.access_layer.clone(),
            cache: Arc::new(
                CacheManager::builder()
                    .sst_meta_cache_size(1024 * 1024)
                    .build(),
            ),
            inputs: &inputs,
            append_mode: false,
            filter_deleted: true,
            time_range: None,
            merge_mode: MergeMode::LastRow,
            read_parallelism: 1,
            narthex_format: false,
            ignore_file_not_found: true,
        }
        .build_flat_sst_reader()
        .await
        .unwrap();

        let mut timestamps = Vec::new();
        while let Some(batch) = source.next_batch().await.unwrap() {
            timestamps.extend_from_slice(
                batch
                    .column_by_name("ts")
                    .unwrap()
                    .as_primitive::<TimestampMillisecondType>()
                    .values(),
            );
        }
        assert_eq!(vec![1_000], timestamps);
    }

    #[tokio::test]
    async fn test_replace_sequences_outside_several_ranges() {
        let times = [1999, 2000, 2500, 3000, 3001, 4000, 5500, 5501, 5502];
        let batch = RecordBatch::try_from_iter([
            (
                "ts",
                Arc::new(TimestampMillisecondArray::from(times.to_vec())) as ArrayRef,
            ),
            ("key", Arc::new(UInt64Array::from(vec![0; times.len()]))),
            (
                "sequence",
                Arc::new(UInt64Array::from_iter_values(1..=times.len() as u64)),
            ),
            ("op", Arc::new(UInt64Array::from(vec![0; times.len()]))),
        ])
        .unwrap();
        // The bounds have other units than the column; the last one rounds up to 5501 ms.
        let ranges = [
            (Timestamp::new_second(2), Timestamp::new_second(3)),
            (
                Timestamp::new_millisecond(5500),
                Timestamp::new_microsecond(5_500_001),
            ),
        ];
        let source = FlatSource::new_iter(batch.schema(), Box::new([Ok(batch)].into_iter()));
        let replaced = replace_sequences_outside(source, TimeUnit::Millisecond, 100, &ranges)
            .next_batch()
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            [100, 2, 3, 4, 100, 100, 7, 8, 100],
            replaced.column(2).as_primitive::<UInt64Type>().values()[..]
        );
    }
}
