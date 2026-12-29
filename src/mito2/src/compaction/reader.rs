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

use std::collections::BTreeMap;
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
    Json2RewritePlans, collect_json2_rewrite_plans_from_parquet,
    json2_footer_matches_output_layout, rewrite_json2_schema,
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
use crate::sst::parquet::format::{FIXED_POS_COLUMN_NUM, parquet_row_group_time_range};
use crate::sst::parquet::metadata::has_only_puts;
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

impl CompactionSstReaderBuilder<'_> {
    /// Build a [FlatSource] that yields Arrow `RecordBatch`s from reading all the input SST files,
    /// for compaction. The schema of the [FlatSource] is unified.
    #[cfg(test)]
    pub(crate) async fn build_flat_sst_reader(self) -> Result<FlatSource> {
        let parquet_metadata = self.collect_parquet_metadata().await?;
        self.build_flat_sst_reader_from(parquet_metadata).await
    }

    /// Like [Self::build_flat_sst_reader], and also returns the output row group size for
    /// `configured` from the decoded value bytes that the input footers record.
    ///
    /// `ordered_path_inputs_eligible` is decided by the compaction caller. When set, the
    /// returned handles are sorted by strictly non-overlapping time ranges; an empty list means
    /// any proof is missing or no input has a path-set index, so the writer must index rows.
    pub(crate) async fn build_flat_sst_reader_and_row_group_size(
        self,
        configured: usize,
        ordered_path_inputs_eligible: bool,
    ) -> Result<(FlatSource, usize, Arc<[FileHandle]>)> {
        let parquet_metadata = self.collect_parquet_metadata().await?;
        let (rows, bytes) = decoded_input_size(parquet_metadata.iter().map(Arc::as_ref));
        let plans = collect_json2_rewrite_plans_from_parquet(&self.metadata, &parquet_metadata)?;
        let ordered_path_inputs = if ordered_path_inputs_eligible {
            proven_ordered_path_inputs(&self.metadata, self.inputs, &parquet_metadata, &plans)
        } else {
            Arc::from([])
        };
        let source = self
            .build_flat_sst_reader_from_plans(parquet_metadata, plans)
            .await?;
        Ok((
            source,
            row_group_size_for(rows, bytes, configured),
            ordered_path_inputs,
        ))
    }

    #[cfg(test)]
    async fn build_flat_sst_reader_from(
        self,
        parquet_metadata: Vec<Arc<ParquetMetaData>>,
    ) -> Result<FlatSource> {
        let plans = collect_json2_rewrite_plans_from_parquet(&self.metadata, &parquet_metadata)?;
        self.build_flat_sst_reader_from_plans(parquet_metadata, plans)
            .await
    }

    async fn build_flat_sst_reader_from_plans(
        self,
        parquet_metadata: Vec<Arc<ParquetMetaData>>,
        plans: Json2RewritePlans,
    ) -> Result<FlatSource> {
        let scan_input = self.build_scan_input(&parquet_metadata, &plans)?;

        let schema = scan_input.mapper.output_schema();
        let schema = rewrite_json2_schema(schema.arrow_schema(), &plans);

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
        plans: &Json2RewritePlans,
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
        let targets = json2_rewrite_targets(&self.metadata, plans)?;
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
            Ok(metadata) => Ok(Some(metadata.0.parquet_metadata())),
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

/// Proves the inputs are emitted in concatenation order with unchanged rows.
///
/// Eligibility is decided by the caller. Nothing is proved when no input has a persisted
/// JSON2 path-set index. Each footer must prove puts only, manifest row count and time range,
/// and the exact output JSON2 field ids and layout. Sorted time ranges must be strictly
/// non-overlapping, making SeqScan's merged row order their concatenation.
fn proven_ordered_path_inputs(
    metadata: &RegionMetadataRef,
    inputs: &[FileHandle],
    parquet_metadata: &[Arc<ParquetMetaData>],
    plans: &Json2RewritePlans,
) -> Arc<[FileHandle]> {
    if inputs.is_empty()
        || inputs
            .iter()
            .all(|input| input.meta_ref().json_path_set_bloom_columns.is_empty())
        || parquet_metadata.len() != inputs.len()
    {
        return Arc::from([]);
    }

    // collect_parquet_metadata preserves input order, so footers align by index.
    let mut ordered = Vec::with_capacity(inputs.len());
    for (input, footer) in inputs.iter().zip(parquet_metadata) {
        let footer_rows = footer
            .row_groups()
            .iter()
            .map(|group| group.num_rows())
            .sum::<i64>();
        let expected_rows = input.meta_ref().num_rows;
        if expected_rows == 0
            || u64::try_from(footer_rows).ok() != Some(expected_rows)
            || !has_only_puts(footer.row_groups())
            || !footer_time_range_matches(input, footer)
            || !json2_footer_matches_output_layout(metadata, plans, footer)
        {
            return Arc::from([]);
        }
        ordered.push(input.clone());
    }

    ordered.sort_by_key(|file| file.time_range());
    if ordered
        .windows(2)
        .any(|pair| pair[0].time_range().1 >= pair[1].time_range().0)
    {
        return Arc::from([]);
    }
    Arc::from(ordered)
}

/// Returns whether every row group's time statistics are exact and cover exactly the
/// manifest time range of `input`.
fn footer_time_range_matches(input: &FileHandle, footer: &ParquetMetaData) -> bool {
    if footer.num_row_groups() == 0
        || footer.file_metadata().schema_descr().num_columns() < FIXED_POS_COLUMN_NUM
    {
        return false;
    }
    let mut range: Option<FileTimeRange> = None;
    for row_group in 0..footer.num_row_groups() {
        let Some(next) = parquet_row_group_time_range(input.meta_ref(), footer, row_group) else {
            return false;
        };
        range = Some(match range {
            Some((start, end)) => (start.min(next.0), end.max(next.1)),
            None => next,
        });
    }
    range == Some(input.time_range())
}

/// Resolve shared physical layouts before constructing any per-file readers.
pub(crate) fn json2_rewrite_targets(
    metadata: &RegionMetadataRef,
    plans: &Json2RewritePlans,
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
    use datatypes::arrow::array::{ArrayRef, AsArray, TimestampMillisecondArray};
    use datatypes::arrow::datatypes::TimestampMillisecondType;
    use store_api::region_engine::RegionEngine;
    use store_api::region_request::{
        RegionCompactRequest, RegionCreateRequest, RegionFlushRequest, RegionRequest,
    };
    use store_api::storage::{RegionId, ScanRequest};

    use super::*;
    use crate::test_util::{
        CreateRequestBuilder, TestEnv, build_rows_for_key, put_rows, rows_schema,
    };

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

        let (_, row_group_size, _) = CompactionSstReaderBuilder {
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
        .build_flat_sst_reader_and_row_group_size(102_400, false)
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

    #[test]
    fn test_ordered_path_inputs_proof() {
        use datatypes::arrow::datatypes::{Schema, SchemaRef};
        use parquet::arrow::ArrowWriter;
        use store_api::storage::FileId;

        use crate::compaction::json2::collect_json2_rewrite_plans_from_parquet;
        use crate::sst::file::FileMeta;
        use crate::sst::file_purger::NoopFilePurger;

        let (metadata, template) = crate::test_util::sst_util::new_json2_record_batch().unwrap();
        let schema = template.schema();
        let batch_at = |times: (i64, i64)| {
            let mut columns = template.columns().to_vec();
            columns[1] = Arc::new(TimestampMillisecondArray::from(vec![times.0, times.1]));
            RecordBatch::try_new(schema.clone(), columns).unwrap()
        };
        let write_footer = |schema: &SchemaRef, batch: &RecordBatch| {
            let mut buf = Vec::new();
            let mut writer = ArrowWriter::try_new(&mut buf, schema.clone(), None).unwrap();
            writer.write(batch).unwrap();
            Arc::new(writer.close().unwrap())
        };

        let b0 = batch_at((1_000, 2_000));
        let b1 = batch_at((3_000, 4_000));
        let f0 = write_footer(&schema, &b0);
        let f1 = write_footer(&schema, &b1);
        let footers = vec![f0.clone(), f1.clone()];
        let plans = collect_json2_rewrite_plans_from_parquet(&metadata, &footers).unwrap();
        let handle = |range: (i64, i64), rows: u64, indexed: bool| {
            FileHandle::new(
                FileMeta {
                    region_id: metadata.region_id,
                    file_id: FileId::random(),
                    time_range: (
                        Timestamp::new_millisecond(range.0),
                        Timestamp::new_millisecond(range.1),
                    ),
                    num_rows: rows,
                    json_path_set_bloom_columns: indexed.then_some(0).into_iter().collect(),
                    ..Default::default()
                },
                Arc::new(NoopFilePurger),
            )
        };
        let h0 = handle((1_000, 2_000), 2, true);
        let h1 = handle((3_000, 4_000), 2, true);

        // Unsorted inputs are returned in proven time order.
        let ordered = proven_ordered_path_inputs(
            &metadata,
            &[h1.clone(), h0.clone()],
            &[f1.clone(), f0.clone()],
            &plans,
        );
        assert_eq!(
            vec![h0.meta_ref().file_id, h1.meta_ref().file_id],
            ordered
                .iter()
                .map(|f| f.meta_ref().file_id)
                .collect::<Vec<_>>()
        );

        // Only one input needs a persisted path-set index (common L1 + L0).
        let mut unindexed_meta = h1.meta_ref().clone();
        unindexed_meta.json_path_set_bloom_columns.clear();
        let h1_unindexed = FileHandle::new(unindexed_meta, Arc::new(NoopFilePurger));
        let mixed = proven_ordered_path_inputs(
            &metadata,
            &[h0.clone(), h1_unindexed],
            &[f0.clone(), f1.clone()],
            &plans,
        );
        assert_eq!(2, mixed.len());
        assert_eq!(
            vec![h0.meta_ref().file_id, h1.meta_ref().file_id],
            mixed
                .iter()
                .map(|f| f.meta_ref().file_id)
                .collect::<Vec<_>>()
        );
        // No persisted path-set index means there is nothing to import.
        let unindexed = handle((1_000, 2_000), 2, false);
        assert!(
            proven_ordered_path_inputs(
                &metadata,
                std::slice::from_ref(&unindexed),
                std::slice::from_ref(&f0),
                &plans,
            )
            .is_empty()
        );
        // Strictly overlapping ranges have no physical concatenation order.
        assert!(
            proven_ordered_path_inputs(
                &metadata,
                &[h0.clone(), h0.clone()],
                &[f0.clone(), f0.clone()],
                &plans,
            )
            .is_empty()
        );
        // Manifest and footer row counts must agree.
        let wrong_rows = handle((1_000, 2_000), 3, true);
        assert!(
            proven_ordered_path_inputs(
                &metadata,
                std::slice::from_ref(&wrong_rows),
                std::slice::from_ref(&f0),
                &plans,
            )
            .is_empty()
        );
        // A mismatched field id and a changed output layout both fail the footer proof.
        let mut fields: Vec<_> = schema.fields().iter().cloned().collect();
        fields[0] = Arc::new(crate::sst::with_field_id((*fields[0]).clone(), 99));
        let bad_schema = Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone()));
        let bad_footer = write_footer(&bad_schema, &b0);
        let bad_plans =
            collect_json2_rewrite_plans_from_parquet(&metadata, std::slice::from_ref(&bad_footer))
                .unwrap();
        assert!(
            proven_ordered_path_inputs(
                &metadata,
                std::slice::from_ref(&h0),
                std::slice::from_ref(&bad_footer),
                &bad_plans,
            )
            .is_empty()
        );
        let settings = datatypes::json::JsonSettings::try_new(
            vec![datatypes::json::JsonTypeHint {
                path: vec!["promoted".to_string()],
                data_type: datatypes::prelude::ConcreteDataType::int64_datatype(),
                inverted_index: false,
                skipping_index: None,
                fulltext_index: None,
            }],
            Some(0),
        )
        .unwrap();
        let mut changed = (*metadata).clone();
        changed.column_metadatas[0]
            .column_schema
            .with_extension_type(&datatypes::extension::json::Json2ExtensionType::new(
                Arc::new(datatypes::extension::json::JsonMetadata::new(settings)),
            ));
        let changed = Arc::new(changed);
        let changed_plans =
            collect_json2_rewrite_plans_from_parquet(&changed, &footers[..1]).unwrap();
        assert!(
            proven_ordered_path_inputs(
                &changed,
                std::slice::from_ref(&h0),
                &footers[..1],
                &changed_plans,
            )
            .is_empty()
        );
    }
}
