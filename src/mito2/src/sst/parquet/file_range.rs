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

//! Structs and functions for reading ranges from a parquet file. A file range
//! is usually a row group in a parquet file.

use std::collections::{HashMap, HashSet};
use std::ops::{BitAnd, BitAndAssign, BitOrAssign};
use std::sync::{Arc, OnceLock};

use api::v1::{OpType, SemanticType};
use common_telemetry::error;
use datafusion::physical_plan::PhysicalExpr;
use datafusion::physical_plan::expressions::DynamicFilterPhysicalExpr;
use datatypes::arrow::array::{Array as _, ArrayRef, BooleanArray};
use datatypes::arrow::buffer::BooleanBuffer;
use datatypes::arrow::record_batch::{RecordBatch, RecordBatchOptions};
use datatypes::schema::Schema;
use mito_codec::row_converter::PrimaryKeyCodec;
use parquet::arrow::arrow_reader::RowSelection;
use parquet::file::metadata::ParquetMetaData;
use parquet::file::statistics::Statistics;
use snafu::{OptionExt, ResultExt};
use store_api::codec::PrimaryKeyEncoding;
use store_api::metadata::RegionMetadataRef;
use store_api::storage::{ColumnId, SequenceRange, TimeSeriesRowSelector};
use table::predicate::Predicate;

use crate::cache::CacheStrategy;
use crate::error::{
    ComputeArrowSnafu, DecodeStatsSnafu, EvalPartitionFilterSnafu, NewRecordBatchSnafu,
    RecordBatchSnafu, Result, StatsNotPresentSnafu, UnexpectedSnafu,
};
use crate::read::compat::FlatCompatBatch;
use crate::read::last_row::FlatRowGroupLastRowCachedReader;
use crate::read::prune::FlatPruneReader;
use crate::read::shard_cursor::agreed_shard_rows_or_refuse;
use crate::sst::file::FileHandle;
use crate::sst::parquet::flat_format::{
    DecodedPrimaryKeys, FlatReadFormat, decode_primary_keys, sequence_column_index,
    time_index_column_index,
};
use crate::sst::parquet::format::{FIXED_POS_COLUMN_NUM, need_override_sequence};
use crate::sst::parquet::reader::{
    FlatRowGroupReader, MaybeFilter, RowGroupBuildContext, RowGroupReaderBuilder,
    SimpleFilterContext,
};
use crate::sst::parquet::row_group::ParquetFetchMetrics;
use crate::sst::parquet::stats::RowGroupPruningStats;

/// Checks if a row group contains delete operations by examining the min value of op_type column.
///
/// Returns `Ok(true)` if the row group contains delete operations, `Ok(false)` if it doesn't,
/// or an error if the statistics are not present or cannot be decoded.
pub(crate) fn row_group_contains_delete(
    parquet_meta: &ParquetMetaData,
    row_group_index: usize,
    file_path: &str,
) -> Result<bool> {
    let row_group_metadata = &parquet_meta.row_groups()[row_group_index];

    // safety: The last column of SST must be op_type
    let column_metadata = &row_group_metadata.columns().last().unwrap();
    let stats = column_metadata
        .statistics()
        .context(StatsNotPresentSnafu { file_path })?;
    stats
        .min_bytes_opt()
        .context(StatsNotPresentSnafu { file_path })?
        .try_into()
        .map(i32::from_le_bytes)
        .map(|min_op_type| min_op_type == OpType::Delete as i32)
        .ok()
        .context(DecodeStatsSnafu { file_path })
}

/// The footer walks each file took in this test process, by file id: a physical round walks the
/// footer of a file once, an ordinary round never does.
#[cfg(test)]
static FOOTER_WALKS: std::sync::LazyLock<
    std::sync::Mutex<HashMap<crate::sst::file::RegionFileId, usize>>,
> = std::sync::LazyLock::new(Default::default);

#[cfg(test)]
fn note_footer_walk(file_id: crate::sst::file::RegionFileId) {
    *FOOTER_WALKS
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .entry(file_id)
        .or_default() += 1;
}

/// The number of times the footer of `file_id` was walked in this test process.
#[cfg(test)]
pub(crate) fn footer_walks_of(file_id: crate::sst::file::RegionFileId) -> usize {
    FOOTER_WALKS
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .get(&file_id)
        .copied()
        .unwrap_or_default()
}

/// The greatest physical row sequence `parquet_meta` states for the file's rows, `None` when the
/// footer proves none.
///
/// The value comes from the row-group statistics of the `__sequence` column, which a writer keeps
/// for that column even when it disables the statistics of a large value column. A file without
/// the column, a row group that states no statistics for it, and a file whose column states
/// nothing but zeros (the numbering of a writer that predates it, [`need_override_sequence`])
/// all prove no boundary.
pub(crate) fn footer_max_sequence(parquet_meta: &ParquetMetaData) -> Option<u64> {
    let num_columns = parquet_meta.file_metadata().schema_descr().num_columns();
    if num_columns < FIXED_POS_COLUMN_NUM || need_override_sequence(parquet_meta) {
        return None;
    }
    let sequence_pos = sequence_column_index(num_columns);
    let mut bound = None;
    for row_group in parquet_meta.row_groups() {
        let Some(Statistics::Int64(stats)) = row_group.column(sequence_pos).statistics() else {
            return None;
        };
        let max = u64::try_from(*stats.max_opt()?).ok()?;
        bound = Some(bound.map_or(max, |current: u64| current.max(max)));
    }
    bound
}

/// A range of a parquet SST. Now it is a row group.
/// We can read different file ranges in parallel.
#[derive(Clone)]
pub struct FileRange {
    /// Shared context.
    context: FileRangeContextRef,
    /// Index of the row group in the SST.
    row_group_idx: usize,
    /// Row selection for the row group. `None` means all rows.
    row_selection: Option<RowSelection>,
}

impl FileRange {
    /// Creates a new [FileRange].
    pub(crate) fn new(
        context: FileRangeContextRef,
        row_group_idx: usize,
        row_selection: Option<RowSelection>,
    ) -> Self {
        Self {
            context,
            row_group_idx,
            row_selection,
        }
    }

    /// Returns true if [FileRange] selects all rows in row group.
    fn select_all(&self) -> bool {
        let rows_in_group = self
            .context
            .reader_builder
            .parquet_metadata()
            .row_group(self.row_group_idx)
            .num_rows();

        let Some(row_selection) = &self.row_selection else {
            return true;
        };
        row_selection.row_count() == rows_in_group as usize
    }

    /// Performs pruning before reading the [FileRange].
    /// It use latest dynamic filters with row group statistics to prune the range.
    ///
    /// Returns false if the entire range is pruned and can be skipped.
    fn in_dynamic_filter_range(&self) -> bool {
        if self.context.base.dyn_filters.is_empty() {
            return true;
        }
        let curr_row_group = self
            .context
            .reader_builder
            .parquet_metadata()
            .row_group(self.row_group_idx);
        let read_format = self.context.read_format();
        let prune_schema = &self.context.base.prune_schema;
        let stats = RowGroupPruningStats::new(
            std::slice::from_ref(curr_row_group),
            read_format,
            self.context.base.expected_metadata.clone(),
            self.context.base.pre_filter_mode.skip_fields(),
        );

        // not costly to create a predicate here since dynamic filters are wrapped in Arc
        let pred = Predicate::with_dyn_filters(vec![], self.context.base.dyn_filters.clone());

        pred.prune_with_stats(&stats, prune_schema.arrow_schema())
            .first()
            .cloned()
            .unwrap_or(true) // unexpected, not skip just in case
    }

    /// Creates a flat reader that returns RecordBatch.
    pub async fn flat_reader(
        &self,
        selector: Option<TimeSeriesRowSelector>,
        fetch_metrics: Option<&ParquetFetchMetrics>,
    ) -> Result<Option<FlatPruneReader>> {
        if !self.in_dynamic_filter_range() {
            return Ok(None);
        }
        // Compute skip_fields once for this row group
        let skip_fields = self.context.base.pre_filter_mode.skip_fields();
        let parquet_reader = self
            .context
            .reader_builder
            .build(self.context.build_context(
                self.row_group_idx,
                self.row_selection.clone(),
                fetch_metrics,
            ))
            .await?;

        let use_last_row_reader = if matches!(
            selector,
            Some(TimeSeriesRowSelector::LastRow { after_merge: false })
        ) {
            // Only use the last row reader if row group does not contain DELETE, all
            // rows are selected, and filters that still run after this reader
            // cannot change which row is last. Tag filters are safe because a
            // tag is constant within a series. Timestamp and field filters are
            // not safe for this shortcut.
            let put_only = !self
                .context
                .contains_delete(self.row_group_idx)
                .inspect_err(|e| {
                    error!(e; "Failed to decode min value of op_type, fallback to FlatRowGroupReader");
                })
                .unwrap_or(true);
            put_only && self.select_all() && self.context.remaining_filters_preserve_last_row()
        } else {
            false
        };

        let flat_prune_reader = if use_last_row_reader {
            let flat_row_group_reader =
                FlatRowGroupReader::new(self.context.clone(), parquet_reader);
            // Predicate prefiltering makes the input stream predicate-dependent, so cached
            // selector results are not reusable across queries with different filters.
            let cache_strategy = if self.context.reader_builder.has_predicate_prefilter() {
                CacheStrategy::Disabled
            } else {
                self.context.reader_builder.cache_strategy().clone()
            };
            let reader = FlatRowGroupLastRowCachedReader::new(
                self.file_handle().file_id().file_id(),
                self.row_group_idx,
                cache_strategy,
                self.context.read_format().parquet_read_columns(),
                self.context.read_format().json_target_types().clone(),
                flat_row_group_reader,
            );
            FlatPruneReader::new_with_last_row_reader(self.context.clone(), reader, skip_fields)
        } else {
            let flat_row_group_reader =
                FlatRowGroupReader::new(self.context.clone(), parquet_reader);
            FlatPruneReader::new_with_row_group_reader(
                self.context.clone(),
                flat_row_group_reader,
                skip_fields,
            )
        };

        Ok(Some(flat_prune_reader))
    }

    /// Returns the helper to compat batches.
    pub(crate) fn compat_batch(&self) -> Option<&FlatCompatBatch> {
        self.context.compat_batch()
    }

    /// Returns the file handle of the file range.
    pub(crate) fn file_handle(&self) -> &FileHandle {
        self.context.reader_builder.file_handle()
    }

    /// The greatest physical row sequence the footer this range was opened with states
    /// ([`footer_max_sequence`]), read once per file however many of its ranges ask.
    pub(crate) fn footer_max_sequence(&self) -> Option<u64> {
        self.context.footer_max_sequence()
    }
}

/// Context shared by ranges of the same parquet SST.
pub struct FileRangeContext {
    /// Row group reader builder for the file.
    reader_builder: RowGroupReaderBuilder,
    /// Base of the context.
    base: RangeBase,
    /// The greatest physical row sequence the footer of the file states
    /// ([`footer_max_sequence`]), walked once for the file rather than once per row group.
    footer_max_sequence: OnceLock<Option<u64>>,
}

pub type FileRangeContextRef = Arc<FileRangeContext>;

impl FileRangeContext {
    /// Creates a new [FileRangeContext].
    pub(crate) fn new(reader_builder: RowGroupReaderBuilder, base: RangeBase) -> Self {
        Self {
            reader_builder,
            base,
            footer_max_sequence: OnceLock::new(),
        }
    }

    /// The greatest physical row sequence the footer of this file states
    /// ([`footer_max_sequence`]).
    fn footer_max_sequence(&self) -> Option<u64> {
        *self.footer_max_sequence.get_or_init(|| {
            #[cfg(test)]
            note_footer_walk(self.reader_builder.file_handle().file_id());
            footer_max_sequence(self.reader_builder.parquet_metadata())
        })
    }

    /// Returns filters pushed down.
    pub(crate) fn filters(&self) -> &[SimpleFilterContext] {
        &self.base.filters
    }

    /// Returns true if a partition filter is configured.
    pub(crate) fn has_partition_filter(&self) -> bool {
        self.base.partition_filter.is_some()
    }

    /// Returns true if applying the remaining precise filters after selecting
    /// the last row cannot change which row is selected for a series.
    fn remaining_filters_preserve_last_row(&self) -> bool {
        !self.has_partition_filter()
            && self
                .filters()
                .iter()
                .all(|filter| filter.semantic_type() == SemanticType::Tag)
    }

    /// Returns the format helper.
    pub(crate) fn read_format(&self) -> &FlatReadFormat {
        &self.base.read_format
    }

    /// Returns the reader builder.
    pub(crate) fn reader_builder(&self) -> &RowGroupReaderBuilder {
        &self.reader_builder
    }

    /// Returns the helper to compat batches.
    pub(crate) fn compat_batch(&self) -> Option<&FlatCompatBatch> {
        self.base.compat_batch.as_ref()
    }

    /// Sets the compat helper to the context.
    pub(crate) fn set_compat_batch(&mut self, compat: Option<FlatCompatBatch>) {
        self.base.compat_batch = compat;
    }

    /// Applies source-batch filtering; see [RangeBase::precise_filter_flat] for layout invariants.
    pub(crate) fn precise_filter_flat(
        &self,
        input: RecordBatch,
        skip_fields: bool,
        skip_tags: bool,
    ) -> Result<Option<RecordBatch>> {
        self.base.precise_filter_flat(input, skip_fields, skip_tags)
    }

    pub(crate) fn pre_filter_mode(&self) -> PreFilterMode {
        self.base.pre_filter_mode
    }

    //// Decodes parquet metadata and finds if row group contains delete op.
    pub(crate) fn contains_delete(&self, row_group_index: usize) -> Result<bool> {
        let metadata = self.reader_builder.parquet_metadata();
        row_group_contains_delete(metadata, row_group_index, self.reader_builder.file_path())
    }

    /// Creates a [RowGroupBuildContext] for building row group readers with prefiltering.
    pub(crate) fn build_context<'a>(
        &'a self,
        row_group_idx: usize,
        row_selection: Option<RowSelection>,
        fetch_metrics: Option<&'a ParquetFetchMetrics>,
    ) -> RowGroupBuildContext<'a> {
        RowGroupBuildContext {
            row_group_idx,
            row_selection,
            fetch_metrics,
        }
    }

    /// Returns the estimated memory size of this context.
    /// Mainly accounts for the parquet metadata size.
    pub(crate) fn memory_size(&self) -> usize {
        self.reader_builder.parquet_metadata_size()
    }
}

/// Mode to pre-filter columns in a range.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum PreFilterMode {
    /// Filters all columns.
    All,
    /// Always skip fields.
    SkipFields,
}

impl PreFilterMode {
    pub(crate) fn skip_fields(self) -> bool {
        matches!(self, Self::SkipFields)
    }
}

/// Context for partition expression filtering.
pub(crate) struct PartitionFilterContext {
    /// Physical expression that selects the rows belonging to this region, or `None` when the
    /// file states this region's own expression (every row of it belongs here).
    pub(crate) region_partition_physical_expr: Option<Arc<dyn PhysicalExpr>>,
    /// Schema containing only the columns referenced by the expressions of this context.
    /// This is used to build a minimal RecordBatch for partition filter evaluation.
    pub(crate) partition_schema: Arc<Schema>,
    /// The shard cursors a physical-sequence read filters the file's rows with, compiled for
    /// per-row evaluation.
    ///
    /// The shards are slices of one region's value domain but they may overlap — two distinct
    /// expressions can select one row, and a whole-domain shard
    /// ([`CreatorSliceFilter::filter`]) selects every row — so a row is kept while any selecting
    /// shard still owes it. Empty for every other read.
    pub(crate) creator_slices: Vec<CreatorSliceFilter>,
    /// The sequence range a row of this file takes when no shard expression selects it: the
    /// range every candidate shard carries, or `None` when the candidates disagree.
    ///
    /// `None` makes the read fail on such a row instead of bounding it by the least advanced
    /// cursor, which would deliver the rows a more advanced shard has already consumed.
    pub(crate) fallback_range: Option<SequenceRange>,
}

/// One shard cursor of a file, compiled for per-row evaluation.
pub(crate) struct CreatorSliceFilter {
    /// Physical expression selecting the shard, or `None` for the region's whole value domain,
    /// which selects every row of the file.
    pub(crate) filter: Option<Arc<dyn PhysicalExpr>>,
    /// The rows the shard still owes: `cursor < number <= until`, or `cursor < number` when
    /// the shard states no upper bound.
    pub(crate) range: SequenceRange,
}

/// Common fields for a range to read and filter batches.
pub(crate) struct RangeBase {
    /// Filters pushed down.
    pub(crate) filters: Vec<SimpleFilterContext>,
    /// Dynamic filter physical exprs.
    pub(crate) dyn_filters: Vec<Arc<DynamicFilterPhysicalExpr>>,
    /// Helper to read the SST.
    pub(crate) read_format: FlatReadFormat,
    pub(crate) expected_metadata: Option<RegionMetadataRef>,
    /// Schema used for pruning with dynamic filters.
    pub(crate) prune_schema: Arc<Schema>,
    /// Decoder for primary keys
    pub(crate) codec: Arc<dyn PrimaryKeyCodec>,
    /// Optional helper to compat batches.
    pub(crate) compat_batch: Option<FlatCompatBatch>,
    /// Mode to pre-filter columns.
    pub(crate) pre_filter_mode: PreFilterMode,
    /// Partition filter.
    pub(crate) partition_filter: Option<PartitionFilterContext>,
}

pub(crate) struct TagDecodeState {
    decoded_pks: Option<DecodedPrimaryKeys>,
    decoded_tag_cache: HashMap<ColumnId, ArrayRef>,
}

impl TagDecodeState {
    pub(crate) fn new() -> Self {
        Self {
            decoded_pks: None,
            decoded_tag_cache: HashMap::new(),
        }
    }
}

impl RangeBase {
    /// Filters converted source batches before compatibility and merge.
    /// Predicate projections are temporary: only their row mask is applied to the
    /// original batch, preserving its schema and complete encoded primary keys.
    ///
    /// Missing predicate tags are decoded from the primary key on demand.
    ///
    /// # Arguments
    /// * `input` - The RecordBatch to filter
    /// * `skip_fields` - Whether to skip field filters based on PreFilterMode
    /// * `skip_tags` - Whether to skip tag filters that were applied in an earlier phase
    pub(crate) fn precise_filter_flat(
        &self,
        input: RecordBatch,
        skip_fields: bool,
        skip_tags: bool,
    ) -> Result<Option<RecordBatch>> {
        let mut tag_decode_state = TagDecodeState::new();
        let mask =
            self.compute_filter_mask_flat(&input, skip_fields, skip_tags, &mut tag_decode_state)?;

        // If mask is None, the entire batch is filtered out
        let Some(mut mask) = mask else {
            return Ok(None);
        };

        // Apply partition filter
        if let Some(partition_filter) = &self.partition_filter {
            let record_batch = self.project_record_batch_for_pruning_flat(
                &input,
                &partition_filter.partition_schema,
                &mut tag_decode_state,
            )?;
            if let Some(region_partition_physical_expr) =
                &partition_filter.region_partition_physical_expr
            {
                let partition_mask = self.evaluate_partition_filter(
                    &record_batch,
                    region_partition_physical_expr.as_ref(),
                )?;
                mask = mask.bitand(&partition_mask);
            }
            // Which rows of the file this read has already consumed: decided per row by the
            // shard the row belongs to, not by one bound for the whole file.
            if !partition_filter.creator_slices.is_empty() {
                let sequence_mask =
                    self.evaluate_creator_slices(&input, &record_batch, partition_filter, &mask)?;
                mask = mask.bitand(&sequence_mask);
            }
        }

        let num_selected = mask.count_set_bits();
        if num_selected == 0 {
            return Ok(None);
        }
        if num_selected == input.num_rows() {
            // Nothing was filtered out, e.g. all filters were skipped by
            // `skip_fields`/`skip_tags`. Avoid copying the whole batch.
            return Ok(Some(input));
        }

        let filtered_batch =
            datatypes::arrow::compute::filter_record_batch(&input, &BooleanArray::from(mask))
                .context(ComputeArrowSnafu)?;

        if filtered_batch.num_rows() > 0 {
            Ok(Some(filtered_batch))
        } else {
            Ok(None)
        }
    }

    /// Computes the filter mask for the input RecordBatch based on pushed down predicates.
    /// If a partition expr filter is configured, it is applied later in `precise_filter_flat` but **NOT** in this function.
    /// Physical filter exprs are excluded here and only apply during prefiltering.
    ///
    /// Returns `None` if the entire batch is filtered out, otherwise returns the boolean mask.
    ///
    /// # Arguments
    /// * `input` - The RecordBatch to compute mask for
    /// * `skip_fields` - Whether to skip field filters based on PreFilterMode
    /// * `skip_tags` - Whether to skip tag filters that were applied in an earlier phase
    pub(crate) fn compute_filter_mask_flat(
        &self,
        input: &RecordBatch,
        skip_fields: bool,
        skip_tags: bool,
        tag_decode_state: &mut TagDecodeState,
    ) -> Result<Option<BooleanBuffer>> {
        let metadata = self.read_format.metadata();
        // Honor skip_fields/skip_tags before inspecting MaybeFilter::Pruned: a predicate
        // marked Pruned is still skipped if it must not run before merge/dedup.
        // For example, after adding nullable JSON2 column j to a last_non_null table,
        // an old SST may contain (key=a, ts=1, f=10) without j, while a newer row has
        // (key=a, ts=1, f=NULL, j={"a":1}). WHERE j IS NOT NULL is Pruned for the old
        // SST, but discarding that row here would lose f=10 needed for backfill.
        // Keep it for merge/dedup and evaluate the field predicate on the merged row.
        // This also applies to added non-JSON2 fields, not only JSON2 columns.
        let filters = self.filters.iter().filter(|ctx| {
            !(skip_fields && ctx.semantic_type() == SemanticType::Field
                || skip_tags && ctx.semantic_type() == SemanticType::Tag)
        });
        if filters
            .clone()
            .any(|ctx| matches!(ctx.filter(), MaybeFilter::Pruned))
        {
            return Ok(None);
        }
        let filter_tags = self
            .filters
            .iter()
            .filter(|ctx| {
                !skip_tags
                    && ctx.semantic_type() == SemanticType::Tag
                    && matches!(ctx.filter(), MaybeFilter::Filter(_))
            })
            .map(|ctx| ctx.column_id());
        let partition_tags = self.partition_filter.iter().flat_map(|filter| {
            filter
                .partition_schema
                .column_schemas()
                .iter()
                .filter_map(|column| {
                    metadata
                        .column_by_name(&column.name)
                        .map(|column| column.column_id)
                })
        });
        // Partition predicates are evaluated later, but extracting their tags
        // together with the simple filters avoids a second scan of each key.
        self.cache_sparse_tag_columns(input, filter_tags.chain(partition_tags), tag_decode_state)?;

        let mut mask = BooleanBuffer::new_set(input.num_rows());

        // Run filter one by one and combine them result
        for filter_ctx in filters {
            let filter = match filter_ctx.filter() {
                MaybeFilter::Filter(f) => f,
                // Column matches.
                MaybeFilter::Matched => continue,
                // Column doesn't match, filter the entire batch.
                MaybeFilter::Pruned => return Ok(None),
            };

            // Get the column directly by its projected index.
            // If the column is missing and it's not a tag/time column, this filter is skipped.
            // Assumes the projection indices align with the input batch schema.
            let column_idx = self
                .read_format
                .projected_index_by_id(filter_ctx.column_id());
            if let Some(idx) = column_idx {
                let column = &input.columns().get(idx).unwrap();
                let result = filter.evaluate_array(column).context(RecordBatchSnafu)?;
                mask = mask.bitand(&result);
            } else if filter_ctx.semantic_type() == SemanticType::Tag {
                // Column not found in projection, it may be a tag column.
                let column_id = filter_ctx.column_id();

                if let Some(tag_column) =
                    self.maybe_decode_tag_column(metadata, column_id, input, tag_decode_state)?
                {
                    let result = filter
                        .evaluate_array(&tag_column)
                        .context(RecordBatchSnafu)?;
                    mask = mask.bitand(&result);
                }
            } else if filter_ctx.semantic_type() == SemanticType::Timestamp {
                let time_index_pos = time_index_column_index(input.num_columns());
                let column = &input.columns()[time_index_pos];
                let result = filter.evaluate_array(column).context(RecordBatchSnafu)?;
                mask = mask.bitand(&result);
            }
            // Non-tag column not found in projection.
        }

        Ok(Some(mask))
    }

    /// Materializes missing sparse tags together, preserving the single-column fast path.
    fn cache_sparse_tag_columns(
        &self,
        input: &RecordBatch,
        column_ids: impl Iterator<Item = ColumnId>,
        state: &mut TagDecodeState,
    ) -> Result<()> {
        if self.codec.encoding() != PrimaryKeyEncoding::Sparse {
            return Ok(());
        }
        let metadata = self.read_format.metadata();
        let mut seen = HashSet::new();
        let columns: Vec<_> = column_ids
            .filter(|id| {
                metadata.primary_key_index(*id).is_some()
                    && self.read_format.projected_index_by_id(*id).is_none()
                    && !state.decoded_tag_cache.contains_key(id)
                    && seen.insert(*id)
            })
            .filter_map(|id| {
                metadata
                    .column_by_id(id)
                    .map(|column| (id, column.column_schema.data_type.clone()))
            })
            .collect();
        if columns.is_empty() {
            return Ok(());
        }
        let decoded = match &mut state.decoded_pks {
            Some(decoded) => decoded,
            None => state
                .decoded_pks
                .insert(decode_primary_keys(self.codec.as_ref(), input)?),
        };
        if let [(column_id, column_type)] = columns.as_slice() {
            let array = decoded.get_tag_column(*column_id, None, column_type)?;
            state.decoded_tag_cache.insert(*column_id, array);
        } else {
            let arrays = decoded.get_sparse_tag_columns(&columns)?;
            state.decoded_tag_cache.extend(
                columns
                    .into_iter()
                    .map(|(column_id, _)| column_id)
                    .zip(arrays),
            );
        }
        Ok(())
    }

    /// Returns the decoded tag column for `column_id`, or `None` if it's not a tag.
    fn maybe_decode_tag_column(
        &self,
        metadata: &RegionMetadataRef,
        column_id: ColumnId,
        input: &RecordBatch,
        tag_decode_state: &mut TagDecodeState,
    ) -> Result<Option<ArrayRef>> {
        let Some(pk_index) = metadata.primary_key_index(column_id) else {
            return Ok(None);
        };

        if let Some(cached_column) = tag_decode_state.decoded_tag_cache.get(&column_id) {
            return Ok(Some(cached_column.clone()));
        }

        if tag_decode_state.decoded_pks.is_none() {
            tag_decode_state.decoded_pks = Some(decode_primary_keys(self.codec.as_ref(), input)?);
        }

        let pk_index = if self.codec.encoding() == PrimaryKeyEncoding::Sparse {
            None
        } else {
            Some(pk_index)
        };
        let Some(column_index) = metadata.column_index_by_id(column_id) else {
            return Ok(None);
        };
        let Some(decoded) = tag_decode_state.decoded_pks.as_mut() else {
            return Ok(None);
        };

        let column_metadata = &metadata.column_metadatas[column_index];
        let tag_column = decoded.get_tag_column(
            column_id,
            pk_index,
            &column_metadata.column_schema.data_type,
        )?;
        tag_decode_state
            .decoded_tag_cache
            .insert(column_id, tag_column.clone());

        Ok(Some(tag_column))
    }

    /// Evaluates the partition filter against the input `RecordBatch`.
    fn evaluate_partition_filter(
        &self,
        record_batch: &RecordBatch,
        physical_expr: &dyn PhysicalExpr,
    ) -> Result<BooleanBuffer> {
        let columnar_value = physical_expr
            .evaluate(record_batch)
            .context(EvalPartitionFilterSnafu)?;
        let array = columnar_value
            .into_array(record_batch.num_rows())
            .context(EvalPartitionFilterSnafu)?;
        let boolean_array =
            array
                .as_any()
                .downcast_ref::<BooleanArray>()
                .context(UnexpectedSnafu {
                    reason: "Failed to downcast to BooleanArray".to_string(),
                })?;

        // also need to consider nulls in the partition filter result. If a value is null, it should be treated as false (filtered out).
        let mut mask = boolean_array.values().clone();
        if let Some(nulls) = boolean_array.nulls() {
            mask = mask.bitand(nulls.inner());
        }

        Ok(mask)
    }

    /// Computes the mask of rows this read still owes, resolved per row by the shard the row
    /// belongs to.
    ///
    /// A file that straddles several shards delivers each row once, from a shard that still owes
    /// it. Bounding the whole file by one cursor cannot do that — the least advanced one
    /// re-delivers the rows a more advanced shard has already consumed, the most advanced one
    /// drops the rows a lagging shard still owes.
    ///
    /// The shards may overlap: two distinct expressions of one domain can select the same row,
    /// and a shard that names no expression ([`CreatorSliceFilter::filter`]) selects every row. A
    /// row is kept while **any** shard that selects it still owes it under its own range; one
    /// shard's range never widens another's, and the ranges are never merged into one.
    ///
    /// A row no shard expression selects has no shard to attribute it to, so it takes
    /// [`PartitionFilterContext::fallback_range`], which exists only when every candidate
    /// carries the same range. Otherwise the read fails rather than guessing.
    ///
    /// Only a row the read still delivers is attributed: `surviving` holds the rows the earlier
    /// filters of `precise_filter_flat` kept, and a row they excluded — another region's row in
    /// a shared file, say — has no shard here because this region's shard map says nothing about
    /// it.
    fn evaluate_creator_slices(
        &self,
        input: &RecordBatch,
        record_batch: &RecordBatch,
        partition_filter: &PartitionFilterContext,
        surviving: &BooleanBuffer,
    ) -> Result<BooleanBuffer> {
        let num_rows = input.num_rows();
        let slices = &partition_filter.creator_slices;
        let sequence_column = input.column(sequence_column_index(input.num_columns()));

        // Per shard, the rows its expression selects and the rows its own range still owes. A
        // shard that names no expression is the region's whole value domain and selects every
        // row, so it is materialized as such rather than special-cased per row.
        let mut selected = Vec::with_capacity(slices.len());
        let mut owed = Vec::with_capacity(slices.len());
        for slice in slices {
            selected.push(match &slice.filter {
                Some(filter) => self.evaluate_partition_filter(record_batch, filter.as_ref())?,
                None => BooleanBuffer::new_set(num_rows),
            });
            owed.push(
                slice
                    .range
                    .filter(sequence_column)
                    .context(ComputeArrowSnafu)?
                    .values()
                    .clone(),
            );
        }
        let fallback = match &partition_filter.fallback_range {
            Some(range) => Some(
                range
                    .filter(sequence_column)
                    .context(ComputeArrowSnafu)?
                    .values()
                    .clone(),
            ),
            None => None,
        };

        // A row is kept while any shard that selects it still owes it: `attributed` holds the
        // rows some expression selects, `kept` the rows a selecting shard still owes. Shards may
        // overlap and a whole-domain shard selects every row, so resolving a row to one shard, or
        // merging the shards' ranges into one, would drop rows another shard still owes.
        let mut attributed = BooleanBuffer::new_unset(num_rows);
        let mut kept = BooleanBuffer::new_unset(num_rows);
        for (selects, owes) in selected.iter().zip(&owed) {
            attributed.bitor_assign(selects);
            kept.bitor_assign(&selects.bitand(owes));
        }

        // A row the earlier filters excluded has no shard here: another region's row in a shared
        // file is not this region's to deliver, however this region's shards are bounded.
        let mut unattributed = !&attributed;
        unattributed.bitand_assign(surviving);
        kept.bitand_assign(surviving);

        let region_id = self.read_format.metadata().region_id;
        if let Some(fallback) = &fallback {
            kept.bitor_assign(&fallback.bitand(&unattributed));
        } else if let Some(row) = unattributed.set_indices().next() {
            // The reader states no fallback exactly while the candidates disagree, which the
            // refusal proves.
            agreed_shard_rows_or_refuse(
                region_id,
                &format!("a file of region {region_id}"),
                slices,
                &format!("row {} of {num_rows} matches no candidate shard", row + 1),
            )?;
        }

        Ok(kept)
    }

    /// Projects the input `RecordBatch` to match the given schema.
    ///
    /// This is used for partition expression evaluation. The schema should only contain
    /// the columns referenced by the partition expression to minimize overhead.
    fn project_record_batch_for_pruning_flat(
        &self,
        input: &RecordBatch,
        schema: &Arc<Schema>,
        tag_decode_state: &mut TagDecodeState,
    ) -> Result<RecordBatch> {
        let arrow_schema = schema.arrow_schema();
        let mut columns = Vec::with_capacity(arrow_schema.fields().len());

        let metadata = self.read_format.metadata();

        for field in arrow_schema.fields() {
            let column_id = metadata.column_by_name(field.name()).map(|c| c.column_id);

            let Some(column_id) = column_id else {
                return UnexpectedSnafu {
                    reason: format!(
                        "Partition pruning schema expects column '{}' but it is missing in \
                         region metadata",
                        field.name()
                    ),
                }
                .fail();
            };

            if let Some(idx) = self.read_format.projected_index_by_id(column_id) {
                columns.push(input.column(idx).clone());
                continue;
            }

            if metadata.time_index_column().column_id == column_id {
                let time_index_pos = time_index_column_index(input.num_columns());
                columns.push(input.column(time_index_pos).clone());
                continue;
            }

            if let Some(tag_column) =
                self.maybe_decode_tag_column(metadata, column_id, input, tag_decode_state)?
            {
                columns.push(tag_column);
                continue;
            }

            return UnexpectedSnafu {
                reason: format!(
                    "Partition pruning schema expects column '{}' (id {}) but it is not \
                     present in projected record batch",
                    field.name(),
                    column_id
                ),
            }
            .fail();
        }

        if columns.is_empty() {
            // A context carrying only whole-domain shard cursors references no column, so there is
            // nothing to project: the row count has to be stated instead.
            return RecordBatch::try_new_with_options(
                arrow_schema.clone(),
                columns,
                &RecordBatchOptions::new().with_row_count(Some(input.num_rows())),
            )
            .context(NewRecordBatchSnafu);
        }

        RecordBatch::try_new(arrow_schema.clone(), columns).context(NewRecordBatchSnafu)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use crate::read::read_columns::ReadColumns;
    use crate::sst::parquet::flat_format::FlatReadFormat;
    use crate::sst::{FlatSchemaOptions, to_flat_sst_arrow_schema};
    use crate::test_util::sst_util::{
        new_record_batch_with_custom_sequence, sst_region_metadata,
        sst_region_metadata_with_encoding,
    };
    use api::v1::OpType;
    use datafusion_expr::{col, lit};
    use datatypes::arrow::array::{
        BinaryDictionaryBuilder, StringDictionaryBuilder, TimestampMillisecondArray, UInt8Array,
        UInt64Array,
    };
    use datatypes::arrow::datatypes::UInt32Type;
    use datatypes::prelude::ConcreteDataType;
    use datatypes::schema::ColumnSchema;
    use datatypes::value::Value;
    use mito_codec::row_converter::SparsePrimaryKeyCodec;
    use parquet::file::properties::EnabledStatistics;
    use parquet::schema::types::ColumnPath;
    use partition::expr::col as partition_col;
    use store_api::metadata::RegionMetadataBuilder;

    /// The footer of a four-column file whose `__sequence` column holds `sequences`, with its
    /// statistics in the `statistics` state.
    fn footer_with_sequences(sequences: &[i64], statistics: EnabledStatistics) -> ParquetMetaData {
        use bytes::Bytes;
        use datatypes::arrow::array::Int64Array;
        use datatypes::arrow::record_batch::RecordBatch;
        use parquet::arrow::ArrowWriter;
        use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
        use parquet::file::properties::WriterProperties;

        let rows = sequences.len();
        let column = |values: &[i64]| Arc::new(Int64Array::from(values.to_vec())) as ArrayRef;
        let ones = vec![1_i64; rows];
        let zeros = vec![0_i64; rows];
        let batch = RecordBatch::try_from_iter([
            ("tag_0", column(&ones)),
            ("ts", column(&ones)),
            ("__sequence", column(sequences)),
            ("__op_type", column(&zeros)),
        ])
        .unwrap();
        let properties = WriterProperties::builder()
            .set_column_statistics_enabled(
                ColumnPath::new(vec!["__sequence".to_string()]),
                statistics,
            )
            .build();

        let mut buffer = Vec::new();
        let mut writer =
            ArrowWriter::try_new(&mut buffer, batch.schema(), Some(properties)).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();

        let reader = ParquetRecordBatchReaderBuilder::try_new(Bytes::from(buffer)).unwrap();
        reader.metadata().as_ref().clone()
    }

    #[test]
    fn test_footer_max_sequence_states_the_greatest_number_the_column_holds() {
        assert_eq!(
            Some(3),
            footer_max_sequence(&footer_with_sequences(&[1, 2, 3], EnabledStatistics::Chunk)),
            "the greatest number of the column is the boundary the file ends at"
        );
    }

    #[test]
    fn test_footer_max_sequence_states_no_boundary_it_cannot_prove() {
        assert_eq!(
            None,
            footer_max_sequence(&footer_with_sequences(&[0, 0, 0], EnabledStatistics::Chunk)),
            "a column that states nothing but zeros carries no allocator numbering"
        );
        assert_eq!(
            None,
            footer_max_sequence(&footer_with_sequences(&[1, 2, 3], EnabledStatistics::None)),
            "a column without statistics states no number"
        );
    }

    fn new_test_range_base(filters: Vec<SimpleFilterContext>) -> RangeBase {
        let metadata: RegionMetadataRef = Arc::new(sst_region_metadata());

        let read_format = FlatReadFormat::new(
            metadata.clone(),
            ReadColumns::new(metadata.column_metadatas.iter().map(|c| c.column_id)),
            None,
            "test",
            true,
        )
        .unwrap();

        RangeBase {
            filters,
            dyn_filters: vec![],
            read_format,
            expected_metadata: None,
            prune_schema: metadata.schema.clone(),
            codec: mito_codec::row_converter::build_primary_key_codec(metadata.as_ref()),
            compat_batch: None,
            pre_filter_mode: PreFilterMode::All,
            partition_filter: None,
        }
    }

    #[test]
    fn test_compute_filter_mask_flat_applies_remaining_simple_filters() {
        let metadata: RegionMetadataRef = Arc::new(sst_region_metadata());
        let filters = vec![
            SimpleFilterContext::new_opt(&metadata, None, &col("tag_0").eq(lit("a"))).unwrap(),
            SimpleFilterContext::new_opt(&metadata, None, &col("field_0").gt(lit(1_u64))).unwrap(),
        ];
        let base = new_test_range_base(filters);
        let batch = new_record_batch_with_custom_sequence(&["b", "x"], 0, 4, 1);

        let mask = base
            .compute_filter_mask_flat(&batch, false, false, &mut TagDecodeState::new())
            .unwrap()
            .unwrap();
        assert_eq!(mask.count_set_bits(), 0);

        let mask = base
            .compute_filter_mask_flat(&batch, false, true, &mut TagDecodeState::new())
            .unwrap()
            .unwrap();
        assert_eq!(mask.count_set_bits(), 2);
    }

    #[test]
    fn test_precise_filter_flat_returns_input_when_nothing_is_filtered() {
        let metadata: RegionMetadataRef = Arc::new(sst_region_metadata());
        let tag_filter =
            SimpleFilterContext::new_opt(&metadata, None, &col("tag_0").eq(lit("z"))).unwrap();
        let base = new_test_range_base(vec![tag_filter]);
        let batch = new_record_batch_with_custom_sequence(&["b", "x"], 0, 4, 1);

        // The only filter is a tag filter, and it is skipped, so the batch must
        // come back untouched rather than being copied through `filter_record_batch`.
        let filtered = base
            .precise_filter_flat(batch.clone(), false, true)
            .unwrap()
            .unwrap();
        assert_eq!(batch, filtered);
    }

    #[rstest::rstest]
    #[case(2)]
    #[case(40)]
    #[case(3600)]
    fn test_sparse_filter_and_partition_tags_preserve_skip_modes(#[case] tag_count: u32) {
        let source = sst_region_metadata_with_encoding(PrimaryKeyEncoding::Sparse);
        let mut keys = source.primary_key.clone();
        let mut builder = RegionMetadataBuilder::from_existing(source);
        for id in 4..tag_count + 2 {
            builder.push_column_metadata(store_api::metadata::ColumnMetadata {
                column_schema: ColumnSchema::new(
                    format!("tag_{id}"),
                    ConcreteDataType::string_datatype(),
                    true,
                ),
                semantic_type: SemanticType::Tag,
                column_id: id,
            });
            keys.push(id);
        }
        builder.primary_key(keys);
        let metadata = Arc::new(builder.build().unwrap());
        let codec = SparsePrimaryKeyCodec::schemaless();
        let long_tag = "x".repeat(80);
        let mut pk_builder = BinaryDictionaryBuilder::<UInt32Type>::new();
        for (series, tag0, tag1) in [
            (0, Some(long_tag.as_str()), "east"),
            (1, Some(""), "east"),
            (2, Some("b"), "west"),
            (3, None, "east"),
            (4, Some("c"), "east"),
            (0, Some(long_tag.as_str()), "east"),
        ] {
            let mut pk = Vec::new();
            codec.encode_internal(1, series, &mut pk).unwrap();
            let tags = tag0
                .map(|tag| (0, tag.as_bytes()))
                .into_iter()
                .chain([(1, tag1.as_bytes())]);
            codec.encode_raw_tag_value(tags, &mut pk).unwrap();
            pk_builder.append(pk).unwrap();
        }
        let raw = RecordBatch::try_new(
            to_flat_sst_arrow_schema(
                &metadata,
                &FlatSchemaOptions::from_encoding(PrimaryKeyEncoding::Sparse),
            ),
            vec![
                Arc::new(UInt64Array::from_iter_values(0..6)),
                Arc::new(TimestampMillisecondArray::from_iter_values(0..6)),
                Arc::new(pk_builder.finish()),
                Arc::new(UInt64Array::from(vec![1; 6])),
                Arc::new(UInt8Array::from(vec![0; 6])),
            ],
        )
        .unwrap();
        let filters: Vec<_> = [
            col("tag_0").gt(lit("")),
            col("tag_0").lt(lit("z")),
            col("field_0").gt(lit(1_u64)),
        ]
        .iter()
        .map(|expr| SimpleFilterContext::new_opt(&metadata, None, expr).unwrap())
        .collect();
        // Match build_partition_filter's dictionary schema for string tags.
        let partition_schema = Arc::new(Schema::new(vec![ColumnSchema::new(
            "tag_1",
            ConcreteDataType::dictionary_datatype(
                ConcreteDataType::uint32_datatype(),
                ConcreteDataType::string_datatype(),
            ),
            true,
        )]));
        let partition_expr = partition_col("tag_1")
            .eq(Value::String("east".into()))
            .try_as_physical_expr(partition_schema.arrow_schema())
            .unwrap();

        // The partition tag is always encoded; tag_0 may already be materialized.
        for materialized in [false, true] {
            let read_format = FlatReadFormat::new(
                metadata.clone(),
                ReadColumns::new([0, 2, 3]),
                None,
                "test",
                !materialized,
            )
            .unwrap();
            let batch = read_format.convert_batch(raw.clone(), None).unwrap();
            if !materialized {
                assert_eq!(batch, raw);
            }
            let mut base = RangeBase {
                filters: filters.clone(),
                dyn_filters: vec![],
                read_format,
                expected_metadata: None,
                prune_schema: metadata.schema.clone(),
                codec: Arc::new(codec.clone()),
                compat_batch: None,
                pre_filter_mode: PreFilterMode::All,
                partition_filter: Some(PartitionFilterContext {
                    partition_schema: partition_schema.clone(),
                    region_partition_physical_expr: Some(partition_expr.clone()),
                    creator_slices: Vec::new(),
                    fallback_range: None,
                }),
            };
            for (skip_fields, skip_tags, expected) in [
                (false, false, vec![4, 5]),
                (true, false, vec![0, 4, 5]),
                (false, true, vec![3, 4, 5]),
                (true, true, vec![0, 1, 3, 4, 5]),
            ] {
                let mut state = TagDecodeState::new();
                base.compute_filter_mask_flat(&batch, skip_fields, skip_tags, &mut state)
                    .unwrap();
                let mut decoded = state.decoded_tag_cache.keys().copied().collect::<Vec<_>>();
                decoded.sort_unstable();
                assert_eq!(
                    decoded,
                    if !materialized && !skip_tags {
                        vec![0, 1]
                    } else {
                        vec![1]
                    }
                );
                let output = base
                    .precise_filter_flat(batch.clone(), skip_fields, skip_tags)
                    .unwrap()
                    .unwrap();
                let timestamps = output
                    .column(time_index_column_index(output.num_columns()))
                    .as_any()
                    .downcast_ref::<TimestampMillisecondArray>()
                    .unwrap();
                assert_eq!(
                    timestamps.values().as_ref(),
                    expected.as_slice(),
                    "materialized={materialized}, skip_fields={skip_fields}, skip_tags={skip_tags}"
                );
                let mask = BooleanArray::from(
                    (0..6)
                        .map(|row| expected.contains(&row))
                        .collect::<Vec<_>>(),
                );
                assert_eq!(
                    output,
                    datatypes::arrow::compute::filter_record_batch(&batch, &mask).unwrap()
                );
                // Query materialization stays separate from compaction. Both
                // compaction consumers pass encoded batches directly to compat.
                if materialized {
                    continue;
                }
                let compacted = output;
                assert_eq!(
                    compacted,
                    datatypes::arrow::compute::filter_record_batch(&raw, &mask).unwrap()
                );
                // Exercise that boundary with an added nullable field.
                let mut target = RegionMetadataBuilder::from_existing(metadata.as_ref().clone());
                target.push_column_metadata(store_api::metadata::ColumnMetadata {
                    column_schema: ColumnSchema::new(
                        "added",
                        ConcreteDataType::uint64_datatype(),
                        true,
                    ),
                    semantic_type: SemanticType::Field,
                    column_id: tag_count + 2,
                });
                let target = Arc::new(target.build().unwrap());
                let projection =
                    crate::read::flat_projection::FlatProjectionMapper::all(&target).unwrap();
                let compat = FlatCompatBatch::try_new(&projection, &base.read_format, true)
                    .unwrap()
                    .unwrap();
                let compatible = compat.compat(compacted.clone()).unwrap();
                assert_eq!(compatible.schema(), projection.input_arrow_schema(true));
                assert_eq!(compatible.column(1).null_count(), compatible.num_rows());
                assert_eq!(compatible.column(0), compacted.column(0));
                assert_eq!(&compatible.columns()[2..], &compacted.columns()[1..]);
            }
            // Missing partition tags produce NULL, which must reject the row
            // even when ordinary tag and field predicates are skipped.
            base.filters.clear();
            let schema = Arc::new(Schema::new(vec![ColumnSchema::new(
                "tag_0",
                ConcreteDataType::dictionary_datatype(
                    ConcreteDataType::uint32_datatype(),
                    ConcreteDataType::string_datatype(),
                ),
                true,
            )]));
            base.partition_filter = Some(PartitionFilterContext {
                region_partition_physical_expr: Some(
                    partition_col("tag_0")
                        .eq(Value::String("".into()))
                        .try_as_physical_expr(schema.arrow_schema())
                        .unwrap(),
                ),
                partition_schema: schema.clone(),
                creator_slices: Vec::new(),
                fallback_range: None,
            });
            let temporary = base
                .project_record_batch_for_pruning_flat(&batch, &schema, &mut TagDecodeState::new())
                .unwrap();
            // Dictionary keys can be valid while the referenced value is NULL.
            assert_eq!(temporary.column(0).logical_null_count(), 1);
            let filtered = base
                .precise_filter_flat(batch.clone(), true, true)
                .unwrap()
                .unwrap();
            assert_eq!(filtered, batch.slice(1, 1));
        }
    }

    /// A flat batch of `(tag_0, sequence)` rows, encoded the way a file states the numbers its
    /// allocating region assigned.
    fn shard_batch(rows: &[(&str, u64)]) -> RecordBatch {
        let metadata = Arc::new(sst_region_metadata());
        let flat_schema = to_flat_sst_arrow_schema(&metadata, &FlatSchemaOptions::default());
        let mut tag_0 = StringDictionaryBuilder::<UInt32Type>::new();
        let mut tag_1 = StringDictionaryBuilder::<UInt32Type>::new();
        let mut pk = BinaryDictionaryBuilder::<UInt32Type>::new();
        let mut field = Vec::with_capacity(rows.len());
        let mut ts = Vec::with_capacity(rows.len());
        let mut sequences = Vec::with_capacity(rows.len());
        let mut op_types = Vec::with_capacity(rows.len());
        for (index, (tag, sequence)) in rows.iter().enumerate() {
            tag_0.append_value(tag);
            tag_1.append_value(tag);
            pk.append(crate::test_util::sst_util::new_primary_key(&[tag, tag]))
                .unwrap();
            field.push(index as u64);
            ts.push(index as i64);
            sequences.push(*sequence);
            op_types.push(OpType::Put as u8);
        }

        RecordBatch::try_new(
            flat_schema,
            vec![
                Arc::new(tag_0.finish()),
                Arc::new(tag_1.finish()),
                Arc::new(UInt64Array::from(field)),
                Arc::new(TimestampMillisecondArray::from(ts)),
                Arc::new(pk.finish()),
                Arc::new(UInt64Array::from(sequences)),
                Arc::new(UInt8Array::from(op_types)),
            ],
        )
        .unwrap()
    }

    /// A shared file holds the rows of several regions' value domains, and the region filter is
    /// what excludes the rows of the others. Those rows carry no cursor of this region's shard
    /// map, so attributing them would refuse a read whose own rows are all attributable.
    ///
    /// The shards `[0, 3)` and `[3, 5)` are cursors 0 and 1 of the region that allocated the file's
    /// numbers, which owns the series `1` and `4` but not the series `7`.
    #[test]
    fn test_precise_filter_flat_attributes_only_the_rows_the_filters_keep() {
        // The series `1`, `4` and `7`, numbered 1..3 by their creator.
        let batch = shard_batch(&[("1", 1), ("4", 2), ("7", 3)]);

        let batch_schema = batch.schema();
        let tag_field = batch_schema.field(0);
        let partition_schema = Arc::new(Schema::new(vec![ColumnSchema::new(
            "tag_0".to_string(),
            ConcreteDataType::from_arrow_type(tag_field.data_type()),
            tag_field.is_nullable(),
        )]));
        let shard = |lo: &str, hi: &str, seq: u64| CreatorSliceFilter {
            filter: Some(
                partition_col("tag_0")
                    .gt_eq(Value::String(lo.into()))
                    .and(partition_col("tag_0").lt(Value::String(hi.into())))
                    .try_as_physical_expr(partition_schema.arrow_schema())
                    .unwrap(),
            ),
            range: SequenceRange::Gt { min: seq },
        };
        let base = |owned_until: &str| {
            let mut base = new_test_range_base(vec![]);
            base.partition_filter = Some(PartitionFilterContext {
                region_partition_physical_expr: Some(
                    partition_col("tag_0")
                        .gt_eq(Value::String("0".into()))
                        .and(partition_col("tag_0").lt(Value::String(owned_until.into())))
                        .try_as_physical_expr(partition_schema.arrow_schema())
                        .unwrap(),
                ),
                partition_schema: partition_schema.clone(),
                creator_slices: vec![shard("0", "3", 0), shard("3", "5", 1)],
                fallback_range: None,
            });
            base
        };

        // The region owns the series `1` and `4`: the row of series `7` is excluded before
        // anything attributes it to a shard, so the read keeps the two rows it owes.
        let filtered = base("5")
            .precise_filter_flat(batch.clone(), false, false)
            .unwrap()
            .expect("the rows of the region's own domain are delivered");
        assert_eq!(2, filtered.num_rows());

        // A region window that owns the series `7` as well leaves its row unattributed, and the
        // candidates disagree on the rows they owe, so the read refuses instead of delivering it.
        let err = base("9")
            .precise_filter_flat(batch, false, false)
            .unwrap_err();
        assert!(
            matches!(err, crate::error::Error::SequenceRangeUnsupported { .. }),
            "a row inside the region window that no shard selects must fail the read: {err}"
        );
    }

    #[test]
    fn test_compute_filter_mask_flat_does_not_postfilter_physical_filters() {
        let metadata: RegionMetadataRef = Arc::new(sst_region_metadata());
        let read_format = FlatReadFormat::new(
            metadata.clone(),
            ReadColumns::new(metadata.column_metadatas.iter().map(|c| c.column_id)),
            None,
            "test",
            true,
        )
        .unwrap();
        let physical_filter = crate::sst::parquet::reader::PhysicalFilterContext::new_opt(
            &metadata,
            None,
            &read_format,
            &col("field_0").in_list(vec![lit(1_u64), lit(2_u64)], false),
        );
        assert!(physical_filter.is_some());
        let base = new_test_range_base(vec![]);
        let batch = new_record_batch_with_custom_sequence(&["b", "x"], 0, 4, 1);

        let mask = base
            .compute_filter_mask_flat(&batch, false, false, &mut TagDecodeState::new())
            .unwrap()
            .unwrap();
        assert_eq!(mask.count_set_bits(), 4);
    }

    #[test]
    fn test_precise_filter_flat_applies_partition_filter_when_skipping_tags() {
        let metadata: RegionMetadataRef = Arc::new(sst_region_metadata());
        let tag_filter =
            SimpleFilterContext::new_opt(&metadata, None, &col("tag_0").eq(lit("z"))).unwrap();
        let mut base = new_test_range_base(vec![tag_filter]);
        let batch = new_record_batch_with_custom_sequence(&["b", "x"], 0, 4, 1);

        let batch_schema = batch.schema();
        let tag_field = batch_schema.field(0);
        let partition_schema = Arc::new(Schema::new(vec![ColumnSchema::new(
            "tag_0".to_string(),
            ConcreteDataType::from_arrow_type(tag_field.data_type()),
            tag_field.is_nullable(),
        )]));
        let partition_expr = partition_col("tag_0")
            .gt_eq(Value::String("a".into()))
            .and(partition_col("tag_0").lt(Value::String("c".into())));
        base.partition_filter = Some(PartitionFilterContext {
            region_partition_physical_expr: Some(
                partition_expr
                    .try_as_physical_expr(partition_schema.arrow_schema())
                    .unwrap(),
            ),
            partition_schema,
            creator_slices: Vec::new(),
            fallback_range: None,
        });

        let filtered = base
            .precise_filter_flat(batch, false, true)
            .unwrap()
            .unwrap();
        assert_eq!(filtered.num_rows(), 4);

        let out_of_partition = new_record_batch_with_custom_sequence(&["z", "x"], 0, 4, 1);
        assert!(
            base.precise_filter_flat(out_of_partition, false, true)
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn test_pruned_missing_field_respects_skip_fields()
    -> std::result::Result<(), Box<dyn std::error::Error>> {
        let metadata = Arc::new(sst_region_metadata());
        let mut builder = RegionMetadataBuilder::from_existing(metadata.as_ref().clone());
        builder.push_column_metadata(store_api::metadata::ColumnMetadata {
            column_schema: ColumnSchema::new("added", ConcreteDataType::float64_datatype(), true),
            semantic_type: SemanticType::Field,
            column_id: 100,
        });
        let expected = builder.build()?;
        let filter =
            SimpleFilterContext::new_opt(&metadata, Some(&expected), &col("added").is_not_null())
                .ok_or("expected a missing-column filter")?;
        assert!(matches!(filter.filter(), MaybeFilter::Pruned));
        let base = new_test_range_base(vec![filter]);
        let batch = new_record_batch_with_custom_sequence(&["b", "x"], 0, 4, 1);
        assert!(
            base.compute_filter_mask_flat(&batch, false, false, &mut TagDecodeState::new())?
                .is_none()
        );
        let mask = base
            .compute_filter_mask_flat(&batch, true, false, &mut TagDecodeState::new())?
            .ok_or("skipped field filter must preserve backfill rows")?;
        assert_eq!(batch.num_rows(), mask.count_set_bits());
        Ok(())
    }
}
