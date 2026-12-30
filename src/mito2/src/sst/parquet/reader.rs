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

//! Parquet reader.

use std::collections::{HashMap, HashSet};
use std::ops::Range;
use std::sync::Arc;
use std::time::{Duration, Instant};

use api::v1::SemanticType;
use arrow_schema::extension::{
    EXTENSION_TYPE_METADATA_KEY, EXTENSION_TYPE_NAME_KEY, ExtensionType,
};
use common_recordbatch::filter::{SimpleFilterEvaluator, TimestampUnitCast};
use common_recordbatch::{QueryMemoryReservation, QueryMemoryTracker};
use common_telemetry::{debug, error, tracing, warn};
use datafusion::physical_expr::utils::{collect_columns, reassign_expr_columns};
use datafusion::physical_plan::PhysicalExpr;
use datafusion::physical_plan::expressions::DynamicFilterPhysicalExpr;
use datafusion_common::ScalarValue;
use datafusion_common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion_expr::utils::expr_to_columns;
use datafusion_expr::{Expr, Volatility};
use datatypes::arrow::array::{ArrayRef, AsArray};
use datatypes::arrow::compute::cast;
use datatypes::arrow::datatypes::{DataType as ArrowDataType, Int64Type};
use datatypes::arrow::datatypes::{Field, Schema as ArrowSchema, SchemaRef};
use datatypes::arrow::record_batch::RecordBatch;
use datatypes::data_type::ConcreteDataType;
use datatypes::extension::json::{
    Json2ExtensionType, is_json2_extension_type, json2_string_schema,
};
use datatypes::prelude::DataType;
use datatypes::types::json_type::JsonStringEncoding;
use datatypes::vectors::json::json2_physical_data_type;
use futures::StreamExt;
use mito_codec::row_converter::build_primary_key_codec;
use object_store::ObjectStore;
use parquet::arrow::arrow_reader::{
    ArrowReaderMetadata, ArrowReaderOptions, RowSelection, RowSelector,
};
use parquet::arrow::{ProjectionMask, parquet_to_arrow_schema};
use parquet::file::metadata::{PageIndexPolicy, ParquetMetaData};
use parquet::file::properties::DEFAULT_DICTIONARY_PAGE_SIZE_LIMIT;
use partition::expr::PartitionExpr;
use roaring::RoaringBitmap;
use snafu::{OptionExt, ResultExt, ensure};
use store_api::codec::PrimaryKeyEncoding;
use store_api::metadata::{ColumnMetadata, RegionMetadata, RegionMetadataRef};
use store_api::region_request::PathType;
use store_api::storage::{ColumnId, FileId};
use table::predicate::Predicate;

use crate::cache::index::result_cache::PredicateKey;
#[cfg(feature = "enterprise")]
use crate::cache::remote_cache::{ObjectKind, RemoteReadContext, RemoteReadTarget};
use crate::cache::{
    CacheStrategy, CachedSstMeta, SstMetaObservation, SstMetaPreparation, SstMetaResolution,
    prepare_sst_meta,
};
use crate::error::{
    ComputeArrowSnafu, ParquetToArrowSchemaSnafu, ReadDataPartSnafu, Result,
    SerializePartitionExprSnafu, UnexpectedSnafu,
};
use crate::metrics::{READ_ROWS_TOTAL, READ_STAGE_ELAPSED};
use crate::read::compat::read_format_matches_mapper;
use crate::read::flat_projection::FlatProjectionMapper;
use crate::read::prune::FlatPruneReader;
use crate::read::read_columns::ReadColumns;
use crate::sst::file::FileHandle;
use crate::sst::index::bloom_filter::applier::{
    BloomFilterIndexApplierRef, BloomFilterIndexApplyMetrics,
};
use crate::sst::index::fulltext_index::applier::{
    FulltextIndexApplierRef, FulltextIndexApplyMetrics,
};
use crate::sst::index::inverted_index::applier::{
    InvertedIndexApplierRef, InvertedIndexApplyMetrics,
};
use crate::sst::parquet::file_range::{
    FileRangeContext, FileRangeContextRef, PartitionFilterContext, PreFilterMode, RangeBase,
};
use crate::sst::parquet::flat_format::{FlatReadFormat, primary_key_column_index};
use crate::sst::parquet::format::{INTERNAL_COLUMN_NUM, need_override_sequence};
use crate::sst::parquet::json_align::{
    self, AlignMode, JsonSchemaAligner, ProjectedRecordBatchStream,
};
use crate::sst::parquet::json_leaf::{
    BindingMode, JsonFilterBinding, JsonLeafBindings, bind_json_predicate, predicate_has_json_get,
};
use crate::sst::parquet::metadata::{FooterReads, MetadataLoader};
use crate::sst::parquet::prefilter::{
    PrefilterContextBuilder, build_reader_filter_plan, execute_prefilter,
    has_cached_prefilter_result, identity_row_selection, prefilter_read_projection,
};
#[cfg(feature = "enterprise")]
use crate::sst::parquet::push_decoder::ParquetRefill;
use crate::sst::parquet::push_decoder::{
    FirstFetch, PrefetchedRanges, SstParquetRangeFetcher, build_sst_parquet_record_batch_stream,
    first_fetch_ranges,
};
use crate::sst::parquet::read_columns::{ProjectionMaskPlan, build_projection_plan};
#[cfg(feature = "enterprise")]
use crate::sst::parquet::row_group;
use crate::sst::parquet::row_group::ParquetFetchMetrics;
use crate::sst::parquet::row_selection::RowGroupSelection;
use crate::sst::parquet::stats::RowGroupPruningStats;
use crate::sst::parquet::{DEFAULT_READ_BATCH_SIZE, Json2RewriteTargets, Json2TargetLayout};
use crate::sst::{override_pk_field_to_binary, tag_maybe_to_dictionary_field};

const INDEX_TYPE_FULLTEXT: &str = "fulltext";

/// Number of leading row groups sampled by [`should_read_pk_as_binary`].
const MAX_ROW_GROUPS_TO_CHECK_PK: usize = 4;

/// Returns `true` if the `__primary_key` chunk in any of the first
/// [`MAX_ROW_GROUPS_TO_CHECK_PK`] row groups exceeds the dictionary page size
/// limit, signalling the writer likely fell back to plain encoding.
fn should_read_pk_as_binary(parquet_meta: &ParquetMetaData) -> bool {
    should_read_pk_as_binary_with_limit(parquet_meta, DEFAULT_DICTIONARY_PAGE_SIZE_LIMIT)
}

fn apply_json2_rewrite_targets(
    read_format: &FlatReadFormat,
    targets: &Json2RewriteTargets,
) -> Result<SchemaRef> {
    let schema = read_format.output_arrow_schema()?;
    if targets.is_empty() {
        return Ok(schema);
    }

    let mut schema = schema.as_ref().clone();
    let mut fields = schema.fields().iter().cloned().collect::<Vec<_>>();
    for (column_id, layout) in targets.iter() {
        let Some(index) = read_format.parquet_projected_index_by_id(*column_id) else {
            continue;
        };
        let Some(field) = fields.get(index) else {
            continue;
        };
        let mut field = field.as_ref().clone();
        let target = json2_physical_data_type(&layout.target_layout);
        // The shaped type asks the aligner to capture a shape, or use an unknown one
        // when the source needs no re-encoding.
        field.set_data_type(if layout.capture_shape {
            json_align::shaped_layout(target)
        } else {
            target
        });

        let mut metadata = field.metadata().clone();
        metadata.insert(
            EXTENSION_TYPE_NAME_KEY.to_string(),
            Json2ExtensionType::NAME.to_string(),
        );
        metadata.insert(
            EXTENSION_TYPE_METADATA_KEY.to_string(),
            layout.extension_metadata.clone(),
        );
        field.set_metadata(metadata);
        fields[index] = Arc::new(field);
    }
    schema.fields = fields.into();
    Ok(Arc::new(schema))
}

fn should_read_pk_as_binary_with_limit(
    parquet_meta: &ParquetMetaData,
    dict_page_size_limit: usize,
) -> bool {
    let num_columns = parquet_meta.file_metadata().schema_descr().num_columns();
    if num_columns < INTERNAL_COLUMN_NUM {
        return false;
    }
    let pk_idx = primary_key_column_index(num_columns);
    parquet_meta
        .row_groups()
        .iter()
        .take(MAX_ROW_GROUPS_TO_CHECK_PK)
        .any(|rg| rg.column(pk_idx).uncompressed_size() as usize > dict_page_size_limit)
}
const INDEX_TYPE_INVERTED: &str = "inverted";
const INDEX_TYPE_BLOOM: &str = "bloom filter";

macro_rules! handle_index_error {
    ($err:expr, $file_handle:expr, $index_type:expr) => {
        if cfg!(any(test, feature = "test")) {
            panic!(
                "Failed to apply {} index, region_id: {}, file_id: {}, err: {:?}",
                $index_type,
                $file_handle.region_id(),
                $file_handle.file_id(),
                $err
            );
        } else {
            warn!(
                $err; "Failed to apply {} index, region_id: {}, file_id: {}",
                $index_type,
                $file_handle.region_id(),
                $file_handle.file_id()
            );
        }
    };
}

/// Whether non-last groups have the first group's positive size, and the last
/// group has a positive size no greater than the first's.
fn has_uniform_row_groups(parquet_meta: &ParquetMetaData) -> bool {
    let row_groups = parquet_meta.row_groups();
    let Some((last, init)) = row_groups.split_last() else {
        return true;
    };
    let first_size = row_groups[0].num_rows();
    first_size > 0
        && init.iter().all(|group| group.num_rows() == first_size)
        && last.num_rows() > 0
        && last.num_rows() <= first_size
}

/// Selects complete nonempty groups using their footer lengths.
fn full_row_groups_from_footer(
    parquet_meta: &ParquetMetaData,
    row_group_ids: impl IntoIterator<Item = usize>,
) -> RowGroupSelection {
    let mut max_size = 0;
    let ranges = row_group_ids
        .into_iter()
        .filter_map(|id| {
            let len = parquet_meta.row_group(id).num_rows() as usize;
            if len == 0 {
                return None;
            }
            max_size = max_size.max(len);
            Some((id, std::iter::once(0..len).collect()))
        })
        .collect();
    RowGroupSelection::from_row_ranges(ranges, max_size)
}

/// Selects `rows`, offsets in the file, in the row groups `kept` holds, or in
/// all of them. Row groups are split by the row count each actually has.
fn exact_row_selection(rows: &RoaringBitmap, parquet_meta: &ParquetMetaData) -> RowGroupSelection {
    let mut start = 0u64;
    let mut max_len = 0;
    let mut ranges = Vec::new();
    for row_group in 0..parquet_meta.num_row_groups() {
        let len = parquet_meta.row_group(row_group).num_rows() as u64;
        let end = start + len;
        let mut row_group_ranges: Vec<Range<usize>> = Vec::new();
        if len > 0 && start <= u32::MAX as u64 {
            let last = (end - 1).min(u32::MAX as u64) as u32;
            for row in rows.range(start as u32..=last) {
                let offset = (row as u64 - start) as usize;
                match row_group_ranges.last_mut() {
                    Some(range) if range.end == offset => range.end += 1,
                    _ => row_group_ranges.push(offset..offset + 1),
                }
            }
        }
        if !row_group_ranges.is_empty() {
            ranges.push((row_group, row_group_ranges));
        }
        max_len = max_len.max(len as usize);
        start = end;
    }
    RowGroupSelection::from_row_ranges(ranges, max_len)
}

/// Rows of a file the reader narrows its read to.
#[derive(Clone)]
pub(crate) enum ProvenRows {
    /// Rows known to match the term filters.
    Exact(Arc<RoaringBitmap>),
    /// Rows of which each row group reads only the ones a time-index Top-K
    /// may keep.
    TimeTopK(TimeTopKSelection),
}

/// The rows of a file a sort over the time index keeping the first `fetch`
/// rows needs: in each row group, the proven `rows` whose time index is not
/// strictly worse than the `fetch`-th best of them.
#[derive(Clone)]
pub(crate) struct TimeTopKSelection {
    /// Offsets in the file of rows that satisfy every filter of the scan.
    pub(crate) rows: Arc<RoaringBitmap>,
    pub(crate) fetch: usize,
    pub(crate) descending: bool,
}

/// A [TimeTopKSelection] with the root column of the time index.
struct TimeTopKRead {
    selection: TimeTopKSelection,
    time_index: usize,
}

/// Returns the offsets in a row group of `len` rows starting at file offset
/// `start` that `row_selection` selects and `rows` holds. Rows past the end of
/// a shorter selection aren't selected.
fn selected_proven_offsets(
    row_selection: Option<&RowSelection>,
    rows: &RoaringBitmap,
    start: u64,
    len: usize,
    proven: usize,
) -> Vec<usize> {
    let mut offsets = Vec::with_capacity(proven);
    let proven = rows
        .range(start as u32..=(start + len as u64 - 1) as u32)
        .map(|row| (u64::from(row) - start) as usize);
    let Some(row_selection) = row_selection else {
        offsets.extend(proven);
        return offsets;
    };
    let mut selectors = row_selection.iter();
    let (mut end, mut skip) = (0, true);
    offsets.extend(proven.filter(|&offset| {
        while offset >= end {
            let Some(selector) = selectors.next() else {
                return false;
            };
            end += selector.row_count;
            skip = selector.skip;
        }
        !skip
    }));
    offsets
}

/// Parquet SST reader builder.
pub struct ParquetReaderBuilder {
    /// Index snapshot and store used to determine range-index availability.
    /// SST directory.
    table_dir: String,
    /// Path type for generating file paths.
    path_type: PathType,
    file_handle: FileHandle,
    object_store: ObjectStore,
    /// Predicate to push down.
    predicate: Option<Predicate>,
    /// The columns to read.
    ///
    /// `None` reads all columns. Due to schema change, the projection
    /// can contain columns not in the parquet file.
    read_cols: Option<ReadColumns>,
    /// Compaction-only JSON2 physical rewrite targets.
    json2_rewrite_targets: Json2RewriteTargets,
    /// Strategy to cache SST data.
    cache_strategy: CacheStrategy,
    /// Index appliers.
    inverted_index_appliers: [Option<InvertedIndexApplierRef>; 2],
    bloom_filter_index_appliers: [Option<BloomFilterIndexApplierRef>; 2],
    fulltext_index_appliers: [Option<FulltextIndexApplierRef>; 2],
    /// Expected metadata of the region while reading the SST.
    /// This is usually the latest metadata of the region. The reader use
    /// it get the correct column id of a column by name.
    expected_metadata: Option<RegionMetadataRef>,
    /// Whether this reader is for compaction.
    compaction: bool,
    /// Mode to pre-filter columns.
    pre_filter_mode: PreFilterMode,
    /// Whether to run the reduced-column predicate prefilter pass.
    enable_predicate_prefilter: bool,
    /// Whether to apply simple time index filters during the normal precise-filter pass.
    postpone_time_index_filter: bool,
    page_index_policy: PageIndexPolicy,
    defer_optional_page_index: bool,
    /// Scan-wide hint for rows in a decoded batch.
    batch_size: usize,
    /// Optional shared quota for projected row-group decoding.
    memory_tracker: Option<QueryMemoryTracker>,
    /// Mapper of the scan, set when its batches may leave out the time index and
    /// internal columns. See [Self::skip_fixed_columns].
    fixed_columns_mapper: Option<Arc<FlatProjectionMapper>>,
    proven_rows: Option<ProvenRows>,
    /// Remote-cache settings of the scan that opened this reader.
    #[cfg(feature = "enterprise")]
    remote_read: Option<Arc<RemoteReadContext>>,
}

impl ParquetReaderBuilder {
    /// Sets the quota used while decoding row groups.
    pub(crate) fn memory_tracker(mut self, tracker: Option<QueryMemoryTracker>) -> Self {
        self.memory_tracker = tracker;
        self
    }

    /// Returns a new [ParquetReaderBuilder] to read specific SST.
    pub fn new(
        table_dir: String,
        path_type: PathType,
        file_handle: FileHandle,
        object_store: ObjectStore,
    ) -> ParquetReaderBuilder {
        ParquetReaderBuilder {
            memory_tracker: None,
            table_dir,
            path_type,
            file_handle,
            object_store,
            predicate: None,
            read_cols: None,
            json2_rewrite_targets: Arc::default(),
            cache_strategy: CacheStrategy::Disabled,
            inverted_index_appliers: [None, None],
            bloom_filter_index_appliers: [None, None],
            fulltext_index_appliers: [None, None],
            expected_metadata: None,
            compaction: false,
            pre_filter_mode: PreFilterMode::All,
            enable_predicate_prefilter: true,
            postpone_time_index_filter: false,
            page_index_policy: Default::default(),
            defer_optional_page_index: false,
            batch_size: DEFAULT_READ_BATCH_SIZE,
            fixed_columns_mapper: None,
            proven_rows: None,
            #[cfg(feature = "enterprise")]
            remote_read: None,
        }
    }

    /// Narrows the read to `rows`.
    #[must_use]
    pub(crate) fn proven_rows(mut self, rows: Option<ProvenRows>) -> Self {
        self.proven_rows = rows;
        self
    }

    fn exact_rows(&self) -> Option<&RoaringBitmap> {
        match &self.proven_rows {
            Some(ProvenRows::Exact(rows)) => Some(rows),
            _ => None,
        }
    }

    /// Reads data ranges from the shared cache before the object store.
    ///
    /// Absent or `None` keeps every read on the object store and the local
    /// caches.
    #[cfg(feature = "enterprise")]
    #[must_use]
    pub(crate) fn remote_read(mut self, context: Option<Arc<RemoteReadContext>>) -> Self {
        self.remote_read = context;
        self
    }

    /// Leaves the time index and internal columns out of the batches of a flat SST
    /// with dense primary keys whose projected columns match the batches `mapper`
    /// converts, unless the read columns include the time index. The caller must not
    /// read these columns from the batches.
    #[must_use]
    pub(crate) fn skip_fixed_columns(mut self, mapper: Option<Arc<FlatProjectionMapper>>) -> Self {
        self.fixed_columns_mapper = mapper;
        self
    }

    /// Sets the scan-wide hint for rows in a decoded batch.
    #[must_use]
    pub(crate) fn batch_size(mut self, batch_size: usize) -> Self {
        self.batch_size = batch_size.clamp(1, DEFAULT_READ_BATCH_SIZE);
        self
    }

    /// Attaches the predicate to the builder.
    #[must_use]
    pub fn predicate(mut self, predicate: Option<Predicate>) -> ParquetReaderBuilder {
        self.predicate = predicate;
        self
    }

    /// Attaches the projection to the builder.
    ///
    /// The reader only applies the projection to fields.
    #[must_use]
    pub fn projection(mut self, read_cols: Option<ReadColumns>) -> ParquetReaderBuilder {
        self.read_cols = read_cols;
        self
    }

    /// Attaches fixed JSON2 physical layouts used by compaction readers.
    #[must_use]
    pub(crate) fn json2_rewrite_targets(mut self, targets: Json2RewriteTargets) -> Self {
        self.json2_rewrite_targets = targets;
        self
    }

    /// Attaches the cache to the builder.
    #[must_use]
    pub fn cache(mut self, cache: CacheStrategy) -> ParquetReaderBuilder {
        self.cache_strategy = cache;
        self
    }

    /// Attaches the inverted index appliers to the builder.
    #[must_use]
    pub(crate) fn inverted_index_appliers(
        mut self,
        index_appliers: [Option<InvertedIndexApplierRef>; 2],
    ) -> Self {
        self.inverted_index_appliers = index_appliers;
        self
    }

    /// Attaches the bloom filter index appliers to the builder.
    #[must_use]
    pub(crate) fn bloom_filter_index_appliers(
        mut self,
        index_appliers: [Option<BloomFilterIndexApplierRef>; 2],
    ) -> Self {
        self.bloom_filter_index_appliers = index_appliers;
        self
    }

    /// Attaches the fulltext index appliers to the builder.
    #[must_use]
    pub(crate) fn fulltext_index_appliers(
        mut self,
        index_appliers: [Option<FulltextIndexApplierRef>; 2],
    ) -> Self {
        self.fulltext_index_appliers = index_appliers;
        self
    }

    /// Attaches the expected metadata to the builder.
    #[must_use]
    pub fn expected_metadata(mut self, expected_metadata: Option<RegionMetadataRef>) -> Self {
        self.expected_metadata = expected_metadata;
        self
    }

    /// Sets the compaction flag.
    #[must_use]
    pub fn compaction(mut self, compaction: bool) -> Self {
        self.compaction = compaction;
        self
    }

    /// Sets the pre-filter mode.
    #[must_use]
    pub(crate) fn pre_filter_mode(mut self, pre_filter_mode: PreFilterMode) -> Self {
        self.pre_filter_mode = pre_filter_mode;
        self
    }

    /// Sets whether to run the reduced-column predicate prefilter pass.
    #[cfg(test)]
    #[must_use]
    pub(crate) fn enable_predicate_prefilter(mut self, enable: bool) -> Self {
        self.enable_predicate_prefilter = enable;
        self
    }

    /// Sets whether to postpone simple time index filters to precise filtering.
    #[must_use]
    pub(crate) fn postpone_time_index_filter(mut self, postpone: bool) -> Self {
        self.postpone_time_index_filter = postpone;
        self
    }

    #[must_use]
    pub fn page_index_policy(mut self, page_index_policy: PageIndexPolicy) -> Self {
        self.page_index_policy = page_index_policy;
        self
    }

    /// Defers loading optional page indexes until row-level selections can use them.
    #[must_use]
    pub(crate) fn deferred_optional_page_index(mut self) -> Self {
        self.page_index_policy = PageIndexPolicy::Optional;
        self.defer_optional_page_index = true;
        self
    }

    /// Builds a [ParquetReader].
    ///
    /// This needs to perform IO operation.
    #[tracing::instrument(
        skip_all,
        fields(
            region_id = %self.file_handle.region_id(),
            file_id = %self.file_handle.file_id()
        )
    )]
    pub async fn build(&self) -> Result<Option<ParquetReader>> {
        let mut metrics = ReaderMetrics::default();

        let Some((context, selection)) = self.build_reader_input_inner(&mut metrics).await? else {
            return Ok(None);
        };
        ParquetReader::new(Arc::new(context), selection)
            .await
            .map(Some)
    }

    /// Builds a [FileRangeContext] and collects row groups to read.
    ///
    /// This needs to perform IO operation.
    #[tracing::instrument(
        skip_all,
        fields(
            region_id = %self.file_handle.region_id(),
            file_id = %self.file_handle.file_id()
        )
    )]
    pub async fn build_reader_input(
        &self,
        metrics: &mut ReaderMetrics,
    ) -> Result<Option<(FileRangeContext, RowGroupSelection)>> {
        self.build_reader_input_inner(metrics).await
    }

    async fn build_reader_input_inner(
        &self,
        metrics: &mut ReaderMetrics,
    ) -> Result<Option<(FileRangeContext, RowGroupSelection)>> {
        let start = Instant::now();

        let file_path = self.file_handle.file_path(&self.table_dir, self.path_type);
        let file_size = self.file_handle.meta_ref().file_size;

        // Loads parquet metadata of the file.
        let deferred =
            self.defer_optional_page_index && self.page_index_policy == PageIndexPolicy::Optional;
        let mut footer = deferred.then(FooterReads::default);
        let initial_page_index_policy = if deferred {
            PageIndexPolicy::Skip
        } else {
            self.page_index_policy
        };
        let sst_meta = self
            .read_parquet_metadata_with_footer(
                &file_path,
                file_size,
                &mut metrics.metadata_cache_metrics,
                initial_page_index_policy,
                footer.as_mut(),
            )
            .await?;
        let mut parquet_meta = sst_meta.parquet_metadata();
        let mut parquet_metadata_size = sst_meta.parquet_metadata_size();
        let region_meta = sst_meta.region_metadata();
        // Sparse compaction preserves encoded keys. Partition predicates decode only
        // their dependencies into temporary arrays during precise filtering.
        let skip_auto_convert = self.compaction;

        let read_cols = if let Some(read_cols) = &self.read_cols {
            read_cols.clone()
        } else {
            let expected_meta = self.expected_metadata.as_ref().unwrap_or(&region_meta);
            // Lists all column ids to read, we always use the expected metadata if possible.
            ReadColumns::new(
                expected_meta
                    .column_metadatas
                    .iter()
                    .map(|col| col.column_id),
            )
        };

        let file_metadata = parquet_meta.file_metadata();
        let parquet_schema_desc = file_metadata.schema_descr();
        let file_schema = Arc::new(
            parquet_to_arrow_schema(parquet_schema_desc, file_metadata.key_value_metadata())
                .context(ParquetToArrowSchemaSnafu { file: &file_path })?,
        );
        // Flush can preserve either Utf8 or Utf8View in the Arrow schema.
        // Decode both directly as views, including reads for compaction.
        let view_schema = json2_string_schema(&file_schema, JsonStringEncoding::Utf8View);
        let file_schema = view_schema.as_ref().unwrap_or(&file_schema);
        let mut read_format = FlatReadFormat::new(
            region_meta.clone(),
            read_cols,
            Some(file_schema.clone()),
            &file_path,
            skip_auto_convert,
        )?;
        if let Some(mapper) = &self.fixed_columns_mapper
            && region_meta.primary_key_encoding == PrimaryKeyEncoding::Dense
            && read_format.batch_has_raw_pk_columns()
            && read_format_matches_mapper(mapper, &read_format)
        {
            read_format.skip_fixed_columns();
        }
        // `region_meta` comes from the Parquet/source file and must not be used as the
        // target identity. When the caller has no current metadata, the handle is the
        // only local identity available and therefore denotes a local read.
        let expected_region_id = self
            .expected_metadata
            .as_ref()
            .map(|metadata| metadata.region_id)
            .unwrap_or(self.file_handle.region_id());
        let is_foreign = self.file_handle.region_id() != expected_region_id;
        if is_foreign {
            debug!(
                "Reading foreign SST, file_id: {}, source_region_id: {}, expected_region_id: {}",
                self.file_handle.file_id().file_id(),
                self.file_handle.region_id(),
                expected_region_id,
            );
        }
        let file_meta = self.file_handle.meta_ref();
        let override_sequence = if is_foreign {
            file_meta.sequence.map(|sequence| sequence.get())
        } else if file_meta.preserve_row_sequence {
            None
        } else if need_override_sequence(&parquet_meta) {
            file_meta.sequence.map(|sequence| sequence.get())
        } else {
            None
        };
        if let Some(sequence) = override_sequence
            && read_format.has_fixed_columns()
        {
            read_format.set_override_sequence(Some(sequence));
        }

        // Computes the projection mask.
        let parquet_read_cols = read_format.parquet_read_columns();
        let projection_plan =
            build_projection_plan(parquet_read_cols, parquet_schema_desc, file_schema)?;
        let has_nested_projection = parquet_read_cols.has_nested();
        // A compaction rewrites its JSON2 columns and must keep every row it reads, so no
        // binding applies there.
        let leaf_binding_allowed = !self.compaction
            && self.json2_rewrite_targets.is_empty()
            && self.predicate.as_ref().is_some_and(predicate_has_json_get);
        let bound_json_leaf_predicate =
            if !leaf_binding_allowed || self.pre_filter_mode.skip_fields() {
                None
            } else {
                self.predicate.as_ref().and_then(|predicate| {
                    bind_json_predicate(
                        predicate,
                        read_format.metadata(),
                        self.expected_metadata.as_deref(),
                        &read_format,
                        parquet_schema_desc,
                        BindingMode::Materialized,
                    )
                })
            };
        let json_leaf_bindings = bound_json_leaf_predicate
            .as_ref()
            .map(|bound| &bound.bindings);
        let predicate = bound_json_leaf_predicate
            .as_ref()
            .map(|bound| &bound.predicate)
            .or(self.predicate.as_ref());
        let selection = self
            .row_groups_to_read(
                &read_format,
                &parquet_meta,
                predicate,
                json_leaf_bindings,
                file_schema,
                &mut metrics.filter_metrics,
            )
            .await;

        if selection.is_empty() {
            metrics.build_cost += start.elapsed();
            return Ok(None);
        }

        let prune_schema = self
            .expected_metadata
            .as_ref()
            .map(|meta| meta.schema.clone())
            .unwrap_or_else(|| region_meta.schema.clone());

        let dyn_filters = predicate
            .map(|predicate| predicate.dyn_filters().as_ref().clone())
            .unwrap_or_default();

        let codec = build_primary_key_codec(read_format.metadata());

        // The remainder is bound after row-group pruning: it has no statistics, and only the
        // prefilter pass reads the leaves it needs.
        let remainder_bound_predicate = if leaf_binding_allowed
            && self.pre_filter_mode == PreFilterMode::All
            && self.enable_predicate_prefilter
            && bound_json_leaf_predicate
                .as_ref()
                .is_none_or(|bound| predicate_has_json_get(&bound.predicate))
        {
            predicate.and_then(|predicate| {
                bind_json_predicate(
                    predicate,
                    read_format.metadata(),
                    self.expected_metadata.as_deref(),
                    &read_format,
                    parquet_schema_desc,
                    BindingMode::Remainder,
                )
            })
        } else {
            None
        };
        // A file can bind both kinds: the pruning set then takes the remainder's rewritten
        // predicate and its bindings.
        let prefilter_bound = match (bound_json_leaf_predicate, remainder_bound_predicate) {
            (Some(mut leaf), Some(remainder)) => {
                leaf.bindings.extend(remainder.bindings);
                leaf.predicate = remainder.predicate;
                Some(leaf)
            }
            (leaf, remainder) => leaf.or(remainder),
        };
        let prefilter_predicate = prefilter_bound
            .as_ref()
            .map(|bound| &bound.predicate)
            .or(self.predicate.as_ref());
        let prefilter_bindings = prefilter_bound.as_ref().map(|bound| &bound.bindings);

        let filter_plan = build_reader_filter_plan(
            prefilter_predicate,
            self.expected_metadata.as_deref(),
            self.pre_filter_mode,
            self.enable_predicate_prefilter,
            self.postpone_time_index_filter,
            self.cache_strategy.has_prefilter_result_cache(),
            &read_format,
            &codec,
            &parquet_meta,
            prefilter_bindings,
        );

        // Narrowing to the Top-K rows skips pages only with the page index.
        if deferred
            && (filter_plan.prefilter_builder.is_some()
                || matches!(self.proven_rows, Some(ProvenRows::TimeTopK(_)))
                || has_row_level_selection(&selection, &parquet_meta))
        {
            let sst_meta = self
                .read_parquet_metadata_with_footer(
                    &file_path,
                    file_size,
                    &mut metrics.metadata_cache_metrics,
                    PageIndexPolicy::Optional,
                    footer.as_mut(),
                )
                .await?;
            parquet_meta = sst_meta.parquet_metadata();
            parquet_metadata_size = sst_meta.parquet_metadata_size();
        }

        drop(footer);

        // Compaction consumes L0 once. Do not let a skipped shared read defer refill.
        #[cfg(feature = "enterprise")]
        let remote_read = if self.compaction && self.file_handle.meta_ref().level == 0 {
            None
        } else {
            self.remote_read.clone()
        };
        // With shared reads, data misses decide refill even when metadata is cached.
        #[cfg(feature = "enterprise")]
        let local_refill = if !selection.is_empty()
            && remote_read.is_some()
            && let CacheStrategy::EnableAll(manager) = &self.cache_strategy
            && manager.remote_cache().is_some()
            && manager.write_cache().is_some()
        {
            Some(Arc::new(ParquetRefill::new(self.file_handle.clone())))
        } else {
            None
        };
        let refill_on_metadata_miss =
            !selection.is_empty() && self.cache_strategy.downloads_in_background();
        #[cfg(feature = "enterprise")]
        let refill_on_metadata_miss = refill_on_metadata_miss && local_refill.is_none();
        if refill_on_metadata_miss && self.file_handle.take_metadata_miss() {
            use crate::cache::file_cache::{FileType, IndexKey};
            let index_key = IndexKey::new(
                self.file_handle.region_id(),
                self.file_handle.file_id().file_id(),
                FileType::Parquet,
            );
            self.cache_strategy.maybe_download_background(
                index_key,
                file_path.clone(),
                self.object_store.clone(),
                file_size,
            );
        }

        let output_schema = apply_json2_rewrite_targets(&read_format, &self.json2_rewrite_targets)?;

        // Create ArrowReaderMetadata for async stream building.
        let mut arrow_reader_options = ArrowReaderOptions::new();
        let has_json = read_format
            .arrow_schema()
            .fields()
            .iter()
            .any(is_json2_extension_type);
        // JSON2 needs the file's concrete structure, including unprojected siblings.
        let base = if has_json {
            file_schema
        } else {
            read_format.arrow_schema()
        };
        let hint = read_format.dictionary_read_schema(
            base,
            &output_schema,
            parquet_meta.file_metadata().schema_descr(),
        );
        if !has_json {
            let mut schema = hint.unwrap_or_else(|| read_format.arrow_schema().clone());
            if read_format.has_fixed_columns() && should_read_pk_as_binary(&parquet_meta) {
                read_format.set_pk_as_binary(output_schema.clone());
                schema = override_pk_field_to_binary(&schema);
            }
            arrow_reader_options = arrow_reader_options.with_schema(schema);
        } else if let Some(schema) = hint.or(view_schema) {
            arrow_reader_options = arrow_reader_options.with_schema(schema);
        }
        let arrow_metadata =
            ArrowReaderMetadata::try_new(parquet_meta.clone(), arrow_reader_options)
                .context(ReadDataPartSnafu)?;

        let json2_rewrite_targets = self
            .json2_rewrite_targets
            .iter()
            // Global compaction targets may include JSON2 columns added after this SST was written.
            // Rewrite only projected columns present in this SST; schema compatibility fills
            // missing columns with NULL later, without looking them up in this SST's metadata.
            .filter(|(column_id, _)| {
                read_format
                    .parquet_projected_index_by_id(**column_id)
                    .is_some()
            })
            .map(|(column_id, layout)| {
                let column = region_meta
                    .column_by_id(*column_id)
                    .context(UnexpectedSnafu {
                        reason: format!("JSON2 target column by id {column_id} does not exist"),
                    })?;
                Ok((column.column_schema.name.clone(), layout.clone()))
            })
            .collect::<Result<HashMap<_, _>>>()?;

        let time_topk = match &self.proven_rows {
            Some(ProvenRows::TimeTopK(selection)) => {
                let name = &read_format
                    .metadata()
                    .time_index_column()
                    .column_schema
                    .name;
                arrow_metadata
                    .schema()
                    .index_of(name)
                    .ok()
                    .map(|time_index| TimeTopKRead {
                        selection: selection.clone(),
                        time_index,
                    })
            }
            _ => None,
        };
        let reader_builder = RowGroupReaderBuilder {
            #[cfg(feature = "enterprise")]
            local_refill,
            #[cfg(feature = "enterprise")]
            remote_read,
            memory_tracker: self.memory_tracker.clone(),
            file_handle: self.file_handle.clone(),
            file_path,
            parquet_meta,
            parquet_metadata_size,
            arrow_metadata,
            output_schema,
            json2_rewrite_targets,
            object_store: self.object_store.clone(),
            projection: projection_plan,
            has_nested_projection,
            cache_strategy: self.cache_strategy.clone(),
            prefilter_builder: filter_plan.prefilter_builder,
            time_topk,
            batch_size: self.batch_size,
        };

        let partition_filter = self.build_partition_filter(&read_format, &prune_schema)?;

        let context = FileRangeContext::new(
            reader_builder,
            RangeBase {
                filters: filter_plan.remaining_simple_filters,
                dyn_filters,
                read_format,
                expected_metadata: self.expected_metadata.clone(),
                prune_schema,
                codec,
                compat_batch: None,
                pre_filter_mode: self.pre_filter_mode,
                partition_filter,
            },
        );

        metrics.build_cost += start.elapsed();

        Ok(Some((context, selection)))
    }

    fn is_same_region_partition(
        region_partition_expr_str: Option<&str>,
        file_partition_expr: Option<&PartitionExpr>,
    ) -> Result<(Option<PartitionExpr>, bool)> {
        let region_partition_expr = match region_partition_expr_str {
            Some(expr_str) => crate::region::parse_partition_expr(Some(expr_str))?,
            None => None,
        };

        let is_same = region_partition_expr.as_ref() == file_partition_expr;
        Ok((region_partition_expr, is_same))
    }

    /// Builds the dependency-only schema for row-level partition evaluation.
    /// Its indices are independent of both Parquet and converted batch projections;
    /// precise filtering gathers these columns temporarily before compatibility.
    /// Compare partition expressions from expected metadata and file metadata,
    /// and build a partition filter if they differ.
    fn build_partition_filter(
        &self,
        read_format: &FlatReadFormat,
        prune_schema: &Arc<datatypes::schema::Schema>,
    ) -> Result<Option<PartitionFilterContext>> {
        let region_partition_expr_str = self
            .expected_metadata
            .as_ref()
            .and_then(|meta| meta.partition_expr.as_deref());
        let file_partition_expr_ref = self.file_handle.meta_ref().partition_expr.as_deref();

        let (region_partition_expr, is_same_region_partition) =
            Self::is_same_region_partition(region_partition_expr_str, file_partition_expr_ref)?;

        if is_same_region_partition {
            return Ok(None);
        }

        let Some(region_partition_expr) = region_partition_expr else {
            return Ok(None);
        };

        // Collect columns referenced by the partition expression.
        let mut referenced_columns = HashSet::new();
        region_partition_expr.collect_column_names(&mut referenced_columns);

        // Build a partition_schema containing only referenced columns.
        let partition_schema = Arc::new(datatypes::schema::Schema::new(
            prune_schema
                .column_schemas()
                .iter()
                .filter(|col| referenced_columns.contains(&col.name))
                .map(|col| {
                    if let Some(column_meta) = read_format.metadata().column_by_name(&col.name)
                        && column_meta.semantic_type == SemanticType::Tag
                        && col.data_type.is_string()
                    {
                        let field = Arc::new(Field::new(
                            &col.name,
                            col.data_type.as_arrow_type(),
                            col.is_nullable(),
                        ));
                        let dict_field = tag_maybe_to_dictionary_field(&col.data_type, &field);
                        let mut column = col.clone();
                        column.data_type =
                            ConcreteDataType::from_arrow_type(dict_field.data_type());
                        return column;
                    }

                    col.clone()
                })
                .collect::<Vec<_>>(),
        ));

        let region_partition_physical_expr = region_partition_expr
            .try_as_physical_expr(partition_schema.arrow_schema())
            .context(SerializePartitionExprSnafu)?;

        Ok(Some(PartitionFilterContext {
            region_partition_physical_expr,
            partition_schema,
        }))
    }

    /// Reads the file's Parquet metadata for callers that only need file and
    /// row group statistics. Uses the same metadata caches as scans and skips
    /// the page index unless `page_index_policy` asks for it.
    pub(crate) async fn read_statistics(&self) -> Result<Arc<CachedSstMeta>> {
        let file_path = self.file_handle.file_path(&self.table_dir, self.path_type);
        let file_size = self.file_handle.meta_ref().file_size;
        let mut metrics = MetadataCacheMetrics::default();
        self.read_parquet_metadata(&file_path, file_size, &mut metrics, self.page_index_policy)
            .await
    }

    /// Reads parquet metadata of specific file.
    pub(crate) async fn read_parquet_metadata(
        &self,
        file_path: &str,
        file_size: u64,
        cache_metrics: &mut MetadataCacheMetrics,
        page_index_policy: PageIndexPolicy,
    ) -> Result<Arc<CachedSstMeta>> {
        self.read_parquet_metadata_with_footer(
            file_path,
            file_size,
            cache_metrics,
            page_index_policy,
            None,
        )
        .await
    }

    async fn read_parquet_metadata_with_footer(
        &self,
        file_path: &str,
        file_size: u64,
        cache_metrics: &mut MetadataCacheMetrics,
        page_index_policy: PageIndexPolicy,
        footer: Option<&mut FooterReads>,
    ) -> Result<Arc<CachedSstMeta>> {
        let start = Instant::now();
        let _t = READ_STAGE_ELAPSED
            .with_label_values(&["read_parquet_metadata"])
            .start_timer();

        let observation = self
            .cache_strategy
            .observe_sst_meta(self.file_handle.file_id(), page_index_policy, cache_metrics)
            .await;
        if let SstMetaObservation::Decoded(metadata) = observation {
            cache_metrics.metadata_load_cost += start.elapsed();
            return Ok(metadata);
        }

        let mut loader_metrics = MetadataCacheMetrics::default();
        // Keep the shared loader future off the stack of nested series-index builders.
        // Decoded metadata hits above do not need this allocation.
        let (result, resolution) = Box::pin(self.cache_strategy.get_or_load_observed_sst_meta(
            self.file_handle.file_id(),
            page_index_policy,
            async {
                let result = self
                    .read_parquet_metadata_inner(
                        file_path,
                        file_size,
                        &mut loader_metrics,
                        page_index_policy,
                        observation,
                        footer,
                    )
                    .await;
                (
                    result,
                    SstMetaResolution {
                        file_cache_hit: loader_metrics.file_cache_hit,
                        cache_miss: loader_metrics.cache_miss,
                    },
                )
            },
        ))
        .await;
        // These are resolution counts, including a known miss before a failed remote read.
        // Only the selected loader contributes actual I/O counts and bytes.
        cache_metrics.file_cache_hit += resolution.file_cache_hit;
        cache_metrics.cache_miss += resolution.cache_miss;
        cache_metrics.num_reads += loader_metrics.num_reads;
        cache_metrics.bytes_read += loader_metrics.bytes_read;
        cache_metrics.metadata_load_cost += start.elapsed();
        // Index builds read with caches disabled, so their misses say nothing
        // about the metadata cache.
        if let Ok((_, true)) = &result
            && !matches!(self.cache_strategy, CacheStrategy::Disabled)
        {
            self.file_handle.mark_metadata_miss();
        }
        result.map(|(metadata, _)| metadata)
    }

    async fn read_parquet_metadata_inner(
        &self,
        file_path: &str,
        file_size: u64,
        cache_metrics: &mut MetadataCacheMetrics,
        page_index_policy: PageIndexPolicy,
        observation: SstMetaObservation,
        footer: Option<&mut FooterReads>,
    ) -> Result<(Arc<CachedSstMeta>, bool)> {
        let file_id = self.file_handle.file_id();
        // Tries to get from cache with metrics tracking.
        if let Some(metadata) = self
            .cache_strategy
            .resolve_sst_meta(observation, file_id, cache_metrics, page_index_policy)
            .await
        {
            return Ok((metadata, false));
        }

        // Cache miss, load metadata directly.
        let mut metadata_loader =
            MetadataLoader::new(self.object_store.clone(), file_path, file_size);
        metadata_loader.with_page_index_policy(page_index_policy);
        let metadata = metadata_loader
            .load_with_footer(cache_metrics, footer)
            .await?;

        let decoded = if self.cache_strategy.sst_meta_cache_enabled() {
            let metadata = prepare_sst_meta(
                file_path,
                metadata,
                None,
                page_index_policy,
                &self.cache_strategy.sst_meta_runtime(),
            )
            .await?;
            let decoded = metadata.decoded();
            match metadata {
                SstMetaPreparation::Prepared(metadata) => {
                    self.cache_strategy
                        .put_compact_sst_meta(file_id, metadata.compact);
                }
                SstMetaPreparation::DecodedOnly { encoding_error, .. } => {
                    warn!(
                        encoding_error;
                        "Failed to encode SST metadata for cache, using decoded metadata for {}",
                        file_path
                    );
                }
            }
            decoded
        } else {
            Arc::new(CachedSstMeta::try_new_with_page_index_policy(
                file_path,
                metadata,
                None,
                page_index_policy,
            )?)
        };

        Ok((decoded, true))
    }

    /// Computes row groups to read, along with their respective row selections.
    /// Statistics and index lookups use source-file column mappings, independently
    /// of whether conversion will later expand encoded tags.
    #[tracing::instrument(
        skip_all,
        fields(
            region_id = %self.file_handle.region_id(),
            file_id = %self.file_handle.file_id()
        )
    )]
    async fn row_groups_to_read(
        &self,
        read_format: &FlatReadFormat,
        parquet_meta: &ParquetMetaData,
        predicate: Option<&Predicate>,
        bindings: Option<&JsonLeafBindings>,
        file_schema: &ArrowSchema,
        metrics: &mut ReaderFilterMetrics,
    ) -> RowGroupSelection {
        let num_row_groups = parquet_meta.num_row_groups();
        let num_rows = parquet_meta.file_metadata().num_rows();
        if num_row_groups == 0 || num_rows == 0 {
            return RowGroupSelection::default();
        }

        let nonuniform = !has_uniform_row_groups(parquet_meta);
        let row_group_size = if nonuniform {
            parquet_meta
                .row_groups()
                .iter()
                .map(|group| group.num_rows() as usize)
                .max()
                .unwrap_or(0)
        } else {
            parquet_meta.row_group(0).num_rows() as usize
        };
        if row_group_size == 0 {
            return RowGroupSelection::default();
        }

        metrics.rg_total += num_row_groups;
        metrics.rows_total += num_rows as usize;

        // Compute skip_fields once for all pruning operations
        let skip_fields = self.pre_filter_mode.skip_fields();

        let mut output = self
            .row_groups_by_minmax(
                read_format,
                parquet_meta,
                row_group_size,
                num_rows as usize,
                metrics,
                skip_fields,
                predicate,
                bindings,
            )
            .await;
        if output.is_empty() {
            return output;
        }

        if nonuniform {
            if let Some(rows) = self.exact_rows() {
                let proven = exact_row_selection(rows, parquet_meta);
                apply_selection_and_update_metrics(
                    &mut output,
                    &proven,
                    metrics,
                    INDEX_TYPE_FULLTEXT,
                );
            }
            if !output.is_empty() {
                self.prune_row_groups_by_path_index(
                    read_format.metadata(),
                    parquet_meta,
                    file_schema,
                    &mut output,
                    metrics,
                    skip_fields,
                )
                .await;
            }
            // The remaining index conversions assume uniform row groups.
            return output;
        }

        // The proven rows answer the term filters; the other indexes narrow
        // them further. Empty proven rows rule the file out at once; other
        // proven rows wait for the inverted index, which may rule it out
        // before the selection, up to one range per row, is built.
        if let Some(rows) = self.exact_rows()
            && rows.is_empty()
        {
            let proven = exact_row_selection(rows, parquet_meta);
            apply_selection_and_update_metrics(&mut output, &proven, metrics, INDEX_TYPE_FULLTEXT);
            return output;
        }

        self.prune_row_groups_by_inverted_index(
            read_format.metadata(),
            row_group_size,
            parquet_meta,
            &mut output,
            metrics,
            skip_fields,
        )
        .await;
        if output.is_empty() {
            return output;
        }

        if let Some(rows) = self.exact_rows() {
            let proven = exact_row_selection(rows, parquet_meta);
            apply_selection_and_update_metrics(&mut output, &proven, metrics, INDEX_TYPE_FULLTEXT);
            if output.is_empty() {
                return output;
            }
        }

        self.prune_row_groups_by_bloom_filter(
            read_format.metadata(),
            row_group_size,
            parquet_meta,
            file_schema,
            &mut output,
            metrics,
            skip_fields,
        )
        .await;
        if output.is_empty() {
            return output;
        }

        self.prune_row_groups_by_fulltext_bloom(
            read_format.metadata(),
            row_group_size,
            parquet_meta,
            &mut output,
            metrics,
            skip_fields,
        )
        .await;
        output
    }

    /// Applies index to prune row groups.
    ///
    /// TODO(zhongzc): Devise a mechanism to enforce the non-use of indices
    /// as an escape route in case of index issues, and it can be used to test
    /// the correctness of the index.
    async fn prune_row_groups_by_inverted_index(
        &self,
        sst_metadata: &RegionMetadataRef,
        row_group_size: usize,
        parquet_meta: &ParquetMetaData,
        output: &mut RowGroupSelection,
        metrics: &mut ReaderFilterMetrics,
        skip_fields: bool,
    ) -> bool {
        if !self.file_handle.meta_ref().inverted_index_available() {
            return false;
        }

        let num_row_groups = parquet_meta.num_row_groups();
        let total_row_count = parquet_meta.file_metadata().num_rows() as usize;
        let mut pruned = false;
        // If skip_fields is true, only apply the first applier (for tags).
        let appliers = if skip_fields {
            &self.inverted_index_appliers[..1]
        } else {
            &self.inverted_index_appliers[..]
        };
        for index_applier in appliers.iter().flatten() {
            let Ok(Some(plan)) = index_applier
                .plan_for_sst(sst_metadata)
                .inspect_err(|e| warn!(e; "failed to build compatible plan for sst"))
            else {
                continue;
            };

            // Fast path: return early if the result is in the cache.
            let cached = self.get_cached_index_result(&plan.predicate_key).await;

            if let Some(result) = cached.as_ref()
                && all_required_row_groups_searched(output, result)
            {
                apply_selection_and_update_metrics(output, result, metrics, INDEX_TYPE_INVERTED);
                metrics.inverted_index_cache_hit += 1;
                pruned = true;
                continue;
            }

            // Slow path: apply the index from the file.
            if self.cache_strategy.index_result_cache().is_some() {
                metrics.inverted_index_cache_miss += 1;
            }
            let file_size_hint = self.file_handle.meta_ref().index_file_size();
            let apply_res = index_applier
                .apply(
                    self.file_handle.index_id(),
                    Some(file_size_hint),
                    &plan.index_applier,
                    metrics.inverted_index_apply_metrics.as_mut(),
                )
                .await;

            let selection = match apply_res {
                Ok(apply_output) => {
                    let index_row_count = apply_output.total_row_count;
                    let Some(selection) = RowGroupSelection::from_inverted_index_apply_output(
                        row_group_size,
                        num_row_groups,
                        total_row_count,
                        apply_output,
                    ) else {
                        warn!(
                            "Ignore inverted index with mismatched row count, file_id: {:?}, index_row_count: {}, parquet_row_count: {}",
                            self.file_handle.file_id(),
                            index_row_count,
                            total_row_count,
                        );
                        continue;
                    };
                    selection
                }
                Err(err) => {
                    handle_index_error!(err, self.file_handle, INDEX_TYPE_INVERTED);
                    continue;
                }
            };

            self.apply_index_result_and_update_cache(
                &plan.predicate_key,
                self.file_handle.file_id().file_id(),
                selection,
                output,
                metrics,
                INDEX_TYPE_INVERTED,
            )
            .await;
            pruned = true;
        }
        pruned
    }

    #[allow(clippy::too_many_arguments)]
    async fn prune_row_groups_by_bloom_filter(
        &self,
        sst_metadata: &RegionMetadataRef,
        row_group_size: usize,
        parquet_meta: &ParquetMetaData,
        file_schema: &ArrowSchema,
        output: &mut RowGroupSelection,
        metrics: &mut ReaderFilterMetrics,
        skip_fields: bool,
    ) -> bool {
        let file_meta = self.file_handle.meta_ref();
        if !file_meta.bloom_filter_index_available()
            && file_meta.json_path_set_bloom_columns.is_empty()
        {
            return false;
        }

        let mut pruned = false;
        // If skip_fields is true, only apply the first applier (for tags).
        let appliers = if skip_fields {
            &self.bloom_filter_index_appliers[..1]
        } else {
            &self.bloom_filter_index_appliers[..]
        };
        for index_applier in appliers.iter().flatten() {
            let Some(compatible_predicates) =
                index_applier.compatible_predicate_for_sst(sst_metadata)
            else {
                continue;
            };
            let predicate_key = PredicateKey::new_bloom(compatible_predicates.clone());
            // Fast path: return early if the result is in the cache.
            let cached = self.get_cached_index_result(&predicate_key).await;
            if let Some(result) = cached.as_ref()
                && all_required_row_groups_searched(output, result)
            {
                apply_selection_and_update_metrics(output, result, metrics, INDEX_TYPE_BLOOM);
                metrics.bloom_filter_cache_hit += 1;
                pruned = true;
                continue;
            }

            // Slow path: apply the index from the file.
            if self.cache_strategy.index_result_cache().is_some() {
                metrics.bloom_filter_cache_miss += 1;
            }
            let file_size_hint = self.file_handle.meta_ref().index_file_size();
            let rgs = parquet_meta.row_groups().iter().enumerate().map(|(i, rg)| {
                (
                    rg.num_rows() as usize,
                    // Optimize: only search the row group that required by `output` and not stored in `cached`.
                    output.contains_non_empty_row_group(i)
                        && cached
                            .as_ref()
                            .map(|c| !c.contains_row_group(i))
                            .unwrap_or(true),
                )
            });
            let apply_res = index_applier
                .apply(
                    self.file_handle.index_id(),
                    Some(file_size_hint),
                    &compatible_predicates,
                    rgs,
                    metrics.bloom_filter_apply_metrics.as_mut(),
                )
                .await;
            let mut selection = match apply_res {
                Ok(apply_output) => {
                    RowGroupSelection::from_row_ranges(apply_output, row_group_size)
                }
                Err(err) => {
                    handle_index_error!(err, self.file_handle, INDEX_TYPE_BLOOM);
                    continue;
                }
            };

            // New searched row groups are added to `selection`, concat them with `cached`.
            if let Some(cached) = cached.as_ref() {
                selection.concat(cached);
            }

            self.apply_index_result_and_update_cache(
                &predicate_key,
                self.file_handle.file_id().file_id(),
                selection,
                output,
                metrics,
                INDEX_TYPE_BLOOM,
            )
            .await;
            pruned = true;
        }
        pruned
            | self
                .prune_row_groups_by_path_index(
                    sst_metadata,
                    parquet_meta,
                    file_schema,
                    output,
                    metrics,
                    skip_fields,
                )
                .await
    }

    async fn prune_row_groups_by_path_index(
        &self,
        sst_metadata: &RegionMetadataRef,
        parquet_meta: &ParquetMetaData,
        file_schema: &ArrowSchema,
        output: &mut RowGroupSelection,
        metrics: &mut ReaderFilterMetrics,
        skip_fields: bool,
    ) -> bool {
        if !skip_fields
            && let Some(index_applier) = &self.bloom_filter_index_appliers[1]
            && index_applier.has_path_condition()
        {
            let file_meta = self.file_handle.meta_ref();
            let row_groups = parquet_meta.row_groups().iter().enumerate().map(|(i, rg)| {
                (
                    rg.num_rows() as usize,
                    output.contains_non_empty_row_group(i),
                )
            });
            if let Some(ranges) = index_applier
                .apply_paths(
                    self.file_handle.index_id(),
                    Some(file_meta.index_file_size()),
                    sst_metadata,
                    parquet_meta.file_metadata().schema_descr(),
                    file_schema,
                    &file_meta.json_path_set_bloom_columns,
                    row_groups,
                    metrics.bloom_filter_apply_metrics.as_mut(),
                )
                .await
            {
                // Path ranges use each row group's actual length, which may exceed the first.
                let max_row_group_size = parquet_meta
                    .row_groups()
                    .iter()
                    .map(|group| group.num_rows() as usize)
                    .max()
                    .unwrap_or(0);
                let selection = RowGroupSelection::from_row_ranges(ranges, max_row_group_size);
                apply_selection_and_update_metrics(output, &selection, metrics, INDEX_TYPE_BLOOM);
                return true;
            }
        }
        false
    }

    async fn prune_row_groups_by_fulltext_bloom(
        &self,
        sst_metadata: &RegionMetadataRef,
        row_group_size: usize,
        parquet_meta: &ParquetMetaData,
        output: &mut RowGroupSelection,
        metrics: &mut ReaderFilterMetrics,
        skip_fields: bool,
    ) {
        if !self.file_handle.meta_ref().fulltext_index_available() {
            return;
        }

        // If skip_fields is true, only apply the first applier (for tags).
        let appliers = if skip_fields {
            &self.fulltext_index_appliers[..1]
        } else {
            &self.fulltext_index_appliers[..]
        };
        for index_applier in appliers.iter().flatten() {
            // Filter out index requests incompatible with this SST.
            let Some(requests) = index_applier
                .compatible_requests_for_sst(sst_metadata, self.file_handle.meta_ref())
            else {
                continue;
            };
            let predicate_key = PredicateKey::new_fulltext(requests.clone());
            // Fast path: return early if the result is in the cache.
            let cached = self.get_cached_index_result(&predicate_key).await;
            if let Some(result) = cached.as_ref()
                && all_required_row_groups_searched(output, result)
            {
                apply_selection_and_update_metrics(output, result, metrics, INDEX_TYPE_FULLTEXT);
                metrics.fulltext_index_cache_hit += 1;
                continue;
            }

            // Slow path: apply the index from the file.
            if self.cache_strategy.index_result_cache().is_some() {
                metrics.fulltext_index_cache_miss += 1;
            }
            let file_size_hint = self.file_handle.meta_ref().index_file_size();
            let rgs = parquet_meta.row_groups().iter().enumerate().map(|(i, rg)| {
                (
                    rg.num_rows() as usize,
                    // Optimize: only search the row group that required by `output` and not stored in `cached`.
                    output.contains_non_empty_row_group(i)
                        && cached
                            .as_ref()
                            .map(|c| !c.contains_row_group(i))
                            .unwrap_or(true),
                )
            });
            let apply_res = index_applier
                .apply_coarse(
                    self.file_handle.index_id(),
                    Some(file_size_hint),
                    rgs,
                    &requests,
                    metrics.fulltext_index_apply_metrics.as_mut(),
                )
                .await;
            let mut selection = match apply_res {
                Ok(Some(apply_output)) => {
                    RowGroupSelection::from_row_ranges(apply_output, row_group_size)
                }
                Ok(None) => continue,
                Err(err) => {
                    handle_index_error!(err, self.file_handle, INDEX_TYPE_FULLTEXT);
                    continue;
                }
            };

            // New searched row groups are added to `selection`, concat them with `cached`.
            if let Some(cached) = cached.as_ref() {
                selection.concat(cached);
            }

            self.apply_index_result_and_update_cache(
                &predicate_key,
                self.file_handle.file_id().file_id(),
                selection,
                output,
                metrics,
                INDEX_TYPE_FULLTEXT,
            )
            .await;
        }
    }

    /// Computes row groups selection after min-max pruning.
    #[allow(clippy::too_many_arguments)]
    async fn row_groups_by_minmax(
        &self,
        read_format: &FlatReadFormat,
        parquet_meta: &ParquetMetaData,
        row_group_size: usize,
        total_row_count: usize,
        metrics: &mut ReaderFilterMetrics,
        skip_fields: bool,
        predicate: Option<&Predicate>,
        bindings: Option<&JsonLeafBindings>,
    ) -> RowGroupSelection {
        let Some(predicate) = predicate else {
            return if has_uniform_row_groups(parquet_meta) {
                RowGroupSelection::new(row_group_size, total_row_count)
            } else {
                full_row_groups_from_footer(parquet_meta, 0..parquet_meta.num_row_groups())
            };
        };

        let file_id = self.file_handle.file_id().file_id();
        let index_result_cache = self.cache_strategy.index_result_cache();
        let cached_minmax_key = if index_result_cache.is_some()
            && predicate.dyn_filters().is_empty()
            && !predicate
                .exprs()
                .iter()
                .any(expr_has_timestamp_timezone_literal)
        {
            // Cache min-max pruning results keyed by predicate expressions. This avoids repeatedly
            // building row-group pruning stats for identical predicates across queries.
            let schema_version = self
                .expected_metadata
                .as_ref()
                .map(|meta| meta.schema_version)
                .unwrap_or_else(|| read_format.metadata().schema_version);
            let exprs = predicate.shared_exprs();
            Some(match bindings {
                Some(bindings) => PredicateKey::new_minmax_with_bindings(
                    exprs,
                    bindings.bindings(),
                    schema_version,
                    skip_fields,
                ),
                None => PredicateKey::new_minmax(exprs, schema_version, skip_fields),
            })
        } else {
            None
        };

        if let Some(index_result_cache) = index_result_cache
            && let Some(predicate_key) = cached_minmax_key.as_ref()
        {
            if let Some(result) = index_result_cache.get(predicate_key, file_id).await {
                metrics.minmax_cache_hit += 1;
                let num_row_groups = parquet_meta.num_row_groups();
                metrics.rg_minmax_filtered +=
                    num_row_groups.saturating_sub(result.row_group_count());
                return (*result).clone();
            }

            metrics.minmax_cache_miss += 1;
        }

        let region_meta = read_format.metadata();
        let row_groups = parquet_meta.row_groups();
        let stats = RowGroupPruningStats::new(
            row_groups,
            read_format,
            self.expected_metadata.clone(),
            skip_fields,
        );
        let stats = match bindings {
            Some(bindings) => stats.with_bindings(bindings),
            None => stats,
        };
        let prune_schema = self
            .expected_metadata
            .as_ref()
            .map(|meta| meta.schema.arrow_schema())
            .unwrap_or_else(|| region_meta.schema.arrow_schema());
        let prune_schema = match bindings {
            Some(bindings) => {
                let fields = prune_schema
                    .fields()
                    .iter()
                    .cloned()
                    .chain(bindings.schema_fields().into_iter().map(Arc::new))
                    .collect::<Vec<_>>();
                Arc::new(ArrowSchema::new_with_metadata(
                    fields,
                    prune_schema.metadata().clone(),
                ))
            }
            None => prune_schema.clone(),
        };

        // Here we use the schema of the SST to build the physical expression. If the column
        // in the SST doesn't have the same column id as the column in the expected metadata,
        // we will get a None statistics for that column.
        let mask = predicate.prune_with_stats(&stats, &prune_schema);
        let kept = mask
            .iter()
            .enumerate()
            .filter_map(|(row_group, keep)| keep.then_some(row_group));
        let output = if has_uniform_row_groups(parquet_meta) {
            RowGroupSelection::from_full_row_group_ids(kept, row_group_size, total_row_count)
        } else {
            full_row_groups_from_footer(parquet_meta, kept)
        };

        metrics.rg_minmax_filtered += parquet_meta
            .num_row_groups()
            .saturating_sub(output.row_group_count());

        if let Some(index_result_cache) = index_result_cache
            && let Some(predicate_key) = cached_minmax_key
        {
            index_result_cache
                .put(predicate_key, file_id, Arc::new(output.clone()))
                .await;
        }

        output
    }

    async fn get_cached_index_result(
        &self,
        predicate_key: &PredicateKey,
    ) -> Option<Arc<RowGroupSelection>> {
        self.cache_strategy
            .index_result_cache()?
            .get(predicate_key, self.file_handle.file_id().file_id())
            .await
    }

    async fn apply_index_result_and_update_cache(
        &self,
        predicate_key: &PredicateKey,
        file_id: FileId,
        result: RowGroupSelection,
        output: &mut RowGroupSelection,
        metrics: &mut ReaderFilterMetrics,
        index_type: &str,
    ) {
        apply_selection_and_update_metrics(output, &result, metrics, index_type);

        if let Some(index_result_cache) = &self.cache_strategy.index_result_cache() {
            index_result_cache
                .put(predicate_key.clone(), file_id, Arc::new(result))
                .await;
        }
    }
}

/// Keeps `reservation` until `stream` is dropped.
fn hold(
    stream: ProjectedRecordBatchStream,
    reservation: Option<QueryMemoryReservation>,
) -> ProjectedRecordBatchStream {
    match reservation {
        Some(reservation) => stream
            .inspect(move |_| {
                let _held = &reservation;
            })
            .boxed(),
        None => stream,
    }
}

fn has_row_level_selection(selection: &RowGroupSelection, parquet_meta: &ParquetMetaData) -> bool {
    selection.iter().any(|(row_group_idx, row_selection)| {
        let Some(row_group) = parquet_meta.row_groups().get(*row_group_idx) else {
            return false;
        };

        row_selection.row_count() != row_group.num_rows() as usize
            || row_selection.iter().any(|selector| selector.skip)
    })
}

fn apply_selection_and_update_metrics(
    output: &mut RowGroupSelection,
    result: &RowGroupSelection,
    metrics: &mut ReaderFilterMetrics,
    index_type: &str,
) {
    let intersection = output.intersect(result);

    let row_group_count = output.row_group_count() - intersection.row_group_count();
    let row_count = output.row_count() - intersection.row_count();

    metrics.update_index_metrics(index_type, row_group_count, row_count);

    *output = intersection;
}

fn all_required_row_groups_searched(
    required_row_groups: &RowGroupSelection,
    cached_row_groups: &RowGroupSelection,
) -> bool {
    required_row_groups.iter().all(|(rg_id, _)| {
        // Row group with no rows is not required to search.
        !required_row_groups.contains_non_empty_row_group(*rg_id)
            // The row group is already searched.
            || cached_row_groups.contains_row_group(*rg_id)
    })
}

/// Metrics of filtering rows groups and rows.
#[derive(Debug, Default, Clone)]
pub(crate) struct ReaderFilterMetrics {
    /// Number of row groups before filtering.
    pub(crate) rg_total: usize,
    /// Number of row groups filtered by fulltext index.
    pub(crate) rg_fulltext_filtered: usize,
    /// Number of row groups filtered by inverted index.
    pub(crate) rg_inverted_filtered: usize,
    /// Number of row groups filtered by min-max index.
    pub(crate) rg_minmax_filtered: usize,
    /// Number of row groups filtered by bloom filter index.
    pub(crate) rg_bloom_filtered: usize,

    /// Number of rows in row group before filtering.
    pub(crate) rows_total: usize,
    /// Number of rows in row group filtered by fulltext index.
    pub(crate) rows_fulltext_filtered: usize,
    /// Number of rows in row group filtered by inverted index.
    pub(crate) rows_inverted_filtered: usize,
    /// Number of rows in row group filtered by bloom filter index.
    pub(crate) rows_bloom_filtered: usize,
    /// Number of rows filtered by precise filter.
    pub(crate) rows_precise_filtered: usize,

    /// Number of index result cache hits for fulltext index.
    pub(crate) fulltext_index_cache_hit: usize,
    /// Number of index result cache misses for fulltext index.
    pub(crate) fulltext_index_cache_miss: usize,
    /// Number of index result cache hits for inverted index.
    pub(crate) inverted_index_cache_hit: usize,
    /// Number of index result cache misses for inverted index.
    pub(crate) inverted_index_cache_miss: usize,
    /// Number of index result cache hits for bloom filter index.
    pub(crate) bloom_filter_cache_hit: usize,
    /// Number of index result cache misses for bloom filter index.
    pub(crate) bloom_filter_cache_miss: usize,
    /// Number of index result cache hits for minmax pruning.
    pub(crate) minmax_cache_hit: usize,
    /// Number of index result cache misses for minmax pruning.
    pub(crate) minmax_cache_miss: usize,

    /// Optional metrics for inverted index applier.
    pub(crate) inverted_index_apply_metrics: Option<InvertedIndexApplyMetrics>,
    /// Optional metrics for bloom filter index applier.
    pub(crate) bloom_filter_apply_metrics: Option<BloomFilterIndexApplyMetrics>,
    /// Optional metrics for fulltext index applier.
    pub(crate) fulltext_index_apply_metrics: Option<FulltextIndexApplyMetrics>,

    /// Number of pruner builder cache hits.
    pub(crate) pruner_cache_hit: usize,
    /// Number of pruner builder cache misses.
    pub(crate) pruner_cache_miss: usize,
    /// Duration spent waiting for pruner to build file ranges.
    pub(crate) pruner_prune_cost: Duration,
    /// Number of files pruned by their manifest time range or primary key range.
    pub(crate) files_manifest_pruned: usize,
    /// How native postings decided the term filters of the files.
    pub(crate) term_files: TermFileMetrics,
}

/// How the native postings of a scan's files decided its term filters.
#[derive(Debug, Default, Clone, Copy)]
pub(crate) struct TermFileMetrics {
    /// Files whose postings proved the rows matching the term filters.
    pub(crate) files_proven: usize,
    /// Rows those files proved.
    pub(crate) rows_proven: usize,
    /// Files whose postings couldn't decide the term filters, so their rows
    /// are filtered by scanning their text. Files scanned without trying their
    /// postings are not counted.
    pub(crate) files_undecided: usize,
}

impl TermFileMetrics {
    pub(crate) fn record_proven(&mut self, rows: &RoaringBitmap) {
        self.files_proven += 1;
        self.rows_proven += rows.len() as usize;
    }

    pub(crate) fn merge_from(&mut self, other: &TermFileMetrics) {
        self.files_proven += other.files_proven;
        self.rows_proven += other.rows_proven;
        self.files_undecided += other.files_undecided;
    }

    /// Writes the non-zero counts as JSON fields.
    pub(crate) fn fmt_fields(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        for (name, value) in [
            ("term_files_proven", self.files_proven),
            ("term_rows_proven", self.rows_proven),
            ("term_files_undecided", self.files_undecided),
        ] {
            if value > 0 {
                write!(f, ", \"{name}\":{value}")?;
            }
        }
        Ok(())
    }
}

impl ReaderFilterMetrics {
    /// Adds `other` metrics to this metrics.
    pub(crate) fn merge_from(&mut self, other: &ReaderFilterMetrics) {
        self.rg_total += other.rg_total;
        self.rg_fulltext_filtered += other.rg_fulltext_filtered;
        self.rg_inverted_filtered += other.rg_inverted_filtered;
        self.rg_minmax_filtered += other.rg_minmax_filtered;
        self.rg_bloom_filtered += other.rg_bloom_filtered;

        self.rows_total += other.rows_total;
        self.rows_fulltext_filtered += other.rows_fulltext_filtered;
        self.rows_inverted_filtered += other.rows_inverted_filtered;
        self.rows_bloom_filtered += other.rows_bloom_filtered;
        self.rows_precise_filtered += other.rows_precise_filtered;

        self.fulltext_index_cache_hit += other.fulltext_index_cache_hit;
        self.fulltext_index_cache_miss += other.fulltext_index_cache_miss;
        self.inverted_index_cache_hit += other.inverted_index_cache_hit;
        self.inverted_index_cache_miss += other.inverted_index_cache_miss;
        self.bloom_filter_cache_hit += other.bloom_filter_cache_hit;
        self.bloom_filter_cache_miss += other.bloom_filter_cache_miss;
        self.minmax_cache_hit += other.minmax_cache_hit;
        self.minmax_cache_miss += other.minmax_cache_miss;

        self.pruner_cache_hit += other.pruner_cache_hit;
        self.pruner_cache_miss += other.pruner_cache_miss;
        self.pruner_prune_cost += other.pruner_prune_cost;
        self.files_manifest_pruned += other.files_manifest_pruned;
        self.term_files.merge_from(&other.term_files);

        // Merge optional applier metrics
        if let Some(other_metrics) = &other.inverted_index_apply_metrics {
            self.inverted_index_apply_metrics
                .get_or_insert_with(Default::default)
                .merge_from(other_metrics);
        }
        if let Some(other_metrics) = &other.bloom_filter_apply_metrics {
            self.bloom_filter_apply_metrics
                .get_or_insert_with(Default::default)
                .merge_from(other_metrics);
        }
        if let Some(other_metrics) = &other.fulltext_index_apply_metrics {
            self.fulltext_index_apply_metrics
                .get_or_insert_with(Default::default)
                .merge_from(other_metrics);
        }
    }

    fn update_index_metrics(&mut self, index_type: &str, row_group_count: usize, row_count: usize) {
        match index_type {
            INDEX_TYPE_FULLTEXT => {
                self.rg_fulltext_filtered += row_group_count;
                self.rows_fulltext_filtered += row_count;
            }
            INDEX_TYPE_INVERTED => {
                self.rg_inverted_filtered += row_group_count;
                self.rows_inverted_filtered += row_count;
            }
            INDEX_TYPE_BLOOM => {
                self.rg_bloom_filtered += row_group_count;
                self.rows_bloom_filtered += row_count;
            }
            _ => {}
        }
    }
}

/// Metrics for parquet metadata cache operations.
#[derive(Default, Clone, Copy)]
pub struct MetadataCacheMetrics {
    /// Number of memory cache hits for parquet metadata.
    pub mem_cache_hit: usize,
    /// Successful file-cache resolutions, including results shared with concurrent callers.
    pub file_cache_hit: usize,
    /// Number of cache misses for parquet metadata.
    pub cache_miss: usize,
    /// Duration to load parquet metadata.
    pub metadata_load_cost: Duration,
    /// Physical reads executed by this caller; shared waiters do not repeat them.
    pub num_reads: usize,
    /// Total bytes read from storage.
    pub bytes_read: u64,
}

impl std::fmt::Debug for MetadataCacheMetrics {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let Self {
            mem_cache_hit,
            file_cache_hit,
            cache_miss,
            metadata_load_cost,
            num_reads,
            bytes_read,
        } = self;

        if self.is_empty() {
            return write!(f, "{{}}");
        }
        write!(f, "{{")?;

        write!(f, "\"metadata_load_cost\":\"{:?}\"", metadata_load_cost)?;

        if *mem_cache_hit > 0 {
            write!(f, ", \"mem_cache_hit\":{}", mem_cache_hit)?;
        }
        if *file_cache_hit > 0 {
            write!(f, ", \"file_cache_hit\":{}", file_cache_hit)?;
        }
        if *cache_miss > 0 {
            write!(f, ", \"cache_miss\":{}", cache_miss)?;
        }
        if *num_reads > 0 {
            write!(f, ", \"num_reads\":{}", num_reads)?;
        }
        if *bytes_read > 0 {
            write!(f, ", \"bytes_read\":{}", bytes_read)?;
        }

        write!(f, "}}")
    }
}

impl MetadataCacheMetrics {
    /// Returns true if the metrics are empty (contain no meaningful data).
    pub(crate) fn is_empty(&self) -> bool {
        self.metadata_load_cost.is_zero()
    }

    /// Adds `other` metrics to this metrics.
    pub(crate) fn merge_from(&mut self, other: &MetadataCacheMetrics) {
        self.mem_cache_hit += other.mem_cache_hit;
        self.file_cache_hit += other.file_cache_hit;
        self.cache_miss += other.cache_miss;
        self.metadata_load_cost += other.metadata_load_cost;
        self.num_reads += other.num_reads;
        self.bytes_read += other.bytes_read;
    }
}

/// Parquet reader metrics.
#[derive(Debug, Default, Clone)]
pub struct ReaderMetrics {
    /// Filtered row groups and rows metrics.
    pub(crate) filter_metrics: ReaderFilterMetrics,
    /// Duration to build the parquet reader.
    pub(crate) build_cost: Duration,
    /// Duration to scan the reader.
    pub(crate) scan_cost: Duration,
    /// Number of record batches read.
    pub(crate) num_record_batches: usize,
    /// Number of batches decoded.
    pub(crate) num_batches: usize,
    /// Number of rows read.
    pub(crate) num_rows: usize,
    /// Metrics for parquet metadata cache.
    pub(crate) metadata_cache_metrics: MetadataCacheMetrics,
    /// Optional metrics for page/row group fetch operations.
    pub(crate) fetch_metrics: Option<Arc<ParquetFetchMetrics>>,
    /// Memory size of metadata loaded for building file ranges.
    pub(crate) metadata_mem_size: isize,
    /// Number of file range builders created.
    pub(crate) num_range_builders: isize,
}

impl ReaderMetrics {
    /// Adds `other` metrics to this metrics.
    pub(crate) fn merge_from(&mut self, other: &ReaderMetrics) {
        self.filter_metrics.merge_from(&other.filter_metrics);
        self.build_cost += other.build_cost;
        self.scan_cost += other.scan_cost;
        self.num_record_batches += other.num_record_batches;
        self.num_batches += other.num_batches;
        self.num_rows += other.num_rows;
        self.metadata_cache_metrics
            .merge_from(&other.metadata_cache_metrics);
        if let Some(other_fetch) = &other.fetch_metrics {
            if let Some(self_fetch) = &self.fetch_metrics {
                self_fetch.merge_from(other_fetch);
            } else {
                self.fetch_metrics = Some(other_fetch.clone());
            }
        }
        self.metadata_mem_size += other.metadata_mem_size;
        self.num_range_builders += other.num_range_builders;
    }

    /// Reports total rows.
    pub(crate) fn observe_rows(&self, read_type: &str) {
        READ_ROWS_TOTAL
            .with_label_values(&[read_type])
            .inc_by(self.num_rows as u64);
    }
}

/// Builder to build a parquet record batch stream for a row group.
pub(crate) struct RowGroupReaderBuilder {
    /// SST file to read.
    ///
    /// Holds the file handle to avoid the file purge it.
    file_handle: FileHandle,
    /// Path of the file.
    file_path: String,
    /// Metadata of the parquet file.
    parquet_meta: Arc<ParquetMetaData>,
    /// Immutable metadata size, computed once when the footer is decoded.
    parquet_metadata_size: usize,
    /// Arrow reader metadata for building async stream.
    arrow_metadata: ArrowReaderMetadata,
    /// Projected output schema aligned with `projection.projected_root_presence`.
    output_schema: SchemaRef,
    /// JSON2 columns that must be semantically rewritten into the projected target layout.
    json2_rewrite_targets: HashMap<String, Json2TargetLayout>,
    /// Object store as an Operator.
    object_store: ObjectStore,
    /// Projection mask.
    projection: ProjectionMaskPlan,
    /// Whether projected read columns include nested paths.
    has_nested_projection: bool,
    /// Cache.
    cache_strategy: CacheStrategy,
    /// Pre-built prefilter state. `None` if prefiltering is not applicable.
    prefilter_builder: Option<PrefilterContextBuilder>,
    time_topk: Option<TimeTopKRead>,
    /// Hint for rows in a decoded batch.
    batch_size: usize,
    /// Optional shared quota for projected row-group decoding.
    memory_tracker: Option<QueryMemoryTracker>,
    #[cfg(feature = "enterprise")]
    local_refill: Option<Arc<ParquetRefill>>,
    /// Remote-cache settings of the scan that opened this file.
    #[cfg(feature = "enterprise")]
    remote_read: Option<Arc<RemoteReadContext>>,
}

/// Context passed to [RowGroupReaderBuilder::build()] carrying all information
/// needed for prefiltering decisions.
pub(crate) struct RowGroupBuildContext<'a> {
    /// Index of the row group to read.
    pub(crate) row_group_idx: usize,
    /// Row selection for the row group. `None` means all rows.
    pub(crate) row_selection: Option<RowSelection>,
    /// Metrics for tracking fetch operations.
    pub(crate) fetch_metrics: Option<&'a ParquetFetchMetrics>,
    /// Bytes of the first read of the row group, read ahead of it.
    pub(crate) prefetched: Option<FirstFetch>,
}

impl RowGroupReaderBuilder {
    /// The reader schema only contains a dictionary when the stored field ID,
    /// path and physical string type match the requested leaf. In particular,
    /// a cast or a lookup in the JSON remainder must use the normal reader.
    fn dictionary_leaf(&self, path: &[String]) -> Option<usize> {
        let (name, segments) = path.split_first()?;
        let schema = self.arrow_metadata.schema();
        let root = schema.field_with_name(name).ok()?;
        let leaf = super::json_leaf::resolve_leaf_field(root, segments)?;
        if leaf.data_type() != &*datatypes::schema::STRING_DICTIONARY_TYPE {
            return None;
        }
        let schema = self.parquet_meta.file_metadata().schema_descr();
        let index = super::read_columns::find_leaf_index(schema, path)?;
        // A fallback decoder must request exactly the chunk we probe.
        (0..schema.num_columns())
            .filter(|&i| self.projection.mask.leaf_included(i))
            .eq([index])
            .then_some(index)
    }

    pub(crate) async fn dictionary_counts(
        &self,
        row_group: usize,
        path: &[String],
        metrics: Option<&ParquetFetchMetrics>,
        prefetched: &mut Option<FirstFetch>,
    ) -> Result<Option<store_api::region_engine::DictionaryCounts>> {
        if self.prefilter_builder.is_some()
            || self.time_topk.is_some()
            || !self.json2_rewrite_targets.is_empty()
        {
            return Ok(None);
        }
        let Some(index) = self.dictionary_leaf(path) else {
            return Ok(None);
        };
        let group = self.parquet_meta.row_group(row_group);
        self.range_fetcher(metrics)
            .dictionary_counts(group.column(index), group.num_rows(), prefetched)
            .await
    }

    fn range_fetcher(&self, fetch_metrics: Option<&ParquetFetchMetrics>) -> SstParquetRangeFetcher {
        let range_fetcher = SstParquetRangeFetcher::new(
            self.file_handle.file_id(),
            self.file_path.clone(),
            self.object_store.clone(),
            self.cache_strategy.clone(),
            fetch_metrics.cloned(),
        )
        .with_file_size(self.file_handle.meta_ref().file_size);
        #[cfg(feature = "enterprise")]
        let range_fetcher =
            range_fetcher.with_remote_read(self.remote_read_target(), self.local_refill.clone());
        range_fetcher.with_memory_tracker(self.memory_tracker.clone())
    }

    /// Path of the file to read.
    pub(crate) fn file_path(&self) -> &str {
        &self.file_path
    }

    /// Handle of the file to read.
    pub(crate) fn file_handle(&self) -> &FileHandle {
        &self.file_handle
    }

    pub(crate) fn parquet_metadata(&self) -> &Arc<ParquetMetaData> {
        &self.parquet_meta
    }

    pub(crate) fn parquet_metadata_size(&self) -> usize {
        self.parquet_metadata_size
    }

    pub(crate) fn cache_strategy(&self) -> &CacheStrategy {
        &self.cache_strategy
    }

    /// Returns the object a shared cache would hold for this file.
    ///
    /// The manifest entry supplies the physical owner, the path and the time
    /// bounds; the scan supplies the storage alias and window width.
    #[cfg(feature = "enterprise")]
    fn remote_read_target(&self) -> Option<RemoteReadTarget> {
        let cache = self.cache_strategy.remote_cache()?.clone();
        let context = self.remote_read.as_deref()?;
        let meta = self.file_handle.meta_ref();
        Some(RemoteReadTarget {
            cache,
            object: context.object_for(
                meta,
                self.file_path.clone(),
                meta.file_size,
                ObjectKind::Parquet,
            ),
        })
    }

    pub(crate) fn has_predicate_prefilter(&self) -> bool {
        self.prefilter_builder.is_some()
    }

    /// Builds a parquet record batch stream to read the row group at `row_group_idx`.
    ///
    /// If prefiltering is applicable (based on `build_ctx`), this performs a two-phase read:
    /// 1. Reads only the prefilter columns (e.g. PK column), applies filters to get a refined row selection
    /// 2. Reads the full projection with the refined row selection
    ///
    /// The prefilter pass is *best-effort pruning*, not the precise filter for the query.
    /// Predicates that cannot be lowered to prefilter columns (column not projected,
    /// expression not supported, etc.) are silently skipped. Correctness rests on the
    /// DataFusion `FilterExec` above this reader, which always re-applies the original
    /// predicate. With predicate prefiltering enabled, tag and timestamp predicates that
    /// flow through [`SimpleFilterEvaluator`] are enforced precisely in this pass. See
    /// [`build_reader_filter_plan`] for the bucketing rules and disabled mode.
    ///
    /// When the prefilter result selects no rows, the second read still issues but
    /// parquet-rs short-circuits before any column-chunk IO: the row-group state machine
    /// jumps to `Finished` once it sees `num_rows_selected() == 0`, so no fast path is
    /// added here.
    pub(crate) async fn build(
        &self,
        mut build_ctx: RowGroupBuildContext<'_>,
    ) -> Result<ProjectedRecordBatchStream> {
        let mut selectors = None;
        if let Some(topk) = &self.time_topk
            && let Some((selection, reservation)) = self.select_time_topk(topk, &build_ctx).await?
        {
            build_ctx.row_selection = Some(selection);
            selectors = reservation;
        }
        let prefilter_ctx = self
            .prefilter_builder
            .as_ref()
            .map(|b| b.build(build_ctx.row_group_idx));

        let Some(mut prefilter_ctx) = prefilter_ctx else {
            // No prefilter applicable, build stream with full projection.
            let stream = self
                .build_with_projection(
                    build_ctx.row_group_idx,
                    build_ctx.row_selection,
                    self.projection.mask.clone(),
                    build_ctx.fetch_metrics,
                    build_ctx.prefetched,
                )
                .await?;
            return Ok(hold(self.make_projected_stream(stream)?, selectors));
        };

        let prefilter_start = Instant::now();
        let prefilter_result = execute_prefilter(&mut prefilter_ctx, self, &build_ctx).await?;
        if let Some(metrics) = build_ctx.fetch_metrics {
            let mut data = metrics.data.lock().unwrap();
            data.prefilter_cost += prefilter_start.elapsed();
            data.prefilter_filtered_rows += prefilter_result.filtered_rows;
        }

        let refined_selection = Some(prefilter_result.refined_selection);

        let stream = self
            .build_with_projection(
                build_ctx.row_group_idx,
                refined_selection,
                self.projection.mask.clone(),
                build_ctx.fetch_metrics,
                // Read ahead for the full projection when the prefilter read no column.
                build_ctx.prefetched,
            )
            .await?;
        Ok(hold(self.make_projected_stream(stream)?, selectors))
    }

    fn make_projected_stream(
        &self,
        stream: ProjectedRecordBatchStream,
    ) -> Result<ProjectedRecordBatchStream> {
        if !self.has_nested_projection && self.json2_rewrite_targets.is_empty() {
            return Ok(stream);
        }

        let mode = if self.json2_rewrite_targets.is_empty() {
            AlignMode::AlignToSchema
        } else {
            AlignMode::Rewrite {
                columns: self.json2_rewrite_targets.clone(),
            }
        };

        Ok(JsonSchemaAligner::new(
            stream,
            self.projection.projected_root_presence.clone(),
            self.output_schema.clone(),
            mode,
        )?
        .boxed())
    }

    /// Prepares a read of the ranges the first read of `row_group_idx` fetches: the
    /// prefilter columns if a prefilter applies, the projection otherwise. `None` if
    /// that read needs no data, may read other columns because a prefilter result is
    /// cached, would hold more than `max_len` bytes, or finds the read-ahead memory share
    /// used up.
    pub(crate) fn read_ahead_request(
        &self,
        row_group_idx: usize,
        mut row_selection: Option<RowSelection>,
        max_len: u64,
    ) -> Option<PrefetchedRanges> {
        // Reading ahead would fetch the rows the Top-K selection drops, unless
        // the selection holds no more than the `fetch` rows it keeps.
        if let Some(topk) = &self.time_topk {
            let selected = row_selection.as_ref().map_or(
                self.parquet_meta.row_group(row_group_idx).num_rows() as usize,
                RowSelection::row_count,
            );
            if selected > topk.selection.fetch {
                return None;
            }
        }
        let projection = match &self.prefilter_builder {
            Some(builder) => {
                let prefilter_ctx = builder.build(row_group_idx);
                if has_cached_prefilter_result(
                    &prefilter_ctx,
                    self,
                    row_group_idx,
                    row_selection.as_ref(),
                ) {
                    return None;
                }
                match prefilter_read_projection(
                    &prefilter_ctx,
                    self.parquet_meta.file_metadata().schema_descr(),
                ) {
                    Some(projection) => projection,
                    None => {
                        // The projection pass then reads with the prefilter's selection.
                        let row_count =
                            self.parquet_meta.row_group(row_group_idx).num_rows() as usize;
                        row_selection = Some(identity_row_selection(&row_selection, row_count));
                        self.projection.mask.clone()
                    }
                }
            }
            None => self.projection.mask.clone(),
        };
        let ranges = first_fetch_ranges(
            self.arrow_metadata.clone(),
            row_group_idx,
            row_selection,
            projection,
        )?;
        let page_size = self
            .cache_strategy
            .sst_page_cache()
            .map(|cache| cache.page_size());
        let charge = PrefetchedRanges::charge_of(&ranges, page_size);
        #[cfg(feature = "enterprise")]
        let remote = self.remote_read_target();
        // A partial hit can split an otherwise merged read into separately pooled buffers.
        #[cfg(feature = "enterprise")]
        let charge = if remote.is_some() && page_size.is_none() {
            charge.max(
                ranges
                    .iter()
                    .map(|r| row_group::align_to_pooled_buf_size(r.end - r.start))
                    .sum(),
            )
        } else {
            charge
        };
        if charge > max_len {
            return None;
        }
        // Reading ahead takes memory only from the share set aside for optional work.
        let reservation = match &self.memory_tracker {
            Some(tracker) => Some(tracker.try_reserve_optional(usize::try_from(charge).ok()?)?),
            None => None,
        };
        let fetcher = SstParquetRangeFetcher::new(
            self.file_handle.file_id(),
            self.file_path.clone(),
            self.object_store.clone(),
            self.cache_strategy.clone(),
            None,
        )
        .with_file_size(self.file_handle.meta_ref().file_size);
        #[cfg(feature = "enterprise")]
        let fetcher = fetcher.with_remote_read(remote, self.local_refill.clone());
        Some(PrefetchedRanges::new(fetcher, ranges, charge, reservation))
    }

    /// Narrows the selection of a row group to the proven rows a sort over
    /// the time index can keep. A proven row strictly worse than the
    /// `fetch`-th best proven row of the selection is beaten by `fetch` rows
    /// that satisfy every filter, so it can't be among the first `fetch`.
    /// Ties are kept for the other sort keys. A row group with at most
    /// `fetch` proven rows reads just them, as pruning may keep more. Returns
    /// `None` to keep the selection, or the narrowed selection with the
    /// memory its selectors hold.
    async fn select_time_topk(
        &self,
        topk: &TimeTopKRead,
        build_ctx: &RowGroupBuildContext<'_>,
    ) -> Result<Option<(RowSelection, Option<QueryMemoryReservation>)>> {
        let selection = &topk.selection;
        let row_group_idx = build_ctx.row_group_idx;
        let start: u64 = (0..row_group_idx)
            .map(|index| self.parquet_meta.row_group(index).num_rows() as u64)
            .sum();
        let len = self.parquet_meta.row_group(row_group_idx).num_rows() as u64;
        // The bitmap holds offsets below 2^32 only.
        if len == 0 || start + len > u64::from(u32::MAX) + 1 {
            return Ok(None);
        }
        let proven = selection
            .rows
            .range_cardinality(start as u32..=(start + len - 1) as u32)
            as usize;
        // Per proven row of the row group, the scratch space holds its offset,
        // time and sorted time, and the selection holds a skip and a select
        // for a fragmented selection, plus a trailing skip, in a buffer
        // `from_consecutive_ranges` can grow to twice that. The selection
        // outlives this call, so its share stays reserved until the reader
        // drops it. The Top-K only saves reads, so without the memory the row
        // group is read in full.
        let reserve = |bytes| match &self.memory_tracker {
            Some(tracker) => tracker.try_reserve_optional(bytes).map(Some),
            None => Some(None),
        };
        let Some(selectors) = reserve((4 * proven + 2) * size_of::<RowSelector>()) else {
            return Ok(None);
        };
        let Some(_scratch) = reserve(proven * (size_of::<usize>() + 2 * size_of::<i64>())) else {
            return Ok(None);
        };
        let offsets = selected_proven_offsets(
            build_ctx.row_selection.as_ref(),
            &selection.rows,
            start,
            len as usize,
            proven,
        );
        let count = offsets.len();
        let select = |offsets: &mut dyn Iterator<Item = usize>| {
            let mut offsets = offsets.peekable();
            let ranges = std::iter::from_fn(|| {
                let start = offsets.next()?;
                let mut end = start + 1;
                while offsets.next_if_eq(&end).is_some() {
                    end += 1;
                }
                Some(start..end)
            });
            RowSelection::from_consecutive_ranges(ranges, len as usize)
        };
        let candidates = select(&mut offsets.iter().copied());
        if count <= selection.fetch {
            return Ok(Some((candidates, selectors)));
        }
        let mask = ProjectionMask::roots(
            self.parquet_meta.file_metadata().schema_descr(),
            [topk.time_index],
        );
        let mut stream = self
            .build_with_projection(
                row_group_idx,
                Some(candidates),
                mask,
                build_ctx.fetch_metrics,
                None,
            )
            .await?;
        let mut times = Vec::with_capacity(count);
        while let Some(batch) = stream.next().await {
            let batch = batch?;
            let column = cast(batch.column(0), &ArrowDataType::Int64).context(ComputeArrowSnafu)?;
            ensure!(
                column.null_count() == 0,
                UnexpectedSnafu {
                    reason: format!("Null time index in {}", self.file_path),
                }
            );
            times.extend_from_slice(column.as_primitive::<Int64Type>().values());
        }
        // Frees the candidate selection before the kept one is built.
        drop(stream);
        ensure!(
            times.len() == count,
            UnexpectedSnafu {
                reason: format!(
                    "Read {} time index values of {count} selected rows in {}",
                    times.len(),
                    self.file_path
                ),
            }
        );
        let mut order = times.clone();
        let threshold = if selection.descending {
            *order
                .select_nth_unstable_by(selection.fetch - 1, |a, b| b.cmp(a))
                .1
        } else {
            *order.select_nth_unstable(selection.fetch - 1).1
        };
        let kept = select(
            &mut offsets
                .iter()
                .zip(&times)
                .filter(|(_, time)| {
                    if selection.descending {
                        **time >= threshold
                    } else {
                        **time <= threshold
                    }
                })
                .map(|(offset, _)| *offset),
        );
        if let Some(metrics) = build_ctx.fetch_metrics {
            metrics.data.lock().unwrap().time_topk_filtered_rows += count - kept.row_count();
        }
        Ok(Some((kept, selectors)))
    }

    /// Builds a parquet record batch stream with a custom projection mask.
    pub(crate) async fn build_with_projection(
        &self,
        row_group_idx: usize,
        row_selection: Option<RowSelection>,
        projection: ProjectionMask,
        fetch_metrics: Option<&ParquetFetchMetrics>,
        prefetched: Option<FirstFetch>,
    ) -> Result<ProjectedRecordBatchStream> {
        let range_fetcher = self
            .range_fetcher(fetch_metrics)
            .with_prefetched(prefetched);
        build_sst_parquet_record_batch_stream(
            self.arrow_metadata.clone(),
            row_group_idx,
            row_selection,
            projection,
            range_fetcher,
            self.file_path.clone(),
            self.batch_size,
        )
    }
}

#[derive(Clone)]
/// The filter to evaluate or the prune result of the default value.
pub(crate) enum MaybeFilter {
    /// The filter to evaluate.
    Filter(SimpleFilterEvaluator),
    /// The filter matches the default value.
    Matched,
    /// The filter is pruned.
    Pruned,
}

impl MaybeFilter {
    /// Returns the inner filter when it is available.
    pub(crate) fn as_filter(&self) -> Option<&SimpleFilterEvaluator> {
        match self {
            MaybeFilter::Filter(filter) => Some(filter),
            MaybeFilter::Matched | MaybeFilter::Pruned => None,
        }
    }
}

#[derive(Clone)]
/// Context to evaluate the column filter for a parquet file.
pub(crate) struct SimpleFilterContext {
    /// Filter to evaluate.
    filter: MaybeFilter,
    /// Cache identity of the original logical expression, when needed.
    cache_expr: Option<Arc<Expr>>,
    /// Id of the column to evaluate.
    column_id: ColumnId,
    /// Semantic type of the column.
    semantic_type: SemanticType,
    /// File-local JSON2 leaf binding this filter reads, if rewritten.
    leaf: Option<JsonFilterBinding>,
}

impl SimpleFilterContext {
    /// Creates a context for the `expr`.
    ///
    /// Returns None if the column to filter doesn't exist in the SST metadata or the
    /// expected metadata.
    pub(crate) fn new_opt(
        sst_meta: &RegionMetadataRef,
        expected_meta: Option<&RegionMetadata>,
        expr: &Expr,
    ) -> Option<Self> {
        Self::new_opt_with_bindings(sst_meta, expected_meta, expr, None)
    }

    /// Creates a context for the `expr`, resolving bound JSON2 leaf columns.
    pub(crate) fn new_opt_with_bindings(
        sst_meta: &RegionMetadataRef,
        expected_meta: Option<&RegionMetadata>,
        expr: &Expr,
        bindings: Option<&JsonLeafBindings>,
    ) -> Option<Self> {
        let filter = SimpleFilterEvaluator::try_new_with_column_type(expr, &|name| {
            if let Some(binding) = bindings.and_then(|bindings| bindings.by_name(name)) {
                Some(binding.leaf_type().clone())
            } else {
                expected_meta
                    .unwrap_or(sst_meta)
                    .column_by_name(name)
                    .map(|column| column.column_schema.data_type.as_arrow_type())
            }
        })?;
        if let Some(binding) = bindings.and_then(|bindings| bindings.by_name(filter.column_name()))
        {
            if !binding.validate_root(sst_meta, expected_meta) {
                return None;
            }
            return Some(Self {
                filter: MaybeFilter::Filter(filter),
                cache_expr: None,
                column_id: binding.root_column_id(),
                semantic_type: SemanticType::Field,
                leaf: Some(binding.clone()),
            });
        }
        let (column_metadata, maybe_filter) = match expected_meta {
            Some(meta) => {
                // Gets the column metadata from the expected metadata.
                let column = meta.column_by_name(filter.column_name())?;
                // Checks if the column is present in the SST metadata. We still uses the
                // column from the expected metadata.
                match sst_meta.column_by_id(column.column_id) {
                    Some(sst_column) => {
                        debug_assert_eq!(column.semantic_type, sst_column.semantic_type);
                        let maybe_filter = if sst_column.column_schema.data_type
                            == column.column_schema.data_type
                        {
                            MaybeFilter::Filter(filter)
                        } else {
                            // Schema evolution (altered field columns, or a
                            // widened time index unit) can make columns with
                            // the same id have different types across SSTs;
                            // evaluating the original filter may raise an
                            // invalid cross-type comparison.
                            //
                            // Only the time index (SemanticType::Timestamp) is
                            // safe to evaluate against the file's raw unit: it
                            // is pushed down as Exact and is restricted to
                            // widening. Field predicates are Inexact and are
                            // re-applied after FlatCompatBatch::compat, which
                            // converts invalid/overflowing values to NULL;
                            // evaluating them against raw SST values here
                            // would drop rows the upper filter cannot recover.
                            if column.semantic_type != SemanticType::Timestamp {
                                return None;
                            }
                            match filter.cast_timestamp_unit(&sst_column.column_schema.data_type) {
                                Some(TimestampUnitCast::Filter(filter)) => {
                                    MaybeFilter::Filter(filter)
                                }
                                Some(TimestampUnitCast::Pruned) => MaybeFilter::Pruned,
                                Some(TimestampUnitCast::Matched) => MaybeFilter::Matched,
                                None => return None,
                            }
                        };
                        (column, maybe_filter)
                    }
                    None => {
                        // If the column is not present in the SST metadata, we evaluate the filter
                        // against the default value of the column.
                        // If we can't evaluate the filter, we return None.
                        if pruned_by_default(&filter, column)? {
                            (column, MaybeFilter::Pruned)
                        } else {
                            (column, MaybeFilter::Matched)
                        }
                    }
                }
            }
            None => {
                let column = sst_meta.column_by_name(filter.column_name())?;
                (column, MaybeFilter::Filter(filter))
            }
        };

        Some(Self {
            filter: maybe_filter,
            cache_expr: None,
            column_id: column_metadata.column_id,
            semantic_type: column_metadata.semantic_type,
            leaf: None,
        })
    }

    /// Returns the JSON2 leaf binding this filter reads, if rewritten.
    pub(crate) fn leaf_binding(&self) -> Option<&JsonFilterBinding> {
        self.leaf.as_ref()
    }

    /// Returns the filter to evaluate.
    pub(crate) fn filter(&self) -> &MaybeFilter {
        &self.filter
    }

    pub(crate) fn set_cache_expr(&mut self, expr: &Expr) {
        self.cache_expr = Some(Arc::new(expr.clone()));
    }

    pub(crate) fn cache_expr(&self) -> Option<&Arc<Expr>> {
        self.cache_expr.as_ref()
    }

    /// Returns the column id.
    pub(crate) fn column_id(&self) -> ColumnId {
        self.column_id
    }

    /// Returns the semantic type of the column.
    pub(crate) fn semantic_type(&self) -> SemanticType {
        self.semantic_type
    }
}

/// Context to evaluate a physical expression for a parquet file.
#[derive(Clone)]
pub(crate) struct PhysicalFilterContext {
    /// Filter to evaluate.
    ///
    /// `None` for a producer-owned dynamic filter, whose expression changes while the
    /// scan runs and is therefore captured per prefilter pass.
    filter: Option<Arc<dyn PhysicalExpr>>,
    /// Producer-owned dynamic filter to snapshot for each prefilter pass.
    dynamic: Option<Arc<DynamicFilterPhysicalExpr>>,
    /// Cache identity of the original logical expression, when needed.
    cache_expr: Option<Arc<Expr>>,
    /// Id of the column to evaluate.
    column_id: ColumnId,
    /// Name of the column to evaluate.
    column_name: String,
    /// Semantic type of the column.
    semantic_type: SemanticType,
    /// Schema containing only the referenced column.
    schema: SchemaRef,
    /// Whether the filter is immutable across queries.
    immutable: bool,
    /// File-local JSON2 leaf binding this filter reads, if rewritten.
    leaf: Option<JsonFilterBinding>,
}

/// A stable snapshot of the expression a producer published for a dynamic filter.
///
/// The expression is rebound to the single-column prefilter schema and is only
/// trustworthy while the producer stays at `generation`. See
/// [`PhysicalFilterContext::capture_dynamic_snapshot`] for the producer contract this
/// snapshot depends on.
#[derive(Clone)]
pub(crate) struct DynamicFilterSnapshot {
    /// Captured expression, rebound to the prefilter schema.
    pub(crate) expr: Arc<dyn PhysicalExpr>,
    /// Producer generation the expression was captured at.
    generation: u64,
}

impl PhysicalFilterContext {
    /// Creates a context for the `expr`.
    ///
    /// Returns None if the expression doesn't reference exactly one column or the
    /// column to filter doesn't exist in the SST metadata or the expected metadata.
    #[cfg(test)]
    pub(crate) fn new_opt(
        sst_meta: &RegionMetadataRef,
        expected_meta: Option<&RegionMetadata>,
        read_format: &FlatReadFormat,
        expr: &Expr,
    ) -> Option<Self> {
        Self::new_opt_with_bindings(sst_meta, expected_meta, read_format, expr, None)
    }

    /// Creates a context for the `expr`, resolving bound JSON2 leaf columns.
    pub(crate) fn new_opt_with_bindings(
        sst_meta: &RegionMetadataRef,
        expected_meta: Option<&RegionMetadata>,
        read_format: &FlatReadFormat,
        expr: &Expr,
        bindings: Option<&JsonLeafBindings>,
    ) -> Option<Self> {
        if !Self::is_prefilter_candidate(expr) {
            return None;
        }
        let column_name = Self::single_column_name(expr)?;
        if let Some(binding) = bindings.and_then(|bindings| bindings.by_name(&column_name)) {
            if !binding.validate_root(sst_meta, expected_meta) {
                return None;
            }
            let field = Arc::new(Field::new(&column_name, binding.leaf_type().clone(), true));
            let schema = Arc::new(ArrowSchema::new(vec![field]));
            let physical_expr = Predicate::to_physical_expr(expr, &schema)
                .inspect_err(|e| {
                    error!(e; "Unable to build physical filter for {expr}, schema: {schema:?}");
                })
                .ok()?;
            let immutable = expr_is_immutable(expr);
            return Some(Self {
                filter: Some(physical_expr),
                dynamic: None,
                cache_expr: None,
                column_id: binding.root_column_id(),
                column_name,
                semantic_type: SemanticType::Field,
                schema,
                immutable,
                leaf: Some(binding.clone()),
            });
        }
        let column_metadata = Self::validated_column(sst_meta, expected_meta, &column_name)?;

        // The column must be present in the projected arrow schema for the
        // prefilter to be able to read it.
        let (_, field) = read_format.arrow_schema().column_with_name(&column_name)?;
        let field = field.clone();
        let schema = Arc::new(ArrowSchema::new(vec![field]));
        let physical_expr = Predicate::to_physical_expr(expr, &schema)
            .inspect_err(|e| {
                error!(e; "Unable to build physical filter for {expr}, schema: {schema:?}");
            })
            .ok()?;
        let immutable = expr_is_immutable(expr);

        Some(Self {
            filter: Some(physical_expr),
            dynamic: None,
            cache_expr: None,
            column_id: column_metadata.column_id,
            column_name,
            semantic_type: column_metadata.semantic_type,
            schema,
            immutable,
            leaf: None,
        })
    }

    /// Returns the JSON2 leaf binding this filter reads, if rewritten.
    pub(crate) fn leaf_binding(&self) -> Option<&JsonFilterBinding> {
        self.leaf.as_ref()
    }

    /// Creates a context for a producer-owned dynamic filter.
    ///
    /// Unlike [`Self::new_opt_with_bindings`], the expression is built by the producer (for example a
    /// single-key `HashJoin`) against its own input schema, so this constructor admits only
    /// filters whose declared dependencies are the filter column itself, and rebinds that
    /// column to the single-column prefilter schema. It does not restrict the shape of the
    /// published expression: the whole expression is evaluated as-is.
    ///
    /// Returns `None` when the dependencies are not exactly the filter column, or when
    /// the SST and the expected metadata disagree on the column's identity or type. The
    /// prefilter then keeps every row.
    pub(crate) fn new_dynamic(
        sst_meta: &RegionMetadataRef,
        expected_meta: Option<&RegionMetadata>,
        read_format: &FlatReadFormat,
        handle: &Arc<DynamicFilterPhysicalExpr>,
    ) -> Option<Self> {
        // The columns a dynamic filter may reference are fixed when it is created, so
        // they decide admission before any expression is published.
        let column_name = Self::single_dynamic_column(handle)?;
        let column_metadata = Self::validated_column(sst_meta, expected_meta, &column_name)?;
        let (_, field) = read_format.arrow_schema().column_with_name(&column_name)?;
        // The prefilter batch must carry the type the producer built its expression
        // against. A changed type (an altered column, or a tag column that the flat
        // format dictionary-encodes) would fail the comparison or silently compare
        // across types.
        if *field.data_type() != column_metadata.column_schema.data_type.as_arrow_type() {
            return None;
        }
        let schema = Arc::new(ArrowSchema::new(vec![field.clone()]));

        Some(Self {
            filter: None,
            dynamic: Some(Arc::clone(handle)),
            cache_expr: None,
            column_id: column_metadata.column_id,
            column_name,
            semantic_type: column_metadata.semantic_type,
            schema,
            // The producer republishes the expression while the scan runs.
            immutable: false,
            leaf: None,
        })
    }

    /// Captures the current expression of a producer-owned dynamic filter.
    ///
    /// Returns `None` for a static filter, and whenever no trustworthy snapshot exists:
    /// the producer updated the filter while the snapshot was taken (the generation read
    /// before and after [`DynamicFilterPhysicalExpr::current`] differs), or the published
    /// expression cannot be rebound to the single-column prefilter schema, which includes
    /// every reference outside this filter's column. Callers must keep every row then.
    ///
    /// # Producer contract
    ///
    /// The snapshot is evaluated as-is for a whole row-group prefilter pass, so the
    /// published expression has to be usable on its own:
    ///
    /// * **A publication is a stable snapshot.** It is a value the producer hands over,
    ///   not a view of state the producer keeps mutating: one expression is captured per
    ///   pass and evaluated against every batch of that pass.
    /// * **A publication is a necessary condition for the same execution.** The prefilter
    ///   only ever drops rows its snapshot rejects, so a publication that accepts every
    ///   row the enclosing join or limit keeps can never change the query result, however
    ///   loose it is. A publication must therefore never reject a row the execution's own
    ///   semantics keeps.
    /// * **Only this handle's generation is observed.** A
    ///   [`DynamicFilterPhysicalExpr`] nested inside the published expression that
    ///   republishes on its own is invisible to
    ///   [`Self::dynamic_snapshot_is_current`]; such an expression is not promised to be
    ///   snapshotted at all.
    ///
    /// The supported producers publish completed, self-contained state: a `HashJoin`
    /// publishes its immutable, completed build-side map (the build side does not change
    /// once the filter is published), and `TopK` publishes its monotone (only ever
    /// tightening) threshold as a fresh comparison expression. Arbitrary independently
    /// mutable nested expressions are not promised: the snapshot is then either rejected
    /// here and the pass keeps every row, or the producer's own generation keeps it
    /// honest. The live filter above the scan stays authoritative either way.
    pub(crate) fn capture_dynamic_snapshot(&self) -> Option<DynamicFilterSnapshot> {
        let handle = self.dynamic.as_ref()?;
        let generation = handle.snapshot_generation();
        let expr = handle.current().ok()?;
        if handle.snapshot_generation() != generation {
            return None;
        }
        let expr = reassign_expr_columns(expr, &self.schema).ok()?;

        Some(DynamicFilterSnapshot { expr, generation })
    }

    /// Returns true when the producer has not published a newer expression since
    /// `snapshot` was captured.
    pub(crate) fn dynamic_snapshot_is_current(&self, snapshot: &DynamicFilterSnapshot) -> bool {
        self.dynamic
            .as_ref()
            .is_some_and(|handle| handle.snapshot_generation() == snapshot.generation)
    }

    /// Returns true for a producer-owned dynamic filter.
    pub(crate) fn is_dynamic(&self) -> bool {
        self.dynamic.is_some()
    }

    /// Resolves the column a filter reads after checking that the SST and the expected
    /// metadata agree on its identity (id and name) and type.
    fn validated_column<'a>(
        sst_meta: &'a RegionMetadataRef,
        expected_meta: Option<&'a RegionMetadata>,
        column_name: &str,
    ) -> Option<&'a ColumnMetadata> {
        match expected_meta {
            Some(meta) => {
                // Gets the column metadata from the expected metadata.
                let column = meta.column_by_name(column_name)?;
                // Checks if the column is present in the SST metadata. We still uses the
                // column from the expected metadata.
                let sst_column = sst_meta.column_by_id(column.column_id)?;
                debug_assert_eq!(column.semantic_type, sst_column.semantic_type);
                // Physical exprs reference the column by the expected name; a renamed
                // column keeps its old name in the SST.
                if sst_column.column_schema.name != column_name {
                    return None;
                }
                // Schema evolution (an altered field column, or a widened time index
                // unit) can make columns with the same id have different types across
                // SSTs; evaluating the expression against the file's column would raise
                // a cross-type comparison error. Drop the prefilter; the query layer
                // re-applies the predicate above the scan.
                if sst_column.column_schema.data_type != column.column_schema.data_type {
                    return None;
                }
                Some(column)
            }
            None => sst_meta.column_by_name(column_name),
        }
    }

    /// Returns the single column all declared dependencies of a dynamic filter read.
    ///
    /// A multi-key producer publishes one filter over several key columns; such a filter
    /// cannot be evaluated on a single-column prefilter batch, so it is rejected.
    fn single_dynamic_column(handle: &DynamicFilterPhysicalExpr) -> Option<String> {
        let mut column_name = None;
        for child in handle.children() {
            for column in collect_columns(child) {
                match &column_name {
                    Some(name) if *name != column.name() => return None,
                    Some(_) => {}
                    None => column_name = Some(column.name().to_string()),
                }
            }
        }

        column_name
    }

    /// Returns true if the expression is a variant we want to evaluate as a
    /// physical prefilter. Binary exprs are intentionally excluded because
    /// [`SimpleFilterEvaluator`] already handles them.
    // TODO(yingwen): extend more expressions if necessary. For example, allow some cheap scalar functions (e.g. `lower`, `length`, date truncations)
    fn is_prefilter_candidate(expr: &Expr) -> bool {
        if !matches!(
            expr,
            Expr::InList(_) | Expr::IsNull(_) | Expr::IsNotNull(_) | Expr::Between(_)
        ) {
            return false;
        }

        // If any functions are found in the expr, it will be not considered as worthy enough to
        // be evaluated in the prefilter. At last, prefilter reads the Parquet files one more time.
        !expr
            .exists(|e| Ok(matches!(e, Expr::ScalarFunction(_))))
            .unwrap_or(false)
    }

    fn single_column_name(expr: &Expr) -> Option<String> {
        let mut columns = HashSet::new();
        if expr_to_columns(expr, &mut columns).is_err() {
            return None;
        }
        if columns.len() != 1 {
            return None;
        }
        columns.iter().next().map(|column| column.name.clone())
    }

    /// Returns the filter to evaluate.
    ///
    /// `None` for a producer-owned dynamic filter: its expression changes while the scan
    /// runs, so callers capture a snapshot with [`Self::capture_dynamic_snapshot`]
    /// instead of evaluating this field.
    pub(crate) fn filter(&self) -> Option<&Arc<dyn PhysicalExpr>> {
        self.filter.as_ref()
    }

    pub(crate) fn set_cache_expr(&mut self, expr: &Expr) {
        self.cache_expr = Some(Arc::new(expr.clone()));
    }

    pub(crate) fn cache_expr(&self) -> Option<&Arc<Expr>> {
        self.cache_expr.as_ref()
    }

    /// Returns the column id.
    pub(crate) fn column_id(&self) -> ColumnId {
        self.column_id
    }

    /// Returns the column name.
    pub(crate) fn column_name(&self) -> &str {
        &self.column_name
    }

    /// Returns the semantic type of the column.
    pub(crate) fn semantic_type(&self) -> SemanticType {
        self.semantic_type
    }

    /// Returns the schema containing only the referenced column.
    pub(crate) fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    /// Returns true if the original logical expression is immutable across queries.
    pub(crate) fn is_immutable(&self) -> bool {
        self.immutable
    }
}

fn scalar_has_timestamp_timezone(value: &ScalarValue) -> bool {
    match value {
        ScalarValue::TimestampSecond(_, Some(_))
        | ScalarValue::TimestampMillisecond(_, Some(_))
        | ScalarValue::TimestampMicrosecond(_, Some(_))
        | ScalarValue::TimestampNanosecond(_, Some(_)) => true,
        ScalarValue::Dictionary(_, value) | ScalarValue::RunEndEncoded(_, _, value) => {
            scalar_has_timestamp_timezone(value)
        }
        ScalarValue::Union(Some((_, value)), _, _) => scalar_has_timestamp_timezone(value),
        _ => false,
    }
}

/// Returns true if any literal of `expr` carries a timestamp timezone.
///
/// Scalar equality ignores timestamp timezones, so results cached by expression can be
/// wrong for predicates whose value depends on one, e.g. a zoned timestamp cast to a
/// date. Expressions that cannot be traversed are treated as if they carry one.
pub(crate) fn expr_has_timestamp_timezone_literal(expr: &Expr) -> bool {
    expr.exists(|expr| {
        Ok(matches!(
            expr,
            Expr::Literal(value, _) if scalar_has_timestamp_timezone(value)
        ))
    })
    .unwrap_or(true)
}

fn expr_is_immutable(expr: &Expr) -> bool {
    let mut is_immutable = true;
    let _ = expr.apply(|expr| match expr {
        Expr::ScalarFunction(function)
            if function.func.signature().volatility != Volatility::Immutable =>
        {
            is_immutable = false;
            Ok(TreeNodeRecursion::Stop)
        }
        Expr::ScalarVariable(_, _) => {
            is_immutable = false;
            Ok(TreeNodeRecursion::Stop)
        }
        _ => Ok(TreeNodeRecursion::Continue),
    });
    is_immutable
}

/// Prune a column by its default value.
/// Returns false if we can't create the default value or evaluate the filter.
fn pruned_by_default(filter: &SimpleFilterEvaluator, column: &ColumnMetadata) -> Option<bool> {
    let value = column.column_schema.create_default().ok().flatten()?;
    let scalar_value = value
        .try_to_scalar_value(&column.column_schema.data_type)
        .ok()?;
    let matches = filter.evaluate_scalar(&scalar_value).ok()?;
    Some(!matches)
}

/// Parquet batch reader to read our SST format.
pub struct ParquetReader {
    /// File range context.
    context: FileRangeContextRef,
    /// Row group selection to read.
    selection: RowGroupSelection,
    /// Reader of current row group.
    reader: Option<FlatPruneReader>,
    /// Metrics for tracking row group fetch operations.
    fetch_metrics: ParquetFetchMetrics,
}

impl ParquetReader {
    #[tracing::instrument(
        skip_all,
        fields(
            region_id = %self.context.reader_builder().file_handle.region_id(),
            file_id = %self.context.reader_builder().file_handle.file_id()
        )
    )]
    pub async fn next_record_batch(&mut self) -> Result<Option<RecordBatch>> {
        loop {
            if let Some(reader) = &mut self.reader {
                if let Some(batch) = reader.next_batch().await? {
                    return Ok(Some(batch));
                }
                self.reader = None;
                continue;
            }

            let Some((row_group_idx, row_selection)) = self.selection.pop_first() else {
                return Ok(None);
            };

            let skip_fields = self.context.pre_filter_mode().skip_fields();
            let parquet_reader = self
                .context
                .reader_builder()
                .build(self.context.build_context(
                    row_group_idx,
                    Some(row_selection),
                    Some(&self.fetch_metrics),
                    None,
                ))
                .await?;
            self.reader = Some(FlatPruneReader::new_with_row_group_reader(
                self.context.clone(),
                FlatRowGroupReader::new(self.context.clone(), parquet_reader),
                skip_fields,
            ));
        }
    }
    /// Creates a new reader.
    #[tracing::instrument(
        skip_all,
        fields(
            region_id = %context.reader_builder().file_handle.region_id(),
            file_id = %context.reader_builder().file_handle.file_id()
        )
    )]
    pub(crate) async fn new(
        context: FileRangeContextRef,
        mut selection: RowGroupSelection,
    ) -> Result<Self> {
        let fetch_metrics = ParquetFetchMetrics::default();
        let reader = if let Some((row_group_idx, row_selection)) = selection.pop_first() {
            let skip_fields = context.pre_filter_mode().skip_fields();
            let parquet_reader = context
                .reader_builder()
                .build(context.build_context(
                    row_group_idx,
                    Some(row_selection),
                    Some(&fetch_metrics),
                    None,
                ))
                .await?;
            Some(FlatPruneReader::new_with_row_group_reader(
                context.clone(),
                FlatRowGroupReader::new(context.clone(), parquet_reader),
                skip_fields,
            ))
        } else {
            None
        };

        Ok(ParquetReader {
            context,
            selection,
            reader,
            fetch_metrics,
        })
    }

    /// Physical type of a materialized JSON leaf in this SST, before query projection.
    pub(crate) fn json_path_type(
        &self,
        col_id: ColumnId,
        path: &[String],
    ) -> Option<&arrow_schema::DataType> {
        let column = self.metadata().column_by_id(col_id)?;
        if !column.column_schema.data_type.is_json2() {
            return None;
        }
        let schema = self.context.reader_builder().arrow_metadata.schema();
        let root = schema.field_with_name(&column.column_schema.name).ok()?;
        path.iter().try_fold(root.data_type(), |ty, segment| {
            let arrow_schema::DataType::Struct(fields) = ty else {
                return None;
            };
            fields.find(segment).map(|(_, field)| field.data_type())
        })
    }

    /// Returns the metadata of the SST.
    pub fn metadata(&self) -> &RegionMetadataRef {
        self.context.read_format().metadata()
    }

    pub fn parquet_metadata(&self) -> Arc<ParquetMetaData> {
        self.context.reader_builder().parquet_meta.clone()
    }
}

/// Reader to read a row group of a parquet file in flat format, returning RecordBatch.
pub(crate) struct FlatRowGroupReader {
    /// Context for file ranges.
    context: FileRangeContextRef,
    /// Inner parquet record batch stream.
    stream: ProjectedRecordBatchStream,
    /// Cached sequence array to override sequences.
    override_sequence: Option<ArrayRef>,
}

impl FlatRowGroupReader {
    /// Creates a new flat reader from file range.
    pub(crate) fn new(context: FileRangeContextRef, stream: ProjectedRecordBatchStream) -> Self {
        // The batch length from the reader should be less than or equal to DEFAULT_READ_BATCH_SIZE.
        let override_sequence = context
            .read_format()
            .new_override_sequence_array(DEFAULT_READ_BATCH_SIZE);

        Self {
            context,
            stream,
            override_sequence,
        }
    }

    /// Returns the next RecordBatch.
    pub(crate) async fn next_batch(&mut self) -> Result<Option<RecordBatch>> {
        match self.stream.next().await {
            Some(batch_result) => {
                let record_batch = batch_result?;

                let record_batch = self
                    .context
                    .read_format()
                    .convert_batch(record_batch, self.override_sequence.as_ref())?;
                Ok(Some(record_batch))
            }
            None => Ok(None),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, HashMap};
    use std::fmt::{Debug, Formatter};
    use std::sync::{Arc, LazyLock};

    use crate::sst::parquet::PARQUET_METADATA_KEY;
    use api::v1::OpType;
    use common_error::ext::WhateverResult;
    use common_function::scalars::json::json_get::JsonGetWithType;
    use common_recordbatch::ext::RecordBatchExt;
    use common_recordbatch::filter::batch_filter;
    use datafusion::arrow::datatypes::DataType;
    use datafusion::physical_plan::expressions::{
        BinaryExpr, CaseExpr, Column, lit as physical_lit,
    };
    use datafusion::physical_plan::joins::join_hash_map::{JoinHashMapType, JoinHashMapU32};
    use datafusion::physical_plan::joins::{HashExpr, HashTableLookupExpr, Map, SeededRandomState};
    use datafusion::physical_plan::repartition::REPARTITION_RANDOM_STATE;
    use datafusion_common::ScalarValue;
    use datafusion_common::hash_utils::create_hashes;
    use datafusion_expr::expr::ScalarFunction;
    use datafusion_expr::{
        ColumnarValue, Expr, Operator, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature,
        Volatility, col, lit,
    };
    use datatypes::arrow::array::{
        Array, ArrayRef, AsArray, BinaryDictionaryBuilder, BooleanArray, Float64Array, Int32Array,
        Int64Array, StringArray, StringDictionaryBuilder, StructArray, TimestampMillisecondArray,
        UInt8Array, UInt64Array,
    };
    use datatypes::arrow::buffer::NullBuffer;
    use datatypes::arrow::compute::cast;
    use datatypes::arrow::datatypes::{Fields, Schema, UInt32Type};
    use datatypes::arrow::record_batch::RecordBatch;
    use datatypes::extension::json::{Json2ExtensionType, Json2PhysicalLayout, JsonMetadata};
    use datatypes::json::{JsonSettings, JsonTypeHint, TypeHintMismatchPolicy};
    use datatypes::prelude::ConcreteDataType;
    use datatypes::schema::ColumnSchema;
    use datatypes::types::json_type::{JsonNativeType, JsonObjectType};
    use datatypes::vectors::json::array::JsonArray;
    use datatypes::vectors::json::remainder_shape;
    use index::json_path::{Directory, Edge};
    use object_store::layers::mock::MockLayerBuilder;
    use object_store::services::Memory;
    use parquet::arrow::ArrowWriter;
    use parquet::arrow::arrow_reader::RowSelector;
    use parquet::file::metadata::{KeyValue, ParquetMetaDataReader};
    use parquet::file::properties::{EnabledStatistics, WriterProperties};
    use serde_json::json;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use store_api::codec::PrimaryKeyEncoding;
    use store_api::metadata::{ColumnMetadata, RegionMetadata, RegionMetadataBuilder};
    use store_api::region_request::PathType;
    use store_api::storage::{JsonKeyProjection, RegionId};
    use table::predicate::Predicate;

    use super::*;
    use crate::cache::CacheManager;
    use crate::cache::test_util::{GatedStorageReader, parquet_file_data_with_region_metadata};
    use crate::read::read_columns::JsonReadTarget;
    use crate::sst::index::json_path::PathIndexBuilder;
    use crate::sst::parquet::json_align::shaped_layout;
    use crate::sst::parquet::metadata::MetadataLoader;
    use crate::sst::parquet::prefilter::{
        build_reader_filter_plan, eval_simple_filter_mask, evaluate_physical_mask,
        execute_prefilter,
    };
    use crate::sst::parquet::read_columns::{
        ParquetReadColumn, ParquetReadColumns, find_leaf_index,
    };
    use crate::sst::parquet::row_group::ParquetFetchMetrics;
    use crate::sst::{FlatSchemaOptions, to_flat_sst_arrow_schema};
    use crate::test_util::sst_util::{
        new_json2_record_batch_with_settings, new_record_batch_with_custom_sequence,
        sst_file_handle, sst_region_metadata,
    };

    #[rstest::rstest]
    #[case(true, true, 0, 1)]
    #[case(false, true, 0, 1)]
    #[case(true, false, 0, 1)]
    #[case(true, true, 65536, 2)]
    #[case(true, false, 131072, 2)]
    #[tokio::test]
    async fn test_deferred_offset_index_reuses_footer(
        #[case] cache_enabled: bool,
        #[case] has_index: bool,
        #[case] padding: usize,
        #[case] expected_reads: usize,
    ) {
        use parquet::file::properties::EnabledStatistics;
        use tokio::sync::Semaphore;

        let source = crate::test_util::sst_util::sst_region_metadata_with_encoding(
            PrimaryKeyEncoding::Sparse,
        );
        let props = WriterProperties::builder()
            .set_statistics_enabled(EnabledStatistics::Chunk)
            .set_offset_index_disabled(!has_index)
            .set_key_value_metadata(Some(vec![
                KeyValue::new(PARQUET_METADATA_KEY.to_string(), source.to_json().unwrap()),
                KeyValue::new("padding".to_string(), "x".repeat(padding)),
            ]))
            .build();
        let store = ObjectStore::new(Memory::default()).unwrap();
        let predicate = Predicate::new(vec![
            col("tag_1").eq(lit("x")),
            col("field_0").gt(lit(1_u64)),
        ]);
        let (fixture, metadata) = prefilter_test_builder_with(
            store.clone(),
            3,
            2,
            PageIndexPolicy::Skip,
            Some(props),
            predicate.clone(),
            CacheStrategy::Disabled,
        )
        .await;
        let path = fixture
            .file_handle
            .file_path("prefilter_test", PathType::Bare);
        let file_size = store.stat(&path).await.unwrap().content_length();
        let reads = Arc::new(AtomicUsize::new(0));
        let layer = MockLayerBuilder::default()
            .reader_factory(Arc::new({
                let reads = reads.clone();
                move |_, _, inner| {
                    Box::new(GatedStorageReader {
                        inner,
                        reads: reads.clone(),
                        gate: Arc::new(Semaphore::new(Semaphore::MAX_PERMITS)),
                    })
                }
            }))
            .build()
            .unwrap();
        let cache = if cache_enabled {
            CacheStrategy::EnableAll(Arc::new(
                CacheManager::builder()
                    .sst_meta_cache_size(1024 * 1024)
                    .build(),
            ))
        } else {
            CacheStrategy::Disabled
        };
        let builder = ParquetReaderBuilder::new(
            "prefilter_test".into(),
            PathType::Bare,
            fixture.file_handle.clone(),
            store.layer(layer),
        )
        .expected_metadata(Some(metadata))
        .cache(cache)
        .predicate(Some(predicate))
        .enable_predicate_prefilter(true)
        .deferred_optional_page_index();

        let mut metrics = ReaderMetrics::default();
        let (context, _) = builder
            .build_reader_input(&mut metrics)
            .await
            .unwrap()
            .unwrap();
        let reader = context.reader_builder();
        assert!(reader.has_predicate_prefilter());
        assert_eq!(
            has_index,
            reader.parquet_metadata().offset_index().is_some()
        );
        // The padded fixtures have a small data section. The second request
        // reaches byte zero and must not fetch the initial tail again.
        assert_eq!(file_size, metrics.metadata_cache_metrics.bytes_read);
        let actual_reads = reads.load(Ordering::Relaxed);
        assert_eq!(expected_reads, actual_reads);
        assert_eq!(actual_reads, metrics.metadata_cache_metrics.num_reads);
    }

    #[tokio::test]
    async fn test_shared_file_metadata_resolution_counts_without_duplicate_io() {
        use crate::cache::file_cache::{FileType, IndexKey, IndexValue};
        use crate::cache::write_cache::WriteCache;
        use crate::test_util::TestEnv;
        use common_base::readable_size::ReadableSize;

        let env = TestEnv::new().await;
        let metadata = Arc::new(sst_region_metadata());
        let bytes = parquet_file_data_with_region_metadata(&metadata);
        let handle = sst_file_handle(0, 3);
        let reads = Arc::new(AtomicUsize::new(0));
        let gate = Arc::new(tokio::sync::Semaphore::new(0));
        let layer = MockLayerBuilder::default()
            .reader_factory(Arc::new({
                let reads = reads.clone();
                let gate = gate.clone();
                move |_, _, inner| {
                    Box::new(GatedStorageReader {
                        inner,
                        reads: reads.clone(),
                        gate: gate.clone(),
                    })
                }
            }))
            .build()
            .unwrap();
        let local = ObjectStore::new(Memory::default()).unwrap().layer(layer);
        let write_cache = Arc::new(
            WriteCache::new(
                local.clone(),
                ReadableSize::mb(10),
                None,
                None,
                false,
                env.get_puffin_manager(),
                env.get_intermediate_manager(),
                None,
            )
            .await
            .unwrap(),
        );
        let file_cache = write_cache.file_cache();
        let key = IndexKey::new(
            handle.region_id(),
            handle.file_id().file_id(),
            FileType::Parquet,
        );
        local
            .write(&file_cache.cache_file_path(key), bytes.clone())
            .await
            .unwrap();
        file_cache.put(key, IndexValue::new(bytes.len() as _)).await;
        let cache = Arc::new(
            CacheManager::builder()
                .sst_meta_cache_size(1024 * 1024)
                .write_cache(Some(write_cache))
                .build(),
        );
        // The remote store is empty: success must come from the local file cache.
        let builder = ParquetReaderBuilder::new(
            "file_resolution".to_string(),
            PathType::Bare,
            handle.clone(),
            ObjectStore::new(Memory::default()).unwrap(),
        )
        .cache(CacheStrategy::EnableAll(cache));
        let path = handle.file_path("file_resolution", PathType::Bare);
        let mut requests = (0..8)
            .map(|_| {
                Box::pin(async {
                    let mut metrics = MetadataCacheMetrics::default();
                    let result = builder
                        .read_parquet_metadata(
                            &path,
                            bytes.len() as u64,
                            &mut metrics,
                            PageIndexPolicy::Skip,
                        )
                        .await;
                    (result, metrics)
                })
            })
            .collect::<Vec<_>>();
        for request in &mut requests {
            assert!(futures::poll!(request).is_pending());
        }
        assert_eq!(1, reads.load(Ordering::Relaxed));
        gate.add_permits(32);
        let results =
            tokio::time::timeout(Duration::from_secs(10), futures::future::join_all(requests))
                .await
                .unwrap();
        assert_eq!(1, reads.load(Ordering::Relaxed));
        assert_eq!(
            1,
            results
                .iter()
                .map(|(_, metrics)| metrics.num_reads)
                .sum::<usize>()
        );
        assert!(!handle.take_metadata_miss());
        for (result, metrics) in results {
            result.unwrap();
            assert_eq!(0, metrics.mem_cache_hit);
            assert_eq!(1, metrics.file_cache_hit);
            assert_eq!(0, metrics.cache_miss);
        }
        let mut warm = MetadataCacheMetrics::default();
        builder
            .read_parquet_metadata(&path, bytes.len() as u64, &mut warm, PageIndexPolicy::Skip)
            .await
            .unwrap();
        assert_eq!(1, warm.mem_cache_hit);
        assert_eq!(
            0, warm.file_cache_hit,
            "hot hits must not replay the original file source"
        );
        assert_eq!(0, warm.num_reads);
    }

    #[tokio::test]
    #[allow(
        clippy::print_stdout,
        reason = "records the controlled storage-read comparison"
    )]
    async fn test_metadata_load_coalescing_storage_reads() {
        const CONCURRENCY: usize = 8;
        let metadata = Arc::new(sst_region_metadata());
        let bytes = parquet_file_data_with_region_metadata(&metadata);
        let file_handle = sst_file_handle(0, 3);
        let file_path = file_handle.file_path("metadata_coalescing", PathType::Bare);
        // Same bytes, file, cache budget and concurrency; only bypass the coordinator
        // in the control arm. Repeat with fresh caches to verify cold behavior.
        for _ in 0..3 {
            for coalesce in [false, true] {
                let reads = Arc::new(AtomicUsize::new(0));
                let gate = Arc::new(tokio::sync::Semaphore::new(0));
                let layer = MockLayerBuilder::default()
                    .reader_factory(Arc::new({
                        let reads = reads.clone();
                        let gate = gate.clone();
                        move |_, _, inner| {
                            Box::new(GatedStorageReader {
                                inner,
                                reads: reads.clone(),
                                gate: gate.clone(),
                            })
                        }
                    }))
                    .build()
                    .unwrap();
                let store = ObjectStore::new(Memory::default()).unwrap().layer(layer);
                store.write(&file_path, bytes.clone()).await.unwrap();
                let cache = Arc::new(
                    CacheManager::builder()
                        .sst_meta_cache_size(1024 * 1024)
                        .build(),
                );
                let builder = ParquetReaderBuilder::new(
                    "metadata_coalescing".to_string(),
                    PathType::Bare,
                    file_handle.clone(),
                    store,
                )
                .cache(CacheStrategy::EnableAll(cache.clone()));
                let mut requests = (0..CONCURRENCY)
                    .map(|_| {
                        Box::pin(async {
                            let mut metrics = MetadataCacheMetrics::default();
                            let result = if coalesce {
                                builder
                                    .read_parquet_metadata(
                                        &file_path,
                                        bytes.len() as u64,
                                        &mut metrics,
                                        PageIndexPolicy::Skip,
                                    )
                                    .await
                            } else {
                                let observation = builder
                                    .cache_strategy
                                    .observe_sst_meta(
                                        file_handle.file_id(),
                                        PageIndexPolicy::Skip,
                                        &mut metrics,
                                    )
                                    .await;
                                builder
                                    .read_parquet_metadata_inner(
                                        &file_path,
                                        bytes.len() as u64,
                                        &mut metrics,
                                        PageIndexPolicy::Skip,
                                        observation,
                                        None,
                                    )
                                    .await
                                    .map(|(metadata, _)| metadata)
                            };
                            (result.unwrap(), metrics)
                        })
                    })
                    .collect::<Vec<_>>();
                for request in &mut requests {
                    assert!(futures::poll!(request).is_pending());
                }
                let expected_reads = if coalesce { 1 } else { CONCURRENCY };
                assert_eq!(expected_reads, reads.load(Ordering::Relaxed));
                gate.add_permits(CONCURRENCY * 4);
                let results = tokio::time::timeout(
                    Duration::from_secs(10),
                    futures::future::join_all(requests),
                )
                .await
                .unwrap();
                assert_eq!(expected_reads, reads.load(Ordering::Relaxed));
                assert_eq!(
                    expected_reads,
                    results.iter().map(|(_, m)| m.num_reads).sum::<usize>()
                );
                // Only the coalesced path marks the file; the baseline reads below it.
                assert_eq!(coalesce, file_handle.take_metadata_miss());
                for (value, request_metrics) in &results {
                    assert_eq!(1, request_metrics.cache_miss);
                    assert_eq!(0, request_metrics.mem_cache_hit);
                    assert_eq!(0, request_metrics.file_cache_hit);
                    assert_eq!(3, value.parquet_metadata().file_metadata().num_rows());
                    if coalesce {
                        assert!(Arc::ptr_eq(value, &results[0].0));
                    }
                }
                let mut warm_metrics = MetadataCacheMetrics::default();
                tokio::time::timeout(
                    Duration::from_secs(5),
                    builder.read_parquet_metadata(
                        &file_path,
                        bytes.len() as u64,
                        &mut warm_metrics,
                        PageIndexPolicy::Skip,
                    ),
                )
                .await
                .unwrap()
                .unwrap();
                assert!(!file_handle.take_metadata_miss());
                assert_eq!(1, warm_metrics.mem_cache_hit);
                assert_eq!(0, warm_metrics.cache_miss);
                assert_eq!(0, warm_metrics.num_reads);
                assert_eq!(expected_reads, reads.load(Ordering::Relaxed));
                println!(
                    "coalesce={coalesce} concurrency={CONCURRENCY} cold_storage_reads={expected_reads} warm_storage_reads=0"
                );
            }
        }
    }

    #[rstest::rstest]
    #[case(None)]
    #[case(Some(false))]
    #[case(Some(true))]
    #[tokio::test]
    async fn test_sparse_compaction_partition_mismatch_keeps_encoded_layout(
        #[case] prefilter: Option<bool>,
    ) {
        let source = crate::test_util::sst_util::sst_region_metadata_with_encoding(
            PrimaryKeyEncoding::Sparse,
        );
        let props = WriterProperties::builder()
            .set_key_value_metadata(Some(vec![parquet::file::metadata::KeyValue::new(
                PARQUET_METADATA_KEY.to_string(),
                source.to_json().unwrap(),
            )]))
            .build();
        let store = ObjectStore::new(Memory::default()).unwrap();
        let (fixture, metadata) = prefilter_test_builder_with(
            store.clone(),
            3,
            2,
            PageIndexPolicy::Skip,
            Some(props),
            Predicate::new(vec![col("tag_0").eq(lit("a"))]),
            CacheStrategy::Disabled,
        )
        .await;
        for partition in [None, Some("a"), Some("b"), Some("missing")] {
            let mut expected = metadata.as_ref().clone();
            expected.set_partition_expr(partition.map(|value| {
                partition::expr::col("tag_0")
                    .eq(datatypes::value::Value::String(value.into()))
                    .as_json_str()
                    .unwrap()
            }));
            for compaction in [false, true] {
                let builder = ParquetReaderBuilder::new(
                    "prefilter_test".into(),
                    PathType::Bare,
                    fixture.file_handle.clone(),
                    store.clone(),
                )
                .expected_metadata(Some(Arc::new(expected.clone())))
                .compaction(compaction);
                let builder = if let Some(enabled) = prefilter {
                    builder
                        .predicate(Some(Predicate::new(vec![
                            col("tag_1").eq(lit("x")),
                            col("field_0").gt(lit(1_u64)),
                        ])))
                        .enable_predicate_prefilter(enabled)
                } else {
                    builder
                };
                let mut reader = builder.build().await.unwrap().unwrap();
                assert_eq!(
                    reader.context.reader_builder().prefilter_builder.is_some(),
                    prefilter == Some(true),
                );
                let mut count = 0;
                while let Some(batch) = reader.next_record_batch().await.unwrap() {
                    assert_eq!(
                        batch.num_columns(),
                        if compaction {
                            5
                        } else {
                            metadata.column_metadatas.len() + 3
                        }
                    );
                    if compaction {
                        assert!(
                            reader
                                .context
                                .read_format()
                                .projected_index_by_id(0)
                                .is_none()
                        );
                        assert!(
                            reader
                                .context
                                .read_format()
                                .projected_index_by_id(1)
                                .is_none()
                        );
                    }
                    count += batch.num_rows();
                }
                assert_eq!(
                    count,
                    match partition {
                        None =>
                            if prefilter.is_some() {
                                4
                            } else {
                                6
                            },
                        Some("a") =>
                            if prefilter.is_some() {
                                3
                            } else {
                                5
                            },
                        Some("b") => 1,
                        _ => 0,
                    }
                );
            }
        }
    }

    struct PrefilterCacheFixture {
        name: String,
        store: ObjectStore,
        handle: FileHandle,
        metadata: RegionMetadataRef,
        cache: CacheStrategy,
    }

    impl PrefilterCacheFixture {
        async fn new(metadata: RegionMetadataRef, batch: RecordBatch, name: &str) -> Self {
            let props = WriterProperties::builder()
                .set_statistics_enabled(EnabledStatistics::None)
                .set_key_value_metadata(Some(vec![KeyValue::new(
                    PARQUET_METADATA_KEY.to_string(),
                    metadata.to_json().unwrap(),
                )]))
                .build();
            let mut bytes = Vec::new();
            let mut writer = ArrowWriter::try_new(&mut bytes, batch.schema(), Some(props)).unwrap();
            writer.write(&batch).unwrap();
            writer.close().unwrap();

            let store = ObjectStore::new(Memory::default()).unwrap();
            let handle = sst_file_handle(0, 1);
            let path = handle.file_path(name, PathType::Bare);
            store.write(&path, bytes).await.unwrap();

            let cache = CacheStrategy::EnableAll(Arc::new(
                CacheManager::builder()
                    .prefilter_result_cache_size(1024 * 1024)
                    .build(),
            ));
            assert!(cache.has_prefilter_result_cache());
            assert!(!cache.sst_meta_cache_enabled());
            assert!(cache.index_result_cache().is_none());
            assert!(!cache.has_range_result_cache());
            assert!(cache.sst_page_cache().is_none());
            assert!(cache.write_cache().is_none());

            Self {
                name: name.to_string(),
                store,
                handle,
                metadata,
                cache,
            }
        }

        async fn run(&self, predicate: Predicate, cache: CacheStrategy) -> PrefilterCacheRun {
            let builder = ParquetReaderBuilder::new(
                self.name.clone(),
                PathType::Bare,
                self.handle.clone(),
                self.store.clone(),
            )
            .expected_metadata(Some(self.metadata.clone()))
            .predicate(Some(predicate))
            .enable_predicate_prefilter(true)
            .cache(cache)
            .page_index_policy(PageIndexPolicy::Skip);
            let mut metrics = ReaderMetrics::default();
            let (context, selection) = builder
                .build_reader_input(&mut metrics)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(selection.row_group_count(), 1);
            assert_eq!(
                selection.get(0),
                Some(&RowSelection::from(vec![RowSelector::select(1)]))
            );
            assert_eq!(metrics.filter_metrics.rg_minmax_filtered, 0);
            assert_eq!(metrics.filter_metrics.minmax_cache_hit, 0);
            assert_eq!(metrics.filter_metrics.minmax_cache_miss, 0);
            let row_group_builder = context.reader_builder();
            let parquet_meta = row_group_builder.parquet_metadata();
            assert_eq!(parquet_meta.num_row_groups(), 1);
            assert!(
                parquet_meta
                    .row_group(0)
                    .columns()
                    .iter()
                    .all(|column| column.statistics().is_none())
            );
            let prefilter = row_group_builder
                .prefilter_builder
                .as_ref()
                .unwrap()
                .build(0);
            let cache_present =
                has_cached_prefilter_result(&prefilter, row_group_builder, 0, selection.get(0));
            let mut reader = ParquetReader::new(Arc::new(context), selection)
                .await
                .unwrap();
            let mut batches = Vec::new();
            while let Some(batch) = reader.next_record_batch().await.unwrap() {
                batches.push(batch);
            }
            let (filtered_rows, reads) = {
                let fetch = reader.fetch_metrics.data.lock().unwrap();
                (fetch.prefilter_filtered_rows, fetch.pages_to_fetch_store)
            };
            PrefilterCacheRun {
                batches,
                cache_present,
                filtered_rows,
                reads,
            }
        }
    }

    struct PrefilterCacheRun {
        batches: Vec<RecordBatch>,
        cache_present: bool,
        filtered_rows: usize,
        reads: usize,
    }

    #[rstest::rstest]
    #[case(false)]
    #[case(true)]
    #[tokio::test(flavor = "current_thread")]
    async fn test_parquet_prefilter_cache_distinguishes_equal_debug_in_lists(
        #[case] matching_first: bool,
    ) {
        use crate::sst::{FlatSchemaOptions, to_flat_sst_arrow_schema};
        use crate::test_util::sst_util::new_primary_key;
        use datatypes::arrow::array::{StringDictionaryBuilder, StringViewArray};

        let metadata = Arc::new({
            let mut builder = RegionMetadataBuilder::new(RegionId::new(0, 0));
            builder
                .push_column_metadata(ColumnMetadata {
                    column_schema: ColumnSchema::new(
                        "tag_0",
                        ConcreteDataType::string_datatype(),
                        true,
                    ),
                    semantic_type: SemanticType::Tag,
                    column_id: 0,
                })
                .push_column_metadata(ColumnMetadata {
                    column_schema: ColumnSchema::new(
                        "label",
                        ConcreteDataType::utf8_view_datatype(),
                        true,
                    ),
                    semantic_type: SemanticType::Field,
                    column_id: 1,
                })
                .push_column_metadata(ColumnMetadata {
                    column_schema: ColumnSchema::new(
                        "ts",
                        ConcreteDataType::timestamp_millisecond_datatype(),
                        false,
                    ),
                    semantic_type: SemanticType::Timestamp,
                    column_id: 2,
                })
                .primary_key(vec![0]);
            builder.build().unwrap()
        });
        let mut tag = StringDictionaryBuilder::<UInt32Type>::new();
        tag.append_value("t");
        let mut pk = BinaryDictionaryBuilder::<UInt32Type>::new();
        pk.append(new_primary_key(&["t"])).unwrap();
        let batch = RecordBatch::try_new(
            to_flat_sst_arrow_schema(&metadata, &FlatSchemaOptions::default()),
            vec![
                Arc::new(tag.finish()) as ArrayRef,
                Arc::new(StringViewArray::from(vec!["a"])),
                Arc::new(TimestampMillisecondArray::from(vec![0])),
                Arc::new(pk.finish()),
                Arc::new(UInt64Array::from_value(1, 1)),
                Arc::new(UInt8Array::from_value(OpType::Put as u8, 1)),
            ],
        )
        .unwrap();

        let separator = "\"), None), Literal(Utf8View(\"";
        let in_list = |values: Vec<String>| {
            Predicate::new(vec![
                col("label").in_list(
                    values
                        .into_iter()
                        .map(|value| lit(ScalarValue::Utf8View(Some(value))))
                        .collect(),
                    false,
                ),
            ])
        };
        let nonmatching = in_list(vec![format!("a{separator}b"), "c".to_string()]);
        let matching = in_list(vec!["a".to_string(), format!("b{separator}c")]);
        assert_ne!(nonmatching.exprs()[0], matching.exprs()[0]);
        assert_eq!(
            format!("{:?}", nonmatching.exprs()[0]),
            format!("{:?}", matching.exprs()[0])
        );

        let fixture = PrefilterCacheFixture::new(metadata, batch, "prefilter_debug_in_lists").await;

        let PrefilterCacheRun {
            batches: empty,
            cache_present: present,
            filtered_rows: filtered,
            reads,
        } = fixture
            .run(nonmatching.clone(), CacheStrategy::Disabled)
            .await;
        assert!(empty.is_empty());
        assert!(!present);
        assert_eq!(filtered, 1);
        assert!(reads > 0);
        let PrefilterCacheRun {
            batches: one_row,
            cache_present: present,
            filtered_rows: filtered,
            reads,
        } = fixture.run(matching.clone(), CacheStrategy::Disabled).await;
        assert_eq!(one_row.len(), 1);
        assert_eq!(one_row[0].num_rows(), 1);
        let label = one_row[0].schema().index_of("label").unwrap();
        assert_eq!(one_row[0].column(label).as_string_view().value(0), "a");
        assert!(!present);
        assert_eq!(filtered, 0);
        assert!(reads > 0);

        let (first, first_expected, second, second_expected) = if matching_first {
            (matching, &one_row, nonmatching, &empty)
        } else {
            (nonmatching, &empty, matching, &one_row)
        };
        let PrefilterCacheRun {
            batches: actual,
            cache_present: present,
            filtered_rows: filtered,
            reads,
            ..
        } = fixture.run(first.clone(), fixture.cache.clone()).await;
        assert_eq!(&actual, first_expected);
        assert!(!present);
        assert_eq!(filtered, usize::from(!matching_first));
        assert!(reads > 0);
        let PrefilterCacheRun {
            batches: actual,
            cache_present: present,
            filtered_rows: filtered,
            reads,
            ..
        } = fixture.run(first, fixture.cache.clone()).await;
        assert_eq!(&actual, first_expected);
        assert!(present);
        assert_eq!(filtered, usize::from(!matching_first));
        if !matching_first {
            assert_eq!(reads, 0);
        }

        let PrefilterCacheRun {
            batches: actual,
            cache_present: present,
            filtered_rows: filtered,
            ..
        } = fixture.run(second.clone(), fixture.cache.clone()).await;
        assert_eq!(second_expected, &actual, "second cache present: {present}");
        assert!(!present);
        assert_eq!(filtered, usize::from(matching_first));
        let PrefilterCacheRun {
            batches: actual,
            cache_present: present,
            filtered_rows: filtered,
            reads,
            ..
        } = fixture.run(second, fixture.cache.clone()).await;
        assert_eq!(&actual, second_expected);
        assert!(present);
        assert_eq!(filtered, usize::from(matching_first));
        if matching_first {
            assert_eq!(reads, 0);
        }
    }

    #[rstest::rstest]
    #[case(false)]
    #[case(true)]
    #[tokio::test(flavor = "current_thread")]
    async fn test_prefilter_bypasses_timezone_literal_masks(#[case] utc_first: bool) {
        use crate::sst::{FlatSchemaOptions, to_flat_sst_arrow_schema};
        use crate::test_util::sst_util::new_primary_key;
        use datafusion_expr::expr::Cast;
        use datatypes::arrow::array::Date32Array;

        let metadata = Arc::new({
            let mut builder = RegionMetadataBuilder::new(RegionId::new(0, 0));
            for (name, data_type, semantic_type, column_id) in [
                (
                    "date_col",
                    ConcreteDataType::date_datatype(),
                    SemanticType::Field,
                    0,
                ),
                (
                    "other",
                    ConcreteDataType::uint64_datatype(),
                    SemanticType::Field,
                    1,
                ),
                (
                    "ts",
                    ConcreteDataType::timestamp_millisecond_datatype(),
                    SemanticType::Timestamp,
                    2,
                ),
            ] {
                builder.push_column_metadata(ColumnMetadata {
                    column_schema: ColumnSchema::new(
                        name,
                        data_type,
                        semantic_type != SemanticType::Timestamp,
                    ),
                    semantic_type,
                    column_id,
                });
            }
            builder.build().unwrap()
        });
        let mut pk = BinaryDictionaryBuilder::<UInt32Type>::new();
        pk.append(new_primary_key(&[])).unwrap();
        let batch = RecordBatch::try_new(
            to_flat_sst_arrow_schema(&metadata, &FlatSchemaOptions::default()),
            vec![
                Arc::new(Date32Array::from(vec![-1])) as ArrayRef,
                Arc::new(UInt64Array::from(vec![1])),
                Arc::new(TimestampMillisecondArray::from(vec![0])),
                Arc::new(pk.finish()),
                Arc::new(UInt64Array::from_value(1, 1)),
                Arc::new(UInt8Array::from_value(OpType::Put as u8, 1)),
            ],
        )
        .unwrap();
        let expr = |timezone: &str| {
            let timestamp = Expr::Literal(
                ScalarValue::TimestampSecond(Some(0), Some(timezone.into())),
                None,
            );
            col("date_col").between(
                Expr::Cast(Cast::new(Box::new(timestamp), DataType::Date32)),
                Expr::Literal(ScalarValue::Date32(Some(0)), None),
            )
        };
        let utc = expr("UTC");
        let pacific = expr("America/Los_Angeles");
        assert_eq!(utc, pacific);
        let sibling = col("other").gt(lit(0_u64));
        let fixture = PrefilterCacheFixture::new(metadata, batch, "prefilter_timezone").await;

        let PrefilterCacheRun {
            batches: utc_rows,
            cache_present: present,
            filtered_rows: filtered,
            reads,
            ..
        } = fixture
            .run(Predicate::new(vec![utc.clone()]), CacheStrategy::Disabled)
            .await;
        assert!(utc_rows.is_empty());
        assert!(!present);
        assert_eq!(filtered, 1);
        assert!(reads > 0);
        let PrefilterCacheRun {
            batches: pacific_rows,
            cache_present: present,
            filtered_rows: filtered,
            reads,
            ..
        } = fixture
            .run(
                Predicate::new(vec![pacific.clone()]),
                CacheStrategy::Disabled,
            )
            .await;
        assert_eq!(pacific_rows.len(), 1);
        assert_eq!(pacific_rows[0].num_rows(), 1);
        let index = pacific_rows[0].schema().index_of("date_col").unwrap();
        assert_eq!(
            pacific_rows[0]
                .column(index)
                .as_primitive::<datatypes::arrow::datatypes::Date32Type>()
                .value(0),
            -1
        );
        assert!(!present);
        assert_eq!(filtered, 0);
        assert!(reads > 0);

        let (first, second) = if utc_first {
            (utc, pacific)
        } else {
            (pacific, utc)
        };
        for (expr, expected) in [
            (
                first.clone(),
                if utc_first { &utc_rows } else { &pacific_rows },
            ),
            (first, if utc_first { &utc_rows } else { &pacific_rows }),
            (
                second.clone(),
                if utc_first { &pacific_rows } else { &utc_rows },
            ),
            (
                second.clone(),
                if utc_first { &pacific_rows } else { &utc_rows },
            ),
        ] {
            let PrefilterCacheRun {
                batches: actual,
                cache_present: present,
                filtered_rows: filtered,
                reads,
                ..
            } = fixture
                .run(Predicate::new(vec![expr]), fixture.cache.clone())
                .await;
            assert_eq!(&actual, expected);
            assert!(!present);
            assert_eq!(filtered, usize::from(expected.is_empty()));
            assert!(reads > 0);
        }

        let PrefilterCacheRun {
            batches: actual,
            cache_present: present,
            ..
        } = fixture
            .run(Predicate::new(vec![sibling.clone()]), fixture.cache.clone())
            .await;
        assert_eq!(actual, pacific_rows);
        assert!(!present);
        let PrefilterCacheRun {
            batches: actual,
            cache_present: present,
            filtered_rows: filtered,
            reads,
            ..
        } = fixture
            .run(Predicate::new(vec![second, sibling]), fixture.cache.clone())
            .await;
        assert_eq!(&actual, if utc_first { &pacific_rows } else { &utc_rows });
        assert!(present);
        assert_eq!(filtered, usize::from(!utc_first));
        assert!(reads > 0);
    }

    async fn prefilter_test_builder(
        object_store: ObjectStore,
        predicate: Predicate,
        cache_strategy: CacheStrategy,
    ) -> (RowGroupReaderBuilder, Arc<RegionMetadata>) {
        prefilter_test_builder_with(
            object_store,
            3,
            2,
            PageIndexPolicy::Skip,
            None,
            predicate,
            cache_strategy,
        )
        .await
    }

    /// Builds a reader over one SST with `num_row_groups` row groups of
    /// `rows_per_group` rows. `writer_props` lets a test write several pages per row
    /// group.
    async fn prefilter_test_builder_with(
        object_store: ObjectStore,
        rows_per_group: i64,
        num_row_groups: i64,
        page_index_policy: PageIndexPolicy,
        writer_props: Option<WriterProperties>,
        predicate: Predicate,
        cache_strategy: CacheStrategy,
    ) -> (RowGroupReaderBuilder, Arc<RegionMetadata>) {
        let metadata = Arc::new(
            crate::test_util::sst_util::sst_region_metadata_with_encoding(
                PrimaryKeyEncoding::Sparse,
            ),
        );
        let batch = |start: i64, end: i64| {
            let mut primary_key = BinaryDictionaryBuilder::<UInt32Type>::new();
            let mut fields = Vec::new();
            let mut timestamps = Vec::new();
            for value in start..end {
                let tag = if value == 4 { "b" } else { "a" };
                primary_key
                    .append(crate::test_util::sst_util::new_sparse_primary_key(
                        &[tag, "x"],
                        &metadata,
                        1,
                        100,
                    ))
                    .unwrap();
                fields.push(value as u64);
                timestamps.push(value);
            }
            RecordBatch::try_new(
                crate::sst::to_flat_sst_arrow_schema(
                    &metadata,
                    &crate::sst::FlatSchemaOptions::from_encoding(PrimaryKeyEncoding::Sparse),
                ),
                vec![
                    Arc::new(UInt64Array::from(fields)) as ArrayRef,
                    Arc::new(TimestampMillisecondArray::from(timestamps)) as ArrayRef,
                    Arc::new(primary_key.finish()) as ArrayRef,
                    Arc::new(UInt64Array::from_value(1, (end - start) as usize)) as ArrayRef,
                    Arc::new(UInt8Array::from_value(
                        OpType::Put as u8,
                        (end - start) as usize,
                    )) as ArrayRef,
                ],
            )
            .unwrap()
        };
        let first_batch = batch(0, rows_per_group);
        let mut bytes = Vec::new();
        let mut writer =
            ArrowWriter::try_new(&mut bytes, first_batch.schema(), writer_props).unwrap();
        for row_group in 0..num_row_groups {
            let start = row_group * rows_per_group;
            writer.write(&batch(start, start + rows_per_group)).unwrap();
            writer.flush().unwrap();
        }
        writer.close().unwrap();

        let file_handle = sst_file_handle(0, num_row_groups * rows_per_group);
        let file_path = file_handle.file_path("prefilter_test", PathType::Bare);
        let file_size = bytes.len() as u64;
        object_store.write(&file_path, bytes).await.unwrap();

        let mut cache_metrics = MetadataCacheMetrics::default();
        let mut loader = MetadataLoader::new(object_store.clone(), &file_path, file_size);
        loader.with_page_index_policy(page_index_policy);
        let parquet_meta = Arc::new(loader.load(&mut cache_metrics).await.unwrap());
        let read_format = FlatReadFormat::new(
            metadata.clone(),
            ReadColumns::new(
                metadata
                    .column_metadatas
                    .iter()
                    .map(|column| column.column_id),
            ),
            None,
            &file_path,
            false,
        )
        .unwrap();
        let codec = build_primary_key_codec(metadata.as_ref());
        let filter_plan = build_reader_filter_plan(
            Some(&predicate),
            None,
            PreFilterMode::All,
            true,
            false,
            cache_strategy.has_prefilter_result_cache(),
            &read_format,
            &codec,
            &parquet_meta,
            None,
        );
        assert!(filter_plan.prefilter_builder.is_some());

        let output_schema = read_format.arrow_schema().clone();
        let parquet_schema = parquet_meta.file_metadata().schema_descr();
        let source_schema = parquet_to_arrow_schema(
            parquet_schema,
            parquet_meta.file_metadata().key_value_metadata(),
        )
        .unwrap();
        let projection = build_projection_plan(
            read_format.parquet_read_columns(),
            parquet_schema,
            &source_schema,
        )
        .unwrap();
        let arrow_metadata =
            ArrowReaderMetadata::try_new(parquet_meta.clone(), ArrowReaderOptions::new()).unwrap();
        (
            RowGroupReaderBuilder {
                memory_tracker: None,
                file_handle: file_handle.clone(),
                file_path,
                parquet_meta,
                parquet_metadata_size: 0,
                arrow_metadata,
                output_schema,
                json2_rewrite_targets: HashMap::new(),
                object_store,
                projection,
                has_nested_projection: false,
                cache_strategy,
                prefilter_builder: filter_plan.prefilter_builder,
                time_topk: None,
                batch_size: DEFAULT_READ_BATCH_SIZE,
                #[cfg(feature = "enterprise")]
                remote_read: None,
                #[cfg(feature = "enterprise")]
                local_refill: None,
            },
            metadata,
        )
    }

    /// A row group whose filters are already proven by its statistics keeps the incoming
    /// selection, and the prefilter pass requests no pages or ranges for it: every fetch
    /// counter stays at zero.
    #[tokio::test(flavor = "current_thread")]
    async fn test_execute_prefilter_proven_filters_preserve_selection_without_fetching() {
        let object_store = ObjectStore::new(Memory::default()).unwrap();
        let predicate = Predicate::new(vec![col("field_0").gt_eq(lit(0_u64))]);
        let (reader_builder, _) =
            prefilter_test_builder(object_store, predicate, CacheStrategy::Disabled).await;
        let prefilter_builder = reader_builder.prefilter_builder.as_ref().unwrap();

        for original_selection in [
            None,
            Some(RowSelection::from(vec![
                RowSelector::skip(1),
                RowSelector::select(1),
                RowSelector::skip(1),
            ])),
            Some(RowSelection::from(vec![])),
        ] {
            let mut prefilter_ctx = prefilter_builder.build(0);
            let fetch_metrics = ParquetFetchMetrics::default();
            let result = execute_prefilter(
                &mut prefilter_ctx,
                &reader_builder,
                &RowGroupBuildContext {
                    row_group_idx: 0,
                    row_selection: original_selection.clone(),
                    fetch_metrics: Some(&fetch_metrics),
                    prefetched: None,
                },
            )
            .await
            .unwrap();

            let expected = original_selection.unwrap_or_else(|| {
                RowSelection::from(vec![RowSelector::select(
                    reader_builder.parquet_meta.row_group(0).num_rows() as usize,
                )])
            });
            assert_eq!(result.refined_selection, expected);
            assert_eq!(result.filtered_rows, 0);
            let metrics = fetch_metrics.data.lock().unwrap();
            // `pages_to_fetch_*` count the page ranges requested per source, so these
            // are store, mem-cache and write-cache range counts rather than pages.
            assert_eq!(metrics.pages_to_fetch_store, 0);
            assert_eq!(metrics.pages_to_fetch_mem, 0);
            assert_eq!(metrics.pages_to_fetch_write_cache, 0);
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn test_execute_prefilter_mixed_filters_use_nonzero_row_group_and_cache() {
        let object_store = ObjectStore::new(Memory::default()).unwrap();
        let predicate = Predicate::new(vec![
            col("field_0").gt_eq(lit(3_u64)),
            col("ts").lt(lit(ScalarValue::TimestampMillisecond(Some(6), None))),
            col("field_0").in_list(vec![lit(3_u64), lit(4_u64)], false),
            col("tag_0").eq(lit("a")),
        ]);
        let cache = CacheStrategy::EnableAll(Arc::new(
            CacheManager::builder()
                .prefilter_result_cache_size(1024 * 1024)
                .build(),
        ));
        let (reader_builder, _) =
            prefilter_test_builder(object_store, predicate, cache.clone()).await;
        let prefilter_builder = reader_builder.prefilter_builder.as_ref().unwrap();

        for pass in 0..2 {
            let mut prefilter_ctx = prefilter_builder.build(1);
            let fetch_metrics = ParquetFetchMetrics::default();
            let fetch_metrics_ref = (pass == 1).then_some(&fetch_metrics);
            let result = execute_prefilter(
                &mut prefilter_ctx,
                &reader_builder,
                &RowGroupBuildContext {
                    row_group_idx: 1,
                    row_selection: Some(RowSelection::from(vec![
                        RowSelector::select(2),
                        RowSelector::skip(1),
                    ])),
                    fetch_metrics: fetch_metrics_ref,
                    prefetched: None,
                },
            )
            .await
            .unwrap();
            assert_eq!(result.filtered_rows, 1);
            assert_eq!(
                result.refined_selection,
                RowSelection::from(vec![RowSelector::select(1), RowSelector::skip(2),])
            );
            if pass == 1 {
                // The cached pass adds no store range count: the second pass reuses the
                // cached masks instead of reading the row group again.
                assert_eq!(fetch_metrics.data.lock().unwrap().pages_to_fetch_store, 0);
            }
        }

        let disabled = prefilter_test_builder(
            ObjectStore::new(Memory::default()).unwrap(),
            Predicate::new(vec![
                col("field_0").gt_eq(lit(3_u64)),
                col("ts").lt(lit(ScalarValue::TimestampMillisecond(Some(6), None))),
                col("field_0").in_list(vec![lit(3_u64), lit(4_u64)], false),
                col("tag_0").eq(lit("a")),
            ]),
            CacheStrategy::Disabled,
        )
        .await;
        let mut prefilter_ctx = disabled.0.prefilter_builder.as_ref().unwrap().build(1);
        let result = execute_prefilter(
            &mut prefilter_ctx,
            &disabled.0,
            &RowGroupBuildContext {
                row_group_idx: 1,
                row_selection: None,
                fetch_metrics: None,
                prefetched: None,
            },
        )
        .await
        .unwrap();
        assert_eq!(result.filtered_rows, 2);
        assert_eq!(
            result.refined_selection,
            RowSelection::from(vec![RowSelector::select(1), RowSelector::skip(2)])
        );
    }

    /// Builds a dynamic filter over `field_0` that a `HashJoin` starts as `true` and
    /// republishes with the membership of its build side.
    fn new_test_dynamic_filter() -> Arc<DynamicFilterPhysicalExpr> {
        let key = Arc::new(Column::new("field_0", 0)) as Arc<dyn PhysicalExpr>;
        Arc::new(DynamicFilterPhysicalExpr::new(
            vec![key],
            physical_lit(true),
        ))
    }

    fn publish_membership(
        handle: &Arc<DynamicFilterPhysicalExpr>,
        producer_schema: &SchemaRef,
        members: Vec<u64>,
    ) {
        let expr = col("field_0").in_list(members.into_iter().map(lit).collect(), false);
        let published = Predicate::to_physical_expr(&expr, producer_schema).unwrap();
        handle.update(published).unwrap();
    }

    async fn execute_test_prefilter(
        reader_builder: &RowGroupReaderBuilder,
        row_group_idx: usize,
    ) -> crate::sst::parquet::prefilter::PrefilterResult {
        execute_test_prefilter_with_metrics(reader_builder, row_group_idx)
            .await
            .0
    }

    /// Runs one prefilter pass over a whole row group and keeps the fetch metrics of that
    /// pass, so a test can tell a pass that read the row group from one served by the
    /// prefilter-result cache.
    async fn execute_test_prefilter_with_metrics(
        reader_builder: &RowGroupReaderBuilder,
        row_group_idx: usize,
    ) -> (
        crate::sst::parquet::prefilter::PrefilterResult,
        ParquetFetchMetrics,
    ) {
        let fetch_metrics = ParquetFetchMetrics::default();
        let prefilter_builder = reader_builder.prefilter_builder.as_ref().unwrap();
        let mut prefilter_ctx = prefilter_builder.build(row_group_idx);
        let result = execute_prefilter(
            &mut prefilter_ctx,
            reader_builder,
            &RowGroupBuildContext {
                row_group_idx,
                row_selection: None,
                fetch_metrics: Some(&fetch_metrics),
                prefetched: None,
            },
        )
        .await
        .unwrap();
        (result, fetch_metrics)
    }

    /// A dynamic filter starts as `true` and is published after the plan and the reader
    /// are constructed. Each row group snapshots the current generation when its prefilter
    /// starts, so a later publication still prunes.
    #[tokio::test(flavor = "current_thread")]
    async fn test_execute_prefilter_dynamic_filter_published_after_reader_construction() {
        let producer_schema = dynamic_producer_schema();
        let handle = new_test_dynamic_filter();
        let (reader_builder, _) = prefilter_test_builder_with(
            ObjectStore::new(Memory::default()).unwrap(),
            3,
            3,
            PageIndexPolicy::Skip,
            None,
            Predicate::with_dyn_filters(vec![], vec![handle.clone()]),
            CacheStrategy::Disabled,
        )
        .await;

        // Nothing is published yet: the placeholder keeps every row.
        let result = execute_test_prefilter(&reader_builder, 0).await;
        assert_eq!(3, result.refined_selection.row_count());
        assert_eq!(0, result.filtered_rows);

        // The build side finishes and the producer publishes its membership.
        publish_membership(&handle, &producer_schema, vec![1]);
        let result = execute_test_prefilter(&reader_builder, 0).await;
        assert_eq!(
            RowSelection::from(vec![
                RowSelector::skip(1),
                RowSelector::select(1),
                RowSelector::skip(1),
            ]),
            result.refined_selection
        );
        assert_eq!(2, result.filtered_rows);

        // The mask is never cached across generations: the next publication is evaluated
        // instead of replaying the previous result.
        publish_membership(&handle, &producer_schema, vec![2]);
        let result = execute_test_prefilter(&reader_builder, 0).await;
        assert_eq!(
            RowSelection::from(vec![RowSelector::skip(2), RowSelector::select(1)]),
            result.refined_selection
        );
        assert_eq!(2, result.filtered_rows);
    }

    /// A producer may republish while a row group's prefilter runs. Nothing proves the
    /// new expression keeps the rows the stale snapshot kept, so the mask is discarded and
    /// the incoming selection is kept: the upper filter stays authoritative.
    #[tokio::test(flavor = "current_thread")]
    async fn test_execute_prefilter_discards_dynamic_mask_after_republish() {
        let producer_schema = dynamic_producer_schema();
        let handle = new_test_dynamic_filter();
        publish_membership(&handle, &producer_schema, vec![1]);
        let (reader_builder, _) = prefilter_test_builder_with(
            ObjectStore::new(Memory::default()).unwrap(),
            3,
            3,
            PageIndexPolicy::Skip,
            None,
            Predicate::with_dyn_filters(vec![], vec![handle.clone()]),
            CacheStrategy::Disabled,
        )
        .await;

        // The row group's prefilter starts and snapshots the current generation.
        let prefilter_builder = reader_builder.prefilter_builder.as_ref().unwrap();
        let mut prefilter_ctx = prefilter_builder.build(0);
        // The producer publishes a new expression while the pass is in flight.
        publish_membership(&handle, &producer_schema, vec![2]);
        let incoming = RowSelection::from(vec![RowSelector::select(2), RowSelector::skip(1)]);
        let result = execute_prefilter(
            &mut prefilter_ctx,
            &reader_builder,
            &RowGroupBuildContext {
                row_group_idx: 0,
                row_selection: Some(incoming.clone()),
                fetch_metrics: None,
                prefetched: None,
            },
        )
        .await
        .unwrap();

        assert_eq!(incoming, result.refined_selection);
        assert_eq!(0, result.filtered_rows);
    }

    /// With the prefilter-result cache enabled, a static predicate keeps its cached mask
    /// while a producer republishes a dynamic filter.
    ///
    /// The static `ts` predicate is cacheable, so the row selection it produces is written
    /// to the cache and reused. The dynamic membership is not: each pass evaluates the
    /// generation it snapshotted, a newer publication replaces the previous membership
    /// instead of replaying a cached mask, and disabling the filter leaves no stale mask
    /// behind. Only the static mask is reused, and the rows the pass keeps stay the rows
    /// the static predicate and the current membership keep.
    #[tokio::test(flavor = "current_thread")]
    async fn test_prefilter_result_cache_keeps_static_mask_but_not_dynamic_mask() {
        let producer_schema = dynamic_producer_schema();
        let handle = new_test_dynamic_filter();
        let cache = CacheStrategy::EnableAll(Arc::new(
            CacheManager::builder()
                .prefilter_result_cache_size(1024 * 1024)
                .build(),
        ));
        // `ts >= 1` keeps the last two of the three rows, and the row group's time index
        // statistics cannot prove it, so it stays a cacheable prefilter entry. The dynamic
        // filter reads another column, so the cached static mask is the only way a later
        // pass can skip reading `ts`.
        let static_predicate =
            col("ts").gt_eq(lit(ScalarValue::TimestampMillisecond(Some(1), None)));
        let predicate = Predicate::with_dyn_filters(vec![static_predicate], vec![handle.clone()]);
        let (reader_builder, _) = prefilter_test_builder_with(
            ObjectStore::new(Memory::default()).unwrap(),
            3,
            1,
            PageIndexPolicy::Skip,
            None,
            predicate.clone(),
            cache,
        )
        .await;

        // Pass 1: membership A keeps row 1. This pass writes the static mask to the cache.
        publish_membership(&handle, &producer_schema, vec![1]);
        let (result, metrics) = execute_test_prefilter_with_metrics(&reader_builder, 0).await;
        assert_eq!(
            RowSelection::from(vec![
                RowSelector::skip(1),
                RowSelector::select(1),
                RowSelector::skip(1),
            ]),
            result.refined_selection,
            "the pass keeps the row membership A keeps"
        );
        assert_eq!(2, result.filtered_rows);
        assert!(
            metrics.data.lock().unwrap().pages_to_fetch_store > 0,
            "the first pass has to read the row group"
        );

        // Pass 2: publishing membership B keeps row 2. A pass that replayed a cached mask
        // would still keep row 1.
        publish_membership(&handle, &producer_schema, vec![2]);
        let (result, _) = execute_test_prefilter_with_metrics(&reader_builder, 0).await;
        assert_eq!(
            RowSelection::from(vec![RowSelector::skip(2), RowSelector::select(1)]),
            result.refined_selection,
            "the new membership must apply instead of the cached static-only selection"
        );
        assert_eq!(2, result.filtered_rows);

        // Pass 3: a wider membership keeps every row, so only the cached static mask
        // prunes. A stale mask of A or B would still drop row 1 or row 2.
        publish_membership(&handle, &producer_schema, vec![0, 1, 2]);
        let (result, metrics) = execute_test_prefilter_with_metrics(&reader_builder, 0).await;
        assert_eq!(
            RowSelection::from(vec![RowSelector::skip(1), RowSelector::select(2)]),
            result.refined_selection,
            "no mask of a superseded membership may survive"
        );
        assert_eq!(1, result.filtered_rows);
        assert!(
            metrics.data.lock().unwrap().pages_to_fetch_store > 0,
            "the dynamic filter still reads its column"
        );

        // Pass 4: the producer republishes its `true` placeholder, which disables the
        // dynamic filter for this row group. The pass then prunes nothing dynamically and
        // reads no page at all: the static mask comes from the cache.
        handle.update(physical_lit(true)).unwrap();
        let (result, metrics) = execute_test_prefilter_with_metrics(&reader_builder, 0).await;
        assert_eq!(
            RowSelection::from(vec![RowSelector::skip(1), RowSelector::select(2)]),
            result.refined_selection,
            "a disabled dynamic filter keeps the rows the static predicate keeps"
        );
        assert_eq!(1, result.filtered_rows);
        assert_eq!(
            0,
            metrics.data.lock().unwrap().pages_to_fetch_store,
            "the static mask must come from the cache"
        );

        // The rows those selections promise are the rows the projected reader returns.
        let (batches, _) =
            read_test_row_group(&reader_builder, 0, Some(result.refined_selection)).await;
        assert_eq!(vec![1, 2], test_field_values(&batches));

        // Control: the same predicate (the shared handle still holds the `true` placeholder)
        // without a cache reads the row group and keeps the same rows, so the pass above
        // was a cache hit rather than a skipped read.
        let (control, _) = prefilter_test_builder_with(
            ObjectStore::new(Memory::default()).unwrap(),
            3,
            1,
            PageIndexPolicy::Skip,
            None,
            predicate,
            CacheStrategy::Disabled,
        )
        .await;
        let (result, metrics) = execute_test_prefilter_with_metrics(&control, 0).await;
        assert_eq!(
            RowSelection::from(vec![RowSelector::skip(1), RowSelector::select(2)]),
            result.refined_selection
        );
        assert!(
            metrics.data.lock().unwrap().pages_to_fetch_store > 0,
            "the uncached control reads the row group"
        );
    }

    /// The prefilter of the expression a real `HashJoin` publishes keeps exactly the rows
    /// the live `batch_filter` above the same scan keeps.
    ///
    /// The published shape is what a partitioned join builds for a large build side: a
    /// hash-table lookup over the probe key per build partition, routed by
    /// `hash_repartition(key) % 2` inside a `CASE` — not a logical `IN` list. The
    /// prefilter evaluates it on the reduced projection; the filter above the scan
    /// evaluates the same expression on the projected read. Both must select the same
    /// rows of the same row group.
    #[tokio::test(flavor = "current_thread")]
    async fn test_execute_prefilter_hash_lookup_matches_upper_filter() {
        // The build side holds 1, 3 and 5; rows 0, 2 and 4 are not members.
        let build_keys = [1_u64, 3, 5];
        let handle = Arc::new(DynamicFilterPhysicalExpr::new(
            vec![Arc::new(Column::new("field_0", 3)) as Arc<dyn PhysicalExpr>],
            physical_lit(true),
        ));
        handle
            .update(partitioned_hash_join_lookup(
                &dynamic_producer_schema(),
                &build_keys,
            ))
            .unwrap();
        let published = handle.current().unwrap();
        assert!(
            published.is::<CaseExpr>(),
            "a partitioned join routes its lookups: {published}"
        );
        assert!(
            published.to_string().contains("hash_lookup")
                && published.to_string().contains("hash_repartition"),
            "the published shape must be the hash lookup a producer builds: {published}"
        );

        let (reader_builder, _) = prefilter_test_builder_with(
            ObjectStore::new(Memory::default()).unwrap(),
            6,
            1,
            PageIndexPolicy::Skip,
            None,
            Predicate::with_dyn_filters(vec![], vec![handle.clone()]),
            CacheStrategy::Disabled,
        )
        .await;

        let result = execute_test_prefilter(&reader_builder, 0).await;
        assert_eq!(
            3, result.filtered_rows,
            "the lookup must prune the rows outside the build side"
        );

        let (all_batches, _) = read_test_row_group(&reader_builder, 0, None).await;
        let (selected_batches, _) =
            read_test_row_group(&reader_builder, 0, Some(result.refined_selection)).await;

        // The upper filter evaluates the same published expression, but on the wide
        // projected batch it guards instead of the single prefilter column.
        let schema = all_batches[0].schema();
        let upper_expr = reassign_expr_columns(Arc::clone(&published), schema.as_ref()).unwrap();
        let upper_batches = all_batches
            .iter()
            .map(|batch| batch_filter(batch, &upper_expr).unwrap())
            .collect::<Vec<_>>();
        let upper_values = test_field_values(&upper_batches);
        assert_eq!(
            build_keys.to_vec(),
            upper_values,
            "the upper filter keeps exactly the build-side members"
        );
        assert_eq!(
            upper_values,
            test_field_values(&selected_batches),
            "the prefilter must keep exactly the rows the upper filter keeps"
        );
    }

    /// A multi-page row group returns the same rows for the rows a dynamic prefilter
    /// selects, and the projected reader fetches fewer bytes for them.
    ///
    /// The metrics below belong to the projected read only: `page_size_to_fetch_store` is
    /// the number of bytes of the projected columns that read covers, and
    /// `pages_to_fetch_store` the number of store ranges it requests. The saving is a
    /// projection-byte saving, not a net scan saving: this row group's filter column was
    /// already read by the prefilter pass, and store range count is not part of the claim —
    /// a partial selection can split a column into more ranges than a full read. The row
    /// counts asserted here are the rows the projected reader returns, not the rows of the
    /// filter column the prefilter decoded.
    ///
    /// The row group is large enough that the pages a partial selection skips span more
    /// than the store's fetch merge gap; below that the fetched byte ranges merge back
    /// into the whole row group whatever the selection is.
    #[tokio::test(flavor = "current_thread")]
    async fn test_execute_prefilter_dynamic_selection_saves_projected_store_bytes() {
        const ROWS: i64 = 100_000;
        const PAGE_ROWS: usize = 20_000;

        let props = WriterProperties::builder()
            .set_data_page_row_count_limit(PAGE_ROWS)
            .set_write_batch_size(8192)
            .build();
        let producer_schema = dynamic_producer_schema();
        let handle = new_test_dynamic_filter();
        // Only the first row of the row group survives the producer's membership.
        publish_membership(&handle, &producer_schema, vec![0]);
        let (reader_builder, _) = prefilter_test_builder_with(
            ObjectStore::new(Memory::default()).unwrap(),
            ROWS,
            1,
            // Translating a row selection into byte ranges needs the offset index.
            PageIndexPolicy::Optional,
            Some(props),
            Predicate::with_dyn_filters(vec![], vec![handle.clone()]),
            CacheStrategy::Disabled,
        )
        .await;
        assert_eq!(
            ROWS as usize,
            reader_builder.parquet_meta.row_group(0).num_rows() as usize
        );
        assert!(
            reader_builder.parquet_meta.offset_index().is_some(),
            "the row selection can only skip pages with the offset index"
        );
        assert!(
            reader_builder
                .parquet_meta
                .row_group(0)
                .columns()
                .iter()
                .any(|column| column.num_values() as usize > PAGE_ROWS),
            "the row group must span several pages"
        );

        let result = execute_test_prefilter(&reader_builder, 0).await;
        assert_eq!(
            RowSelection::from(vec![
                RowSelector::select(1),
                RowSelector::skip(ROWS as usize - 1),
            ]),
            result.refined_selection
        );

        let (all_batches, all_metrics) = read_test_row_group(&reader_builder, 0, None).await;
        let (selected_batches, selected_metrics) =
            read_test_row_group(&reader_builder, 0, Some(result.refined_selection)).await;

        // The selected read returns exactly the rows of the full read that the producer
        // keeps.
        let all_values = test_field_values(&all_batches);
        assert_eq!(
            (0..ROWS).map(|value| value as u64).collect::<Vec<_>>(),
            all_values
        );
        assert_eq!(
            vec![0],
            test_field_values(&selected_batches),
            "the row selection must not change the rows the projected reader returns"
        );

        let all = all_metrics.data.lock().unwrap().clone();
        let selected = selected_metrics.data.lock().unwrap().clone();
        assert!(
            all.page_size_to_fetch_store > 0,
            "the control read must fetch projected bytes from the store"
        );
        // Store range count (`pages_to_fetch_store`) is deliberately not asserted: a
        // partial selection can request more ranges than a full read, because one range
        // per column can become one range per page.
        //
        // Projection-byte savings: the projected read covers fewer bytes, because the
        // selection drops the pages of the rows the producer rejects.
        assert!(
            selected.page_size_to_fetch_store < all.page_size_to_fetch_store,
            "selected {} bytes vs all {} bytes",
            selected.page_size_to_fetch_store,
            all.page_size_to_fetch_store
        );
    }

    /// Reads one row group of the projected columns through the projected reader and
    /// returns its batches with the fetch metrics of exactly that read.
    async fn read_test_row_group(
        reader_builder: &RowGroupReaderBuilder,
        row_group_idx: usize,
        row_selection: Option<RowSelection>,
    ) -> (Vec<RecordBatch>, ParquetFetchMetrics) {
        let fetch_metrics = ParquetFetchMetrics::default();
        let mut stream = reader_builder
            .build_with_projection(
                row_group_idx,
                row_selection,
                reader_builder.projection.mask.clone(),
                Some(&fetch_metrics),
                None,
            )
            .await
            .unwrap();
        let mut batches = Vec::new();
        while let Some(batch) = stream.next().await {
            batches.push(batch.unwrap());
        }

        (batches, fetch_metrics)
    }

    fn test_field_values(batches: &[RecordBatch]) -> Vec<u64> {
        batches
            .iter()
            .flat_map(|batch| {
                batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<UInt64Array>()
                    .unwrap()
                    .values()
                    .to_vec()
            })
            .collect()
    }

    #[test]
    fn test_skip_prefilter_for_json_get() -> WhateverResult<()> {
        fn json_get_expr(base: Expr, path: &str) -> Expr {
            let json_get = JsonGetWithType::udf();
            Expr::ScalarFunction(ScalarFunction::new_udf(json_get, vec![base, lit(path)]))
        }

        let metadata = Arc::new(sst_region_metadata());
        let format = FlatReadFormat::new(
            metadata.clone(),
            ReadColumns::new(metadata.column_metadatas.iter().map(|c| c.column_id)),
            None,
            "test",
            true,
        )?;
        let new_filter =
            |expr: Expr| PhysicalFilterContext::new_opt(&metadata, None, &format, &expr);

        let json_get = || json_get_expr(col("field_0"), "a.b");

        let regular_expr = col("field_0").is_null();
        assert!(new_filter(regular_expr).is_some());

        let is_null = json_get().is_null();
        assert!(new_filter(is_null).is_none());

        let is_not_null = json_get().is_not_null();
        assert!(new_filter(is_not_null).is_none());

        let in_list = json_get().in_list(vec![lit("value")], false);
        assert!(new_filter(in_list).is_none());

        let in_list_nested = col("field_0").in_list(vec![json_get()], false);
        assert!(new_filter(in_list_nested).is_none());

        let between = json_get().between(lit(1_u64), lit(10_u64));
        assert!(new_filter(between).is_none());

        let between_nested = col("field_0").between(json_get(), lit(10_u64));
        assert!(new_filter(between_nested).is_none());

        Ok(())
    }

    /// A physical prefilter expr must be dropped when the column's file type
    /// differs from the expected type (e.g. an old-unit SST after the time
    /// index unit was widened): evaluating the expected-unit literals against
    /// the file's column raises a cross-unit comparison error.
    #[test]
    fn test_physical_filter_dropped_on_file_type_mismatch() {
        let file_metadata: RegionMetadataRef = Arc::new(sst_region_metadata());
        // The region metadata after widening the `ts` unit to microsecond.
        let mut expected = (*file_metadata).clone();
        for column in expected.column_metadatas.iter_mut() {
            if column.column_schema.name == "ts" {
                column.column_schema.data_type = ConcreteDataType::timestamp_microsecond_datatype();
            }
        }
        let expected = Arc::new(expected);

        let format = FlatReadFormat::new(
            file_metadata.clone(),
            ReadColumns::new(file_metadata.column_metadatas.iter().map(|c| c.column_id)),
            None,
            "test",
            true,
        )
        .unwrap();

        let between = col("ts").between(
            lit(ScalarValue::TimestampMicrosecond(Some(1_000_000), None)),
            lit(ScalarValue::TimestampMicrosecond(Some(2_000_000), None)),
        );
        // Same type: the prefilter is kept.
        assert!(
            PhysicalFilterContext::new_opt(&file_metadata, Some(&file_metadata), &format, &between)
                .is_some()
        );
        // Widened unit: the prefilter is dropped.
        assert!(
            PhysicalFilterContext::new_opt(&file_metadata, Some(&expected), &format, &between)
                .is_none()
        );
    }

    #[tokio::test]
    async fn test_json2_utf8_sst_decodes_as_views() -> Result<(), Box<dyn std::error::Error>> {
        let text = "a string longer than twelve bytes";
        let root = StructArray::from(vec![(
            Arc::new(Field::new("message", DataType::Utf8, true)),
            Arc::new(StringArray::from(vec![text, "short"])) as ArrayRef,
        )]);
        let (metadata, batch) =
            new_json2_record_batch_with_settings(JsonSettings::default(), root)?;
        let schema = json2_string_schema(batch.schema_ref(), JsonStringEncoding::Utf8)
            .ok_or("expected a JSON2 string field")?;
        let mut columns = batch.columns().to_vec();
        columns[0] = cast(batch.column(0), schema.field(0).data_type())?;
        let batch = RecordBatch::try_new(schema, columns)?;
        assert_eq!(
            batch.column(0).as_struct()["message"]
                .as_string::<i32>()
                .value(0),
            text
        );
        let props = WriterProperties::builder()
            .set_key_value_metadata(Some(vec![KeyValue::new(
                PARQUET_METADATA_KEY.to_string(),
                metadata.to_json()?,
            )]))
            .build();
        let mut writer = ArrowWriter::try_new(Vec::new(), batch.schema(), Some(props))?;
        writer.write(&batch)?;
        let store = ObjectStore::new(Memory::default())?;
        let handle = sst_file_handle(1, 2);
        let path = handle.file_path("json2", PathType::Bare);
        store.write(&path, writer.into_inner()?).await?;

        for compaction in [false, true] {
            let mut reader = ParquetReaderBuilder::new(
                "json2".into(),
                PathType::Bare,
                handle.clone(),
                store.clone(),
            )
            .compaction(compaction)
            .build()
            .await?
            .ok_or("missing SST reader")?;
            let decoded = reader.next_record_batch().await?.ok_or("missing batch")?;
            let messages = decoded.column(0).as_struct()["message"].as_string_view();
            assert_eq!(messages.value(0), text);
            assert_eq!(messages.value(1), "short");
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_compaction_json2_read_captures_remainder_shapes()
    -> Result<(), Box<dyn std::error::Error>> {
        // The file keeps every path in its Variant remainder; the compaction target promotes
        // `a`, so the read re-encodes both rows and can capture their remainder shapes.
        let source_settings = JsonSettings::try_new(vec![], Some(0))?;
        let values = [
            serde_json::json!({"a": 1, "nested": {"y": true}}),
            serde_json::json!({"a": 2, "nested": {"y": false}}),
        ];
        let mut column_schema =
            ColumnSchema::new("j", ConcreteDataType::json2(JsonNativeType::object()), true);
        column_schema.with_extension_type(&Json2ExtensionType::new(Arc::new(JsonMetadata::new(
            source_settings.clone(),
        ))));
        let mut metadata = RegionMetadataBuilder::new(RegionId::new(1024, 0));
        metadata
            .push_column_metadata(ColumnMetadata {
                column_schema: column_schema.clone(),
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
        let metadata = Arc::new(metadata.build()?);

        let mut builder = column_schema.create_mutable_vector(values.len());
        for value in &values {
            let encoded = source_settings.encode(value.clone())?;
            builder.try_push_value_ref(&encoded.as_value_ref())?;
        }
        let physical = builder.to_vector().to_arrow_array();
        let mut options = FlatSchemaOptions::default();
        options
            .concretized_json_types
            .insert("j".to_string(), physical.data_type().clone());
        let mut keys = BinaryDictionaryBuilder::<UInt32Type>::new();
        keys.append(b"series")?;
        keys.append(b"series")?;
        let batch = RecordBatch::try_new(
            to_flat_sst_arrow_schema(&metadata, &options),
            vec![
                physical,
                Arc::new(TimestampMillisecondArray::from(vec![1, 2])),
                Arc::new(keys.finish()),
                Arc::new(UInt64Array::from_value(1, 2)),
                Arc::new(UInt8Array::from_value(OpType::Put as u8, 2)),
            ],
        )?;
        let props = WriterProperties::builder()
            .set_key_value_metadata(Some(vec![KeyValue::new(
                PARQUET_METADATA_KEY.to_string(),
                metadata.to_json()?,
            )]))
            .build();
        let mut writer = ArrowWriter::try_new(Vec::new(), batch.schema(), Some(props))?;
        writer.write(&batch)?;
        let store = ObjectStore::new(Memory::default())?;
        let handle = sst_file_handle(1, 2);
        let path = handle.file_path("json2", PathType::Bare);
        store.write(&path, writer.into_inner()?).await?;

        let target_layout = JsonSettings::try_new(
            vec![JsonTypeHint {
                path: vec!["a".to_string()],
                data_type: ConcreteDataType::int64_datatype(),
                inverted_index: false,
                skipping_index: None,
                fulltext_index: None,
            }],
            Some(0),
        )?;
        let targets = |target_layout: &JsonSettings, capture_shape| {
            let targets: Json2RewriteTargets = Arc::new(BTreeMap::from([(
                0,
                Json2TargetLayout {
                    extension_metadata: serde_json::to_string(&JsonMetadata::new(
                        source_settings.clone(),
                    ))
                    .unwrap(),
                    target_layout: target_layout.clone(),
                    capture_shape,
                },
            )]));
            targets
        };
        // Re-encoding captures shapes; an unchanged source layout gets unknown shapes instead.
        for (target, capture, has_captured_shapes) in [
            (target_layout.clone(), false, false),
            (target_layout.clone(), true, true),
            (source_settings.clone(), true, false),
        ] {
            let mut reader = ParquetReaderBuilder::new(
                "json2".into(),
                PathType::Bare,
                handle.clone(),
                store.clone(),
            )
            .compaction(true)
            .json2_rewrite_targets(targets(&target, capture))
            .build()
            .await?
            .ok_or("missing SST reader")?;
            let decoded = reader.next_record_batch().await?.ok_or("missing batch")?;
            let plain_type = json2_physical_data_type(&target);
            let expected = if capture {
                shaped_layout(plain_type)
            } else {
                plain_type
            };
            assert_eq!(
                &expected,
                decoded.schema_ref().field_with_name("j")?.data_type(),
                "target: {target:?}, capture: {capture}"
            );

            let column = decoded.column_by_name("j").ok_or("missing column")?;
            let root = column.as_any().downcast_ref::<StructArray>().unwrap();
            assert_eq!(values.len(), root.len());
            let shapes = remainder_shape(root);
            assert_eq!(shapes.is_some(), capture);
            if let Some(shapes) = shapes {
                assert_eq!(
                    if has_captured_shapes { 0 } else { root.len() },
                    shapes.null_count()
                );
            }
            let mut fast = PathIndexBuilder::new(0, 1, None).unwrap();
            let (complete, stats) = fast.push_rows(root, root.len());
            assert!(complete);
            let mut reference = PathIndexBuilder::new(0, 1, None).unwrap();
            for row in 0..root.len() {
                reference.push_row(root, row).expect("expected known paths");
            }
            let fast_blob = fast.finish().unwrap();
            let reference_blob = reference.finish().unwrap();
            let fast = Directory::parse(&fast_blob, 0, root.len() as u64).unwrap();
            let reference = Directory::parse(&reference_blob, 0, root.len() as u64).unwrap();
            for path in [
                vec![Edge::Field("nested")],
                vec![Edge::Field("nested"), Edge::Field("y")],
                vec![Edge::Field("missing")],
            ] {
                assert_eq!(fast.lookup(&path), reference.lookup(&path));
            }
            assert_eq!(
                Some(std::iter::once(0..root.len() as u64).collect()),
                fast.lookup(&[Edge::Field("nested"), Edge::Field("y")])
            );
            if has_captured_shapes {
                assert_eq!(values.len(), stats.shaped_rows);
                assert_eq!(0, stats.fallback_rows);
                assert!(stats.shape_bytes > 0);
            } else {
                assert_eq!(0, stats.shaped_rows);
                assert_eq!(values.len(), stats.fallback_rows);
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_nested_projection_reads_partial_json2_physical_fields() -> WhateverResult<()> {
        // Write a full JSON2-like Arrow struct:
        // j: { a: { x: int, y: string }, b: string }.
        // The test later requests only j.a.x and verifies that the physical Parquet projection
        // does not materialize j.a.y or j.b.

        let xy_fields = Fields::from(vec![
            Arc::new(Field::new("x", DataType::Int64, true)),
            Arc::new(Field::new("y", DataType::Utf8, true)),
        ]);
        let a_field = Arc::new(Field::new("a", DataType::Struct(xy_fields.clone()), true));
        let b_field = Arc::new(Field::new("b", DataType::Utf8, true));
        let json_fields = Fields::from(vec![a_field, b_field]);
        let json_field = Field::new("j", DataType::Struct(json_fields.clone()), true)
            .with_extension_type(Json2ExtensionType::default());
        let schema = Arc::new(Schema::new(vec![json_field]));

        let a_array = Arc::new(StructArray::new(
            xy_fields,
            vec![
                Arc::new(Int64Array::from_iter_values([1, 2, 3])) as ArrayRef,
                Arc::new(StringArray::from_iter_values(["x1", "x2", "x3"])) as ArrayRef,
            ],
            None,
        )) as ArrayRef;
        let b_array = Arc::new(StringArray::from_iter_values(["b1", "b2", "b3"])) as ArrayRef;
        let j_array =
            Arc::new(StructArray::new(json_fields, vec![a_array, b_array], None)) as ArrayRef;
        let columns = vec![j_array];

        let batch = RecordBatch::try_new(schema, columns).map_err(|e| e.to_string())?;

        // Persist the complete nested schema to an in-memory Parquet file so the projection is
        // exercised through parquet-rs rather than a mock.

        let object_store = ObjectStore::new(Memory::default()).map_err(|e| e.to_string())?;
        let file_handle = sst_file_handle(0, 1);
        let file_path = file_handle.file_path("test_table", PathType::Bare);

        let mut parquet_bytes = Vec::new();
        ArrowWriter::try_new(&mut parquet_bytes, batch.schema(), None)
            .and_then(|mut w| {
                w.write(&batch)?;
                Ok(w)
            })
            .and_then(|w| w.close())
            .map_err(|e| e.to_string())?;
        let file_size = parquet_bytes.len() as u64;
        object_store
            .write(&file_path, parquet_bytes)
            .await
            .map_err(|e| e.to_string())?;

        let mut cache_metrics = MetadataCacheMetrics::default();
        let loader = MetadataLoader::new(object_store.clone(), &file_path, file_size);
        let parquet_meta = loader.load(&mut cache_metrics).await?;
        let parquet_schema = parquet_meta.file_metadata().schema_descr();
        assert_eq!(3, parquet_schema.num_columns());

        // Ask Parquet to read only the deepest requested JSON2 path. This should select the single
        // leaf j.a.x and avoid both sibling leaves j.a.y and j.b.

        let projection =
            ParquetReadColumns::from_deduped(vec![ParquetReadColumn::new(0).with_nested_paths(
                vec![vec!["j".to_string(), "a".to_string(), "x".to_string()]],
            )]);
        let projection_plan =
            build_projection_plan(&projection, parquet_schema, batch.schema_ref()).unwrap();
        assert_eq!(vec![true], projection_plan.projected_root_presence);
        assert_eq!(
            projection_plan.mask,
            ProjectionMask::leaves(parquet_schema, vec![0])
        );

        // Read through the low-level stream directly.

        let arrow_metadata =
            ArrowReaderMetadata::try_new(Arc::new(parquet_meta), ArrowReaderOptions::new())
                .map_err(|e| e.to_string())?;
        let fetcher = SstParquetRangeFetcher::new(
            file_handle.file_id(),
            file_path.clone(),
            object_store,
            CacheStrategy::Disabled,
            None,
        );
        let mut stream = build_sst_parquet_record_batch_stream(
            arrow_metadata,
            0,
            None,
            projection_plan.mask,
            fetcher,
            file_path,
            1024,
        )?;

        let Some(batch) = stream.next().await.transpose()? else {
            unreachable!()
        };
        let expected = r#"
+-------------+
| j           |
+-------------+
| {a: {x: 1}} |
| {a: {x: 2}} |
| {a: {x: 3}} |
+-------------+
"#;
        assert_eq!(batch.pretty_print(), expected.trim());
        Ok(())
    }

    #[tokio::test]
    async fn test_path_bloom_reader_respects_skip_fields() {
        use datatypes::extension::json::JSON2_REMAINDER_FIELD_NAME;
        use datatypes::schema::SkippingIndexOptions;
        use datatypes::types::json_type::JsonNativeType;
        use parquet::variant::json_to_variant;
        use puffin::puffin_manager::{PuffinManager, PuffinWriter};

        use crate::access_layer::RegionFilePathFactory;
        use crate::sst::file::{FileMeta, IndexType, RegionFileId, RegionIndexId};
        use crate::sst::index::bloom_filter::applier::BloomFilterIndexApplierBuilder;
        use crate::sst::index::bloom_filter::creator::BloomFilterIndexer;
        use crate::sst::index::bloom_filter::creator::tests::{
            mock_object_store, mock_region_metadata, new_intm_mgr,
        };
        use crate::sst::index::json_path::required_paths;
        use crate::sst::index::puffin_manager::PuffinManagerFactory;
        use crate::test_util::new_noop_file_purger;

        let (dir, factory) = PuffinManagerFactory::new_for_test_async("path_bloom_reader_").await;
        let mut metadata = (*mock_region_metadata()).clone();
        let column = &mut metadata.column_metadatas[2].column_schema;
        column.data_type = ConcreteDataType::json2(JsonNativeType::object());
        column.unset_skipping_options().unwrap();
        column
            .set_path_index_options(
                &SkippingIndexOptions::new(1, 0.01, Default::default()).unwrap(),
            )
            .unwrap();
        let metadata = Arc::new(metadata);
        let json: ArrayRef = Arc::new(StringArray::from(vec![
            Some(r#"{"a":1}"#),
            Some("{}"),
            Some("{}"),
            Some(r#"{"a":2}"#),
        ]));
        let variant = json_to_variant(&json).unwrap();
        let root: ArrayRef = Arc::new(StructArray::new(
            vec![Arc::new(
                variant
                    .field(JSON2_REMAINDER_FIELD_NAME)
                    .with_nullable(true),
            )]
            .into(),
            vec![Arc::new(variant.into_inner())],
            None,
        ));
        let field = Field::new("field_u64", root.data_type().clone(), true)
            .with_extension_type(Json2ExtensionType::default());
        let file_schema = Arc::new(Schema::new(vec![field]));
        let batch = RecordBatch::try_new(file_schema.clone(), vec![root]).unwrap();
        let mut bytes = Vec::new();
        let mut parquet_writer =
            ArrowWriter::try_new(&mut bytes, file_schema.clone(), None).unwrap();
        parquet_writer.write(&batch.slice(0, 1)).unwrap();
        parquet_writer.flush().unwrap();
        parquet_writer.write(&batch.slice(1, 3)).unwrap();
        parquet_writer.close().unwrap();
        let parquet_meta = ParquetMetaDataReader::new()
            .parse_and_finish(&bytes::Bytes::from(bytes))
            .unwrap();
        let decoded_schema = parquet_to_arrow_schema(
            parquet_meta.file_metadata().schema_descr(),
            parquet_meta.file_metadata().key_value_metadata(),
        )
        .unwrap();

        let file_id = FileId::random();
        let mut indexer = BloomFilterIndexer::new(
            file_id,
            &metadata,
            new_intm_mgr(dir.path().to_string_lossy()).await,
            None,
        )
        .unwrap()
        .unwrap();
        indexer.update_flat(&batch).await.unwrap();
        let object_store = mock_object_store();
        let manager = factory.build(
            object_store.clone(),
            RegionFilePathFactory::new("path_reader".into(), PathType::Bare),
        );
        let index_id = RegionIndexId::new(RegionFileId::new(metadata.region_id, file_id), 0);
        let mut writer = manager.writer(&index_id).await.unwrap();
        indexer.finish(&mut writer).await.unwrap();
        let index_file_size = writer.finish().await.unwrap();
        let expr = Expr::ScalarFunction(ScalarFunction::new_udf(
            JsonGetWithType::udf(),
            vec![col("field_u64"), lit("$.a")],
        ))
        .is_not_null();
        let condition = required_paths(&[expr], &metadata).unwrap();
        let applier = BloomFilterIndexApplierBuilder::new(
            "path_reader".into(),
            PathType::Bare,
            object_store.clone(),
            &metadata,
            factory,
        )
        .with_path_condition(Some(condition))
        .build(&[])
        .unwrap()
        .unwrap();
        let file = FileHandle::new(
            FileMeta {
                region_id: metadata.region_id,
                file_id,
                available_indexes: smallvec::smallvec![IndexType::BloomFilterIndex],
                json_path_set_bloom_columns: vec![3],
                index_file_size,
                ..Default::default()
            },
            new_noop_file_purger(),
        );
        let builder =
            ParquetReaderBuilder::new("path_reader".into(), PathType::Bare, file, object_store)
                .bloom_filter_index_appliers([None, Some(Arc::new(applier))]);
        for (skip_fields, expected_rows) in [(true, 4), (false, 2)] {
            let mut output = exact_row_selection(&RoaringBitmap::from_iter(0..4), &parquet_meta);
            let mut metrics = ReaderFilterMetrics::default();
            builder
                .prune_row_groups_by_path_index(
                    &metadata,
                    &parquet_meta,
                    &decoded_schema,
                    &mut output,
                    &mut metrics,
                    skip_fields,
                )
                .await;
            assert_eq!(output.row_count(), expected_rows);
            if !skip_fields {
                assert_eq!(output.get(1).unwrap().row_count(), 1);
            }
        }
    }

    #[tokio::test]
    async fn test_path_index_reader_handles_nonuniform_row_groups() {
        use datatypes::extension::json::JSON2_REMAINDER_FIELD_NAME;
        use datatypes::schema::SkippingIndexOptions;
        use parquet::variant::json_to_variant;
        use puffin::puffin_manager::{PuffinManager, PuffinWriter};

        use crate::access_layer::RegionFilePathFactory;
        use crate::sst::file::{FileMeta, IndexType, RegionFileId, RegionIndexId};
        use crate::sst::index::bloom_filter::applier::BloomFilterIndexApplierBuilder;
        use crate::sst::index::bloom_filter::creator::BloomFilterIndexer;
        use crate::sst::index::bloom_filter::creator::tests::{mock_object_store, new_intm_mgr};
        use crate::sst::index::json_path::required_paths;
        use crate::sst::index::puffin_manager::PuffinManagerFactory;
        use crate::test_util::new_noop_file_purger;

        let (dir, factory) = PuffinManagerFactory::new_for_test_async("path_nonuniform_").await;
        let mut json_schema =
            ColumnSchema::new("j", ConcreteDataType::json2(JsonNativeType::object()), true);
        json_schema.with_extension_type(&Json2ExtensionType::default());
        json_schema
            .set_path_index_options(
                &SkippingIndexOptions::new(1, 0.01, Default::default()).unwrap(),
            )
            .unwrap();
        let mut region_builder = RegionMetadataBuilder::new(RegionId::new(1, 2));
        region_builder
            .push_column_metadata(ColumnMetadata {
                column_schema: json_schema,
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
        let metadata = Arc::new(region_builder.build().unwrap());
        let object_store = mock_object_store();
        let table_dir = "path_nonuniform";

        for lengths in [[3, 5, 2], [5, 3, 2], [3, 3, 2]] {
            let hits = [0, lengths[0] + lengths[1] - 1, lengths[0] + lengths[1]];
            let json: ArrayRef = Arc::new(StringArray::from(
                (0..lengths.iter().sum())
                    .map(|row| {
                        if hits.contains(&row) {
                            r#"{"a":1}"#
                        } else {
                            "{}"
                        }
                    })
                    .collect::<Vec<_>>(),
            ));
            let variant = json_to_variant(&json).unwrap();
            let root: ArrayRef = Arc::new(StructArray::new(
                vec![Arc::new(
                    variant
                        .field(JSON2_REMAINDER_FIELD_NAME)
                        .with_nullable(true),
                )]
                .into(),
                vec![Arc::new(variant.into_inner())],
                None,
            ));
            let mut options = crate::sst::FlatSchemaOptions::default();
            options
                .concretized_json_types
                .insert("j".into(), root.data_type().clone());
            let schema = crate::sst::to_flat_sst_arrow_schema(&metadata, &options);
            let rows = lengths.iter().sum::<usize>();
            let columns = schema
                .fields()
                .iter()
                .map(|field| match field.name().as_str() {
                    "j" => root.clone(),
                    "ts" => Arc::new(TimestampMillisecondArray::from_iter_values(0..rows as i64))
                        as ArrayRef,
                    "__primary_key" => json_leaf_dictionary_pk(rows),
                    "__sequence" => Arc::new(UInt64Array::from_value(1, rows)) as ArrayRef,
                    "__op_type" => {
                        Arc::new(UInt8Array::from_value(OpType::Put as u8, rows)) as ArrayRef
                    }
                    other => panic!("unexpected column {other}"),
                })
                .collect();
            let batch = RecordBatch::try_new(schema, columns).unwrap();
            let props = WriterProperties::builder()
                .set_key_value_metadata(Some(vec![KeyValue::new(
                    PARQUET_METADATA_KEY.to_string(),
                    metadata.to_json().unwrap(),
                )]))
                .build();
            let mut bytes = Vec::new();
            let mut writer = ArrowWriter::try_new(&mut bytes, batch.schema(), Some(props)).unwrap();
            let mut offset = 0;
            for &len in &lengths {
                writer.write(&batch.slice(offset, len)).unwrap();
                writer.flush().unwrap();
                offset += len;
            }
            writer.close().unwrap();
            let file_size = bytes.len() as u64;
            let file_id = FileId::random();
            let index_id = RegionIndexId::new(RegionFileId::new(metadata.region_id, file_id), 0);
            let manager = factory.build(
                object_store.clone(),
                RegionFilePathFactory::new(table_dir.into(), PathType::Bare),
            );
            let mut indexer = BloomFilterIndexer::new(
                file_id,
                &metadata,
                new_intm_mgr(dir.path().to_string_lossy()).await,
                None,
            )
            .unwrap()
            .unwrap();
            indexer.update_flat(&batch).await.unwrap();
            let mut writer = manager.writer(&index_id).await.unwrap();
            indexer.finish(&mut writer).await.unwrap();
            let index_file_size = writer.finish().await.unwrap();
            let file = FileHandle::new(
                FileMeta {
                    region_id: metadata.region_id,
                    file_id,
                    file_size,
                    index_file_size,
                    available_indexes: smallvec::smallvec![IndexType::BloomFilterIndex],
                    json_path_set_bloom_columns: vec![0],
                    ..Default::default()
                },
                new_noop_file_purger(),
            );
            let file_path = file.file_path(table_dir, PathType::Bare);
            object_store.write(&file_path, bytes).await.unwrap();
            let expr = Expr::ScalarFunction(ScalarFunction::new_udf(
                JsonGetWithType::udf(),
                vec![col("j"), lit("$.a")],
            ))
            .is_not_null();
            let condition = required_paths(std::slice::from_ref(&expr), &metadata).unwrap();
            let applier = BloomFilterIndexApplierBuilder::new(
                table_dir.into(),
                PathType::Bare,
                object_store.clone(),
                &metadata,
                factory.clone(),
            )
            .with_path_condition(Some(condition))
            .build(&[])
            .unwrap()
            .unwrap();
            let projection = ReadColumns::new([0, 1])
                .with_json_target_types(BTreeMap::from([(0, JsonNativeType::Variant)]));
            let applier = Arc::new(applier);
            let make_builder = |file| {
                ParquetReaderBuilder::new(
                    table_dir.into(),
                    PathType::Bare,
                    file,
                    object_store.clone(),
                )
                .expected_metadata(Some(metadata.clone()))
                .projection(Some(projection.clone()))
                .predicate(Some(Predicate::new(vec![expr.clone()])))
                .enable_predicate_prefilter(false)
                .bloom_filter_index_appliers([None, Some(applier.clone())])
            };
            let builder = make_builder(file);
            if lengths == [5, 3, 2] {
                let proven = make_builder(builder.file_handle.clone()).proven_rows(Some(
                    ProvenRows::Exact(Arc::new(RoaringBitmap::from_iter([1, 8]))),
                ));
                let mut reader = proven.build().await.unwrap().unwrap();
                let mut batches = Vec::new();
                while let Some(batch) = reader.next_record_batch().await.unwrap() {
                    batches.push(batch);
                }
                assert_eq!(json_leaf_row_timestamps(&batches), vec![8]);
            }
            let mut reader = builder.build().await.unwrap().unwrap();
            let mut batches = Vec::new();
            while let Some(batch) = reader.next_record_batch().await.unwrap() {
                batches.push(batch);
            }
            assert_eq!(
                json_leaf_row_timestamps(&batches),
                hits.map(|row| row as i64),
                "row groups {lengths:?}"
            );

            if lengths == [3, 5, 2] {
                // An absent or unreadable index must retain all rows, as must skip-fields.
                for (indexed, skip_fields) in [(false, false), (true, true), (true, false)] {
                    let mut file_meta = builder.file_handle.meta_ref().clone();
                    if !indexed {
                        file_meta.json_path_set_bloom_columns.clear();
                        file_meta.available_indexes.clear();
                    } else if !skip_fields {
                        file_meta.index_version += 1; // No Puffin exists at this version.
                    }
                    let mut fallback =
                        make_builder(FileHandle::new(file_meta, new_noop_file_purger()));
                    if skip_fields {
                        fallback.pre_filter_mode = PreFilterMode::SkipFields;
                    }
                    let mut reader = fallback.build().await.unwrap().unwrap();
                    let mut batches = Vec::new();
                    while let Some(batch) = reader.next_record_batch().await.unwrap() {
                        batches.push(batch);
                    }
                    assert_eq!(
                        json_leaf_row_timestamps(&batches),
                        (0..rows as i64).collect::<Vec<_>>()
                    );
                }
            }
        }
    }

    #[tokio::test]
    async fn test_reader_nonuniform_without_path_condition_and_empty_group() {
        use datatypes::extension::json::JSON2_REMAINDER_FIELD_NAME;
        use datatypes::schema::SkippingIndexOptions;
        use parquet::arrow::arrow_writer::compute_leaves;
        use parquet::variant::json_to_variant;
        use puffin::puffin_manager::{PuffinManager, PuffinWriter};

        use crate::access_layer::RegionFilePathFactory;
        use crate::sst::file::{FileMeta, IndexType, RegionFileId, RegionIndexId};
        use crate::sst::index::bloom_filter::applier::BloomFilterIndexApplierBuilder;
        use crate::sst::index::bloom_filter::creator::BloomFilterIndexer;
        use crate::sst::index::bloom_filter::creator::tests::{mock_object_store, new_intm_mgr};
        use crate::sst::index::json_path::required_paths;
        use crate::sst::index::puffin_manager::PuffinManagerFactory;
        use crate::test_util::new_noop_file_purger;
        use crate::test_util::sst_util::new_primary_key;

        let (dir, factory) = PuffinManagerFactory::new_for_test_async("nonuniform_no_path_").await;
        let mut json_schema =
            ColumnSchema::new("j", ConcreteDataType::json2(JsonNativeType::object()), true);
        json_schema.with_extension_type(&Json2ExtensionType::default());
        json_schema
            .set_path_index_options(
                &SkippingIndexOptions::new(1, 0.01, Default::default()).unwrap(),
            )
            .unwrap();
        let mut tag_schema = ColumnSchema::new("tag", ConcreteDataType::string_datatype(), true);
        tag_schema
            .set_skipping_options(&SkippingIndexOptions::new(1, 0.01, Default::default()).unwrap())
            .unwrap();
        let mut region = RegionMetadataBuilder::new(RegionId::new(1, 2));
        region
            .push_column_metadata(ColumnMetadata {
                column_schema: tag_schema,
                semantic_type: SemanticType::Tag,
                column_id: 0,
            })
            .push_column_metadata(ColumnMetadata {
                column_schema: json_schema,
                semantic_type: SemanticType::Field,
                column_id: 1,
            })
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new(
                    "ts",
                    ConcreteDataType::timestamp_millisecond_datatype(),
                    false,
                ),
                semantic_type: SemanticType::Timestamp,
                column_id: 2,
            })
            .primary_key(vec![0]);
        let metadata = Arc::new(region.build().unwrap());
        let object_store = mock_object_store();
        let table_dir = "nonuniform_no_path";
        let cache = CacheStrategy::EnableAll(Arc::new(
            CacheManager::builder()
                .index_result_cache_size(1024 * 1024)
                .build(),
        ));
        for lengths in [
            &[5, 3, 2][..],
            &[3, 5, 2],
            &[0, 3],
            &[3, 0, 2],
            &[3, 2, 0],
            &[3, 3, 2],
        ] {
            let rows = lengths.iter().sum::<usize>();
            let json: ArrayRef = Arc::new(StringArray::from(vec![r#"{"a":1}"#; rows]));
            let variant = json_to_variant(&json).unwrap();
            let root: ArrayRef = Arc::new(StructArray::new(
                vec![Arc::new(
                    variant
                        .field(JSON2_REMAINDER_FIELD_NAME)
                        .with_nullable(true),
                )]
                .into(),
                vec![Arc::new(variant.into_inner())],
                None,
            ));
            let mut options = crate::sst::FlatSchemaOptions::default();
            options
                .concretized_json_types
                .insert("j".into(), root.data_type().clone());
            let schema = crate::sst::to_flat_sst_arrow_schema(&metadata, &options);
            let mut tags = StringDictionaryBuilder::<UInt32Type>::new();
            let mut keys = BinaryDictionaryBuilder::<UInt32Type>::new();
            let pk = new_primary_key(&["x"]);
            for _ in 0..rows {
                tags.append_value("x");
                keys.append(&pk).unwrap();
            }
            let tags: ArrayRef = Arc::new(tags.finish());
            let keys: ArrayRef = Arc::new(keys.finish());
            let columns = schema
                .fields()
                .iter()
                .map(|field| match field.name().as_str() {
                    "tag" => tags.clone(),
                    "j" => root.clone(),
                    "ts" => Arc::new(TimestampMillisecondArray::from_iter_values(0..rows as i64))
                        as ArrayRef,
                    "__primary_key" => keys.clone(),
                    "__sequence" => Arc::new(UInt64Array::from_value(1, rows)) as ArrayRef,
                    "__op_type" => {
                        Arc::new(UInt8Array::from_value(OpType::Put as u8, rows)) as ArrayRef
                    }
                    other => panic!("unexpected column {other}"),
                })
                .collect();
            let batch = RecordBatch::try_new(schema, columns).unwrap();
            let props = WriterProperties::builder()
                .set_statistics_enabled(EnabledStatistics::Chunk)
                .set_key_value_metadata(Some(vec![KeyValue::new(
                    PARQUET_METADATA_KEY.to_string(),
                    metadata.to_json().unwrap(),
                )]))
                .build();
            let mut bytes = Vec::new();
            let writer = ArrowWriter::try_new(&mut bytes, batch.schema(), Some(props)).unwrap();
            let (mut writer, group_factory) = writer.into_serialized_writer().unwrap();
            let mut offset = 0;
            for (id, &len) in lengths.iter().enumerate() {
                let group = batch.slice(offset, len);
                let mut columns = group_factory.create_column_writers(id).unwrap().into_iter();
                let mut row_group = writer.next_row_group().unwrap();
                for (field, array) in group.schema().fields().iter().zip(group.columns()) {
                    for leaf in compute_leaves(field, array).unwrap() {
                        let mut column = columns.next().unwrap();
                        column.write(&leaf).unwrap();
                        column
                            .close()
                            .unwrap()
                            .append_to_row_group(&mut row_group)
                            .unwrap();
                    }
                }
                assert!(columns.next().is_none());
                row_group.close().unwrap();
                offset += len;
            }
            let parquet_meta = writer.close().unwrap();
            assert_eq!(
                parquet_meta
                    .row_groups()
                    .iter()
                    .map(|group| group.num_rows() as usize)
                    .collect::<Vec<_>>(),
                lengths
            );
            let file_size = bytes.len() as u64;
            let file_id = FileId::random();
            let index_id = RegionIndexId::new(RegionFileId::new(metadata.region_id, file_id), 0);
            let manager = factory.build(
                object_store.clone(),
                RegionFilePathFactory::new(table_dir.into(), PathType::Bare),
            );
            let mut indexer = BloomFilterIndexer::new(
                file_id,
                &metadata,
                new_intm_mgr(dir.path().to_string_lossy()).await,
                None,
            )
            .unwrap()
            .unwrap();
            indexer.update_flat(&batch).await.unwrap();
            let mut index_writer = manager.writer(&index_id).await.unwrap();
            indexer.finish(&mut index_writer).await.unwrap();
            let index_file_size = index_writer.finish().await.unwrap();
            let file = FileHandle::new(
                FileMeta {
                    region_id: metadata.region_id,
                    file_id,
                    file_size,
                    index_file_size,
                    available_indexes: smallvec::smallvec![IndexType::BloomFilterIndex],
                    json_path_set_bloom_columns: vec![1],
                    ..Default::default()
                },
                new_noop_file_purger(),
            );
            let file_path = file.file_path(table_dir, PathType::Bare);
            object_store.write(&file_path, bytes).await.unwrap();
            let path_expr = Expr::ScalarFunction(ScalarFunction::new_udf(
                JsonGetWithType::udf(),
                vec![col("j"), lit("$.a")],
            ))
            .is_not_null();
            let tag_expr = col("tag").eq(lit("x"));
            let expr = path_expr.and(tag_expr.clone());
            assert!(required_paths(std::slice::from_ref(&expr), &metadata).is_none());
            let applier = Arc::new(
                BloomFilterIndexApplierBuilder::new(
                    table_dir.into(),
                    PathType::Bare,
                    object_store.clone(),
                    &metadata,
                    factory.clone(),
                )
                .with_path_condition(None)
                .build(std::slice::from_ref(&tag_expr))
                .unwrap()
                .unwrap(),
            );
            assert!(!applier.has_path_condition());
            let projection = ReadColumns::new([0, 1, 2])
                .with_json_target_types(BTreeMap::from([(1, JsonNativeType::Variant)]));
            let make_builder = || {
                ParquetReaderBuilder::new(
                    table_dir.into(),
                    PathType::Bare,
                    file.clone(),
                    object_store.clone(),
                )
                .expected_metadata(Some(metadata.clone()))
                .projection(Some(projection.clone()))
                .predicate(Some(Predicate::new(vec![expr.clone()])))
                .cache(cache.clone())
                .enable_predicate_prefilter(false)
            };
            for with_applier in [false, true] {
                for exact in [false, true] {
                    let mut reader_builder = make_builder();
                    if with_applier {
                        reader_builder = reader_builder
                            .bloom_filter_index_appliers([None, Some(applier.clone())]);
                    }
                    if exact {
                        reader_builder = reader_builder.proven_rows(Some(ProvenRows::Exact(
                            Arc::new(RoaringBitmap::from_iter([rows as u32 - 1])),
                        )));
                    }
                    let mut reader = reader_builder.build().await.unwrap().unwrap();
                    let mut batches = Vec::new();
                    while let Some(batch) = reader.next_record_batch().await.unwrap() {
                        batches.push(batch);
                    }
                    let expected = if exact {
                        vec![rows as i64 - 1]
                    } else {
                        (0..rows as i64).collect()
                    };
                    assert_eq!(
                        json_leaf_row_timestamps(&batches),
                        expected,
                        "groups {lengths:?}, applier {with_applier}, exact {exact}"
                    );
                }
            }
            if !has_uniform_row_groups(&parquet_meta) {
                // Nonuniform files ignore old index results even when an applier is present.
                let absent = col("tag").eq(lit("not-present"));
                let absent_applier = Arc::new(
                    BloomFilterIndexApplierBuilder::new(
                        table_dir.into(),
                        PathType::Bare,
                        object_store.clone(),
                        &metadata,
                        factory.clone(),
                    )
                    .build(&[absent])
                    .unwrap()
                    .unwrap(),
                );
                let builder = make_builder()
                    .predicate(None)
                    .bloom_filter_index_appliers([None, Some(absent_applier)]);
                let mut metrics = ReaderMetrics::default();
                let (_, selection) = builder
                    .build_reader_input(&mut metrics)
                    .await
                    .unwrap()
                    .unwrap();
                assert_eq!(selection.row_count(), rows);
                assert_eq!(metrics.filter_metrics.rows_bloom_filtered, 0);
            }
            // Statistics select the last nonempty group using its true row count,
            // even when the minmax cache is warm.
            let lower = rows as i64 - *lengths.iter().rev().find(|&&len| len > 0).unwrap() as i64;
            let time_predicate = Predicate::new(vec![
                col("ts").gt_eq(lit(ScalarValue::TimestampMillisecond(Some(lower), None))),
            ]);
            for expected_hits in [0, 1] {
                for exact in [false, true] {
                    let mut builder = make_builder().predicate(Some(time_predicate.clone()));
                    if exact {
                        builder = builder.proven_rows(Some(ProvenRows::Exact(Arc::new(
                            RoaringBitmap::from_iter([0, rows as u32 - 1]),
                        ))));
                    }
                    let mut metrics = ReaderMetrics::default();
                    let (_, selection) = builder
                        .build_reader_input(&mut metrics)
                        .await
                        .unwrap()
                        .unwrap();
                    let expected_rows = if exact && lower > 0 {
                        1
                    } else if exact && rows > 1 {
                        2
                    } else {
                        rows - lower as usize
                    };
                    assert_eq!(selection.row_count(), expected_rows);
                    assert_eq!(selection.row_group_count(), 1);
                    assert_eq!(
                        metrics.filter_metrics.minmax_cache_hit,
                        (expected_hits + usize::from(exact)).min(1)
                    );
                }
            }
            // No predicate must also use the footer, not the first group's size.
            let builder = make_builder().predicate(None);
            let mut reader = builder.build().await.unwrap().unwrap();
            let mut batches = Vec::new();
            while let Some(batch) = reader.next_record_batch().await.unwrap() {
                batches.push(batch);
            }
            assert_eq!(
                json_leaf_row_timestamps(&batches),
                (0..rows as i64).collect::<Vec<_>>()
            );
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn test_minmax_predicate_key_not_built_when_index_result_cache_disabled() {
        #[derive(Eq, PartialEq, Hash)]
        struct PanicDebugUdf;

        impl Debug for PanicDebugUdf {
            fn fmt(&self, _f: &mut Formatter<'_>) -> std::fmt::Result {
                panic!("minmax predicate key should not format exprs when cache is disabled");
            }
        }

        impl ScalarUDFImpl for PanicDebugUdf {
            fn name(&self) -> &str {
                "panic_debug_udf"
            }

            fn signature(&self) -> &Signature {
                static SIGNATURE: LazyLock<Signature> =
                    LazyLock::new(|| Signature::variadic_any(Volatility::Immutable));
                &SIGNATURE
            }

            fn return_type(&self, _arg_types: &[DataType]) -> datafusion_common::Result<DataType> {
                Ok(DataType::Int64)
            }

            fn invoke_with_args(
                &self,
                _args: ScalarFunctionArgs,
            ) -> datafusion_common::Result<ColumnarValue> {
                Ok(ColumnarValue::Scalar(ScalarValue::Int64(Some(1))))
            }
        }

        let object_store = ObjectStore::new(Memory::default()).unwrap();
        let file_handle = sst_file_handle(0, 1);
        let table_dir = "test_table".to_string();
        let path_type = PathType::Bare;
        let file_path = file_handle.file_path(&table_dir, path_type);

        let col = Arc::new(Int64Array::from_iter_values([1, 2, 3])) as ArrayRef;
        let batch = RecordBatch::try_from_iter([("col", col)]).unwrap();
        let mut parquet_bytes = Vec::new();
        let mut writer = ArrowWriter::try_new(&mut parquet_bytes, batch.schema(), None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        let file_size = parquet_bytes.len() as u64;
        object_store.write(&file_path, parquet_bytes).await.unwrap();

        let region_metadata: RegionMetadataRef = Arc::new(sst_region_metadata());
        let read_format = FlatReadFormat::new(
            region_metadata.clone(),
            ReadColumns::new(
                region_metadata
                    .column_metadatas
                    .iter()
                    .map(|column| column.column_id),
            ),
            None,
            &file_path,
            false,
        )
        .unwrap();

        let mut cache_metrics = MetadataCacheMetrics::default();
        let loader = MetadataLoader::new(object_store.clone(), &file_path, file_size);
        let parquet_meta = loader.load(&mut cache_metrics).await.unwrap();

        let udf = Arc::new(ScalarUDF::new_from_impl(PanicDebugUdf));
        let predicate = Predicate::new(vec![Expr::ScalarFunction(ScalarFunction::new_udf(
            udf,
            vec![],
        ))]);
        let builder = ParquetReaderBuilder::new(table_dir, path_type, file_handle, object_store)
            .predicate(Some(predicate))
            .cache(CacheStrategy::Disabled);

        let row_group_size = parquet_meta.row_group(0).num_rows() as usize;
        let total_row_count = parquet_meta.file_metadata().num_rows() as usize;
        let mut metrics = ReaderFilterMetrics::default();
        let selection = builder
            .row_groups_by_minmax(
                &read_format,
                &parquet_meta,
                row_group_size,
                total_row_count,
                &mut metrics,
                false,
                builder.predicate.as_ref(),
                None,
            )
            .await;

        assert!(!selection.is_empty());
    }

    async fn minmax_selection_for_predicate(
        object_store: &ObjectStore,
        file_handle: &FileHandle,
        metadata: &RegionMetadataRef,
        parquet_meta: &ParquetMetaData,
        read_format: &FlatReadFormat,
        predicate: Predicate,
        cache: CacheStrategy,
    ) -> (RowGroupSelection, ReaderFilterMetrics) {
        let builder = ParquetReaderBuilder::new(
            "minmax_cache_in_list".to_string(),
            PathType::Bare,
            file_handle.clone(),
            object_store.clone(),
        )
        .expected_metadata(Some(metadata.clone()))
        .predicate(Some(predicate))
        .cache(cache)
        .enable_predicate_prefilter(false);
        let row_group_size = parquet_meta.row_group(0).num_rows() as usize;
        let total_row_count = parquet_meta.file_metadata().num_rows() as usize;
        let mut metrics = ReaderFilterMetrics::default();
        let selection = builder
            .row_groups_by_minmax(
                read_format,
                parquet_meta,
                row_group_size,
                total_row_count,
                &mut metrics,
                false,
                builder.predicate.as_ref(),
                None,
            )
            .await;
        (selection, metrics)
    }

    fn assert_same_row_group_selection(actual: &RowGroupSelection, expected: &RowGroupSelection) {
        assert_eq!(actual.row_group_count(), expected.row_group_count());
        assert_eq!(actual.row_count(), expected.row_count());
        for (row_group, expected_selection) in expected.iter() {
            assert_eq!(actual.get(*row_group), Some(expected_selection));
        }
    }

    async fn assert_minmax_cache_sequence(
        object_store: &ObjectStore,
        file_handle: &FileHandle,
        metadata: &RegionMetadataRef,
        parquet_meta: &ParquetMetaData,
        read_format: &FlatReadFormat,
        queries: &[(Predicate, RowGroupSelection)],
    ) {
        let cache = CacheStrategy::EnableAll(Arc::new(
            CacheManager::builder()
                .index_result_cache_size(1024 * 1024)
                .build(),
        ));
        let expected_misses = [1, 1, 0];
        let expected_hits = [0, 0, 1];
        for (step, (predicate, expected)) in queries.iter().enumerate() {
            let (selection, metrics) = minmax_selection_for_predicate(
                object_store,
                file_handle,
                metadata,
                parquet_meta,
                read_format,
                predicate.clone(),
                cache.clone(),
            )
            .await;
            assert_same_row_group_selection(&selection, expected);
            assert_eq!(expected_misses[step], metrics.minmax_cache_miss);
            assert_eq!(expected_hits[step], metrics.minmax_cache_hit);
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn test_minmax_cache_separates_in_lists_with_identical_debug() {
        use parquet::file::properties::EnabledStatistics;

        use crate::sst::{FlatSchemaOptions, to_flat_sst_arrow_schema};

        let metadata: RegionMetadataRef = Arc::new({
            let mut builder = RegionMetadataBuilder::new(RegionId::new(1024, 1));
            builder
                .push_column_metadata(ColumnMetadata {
                    column_schema: ColumnSchema::new(
                        "tag_0".to_string(),
                        ConcreteDataType::string_datatype(),
                        true,
                    ),
                    semantic_type: SemanticType::Tag,
                    column_id: 0,
                })
                .push_column_metadata(ColumnMetadata {
                    column_schema: ColumnSchema::new(
                        "label".to_string(),
                        ConcreteDataType::utf8_view_datatype(),
                        true,
                    ),
                    semantic_type: SemanticType::Field,
                    column_id: 1,
                })
                .push_column_metadata(ColumnMetadata {
                    column_schema: ColumnSchema::new(
                        "ts".to_string(),
                        ConcreteDataType::timestamp_millisecond_datatype(),
                        false,
                    ),
                    semantic_type: SemanticType::Timestamp,
                    column_id: 2,
                })
                .primary_key(vec![0]);
            builder.build().unwrap()
        });

        let rows = 3;
        let flat_schema = to_flat_sst_arrow_schema(&metadata, &FlatSchemaOptions::default());
        let mut tag_builder = StringDictionaryBuilder::<UInt32Type>::new();
        let mut pk_builder = BinaryDictionaryBuilder::<UInt32Type>::new();
        let pk = crate::test_util::sst_util::new_primary_key(&["t"]);
        for _ in 0..rows {
            tag_builder.append_value("t");
            pk_builder.append(&pk).unwrap();
        }
        let batch = RecordBatch::try_new(
            flat_schema,
            vec![
                Arc::new(tag_builder.finish()) as ArrayRef,
                Arc::new(datatypes::arrow::array::StringViewArray::from(vec![
                    "a";
                    rows
                ])),
                Arc::new(TimestampMillisecondArray::from_iter_values(0..rows as i64)),
                Arc::new(pk_builder.finish()) as ArrayRef,
                Arc::new(UInt64Array::from_value(1, rows)),
                Arc::new(UInt8Array::from_value(OpType::Put as u8, rows)),
            ],
        )
        .unwrap();

        let props = WriterProperties::builder()
            .set_statistics_enabled(EnabledStatistics::Chunk)
            .build();
        let mut bytes = Vec::new();
        let mut writer = ArrowWriter::try_new(&mut bytes, batch.schema(), Some(props)).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();

        let object_store = ObjectStore::new(Memory::default()).unwrap();
        let file_handle = sst_file_handle(0, rows as i64);
        let file_path = file_handle.file_path("minmax_cache_in_list", PathType::Bare);
        let file_size = bytes.len() as u64;
        object_store.write(&file_path, bytes).await.unwrap();

        let mut metadata_cache_metrics = MetadataCacheMetrics::default();
        let loader = MetadataLoader::new(object_store.clone(), &file_path, file_size);
        let parquet_meta = loader.load(&mut metadata_cache_metrics).await.unwrap();
        assert_eq!(1, parquet_meta.num_row_groups());

        let read_format = FlatReadFormat::new(
            metadata.clone(),
            ReadColumns::new(
                metadata
                    .column_metadatas
                    .iter()
                    .map(|column| column.column_id),
            ),
            None,
            &file_path,
            false,
        )
        .unwrap();

        let d = "\"), None), Literal(Utf8View(\"";
        let (a, b, c) = ("a", "b", "c");
        let in_list = |values: Vec<String>| {
            let list = values
                .into_iter()
                .map(|value| lit(ScalarValue::Utf8View(Some(value))))
                .collect();
            Predicate::new(vec![col("label").in_list(list, false)])
        };
        let colliding = in_list(vec![format!("{a}{d}{b}"), c.to_string()]);
        let matching = in_list(vec![a.to_string(), format!("{b}{d}{c}")]);
        assert_eq!(
            format!("{:?}", colliding.exprs()[0]),
            format!("{:?}", matching.exprs()[0])
        );

        let truth_colliding = minmax_selection_for_predicate(
            &object_store,
            &file_handle,
            &metadata,
            &parquet_meta,
            &read_format,
            colliding.clone(),
            CacheStrategy::Disabled,
        )
        .await;
        assert!(truth_colliding.0.is_empty());
        assert_eq!(0, truth_colliding.1.minmax_cache_hit);
        assert_eq!(0, truth_colliding.1.minmax_cache_miss);

        let truth_matching = minmax_selection_for_predicate(
            &object_store,
            &file_handle,
            &metadata,
            &parquet_meta,
            &read_format,
            matching.clone(),
            CacheStrategy::Disabled,
        )
        .await;
        assert_eq!(1, truth_matching.0.row_group_count());
        assert_eq!(rows, truth_matching.0.row_count());
        assert!(truth_matching.0.contains_non_empty_row_group(0));
        assert_eq!(0, truth_matching.1.minmax_cache_hit);
        assert_eq!(0, truth_matching.1.minmax_cache_miss);

        assert_minmax_cache_sequence(
            &object_store,
            &file_handle,
            &metadata,
            &parquet_meta,
            &read_format,
            &[
                (colliding.clone(), truth_colliding.0.clone()),
                (matching.clone(), truth_matching.0.clone()),
                (colliding.clone(), truth_colliding.0.clone()),
            ],
        )
        .await;
        assert_minmax_cache_sequence(
            &object_store,
            &file_handle,
            &metadata,
            &parquet_meta,
            &read_format,
            &[
                (matching.clone(), truth_matching.0.clone()),
                (colliding.clone(), truth_colliding.0.clone()),
                (matching, truth_matching.0.clone()),
            ],
        )
        .await;
    }

    #[tokio::test(flavor = "current_thread")]
    async fn test_minmax_cache_separates_timestamp_cast_timezones() {
        use datafusion_expr::expr::Cast;
        use datatypes::arrow::array::Date32Array;
        use parquet::file::properties::EnabledStatistics;
        use parquet::file::statistics::Statistics;

        use crate::sst::{FlatSchemaOptions, to_flat_sst_arrow_schema};

        let mut metadata = sst_region_metadata();
        metadata.column_metadatas[2].column_schema = ColumnSchema::new(
            "date_col".to_string(),
            ConcreteDataType::date_datatype(),
            true,
        );
        let metadata: RegionMetadataRef = Arc::new(
            RegionMetadataBuilder::from_existing(metadata)
                .build()
                .unwrap(),
        );
        let mut tags = StringDictionaryBuilder::<UInt32Type>::new();
        let mut keys = BinaryDictionaryBuilder::<UInt32Type>::new();
        let key = crate::test_util::sst_util::new_primary_key(&["t", "t"]);
        for _ in 0..2 {
            tags.append_value("t");
            keys.append(&key).unwrap();
        }
        let tags = Arc::new(tags.finish()) as ArrayRef;
        let batch = RecordBatch::try_new(
            to_flat_sst_arrow_schema(&metadata, &FlatSchemaOptions::default()),
            vec![
                tags.clone(),
                tags,
                Arc::new(Date32Array::from(vec![-1, 0])),
                Arc::new(TimestampMillisecondArray::from_iter_values(0..2)),
                Arc::new(keys.finish()),
                Arc::new(UInt64Array::from_value(1, 2)),
                Arc::new(UInt8Array::from_value(OpType::Put as u8, 2)),
            ],
        )
        .unwrap();
        let props = WriterProperties::builder()
            .set_statistics_enabled(EnabledStatistics::Chunk)
            .set_max_row_group_row_count(Some(1))
            .set_key_value_metadata(Some(vec![KeyValue::new(
                PARQUET_METADATA_KEY.to_string(),
                metadata.to_json().unwrap(),
            )]))
            .build();
        let mut bytes = Vec::new();
        let mut writer = ArrowWriter::try_new(&mut bytes, batch.schema(), Some(props)).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();

        let object_store = ObjectStore::new(Memory::default()).unwrap();
        let file_handle = sst_file_handle(0, 2);
        let table_dir = "minmax_cache_timezones";
        let file_path = file_handle.file_path(table_dir, PathType::Bare);
        let file_size = bytes.len() as u64;
        object_store.write(&file_path, bytes).await.unwrap();
        let parquet_meta = MetadataLoader::new(object_store.clone(), &file_path, file_size)
            .load(&mut MetadataCacheMetrics::default())
            .await
            .unwrap();
        assert_eq!(2, parquet_meta.num_row_groups());
        let date_index = parquet_meta
            .file_metadata()
            .schema_descr()
            .columns()
            .iter()
            .position(|column| column.name() == "date_col")
            .unwrap();
        for (row_group, expected) in parquet_meta.row_groups().iter().zip([-1, 0]) {
            let Some(Statistics::Int32(stats)) = row_group.column(date_index).statistics() else {
                panic!("missing Date32 statistics");
            };
            assert_eq!(Some(&expected), stats.min_opt());
            assert_eq!(Some(&expected), stats.max_opt());
        }

        let utc = ScalarValue::TimestampSecond(Some(0), Some("UTC".into()));
        let los_angeles = ScalarValue::TimestampSecond(Some(0), Some("America/Los_Angeles".into()));
        assert_ne!(utc.data_type(), los_angeles.data_type());
        assert_eq!(
            ScalarValue::Date32(Some(0)),
            utc.cast_to(&DataType::Date32).unwrap()
        );
        assert_eq!(
            ScalarValue::Date32(Some(-1)),
            los_angeles.cast_to(&DataType::Date32).unwrap()
        );
        let predicate = |lower| {
            Predicate::new(vec![col("date_col").between(
                Expr::Cast(Cast::new(Box::new(lit(lower)), DataType::Date32)),
                lit(ScalarValue::Date32(Some(0))),
            )])
        };
        let narrow = predicate(utc);
        let wide = predicate(los_angeles);
        let read = |predicate: Predicate, cache: CacheStrategy| {
            let builder = ParquetReaderBuilder::new(
                table_dir.to_string(),
                PathType::Bare,
                file_handle.clone(),
                object_store.clone(),
            )
            .expected_metadata(Some(metadata.clone()))
            .predicate(Some(predicate))
            .cache(cache)
            .pre_filter_mode(PreFilterMode::All)
            .enable_predicate_prefilter(false)
            .page_index_policy(PageIndexPolicy::Skip);
            async move {
                let mut metrics = ReaderMetrics::default();
                let (context, selection) = builder
                    .build_reader_input(&mut metrics)
                    .await
                    .unwrap()
                    .unwrap();
                assert!(!context.reader_builder().has_predicate_prefilter());
                (selection, metrics.filter_metrics)
            }
        };
        let (narrow_cold, narrow_metrics) = read(narrow.clone(), CacheStrategy::Disabled).await;
        let (wide_cold, wide_metrics) = read(wide.clone(), CacheStrategy::Disabled).await;
        assert_same_row_group_selection(
            &narrow_cold,
            &RowGroupSelection::from_full_row_group_ids([1], 1, 2),
        );
        assert_same_row_group_selection(
            &wide_cold,
            &RowGroupSelection::from_full_row_group_ids([0, 1], 1, 2),
        );
        assert_eq!(1, narrow_metrics.rg_minmax_filtered);
        assert_eq!(0, wide_metrics.rg_minmax_filtered);
        assert_eq!(
            0,
            narrow_metrics.minmax_cache_hit + narrow_metrics.minmax_cache_miss
        );
        assert_eq!(
            0,
            wide_metrics.minmax_cache_hit + wide_metrics.minmax_cache_miss
        );

        let shared_cache = CacheStrategy::EnableAll(Arc::new(
            CacheManager::builder()
                .index_result_cache_size(1024 * 1024)
                .build(),
        ));
        assert!(shared_cache.index_result_cache().is_some());
        let (narrow_warmup, narrow_metrics) = read(narrow, shared_cache.clone()).await;
        assert_same_row_group_selection(&narrow_warmup, &narrow_cold);
        let (wide_warm, wide_metrics) = read(wide, shared_cache).await;
        assert_eq!(
            wide_cold.iter().map(|(id, _)| *id).collect::<Vec<_>>(),
            wide_warm.iter().map(|(id, _)| *id).collect::<Vec<_>>(),
            "narrow hits/misses: {}/{}, wide hits/misses: {}/{}",
            narrow_metrics.minmax_cache_hit,
            narrow_metrics.minmax_cache_miss,
            wide_metrics.minmax_cache_hit,
            wide_metrics.minmax_cache_miss,
        );
        assert_same_row_group_selection(&wide_warm, &wide_cold);
        assert_eq!(0, narrow_metrics.minmax_cache_hit);
        assert_eq!(0, narrow_metrics.minmax_cache_miss);
        assert_eq!(0, wide_metrics.minmax_cache_hit);
        assert_eq!(0, wide_metrics.minmax_cache_miss);
    }

    #[test]
    fn test_scalar_has_timestamp_timezone() {
        use datatypes::arrow::datatypes::{UnionFields, UnionMode};

        let with_timezone = [
            ScalarValue::TimestampSecond(Some(0), Some("UTC".into())),
            ScalarValue::TimestampMillisecond(Some(0), Some("UTC".into())),
            ScalarValue::TimestampMicrosecond(Some(0), Some("UTC".into())),
            ScalarValue::TimestampNanosecond(Some(0), Some("UTC".into())),
            ScalarValue::TimestampSecond(None, Some("UTC".into())),
            ScalarValue::TimestampMillisecond(None, Some("UTC".into())),
            ScalarValue::TimestampMicrosecond(None, Some("UTC".into())),
            ScalarValue::TimestampNanosecond(None, Some("UTC".into())),
        ];
        let without_timezone = [
            ScalarValue::TimestampSecond(Some(0), None),
            ScalarValue::TimestampMillisecond(None, None),
            ScalarValue::TimestampMicrosecond(Some(0), None),
            ScalarValue::TimestampNanosecond(None, None),
            ScalarValue::Date32(Some(0)),
        ];
        for value in &with_timezone {
            assert!(scalar_has_timestamp_timezone(value));
        }
        for value in &without_timezone {
            assert!(!scalar_has_timestamp_timezone(value));
        }

        let wrap = |value: ScalarValue| {
            let union_fields =
                UnionFields::try_new([0], [Field::new("value", value.data_type(), true)]).unwrap();
            let union =
                ScalarValue::Union(Some((0, Box::new(value))), union_fields, UnionMode::Dense);
            let value_field = Arc::new(Field::new("values", union.data_type(), true));
            let run_ends = Arc::new(Field::new("run_ends", DataType::Int32, false));
            let run = ScalarValue::RunEndEncoded(run_ends, value_field, Box::new(union));
            ScalarValue::Dictionary(Box::new(DataType::Int32), Box::new(run))
        };
        assert!(scalar_has_timestamp_timezone(&wrap(
            with_timezone[0].clone()
        )));
        assert!(!scalar_has_timestamp_timezone(&wrap(
            without_timezone[0].clone()
        )));
        let null_union = ScalarValue::Union(None, UnionFields::empty(), UnionMode::Dense);
        assert!(!scalar_has_timestamp_timezone(&null_union));
    }

    #[test]
    fn test_expr_is_immutable_checks_scalar_function_volatility() {
        #[derive(Debug, PartialEq, Eq, Hash)]
        struct TestVolatilityUdf {
            name: String,
            signature: Signature,
        }

        impl TestVolatilityUdf {
            fn new(name: &str, volatility: Volatility) -> Self {
                Self {
                    name: name.to_string(),
                    signature: Signature::variadic_any(volatility),
                }
            }
        }

        impl ScalarUDFImpl for TestVolatilityUdf {
            fn name(&self) -> &str {
                &self.name
            }

            fn signature(&self) -> &Signature {
                &self.signature
            }

            fn return_type(&self, _arg_types: &[DataType]) -> datafusion_common::Result<DataType> {
                Ok(DataType::Int64)
            }

            fn invoke_with_args(
                &self,
                _args: ScalarFunctionArgs,
            ) -> datafusion_common::Result<ColumnarValue> {
                Ok(ColumnarValue::Scalar(ScalarValue::Int64(Some(1))))
            }
        }

        let expr = |name: &str, volatility| {
            Expr::ScalarFunction(ScalarFunction::new_udf(
                Arc::new(ScalarUDF::new_from_impl(TestVolatilityUdf::new(
                    name, volatility,
                ))),
                vec![],
            ))
        };

        assert!(expr_is_immutable(&expr(
            "immutable_udf",
            Volatility::Immutable
        )));
        assert!(!expr_is_immutable(&expr("stable_udf", Volatility::Stable)));
        assert!(!expr_is_immutable(&expr(
            "volatile_udf",
            Volatility::Volatile
        )));

        let scalar_variable = Expr::ScalarVariable(
            Arc::new(Field::new("@@version", DataType::Utf8, false)),
            vec!["@@version".to_string()],
        );
        assert!(!expr_is_immutable(&scalar_variable));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn test_has_row_level_selection() {
        let object_store = ObjectStore::new(Memory::default()).unwrap();
        let file_path = "row_level_selection.parquet";

        let col = Arc::new(Int64Array::from_iter_values([1, 2, 3, 4, 5])) as ArrayRef;
        let batch = RecordBatch::try_from_iter([("col", col)]).unwrap();
        let props = WriterProperties::builder()
            .set_max_row_group_row_count(Some(3))
            .build();
        let mut parquet_bytes = Vec::new();
        let mut writer =
            ArrowWriter::try_new(&mut parquet_bytes, batch.schema(), Some(props)).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        let file_size = parquet_bytes.len() as u64;
        object_store.write(file_path, parquet_bytes).await.unwrap();

        let mut cache_metrics = MetadataCacheMetrics::default();
        let loader = MetadataLoader::new(object_store, file_path, file_size);
        let parquet_meta = loader.load(&mut cache_metrics).await.unwrap();
        assert_eq!(2, parquet_meta.num_row_groups());

        let full_row_groups = RowGroupSelection::from_full_row_group_ids([0, 1], 3, 5);
        assert!(!has_row_level_selection(&full_row_groups, &parquet_meta));

        let prefix_selection = RowGroupSelection::from_row_ranges(vec![(0, vec![0..1, 1..2])], 3);
        assert!(has_row_level_selection(&prefix_selection, &parquet_meta));

        let interior_selection = RowGroupSelection::from_row_ranges(vec![(0, vec![1..2, 2..3])], 3);
        assert!(has_row_level_selection(&interior_selection, &parquet_meta));
    }

    fn expected_metadata_with_reused_tag_name(
        old_metadata: &RegionMetadata,
    ) -> Arc<RegionMetadata> {
        let mut builder = RegionMetadataBuilder::new(old_metadata.region_id);
        builder
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new(
                    "tag_0".to_string(),
                    ConcreteDataType::string_datatype(),
                    true,
                ),
                semantic_type: SemanticType::Tag,
                column_id: 10,
            })
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new(
                    "tag_1".to_string(),
                    ConcreteDataType::string_datatype(),
                    true,
                ),
                semantic_type: SemanticType::Tag,
                column_id: 1,
            })
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new(
                    "field_0".to_string(),
                    ConcreteDataType::uint64_datatype(),
                    true,
                ),
                semantic_type: SemanticType::Field,
                column_id: 2,
            })
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new(
                    "ts".to_string(),
                    ConcreteDataType::timestamp_millisecond_datatype(),
                    false,
                ),
                semantic_type: SemanticType::Timestamp,
                column_id: 3,
            })
            .primary_key(vec![10, 1]);

        Arc::new(builder.build().unwrap())
    }

    #[test]
    fn test_simple_filter_context_uses_default_value_for_mismatched_expected_metadata() {
        let metadata: RegionMetadataRef = Arc::new(sst_region_metadata());
        let expected_metadata = expected_metadata_with_reused_tag_name(metadata.as_ref());
        let ctx = SimpleFilterContext::new_opt(
            &metadata,
            Some(expected_metadata.as_ref()),
            &col("tag_0").eq(lit("a")),
        )
        .unwrap();
        assert!(matches!(
            ctx.filter(),
            MaybeFilter::Matched | MaybeFilter::Pruned
        ));
    }

    #[test]
    fn test_nullable_label_filter_uses_missing_sst_column_default() {
        let metadata = Arc::new(sst_region_metadata());
        let expected = expected_metadata_with_reused_tag_name(&metadata);
        let expr = col("tag_0").is_null().or(col("tag_0").not_eq(lit("lo")));
        let ctx = SimpleFilterContext::new_opt(&metadata, Some(&expected), &expr).unwrap();
        assert!(matches!(ctx.filter(), MaybeFilter::Matched));
    }

    #[test]
    fn test_simple_filter_context_drops_mismatched_field_filter() {
        let (sst_metadata, latest_metadata) = mock_metadata();
        let ctx = SimpleFilterContext::new_opt(
            &sst_metadata,
            Some(latest_metadata.as_ref()),
            &col("field_0").eq(lit(1_i64)),
        );

        assert!(ctx.is_none());
    }

    fn mock_metadata() -> (RegionMetadataRef, RegionMetadataRef) {
        let region_id = RegionId::new(1, 1);
        let make_tag_0 = || ColumnMetadata {
            column_schema: ColumnSchema::new(
                "tag_0".to_string(),
                ConcreteDataType::string_datatype(),
                true,
            ),
            semantic_type: SemanticType::Tag,
            column_id: 0,
        };
        let make_ts = || ColumnMetadata {
            column_schema: ColumnSchema::new(
                "ts".to_string(),
                ConcreteDataType::timestamp_millisecond_datatype(),
                false,
            ),
            semantic_type: SemanticType::Timestamp,
            column_id: 2,
        };
        let make_field_0 = |data_type| ColumnMetadata {
            column_schema: ColumnSchema::new("field_0".to_string(), data_type, true),
            semantic_type: SemanticType::Field,
            column_id: 1,
        };

        let mut sst_builder = RegionMetadataBuilder::new(region_id);
        sst_builder
            .push_column_metadata(make_tag_0())
            .push_column_metadata(make_field_0(ConcreteDataType::uint64_datatype()))
            .push_column_metadata(make_ts())
            .primary_key(vec![0]);
        let sst_metadata = Arc::new(sst_builder.build().unwrap());

        let mut expected_builder = RegionMetadataBuilder::new(region_id);
        expected_builder
            .push_column_metadata(make_tag_0())
            .push_column_metadata(make_field_0(ConcreteDataType::int64_datatype()))
            .push_column_metadata(make_ts())
            .primary_key(vec![0]);

        let expected_metadata = Arc::new(expected_builder.build().unwrap());

        (sst_metadata, expected_metadata)
    }

    #[test]
    fn test_physical_filter_context_skips_renamed_column() {
        let metadata: RegionMetadataRef = Arc::new(sst_region_metadata());
        let expected_metadata = expected_metadata_with_reused_tag_name(metadata.as_ref());
        let read_format = FlatReadFormat::new(
            metadata.clone(),
            ReadColumns::new(metadata.column_metadatas.iter().map(|c| c.column_id)),
            None,
            "test",
            true,
        )
        .unwrap();

        let ctx = PhysicalFilterContext::new_opt(
            &metadata,
            Some(expected_metadata.as_ref()),
            &read_format,
            &col("tag_0").in_list(vec![lit("a"), lit("b")], false),
        );

        assert!(ctx.is_none());
    }

    #[test]
    fn test_physical_filter_context_only_accepts_prefilter_candidates() {
        let metadata: RegionMetadataRef = Arc::new(sst_region_metadata());
        let read_format = FlatReadFormat::new(
            metadata.clone(),
            ReadColumns::new(metadata.column_metadatas.iter().map(|c| c.column_id)),
            None,
            "test",
            true,
        )
        .unwrap();

        // InList is on the allowlist — should build a context.
        let in_list = col("tag_0").in_list(vec![lit("a"), lit("b")], false);
        assert!(PhysicalFilterContext::new_opt(&metadata, None, &read_format, &in_list).is_some());

        // NOT IN uses the same variant with `negated: true` — also accepted.
        let not_in = col("tag_0").in_list(vec![lit("a"), lit("b")], true);
        assert!(PhysicalFilterContext::new_opt(&metadata, None, &read_format, &not_in).is_some());

        // IS NULL / IS NOT NULL are accepted.
        let is_null = col("tag_0").is_null();
        assert!(PhysicalFilterContext::new_opt(&metadata, None, &read_format, &is_null).is_some());
        let is_not_null = col("tag_0").is_not_null();
        assert!(
            PhysicalFilterContext::new_opt(&metadata, None, &read_format, &is_not_null).is_some()
        );

        // BETWEEN is accepted.
        let between = col("field_0").between(lit(1_u64), lit(10_u64));
        assert!(PhysicalFilterContext::new_opt(&metadata, None, &read_format, &between).is_some());

        // Binary expr is handled by SimpleFilterEvaluator — rejected here.
        let binary = col("tag_0").eq(lit("a"));
        assert!(PhysicalFilterContext::new_opt(&metadata, None, &read_format, &binary).is_none());
    }

    /// The producer's input schema, where `field_0` is its fourth column.
    fn dynamic_producer_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("tag_0", DataType::Utf8, true),
            Field::new("tag_1", DataType::Utf8, true),
            Field::new("ts", DataType::UInt64, true),
            Field::new("field_0", DataType::UInt64, true),
        ]))
    }

    fn full_read_format(metadata: &RegionMetadataRef) -> FlatReadFormat {
        FlatReadFormat::new(
            metadata.clone(),
            ReadColumns::new(metadata.column_metadatas.iter().map(|c| c.column_id)),
            None,
            "test",
            true,
        )
        .unwrap()
    }

    /// Creates the dynamic filter a single-key `HashJoin` produces: the probe key is
    /// declared as the filter's only child at the producer's column index, the
    /// placeholder is `true`, and `published` is what the build side sends once known.
    fn new_hash_join_dynamic_filter(
        producer_schema: &SchemaRef,
        published: &Expr,
    ) -> Arc<DynamicFilterPhysicalExpr> {
        let key = Arc::new(Column::new("field_0", 3)) as Arc<dyn PhysicalExpr>;
        let handle = Arc::new(DynamicFilterPhysicalExpr::new(
            vec![key],
            physical_lit(true),
        ));
        let published = Predicate::to_physical_expr(published, producer_schema).unwrap();
        handle.update(published).unwrap();
        handle
    }

    /// Returns a hash-table lookup over the probe key that contains `keys`, i.e. one
    /// build partition of a `HashJoin` that picked the hash-map pushdown strategy.
    fn hash_lookup_expr(keys: &[u64], seed: &SeededRandomState) -> Arc<dyn PhysicalExpr> {
        // The lookup compares hashes computed with the seed the producer built its map
        // with, so the map is filled with the same `create_hashes` output.
        let keys: ArrayRef = Arc::new(UInt64Array::from(keys.to_vec()));
        let mut hashes = vec![0_u64; keys.len()];
        create_hashes([keys], seed.random_state(), &mut hashes).unwrap();
        let mut map = JoinHashMapU32::with_capacity(hashes.len().max(1));
        map.update_from_iter(Box::new(hashes.iter().enumerate()), 0);

        Arc::new(HashTableLookupExpr::new(
            vec![Arc::new(Column::new("field_0", 3)) as Arc<dyn PhysicalExpr>],
            seed.clone(),
            Arc::new(Map::HashMap(Box::new(map))),
            "hash_lookup".to_string(),
            None,
        ))
    }

    /// The dynamic filter a partitioned `HashJoin` publishes once every build partition
    /// reported: one hash-table lookup per build partition, selected by
    /// `hash_repartition(key) % partitions` in a `CASE`.
    ///
    /// `build_keys` is the whole build side. Each key is routed like the join routes a
    /// probe row, so the branch that owns a key is the branch whose map contains it.
    fn partitioned_hash_join_lookup(
        producer_schema: &SchemaRef,
        build_keys: &[u64],
    ) -> Arc<dyn PhysicalExpr> {
        const PARTITIONS: usize = 2;
        let seed = SeededRandomState::with_seed(0);
        let probe_key = || Arc::new(Column::new("field_0", 3)) as Arc<dyn PhysicalExpr>;
        let route = Arc::new(BinaryExpr::new(
            Arc::new(HashExpr::new(
                vec![probe_key()],
                REPARTITION_RANDOM_STATE,
                "hash_repartition".to_string(),
            )),
            Operator::Modulo,
            physical_lit(ScalarValue::UInt64(Some(PARTITIONS as u64))),
        )) as Arc<dyn PhysicalExpr>;

        // Route the build keys exactly like probe rows, with the producer schema so the
        // routing expression reads `field_0` at the producer's column index.
        let build_batch = RecordBatch::try_new(
            Arc::clone(producer_schema),
            vec![
                Arc::new(StringArray::from(vec![""; build_keys.len()])) as ArrayRef,
                Arc::new(StringArray::from(vec![""; build_keys.len()])) as ArrayRef,
                Arc::new(UInt64Array::from(vec![0_u64; build_keys.len()])) as ArrayRef,
                Arc::new(UInt64Array::from(build_keys.to_vec())) as ArrayRef,
            ],
        )
        .unwrap();
        let routes = route
            .evaluate(&build_batch)
            .unwrap()
            .into_array(build_keys.len())
            .unwrap();
        let routes = routes.as_any().downcast_ref::<UInt64Array>().unwrap();
        let mut partition_keys = vec![Vec::new(); PARTITIONS];
        for (key, partition) in build_keys.iter().zip(routes.values()) {
            partition_keys[*partition as usize].push(*key);
        }

        // The last partition is the `ELSE` branch, as the producer emits it.
        let when_then_expr = partition_keys[..PARTITIONS - 1]
            .iter()
            .enumerate()
            .map(|(partition, keys)| {
                (
                    physical_lit(ScalarValue::UInt64(Some(partition as u64))),
                    hash_lookup_expr(keys, &seed),
                )
            })
            .collect::<Vec<_>>();
        let else_expr = hash_lookup_expr(&partition_keys[PARTITIONS - 1], &seed);

        Arc::new(CaseExpr::try_new(Some(route), when_then_expr, Some(else_expr)).unwrap())
    }

    #[test]
    fn test_dynamic_filter_context_rebinds_published_column_to_prefilter_schema() {
        let metadata: RegionMetadataRef = Arc::new(sst_region_metadata());
        let read_format = full_read_format(&metadata);
        let handle = new_hash_join_dynamic_filter(
            &dynamic_producer_schema(),
            &col("field_0").in_list(vec![lit(1_u64), lit(2_u64)], false),
        );

        let ctx =
            PhysicalFilterContext::new_dynamic(&metadata, None, &read_format, &handle).unwrap();
        assert!(ctx.is_dynamic());
        assert!(
            !ctx.is_immutable(),
            "a producer-owned mask must never enter the result cache"
        );
        assert!(ctx.filter().is_none());
        assert_eq!("field_0", ctx.column_name());

        let snapshot = ctx.capture_dynamic_snapshot().unwrap();
        assert!(ctx.dynamic_snapshot_is_current(&snapshot));
        // The producer published `field_0` as its fourth column; the prefilter batch
        // carries that column alone, so the snapshot must use index 0.
        let columns = collect_columns(&snapshot.expr);
        assert_eq!(1, columns.len());
        assert_eq!(0, columns.iter().next().unwrap().index());

        // `new_record_batch_with_custom_sequence` sets field_0 to 0, 1, 2, 3.
        let batch = new_record_batch_with_custom_sequence(&["a", "x"], 0, 4, 1);
        let mask = evaluate_physical_mask(&batch, &ctx, &snapshot.expr, "test").unwrap();
        assert_eq!(
            vec![false, true, true, false],
            mask.iter().collect::<Vec<_>>()
        );
    }

    /// The published expression is evaluated whole: a producer that routes NULL keys
    /// itself keeps them, so the prefilter must not narrow the expression to its `IN`
    /// leaf.
    #[test]
    fn test_dynamic_filter_prefilter_keeps_producer_null_semantics() {
        let metadata: RegionMetadataRef = Arc::new(sst_region_metadata());
        let read_format = full_read_format(&metadata);
        let producer_schema = dynamic_producer_schema();
        let key = || col("field_0");
        // Duplicate members are the producer's list verbatim.
        let members = || vec![lit(1_u64), lit(1_u64), lit(3_u64)];

        // Both shapes a single-key `HashJoin` publishes for a nullable probe key: the
        // membership filter ORed with the producer-owned null guard, and the same choice
        // routed through `CASE`.
        let guarded = key().is_null().or(key().in_list(members(), false));
        let case_routed = Expr::Case(datafusion_expr::expr::Case::new(
            None,
            vec![(Box::new(key().is_null()), Box::new(lit(true)))],
            Some(Box::new(key().in_list(members(), false))),
        ));

        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new(
                "field_0",
                DataType::UInt64,
                true,
            )])),
            vec![Arc::new(UInt64Array::from(vec![Some(1), None, Some(2), Some(3)])) as ArrayRef],
        )
        .unwrap();

        for published in [guarded, case_routed] {
            let handle = new_hash_join_dynamic_filter(&producer_schema, &published);
            let ctx =
                PhysicalFilterContext::new_dynamic(&metadata, None, &read_format, &handle).unwrap();
            let snapshot = ctx.capture_dynamic_snapshot().unwrap();
            let mask = evaluate_physical_mask(&batch, &ctx, &snapshot.expr, "test").unwrap();
            // The NULL key and both members survive, only `2` is dropped. Evaluating the
            // bare `IN` leaf would have dropped the NULL row.
            assert_eq!(
                vec![true, true, false, true],
                mask.iter().collect::<Vec<_>>(),
                "{published}"
            );
        }
    }

    #[test]
    fn test_dynamic_filter_context_keeps_all_without_a_single_filter_column() {
        let metadata: RegionMetadataRef = Arc::new(sst_region_metadata());
        let read_format = full_read_format(&metadata);
        let producer_schema = dynamic_producer_schema();

        // A two-key producer declares both keys, so the filter cannot be evaluated on a
        // single-column prefilter batch.
        let multi_key = Arc::new(DynamicFilterPhysicalExpr::new(
            vec![
                Arc::new(Column::new("field_0", 3)) as Arc<dyn PhysicalExpr>,
                Arc::new(Column::new("ts", 2)) as Arc<dyn PhysicalExpr>,
            ],
            physical_lit(true),
        ));
        assert!(
            PhysicalFilterContext::new_dynamic(&metadata, None, &read_format, &multi_key).is_none()
        );

        let published = col("field_0").in_list(vec![lit(1_u64)], false);
        let handle = new_hash_join_dynamic_filter(&producer_schema, &published);

        // The expected metadata points the filter column at an id the SST does not have.
        let mut missing = (*metadata).clone();
        for column in missing.column_metadatas.iter_mut() {
            if column.column_schema.name == "field_0" {
                column.column_id = 20;
            }
        }
        let missing = Arc::new(missing);
        assert!(
            PhysicalFilterContext::new_dynamic(
                &metadata,
                Some(missing.as_ref()),
                &read_format,
                &handle
            )
            .is_none()
        );

        // A producer that publishes a wider expression after admission keeps every row:
        // the snapshot is rejected instead of evaluated against the wrong columns.
        let ctx =
            PhysicalFilterContext::new_dynamic(&metadata, None, &read_format, &handle).unwrap();
        let widened =
            Predicate::to_physical_expr(&published.and(col("ts").gt(lit(0_u64))), &producer_schema)
                .unwrap();
        handle.update(widened).unwrap();
        assert!(ctx.capture_dynamic_snapshot().is_none());
    }

    #[test]
    fn test_dynamic_filter_context_skips_renamed_and_type_changed_columns() {
        let metadata: RegionMetadataRef = Arc::new(sst_region_metadata());
        let read_format = full_read_format(&metadata);
        let producer_schema = dynamic_producer_schema();
        let handle = new_hash_join_dynamic_filter(
            &producer_schema,
            &col("field_0").in_list(vec![lit(1_u64)], false),
        );

        // The SST keeps the pre-rename name for the filter column's id.
        let mut sst_metadata = (*metadata).clone();
        for column in sst_metadata.column_metadatas.iter_mut() {
            if column.column_schema.name == "field_0" {
                column.column_schema.name = "field_old".to_string();
            }
        }
        assert!(
            PhysicalFilterContext::validated_column(
                &Arc::new(sst_metadata),
                Some(metadata.as_ref()),
                "field_0"
            )
            .is_none()
        );

        // An altered column type between the file and the expected metadata.
        let mut type_changed = (*metadata).clone();
        for column in type_changed.column_metadatas.iter_mut() {
            if column.column_schema.name == "field_0" {
                column.column_schema.data_type = ConcreteDataType::int64_datatype();
            }
        }
        let type_changed = Arc::new(type_changed);
        assert!(
            PhysicalFilterContext::new_dynamic(
                &metadata,
                Some(type_changed.as_ref()),
                &read_format,
                &handle
            )
            .is_none()
        );
    }

    fn write_test_parquet_with_pk_column(values: &[&[u8]]) -> bytes::Bytes {
        use datatypes::arrow::array::{
            BinaryArray, TimestampMillisecondArray, UInt8Array, UInt64Array,
        };
        use datatypes::arrow::datatypes::{Field as ArrowField, Schema as ArrowSchema, TimeUnit};
        use store_api::storage::consts::{
            OP_TYPE_COLUMN_NAME, PRIMARY_KEY_COLUMN_NAME, SEQUENCE_COLUMN_NAME,
        };

        let n = values.len();
        let schema = Arc::new(ArrowSchema::new(vec![
            ArrowField::new(
                "ts",
                DataType::Timestamp(TimeUnit::Millisecond, None),
                false,
            ),
            ArrowField::new(PRIMARY_KEY_COLUMN_NAME, DataType::Binary, false),
            ArrowField::new(SEQUENCE_COLUMN_NAME, DataType::UInt64, false),
            ArrowField::new(OP_TYPE_COLUMN_NAME, DataType::UInt8, false),
        ]));
        let ts: ArrayRef = Arc::new(TimestampMillisecondArray::from(vec![0_i64; n]));
        let pk: ArrayRef = Arc::new(BinaryArray::from_iter_values(values.iter().copied()));
        let seq: ArrayRef = Arc::new(UInt64Array::from(vec![0_u64; n]));
        let op: ArrayRef = Arc::new(UInt8Array::from(vec![0_u8; n]));
        let batch = RecordBatch::try_new(schema.clone(), vec![ts, pk, seq, op]).unwrap();

        let mut bytes = Vec::new();
        let mut writer = ArrowWriter::try_new(&mut bytes, schema, None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        bytes::Bytes::from(bytes)
    }

    fn load_parquet_meta(bytes: bytes::Bytes) -> Arc<ParquetMetaData> {
        let builder =
            parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(bytes).unwrap();
        builder.metadata().clone()
    }

    #[test]
    fn test_should_read_pk_as_binary_small_chunk_returns_false() {
        let bytes = write_test_parquet_with_pk_column(&[b"a", b"b", b"c"]);
        let meta = load_parquet_meta(bytes);

        assert!(!should_read_pk_as_binary_with_limit(&meta, 1024));
    }

    #[test]
    fn test_should_read_pk_as_binary_large_chunk_returns_true() {
        let owned: Vec<Vec<u8>> = (0..512u32)
            .map(|i| {
                let mut v = vec![0u8; 16];
                v[..4].copy_from_slice(&i.to_le_bytes());
                v
            })
            .collect();
        let refs: Vec<&[u8]> = owned.iter().map(|v| v.as_slice()).collect();
        let bytes = write_test_parquet_with_pk_column(&refs);
        let meta = load_parquet_meta(bytes);

        assert!(should_read_pk_as_binary_with_limit(&meta, 1024));
    }
    fn parquet_meta_with_row_groups(lens: &[i32]) -> ParquetMetaData {
        let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int32, false)]));
        let mut bytes = Vec::new();
        let mut writer = ArrowWriter::try_new(&mut bytes, schema.clone(), None).unwrap();
        for &len in lens {
            let values = Int32Array::from_iter_values(0..len);
            let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(values)]).unwrap();
            writer.write(&batch).unwrap();
            writer.flush().unwrap();
        }
        writer.close().unwrap();
        ParquetMetaDataReader::new()
            .parse_and_finish(&bytes::Bytes::from(bytes))
            .unwrap()
    }

    #[test]
    fn test_has_uniform_row_groups() {
        let parquet_meta = parquet_meta_with_row_groups(&[3, 3, 2]);
        let synthetic = |lens: &[i64]| {
            use parquet::file::metadata::FileMetaData;
            let file = parquet_meta.file_metadata();
            let groups = lens
                .iter()
                .map(|&len| {
                    parquet_meta
                        .row_group(0)
                        .clone()
                        .into_builder()
                        .set_num_rows(len)
                        .build()
                        .unwrap()
                })
                .collect();
            let file = FileMetaData::new(
                file.version(),
                lens.iter().sum(),
                None,
                None,
                file.schema_descr_ptr(),
                None,
            );
            ParquetMetaData::new(file, groups)
        };
        for (lens, expected) in [
            (&[][..], true),
            (&[3][..], true),
            (&[3, 3, 2][..], true),
            (&[3, 3, 3][..], true),
            (&[5, 3, 2][..], false),
            (&[3, 5, 2][..], false),
            (&[3, 4][..], false),
            (&[0, 3][..], false),
            (&[3, 0, 2][..], false),
            (&[3, 0][..], false),
            (&[0][..], false),
        ] {
            assert_eq!(
                has_uniform_row_groups(&synthetic(lens)),
                expected,
                "{lens:?}"
            );
        }
    }

    #[test]
    fn test_selected_proven_offsets_stay_in_selection() {
        let rows: RoaringBitmap = [10, 11, 13, 15, 17].into_iter().collect();
        // Row group of 8 rows at file offset 10; the selection ends at row 6,
        // before proven row 7.
        let selection = RowSelection::from(vec![
            RowSelector::select(2),
            RowSelector::skip(2),
            RowSelector::select(2),
        ]);
        assert_eq!(
            vec![0, 1, 5],
            selected_proven_offsets(Some(&selection), &rows, 10, 8, 5)
        );
        assert_eq!(
            vec![0, 1, 3, 5, 7],
            selected_proven_offsets(None, &rows, 10, 8, 5)
        );
    }

    #[test]
    fn test_exact_row_selection_uses_actual_row_group_sizes() {
        let parquet_meta = parquet_meta_with_row_groups(&[3, 5, 2]);
        assert!(!has_uniform_row_groups(&parquet_meta));
        let rows = RoaringBitmap::from_iter([1, 2, 3, 7, 8, 9]);
        // Sizing by the first row group would end row group 1 before row 7.
        let selection = exact_row_selection(&rows, &parquet_meta);
        let selected: Vec<_> = selection
            .iter()
            .map(|(row_group, selection)| (*row_group, selection.clone()))
            .collect();
        assert_eq!(
            selected,
            vec![
                (
                    0,
                    RowSelection::from(vec![RowSelector::skip(1), RowSelector::select(2)])
                ),
                (
                    1,
                    RowSelection::from(vec![
                        RowSelector::select(1),
                        RowSelector::skip(3),
                        RowSelector::select(1),
                    ])
                ),
                (2, RowSelection::from(vec![RowSelector::select(2)])),
            ]
        );

        // File offsets must use the true group boundaries when the first is larger.
        let parquet_meta = parquet_meta_with_row_groups(&[5, 3, 2]);
        assert!(!has_uniform_row_groups(&parquet_meta));
        let selection = exact_row_selection(&RoaringBitmap::from_iter([9]), &parquet_meta);
        let selected: Vec<_> = selection
            .iter()
            .map(|(row_group, selection)| (*row_group, selection.clone()))
            .collect();
        assert_eq!(
            selected,
            vec![(
                2,
                RowSelection::from(vec![RowSelector::skip(1), RowSelector::select(1)])
            )]
        );
        assert!(has_uniform_row_groups(&parquet_meta_with_row_groups(&[
            3, 3, 2
        ])));
    }

    #[cfg(feature = "enterprise")]
    #[tokio::test]
    async fn test_remote_read_target_is_shared_across_observing_regions() {
        use bytes::Bytes;
        use object_store::services::Memory;
        use store_api::storage::RegionId;

        use crate::cache::CacheManager;
        use crate::cache::remote_cache::RemoteReadContext;
        use crate::cache::remote_cache::read_data_ranges;
        use crate::cache::test_util::InMemoryRemoteCache;
        use table::predicate::Predicate;

        // Two logical regions read the same physical SST after a split or merge.
        // The target comes from the real reader, so routing inputs are whatever
        // the manifest entry and scan provide, not a test fixture.
        let memory = Arc::new(InMemoryRemoteCache::default());
        let strategy = CacheStrategy::EnableAll(Arc::new(
            CacheManager::builder()
                .remote_cache(Some(memory.clone()))
                .build(),
        ));
        let (mut builder, _metadata) = prefilter_test_builder(
            ObjectStore::new(Memory::default()).unwrap(),
            Predicate::new(vec![col("field_0").gt_eq(lit(0_u64))]),
            strategy,
        )
        .await;

        let context = |region: RegionId| {
            Arc::new(RemoteReadContext {
                storage_name: Some("S3".to_string()),
                time_window_size: Some(60),
                logical_region_id: Some(region),
            })
        };
        builder.remote_read = Some(context(RegionId::new(1, 2)));
        let first = builder.remote_read_target().unwrap();
        builder.remote_read = Some(context(RegionId::new(1, 3)));
        let second = builder.remote_read_target().unwrap();

        assert_eq!(first.object.storage_name, second.object.storage_name);
        assert_eq!(first.object.path, second.object.path);
        assert_eq!(
            first.object.physical_region_id,
            second.object.physical_region_id
        );
        assert_eq!(
            first.object.time_window_start,
            second.object.time_window_start
        );
        assert_ne!(
            first.object.logical_region_id,
            second.object.logical_region_id
        );

        // A read from the second observer reuses what the first one published.
        memory.insert(&first.object, Bytes::from_static(b"shared"));
        let hits =
            read_data_ranges(&second.cache, &second.object, std::slice::from_ref(&(0..6))).await;
        assert_eq!(hits[0].as_deref(), Some(&b"shared"[..]));
    }

    fn json_leaf_type_hint(path: &[&str], data_type: ConcreteDataType) -> JsonTypeHint {
        JsonTypeHint {
            path: path.iter().map(|segment| segment.to_string()).collect(),
            data_type,
            inverted_index: false,
            skipping_index: None,
            fulltext_index: None,
        }
    }

    fn json_leaf_settings() -> JsonSettings {
        JsonSettings::try_new(
            vec![
                json_leaf_type_hint(&["i"], ConcreteDataType::int64_datatype()),
                json_leaf_type_hint(&["u"], ConcreteDataType::uint64_datatype()),
                json_leaf_type_hint(&["f"], ConcreteDataType::float64_datatype()),
                json_leaf_type_hint(&["s"], ConcreteDataType::string_datatype()),
                json_leaf_type_hint(&["b"], ConcreteDataType::boolean_datatype()),
                json_leaf_type_hint(&["a", "b"], ConcreteDataType::int64_datatype()),
                json_leaf_type_hint(&["a.b"], ConcreteDataType::int64_datatype()),
                json_leaf_type_hint(&["code"], ConcreteDataType::int64_datatype()),
            ],
            Some(0),
        )
        .unwrap()
    }

    fn full_json_leaf_target() -> JsonNativeType {
        JsonNativeType::Object(JsonObjectType::from([
            ("i".to_string(), JsonNativeType::i64()),
            ("u".to_string(), JsonNativeType::u64()),
            ("f".to_string(), JsonNativeType::f64()),
            ("s".to_string(), JsonNativeType::String),
            ("b".to_string(), JsonNativeType::Bool),
            (
                "a".to_string(),
                JsonNativeType::Object(JsonObjectType::from([(
                    "b".to_string(),
                    JsonNativeType::i64(),
                )])),
            ),
            ("a.b".to_string(), JsonNativeType::i64()),
            ("code".to_string(), JsonNativeType::i64()),
        ]))
    }

    fn json_leaf_dictionary_pk(rows: usize) -> ArrayRef {
        let mut keys = BinaryDictionaryBuilder::<UInt32Type>::new();
        for _ in 0..rows {
            keys.append(b"series").unwrap();
        }
        Arc::new(keys.finish())
    }

    struct WrittenJsonLeafSst {
        object_store: ObjectStore,
        file_handle: FileHandle,
        table_dir: String,
        metadata: RegionMetadataRef,
        parquet_meta: Arc<ParquetMetaData>,
    }

    async fn write_json_leaf_sst(
        metadata: RegionMetadataRef,
        batch: RecordBatch,
        rows_per_group: usize,
        dir: &str,
        statistics: Option<EnabledStatistics>,
    ) -> WrittenJsonLeafSst {
        let rows = batch.num_rows();
        let file_handle = sst_file_handle(0, rows as i64);
        let file_path = file_handle.file_path(dir, PathType::Bare);
        let object_store = ObjectStore::new(Memory::default()).unwrap();
        let mut props =
            WriterProperties::builder().set_key_value_metadata(Some(vec![KeyValue::new(
                PARQUET_METADATA_KEY.to_string(),
                metadata.to_json().unwrap(),
            )]));
        if let Some(statistics) = statistics {
            props = props.set_statistics_enabled(statistics);
        }
        let props = props.build();
        let mut bytes = Vec::new();
        let mut writer = ArrowWriter::try_new(&mut bytes, batch.schema(), Some(props)).unwrap();
        let mut offset = 0;
        while offset < rows {
            let len = rows_per_group.min(rows - offset);
            writer.write(&batch.slice(offset, len)).unwrap();
            writer.flush().unwrap();
            offset += len;
        }
        writer.close().unwrap();
        let file_size = bytes.len() as u64;
        object_store.write(&file_path, bytes).await.unwrap();
        let mut cache_metrics = MetadataCacheMetrics::default();
        let loader = MetadataLoader::new(object_store.clone(), &file_path, file_size);
        let parquet_meta = Arc::new(loader.load(&mut cache_metrics).await.unwrap());
        WrittenJsonLeafSst {
            object_store,
            file_handle,
            table_dir: dir.to_string(),
            metadata,
            parquet_meta,
        }
    }

    fn json_leaf_behavior_metadata(settings: &JsonSettings, v1: bool) -> RegionMetadataRef {
        let mut builder = RegionMetadataBuilder::new(RegionId::new(1024, 0));
        let mut json_schema =
            ColumnSchema::new("j", ConcreteDataType::json2(JsonNativeType::object()), true);
        let metadata = if v1 {
            JsonMetadata::new_v1(settings.clone())
        } else {
            JsonMetadata::new(settings.clone())
        };
        json_schema.with_extension_type(&Json2ExtensionType::new(Arc::new(metadata)));
        builder.push_column_metadata(ColumnMetadata {
            column_schema: json_schema,
            semantic_type: SemanticType::Field,
            column_id: 0,
        });
        for (id, name, data_type) in [
            (1, "ord_i", ConcreteDataType::int64_datatype()),
            (2, "ord_u", ConcreteDataType::uint64_datatype()),
            (3, "ord_f", ConcreteDataType::float64_datatype()),
            (4, "ord_s", ConcreteDataType::string_datatype()),
            (5, "ord_b", ConcreteDataType::boolean_datatype()),
            (6, "ord_n", ConcreteDataType::int64_datatype()),
            (7, "ord_code", ConcreteDataType::int64_datatype()),
            (8, "ord_dot", ConcreteDataType::int64_datatype()),
        ] {
            builder.push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new(name, data_type, true),
                semantic_type: SemanticType::Field,
                column_id: id,
            });
        }
        builder.push_column_metadata(ColumnMetadata {
            column_schema: ColumnSchema::new(
                "ts",
                ConcreteDataType::timestamp_millisecond_datatype(),
                false,
            ),
            semantic_type: SemanticType::Timestamp,
            column_id: 9,
        });
        Arc::new(builder.build().unwrap())
    }

    async fn json_leaf_behavior_sst() -> WrittenJsonLeafSst {
        json_leaf_behavior_sst_with_layout(false, None).await
    }

    /// Same rows and metadata as [`json_leaf_behavior_sst`], written in the legacy V1 layout.
    async fn json_leaf_behavior_v1_sst() -> WrittenJsonLeafSst {
        json_leaf_behavior_sst_with_layout(true, None).await
    }

    async fn json_leaf_behavior_no_stats_sst() -> WrittenJsonLeafSst {
        json_leaf_behavior_sst_with_layout(false, Some(EnabledStatistics::None)).await
    }

    /// Eight rows over four row groups of two rows, with the matching ordinary columns
    /// `ord_*` for the materialized JSON2 paths of `j`.
    async fn json_leaf_behavior_sst_with_layout(
        v1: bool,
        statistics: Option<EnabledStatistics>,
    ) -> WrittenJsonLeafSst {
        let settings = json_leaf_settings();
        let nested = StructArray::new(
            Fields::from([Arc::new(Field::new("b", DataType::Int64, true))]),
            vec![Arc::new(Int64Array::from(vec![
                Some(7),
                Some(8),
                Some(99),
                None,
                Some(9),
                Some(10),
                Some(99),
                Some(11),
            ])) as ArrayRef],
            Some(NullBuffer::from(vec![
                true, true, false, true, true, true, false, true,
            ])),
        );
        let ord_i: ArrayRef = Arc::new(Int64Array::from(vec![
            Some(10),
            Some(20),
            Some(30),
            None,
            Some(50),
            Some(60),
            Some(70),
            Some(80),
        ]));
        let ord_u: ArrayRef = Arc::new(UInt64Array::from(vec![
            Some(u64::MAX - 10),
            Some(u64::MAX - 5),
            Some(u64::MAX - 20),
            None,
            Some(u64::MAX - 1),
            Some(u64::MAX),
            Some(5),
            Some(10),
        ]));
        let ord_f: ArrayRef = Arc::new(Float64Array::from(vec![
            Some(1.5),
            Some(2.5),
            Some(-3.0),
            Some(-2.0),
            Some(10.0),
            Some(10.5),
            Some(4.0),
            Some(4.5),
        ]));
        let ord_s: ArrayRef = Arc::new(StringArray::from(vec![
            "a", "b", "m", "n", "x", "y", "z", "zz",
        ]));
        let ord_b: ArrayRef = Arc::new(BooleanArray::from(vec![
            Some(false),
            Some(false),
            Some(false),
            Some(true),
            Some(true),
            Some(true),
            Some(false),
            Some(true),
        ]));
        let ord_n: ArrayRef = Arc::new(Int64Array::from(vec![
            Some(7),
            Some(8),
            None,
            None,
            Some(9),
            Some(10),
            None,
            Some(11),
        ]));
        let ord_dot: ArrayRef = Arc::new(Int64Array::from(vec![
            100, 100, 200, 300, 400, 500, 600, 700,
        ]));
        let ord_code: ArrayRef = Arc::new(Int64Array::from(vec![
            200, 200, 300, 300, 400, 400, 500, 500,
        ]));
        let legacy_fields = Fields::from(vec![
            Arc::new(Field::new("i", DataType::Int64, true)),
            Arc::new(Field::new("u", DataType::UInt64, true)),
            Arc::new(Field::new("f", DataType::Float64, true)),
            Arc::new(Field::new("s", DataType::Utf8, true)),
            Arc::new(Field::new("b", DataType::Boolean, true)),
            Arc::new(Field::new("a", nested.data_type().clone(), true)),
            Arc::new(Field::new("a.b", DataType::Int64, true)),
            Arc::new(Field::new("code", DataType::Int64, true)),
        ]);
        let legacy: ArrayRef = Arc::new(StructArray::new(
            legacy_fields,
            vec![
                ord_i.clone(),
                ord_u.clone(),
                ord_f.clone(),
                ord_s.clone(),
                ord_b.clone(),
                Arc::new(nested) as ArrayRef,
                ord_dot.clone(),
                ord_code.clone(),
            ],
            None,
        ));
        let physical = if v1 {
            legacy.clone()
        } else {
            let extension = Field::new("j", legacy.data_type().clone(), true)
                .with_extension_type(Json2ExtensionType::default());
            JsonArray::from(&legacy)
                .rewrite_to_v2_with_type_hint_mismatch_policy(
                    &extension,
                    &settings,
                    &settings,
                    TypeHintMismatchPolicy::CoerceOrNull,
                )
                .unwrap()
        };
        let metadata = json_leaf_behavior_metadata(&settings, v1);
        let mut options = crate::sst::FlatSchemaOptions::default();
        options
            .concretized_json_types
            .insert("j".to_string(), physical.data_type().clone());
        let schema = crate::sst::to_flat_sst_arrow_schema(&metadata, &options);
        let rows = 8;
        let columns = schema
            .fields()
            .iter()
            .map(|field| match field.name().as_str() {
                "j" => physical.clone(),
                "ord_i" => ord_i.clone(),
                "ord_u" => ord_u.clone(),
                "ord_f" => ord_f.clone(),
                "ord_s" => ord_s.clone(),
                "ord_b" => ord_b.clone(),
                "ord_n" => ord_n.clone(),
                "ord_code" => ord_code.clone(),
                "ord_dot" => ord_dot.clone(),
                "ts" => Arc::new(TimestampMillisecondArray::from_iter_values(0..rows as i64))
                    as ArrayRef,
                "__primary_key" => json_leaf_dictionary_pk(rows),
                "__sequence" => Arc::new(UInt64Array::from_value(1, rows)) as ArrayRef,
                "__op_type" => {
                    Arc::new(UInt8Array::from_value(OpType::Put as u8, rows)) as ArrayRef
                }
                other => panic!("unexpected column {other}"),
            })
            .collect::<Vec<_>>();
        let batch = RecordBatch::try_new(schema, columns).unwrap();
        let dir = if v1 {
            "json2_leaf_behavior_v1"
        } else {
            "json2_leaf_behavior"
        };
        write_json_leaf_sst(metadata, batch, 2, dir, statistics).await
    }

    type TwoJsonObjectRow<'a> = (
        Option<i64>,
        Option<&'a str>,
        Option<&'a str>,
        Option<&'a str>,
    );

    fn two_json_leaf_settings() -> JsonSettings {
        JsonSettings::try_new(
            vec![
                json_leaf_type_hint(&["status"], ConcreteDataType::int64_datatype()),
                json_leaf_type_hint(&["region"], ConcreteDataType::string_datatype()),
            ],
            Some(0),
        )
        .unwrap()
    }

    fn two_json_leaf_metadata(settings: &JsonSettings) -> RegionMetadataRef {
        let mut builder = RegionMetadataBuilder::new(RegionId::new(1024, 0));
        for (column_id, name) in [(0, "j"), (1, "r")] {
            let mut json_schema = ColumnSchema::new(
                name,
                ConcreteDataType::json2(JsonNativeType::object()),
                true,
            );
            json_schema.with_extension_type(&Json2ExtensionType::new(Arc::new(JsonMetadata::new(
                settings.clone(),
            ))));
            builder.push_column_metadata(ColumnMetadata {
                column_schema: json_schema,
                semantic_type: SemanticType::Field,
                column_id,
            });
        }
        builder.push_column_metadata(ColumnMetadata {
            column_schema: ColumnSchema::new(
                "ts",
                ConcreteDataType::timestamp_millisecond_datatype(),
                false,
            ),
            semantic_type: SemanticType::Timestamp,
            column_id: 2,
        });
        Arc::new(builder.build().unwrap())
    }

    fn two_json_object_column(
        rows: &[TwoJsonObjectRow<'_>],
        name: &str,
        settings: &JsonSettings,
        options: &mut crate::sst::FlatSchemaOptions,
    ) -> ArrayRef {
        let legacy: ArrayRef = Arc::new(StructArray::new(
            Fields::from(vec![
                Arc::new(Field::new("status", DataType::Int64, true)),
                Arc::new(Field::new("region", DataType::Utf8, true)),
                Arc::new(Field::new("note", DataType::Utf8, true)),
                Arc::new(Field::new("num", DataType::Utf8, true)),
            ]),
            vec![
                Arc::new(Int64Array::from(
                    rows.iter().map(|row| row.0).collect::<Vec<_>>(),
                )) as ArrayRef,
                Arc::new(StringArray::from(
                    rows.iter().map(|row| row.1).collect::<Vec<_>>(),
                )) as ArrayRef,
                Arc::new(StringArray::from(
                    rows.iter().map(|row| row.2).collect::<Vec<_>>(),
                )) as ArrayRef,
                Arc::new(StringArray::from(
                    rows.iter().map(|row| row.3).collect::<Vec<_>>(),
                )) as ArrayRef,
            ],
            None,
        ));
        let extension = Field::new(name, legacy.data_type().clone(), true)
            .with_extension_type(Json2ExtensionType::default());
        let physical = JsonArray::from(&legacy)
            .rewrite_to_v2_with_type_hint_mismatch_policy(
                &extension,
                settings,
                settings,
                TypeHintMismatchPolicy::CoerceOrNull,
            )
            .unwrap();
        options
            .concretized_json_types
            .insert(name.to_string(), physical.data_type().clone());
        physical
    }

    /// Two JSON2 objects per row with different siblings and remainders, written without
    /// statistics so the bound leaf has to filter rows in the prefilter pass.
    async fn two_json_leaf_no_stats_sst() -> WrittenJsonLeafSst {
        two_json_leaf_no_stats_sst_with_null_root(false).await
    }

    async fn two_json_leaf_no_stats_sst_with_null_root(null_root: bool) -> WrittenJsonLeafSst {
        let settings = two_json_leaf_settings();
        let mut options = crate::sst::FlatSchemaOptions::default();
        let j = two_json_object_column(
            &[
                (Some(500), Some("us-east"), Some("a0"), Some("2.5")),
                (Some(404), Some("eu-west"), Some("a1"), Some("0.25")),
                (
                    Some(200),
                    Some("us"),
                    Some("a2"),
                    Some("1.0000000596046448"),
                ),
                (Some(404), None, Some("a3"), Some("3.0")),
                (Some(500), Some("us-west"), None, Some("0.5")),
                (Some(300), Some("US-EAST"), Some("a5"), Some("4.5")),
                (Some(500), Some("us-east-1"), Some("a6"), Some("0.125")),
                (Some(418), Some("us-"), Some("a7"), Some("7.0")),
            ],
            "j",
            &settings,
            &mut options,
        );
        let j = if null_root {
            let j = j.as_any().downcast_ref::<StructArray>().unwrap();
            Arc::new(StructArray::new(
                j.fields().clone(),
                j.columns().to_vec(),
                Some(NullBuffer::from(vec![
                    true, true, true, false, true, true, true, true,
                ])),
            )) as ArrayRef
        } else {
            j
        };
        let r = two_json_object_column(
            &[
                (Some(200), Some("eu-west"), Some("b0"), Some("0.5")),
                (Some(500), Some("ap-south"), Some("b1"), Some("6.0")),
                (Some(500), None, Some("b2"), Some("0.75")),
                (Some(404), Some("us-east"), Some("b3"), Some("2.0")),
                (Some(201), Some("us-west"), Some("b4"), Some("9.0")),
                (Some(200), Some("eu-central"), Some("b5"), Some("1.5")),
                (Some(200), Some("us-east-1"), Some("b6"), Some("0.125")),
                (Some(418), Some("us-"), Some("b7"), Some("8.0")),
            ],
            "r",
            &settings,
            &mut options,
        );
        let metadata = two_json_leaf_metadata(&settings);
        let schema = crate::sst::to_flat_sst_arrow_schema(&metadata, &options);
        let rows = 8;
        let columns = schema
            .fields()
            .iter()
            .map(|field| match field.name().as_str() {
                "j" => j.clone(),
                "r" => r.clone(),
                "ts" => Arc::new(TimestampMillisecondArray::from_iter_values(0..rows as i64))
                    as ArrayRef,
                "__primary_key" => json_leaf_dictionary_pk(rows),
                "__sequence" => Arc::new(UInt64Array::from_value(1, rows)) as ArrayRef,
                "__op_type" => {
                    Arc::new(UInt8Array::from_value(OpType::Put as u8, rows)) as ArrayRef
                }
                other => panic!("unexpected column {other}"),
            })
            .collect::<Vec<_>>();
        let batch = RecordBatch::try_new(schema, columns).unwrap();
        write_json_leaf_sst(
            metadata,
            batch,
            2,
            "json2_leaf_two_objects",
            Some(EnabledStatistics::None),
        )
        .await
    }

    fn two_json_leaf_read_columns(sst: &WrittenJsonLeafSst) -> ReadColumns {
        let ts = sst.metadata.time_index_column().column_id;
        ReadColumns::new(vec![0, 1, ts]).with_json_target_types(BTreeMap::from([
            (0, JsonNativeType::Variant),
            (1, JsonNativeType::Variant),
        ]))
    }

    fn two_json_leaf_index(sst: &WrittenJsonLeafSst, path: &[&str]) -> usize {
        find_leaf_index(
            sst.parquet_meta.file_metadata().schema_descr(),
            &path
                .iter()
                .map(|segment| segment.to_string())
                .collect::<Vec<_>>(),
        )
        .unwrap()
    }

    fn two_json_remainder_leaf(sst: &WrittenJsonLeafSst, root: &str, child: &str) -> usize {
        two_json_leaf_index(
            sst,
            &[root, datatypes::json::JSON2_REMAINDER_FIELD_NAME, child],
        )
    }

    /// Reads the written file's Arrow schema to check the physical JSON2 layout it stores.
    fn json_leaf_root_layout(sst: &WrittenJsonLeafSst) -> Json2PhysicalLayout {
        let file_meta = sst.parquet_meta.file_metadata();
        let arrow_schema =
            parquet_to_arrow_schema(file_meta.schema_descr(), file_meta.key_value_metadata())
                .unwrap();
        let (_, field) = arrow_schema.column_with_name("j").unwrap();
        Json2PhysicalLayout::try_from_root(field).unwrap()
    }

    fn json_leaf_full_read_columns(sst: &WrittenJsonLeafSst) -> ReadColumns {
        let ids = sst
            .metadata
            .column_metadatas
            .iter()
            .map(|column| column.column_id)
            .collect::<Vec<_>>();
        ReadColumns::new(ids).with_json_target_types(BTreeMap::from([(0, full_json_leaf_target())]))
    }

    fn json_leaf_projection(sst: &WrittenJsonLeafSst, target: JsonNativeType) -> ReadColumns {
        let ts = sst.metadata.time_index_column().column_id;
        ReadColumns::new(vec![0, ts]).with_json_target_types(BTreeMap::from([(0, target)]))
    }

    fn json_leaf_builder(
        sst: &WrittenJsonLeafSst,
        predicate: Predicate,
        read_cols: ReadColumns,
    ) -> ParquetReaderBuilder {
        ParquetReaderBuilder::new(
            sst.table_dir.clone(),
            PathType::Bare,
            sst.file_handle.clone(),
            sst.object_store.clone(),
        )
        .expected_metadata(Some(sst.metadata.clone()))
        .predicate(Some(predicate))
        .projection(Some(read_cols))
        .enable_predicate_prefilter(false)
    }

    async fn json_leaf_groups(builder: ParquetReaderBuilder) -> Vec<usize> {
        let mut metrics = ReaderMetrics::default();
        let (_, selection) = builder
            .build_reader_input(&mut metrics)
            .await
            .unwrap()
            .unwrap();
        selection.iter().map(|(group, _)| *group).collect()
    }

    fn json_leaf_prefilter_builder(
        sst: &WrittenJsonLeafSst,
        predicate: Predicate,
        read_cols: ReadColumns,
    ) -> ParquetReaderBuilder {
        json_leaf_builder(sst, predicate, read_cols).enable_predicate_prefilter(true)
    }

    async fn json_leaf_read_with_predicate(
        sst: &WrittenJsonLeafSst,
        predicate: Predicate,
        read_cols: ReadColumns,
    ) -> (Vec<usize>, Vec<RecordBatch>) {
        let mut metrics = ReaderMetrics::default();
        let (context, selection) = json_leaf_prefilter_builder(sst, predicate, read_cols)
            .build_reader_input(&mut metrics)
            .await
            .unwrap()
            .unwrap();
        let groups = selection.iter().map(|(group, _)| *group).collect();
        let mut reader = ParquetReader::new(Arc::new(context), selection)
            .await
            .unwrap();
        let mut batches = Vec::new();
        while let Some(batch) = reader.next_record_batch().await.unwrap() {
            batches.push(batch);
        }
        (groups, batches)
    }

    fn json_object_rows(
        batches: &[RecordBatch],
    ) -> Vec<(i64, serde_json::Value, serde_json::Value)> {
        let mut rows = Vec::new();
        for batch in batches {
            let ts_index = batch.schema().index_of("ts").unwrap();
            let ts = batch
                .column(ts_index)
                .as_any()
                .downcast_ref::<TimestampMillisecondArray>()
                .unwrap();
            let j = JsonArray::from(batch.column_by_name("j").unwrap());
            let r = JsonArray::from(batch.column_by_name("r").unwrap());
            for i in 0..batch.num_rows() {
                rows.push((
                    ts.value(i),
                    j.try_get_value(i).unwrap(),
                    r.try_get_value(i).unwrap(),
                ));
            }
        }
        rows
    }

    async fn read_json_leaf_batches(
        sst: &WrittenJsonLeafSst,
        predicate: Option<Predicate>,
        read_cols: ReadColumns,
    ) -> Vec<RecordBatch> {
        let mut builder = ParquetReaderBuilder::new(
            sst.table_dir.clone(),
            PathType::Bare,
            sst.file_handle.clone(),
            sst.object_store.clone(),
        )
        .expected_metadata(Some(sst.metadata.clone()))
        .projection(Some(read_cols))
        .enable_predicate_prefilter(true);
        if let Some(predicate) = predicate {
            builder = builder.predicate(Some(predicate));
        }
        let mut metrics = ReaderMetrics::default();
        let (context, selection) = builder
            .build_reader_input(&mut metrics)
            .await
            .unwrap()
            .unwrap();
        let mut reader = ParquetReader::new(Arc::new(context), selection)
            .await
            .unwrap();
        let mut batches = Vec::new();
        while let Some(batch) = reader.next_record_batch().await.unwrap() {
            batches.push(batch);
        }
        batches
    }

    async fn read_json_objects(
        sst: &WrittenJsonLeafSst,
        predicate: Predicate,
        read_cols: ReadColumns,
    ) -> Vec<(i64, serde_json::Value, serde_json::Value)> {
        json_object_rows(&read_json_leaf_batches(sst, Some(predicate), read_cols).await)
    }

    async fn read_json_objects_filtered_above(
        sst: &WrittenJsonLeafSst,
        expr: Expr,
        read_cols: ReadColumns,
    ) -> Vec<(i64, serde_json::Value, serde_json::Value)> {
        let batches = read_json_leaf_batches(sst, None, read_cols).await;
        let schema = batches
            .first()
            .expect("two-JSON2 fixture has rows")
            .schema();
        let upper = Predicate::to_physical_expr(&expr, &schema).unwrap();
        let filtered = batches
            .iter()
            .map(|batch| batch_filter(batch, &upper).unwrap())
            .collect::<Vec<_>>();
        json_object_rows(&filtered)
    }

    fn json_leaf_regex(path: &str, op: Operator, pattern: &str) -> Expr {
        Expr::BinaryExpr(datafusion_expr::BinaryExpr::new(
            Box::new(json_leaf_get(path, None)),
            op,
            Box::new(lit(ScalarValue::Utf8View(Some(pattern.to_string())))),
        ))
    }

    /// Asserts the no-statistics fixture keeps every row group and that the prefilter pass
    /// reads exactly the bound leaves, while the pass drops rows.
    async fn assert_two_json_prefilter(
        sst: &WrittenJsonLeafSst,
        predicate: Predicate,
        read_cols: ReadColumns,
        expected_leaves: &[usize],
        excluded_leaves: &[usize],
    ) {
        let mut metrics = ReaderMetrics::default();
        let (context, selection) = json_leaf_prefilter_builder(sst, predicate, read_cols)
            .build_reader_input(&mut metrics)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            vec![0, 1, 2, 3],
            selection
                .iter()
                .map(|(group, _)| *group)
                .collect::<Vec<_>>(),
            "the no-statistics file keeps every row group"
        );
        let reader_builder = context.reader_builder();
        let prefilter = reader_builder.prefilter_builder.as_ref().unwrap().build(0);
        let parquet_schema = sst.parquet_meta.file_metadata().schema_descr();
        let projection = prefilter_read_projection(&prefilter, parquet_schema).unwrap();
        let actual_leaves = (0..parquet_schema.num_columns())
            .filter(|leaf| projection.leaf_included(*leaf))
            .collect::<Vec<_>>();
        let mut expected_leaves = expected_leaves.to_vec();
        expected_leaves.sort_unstable();
        assert_eq!(expected_leaves, actual_leaves, "projected leaves");
        for leaf in excluded_leaves {
            assert!(
                !projection.leaf_included(*leaf),
                "leaf {leaf} was projected"
            );
        }
        let mut filtered_rows = 0;
        for group in selection.iter().map(|(group, _)| *group) {
            filtered_rows += execute_test_prefilter(reader_builder, group)
                .await
                .filtered_rows;
        }
        assert!(
            filtered_rows > 0,
            "the bound leaf must drop rows in the prefilter pass"
        );
    }

    fn json_leaf_batches_text(batches: &[RecordBatch]) -> String {
        batches
            .iter()
            .map(|batch| batch.pretty_print())
            .collect::<Vec<_>>()
            .join("\n")
    }

    fn json_leaf_row_timestamps(batches: &[RecordBatch]) -> Vec<i64> {
        batches
            .iter()
            .flat_map(|batch| {
                let idx = batch.schema().index_of("ts").unwrap();
                batch
                    .column(idx)
                    .as_any()
                    .downcast_ref::<TimestampMillisecondArray>()
                    .unwrap()
                    .values()
                    .to_vec()
            })
            .collect()
    }

    async fn assert_json_leaf_filter_matches_ordinary(
        sst: &WrittenJsonLeafSst,
        json_predicate: Predicate,
        ordinary_predicate: Predicate,
        expected_groups: &[usize],
        expected_rows: &[i64],
    ) {
        let read_cols = json_leaf_full_read_columns(sst);
        let (json_groups, json_batches) =
            json_leaf_read_with_predicate(sst, json_predicate, read_cols.clone()).await;
        let (ordinary_groups, ordinary_batches) =
            json_leaf_read_with_predicate(sst, ordinary_predicate, read_cols).await;

        assert_eq!(ordinary_groups, json_groups, "row groups");
        assert_eq!(
            json_leaf_batches_text(&ordinary_batches),
            json_leaf_batches_text(&json_batches),
            "complete batches"
        );
        assert_eq!(expected_groups, json_groups.as_slice(), "row groups");
        assert_eq!(
            expected_rows,
            json_leaf_row_timestamps(&json_batches).as_slice(),
            "rows"
        );
        let schema = json_batches.first().unwrap().schema();
        for column in &sst.metadata.column_metadatas {
            assert!(
                schema
                    .column_with_name(&column.column_schema.name)
                    .is_some(),
                "missing column {}",
                column.column_schema.name
            );
        }
    }

    async fn assert_json_leaf_or_is_conservative(
        sst: &WrittenJsonLeafSst,
        json_predicate: Predicate,
        ordinary_predicate: Predicate,
        expected_groups: &[usize],
        expected_rows: &[i64],
    ) {
        let read_cols = json_leaf_full_read_columns(sst);
        let (json_groups, json_batches) =
            json_leaf_read_with_predicate(sst, json_predicate, read_cols.clone()).await;
        let (ordinary_groups, ordinary_batches) =
            json_leaf_read_with_predicate(sst, ordinary_predicate, read_cols).await;

        assert_eq!(expected_groups, json_groups.as_slice(), "row groups");
        assert_eq!(ordinary_groups, json_groups, "row groups");
        assert_eq!(
            json_leaf_row_timestamps(&ordinary_batches),
            json_leaf_row_timestamps(&json_batches),
            "rows"
        );
        assert_eq!(
            json_leaf_batches_text(&ordinary_batches),
            json_leaf_batches_text(&json_batches),
            "complete batches"
        );
        let rows = json_leaf_row_timestamps(&json_batches);
        for row in expected_rows {
            assert!(rows.contains(row), "missing matching row {row}");
        }
    }

    async fn json_leaf_cached_groups(
        sst: &WrittenJsonLeafSst,
        predicate: Predicate,
        read_cols: ReadColumns,
        cache: CacheStrategy,
    ) -> (Vec<usize>, ReaderFilterMetrics) {
        let mut metrics = ReaderMetrics::default();
        let (_, selection) = json_leaf_builder(sst, predicate, read_cols)
            .cache(cache)
            .build_reader_input(&mut metrics)
            .await
            .unwrap()
            .unwrap();
        (
            selection.iter().map(|(group, _)| *group).collect(),
            metrics.filter_metrics,
        )
    }

    fn json_leaf_get(path: &str, type_null: Option<ScalarValue>) -> Expr {
        let mut args = vec![col("j"), lit(path)];
        if let Some(type_null) = type_null {
            args.push(lit(type_null));
        }
        Expr::ScalarFunction(ScalarFunction::new_udf(JsonGetWithType::udf(), args))
    }

    fn json_leaf_i(path: &str) -> Expr {
        json_leaf_get(path, Some(ScalarValue::Int64(None)))
    }

    fn json_leaf_u(path: &str) -> Expr {
        json_leaf_get(path, Some(ScalarValue::UInt64(None)))
    }

    fn json_leaf_f(path: &str) -> Expr {
        json_leaf_get(path, Some(ScalarValue::Float64(None)))
    }

    fn json_leaf_s(path: &str) -> Expr {
        json_leaf_get(path, None)
    }

    fn json_leaf_b(path: &str) -> Expr {
        json_leaf_get(path, Some(ScalarValue::Boolean(None)))
    }

    async fn assert_json_leaf_groups(
        sst: &WrittenJsonLeafSst,
        json_predicate: Predicate,
        ordinary_predicate: Predicate,
        expected: &[usize],
    ) {
        let read_cols = json_leaf_full_read_columns(sst);
        let json_groups =
            json_leaf_groups(json_leaf_builder(sst, json_predicate, read_cols.clone())).await;
        let ordinary_groups =
            json_leaf_groups(json_leaf_builder(sst, ordinary_predicate, read_cols)).await;
        assert_eq!(ordinary_groups, json_groups, "row groups");
        assert_eq!(expected, json_groups.as_slice(), "row groups");
    }

    #[tokio::test]
    async fn test_json_leaf_minmax_matches_ordinary_columns() {
        let sst = json_leaf_behavior_sst().await;
        let max_minus_one = u64::MAX - 1;
        let cases: Vec<(Expr, Expr, &[usize])> = vec![
            (
                json_leaf_i("i").eq(lit(ScalarValue::Int64(Some(50)))),
                col("ord_i").eq(lit(ScalarValue::Int64(Some(50)))),
                &[2],
            ),
            (
                json_leaf_u("u").eq(lit(ScalarValue::UInt64(Some(max_minus_one)))),
                col("ord_u").eq(lit(ScalarValue::UInt64(Some(max_minus_one)))),
                &[2],
            ),
            (
                json_leaf_f("f").eq(lit(ScalarValue::Float64(Some(10.5)))),
                col("ord_f").eq(lit(ScalarValue::Float64(Some(10.5)))),
                &[2],
            ),
            (
                json_leaf_s("s").eq(lit(ScalarValue::Utf8View(Some("m".to_string())))),
                col("ord_s").eq(lit(ScalarValue::Utf8(Some("m".to_string())))),
                &[1],
            ),
            (
                json_leaf_get("s", Some(ScalarValue::Utf8(None)))
                    .eq(lit(ScalarValue::Utf8View(Some("x".to_string())))),
                col("ord_s").eq(lit(ScalarValue::Utf8(Some("x".to_string())))),
                &[2],
            ),
            (
                json_leaf_b("b").eq(lit(ScalarValue::Boolean(Some(true)))),
                col("ord_b").eq(lit(ScalarValue::Boolean(Some(true)))),
                &[1, 2, 3],
            ),
            (
                json_leaf_i("i").lt(lit(ScalarValue::Int64(Some(30)))),
                col("ord_i").lt(lit(ScalarValue::Int64(Some(30)))),
                &[0],
            ),
            (
                json_leaf_u("u").lt(lit(ScalarValue::UInt64(Some(20)))),
                col("ord_u").lt(lit(ScalarValue::UInt64(Some(20)))),
                &[3],
            ),
            (
                json_leaf_f("f").gt(lit(ScalarValue::Float64(Some(4.2)))),
                col("ord_f").gt(lit(ScalarValue::Float64(Some(4.2)))),
                &[2, 3],
            ),
            (
                json_leaf_s("s").gt_eq(lit(ScalarValue::Utf8View(Some("n".to_string())))),
                col("ord_s").gt_eq(lit(ScalarValue::Utf8(Some("n".to_string())))),
                &[1, 2, 3],
            ),
            (
                json_leaf_i("i").in_list(
                    vec![
                        lit(ScalarValue::Int64(Some(20))),
                        lit(ScalarValue::Int64(Some(50))),
                    ],
                    false,
                ),
                col("ord_i").in_list(
                    vec![
                        lit(ScalarValue::Int64(Some(20))),
                        lit(ScalarValue::Int64(Some(50))),
                    ],
                    false,
                ),
                &[0, 2],
            ),
            (json_leaf_i("i").is_null(), col("ord_i").is_null(), &[1]),
            (
                json_leaf_i("i").between(
                    lit(ScalarValue::Int64(Some(20))),
                    lit(ScalarValue::Int64(Some(50))),
                ),
                col("ord_i").between(
                    lit(ScalarValue::Int64(Some(20))),
                    lit(ScalarValue::Int64(Some(50))),
                ),
                &[0, 1, 2],
            ),
            (
                json_leaf_i("i")
                    .eq(lit(ScalarValue::Int64(Some(20))))
                    .or(json_leaf_i("i").eq(lit(ScalarValue::Int64(Some(50))))),
                col("ord_i")
                    .eq(lit(ScalarValue::Int64(Some(20))))
                    .or(col("ord_i").eq(lit(ScalarValue::Int64(Some(50))))),
                &[0, 2],
            ),
        ];
        for (json_expr, ordinary_expr, expected) in cases {
            assert_json_leaf_groups(
                &sst,
                Predicate::new(vec![json_expr]),
                Predicate::new(vec![ordinary_expr]),
                expected,
            )
            .await;
        }
    }

    #[tokio::test]
    async fn test_json_leaf_minmax_nested_dotted_and_or() {
        let sst = json_leaf_behavior_sst().await;

        assert_json_leaf_groups(
            &sst,
            Predicate::new(vec![
                json_leaf_i("a.b").eq(lit(ScalarValue::Int64(Some(7)))),
            ]),
            Predicate::new(vec![col("ord_n").eq(lit(ScalarValue::Int64(Some(7))))]),
            &[0, 1],
        )
        .await;
        assert_json_leaf_groups(
            &sst,
            Predicate::new(vec![json_leaf_i("a.b").is_null()]),
            Predicate::new(vec![col("ord_n").is_null()]),
            &[1, 3],
        )
        .await;
        assert_json_leaf_groups(
            &sst,
            Predicate::new(vec![
                json_leaf_i(r#"$."a.b""#).eq(lit(ScalarValue::Int64(Some(500)))),
            ]),
            Predicate::new(vec![col("ord_dot").eq(lit(ScalarValue::Int64(Some(500))))]),
            &[2],
        )
        .await;
        assert_json_leaf_groups(
            &sst,
            Predicate::new(vec![
                json_leaf_i("i").eq(lit(ScalarValue::Int64(Some(50)))),
                json_leaf_i("code").eq(lit(ScalarValue::Int64(Some(400)))),
            ]),
            Predicate::new(vec![
                col("ord_i").eq(lit(ScalarValue::Int64(Some(50)))),
                col("ord_code").eq(lit(ScalarValue::Int64(Some(400)))),
            ]),
            &[2],
        )
        .await;
        assert_json_leaf_groups(
            &sst,
            Predicate::new(vec![
                json_leaf_i("i")
                    .eq(lit(ScalarValue::Int64(Some(50))))
                    .or(col("ord_dot").eq(lit(ScalarValue::Int64(Some(100))))),
            ]),
            Predicate::new(vec![
                col("ord_i")
                    .eq(lit(ScalarValue::Int64(Some(50))))
                    .or(col("ord_dot").eq(lit(ScalarValue::Int64(Some(100))))),
            ]),
            &[0, 2],
        )
        .await;
    }

    #[tokio::test]
    async fn test_json_leaf_minmax_gates_and_fallbacks() {
        let sst = json_leaf_behavior_sst().await;
        let read_cols = json_leaf_full_read_columns(&sst);
        let all_groups: &[usize] = &[0, 1, 2, 3];
        let i_eq_50 =
            || Predicate::new(vec![json_leaf_i("i").eq(lit(ScalarValue::Int64(Some(50))))]);

        for predicate in [
            Predicate::new(vec![
                json_leaf_i("missing").eq(lit(ScalarValue::Int64(Some(1)))),
            ]),
            Predicate::new(vec![
                json_leaf_get("i", Some(ScalarValue::Float64(None)))
                    .eq(lit(ScalarValue::Float64(Some(50.0)))),
            ]),
        ] {
            let groups =
                json_leaf_groups(json_leaf_builder(&sst, predicate, read_cols.clone())).await;
            assert_eq!(all_groups, groups.as_slice());
        }

        let target_mismatch = json_leaf_projection(
            &sst,
            JsonNativeType::Object(JsonObjectType::from([(
                "i".to_string(),
                JsonNativeType::String,
            )])),
        );
        let groups = json_leaf_groups(json_leaf_builder(&sst, i_eq_50(), target_mismatch)).await;
        assert_eq!(all_groups, groups.as_slice());

        for targets in [
            json_leaf_projection(
                &sst,
                JsonNativeType::Object(JsonObjectType::from([(
                    "i".to_string(),
                    JsonNativeType::i64(),
                )])),
            ),
            json_leaf_projection(&sst, JsonNativeType::Variant),
        ] {
            let groups = json_leaf_groups(json_leaf_builder(&sst, i_eq_50(), targets)).await;
            assert_eq!(vec![2], groups);
        }

        assert!(json_leaf_root_layout(&sst).is_version_2());
        let v1 = json_leaf_behavior_v1_sst().await;
        assert!(!json_leaf_root_layout(&v1).is_version_2());
        let groups = json_leaf_groups(json_leaf_builder(&sst, i_eq_50(), read_cols.clone())).await;
        assert_eq!(vec![2], groups);
        let v1_cols = json_leaf_full_read_columns(&v1);
        let groups = json_leaf_groups(json_leaf_builder(&v1, i_eq_50(), v1_cols)).await;
        assert_eq!(all_groups, groups.as_slice());

        let skip_fields = json_leaf_builder(&sst, i_eq_50(), read_cols.clone())
            .pre_filter_mode(PreFilterMode::SkipFields);
        assert_eq!(all_groups, json_leaf_groups(skip_fields).await.as_slice());
        let compaction = json_leaf_builder(&sst, i_eq_50(), read_cols.clone()).compaction(true);
        assert_eq!(all_groups, json_leaf_groups(compaction).await.as_slice());
        let rewrite = Arc::new(BTreeMap::from([(
            0,
            Json2TargetLayout {
                extension_metadata: serde_json::to_string(&JsonMetadata::new(
                    JsonSettings::default(),
                ))
                .unwrap(),
                target_layout: JsonSettings::default(),
                capture_shape: false,
            },
        )]));
        let rewritten =
            json_leaf_builder(&sst, i_eq_50(), read_cols.clone()).json2_rewrite_targets(rewrite);
        assert_eq!(all_groups, json_leaf_groups(rewritten).await.as_slice());

        let mixed = || {
            Predicate::new(vec![
                col("ts").lt(lit(ScalarValue::TimestampMillisecond(Some(6), None))),
                json_leaf_i("i").eq(lit(ScalarValue::Int64(Some(50)))),
            ])
        };
        let groups = json_leaf_groups(json_leaf_builder(&sst, mixed(), read_cols.clone())).await;
        assert_eq!(vec![2], groups);
        let groups =
            json_leaf_groups(json_leaf_builder(&sst, mixed(), read_cols).compaction(true)).await;
        assert_eq!(vec![0, 1, 2], groups);
    }

    #[tokio::test]
    async fn test_json_leaf_binding_reuses_duplicate_paths_and_keeps_remainder() {
        let sst = two_json_leaf_no_stats_sst().await;
        let file_meta = sst.parquet_meta.file_metadata();
        let parquet_schema = file_meta.schema_descr();
        let file_schema = Arc::new(
            parquet_to_arrow_schema(parquet_schema, file_meta.key_value_metadata()).unwrap(),
        );
        let read_format = FlatReadFormat::new(
            sst.metadata.clone(),
            two_json_leaf_read_columns(&sst),
            Some(file_schema),
            "test",
            false,
        )
        .unwrap();
        let dynamic_filter = new_test_dynamic_filter();
        let materialized = || json_leaf_i("status").is_not_null();
        let remainder = || json_leaf_s("note").is_not_null();
        let predicate = Predicate::with_dyn_filters(
            vec![materialized(), materialized(), remainder(), remainder()],
            vec![dynamic_filter.clone()],
        );
        let leaf = bind_json_predicate(
            &predicate,
            &sst.metadata,
            Some(sst.metadata.as_ref()),
            &read_format,
            parquet_schema,
            BindingMode::Materialized,
        )
        .unwrap();
        let cached = leaf.bindings.bindings();
        assert!(Arc::ptr_eq(&cached, &leaf.bindings.bindings()));
        assert_eq!(1, cached.len());
        assert_eq!(vec!["status".to_string()], cached[0].path);
        assert_eq!(
            Some(two_json_leaf_index(&sst, &["j", "status"])),
            cached[0].leaf_index()
        );
        assert_eq!(leaf.predicate.exprs()[0], leaf.predicate.exprs()[1]);
        assert_eq!(predicate.exprs()[2], leaf.predicate.exprs()[2]);
        assert_eq!(predicate.exprs()[3], leaf.predicate.exprs()[3]);
        assert!(predicate_has_json_get(&leaf.predicate));
        assert!(Arc::ptr_eq(
            &dynamic_filter,
            &leaf.predicate.dyn_filters()[0]
        ));
        assert!(
            leaf.bindings
                .by_name(&cached[0].synthetic_name)
                .is_some_and(|binding| !binding.is_remainder())
        );

        let remainder_bound = bind_json_predicate(
            &leaf.predicate,
            &sst.metadata,
            Some(sst.metadata.as_ref()),
            &read_format,
            parquet_schema,
            BindingMode::Remainder,
        )
        .unwrap();
        assert!(remainder_bound.bindings.bindings().is_empty());
        assert!(!predicate_has_json_get(&remainder_bound.predicate));
        assert_eq!(
            remainder_bound.predicate.exprs()[2],
            remainder_bound.predicate.exprs()[3]
        );
        assert!(Arc::ptr_eq(
            &dynamic_filter,
            &remainder_bound.predicate.dyn_filters()[0]
        ));
        let Expr::IsNotNull(column) = &remainder_bound.predicate.exprs()[2] else {
            panic!("expected is-not-null predicate");
        };
        let Expr::Column(column) = column.as_ref() else {
            panic!("expected synthetic column");
        };
        let binding = remainder_bound.bindings.by_name(&column.name).unwrap();
        assert!(binding.is_remainder());
        let mut indices = Vec::new();
        binding.append_leaf_indices(&mut indices);
        assert_eq!(
            vec![
                two_json_remainder_leaf(&sst, "j", "metadata"),
                two_json_remainder_leaf(&sst, "j", "value"),
            ],
            indices
        );
        let mut combined = leaf.bindings;
        combined.extend(remainder_bound.bindings);
        assert!(Arc::ptr_eq(&cached, &combined.bindings()));
        assert!(combined.by_name(&cached[0].synthetic_name).is_some());
        assert!(combined.by_name(&column.name).unwrap().is_remainder());

        let only_leaf = Predicate::new(vec![materialized(), materialized()]);
        let only_leaf_bound = bind_json_predicate(
            &only_leaf,
            &sst.metadata,
            Some(sst.metadata.as_ref()),
            &read_format,
            parquet_schema,
            BindingMode::Materialized,
        )
        .unwrap();
        assert!(!predicate_has_json_get(&only_leaf_bound.predicate));
        let only_remainder = Predicate::new(vec![remainder()]);
        assert!(
            bind_json_predicate(
                &only_remainder,
                &sst.metadata,
                Some(sst.metadata.as_ref()),
                &read_format,
                parquet_schema,
                BindingMode::Materialized,
            )
            .is_none()
        );
        assert!(
            bind_json_predicate(
                &only_remainder,
                &sst.metadata,
                Some(sst.metadata.as_ref()),
                &read_format,
                parquet_schema,
                BindingMode::Remainder,
            )
            .is_some()
        );
    }

    #[tokio::test]
    async fn test_json_leaf_minmax_cache_isolates_partial_projection_binding() {
        let sst = json_leaf_behavior_sst().await;
        let predicate = Predicate::new(vec![
            json_leaf_i("i")
                .is_not_null()
                .and(json_leaf_u("u").is_null()),
        ]);
        // Explicit read hints exercise the storage boundary, not SQL-planner reachability.
        let projection = |u_type| {
            json_leaf_projection(
                &sst,
                JsonNativeType::Object(JsonObjectType::from([
                    ("i".to_string(), JsonNativeType::i64()),
                    ("u".to_string(), u_type),
                ])),
            )
        };
        let projection_a = projection(JsonNativeType::u64());
        let projection_b = projection(JsonNativeType::i64());

        let mut contexts = Vec::new();
        for (read_cols, expected_paths) in [
            (projection_a.clone(), vec!["i", "u"]),
            (projection_b.clone(), vec!["i"]),
        ] {
            let (context, _) = json_leaf_builder(&sst, predicate.clone(), read_cols)
                .predicate(None)
                .build_reader_input(&mut ReaderMetrics::default())
                .await
                .unwrap()
                .unwrap();
            let bound = bind_json_predicate(
                &predicate,
                context.read_format().metadata(),
                Some(sst.metadata.as_ref()),
                context.read_format(),
                context
                    .reader_builder()
                    .parquet_metadata()
                    .file_metadata()
                    .schema_descr(),
                BindingMode::Materialized,
            )
            .unwrap();
            let bindings = bound.bindings.bindings();
            assert!(Arc::ptr_eq(&bindings, &bound.bindings.bindings()));
            assert_eq!(
                expected_paths,
                bindings
                    .iter()
                    .map(|binding| binding.path[0].as_str())
                    .collect::<Vec<_>>()
            );
            contexts.push(context);
        }

        let cache = || {
            CacheStrategy::EnableAll(Arc::new(
                CacheManager::builder()
                    .index_result_cache_size(65536)
                    .build(),
            ))
        };
        let (cold_a, metrics) =
            json_leaf_cached_groups(&sst, predicate.clone(), projection_a.clone(), cache()).await;
        assert_eq!(vec![1], cold_a);
        assert_eq!(
            (1, 0),
            (metrics.minmax_cache_miss, metrics.minmax_cache_hit)
        );
        let (cold_b, metrics) =
            json_leaf_cached_groups(&sst, predicate.clone(), projection_b.clone(), cache()).await;
        assert_eq!(vec![0, 1, 2, 3], cold_b);
        assert_eq!(
            (1, 0),
            (metrics.minmax_cache_miss, metrics.minmax_cache_hit)
        );

        let shared = cache();
        for (read_cols, expected, miss, hit) in [
            (projection_a.clone(), &cold_a, 1, 0),
            (projection_b.clone(), &cold_b, 1, 0),
            (projection_b, &cold_b, 0, 1),
            (projection_a, &cold_a, 0, 1),
        ] {
            let (groups, metrics) =
                json_leaf_cached_groups(&sst, predicate.clone(), read_cols, shared.clone()).await;
            assert_eq!(*expected, groups);
            assert_eq!(
                (miss, hit),
                (metrics.minmax_cache_miss, metrics.minmax_cache_hit)
            );
        }

        for (context, expected_u, expected_mask) in [
            (
                &contexts[0],
                ScalarValue::UInt64(Some(u64::MAX - 10)),
                false,
            ),
            (&contexts[1], ScalarValue::Int64(None), true),
        ] {
            let mut stream = context
                .reader_builder()
                .build(context.build_context(0, None, None, None))
                .await
                .unwrap();
            let batch = stream.next().await.unwrap().unwrap();
            let projected = batch
                .column(batch.schema().index_of("j").unwrap())
                .as_any()
                .downcast_ref::<StructArray>()
                .unwrap();
            let u = projected.column_by_name("u").unwrap();
            assert_eq!(
                expected_u,
                ScalarValue::try_from_array(u.as_ref(), 0).unwrap()
            );
            let mask = Predicate::to_physical_expr(&predicate.exprs()[0], &batch.schema())
                .unwrap()
                .evaluate(&batch)
                .unwrap()
                .to_array(batch.num_rows())
                .unwrap();
            assert_eq!(
                ScalarValue::Boolean(Some(expected_mask)),
                ScalarValue::try_from_array(mask.as_ref(), 0).unwrap()
            );
        }
    }

    #[tokio::test]
    async fn test_json_leaf_minmax_cache_key_tracks_leaf_mapping() {
        let sst = json_leaf_behavior_sst().await;
        let cache = CacheStrategy::EnableAll(Arc::new(
            CacheManager::builder()
                .index_result_cache_size(4096)
                .build(),
        ));
        let read_cols = json_leaf_full_read_columns(&sst);
        // Both conjunct orders rewrite to `__json_leaf_0 = 500 AND __json_leaf_1 >= 400`
        // while binding different physical leaves.
        let first = Predicate::new(vec![
            json_leaf_i(r#"$."a.b""#).eq(lit(ScalarValue::Int64(Some(500)))),
            json_leaf_i("code").gt_eq(lit(ScalarValue::Int64(Some(400)))),
        ]);
        let second = Predicate::new(vec![
            json_leaf_i("code").eq(lit(ScalarValue::Int64(Some(500)))),
            json_leaf_i(r#"$."a.b""#).gt_eq(lit(ScalarValue::Int64(Some(400)))),
        ]);

        let mut selections = Vec::new();
        let mut filter_metrics = Vec::new();
        for predicate in [first, second.clone(), second] {
            let (groups, metrics) =
                json_leaf_cached_groups(&sst, predicate, read_cols.clone(), cache.clone()).await;
            selections.push(groups);
            filter_metrics.push(metrics);
        }

        assert_eq!(vec![vec![2], vec![3], vec![3]], selections);
        assert_eq!(1, filter_metrics[0].minmax_cache_miss);
        assert_eq!(1, filter_metrics[1].minmax_cache_miss);
        assert_eq!(0, filter_metrics[1].minmax_cache_hit);
        assert_eq!(1, filter_metrics[2].minmax_cache_hit);
        assert_eq!(0, filter_metrics[2].minmax_cache_miss);
    }

    #[tokio::test]
    async fn test_json_leaf_minmax_cache_key_tracks_binding_gate() {
        let sst = json_leaf_behavior_sst().await;
        let cache = CacheStrategy::EnableAll(Arc::new(
            CacheManager::builder()
                .index_result_cache_size(4096)
                .build(),
        ));
        let predicate =
            Predicate::new(vec![json_leaf_i("i").eq(lit(ScalarValue::Int64(Some(50))))]);
        let read_cols = json_leaf_full_read_columns(&sst);

        let (groups, first) =
            json_leaf_cached_groups(&sst, predicate.clone(), read_cols.clone(), cache.clone())
                .await;
        assert_eq!(vec![2], groups);
        assert_eq!(1, first.minmax_cache_miss);

        let (groups, second) =
            json_leaf_cached_groups(&sst, predicate.clone(), read_cols.clone(), cache.clone())
                .await;
        assert_eq!(vec![2], groups);
        assert_eq!(1, second.minmax_cache_hit);
        assert_eq!(0, second.minmax_cache_miss);

        // A run that refuses the binding must not reuse the bound result.
        let rewrite = Arc::new(BTreeMap::from([(
            0,
            Json2TargetLayout {
                extension_metadata: serde_json::to_string(&JsonMetadata::new(
                    JsonSettings::default(),
                ))
                .unwrap(),
                target_layout: JsonSettings::default(),
                capture_shape: false,
            },
        )]));
        let mut metrics = ReaderMetrics::default();
        let (_, selection) = json_leaf_builder(&sst, predicate, read_cols)
            .cache(cache)
            .json2_rewrite_targets(rewrite)
            .build_reader_input(&mut metrics)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            vec![0, 1, 2, 3],
            selection
                .iter()
                .map(|(group, _)| *group)
                .collect::<Vec<_>>()
        );
        assert_eq!(1, metrics.filter_metrics.minmax_cache_miss);
    }

    #[tokio::test]
    async fn test_json_leaf_minmax_cache_key_isolates_mixed_and_in_predicates() {
        let sst = json_leaf_behavior_sst().await;
        let cache = CacheStrategy::EnableAll(Arc::new(
            CacheManager::builder()
                .index_result_cache_size(4096)
                .build(),
        ));
        let read_cols = json_leaf_full_read_columns(&sst);

        let mixed = |path: &str| {
            Predicate::new(vec![
                json_leaf_i(path).eq(lit(ScalarValue::Int64(Some(500)))),
                col("ord_i").gt_eq(lit(ScalarValue::Int64(Some(50)))),
            ])
        };
        let in_list = |values: [i64; 2]| {
            Predicate::new(vec![
                json_leaf_i("i").in_list(
                    values
                        .into_iter()
                        .map(|value| lit(ScalarValue::Int64(Some(value))))
                        .collect(),
                    false,
                ),
            ])
        };
        let mixed_first = mixed(r#"$."a.b""#);
        let mixed_second = mixed("code");
        let in_first = in_list([10, 50]);
        let in_second = in_list([30, 60]);

        let cases = [
            (mixed_first, vec![2], 1, 0),
            (mixed_second.clone(), vec![3], 1, 0),
            (mixed_second, vec![3], 0, 1),
            (in_first, vec![0, 2], 1, 0),
            (in_second.clone(), vec![1, 2], 1, 0),
            (in_second, vec![1, 2], 0, 1),
        ];
        for (predicate, expected, cache_miss, cache_hit) in cases {
            let (groups, metrics) =
                json_leaf_cached_groups(&sst, predicate, read_cols.clone(), cache.clone()).await;
            assert_eq!(expected, groups);
            assert_eq!(cache_miss, metrics.minmax_cache_miss);
            assert_eq!(cache_hit, metrics.minmax_cache_hit);
        }
    }

    #[tokio::test]
    async fn test_json_leaf_bindings_stay_out_of_remaining_filters() {
        let sst = json_leaf_behavior_no_stats_sst().await;
        let leaf_predicate = || json_leaf_i("i").eq(lit(ScalarValue::Int64(Some(50))));
        let missing_leaf = || json_leaf_i("missing").eq(lit(ScalarValue::Int64(Some(1))));

        for (enabled, over_budget, prefilter, remaining) in [
            (false, false, false, 1),
            (true, false, true, 1),
            (true, true, false, 8),
        ] {
            let mut exprs = vec![
                leaf_predicate(),
                missing_leaf(),
                col("ts").gt_eq(lit(ScalarValue::TimestampMillisecond(Some(2), None))),
            ];
            if over_budget {
                exprs.extend([
                    col("ord_i").gt(lit(ScalarValue::Int64(Some(0)))),
                    col("ord_u").gt(lit(ScalarValue::UInt64(Some(0)))),
                    col("ord_f").gt(lit(ScalarValue::Float64(Some(-100.0)))),
                    col("ord_s").gt_eq(lit(ScalarValue::Utf8(Some("a".to_string())))),
                    col("ord_b").eq(lit(ScalarValue::Boolean(Some(true)))),
                    col("ord_n").gt(lit(ScalarValue::Int64(Some(0)))),
                    col("ord_code").gt(lit(ScalarValue::Int64(Some(0)))),
                ]);
            }
            let predicate = Predicate::new(exprs);
            let mut metrics = ReaderMetrics::default();
            let (context, _) =
                json_leaf_builder(&sst, predicate, json_leaf_full_read_columns(&sst))
                    .enable_predicate_prefilter(enabled)
                    .postpone_time_index_filter(true)
                    .build_reader_input(&mut metrics)
                    .await
                    .unwrap()
                    .unwrap();
            assert_eq!(
                prefilter,
                context.reader_builder().prefilter_builder.is_some()
            );
            assert_eq!(remaining, context.filters().len());
            assert!(
                context
                    .filters()
                    .iter()
                    .all(|filter| filter.leaf_binding().is_none())
            );
            assert!(
                context
                    .filters()
                    .iter()
                    .any(|filter| filter.semantic_type() == SemanticType::Timestamp)
            );
        }
    }

    #[tokio::test]
    async fn test_bound_json_leaf_prefilter_rejects_missing_or_incompatible_batch() {
        let sst = json_leaf_behavior_no_stats_sst().await;
        let file_meta = sst.parquet_meta.file_metadata();
        let parquet_schema = file_meta.schema_descr();
        let file_schema = Arc::new(
            parquet_to_arrow_schema(parquet_schema, file_meta.key_value_metadata()).unwrap(),
        );
        let read_format = FlatReadFormat::new(
            sst.metadata.clone(),
            json_leaf_full_read_columns(&sst),
            Some(file_schema),
            "test",
            false,
        )
        .unwrap();
        let predicate = Predicate::new(vec![
            json_leaf_i("i").eq(lit(ScalarValue::Int64(Some(50)))),
            json_leaf_i("i").between(
                lit(ScalarValue::Int64(Some(30))),
                lit(ScalarValue::Int64(Some(60))),
            ),
        ]);
        let bound = bind_json_predicate(
            &predicate,
            &sst.metadata,
            Some(sst.metadata.as_ref()),
            &read_format,
            parquet_schema,
            BindingMode::Materialized,
        )
        .unwrap();
        let simple = SimpleFilterContext::new_opt_with_bindings(
            &sst.metadata,
            Some(sst.metadata.as_ref()),
            &bound.predicate.exprs()[0],
            Some(&bound.bindings),
        )
        .unwrap();
        let physical = PhysicalFilterContext::new_opt_with_bindings(
            &sst.metadata,
            Some(sst.metadata.as_ref()),
            &read_format,
            &bound.predicate.exprs()[1],
            Some(&bound.bindings),
        )
        .unwrap();
        assert!(simple.leaf_binding().is_some());
        assert!(physical.leaf_binding().is_some());

        let values = Arc::new(Int64Array::from(vec![Some(50), None, Some(70)])) as ArrayRef;
        let root = Arc::new(StructArray::new(
            Fields::from(vec![Arc::new(Field::new("i", DataType::Int64, true))]),
            vec![values],
            None,
        )) as ArrayRef;
        let batch = RecordBatch::try_from_iter(vec![("j", root)]).unwrap();
        let simple_mask = eval_simple_filter_mask(&batch, &simple, "test.parquet").unwrap();
        let physical_mask = evaluate_physical_mask(
            &batch,
            &physical,
            physical.filter().unwrap(),
            "test.parquet",
        )
        .unwrap();
        assert_eq!(
            vec![true, false, false],
            simple_mask.iter().collect::<Vec<_>>()
        );
        assert_eq!(simple_mask, physical_mask);

        let missing_root = RecordBatch::try_from_iter(vec![(
            "other",
            Arc::new(Int64Array::from(vec![50])) as ArrayRef,
        )])
        .unwrap();
        let mut malformed = vec![missing_root];
        for (name, values) in [
            ("other", Arc::new(Int64Array::from(vec![50])) as ArrayRef),
            ("i", Arc::new(StringArray::from(vec!["50"])) as ArrayRef),
        ] {
            let field = Arc::new(Field::new(name, values.data_type().clone(), true));
            let root = Arc::new(StructArray::new(
                Fields::from(vec![field]),
                vec![values],
                None,
            )) as ArrayRef;
            malformed.push(RecordBatch::try_from_iter(vec![("j", root)]).unwrap());
        }
        for batch in malformed {
            for error in [
                eval_simple_filter_mask(&batch, &simple, "bad.parquet").unwrap_err(),
                evaluate_physical_mask(
                    &batch,
                    &physical,
                    physical.filter().unwrap(),
                    "bad.parquet",
                )
                .unwrap_err(),
            ] {
                let crate::error::Error::Unexpected { reason, .. } = error else {
                    panic!("expected Unexpected");
                };
                assert!(reason.contains("bad.parquet"), "{reason}");
                assert!(reason.contains("column 'j' (id 0)"), "{reason}");
                assert!(reason.contains(r#"path ["i"]"#), "{reason}");
                assert!(reason.contains("Int64"), "{reason}");
            }
        }
    }

    #[tokio::test]
    async fn test_json_leaf_no_stats_prefilter_matches_ordinary_columns() {
        let sst = json_leaf_behavior_no_stats_sst().await;
        let max_minus_one = u64::MAX - 1;
        let cases: Vec<(Expr, Expr, &[i64])> = vec![
            (
                json_leaf_i("i").eq(lit(ScalarValue::Int64(Some(50)))),
                col("ord_i").eq(lit(ScalarValue::Int64(Some(50)))),
                &[4],
            ),
            (
                json_leaf_i("i").lt(lit(ScalarValue::Int64(Some(30)))),
                col("ord_i").lt(lit(ScalarValue::Int64(Some(30)))),
                &[0, 1],
            ),
            (
                json_leaf_u("u").eq(lit(ScalarValue::UInt64(Some(max_minus_one)))),
                col("ord_u").eq(lit(ScalarValue::UInt64(Some(max_minus_one)))),
                &[4],
            ),
            (
                json_leaf_f("f").gt(lit(ScalarValue::Float64(Some(4.2)))),
                col("ord_f").gt(lit(ScalarValue::Float64(Some(4.2)))),
                &[4, 5, 7],
            ),
            (
                json_leaf_f("f").between(
                    lit(ScalarValue::Float64(Some(2.0))),
                    lit(ScalarValue::Float64(Some(5.0))),
                ),
                col("ord_f").between(
                    lit(ScalarValue::Float64(Some(2.0))),
                    lit(ScalarValue::Float64(Some(5.0))),
                ),
                &[1, 6, 7],
            ),
            (
                json_leaf_s("s").eq(lit(ScalarValue::Utf8View(Some("m".to_string())))),
                col("ord_s").eq(lit(ScalarValue::Utf8(Some("m".to_string())))),
                &[2],
            ),
            (
                json_leaf_s("s").gt_eq(lit(ScalarValue::Utf8View(Some("n".to_string())))),
                col("ord_s").gt_eq(lit(ScalarValue::Utf8(Some("n".to_string())))),
                &[3, 4, 5, 6, 7],
            ),
            (
                json_leaf_b("b").eq(lit(ScalarValue::Boolean(Some(true)))),
                col("ord_b").eq(lit(ScalarValue::Boolean(Some(true)))),
                &[3, 4, 5, 7],
            ),
            (json_leaf_i("i").is_null(), col("ord_i").is_null(), &[3]),
            (
                json_leaf_i("i")
                    .eq(lit(ScalarValue::Int64(Some(20))))
                    .or(json_leaf_i("i").eq(lit(ScalarValue::Int64(Some(50))))),
                col("ord_i")
                    .eq(lit(ScalarValue::Int64(Some(20))))
                    .or(col("ord_i").eq(lit(ScalarValue::Int64(Some(50))))),
                &[1, 4],
            ),
        ];
        for (json_expr, ordinary_expr, expected_rows) in cases {
            assert_json_leaf_filter_matches_ordinary(
                &sst,
                Predicate::new(vec![json_expr]),
                Predicate::new(vec![ordinary_expr]),
                &[0, 1, 2, 3],
                expected_rows,
            )
            .await;
        }

        assert_json_leaf_filter_matches_ordinary(
            &sst,
            Predicate::new(vec![
                json_leaf_i("i").eq(lit(ScalarValue::Int64(Some(50)))),
                json_leaf_i("code").eq(lit(ScalarValue::Int64(Some(400)))),
            ]),
            Predicate::new(vec![
                col("ord_i").eq(lit(ScalarValue::Int64(Some(50)))),
                col("ord_code").eq(lit(ScalarValue::Int64(Some(400)))),
            ]),
            &[0, 1, 2, 3],
            &[4],
        )
        .await;
    }

    #[tokio::test]
    async fn test_json_leaf_same_root_multi_leaf_prefilter_projection() {
        let sst = json_leaf_behavior_sst().await;
        let read_cols = json_leaf_full_read_columns(&sst);
        let predicate = Predicate::new(vec![
            json_leaf_i("i").eq(lit(ScalarValue::Int64(Some(50)))),
            json_leaf_i("code").eq(lit(ScalarValue::Int64(Some(400)))),
        ]);
        let mut metrics = ReaderMetrics::default();
        let (context, selection) = json_leaf_prefilter_builder(&sst, predicate, read_cols)
            .build_reader_input(&mut metrics)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            vec![2],
            selection
                .iter()
                .map(|(group, _)| *group)
                .collect::<Vec<_>>()
        );

        let reader_builder = context.reader_builder();
        let prefilter_builder = reader_builder.prefilter_builder.as_ref().unwrap();
        let prefilter = prefilter_builder.build(2);
        let parquet_schema = sst.parquet_meta.file_metadata().schema_descr();
        let projection = prefilter_read_projection(&prefilter, parquet_schema).unwrap();
        let i_leaf = find_leaf_index(parquet_schema, &["j".into(), "i".into()]).unwrap();
        let code_leaf = find_leaf_index(parquet_schema, &["j".into(), "code".into()]).unwrap();
        let remainder_leaf = (0..parquet_schema.num_columns())
            .find(|leaf| {
                parquet_schema
                    .column(*leaf)
                    .path()
                    .string()
                    .starts_with(&format!(
                        "j.{}",
                        datatypes::json::JSON2_REMAINDER_FIELD_NAME
                    ))
            })
            .unwrap();
        assert!(projection.leaf_included(i_leaf));
        assert!(projection.leaf_included(code_leaf));
        assert!(!projection.leaf_included(remainder_leaf));
    }

    #[tokio::test]
    async fn test_json_leaf_prefilter_cache_keeps_bound_leaf_uncached() {
        let sst = json_leaf_behavior_sst().await;
        let cache = CacheStrategy::EnableAll(Arc::new(
            CacheManager::builder()
                .prefilter_result_cache_size(1024)
                .build(),
        ));
        let predicate = Predicate::new(vec![
            col("ord_s").gt_eq(lit(ScalarValue::Utf8(Some("a".to_string())))),
            json_leaf_i("i").eq(lit(ScalarValue::Int64(Some(50)))),
        ]);
        let read_cols = json_leaf_full_read_columns(&sst);
        let mut metrics = ReaderMetrics::default();
        let (context, selection) = json_leaf_prefilter_builder(&sst, predicate, read_cols)
            .cache(cache)
            .build_reader_input(&mut metrics)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            vec![2],
            selection
                .iter()
                .map(|(group, _)| *group)
                .collect::<Vec<_>>()
        );

        let reader_builder = context.reader_builder();
        let prefilter_builder = reader_builder.prefilter_builder.as_ref().unwrap();
        for pass in 0..2 {
            let mut prefilter = prefilter_builder.build(2);
            let fetch_metrics = ParquetFetchMetrics::default();
            let result = execute_prefilter(
                &mut prefilter,
                reader_builder,
                &RowGroupBuildContext {
                    row_group_idx: 2,
                    row_selection: None,
                    fetch_metrics: Some(&fetch_metrics),
                    prefetched: None,
                },
            )
            .await
            .unwrap();
            assert_eq!(
                RowSelection::from(vec![RowSelector::select(1), RowSelector::skip(1)]),
                result.refined_selection,
                "pass {pass}"
            );
            assert_eq!(1, result.filtered_rows, "pass {pass}");
            if pass == 1 {
                assert!(
                    fetch_metrics.data.lock().unwrap().pages_to_fetch_store > 0,
                    "the uncached leaf still reads after the ordinary filter cache hit"
                );
            }
        }
    }

    #[tokio::test]
    async fn test_json_leaf_prefilter_budget_drops_bound_leaf_first() {
        let sst = json_leaf_behavior_sst().await;
        let predicate = Predicate::new(vec![
            col("ord_i").gt(lit(ScalarValue::Int64(Some(0)))),
            col("ord_u").gt(lit(ScalarValue::UInt64(Some(0)))),
            col("ord_f").gt(lit(ScalarValue::Float64(Some(-100.0)))),
            col("ord_s").gt_eq(lit(ScalarValue::Utf8(Some("a".to_string())))),
            col("ord_b").eq(lit(ScalarValue::Boolean(Some(true)))),
            col("ord_n").gt(lit(ScalarValue::Int64(Some(0)))),
            json_leaf_i("i").eq(lit(ScalarValue::Int64(Some(50)))),
        ]);
        let read_cols = json_leaf_full_read_columns(&sst);
        let mut metrics = ReaderMetrics::default();
        let (context, selection) = json_leaf_prefilter_builder(&sst, predicate, read_cols)
            .build_reader_input(&mut metrics)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            vec![2],
            selection
                .iter()
                .map(|(group, _)| *group)
                .collect::<Vec<_>>()
        );
        assert!(
            context
                .filters()
                .iter()
                .all(|filter| filter.leaf_binding().is_none())
        );
        let reader_builder = context.reader_builder();
        let prefilter_builder = reader_builder.prefilter_builder.as_ref().unwrap();
        let prefilter = prefilter_builder.build(2);
        let parquet_schema = sst.parquet_meta.file_metadata().schema_descr();
        let projection = prefilter_read_projection(&prefilter, parquet_schema).unwrap();
        let i_leaf = find_leaf_index(parquet_schema, &["j".into(), "i".into()]).unwrap();
        assert!(!projection.leaf_included(i_leaf));

        let mut reader = ParquetReader::new(Arc::new(context), selection)
            .await
            .unwrap();
        let mut batches = Vec::new();
        while let Some(batch) = reader.next_record_batch().await.unwrap() {
            batches.push(batch);
        }
        assert_eq!(vec![4, 5], json_leaf_row_timestamps(&batches));
    }

    /// A read of `j` and `ts` counts five Parquet roots, so the materialized `j.status`
    /// leaf with the `ts` filter costs two of them. A `r.note` remainder makes it three,
    /// and the budget gives up only that remainder, so the materialized leaf keeps pruning.
    #[tokio::test]
    async fn test_json_prefilter_budget_keeps_materialized_leaf_and_drops_remainder() {
        let sst = two_json_leaf_no_stats_sst().await;
        let ts = sst.metadata.time_index_column().column_id;
        let read_cols = ReadColumns::new(vec![0, ts])
            .with_json_target_types(BTreeMap::from([(1, JsonNativeType::Variant)]));
        let parquet_schema = sst.parquet_meta.file_metadata().schema_descr();
        let status_leaf = two_json_leaf_index(&sst, &["j", "status"]);
        let r_metadata_leaf = two_json_remainder_leaf(&sst, "r", "metadata");
        let r_value_leaf = two_json_remainder_leaf(&sst, "r", "value");
        let status = || json_leaf_i("status").eq(lit(ScalarValue::Int64(Some(500))));
        let r_note = || {
            Expr::ScalarFunction(ScalarFunction::new_udf(
                JsonGetWithType::udf(),
                vec![col("r"), lit("note")],
            ))
            .eq(lit(ScalarValue::Utf8View(Some("b0".to_string()))))
        };
        let ts_filter = || col("ts").gt_eq(lit(ScalarValue::TimestampMillisecond(Some(0), None)));

        let (context, _) = json_leaf_prefilter_builder(
            &sst,
            Predicate::new(vec![status(), ts_filter()]),
            read_cols.clone(),
        )
        .build_reader_input(&mut ReaderMetrics::default())
        .await
        .unwrap()
        .unwrap();
        let reader_builder = context.reader_builder();
        assert!(
            reader_builder.prefilter_builder.is_some(),
            "two of five columns meet the budget"
        );
        assert_eq!(
            5,
            context
                .read_format()
                .parquet_read_columns()
                .root_indices()
                .len()
        );
        let prefilter = reader_builder.prefilter_builder.as_ref().unwrap().build(0);
        let projection = prefilter_read_projection(&prefilter, parquet_schema).unwrap();
        assert!(projection.leaf_included(status_leaf));
        let (_, batches) = json_leaf_read_with_predicate(
            &sst,
            Predicate::new(vec![status(), ts_filter()]),
            read_cols.clone(),
        )
        .await;
        assert_eq!(vec![0, 4, 6], json_leaf_row_timestamps(&batches));

        // Without the `ts` filter both bound leaves fit, so the remainder really binds.
        let (context, _) = json_leaf_prefilter_builder(
            &sst,
            Predicate::new(vec![status(), r_note()]),
            read_cols.clone(),
        )
        .build_reader_input(&mut ReaderMetrics::default())
        .await
        .unwrap()
        .unwrap();
        let reader_builder = context.reader_builder();
        let prefilter = reader_builder.prefilter_builder.as_ref().unwrap().build(0);
        let projection = prefilter_read_projection(&prefilter, parquet_schema).unwrap();
        assert!(projection.leaf_included(status_leaf));
        assert!(projection.leaf_included(r_metadata_leaf));
        assert!(projection.leaf_included(r_value_leaf));

        let (context, _) = json_leaf_prefilter_builder(
            &sst,
            Predicate::new(vec![status(), r_note(), ts_filter()]),
            read_cols,
        )
        .build_reader_input(&mut ReaderMetrics::default())
        .await
        .unwrap()
        .unwrap();
        let reader_builder = context.reader_builder();
        assert!(
            reader_builder.prefilter_builder.is_some(),
            "the remainder alone gives way"
        );
        let prefilter = reader_builder.prefilter_builder.as_ref().unwrap().build(0);
        let projection = prefilter_read_projection(&prefilter, parquet_schema).unwrap();
        assert!(projection.leaf_included(status_leaf));
        assert!(!projection.leaf_included(r_metadata_leaf));
        assert!(!projection.leaf_included(r_value_leaf));
        for (group, kept, filtered) in [(0, 1, 1), (1, 0, 2), (2, 1, 1), (3, 1, 1)] {
            let result = execute_test_prefilter(reader_builder, group).await;
            assert_eq!(filtered, result.filtered_rows, "group {group}");
            assert_eq!(kept, result.refined_selection.row_count(), "group {group}");
        }
    }

    #[tokio::test]
    async fn test_json_leaf_cross_leaf_or_is_conservative() {
        let sst = json_leaf_behavior_sst().await;

        assert_json_leaf_or_is_conservative(
            &sst,
            Predicate::new(vec![
                json_leaf_i("i")
                    .eq(lit(ScalarValue::Int64(Some(50))))
                    .or(json_leaf_i("code").eq(lit(ScalarValue::Int64(Some(400))))),
            ]),
            Predicate::new(vec![
                col("ord_i")
                    .eq(lit(ScalarValue::Int64(Some(50))))
                    .or(col("ord_code").eq(lit(ScalarValue::Int64(Some(400))))),
            ]),
            &[2],
            &[4],
        )
        .await;

        assert_json_leaf_or_is_conservative(
            &sst,
            Predicate::new(vec![
                json_leaf_i("i")
                    .eq(lit(ScalarValue::Int64(Some(50))))
                    .or(col("ord_dot").eq(lit(ScalarValue::Int64(Some(100))))),
            ]),
            Predicate::new(vec![
                col("ord_i")
                    .eq(lit(ScalarValue::Int64(Some(50))))
                    .or(col("ord_dot").eq(lit(ScalarValue::Int64(Some(100))))),
            ]),
            &[0, 2],
            &[0, 4],
        )
        .await;
    }

    #[tokio::test]
    async fn test_json_key_projection_preserves_leaf_prefilter() -> WhateverResult<()> {
        let sst = two_json_leaf_no_stats_sst().await;
        let read_cols = two_json_leaf_read_columns(&sst).with_json_targets(BTreeMap::from([
            (
                0,
                JsonReadTarget::ObjectKeys(JsonKeyProjection {
                    strings: ["region".into(), "note".into()].into(),
                    ..Default::default()
                }),
            ),
            (1, JsonReadTarget::Value(JsonNativeType::Variant)),
        ]));
        let region = two_json_leaf_index(&sst, &["j", "region"]);
        let status = two_json_leaf_index(&sst, &["j", "status"]);
        let metadata = two_json_remainder_leaf(&sst, "j", "metadata");
        let value = two_json_remainder_leaf(&sst, "j", "value");
        let predicate = Predicate::new(vec![
            json_leaf_s("region").eq(lit(ScalarValue::Utf8View(Some("us-east".into())))),
            json_leaf_s("note").eq(lit(ScalarValue::Utf8View(Some("a0".into())))),
        ]);
        assert_two_json_prefilter(
            &sst,
            predicate.clone(),
            read_cols.clone(),
            &[region, metadata, value],
            &[status],
        )
        .await;

        let batches = read_json_leaf_batches(&sst, Some(predicate), read_cols).await;
        assert_eq!(json_leaf_row_timestamps(&batches), vec![0]);
        for batch in batches {
            let projected = JsonArray::from(batch.column(0)).try_get_value(0)?;
            assert_eq!(
                projected,
                json!({
                    "keys": ["note", "num", "region", "status"],
                    "paths": {"note": "a0", "region": "us-east"}
                })
            );
            assert_eq!(
                JsonArray::from(batch.column(1)).try_get_value(0)?["note"],
                "b0"
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_json_leaf_pushdown_returns_complete_json2_objects() {
        let sst = two_json_leaf_no_stats_sst().await;
        let read_cols = two_json_leaf_read_columns(&sst);
        let status_leaf = two_json_leaf_index(&sst, &["j", "status"]);
        let region_leaf = two_json_leaf_index(&sst, &["j", "region"]);
        let remainder_leaf = two_json_remainder_leaf(&sst, "j", "metadata");
        let predicate_expr = json_leaf_i("status").eq(lit(ScalarValue::Int64(Some(500))));
        assert_two_json_prefilter(
            &sst,
            Predicate::new(vec![predicate_expr.clone()]),
            read_cols.clone(),
            &[status_leaf],
            &[region_leaf, remainder_leaf],
        )
        .await;

        let optimized = read_json_objects(
            &sst,
            Predicate::new(vec![predicate_expr.clone()]),
            read_cols.clone(),
        )
        .await;
        let reference = read_json_objects_filtered_above(&sst, predicate_expr, read_cols).await;
        assert_eq!(
            vec![0, 4, 6],
            reference.iter().map(|row| row.0).collect::<Vec<_>>(),
            "the original predicate keeps the rows whose j.status is 500"
        );
        assert_eq!(
            reference, optimized,
            "the pushed-down read keeps every row and complete object of the reference scan"
        );

        let (_, j, r) = &reference[0];
        assert_eq!(serde_json::Value::from(500_i64), j["status"]);
        assert_eq!(serde_json::Value::from("us-east"), j["region"]);
        assert_eq!(serde_json::Value::from("a0"), j["note"]);
        assert_eq!(serde_json::Value::from(200_i64), r["status"]);
        assert_eq!(serde_json::Value::from("eu-west"), r["region"]);
        assert_eq!(serde_json::Value::from("b0"), r["note"]);
        assert_ne!(j["status"], r["status"]);
        assert_ne!(j["region"], r["region"]);
        assert_ne!(j["note"], r["note"]);
    }

    #[tokio::test]
    async fn test_json_leaf_prefilter_regex_matches_upper_filter() {
        let sst = two_json_leaf_no_stats_sst().await;
        let read_cols = two_json_leaf_read_columns(&sst);
        let region_leaf = two_json_leaf_index(&sst, &["j", "region"]);
        let status_leaf = two_json_leaf_index(&sst, &["j", "status"]);
        let remainder_leaf = two_json_remainder_leaf(&sst, "j", "metadata");

        for (op, expected) in [
            (Operator::RegexMatch, vec![0, 4]),
            (Operator::RegexNotMatch, vec![1, 2, 5, 6, 7]),
        ] {
            let expr = json_leaf_regex("region", op, "^us-[a-z]+$");
            assert_two_json_prefilter(
                &sst,
                Predicate::new(vec![expr.clone()]),
                read_cols.clone(),
                &[region_leaf],
                &[status_leaf, remainder_leaf],
            )
            .await;

            let optimized =
                read_json_objects(&sst, Predicate::new(vec![expr.clone()]), read_cols.clone())
                    .await;
            let reference = read_json_objects_filtered_above(&sst, expr, read_cols.clone()).await;
            assert_eq!(
                expected,
                reference.iter().map(|row| row.0).collect::<Vec<_>>(),
                "{op:?} must keep the rows the original predicate selects"
            );
            assert_eq!(
                reference, optimized,
                "{op:?} must keep every row and complete object of the upper filter"
            );
        }
    }

    fn json_leaf_f32(path: &str) -> Expr {
        json_leaf_get(path, Some(ScalarValue::Float32(None)))
    }

    fn two_json_narrow_float_read_columns(sst: &WrittenJsonLeafSst) -> ReadColumns {
        let ts = sst.metadata.time_index_column().column_id;
        ReadColumns::new(vec![0, 1, ts]).with_json_target_types(BTreeMap::from([
            (
                0,
                JsonNativeType::Object(JsonObjectType::from([(
                    "num".to_string(),
                    JsonNativeType::f64(),
                )])),
            ),
            (1, JsonNativeType::Variant),
        ]))
    }

    async fn json_leaf_read_timestamps(builder: ParquetReaderBuilder) -> (Vec<i64>, bool) {
        let mut metrics = ReaderMetrics::default();
        let (context, selection) = builder
            .build_reader_input(&mut metrics)
            .await
            .unwrap()
            .unwrap();
        let has_prefilter = context.reader_builder().prefilter_builder.is_some();
        assert!(context.filters().is_empty(), "the filters stayed bound");
        let mut reader = ParquetReader::new(Arc::new(context), selection)
            .await
            .unwrap();
        let mut batches = Vec::new();
        while let Some(batch) = reader.next_record_batch().await.unwrap() {
            batches.push(batch);
        }
        (json_leaf_row_timestamps(&batches), has_prefilter)
    }

    #[tokio::test]
    async fn test_json_remainder_prefilter_projects_variant_pair() {
        let sst = two_json_leaf_no_stats_sst().await;
        let read_cols = two_json_leaf_read_columns(&sst);
        let metadata_leaf = two_json_remainder_leaf(&sst, "j", "metadata");
        let value_leaf = two_json_remainder_leaf(&sst, "j", "value");
        let status_leaf = two_json_leaf_index(&sst, &["j", "status"]);
        let region_leaf = two_json_leaf_index(&sst, &["j", "region"]);
        let r_metadata_leaf = two_json_remainder_leaf(&sst, "r", "metadata");
        let r_value_leaf = two_json_remainder_leaf(&sst, "r", "value");

        let expr = json_leaf_s("note").eq(lit(ScalarValue::Utf8View(Some("a3".to_string()))));
        assert_two_json_prefilter(
            &sst,
            Predicate::new(vec![expr.clone()]),
            read_cols.clone(),
            &[metadata_leaf, value_leaf],
            &[status_leaf, region_leaf, r_metadata_leaf, r_value_leaf],
        )
        .await;

        let optimized =
            read_json_objects(&sst, Predicate::new(vec![expr.clone()]), read_cols.clone()).await;
        let reference = read_json_objects_filtered_above(&sst, expr, read_cols).await;
        assert_eq!(
            vec![3],
            reference.iter().map(|row| row.0).collect::<Vec<_>>(),
            "the original predicate keeps the row whose j.note is a3"
        );
        assert_eq!(
            reference, optimized,
            "the remainder projection keeps every row and complete object of the reference scan"
        );

        let (_, j, r) = &reference[0];
        assert_eq!(serde_json::Value::from("a3"), j["note"]);
        assert_eq!(serde_json::Value::from(404_i64), j["status"]);
        assert_eq!(serde_json::Value::Null, j["region"]);
        assert_eq!(serde_json::Value::from("b3"), r["note"]);
        assert_eq!(serde_json::Value::from("2.0"), r["num"]);
    }

    #[tokio::test]
    async fn test_json_remainder_prefilter_null_missing_and_input_selection() {
        let sst = two_json_leaf_no_stats_sst().await;
        let read_cols = two_json_leaf_read_columns(&sst);
        let metadata_leaf = two_json_remainder_leaf(&sst, "j", "metadata");
        let value_leaf = two_json_remainder_leaf(&sst, "j", "value");
        let status_leaf = two_json_leaf_index(&sst, &["j", "status"]);
        let region_leaf = two_json_leaf_index(&sst, &["j", "region"]);

        let expr = json_leaf_s("note").is_null();
        assert_two_json_prefilter(
            &sst,
            Predicate::new(vec![expr.clone()]),
            read_cols.clone(),
            &[metadata_leaf, value_leaf],
            &[status_leaf, region_leaf],
        )
        .await;
        let optimized =
            read_json_objects(&sst, Predicate::new(vec![expr.clone()]), read_cols.clone()).await;
        let reference = read_json_objects_filtered_above(&sst, expr, read_cols.clone()).await;
        assert_eq!(
            vec![4],
            reference.iter().map(|row| row.0).collect::<Vec<_>>()
        );
        assert_eq!(reference, optimized);

        let note = json_leaf_s("note").is_not_null();
        let mut metrics = ReaderMetrics::default();
        let (context, _) = json_leaf_prefilter_builder(&sst, Predicate::new(vec![note]), read_cols)
            .build_reader_input(&mut metrics)
            .await
            .unwrap()
            .unwrap();
        let reader_builder = context.reader_builder();
        let incoming = RowSelection::from(vec![RowSelector::skip(1), RowSelector::select(1)]);
        let mut prefilter = reader_builder.prefilter_builder.as_ref().unwrap().build(0);
        let result = execute_prefilter(
            &mut prefilter,
            reader_builder,
            &RowGroupBuildContext {
                row_group_idx: 0,
                row_selection: Some(incoming.clone()),
                fetch_metrics: None,
                prefetched: None,
            },
        )
        .await
        .unwrap();
        assert_eq!(incoming, result.refined_selection);
        assert_eq!(0, result.filtered_rows);
        let (batches, _) =
            read_test_row_group(reader_builder, 0, Some(result.refined_selection)).await;
        assert_eq!(vec![1], json_leaf_row_timestamps(&batches));
    }

    #[tokio::test]
    async fn test_json_remainder_prefilter_null_root() {
        let sst = two_json_leaf_no_stats_sst_with_null_root(true).await;
        let read_cols = two_json_leaf_read_columns(&sst);
        let expr = json_leaf_s("note").is_null();
        assert_two_json_prefilter(
            &sst,
            Predicate::new(vec![expr.clone()]),
            read_cols.clone(),
            &[
                two_json_remainder_leaf(&sst, "j", "metadata"),
                two_json_remainder_leaf(&sst, "j", "value"),
            ],
            &[two_json_leaf_index(&sst, &["j", "status"])],
        )
        .await;
        let optimized =
            read_json_objects(&sst, Predicate::new(vec![expr.clone()]), read_cols.clone()).await;
        let reference = read_json_objects_filtered_above(&sst, expr, read_cols).await;
        assert_eq!(
            vec![3, 4],
            reference.iter().map(|row| row.0).collect::<Vec<_>>()
        );
        assert_eq!(serde_json::Value::Null, reference[0].1);
        assert_eq!(reference, optimized);
    }

    #[tokio::test]
    async fn test_json_remainder_prefilter_error_defers_to_residual() {
        let sst = two_json_leaf_no_stats_sst().await;
        let read_cols = two_json_leaf_read_columns(&sst);
        let invalid = json_leaf_regex("note", Operator::RegexMatch, "a(b");
        let batches = read_json_leaf_batches(&sst, None, read_cols.clone()).await;
        let upper = Predicate::to_physical_expr(&invalid, &batches[0].schema()).unwrap();
        assert!(batch_filter(&batches[0], &upper).is_err());
        let predicate = Predicate::new(vec![
            invalid.clone(),
            json_leaf_i("status").eq(lit(ScalarValue::Int64(Some(500)))),
        ]);
        let mut metrics = ReaderMetrics::default();
        let (context, selection) = json_leaf_prefilter_builder(&sst, predicate, read_cols)
            .build_reader_input(&mut metrics)
            .await
            .unwrap()
            .unwrap();
        let reader_builder = context.reader_builder();
        let prefilter = reader_builder.prefilter_builder.as_ref().unwrap().build(0);
        let projection =
            prefilter_read_projection(&prefilter, sst.parquet_meta.file_metadata().schema_descr())
                .unwrap();
        for leaf in [
            two_json_remainder_leaf(&sst, "j", "metadata"),
            two_json_remainder_leaf(&sst, "j", "value"),
            two_json_leaf_index(&sst, &["j", "status"]),
        ] {
            assert!(projection.leaf_included(leaf));
        }
        let result = execute_test_prefilter(reader_builder, 0).await;
        assert_eq!(1, result.filtered_rows);
        assert_eq!(
            RowSelection::from(vec![RowSelector::select(1), RowSelector::skip(1)]),
            result.refined_selection
        );

        let mut reader = ParquetReader::new(Arc::new(context), selection)
            .await
            .unwrap();
        let mut batches = Vec::new();
        while let Some(batch) = reader.next_record_batch().await.unwrap() {
            batches.push(batch);
        }
        assert_eq!(vec![0, 4, 6], json_leaf_row_timestamps(&batches));
        let upper = Predicate::to_physical_expr(&invalid, &batches[0].schema()).unwrap();
        assert!(batch_filter(&batches[0], &upper).is_err());
    }

    #[tokio::test]
    async fn test_json_remainder_uncertain_batch_keeps_candidates() {
        let sst = two_json_leaf_no_stats_sst().await;
        let file_meta = sst.parquet_meta.file_metadata();
        let parquet_schema = file_meta.schema_descr();
        let file_schema = Arc::new(
            parquet_to_arrow_schema(parquet_schema, file_meta.key_value_metadata()).unwrap(),
        );
        let read_format = FlatReadFormat::new(
            sst.metadata.clone(),
            two_json_leaf_read_columns(&sst),
            Some(file_schema),
            "test",
            false,
        )
        .unwrap();
        let predicate = Predicate::new(vec![
            json_leaf_s("note").eq(lit(ScalarValue::Utf8View(Some("a3".to_string())))),
            json_leaf_s("note").is_not_null(),
        ]);
        let bound = bind_json_predicate(
            &predicate,
            &sst.metadata,
            Some(sst.metadata.as_ref()),
            &read_format,
            parquet_schema,
            BindingMode::Remainder,
        )
        .unwrap();
        let simple = SimpleFilterContext::new_opt_with_bindings(
            &sst.metadata,
            Some(sst.metadata.as_ref()),
            &bound.predicate.exprs()[0],
            Some(&bound.bindings),
        )
        .unwrap();
        let physical = PhysicalFilterContext::new_opt_with_bindings(
            &sst.metadata,
            Some(sst.metadata.as_ref()),
            &read_format,
            &bound.predicate.exprs()[1],
            Some(&bound.bindings),
        )
        .unwrap();
        assert!(simple.leaf_binding().unwrap().is_remainder());
        assert!(physical.leaf_binding().unwrap().is_remainder());
        let batch = RecordBatch::try_from_iter(vec![(
            "other",
            Arc::new(Int64Array::from(vec![1, 2, 3])) as ArrayRef,
        )])
        .unwrap();
        let simple_mask = eval_simple_filter_mask(&batch, &simple, "test.parquet").unwrap();
        let physical_mask = evaluate_physical_mask(
            &batch,
            &physical,
            physical.filter().unwrap(),
            "test.parquet",
        )
        .unwrap();
        assert_eq!(
            vec![true, true, true],
            simple_mask.iter().collect::<Vec<_>>()
        );
        assert_eq!(simple_mask, physical_mask);
    }

    #[tokio::test]
    async fn test_json_remainder_same_path_range_prefilter_keeps_each_bound() {
        let sst = two_json_leaf_no_stats_sst().await;
        let predicate = || {
            Predicate::new(vec![
                json_leaf_s("note").gt(lit(ScalarValue::Utf8View(Some("a2".to_string())))),
                json_leaf_s("note").lt_eq(lit(ScalarValue::Utf8View(Some("a5".to_string())))),
            ])
        };
        let mut metrics = ReaderMetrics::default();
        let (context, selection) =
            json_leaf_prefilter_builder(&sst, predicate(), two_json_leaf_read_columns(&sst))
                .batch_size(1)
                .build_reader_input(&mut metrics)
                .await
                .unwrap()
                .unwrap();
        assert_eq!(
            vec![0, 1, 2, 3],
            selection
                .iter()
                .map(|(group, _)| *group)
                .collect::<Vec<_>>()
        );
        // Both bounds run in the prefilter pass, so the normal path keeps neither.
        assert!(context.filters().is_empty());

        let reader_builder = context.reader_builder();
        let prefilter = reader_builder.prefilter_builder.as_ref().unwrap().build(1);
        let projection =
            prefilter_read_projection(&prefilter, sst.parquet_meta.file_metadata().schema_descr())
                .unwrap();
        for leaf in [
            two_json_remainder_leaf(&sst, "j", "metadata"),
            two_json_remainder_leaf(&sst, "j", "value"),
        ] {
            assert!(projection.leaf_included(leaf));
        }

        // The prefilter builds its stream through this same method, and row group 1 has
        // two rows, so `batch_size(1)` has to reach it as two one-row batches.
        let mut stream = reader_builder
            .build_with_projection(1, None, projection, None, None)
            .await
            .unwrap();
        let mut prefilter_batches = 0;
        while let Some(batch) = stream.next().await {
            let batch = batch.unwrap();
            if batch.num_rows() > 0 {
                assert_eq!(1, batch.num_rows());
                prefilter_batches += 1;
            }
        }
        assert_eq!(2, prefilter_batches);

        // Row group 1 holds `a2` and `a3`: `a2` fails the lower bound, `a3` passes both.
        // Row group 2 holds a null and `a5`. Each keeps only its second row, so the next
        // batch must project its own remainder instead of reusing the previous array.
        for row_group in [1, 2] {
            let result = execute_test_prefilter(reader_builder, row_group).await;
            assert_eq!(
                RowSelection::from(vec![RowSelector::skip(1), RowSelector::select(1)]),
                result.refined_selection,
                "row group {row_group}"
            );
            assert_eq!(1, result.filtered_rows, "row group {row_group}");
        }

        let mut reader = ParquetReader::new(Arc::new(context), selection)
            .await
            .unwrap();
        let mut batches = Vec::new();
        while let Some(batch) = reader.next_record_batch().await.unwrap() {
            batches.push(batch);
        }
        assert_eq!(vec![3, 5], json_leaf_row_timestamps(&batches));
    }

    #[tokio::test]
    async fn test_json_remainder_prefilter_mixes_with_materialized_leaf() {
        let sst = two_json_leaf_no_stats_sst().await;
        let read_cols = two_json_leaf_read_columns(&sst);
        let status_leaf = two_json_leaf_index(&sst, &["j", "status"]);
        let region_leaf = two_json_leaf_index(&sst, &["j", "region"]);
        let metadata_leaf = two_json_remainder_leaf(&sst, "j", "metadata");
        let value_leaf = two_json_remainder_leaf(&sst, "j", "value");
        let r_metadata_leaf = two_json_remainder_leaf(&sst, "r", "metadata");
        let r_value_leaf = two_json_remainder_leaf(&sst, "r", "value");

        let status_expr = json_leaf_i("status").eq(lit(ScalarValue::Int64(Some(500))));
        let note_expr = json_leaf_s("note").eq(lit(ScalarValue::Utf8View(Some("a0".to_string()))));
        assert_two_json_prefilter(
            &sst,
            Predicate::new(vec![status_expr.clone(), note_expr.clone()]),
            read_cols.clone(),
            &[status_leaf, metadata_leaf, value_leaf],
            &[region_leaf, r_metadata_leaf, r_value_leaf],
        )
        .await;

        let mut metrics = ReaderMetrics::default();
        let (context, _) = json_leaf_prefilter_builder(
            &sst,
            Predicate::new(vec![status_expr.clone(), note_expr.clone()]),
            read_cols.clone(),
        )
        .build_reader_input(&mut metrics)
        .await
        .unwrap()
        .unwrap();
        let reader_builder = context.reader_builder();
        for (group, expected) in [
            (
                0,
                RowSelection::from(vec![RowSelector::select(1), RowSelector::skip(1)]),
            ),
            (1, RowSelection::from(vec![])),
            (2, RowSelection::from(vec![])),
            (3, RowSelection::from(vec![])),
        ] {
            let result = execute_test_prefilter(reader_builder, group).await;
            assert_eq!(expected, result.refined_selection);
            assert_eq!(if group == 0 { 1 } else { 2 }, result.filtered_rows);
        }

        let optimized = read_json_objects(
            &sst,
            Predicate::new(vec![status_expr.clone(), note_expr.clone()]),
            read_cols.clone(),
        )
        .await;
        let reference =
            read_json_objects_filtered_above(&sst, status_expr.and(note_expr), read_cols).await;
        assert_eq!(
            vec![0],
            reference.iter().map(|row| row.0).collect::<Vec<_>>(),
            "the original predicate keeps the row whose j.status is 500 and j.note is a0"
        );
        assert_eq!(
            reference, optimized,
            "the mixed pass keeps every row and complete object of the reference scan"
        );
    }

    #[tokio::test]
    async fn test_json_remainder_narrow_read_rounds_like_the_query() {
        let sst = two_json_leaf_no_stats_sst().await;
        let read_cols = two_json_narrow_float_read_columns(&sst);
        let metadata_leaf = two_json_remainder_leaf(&sst, "j", "metadata");
        let value_leaf = two_json_remainder_leaf(&sst, "j", "value");
        let status_leaf = two_json_leaf_index(&sst, &["j", "status"]);
        let region_leaf = two_json_leaf_index(&sst, &["j", "region"]);

        // `1.0000000596046448` is below the next `Float32` value on its own, but the nearest
        // `Float64` is exactly the midpoint and rounds back to `1.0` above the reader.
        let expr = json_leaf_f32("num").gt(lit(ScalarValue::Float32(Some(1.0))));
        assert_two_json_prefilter(
            &sst,
            Predicate::new(vec![expr.clone()]),
            read_cols.clone(),
            &[metadata_leaf, value_leaf],
            &[status_leaf, region_leaf],
        )
        .await;

        let optimized =
            read_json_objects(&sst, Predicate::new(vec![expr.clone()]), read_cols.clone()).await;
        let reference = read_json_objects_filtered_above(&sst, expr, read_cols).await;
        assert_eq!(
            vec![0, 3, 5, 7],
            reference.iter().map(|row| row.0).collect::<Vec<_>>(),
            "the original predicate keeps the rows whose j.num is above one"
        );
        assert_eq!(
            reference, optimized,
            "the prefilter keeps exactly the rows and values of the reference scan"
        );
    }

    #[tokio::test]
    async fn test_json_remainder_binds_only_an_enabled_remainder_only_path() {
        let sst = two_json_leaf_no_stats_sst().await;
        let read_cols = two_json_leaf_read_columns(&sst);

        let status_text =
            json_leaf_s("status").eq(lit(ScalarValue::Utf8View(Some("500".to_string()))));
        let (rows, has_prefilter) = json_leaf_read_timestamps(json_leaf_prefilter_builder(
            &sst,
            Predicate::new(vec![status_text]),
            read_cols.clone(),
        ))
        .await;
        assert!(!has_prefilter, "a materialized path must not bind");
        assert_eq!(vec![0, 1, 2, 3, 4, 5, 6, 7], rows);

        let note_expr = json_leaf_s("note").eq(lit(ScalarValue::Utf8View(Some("a3".to_string()))));
        let (rows, has_prefilter) = json_leaf_read_timestamps(json_leaf_builder(
            &sst,
            Predicate::new(vec![note_expr]),
            read_cols,
        ))
        .await;
        assert!(!has_prefilter, "a read without prefilter must not bind");
        assert_eq!(vec![0, 1, 2, 3, 4, 5, 6, 7], rows);
    }

    #[tokio::test]
    async fn test_json_remainder_prefilter_gates_and_unsupported_paths() {
        let sst = two_json_leaf_no_stats_sst().await;
        let read_cols = two_json_leaf_read_columns(&sst);
        let note = || json_leaf_s("note").eq(lit(ScalarValue::Utf8View(Some("a3".to_string()))));
        for builder in [
            json_leaf_prefilter_builder(&sst, Predicate::new(vec![note()]), read_cols.clone())
                .pre_filter_mode(PreFilterMode::SkipFields),
            json_leaf_prefilter_builder(&sst, Predicate::new(vec![note()]), read_cols.clone())
                .compaction(true),
        ] {
            let (rows, has_prefilter) = json_leaf_read_timestamps(builder).await;
            assert!(!has_prefilter);
            assert_eq!(vec![0, 1, 2, 3, 4, 5, 6, 7], rows);
        }

        let dynamic_path = Expr::ScalarFunction(ScalarFunction::new_udf(
            JsonGetWithType::udf(),
            vec![col("j"), col("r")],
        ));
        for expr in [
            json_leaf_s("status.child").is_not_null(),
            json_leaf_s("note[0]").is_not_null(),
            dynamic_path.is_not_null(),
        ] {
            let (rows, has_prefilter) = json_leaf_read_timestamps(json_leaf_prefilter_builder(
                &sst,
                Predicate::new(vec![expr]),
                read_cols.clone(),
            ))
            .await;
            assert!(!has_prefilter);
            assert_eq!(vec![0, 1, 2, 3, 4, 5, 6, 7], rows);
        }

        let rewrite = Arc::new(BTreeMap::from([(
            0,
            Json2TargetLayout {
                capture_shape: false,
                extension_metadata: serde_json::to_string(&JsonMetadata::new(
                    JsonSettings::default(),
                ))
                .unwrap(),
                target_layout: JsonSettings::default(),
            },
        )]));
        let mut metrics = ReaderMetrics::default();
        let (context, selection) =
            json_leaf_prefilter_builder(&sst, Predicate::new(vec![note()]), read_cols.clone())
                .json2_rewrite_targets(rewrite)
                .build_reader_input(&mut metrics)
                .await
                .unwrap()
                .unwrap();
        assert!(context.reader_builder().prefilter_builder.is_none());
        assert_eq!(8, selection.row_count());

        let v1 = json_leaf_behavior_v1_sst().await;
        let (rows, has_prefilter) = json_leaf_read_timestamps(json_leaf_prefilter_builder(
            &v1,
            Predicate::new(vec![json_leaf_s("missing").is_not_null()]),
            json_leaf_full_read_columns(&v1),
        ))
        .await;
        assert!(!has_prefilter);
        assert_eq!(vec![0, 1, 2, 3, 4, 5, 6, 7], rows);
    }

    #[tokio::test]
    async fn test_json_remainder_rejects_a_type_it_cannot_project() {
        let sst = two_json_leaf_no_stats_sst().await;
        let read_cols = two_json_leaf_read_columns(&sst);
        let expr = json_leaf_get("num", Some(ScalarValue::Float16(None))).is_not_null();
        let (rows, has_prefilter) = json_leaf_read_timestamps(json_leaf_prefilter_builder(
            &sst,
            Predicate::new(vec![expr]),
            read_cols,
        ))
        .await;
        assert!(
            !has_prefilter,
            "a type without a concrete data type must not bind"
        );
        assert_eq!(vec![0, 1, 2, 3, 4, 5, 6, 7], rows);
    }
}
