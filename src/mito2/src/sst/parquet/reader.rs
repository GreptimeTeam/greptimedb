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
use std::sync::Arc;
use std::time::{Duration, Instant};

use api::v1::SemanticType;
use arrow_schema::extension::{
    EXTENSION_TYPE_METADATA_KEY, EXTENSION_TYPE_NAME_KEY, ExtensionType,
};
use common_query::json_get::{self, JsonPathSegment};
use common_recordbatch::QueryMemoryTracker;
use common_recordbatch::filter::{SimpleFilterEvaluator, TimestampUnitCast};
use common_telemetry::{debug, error, tracing, warn};
use datafusion::physical_expr::utils::{collect_columns, reassign_expr_columns};
use datafusion::physical_plan::PhysicalExpr;
use datafusion::physical_plan::expressions::DynamicFilterPhysicalExpr;
use datafusion_common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion_expr::utils::{expr_to_columns, split_conjunction};
use datafusion_expr::{Expr, Operator, Volatility};
use datatypes::arrow::array::ArrayRef;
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
use parquet::arrow::arrow_reader::{ArrowReaderMetadata, ArrowReaderOptions, RowSelection};
use parquet::arrow::{ProjectionMask, parquet_to_arrow_schema};
use parquet::file::metadata::{PageIndexPolicy, ParquetMetaData};
use parquet::file::properties::DEFAULT_DICTIONARY_PAGE_SIZE_LIMIT;
use partition::expr::PartitionExpr;
use snafu::{OptionExt, ResultExt};
use store_api::codec::PrimaryKeyEncoding;
use store_api::metadata::{ColumnMetadata, RegionMetadata, RegionMetadataRef};
use store_api::region_request::PathType;
use store_api::storage::{ColumnId, FileId};
use table::predicate::Predicate;

use crate::cache::index::result_cache::PredicateKey;
#[cfg(feature = "enterprise")]
use crate::cache::remote_cache::{RemoteObjectInfo, RemoteReadContext, RemoteReadTarget};
use crate::cache::{
    CacheStrategy, CachedSstMeta, SstMetaObservation, SstMetaPreparation, SstMetaResolution,
    prepare_sst_meta,
};
use crate::error::{
    ParquetToArrowSchemaSnafu, ReadDataPartSnafu, Result, SerializePartitionExprSnafu,
    UnexpectedSnafu,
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
use crate::sst::parquet::json_align::{AlignMode, JsonSchemaAligner, ProjectedRecordBatchStream};
use crate::sst::parquet::json_leaf::{
    BoundJsonLeafPredicate, JsonBinding, JsonLeafBindings, bind_json_leaf_predicate,
    bind_json_remainder_predicate,
};
use crate::sst::parquet::json_path_index::{
    JsonPathDirectory, json2_source_column_matches_expected,
};
use crate::sst::parquet::json_path_stats::PathStats;
use crate::sst::parquet::metadata::{FooterReads, MetadataLoader};
use crate::sst::parquet::prefilter::{
    PrefilterContextBuilder, build_reader_filter_plan, execute_prefilter,
    has_cached_prefilter_result, identity_row_selection, prefilter_read_projection,
};
use crate::sst::parquet::push_decoder::{
    PrefetchedRanges, SstParquetRangeFetcher, build_sst_parquet_record_batch_stream,
    first_fetch_ranges,
};
use crate::sst::parquet::read_columns::{
    ProjectionMaskPlan, build_projection_plan, json_path_in_remainder_only,
};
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
        field.set_data_type(json2_physical_data_type(&layout.target_layout));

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
    /// File-level JSON2 path directory of the pinned scan version.
    json_path_directory: Option<Arc<JsonPathDirectory>>,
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
            json_path_directory: None,
            #[cfg(feature = "enterprise")]
            remote_read: None,
        }
    }

    /// Attaches the JSON2 path directory of the pinned scan version.
    #[must_use]
    pub(crate) fn json_path_directory(mut self, directory: Option<Arc<JsonPathDirectory>>) -> Self {
        self.json_path_directory = directory;
        self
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
        let (sst_meta, mut cache_miss) = self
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
        let predecoded_path_stats = self
            .json_path_directory
            .as_ref()
            .map(|_| PathStats::from_metadata(&parquet_meta));
        if let (Some(directory), Some(Some(stats))) =
            (&self.json_path_directory, &predecoded_path_stats)
        {
            directory.learn(
                self.file_handle.file_id(),
                self.file_handle.level(),
                region_meta.as_ref(),
                parquet_schema_desc,
                stats,
            );
        }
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
        let enable_json_leaf_binding = !self.compaction
            && self.json2_rewrite_targets.is_empty()
            && !self.pre_filter_mode.skip_fields();
        let mut bound_json_leaf_predicate = if enable_json_leaf_binding {
            self.predicate.as_ref().and_then(|predicate| {
                bind_json_leaf_predicate(
                    predicate,
                    read_format.metadata(),
                    self.expected_metadata.as_deref(),
                    &read_format,
                    parquet_schema_desc,
                )
            })
        } else {
            None
        };
        let leaf_predicate = bound_json_leaf_predicate
            .as_ref()
            .map(|bound| &bound.predicate)
            .or(self.predicate.as_ref());
        let selection = self
            .row_groups_to_read(
                &read_format,
                &parquet_meta,
                leaf_predicate,
                bound_json_leaf_predicate
                    .as_ref()
                    .map(|bound| &bound.bindings),
                &mut metrics.filter_metrics,
                predecoded_path_stats.as_ref().map(|stats| stats.as_ref()),
            )
            .await;

        if selection.is_empty() {
            metrics.build_cost += start.elapsed();
            return Ok(None);
        }

        let mut standalone_bound_predicate = None;
        if enable_json_leaf_binding && self.enable_predicate_prefilter {
            if let Some(bound) = bound_json_leaf_predicate.as_mut() {
                if let Some(predicate) = bind_json_remainder_predicate(
                    &bound.predicate,
                    &mut bound.bindings,
                    read_format.metadata(),
                    self.expected_metadata.as_deref(),
                    &read_format,
                    parquet_schema_desc,
                ) {
                    bound.predicate = predicate;
                }
            } else if let Some(predicate) = self.predicate.as_ref() {
                let mut bindings = JsonLeafBindings::default();
                if let Some(predicate) = bind_json_remainder_predicate(
                    predicate,
                    &mut bindings,
                    read_format.metadata(),
                    self.expected_metadata.as_deref(),
                    &read_format,
                    parquet_schema_desc,
                ) {
                    standalone_bound_predicate = Some(BoundJsonLeafPredicate {
                        predicate,
                        bindings,
                    });
                }
            }
        }
        let bound_json_predicate = standalone_bound_predicate
            .as_ref()
            .or(bound_json_leaf_predicate.as_ref());
        let json_filter_bindings = bound_json_predicate.map(|bound| &bound.bindings);
        let predicate = bound_json_predicate
            .map(|bound| &bound.predicate)
            .or(self.predicate.as_ref());

        let prune_schema = self
            .expected_metadata
            .as_ref()
            .map(|meta| meta.schema.clone())
            .unwrap_or_else(|| region_meta.schema.clone());

        let dyn_filters = predicate
            .map(|predicate| predicate.dyn_filters().as_ref().clone())
            .unwrap_or_default();

        let codec = build_primary_key_codec(read_format.metadata());

        let filter_plan = build_reader_filter_plan(
            predicate,
            self.expected_metadata.as_deref(),
            self.pre_filter_mode,
            self.enable_predicate_prefilter,
            self.postpone_time_index_filter,
            &read_format,
            &codec,
            &parquet_meta,
            json_filter_bindings,
        );

        if deferred
            && (filter_plan.prefilter_builder.is_some()
                || has_row_level_selection(&selection, &parquet_meta))
        {
            let (sst_meta, page_index_cache_miss) = self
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
            cache_miss |= page_index_cache_miss;
        }

        drop(footer);

        // Trigger background download if metadata had a cache miss and selection is not empty
        if cache_miss && !selection.is_empty() {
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
        if let Some(schema) = view_schema {
            arrow_reader_options = arrow_reader_options.with_schema(schema);
        } else if !read_format
            .arrow_schema()
            .fields()
            .iter()
            .any(is_json2_extension_type)
        {
            // Read `__primary_key` as Binary when it's too large for dictionary
            // encoding; convert_batch wraps it back to a DictionaryArray.
            let schema_for_reader =
                if read_format.has_fixed_columns() && should_read_pk_as_binary(&parquet_meta) {
                    read_format.set_pk_as_binary(output_schema.clone());
                    override_pk_field_to_binary(read_format.arrow_schema())
                } else {
                    read_format.arrow_schema().clone()
                };
            arrow_reader_options = arrow_reader_options.with_schema(schema_for_reader);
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

        let reader_builder = RowGroupReaderBuilder {
            // A compaction reads its L0 inputs once; sharing them would evict the
            // outputs later merges and queries reuse.
            #[cfg(feature = "enterprise")]
            remote_read: if self.compaction && self.file_handle.meta_ref().level == 0 {
                None
            } else {
                self.remote_read.clone()
            },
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
    /// the page index.
    pub(crate) async fn read_statistics(&self) -> Result<Arc<CachedSstMeta>> {
        let file_path = self.file_handle.file_path(&self.table_dir, self.path_type);
        let file_size = self.file_handle.meta_ref().file_size;
        let mut metrics = MetadataCacheMetrics::default();
        let (metadata, _) = self
            .read_parquet_metadata(&file_path, file_size, &mut metrics, PageIndexPolicy::Skip)
            .await?;
        Ok(metadata)
    }

    /// Reads parquet metadata of specific file.
    /// Returns (fused metadata, cache_miss_flag).
    pub(crate) async fn read_parquet_metadata(
        &self,
        file_path: &str,
        file_size: u64,
        cache_metrics: &mut MetadataCacheMetrics,
        page_index_policy: PageIndexPolicy,
    ) -> Result<(Arc<CachedSstMeta>, bool)> {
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
    ) -> Result<(Arc<CachedSstMeta>, bool)> {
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
            return Ok((metadata, false));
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
        result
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
        metrics: &mut ReaderFilterMetrics,
        predecoded_path_stats: Option<Option<&PathStats>>,
    ) -> RowGroupSelection {
        let num_row_groups = parquet_meta.num_row_groups();
        let num_rows = parquet_meta.file_metadata().num_rows();
        if num_row_groups == 0 || num_rows == 0 {
            return RowGroupSelection::default();
        }

        // Let's assume that the number of rows in the first row group
        // can represent the `row_group_size` of the Parquet file.
        let row_group_size = parquet_meta.row_group(0).num_rows() as usize;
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

        self.prune_row_groups_by_json_path_stats(
            read_format,
            parquet_meta,
            &mut output,
            skip_fields,
            predecoded_path_stats,
        );
        if output.is_empty() {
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

        self.prune_row_groups_by_bloom_filter(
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

    /// Prunes row groups whose JSON2 remainder cannot hold the values a predicate requires.
    ///
    /// The statistics of the file describe its remainder only, so a path is decided only when
    /// the file materializes none of its keys and [`PathStats::may_contain`] rules the row group
    /// out. Every other row group stays selected.
    fn prune_row_groups_by_json_path_stats(
        &self,
        read_format: &FlatReadFormat,
        parquet_meta: &ParquetMetaData,
        output: &mut RowGroupSelection,
        skip_fields: bool,
        predecoded_path_stats: Option<Option<&PathStats>>,
    ) {
        // A tag-only read cannot evaluate a field predicate, and a rewrite changes the layout
        // of the very rows it reads.
        if skip_fields || self.compaction {
            return;
        }
        let Some(predicate) = self.predicate.as_ref() else {
            return;
        };
        let schema_desc = parquet_meta.file_metadata().schema_descr();
        let source_metadata = read_format.metadata();
        let expected_metadata = self.expected_metadata.as_deref();
        let targets = collect_json2_non_null_paths(predicate.exprs(), source_metadata)
            .into_iter()
            .filter(|(column, _)| {
                json2_source_column_matches_expected(expected_metadata, source_metadata, column)
            })
            .filter(|(column, path)| json_path_in_remainder_only(schema_desc, column, path))
            .collect::<Vec<_>>();
        if targets.is_empty() {
            return;
        }
        let decoded_stats;
        let stats: &PathStats = match predecoded_path_stats {
            Some(Some(stats)) => stats,
            Some(None) => return,
            None => {
                let Some(stats) = PathStats::from_metadata(parquet_meta) else {
                    return;
                };
                decoded_stats = stats;
                &decoded_stats
            }
        };

        for row_group in 0..parquet_meta.num_row_groups() {
            if !output.contains_row_group(row_group) {
                continue;
            }
            // Any conjunct that cannot hold in the row group rules the row group out.
            let cannot_match = targets
                .iter()
                .any(|(column, path)| !stats.may_contain(column, row_group, path));
            if cannot_match {
                output.remove_row_group(row_group);
            }
        }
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

    async fn prune_row_groups_by_bloom_filter(
        &self,
        sst_metadata: &RegionMetadataRef,
        row_group_size: usize,
        parquet_meta: &ParquetMetaData,
        output: &mut RowGroupSelection,
        metrics: &mut ReaderFilterMetrics,
        skip_fields: bool,
    ) -> bool {
        if !self.file_handle.meta_ref().bloom_filter_index_available() {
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
            let Some(requests) = index_applier.compatible_requests_for_sst(sst_metadata) else {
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
            return RowGroupSelection::new(row_group_size, total_row_count);
        };

        let file_id = self.file_handle.file_id().file_id();
        let index_result_cache = self.cache_strategy.index_result_cache();
        let cached_minmax_key =
            if index_result_cache.is_some() && predicate.dyn_filters().is_empty() {
                // Cache min-max pruning results keyed by predicate expressions. This avoids repeatedly
                // building row-group pruning stats for identical predicates across queries.
                let mut exprs = predicate
                    .exprs()
                    .iter()
                    .map(|expr| format!("{expr:?}"))
                    .collect::<Vec<_>>();
                exprs.sort();
                if let Some(bindings) = bindings {
                    bindings.extend_cache_key(&mut exprs);
                }
                let schema_version = self
                    .expected_metadata
                    .as_ref()
                    .map(|meta| meta.schema_version)
                    .unwrap_or_else(|| read_format.metadata().schema_version);
                Some(PredicateKey::new_minmax(
                    Arc::new(exprs),
                    schema_version,
                    skip_fields,
                ))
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
            Some(bindings) if !bindings.is_empty() => stats.with_bindings(bindings),
            _ => stats,
        };
        let prune_schema = self
            .expected_metadata
            .as_ref()
            .map(|meta| meta.schema.arrow_schema())
            .unwrap_or_else(|| region_meta.schema.arrow_schema());
        let prune_schema = match bindings {
            Some(bindings) if !bindings.is_empty() => {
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
            _ => prune_schema.clone(),
        };

        // Here we use the schema of the SST to build the physical expression. If the column
        // in the SST doesn't have the same column id as the column in the expected metadata,
        // we will get a None statistics for that column.
        let mask = predicate.prune_with_stats(&stats, &prune_schema);
        let output = RowGroupSelection::from_full_row_group_ids(
            mask.iter()
                .enumerate()
                .filter_map(|(row_group, keep)| keep.then_some(row_group)),
            row_group_size,
            total_row_count,
        );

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

/// Collects the exact JSON2 remainder paths a predicate requires to hold a value.
///
/// Only conjunctions of `json_get(column, path) = literal` count, with object keys, single fixed
/// numeric indices, and a non-null literal: the comparison can only hold for a row whose path
/// holds a value. Other selectors are not bounded.
pub(crate) fn collect_json2_non_null_paths(
    exprs: &[Expr],
    metadata: &RegionMetadataRef,
) -> Vec<(String, Vec<JsonPathSegment>)> {
    let mut targets = Vec::new();
    for expr in exprs.iter().flat_map(split_conjunction) {
        let Expr::BinaryExpr(binary) = expr else {
            continue;
        };
        if binary.op != Operator::Eq {
            continue;
        }
        let (func, literal) = match (binary.left.as_ref(), binary.right.as_ref()) {
            (Expr::ScalarFunction(func), Expr::Literal(literal, _))
            | (Expr::Literal(literal, _), Expr::ScalarFunction(func)) => (func, literal),
            _ => continue,
        };
        // A null literal matches no row, so the comparison bounds nothing.
        if literal.is_null() {
            continue;
        }
        if func.func.name() != json_get::NAME || !(2..=3).contains(&func.args.len()) {
            continue;
        }
        // The optional result type stays null so the comparison keeps the type of the hint.
        match func.args.get(2) {
            None => {}
            Some(Expr::Literal(value, _)) if value.is_null() => {}
            Some(_) => continue,
        }
        let Expr::Column(column) = &func.args[0] else {
            continue;
        };
        let Some(column_meta) = metadata.column_by_name(&column.name) else {
            continue;
        };
        if !column_meta.column_schema.data_type.is_json2() {
            continue;
        }
        let Some(path) = func.args[1]
            .as_literal()
            .and_then(|value| value.try_as_str())
            .flatten()
        else {
            continue;
        };
        let Ok(Some(path)) = json_get::json_path_segments(path) else {
            continue;
        };
        if path.is_empty() {
            continue;
        }
        targets.push((column.name.clone(), path));
    }
    targets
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
    /// Hint for rows in a decoded batch.
    batch_size: usize,
    /// Optional shared quota for projected row-group decoding.
    memory_tracker: Option<QueryMemoryTracker>,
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
    pub(crate) prefetched: Option<PrefetchedRanges>,
}

impl RowGroupReaderBuilder {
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
            object: RemoteObjectInfo::parquet(
                context.storage_name.as_deref(),
                self.file_path.clone(),
                meta.file_size,
                meta.region_id,
                meta.time_range.1,
                context.time_window_size,
                context.logical_region_id,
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
        build_ctx: RowGroupBuildContext<'_>,
    ) -> Result<ProjectedRecordBatchStream> {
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
            return self.make_projected_stream(stream);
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
        self.make_projected_stream(stream)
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
        let charge = PrefetchedRanges::charge_of(
            &ranges,
            self.cache_strategy
                .sst_page_cache()
                .map(|cache| cache.page_size()),
        );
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
        let fetcher = fetcher.with_remote_read(self.remote_read_target());
        Some(PrefetchedRanges::new(fetcher, ranges, charge, reservation))
    }

    /// Builds a parquet record batch stream with a custom projection mask.
    pub(crate) async fn build_with_projection(
        &self,
        row_group_idx: usize,
        row_selection: Option<RowSelection>,
        projection: ProjectionMask,
        fetch_metrics: Option<&ParquetFetchMetrics>,
        prefetched: Option<PrefetchedRanges>,
    ) -> Result<ProjectedRecordBatchStream> {
        let range_fetcher = SstParquetRangeFetcher::new(
            self.file_handle.file_id(),
            self.file_path.clone(),
            self.object_store.clone(),
            self.cache_strategy.clone(),
            fetch_metrics.cloned(),
        )
        .with_file_size(self.file_handle.meta_ref().file_size);
        #[cfg(feature = "enterprise")]
        let range_fetcher = range_fetcher.with_remote_read(self.remote_read_target());
        let range_fetcher = range_fetcher
            .with_memory_tracker(self.memory_tracker.clone())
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
    /// Debug string of the original logical expression.
    expr_str: String,
    /// Id of the column to evaluate.
    column_id: ColumnId,
    /// Semantic type of the column.
    semantic_type: SemanticType,
    /// File-local JSON2 binding this filter reads, if rewritten.
    binding: Option<JsonBinding>,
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
                Some(binding.column_type().clone())
            } else {
                expected_meta
                    .unwrap_or(sst_meta)
                    .column_by_name(name)
                    .map(|column| column.column_schema.data_type.as_arrow_type())
            }
        })?;
        if let Some(binding) = bindings
            .and_then(|bindings| bindings.by_name(filter.column_name()))
            .cloned()
        {
            return Some(Self {
                filter: MaybeFilter::Filter(filter),
                expr_str: String::new(),
                column_id: binding.root_column_id(),
                semantic_type: SemanticType::Field,
                binding: Some(binding),
            });
        }
        let expr_str = format!("{expr:?}");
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
            expr_str,
            column_id: column_metadata.column_id,
            semantic_type: column_metadata.semantic_type,
            binding: None,
        })
    }

    /// Returns the JSON2 binding this filter reads, if rewritten.
    pub(crate) fn json_binding(&self) -> Option<&JsonBinding> {
        self.binding.as_ref()
    }

    /// Returns the filter to evaluate.
    pub(crate) fn filter(&self) -> &MaybeFilter {
        &self.filter
    }

    /// Returns the original logical expression string.
    pub(crate) fn expr_str(&self) -> &str {
        &self.expr_str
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
    /// Debug string of the original logical expression.
    expr_str: String,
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
    /// File-local JSON2 binding this filter reads, if rewritten.
    binding: Option<JsonBinding>,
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
    #[allow(dead_code)]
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
        if let Some(binding) = bindings
            .and_then(|bindings| bindings.by_name(&column_name))
            .cloned()
        {
            let field = Arc::new(Field::new(
                &column_name,
                binding.column_type().clone(),
                true,
            ));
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
                expr_str: String::new(),
                column_id: binding.root_column_id(),
                column_name,
                semantic_type: SemanticType::Field,
                schema,
                immutable,
                binding: Some(binding),
            });
        }
        let expr_str = format!("{expr:?}");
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
            expr_str,
            column_id: column_metadata.column_id,
            column_name,
            semantic_type: column_metadata.semantic_type,
            schema,
            immutable,
            binding: None,
        })
    }

    /// Returns the JSON2 binding this filter reads, if rewritten.
    pub(crate) fn json_binding(&self) -> Option<&JsonBinding> {
        self.binding.as_ref()
    }

    /// Creates a context for a producer-owned dynamic filter.
    ///
    /// Unlike [`Self::new_opt`], the expression is built by the producer (for example a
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
            // A stable debug string: the published expression changes between generations.
            expr_str: format!(
                "dynamic filter {:?} on {}",
                handle.expression_id(),
                column_name
            ),
            column_id: column_metadata.column_id,
            column_name,
            semantic_type: column_metadata.semantic_type,
            schema,
            // The producer republishes the expression while the scan runs.
            immutable: false,
            binding: None,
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

    /// Returns the original logical expression string.
    pub(crate) fn expr_str(&self) -> &str {
        &self.expr_str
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
        Volatility, binary_expr, col, lit,
    };
    use datatypes::arrow::array::{
        Array, ArrayRef, AsArray, BinaryArray, BinaryDictionaryBuilder, BooleanArray, Float64Array,
        Int64Array, StringArray, StructArray, TimestampMillisecondArray, UInt8Array, UInt64Array,
    };
    use datatypes::arrow::buffer::NullBuffer;
    use datatypes::arrow::compute::cast;
    use datatypes::arrow::datatypes::{Fields, Schema, UInt32Type};
    use datatypes::arrow::record_batch::RecordBatch;
    use datatypes::extension::json::{Json2ExtensionType, JsonMetadata};
    use datatypes::json::{JsonSettings, JsonTypeHint, TypeHintMismatchPolicy};
    use datatypes::prelude::ConcreteDataType;
    use datatypes::schema::ColumnSchema;
    use datatypes::types::json_type::{JsonNativeType, JsonObjectType};
    use datatypes::types::parse_string_to_jsonb;
    use datatypes::vectors::json::array::JsonArray;
    use object_store::layers::mock::MockLayerBuilder;
    use object_store::services::Memory;
    use parquet::arrow::ArrowWriter;
    use parquet::arrow::arrow_reader::RowSelector;
    use parquet::file::metadata::KeyValue;
    use parquet::file::properties::WriterProperties;
    use roaring::RoaringBitmap;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use store_api::codec::PrimaryKeyEncoding;
    use store_api::metadata::{ColumnMetadata, RegionMetadata, RegionMetadataBuilder};
    use store_api::region_request::PathType;
    use store_api::storage::RegionId;
    use table::predicate::Predicate;

    use super::*;
    use crate::cache::CacheManager;
    use crate::cache::test_util::{GatedStorageReader, parquet_file_data_with_region_metadata};
    use crate::sst::parquet::JSON2_REMAINDER_PATHS_KEY;
    use crate::sst::parquet::json_leaf::JsonBindingSource;
    use crate::sst::parquet::json_path_index::JsonPathDirectory;
    use crate::sst::parquet::json_path_stats::PathStatsBuilder;
    use crate::sst::parquet::metadata::MetadataLoader;
    use crate::sst::parquet::prefilter::{
        PrefilterContext, build_reader_filter_plan, evaluate_physical_mask, execute_prefilter,
        prefilter_read_projection,
    };
    use crate::sst::parquet::read_columns::{
        ParquetReadColumn, ParquetReadColumns, find_json_leaf_index,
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
        for (result, metrics) in results {
            assert!(!result.unwrap().1);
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
                for ((value, miss), request_metrics) in &results {
                    assert_eq!(1, request_metrics.cache_miss);
                    assert_eq!(0, request_metrics.mem_cache_hit);
                    assert_eq!(0, request_metrics.file_cache_hit);
                    assert!(
                        *miss,
                        "each request must preserve background-download eligibility"
                    );
                    assert_eq!(3, value.parquet_metadata().file_metadata().num_rows());
                    if coalesce {
                        assert!(Arc::ptr_eq(value, &results[0].0.0));
                    }
                }
                let mut warm_metrics = MetadataCacheMetrics::default();
                let (_, miss) = tokio::time::timeout(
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
                assert!(!miss);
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
                batch_size: DEFAULT_READ_BATCH_SIZE,
                #[cfg(feature = "enterprise")]
                remote_read: None,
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
                .prefilter_result_cache_size(1024)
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
                .prefilter_result_cache_size(1024)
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

    fn json_type_hint(path: &[&str], data_type: ConcreteDataType) -> JsonTypeHint {
        JsonTypeHint {
            path: path.iter().map(|segment| segment.to_string()).collect(),
            data_type,
            inverted_index: false,
            skipping_index: None,
            fulltext_index: None,
        }
    }

    fn json_get_typed(column: &str, path: &str, type_null: Option<ScalarValue>) -> Expr {
        let mut args = vec![col(column), lit(path)];
        if let Some(type_null) = type_null {
            args.push(lit(type_null));
        }
        Expr::ScalarFunction(ScalarFunction::new_udf(JsonGetWithType::udf(), args))
    }

    fn json_i64_eq(column: &str, path: &str, value: i64) -> Expr {
        json_get_typed(column, path, Some(ScalarValue::Int64(None)))
            .eq(lit(ScalarValue::Int64(Some(value))))
    }

    fn json_u64_eq(column: &str, path: &str, value: u64) -> Expr {
        json_get_typed(column, path, Some(ScalarValue::UInt64(None)))
            .eq(lit(ScalarValue::UInt64(Some(value))))
    }

    fn json_f64_eq(column: &str, path: &str, value: f64) -> Expr {
        json_get_typed(column, path, Some(ScalarValue::Float64(None)))
            .eq(lit(ScalarValue::Float64(Some(value))))
    }

    /// Returns the metadata of an SST whose JSON2 column `j` materializes `a.x` and `net.present`.
    fn json2_test_metadata() -> (RegionMetadataRef, JsonSettings) {
        let hints = [
            vec!["a".to_string(), "x".to_string()],
            vec!["net".to_string(), "present".to_string()],
        ]
        .into_iter()
        .map(|path| JsonTypeHint {
            path,
            data_type: ConcreteDataType::int64_datatype(),
            inverted_index: false,
            skipping_index: None,
            fulltext_index: None,
        })
        .collect();
        let settings = JsonSettings::try_new(hints, Some(0)).unwrap();
        let mut column_schema =
            ColumnSchema::new("j", ConcreteDataType::json2(JsonNativeType::object()), true);
        column_schema.with_extension_type(&Json2ExtensionType::new(Arc::new(JsonMetadata::new(
            settings.clone(),
        ))));
        let mut metadata = RegionMetadataBuilder::new(RegionId::new(1024, 0));
        metadata
            .push_column_metadata(ColumnMetadata {
                column_schema,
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
        (Arc::new(metadata.build().unwrap()), settings)
    }

    fn json_get_expr(base: Expr, path: &str) -> Expr {
        Expr::ScalarFunction(ScalarFunction::new_udf(
            JsonGetWithType::udf(),
            vec![base, lit(path)],
        ))
    }

    #[test]
    fn test_collect_json2_non_null_paths_of_predicate() {
        let (metadata, _) = json2_test_metadata();
        let paths = |exprs: Vec<Expr>| collect_json2_non_null_paths(&exprs, &metadata);

        let key = |name: &str| JsonPathSegment::Key(name.to_string());
        let expected = |segments: Vec<JsonPathSegment>| vec![("j".to_string(), segments)];
        let equals = |value: Expr| binary_expr(json_get_expr(col("j"), "a.x"), Operator::Eq, value);
        assert_eq!(
            expected(vec![key("a"), key("x")]),
            paths(vec![equals(lit(5_i64))])
        );
        // The literal may be on either side.
        assert_eq!(
            expected(vec![key("a"), key("x")]),
            paths(vec![binary_expr(
                lit(5_i64),
                Operator::Eq,
                json_get_expr(col("j"), "a.x")
            )])
        );
        // Conjuncts of a conjunction each bound one path.
        assert_eq!(
            2,
            paths(vec![
                equals(lit(5_i64)),
                binary_expr(json_get_expr(col("j"), "$.b.c"), Operator::Eq, lit("value"))
            ])
            .len()
        );
        // Fixed indices select the same shared array element marker.
        let indexed = vec![key("a"), JsonPathSegment::Array, key("x")];
        for path in ["a[0].x", "a[1].x"] {
            assert_eq!(
                expected(indexed.clone()),
                paths(vec![binary_expr(
                    json_get_expr(col("j"), path),
                    Operator::Eq,
                    lit(5_i64)
                )]),
                "{path}"
            );
        }
        assert_eq!(
            expected(vec![
                key("a"),
                JsonPathSegment::Array,
                key("b"),
                JsonPathSegment::Array,
                key("x")
            ]),
            paths(vec![binary_expr(
                json_get_expr(col("j"), "a[0].b[1].x"),
                Operator::Eq,
                lit(5_i64)
            )])
        );
        // Literal keys that look like selectors stay object keys.
        for (path, name) in [
            (r#"$["a[0]"]"#, "a[0]"),
            (r#"$["0"]"#, "0"),
            (r#"$["[*]"]"#, "[*]"),
        ] {
            assert_eq!(
                expected(vec![key(name)]),
                paths(vec![binary_expr(
                    json_get_expr(col("j"), path),
                    Operator::Eq,
                    lit(5_i64)
                )]),
                "{path}"
            );
        }

        let unsupported = vec![
            // Wildcards, ranges, last, multiple indices and other selectors are not decided.
            binary_expr(json_get_expr(col("j"), "a[*].x"), Operator::Eq, lit(5_i64)),
            binary_expr(
                json_get_expr(col("j"), "a[0 to 1].x"),
                Operator::Eq,
                lit(5_i64),
            ),
            binary_expr(
                json_get_expr(col("j"), "a[last].x"),
                Operator::Eq,
                lit(5_i64),
            ),
            binary_expr(
                json_get_expr(col("j"), "a[0,1].x"),
                Operator::Eq,
                lit(5_i64),
            ),
            binary_expr(json_get_expr(col("j"), "a.*"), Operator::Eq, lit(5_i64)),
            binary_expr(json_get_expr(col("j"), "$"), Operator::Eq, lit(5_i64)),
            // A null literal matches no row.
            binary_expr(
                json_get_expr(col("j"), "a.x"),
                Operator::Eq,
                Expr::Literal(ScalarValue::Int64(None), None),
            ),
            // Another comparison and a negated conjunct.
            binary_expr(json_get_expr(col("j"), "a.x"), Operator::NotEq, lit(5_i64)),
            binary_expr(equals(lit(5_i64)), Operator::Or, equals(lit(6_i64))),
            // A non-null result type changes the comparison of the accessed value.
            binary_expr(
                Expr::ScalarFunction(ScalarFunction::new_udf(
                    JsonGetWithType::udf(),
                    vec![col("j"), lit("a.x"), lit(5_i64)],
                )),
                Operator::Eq,
                lit(5_i64),
            ),
            // A path of a column that is not a JSON2 column.
            binary_expr(json_get_expr(col("ts"), "a.x"), Operator::Eq, lit(5_i64)),
            // A path that is not a literal cannot be resolved.
            binary_expr(json_get_expr(col("j"), "a.x"), Operator::Eq, col("ts")),
        ];
        for expr in unsupported {
            assert!(paths(vec![expr.clone()]).is_empty(), "{expr:?}");
        }
    }

    /// Builds a flat JSON2 SST batch holding `values` (JSON text) in its `j` column.
    fn json2_flat_batch(
        values: &[&str],
    ) -> std::result::Result<(RegionMetadataRef, RecordBatch), Box<dyn std::error::Error>> {
        let (metadata, settings) = json2_test_metadata();
        let jsonb = values
            .iter()
            .map(|value| parse_string_to_jsonb(value))
            .collect::<std::result::Result<Vec<_>, _>>()?;
        let legacy: ArrayRef = Arc::new(BinaryArray::from_iter_values(
            jsonb.iter().map(|value| value.as_slice()),
        ));
        let field = Field::new("j", legacy.data_type().clone(), true)
            .with_extension_type(Json2ExtensionType::default());
        let physical = JsonArray::from(&legacy).rewrite_to_v2(&field, &settings, &settings)?;

        let mut options = FlatSchemaOptions::default();
        options
            .concretized_json_types
            .insert("j".to_string(), physical.data_type().clone());
        let mut keys = BinaryDictionaryBuilder::<UInt32Type>::new();
        for _ in values {
            keys.append(b"series")?;
        }
        let rows = values.len();
        let batch = RecordBatch::try_new(
            to_flat_sst_arrow_schema(&metadata, &options),
            vec![
                physical,
                Arc::new(TimestampMillisecondArray::from_iter_values(
                    (0..rows as i64).map(|row| row + 1),
                )),
                Arc::new(keys.finish()),
                Arc::new(UInt64Array::from_value(1, rows)),
                Arc::new(UInt8Array::from_value(OpType::Put as u8, rows)),
            ],
        )?;
        Ok((metadata, batch))
    }

    /// A JSON2 predicate on a path the file stores only in its remainder prunes the row
    /// groups whose remainder cannot hold it.
    #[tokio::test]
    async fn test_prunes_row_groups_by_json2_remainder_stats()
    -> std::result::Result<(), Box<dyn std::error::Error>> {
        // Only the remainder of the first row group holds `b.c`; the other row groups have
        // nothing in their remainder, and the file materializes `net.present` everywhere.
        let (metadata, batch) = json2_flat_batch(&[
            r#"{"a": {"x": 1}, "b": {"c": 7}, "net": {"present": 7}, "events": [{"other": 1}, {"name": 7}]}"#,
            r#"{"a": {"x": 2}, "events": [{"other": 1}]}"#,
            r#"{"events": []}"#,
            r#"{"events": {"name": 7}}"#,
        ])?;
        let mut path_stats = PathStatsBuilder::new(1);
        path_stats.update(&batch);
        let path_stats = path_stats.finish().ok_or("missing JSON2 path statistics")?;

        let props = WriterProperties::builder()
            .set_max_row_group_row_count(Some(1))
            .set_key_value_metadata(Some(vec![
                KeyValue::new(PARQUET_METADATA_KEY.to_string(), metadata.to_json()?),
                path_stats,
            ]))
            .build();
        let mut writer = ArrowWriter::try_new(Vec::new(), batch.schema(), Some(props))?;
        writer.write(&batch)?;
        let bytes = writer.into_inner()?;

        let store = ObjectStore::new(Memory::default())?;
        let handle = sst_file_handle(1, 2);
        let file_path = handle.file_path("json2", PathType::Bare);
        store.write(&file_path, bytes).await?;

        let build = |path: &'static str| {
            let store = store.clone();
            let handle = handle.clone();
            async move {
                let predicate = Predicate::new(vec![binary_expr(
                    json_get_expr(col("j"), path),
                    Operator::Eq,
                    lit(7_i64),
                )]);
                let mut metrics = ReaderMetrics::default();
                ParquetReaderBuilder::new("json2".into(), PathType::Bare, handle, store)
                    .predicate(Some(predicate))
                    .build_reader_input(&mut metrics)
                    .await
                    .map(|input| input.map(|(_, selection)| selection))
            }
        };

        // The row group whose remainder holds `b.c` stays selected, the others do not.
        let selected = build("b.c")
            .await?
            .ok_or("the first row group must stay selected")?;
        assert!(selected.contains_row_group(0));
        for group in 1..4 {
            assert!(!selected.contains_row_group(group));
        }

        // A missing path below an object the remainder holds is decided on its own, so the
        // row group that holds `b.c` is pruned for `b.absent` too.
        assert!(build("b.absent").await?.is_none());

        // The same holds when the file materializes the object: it holds `net.present` but no
        // `net.absent`, so no row group can match.
        assert!(build("net.absent").await?.is_none());

        // Fixed indices map to the same array element path: an element with `name` keeps the
        // group, an element without it or an empty array prunes it, and an object is not an array.
        let fixed = build("events[0].name")
            .await?
            .ok_or("the array element row group must stay selected")?;
        let second_index = build("events[1].name")
            .await?
            .ok_or("both indices share the array element path")?;
        for group in 0..4 {
            assert_eq!(
                fixed.contains_row_group(group),
                second_index.contains_row_group(group),
                "group {group}"
            );
        }
        assert!(fixed.contains_row_group(0));
        assert!(!fixed.contains_row_group(1));
        assert!(!fixed.contains_row_group(2));
        assert!(!fixed.contains_row_group(3));
        assert!(build("events[0].missing").await?.is_none());

        // An object path does not descend through an array marker; the object row group stays.
        let object = build("events.name")
            .await?
            .ok_or("the object row group must stay selected")?;
        assert!(!object.contains_row_group(0));
        assert!(!object.contains_row_group(1));
        assert!(!object.contains_row_group(2));
        assert!(object.contains_row_group(3));
        Ok(())
    }

    fn json_bool_eq(column: &str, path: &str, value: bool) -> Expr {
        json_get_typed(column, path, Some(ScalarValue::Boolean(None)))
            .eq(lit(ScalarValue::Boolean(Some(value))))
    }

    fn json_str_eq(column: &str, path: &str, value: &str) -> Expr {
        json_get_typed(column, path, None).eq(lit(ScalarValue::Utf8View(Some(value.to_string()))))
    }

    fn json_str_typed_eq(column: &str, path: &str, value: &str) -> Expr {
        json_get_typed(column, path, Some(ScalarValue::Utf8(None)))
            .eq(lit(ScalarValue::Utf8View(Some(value.to_string()))))
    }

    fn json_i64_cmp(column: &str, path: &str, op: Operator, value: i64) -> Expr {
        Expr::BinaryExpr(datafusion_expr::BinaryExpr::new(
            Box::new(json_get_typed(column, path, Some(ScalarValue::Int64(None)))),
            op,
            Box::new(lit(ScalarValue::Int64(Some(value)))),
        ))
    }

    fn json_u64_cmp(column: &str, path: &str, op: Operator, value: u64) -> Expr {
        Expr::BinaryExpr(datafusion_expr::BinaryExpr::new(
            Box::new(json_get_typed(
                column,
                path,
                Some(ScalarValue::UInt64(None)),
            )),
            op,
            Box::new(lit(ScalarValue::UInt64(Some(value)))),
        ))
    }

    fn json_f64_cmp(column: &str, path: &str, op: Operator, value: f64) -> Expr {
        Expr::BinaryExpr(datafusion_expr::BinaryExpr::new(
            Box::new(json_get_typed(
                column,
                path,
                Some(ScalarValue::Float64(None)),
            )),
            op,
            Box::new(lit(ScalarValue::Float64(Some(value)))),
        ))
    }

    fn json_str_cmp(column: &str, path: &str, op: Operator, value: &str) -> Expr {
        Expr::BinaryExpr(datafusion_expr::BinaryExpr::new(
            Box::new(json_get_typed(column, path, None)),
            op,
            Box::new(lit(ScalarValue::Utf8View(Some(value.to_string())))),
        ))
    }

    fn json_leaf_behavior_settings() -> JsonSettings {
        JsonSettings::try_new(
            vec![
                json_type_hint(&["i"], ConcreteDataType::int64_datatype()),
                json_type_hint(&["u"], ConcreteDataType::uint64_datatype()),
                json_type_hint(&["f"], ConcreteDataType::float64_datatype()),
                json_type_hint(&["s"], ConcreteDataType::string_datatype()),
                json_type_hint(&["b"], ConcreteDataType::boolean_datatype()),
                json_type_hint(&["a", "b"], ConcreteDataType::int64_datatype()),
                json_type_hint(&["a.b"], ConcreteDataType::int64_datatype()),
                json_type_hint(&["code"], ConcreteDataType::int64_datatype()),
            ],
            Some(0),
        )
        .unwrap()
    }

    fn full_json_target_type() -> JsonNativeType {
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

    fn dictionary_pk(rows: usize) -> ArrayRef {
        let mut keys = BinaryDictionaryBuilder::<UInt32Type>::new();
        for _ in 0..rows {
            keys.append(b"series").unwrap();
        }
        Arc::new(keys.finish())
    }

    /// One flat SST written to an in-memory store.
    struct WrittenJsonSst {
        object_store: ObjectStore,
        file_handle: FileHandle,
        table_dir: String,
        metadata: Arc<RegionMetadata>,
        parquet_meta: Arc<ParquetMetaData>,
    }

    impl WrittenJsonSst {
        fn parquet_schema(&self) -> &parquet::schema::types::SchemaDescriptor {
            self.parquet_meta.file_metadata().schema_descr()
        }
    }

    async fn write_json_sst(
        metadata: Arc<RegionMetadata>,
        batch: RecordBatch,
        rows_per_group: usize,
        dir: &str,
    ) -> WrittenJsonSst {
        let rows = batch.num_rows();
        let file_handle = sst_file_handle(0, rows as i64);
        let file_path = file_handle.file_path(dir, PathType::Bare);
        let object_store = ObjectStore::new(Memory::default()).unwrap();
        let rows_per_group = if rows_per_group == 0 {
            rows
        } else {
            rows_per_group
        };
        let mut bytes = Vec::new();
        let props = WriterProperties::builder()
            .set_key_value_metadata(Some(vec![KeyValue::new(
                PARQUET_METADATA_KEY.to_string(),
                metadata.to_json().unwrap(),
            )]))
            .build();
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
        WrittenJsonSst {
            object_store,
            file_handle,
            table_dir: dir.to_string(),
            metadata,
            parquet_meta,
        }
    }

    fn behavior_metadata(settings: &JsonSettings) -> Arc<RegionMetadata> {
        let mut builder = RegionMetadataBuilder::new(RegionId::new(1024, 0));
        let mut json_schema =
            ColumnSchema::new("j", ConcreteDataType::json2(JsonNativeType::object()), true);
        json_schema.with_extension_type(&Json2ExtensionType::new(Arc::new(JsonMetadata::new(
            settings.clone(),
        ))));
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

    async fn behavior_json_sst() -> WrittenJsonSst {
        let settings = json_leaf_behavior_settings();
        let nested_fields = Fields::from(vec![
            Arc::new(Field::new("b", DataType::Int64, true)),
            Arc::new(Field::new("c", DataType::Int64, true)),
        ]);
        let nested = StructArray::new(
            nested_fields,
            vec![
                Arc::new(Int64Array::from(vec![
                    Some(7),
                    Some(8),
                    Some(99),
                    None,
                    Some(9),
                    Some(10),
                    Some(99),
                    Some(11),
                ])) as ArrayRef,
                Arc::new(Int64Array::from(vec![
                    None,
                    Some(5),
                    None,
                    None,
                    None,
                    Some(5),
                    None,
                    Some(5),
                ])) as ArrayRef,
            ],
            Some(NullBuffer::from(vec![
                true, true, false, true, true, true, false, true,
            ])),
        );
        let legacy_fields = Fields::from(vec![
            Arc::new(Field::new("i", DataType::Int64, true)),
            Arc::new(Field::new("u", DataType::UInt64, true)),
            Arc::new(Field::new("f", DataType::Float64, true)),
            Arc::new(Field::new("s", DataType::Utf8, true)),
            Arc::new(Field::new("b", DataType::Boolean, true)),
            Arc::new(Field::new("a", nested.data_type().clone(), true)),
            Arc::new(Field::new("a.b", DataType::Int64, true)),
            Arc::new(Field::new("code", DataType::Int64, true)),
            Arc::new(Field::new("cold", DataType::Int64, true)),
            Arc::new(Field::new("f32", DataType::Utf8, true)),
        ]);
        let legacy = Arc::new(StructArray::new(
            legacy_fields,
            vec![
                Arc::new(Int64Array::from(vec![
                    Some(10),
                    Some(20),
                    Some(30),
                    None,
                    Some(50),
                    Some(60),
                    Some(70),
                    Some(80),
                ])) as ArrayRef,
                Arc::new(UInt64Array::from(vec![
                    Some(u64::MAX - 10),
                    Some(u64::MAX - 5),
                    Some(u64::MAX - 20),
                    None,
                    Some(u64::MAX - 1),
                    Some(u64::MAX),
                    Some(5),
                    Some(10),
                ])) as ArrayRef,
                Arc::new(Float64Array::from(vec![
                    Some(1.5),
                    Some(2.5),
                    Some(-3.0),
                    Some(-2.0),
                    Some(10.0),
                    Some(10.5),
                    Some(4.0),
                    Some(4.5),
                ])) as ArrayRef,
                Arc::new(StringArray::from(vec![
                    "a", "b", "m", "n", "x", "y", "z", "zz",
                ])) as ArrayRef,
                Arc::new(BooleanArray::from(vec![
                    Some(false),
                    Some(false),
                    Some(false),
                    Some(true),
                    Some(true),
                    Some(true),
                    Some(false),
                    Some(true),
                ])) as ArrayRef,
                Arc::new(nested) as ArrayRef,
                Arc::new(Int64Array::from(vec![
                    100, 100, 200, 300, 400, 500, 600, 700,
                ])) as ArrayRef,
                Arc::new(Int64Array::from(vec![
                    200, 200, 300, 300, 400, 400, 500, 500,
                ])) as ArrayRef,
                Arc::new(Int64Array::from(vec![
                    Some(5),
                    None,
                    None,
                    Some(5),
                    None,
                    Some(5),
                    None,
                    None,
                ])) as ArrayRef,
                Arc::new(StringArray::from(vec![
                    None,
                    None,
                    None,
                    None,
                    Some("1.0000000596046448"),
                    None,
                    None,
                    None,
                ])) as ArrayRef,
            ],
            None,
        ));
        let extension = Field::new("j", legacy.data_type().clone(), true)
            .with_extension_type(Json2ExtensionType::default());
        let legacy: ArrayRef = legacy;
        let physical = JsonArray::from(&legacy)
            .rewrite_to_v2_with_type_hint_mismatch_policy(
                &extension,
                &settings,
                &settings,
                TypeHintMismatchPolicy::CoerceOrNull,
            )
            .unwrap();
        let metadata = behavior_metadata(&settings);
        let mut options = crate::sst::FlatSchemaOptions::default();
        options
            .concretized_json_types
            .insert("j".to_string(), physical.data_type().clone());
        let schema = crate::sst::to_flat_sst_arrow_schema(&metadata, &options);
        let rows = 8;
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
        let ord_code: ArrayRef = Arc::new(Int64Array::from(vec![
            200, 200, 300, 300, 400, 400, 500, 500,
        ]));
        let ord_dot: ArrayRef = Arc::new(Int64Array::from(vec![
            100, 100, 200, 300, 400, 500, 600, 700,
        ]));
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
                "__primary_key" => dictionary_pk(rows),
                "__sequence" => Arc::new(UInt64Array::from_value(1, rows)) as ArrayRef,
                "__op_type" => {
                    Arc::new(UInt8Array::from_value(OpType::Put as u8, rows)) as ArrayRef
                }
                other => panic!("unexpected column {other}"),
            })
            .collect::<Vec<_>>();
        let batch = RecordBatch::try_new(schema, columns).unwrap();
        write_json_sst(metadata, batch, 2, "json2_leaf_behavior").await
    }

    async fn v1_json_sst() -> WrittenJsonSst {
        let rows = 4;
        let extension_type =
            Json2ExtensionType::new(Arc::new(JsonMetadata::new_v1(JsonSettings::default())));
        let mut column_schema =
            ColumnSchema::new("j", ConcreteDataType::json2(JsonNativeType::object()), true);
        column_schema.with_extension_type(&extension_type);
        let mut builder = RegionMetadataBuilder::new(RegionId::new(1024, 0));
        builder
            .push_column_metadata(ColumnMetadata {
                column_schema,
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
        let metadata = Arc::new(builder.build().unwrap());
        let root = StructArray::from(vec![
            (
                Arc::new(Field::new("status", DataType::Int64, true)),
                Arc::new(Int64Array::from(vec![
                    Some(500),
                    Some(404),
                    Some(500),
                    Some(200),
                ])) as ArrayRef,
            ),
            (
                Arc::new(Field::new("payload", DataType::Utf8, true)),
                Arc::new(StringArray::from(vec!["a", "b", "c", "d"])) as ArrayRef,
            ),
        ]);
        let physical: ArrayRef = Arc::new(root);
        let mut options = crate::sst::FlatSchemaOptions::default();
        options
            .concretized_json_types
            .insert("j".to_string(), physical.data_type().clone());
        let schema = crate::sst::to_flat_sst_arrow_schema(&metadata, &options);
        let columns = schema
            .fields()
            .iter()
            .map(|field| match field.name().as_str() {
                "j" => physical.clone(),
                "ts" => Arc::new(TimestampMillisecondArray::from_iter_values(0..rows as i64))
                    as ArrayRef,
                "__primary_key" => dictionary_pk(rows),
                "__sequence" => Arc::new(UInt64Array::from_value(1, rows)) as ArrayRef,
                "__op_type" => {
                    Arc::new(UInt8Array::from_value(OpType::Put as u8, rows)) as ArrayRef
                }
                other => panic!("unexpected column {other}"),
            })
            .collect::<Vec<_>>();
        let batch = RecordBatch::try_new(schema, columns).unwrap();
        write_json_sst(metadata, batch, 2, "json2_leaf_v1").await
    }

    fn behavior_read_columns(sst: &WrittenJsonSst) -> ReadColumns {
        let ids = sst
            .metadata
            .column_metadatas
            .iter()
            .map(|column| column.column_id)
            .collect::<Vec<_>>();
        ReadColumns::new(ids).with_json_target_types(BTreeMap::from([(0, full_json_target_type())]))
    }

    fn json_projection(sst: &WrittenJsonSst, target: JsonNativeType) -> ReadColumns {
        let ts = sst.metadata.time_index_column().column_id;
        ReadColumns::new(vec![0, ts]).with_json_target_types(BTreeMap::from([(0, target)]))
    }

    #[allow(clippy::too_many_arguments)]
    fn behavior_builder(
        sst: &WrittenJsonSst,
        predicate: Option<Predicate>,
        read_cols: Option<ReadColumns>,
        pre_filter_mode: PreFilterMode,
        compaction: bool,
        json2_rewrite_targets: Json2RewriteTargets,
        cache: CacheStrategy,
    ) -> ParquetReaderBuilder {
        ParquetReaderBuilder::new(
            sst.table_dir.clone(),
            PathType::Bare,
            sst.file_handle.clone(),
            sst.object_store.clone(),
        )
        .expected_metadata(Some(sst.metadata.clone()))
        .predicate(predicate)
        .projection(read_cols)
        .pre_filter_mode(pre_filter_mode)
        .compaction(compaction)
        .json2_rewrite_targets(json2_rewrite_targets)
        .cache(cache)
    }

    async fn build_reader_input_for(
        builder: ParquetReaderBuilder,
    ) -> Option<(FileRangeContextRef, RowGroupSelection, ReaderMetrics)> {
        let mut metrics = ReaderMetrics::default();
        let (context, selection) = builder.build_reader_input(&mut metrics).await.unwrap()?;
        Some((Arc::new(context), selection, metrics))
    }

    fn row_timestamps(batches: &[RecordBatch]) -> Vec<i64> {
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

    async fn read_batches_with_builder(
        builder: ParquetReaderBuilder,
    ) -> (Vec<usize>, Vec<RecordBatch>) {
        let Some((context, selection, _)) = build_reader_input_for(builder).await else {
            return (Vec::new(), Vec::new());
        };
        let groups = selection
            .iter()
            .map(|(group, _)| *group)
            .collect::<Vec<_>>();
        let mut reader = ParquetReader::new(context, selection).await.unwrap();
        let mut batches = Vec::new();
        while let Some(batch) = reader.next_record_batch().await.unwrap() {
            batches.push(batch);
        }
        (groups, batches)
    }

    async fn read_with_builder(builder: ParquetReaderBuilder) -> (Vec<usize>, Vec<i64>) {
        let (groups, batches) = read_batches_with_builder(builder).await;
        (groups, row_timestamps(&batches))
    }

    async fn run_behavior(sst: &WrittenJsonSst, predicate: Predicate) -> (Vec<usize>, Vec<i64>) {
        read_with_builder(behavior_builder(
            sst,
            Some(predicate),
            Some(behavior_read_columns(sst)),
            PreFilterMode::All,
            false,
            Arc::default(),
            CacheStrategy::Disabled,
        ))
        .await
    }

    async fn assert_json_matches_ordinary(
        sst: &WrittenJsonSst,
        json_predicate: Predicate,
        ordinary_predicate: Predicate,
        expected_groups: &[usize],
        expected_rows: &[i64],
    ) {
        let (json_groups, json_rows) = run_behavior(sst, json_predicate).await;
        let (ordinary_groups, ordinary_rows) = run_behavior(sst, ordinary_predicate).await;
        assert_eq!(ordinary_groups, json_groups, "row groups");
        assert_eq!(ordinary_rows, json_rows, "rows");
        assert_eq!(expected_groups, json_groups.as_slice(), "row groups");
        assert_eq!(expected_rows, json_rows.as_slice(), "rows");
    }

    #[tokio::test]
    async fn test_json_leaf_pushdown_matches_ordinary_columns() {
        let sst = behavior_json_sst().await;
        let max_minus_one = u64::MAX - 1;

        assert_json_matches_ordinary(
            &sst,
            Predicate::new(vec![json_i64_eq("j", "i", 50)]),
            Predicate::new(vec![col("ord_i").eq(lit(ScalarValue::Int64(Some(50))))]),
            &[2],
            &[4],
        )
        .await;
        assert_json_matches_ordinary(
            &sst,
            Predicate::new(vec![json_u64_eq("j", "u", max_minus_one)]),
            Predicate::new(vec![
                col("ord_u").eq(lit(ScalarValue::UInt64(Some(max_minus_one)))),
            ]),
            &[2],
            &[4],
        )
        .await;
        assert_json_matches_ordinary(
            &sst,
            Predicate::new(vec![json_f64_eq("j", "f", 10.5)]),
            Predicate::new(vec![col("ord_f").eq(lit(ScalarValue::Float64(Some(10.5))))]),
            &[2],
            &[5],
        )
        .await;
        assert_json_matches_ordinary(
            &sst,
            Predicate::new(vec![json_str_eq("j", "s", "m")]),
            Predicate::new(vec![
                col("ord_s").eq(lit(ScalarValue::Utf8(Some("m".to_string())))),
            ]),
            &[1],
            &[2],
        )
        .await;
        assert_json_matches_ordinary(
            &sst,
            Predicate::new(vec![json_str_typed_eq("j", "s", "x")]),
            Predicate::new(vec![
                col("ord_s").eq(lit(ScalarValue::Utf8(Some("x".to_string())))),
            ]),
            &[2],
            &[4],
        )
        .await;
        assert_json_matches_ordinary(
            &sst,
            Predicate::new(vec![json_bool_eq("j", "b", true)]),
            Predicate::new(vec![col("ord_b").eq(lit(ScalarValue::Boolean(Some(true))))]),
            &[1, 2, 3],
            &[3, 4, 5, 7],
        )
        .await;
        assert_json_matches_ordinary(
            &sst,
            Predicate::new(vec![json_i64_cmp("j", "i", Operator::Lt, 30)]),
            Predicate::new(vec![col("ord_i").lt(lit(ScalarValue::Int64(Some(30))))]),
            &[0],
            &[0, 1],
        )
        .await;
        assert_json_matches_ordinary(
            &sst,
            Predicate::new(vec![json_u64_cmp("j", "u", Operator::Lt, 20)]),
            Predicate::new(vec![col("ord_u").lt(lit(ScalarValue::UInt64(Some(20))))]),
            &[3],
            &[6, 7],
        )
        .await;
        assert_json_matches_ordinary(
            &sst,
            Predicate::new(vec![json_f64_cmp("j", "f", Operator::Gt, 4.2)]),
            Predicate::new(vec![col("ord_f").gt(lit(ScalarValue::Float64(Some(4.2))))]),
            &[2, 3],
            &[4, 5, 7],
        )
        .await;
        assert_json_matches_ordinary(
            &sst,
            Predicate::new(vec![json_str_cmp("j", "s", Operator::GtEq, "n")]),
            Predicate::new(vec![
                col("ord_s").gt_eq(lit(ScalarValue::Utf8(Some("n".to_string())))),
            ]),
            &[1, 2, 3],
            &[3, 4, 5, 6, 7],
        )
        .await;
        assert_json_matches_ordinary(
            &sst,
            Predicate::new(vec![
                json_get_typed("j", "i", Some(ScalarValue::Int64(None))).in_list(
                    vec![
                        lit(ScalarValue::Int64(Some(20))),
                        lit(ScalarValue::Int64(Some(50))),
                    ],
                    false,
                ),
            ]),
            Predicate::new(vec![col("ord_i").in_list(
                vec![
                    lit(ScalarValue::Int64(Some(20))),
                    lit(ScalarValue::Int64(Some(50))),
                ],
                false,
            )]),
            &[0, 2],
            &[1, 4],
        )
        .await;
        assert_json_matches_ordinary(
            &sst,
            Predicate::new(vec![
                json_get_typed("j", "i", Some(ScalarValue::Int64(None))).is_null(),
            ]),
            Predicate::new(vec![col("ord_i").is_null()]),
            &[1],
            &[3],
        )
        .await;
        assert_json_matches_ordinary(
            &sst,
            Predicate::new(vec![
                json_get_typed("j", "i", Some(ScalarValue::Int64(None))).between(
                    lit(ScalarValue::Int64(Some(20))),
                    lit(ScalarValue::Int64(Some(50))),
                ),
            ]),
            Predicate::new(vec![col("ord_i").between(
                lit(ScalarValue::Int64(Some(20))),
                lit(ScalarValue::Int64(Some(50))),
            )]),
            &[0, 1, 2],
            &[1, 2, 4],
        )
        .await;
        assert_json_matches_ordinary(
            &sst,
            Predicate::new(vec![
                json_i64_eq("j", "i", 20).or(json_i64_eq("j", "i", 50)),
            ]),
            Predicate::new(vec![
                col("ord_i")
                    .eq(lit(ScalarValue::Int64(Some(20))))
                    .or(col("ord_i").eq(lit(ScalarValue::Int64(Some(50))))),
            ]),
            &[0, 2],
            &[1, 4],
        )
        .await;
    }

    #[tokio::test]
    async fn test_json_leaf_pushdown_nested_and_dotted_paths() {
        let sst = behavior_json_sst().await;

        assert_json_matches_ordinary(
            &sst,
            Predicate::new(vec![json_i64_eq("j", "a.b", 7)]),
            Predicate::new(vec![col("ord_n").eq(lit(ScalarValue::Int64(Some(7))))]),
            &[0, 1],
            &[0],
        )
        .await;

        assert_json_matches_ordinary(
            &sst,
            Predicate::new(vec![
                json_get_typed("j", "a.b", Some(ScalarValue::Int64(None))).is_null(),
            ]),
            Predicate::new(vec![col("ord_n").is_null()]),
            &[1, 3],
            &[2, 3, 6],
        )
        .await;

        assert_json_matches_ordinary(
            &sst,
            Predicate::new(vec![json_i64_eq("j", r#"$."a.b""#, 500)]),
            Predicate::new(vec![col("ord_dot").eq(lit(ScalarValue::Int64(Some(500))))]),
            &[2],
            &[5],
        )
        .await;
    }

    #[tokio::test]
    async fn test_json_leaf_pushdown_same_root_leaves_and_or() {
        let sst = behavior_json_sst().await;
        let read_cols = behavior_read_columns(&sst);

        assert_json_matches_ordinary(
            &sst,
            Predicate::new(vec![
                json_i64_eq("j", "i", 50),
                json_i64_eq("j", "code", 400),
            ]),
            Predicate::new(vec![
                col("ord_i").eq(lit(ScalarValue::Int64(Some(50)))),
                col("ord_code").eq(lit(ScalarValue::Int64(Some(400)))),
            ]),
            &[2],
            &[4],
        )
        .await;

        let (_, selection, _) = build_reader_input_for(behavior_builder(
            &sst,
            Some(Predicate::new(vec![
                json_i64_eq("j", "i", 50),
                json_i64_eq("j", "code", 400),
            ])),
            Some(read_cols.clone()),
            PreFilterMode::All,
            false,
            Arc::default(),
            CacheStrategy::Disabled,
        ))
        .await
        .unwrap();
        assert_eq!(
            vec![2],
            selection
                .iter()
                .map(|(group, _)| *group)
                .collect::<Vec<_>>()
        );

        let context = build_reader_input_for(behavior_builder(
            &sst,
            Some(Predicate::new(vec![
                json_i64_eq("j", "i", 50),
                json_i64_eq("j", "code", 400),
            ])),
            Some(read_cols.clone()),
            PreFilterMode::All,
            false,
            Arc::default(),
            CacheStrategy::Disabled,
        ))
        .await
        .unwrap()
        .0;
        let prefilter = context
            .reader_builder()
            .prefilter_builder
            .as_ref()
            .unwrap()
            .build(2);
        let projection = prefilter_read_projection(&prefilter, sst.parquet_schema()).unwrap();
        let i_leaf = find_json_leaf_index(sst.parquet_schema(), &["j".into(), "i".into()]).unwrap();
        let code_leaf =
            find_json_leaf_index(sst.parquet_schema(), &["j".into(), "code".into()]).unwrap();
        let remainder_leaf = (0..sst.parquet_schema().num_columns())
            .find(|leaf| {
                sst.parquet_schema()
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

        let reuse_predicate =
            Predicate::new(vec![json_i64_eq("j", "i", 50), json_i64_eq("j", "i", 50)]);
        let reuse_context = build_reader_input_for(behavior_builder(
            &sst,
            Some(reuse_predicate),
            Some(read_cols),
            PreFilterMode::All,
            false,
            Arc::default(),
            CacheStrategy::Disabled,
        ))
        .await
        .unwrap()
        .0;
        let reuse_prefilter = reuse_context
            .reader_builder()
            .prefilter_builder
            .as_ref()
            .unwrap()
            .build(2);
        let reuse_projection =
            prefilter_read_projection(&reuse_prefilter, sst.parquet_schema()).unwrap();
        let included = (0..sst.parquet_schema().num_columns())
            .filter(|leaf| reuse_projection.leaf_included(*leaf))
            .collect::<Vec<_>>();
        assert_eq!(vec![i_leaf], included);

        let (groups, rows) = run_behavior(
            &sst,
            Predicate::new(vec![
                json_i64_eq("j", "i", 50).or(json_i64_eq("j", "code", 400)),
            ]),
        )
        .await;
        assert_eq!(vec![2], groups);
        assert!(rows.contains(&4));
    }

    #[tokio::test]
    async fn test_json_leaf_pushdown_cross_column_or_keeps_matching_groups() {
        let sst = behavior_json_sst().await;
        let json_predicate = Predicate::new(vec![
            json_i64_eq("j", "i", 50).or(col("ord_dot").eq(lit(ScalarValue::Int64(Some(100))))),
        ]);
        let ord_predicate = Predicate::new(vec![
            col("ord_i")
                .eq(lit(ScalarValue::Int64(Some(50))))
                .or(col("ord_dot").eq(lit(ScalarValue::Int64(Some(100))))),
        ]);
        let (json_groups, json_rows) = run_behavior(&sst, json_predicate).await;
        let (ord_groups, ord_rows) = run_behavior(&sst, ord_predicate).await;
        assert_eq!(vec![0, 2], json_groups);
        assert_eq!(ord_groups, json_groups);
        assert_eq!(ord_rows, json_rows);
        assert!(json_rows.contains(&0));
        assert!(json_rows.contains(&4));
    }

    #[tokio::test]
    async fn test_json_leaf_pushdown_rejects_unprovable_layouts_and_targets() {
        let sst = behavior_json_sst().await;

        let (groups, rows) =
            run_behavior(&sst, Predicate::new(vec![json_i64_eq("j", "missing", 1)])).await;
        assert_eq!(vec![0, 1, 2, 3], groups);
        assert_eq!(vec![0, 1, 2, 3, 4, 5, 6, 7], rows);

        let mismatched_type = Predicate::new(vec![
            json_get_typed("j", "i", Some(ScalarValue::Float64(None)))
                .eq(lit(ScalarValue::Float64(Some(50.0)))),
        ]);
        let (groups, rows) = run_behavior(&sst, mismatched_type).await;
        assert_eq!(vec![0, 1, 2, 3], groups);
        assert_eq!(vec![0, 1, 2, 3, 4, 5, 6, 7], rows);

        let target_mismatch = json_projection(
            &sst,
            JsonNativeType::Object(JsonObjectType::from([(
                "i".to_string(),
                JsonNativeType::String,
            )])),
        );
        let (groups, rows) = read_with_builder(behavior_builder(
            &sst,
            Some(Predicate::new(vec![json_i64_eq("j", "i", 50)])),
            Some(target_mismatch),
            PreFilterMode::All,
            false,
            Arc::default(),
            CacheStrategy::Disabled,
        ))
        .await;
        assert_eq!(vec![0, 1, 2, 3], groups);
        assert_eq!(vec![0, 1, 2, 3, 4, 5, 6, 7], rows);

        let narrow_target = json_projection(
            &sst,
            JsonNativeType::Object(JsonObjectType::from([(
                "i".to_string(),
                JsonNativeType::i64(),
            )])),
        );
        let (groups, rows) = read_with_builder(behavior_builder(
            &sst,
            Some(Predicate::new(vec![json_i64_eq("j", "i", 50)])),
            Some(narrow_target),
            PreFilterMode::All,
            false,
            Arc::default(),
            CacheStrategy::Disabled,
        ))
        .await;
        assert_eq!(vec![2], groups);
        assert_eq!(vec![4], rows);

        let (groups, rows) = read_with_builder(behavior_builder(
            &sst,
            Some(Predicate::new(vec![json_i64_eq("j", "i", 50)])),
            Some(json_projection(&sst, JsonNativeType::Variant)),
            PreFilterMode::All,
            false,
            Arc::default(),
            CacheStrategy::Disabled,
        ))
        .await;
        assert_eq!(vec![2], groups);
        assert_eq!(vec![4], rows);
        let (groups, rows) = read_with_builder(behavior_builder(
            &sst,
            Some(Predicate::new(vec![json_u64_eq("j", "u", u64::MAX - 1)])),
            Some(json_projection(&sst, JsonNativeType::Variant)),
            PreFilterMode::All,
            false,
            Arc::default(),
            CacheStrategy::Disabled,
        ))
        .await;
        assert_eq!(vec![2], groups);
        assert_eq!(vec![4], rows);

        let v1 = v1_json_sst().await;
        let v1_cols = ReadColumns::new(
            v1.metadata
                .column_metadatas
                .iter()
                .map(|column| column.column_id),
        );
        let (groups, rows) = read_with_builder(behavior_builder(
            &v1,
            Some(Predicate::new(vec![json_i64_eq("j", "status", 500)])),
            Some(v1_cols),
            PreFilterMode::All,
            false,
            Arc::default(),
            CacheStrategy::Disabled,
        ))
        .await;
        assert_eq!(vec![0, 1], groups);
        assert_eq!(vec![0, 1, 2, 3], rows);
    }

    #[tokio::test]
    async fn test_json_leaf_pushdown_gates_skip_fields_compaction_and_rewrite() {
        let sst = behavior_json_sst().await;
        let predicate = || Predicate::new(vec![json_i64_eq("j", "i", 50)]);
        let cols = behavior_read_columns(&sst);

        let (groups, rows) = read_with_builder(behavior_builder(
            &sst,
            Some(predicate()),
            Some(cols.clone()),
            PreFilterMode::SkipFields,
            false,
            Arc::default(),
            CacheStrategy::Disabled,
        ))
        .await;
        assert_eq!(vec![0, 1, 2, 3], groups);
        assert_eq!(vec![0, 1, 2, 3, 4, 5, 6, 7], rows);

        let (groups, rows) = read_with_builder(behavior_builder(
            &sst,
            Some(predicate()),
            Some(cols.clone()),
            PreFilterMode::All,
            true,
            Arc::default(),
            CacheStrategy::Disabled,
        ))
        .await;
        assert_eq!(vec![0, 1, 2, 3], groups);
        assert_eq!(vec![0, 1, 2, 3, 4, 5, 6, 7], rows);

        let rewrite = Arc::new(BTreeMap::from([(
            0,
            Json2TargetLayout {
                extension_metadata: serde_json::to_string(&JsonMetadata::new(
                    JsonSettings::default(),
                ))
                .unwrap(),
                target_layout: JsonSettings::default(),
            },
        )]));
        let (_, selection, _) = build_reader_input_for(behavior_builder(
            &sst,
            Some(predicate()),
            Some(cols.clone()),
            PreFilterMode::All,
            false,
            rewrite,
            CacheStrategy::Disabled,
        ))
        .await
        .unwrap();
        assert_eq!(
            vec![0, 1, 2, 3],
            selection
                .iter()
                .map(|(group, _)| *group)
                .collect::<Vec<_>>()
        );

        let mixed = Predicate::new(vec![
            col("ts").lt(lit(ScalarValue::TimestampMillisecond(Some(6), None))),
            json_i64_eq("j", "i", 50),
        ]);
        for (compaction, expected_groups) in [(false, vec![2]), (true, vec![0, 1, 2])] {
            let (context, selection, _) = build_reader_input_for(behavior_builder(
                &sst,
                Some(mixed.clone()),
                Some(cols.clone()),
                PreFilterMode::All,
                compaction,
                Arc::default(),
                CacheStrategy::Disabled,
            ))
            .await
            .unwrap();
            let builder = context.reader_builder();
            assert!(builder.prefilter_builder.is_some());
            assert_eq!(
                expected_groups,
                selection
                    .iter()
                    .map(|(group, _)| *group)
                    .collect::<Vec<_>>()
            );
        }
    }

    #[tokio::test]
    async fn test_json_leaf_prefilter_cache_keeps_leaf_uncached() {
        let sst = behavior_json_sst().await;
        let cache = CacheStrategy::EnableAll(Arc::new(
            CacheManager::builder()
                .prefilter_result_cache_size(1024)
                .build(),
        ));
        let predicate = Predicate::new(vec![
            col("ord_s").gt_eq(lit(ScalarValue::Utf8(Some("a".to_string())))),
            json_i64_eq("j", "i", 50),
        ]);
        let (context, selection, _) = build_reader_input_for(behavior_builder(
            &sst,
            Some(predicate),
            Some(behavior_read_columns(&sst)),
            PreFilterMode::All,
            false,
            Arc::default(),
            cache,
        ))
        .await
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
    async fn test_json_leaf_minmax_cache_is_isolated_from_unbound_runs() {
        let sst = behavior_json_sst().await;
        let cache = CacheStrategy::EnableAll(Arc::new(
            CacheManager::builder()
                .index_result_cache_size(4096)
                .build(),
        ));
        let predicate = Predicate::new(vec![json_i64_eq("j", "i", 50)]);
        let cols = behavior_read_columns(&sst);

        let (_, selection, first_metrics) = build_reader_input_for(behavior_builder(
            &sst,
            Some(predicate.clone()),
            Some(cols.clone()),
            PreFilterMode::All,
            false,
            Arc::default(),
            cache.clone(),
        ))
        .await
        .unwrap();
        assert_eq!(
            vec![2],
            selection
                .iter()
                .map(|(group, _)| *group)
                .collect::<Vec<_>>()
        );
        assert_eq!(1, first_metrics.filter_metrics.minmax_cache_miss);

        let (_, selection, second_metrics) = build_reader_input_for(behavior_builder(
            &sst,
            Some(predicate.clone()),
            Some(cols.clone()),
            PreFilterMode::All,
            false,
            Arc::default(),
            cache.clone(),
        ))
        .await
        .unwrap();
        assert_eq!(
            vec![2],
            selection
                .iter()
                .map(|(group, _)| *group)
                .collect::<Vec<_>>()
        );
        assert_eq!(1, second_metrics.filter_metrics.minmax_cache_hit);
        assert_eq!(0, second_metrics.filter_metrics.minmax_cache_miss);

        let rewrite = Arc::new(BTreeMap::from([(
            0,
            Json2TargetLayout {
                extension_metadata: serde_json::to_string(&JsonMetadata::new(
                    JsonSettings::default(),
                ))
                .unwrap(),
                target_layout: JsonSettings::default(),
            },
        )]));
        let (_, selection, rewrite_metrics) = build_reader_input_for(behavior_builder(
            &sst,
            Some(predicate),
            Some(cols),
            PreFilterMode::All,
            false,
            rewrite,
            cache,
        ))
        .await
        .unwrap();
        assert_eq!(
            vec![0, 1, 2, 3],
            selection
                .iter()
                .map(|(group, _)| *group)
                .collect::<Vec<_>>()
        );
        assert_eq!(1, rewrite_metrics.filter_metrics.minmax_cache_miss);
    }

    async fn json_leaf_cache_swap_sst() -> WrittenJsonSst {
        let rows = 2;
        let settings = JsonSettings::try_new(
            vec![
                json_type_hint(&["a"], ConcreteDataType::int64_datatype()),
                json_type_hint(&["b"], ConcreteDataType::int64_datatype()),
            ],
            Some(0),
        )
        .unwrap();
        let legacy: ArrayRef = Arc::new(StructArray::new(
            Fields::from(vec![
                Arc::new(Field::new("a", DataType::Int64, true)),
                Arc::new(Field::new("b", DataType::Int64, true)),
            ]),
            vec![
                Arc::new(Int64Array::from(vec![Some(1), Some(2)])) as ArrayRef,
                Arc::new(Int64Array::from(vec![Some(2), Some(1)])) as ArrayRef,
            ],
            None,
        ));
        let extension = Field::new("j", legacy.data_type().clone(), true)
            .with_extension_type(Json2ExtensionType::default());
        let physical = JsonArray::from(&legacy)
            .rewrite_to_v2_with_type_hint_mismatch_policy(
                &extension,
                &settings,
                &settings,
                TypeHintMismatchPolicy::CoerceOrNull,
            )
            .unwrap();
        let mut json_schema =
            ColumnSchema::new("j", ConcreteDataType::json2(JsonNativeType::object()), true);
        json_schema.with_extension_type(&Json2ExtensionType::new(Arc::new(JsonMetadata::new(
            settings.clone(),
        ))));
        let mut metadata = RegionMetadataBuilder::new(RegionId::new(1024, 0));
        metadata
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
        let metadata = Arc::new(metadata.build().unwrap());
        let mut options = crate::sst::FlatSchemaOptions::default();
        options
            .concretized_json_types
            .insert("j".to_string(), physical.data_type().clone());
        let schema = crate::sst::to_flat_sst_arrow_schema(&metadata, &options);
        let columns = schema
            .fields()
            .iter()
            .map(|field| match field.name().as_str() {
                "j" => physical.clone(),
                "ts" => Arc::new(TimestampMillisecondArray::from_iter_values(0..rows as i64))
                    as ArrayRef,
                "__primary_key" => dictionary_pk(rows),
                "__sequence" => Arc::new(UInt64Array::from_value(1, rows)) as ArrayRef,
                "__op_type" => {
                    Arc::new(UInt8Array::from_value(OpType::Put as u8, rows)) as ArrayRef
                }
                other => panic!("unexpected column {other}"),
            })
            .collect::<Vec<_>>();
        let batch = RecordBatch::try_new(schema, columns).unwrap();
        write_json_sst(metadata, batch, 1, "json2_leaf_cache_swap").await
    }

    #[tokio::test]
    async fn test_json_leaf_minmax_cache_keeps_synthetic_leaf_mapping() {
        let sst = json_leaf_cache_swap_sst().await;
        let cache = CacheStrategy::EnableAll(Arc::new(
            CacheManager::builder()
                .index_result_cache_size(4096)
                .build(),
        ));
        let target = JsonNativeType::Object(JsonObjectType::from([
            ("a".to_string(), JsonNativeType::i64()),
            ("b".to_string(), JsonNativeType::i64()),
        ]));
        let cols =
            ReadColumns::new(vec![0, 1]).with_json_target_types(BTreeMap::from([(0, target)]));
        let first = Predicate::new(vec![json_i64_eq("j", "a", 1), json_i64_eq("j", "b", 2)]);
        let second = Predicate::new(vec![json_i64_eq("j", "b", 1), json_i64_eq("j", "a", 2)]);

        let mut selections = Vec::new();
        let mut filter_metrics = Vec::new();
        for predicate in [first, second.clone(), second] {
            let (_, selection, reader_metrics) = build_reader_input_for(behavior_builder(
                &sst,
                Some(predicate),
                Some(cols.clone()),
                PreFilterMode::All,
                false,
                Arc::default(),
                cache.clone(),
            ))
            .await
            .unwrap();
            selections.push(
                selection
                    .iter()
                    .map(|(group, _)| *group)
                    .collect::<Vec<_>>(),
            );
            filter_metrics.push(reader_metrics.filter_metrics);
        }

        assert_eq!(vec![vec![0], vec![1], vec![1]], selections);
        assert_eq!(1, filter_metrics[0].minmax_cache_miss);
        assert_eq!(1, filter_metrics[1].minmax_cache_miss);
        assert_eq!(0, filter_metrics[1].minmax_cache_hit);
        assert_eq!(1, filter_metrics[2].minmax_cache_hit);
        assert_eq!(0, filter_metrics[2].minmax_cache_miss);
    }

    #[tokio::test]
    async fn test_json_leaf_prefilter_budget_drops_leaf_first() {
        let sst = behavior_json_sst().await;
        let predicate = Predicate::new(vec![
            col("ord_i").gt(lit(ScalarValue::Int64(Some(0)))),
            col("ord_u").gt(lit(ScalarValue::UInt64(Some(0)))),
            col("ord_f").gt(lit(ScalarValue::Float64(Some(-100.0)))),
            col("ord_s").gt_eq(lit(ScalarValue::Utf8(Some("a".to_string())))),
            col("ord_b").eq(lit(ScalarValue::Boolean(Some(true)))),
            col("ord_n").gt(lit(ScalarValue::Int64(Some(0)))),
            json_i64_eq("j", "i", 50),
        ]);
        let (context, selection, _) = build_reader_input_for(behavior_builder(
            &sst,
            Some(predicate),
            Some(behavior_read_columns(&sst)),
            PreFilterMode::All,
            false,
            Arc::default(),
            CacheStrategy::Disabled,
        ))
        .await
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
                .all(|filter| filter.json_binding().is_none())
        );
        let reader_builder = context.reader_builder();
        let prefilter_builder = reader_builder.prefilter_builder.as_ref().unwrap();
        let prefilter = prefilter_builder.build(2);
        let projection = prefilter_read_projection(&prefilter, sst.parquet_schema()).unwrap();
        let i_leaf = find_json_leaf_index(sst.parquet_schema(), &["j".into(), "i".into()]).unwrap();
        assert!(!projection.leaf_included(i_leaf));

        let mut reader = ParquetReader::new(context, selection).await.unwrap();
        let mut batches = Vec::new();
        while let Some(batch) = reader.next_record_batch().await.unwrap() {
            batches.push(batch);
        }
        assert_eq!(vec![4, 5], row_timestamps(&batches));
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

    fn remainder_read_columns(target: JsonNativeType) -> ReadColumns {
        ReadColumns::new(vec![0, 1]).with_json_target_types(BTreeMap::from([(0, target)]))
    }

    fn remainder_target(path: &[&str], leaf: JsonNativeType) -> JsonNativeType {
        path.iter().rev().fold(leaf, |child, segment| {
            JsonNativeType::Object(JsonObjectType::from([(segment.to_string(), child)]))
        })
    }

    fn remainder_leaf_indices(schema: &parquet::schema::types::SchemaDescriptor) -> (usize, usize) {
        let metadata = find_json_leaf_index(
            schema,
            &[
                "j".into(),
                datatypes::json::JSON2_REMAINDER_FIELD_NAME.into(),
                "metadata".into(),
            ],
        )
        .unwrap();
        let value = find_json_leaf_index(
            schema,
            &[
                "j".into(),
                datatypes::json::JSON2_REMAINDER_FIELD_NAME.into(),
                "value".into(),
            ],
        )
        .unwrap();
        (metadata, value)
    }

    fn has_binding(prefilter: &PrefilterContext, remainder: bool) -> bool {
        prefilter
            .simple_filters()
            .iter()
            .filter_map(|filter| filter.json_binding().map(JsonBinding::source))
            .any(|source| match source {
                JsonBindingSource::Remainder { .. } => remainder,
                JsonBindingSource::Expanded { .. } => !remainder,
            })
    }

    fn assert_remainder_bound(prefilter: &PrefilterContext) {
        assert!(has_binding(prefilter, true), "expected a remainder binding");
    }

    async fn run_remainder(
        sst: &WrittenJsonSst,
        predicate: Predicate,
        target: JsonNativeType,
    ) -> (Vec<usize>, Vec<i64>) {
        read_with_builder(behavior_builder(
            sst,
            Some(predicate),
            Some(remainder_read_columns(target)),
            PreFilterMode::All,
            false,
            Arc::default(),
            CacheStrategy::Disabled,
        ))
        .await
    }

    #[tokio::test]
    async fn test_json_remainder_prefilter_selects_sparse_rows_and_projections() {
        let sst = behavior_json_sst().await;
        let schema = sst.parquet_schema();
        let (metadata_leaf, value_leaf) = remainder_leaf_indices(schema);

        let predicate = || Predicate::new(vec![json_i64_eq("j", "cold", 5)]);
        let (groups, rows) = run_remainder(&sst, predicate(), JsonNativeType::Variant).await;
        assert_eq!(vec![0, 1, 2, 3], groups);
        assert_eq!(vec![0, 3, 5], rows);

        let (context, _, _) = build_reader_input_for(behavior_builder(
            &sst,
            Some(predicate()),
            Some(remainder_read_columns(JsonNativeType::Variant)),
            PreFilterMode::All,
            false,
            Arc::default(),
            CacheStrategy::Disabled,
        ))
        .await
        .unwrap();
        let prefilter = context
            .reader_builder()
            .prefilter_builder
            .as_ref()
            .unwrap()
            .build(0);
        assert_remainder_bound(&prefilter);
        assert_eq!(
            ProjectionMask::leaves(schema, vec![metadata_leaf, value_leaf]),
            prefilter_read_projection(&prefilter, schema).unwrap()
        );

        let narrow_cold = remainder_target(&["cold"], JsonNativeType::i64());
        let (groups, rows) = run_remainder(&sst, predicate(), narrow_cold.clone()).await;
        assert_eq!(vec![0, 1, 2, 3], groups);
        assert_eq!(vec![0, 3, 5], rows);
        let (_, batches) = read_batches_with_builder(behavior_builder(
            &sst,
            Some(predicate()),
            Some(remainder_read_columns(narrow_cold)),
            PreFilterMode::All,
            false,
            Arc::default(),
            CacheStrategy::Disabled,
        ))
        .await;
        let mut cold_values = Vec::new();
        for batch in &batches {
            let (idx, _) = batch.schema().column_with_name("j").unwrap();
            let structs = batch.column(idx).as_struct();
            cold_values.extend(
                structs
                    .column_by_name("cold")
                    .unwrap()
                    .as_primitive::<datatypes::arrow::datatypes::Int64Type>()
                    .iter(),
            );
        }
        assert_eq!(vec![Some(5), Some(5), Some(5)], cold_values);

        let (groups, rows) = run_remainder(
            &sst,
            Predicate::new(vec![json_i64_eq("j", "a.c", 5)]),
            JsonNativeType::Variant,
        )
        .await;
        assert_eq!(vec![0, 1, 2, 3], groups);
        assert_eq!(vec![1, 5, 7], rows);
        let narrow_nested = remainder_target(&["a", "c"], JsonNativeType::i64());
        let nested_predicate = || Predicate::new(vec![json_i64_eq("j", "a.c", 5)]);
        let (groups, rows) = run_remainder(&sst, nested_predicate(), narrow_nested).await;
        assert_eq!(vec![0, 1, 2, 3], groups);
        assert_eq!(vec![1, 5, 7], rows);
    }

    #[tokio::test]
    async fn test_json_remainder_prefilter_multiple_paths_types_or_and_null() {
        let sst = behavior_json_sst().await;
        let multi = Predicate::new(vec![
            json_i64_eq("j", "cold", 5),
            json_i64_eq("j", "a.c", 5),
        ]);
        let (groups, rows) = run_remainder(&sst, multi, JsonNativeType::Variant).await;
        assert_eq!(vec![0, 1, 2, 3], groups);
        assert_eq!(vec![5], rows);

        let typed = Predicate::new(vec![
            json_i64_eq("j", "cold", 5),
            json_str_eq("j", "cold", "5"),
        ]);
        let (groups, rows) = run_remainder(&sst, typed.clone(), JsonNativeType::Variant).await;
        assert_eq!(vec![0, 1, 2, 3], groups);
        assert_eq!(vec![0, 3, 5], rows);
        let (context, _, _) = build_reader_input_for(behavior_builder(
            &sst,
            Some(typed),
            Some(remainder_read_columns(JsonNativeType::Variant)),
            PreFilterMode::All,
            false,
            Arc::default(),
            CacheStrategy::Disabled,
        ))
        .await
        .unwrap();
        let reader_builder = context.reader_builder();
        let prefilter = reader_builder.prefilter_builder.as_ref().unwrap().build(0);
        let remainder_bindings = prefilter
            .simple_filters()
            .iter()
            .filter_map(|filter| filter.json_binding())
            .filter(|binding| matches!(binding.source(), JsonBindingSource::Remainder { .. }))
            .collect::<Vec<_>>();
        assert_eq!(2, remainder_bindings.len());
        let projection = prefilter_read_projection(&prefilter, sst.parquet_schema()).unwrap();
        let mut stream = reader_builder
            .build_with_projection(0, None, projection, None, None)
            .await
            .unwrap();
        let batch = stream.next().await.unwrap().unwrap();
        let mut outputs = remainder_bindings
            .iter()
            .map(|binding| {
                let array = binding.array_in_batch(&batch).unwrap();
                (
                    array.data_type().clone(),
                    ScalarValue::try_from_array(&array, 0).unwrap(),
                )
            })
            .collect::<Vec<_>>();
        outputs.sort_by(|(left, _), (right, _)| format!("{left}").cmp(&format!("{right}")));
        assert_eq!(
            outputs,
            vec![
                (DataType::Int64, ScalarValue::Int64(Some(5))),
                (
                    DataType::Utf8View,
                    ScalarValue::Utf8View(Some("5".to_string()))
                ),
            ]
        );

        let same_path_or = Predicate::new(vec![
            json_i64_eq("j", "cold", 5).or(json_i64_eq("j", "cold", 6)),
        ]);
        let (groups, rows) = run_remainder(&sst, same_path_or, JsonNativeType::Variant).await;
        assert_eq!(vec![0, 1, 2, 3], groups);
        assert_eq!(vec![0, 3, 5], rows);

        let cross_path_or = Predicate::new(vec![
            json_i64_eq("j", "cold", 5).or(json_i64_eq("j", "a.c", 5)),
        ]);
        let (_, rows) = run_remainder(&sst, cross_path_or, JsonNativeType::Variant).await;
        assert_eq!(vec![0, 1, 2, 3, 4, 5, 6, 7], rows);

        let null_predicate = Predicate::new(vec![
            json_get_typed("j", "cold", Some(ScalarValue::Int64(None))).is_null(),
        ]);
        let (groups, rows) = run_remainder(&sst, null_predicate, JsonNativeType::Variant).await;
        assert_eq!(vec![0, 1, 2, 3], groups);
        assert_eq!(vec![1, 2, 4, 6, 7], rows);
    }

    async fn root_null_remainder_sst() -> WrittenJsonSst {
        let settings = JsonSettings::try_new(vec![], Some(0)).unwrap();
        let root = StructArray::new(
            Fields::from(vec![Arc::new(Field::new("cold", DataType::Int64, true))]),
            vec![Arc::new(Int64Array::from(vec![Some(5), Some(5)])) as ArrayRef],
            Some(NullBuffer::from(vec![false, true])),
        );
        let (metadata, batch) = new_json2_record_batch_with_settings(settings, root).unwrap();
        write_json_sst(metadata, batch, 1, "json2_remainder_null").await
    }

    #[tokio::test]
    async fn test_json_remainder_prefilter_preserves_root_null() {
        let sst = root_null_remainder_sst().await;
        let (_, rows) = run_remainder(
            &sst,
            Predicate::new(vec![json_i64_eq("j", "cold", 5)]),
            JsonNativeType::Variant,
        )
        .await;
        assert_eq!(vec![2], rows);

        let narrow = remainder_target(&["cold"], JsonNativeType::i64());
        let (_, rows) = run_remainder(
            &sst,
            Predicate::new(vec![json_i64_eq("j", "cold", 5)]),
            narrow.clone(),
        )
        .await;
        assert_eq!(vec![2], rows);

        let (_, rows) = run_remainder(
            &sst,
            Predicate::new(vec![
                json_get_typed("j", "cold", Some(ScalarValue::Int64(None))).is_null(),
            ]),
            narrow,
        )
        .await;
        assert_eq!(vec![1], rows);
    }

    #[tokio::test]
    async fn test_json_remainder_prefilter_float32_intermediate_rounding() {
        let sst = behavior_json_sst().await;
        let input: f32 = "1.0000000596046448".parse().unwrap();
        let via_float64 = "1.0000000596046448".parse::<f64>().unwrap() as f32;
        assert_ne!(input, via_float64);
        let direct_predicate = || {
            Predicate::new(vec![
                json_get_typed("j", "f32", Some(ScalarValue::Float32(None)))
                    .eq(lit(ScalarValue::Float32(Some(input)))),
            ])
        };
        let (_, rows) = run_remainder(&sst, direct_predicate(), JsonNativeType::Variant).await;
        assert_eq!(vec![4], rows);

        let narrow = remainder_target(&["f32"], JsonNativeType::f64());
        let (_, rows) = run_remainder(&sst, direct_predicate(), narrow.clone()).await;
        assert!(rows.is_empty());
        let rounded_predicate = Predicate::new(vec![
            json_get_typed("j", "f32", Some(ScalarValue::Float32(None)))
                .eq(lit(ScalarValue::Float32(Some(via_float64)))),
        ]);
        let (_, rows) = run_remainder(&sst, rounded_predicate, narrow).await;
        assert_eq!(vec![4], rows);
    }

    #[tokio::test]
    async fn test_json_remainder_prefilter_combines_with_leaf_and_ordinary_filters() {
        let sst = behavior_json_sst().await;
        let schema = sst.parquet_schema();
        let predicate = || {
            Predicate::new(vec![
                json_i64_eq("j", "i", 60),
                json_i64_eq("j", "cold", 5),
                col("ord_i").gt_eq(lit(ScalarValue::Int64(Some(0)))),
            ])
        };
        let read_columns = ReadColumns::new(vec![0, 1, 9])
            .with_json_target_types(BTreeMap::from([(0, JsonNativeType::Variant)]));
        let cache = CacheStrategy::EnableAll(Arc::new(
            CacheManager::builder()
                .index_result_cache_size(4096)
                .build(),
        ));
        for pass in 0..2 {
            let (context, selection, metrics) = build_reader_input_for(behavior_builder(
                &sst,
                Some(predicate()),
                Some(read_columns.clone()),
                PreFilterMode::All,
                false,
                Arc::default(),
                cache.clone(),
            ))
            .await
            .unwrap();
            assert_eq!(
                vec![2],
                selection
                    .iter()
                    .map(|(group, _)| *group)
                    .collect::<Vec<_>>()
            );
            if pass == 0 {
                assert_eq!(1, metrics.filter_metrics.minmax_cache_miss, "pass {pass}");
                assert_eq!(0, metrics.filter_metrics.minmax_cache_hit, "pass {pass}");
            } else {
                assert_eq!(0, metrics.filter_metrics.minmax_cache_miss, "pass {pass}");
                assert_eq!(1, metrics.filter_metrics.minmax_cache_hit, "pass {pass}");
            }
            let prefilter = context
                .reader_builder()
                .prefilter_builder
                .as_ref()
                .unwrap()
                .build(2);
            assert!(has_binding(&prefilter, false));
            assert!(has_binding(&prefilter, true));
            if pass == 0 {
                let projection = prefilter_read_projection(&prefilter, schema).unwrap();
                let i_leaf = find_json_leaf_index(schema, &["j".into(), "i".into()]).unwrap();
                let (metadata_leaf, value_leaf) = remainder_leaf_indices(schema);
                assert!(projection.leaf_included(i_leaf));
                assert!(projection.leaf_included(metadata_leaf));
                assert!(projection.leaf_included(value_leaf));
            }
        }
        let (groups, rows) = read_with_builder(behavior_builder(
            &sst,
            Some(predicate()),
            Some(read_columns),
            PreFilterMode::All,
            false,
            Arc::default(),
            CacheStrategy::Disabled,
        ))
        .await;
        assert_eq!(vec![2], groups);
        assert_eq!(vec![5], rows);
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

    #[derive(Clone, Copy)]
    enum Json2PathStatsMode {
        Valid,
        Missing,
        Bad,
    }

    async fn write_json2_stats_file(
        store: &ObjectStore,
        handle: &FileHandle,
        values: &[&str],
        row_group_rows: usize,
        stats_mode: Json2PathStatsMode,
    ) -> std::result::Result<RegionMetadataRef, Box<dyn std::error::Error>> {
        let (metadata, batch) = json2_flat_batch(values)?;
        let path_stats = match stats_mode {
            Json2PathStatsMode::Valid => {
                let mut builder = PathStatsBuilder::new(row_group_rows);
                builder.update(&batch);
                builder.finish()
            }
            Json2PathStatsMode::Missing => None,
            Json2PathStatsMode::Bad => Some(KeyValue::new(
                JSON2_REMAINDER_PATHS_KEY.to_string(),
                "00000000{}".to_string(),
            )),
        };
        let mut key_values = vec![KeyValue::new(
            PARQUET_METADATA_KEY.to_string(),
            metadata.to_json()?,
        )];
        if let Some(path_stats) = path_stats {
            key_values.push(path_stats);
        }
        let props = WriterProperties::builder()
            .set_max_row_group_row_count(Some(row_group_rows))
            .set_key_value_metadata(Some(key_values))
            .build();
        let mut writer = ArrowWriter::try_new(Vec::new(), batch.schema(), Some(props))?;
        writer.write(&batch)?;
        let bytes = writer.into_inner()?;
        let path = handle.file_path("json2", PathType::Bare);
        store.write(&path, bytes).await?;
        Ok(metadata)
    }

    #[tokio::test]
    async fn test_json2_remainder_directory_learns_other_paths_when_target_materialized()
    -> std::result::Result<(), Box<dyn std::error::Error>> {
        let store = ObjectStore::new(Memory::default())?;
        let handle = sst_file_handle(1, 2);
        let metadata = write_json2_stats_file(
            &store,
            &handle,
            &[
                r#"{"a": {"x": 1}, "b": {"c": 7}, "net": {"present": 7}, "events": [{"other": 1}, {"name": 7}]}"#,
                r#"{"a": {"x": 2}, "events": [{"other": 1}]}"#,
                r#"{"events": []}"#,
                r#"{"events": {"name": 7}}"#,
            ],
            1,
            Json2PathStatsMode::Valid,
        )
        .await?;
        let directory = Arc::new(JsonPathDirectory::for_test([(
            handle.file_id(),
            handle.level(),
        )]));
        let predicate = Predicate::new(vec![binary_expr(
            json_get_expr(col("j"), "net.present"),
            Operator::Eq,
            lit(7_i64),
        )]);
        let mut metrics = ReaderMetrics::default();
        let selection = ParquetReaderBuilder::new("json2".into(), PathType::Bare, handle, store)
            .predicate(Some(predicate))
            .expected_metadata(Some(metadata.clone()))
            .json_path_directory(Some(directory.clone()))
            .build_reader_input(&mut metrics)
            .await?
            .expect("materialized target keeps row groups")
            .1;
        assert_eq!(4, selection.row_group_count());

        let column = metadata.column_by_name("j").unwrap();
        assert_eq!(1, directory.covered_count_for_test(column));
        let candidate = |path: &[&str]| {
            let path = path
                .iter()
                .map(|key| JsonPathSegment::Key((*key).to_string()))
                .collect::<Vec<_>>();
            directory
                .candidate_ordinals(&metadata, &[("j".to_string(), path)])
                .unwrap()
        };
        assert!(candidate(&["b", "c"]).contains(0));
        assert!(candidate(&["missing"]).is_empty());
        assert!(candidate(&["net", "absent"]).is_empty());
        assert!(candidate(&["net", "present"]).contains(0));
        Ok(())
    }

    #[tokio::test]
    async fn test_json2_remainder_directory_keeps_unknown_missing_or_bad_stats()
    -> std::result::Result<(), Box<dyn std::error::Error>> {
        let store = ObjectStore::new(Memory::default())?;
        let handles = [
            sst_file_handle(1, 2),
            sst_file_handle(1, 2),
            sst_file_handle(1, 2),
        ];
        let modes = [
            Json2PathStatsMode::Valid,
            Json2PathStatsMode::Missing,
            Json2PathStatsMode::Bad,
        ];
        let mut metadata = None;
        for (handle, mode) in handles.iter().zip(modes) {
            let written =
                write_json2_stats_file(&store, handle, &[r#"{"a": {"x": 1}}"#], 1, mode).await?;
            metadata = Some(written);
        }
        let metadata = metadata.unwrap();
        let slots = handles
            .iter()
            .map(|handle| (handle.file_id(), handle.level()))
            .collect::<Vec<_>>();
        let directory = Arc::new(JsonPathDirectory::for_test(slots));
        let predicate = Predicate::new(vec![binary_expr(
            json_get_expr(col("j"), "a.x"),
            Operator::Eq,
            lit(1_i64),
        )]);
        for handle in &handles {
            let mut metrics = ReaderMetrics::default();
            ParquetReaderBuilder::new(
                "json2".into(),
                PathType::Bare,
                handle.clone(),
                store.clone(),
            )
            .predicate(Some(predicate.clone()))
            .expected_metadata(Some(metadata.clone()))
            .json_path_directory(Some(directory.clone()))
            .build_reader_input(&mut metrics)
            .await?;
        }
        let column = metadata.column_by_name("j").unwrap();
        assert_eq!(1, directory.covered_count_for_test(column));
        let missing = directory
            .candidate_ordinals(
                &metadata,
                &[(
                    "j".to_string(),
                    vec![JsonPathSegment::Key("missing".to_string())],
                )],
            )
            .unwrap();
        assert_eq!(RoaringBitmap::from_iter([1, 2]), missing);
        Ok(())
    }

    #[tokio::test]
    async fn test_json2_remainder_same_name_other_column_id_keeps_files_and_groups()
    -> std::result::Result<(), Box<dyn std::error::Error>> {
        let store = ObjectStore::new(Memory::default())?;
        let handle = sst_file_handle(1, 2);
        let metadata = write_json2_stats_file(
            &store,
            &handle,
            &[r#"{"a": {"x": 1}}"#],
            1,
            Json2PathStatsMode::Valid,
        )
        .await?;
        let mut builder = RegionMetadataBuilder::new(metadata.region_id);
        builder
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new(
                    "j".to_string(),
                    ConcreteDataType::json2(JsonNativeType::object()),
                    true,
                ),
                semantic_type: SemanticType::Field,
                column_id: 5,
            })
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new(
                    "ts".to_string(),
                    ConcreteDataType::timestamp_millisecond_datatype(),
                    false,
                ),
                semantic_type: SemanticType::Timestamp,
                column_id: 1,
            });
        let expected_metadata = Arc::new(builder.build().unwrap());
        let directory = Arc::new(JsonPathDirectory::for_test([(
            handle.file_id(),
            handle.level(),
        )]));
        let predicate = Predicate::new(vec![binary_expr(
            json_get_expr(col("j"), "missing"),
            Operator::Eq,
            lit(1_i64),
        )]);
        let mut metrics = ReaderMetrics::default();
        ParquetReaderBuilder::new("json2".into(), PathType::Bare, handle, store)
            .predicate(Some(predicate))
            .projection(Some(ReadColumns::new([0, 1])))
            .expected_metadata(Some(expected_metadata.clone()))
            .json_path_directory(Some(directory.clone()))
            .build_reader_input(&mut metrics)
            .await?
            .expect("same-name other-ID column must not prune the file");
        assert_eq!(
            RoaringBitmap::from_iter([0]),
            directory
                .candidate_ordinals(
                    &expected_metadata,
                    &[(
                        "j".to_string(),
                        vec![JsonPathSegment::Key("missing".to_string())],
                    )],
                )
                .unwrap()
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_json2_remainder_directory_over_retains_cross_path_file_and_rg_prunes()
    -> std::result::Result<(), Box<dyn std::error::Error>> {
        let store = ObjectStore::new(Memory::default())?;
        let handle = sst_file_handle(1, 2);
        let metadata = write_json2_stats_file(
            &store,
            &handle,
            &[r#"{"b": {"c": 1}}"#, r#"{"d": {"e": 1}}"#],
            1,
            Json2PathStatsMode::Valid,
        )
        .await?;
        let directory = Arc::new(JsonPathDirectory::for_test([(
            handle.file_id(),
            handle.level(),
        )]));
        let predicate = Predicate::new(vec![
            binary_expr(json_get_expr(col("j"), "b.c"), Operator::Eq, lit(1_i64)),
            binary_expr(json_get_expr(col("j"), "d.e"), Operator::Eq, lit(1_i64)),
        ]);
        let mut metrics = ReaderMetrics::default();
        let result = ParquetReaderBuilder::new("json2".into(), PathType::Bare, handle, store)
            .predicate(Some(predicate))
            .expected_metadata(Some(metadata.clone()))
            .json_path_directory(Some(directory.clone()))
            .build_reader_input(&mut metrics)
            .await?;
        assert!(result.is_none());
        let column = metadata.column_by_name("j").unwrap();
        assert_eq!(1, directory.covered_count_for_test(column));
        assert_eq!(
            RoaringBitmap::from_iter([0]),
            directory
                .candidate_ordinals(
                    &metadata,
                    &[
                        (
                            "j".to_string(),
                            vec![
                                JsonPathSegment::Key("b".to_string()),
                                JsonPathSegment::Key("c".to_string()),
                            ],
                        ),
                        (
                            "j".to_string(),
                            vec![
                                JsonPathSegment::Key("d".to_string()),
                                JsonPathSegment::Key("e".to_string()),
                            ],
                        ),
                    ],
                )
                .unwrap()
        );
        Ok(())
    }
}
