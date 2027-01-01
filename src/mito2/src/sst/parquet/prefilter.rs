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

//! Prefilter framework for parquet reader.
//!
//! Prefilter optimization reduces I/O by reading only a subset of columns first
//! (the prefilter phase), applying filters to compute a refined row selection,
//! then reading the remaining columns with the refined selection.

use std::collections::HashSet;
use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};
use std::ops::{BitAnd, Range};
use std::sync::{Arc, OnceLock};

use api::v1::SemanticType;
use common_recordbatch::filter::SimpleFilterEvaluator;
use common_telemetry::debug;
use datafusion::physical_expr::utils::collect_columns;
use datafusion::physical_plan::PhysicalExpr;
use datafusion_common::ScalarValue;
use datafusion_expr::Expr;
use datatypes::arrow::array::{Array, ArrayRef, BinaryArray, BooleanArray, BooleanBufferBuilder};
use datatypes::arrow::buffer::BooleanBuffer;
use datatypes::arrow::datatypes::SchemaRef;
use datatypes::arrow::record_batch::RecordBatch;
use datatypes::prelude::ConcreteDataType;
use datatypes::value::Value;
use futures::StreamExt;
use mito_codec::row_converter::{PrimaryKeyCodec, PrimaryKeyFilter};
use parquet::arrow::ProjectionMask;
use parquet::arrow::arrow_reader::{RowSelection, RowSelector};
use parquet::file::metadata::ParquetMetaData;
use parquet::schema::types::SchemaDescriptor;
use smallvec::{SmallVec, smallvec};
use snafu::{OptionExt, ResultExt};
use store_api::metadata::{RegionMetadata, RegionMetadataRef};
use store_api::storage::consts::PRIMARY_KEY_COLUMN_NAME;
use table::predicate::Predicate;

use crate::cache::PrefilterKey;
use crate::error::{
    ComputeArrowSnafu, DecodeSnafu, EvalPartitionFilterSnafu, NewRecordBatchSnafu,
    RecordBatchSnafu, Result, UnexpectedSnafu,
};
use crate::sst::parquet::file_range::PreFilterMode;
use crate::sst::parquet::flat_format::FlatReadFormat;
use crate::sst::parquet::format::{FIXED_POS_COLUMN_NUM, PrimaryKeyArray, StatValues};
use crate::sst::parquet::json_leaf::{JsonFilterBinding, JsonLeafBindings};
use crate::sst::parquet::push_decoder::{FirstFetch, PrefilterChunk};
use crate::sst::parquet::reader::{
    DynamicFilterSnapshot, MaybeFilter, PhysicalFilterContext, RowGroupBuildContext,
    RowGroupReaderBuilder, SimpleFilterContext, expr_has_timestamp_timezone_literal,
};

pub(crate) fn matching_row_ranges_by_primary_key(
    input: &RecordBatch,
    pk_column_index: usize,
    pk_filter: &mut dyn PrimaryKeyFilter,
) -> Result<Vec<Range<usize>>> {
    let pk_column = input.column(pk_column_index);
    if let Some(pk_dict_array) = pk_column.as_any().downcast_ref::<PrimaryKeyArray>() {
        matching_row_ranges_from_dict(pk_dict_array, input.num_rows(), pk_filter)
    } else if let Some(pk_binary_array) = pk_column.as_any().downcast_ref::<BinaryArray>() {
        matching_row_ranges_from_binary(pk_binary_array, input.num_rows(), pk_filter)
    } else {
        UnexpectedSnafu {
            reason: format!(
                "Primary key column is neither a dictionary nor a binary array, got {:?}",
                pk_column.data_type()
            ),
        }
        .fail()
    }
}

/// If `pk_filter` matches `pk`, records the row range `start..end`, coalescing
/// it with the previous range when adjacent.
fn push_matched_range(
    matched_row_ranges: &mut Vec<Range<usize>>,
    pk_filter: &mut dyn PrimaryKeyFilter,
    pk: &[u8],
    start: usize,
    end: usize,
) -> Result<()> {
    if pk_filter.matches(pk).context(DecodeSnafu)? {
        if let Some(last) = matched_row_ranges.last_mut()
            && last.end == start
        {
            last.end = end;
        } else {
            matched_row_ranges.push(start..end);
        }
    }
    Ok(())
}

/// Computes matched row ranges from a dictionary-encoded `__primary_key` column.
fn matching_row_ranges_from_dict(
    pk_dict_array: &PrimaryKeyArray,
    num_rows: usize,
    pk_filter: &mut dyn PrimaryKeyFilter,
) -> Result<Vec<Range<usize>>> {
    let pk_values = pk_dict_array
        .values()
        .as_any()
        .downcast_ref::<BinaryArray>()
        .context(UnexpectedSnafu {
            reason: "Primary key values are not binary array",
        })?;
    let keys = pk_dict_array.keys();
    let key_values = keys.values();

    if key_values.is_empty() {
        return Ok(std::iter::once(0..num_rows).collect());
    }

    let mut matched_row_ranges: Vec<Range<usize>> = Vec::new();
    let mut start = 0;
    while start < key_values.len() {
        let key = key_values[start];
        let mut end = start + 1;
        while end < key_values.len() && key_values[end] == key {
            end += 1;
        }

        push_matched_range(
            &mut matched_row_ranges,
            pk_filter,
            pk_values.value(key as usize),
            start,
            end,
        )?;

        start = end;
    }

    Ok(matched_row_ranges)
}

/// Computes matched row ranges from a plain binary `__primary_key` column.
///
/// The writer falls back to plain binary encoding when the `__primary_key`
/// chunk exceeds the dictionary page size limit (see `should_read_pk_as_binary`
/// in the parquet reader), so the prefilter pass must handle this form too.
fn matching_row_ranges_from_binary(
    pk_array: &BinaryArray,
    num_rows: usize,
    pk_filter: &mut dyn PrimaryKeyFilter,
) -> Result<Vec<Range<usize>>> {
    if pk_array.is_empty() {
        return Ok(std::iter::once(0..num_rows).collect());
    }

    let mut matched_row_ranges: Vec<Range<usize>> = Vec::new();
    let mut start = 0;
    while start < pk_array.len() {
        let value = pk_array.value(start);
        let mut end = start + 1;
        while end < pk_array.len() && pk_array.value(end) == value {
            end += 1;
        }

        push_matched_range(&mut matched_row_ranges, pk_filter, value, start, end)?;

        start = end;
    }

    Ok(matched_row_ranges)
}

/// Filters a flat-format record batch by primary key, returning only rows whose
/// primary key matches the filter. Returns `None` if all rows are filtered out.
pub(crate) fn prefilter_flat_batch_by_primary_key(
    input: RecordBatch,
    pk_column_index: usize,
    pk_filter: &mut dyn PrimaryKeyFilter,
) -> Result<Option<RecordBatch>> {
    if input.num_rows() == 0 {
        return Ok(Some(input));
    }

    let matched_row_ranges =
        matching_row_ranges_by_primary_key(&input, pk_column_index, pk_filter)?;
    if matched_row_ranges.is_empty() {
        return Ok(None);
    }

    if matched_row_ranges.len() == 1
        && matched_row_ranges[0].start == 0
        && matched_row_ranges[0].end == input.num_rows()
    {
        return Ok(Some(input));
    }

    if matched_row_ranges.len() == 1 {
        let span = &matched_row_ranges[0];
        return Ok(Some(input.slice(span.start, span.end - span.start)));
    }

    let mut builder = BooleanBufferBuilder::new(input.num_rows());
    builder.append_n(input.num_rows(), false);
    for span in matched_row_ranges {
        for i in span {
            builder.set_bit(i, true);
        }
    }

    let filtered = datatypes::arrow::compute::filter_record_batch(
        &input,
        &BooleanArray::new(builder.finish(), None),
    )
    .context(ComputeArrowSnafu)?;
    if filtered.num_rows() == 0 {
        Ok(None)
    } else {
        Ok(Some(filtered))
    }
}

pub(crate) struct CachedPrimaryKeyFilter {
    inner: Box<dyn PrimaryKeyFilter>,
    last_primary_key: Vec<u8>,
    last_match: Option<bool>,
}

impl CachedPrimaryKeyFilter {
    pub(crate) fn new(inner: Box<dyn PrimaryKeyFilter>) -> Self {
        Self {
            inner,
            last_primary_key: Vec::new(),
            last_match: None,
        }
    }
}

impl PrimaryKeyFilter for CachedPrimaryKeyFilter {
    fn matches(&mut self, pk: &[u8]) -> mito_codec::error::Result<bool> {
        if let Some(last_match) = self.last_match
            && self.last_primary_key == pk
        {
            return Ok(last_match);
        }

        let matched = self.inner.matches(pk)?;
        self.last_primary_key.clear();
        self.last_primary_key.extend_from_slice(pk);
        self.last_match = Some(matched);
        Ok(matched)
    }
}

/// How the bulk-memtable read should apply each predicate.
///
/// Unlike the parquet reader, the bulk path has no prefilter pass; predicates
/// either run row-wise inside the iterator or are pushed down to encoded-PK
/// matching when the batch still carries the primary-key column.
pub(crate) struct BulkFilterPlan {
    /// Simple filters the iterator still has to evaluate row-wise on each batch.
    pub(crate) remaining_simple_filters: Vec<SimpleFilterContext>,
    /// Tag predicates lowered to encoded-PK filters. `None` when the batch
    /// already exposes raw tag columns or there are no tag predicates.
    pub(crate) pk_filters: Option<Arc<Vec<SimpleFilterEvaluator>>>,
}

/// How the parquet reader should apply each predicate.
///
/// The reader runs in two phases. Predicates routed into `prefilter_builder`
/// execute on a reduced column set first to compute a refined row selection;
/// `remaining_simple_filters` execute alongside the full projection on the
/// normal read path. The contract for what is precise vs best-effort is
/// documented on [`build_reader_filter_plan`].
pub(crate) struct ReaderFilterPlan {
    /// Simple filters that must run on the normal read path: predicates with
    /// `Matched` / `Pruned` outcomes (which carry expected-metadata
    /// compatibility decisions later phases rely on), and predicates whose
    /// column cannot be read directly during the prefilter pass.
    pub(crate) remaining_simple_filters: Vec<SimpleFilterContext>,
    /// Pre-built state for the prefilter pass, or `None` when prefiltering is
    /// not worthwhile (no prefilter columns selected, or the prefilter
    /// projection would cover nearly the full read).
    pub(crate) prefilter_builder: Option<PrefilterContextBuilder>,
}

pub(crate) fn build_bulk_filter_plan(
    read_format: &FlatReadFormat,
    predicate: Option<&Predicate>,
) -> BulkFilterPlan {
    let metadata = read_format.metadata();
    // Filters not recognized by SimpleFilterContext stay out of this fast path.
    let simple_filters: Vec<SimpleFilterContext> = predicate
        .into_iter()
        .flat_map(|predicate| {
            predicate
                .exprs()
                .iter()
                .filter_map(|expr| SimpleFilterContext::new_opt(metadata, None, expr))
        })
        .collect();

    // PK prefilter only works when flat batches still carry the encoded PK
    // column. If tags have already been expanded to raw columns, the iterator
    // can apply those filters directly and there is nothing to extract here.
    if read_format.batch_has_raw_pk_columns() || metadata.primary_key.is_empty() {
        return BulkFilterPlan {
            remaining_simple_filters: simple_filters,
            pk_filters: None,
        };
    }

    let mut remaining_simple_filters = Vec::new();
    let mut pk_filters = Vec::new();

    for filter_ctx in simple_filters {
        // Split tag predicates that can be evaluated against the encoded PK
        // from filters that still need normal row-wise evaluation later.
        let pk_filter = filter_ctx.filter().as_filter().and_then(|filter| {
            (filter_ctx.semantic_type() == SemanticType::Tag).then(|| filter.clone())
        });

        if let Some(pk_filter) = pk_filter {
            pk_filters.push(pk_filter);
        } else {
            remaining_simple_filters.push(filter_ctx);
        }
    }

    BulkFilterPlan {
        remaining_simple_filters,
        pk_filters: (!pk_filters.is_empty()).then_some(Arc::new(pk_filters)),
    }
}

/// Splits a query [`Predicate`] into a [`ReaderFilterPlan`]: predicates that can run
/// during the prefilter pass (on a reduced projection, to compute a refined row
/// selection) versus predicates that must run on the normal read path (alongside the
/// full projection).
///
/// The prefilter pass is *best-effort pruning*: a physical-filter predicate is silently
/// dropped when [`PhysicalFilterContext::new_opt_with_bindings`] returns `None` (column not in the
/// projected arrow schema). This is safe because the DataFusion `FilterExec` above the
/// reader always re-applies the original predicate, so the prefilter pass is purely a
/// pruning hint.
///
/// With predicate prefiltering enabled, tag and timestamp predicates that lower to
/// [`SimpleFilterEvaluator`] are an exception — the engine enforces them precisely in
/// the prefilter pass. A caller can postpone simple timestamp filters to the normal
/// precise-filter path when the scan time range covers the SST. When predicate
/// prefiltering is disabled, all simple filters remain on the normal path instead.
///
/// Producer-owned dynamic filters, such as the membership filter a single-key `HashJoin`
/// publishes, are admitted the same best-effort way, from their published physical
/// expression instead of a logical [`Expr`]: see [`PhysicalFilterContext::new_dynamic`].
/// Their masks are never cached, because the producer may republish the expression
/// between row groups.
///
/// When a file-local JSON2 binding rewrote a predicate subtree to an internal column, its
/// filter is admitted so the pass reads only the columns of that path -- its materialized
/// leaf, or the variant pair of the root remainder -- instead of the whole JSON2 root.
/// A read that rewrites its JSON2 columns, or a compaction that must keep every row it reads,
/// produces no bindings and keeps its other prefilters.
#[allow(clippy::too_many_arguments)]
pub(crate) fn build_reader_filter_plan(
    predicate: Option<&Predicate>,
    expected_metadata: Option<&RegionMetadata>,
    pre_filter_mode: PreFilterMode,
    enable_predicate_prefilter: bool,
    postpone_time_index_filter: bool,
    cache_prefilter_results: bool,
    read_format: &FlatReadFormat,
    codec: &Arc<dyn PrimaryKeyCodec>,
    parquet_metadata: &ParquetMetaData,
    bindings: Option<&JsonLeafBindings>,
) -> ReaderFilterPlan {
    let Some(predicate) = predicate else {
        return ReaderFilterPlan {
            remaining_simple_filters: Vec::new(),
            prefilter_builder: None,
        };
    };

    let metadata = read_format.metadata();
    let mut prefilter_simple_filters = Vec::new();
    let mut remaining_simple_filters = Vec::new();
    let mut prefilter_physical_filters = Vec::new();
    let mut primary_key_filters = Vec::new();
    let mut pk_filter_contexts = Vec::new();
    let mut pk_cache_exprs: Option<SmallVec<[Arc<Expr>; 1]>> =
        cache_prefilter_results.then(SmallVec::new);

    // `SkipFields` keeps field predicates in the normal read path to avoid a
    // second read of projected field columns, while tags/timestamp can still
    // participate in prefiltering.
    let field_prefilter_enabled = pre_filter_mode == PreFilterMode::All;
    // When true, tag columns are encoded in the primary key column and are NOT
    // stored as separate parquet columns. Tag predicates must go through PK
    // decoding rather than direct column reads.
    let need_pk_prefilter = !read_format.batch_has_raw_pk_columns();

    // Whether a column can be read directly from parquet for prefiltering,
    // based on its semantic type and the current mode/format.
    let can_direct_prefilter = |semantic_type: SemanticType| -> bool {
        match semantic_type {
            SemanticType::Tag => !need_pk_prefilter,
            SemanticType::Field => field_prefilter_enabled,
            SemanticType::Timestamp => true,
        }
    };

    for expr in predicate.exprs() {
        // Prefer cheap simple filters first. They also preserve `Matched` /
        // `Pruned` states for columns that only exist in expected metadata.
        if let Some(mut filter_ctx) =
            SimpleFilterContext::new_opt_with_bindings(metadata, expected_metadata, expr, bindings)
        {
            let is_bound = filter_ctx.leaf_binding().is_some();
            if !enable_predicate_prefilter {
                if !is_bound {
                    remaining_simple_filters.push(filter_ctx);
                }
                continue;
            }

            // `Matched` and `Pruned` come from expected-metadata compatibility
            // and must stay in the main filter list so later phases keep that
            // outcome.
            let Some(filter) = filter_ctx.filter().as_filter() else {
                if !is_bound {
                    remaining_simple_filters.push(filter_ctx);
                }
                continue;
            };

            if postpone_time_index_filter && filter_ctx.semantic_type() == SemanticType::Timestamp {
                remaining_simple_filters.push(filter_ctx);
                continue;
            }

            // If the column is stored as a separate parquet column and is already projected in the main read,
            // we can evaluate the simple filter directly during prefilter.
            let direct_prefilter = can_direct_prefilter(filter_ctx.semantic_type());
            if direct_prefilter {
                if !is_bound {
                    assert!(
                        read_format
                            .arrow_schema()
                            .column_with_name(filter.column_name())
                            .is_some(),
                        "Column '{}' is not present in the arrow schema {:?}",
                        filter.column_name(),
                        read_format.arrow_schema(),
                    );
                }
                if cache_prefilter_results && !is_bound && cacheable_prefilter_expr(expr) {
                    filter_ctx.set_cache_expr(expr);
                }
                prefilter_simple_filters.push(filter_ctx);
                continue;
            }

            // Otherwise try to filter through encoded-PK matching.
            if need_pk_prefilter && filter_ctx.semantic_type() == SemanticType::Tag {
                primary_key_filters.push(filter.clone());
                if let Some(exprs) = &mut pk_cache_exprs {
                    if cacheable_prefilter_expr(expr) {
                        exprs.push(Arc::new(expr.clone()));
                    } else {
                        pk_cache_exprs = None;
                    }
                }
                pk_filter_contexts.push(filter_ctx);
            } else {
                remaining_simple_filters.push(filter_ctx);
            }
            continue;
        }

        if !enable_predicate_prefilter {
            continue;
        }

        // Best-effort physical-filter prefilter (see fn-level doc): `new_opt_with_bindings`
        // returning `None` means the column is not in the projected arrow
        // schema, and dropping the predicate is safe because the upper
        // `FilterExec` re-applies it.
        let physical_filter = PhysicalFilterContext::new_opt_with_bindings(
            metadata,
            expected_metadata,
            read_format,
            expr,
            bindings,
        );
        if let Some(mut filter) = physical_filter
            && can_direct_prefilter(filter.semantic_type())
        {
            if cache_prefilter_results
                && filter.leaf_binding().is_none()
                && filter.is_immutable()
                && cacheable_prefilter_expr(expr)
            {
                filter.set_cache_expr(expr);
            }
            prefilter_physical_filters.push(filter);
        }
    }

    if !enable_predicate_prefilter {
        return ReaderFilterPlan {
            remaining_simple_filters,
            prefilter_builder: None,
        };
    }

    // Producer-owned dynamic filters are physical expressions the producer republishes
    // while the scan runs. Evaluate their current snapshot as a prefilter pass so the row
    // selection shrinks before the full projection is read. A dynamic filter never
    // replaces the live filter above the scan, and its mask is never cached.
    let dyn_filters = predicate.dyn_filters();
    for handle in dyn_filters.iter() {
        if let Some(filter) =
            PhysicalFilterContext::new_dynamic(metadata, expected_metadata, read_format, handle)
            && can_direct_prefilter(filter.semantic_type())
        {
            prefilter_physical_filters.push(filter);
        }
    }

    let pk_cache_exprs = pk_cache_exprs
        .filter(|exprs| !exprs.is_empty())
        .map(|mut exprs| {
            // A hash tie may miss after reordering; equality still compares the full expressions.
            exprs.sort_by_key(|expr| {
                let mut hasher = DefaultHasher::new();
                expr.hash(&mut hasher);
                hasher.finish()
            });
            exprs
        });
    let pk_filter_exprs =
        (!primary_key_filters.is_empty()).then_some(Arc::new(primary_key_filters));
    let schema_version = expected_metadata
        .map(|metadata| metadata.schema_version)
        .unwrap_or_else(|| read_format.metadata().schema_version);
    let prefilter_builder = PrefilterContextBuilder::new(
        read_format,
        codec,
        pk_filter_exprs,
        pk_cache_exprs,
        prefilter_simple_filters.clone(),
        prefilter_physical_filters,
        schema_version,
        parquet_metadata,
    );

    if prefilter_builder.is_some() {
        ReaderFilterPlan {
            remaining_simple_filters,
            prefilter_builder,
        }
    } else {
        // If prefilter setup is not worthwhile, keep the original simple
        // filters on the normal path so behavior is unchanged. A bound leaf
        // column only exists in the prefilter batch, never in the main read.
        remaining_simple_filters.extend(
            prefilter_simple_filters
                .into_iter()
                .filter(|filter_ctx| filter_ctx.leaf_binding().is_none()),
        );
        remaining_simple_filters.extend(pk_filter_contexts);
        ReaderFilterPlan {
            remaining_simple_filters,
            prefilter_builder: None,
        }
    }
}

fn cacheable_prefilter_expr(expr: &Expr) -> bool {
    !expr_has_timestamp_timezone_literal(expr)
}

/// Context for prefiltering a row group.
pub(crate) struct PrefilterContext {
    pub(super) chunk: Option<Arc<OnceLock<PrefilterChunk>>>,
    /// Optional PK filter for legacy primary-key-format parquet.
    pk_filter: Option<Box<dyn PrimaryKeyFilter>>,
    /// Simple filters that can be evaluated directly from the prefilter batch.
    filters: Vec<SimpleFilterContext>,
    /// Physical filters that can be evaluated directly from the prefilter batch.
    /// Physical expressions are only applied in the prefilter phase.
    physical_filters: Vec<PhysicalFilterContext>,
    /// Producer-owned dynamic filter snapshots, aligned with `physical_filters`.
    ///
    /// Captured when this row group's prefilter starts and evaluated for the whole pass.
    /// `None` for static filters and for dynamic filters this pass cannot use, which
    /// keeps every row instead.
    dynamic_snapshots: Vec<Option<DynamicFilterSnapshot>>,
    /// Region schema version used in per-filter cache keys.
    schema_version: u64,
    /// Sorted expressions for the encoded-PK filter group.
    pk_cache_exprs: Option<SmallVec<[Arc<Expr>; 1]>>,
    /// Arrow schema used to build narrowed prefilter projections.
    arrow_schema: SchemaRef,
    /// Simple filters already proven SQL-true by this row group's statistics.
    proven_simple_filters: Vec<bool>,
}

impl PrefilterContext {
    /// Returns true when the dynamic filter at `physical_filters[idx]` contributes no mask
    /// for this row group: no snapshot was captured, or the snapshot references no column.
    ///
    /// A producer that has not published yet still holds its `true` placeholder, and
    /// reading the column for this row group would only cost I/O. A constant that rejects
    /// every row is left to the row-group statistics pruning, which skips the whole row
    /// group before any read.
    fn dynamic_filter_is_noop(&self, idx: usize) -> bool {
        let Some(filter) = self.physical_filters.get(idx) else {
            return false;
        };
        if !filter.is_dynamic() {
            return false;
        }
        match self.dynamic_snapshots.get(idx) {
            Some(Some(snapshot)) => collect_columns(&snapshot.expr).is_empty(),
            _ => true,
        }
    }

    /// Returns true when the producer has not republished the dynamic filter at
    /// `physical_filters[idx]` since this pass captured its snapshot.
    fn dynamic_snapshot_is_current(&self, idx: usize) -> bool {
        let (Some(filter), Some(Some(snapshot))) = (
            self.physical_filters.get(idx),
            self.dynamic_snapshots.get(idx),
        ) else {
            return false;
        };

        filter.dynamic_snapshot_is_current(snapshot)
    }
}

/// Pre-built state for constructing [PrefilterContext] per row group.
///
/// Fields invariant across row groups (projection mask, codec, metadata, filters)
/// are computed once. A fresh [PrefilterContext] with its own mutable PK filter
/// is created via [PrefilterContextBuilder::build()] for each row group.
pub(crate) struct PrefilterContextBuilder {
    pk_filters: Option<Arc<Vec<SimpleFilterEvaluator>>>,
    pk_cache_exprs: Option<SmallVec<[Arc<Expr>; 1]>>,
    filters: Vec<SimpleFilterContext>,
    physical_filters: Vec<PhysicalFilterContext>,
    codec: Arc<dyn PrimaryKeyCodec>,
    metadata: RegionMetadataRef,
    schema_version: u64,
    arrow_schema: SchemaRef,
    /// Per-row-group simple filters already proven SQL-true by column statistics.
    proven_simple_filters: Vec<Vec<bool>>,
}

impl PrefilterContextBuilder {
    /// Creates a builder if prefiltering is applicable.
    ///
    /// Returns `None` if:
    /// - The read format doesn't use flat layout
    /// - No prefilter columns are selected
    /// - Prefilter would read the full projection without any PK filter
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        read_format: &FlatReadFormat,
        codec: &Arc<dyn PrimaryKeyCodec>,
        primary_key_filters: Option<Arc<Vec<SimpleFilterEvaluator>>>,
        primary_key_cache_exprs: Option<SmallVec<[Arc<Expr>; 1]>>,
        mut filters: Vec<SimpleFilterContext>,
        mut physical_filters: Vec<PhysicalFilterContext>,
        schema_version: u64,
        parquet_metadata: &ParquetMetaData,
    ) -> Option<Self> {
        let metadata = read_format.metadata();
        let use_raw_tag_columns = read_format.batch_has_raw_pk_columns();
        let pk_filters = (!use_raw_tag_columns)
            .then_some(primary_key_filters)
            .flatten()
            .filter(|filters| !filters.is_empty());
        let pk_cache_exprs = pk_filters
            .is_some()
            .then_some(primary_key_cache_exprs)
            .flatten();

        let mut prefilter_column_names = HashSet::new();
        for filter_ctx in &filters {
            if filter_ctx.leaf_binding().is_some() {
                continue;
            }
            if let MaybeFilter::Filter(filter) = filter_ctx.filter() {
                prefilter_column_names.insert(filter.column_name().to_string());
            }
        }

        if pk_filters.is_some() {
            prefilter_column_names.insert(PRIMARY_KEY_COLUMN_NAME.to_string());
        }

        for filter_ctx in &physical_filters {
            if filter_ctx.leaf_binding().is_none() {
                prefilter_column_names.insert(filter_ctx.column_name().to_string());
            }
        }

        let arrow_schema = read_format.arrow_schema();
        // Each root counts once toward the budget, even when several of its leaves are
        // projected. Add materialized roots before remainder roots so the remainder filters
        // can be dropped first when the budget is exceeded.
        let mut counted_column_names = prefilter_column_names;
        let base_prefilter_count = compute_projection_count(&counted_column_names, arrow_schema);
        for binding in filters
            .iter()
            .filter_map(|filter_ctx| filter_ctx.leaf_binding())
            .chain(
                physical_filters
                    .iter()
                    .filter_map(|filter_ctx| filter_ctx.leaf_binding()),
            )
            .filter(|binding| !binding.is_remainder())
        {
            counted_column_names.insert(binding.root_column_name().to_string());
        }
        let materialized_prefilter_count =
            compute_projection_count(&counted_column_names, arrow_schema);
        for binding in filters
            .iter()
            .filter_map(|filter_ctx| filter_ctx.leaf_binding())
            .chain(
                physical_filters
                    .iter()
                    .filter_map(|filter_ctx| filter_ctx.leaf_binding()),
            )
            .filter(|binding| binding.is_remainder())
        {
            counted_column_names.insert(binding.root_column_name().to_string());
        }
        let prefilter_count = compute_projection_count(&counted_column_names, arrow_schema);

        if prefilter_count == 0 {
            return None;
        }

        // Counts skipped fixed columns as read, so skipping them doesn't change whether
        // a scan prefilters: a scan that reads only its filter columns keeps the cached
        // prefilter results that spare it evaluating the filters again.
        let skipped_fixed_columns = if read_format.has_fixed_columns() {
            0
        } else {
            FIXED_POS_COLUMN_NUM
        };
        let total_count =
            read_format.parquet_read_columns().root_indices().len() + skipped_fixed_columns;

        if !within_prefilter_budget(prefilter_count, total_count, pk_filters.is_some()) {
            if materialized_prefilter_count != 0
                && within_prefilter_budget(
                    materialized_prefilter_count,
                    total_count,
                    pk_filters.is_some(),
                )
            {
                // A remainder only narrows its root to the variant pair, so a pass that
                // fits without the remainders keeps the materialized leaves that prune.
                filters.retain(|filter_ctx| {
                    !filter_ctx
                        .leaf_binding()
                        .is_some_and(JsonFilterBinding::is_remainder)
                });
                physical_filters.retain(|filter_ctx| {
                    !filter_ctx
                        .leaf_binding()
                        .is_some_and(JsonFilterBinding::is_remainder)
                });
            } else if base_prefilter_count == 0
                || !within_prefilter_budget(base_prefilter_count, total_count, pk_filters.is_some())
            {
                return None;
            } else {
                // The bound leaf filters are the part of this plan added on top of the PK
                // and column filters that already justify the pass, so they are what it
                // gives up when they push it over the budget those filters meet on their
                // own.
                filters.retain(|filter_ctx| filter_ctx.leaf_binding().is_none());
                physical_filters.retain(|filter_ctx| filter_ctx.leaf_binding().is_none());
            }
        }

        let proven_simple_filters =
            simple_filter_stats_proofs(read_format, parquet_metadata.row_groups(), &filters);

        Some(Self {
            pk_filters,
            pk_cache_exprs,
            filters,
            physical_filters,
            codec: Arc::clone(codec),
            metadata: metadata.clone(),
            schema_version,
            arrow_schema: read_format.arrow_schema().clone(),
            proven_simple_filters,
        })
    }

    /// Builds a [PrefilterContext] for a specific row group.
    ///
    /// This is where a row group's prefilter starts, so producer-owned dynamic filters
    /// are snapshotted here: one stable expression per filter, evaluated for the whole
    /// pass and rechecked against the producer before its mask is committed.
    pub(crate) fn build(&self, row_group_idx: usize) -> PrefilterContext {
        let pk_filter = self
            .build_primary_key_filter()
            .map(|filter| Box::new(filter) as Box<dyn PrimaryKeyFilter>);
        PrefilterContext {
            chunk: None,
            pk_filter,
            filters: self.filters.clone(),
            physical_filters: self.physical_filters.clone(),
            dynamic_snapshots: self
                .physical_filters
                .iter()
                .map(|filter| filter.capture_dynamic_snapshot())
                .collect(),
            schema_version: self.schema_version,
            pk_cache_exprs: self.pk_cache_exprs.clone(),
            arrow_schema: self.arrow_schema.clone(),
            proven_simple_filters: self
                .proven_simple_filters
                .get(row_group_idx)
                .cloned()
                .unwrap_or_else(|| vec![false; self.filters.len()]),
        }
    }

    /// Builds a fresh encoded-primary-key filter selected by this plan.
    pub(crate) fn build_primary_key_filter(&self) -> Option<CachedPrimaryKeyFilter> {
        self.pk_filters.as_ref().map(|pk_filters| {
            let filter = self
                .codec
                .primary_key_filter(&self.metadata, Arc::clone(pk_filters));
            CachedPrimaryKeyFilter::new(filter)
        })
    }
}

const PREFILTER_COLUMN_RATIO_THRESHOLD: f64 = 0.5;
const PREFILTER_MIN_REMAINING_COLUMNS: usize = 2;

/// Returns row-group-major proof bits for simple filters. Statistics are
/// extracted once per eligible filter across all row groups.
fn simple_filter_stats_proofs(
    read_format: &FlatReadFormat,
    row_groups: &[parquet::file::metadata::RowGroupMetaData],
    filters: &[SimpleFilterContext],
) -> Vec<Vec<bool>> {
    let mut proofs = vec![vec![false; filters.len()]; row_groups.len()];
    for (filter_idx, filter_ctx) in filters.iter().enumerate() {
        let Some((filter, literal)) = eligible_simple_filter(read_format, filter_ctx) else {
            continue;
        };
        let (StatValues::Values(mins), StatValues::Values(maxs), StatValues::Values(null_counts)) = (
            read_format.min_values(row_groups, filter_ctx.column_id()),
            read_format.max_values(row_groups, filter_ctx.column_id()),
            read_format.null_counts(row_groups, filter_ctx.column_id()),
        ) else {
            continue;
        };
        for (row_group_idx, proof) in proofs.iter_mut().enumerate() {
            proof[filter_idx] = simple_filter_is_true_by_values(
                filter,
                &literal,
                stat_value_at(&mins, row_group_idx),
                stat_value_at(&maxs, row_group_idx),
                stat_value_at(&null_counts, row_group_idx),
            );
        }
    }
    proofs
}

fn eligible_simple_filter<'a>(
    read_format: &FlatReadFormat,
    filter_ctx: &'a SimpleFilterContext,
) -> Option<(&'a SimpleFilterEvaluator, Value)> {
    if filter_ctx.semantic_type() != SemanticType::Field || filter_ctx.leaf_binding().is_some() {
        return None;
    }
    let filter = filter_ctx.filter().as_filter()?;
    let literal = filter.literal_value()?;
    let column = read_format
        .metadata()
        .column_by_id(filter_ctx.column_id())?;
    column_type_matches_literal(&column.column_schema.data_type, &literal)
        .then_some((filter, literal))
}

fn simple_filter_is_true_by_values(
    filter: &SimpleFilterEvaluator,
    literal: &Value,
    min: Option<Value>,
    max: Option<Value>,
    null_count: Option<Value>,
) -> bool {
    let (Some(min), Some(max), Some(null_count)) = (min, max, null_count) else {
        return false;
    };
    if null_count != Value::UInt64(0)
        || !same_supported_value_type(&min, literal)
        || !same_supported_value_type(&max, literal)
        || min > max
    {
        return false;
    }

    if filter.is_gt() {
        min > *literal
    } else if filter.is_gt_eq() {
        min >= *literal
    } else if filter.is_lt() {
        max < *literal
    } else if filter.is_lt_eq() {
        max <= *literal
    } else if filter.is_eq() {
        min == *literal && max == *literal
    } else if filter.is_not_eq() {
        max < *literal || min > *literal
    } else {
        false
    }
}

fn column_type_matches_literal(data_type: &ConcreteDataType, literal: &Value) -> bool {
    matches!(
        (data_type, literal),
        (ConcreteDataType::Int32(_), Value::Int32(_))
            | (ConcreteDataType::UInt32(_), Value::UInt32(_))
            | (ConcreteDataType::Int64(_), Value::Int64(_))
            | (ConcreteDataType::UInt64(_), Value::UInt64(_))
    )
}

fn same_supported_value_type(left: &Value, right: &Value) -> bool {
    matches!(
        (left, right),
        (Value::Int32(_), Value::Int32(_))
            | (Value::UInt32(_), Value::UInt32(_))
            | (Value::Int64(_), Value::Int64(_))
            | (Value::UInt64(_), Value::UInt64(_))
    )
}

fn stat_value_at(values: &datatypes::arrow::array::ArrayRef, index: usize) -> Option<Value> {
    let scalar = ScalarValue::try_from_array(values, index).ok()?;
    Value::try_from(scalar).ok()
}

/// Result of prefiltering a row group.
pub(crate) struct PrefilterResult {
    /// Refined row selection after prefiltering.
    pub(crate) refined_selection: RowSelection,
    /// Number of rows filtered out by prefiltering.
    pub(crate) filtered_rows: usize,
}

/// Returns the columns the prefilter pass reads when no result is cached, or `None`
/// if the pass reads no columns.
pub(crate) fn prefilter_read_projection(
    prefilter_ctx: &PrefilterContext,
    parquet_schema: &SchemaDescriptor,
) -> Option<ProjectionMask> {
    let entries = all_prefilter_entries(prefilter_ctx);
    if entries.is_empty() {
        return None;
    }
    Some(prefilter_projection(
        prefilter_ctx,
        &entries,
        parquet_schema,
    ))
}

/// Returns the columns the prefilter pass reads for `entries`.
///
/// Whole roots are read for every filter that evaluates on a root column. A JSON2 binding
/// reads only the columns of its path: the materialized leaf it compares, or both leaves of
/// its root remainder. Every leaf of the pass shares one mask, so all of them cost a single
/// union with the roots.
fn prefilter_projection(
    prefilter_ctx: &PrefilterContext,
    entries: &[PrefilterEntry],
    parquet_schema: &SchemaDescriptor,
) -> ProjectionMask {
    let column_names = prefilter_column_names_for_entries(prefilter_ctx, entries);
    let mut mask = ProjectionMask::roots(
        parquet_schema,
        projection_indices(&column_names, &prefilter_ctx.arrow_schema),
    );
    let mut leaf_indices = Vec::new();
    for entry in entries {
        let binding = match entry.kind {
            PrefilterEntryKind::Simple(idx) => prefilter_ctx
                .filters
                .get(idx)
                .and_then(|filter| filter.leaf_binding()),
            PrefilterEntryKind::Physical(idx) => prefilter_ctx
                .physical_filters
                .get(idx)
                .and_then(|filter| filter.leaf_binding()),
            PrefilterEntryKind::PkGroup => None,
        };
        if let Some(binding) = binding {
            binding.append_leaf_indices(&mut leaf_indices);
        }
    }
    leaf_indices.sort_unstable();
    leaf_indices.dedup();
    if !leaf_indices.is_empty() {
        mask.union(&ProjectionMask::leaves(parquet_schema, leaf_indices));
    }
    mask
}

fn compute_projection_count(
    column_names: &HashSet<String>,
    arrow_schema: &datatypes::arrow::datatypes::SchemaRef,
) -> usize {
    projection_indices(column_names, arrow_schema).len()
}

fn projection_indices(
    column_names: &HashSet<String>,
    arrow_schema: &datatypes::arrow::datatypes::SchemaRef,
) -> Vec<usize> {
    let mut projection_indices: Vec<usize> = column_names
        .iter()
        .filter_map(|name| arrow_schema.column_with_name(name).map(|(index, _)| index))
        .collect();
    projection_indices.sort_unstable();
    projection_indices.dedup();
    projection_indices
}

fn should_use_prefilter(
    prefilter_count: usize,
    remaining_count: usize,
    total_count: usize,
) -> bool {
    if remaining_count == 0 {
        return false;
    }

    if remaining_count < PREFILTER_MIN_REMAINING_COLUMNS {
        return false;
    }

    let ratio = prefilter_count as f64 / total_count as f64;
    ratio <= PREFILTER_COLUMN_RATIO_THRESHOLD
}

/// Returns whether a prefilter pass that reads `prefilter_count` of the `total_count`
/// columns a flat plan counts pays off. A PK filter decodes the primary key of every row
/// anyway, so a plan that has one keeps the pass regardless of the ratio.
fn within_prefilter_budget(
    prefilter_count: usize,
    total_count: usize,
    has_pk_filter: bool,
) -> bool {
    if has_pk_filter {
        return true;
    }

    let remaining_count = total_count.saturating_sub(prefilter_count);
    should_use_prefilter(prefilter_count, remaining_count, total_count)
}

/// Returns whether a prefilter result of the row group is cached, in which case the
/// prefilter pass reads fewer columns, or none.
pub(crate) fn has_cached_prefilter_result(
    prefilter_ctx: &PrefilterContext,
    reader_builder: &RowGroupReaderBuilder,
    row_group_idx: usize,
    row_selection: Option<&RowSelection>,
) -> bool {
    let cache = reader_builder.cache_strategy();
    if !cache.has_prefilter_result_cache() {
        return false;
    }
    prefilter_cache_entries(prefilter_ctx, reader_builder, row_group_idx, row_selection)
        .filter_map(|entry| entry.key)
        .any(|key| cache.contains_prefilter_result(&key))
}

pub(crate) async fn execute_prefilter(
    prefilter_ctx: &mut PrefilterContext,
    reader_builder: &RowGroupReaderBuilder,
    build_ctx: &RowGroupBuildContext<'_>,
) -> Result<PrefilterResult> {
    if !reader_builder.cache_strategy().has_prefilter_result_cache() {
        return execute_prefilter_by_reading_columns(prefilter_ctx, reader_builder, build_ctx)
            .await;
    }

    let entries: Vec<_> = prefilter_cache_entries(
        prefilter_ctx,
        reader_builder,
        build_ctx.row_group_idx,
        build_ctx.row_selection.as_ref(),
    )
    .collect();

    if entries.is_empty() {
        return execute_prefilter_by_reading_columns(prefilter_ctx, reader_builder, build_ctx)
            .await;
    }

    execute_prefilter_with_result_cache(prefilter_ctx, reader_builder, build_ctx, entries).await
}

async fn execute_prefilter_with_result_cache(
    prefilter_ctx: &mut PrefilterContext,
    reader_builder: &RowGroupReaderBuilder,
    build_ctx: &RowGroupBuildContext<'_>,
    entries: Vec<PrefilterEntry>,
) -> Result<PrefilterResult> {
    let mut hit_mask: Option<BooleanBuffer> = None;
    let mut misses = Vec::new();
    for entry in entries {
        let Some(key) = &entry.key else {
            misses.push(entry);
            continue;
        };

        if let Some(mask) = reader_builder.cache_strategy().get_prefilter_result(key) {
            hit_mask = Some(match hit_mask {
                Some(hit_mask) => hit_mask.bitand(mask.as_ref()),
                None => mask.as_ref().clone(),
            });
        } else {
            misses.push(entry);
        }
    }

    if misses.is_empty() {
        let combined_mask = hit_mask.unwrap_or_else(|| BooleanBuffer::new_set(0));
        let refined_selection =
            refined_selection_from_mask(&combined_mask, &build_ctx.row_selection);
        let rows_before_filter = rows_before_filter(reader_builder, build_ctx);
        let filtered_rows = rows_before_filter.saturating_sub(refined_selection.row_count());
        return Ok(PrefilterResult {
            refined_selection,
            filtered_rows,
        });
    }

    let masks = build_prefilter_masks(prefilter_ctx, reader_builder, build_ctx, &misses).await?;
    let read_rows = masks.rows;
    let uncached_mask = masks.commit(prefilter_ctx);

    let final_mask = match (hit_mask, uncached_mask) {
        (Some(hit_mask), Some(uncached_mask)) => hit_mask.bitand(&uncached_mask),
        (Some(hit_mask), None) => hit_mask,
        (None, Some(uncached_mask)) => uncached_mask,
        (None, None) => BooleanBuffer::new_set(read_rows),
    };
    debug_assert_eq!(final_mask.len(), read_rows);
    let rows_selected = final_mask.count_set_bits();
    let filtered_rows = read_rows.saturating_sub(rows_selected);
    let refined_selection = refined_selection_from_mask(&final_mask, &build_ctx.row_selection);

    Ok(PrefilterResult {
        refined_selection,
        filtered_rows,
    })
}

/// Masks produced by one prefilter pass over a row group.
struct PrefilterMasks {
    /// Mask over the entries whose result may be committed as it is, or `None` when the
    /// pass evaluated no such entry.
    static_mask: Option<BooleanBuffer>,
    /// Masks of producer-owned dynamic filters, keyed by their `physical_filters` index.
    /// Only commit them while the producer stays at the generation they were snapshotted
    /// at.
    dynamic_masks: Vec<(usize, BooleanBuffer)>,
    /// Number of rows this pass read.
    rows: usize,
}

impl PrefilterMasks {
    /// ANDs the masks that may be committed for this row group.
    ///
    /// A producer may publish a new expression while this pass runs. The committed mask
    /// must never be tighter than the live filter, and nothing here orders one generation
    /// against another, so a dynamic mask whose generation moved on is discarded and the
    /// incoming selection of the row group is kept as it was. Only the live filter above
    /// the scan decides which rows a query returns.
    ///
    /// # Producer contract
    ///
    /// Committing a dynamic mask takes two properties from the producer:
    ///
    /// * **Stable snapshot.** The mask was computed from the single expression captured
    ///   at `generation` and is only committed while the handle is still at that
    ///   generation (see [`PhysicalFilterContext::capture_dynamic_snapshot`]).
    /// * **A publication is a necessary condition for the same execution.** A committed
    ///   mask removes every row that generation rejects, so a publication is only allowed
    ///   to reject rows the enclosing join or limit rejects too. The supported producers
    ///   publish completed state: a `HashJoin` publishes its immutable, completed
    ///   build-side map, and `TopK` publishes a monotone (only ever tightening) threshold.
    ///   Arbitrary independently mutable nested expressions are not promised, and nothing
    ///   here compares two generations: a newer publication is simply re-evaluated by the
    ///   next pass, while the live filter above the scan stays authoritative.
    ///
    /// # Why a stale mask is dropped instead of retained
    ///
    /// For a monotone tightening producer such as `TopK`, the newer expression accepts a
    /// subset of the rows the snapshotted one accepts, so keeping the older mask would
    /// stay correct and prune more. Nothing observable here tells that producer apart from
    /// one whose next publication widens, reverses, or rewrites its expression, and
    /// keeping a mask across such a publication would return rows the live filter rejects.
    /// A mask whose generation moved on is therefore treated as untrusted rather than
    /// assumed safe: the mask is dropped, the incoming selection of the row group is kept,
    /// and the next prefilter pass evaluates the new expression from scratch. Retaining a
    /// stale mask needs an explicit monotone/tightening contract published by the producer
    /// next to its generation; no producer exposes one today, so it can be added together
    /// with the producer that relies on it.
    fn commit(self, prefilter_ctx: &PrefilterContext) -> Option<BooleanBuffer> {
        let mut mask = self.static_mask;
        for (idx, dynamic_mask) in self.dynamic_masks {
            // The producer moved on. Keeping this mask would assume the new expression only
            // tightens the snapshotted one, which nothing here proves.
            if !prefilter_ctx.dynamic_snapshot_is_current(idx) {
                continue;
            }
            mask = Some(match mask {
                Some(mask) => mask.bitand(&dynamic_mask),
                None => dynamic_mask,
            });
        }

        mask
    }
}

async fn build_prefilter_masks(
    prefilter_ctx: &mut PrefilterContext,
    reader_builder: &RowGroupReaderBuilder,
    build_ctx: &RowGroupBuildContext<'_>,
    entries: &[PrefilterEntry],
) -> Result<PrefilterMasks> {
    let parquet_schema = reader_builder
        .parquet_metadata()
        .file_metadata()
        .schema_descr();
    let projection = prefilter_projection(prefilter_ctx, entries, parquet_schema);

    let ahead = match &build_ctx.prefetched {
        Some(FirstFetch::Ahead(read)) => Some(read.clone()),
        _ => None,
    };
    let dynamic = entries.iter().any(|entry| {
        matches!(entry.kind, PrefilterEntryKind::Physical(idx) if prefilter_ctx.physical_filters[idx].is_dynamic())
    });
    let first = if dynamic {
        let slot = Arc::new(OnceLock::new());
        prefilter_ctx.chunk = Some(slot.clone());
        Some(FirstFetch::Capture(slot, ahead))
    } else {
        ahead.map(FirstFetch::Ahead)
    };
    let mut stream = reader_builder
        .build_with_projection(
            build_ctx.row_group_idx,
            build_ctx.row_selection.clone(),
            projection,
            build_ctx.fetch_metrics,
            first,
        )
        .await?;

    let mut cache_builders = entries
        .iter()
        .map(|entry| entry.key.is_some().then(|| BooleanBufferBuilder::new(0)))
        .collect::<Vec<_>>();
    // Dynamic filter masks are kept per filter, so the commit step can still drop one
    // whose generation moved on without discarding the others.
    let mut dynamic_builders = prefilter_ctx
        .dynamic_snapshots
        .iter()
        .map(|snapshot| snapshot.is_some().then(|| BooleanBufferBuilder::new(0)))
        .collect::<Vec<_>>();
    let mut combined_builder = BooleanBufferBuilder::new(0);
    let mut rows_before_filter = 0usize;

    while let Some(batch_result) = stream.next().await {
        let batch = batch_result?;
        let num_rows = batch.num_rows();
        if num_rows == 0 {
            continue;
        }
        rows_before_filter += num_rows;

        let mut remainder_reuse = RemainderArrayReuse::default();
        let mut batch_mask = BooleanBuffer::new_set(num_rows);
        for (idx, entry) in entries.iter().enumerate() {
            let mask = eval_entry_mask(
                &batch,
                prefilter_ctx,
                &mut remainder_reuse,
                entry.kind,
                reader_builder.file_path(),
            )?;
            let dynamic_builder = match entry.kind {
                PrefilterEntryKind::Physical(physical_idx) => dynamic_builders
                    .get_mut(physical_idx)
                    .and_then(Option::as_mut),
                PrefilterEntryKind::Simple(_) | PrefilterEntryKind::PkGroup => None,
            };
            match dynamic_builder {
                Some(builder) => builder.append_buffer(&mask),
                None => batch_mask = batch_mask.bitand(&mask),
            }
            if let Some(Some(builder)) = cache_builders.get_mut(idx) {
                builder.append_buffer(&mask);
            }
        }
        combined_builder.append_buffer(&batch_mask);
    }

    for (entry, builder) in entries.iter().zip(cache_builders) {
        if let (Some(key), Some(mut builder)) = (&entry.key, builder) {
            reader_builder
                .cache_strategy()
                .put_prefilter_result(key.clone(), Arc::new(builder.finish()));
        }
    }

    Ok(PrefilterMasks {
        static_mask: Some(combined_builder.finish())
            .filter(|mask: &BooleanBuffer| !mask.is_empty()),
        dynamic_masks: dynamic_builders
            .into_iter()
            .enumerate()
            .filter_map(|(idx, builder)| builder.map(|mut builder| (idx, builder.finish())))
            // A dynamic filter without a usable snapshot reads no row for this pass.
            .filter(|(_, mask)| !mask.is_empty())
            .collect(),
        rows: rows_before_filter,
    })
}

fn prefilter_column_names_for_entries(
    prefilter_ctx: &PrefilterContext,
    entries: &[PrefilterEntry],
) -> HashSet<String> {
    let mut prefilter_column_names = HashSet::new();
    for entry in entries {
        match entry.kind {
            PrefilterEntryKind::Simple(idx) => {
                let filter_ctx = &prefilter_ctx.filters[idx];
                if filter_ctx.leaf_binding().is_some() {
                    continue;
                }
                if let MaybeFilter::Filter(filter) = filter_ctx.filter() {
                    prefilter_column_names.insert(filter.column_name().to_string());
                }
            }
            PrefilterEntryKind::Physical(idx) => {
                let filter_ctx = &prefilter_ctx.physical_filters[idx];
                if filter_ctx.leaf_binding().is_none() {
                    prefilter_column_names.insert(filter_ctx.column_name().to_string());
                }
            }
            PrefilterEntryKind::PkGroup => {
                prefilter_column_names.insert(PRIMARY_KEY_COLUMN_NAME.to_string());
            }
        }
    }
    prefilter_column_names
}

async fn execute_prefilter_by_reading_columns(
    prefilter_ctx: &mut PrefilterContext,
    reader_builder: &RowGroupReaderBuilder,
    build_ctx: &RowGroupBuildContext<'_>,
) -> Result<PrefilterResult> {
    let entries = all_prefilter_entries(prefilter_ctx);
    if entries.is_empty() {
        return Ok(identity_prefilter_result(reader_builder, build_ctx));
    }
    let masks = build_prefilter_masks(prefilter_ctx, reader_builder, build_ctx, &entries).await?;
    let rows_before_filter = masks.rows;
    let mask = masks.commit(prefilter_ctx);

    let final_mask = mask.unwrap_or_else(|| BooleanBuffer::new_set(rows_before_filter));
    let rows_selected = final_mask.count_set_bits();
    let filtered_rows = rows_before_filter.saturating_sub(rows_selected);
    let refined_selection = refined_selection_from_mask(&final_mask, &build_ctx.row_selection);

    Ok(PrefilterResult {
        refined_selection,
        filtered_rows,
    })
}

fn all_prefilter_entries(prefilter_ctx: &PrefilterContext) -> Vec<PrefilterEntry> {
    let mut entries = Vec::new();
    if prefilter_ctx.pk_filter.is_some() {
        entries.push(PrefilterEntry::without_cache(PrefilterEntryKind::PkGroup));
    }
    entries.extend(
        prefilter_ctx
            .filters
            .iter()
            .enumerate()
            .filter(|(idx, _)| {
                !prefilter_ctx
                    .proven_simple_filters
                    .get(*idx)
                    .copied()
                    .unwrap_or(false)
            })
            .map(|(idx, _)| PrefilterEntry::without_cache(PrefilterEntryKind::Simple(idx))),
    );
    entries.extend(
        prefilter_ctx
            .physical_filters
            .iter()
            .enumerate()
            .filter(|(idx, _)| !prefilter_ctx.dynamic_filter_is_noop(*idx))
            .map(|(idx, _)| PrefilterEntry::without_cache(PrefilterEntryKind::Physical(idx))),
    );
    entries
}

#[derive(Clone, Copy)]
enum PrefilterEntryKind {
    Simple(usize),
    Physical(usize),
    PkGroup,
}

struct PrefilterEntry {
    kind: PrefilterEntryKind,
    key: Option<PrefilterKey>,
}

impl PrefilterEntry {
    fn without_cache(kind: PrefilterEntryKind) -> Self {
        Self { kind, key: None }
    }
}

fn prefilter_cache_entries<'a>(
    prefilter_ctx: &'a PrefilterContext,
    reader_builder: &RowGroupReaderBuilder,
    row_group_idx: usize,
    row_selection: Option<&RowSelection>,
) -> impl Iterator<Item = PrefilterEntry> + 'a {
    let row_selection = PrefilterKey::row_selection_snapshot(row_selection);
    let file_id = reader_builder.file_handle().file_id().file_id();
    let row_group_idx = row_group_idx as u32;
    let schema_version = prefilter_ctx.schema_version;

    let simple = prefilter_ctx
        .filters
        .iter()
        .enumerate()
        .filter(move |(idx, _)| {
            !prefilter_ctx
                .proven_simple_filters
                .get(*idx)
                .copied()
                .unwrap_or(false)
        })
        .map(|(idx, filter_ctx)| {
            // A bound leaf column is file-local, so such a filter is never cached.
            let exprs = if filter_ctx.leaf_binding().is_none() {
                filter_ctx
                    .cache_expr()
                    .map(|expr| smallvec![Arc::clone(expr)])
            } else {
                None
            };
            (PrefilterEntryKind::Simple(idx), exprs)
        });
    let physical = prefilter_ctx
        .physical_filters
        .iter()
        .enumerate()
        .filter(move |(idx, _)| !prefilter_ctx.dynamic_filter_is_noop(*idx))
        .map(|(idx, filter_ctx)| {
            // Only a filter immutable across queries is cacheable; the rest run as misses.
            let exprs = if filter_ctx.is_immutable() && filter_ctx.leaf_binding().is_none() {
                filter_ctx
                    .cache_expr()
                    .map(|expr| smallvec![Arc::clone(expr)])
            } else {
                None
            };
            (PrefilterEntryKind::Physical(idx), exprs)
        });
    let pk_group = prefilter_ctx.pk_filter.is_some().then(|| {
        (
            PrefilterEntryKind::PkGroup,
            prefilter_ctx.pk_cache_exprs.clone(),
        )
    });

    simple
        .chain(physical)
        .chain(pk_group)
        .map(move |(kind, exprs)| PrefilterEntry {
            kind,
            key: exprs.map(|exprs| {
                PrefilterKey::new(
                    file_id,
                    row_group_idx,
                    row_selection.clone(),
                    schema_version,
                    exprs,
                )
            }),
        })
}

fn identity_prefilter_result(
    reader_builder: &RowGroupReaderBuilder,
    build_ctx: &RowGroupBuildContext<'_>,
) -> PrefilterResult {
    let row_count = reader_builder
        .parquet_metadata()
        .row_group(build_ctx.row_group_idx)
        .num_rows() as usize;
    PrefilterResult {
        refined_selection: identity_row_selection(&build_ctx.row_selection, row_count),
        filtered_rows: 0,
    }
}

pub(crate) fn identity_row_selection(
    original_selection: &Option<RowSelection>,
    row_count: usize,
) -> RowSelection {
    original_selection
        .clone()
        .unwrap_or_else(|| RowSelection::from(vec![RowSelector::select(row_count)]))
}

fn rows_before_filter(
    reader_builder: &RowGroupReaderBuilder,
    build_ctx: &RowGroupBuildContext<'_>,
) -> usize {
    build_ctx.row_selection.as_ref().map_or_else(
        || {
            reader_builder
                .parquet_metadata()
                .row_group(build_ctx.row_group_idx)
                .num_rows() as usize
        },
        RowSelection::row_count,
    )
}

fn refined_selection_from_mask(
    mask: &BooleanBuffer,
    original_selection: &Option<RowSelection>,
) -> RowSelection {
    if mask.is_empty() || mask.count_set_bits() == 0 {
        return RowSelection::from(vec![]);
    }

    let prefilter_selection = RowSelection::from_filters(&[BooleanArray::from(mask.clone())]);
    match original_selection {
        Some(original) => original.and_then(&prefilter_selection),
        None => prefilter_selection,
    }
}

/// Reuses the array projected from a JSON2 root remainder across the filters of one
/// prefilter batch.
///
/// Filters bound to the same path read the same parent value from the same batch, so the
/// most recent successful projection is kept for the next filter. Only that one binding is
/// reused: alternating bindings, such as `A B A`, project again on the third filter. A
/// failed projection is not remembered, and each filter still evaluates its own mask from
/// the shared array.
#[derive(Default)]
struct RemainderArrayReuse {
    /// Binding and array of the most recent successful remainder projection in this batch.
    last: Option<(JsonFilterBinding, ArrayRef)>,
}

impl RemainderArrayReuse {
    fn array_in_batch(
        &mut self,
        binding: &JsonFilterBinding,
        batch: &RecordBatch,
    ) -> Option<ArrayRef> {
        if !binding.is_remainder() {
            return binding.array_in_batch(batch);
        }
        if let Some((cached, array)) = &self.last
            && cached == binding
        {
            return Some(array.clone());
        }
        let array = binding.array_in_batch(batch)?;
        self.last = Some((binding.clone(), array.clone()));
        Some(array)
    }
}

fn eval_entry_mask(
    batch: &RecordBatch,
    prefilter_ctx: &mut PrefilterContext,
    remainder_reuse: &mut RemainderArrayReuse,
    kind: PrefilterEntryKind,
    file_path: &str,
) -> Result<BooleanBuffer> {
    match kind {
        PrefilterEntryKind::Simple(idx) => eval_simple_filter_mask_with_reuse(
            batch,
            &prefilter_ctx.filters[idx],
            remainder_reuse,
            file_path,
        ),
        PrefilterEntryKind::Physical(idx) => {
            let filter_ctx = &prefilter_ctx.physical_filters[idx];
            let Some(snapshot) = prefilter_ctx
                .dynamic_snapshots
                .get(idx)
                .and_then(Option::as_ref)
            else {
                // A static filter; a dynamic filter without a usable snapshot keeps all
                // rows instead of being evaluated at its live, ever-changing generation.
                let Some(filter) = filter_ctx.filter() else {
                    return Ok(BooleanBuffer::new_set(batch.num_rows()));
                };
                return evaluate_physical_mask_with_reuse(
                    batch,
                    filter_ctx,
                    filter,
                    remainder_reuse,
                    file_path,
                );
            };
            // A producer-owned expression is only checked against the prefilter schema
            // when it is snapshotted. Keep every row if evaluating it fails, exactly like
            // any other unsupported prefilter candidate.
            match evaluate_physical_mask_with_reuse(
                batch,
                filter_ctx,
                &snapshot.expr,
                remainder_reuse,
                file_path,
            ) {
                Ok(mask) => Ok(mask),
                Err(error) => {
                    // The producer owns the expression, so a snapshot that cannot be
                    // evaluated is a miss for this pass, not a scan error.
                    debug!(
                        "Ignored dynamic prefilter snapshot of {} that failed to evaluate: {}, file: {}",
                        filter_ctx.column_name(),
                        error,
                        file_path
                    );
                    Ok(BooleanBuffer::new_set(batch.num_rows()))
                }
            }
        }
        PrefilterEntryKind::PkGroup => {
            let pk_filter = prefilter_ctx.pk_filter.as_mut().context(UnexpectedSnafu {
                reason: "Missing primary key filter for prefilter cache entry",
            })?;
            primary_key_filter_mask(batch, pk_filter.as_mut())
        }
    }
}

/// Evaluates an encoded-primary-key filter against a primary-key batch.
pub(crate) fn primary_key_filter_mask(
    batch: &RecordBatch,
    pk_filter: &mut dyn PrimaryKeyFilter,
) -> Result<BooleanBuffer> {
    let (pk_column_index, _) = batch
        .schema()
        .column_with_name(PRIMARY_KEY_COLUMN_NAME)
        .context(UnexpectedSnafu {
            reason: "Primary key column not found in prefilter batch",
        })?;
    let matched_row_ranges = matching_row_ranges_by_primary_key(batch, pk_column_index, pk_filter)?;
    let mut builder = BooleanBufferBuilder::new(batch.num_rows());
    builder.append_n(batch.num_rows(), false);
    for range in matched_row_ranges {
        for row in range {
            builder.set_bit(row, true);
        }
    }
    Ok(builder.finish())
}

fn filter_column_array(
    batch: &RecordBatch,
    column_name: &str,
    leaf: Option<&JsonFilterBinding>,
    remainder_reuse: &mut RemainderArrayReuse,
    file_path: &str,
) -> Result<Option<ArrayRef>> {
    if let Some(binding) = leaf {
        let array = remainder_reuse.array_in_batch(binding, batch);
        if array.is_none() && binding.is_remainder() {
            return Ok(None);
        }
        return array
            .with_context(|| UnexpectedSnafu {
                reason: format!(
                    "Bound JSON2 leaf for column '{}' (id {}) path {:?}, expected type {:?}, is missing or incompatible in prefilter batch for file {}",
                    binding.root_column_name(),
                    binding.root_column_id(),
                    binding.path(),
                    binding.leaf_type(),
                    file_path
                ),
            })
            .map(Some);
    }
    Ok(batch.column_by_name(column_name).cloned())
}

#[cfg(test)]
pub(crate) fn eval_simple_filter_mask(
    batch: &RecordBatch,
    filter_ctx: &SimpleFilterContext,
    file_path: &str,
) -> Result<BooleanBuffer> {
    eval_simple_filter_mask_with_reuse(
        batch,
        filter_ctx,
        &mut RemainderArrayReuse::default(),
        file_path,
    )
}

fn eval_simple_filter_mask_with_reuse(
    batch: &RecordBatch,
    filter_ctx: &SimpleFilterContext,
    remainder_reuse: &mut RemainderArrayReuse,
    file_path: &str,
) -> Result<BooleanBuffer> {
    let filter = match filter_ctx.filter() {
        MaybeFilter::Filter(filter) => filter,
        MaybeFilter::Matched => return Ok(BooleanBuffer::new_set(batch.num_rows())),
        MaybeFilter::Pruned => return Ok(BooleanBuffer::new_unset(batch.num_rows())),
    };

    let is_remainder = filter_ctx
        .leaf_binding()
        .is_some_and(JsonFilterBinding::is_remainder);
    let Some(column) = filter_column_array(
        batch,
        filter.column_name(),
        filter_ctx.leaf_binding(),
        remainder_reuse,
        file_path,
    )?
    else {
        if is_remainder {
            return Ok(BooleanBuffer::new_set(batch.num_rows()));
        }
        return UnexpectedSnafu {
            reason: format!(
                "Prefilter column '{}' (id {}) not found in batch for file {}",
                filter.column_name(),
                filter_ctx.column_id(),
                file_path
            ),
        }
        .fail();
    };
    let result = filter.evaluate_array(&column).context(RecordBatchSnafu);
    if result.is_err() && is_remainder {
        return Ok(BooleanBuffer::new_set(batch.num_rows()));
    }
    result
}

/// Evaluates a physical prefilter expression against the single filter column of `batch`.
///
/// `NULL` results count as filtered out. This is safe because the published predicate is
/// already a necessary condition for the enclosing operation; legacy consumer-side NULL
/// guards may admit additional rows that the operation does not need. No `IS NULL` guard
/// is added here because the producer owns the null semantics of its expression.
#[cfg(test)]
pub(crate) fn evaluate_physical_mask(
    batch: &RecordBatch,
    filter_ctx: &PhysicalFilterContext,
    filter: &Arc<dyn PhysicalExpr>,
    file_path: &str,
) -> Result<BooleanBuffer> {
    evaluate_physical_mask_with_reuse(
        batch,
        filter_ctx,
        filter,
        &mut RemainderArrayReuse::default(),
        file_path,
    )
}

fn evaluate_physical_mask_with_reuse(
    batch: &RecordBatch,
    filter_ctx: &PhysicalFilterContext,
    filter: &Arc<dyn PhysicalExpr>,
    remainder_reuse: &mut RemainderArrayReuse,
    file_path: &str,
) -> Result<BooleanBuffer> {
    let is_remainder = filter_ctx
        .leaf_binding()
        .is_some_and(JsonFilterBinding::is_remainder);
    let Some(column) = filter_column_array(
        batch,
        filter_ctx.column_name(),
        filter_ctx.leaf_binding(),
        remainder_reuse,
        file_path,
    )?
    else {
        if is_remainder {
            return Ok(BooleanBuffer::new_set(batch.num_rows()));
        }
        return UnexpectedSnafu {
            reason: format!(
                "Prefilter physical column '{}' (id {}) not found in batch for file {}",
                filter_ctx.column_name(),
                filter_ctx.column_id(),
                file_path
            ),
        }
        .fail();
    };

    let record_batch = RecordBatch::try_new(filter_ctx.schema().clone(), vec![column])
        .context(NewRecordBatchSnafu)?;
    let evaluated = filter
        .evaluate(&record_batch)
        .and_then(|value| value.into_array(record_batch.num_rows()));
    let array = match evaluated {
        Ok(array) => array,
        Err(_) if is_remainder => {
            return Ok(BooleanBuffer::new_set(batch.num_rows()));
        }
        Err(error) => return Err(error).context(EvalPartitionFilterSnafu),
    };
    let boolean_array = array
        .as_any()
        .downcast_ref::<BooleanArray>()
        .context(UnexpectedSnafu {
            reason: "Failed to downcast physical filter result to BooleanArray",
        })?;
    // Treat null results as false (filtered out); value bits are not guaranteed
    // to be false for invalid entries.
    let mut result = boolean_array.values().clone();
    if let Some(nulls) = boolean_array.nulls() {
        result = result.bitand(nulls.inner());
    }
    Ok(result)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use bytes::Bytes;
    use common_recordbatch::filter::{SimpleFilterEvaluator, batch_filter};
    use datafusion::physical_plan::expressions::{
        Column, DynamicFilterPhysicalExpr, lit as physical_lit,
    };
    use datafusion_common::ScalarValue;
    use datafusion_expr::{Expr, col, lit};
    use datatypes::arrow::array::{
        ArrayRef, DictionaryArray, Float64Array, Int32Array, TimestampMillisecondArray, UInt8Array,
        UInt32Array, UInt64Array,
    };
    use datatypes::arrow::datatypes::{DataType, Field, Schema, UInt32Type};
    use datatypes::arrow::record_batch::RecordBatch;
    use datatypes::prelude::ConcreteDataType;
    use datatypes::value::Value;
    use mito_codec::row_converter::{PrimaryKeyFilter, build_primary_key_codec};
    use parquet::arrow::ArrowWriter;
    use parquet::arrow::arrow_reader::{ParquetRecordBatchReaderBuilder, RowSelector};
    use store_api::codec::PrimaryKeyEncoding;
    use store_api::metadata::RegionMetadataBuilder;
    use store_api::region_request::{AlterKind, ModifyColumnType};

    use super::*;
    use crate::read::read_columns::ReadColumns;
    use crate::sst::internal_fields;
    use crate::sst::parquet::flat_format::{FlatReadFormat, primary_key_column_index};
    use crate::test_util::sst_util::{
        new_primary_key, new_record_batch_with_custom_sequence, sst_region_metadata,
        sst_region_metadata_with_encoding,
    };

    struct CountingPrimaryKeyFilter {
        hits: Arc<AtomicUsize>,
        expected: Vec<u8>,
    }

    impl PrimaryKeyFilter for CountingPrimaryKeyFilter {
        fn matches(&mut self, pk: &[u8]) -> mito_codec::error::Result<bool> {
            self.hits.fetch_add(1, Ordering::Relaxed);
            Ok(pk == self.expected.as_slice())
        }
    }

    #[test]
    fn test_cached_primary_key_filter_reuses_previous_result() {
        let expected = new_primary_key(&["a", "x"]);
        let hits = Arc::new(AtomicUsize::new(0));
        let mut filter = CachedPrimaryKeyFilter::new(Box::new(CountingPrimaryKeyFilter {
            hits: Arc::clone(&hits),
            expected: expected.clone(),
        }));

        assert!(filter.matches(expected.as_slice()).unwrap());
        assert!(filter.matches(expected.as_slice()).unwrap());
        assert!(
            !filter
                .matches(new_primary_key(&["b", "x"]).as_slice())
                .unwrap()
        );

        assert_eq!(hits.load(Ordering::Relaxed), 2);
    }

    fn new_test_filters(exprs: &[datafusion_expr::Expr]) -> Vec<SimpleFilterEvaluator> {
        exprs
            .iter()
            .filter_map(SimpleFilterEvaluator::try_new)
            .collect()
    }

    fn new_simple_filter_contexts(
        metadata: &RegionMetadataRef,
        exprs: &[datafusion_expr::Expr],
    ) -> Vec<SimpleFilterContext> {
        exprs
            .iter()
            .filter_map(|expr| SimpleFilterContext::new_opt(metadata, None, expr))
            .collect()
    }

    fn stats_metadata_with_options(
        values: &[Vec<u64>],
        nulls: Option<&[bool]>,
        writer_options: Option<parquet::file::properties::WriterProperties>,
    ) -> Arc<ParquetMetaData> {
        let first = new_record_batch_with_custom_sequence(&["a", "x"], 0, values[0].len(), 1);
        let mut bytes = Vec::new();
        let mut writer = ArrowWriter::try_new(&mut bytes, first.schema(), writer_options).unwrap();
        for (idx, values) in values.iter().enumerate() {
            let has_null = nulls.and_then(|nulls| nulls.get(idx)).copied() == Some(true);
            let batch = new_record_batch_with_custom_sequence(
                &["a", "x"],
                0,
                if has_null {
                    values.len().max(2)
                } else {
                    values.len()
                },
                1,
            );
            let mut columns = batch.columns().to_vec();
            columns[2] = Arc::new(if has_null {
                UInt64Array::from(vec![Some(values[0]), None])
            } else {
                UInt64Array::from_iter_values(values.iter().copied())
            });
            writer
                .write(&RecordBatch::try_new(batch.schema(), columns).unwrap())
                .unwrap();
            writer.flush().unwrap();
        }
        writer.close().unwrap();
        ParquetRecordBatchReaderBuilder::try_new(Bytes::from(bytes))
            .unwrap()
            .metadata()
            .clone()
    }

    fn stats_metadata(values: &[Vec<u64>], nulls: Option<&[bool]>) -> Arc<ParquetMetaData> {
        stats_metadata_with_options(values, nulls, None)
    }

    fn int32_stats_metadata(values: &[i32]) -> Arc<ParquetMetaData> {
        let batch = new_record_batch_with_custom_sequence(&["a", "x"], 0, values.len(), 1);
        let mut fields = batch
            .schema()
            .fields()
            .iter()
            .map(|field| field.as_ref().clone())
            .collect::<Vec<_>>();
        fields[2].set_data_type(DataType::Int32);
        let mut columns = batch.columns().to_vec();
        columns[2] = Arc::new(Int32Array::from(values.to_vec()));
        let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap();
        let mut bytes = Vec::new();
        let mut writer = ArrowWriter::try_new(&mut bytes, batch.schema(), None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        ParquetRecordBatchReaderBuilder::try_new(Bytes::from(bytes))
            .unwrap()
            .metadata()
            .clone()
    }

    fn metadata_with_field_type(data_type: ConcreteDataType) -> RegionMetadataRef {
        let mut builder = RegionMetadataBuilder::from_existing(sst_region_metadata());
        builder
            .alter(AlterKind::ModifyColumnTypes {
                columns: vec![ModifyColumnType {
                    column_name: "field_0".to_string(),
                    target_type: data_type,
                }],
            })
            .unwrap();
        Arc::new(builder.build().unwrap())
    }

    fn new_physical_filter_contexts(
        metadata: &RegionMetadataRef,
        read_format: &FlatReadFormat,
        exprs: &[datafusion_expr::Expr],
    ) -> Vec<PhysicalFilterContext> {
        exprs
            .iter()
            .filter_map(|expr| PhysicalFilterContext::new_opt(metadata, None, read_format, expr))
            .collect()
    }

    fn new_raw_batch(primary_keys: &[&[u8]], field_values: &[u64]) -> RecordBatch {
        assert_eq!(primary_keys.len(), field_values.len());

        let metadata = Arc::new(sst_region_metadata());
        let arrow_schema = metadata.schema.arrow_schema();
        let field_column = arrow_schema
            .field(arrow_schema.index_of("field_0").unwrap())
            .clone();
        let time_index_column = arrow_schema
            .field(arrow_schema.index_of("ts").unwrap())
            .clone();
        let mut fields = vec![field_column, time_index_column];
        fields.extend(
            internal_fields()
                .into_iter()
                .map(|field| field.as_ref().clone()),
        );
        let schema = Arc::new(Schema::new(fields));

        let mut dict_values = Vec::new();
        let mut keys = Vec::with_capacity(primary_keys.len());
        for pk in primary_keys {
            let key = dict_values
                .iter()
                .position(|existing: &&[u8]| existing == pk)
                .unwrap_or_else(|| {
                    dict_values.push(*pk);
                    dict_values.len() - 1
                });
            keys.push(key as u32);
        }
        let pk_array: ArrayRef = Arc::new(DictionaryArray::<UInt32Type>::new(
            UInt32Array::from(keys),
            Arc::new(BinaryArray::from_iter_values(dict_values.iter().copied())),
        ));

        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(UInt64Array::from(field_values.to_vec())),
                Arc::new(TimestampMillisecondArray::from_iter_values(
                    0..primary_keys.len() as i64,
                )),
                pk_array,
                Arc::new(UInt64Array::from(vec![1; primary_keys.len()])),
                Arc::new(UInt8Array::from(vec![1; primary_keys.len()])),
            ],
        )
        .unwrap()
    }

    fn new_prefilter_batch(primary_keys: &[&[u8]], field_values: &[u64]) -> RecordBatch {
        assert_eq!(primary_keys.len(), field_values.len());

        let metadata = Arc::new(sst_region_metadata());
        let arrow_schema = metadata.schema.arrow_schema();
        let field_column = arrow_schema
            .field(arrow_schema.index_of("field_0").unwrap())
            .clone();
        let time_index_column = arrow_schema
            .field(arrow_schema.index_of("ts").unwrap())
            .clone();
        let schema = Arc::new(Schema::new(vec![
            field_column,
            time_index_column,
            internal_fields()[0].as_ref().clone(),
        ]));

        let mut dict_values = Vec::new();
        let mut keys = Vec::with_capacity(primary_keys.len());
        for pk in primary_keys {
            let key = dict_values
                .iter()
                .position(|existing: &&[u8]| existing == pk)
                .unwrap_or_else(|| {
                    dict_values.push(*pk);
                    dict_values.len() - 1
                });
            keys.push(key as u32);
        }
        let pk_array: ArrayRef = Arc::new(DictionaryArray::<UInt32Type>::new(
            UInt32Array::from(keys),
            Arc::new(BinaryArray::from_iter_values(dict_values.iter().copied())),
        ));

        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(UInt64Array::from(field_values.to_vec())),
                Arc::new(TimestampMillisecondArray::from_iter_values(
                    0..primary_keys.len() as i64,
                )),
                pk_array,
            ],
        )
        .unwrap()
    }

    fn new_prefilter_batch_binary_pk(primary_keys: &[&[u8]], field_values: &[u64]) -> RecordBatch {
        assert_eq!(primary_keys.len(), field_values.len());

        let metadata = Arc::new(sst_region_metadata());
        let arrow_schema = metadata.schema.arrow_schema();
        let field_column = arrow_schema
            .field(arrow_schema.index_of("field_0").unwrap())
            .clone();
        let time_index_column = arrow_schema
            .field(arrow_schema.index_of("ts").unwrap())
            .clone();
        let schema = Arc::new(Schema::new(vec![
            field_column,
            time_index_column,
            Field::new(PRIMARY_KEY_COLUMN_NAME, DataType::Binary, false),
        ]));

        let pk_array: ArrayRef =
            Arc::new(BinaryArray::from_iter_values(primary_keys.iter().copied()));

        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(UInt64Array::from(field_values.to_vec())),
                Arc::new(TimestampMillisecondArray::from_iter_values(
                    0..primary_keys.len() as i64,
                )),
                pk_array,
            ],
        )
        .unwrap()
    }

    fn field_values(batch: &RecordBatch) -> Vec<u64> {
        batch
            .column(0)
            .as_any()
            .downcast_ref::<UInt64Array>()
            .unwrap()
            .values()
            .to_vec()
    }

    fn remaining_simple_filter_columns(filters: &[SimpleFilterContext]) -> Vec<&str> {
        filters
            .iter()
            .map(|filter_ctx| filter_ctx.filter().as_filter().unwrap().column_name())
            .collect()
    }

    #[test]
    fn test_prefilter_primary_key_drops_single_dictionary_batch() {
        let metadata = Arc::new(sst_region_metadata());
        let filters = Arc::new(new_test_filters(&[col("tag_0").eq(lit("b"))]));
        let mut primary_key_filter =
            build_primary_key_codec(metadata.as_ref()).primary_key_filter(&metadata, filters);
        let pk_a = new_primary_key(&["a", "x"]);
        let batch = new_raw_batch(&[pk_a.as_slice(), pk_a.as_slice()], &[10, 11]);
        let pk_col_idx = primary_key_column_index(batch.num_columns());

        let filtered =
            prefilter_flat_batch_by_primary_key(batch, pk_col_idx, primary_key_filter.as_mut())
                .unwrap();

        assert!(filtered.is_none());
    }

    #[test]
    fn test_prefilter_primary_key_builds_mask_for_fragmented_matches() {
        let metadata = Arc::new(sst_region_metadata());
        let filters = Arc::new(new_test_filters(&[col("tag_0")
            .eq(lit("a"))
            .or(col("tag_0").eq(lit("c")))]));
        let mut primary_key_filter =
            build_primary_key_codec(metadata.as_ref()).primary_key_filter(&metadata, filters);
        let pk_a = new_primary_key(&["a", "x"]);
        let pk_b = new_primary_key(&["b", "x"]);
        let pk_c = new_primary_key(&["c", "x"]);
        let pk_d = new_primary_key(&["d", "x"]);
        let batch = new_raw_batch(
            &[
                pk_a.as_slice(),
                pk_a.as_slice(),
                pk_b.as_slice(),
                pk_b.as_slice(),
                pk_c.as_slice(),
                pk_c.as_slice(),
                pk_d.as_slice(),
                pk_d.as_slice(),
            ],
            &[10, 11, 12, 13, 14, 15, 16, 17],
        );
        let pk_col_idx = primary_key_column_index(batch.num_columns());

        let filtered =
            prefilter_flat_batch_by_primary_key(batch, pk_col_idx, primary_key_filter.as_mut())
                .unwrap()
                .unwrap();

        assert_eq!(filtered.num_rows(), 4);
        assert_eq!(field_values(&filtered), vec![10, 11, 14, 15]);
    }

    #[test]
    fn test_prefilter_builder_returns_none_without_selected_filters() {
        let metadata: RegionMetadataRef =
            Arc::new(sst_region_metadata_with_encoding(PrimaryKeyEncoding::Dense));
        let read_format = FlatReadFormat::new(
            metadata.clone(),
            ReadColumns::new(metadata.column_metadatas.iter().map(|c| c.column_id)),
            None,
            "test",
            false,
        )
        .unwrap();
        let codec = build_primary_key_codec(metadata.as_ref());

        let builder = PrefilterContextBuilder::new(
            &read_format,
            &codec,
            None,
            None,
            Vec::new(),
            Vec::new(),
            metadata.schema_version,
            &stats_metadata(&[vec![1]], None),
        );
        assert!(builder.is_none());
    }

    #[test]
    fn test_simple_filter_stats_uses_real_metadata() {
        let metadata: RegionMetadataRef = Arc::new(sst_region_metadata());
        let read_format = FlatReadFormat::new(
            metadata.clone(),
            ReadColumns::new(
                metadata
                    .column_metadatas
                    .iter()
                    .map(|column| column.column_id),
            ),
            None,
            "test",
            true,
        )
        .unwrap();
        let parquet_metadata = stats_metadata(&[vec![i64::MAX as u64 + 2]], None);
        let filters = new_simple_filter_contexts(
            &metadata,
            &[
                col("field_0").gt(lit(i64::MAX as u64 + 1)),
                col("field_0").gt(lit(i64::MAX as u64 + 2)),
                lit(i64::MAX as u64 + 1).lt(col("field_0")),
            ],
        );

        let proofs =
            simple_filter_stats_proofs(&read_format, parquet_metadata.row_groups(), &filters);
        assert_eq!(proofs, vec![vec![true, false, true]]);
    }

    #[test]
    fn test_simple_filter_stats_retain_narrow_or_incomplete_metadata() {
        let parquet_metadata = stats_metadata(&[vec![2]], Some(&[true]));
        let metadata: RegionMetadataRef = Arc::new(sst_region_metadata());
        let read_format = FlatReadFormat::new(
            metadata.clone(),
            ReadColumns::new(
                metadata
                    .column_metadatas
                    .iter()
                    .map(|column| column.column_id),
            ),
            None,
            "test",
            true,
        )
        .unwrap();
        let filter = new_simple_filter_contexts(&metadata, &[col("field_0").gt(lit(1_u64))]);
        assert_eq!(
            simple_filter_stats_proofs(&read_format, parquet_metadata.row_groups(), &filter),
            vec![vec![false]],
        );
        let missing_stats = stats_metadata_with_options(
            &[vec![2]],
            None,
            Some(
                parquet::file::properties::WriterProperties::builder()
                    .set_statistics_enabled(parquet::file::properties::EnabledStatistics::None)
                    .build(),
            ),
        );
        assert_eq!(
            simple_filter_stats_proofs(&read_format, missing_stats.row_groups(), &filter),
            vec![vec![false]],
        );

        // Parquet INT32 stats decode as Value::Int32; without the actual SST
        // type gate this Int8 field would be incorrectly proven true.
        let narrow_metadata = metadata_with_field_type(ConcreteDataType::int8_datatype());
        let narrow_read_format = FlatReadFormat::new(
            narrow_metadata.clone(),
            ReadColumns::new(
                narrow_metadata
                    .column_metadatas
                    .iter()
                    .map(|column| column.column_id),
            ),
            None,
            "test",
            true,
        )
        .unwrap();
        let narrow_filter =
            new_simple_filter_contexts(&narrow_metadata, &[col("field_0").gt(lit(1_i32))]);
        let narrow_stats = int32_stats_metadata(&[2]);
        assert_eq!(
            simple_filter_stats_proofs(
                &narrow_read_format,
                narrow_stats.row_groups(),
                &narrow_filter,
            ),
            vec![vec![false]],
        );
    }

    #[test]
    fn test_prefilter_builder_uses_row_group_proofs_by_index() {
        let metadata: RegionMetadataRef = Arc::new(sst_region_metadata());
        let read_format = FlatReadFormat::new(
            metadata.clone(),
            ReadColumns::new(
                metadata
                    .column_metadatas
                    .iter()
                    .map(|column| column.column_id),
            ),
            None,
            "test",
            true,
        )
        .unwrap();
        let codec = build_primary_key_codec(metadata.as_ref());
        let builder = PrefilterContextBuilder::new(
            &read_format,
            &codec,
            None,
            None,
            new_simple_filter_contexts(&metadata, &[col("field_0").gt(lit(1_u64))]),
            Vec::new(),
            metadata.schema_version,
            &stats_metadata(&[vec![2], vec![1]], None),
        )
        .unwrap();

        assert!(builder.build(0).proven_simple_filters[0]);
        assert!(!builder.build(1).proven_simple_filters[0]);
    }

    #[test]
    fn test_simple_filter_stats_prove_integer_predicates() {
        macro_rules! assert_all_operators {
            ($literal:expr, $base:expr, $below:expr, $above:expr) => {{
                for (expr, min, max) in [
                    (col("x").gt(lit($literal)), $above.clone(), $above.clone()),
                    (col("x").gt_eq(lit($literal)), $base.clone(), $above.clone()),
                    (col("x").lt(lit($literal)), $below.clone(), $below.clone()),
                    (col("x").lt_eq(lit($literal)), $below.clone(), $base.clone()),
                    (col("x").eq(lit($literal)), $base.clone(), $base.clone()),
                    (
                        col("x").not_eq(lit($literal)),
                        $below.clone(),
                        $below.clone(),
                    ),
                ] {
                    let filter = SimpleFilterEvaluator::try_new(&expr).unwrap();
                    assert!(simple_filter_is_true_by_values(
                        &filter,
                        &$base,
                        Some(min),
                        Some(max),
                        Some(Value::UInt64(0)),
                    ));
                }
            }};
        }

        assert_all_operators!(5_i32, Value::Int32(5), Value::Int32(-1), Value::Int32(6));
        assert_all_operators!(5_u32, Value::UInt32(5), Value::UInt32(4), Value::UInt32(6));
        assert_all_operators!(5_i64, Value::Int64(5), Value::Int64(-1), Value::Int64(6));
        assert_all_operators!(
            i64::MAX as u64 + 2,
            Value::UInt64(i64::MAX as u64 + 2),
            Value::UInt64(i64::MAX as u64 + 1),
            Value::UInt64(i64::MAX as u64 + 3)
        );

        // Boundary cases must remain unproven: the min/max interval still
        // admits a row that violates the predicate.
        for (expr, min, max) in [
            (col("x").lt(lit(5_i64)), 1, 5),
            (col("x").gt(lit(5_i64)), 5, 9),
            (col("x").lt_eq(lit(5_i64)), 1, 6),
            (col("x").gt_eq(lit(5_i64)), 4, 9),
            (col("x").eq(lit(5_i64)), 5, 6),
            (col("x").not_eq(lit(5_i64)), 5, 9),
            (col("x").not_eq(lit(5_i64)), 1, 5),
            (col("x").not_eq(lit(5_i64)), 1, 9),
        ] {
            let filter = SimpleFilterEvaluator::try_new(&expr).unwrap();
            assert!(
                !simple_filter_is_true_by_values(
                    &filter,
                    &Value::Int64(5),
                    Some(Value::Int64(min)),
                    Some(Value::Int64(max)),
                    Some(Value::UInt64(0)),
                ),
                "{expr:?} must not be proven by stats {min}..={max}",
            );
        }
    }

    #[test]
    fn test_simple_filter_stats_retain_unknown_or_unsupported_values() {
        let filter = SimpleFilterEvaluator::try_new(&col("x").gt(lit(1_i32))).unwrap();
        let literal = Value::Int32(1);
        for (min, max, null_count) in [
            (
                Some(Value::Int32(2)),
                Some(Value::Int32(3)),
                Some(Value::UInt64(1)),
            ),
            (Some(Value::Int32(2)), Some(Value::Int32(3)), None),
            (
                Some(Value::Null),
                Some(Value::Int32(3)),
                Some(Value::UInt64(0)),
            ),
            (None, Some(Value::Int32(3)), Some(Value::UInt64(0))),
            (Some(Value::Int32(2)), None, Some(Value::UInt64(0))),
            (
                Some(Value::Int64(2)),
                Some(Value::Int64(3)),
                Some(Value::UInt64(0)),
            ),
            (
                Some(Value::Int32(3)),
                Some(Value::Int32(2)),
                Some(Value::UInt64(0)),
            ),
        ] {
            assert!(!simple_filter_is_true_by_values(
                &filter, &literal, min, max, null_count
            ));
        }

        let float_filter = SimpleFilterEvaluator::try_new(&col("x").gt(lit(1.0_f64))).unwrap();
        assert!(!simple_filter_is_true_by_values(
            &float_filter,
            &Value::Float64(1.0.into()),
            Some(Value::Float64(2.0.into())),
            Some(Value::Float64(3.0.into())),
            Some(Value::UInt64(0)),
        ));
    }

    #[test]
    fn test_prefilter_entries_keep_only_unproven_simple_filter_indices() {
        let metadata: RegionMetadataRef = Arc::new(sst_region_metadata());
        let filters = new_simple_filter_contexts(
            &metadata,
            &[col("field_0").gt(lit(1_u64)), col("field_0").lt(lit(9_u64))],
        );
        let context = PrefilterContext {
            chunk: None,
            pk_filter: None,
            filters,
            physical_filters: Vec::new(),
            dynamic_snapshots: Vec::new(),
            schema_version: metadata.schema_version,
            pk_cache_exprs: None,
            arrow_schema: metadata.schema.arrow_schema().clone(),
            proven_simple_filters: vec![true, false],
        };

        let entries = all_prefilter_entries(&context);
        assert!(matches!(
            entries.as_slice(),
            [PrefilterEntry {
                kind: PrefilterEntryKind::Simple(1),
                ..
            }]
        ));
    }

    /// A generation change discards the dynamic mask even when the new expression is a
    /// monotone tightening of the snapshotted one.
    ///
    /// A `TopK` only ever tightens its threshold, so the mask of the generation a pass
    /// snapshotted would still be implied by the newer expression and keeping it would
    /// prune more. Nothing here can tell such a producer apart from one whose next
    /// publication widens, so a mask from a superseded generation is treated as untrusted
    /// and dropped: the row group keeps its incoming selection and the next pass evaluates
    /// the new expression from scratch.
    #[test]
    fn test_commit_discards_dynamic_mask_after_monotone_tightening_publication() {
        let metadata: RegionMetadataRef = Arc::new(sst_region_metadata());
        let read_format = FlatReadFormat::new(
            metadata.clone(),
            ReadColumns::new(metadata.column_metadatas.iter().map(|c| c.column_id)),
            None,
            "memtable",
            false,
        )
        .unwrap();
        let producer_schema = Arc::new(Schema::new(vec![Field::new(
            "field_0",
            DataType::UInt64,
            true,
        )]));
        let publish = |members: Vec<u64>| {
            let expr = col("field_0").in_list(members.into_iter().map(lit).collect(), false);
            Predicate::to_physical_expr(&expr, &producer_schema).unwrap()
        };
        let key = Arc::new(Column::new("field_0", 0)) as Arc<dyn PhysicalExpr>;
        // The producer starts from `{1, 2}` and only ever tightens the membership below.
        let handle = Arc::new(DynamicFilterPhysicalExpr::new(
            vec![key],
            physical_lit(true),
        ));
        handle.update(publish(vec![1, 2])).unwrap();

        // A prefilter pass of three rows that snapshots the current generation.
        let new_context = || {
            let filter =
                PhysicalFilterContext::new_dynamic(&metadata, None, &read_format, &handle).unwrap();
            let snapshot = filter.capture_dynamic_snapshot();
            PrefilterContext {
                chunk: None,
                pk_filter: None,
                filters: Vec::new(),
                physical_filters: vec![filter],
                dynamic_snapshots: vec![snapshot],
                schema_version: metadata.schema_version,
                pk_cache_exprs: None,
                arrow_schema: read_format.arrow_schema().clone(),
                proven_simple_filters: Vec::new(),
            }
        };
        let mask_bits = |mask: BooleanBuffer| mask.iter().collect::<Vec<bool>>();
        let keep_all = BooleanBuffer::new_set(3);
        // `{1, 2}` keeps rows 1 and 2 of the three rows the pass read.
        let membership_12 = BooleanBuffer::from(vec![false, true, true]);

        let context = new_context();
        let committed = PrefilterMasks {
            static_mask: Some(keep_all.clone()),
            dynamic_masks: vec![(0, membership_12.clone())],
            rows: 3,
        }
        .commit(&context);
        assert_eq!(
            vec![false, true, true],
            mask_bits(committed.unwrap()),
            "a mask of the snapshotted generation is committed"
        );

        // Tightening `{1, 2}` to `{2}` supersedes the generation the pass snapshotted.
        handle.update(publish(vec![2])).unwrap();
        let committed = PrefilterMasks {
            static_mask: Some(keep_all.clone()),
            dynamic_masks: vec![(0, membership_12.clone())],
            rows: 3,
        }
        .commit(&context);
        assert_eq!(
            vec![true, true, true],
            mask_bits(committed.unwrap()),
            "the superseded mask must be dropped, not retained as a tightening"
        );

        // The next pass snapshots the tightened generation and prunes with it.
        let context = new_context();
        let committed = PrefilterMasks {
            static_mask: Some(keep_all),
            dynamic_masks: vec![(0, BooleanBuffer::from(vec![false, false, true]))],
            rows: 3,
        }
        .commit(&context);
        assert_eq!(vec![false, false, true], mask_bits(committed.unwrap()));
    }

    #[test]
    fn test_identity_row_selection_preserves_input() {
        let sparse = RowSelection::from(vec![
            RowSelector::skip(2),
            RowSelector::select(3),
            RowSelector::skip(1),
        ]);
        assert_eq!(identity_row_selection(&Some(sparse.clone()), 6), sparse);

        let empty = RowSelection::from(vec![]);
        assert_eq!(identity_row_selection(&Some(empty.clone()), 6), empty);
        assert_eq!(
            identity_row_selection(&None, 6),
            RowSelection::from(vec![RowSelector::select(6)])
        );
    }

    #[test]
    fn test_should_use_prefilter() {
        assert!(should_use_prefilter(1, 5, 6));
        assert!(!should_use_prefilter(1, 0, 1));
        assert!(!should_use_prefilter(1, 1, 2));
        assert!(!should_use_prefilter(4, 3, 7));
        assert!(should_use_prefilter(3, 3, 6));
    }

    #[test]
    fn test_build_bulk_filter_plan_classifies_filters_across_read_paths() {
        let metadata: RegionMetadataRef = Arc::new(sst_region_metadata_with_encoding(
            PrimaryKeyEncoding::Sparse,
        ));
        let legacy_read_format = FlatReadFormat::new(
            metadata.clone(),
            ReadColumns::new(metadata.column_metadatas.iter().map(|c| c.column_id)),
            None,
            "memtable",
            false,
        )
        .unwrap();
        assert!(!legacy_read_format.batch_has_raw_pk_columns());

        let plan = build_bulk_filter_plan(
            &legacy_read_format,
            Some(&Predicate::new(vec![
                col("tag_0").eq(lit("a")),
                col("field_0").gt(lit(1_u64)),
            ])),
        );
        assert_eq!(
            plan.pk_filters.as_ref().map(|filters| filters.len()),
            Some(1)
        );
        assert_eq!(
            remaining_simple_filter_columns(&plan.remaining_simple_filters),
            vec!["field_0"]
        );

        let metadata: RegionMetadataRef = Arc::new(sst_region_metadata());
        let raw_pk_read_format = FlatReadFormat::new(
            metadata.clone(),
            ReadColumns::new(metadata.column_metadatas.iter().map(|c| c.column_id)),
            None,
            "memtable",
            true,
        )
        .unwrap();
        assert!(raw_pk_read_format.batch_has_raw_pk_columns());

        let tag_only_plan = build_bulk_filter_plan(
            &raw_pk_read_format,
            Some(&Predicate::new(vec![col("tag_0").eq(lit("a"))])),
        );
        assert!(tag_only_plan.pk_filters.is_none());
        assert_eq!(
            remaining_simple_filter_columns(&tag_only_plan.remaining_simple_filters),
            vec!["tag_0"]
        );

        let field_only_plan = build_bulk_filter_plan(
            &raw_pk_read_format,
            Some(&Predicate::new(vec![col("field_0").gt(lit(1_u64))])),
        );
        assert!(field_only_plan.pk_filters.is_none());
        assert_eq!(
            remaining_simple_filter_columns(&field_only_plan.remaining_simple_filters),
            vec!["field_0"]
        );
    }

    #[test]
    fn test_skipping_fixed_columns_keeps_the_prefilter() {
        let metadata: RegionMetadataRef = Arc::new(sst_region_metadata());
        let field_0 = metadata.column_by_name("field_0").unwrap().column_id;
        let mut read_format = FlatReadFormat::new(
            metadata.clone(),
            ReadColumns::new([field_0]),
            None,
            "test",
            false,
        )
        .unwrap();
        read_format.skip_fixed_columns();
        assert!(!read_format.has_fixed_columns());

        let plan = build_reader_filter_plan(
            Some(&Predicate::new(vec![col("field_0").gt(lit(1_u64))])),
            None,
            PreFilterMode::All,
            true,
            false,
            true,
            &read_format,
            &build_primary_key_codec(metadata.as_ref()),
            &stats_metadata(&[vec![1]], None),
            None,
        );
        assert!(plan.prefilter_builder.is_some());
    }

    #[test]
    fn test_build_reader_filter_plan_classifies_filters_for_prefilter_modes() {
        let metadata: RegionMetadataRef = Arc::new(sst_region_metadata());
        let full_read_format = FlatReadFormat::new(
            metadata.clone(),
            ReadColumns::new(metadata.column_metadatas.iter().map(|c| c.column_id)),
            None,
            "test",
            true,
        )
        .unwrap();
        let codec = build_primary_key_codec(metadata.as_ref());

        let skip_fields_plan = build_reader_filter_plan(
            Some(&Predicate::new(vec![
                col("tag_0").eq(lit("a")),
                col("field_0").gt(lit(1_u64)),
            ])),
            None,
            PreFilterMode::SkipFields,
            true,
            false,
            true,
            &full_read_format,
            &codec,
            &stats_metadata(&[vec![1]], None),
            None,
        );
        assert!(skip_fields_plan.prefilter_builder.is_some());
        assert_eq!(
            remaining_simple_filter_columns(&skip_fields_plan.remaining_simple_filters),
            vec!["field_0"]
        );

        let postponed_time_plan = build_reader_filter_plan(
            Some(&Predicate::new(vec![
                col("tag_0").eq(lit("a")),
                col("field_0").gt(lit(1_u64)),
                col("ts").gt_eq(lit(ScalarValue::TimestampMillisecond(Some(1), None))),
            ])),
            None,
            PreFilterMode::SkipFields,
            true,
            true,
            true,
            &full_read_format,
            &codec,
            &stats_metadata(&[vec![1]], None),
            None,
        );
        assert!(postponed_time_plan.prefilter_builder.is_some());
        assert_eq!(
            remaining_simple_filter_columns(&postponed_time_plan.remaining_simple_filters),
            vec!["field_0", "ts"]
        );

        let postponed_time_only_plan = build_reader_filter_plan(
            Some(&Predicate::new(vec![col("ts").gt_eq(lit(
                ScalarValue::TimestampMillisecond(Some(1), None),
            ))])),
            None,
            PreFilterMode::All,
            true,
            true,
            true,
            &full_read_format,
            &codec,
            &stats_metadata(&[vec![1]], None),
            None,
        );
        assert!(postponed_time_only_plan.prefilter_builder.is_none());
        assert_eq!(
            remaining_simple_filter_columns(&postponed_time_only_plan.remaining_simple_filters),
            vec!["ts"]
        );

        let metric_metadata: RegionMetadataRef = Arc::new(sst_region_metadata_with_encoding(
            PrimaryKeyEncoding::Sparse,
        ));
        let field_0 = metric_metadata.column_by_name("field_0").unwrap().column_id;
        let ts = metric_metadata.time_index_column().column_id;
        let projected_read_format = FlatReadFormat::new(
            metric_metadata.clone(),
            ReadColumns::new([field_0, ts]),
            None,
            "test",
            true,
        )
        .unwrap();
        let metric_codec = build_primary_key_codec(metric_metadata.as_ref());
        let pk_prefilter_plan = build_reader_filter_plan(
            Some(&Predicate::new(vec![col("tag_0").eq(lit("a"))])),
            None,
            PreFilterMode::All,
            true,
            false,
            true,
            &projected_read_format,
            &metric_codec,
            &stats_metadata(&[vec![1]], None),
            None,
        );
        assert!(pk_prefilter_plan.prefilter_builder.is_some());
        assert!(
            pk_prefilter_plan
                .prefilter_builder
                .as_ref()
                .unwrap()
                .build_primary_key_filter()
                .is_some()
        );
        assert!(pk_prefilter_plan.remaining_simple_filters.is_empty());

        let disabled_plan = build_reader_filter_plan(
            Some(&Predicate::new(vec![
                col("tag_0").eq(lit("a")),
                col("field_0").gt(lit(1_u64)),
                col("ts").gt_eq(lit(ScalarValue::TimestampMillisecond(Some(1), None))),
            ])),
            None,
            PreFilterMode::All,
            false,
            true,
            true,
            &projected_read_format,
            &metric_codec,
            &stats_metadata(&[vec![1]], None),
            None,
        );
        assert!(disabled_plan.prefilter_builder.is_none());
        assert_eq!(
            remaining_simple_filter_columns(&disabled_plan.remaining_simple_filters),
            vec!["tag_0", "field_0", "ts"]
        );
    }

    /// Creates the dynamic filter a single-key `HashJoin` publishes for `members`.
    fn new_dynamic_field_filter(
        read_format: &FlatReadFormat,
        members: Vec<u64>,
    ) -> Arc<DynamicFilterPhysicalExpr> {
        let arrow_schema = read_format.arrow_schema();
        let key = Arc::new(Column::new("field_0", 0)) as Arc<dyn PhysicalExpr>;
        let handle = Arc::new(DynamicFilterPhysicalExpr::new(
            vec![key],
            Predicate::to_physical_expr(&lit(true), arrow_schema).unwrap(),
        ));
        let expr = col("field_0").in_list(members.into_iter().map(lit).collect(), false);
        handle
            .update(Predicate::to_physical_expr(&expr, arrow_schema).unwrap())
            .unwrap();
        handle
    }

    fn dynamic_filter_count(builder: &PrefilterContextBuilder) -> usize {
        builder
            .physical_filters
            .iter()
            .filter(|filter| filter.is_dynamic())
            .count()
    }

    /// A dynamic filter on a field column is admitted only where field pruning is safe.
    /// `SkipFields` preserves the dedup semantics of a multi-source `LastRow` /
    /// `LastNonNull` merge, so the dynamic filter must not prune fields there either.
    #[test]
    fn test_build_reader_filter_plan_gates_dynamic_filters_by_prefilter_mode() {
        let metadata: RegionMetadataRef = Arc::new(sst_region_metadata());
        let read_format = FlatReadFormat::new(
            metadata.clone(),
            ReadColumns::new(metadata.column_metadatas.iter().map(|c| c.column_id)),
            None,
            "test",
            true,
        )
        .unwrap();
        let codec = build_primary_key_codec(metadata.as_ref());
        let parquet_metadata = stats_metadata(&[vec![1]], None);
        let predicate = || {
            Predicate::with_dyn_filters(
                vec![],
                vec![new_dynamic_field_filter(&read_format, vec![1])],
            )
        };

        let all_plan = build_reader_filter_plan(
            Some(&predicate()),
            None,
            PreFilterMode::All,
            true,
            false,
            true,
            &read_format,
            &codec,
            &parquet_metadata,
            None,
        );
        assert_eq!(
            1,
            dynamic_filter_count(all_plan.prefilter_builder.as_ref().unwrap())
        );

        // The dynamic filter is the only prefilter candidate, and it is gated out.
        let skip_fields_plan = build_reader_filter_plan(
            Some(&predicate()),
            None,
            PreFilterMode::SkipFields,
            true,
            false,
            true,
            &read_format,
            &codec,
            &parquet_metadata,
            None,
        );
        assert!(skip_fields_plan.prefilter_builder.is_none());

        // With a tag filter the prefilter still runs, without the dynamic field filter.
        let skip_fields_plan = build_reader_filter_plan(
            Some(&Predicate::with_dyn_filters(
                vec![col("tag_0").eq(lit("a"))],
                vec![new_dynamic_field_filter(&read_format, vec![1])],
            )),
            None,
            PreFilterMode::SkipFields,
            true,
            false,
            true,
            &read_format,
            &codec,
            &parquet_metadata,
            None,
        );
        assert_eq!(
            0,
            dynamic_filter_count(skip_fields_plan.prefilter_builder.as_ref().unwrap())
        );

        // Disabled predicate prefiltering keeps dynamic filters on the normal path.
        let disabled_plan = build_reader_filter_plan(
            Some(&predicate()),
            None,
            PreFilterMode::All,
            false,
            false,
            true,
            &read_format,
            &codec,
            &parquet_metadata,
            None,
        );
        assert!(disabled_plan.prefilter_builder.is_none());
    }

    #[test]
    fn test_zoned_timestamp_literal_in_cast_is_not_cacheable() {
        let zoned = Expr::Literal(
            ScalarValue::TimestampSecond(Some(0), Some("UTC".into())),
            None,
        );
        let cast = Expr::Cast(datafusion_expr::expr::Cast::new(
            Box::new(zoned),
            DataType::Date32,
        ));
        assert!(!cacheable_prefilter_expr(
            &col("field_0").between(cast, lit(0))
        ));
    }

    #[test]
    fn test_filter_plan_stores_cache_exprs_only_when_enabled() {
        let metadata: RegionMetadataRef = Arc::new(sst_region_metadata_with_encoding(
            PrimaryKeyEncoding::Sparse,
        ));
        let read_format = FlatReadFormat::new(
            metadata.clone(),
            ReadColumns::new(metadata.column_metadatas.iter().map(|c| c.column_id)),
            None,
            "test",
            false,
        )
        .unwrap();
        let codec = build_primary_key_codec(metadata.as_ref());
        let predicate = Predicate::new(vec![
            col("tag_0").eq(lit("a")),
            col("field_0").gt(lit(1_u64)),
            col("field_0").in_list(vec![lit(5_u64)], true),
        ]);
        for enabled in [false, true] {
            let plan = build_reader_filter_plan(
                Some(&predicate),
                None,
                PreFilterMode::All,
                true,
                false,
                enabled,
                &read_format,
                &codec,
                &stats_metadata(&[vec![1]], None),
                None,
            );
            let builder = plan.prefilter_builder.unwrap();
            assert_eq!(builder.pk_cache_exprs.is_some(), enabled);
            assert_eq!(builder.filters.len(), 1);
            assert_eq!(builder.filters[0].cache_expr().is_some(), enabled);
            assert_eq!(builder.physical_filters.len(), 1);
            assert_eq!(builder.physical_filters[0].cache_expr().is_some(), enabled);
            if enabled {
                let context = builder.build(0);
                for (planned, row_group, expected) in [
                    (
                        builder.filters[0].cache_expr().unwrap(),
                        context.filters[0].cache_expr().unwrap(),
                        &predicate.exprs()[1],
                    ),
                    (
                        builder.physical_filters[0].cache_expr().unwrap(),
                        context.physical_filters[0].cache_expr().unwrap(),
                        &predicate.exprs()[2],
                    ),
                ] {
                    assert_eq!(planned.as_ref(), expected);
                    assert!(Arc::ptr_eq(planned, row_group));
                }
            }
        }
    }

    #[test]
    fn test_timezone_timestamp_tag_bypasses_the_whole_pk_group() {
        use common_time::Timestamp;
        use datatypes::schema::ColumnSchema;
        use datatypes::value::ValueRef;
        use mito_codec::row_converter::{DensePrimaryKeyCodec, PrimaryKeyCodecExt};
        use store_api::metadata::ColumnMetadata;
        use store_api::storage::RegionId;

        let metadata = Arc::new({
            let mut builder = RegionMetadataBuilder::new(RegionId::new(0, 0));
            for (name, data_type, semantic_type, column_id) in [
                (
                    "tag_0",
                    ConcreteDataType::timestamp_second_datatype(),
                    SemanticType::Tag,
                    0,
                ),
                (
                    "tag_1",
                    ConcreteDataType::string_datatype(),
                    SemanticType::Tag,
                    1,
                ),
                (
                    "field_0",
                    ConcreteDataType::uint64_datatype(),
                    SemanticType::Field,
                    2,
                ),
                (
                    "ts",
                    ConcreteDataType::timestamp_millisecond_datatype(),
                    SemanticType::Timestamp,
                    3,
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
            builder.primary_key(vec![0, 1]);
            builder.build().unwrap()
        });
        let file_schema = crate::sst::to_flat_sst_arrow_schema(
            &metadata,
            &crate::sst::FlatSchemaOptions {
                raw_pk_columns: false,
                ..Default::default()
            },
        );
        let read_format = FlatReadFormat::new(
            metadata.clone(),
            ReadColumns::new(metadata.column_metadatas.iter().map(|c| c.column_id)),
            Some(file_schema),
            "test",
            false,
        )
        .unwrap();
        let codec = build_primary_key_codec(metadata.as_ref());
        let parquet_meta = stats_metadata(&[vec![1]], None);
        let timestamp = col("tag_0").eq(Expr::Literal(
            ScalarValue::TimestampSecond(Some(0), Some("UTC".into())),
            None,
        ));
        let normal = col("tag_1").eq(lit("x"));
        let sibling = col("field_0").gt(lit(0_u64));
        let matcher = |predicates| {
            let plan = build_reader_filter_plan(
                Some(&Predicate::new(predicates)),
                None,
                PreFilterMode::All,
                true,
                false,
                true,
                &read_format,
                &codec,
                &parquet_meta,
                None,
            );
            plan.prefilter_builder.unwrap()
        };
        let regular = matcher(vec![normal.clone()]);
        assert!(regular.pk_cache_exprs.is_some());
        for predicates in [
            vec![timestamp.clone(), normal.clone(), sibling.clone()],
            vec![normal.clone(), timestamp.clone(), sibling.clone()],
        ] {
            let builder = matcher(predicates);
            assert!(builder.pk_cache_exprs.is_none());
            assert_eq!(builder.pk_filters.as_ref().unwrap().len(), 2);
            assert_eq!(builder.filters.len(), 1);
            assert!(builder.filters[0].cache_expr().is_some());
            let mut context = builder.build(0);
            assert!(context.pk_filter.is_some());
            let encode = |timestamp| {
                DensePrimaryKeyCodec::new(&metadata)
                    .encode(
                        [
                            ValueRef::Timestamp(Timestamp::new_second(timestamp)),
                            ValueRef::String("x"),
                        ]
                        .into_iter(),
                    )
                    .unwrap()
            };
            assert!(
                context
                    .pk_filter
                    .as_mut()
                    .unwrap()
                    .matches(&encode(0))
                    .unwrap()
            );
            assert!(
                !context
                    .pk_filter
                    .as_mut()
                    .unwrap()
                    .matches(&encode(1))
                    .unwrap()
            );
        }
    }

    #[test]
    fn test_pk_filter_exprs_are_stable_under_expr_order() {
        let metadata: RegionMetadataRef = Arc::new(sst_region_metadata_with_encoding(
            PrimaryKeyEncoding::Sparse,
        ));
        let read_format = FlatReadFormat::new(
            metadata.clone(),
            ReadColumns::new(metadata.column_metadatas.iter().map(|c| c.column_id)),
            None,
            "test",
            false,
        )
        .unwrap();
        let codec = build_primary_key_codec(metadata.as_ref());

        let expr_a = col("tag_0").eq(lit("a"));
        let expr_b = col("tag_1").eq(lit("x"));
        let plan_ab = build_reader_filter_plan(
            Some(&Predicate::new(vec![expr_a.clone(), expr_b.clone()])),
            None,
            PreFilterMode::All,
            true,
            false,
            true,
            &read_format,
            &codec,
            &stats_metadata(&[vec![1]], None),
            None,
        );
        let plan_b_a = build_reader_filter_plan(
            Some(&Predicate::new(vec![expr_b.clone(), expr_a.clone()])),
            None,
            PreFilterMode::All,
            true,
            false,
            true,
            &read_format,
            &codec,
            &stats_metadata(&[vec![1]], None),
            None,
        );

        let builder_ab = plan_ab.prefilter_builder.unwrap();
        let builder_b_a = plan_b_a.prefilter_builder.unwrap();
        let exprs_ab = builder_ab.pk_cache_exprs.clone();
        let exprs_b_a = builder_b_a.pk_cache_exprs.clone();
        assert_eq!(exprs_ab, exprs_b_a);
        let cache = crate::cache::CacheManager::builder()
            .prefilter_result_cache_size(4096)
            .build();
        let file_id = store_api::storage::FileId::random();
        let key_ab = PrefilterKey::new(file_id, 0, None, 1, exprs_ab.clone().unwrap());
        let reversed_key = PrefilterKey::new(file_id, 0, None, 1, exprs_b_a.unwrap());
        cache.put_prefilter_result(key_ab, Arc::new(BooleanBuffer::new_set(1)));
        assert!(cache.get_prefilter_result(&reversed_key).is_some());
        let exprs = exprs_ab.unwrap();
        assert_eq!(exprs.len(), 2);
        assert!(exprs.iter().any(|expr| expr.as_ref() == &expr_a));
        assert!(exprs.iter().any(|expr| expr.as_ref() == &expr_b));
        assert!(builder_ab.build(0).pk_filter.is_some());
    }

    #[test]
    fn test_eval_simple_filter_mask_uses_flat_tag_columns_directly() {
        let metadata: RegionMetadataRef = Arc::new(sst_region_metadata());
        let filters = new_simple_filter_contexts(&metadata, &[col("tag_0").eq(lit("a"))]);
        let batch = new_record_batch_with_custom_sequence(&["a", "x"], 0, 4, 1);

        let mask = eval_simple_filter_mask(&batch, &filters[0], "test").unwrap();
        assert_eq!(mask.count_set_bits(), 4);
    }

    #[test]
    fn test_eval_simple_filter_mask_errors_on_missing_selected_column() {
        let metadata: RegionMetadataRef = Arc::new(sst_region_metadata());
        let filters = new_simple_filter_contexts(&metadata, &[col("tag_0").eq(lit("a"))]);
        let pk = new_primary_key(&["a", "x"]);
        let batch = new_raw_batch(&[pk.as_slice()], &[10]);

        let err = eval_simple_filter_mask(&batch, &filters[0], "test").unwrap_err();
        let err = err.to_string();
        assert!(err.contains("Prefilter column"));
        assert!(err.contains("tag_0"));
    }

    #[test]
    fn test_eval_physical_filter_mask_evaluates_physical_filters() {
        let metadata: RegionMetadataRef =
            Arc::new(sst_region_metadata_with_encoding(PrimaryKeyEncoding::Dense));
        let read_format = FlatReadFormat::new(
            metadata.clone(),
            ReadColumns::new(metadata.column_metadatas.iter().map(|c| c.column_id)),
            None,
            "test",
            false,
        )
        .unwrap();
        let expr = col("field_0").in_list(vec![lit(11_u64)], false);
        let physical_filters = new_physical_filter_contexts(&metadata, &read_format, &[expr]);
        let pk = new_primary_key(&["a", "x"]);
        let batch = new_raw_batch(&[pk.as_slice(), pk.as_slice(), pk.as_slice()], &[9, 10, 11]);

        let filter = physical_filters[0].filter().unwrap();
        let mask = evaluate_physical_mask(&batch, &physical_filters[0], filter, "test").unwrap();
        assert_eq!(mask.count_set_bits(), 1);
    }

    /// The producer's input schema, where `field_0` is its fourth column rather than the
    /// only column of a prefilter batch.
    fn producer_schema(field_type: DataType) -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("tag_0", DataType::Utf8, true),
            Field::new("tag_1", DataType::Utf8, true),
            Field::new("ts", DataType::UInt64, true),
            Field::new("field_0", field_type, true),
        ]))
    }

    fn full_read_format(metadata: &RegionMetadataRef) -> FlatReadFormat {
        FlatReadFormat::new(
            metadata.clone(),
            ReadColumns::new(metadata.column_metadatas.iter().map(|c| c.column_id)),
            None,
            "test",
            false,
        )
        .unwrap()
    }

    /// Evaluates a producer-owned dynamic filter over `batch` both ways: as a prefilter
    /// mask, and as the live `batch_filter` that runs above the scan.
    ///
    /// `batch` carries the filter column plus a `row` column holding row indexes, so the
    /// rows the upper filter keeps come back as values. Both evaluations see the same
    /// rows, so the returned row lists are directly comparable.
    fn prefilter_and_upper_rows(
        metadata: &RegionMetadataRef,
        read_format: &FlatReadFormat,
        producer_schema: &SchemaRef,
        published: &Expr,
        batch: &RecordBatch,
    ) -> (Vec<usize>, Vec<usize>) {
        let key = Arc::new(Column::new("field_0", 3)) as Arc<dyn PhysicalExpr>;
        let handle = Arc::new(DynamicFilterPhysicalExpr::new(
            vec![key],
            Predicate::to_physical_expr(&lit(true), producer_schema).unwrap(),
        ));
        handle
            .update(Predicate::to_physical_expr(published, producer_schema).unwrap())
            .unwrap();
        let filter_ctx =
            PhysicalFilterContext::new_dynamic(metadata, None, read_format, &handle).unwrap();
        let snapshot = filter_ctx.capture_dynamic_snapshot().unwrap();

        let mask = evaluate_physical_mask(batch, &filter_ctx, &snapshot.expr, "test").unwrap();
        let prefilter_rows = mask
            .iter()
            .enumerate()
            .filter_map(|(row, keep)| keep.then_some(row))
            .collect::<Vec<_>>();

        let filtered = batch_filter(batch, &snapshot.expr).unwrap();
        let upper_rows = filtered
            .column(1)
            .as_any()
            .downcast_ref::<UInt64Array>()
            .unwrap()
            .values()
            .iter()
            .map(|row| *row as usize)
            .collect::<Vec<_>>();

        (prefilter_rows, upper_rows)
    }

    /// A batch of `field_0` values plus a `row` column holding their indexes.
    fn indexed_batch(field: ArrayRef, data_type: DataType) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![
            Field::new("field_0", data_type, true),
            Field::new("row", DataType::UInt64, false),
        ]));
        let rows = Arc::new(UInt64Array::from_iter_values(0..field.len() as u64)) as ArrayRef;
        RecordBatch::try_new(schema, vec![field, rows]).unwrap()
    }

    /// A bare `col IN (...)` leaves a NULL comparison UNKNOWN, and the prefilter must
    /// reject that row exactly like the live filter above the scan: it adds no NULL guard
    /// of its own, because the producer owns the NULL semantics of its expression.
    #[test]
    fn test_dynamic_filter_mask_matches_upper_filter_for_nullable_bare_in() {
        let metadata: RegionMetadataRef = Arc::new(sst_region_metadata());
        let read_format = full_read_format(&metadata);
        let published = col("field_0").in_list(vec![lit(1_u64), lit(3_u64)], false);
        // Row 1 is NULL, and `NULL IN (1, 3)` is neither a member nor a non-member.
        let batch = indexed_batch(
            Arc::new(UInt64Array::from(vec![Some(1), None, Some(2), Some(3)])) as ArrayRef,
            DataType::UInt64,
        );

        let (prefilter_rows, upper_rows) = prefilter_and_upper_rows(
            &metadata,
            &read_format,
            &producer_schema(DataType::UInt64),
            &published,
            &batch,
        );

        assert_eq!(vec![0, 3], prefilter_rows);
        assert_eq!(
            prefilter_rows, upper_rows,
            "the prefilter must keep exactly the rows the upper filter keeps"
        );
    }

    /// Float membership compares with a total order, so `NaN` is a member of a list that
    /// holds `NaN` while `-0.0` is not a member of a list that holds `0.0`. The prefilter
    /// must reproduce those semantics exactly, which it can only do by evaluating the
    /// producer's whole expression instead of substituting an IEEE `==` or a re-derived
    /// comparison.
    #[test]
    fn test_dynamic_filter_mask_matches_upper_filter_for_float_nan_membership() {
        let metadata = metadata_with_field_type(ConcreteDataType::float64_datatype());
        let read_format = full_read_format(&metadata);
        let published = col("field_0").in_list(vec![lit(0.0_f64), lit(f64::NAN)], false);
        // Rows: `0.0` and `NaN` are members, `-0.0` is not (total order, not IEEE `==`),
        // and the NULL row is UNKNOWN.
        let batch = indexed_batch(
            Arc::new(Float64Array::from(vec![
                Some(0.0),
                Some(-0.0),
                Some(f64::NAN),
                None,
            ])) as ArrayRef,
            DataType::Float64,
        );
        let unlisted = indexed_batch(
            Arc::new(Float64Array::from(vec![
                Some(1.5),
                Some(f64::NAN),
                Some(0.0),
                None,
            ])) as ArrayRef,
            DataType::Float64,
        );

        let (prefilter_rows, upper_rows) = prefilter_and_upper_rows(
            &metadata,
            &read_format,
            &producer_schema(DataType::Float64),
            &published,
            &batch,
        );

        assert_eq!(
            prefilter_rows, upper_rows,
            "the prefilter must keep exactly the rows the upper filter keeps"
        );
        assert_eq!(vec![0, 2], prefilter_rows);

        let (unlisted_prefilter_rows, unlisted_upper_rows) = prefilter_and_upper_rows(
            &metadata,
            &read_format,
            &producer_schema(DataType::Float64),
            &published,
            &unlisted,
        );
        assert_eq!(
            unlisted_prefilter_rows, unlisted_upper_rows,
            "the prefilter must keep exactly the rows the upper filter keeps"
        );
        assert_eq!(vec![1, 2], unlisted_prefilter_rows);
    }

    #[test]
    fn test_eval_pk_group_mask_finds_pk_column_by_name() {
        let metadata = Arc::new(sst_region_metadata());
        let filters = Arc::new(new_test_filters(&[col("tag_0").eq(lit("a"))]));
        let mut pk_filter = Some(Box::new(CachedPrimaryKeyFilter::new(
            build_primary_key_codec(metadata.as_ref()).primary_key_filter(&metadata, filters),
        )) as Box<dyn PrimaryKeyFilter>);
        let pk_a = new_primary_key(&["a", "x"]);
        let pk_b = new_primary_key(&["b", "x"]);
        let batch = new_prefilter_batch(
            &[
                pk_a.as_slice(),
                pk_a.as_slice(),
                pk_b.as_slice(),
                pk_b.as_slice(),
            ],
            &[10, 11, 12, 13],
        );

        let mask = primary_key_filter_mask(&batch, pk_filter.as_mut().unwrap().as_mut()).unwrap();

        assert_eq!(mask.count_set_bits(), 2);
    }

    #[test]
    fn test_eval_pk_group_mask_handles_binary_pk_column() {
        let metadata = Arc::new(sst_region_metadata());
        let filters = Arc::new(new_test_filters(&[col("tag_0").eq(lit("a"))]));
        let mut pk_filter = Some(Box::new(CachedPrimaryKeyFilter::new(
            build_primary_key_codec(metadata.as_ref()).primary_key_filter(&metadata, filters),
        )) as Box<dyn PrimaryKeyFilter>);
        let pk_a = new_primary_key(&["a", "x"]);
        let pk_b = new_primary_key(&["b", "x"]);
        let batch = new_prefilter_batch_binary_pk(
            &[
                pk_a.as_slice(),
                pk_a.as_slice(),
                pk_b.as_slice(),
                pk_b.as_slice(),
            ],
            &[10, 11, 12, 13],
        );

        let mask = primary_key_filter_mask(&batch, pk_filter.as_mut().unwrap().as_mut()).unwrap();

        assert_eq!(mask.count_set_bits(), 2);
    }
}
