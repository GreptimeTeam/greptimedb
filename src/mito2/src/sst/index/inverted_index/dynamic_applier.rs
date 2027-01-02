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

//! Live-handle dynamic filter to inverted-index prefilter.
//!
//! The static inverted-index applier freezes its predicates when the scan opens. This
//! module adds a *separate* applier that keeps the scan's [`Predicate`] alive, re-reads
//! its dynamic filters for every SST file, and translates a newly published filter into
//! inverted-index predicates through the ordinary [`InvertedIndexApplierBuilder`]. Its
//! row selection is intersected with, and never replaces, the static selection.
//!
//! Positive `IN`/`=` conjuncts on one directly indexed tag are extracted from the
//! top-level `AND`; unsupported conjuncts such as bounds are skipped and `OR` and `NOT`
//! are never entered. A partitioned join publishes a routed
//! `CASE hash%N WHEN i THEN bounds AND IN (...) ELSE false END`: when every `THEN`
//! branch yields a necessary membership set on the same tag (or is an explicit `false`)
//! and `ELSE` is an explicit `false`, the union of the branch sets is a necessary
//! condition. Missing or non-false `ELSE`, NULL literals, mixed columns, empty branch
//! sets, over-budget unions and unsupported branches decline. A null-preserving
//! `key IS NULL OR CASE` wrapper is declined because `OR` is never entered.
//!
//! When several handles target different directly indexed tags, the applier keeps the
//! first column with admissible atoms and drops the others; the retained column's
//! per-file NULL guard still applies. When no conjunct is admitted the translation
//! declines; there is no membership-size gate. Each translation is a pruning hint,
//! intersected with the static selection and never cached in the shared result cache.
//! Nullable tags require per-file zero-NULL statistics.
//!
//! A `STRING` primary-key tag is read as `Dictionary(UInt32, Utf8)`. A join against a
//! plain `Utf8` key therefore binds through the lossless `CAST(column AS Utf8)`, and a
//! join against another dictionary tag publishes `Dictionary(UInt32, Utf8)` literals;
//! both reduce to the same logical `Utf8` atom, so the guarded column keeps its identity,
//! its declared `String` type and its per-file guards. Every other cast declines.
//!
//! Handles whose declared column this applier cannot index are not tracked at all: the
//! handles of one predicate are top-level conjuncts, so e.g. the TopK filter that
//! `ORDER BY ... LIMIT` publishes on the time index next to a join's membership cannot
//! change the translation, while it republishes on every batch.
//!
//! Clearing the predicate's live filters removes them for the next file; a later
//! publication changes the filter vector identity and is translated on the next file.

use std::collections::HashSet;
#[cfg(test)]
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};

use api::v1::SemanticType;
use common_telemetry::warn;
use datafusion::physical_expr::utils::collect_columns;
use datafusion::physical_plan::PhysicalExpr;
use datafusion::physical_plan::expressions::{
    BinaryExpr, CaseExpr, CastExpr, Column as PhysicalColumn, DynamicFilterPhysicalExpr,
    InListExpr, Literal,
};
use datafusion_common::{Column as LogicalColumn, ScalarValue};
use datafusion_expr::expr::InList;
use datafusion_expr::{Expr, Operator};
use datatypes::arrow::array::{Array, UInt64Array};
use datatypes::arrow::datatypes::{DataType as ArrowDataType, Schema, SchemaRef};
use datatypes::data_type::ConcreteDataType;
use futures::future::{BoxFuture, FutureExt, Shared};
use index::inverted_index::search::index_apply::ApplyOutput;
use object_store::ObjectStore;
use parquet::file::metadata::ParquetMetaData;
use puffin::puffin_manager::cache::PuffinMetadataCacheRef;
use store_api::metadata::{ColumnMetadata, RegionMetadata, RegionMetadataRef};
use store_api::region_request::PathType;
use store_api::storage::ColumnId;
use table::predicate::Predicate;

use crate::cache::file_cache::FileCacheRef;
use crate::cache::index::inverted_index::InvertedIndexCacheRef;
use crate::metrics::DYNAMIC_INDEX_FILTER_TOTAL;
use crate::sst::file::RegionIndexId;
use crate::sst::index::inverted_index::applier::builder::InvertedIndexApplierBuilder;
use crate::sst::index::inverted_index::applier::{
    InvertedIndexApplier, InvertedIndexApplyMetrics, SstApplyPlan,
};
use crate::sst::index::puffin_manager::PuffinManagerFactory;
use crate::sst::parquet::flat_format::FlatReadFormat;
use crate::sst::parquet::format::StatValues;

/// Approves a stable, positive single-column membership publication.
///
/// The in-tree join publishes one completed membership of build keys as a pruning hint;
/// `IN`/`=` shape plus the existing stable-generation and NULL guards are sufficient for
/// that producer. Shape alone does not prove monotonicity or completeness for arbitrary
/// external producers; such producers must obey the pruning-only contract of `Predicate`.
///
/// Returns the name of the single column the producer declares this filter depends on.
fn approved_dynamic_column(
    handle: &DynamicFilterPhysicalExpr,
    expr: &Arc<dyn PhysicalExpr>,
    output_schema: &Schema,
) -> Option<String> {
    let column = declared_column_name(handle, output_schema)?;
    // Physical columns are index-authoritative. Validate both the handle's
    // declared children and its remapped current expression against the actual
    // scan output, not the wider internal read schema.
    if !handle
        .children()
        .iter()
        .all(|child| columns_match_schema(child, output_schema))
        || !columns_match_schema(expr, output_schema)
    {
        return None;
    }
    Some(column)
}

/// Everything the dynamic applier needs to rebuild an [`InvertedIndexApplier`] when the
/// producer publishes a new filter.
pub(crate) struct DynamicInvertedIndexConfig {
    /// Directory of the table.
    pub(crate) table_dir: String,
    /// Path type for generating file paths.
    pub(crate) path_type: PathType,
    /// Object store of the region files.
    pub(crate) store: ObjectStore,
    /// Puffin manager factory for index files.
    pub(crate) puffin_manager_factory: PuffinManagerFactory,
    /// File cache, if enabled.
    pub(crate) file_cache: Option<FileCacheRef>,
    /// Whether a file cache miss may queue a download into the file cache.
    pub(crate) download_on_miss: bool,
    /// Inverted index cache, if enabled.
    pub(crate) inverted_index_cache: Option<InvertedIndexCacheRef>,
    /// Puffin metadata cache, if enabled.
    pub(crate) puffin_metadata_cache: Option<PuffinMetadataCacheRef>,
    /// Latest metadata of the region. Columns are resolved by name here.
    pub(crate) metadata: RegionMetadataRef,
    /// Projected scan output schema to which the producer's physical columns bind.
    pub(crate) output_schema: SchemaRef,
    /// Column ids with a column-level inverted index.
    pub(crate) indexed_column_ids: HashSet<ColumnId>,
    /// The scan's predicate, whose dynamic filters are read live.
    pub(crate) predicate: Predicate,
}

/// The single tag column a dynamic filter is guarded on.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct GuardedColumn {
    /// Name of the column in the latest region metadata.
    pub(crate) name: String,
    /// Id of the column in the latest region metadata.
    pub(crate) column_id: ColumnId,
    /// Declared concrete type of the column.
    pub(crate) data_type: ConcreteDataType,
    /// Whether the column admits NULLs.
    pub(crate) nullable: bool,
}

/// The atoms admitted by [`admit_dynamic_filters`].
#[derive(Debug, Clone)]
pub(crate) struct AdmittedFilters {
    /// Logical atoms for [`InvertedIndexApplierBuilder`].
    pub(crate) atoms: Vec<Expr>,
    /// The single guarded column.
    pub(crate) column: GuardedColumn,
}

/// Counters of one dynamic applier, i.e. of one scan.
///
/// Only tests read them; `DYNAMIC_INDEX_FILTER_TOTAL` records production decisions.
#[cfg(test)]
#[derive(Debug, Default)]
pub(crate) struct DynamicIndexCounters {
    applied_files: AtomicUsize,
    declined_files: AtomicUsize,
    failed_files: AtomicUsize,
    translations: AtomicUsize,
    builds: AtomicUsize,
    fail_next_build: std::sync::atomic::AtomicBool,
}

/// Point-in-time copy of [`DynamicIndexCounters`].
#[cfg(test)]
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(crate) struct DynamicIndexStats {
    /// Files where the dynamic index pruned rows.
    pub(crate) applied_files: usize,
    /// Files where the dynamic index declined (no pruning).
    pub(crate) declined_files: usize,
    /// Files where applying the index failed (no pruning).
    pub(crate) failed_files: usize,
    /// Number of filter translations (one per generation change).
    pub(crate) translations: usize,
    /// Number of single-flight translation builds started.
    pub(crate) builds: usize,
}

#[cfg(test)]
impl DynamicIndexCounters {
    fn snapshot(&self) -> DynamicIndexStats {
        DynamicIndexStats {
            applied_files: self.applied_files.load(Ordering::Relaxed),
            declined_files: self.declined_files.load(Ordering::Relaxed),
            failed_files: self.failed_files.load(Ordering::Relaxed),
            translations: self.translations.load(Ordering::Relaxed),
            builds: self.builds.load(Ordering::Relaxed),
        }
    }
}

/// A translated filter set: the applier built from it and the column it guards.
#[derive(Clone)]
struct TranslatedFilters {
    applier: Arc<InvertedIndexApplier>,
    column: GuardedColumn,
}

/// Result shared by every file waiting for the same publication.
#[derive(Clone)]
enum TranslationOutcome {
    Ready(Arc<TranslatedFilters>),
    Declined,
    Failed,
}

type SharedTranslation = Shared<BoxFuture<'static, TranslationOutcome>>;

/// State shared by the files of one scan.
#[derive(Default)]
struct TranslationState {
    /// Identity of the dynamic filter vector `current` was built from.
    filters: Option<Arc<Vec<Arc<DynamicFilterPhysicalExpr>>>>,
    /// Tracked handles of that vector: their index and the generation of `current`.
    tracked: Vec<(usize, u64)>,
    /// One shared in-flight or completed translation for this publication.
    current: Option<SharedTranslation>,
}

/// Applies live dynamic filters with the inverted index, per SST file.
///
/// One applier belongs to one scan: it caches the translation of the last observed filter
/// generation and never shares it across scans or through the index result cache.
pub(crate) struct DynamicInvertedIndexApplier {
    config: Arc<DynamicInvertedIndexConfig>,
    state: Mutex<TranslationState>,
    #[cfg(test)]
    counters: Arc<DynamicIndexCounters>,
}

impl DynamicInvertedIndexApplier {
    /// Creates an applier for one scan.
    pub(crate) fn new(config: DynamicInvertedIndexConfig) -> Self {
        Self {
            config: Arc::new(config),
            state: Mutex::new(TranslationState::default()),
            #[cfg(test)]
            counters: Arc::new(DynamicIndexCounters::default()),
        }
    }

    /// Returns the counters of this applier.
    #[cfg(test)]
    pub(crate) fn stats(&self) -> DynamicIndexStats {
        self.counters.snapshot()
    }

    /// Returns the tracked generations of the last translation, for tests.
    #[cfg(test)]
    pub(crate) fn generation_for_test(&self) -> Vec<u64> {
        self.lock_state()
            .tracked
            .iter()
            .map(|(_, generation)| *generation)
            .collect()
    }

    /// Plans and applies the dynamic filter against one SST file.
    ///
    /// Returns `None` whenever the dynamic path declines this file: no dynamic filter, an
    /// unstable publication, a rejected shape, a failed guard, an unknown index or an
    /// index error. Callers then keep the static selection, which keeps every row the
    /// dynamic filter would have kept.
    pub(crate) async fn apply(
        &self,
        read_format: &FlatReadFormat,
        parquet_meta: &ParquetMetaData,
        file_id: RegionIndexId,
        file_size_hint: Option<u64>,
        metrics: Option<&mut InvertedIndexApplyMetrics>,
    ) -> Option<ApplyOutput> {
        if self.config.predicate.dyn_filters().is_empty() {
            return None;
        }
        DYNAMIC_INDEX_FILTER_TOTAL
            .with_label_values(&["inverted", "offered"])
            .inc();
        let Some((plan, applier)) = self.plan_for_file(read_format, parquet_meta).await else {
            DYNAMIC_INDEX_FILTER_TOTAL
                .with_label_values(&["inverted", "declined"])
                .inc();
            return None;
        };

        let result = applier
            .apply_dynamic(file_id, file_size_hint, &plan.index_applier, metrics)
            .await;

        match result {
            Ok(output)
                if output.total_row_count != parquet_meta.file_metadata().num_rows() as usize =>
            {
                #[cfg(test)]
                self.counters.declined_files.fetch_add(1, Ordering::Relaxed);
                DYNAMIC_INDEX_FILTER_TOTAL
                    .with_label_values(&["inverted", "declined"])
                    .inc();
                warn!(
                    "Ignore dynamic inverted index with mismatched row count, file_id: {:?}, index_row_count: {}, parquet_row_count: {}",
                    file_id,
                    output.total_row_count,
                    parquet_meta.file_metadata().num_rows(),
                );
                None
            }
            Ok(output) => {
                #[cfg(test)]
                self.counters.applied_files.fetch_add(1, Ordering::Relaxed);
                DYNAMIC_INDEX_FILTER_TOTAL
                    .with_label_values(&["inverted", "applied"])
                    .inc();
                Some(output)
            }
            Err(err) => {
                // Fail open: an index error must not drop rows.
                #[cfg(test)]
                self.counters.failed_files.fetch_add(1, Ordering::Relaxed);
                DYNAMIC_INDEX_FILTER_TOTAL
                    .with_label_values(&["inverted", "declined"])
                    .inc();
                warn!(
                    err;
                    "Failed to apply dynamic inverted index, keep all rows. region: {}, file: {}",
                    file_id.region_id(),
                    file_id.file_id(),
                );
                None
            }
        }
    }

    /// Builds the dynamic apply plan of one file, or declines.
    async fn plan_for_file(
        &self,
        read_format: &FlatReadFormat,
        parquet_meta: &ParquetMetaData,
    ) -> Option<(SstApplyPlan, Arc<InvertedIndexApplier>)> {
        let filters = self.config.predicate.dyn_filters();
        if filters.is_empty() {
            return None;
        }
        let tracked = eligible_dynamic_filters(
            &filters,
            &self.config.metadata,
            &self.config.indexed_column_ids,
            &self.config.output_schema,
        );
        // No handle can contribute an atom, e.g. only the TopK filter on the time index.
        if tracked.is_empty() {
            #[cfg(test)]
            self.counters.declined_files.fetch_add(1, Ordering::Relaxed);
            return None;
        }

        // Pruner workers are async query-runtime tasks. Membership translation and
        // N-value encoding can be expensive, so the first file schedules them on the
        // blocking query pool. A shared future over the build's join handle gives the
        // other files the same result without holding a std mutex during the build or an
        // await. The filter vector identity and tracked generations are the cache key.
        let (shared, retired) = {
            let mut state = self.lock_state();
            // Do not replace a newer publication with a snapshot captured by an older
            // concurrent file. Recheck after the blocking build as well.
            if !self.publication_is_current(&filters, &tracked) {
                #[cfg(test)]
                self.counters.declined_files.fetch_add(1, Ordering::Relaxed);
                return None;
            }
            // Untracked handles are excluded from `tracked`, so their publications do not
            // rebuild the translation; a new handle still changes the vector identity.
            let changed = state
                .filters
                .as_ref()
                .is_none_or(|old| !Arc::ptr_eq(old, &filters))
                || state.tracked != tracked;
            let retired = if changed {
                let config = Arc::clone(&self.config);
                #[cfg(test)]
                let counters = Arc::clone(&self.counters);
                let build_filters = Arc::clone(&filters);
                let build_tracked = tracked.clone();
                #[cfg(test)]
                counters.builds.fetch_add(1, Ordering::Relaxed);
                let task = common_runtime::spawn_blocking_query(move || {
                    build_translation(
                        &config,
                        #[cfg(test)]
                        &counters,
                        &build_filters,
                        &build_tracked,
                    )
                });
                let next = async move {
                    match task.await {
                        Ok(result) => result,
                        Err(err) => {
                            warn!(err; "Dynamic inverted index translation task failed");
                            TranslationOutcome::Failed
                        }
                    }
                }
                .boxed()
                .shared();
                state.filters = Some(Arc::clone(&filters));
                state.tracked = tracked.clone();
                state.current.replace(next)
            } else {
                None
            };
            let shared = state.current.as_ref()?.clone();
            (shared, retired)
        };

        // The displaced translation can own the last applier. Its gauge drop is O(1),
        // but freeing the predicate map and the final deep Arc is linear. Retire it off
        // the translation-state lock and off the query worker.
        if let Some(retired) = retired {
            common_runtime::spawn_blocking_query(move || drop(retired));
        }

        let result = shared.await;
        if !self.publication_is_current(&filters, &tracked) {
            #[cfg(test)]
            self.counters.declined_files.fetch_add(1, Ordering::Relaxed);
            return None;
        }
        let translated = match result {
            TranslationOutcome::Ready(translated) => translated,
            TranslationOutcome::Declined => {
                #[cfg(test)]
                self.counters.declined_files.fetch_add(1, Ordering::Relaxed);
                return None;
            }
            TranslationOutcome::Failed => {
                #[cfg(test)]
                self.counters.failed_files.fetch_add(1, Ordering::Relaxed);
                return None;
            }
        };

        let sst_metadata = read_format.metadata();
        if !guards_pass(&translated.column, sst_metadata, read_format, parquet_meta) {
            #[cfg(test)]
            self.counters.declined_files.fetch_add(1, Ordering::Relaxed);
            return None;
        }
        let Ok(Some(plan)) = translated.applier.plan_for_sst(sst_metadata) else {
            #[cfg(test)]
            self.counters.declined_files.fetch_add(1, Ordering::Relaxed);
            return None;
        };
        Some((plan, Arc::clone(&translated.applier)))
    }

    /// Returns true if `filters` is still the published vector and every tracked handle
    /// still carries the generation this file captured.
    ///
    /// Untracked handles are deliberately ignored: they cannot change the translation,
    /// while a TopK filter republishes whenever it tightens its threshold.
    fn publication_is_current(
        &self,
        filters: &Arc<Vec<Arc<DynamicFilterPhysicalExpr>>>,
        tracked: &[(usize, u64)],
    ) -> bool {
        Arc::ptr_eq(filters, &self.config.predicate.dyn_filters())
            && tracked.iter().all(|(index, generation)| {
                filters
                    .get(*index)
                    .is_some_and(|handle| handle.snapshot_generation() == *generation)
            })
    }

    fn lock_state(&self) -> MutexGuard<'_, TranslationState> {
        // A poisoned lock only means some other file panicked. The dynamic path fails open
        // by declining every row it cannot reason about, so recovering the state is safe.
        self.state.lock().unwrap_or_else(|err| err.into_inner())
    }
}

/// Runs on the query blocking pool, never while holding the translation-state mutex.
fn build_translation(
    config: &DynamicInvertedIndexConfig,
    #[cfg(test)] counters: &DynamicIndexCounters,
    filters: &[Arc<DynamicFilterPhysicalExpr>],
    tracked: &[(usize, u64)],
) -> TranslationOutcome {
    #[cfg(test)]
    if counters.fail_next_build.swap(false, Ordering::Relaxed) {
        return TranslationOutcome::Failed;
    }
    // `current()` may remap and clone a large physical InList tree on its first
    // read of a generation. Keep that work on the blocking pool too.
    let mut declared_columns = Vec::with_capacity(tracked.len());
    let mut exprs = Vec::with_capacity(tracked.len());
    for &(index, expected) in tracked {
        let handle = &filters[index];
        let Some((generation, expr)) = stable_publication(handle) else {
            return TranslationOutcome::Declined;
        };
        if generation != expected {
            return TranslationOutcome::Declined;
        }
        let Some(column) = approved_dynamic_column(handle, &expr, &config.output_schema) else {
            return TranslationOutcome::Declined;
        };
        declared_columns.push(column);
        exprs.push(expr);
    }
    let Some(admitted) = admit_dynamic_filters(
        &config.metadata,
        &config.indexed_column_ids,
        &config.output_schema,
        &exprs,
    ) else {
        return TranslationOutcome::Declined;
    };
    // The admitted column must be one the producer declared on a tracked handle; other
    // handles' columns are deliberately dropped.
    if !declared_columns.contains(&admitted.column.name) {
        return TranslationOutcome::Declined;
    }
    let applier = match build_applier(config, &admitted.atoms) {
        Ok(Some(applier)) => applier,
        Ok(None) => return TranslationOutcome::Failed,
        Err(err) => {
            warn!(err; "Failed to build dynamic inverted index translation");
            return TranslationOutcome::Failed;
        }
    };
    #[cfg(test)]
    counters.translations.fetch_add(1, Ordering::Relaxed);
    TranslationOutcome::Ready(Arc::new(TranslatedFilters {
        applier: Arc::new(applier),
        column: admitted.column,
    }))
}

/// Reads one dynamic filter with a stable generation.
///
/// Returns `None` when the producer published a new expression while it was read, or when
/// the expression cannot be read at all.
fn stable_publication(
    handle: &Arc<DynamicFilterPhysicalExpr>,
) -> Option<(u64, Arc<dyn PhysicalExpr>)> {
    let before = handle.snapshot_generation();
    let expr = handle.current().ok()?;
    let after = handle.snapshot_generation();
    if before != after {
        return None;
    }
    Some((before, expr))
}

/// Check physical column indexes and names against the projected scan output.
fn columns_match_schema(expr: &Arc<dyn PhysicalExpr>, schema: &Schema) -> bool {
    collect_columns(expr).iter().all(|column| {
        schema
            .fields()
            .get(column.index())
            .is_some_and(|field| field.name() == column.name())
    })
}

/// Returns the single column the dynamic filter declares it depends on.
///
/// The declared children are the producer's probe keys, e.g. `CAST(column AS Utf8)` over a
/// dictionary-encoded tag. A publication that declares no column, more than one column, or
/// a shape this applier cannot unwrap declines.
fn declared_column_name(handle: &DynamicFilterPhysicalExpr, schema: &Schema) -> Option<String> {
    let children = handle.children();
    if children.len() != 1 {
        return None;
    }
    physical_tag_column(children[0], schema)
}

/// Returns the handles this applier tracks, i.e. those that can carry an admitted atom.
///
/// The handles of one predicate are top-level conjuncts, so a handle that declares a
/// column this applier cannot index cannot change the translation either: dropping it
/// keeps every admitted atom a necessary condition, while a TopK filter, which republishes
/// on every batch, could otherwise rebuild or decline the translation per file.
fn eligible_dynamic_filters(
    filters: &[Arc<DynamicFilterPhysicalExpr>],
    metadata: &RegionMetadata,
    indexed_column_ids: &HashSet<ColumnId>,
    schema: &Schema,
) -> Vec<(usize, u64)> {
    filters
        .iter()
        .enumerate()
        .filter(|(_, handle)| {
            declared_column_name(handle, schema).is_some_and(|name| {
                metadata
                    .column_by_name(&name)
                    .is_some_and(|column| is_eligible_tag(column, indexed_column_ids))
            })
        })
        .map(|(index, handle)| (index, handle.snapshot_generation()))
        .collect()
}

/// Returns true if `column` is a tag this applier can index directly.
fn is_eligible_tag(column: &ColumnMetadata, indexed_column_ids: &HashSet<ColumnId>) -> bool {
    column.semantic_type == SemanticType::Tag
        && column.column_schema.is_inverted_indexed()
        && indexed_column_ids.contains(&column.column_id)
        && matches!(
            column.column_schema.data_type,
            ConcreteDataType::String(_) | ConcreteDataType::Int64(_)
        )
}

/// Collects the positive `IN`/`=` atoms among the top-level `AND` conjuncts.
///
/// Unsupported conjuncts are skipped whole, so every admitted atom is a necessary condition
/// of the full conjunctive filter. The traversal does not descend into `OR`, `NOT` or
/// comparisons.
fn collect_atoms(expr: &Arc<dyn PhysicalExpr>, schema: &Schema, out: &mut Vec<(String, Expr)>) {
    if let Some(binary) = expr.downcast_ref::<BinaryExpr>()
        && *binary.op() == Operator::And
    {
        collect_atoms(binary.left(), schema, out);
        collect_atoms(binary.right(), schema, out);
        return;
    }
    if let Some(atom) = translate_conjunct(expr, schema) {
        out.push(atom);
    }
}

/// Translates one admitted physical atom back to the equivalent logical expression.
///
/// Returns the referenced column name and the logical atom. Every other shape is
/// unsupported.
fn translate_conjunct(expr: &Arc<dyn PhysicalExpr>, schema: &Schema) -> Option<(String, Expr)> {
    if let Some(case) = expr.downcast_ref::<CaseExpr>() {
        return translate_case(case, schema);
    }
    if let Some(in_list) = expr.downcast_ref::<InListExpr>() {
        if in_list.negated() || in_list.list().is_empty() {
            return None;
        }
        let name = physical_tag_column(in_list.expr(), schema)?;
        let mut list = Vec::with_capacity(in_list.list().len());
        for item in in_list.list() {
            list.push(Expr::Literal(nonnull_literal(item)?, None));
        }
        let atom = Expr::InList(InList {
            expr: Box::new(logical_column(&name)),
            list,
            negated: false,
        });
        return Some((name, atom));
    }

    let binary = expr.downcast_ref::<BinaryExpr>()?;
    let op = *binary.op();

    if op == Operator::Eq {
        // `col = lit` or `lit = col`: the physical shape decides, not the operand order.
        if let (Some(name), Some(value)) = (
            physical_tag_column(binary.left(), schema),
            nonnull_literal(binary.right()),
        ) {
            let atom = logical_column(&name).eq(Expr::Literal(value, None));
            return Some((name, atom));
        }
        if let (Some(value), Some(name)) = (
            nonnull_literal(binary.left()),
            physical_tag_column(binary.right(), schema),
        ) {
            let atom = logical_column(&name).eq(Expr::Literal(value, None));
            return Some((name, atom));
        }
        return None;
    }

    // Range expressions are deliberately declined by this index.
    None
}

fn logical_column(name: &str) -> Expr {
    Expr::Column(LogicalColumn::new_unqualified(name))
}

/// Maximum number of distinct literals one partitioned `CASE` union may contribute.
///
/// A union is all-or-nothing: past this budget the translation declines instead of keeping
/// a subset of the branch values, which could prune matching rows.
const MAX_CASE_UNION_VALUES: usize = 4096;

/// Translates a partitioned join's routed `CASE` into one necessary membership atom.
///
/// Every `THEN` branch must be an explicit `false` or yield a positive `IN`/`=` set on
/// the same tag column, and `ELSE` must be an explicit `false`. The union of the branch
/// sets is then a necessary condition of the `CASE` being true. Missing or non-false
/// `ELSE`, NULL or non-literal values, mixed columns, an empty branch set or a union over
/// [`MAX_CASE_UNION_VALUES`] decline; an unsupported branch, including one the producer
/// widened to `true` after retaining it over its payload budget, declines the whole CASE.
fn translate_case(case: &CaseExpr, schema: &Schema) -> Option<(String, Expr)> {
    let else_expr = case.else_expr()?;
    if !is_bool_literal(else_expr, false) {
        return None;
    }
    let branches = case.when_then_expr();
    if branches.is_empty() {
        return None;
    }

    let mut column_name: Option<String> = None;
    let mut values: Vec<ScalarValue> = Vec::new();
    let mut seen: HashSet<ScalarValue> = HashSet::new();
    for (_, then_expr) in branches {
        if is_bool_literal(then_expr, false) {
            continue;
        }
        let mut branch_atoms = Vec::new();
        collect_atoms(then_expr, schema, &mut branch_atoms);
        if branch_atoms.is_empty() {
            return None;
        }
        let mut branch_values: Option<Vec<ScalarValue>> = None;
        for (name, atom) in branch_atoms {
            match &column_name {
                Some(existing) if existing != &name => return None,
                Some(_) => {}
                None => column_name = Some(name.clone()),
            }
            let literals = logical_atom_values(&atom)?;
            branch_values = Some(match branch_values {
                None => literals,
                Some(previous) => {
                    let current: HashSet<ScalarValue> = literals.into_iter().collect();
                    previous
                        .into_iter()
                        .filter(|value| current.contains(value))
                        .collect()
                }
            });
        }
        let branch_values = branch_values?;
        if branch_values.is_empty() {
            return None;
        }
        for value in branch_values {
            if !seen.insert(value.clone()) {
                continue;
            }
            if values.len() >= MAX_CASE_UNION_VALUES {
                return None;
            }
            values.push(value);
        }
    }

    let name = column_name?;
    if values.is_empty() {
        return None;
    }
    let atom = Expr::InList(InList {
        expr: Box::new(logical_column(&name)),
        list: values
            .into_iter()
            .map(|value| Expr::Literal(value, None))
            .collect(),
        negated: false,
    });
    Some((name, atom))
}

/// Returns true if `expr` is the boolean literal `expected`.
fn is_bool_literal(expr: &Arc<dyn PhysicalExpr>, expected: bool) -> bool {
    expr.downcast_ref::<Literal>()
        .is_some_and(|literal| literal.value() == &ScalarValue::Boolean(Some(expected)))
}

/// Returns the literal values of a logical `IN`/`=` atom.
fn logical_atom_values(atom: &Expr) -> Option<Vec<ScalarValue>> {
    let values = match atom {
        Expr::InList(in_list) if !in_list.negated => in_list
            .list
            .iter()
            .map(|item| match item {
                Expr::Literal(value, _) => Some(value.clone()),
                _ => None,
            })
            .collect::<Option<Vec<_>>>()?,
        Expr::BinaryExpr(binary) if binary.op == Operator::Eq => match &*binary.right {
            Expr::Literal(value, _) => vec![value.clone()],
            _ => return None,
        },
        _ => return None,
    };
    (!values.is_empty()).then_some(values)
}

/// Returns the name of the tag column `expr` addresses.
///
/// A flat-format scan reads a `STRING` primary-key tag as `Dictionary(UInt32, Utf8)`, so a
/// join against a plain `Utf8` key binds through `CAST(column AS Utf8)`. That cast is the
/// only accepted wrapper: decoding exactly the dictionary the output schema declares is
/// lossless, which keeps the column's identity and its declared `String` type usable.
/// Every other cast — another target, another source type, a nested cast, or a column the
/// output schema does not type as that dictionary — declines.
fn physical_tag_column(expr: &Arc<dyn PhysicalExpr>, schema: &Schema) -> Option<String> {
    if let Some(column) = expr.downcast_ref::<PhysicalColumn>() {
        return Some(column.name().to_string());
    }
    let cast = expr.downcast_ref::<CastExpr>()?;
    if *cast.cast_type() != ArrowDataType::Utf8 {
        return None;
    }
    let column = cast.expr().downcast_ref::<PhysicalColumn>()?;
    let field = schema.fields().get(column.index())?;
    if field.name() != column.name() {
        return None;
    }
    if !matches!(
        field.data_type(),
        ArrowDataType::Dictionary(key, value)
            if **key == ArrowDataType::UInt32 && **value == ArrowDataType::Utf8
    ) {
        return None;
    }
    Some(column.name().to_string())
}

/// Returns the value of a non-NULL literal atom.
///
/// A membership published against a dictionary-encoded tag carries
/// `Dictionary(UInt32, Utf8)` scalars whose value is the decoded string; unwrapping exactly
/// that pair is lossless and yields the same logical atom as the plain `Utf8` publication.
fn nonnull_literal(expr: &Arc<dyn PhysicalExpr>) -> Option<ScalarValue> {
    let literal = expr.downcast_ref::<Literal>()?;
    let value = literal.value();
    if value.is_null() {
        return None;
    }
    match value {
        ScalarValue::Dictionary(key, value)
            if **key == ArrowDataType::UInt32 && matches!(**value, ScalarValue::Utf8(Some(_))) =>
        {
            Some((**value).clone())
        }
        _ => Some(value.clone()),
    }
}

/// Admits the dynamic filters of phase 1 and translates them to logical atoms.
///
/// Extracts positive, top-level-conjunct `IN` lists and equalities over one direct tag
/// column, including the union of a partitioned `CASE`. Unsupported conjuncts are skipped
/// whole and `OR`/`NOT` are never entered. A dictionary-encoded `STRING` tag is reached
/// through its lossless dictionary-to-`Utf8` cast and its dictionary literals, which
/// normalize to the declared `String` type; every other cast declines. When handles target
/// different columns, the first column with admissible atoms is kept and the others are
/// dropped. A publication with no admitted conjunct or a literal whose concrete type is
/// not exactly the column's declared `String`/`Int64` type declines.
pub(crate) fn admit_dynamic_filters(
    metadata: &RegionMetadata,
    indexed_column_ids: &HashSet<ColumnId>,
    output_schema: &Schema,
    filters: &[Arc<dyn PhysicalExpr>],
) -> Option<AdmittedFilters> {
    let mut pairs = Vec::new();
    for filter in filters {
        collect_atoms(filter, output_schema, &mut pairs);
    }

    // Keep the first-seen column order so the retained column is deterministic.
    let mut column_names: Vec<String> = Vec::new();
    for (name, _) in &pairs {
        if !column_names.iter().any(|existing| existing == name) {
            column_names.push(name.clone());
        }
    }
    for name in column_names {
        let atoms = pairs
            .iter()
            .filter(|(column, _)| column == &name)
            .map(|(_, atom)| atom.clone());
        if let Some(admitted) = admit_column(metadata, indexed_column_ids, &name, atoms) {
            return Some(admitted);
        }
    }
    None
}

/// Admits one candidate column's atoms, applying its eligibility and type guards.
fn admit_column(
    metadata: &RegionMetadata,
    indexed_column_ids: &HashSet<ColumnId>,
    name: &str,
    atoms: impl Iterator<Item = Expr>,
) -> Option<AdmittedFilters> {
    // Resolve by name in the latest metadata.
    let column = metadata.column_by_name(name)?;
    if !is_eligible_tag(column, indexed_column_ids) {
        return None;
    }
    let data_type = column.column_schema.data_type.clone();
    let mut admitted = Vec::new();
    for atom in atoms {
        // Every literal must carry exactly the declared type: no float on an integer
        // column, and the dictionary literals were already unwrapped to the declared
        // string type.
        if !atom_literals_match(&atom, &data_type) {
            return None;
        }
        admitted.push(atom);
    }
    if admitted.is_empty() {
        return None;
    }
    Some(AdmittedFilters {
        atoms: admitted,
        column: GuardedColumn {
            name: name.to_string(),
            column_id: column.column_id,
            data_type,
            nullable: column.column_schema.is_nullable(),
        },
    })
}

/// Returns true if every literal of `atom` has exactly the type of the guarded column.
fn atom_literals_match(atom: &Expr, data_type: &ConcreteDataType) -> bool {
    let literals: Vec<&ScalarValue> = match atom {
        Expr::InList(in_list) => in_list
            .list
            .iter()
            .filter_map(|item| match item {
                Expr::Literal(value, _) => Some(value),
                _ => None,
            })
            .collect(),
        Expr::BinaryExpr(binary) if binary.op == Operator::Eq => match &*binary.right {
            Expr::Literal(value, _) => vec![value],
            _ => return false,
        },
        _ => return false,
    };
    if literals.is_empty() {
        return false;
    }
    literals.into_iter().all(|value| {
        matches!(
            (value, data_type),
            (ScalarValue::Utf8(Some(_)), ConcreteDataType::String(_))
                | (ScalarValue::Int64(Some(_)), ConcreteDataType::Int64(_))
        )
    })
}

/// Checks that the file still carries the guarded column with the same name and type, and
/// that a nullable guarded column has no NULL in this file.
fn guards_pass(
    column: &GuardedColumn,
    sst_metadata: &RegionMetadata,
    read_format: &FlatReadFormat,
    parquet_meta: &ParquetMetaData,
) -> bool {
    // The predicate addresses the column by its latest name; a renamed column in this file
    // would make the name-addressed guard meaningless.
    let Some(sst_column) = sst_metadata.column_by_id(column.column_id) else {
        return false;
    };
    if sst_column.column_schema.name != column.name {
        return false;
    }
    // Type drift between the latest metadata and this file: the encoded keys would not
    // match the file's values.
    if sst_column.column_schema.data_type != column.data_type {
        return false;
    }
    if sst_column.semantic_type != SemanticType::Tag {
        return false;
    }

    // The index only stores non-NULL values, so a nullable tag needs a per-file proof.
    (!column.nullable && !sst_column.column_schema.is_nullable())
        || file_has_no_nulls(read_format, parquet_meta, column.column_id)
}

/// Returns true if every row group of the file proves `null_count == 0` for `column_id`.
///
/// UNKNOWN DOES NOT COUNT AS ZERO: a missing column or missing statistics declines.
pub(crate) fn file_has_no_nulls(
    read_format: &FlatReadFormat,
    parquet_meta: &ParquetMetaData,
    column_id: ColumnId,
) -> bool {
    let StatValues::Values(values) = read_format.null_counts(parquet_meta.row_groups(), column_id)
    else {
        return false;
    };
    let Some(values) = values.as_any().downcast_ref::<UInt64Array>() else {
        return false;
    };
    values.null_count() == 0 && values.values().iter().all(|count| *count == 0)
}

#[cfg(test)]
#[path = "dynamic_applier_test.rs"]
mod tests;

/// Builds the index applier of the admitted atoms.
///
/// Any encode error declines: the caller keeps the static selection.
fn build_applier(
    config: &DynamicInvertedIndexConfig,
    atoms: &[Expr],
) -> crate::error::Result<Option<InvertedIndexApplier>> {
    InvertedIndexApplierBuilder::new(
        config.table_dir.clone(),
        config.path_type,
        config.store.clone(),
        &config.metadata,
        config.indexed_column_ids.clone(),
        config.puffin_manager_factory.clone(),
    )
    .with_file_cache(config.file_cache.clone(), config.download_on_miss)
    .with_inverted_index_cache(config.inverted_index_cache.clone())
    .with_puffin_metadata_cache(config.puffin_metadata_cache.clone())
    .build(atoms)
}
