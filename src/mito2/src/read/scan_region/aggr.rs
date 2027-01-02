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

//! Answers aggregates of a scan from manifest and SST statistics instead of
//! scanning SST rows.

pub mod overlap;

use std::collections::{BTreeSet, HashMap, HashSet};
use std::hash::{DefaultHasher, Hash, Hasher};
use std::sync::Arc;

use common_base::term_token::has_whole_edge_tokens;
use common_telemetry::{debug, warn};
use common_time::Timestamp;
use common_time::range::TimestampRange;
use common_time::timestamp::TimeUnit;
use datafusion_common::ScalarValue;
use datafusion_expr::{Expr, Operator};
use datatypes::arrow::datatypes::DataType as ArrowDataType;
use datatypes::data_type::DataType;
use datatypes::schema::FulltextBackend;
use datatypes::value::{Value, timestamp_to_scalar_value};
use futures::future::BoxFuture;
use futures::{FutureExt, StreamExt, TryStreamExt};
use mito_codec::row_converter::{
    DensePrimaryKeyCodec, PrimaryKeyCodec, PrimaryKeyCodecExt, SortField, build_primary_key_codec,
};
use parquet::file::metadata::{PageIndexPolicy, ParquetMetaData};
use roaring::RoaringBitmap;
use store_api::codec::PrimaryKeyEncoding;
use store_api::metadata::{ColumnMetadata, RegionMetadata};
use store_api::metric_engine_consts::DATA_SCHEMA_TABLE_ID_COLUMN_NAME;
use store_api::region_engine::{ExactColumnStats, ExactValueStat, MetadataAggrStats};
use store_api::storage::{ColumnId, ColumnStatFlags, FileId, MetadataAggrHint, ScanRequest};
use tokio::sync::OnceCell;

use crate::access_layer::AccessLayerRef;
use crate::cache::{CacheStrategy, CachedSstMeta};
use crate::read::scan_region::aggr::overlap::{Extent, find_overlaps};
use crate::read::scan_region::{ScanInput, TermSelectionPlan, request_preserves_rows};
use crate::sst::file::{FileHandle, IndexType};
use crate::sst::index::fulltext_index::FULLTEXT_NATIVE_VERSION;
use crate::sst::index::fulltext_index::applier::{FulltextIndexApplierRef, is_native_token};
use crate::sst::parquet::metadata::{
    extract_primary_key_range, extract_time_range, has_deduped_sst_marker, has_only_puts,
};
use crate::sst::parquet::reader::{ProvenRows, TermFileMetrics, TimeTopKSelection};

/// Maximum SST footers missing from the decoded and compact memory caches
/// that one metadata aggregation pass can fetch during planning.
const MAX_COLD_FOOTER_READS: usize = 128;

/// What the manifest and SST statistics prove about a hinted metadata
/// aggregation scan.
pub(crate) enum MetadataAggr {
    /// The whole scan's statistics are proven without reading SST rows.
    Exact(MetadataAggrStats),
    /// Some files are exact; the rest of the sources must still be scanned.
    Split(StatisticsSplitPlan),
    /// No statistics. Indexes into `ScanInput::files` of the files whose
    /// postings failed to count the term filters.
    Uncounted(Vec<usize>),
}

/// Disjoint source sets for an exact part and a residual scan of one read view.
pub(crate) struct StatisticsSplitPlan {
    /// Proven metadata statistics of the files whose rows are all yielded
    /// exactly once, without other sources.
    pub(crate) stats: MetadataAggrStats,
    /// Indexes into `ScanInput::files` of the other files intersecting the query
    /// time range. Memtable ranges always stay in the residual scan.
    pub(crate) remaining_file_indices: Vec<usize>,
    /// Indexes of the remaining files whose postings failed to count the term
    /// filters. The residual scan reads them without trying the postings again.
    pub(crate) uncounted_file_indices: Vec<usize>,
    /// Term selection of the residual scan, over the remaining files only.
    pub(crate) term_selection: Option<Box<TermSelectionPlan>>,
    /// How native postings counted the term filters, if the scan has them.
    pub(crate) term_count: Option<TermFileMetrics>,
}

/// Classifies sources once. Candidates whose footers are read verify physical
/// row counts and bounds; non-append candidates also prove file-local
/// uniqueness and the absence of deletes.
pub(crate) async fn prepare(
    input: &ScanInput,
    request: &ScanRequest,
    hint: &MetadataAggrHint,
    allow_partial: bool,
) -> Option<MetadataAggr> {
    prepare_with_cold_footer_budget(input, request, hint, allow_partial, MAX_COLD_FOOTER_READS)
        .await
}

async fn prepare_with_cold_footer_budget(
    input: &ScanInput,
    request: &ScanRequest,
    hint: &MetadataAggrHint,
    allow_partial: bool,
    max_cold_footer_reads: usize,
) -> Option<MetadataAggr> {
    let time_flags = validate_hint(input.region_metadata(), hint)?;
    if !allow_partial && !input.memtables.is_empty() {
        return None;
    }
    let classification = classify(input, request, allow_partial)?;
    // Postings count rows, not the time bounds of the selected rows.
    if classification.terms.is_some() && time_flags.is_some() {
        return None;
    }
    if !allow_partial && !classification.remaining.is_empty() {
        return None;
    }
    if classification.exact.is_empty()
        && (!classification.remaining.is_empty() || !input.memtables.is_empty())
    {
        return None;
    }
    if input.append_mode && request.filters.is_empty() && time_flags.is_none() {
        return resolve(input, classification, time_flags, allow_partial, false);
    }
    let mut classification = classification;
    let check_overlap =
        !input.append_mode && classification.exact.len() + classification.remaining.len() > 1;
    if check_overlap {
        verify_residual_bounds(input, &classification.remaining).await?;
    }
    let check_keys = classification.key_filter || check_overlap;
    let time_id = input.region_metadata().time_index_column().column_id;
    let term_column = classification
        .terms
        .as_ref()
        .and_then(|terms| input.region_metadata().column_by_name(&terms.column))
        .map(|column| column.column_id);
    let mut proven = vec![false; classification.exact.len()];
    let mut cold_candidates = Vec::new();
    for (pos, &index) in classification.exact.iter().enumerate() {
        let file = &input.files[index];
        if let Some(sst) = input
            .cache_strategy
            .load_sst_meta_from_memory(file.file_id(), PageIndexPolicy::Skip)
            .await
        {
            proven[pos] = verify_candidate_sst(
                file,
                &sst,
                time_id,
                check_keys,
                input.append_mode,
                term_column,
            )
            .ok()?;
        } else if cold_candidates.len() < max_cold_footer_reads {
            cold_candidates.push((pos, file.clone()));
        } else if !allow_partial || (check_overlap && !input.can_manifest_prune_file(file)) {
            // A non-append split requires verified bounds for every residual
            // file that survives manifest pruning.
            return None;
        }
    }
    if !cold_candidates.is_empty() {
        let fetched: Vec<(usize, bool)> = futures::stream::iter(cold_candidates)
            .map(|(pos, file)| {
                let future = file_evidence(input, file, check_keys, term_column);
                async move { future.await.map(|ok| (pos, ok)) }
            })
            .buffered(input.max_concurrent_scan_files.max(1))
            .try_collect()
            .await
            .ok()?;
        for (pos, ok) in fetched {
            proven[pos] = ok;
        }
    }
    classification.retain_exact(input, &proven);
    let terms = classification.terms.take();
    if let Some(terms) = &terms {
        count_term_rows(input, &mut classification, terms).await?;
    }
    resolve(
        input,
        classification,
        time_flags,
        allow_partial,
        terms.is_some(),
    )
}

/// Replaces the manifest row counts of the exact files with the rows their
/// native postings select. Files whose postings cannot prove the count move
/// to the residual scan, which applies the full predicate.
async fn count_term_rows(
    input: &ScanInput,
    classification: &mut Classification,
    terms: &TermFormula,
) -> Option<()> {
    let column_id = input
        .region_metadata()
        .column_by_name(&terms.column)?
        .column_id;
    let applier = input.fulltext_index_appliers.iter().flatten().next();
    let counts: Vec<_> = futures::stream::iter(classification.exact.iter().copied())
        .map(|index| {
            let file = &input.files[index];
            let count = match applier {
                Some(applier) => {
                    let file_id = file.file_id();
                    let rows =
                        exact_term_rows(applier, &input.cache_strategy, file, column_id, terms);
                    async move {
                        match rows.await {
                            Ok(rows) => rows.map(|rows| rows.len()),
                            Err(err) => {
                                warn!(err; "Failed to count term postings of {file_id}");
                                None
                            }
                        }
                    }
                    .boxed()
                }
                None => futures::future::ready(None).boxed(),
            };
            count.map(move |count| (index, count))
        })
        .buffered(input.max_concurrent_scan_files.max(1))
        .collect()
        .await;
    let mut exact = Vec::with_capacity(counts.len());
    let mut exact_rows = 0usize;
    for (index, count) in counts {
        match count {
            Some(rows) => {
                exact_rows = exact_rows.checked_add(usize::try_from(rows).ok()?)?;
                exact.push(index);
            }
            None => {
                classification.remaining.push(index);
                classification.uncounted.push(index);
            }
        }
    }
    classification.exact = exact;
    classification.exact_rows = exact_rows;
    classification.remaining.sort_unstable();
    Some(())
}

/// Returns the rows of `file` that match `terms`, or `None` if its native
/// postings can't decide them. That verdict depends only on the file's index,
/// so it is cached: deciding a phrase may read the postings of all its words
/// only to give up. A stale or colliding entry only sends the file to the
/// residual scan, which applies the full predicate.
async fn exact_term_rows(
    applier: &FulltextIndexApplierRef,
    cache_strategy: &CacheStrategy,
    file: &FileHandle,
    column_id: ColumnId,
    terms: &TermFormula,
) -> crate::error::Result<Option<RoaringBitmap>> {
    let cache = cache_strategy.index_result_cache();
    let index_id = file.index_id();
    let file_id = index_id.file_id.file_id();
    let mut hasher = DefaultHasher::new();
    // A rebuild writes a new index version.
    (
        index_id.version,
        column_id,
        &terms.clauses,
        &terms.negatives,
    )
        .hash(&mut hasher);
    let key = hasher.finish();
    if let Some(cache) = cache
        && cache.has_undecided_terms(file_id, key).await
    {
        return Ok(None);
    }
    let rows = applier
        .exact_term_rows(
            index_id,
            Some(file.meta_ref().index_file_size()),
            file.num_rows(),
            column_id,
            &terms.clauses,
            &terms.negatives,
        )
        .await?;
    if rows.is_none()
        && let Some(cache) = cache
    {
        cache.put_undecided_terms(file_id, key).await;
    }
    Ok(rows)
}

/// Which files' native postings prove the rows matching a scan's term
/// filters. Each file is decided once, when a part of the split scan first
/// reads it, and both parts follow that decision. Selecting the rows per file
/// keeps the scan's row multiset only without deduplication across files.
/// The proven part reads without the term column, so no other filter may
/// read it (see [`selection_terms`]).
pub(crate) struct TermDecision {
    applier: FulltextIndexApplierRef,
    /// The text column the term filters read.
    column_id: ColumnId,
    /// The time index of the scan, checked against each file's footer.
    time_id: ColumnId,
    terms: TermFormula,
    access_layer: AccessLayerRef,
    cache_strategy: CacheStrategy,
    /// Files with a native index on the column; the others are never proven.
    files: Vec<FileHandle>,
    /// The decision of each of `files`. Kept for the whole scan and not
    /// charged to its memory; a roaring bitmap takes at most about one bit per
    /// row of its file.
    /// Per file, the proven rows, or `None` if the residual part reads it.
    rows: HashMap<FileId, OnceCell<Option<Arc<RoaringBitmap>>>>,
}

impl TermDecision {
    pub(crate) fn new(input: &ScanInput, request: &ScanRequest) -> Option<Self> {
        if !input.append_mode {
            return None;
        }
        let metadata = input.region_metadata();
        let terms = selection_terms(metadata, &request.filters)?;
        let column_id = metadata.column_by_name(&terms.column)?.column_id;
        let needs_positions = terms.has_phrase();
        let files: Vec<_> = input
            .files
            .iter()
            .filter(|file| has_column_fulltext_index(file, column_id, needs_positions))
            .cloned()
            .collect();
        if files.is_empty() {
            return None;
        }
        Some(Self {
            applier: input
                .fulltext_index_appliers
                .iter()
                .flatten()
                .next()?
                .clone(),
            column_id,
            time_id: metadata.time_index_column().column_id,
            terms,
            access_layer: input.access_layer.clone(),
            cache_strategy: input.cache_strategy.clone(),
            rows: files
                .iter()
                .map(|file| (file.file_id().file_id(), OnceCell::new()))
                .collect(),
            files,
        })
    }

    /// Leaves `files` to the residual part without reading their postings.
    /// Returns `None` if no file is left to decide.
    pub(crate) fn without(mut self, files: &HashSet<FileId>) -> Option<Self> {
        self.files
            .retain(|file| !files.contains(&file.file_id().file_id()));
        self.rows.retain(|file_id, _| !files.contains(file_id));
        (!self.files.is_empty()).then_some(self)
    }

    pub(crate) fn files(&self) -> &[FileHandle] {
        &self.files
    }

    /// Returns the proven rows of `file`, or `None` if the residual part
    /// reads it, including when its postings can't be read or its footer
    /// contradicts its manifest bounds.
    #[cfg(test)]
    pub(crate) async fn rows(&self, file: &FileHandle) -> Option<Arc<RoaringBitmap>> {
        self.decide(file).await?.clone()
    }

    async fn decide(&self, file: &FileHandle) -> Option<&Option<Arc<RoaringBitmap>>> {
        let cell = self.rows.get(&file.file_id().file_id())?;
        let decision = cell
            .get_or_init(|| async {
                // A proven or narrowed file is read with a row selection, which
                // loads the page index, so the footer read here brings it along.
                let footer = self
                    .access_layer
                    .read_sst(file.clone())
                    .cache(self.cache_strategy.clone())
                    .page_index_policy(PageIndexPolicy::Optional)
                    .read_statistics()
                    .await;
                match footer {
                    Ok(sst) => self.proven_rows(file, &sst).await,
                    Err(err) => {
                        warn!(err; "Failed to read footer of {}", file.file_id());
                        None
                    }
                }
            })
            .await;
        Some(decision)
    }

    async fn proven_rows(
        &self,
        file: &FileHandle,
        sst: &CachedSstMeta,
    ) -> Option<Arc<RoaringBitmap>> {
        // Top-K proves the other filters of a file from its manifest bounds,
        // which an older sst-replace can leave stale while a rebuild writes
        // correct postings.
        if !sst_has_string_column(sst, self.column_id)
            || !bounds_match(file, sst, self.time_id, true)
        {
            return None;
        }
        exact_term_rows(
            &self.applier,
            &self.cache_strategy,
            file,
            self.column_id,
            &self.terms,
        )
        .await
        .unwrap_or_else(|err| {
            warn!(err; "Failed to read term postings of {}", file.file_id());
            None
        })
        .map(Arc::new)
    }
}

/// Whether every row of `file` satisfies the scan's time range, partition
/// and the non-term `filters`.
fn rows_satisfy_filters(input: &ScanInput, filters: &AggrFilters, file: &FileHandle) -> bool {
    let (start, end) = file.time_range();
    input
        .time_range
        .as_ref()
        .is_none_or(|range| range.contains(&start) && range.contains(&end))
        && input.file_time_bounds_fit(file)
        && (input.region_partition_expr.is_none() || input.should_skip_region_partition(file))
        && filters.covers(file)
}

/// The proven rows of the files a time-index Top-K over term filters may
/// narrow. A file qualifies only if each of its rows satisfies the scan's
/// filters other than the terms, so every proven row satisfies them all.
pub(crate) struct TimeTopKRows {
    /// Proven rows of the files with a native index.
    decision: TermDecision,
    /// The files whose proven rows satisfy every filter of the scan.
    files: HashSet<FileId>,
    /// Number of rows the sort keeps.
    fetch: usize,
    /// Whether the sort keeps the latest rows rather than the earliest.
    descending: bool,
}

impl TimeTopKRows {
    pub(crate) fn new(input: &ScanInput, request: &ScanRequest) -> Option<Self> {
        let topk = request.time_topk?;
        if topk.fetch == 0 || !request_preserves_rows(request) {
            return None;
        }
        let filters = AggrFilters::new(input.region_metadata(), &request.filters)?;
        let decision = TermDecision::new(input, request)?;
        let files: HashSet<_> = decision
            .files()
            .iter()
            .filter(|file| rows_satisfy_filters(input, &filters, file))
            .map(|file| file.file_id().file_id())
            .collect();
        if files.is_empty() {
            return None;
        }
        Some(Self {
            decision,
            files,
            fetch: topk.fetch,
            descending: topk.descending,
        })
    }

    async fn select(&self, file: &FileHandle, metrics: &mut TermFileMetrics) -> FileSelection {
        let decision = match self.files.contains(&file.file_id().file_id()) {
            true => self.decision.decide(file).await,
            false => None,
        };
        let Some(decision) = decision else {
            return FileSelection::Read { rows: None };
        };
        match decision {
            Some(rows) => metrics.record_proven(rows),
            None => metrics.files_undecided += 1,
        }
        if decision.as_ref().is_some_and(|rows| rows.is_empty()) {
            return FileSelection::Skip;
        }
        let rows = match decision {
            Some(rows) if rows.len() > self.fetch as u64 => {
                Some(ProvenRows::TimeTopK(TimeTopKSelection {
                    rows: rows.clone(),
                    fetch: self.fetch,
                    descending: self.descending,
                }))
            }
            // Pruning ignores NOT and keeps the rows that have the words of a
            // phrase apart.
            Some(rows) if self.decision.terms.pruning_overreads() => {
                Some(ProvenRows::Exact(rows.clone()))
            }
            // Pruning reads no more than the proven rows of a formula of
            // single words, and keeps read-ahead and the lazy page index.
            _ => None,
        };
        FileSelection::Read { rows }
    }
}

/// How a scan input narrows the rows it reads of each file.
pub(crate) enum FileRows {
    /// The proven part of a term selection: reads only the proven rows of
    /// proven files.
    Proven(Arc<TermDecision>),
    /// The residual part of a term selection: reads every source except the
    /// proven files.
    Residual(Arc<TermDecision>),
    /// Reads, of the files a time-index Top-K narrows, only the rows it may
    /// keep.
    TimeTopK(Arc<TimeTopKRows>),
}

/// How a scan reads one file.
pub(crate) enum FileSelection {
    Skip,
    Read {
        /// The rows to read, or `None` for all of them.
        rows: Option<ProvenRows>,
    },
}

impl FileRows {
    /// Returns how to read `file`. Records a proven file only in the part
    /// that reads its proven rows, and an undecided one only in the part that
    /// scans it.
    pub(crate) async fn select(
        &self,
        file: &FileHandle,
        metrics: &mut TermFileMetrics,
    ) -> FileSelection {
        match self {
            FileRows::Proven(decision) => match decision.decide(file).await {
                Some(Some(rows)) => {
                    metrics.record_proven(rows);
                    FileSelection::Read {
                        rows: Some(ProvenRows::Exact(rows.clone())),
                    }
                }
                _ => FileSelection::Skip,
            },
            FileRows::Residual(decision) => match decision.decide(file).await {
                Some(Some(_)) => FileSelection::Skip,
                decision => {
                    if decision.is_some() {
                        metrics.files_undecided += 1;
                    }
                    FileSelection::Read { rows: None }
                }
            },
            FileRows::TimeTopK(topk) => topk.select(file, metrics).await,
        }
    }
}

/// Returns the column of the term filters whose rows `request` asks to select.
pub(crate) fn term_column(metadata: &RegionMetadata, request: &ScanRequest) -> Option<ColumnId> {
    // A row selector or limit applies to each branch on its own.
    if !request.select_term_rows
        || request.series_row_selector.is_some()
        || request.limit.is_some()
        || request.sst_min_sequence.is_some()
    {
        return None;
    }
    let terms = selection_terms(metadata, &request.filters)?;
    Some(metadata.column_by_name(&terms.column)?.column_id)
}

/// Returns the term clauses of `filters` whose rows postings can select.
/// Other conjuncts may be anything that doesn't read the term column.
fn selection_terms(metadata: &RegionMetadata, filters: &[Expr]) -> Option<TermFormula> {
    let mut conjuncts = Vec::new();
    for expr in filters {
        split_and(expr, &mut conjuncts);
    }
    let mut terms = TermFormula::default();
    let mut others = Vec::new();
    for expr in conjuncts {
        match term_clause(expr) {
            Some(clause) => terms.push(clause)?,
            None => others.push(expr),
        }
    }
    let terms = terms.checked(metadata)?;
    let mut columns = HashSet::new();
    for expr in others {
        datafusion_expr::utils::expr_to_columns(expr, &mut columns).ok()?;
    }
    columns
        .iter()
        .all(|column| column.name != terms.column)
        .then_some(terms)
}

/// Returns the conjuncts of `filters` other than the term filters that
/// postings answer.
pub(crate) fn without_term_filters(filters: &[Expr]) -> Vec<Expr> {
    let mut conjuncts = Vec::new();
    for expr in filters {
        split_and(expr, &mut conjuncts);
    }
    conjuncts
        .into_iter()
        .filter(|expr| term_clause(expr).is_none())
        .cloned()
        .collect()
}

/// Whether `request` asks for a row count that term postings can answer.
/// Only a scanner that consumes a statistics split can merge such a count
/// with the residual scan of the files and memtables the postings don't cover.
pub(crate) fn counts_term_rows(metadata: &RegionMetadata, request: &ScanRequest) -> bool {
    request.metadata_aggr_hint.as_ref().is_some_and(|hint| {
        hint.need_exact_rows && hint.required_columns.values().all(|flags| !flags.any())
    }) && AggrFilters::new(metadata, &request.filters)
        .is_some_and(|filters| filters.terms.is_some())
}

/// Validates that `hint` requests only statistics supported by this stage
/// (row counts and/or time-index extrema).
fn validate_hint(
    metadata: &RegionMetadata,
    hint: &MetadataAggrHint,
) -> Option<Option<ColumnStatFlags>> {
    if hint.is_empty() {
        return None;
    }
    let time_id = metadata.time_index_column().column_id;
    let mut time_flags = None;
    for (&column_id, &flags) in &hint.required_columns {
        if !flags.any() {
            continue;
        }
        if column_id != time_id {
            return None;
        }
        time_flags = Some(flags);
    }
    Some(time_flags)
}

/// Applies the footer evidence of the exact candidates.
///
/// A count that is not the scan's own row count, such as one over a filter
/// the scan does not fully apply, is only returned as a split; complete
/// statistics would be published as the scan's statistics.
fn resolve(
    input: &ScanInput,
    classification: Classification,
    time_flags: Option<ColumnStatFlags>,
    allow_partial: bool,
    split_only: bool,
) -> Option<MetadataAggr> {
    if !split_only && classification.remaining.is_empty() && input.memtables.is_empty() {
        let stats = build_stats(
            input,
            &classification.exact,
            classification.exact_rows,
            time_flags,
        )?;
        return Some(MetadataAggr::Exact(stats));
    }
    if !allow_partial || classification.exact.is_empty() {
        return (!classification.uncounted.is_empty())
            .then_some(MetadataAggr::Uncounted(classification.uncounted));
    }
    let stats = build_stats(
        input,
        &classification.exact,
        classification.exact_rows,
        time_flags,
    )?;
    Some(MetadataAggr::Split(StatisticsSplitPlan {
        stats,
        remaining_file_indices: classification.remaining,
        term_count: split_only.then_some(TermFileMetrics {
            files_proven: classification.exact.len(),
            rows_proven: classification.exact_rows,
            files_undecided: classification.uncounted.len(),
        }),
        uncounted_file_indices: classification.uncounted,
        term_selection: None,
    }))
}

/// Builds proven row-set and time-index statistics over `exact` files.
fn build_stats(
    input: &ScanInput,
    exact: &[usize],
    exact_rows: usize,
    time_flags: Option<ColumnStatFlags>,
) -> Option<MetadataAggrStats> {
    let mut columns = HashMap::new();
    if let Some(flags) = time_flags {
        let time_col = input.region_metadata().time_index_column();
        let unit = time_col.column_schema.data_type.as_timestamp()?.unit();
        let expected_arrow_type = time_col.column_schema.data_type.as_arrow_type();
        let col_stats = if exact.is_empty() {
            debug_assert_eq!(exact_rows, 0);
            ExactColumnStats {
                null_count: flags.null_count.then_some(0),
                min_value: if flags.min {
                    ExactValueStat::AllNull
                } else {
                    ExactValueStat::Absent
                },
                max_value: if flags.max {
                    ExactValueStat::AllNull
                } else {
                    ExactValueStat::Absent
                },
            }
        } else {
            let mut min_ts: Option<Timestamp> = None;
            let mut max_ts: Option<Timestamp> = None;
            for &index in exact {
                let (start, end) = input.files[index].time_range();
                let start = start.convert_to(unit)?;
                let end = end.convert_to(unit)?;
                if start > end {
                    return None;
                }
                min_ts = Some(min_ts.map_or(start, |cur| cur.min(start)));
                max_ts = Some(max_ts.map_or(end, |cur| cur.max(end)));
            }
            let min_scalar = timestamp_to_scalar_value(unit, Some(min_ts?.value()));
            let max_scalar = timestamp_to_scalar_value(unit, Some(max_ts?.value()));
            if min_scalar.data_type() != expected_arrow_type
                || max_scalar.data_type() != expected_arrow_type
            {
                return None;
            }
            ExactColumnStats {
                null_count: flags.null_count.then_some(0),
                min_value: if flags.min {
                    ExactValueStat::Value(min_scalar)
                } else {
                    ExactValueStat::Absent
                },
                max_value: if flags.max {
                    ExactValueStat::Value(max_scalar)
                } else {
                    ExactValueStat::Absent
                },
            }
        };
        columns.insert(time_col.column_id, col_stats);
    }
    Some(MetadataAggrStats {
        exact_rows: Some(exact_rows),
        columns,
    })
}

/// Reuses ordinary scan pruning for files the residual cannot read. For files
/// it can read, a stale bound (e.g. from older offline replacement) could
/// hide an overlap with an exact candidate. Only consult memory for these
/// bounds and let the ordinary scan handle a cache miss.
async fn verify_residual_bounds(input: &ScanInput, remaining: &[usize]) -> Option<()> {
    let time_id = input.region_metadata().time_index_column().column_id;
    for &index in remaining {
        let file = &input.files[index];
        if input.can_manifest_prune_file(file) {
            continue;
        }
        let sst = input
            .cache_strategy
            .load_sst_meta_from_memory(file.file_id(), PageIndexPolicy::Skip)
            .await?;
        if !bounds_match(file, &sst, time_id, true) {
            return None;
        }
    }
    Some(())
}

fn bounds_match(
    file: &FileHandle,
    sst: &CachedSstMeta,
    time_id: ColumnId,
    check_keys: bool,
) -> bool {
    let region = sst.region_metadata();
    let time_index = region.time_index_column();
    let (start, end) = file.time_range();
    let metadata = sst.parquet_metadata();
    time_index.column_id == time_id
        && extract_time_range(&metadata, time_index).is_some_and(|(min, max)| {
            start.unit() == min.unit() && end.unit() == max.unit() && (start, end) == (min, max)
        })
        && (!check_keys
            || file
                .raw_primary_key_range()
                .is_none_or(|range| extract_primary_key_range(&metadata, &region) == Some(range)))
}

/// A bounds mismatch invalidates the classification. An unproven row count
/// can still be left to the residual scan when partial counts are supported.
fn verify_candidate_sst(
    file: &FileHandle,
    sst: &CachedSstMeta,
    time_id: ColumnId,
    check_keys: bool,
    append_mode: bool,
    term_column: Option<ColumnId>,
) -> Result<bool, ()> {
    if !bounds_match(file, sst, time_id, check_keys) {
        return Err(());
    }
    Ok(
        footer_proves_visible_rows(&sst.parquet_metadata(), file.num_rows(), append_mode)
            && term_column.is_none_or(|column_id| sst_has_string_column(sst, column_id)),
    )
}

/// A rebuild indexes a column the SST predates as empty text, while the scan
/// fills in the column's default, so such postings cannot count the rows.
fn sst_has_string_column(sst: &CachedSstMeta, column_id: ColumnId) -> bool {
    sst.region_metadata()
        .column_by_id(column_id)
        .is_some_and(|column| column.column_schema.data_type.is_string())
}

fn file_evidence(
    input: &ScanInput,
    file: FileHandle,
    check_keys: bool,
    term_column: Option<ColumnId>,
) -> BoxFuture<'static, Result<bool, ()>> {
    let time_id = input.region_metadata().time_index_column().column_id;
    let append_mode = input.append_mode;
    let reader = input
        .access_layer
        .read_sst(file.clone())
        .cache(input.cache_strategy.clone());
    async move {
        let sst = reader.read_statistics().await.map_err(|e| {
            debug!(
                "Metadata aggr could not read footer of {}: {e:?}",
                file.file_id()
            );
        })?;
        verify_candidate_sst(&file, &sst, time_id, check_keys, append_mode, term_column)
    }
    .boxed()
}

/// Checks the physical row count for every candidate whose footer was read.
/// Non-append files also need evidence of uniqueness and the absence of deletes.
fn footer_proves_visible_rows(
    metadata: &ParquetMetaData,
    manifest_rows: usize,
    append_mode: bool,
) -> bool {
    (append_mode || manifest_rows == 1 || has_deduped_sst_marker(metadata))
        && usize::try_from(metadata.file_metadata().num_rows()) == Ok(manifest_rows)
        && metadata
            .row_groups()
            .iter()
            .try_fold(0usize, |total, group| {
                total.checked_add(usize::try_from(group.num_rows()).ok()?)
            })
            == Some(manifest_rows)
        && (append_mode || has_only_puts(metadata.row_groups()))
}

/// Files of one scan classified against its pinned read view.
struct Classification {
    /// Indexes into `ScanInput::files` whose rows are all yielded exactly once.
    exact: Vec<usize>,
    /// Indexes of the other files intersecting the query time range.
    remaining: Vec<usize>,
    /// Sum of the manifest row counts of `exact`.
    exact_rows: usize,
    /// Whether the filter proof depends on key bounds.
    key_filter: bool,
    /// Term filters whose rows the exact files must count from postings.
    terms: Option<TermFormula>,
    /// Indexes of the files in `remaining` whose postings failed to count.
    uncounted: Vec<usize>,
}

impl Classification {
    /// Moves the exact files without proof to `remaining`.
    fn retain_exact(&mut self, input: &ScanInput, proven: &[bool]) {
        debug_assert_eq!(self.exact.len(), proven.len());
        let mut exact = Vec::with_capacity(self.exact.len());
        for (&index, &proven) in self.exact.iter().zip(proven) {
            if proven {
                exact.push(index);
            } else {
                self.exact_rows -= input.files[index].num_rows();
                self.remaining.push(index);
            }
        }
        self.exact = exact;
        self.remaining.sort_unstable();
    }
}

/// Only a whole-column index that records the native format version holds
/// postings for the column. Manifests before per-column records list none.
fn has_column_fulltext_index(file: &FileHandle, column_id: ColumnId, positions: bool) -> bool {
    file.meta_ref().indexes.iter().any(|index| {
        index.column_id == column_id
            && index.json_path.is_none()
            && index.created_indexes.contains(&IndexType::FulltextIndex)
            && index.fulltext_bloom_version == FULLTEXT_NATIVE_VERSION
            && (index.fulltext_positions || !positions)
    })
}

/// A file is an exact candidate if all of the following hold:
/// - The query time range covers it and every other static filter holds for
///   all of its rows (see [`AggrFilters`]).
/// - Its manifest row count is known.
/// - In a deduplicating region, no other file or memtable may hold a row with
///   the same primary key and timestamp. A multi-row file needs a trusted
///   dedup marker. The footer must still prove uniqueness and all-Put rows.
///
/// Returns `None` for scans whose visible rows can differ from the sources'
/// rows for reasons other than the files themselves.
fn classify(
    input: &ScanInput,
    request: &ScanRequest,
    allow_partial: bool,
) -> Option<Classification> {
    if !input.allows_exact_row_count() || !request_preserves_rows(request) {
        return None;
    }
    let filters = AggrFilters::new(input.region_metadata(), &request.filters)?;
    // In other regions the postings also hold deleted and duplicate rows. A
    // term count is only returned as a split, and needs an applier to read
    // postings.
    if filters.terms.is_some()
        && (!input.append_mode
            || !allow_partial
            || input.fulltext_index_appliers.iter().all(Option::is_none))
    {
        return None;
    }
    let needs_positions = filters.terms.as_ref().is_some_and(TermFormula::has_phrase);
    let term_column = match &filters.terms {
        Some(terms) => Some(
            input
                .region_metadata()
                .column_by_name(&terms.column)?
                .column_id,
        ),
        None => None,
    };
    let range = input.time_range.as_ref()?;

    let mut intersecting = Vec::new();
    for (index, file) in input.files.iter().enumerate() {
        let (start, end) = file.time_range();
        if start > end {
            return None;
        }
        if !range.intersects(&TimestampRange::new_inclusive(Some(start), Some(end))) {
            continue;
        }
        // Zero is unknown in legacy manifests.
        let candidate = file.num_rows() > 0
            && (input.append_mode || file.num_rows() == 1 || file.dedup_marker_trusted())
            && rows_satisfy_filters(input, &filters, file)
            // Keep footer reads for files whose postings may decide the terms.
            && term_column.is_none_or(|column_id| {
                has_column_fulltext_index(file, column_id, needs_positions)
            });
        if !candidate && !allow_partial {
            return None;
        }
        intersecting.push((index, candidate));
    }
    // Append mode never merges rows, so sources cannot hide each other's rows.
    let overlaps = if !input.append_mode && intersecting.iter().any(|&(_, candidate)| candidate) {
        overlapping_files(input, &intersecting)
    } else {
        Vec::new()
    };

    let mut classification = Classification {
        exact: Vec::new(),
        remaining: Vec::new(),
        exact_rows: 0,
        key_filter: filters.codec.is_some(),
        terms: filters.terms,
        uncounted: Vec::new(),
    };
    for (position, (index, candidate)) in intersecting.into_iter().enumerate() {
        let file = &input.files[index];
        if candidate && !overlaps.get(position).copied().unwrap_or(false) {
            classification.exact_rows = classification.exact_rows.checked_add(file.num_rows())?;
            classification.exact.push(index);
        } else {
            classification.remaining.push(index);
        }
    }
    i64::try_from(classification.exact_rows).ok()?;
    Some(classification)
}

/// Returns, for each file in `files`, whether another file or a memtable range
/// may hold a row with the same primary key and timestamp.
///
/// Uses manifest bounds for the overlap check. Preparation verifies the bounds
/// of files that can affect the count. Files pruned by the ordinary scan use
/// the same manifest bounds without rechecking their footers.
///
/// A memtable range is bounded by its container, the time range of every row
/// it can ever yield (see [`MemRangeBuilder::container_time_range`]), not by
/// the rows it held when it was captured: a time-series memtable keeps
/// accepting writes into its partition and its ranges read them. A range
/// without a known container overlaps every file. Containers carry no key
/// bounds, so a file overlapping one in time stays residual.
///
/// [`MemRangeBuilder::container_time_range`]: crate::read::range::MemRangeBuilder::container_time_range
fn overlapping_files(input: &ScanInput, files: &[(usize, bool)]) -> Vec<bool> {
    let mapper = input.primary_key_mapper();
    let mut extents: Vec<_> = files
        .iter()
        .map(|&(index, _)| {
            let file = &input.files[index];
            Extent {
                time: file.time_range(),
                key: file.primary_key_range(mapper),
            }
        })
        .collect();
    for memtable in &input.memtables {
        match memtable.container_time_range() {
            Some(time) => extents.push(Extent { time, key: None }),
            None => return vec![true; files.len()],
        }
    }
    let mut overlaps = find_overlaps(&extents);
    overlaps.truncate(files.len());
    overlaps
}

/// Three-way key-bound classification for leftmost primary-key predicates.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum KeyBoundMatch {
    /// Every row within the key bounds satisfies all leftmost-key predicates.
    AllMatch,
    /// No row within the key bounds can satisfy all leftmost-key predicates.
    Disjoint,
    /// Bounds may partially match or cannot be decoded/ordered conclusively.
    PartialOrUnknown,
}

/// Inclusive discrete tick interval `[low, high]` in the time-index column's [`TimeUnit`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct DiscreteTimeWindow {
    low: i128,
    high: i128,
}

impl Default for DiscreteTimeWindow {
    fn default() -> Self {
        Self {
            low: i128::from(i64::MIN),
            high: i128::from(i64::MAX),
        }
    }
}

impl DiscreteTimeWindow {
    pub(crate) fn is_empty(&self) -> bool {
        self.low > self.high
    }

    pub(crate) fn intersects_inclusive(&self, start: i64, end: i64) -> bool {
        !self.is_empty()
            && start <= end
            && i128::from(start) <= self.high
            && i128::from(end) >= self.low
    }

    pub(crate) fn apply_conjunct(
        &mut self,
        expr: &Expr,
        col_name: &str,
        col_arrow_type: &ArrowDataType,
    ) -> bool {
        let Expr::BinaryExpr(binary) = expr else {
            return false;
        };
        let (op, value) = match (binary.left.as_ref(), binary.right.as_ref()) {
            (Expr::Column(col), Expr::Literal(val, _)) if col.name == col_name => (binary.op, val),
            (Expr::Literal(val, _), Expr::Column(col)) if col.name == col_name => {
                let Some(flipped) = flip_comparison_op(binary.op) else {
                    return false;
                };
                (flipped, val)
            }
            _ => return false,
        };
        if !matches!(
            op,
            Operator::Eq | Operator::Lt | Operator::LtEq | Operator::Gt | Operator::GtEq
        ) {
            return false;
        }
        if value.is_null() || &value.data_type() != col_arrow_type {
            return false;
        }
        let Some(tick) = extract_timestamp_tick(value) else {
            return false;
        };
        let v = i128::from(tick);
        match op {
            Operator::Eq => {
                self.low = self.low.max(v);
                self.high = self.high.min(v);
            }
            Operator::GtEq => {
                self.low = self.low.max(v);
            }
            Operator::Gt => {
                self.low = self.low.max(v + 1);
            }
            Operator::LtEq => {
                self.high = self.high.min(v);
            }
            Operator::Lt => {
                self.high = self.high.min(v - 1);
            }
            _ => unreachable!(),
        }
        true
    }

    pub(crate) fn pruning_time_range(&self, time_unit: TimeUnit) -> Option<TimestampRange> {
        if self.is_empty() {
            return None;
        }
        let start =
            (self.low > i128::from(i64::MIN)).then(|| Timestamp::new(self.low as i64, time_unit));
        let end =
            (self.high < i128::from(i64::MAX)).then(|| Timestamp::new(self.high as i64, time_unit));
        Some(TimestampRange::new_inclusive(start, end))
    }
}

fn flip_comparison_op(op: Operator) -> Option<Operator> {
    match op {
        Operator::Eq => Some(Operator::Eq),
        Operator::Lt => Some(Operator::Gt),
        Operator::LtEq => Some(Operator::GtEq),
        Operator::Gt => Some(Operator::Lt),
        Operator::GtEq => Some(Operator::LtEq),
        _ => None,
    }
}

fn extract_timestamp_tick(scalar: &ScalarValue) -> Option<i64> {
    match scalar {
        ScalarValue::TimestampSecond(Some(v), _)
        | ScalarValue::TimestampMillisecond(Some(v), _)
        | ScalarValue::TimestampMicrosecond(Some(v), _)
        | ScalarValue::TimestampNanosecond(Some(v), _) => Some(*v),
        _ => None,
    }
}

/// Intersection of comparisons on a single, memcomparable key field.
/// Bounds are half-open so we can tighten either endpoint by byte order.
#[derive(Default)]
struct LeftmostKeyRange {
    lower: Option<Vec<u8>>,
    upper: Option<Vec<u8>>,
}

impl LeftmostKeyRange {
    fn intersect(&mut self, op: Operator, key: Vec<u8>) {
        // In lexicographic byte order, appending zero gives the immediate
        // successor of the complete single-field encoding. This also works
        // for the largest integer and for strings containing zero bytes.
        let after = |mut key: Vec<u8>| {
            key.push(0);
            key
        };
        let (lower, upper) = match op {
            Operator::Lt => (None, Some(key)),
            Operator::LtEq => (None, Some(after(key))),
            Operator::Gt => (Some(after(key)), None),
            Operator::GtEq => (Some(key), None),
            Operator::Eq => (Some(key.clone()), Some(after(key))),
            _ => return,
        };
        if let Some(low) = lower
            && self.lower.as_ref().is_none_or(|old| low > *old)
        {
            self.lower = Some(low);
        }
        if let Some(high) = upper
            && self.upper.as_ref().is_none_or(|old| high < *old)
        {
            self.upper = Some(high);
        }
    }

    fn is_empty(&self) -> bool {
        matches!((&self.lower, &self.upper), (Some(low), Some(high)) if low >= high)
    }

    fn classify(&self, min: &[u8], max: &[u8]) -> KeyBoundMatch {
        let below = |key: &[u8]| self.lower.as_deref().is_some_and(|low| key < low);
        let above = |key: &[u8]| self.upper.as_deref().is_some_and(|high| key >= high);
        if below(max) || above(min) {
            KeyBoundMatch::Disjoint
        } else if below(min) || above(max) {
            KeyBoundMatch::PartialOrUnknown
        } else {
            KeyBoundMatch::AllMatch
        }
    }
}

/// Static scan predicates a metadata count or pruning-bound pass can evaluate.
pub(crate) struct AggrFilters {
    time_unit: TimeUnit,
    time_window: DiscreteTimeWindow,
    /// Values required by the strict metadata aggregation path.
    leftmost_values: Vec<Value>,
    /// Encoded constraints used for pruning.
    key_range: LeftmostKeyRange,
    /// Single-field memcomparable encoder for the leftmost primary-key column.
    compare_codec: Option<DensePrimaryKeyCodec>,
    codec: Option<Arc<dyn PrimaryKeyCodec>>,
    leftmost_not_null: bool,
    contradictory: bool,
    required_not_null_col_ids: BTreeSet<ColumnId>,
    required_null_col_ids: BTreeSet<ColumnId>,
    terms: Option<TermFormula>,
}

/// `matches_term(lower(column), term)` filters on one column: the rows
/// holding a term of every clause and none of `negatives`. At least one
/// clause, so NULL text never matches.
#[derive(Debug, Default, PartialEq)]
struct TermFormula {
    column: String,
    /// Each clause is a disjunction of terms.
    clauses: Vec<Vec<String>>,
    negatives: Vec<String>,
}

impl TermFormula {
    fn push(&mut self, clause: TermClause<'_>) -> Option<()> {
        if self.column.is_empty() {
            self.column = clause.column.to_string();
        } else if self.column != clause.column {
            return None;
        }
        let terms = clause.terms.into_iter().map(str::to_string);
        if clause.negated {
            self.negatives.extend(terms);
        } else {
            self.clauses.push(terms.collect());
        }
        Some(())
    }

    /// Returns the formula if lowered native postings, with positions for a
    /// phrase, answer it.
    fn checked(self, metadata: &RegionMetadata) -> Option<Self> {
        // Negated terms alone would also count the rows whose text is NULL.
        let column = metadata.column_by_name(&self.column)?;
        if self.clauses.is_empty() || !column.column_schema.data_type.is_string() {
            return None;
        }
        // Only lowered native postings can count.
        let options = column.column_schema.fulltext_options().ok()??;
        (options.enable
            && options.backend != FulltextBackend::Bloom
            && !options.case_sensitive
            && (options.positions || !self.has_phrase()))
        .then_some(self)
    }

    /// Whether fulltext pruning keeps rows the postings rule out.
    fn pruning_overreads(&self) -> bool {
        !self.negatives.is_empty() || self.has_phrase()
    }

    /// Whether a term is a phrase, which only postings with positions decide.
    fn has_phrase(&self) -> bool {
        self.clauses
            .iter()
            .flatten()
            .chain(&self.negatives)
            .any(|term| !is_native_token(term))
    }
}

/// A disjunction of term calls on one column, or its negation.
struct TermClause<'a> {
    negated: bool,
    column: &'a str,
    terms: Vec<&'a str>,
}

/// Parses `[NOT] (t1 OR t2 ...)` where each `t` is a [`term_call`] on the
/// same column. A negated term inside a disjunction is rejected: it would
/// need the complement of a posting, which includes NULL rows that SQL `NOT`
/// excludes.
fn term_clause(expr: &Expr) -> Option<TermClause<'_>> {
    let (negated, expr) = match expr {
        Expr::Not(inner) => (true, inner.as_ref()),
        expr => (false, expr),
    };
    let calls = datafusion_expr::utils::split_binary(expr, Operator::Or);
    let mut column = None;
    let mut terms = Vec::with_capacity(calls.len());
    for call in calls {
        let (name, term) = term_call(call)?;
        if column.is_some_and(|column| column != name) {
            return None;
        }
        column = Some(name);
        terms.push(term);
    }
    Some(TermClause {
        negated,
        column: column?,
        terms,
    })
}

/// Parses `matches_term(lower(column), 'term')` where the term has no
/// uppercase letters and its edges are whole tokens of every matching text
/// (see [`has_whole_edge_tokens`]), returning the column and the term. A term
/// that is one native token has exactly the matching rows in its posting; any
/// other is a phrase that native positions decide.
fn term_call(expr: &Expr) -> Option<(&str, &str)> {
    let Expr::ScalarFunction(func) = expr else {
        return None;
    };
    let [
        Expr::ScalarFunction(lower),
        Expr::Literal(
            ScalarValue::Utf8(Some(term))
            | ScalarValue::LargeUtf8(Some(term))
            | ScalarValue::Utf8View(Some(term)),
            _,
        ),
    ] = func.args.as_slice()
    else {
        return None;
    };
    let [Expr::Column(column)] = lower.args.as_slice() else {
        return None;
    };
    // `TermFormula` reads an empty column name as no term clause at all.
    (func.name() == "matches_term"
        && lower.name() == "lower"
        && !column.name.is_empty()
        && !term.chars().any(char::is_uppercase)
        && has_whole_edge_tokens(term)
        // Also limits a whole phrase, which the scan then answers instead.
        && index::fulltext_index::native::is_indexed_term(term))
    .then_some((column.name.as_str(), term.as_str()))
}

impl AggrFilters {
    /// Strict mode for metadata counts: returns `None` if any conjunct is neither a
    /// time-index comparison, an equality between the leftmost primary key column
    /// and a literal, nor a term clause (see [`term_clause`]). Term clauses must
    /// share one string column and include a positive one.
    fn new(metadata: &RegionMetadata, filters: &[Expr]) -> Option<Self> {
        let time_col = metadata.time_index_column();
        let time_unit = time_col.column_schema.data_type.as_timestamp()?.unit();
        let time_index = &time_col.column_schema;
        let time_type = time_index.data_type.as_arrow_type();
        let mut conjuncts = Vec::new();
        for expr in filters {
            split_and(expr, &mut conjuncts);
        }
        let mut time_window = DiscreteTimeWindow::default();
        let mut leftmost_values = Vec::new();
        let mut key_range = LeftmostKeyRange::default();
        let mut compare_codec: Option<DensePrimaryKeyCodec> = None;
        let mut terms = TermFormula::default();
        for expr in conjuncts {
            if time_filter(expr, &time_index.name, &time_type) {
                let _ = time_window.apply_conjunct(expr, &time_index.name, &time_type);
                continue;
            }
            if let Some(clause) = term_clause(expr) {
                terms.push(clause)?;
                continue;
            }
            let pk0 = leftmost_primary_key(metadata)?;
            let column = &pk0.column_schema;
            let value = eq_literal(expr, &column.name, &column.data_type.as_arrow_type())?;
            let val = Value::try_from(value.clone()).ok()?;
            let cmp = compare_codec.get_or_insert_with(|| build_leftmost_compare_codec(pk0));
            let enc = cmp.encode([val.as_value_ref()].into_iter()).ok()?;
            key_range.intersect(Operator::Eq, enc);
            leftmost_values.push(val);
        }
        let terms = if terms.column.is_empty() {
            None
        } else {
            Some(terms.checked(metadata)?)
        };
        let codec = (!leftmost_values.is_empty()).then(|| build_primary_key_codec(metadata));
        Some(Self {
            time_unit,
            time_window,
            leftmost_values,
            contradictory: key_range.is_empty(),
            key_range,
            compare_codec,
            codec,
            leftmost_not_null: false,
            required_not_null_col_ids: BTreeSet::new(),
            required_null_col_ids: BTreeSet::new(),
            terms,
        })
    }

    /// Permissive conjunction mode for pruning upper bounds: captures supported
    /// time-index comparisons, leftmost primary-key comparisons, and column
    /// `IS [NOT] NULL` predicates while safely ignoring unrecognized top-level
    /// `AND` conjuncts by intersection monotonicity.
    pub(crate) fn for_pruning(metadata: &RegionMetadata, filters: &[Expr]) -> Option<Self> {
        let time_col = metadata.time_index_column();
        let time_unit = time_col.column_schema.data_type.as_timestamp()?.unit();
        let time_index = &time_col.column_schema;
        let time_type = time_index.data_type.as_arrow_type();
        let pk0 = leftmost_primary_key(metadata);

        let mut conjuncts = Vec::new();
        for expr in filters {
            split_and(expr, &mut conjuncts);
        }

        let mut time_window = DiscreteTimeWindow::default();
        let mut key_range = LeftmostKeyRange::default();
        let mut compare_codec: Option<DensePrimaryKeyCodec> = None;
        let mut leftmost_not_null = false;
        let mut contradictory = false;
        let mut required_not_null_col_ids = BTreeSet::new();
        let mut required_null_col_ids = BTreeSet::new();

        for expr in conjuncts {
            if time_window.apply_conjunct(expr, &time_index.name, &time_type) {
                continue;
            }
            if let Some(pk0) = pk0
                && let Some((op, scalar)) = key_comparison(
                    expr,
                    &pk0.column_schema.name,
                    &pk0.column_schema.data_type.as_arrow_type(),
                )
                && (op == Operator::Eq
                    || metadata.primary_key_encoding == PrimaryKeyEncoding::Dense)
                && let Ok(val) = Value::try_from(scalar.clone())
            {
                let cmp = compare_codec.get_or_insert_with(|| build_leftmost_compare_codec(pk0));
                if let Ok(enc) = cmp.encode([val.as_value_ref()].into_iter()) {
                    key_range.intersect(op, enc);
                    leftmost_not_null = true;
                    if required_null_col_ids.contains(&pk0.column_id) {
                        contradictory = true;
                    }
                }
                continue;
            }
            if let Expr::IsNotNull(inner) = expr {
                if let Expr::Column(col) = inner.as_ref()
                    && let Some(col_meta) = metadata.column_by_name(&col.name)
                {
                    if required_null_col_ids.contains(&col_meta.column_id) {
                        contradictory = true;
                    }
                    if col_meta.column_schema.is_nullable() {
                        required_not_null_col_ids.insert(col_meta.column_id);
                        if pk0.is_some_and(|pk| pk.column_id == col_meta.column_id)
                            && metadata.primary_key_encoding == PrimaryKeyEncoding::Dense
                        {
                            leftmost_not_null = true;
                        }
                    }
                }
                continue;
            }
            if let Expr::IsNull(inner) = expr {
                if let Expr::Column(col) = inner.as_ref()
                    && let Some(col_meta) = metadata.column_by_name(&col.name)
                {
                    if !col_meta.column_schema.is_nullable()
                        || required_not_null_col_ids.contains(&col_meta.column_id)
                    {
                        contradictory = true;
                    } else {
                        required_null_col_ids.insert(col_meta.column_id);
                        if let Some(pk0) = pk0
                            && pk0.column_id == col_meta.column_id
                        {
                            if leftmost_not_null {
                                contradictory = true;
                            } else if metadata.primary_key_encoding == PrimaryKeyEncoding::Dense {
                                let cmp = compare_codec
                                    .get_or_insert_with(|| build_leftmost_compare_codec(pk0));
                                if let Ok(enc) =
                                    cmp.encode([Value::Null.as_value_ref()].into_iter())
                                {
                                    key_range.intersect(Operator::Eq, enc);
                                }
                            }
                        }
                    }
                }
                continue;
            }
            // Unrecognized conjuncts narrow the intersection; ignore safely.
        }

        let need_key_codec =
            leftmost_not_null || key_range.lower.is_some() || key_range.upper.is_some();
        if need_key_codec
            && compare_codec.is_none()
            && let Some(pk0) = pk0
        {
            compare_codec = Some(build_leftmost_compare_codec(pk0));
        }
        let codec = need_key_codec.then(|| build_primary_key_codec(metadata));

        Some(Self {
            time_unit,
            time_window,
            leftmost_values: Vec::new(),
            contradictory: contradictory || key_range.is_empty(),
            key_range,
            compare_codec,
            codec,
            leftmost_not_null,
            required_not_null_col_ids,
            required_null_col_ids,
            terms: None,
        })
    }

    pub(crate) fn time_unit(&self) -> TimeUnit {
        self.time_unit
    }

    pub(crate) fn time_window(&self) -> &DiscreteTimeWindow {
        &self.time_window
    }

    pub(crate) fn pruning_time_range(&self) -> Option<TimestampRange> {
        self.time_window.pruning_time_range(self.time_unit)
    }

    pub(crate) fn has_key_filters(&self) -> bool {
        self.codec.is_some()
    }

    pub(crate) fn is_contradictory(&self) -> bool {
        self.contradictory
    }

    pub(crate) fn required_not_null_col_ids(&self) -> &BTreeSet<ColumnId> {
        &self.required_not_null_col_ids
    }

    pub(crate) fn required_null_col_ids(&self) -> &BTreeSet<ColumnId> {
        &self.required_null_col_ids
    }

    /// Classifies schema-mapped `[min, max]` encoded primary-key bounds against
    /// leftmost primary-key predicates.
    pub(crate) fn classify_mapped_key_bounds(&self, min: &[u8], max: &[u8]) -> KeyBoundMatch {
        if self.contradictory {
            return KeyBoundMatch::Disjoint;
        }
        let (Some(codec), Some(compare_codec)) = (&self.codec, &self.compare_codec) else {
            return KeyBoundMatch::AllMatch;
        };
        // Even a NULL leading field needs a marker byte in a Dense key.
        if min.is_empty() || max.is_empty() {
            return KeyBoundMatch::PartialOrUnknown;
        }
        let (Ok(Some(low)), Ok(Some(high))) =
            (codec.decode_leftmost(min), codec.decode_leftmost(max))
        else {
            return KeyBoundMatch::PartialOrUnknown;
        };
        let (Ok(enc_low), Ok(enc_high)) = (
            compare_codec.encode([low.as_value_ref()].into_iter()),
            compare_codec.encode([high.as_value_ref()].into_iter()),
        ) else {
            return KeyBoundMatch::PartialOrUnknown;
        };
        if enc_low > enc_high {
            return KeyBoundMatch::PartialOrUnknown;
        }
        let coverage = self.key_range.classify(&enc_low, &enc_high);
        // NULL sorts before any non-null key but never satisfies a comparison.
        if self.leftmost_not_null && low.is_null() {
            if high.is_null() {
                return KeyBoundMatch::Disjoint;
            }
            if coverage == KeyBoundMatch::AllMatch {
                return KeyBoundMatch::PartialOrUnknown;
            }
        }
        coverage
    }

    /// Whether the leftmost key equalities hold for every row of the file.
    /// Keys are sorted memcomparable bytes, so when both bounds decode to the
    /// same leftmost value, every key between them shares it.
    fn covers(&self, file: &FileHandle) -> bool {
        let Some(codec) = &self.codec else {
            return true;
        };
        let Some((min, max)) = file.raw_primary_key_range() else {
            return false;
        };
        match (codec.decode_leftmost(&min), codec.decode_leftmost(&max)) {
            (Ok(Some(low)), Ok(Some(high))) => {
                low == high && self.leftmost_values.iter().all(|value| *value == low)
            }
            _ => false,
        }
    }
}

fn build_leftmost_compare_codec(pk0: &ColumnMetadata) -> DensePrimaryKeyCodec {
    DensePrimaryKeyCodec::with_fields(vec![(
        pk0.column_id,
        SortField::new(pk0.column_schema.data_type.clone()),
    )])
}

/// The column `PrimaryKeyCodec::decode_leftmost` decodes.
pub(crate) fn leftmost_primary_key(metadata: &RegionMetadata) -> Option<&ColumnMetadata> {
    match metadata.primary_key_encoding {
        // Sparse keys always start with the metric engine table id, so the
        // table-id filter of a logical region scan can be absorbed.
        PrimaryKeyEncoding::Sparse => metadata.column_by_name(DATA_SCHEMA_TABLE_ID_COLUMN_NAME),
        PrimaryKeyEncoding::Dense => metadata.primary_key_columns().next(),
    }
}

pub(crate) fn split_and<'a>(expr: &'a Expr, out: &mut Vec<&'a Expr>) {
    match expr {
        Expr::BinaryExpr(binary) if binary.op == Operator::And => {
            split_and(&binary.left, out);
            split_and(&binary.right, out);
        }
        _ => out.push(expr),
    }
}

fn matching_column<'a>(
    expr: &'a Expr,
    name: &str,
    data_type: &ArrowDataType,
) -> Option<&'a datafusion_common::Column> {
    let column = match expr {
        Expr::Column(column) => column,
        Expr::Cast(cast)
            if data_type == &ArrowDataType::Utf8
                && cast.field.data_type() == &ArrowDataType::Utf8 =>
        {
            match cast.expr.as_ref() {
                Expr::Column(column) => column,
                _ => return None,
            }
        }
        Expr::TryCast(cast)
            if data_type == &ArrowDataType::Utf8
                && cast.field.data_type() == &ArrowDataType::Utf8 =>
        {
            match cast.expr.as_ref() {
                Expr::Column(column) => column,
                _ => return None,
            }
        }
        _ => return None,
    };
    (column.name == name).then_some(column)
}

/// Returns the literal of a non-null, same-type `column = literal` equality,
/// normalizing dictionary string literals and lossless `Utf8` column casts when
/// the target column's logical type is `Utf8`.
pub(crate) fn eq_literal<'a>(
    expr: &'a Expr,
    name: &str,
    data_type: &ArrowDataType,
) -> Option<&'a ScalarValue> {
    let (op, value) = key_comparison(expr, name, data_type)?;
    (op == Operator::Eq).then_some(value)
}

/// Range pruning needs agreement between Arrow's comparison and the encoded
/// order on the entire domain, including endpoints such as NaNs in float keys.
fn supports_key_range(data_type: &ArrowDataType) -> bool {
    data_type.is_integer()
        || matches!(
            data_type,
            ArrowDataType::Utf8
                | ArrowDataType::Boolean
                | ArrowDataType::Date32
                | ArrowDataType::Timestamp(..)
        )
}

/// Normalizes a column comparison with a same-type, non-null literal.
fn key_comparison<'a>(
    expr: &'a Expr,
    name: &str,
    data_type: &ArrowDataType,
) -> Option<(Operator, &'a ScalarValue)> {
    let Expr::BinaryExpr(binary) = expr else {
        return None;
    };
    let flipped = flip_comparison_op(binary.op)?;
    if binary.op != Operator::Eq && !supports_key_range(data_type) {
        return None;
    }
    let (op, value) = match (binary.left.as_ref(), binary.right.as_ref()) {
        (left, Expr::Literal(value, _)) if matching_column(left, name, data_type).is_some() => {
            (binary.op, value)
        }
        (Expr::Literal(value, _), right) if matching_column(right, name, data_type).is_some() => {
            (flipped, value)
        }
        _ => return None,
    };
    let value = match value {
        ScalarValue::Dictionary(key_type, inner)
            if data_type == &ArrowDataType::Utf8 && key_type.as_ref() == &ArrowDataType::UInt32 =>
        {
            inner.as_ref()
        }
        other => other,
    };
    // Arrow uses total ordering for floats. Decoded Values equate NaNs and
    // both signs of zero, so those equalities cannot prove Arrow coverage.
    if match value {
        ScalarValue::Float32(Some(value)) => value.is_nan() || *value == 0.0,
        ScalarValue::Float64(Some(value)) => value.is_nan() || *value == 0.0,
        _ => false,
    } {
        return None;
    }
    (!value.is_null() && &value.data_type() == data_type).then_some((op, value))
}

fn time_filter(expr: &Expr, name: &str, data_type: &datatypes::arrow::datatypes::DataType) -> bool {
    let Expr::BinaryExpr(binary) = expr else {
        return false;
    };
    if binary.op == Operator::And {
        return time_filter(&binary.left, name, data_type)
            && time_filter(&binary.right, name, data_type);
    }
    if !matches!(
        binary.op,
        Operator::Eq | Operator::Lt | Operator::LtEq | Operator::Gt | Operator::GtEq
    ) {
        return false;
    }
    let (column, value) = match (binary.left.as_ref(), binary.right.as_ref()) {
        (Expr::Column(column), Expr::Literal(value, _))
        | (Expr::Literal(value, _), Expr::Column(column)) => (column, value),
        _ => return false,
    };
    column.name == name && !value.is_null() && &value.data_type() == data_type
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;
    use std::sync::{Arc, LazyLock, Mutex};

    use bytes::Bytes;
    use common_time::Timestamp;
    use common_time::timestamp::TimeUnit;
    use datafusion_expr::{col, lit};
    use datatypes::value::ValueRef;
    use mito_codec::row_converter::{DensePrimaryKeyCodec, PrimaryKeyCodecExt};
    use store_api::storage::{FileId, RegionId};
    use table::predicate::build_time_range_predicate;

    use super::*;
    use crate::memtable::{
        BoxedBatchIterator, BoxedRecordBatchIterator, IterBuilder, MemScanMetrics, MemtableRange,
        MemtableRangeContext, MemtableStats,
    };
    use crate::read::flat_projection::FlatProjectionMapper;
    use crate::read::range::MemRangeBuilder;
    use crate::read::scan_region::PredicateGroup;
    use crate::sst::file::FileMeta;
    use crate::test_util::memtable_util::metadata_with_primary_key;
    use crate::test_util::new_noop_file_purger;
    use crate::test_util::scheduler_util::SchedulerEnv;

    /// Synthetic delete evidence for tests that only exercise classification.
    static WITH_DELETES: LazyLock<Mutex<HashSet<FileId>>> = LazyLock::new(Default::default);

    fn file(start: i64, end: i64, rows: u64, no_deletes: bool) -> FileHandle {
        let file_id = FileId::random();
        if !no_deletes {
            WITH_DELETES.lock().unwrap().insert(file_id);
        }
        FileHandle::new(
            FileMeta {
                region_id: RegionId::new(123, 456),
                file_id,
                num_rows: rows,
                dedup_marker_trusted: true,
                time_range: (
                    Timestamp::new_millisecond(start),
                    Timestamp::new_millisecond(end),
                ),
                ..Default::default()
            },
            new_noop_file_purger(),
        )
    }

    /// A file without deletions whose primary keys span `min..=max` over `(k0, k1)`.
    fn keyed_file(
        start: i64,
        end: i64,
        rows: u64,
        min: (&str, u32),
        max: (&str, u32),
    ) -> FileHandle {
        let codec = DensePrimaryKeyCodec::new(&metadata_with_primary_key(vec![0, 1], false));
        let encode = |(k0, k1): (&str, u32)| {
            Bytes::from(
                codec
                    .encode([ValueRef::String(k0), ValueRef::UInt32(k1)].into_iter())
                    .unwrap(),
            )
        };
        FileHandle::new(
            FileMeta {
                region_id: RegionId::new(123, 456),
                file_id: FileId::random(),
                num_rows: rows,
                dedup_marker_trusted: true,
                time_range: (
                    Timestamp::new_millisecond(start),
                    Timestamp::new_millisecond(end),
                ),
                primary_key_min: Some(encode(min)),
                primary_key_max: Some(encode(max)),
                ..Default::default()
            },
            new_noop_file_purger(),
        )
    }

    /// Footer evidence for the synthetic files in these classification tests.
    fn evidence(input: &ScanInput, classification: &Classification) -> Vec<bool> {
        let with_deletes = WITH_DELETES.lock().unwrap();
        classification
            .exact
            .iter()
            .map(|&index| {
                input.append_mode || !with_deletes.contains(&input.files[index].meta_ref().file_id)
            })
            .collect()
    }

    /// [`prepare`] with the test's footer evidence.
    fn counted(input: &ScanInput, request: &ScanRequest) -> Option<MetadataAggr> {
        let hint = request
            .metadata_aggr_hint
            .clone()
            .unwrap_or_else(MetadataAggrHint::row_count);
        let time_flags = validate_hint(input.region_metadata(), &hint)?;
        let mut classification = classify(input, request, true)?;
        let no_deletes = evidence(input, &classification);
        classification.retain_exact(input, &no_deletes);
        resolve(input, classification, time_flags, true, false)
    }

    fn exact_count(input: &ScanInput, request: &ScanRequest) -> Option<usize> {
        match counted(input, request)? {
            MetadataAggr::Exact(stats) => stats.exact_rows,
            MetadataAggr::Split(_) | MetadataAggr::Uncounted(_) => None,
        }
    }

    fn classified(input: &ScanInput, request: &ScanRequest) -> Classification {
        let mut classification = classify(input, request, true).unwrap();
        let no_deletes = evidence(input, &classification);
        classification.retain_exact(input, &no_deletes);
        classification
    }

    struct EmptyIterBuilder;

    impl IterBuilder for EmptyIterBuilder {
        fn build(&self, _: Option<MemScanMetrics>) -> crate::error::Result<BoxedBatchIterator> {
            Ok(Box::new(std::iter::empty()))
        }

        fn is_record_batch(&self) -> bool {
            true
        }

        fn build_record_batch(
            &self,
            _: Option<(Timestamp, Timestamp)>,
            _: Option<MemScanMetrics>,
        ) -> crate::error::Result<BoxedRecordBatchIterator> {
            Ok(Box::new(std::iter::empty()))
        }
    }

    /// A memtable range holding `rows` rows within `data`, inside `container`.
    fn memtable(data: (i64, i64), container: Option<(i64, i64)>, rows: usize) -> MemRangeBuilder {
        let ms = |(start, end): (i64, i64)| {
            (
                Timestamp::new_millisecond(start),
                Timestamp::new_millisecond(end),
            )
        };
        let stats = MemtableStats {
            time_range: Some(ms(data)),
            num_rows: rows,
            num_ranges: 1,
            ..Default::default()
        };
        let context = Arc::new(MemtableRangeContext::new(
            0,
            Box::new(EmptyIterBuilder),
            Default::default(),
        ));
        let builder = MemRangeBuilder::new(MemtableRange::new(context, stats.clone()), stats);
        match container {
            Some(container) => builder.with_container_time_range(ms(container)),
            None => builder,
        }
    }

    async fn input(files: Vec<FileHandle>, filters: &[Expr]) -> ScanInput {
        input_with_memtables(files, filters, Vec::new()).await
    }

    async fn input_with_memtables(
        files: Vec<FileHandle>,
        filters: &[Expr],
        memtables: Vec<MemRangeBuilder>,
    ) -> ScanInput {
        let env = SchedulerEnv::new().await;
        let metadata = Arc::new(metadata_with_primary_key(vec![0, 1], false));
        let mapper = FlatProjectionMapper::new(&metadata, [0, 2, 3]).unwrap();
        ScanInput::builder(env.access_layer.clone(), mapper)
            .with_files(files)
            .with_memtables(memtables)
            .with_predicate(PredicateGroup::new(&metadata, filters).unwrap())
            .with_time_range(Some(build_time_range_predicate(
                "ts",
                TimeUnit::Millisecond,
                filters,
            )))
            .build()
    }

    #[tokio::test]
    async fn test_metadata_aggr_requires_trusted_marker_for_non_append_multi_row_files() {
        for (num_rows, append_mode, expected) in
            [(2, false, None), (1, false, Some(1)), (2, true, Some(2))]
        {
            let file = FileHandle::new(
                FileMeta {
                    num_rows,
                    dedup_marker_trusted: false,
                    ..file(0, 0, num_rows, true).meta_ref().clone()
                },
                new_noop_file_purger(),
            );
            let mut input = input(vec![file], &[]).await;
            input.append_mode = append_mode;
            assert_eq!(exact_count(&input, &ScanRequest::default()), expected);
        }
    }

    #[tokio::test]
    async fn test_metadata_aggr_coverage_and_overlap() {
        let ts = |v| lit(ScalarValue::TimestampMillisecond(Some(v), None));
        for (filters, expected) in [
            (vec![], Some(5)),
            (vec![col("ts").lt(ts(20))], Some(3)),
            (vec![col("ts").gt_eq(ts(20))], Some(2)),
            (vec![col("ts").lt(ts(5))], None),
            (vec![col("ts").gt(ts(30))], Some(0)),
            (vec![col("ts").eq(ts(0)).or(col("ts").eq(ts(30)))], None),
            (vec![col("ts").not_eq(ts(5))], None),
            (vec![col("k0").eq(lit("x"))], None),
        ] {
            let input = input(vec![file(0, 10, 3, true), file(20, 30, 2, true)], &filters).await;
            let request = ScanRequest {
                filters,
                metadata_aggr_hint: Some(MetadataAggrHint::row_count()),
                ..Default::default()
            };
            // Deletion evidence comes from the test, see `WITH_DELETES`.
            assert_eq!(exact_count(&input, &request), expected, "{request:?}");
        }
        for files in [
            vec![file(0, 10, 3, true), file(10, 20, 2, true)],
            vec![file(0, 10, 3, true), file(5, 8, 2, true)],
            vec![file(0, 10, 3, false)],
            vec![file(0, 10, 0, false)],
        ] {
            assert_eq!(
                exact_count(&input(files, &[]).await, &ScanRequest::default()),
                None
            );
        }
    }

    #[tokio::test]
    async fn test_metadata_aggr_leftmost_key_filter() {
        let ts = |v| lit(ScalarValue::TimestampMillisecond(Some(v), None));
        let x = |start, end, rows| keyed_file(start, end, rows, ("x", 1), ("x", 9));
        let mixed = || keyed_file(20, 30, 2, ("x", 1), ("y", 1));
        let k0 = |v: &str| col("k0").eq(lit(v));
        for (files, filters, expected) in [
            // Both bounds prove the equality, so it holds for every row.
            (
                vec![x(0, 10, 3), x(20, 30, 2)],
                vec![col("ts").gt_eq(ts(0)).and(col("ts").lt(ts(40))), k0("x")],
                Some(5),
            ),
            (
                vec![x(0, 10, 3), x(20, 30, 2)],
                vec![lit("x").eq(col("k0"))],
                Some(5),
            ),
            // A file spanning several leftmost values may hold other rows.
            (vec![x(0, 10, 3), mixed()], vec![k0("x")], None),
            // A disproved equality is not used to exclude files.
            (vec![x(0, 10, 3)], vec![k0("y")], None),
            // Only the leftmost column is decodable from the bounds.
            (vec![x(0, 10, 3)], vec![col("k1").eq(lit(1u32))], None),
            (vec![x(0, 10, 3)], vec![col("k0").not_eq(lit("y"))], None),
            // Missing key statistics cannot prove anything.
            (vec![file(0, 10, 3, true)], vec![k0("x")], None),
        ] {
            let input = input(files, &filters).await;
            let request = ScanRequest {
                filters,
                metadata_aggr_hint: Some(MetadataAggrHint::row_count()),
                ..Default::default()
            };
            assert_eq!(exact_count(&input, &request), expected, "{request:?}");
        }

        let filters = vec![k0("x")];
        let input = input(vec![x(0, 10, 3), mixed()], &filters).await;
        let request = ScanRequest {
            filters,
            ..Default::default()
        };
        let classification = classified(&input, &request);
        assert_eq!(
            (classification.exact_rows, classification.remaining.len()),
            (3, 1)
        );
    }

    #[test]
    fn test_leading_key_range_endpoints() {
        use crate::test_util::sst_util::sst_region_metadata;

        let metadata = sst_region_metadata();
        let codec = DensePrimaryKeyCodec::new(&metadata);
        let key = |value| {
            codec
                .encode([value, ValueRef::String("suffix")].into_iter())
                .unwrap()
        };
        let missing = Vec::new();
        let null = key(ValueRef::Null);
        let a = key(ValueRef::String("a"));
        let a_zero = key(ValueRef::String("a\0"));
        let b = key(ValueRef::String("b"));
        let tag = col("tag_0");
        let parse = |filter| AggrFilters::for_pruning(&metadata, &[filter]).unwrap();
        let covered = parse(tag.clone().lt(lit("b")));
        for (low, high, expected) in [
            (&null, &null, KeyBoundMatch::Disjoint),
            (&null, &a, KeyBoundMatch::PartialOrUnknown),
            (&a, &a_zero, KeyBoundMatch::AllMatch),
            (&a, &b, KeyBoundMatch::PartialOrUnknown),
            (&b, &a, KeyBoundMatch::PartialOrUnknown),
            (&missing, &b, KeyBoundMatch::PartialOrUnknown),
            (&a, &missing, KeyBoundMatch::PartialOrUnknown),
        ] {
            assert_eq!(covered.classify_mapped_key_bounds(low, high), expected);
        }

        // Strengthening a bound must be independent of conjunct order. Appending
        // a zero character to the literal still yields a distinct, larger key.
        let strict = tag.clone().gt(lit("a"));
        let weak = tag.clone().gt_eq(lit("a"));
        for filter in [strict.clone().and(weak.clone()), weak.and(strict)] {
            let filters = parse(filter);
            assert_eq!(
                filters.classify_mapped_key_bounds(&a, &a),
                KeyBoundMatch::Disjoint
            );
            assert_eq!(
                filters.classify_mapped_key_bounds(&a_zero, &b),
                KeyBoundMatch::AllMatch
            );
        }
        assert!(parse(tag.clone().is_null().and(tag.clone().lt(lit("b")))).is_contradictory());
        assert!(parse(tag.clone().lt(lit("b")).and(tag.clone().is_null())).is_contradictory());
        assert!(AggrFilters::new(&metadata, &[tag.lt(lit("b"))]).is_none());
    }

    #[test]
    fn test_leading_key_range_eligibility() {
        use crate::test_util::sst_util::sst_region_metadata_with_encoding;

        let metadata = metadata_with_primary_key(vec![1, 0], false);
        let codec = DensePrimaryKeyCodec::new(&metadata);
        let max = codec
            .encode([ValueRef::UInt32(u32::MAX), ValueRef::String("a")].into_iter())
            .unwrap();
        for (filter, expected) in [
            (col("k1").gt(lit(u32::MAX)), KeyBoundMatch::Disjoint),
            (col("k1").lt_eq(lit(u32::MAX)), KeyBoundMatch::AllMatch),
        ] {
            let filters = AggrFilters::for_pruning(&metadata, &[filter]).unwrap();
            assert_eq!(filters.classify_mapped_key_bounds(&max, &max), expected);
        }
        for filter in [
            col("k0").gt(lit("z")),
            col("k1").gt(lit(2_i64)),
            col("k1").lt(lit(ScalarValue::UInt32(None))),
            col("k1").gt(lit(1_u32)).or(col("k1").lt(lit(1_u32))),
            Expr::Cast(datafusion_expr::Cast::new(
                Box::new(col("k1")),
                ArrowDataType::Utf8,
            ))
            .lt(lit("1")),
        ] {
            assert!(
                !AggrFilters::for_pruning(&metadata, &[filter])
                    .unwrap()
                    .has_key_filters()
            );
        }
        let floats = metadata_with_primary_key(vec![4], false);
        assert!(
            !AggrFilters::for_pruning(&floats, &[col("v1").lt(lit(1.0_f64))])
                .unwrap()
                .has_key_filters()
        );
        let sparse = sst_region_metadata_with_encoding(PrimaryKeyEncoding::Sparse);
        assert!(
            !AggrFilters::for_pruning(
                &sparse,
                &[col(DATA_SCHEMA_TABLE_ID_COLUMN_NAME).lt(lit(100_u32))]
            )
            .unwrap()
            .has_key_filters()
        );
    }

    #[tokio::test]
    async fn test_metadata_aggr_fences_and_limits() {
        let input = input(vec![file(0, 10, 3, true)], &[]).await;
        for request in [
            ScanRequest {
                limit: Some(1),
                ..Default::default()
            },
            ScanRequest {
                memtable_max_sequence: Some(10),
                ..Default::default()
            },
            ScanRequest {
                memtable_min_sequence: Some(10),
                ..Default::default()
            },
            ScanRequest {
                snapshot_on_scan: true,
                ..Default::default()
            },
            ScanRequest {
                sst_min_sequence: Some(10),
                ..Default::default()
            },
            ScanRequest {
                exact_sequence_range: true,
                ..Default::default()
            },
            ScanRequest {
                skip_sst_files: true,
                ..Default::default()
            },
        ] {
            assert_eq!(exact_count(&input, &request), None);
        }
        let mut input = input;
        input.files.clear();
        assert_eq!(exact_count(&input, &ScanRequest::default()), Some(0));
    }

    #[tokio::test]
    async fn test_metadata_aggr_unknown_manifest_count_falls_back() {
        let mut input = input(vec![file(0, 10, 0, true)], &[]).await;
        assert_eq!(exact_count(&input, &ScanRequest::default()), None);
        input.append_mode = true;
        assert_eq!(exact_count(&input, &ScanRequest::default()), None);
    }
    #[test]
    fn test_term_candidates_need_column_fulltext_index() {
        use crate::sst::file::ColumnIndexMetadata;
        use crate::sst::index::fulltext_index::FULLTEXT_BLOOM_VERSION;

        let with_indexes = |indexes: Vec<ColumnIndexMetadata>| {
            FileHandle::new(
                FileMeta {
                    available_indexes: [IndexType::FulltextIndex].into_iter().collect(),
                    indexes,
                    ..Default::default()
                },
                new_noop_file_purger(),
            )
        };
        let index = |column_id, json_path: Option<&str>, kind| ColumnIndexMetadata {
            column_id,
            json_path: json_path.map(|path| vec![path.to_string()]),
            created_indexes: [kind].into_iter().collect(),
            fulltext_bloom_version: FULLTEXT_NATIVE_VERSION,
            fulltext_positions: false,
        };
        for (indexes, expected) in [
            // Manifests before per-column records.
            (vec![], false),
            (vec![index(2, None, IndexType::FulltextIndex)], false),
            (vec![index(1, Some("a"), IndexType::FulltextIndex)], false),
            (vec![index(1, None, IndexType::InvertedIndex)], false),
            // Bloom and legacy Tantivy indexes.
            (
                vec![ColumnIndexMetadata {
                    fulltext_bloom_version: FULLTEXT_BLOOM_VERSION,
                    ..index(1, None, IndexType::FulltextIndex)
                }],
                false,
            ),
            (
                vec![ColumnIndexMetadata {
                    fulltext_bloom_version: 0,
                    ..index(1, None, IndexType::FulltextIndex)
                }],
                false,
            ),
            (vec![index(1, None, IndexType::FulltextIndex)], true),
        ] {
            assert_eq!(
                has_column_fulltext_index(&with_indexes(indexes.clone()), 1, false),
                expected,
                "{indexes:?}"
            );
        }
        // A phrase needs positions.
        let mut positioned = index(1, None, IndexType::FulltextIndex);
        assert!(!has_column_fulltext_index(
            &with_indexes(vec![positioned.clone()]),
            1,
            true
        ));
        positioned.fulltext_positions = true;
        assert!(has_column_fulltext_index(
            &with_indexes(vec![positioned]),
            1,
            true
        ));
    }

    #[tokio::test]
    async fn test_metadata_aggr_classifies_files() {
        for (files, exact_rows, exact, remaining) in [
            (
                vec![file(0, 10, 3, true), file(20, 30, 2, false)],
                3,
                vec![0],
                vec![1],
            ),
            // Without key bounds, the wide file overlaps both others in time.
            (
                vec![
                    file(0, 100, 3, true),
                    file(5, 8, 2, false),
                    file(20, 30, 4, true),
                ],
                0,
                vec![],
                vec![0, 1, 2],
            ),
            (
                vec![file(0, 10, 3, true), file(20, 30, 0, true)],
                3,
                vec![0],
                vec![1],
            ),
            // Disjoint keys keep time-overlapping files independent.
            (
                vec![
                    keyed_file(0, 10, 3, ("a", 0), ("a", 9)),
                    keyed_file(5, 15, 4, ("b", 0), ("b", 9)),
                    keyed_file(8, 9, 1, ("a", 5), ("a", 5)),
                ],
                4,
                vec![1],
                vec![0, 2],
            ),
        ] {
            let input = input(files, &[]).await;
            let classification = classified(&input, &ScanRequest::default());
            assert_eq!(classification.exact_rows, exact_rows);
            assert_eq!(classification.exact, exact);
            assert_eq!(classification.remaining, remaining);
        }
    }

    #[test]
    fn test_metadata_aggr_reads_op_type_statistics() {
        use api::v1::OpType;
        use datatypes::arrow::array::{ArrayRef, StructArray, UInt8Array};
        use datatypes::arrow::datatypes::{DataType as ArrowType, Field};
        use datatypes::arrow::record_batch::RecordBatch;
        use parquet::arrow::ArrowWriter;
        use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
        use parquet::file::metadata::KeyValue;
        use parquet::file::properties::{EnabledStatistics, WriterProperties};
        use store_api::storage::consts::OP_TYPE_COLUMN_NAME;

        use crate::sst::parquet::metadata::DEDUPED_SST_KEY;

        let put = OpType::Put as u8;
        let del = OpType::Delete as u8;
        let metadata = |name: &str, ops: Vec<Option<u8>>, stats, marker: bool| {
            let nested = StructArray::from(vec![(
                Arc::new(Field::new(OP_TYPE_COLUMN_NAME, ArrowType::UInt8, false)),
                Arc::new(UInt8Array::from_value(put, ops.len())) as ArrayRef,
            )]);
            let batch = RecordBatch::try_from_iter([
                ("payload", Arc::new(nested) as ArrayRef),
                (name, Arc::new(UInt8Array::from(ops)) as ArrayRef),
            ])
            .unwrap();
            let mut buffer = Vec::new();
            // Two rows per row group, so a delete in a later row group counts.
            let props = WriterProperties::builder()
                .set_max_row_group_row_count(Some(2))
                .set_statistics_enabled(stats)
                .set_key_value_metadata(
                    marker.then(|| vec![KeyValue::new(DEDUPED_SST_KEY.to_owned(), None)]),
                )
                .build();
            let mut writer =
                ArrowWriter::try_new(&mut buffer, batch.schema(), Some(props)).unwrap();
            writer.write(&batch).unwrap();
            writer.close().unwrap();
            ParquetRecordBatchReaderBuilder::try_new(Bytes::from(buffer))
                .unwrap()
                .metadata()
                .clone()
        };
        let ops = vec![Some(put); 4];
        let stats = EnabledStatistics::Page;
        for (name, ops, statistics, certified, expected) in [
            (OP_TYPE_COLUMN_NAME, ops.clone(), stats, true, true),
            (OP_TYPE_COLUMN_NAME, ops.clone(), stats, false, false),
            (OP_TYPE_COLUMN_NAME, vec![Some(put)], stats, false, true),
            ("other", ops.clone(), stats, true, false),
            (
                OP_TYPE_COLUMN_NAME,
                ops,
                EnabledStatistics::None,
                true,
                false,
            ),
            (OP_TYPE_COLUMN_NAME, vec![None; 4], stats, true, false),
            (
                OP_TYPE_COLUMN_NAME,
                vec![Some(put), None],
                stats,
                true,
                false,
            ),
            (
                OP_TYPE_COLUMN_NAME,
                vec![Some(put), Some(put), Some(put), Some(del)],
                stats,
                true,
                false,
            ),
        ] {
            let rows = ops.len();
            let footer = metadata(name, ops, statistics, certified);
            for (append_mode, visible) in [(false, expected), (true, true)] {
                assert_eq!(
                    footer_proves_visible_rows(&footer, rows, append_mode),
                    visible,
                    "append_mode={append_mode}, {footer:?}"
                );
                assert!(!footer_proves_visible_rows(&footer, rows + 1, append_mode));
            }
        }

        let footer = metadata(OP_TYPE_COLUMN_NAME, vec![Some(put); 4], stats, true);
        let missing_group = ParquetMetaData::new(
            footer.file_metadata().clone(),
            vec![footer.row_group(0).clone()],
        );
        for append_mode in [false, true] {
            assert!(!footer_proves_visible_rows(&missing_group, 4, append_mode));
        }
    }

    #[test]
    fn test_aggr_filters_term_formula() {
        use common_function::function::FunctionRef;
        use common_function::function_factory::ScalarFunctionFactory;
        use common_function::scalars::matches_term::MatchesTermFunction;
        use datatypes::schema::{FulltextAnalyzer, FulltextOptions};

        let udf =
            ScalarFunctionFactory::from(Arc::new(MatchesTermFunction::default()) as FunctionRef)
                .provide(Default::default());
        let term = |column: &str, term: &str| {
            udf.call(vec![
                datafusion::functions::string::lower().call(vec![col(column)]),
                lit(term),
            ])
        };
        let not = |expr: Expr| Expr::Not(Box::new(expr));
        let indexed = |case_sensitive, backend| {
            let mut metadata = metadata_with_primary_key(vec![0, 1], false);
            metadata.column_metadatas[0]
                .column_schema
                .set_fulltext_options(&FulltextOptions::new_unchecked(
                    true,
                    FulltextAnalyzer::English,
                    case_sensitive,
                    backend,
                    1,
                    0.01,
                ))
                .unwrap();
            metadata
        };
        let metadata = indexed(false, FulltextBackend::Tantivy);
        let parse =
            |filters: Vec<Expr>| AggrFilters::new(&metadata, &filters).map(|filters| filters.terms);
        let terms = |clauses: &[&[&str]], negatives: &[&str]| {
            Some(Some(TermFormula {
                column: "k0".to_string(),
                clauses: clauses
                    .iter()
                    .map(|clause| clause.iter().map(|s| s.to_string()).collect())
                    .collect(),
                negatives: negatives.iter().map(|s| s.to_string()).collect(),
            }))
        };
        let ts = lit(ScalarValue::TimestampMillisecond(Some(0), None));

        assert_eq!(
            parse(vec![
                term("k0", "a"),
                term("k0", "b2").and(not(term("k0", "c"))),
                col("ts").gt_eq(ts),
            ]),
            terms(&[&["a"], &["b2"]], &["c"])
        );
        assert_eq!(
            parse(vec![
                term("k0", "a")
                    .or(term("k0", "b").or(term("k0", "c")))
                    .and(not(term("k0", "d").or(term("k0", "e")))),
            ]),
            terms(&[&["a", "b", "c"]], &["d", "e"])
        );
        assert_eq!(parse(vec![term("k0", "中文")]), terms(&[&["中文"]], &[]));
        assert_eq!(parse(vec![term("k0", "エラ")]), terms(&[&["エラ"]], &[]));
        assert_eq!(parse(vec![col("k0").eq(lit("x"))]), Some(None));
        for filters in [
            // The complement of a posting also holds NULL text.
            vec![not(term("k0", "a"))],
            vec![term("k0", "a"), term("v0", "b")],
            vec![term("", "a")],
            // Not a string column.
            vec![term("v0", "a")],
            // Never in lowercased text, or not decided by native positions.
            vec![term("k0", "A")],
            vec![term("k0", "")],
            vec![term("k0", "a b-")],
            vec![term("k0", "-a")],
            vec![term("k0", "naïve x")],
            // A term with CJK characters matches as a substring, so an edge
            // may be part of a longer token.
            vec![term("k0", "中")],
            vec![term("k0", "a中文")],
            vec![term("k0", "エ")],
            // A phrase needs positions.
            vec![term("k0", "a"), term("k0", "a b")],
            vec![term("k0", "a"), not(term("k0", "a_b"))],
            vec![not(term("k0", "a").or(term("k0", "b")))],
            vec![term("k0", "a").or(not(term("k0", "b")))],
            vec![term("k0", "a").or(term("v0", "b"))],
            vec![term("k0", "a").or(col("k0").eq(lit("x")))],
            vec![term("k0", "a").and(term("k0", "b")).or(term("k0", "c"))],
            // Term calls on the raw column.
            vec![udf.call(vec![col("k0"), lit("a")])],
        ] {
            assert_eq!(parse(filters.clone()), None, "{filters:?}");
        }
        // A row selection keeps conditions on other columns, but the proven
        // part can't evaluate one on the text column.
        let select = |filters: Vec<Expr>| selection_terms(&metadata, &filters);
        let other = col("k1").eq(lit("x")).or(col("v0").gt(lit(1)));
        assert_eq!(parse(vec![term("k0", "a"), other.clone()]), None);
        assert_eq!(
            select(vec![term("k0", "a"), other.clone()]),
            terms(&[&["a"]], &[]).flatten()
        );
        for filters in [
            vec![term("k0", "a"), col("k0").like(lit("%b%"))],
            vec![term("k0", "a"), other.clone().or(col("k0").eq(lit("x")))],
            vec![term("k0", "a").or(other.clone())],
            vec![not(term("k0", "a")), other],
        ] {
            assert_eq!(select(filters.clone()), None, "{filters:?}");
        }
        let mut positioned = metadata.clone();
        let options = positioned.column_metadatas[0]
            .column_schema
            .fulltext_options()
            .unwrap()
            .unwrap()
            .with_positions(true)
            .unwrap();
        positioned.column_metadatas[0]
            .column_schema
            .set_fulltext_options(&options)
            .unwrap();
        assert_eq!(
            AggrFilters::new(
                &positioned,
                &[
                    term("k0", "a").or(term("k0", "b c")),
                    not(term("k0", "d_e"))
                ]
            )
            .map(|filters| filters.terms),
            terms(&[&["a", "b c"]], &["d_e"])
        );
        // The column must have lowered native postings.
        for metadata in [
            metadata_with_primary_key(vec![0, 1], false),
            indexed(true, FulltextBackend::Tantivy),
            indexed(false, FulltextBackend::Bloom),
        ] {
            assert!(AggrFilters::new(&metadata, &[term("k0", "a")]).is_none());
        }
    }

    #[test]
    fn test_metadata_aggr_rejects_non_arrow_float_equalities() {
        use datatypes::arrow::datatypes::DataType as ArrowType;

        for (value, data_type) in [
            (
                ScalarValue::Float32(Some(f32::from_bits(0x7fc0_0001))),
                ArrowType::Float32,
            ),
            (
                ScalarValue::Float64(Some(f64::from_bits(0x7ff8_0000_0000_0001))),
                ArrowType::Float64,
            ),
            (ScalarValue::Float64(Some(-0.0)), ArrowType::Float64),
        ] {
            let filter = col("k0").eq(lit(value));
            assert!(eq_literal(&filter, "k0", &data_type).is_none());
        }
        let ordinary = col("k0").eq(lit(1.5f64));
        assert!(eq_literal(&ordinary, "k0", &ArrowType::Float64).is_some());
    }

    #[tokio::test]
    async fn test_metadata_aggr_narrowed_partition_falls_back() {
        use partition::expr::col as partition_col;

        let original_scope = partition_col("k0").gt_eq(Value::String("a".into()));
        let file = FileHandle::new(
            FileMeta {
                partition_expr: Some(original_scope.clone().into()),
                ..file(0, 10, 3, true).meta_ref().clone()
            },
            new_noop_file_purger(),
        );
        let mut input = input(vec![file], &[]).await;
        input.region_partition_expr = Some(original_scope);
        assert_eq!(exact_count(&input, &ScanRequest::default()), Some(3));
        input.region_partition_expr = Some(partition_col("k0").gt_eq(Value::String("x".into())));
        assert_eq!(exact_count(&input, &ScanRequest::default()), None);
    }

    #[tokio::test]
    async fn test_metadata_aggr_file_timestamp_unit_overflow() {
        for (start, end) in [(i64::MIN / 1000 - 1, 0), (0, i64::MAX / 1000 + 1), (-1, 1)] {
            let file = FileHandle::new(
                FileMeta {
                    time_range: (Timestamp::new_second(start), Timestamp::new_second(end)),
                    ..file(0, 0, 2, true).meta_ref().clone()
                },
                new_noop_file_purger(),
            );
            let mut input = input(vec![file], &[]).await;
            let fits = start == -1;
            assert_eq!(
                exact_count(&input, &ScanRequest::default()),
                fits.then_some(2),
            );
            input.append_mode = true;
            assert_eq!(input.scanner_properties().total_rows_is_exact(), fits);
        }
    }

    #[tokio::test]
    async fn test_metadata_aggr_split_plan() {
        use api::v1::OpType;
        use datatypes::arrow::array::{TimestampMillisecondArray, UInt8Array};
        use datatypes::arrow::record_batch::RecordBatch;
        use parquet::file::statistics::Statistics;
        use store_api::storage::consts::OP_TYPE_COLUMN_NAME;

        use crate::access_layer::{Metrics, OperationType, SstWriteRequest, WriteType};
        use crate::cache::{CacheManager, CacheStrategy};
        use crate::region::options::MergeMode;
        use crate::sst::FormatType;
        use crate::sst::parquet::WriteOptions;
        use crate::test_util::sst_util::{
            new_flat_source_from_record_batches, new_record_batch_by_range, sst_region_metadata,
        };

        let env = SchedulerEnv::new().await;
        let metadata = Arc::new(sst_region_metadata());
        let cache = Arc::new(
            CacheManager::builder()
                .sst_meta_cache_size(1024 * 1024)
                .disable_sst_meta_cache_on_write()
                .build(),
        );
        let cache_strategy = CacheStrategy::EnableAll(cache.clone());
        let put = OpType::Put as u8;
        let delete = OpType::Delete as u8;
        let mut files = Vec::new();
        for (timestamps, operations) in [
            (vec![10_000, 15_000, 20_000], vec![put; 3]),
            (vec![0, 8_000], vec![put, delete]),
        ] {
            let batch = new_record_batch_by_range(&["a", "b"], 0, timestamps.len());
            let schema = batch.schema();
            let mut columns = batch.columns().to_vec();
            columns[schema.index_of("ts").unwrap()] =
                Arc::new(TimestampMillisecondArray::from(timestamps));
            let has_delete = operations.contains(&delete);
            columns[schema.index_of(OP_TYPE_COLUMN_NAME).unwrap()] =
                Arc::new(UInt8Array::from(operations));
            let batch = RecordBatch::try_new(schema, columns).unwrap();
            let source = new_flat_source_from_record_batches(vec![batch])
                .with_dedup_mode(Some(MergeMode::LastRow));
            let output = env
                .access_layer
                .write_sst(
                    SstWriteRequest {
                        index_build_inputs: None,
                        op_type: OperationType::Flush,
                        metadata: metadata.clone(),
                        source,
                        cache_manager: cache.clone(),
                        max_sequence: None,
                        sst_write_format: FormatType::Flat,
                        preserve_row_sequence: false,
                        index_options: Default::default(),
                        index_config: Default::default(),
                        inverted_index_config: Default::default(),
                        fulltext_index_config: Default::default(),
                        bloom_filter_index_config: Default::default(),
                    },
                    &WriteOptions::default(),
                    &mut Metrics::new(WriteType::Flush),
                )
                .await
                .unwrap();
            assert_eq!(output.len(), 1);
            let info = &output[0];
            let footer = info.file_metadata.as_ref().unwrap();
            assert!(has_deduped_sst_marker(footer));
            assert_eq!(has_only_puts(footer.row_groups()), !has_delete);
            if has_delete {
                let op_column = footer
                    .row_group(0)
                    .columns()
                    .iter()
                    .find(|column| column.column_path().string() == OP_TYPE_COLUMN_NAME)
                    .unwrap();
                let Some(Statistics::Int32(stats)) = op_column.statistics() else {
                    panic!("expected op-type statistics");
                };
                assert_eq!(stats.min_opt().copied(), Some(i32::from(put.min(delete))));
                assert_eq!(stats.max_opt().copied(), Some(i32::from(put.max(delete))));
            }
            let (min, max) = extract_primary_key_range(footer, &metadata).unwrap();
            let file = FileHandle::new(
                FileMeta {
                    region_id: metadata.region_id,
                    file_id: info.file_id,
                    file_size: info.file_size,
                    time_range: info.time_range,
                    num_rows: info.num_rows as u64,
                    num_row_groups: info.num_row_groups,
                    primary_key_min: Some(min),
                    primary_key_max: Some(max),
                    dedup_marker_trusted: true,
                    format: info.format.clone(),
                    ..Default::default()
                },
                new_noop_file_purger(),
            );
            assert!(file.dedup_marker_trusted());
            files.push(file);
        }
        let residual = &files[1];
        let build_input = |request: &ScanRequest| {
            let mapper = FlatProjectionMapper::new(&metadata, [0, 1, 2, 3]).unwrap();
            ScanInput::builder(env.access_layer.clone(), mapper)
                .with_files(files.clone())
                .with_cache(cache_strategy.clone())
                .with_predicate(PredicateGroup::new(&metadata, &request.filters).unwrap())
                .with_time_range(Some(build_time_range_predicate(
                    "ts",
                    TimeUnit::Millisecond,
                    &request.filters,
                )))
                .build()
        };
        let assert_split = |result| {
            let Some(MetadataAggr::Split(plan)) = result else {
                panic!("expected metadata and residual sources");
            };
            assert_eq!(plan.stats.exact_rows, Some(3));
            let [index] = plan.remaining_file_indices.as_slice() else {
                panic!("expected one residual file");
            };
            assert_eq!(files[*index].file_id(), residual.file_id());
        };
        let hint = MetadataAggrHint::row_count();
        let request = ScanRequest {
            metadata_aggr_hint: Some(hint.clone()),
            ..Default::default()
        };
        let input = build_input(&request);
        assert_eq!(classify(&input, &request, true).unwrap().exact.len(), 2);
        assert_split(prepare(&input, &request, &hint, true).await);

        let request = ScanRequest {
            filters: vec![
                col("ts").gt_eq(lit(ScalarValue::TimestampMillisecond(Some(5_000), None))),
            ],
            ..request
        };
        let input = build_input(&request);
        assert_eq!(classify(&input, &request, true).unwrap().remaining, vec![1]);
        assert!(!input.can_manifest_prune_file(residual));
        let footer = env
            .access_layer
            .read_sst(residual.clone())
            .cache(cache_strategy.clone())
            .read_statistics()
            .await
            .unwrap();
        assert!(bounds_match(
            residual,
            &footer,
            metadata.time_index_column().column_id,
            true
        ));
        assert!(
            cache
                .get_parquet_meta_data_from_mem_cache(residual.file_id())
                .await
                .is_some()
        );
        assert_split(prepare(&input, &request, &hint, true).await);

        cache.remove_parquet_meta_data(residual.file_id()).await;
        assert!(
            cache
                .get_parquet_meta_data_from_mem_cache(residual.file_id())
                .await
                .is_none()
        );
        assert!(prepare(&input, &request, &hint, true).await.is_none());
    }

    #[tokio::test]
    async fn test_metadata_aggr_split_plan_unknown_and_no_exact() {
        let split = |files| async move {
            match counted(&input(files, &[]).await, &ScanRequest::default()) {
                Some(MetadataAggr::Split(plan)) => {
                    Some((plan.stats.exact_rows?, plan.remaining_file_indices.len()))
                }
                Some(MetadataAggr::Exact(_)) => panic!("unexpected exact count"),
                Some(MetadataAggr::Uncounted(_)) | None => None,
            }
        };
        // A residual file with an unknown row count is scanned as usual.
        assert_eq!(
            split(vec![file(0, 10, 3, true), file(20, 30, 0, true)]).await,
            Some((3, 1))
        );
        // Without an exact file the scan stays unchanged.
        assert_eq!(
            split(vec![file(0, 10, 3, true), file(5, 15, 2, true)]).await,
            None
        );
    }

    /// Memtable ranges are bounded by their containers, never by the rows
    /// they held when captured.
    #[tokio::test]
    async fn test_metadata_aggr_memtable_containers() {
        let split = |memtables: Vec<MemRangeBuilder>| async move {
            let files = vec![file(0, 10, 3, true), file(20, 30, 2, true)];
            let input = input_with_memtables(files, &[], memtables).await;
            match counted(&input, &ScanRequest::default()) {
                Some(MetadataAggr::Split(plan)) => {
                    Some((plan.stats.exact_rows?, plan.remaining_file_indices.len()))
                }
                Some(MetadataAggr::Exact(_)) => panic!("memtables must stay residual"),
                Some(MetadataAggr::Uncounted(_)) | None => None,
            }
        };
        // The memtable only holds a row at 0, but its container reaches 15,
        // so a later write may land in the first file's range.
        assert_eq!(
            split(vec![memtable((0, 0), Some((0, 15)), 1)]).await,
            Some((2, 1))
        );
        // A container disjoint from both files leaves them exact.
        assert_eq!(
            split(vec![memtable((40, 40), Some((40, 49)), 1)]).await,
            Some((5, 0))
        );
        // Touching endpoints overlap; both bounds are inclusive.
        assert_eq!(
            split(vec![memtable((31, 31), Some((30, 39)), 1)]).await,
            Some((3, 1))
        );
        // Without a known container no file is exact, whatever the data range.
        assert_eq!(split(vec![memtable((40, 40), None, 1)]).await, None);
        assert_eq!(
            split(vec![
                memtable((40, 40), Some((40, 49)), 1),
                memtable((50, 50), None, 1),
            ])
            .await,
            None
        );
    }

    #[tokio::test]
    async fn test_metadata_aggr_time_extrema_and_empty_stats() {
        let empty = input(vec![], &[]).await;
        let ts_id = empty.region_metadata().time_index_column().column_id;
        let min_only = MetadataAggrHint::default().with_column(ts_id, ColumnStatFlags::min());
        let both = MetadataAggrHint::row_count()
            .with_column(ts_id, ColumnStatFlags::min().union(ColumnStatFlags::max()));

        // Empty scan yields exact 0 rows and AllNull extrema for requested sides.
        let Some(MetadataAggr::Exact(stats)) = counted(
            &empty,
            &ScanRequest {
                metadata_aggr_hint: Some(min_only.clone()),
                ..Default::default()
            },
        ) else {
            panic!("expected empty exact stats");
        };
        assert_eq!(stats.exact_rows, Some(0));
        assert_eq!(
            stats.columns[&ts_id],
            ExactColumnStats {
                null_count: None,
                min_value: ExactValueStat::AllNull,
                max_value: ExactValueStat::Absent,
            }
        );

        // Multi-file scan aggregates converted timestamp bounds and preserves Absent on unrequested max.
        let populated = input(vec![file(100, 350, 3, true), file(500, 900, 2, true)], &[]).await;
        let Some(MetadataAggr::Exact(stats)) = counted(
            &populated,
            &ScanRequest {
                metadata_aggr_hint: Some(both),
                ..Default::default()
            },
        ) else {
            panic!("expected exact stats");
        };
        assert_eq!(stats.exact_rows, Some(5));
        assert_eq!(
            stats.columns[&ts_id],
            ExactColumnStats {
                null_count: None,
                min_value: ExactValueStat::Value(ScalarValue::TimestampMillisecond(
                    Some(100),
                    None
                )),
                max_value: ExactValueStat::Value(ScalarValue::TimestampMillisecond(
                    Some(900),
                    None
                )),
            }
        );

        // Unsupported non-time column requests fail closed.
        let non_time = MetadataAggrHint::default().with_column(0, ColumnStatFlags::min());
        assert!(
            counted(
                &populated,
                &ScanRequest {
                    metadata_aggr_hint: Some(non_time),
                    ..Default::default()
                },
            )
            .is_none()
        );
    }

    #[tokio::test]
    async fn test_aggr_filters_utf8_dictionary_and_cast_normalization() {
        use api::v1::SemanticType;
        use datafusion_expr::expr::{Cast, TryCast};
        use datatypes::arrow::datatypes::DataType as ArrowDataType;
        use datatypes::prelude::ConcreteDataType;
        use datatypes::schema::ColumnSchema;
        use store_api::metadata::{ColumnMetadata, RegionMetadataBuilder};

        let x = |start, end, rows| keyed_file(start, end, rows, ("x", 1), ("x", 9));
        let dict_lit = |key_type: ArrowDataType, val: Option<&str>| {
            lit(ScalarValue::Dictionary(
                Box::new(key_type),
                Box::new(ScalarValue::Utf8(val.map(str::to_string))),
            ))
        };
        let utf8_cast = |inner: Expr| Expr::Cast(Cast::new(Box::new(inner), ArrowDataType::Utf8));
        let utf8_try_cast =
            |inner: Expr| Expr::TryCast(TryCast::new(Box::new(inner), ArrowDataType::Utf8));

        for (filters, expected) in [
            // Dictionary(UInt32, Utf8) literal in both operand positions.
            (
                vec![col("k0").eq(dict_lit(ArrowDataType::UInt32, Some("x")))],
                Some(5),
            ),
            (
                vec![dict_lit(ArrowDataType::UInt32, Some("x")).eq(col("k0"))],
                Some(5),
            ),
            // Single-layer lossless Cast / TryCast to Utf8 in both operand positions.
            (vec![utf8_cast(col("k0")).eq(lit("x"))], Some(5)),
            (vec![lit("x").eq(utf8_cast(col("k0")))], Some(5)),
            (vec![utf8_try_cast(col("k0")).eq(lit("x"))], Some(5)),
            (
                vec![utf8_cast(col("k0")).eq(dict_lit(ArrowDataType::UInt32, Some("x")))],
                Some(5),
            ),
            // Dictionary-wrapped NULL must be rejected.
            (
                vec![col("k0").eq(dict_lit(ArrowDataType::UInt32, None))],
                None,
            ),
            // Non-UInt32 dictionary key type must be rejected.
            (
                vec![col("k0").eq(dict_lit(ArrowDataType::Int32, Some("x")))],
                None,
            ),
            // Nested Cast and non-Utf8 target Cast must be rejected.
            (vec![utf8_cast(utf8_cast(col("k0"))).eq(lit("x"))], None),
            (
                vec![
                    Expr::Cast(Cast::new(Box::new(col("k0")), ArrowDataType::Int64)).eq(lit(1i64)),
                ],
                None,
            ),
        ] {
            let files = vec![x(0, 10, 3), x(20, 30, 2)];
            let input = input(files, &filters).await;
            let request = ScanRequest {
                filters,
                metadata_aggr_hint: Some(MetadataAggrHint::row_count()),
                ..Default::default()
            };
            assert_eq!(exact_count(&input, &request), expected, "{request:?}");
        }

        // Non-Utf8 dense primary key columns must reject Utf8 casts and dictionary literals.
        let mut builder = RegionMetadataBuilder::new(RegionId::new(123, 789));
        builder
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new("i0", ConcreteDataType::int64_datatype(), true),
                semantic_type: SemanticType::Tag,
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
            .primary_key(vec![1]);
        let int_metadata = builder.build().unwrap();
        assert!(AggrFilters::new(&int_metadata, &[col("i0").eq(lit(42i64))]).is_some());
        assert!(AggrFilters::new(&int_metadata, &[utf8_cast(col("i0")).eq(lit("42"))]).is_none());
        assert!(
            AggrFilters::new(
                &int_metadata,
                &[col("i0").eq(dict_lit(ArrowDataType::UInt32, Some("42")))]
            )
            .is_none()
        );
    }
    #[rstest::rstest]
    #[case::cold(false)]
    #[case::compact_only(true)]
    #[tokio::test]
    async fn test_metadata_aggr_cold_footer_budget(#[case] compact_only: bool) {
        use api::v1::OpType;
        use datatypes::arrow::array::{TimestampMillisecondArray, UInt8Array};
        use datatypes::arrow::record_batch::RecordBatch;
        use store_api::storage::consts::OP_TYPE_COLUMN_NAME;

        use crate::access_layer::{Metrics, OperationType, SstWriteRequest, WriteType};
        use crate::cache::{
            CacheManager, CacheStrategy, SstMetaPreparation, prepare_sst_meta_sync,
        };
        use crate::region::options::MergeMode;
        use crate::sst::FormatType;
        use crate::sst::parquet::WriteOptions;
        use crate::test_util::sst_util::{
            new_flat_source_from_record_batches, new_record_batch_by_range, sst_region_metadata,
        };

        let env = SchedulerEnv::new().await;
        let metadata = Arc::new(sst_region_metadata());
        let ts_id = metadata.time_index_column().column_id;
        let cache = Arc::new(
            CacheManager::builder()
                .sst_meta_cache_size(1024 * 1024)
                .disable_sst_meta_cache_on_write()
                .build(),
        );
        let cache_strategy = CacheStrategy::EnableAll(cache.clone());
        let put = OpType::Put as u8;
        let mut files = Vec::new();
        for (tags, start_ts, end_ts) in [
            (["a", "b"], 1_000, 2_000),
            (["c", "d"], 10_000, 11_000),
            (["a", "b"], 1_000, 2_000),
        ] {
            let batch = new_record_batch_by_range(&tags, 0, 2);
            let schema = batch.schema();
            let mut columns = batch.columns().to_vec();
            columns[schema.index_of("ts").unwrap()] =
                Arc::new(TimestampMillisecondArray::from(vec![start_ts, end_ts]));
            columns[schema.index_of(OP_TYPE_COLUMN_NAME).unwrap()] =
                Arc::new(UInt8Array::from(vec![put; 2]));
            let batch = RecordBatch::try_new(schema, columns).unwrap();
            let source = new_flat_source_from_record_batches(vec![batch])
                .with_dedup_mode(Some(MergeMode::LastRow));
            let output = env
                .access_layer
                .write_sst(
                    SstWriteRequest {
                        index_build_inputs: None,
                        op_type: OperationType::Flush,
                        metadata: metadata.clone(),
                        source,
                        cache_manager: cache.clone(),
                        max_sequence: None,
                        sst_write_format: FormatType::Flat,
                        preserve_row_sequence: false,
                        index_options: Default::default(),
                        index_config: Default::default(),
                        inverted_index_config: Default::default(),
                        fulltext_index_config: Default::default(),
                        bloom_filter_index_config: Default::default(),
                    },
                    &WriteOptions::default(),
                    &mut Metrics::new(WriteType::Flush),
                )
                .await
                .unwrap();
            let info = &output[0];
            let footer = info.file_metadata.as_ref().unwrap();
            let (min, max) = extract_primary_key_range(footer, &metadata).unwrap();
            let file = FileHandle::new(
                FileMeta {
                    region_id: metadata.region_id,
                    file_id: info.file_id,
                    file_size: info.file_size,
                    time_range: info.time_range,
                    num_rows: info.num_rows as u64,
                    num_row_groups: info.num_row_groups,
                    primary_key_min: Some(min),
                    primary_key_max: Some(max),
                    dedup_marker_trusted: true,
                    format: info.format.clone(),
                    ..Default::default()
                },
                new_noop_file_purger(),
            );
            if compact_only {
                let SstMetaPreparation::Prepared(prepared) = prepare_sst_meta_sync(
                    "test.parquet",
                    Arc::unwrap_or_clone(footer.clone()),
                    Some(metadata.clone()),
                    PageIndexPolicy::Skip,
                )
                .unwrap() else {
                    panic!("expected a compact footer");
                };
                cache.put_compact_sst_meta(file.file_id(), prepared.compact);
            }
            files.push(file);
        }
        let hint = MetadataAggrHint::row_count()
            .with_column(ts_id, ColumnStatFlags::min().union(ColumnStatFlags::max()));
        let request = ScanRequest {
            metadata_aggr_hint: Some(hint.clone()),
            ..Default::default()
        };
        let mapper = FlatProjectionMapper::new(&metadata, [0, 1, 2, 3]).unwrap();
        let mut input = ScanInput::builder(env.access_layer.clone(), mapper)
            .with_files(files.clone())
            .with_cache(cache_strategy)
            .with_predicate(PredicateGroup::new(&metadata, &[]).unwrap())
            .with_time_range(Some(TimestampRange::min_to_max()))
            .build();
        input.append_mode = true;

        if compact_only {
            for file in &files {
                assert!(
                    cache
                        .get_parquet_meta_data_from_mem_cache(file.file_id())
                        .await
                        .is_none()
                );
            }
            let Some(MetadataAggr::Exact(stats)) =
                prepare_with_cold_footer_budget(&input, &request, &hint, false, 1).await
            else {
                panic!("compact footers should fit within the cold read budget");
            };
            assert_eq!(stats.exact_rows, Some(6));
            return;
        }

        // With `allow_partial = false` and budget = 1 over 3 cold files, abort
        // without issuing wasted cold footer fetches.
        assert!(
            prepare_with_cold_footer_budget(&input, &request, &hint, false, 1)
                .await
                .is_none()
        );
        for file in &files {
            assert!(
                cache
                    .get_parquet_meta_data_from_mem_cache(file.file_id())
                    .await
                    .is_none()
            );
        }

        // Simulate an older offline replacement with stale key bounds. The third
        // file appears disjoint in the manifest but duplicates the first file's
        // rows. With a budget of one its footer is left unread.
        input.append_mode = false;
        input.files[2] = FileHandle::new(
            FileMeta {
                primary_key_min: files[1].meta_ref().primary_key_min.clone(),
                primary_key_max: files[1].meta_ref().primary_key_max.clone(),
                ..files[2].meta_ref().clone()
            },
            new_noop_file_purger(),
        );
        let classification = classify(&input, &request, true).unwrap();
        assert_eq!(classification.exact, vec![0, 1, 2]);
        assert!(classification.remaining.is_empty());
        assert!(
            prepare_with_cold_footer_budget(&input, &request, &hint, true, 1)
                .await
                .is_none(),
            "an unread residual footer could hide an overlap with counted rows"
        );
        input.files[2] = files[2].clone();
        input.append_mode = true;

        // With `allow_partial = true` and budget = 1, only the first cold file
        // is fetched into cache; the remaining two cold files stay residual.
        let Some(MetadataAggr::Split(split)) =
            prepare_with_cold_footer_budget(&input, &request, &hint, true, 1).await
        else {
            panic!("expected partial split within cold budget");
        };
        assert_eq!(split.stats.exact_rows, Some(2));
        assert_eq!(split.remaining_file_indices, vec![1, 2]);
        assert!(
            cache
                .get_parquet_meta_data_from_mem_cache(files[0].file_id())
                .await
                .is_some()
        );
        assert!(
            cache
                .get_parquet_meta_data_from_mem_cache(files[1].file_id())
                .await
                .is_none()
        );
    }
}
