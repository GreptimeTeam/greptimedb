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

//! Scans a region according to the scan request.

pub(crate) mod aggr;
pub(crate) mod bounds;
#[cfg(any(test, feature = "test", feature = "testing"))]
pub use aggr::overlap as metadata_aggr_overlap;

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fmt;
use std::num::NonZeroU64;
use std::sync::{Arc, LazyLock, OnceLock};
use std::time::Instant;

use api::v1::SemanticType;
use async_stream::try_stream;
use common_error::ext::BoxedError;
use common_recordbatch::adapter::RegionQueryStatCounters;
use common_recordbatch::filter::SimpleFilterEvaluator;
use common_recordbatch::{QueryMemoryTracker, SendableRecordBatchStream};
use common_telemetry::tracing::Instrument;
use common_telemetry::{debug, error, tracing, warn};
use common_time::Timestamp;
use common_time::range::TimestampRange;
use datafusion::optimizer::simplify_expressions::ExprSimplifier;
use datafusion::physical_plan::DisplayFormatType;
use datafusion::physical_plan::expressions::DynamicFilterPhysicalExpr;
use datafusion_common::pruning::PruningStatistics;
use datafusion_common::{Column, ScalarValue, ToDFSchema};
use datafusion_expr::Expr;
use datafusion_expr::simplify::SimplifyContext;
use datafusion_expr::utils::expr_to_columns;
use datatypes::arrow::array::{ArrayRef, BooleanArray, UInt64Array};
use datatypes::extension::json::is_json2_extension_type;
use datatypes::prelude::ConcreteDataType;
use datatypes::types::json_type::JsonNativeType;
use datatypes::value::timestamp_to_scalar_value;
use futures::{FutureExt, StreamExt};
use mito_codec::row_converter::{SortField, build_primary_key_codec_with_fields};
use parquet::file::metadata::PageIndexPolicy;
use partition::expr::PartitionExpr;
use serde_json::{Value as JsonValue, json};
use smallvec::SmallVec;
use snafu::{OptionExt, ResultExt, ensure};
use store_api::metadata::{ColumnMetadata, RegionMetadata, RegionMetadataRef};
use store_api::region_engine::{
    MetadataAggrStats, PartitionRange, RegionScanner, RegionScannerRef, ScanSplit, ScanSplitKind,
    ScannerProperties, StatisticsSplit, TermRowsSplit, TimeRangeFingerprint, TimeRangeRows,
};
use store_api::storage::{
    ColumnId, MetadataTagScan, RegionId, ScanReadPolicy, ScanRequest, SequenceNumber,
    SequenceRange, TimeSeriesDistribution, TimeSeriesRowSelector,
};
use table::predicate::{
    Predicate, build_time_range_predicate, extract_time_range_without_bucketing,
};
use tokio::sync::{Semaphore, mpsc};
use tokio::task::JoinHandle;

use crate::access_layer::AccessLayerRef;
use crate::cache::CacheStrategy;
#[cfg(feature = "enterprise")]
use crate::cache::remote_cache::RemoteReadContext;
use crate::config::DEFAULT_MAX_CONCURRENT_SCAN_FILES;
use crate::error::{
    EvalPartitionFilterSnafu, InvalidPartitionExprSnafu, InvalidRequestSnafu, JoinSnafu,
    RegionSequenceDomainBrokenSnafu, Result, SequenceRangeUnsupportedSnafu, UnexpectedSnafu,
};
#[cfg(feature = "enterprise")]
use crate::extension::{BoxedExtensionRangeProvider, ExtensionRange};
use crate::memtable::{MemtableRange, RangesOptions};
use crate::metrics::READ_SST_COUNT;
use crate::read::compat::{self, FlatCompatBatch};
use crate::read::flat_projection::FlatProjectionMapper;
use crate::read::key_order::KeyOrderedRanges;
use crate::read::range::{FileRangeBuilder, MemRangeBuilder, RangeMeta, RowGroupIndex};
use crate::read::range_cache::{ScanRequestFingerprint, implied_time_range_from_exprs};
use crate::read::read_columns::ReadColumns;
use crate::read::scan_util::PartitionMetricsList;
use crate::read::seq_scan::SeqScan;
use crate::read::series_scan::SeriesScan;
use crate::read::stream::ScanBatchStream;
use crate::read::unordered_scan::UnorderedScan;
use crate::read::{BoxedRecordBatchStream, RecordBatch};
use crate::region::options::MergeMode;
use crate::region::version::VersionRef;
use crate::sst::file::FileHandle;
use crate::sst::index::bloom_filter::applier::{
    BloomFilterIndexApplierBuilder, BloomFilterIndexApplierRef,
};
use crate::sst::index::fulltext_index::applier::FulltextIndexApplierRef;
use crate::sst::index::fulltext_index::applier::builder::FulltextIndexApplierBuilder;
use crate::sst::index::inverted_index::applier::InvertedIndexApplierRef;
use crate::sst::index::inverted_index::applier::builder::InvertedIndexApplierBuilder;
use crate::sst::parquet::Json2RewriteTargets;
use crate::sst::parquet::file_range::PreFilterMode;
use crate::sst::parquet::json_path_index::JsonPathDirectory;
use crate::sst::parquet::reader::{ReaderMetrics, collect_json2_non_null_paths};
use crate::sst::primary_key::PrimaryKeyRangeMapper;

const QUERY_IGNORE_FILE_NOT_FOUND_ENV: &str = "GREPTIME_QUERY_IGNORE_FILE_NOT_FOUND";

/// Emergency switch for serving partial results when a referenced SST is missing.
///
/// The query and compaction readers share it: compaction reads a missing input as an empty
/// range and then removes it from the manifest, so enabling the switch also accepts losing that
/// input's rows.
static QUERY_IGNORE_FILE_NOT_FOUND: LazyLock<bool> = LazyLock::new(|| {
    match std::env::var(QUERY_IGNORE_FILE_NOT_FOUND_ENV).as_deref() {
        Ok("true") => {
            warn!(
                "Queries may return partial results and compaction may drop missing rows because {QUERY_IGNORE_FILE_NOT_FOUND_ENV} is enabled"
            );
            true
        }
        Ok("false") | Err(std::env::VarError::NotPresent) => false,
        _ => {
            warn!("Invalid {QUERY_IGNORE_FILE_NOT_FOUND_ENV}, expected true or false");
            false
        }
    }
});

/// Returns whether a read may skip a referenced SST that is gone.
///
/// Compaction consults the same switch as the query path. Skipping there is lossy, because the
/// edit it publishes removes the skipped input from the manifest.
pub(crate) fn ignore_file_not_found() -> bool {
    *QUERY_IGNORE_FILE_NOT_FOUND
}

/// A scanner scans a region and returns a [SendableRecordBatchStream].
pub(crate) enum Scanner {
    /// Sequential scan.
    Seq(SeqScan),
    /// Unordered scan.
    Unordered(UnorderedScan),
    /// Per-series scan.
    Series(SeriesScan),
}

impl Scanner {
    /// Returns a [SendableRecordBatchStream] to retrieve scan results from all partitions.
    #[tracing::instrument(level = tracing::Level::DEBUG, skip_all)]
    pub(crate) async fn scan(&self) -> Result<SendableRecordBatchStream, BoxedError> {
        match self {
            Scanner::Seq(seq_scan) => seq_scan.build_stream(),
            Scanner::Unordered(unordered_scan) => unordered_scan.build_stream().await,
            Scanner::Series(series_scan) => series_scan.build_stream().await,
        }
    }

    /// Create a stream of [`Batch`] by this scanner.
    pub(crate) fn scan_batch(&self) -> Result<ScanBatchStream> {
        match self {
            Scanner::Seq(x) => x.scan_all_partitions(),
            Scanner::Unordered(x) => x.scan_all_partitions(),
            Scanner::Series(x) => x.scan_all_partitions(),
        }
    }
}

#[cfg(test)]
impl Scanner {
    /// Returns number of files to scan.
    pub(crate) fn num_files(&self) -> usize {
        match self {
            Scanner::Seq(seq_scan) => seq_scan.input().num_files(),
            Scanner::Unordered(unordered_scan) => unordered_scan.input().num_files(),
            Scanner::Series(series_scan) => series_scan.input().num_files(),
        }
    }

    /// Returns number of memtables to scan.
    pub(crate) fn num_memtables(&self) -> usize {
        match self {
            Scanner::Seq(seq_scan) => seq_scan.input().num_memtables(),
            Scanner::Unordered(unordered_scan) => unordered_scan.input().num_memtables(),
            Scanner::Series(series_scan) => series_scan.input().num_memtables(),
        }
    }

    /// Returns SST file ids to scan.
    pub(crate) fn file_ids(&self) -> Vec<crate::sst::file::RegionFileId> {
        match self {
            Scanner::Seq(seq_scan) => seq_scan.input().file_ids(),
            Scanner::Unordered(unordered_scan) => unordered_scan.input().file_ids(),
            Scanner::Series(series_scan) => series_scan.input().file_ids(),
        }
    }

    pub(crate) fn index_ids(&self) -> Vec<crate::sst::file::RegionIndexId> {
        match self {
            Scanner::Seq(seq_scan) => seq_scan.input().index_ids(),
            Scanner::Unordered(unordered_scan) => unordered_scan.input().index_ids(),
            Scanner::Series(series_scan) => series_scan.input().index_ids(),
        }
    }

    pub(crate) fn snapshot_sequence(&self) -> Option<SequenceNumber> {
        match self {
            Scanner::Seq(seq_scan) => seq_scan.input().snapshot_sequence,
            Scanner::Unordered(unordered_scan) => unordered_scan.input().snapshot_sequence,
            Scanner::Series(series_scan) => series_scan.input().snapshot_sequence,
        }
    }

    /// Sets the target partitions for the scanner. It can controls the parallelism of the scanner.
    pub(crate) fn set_target_partitions(&mut self, target_partitions: usize) {
        use store_api::region_engine::PrepareRequest;

        let request = PrepareRequest::default().with_target_partitions(target_partitions);
        match self {
            Scanner::Seq(seq_scan) => seq_scan.prepare(request).unwrap(),
            Scanner::Unordered(unordered_scan) => unordered_scan.prepare(request).unwrap(),
            Scanner::Series(series_scan) => series_scan.prepare(request).unwrap(),
        }
    }
}

#[cfg_attr(doc, aquamarine::aquamarine)]
/// Helper to scans a region by [ScanRequest].
///
/// [ScanRegion] collects SSTs and memtables to scan without actually reading them. It
/// creates a [Scanner] to actually scan these targets in [Scanner::scan()].
///
/// ```mermaid
/// classDiagram
/// class ScanRegion {
///     -VersionRef version
///     -ScanRequest request
///     ~scanner() Scanner
///     ~seq_scan() SeqScan
/// }
/// class Scanner {
///     <<enumeration>>
///     SeqScan
///     UnorderedScan
///     +scan() SendableRecordBatchStream
/// }
/// class SeqScan {
///     -ScanInput input
///     +build() SendableRecordBatchStream
/// }
/// class UnorderedScan {
///     -ScanInput input
///     +build() SendableRecordBatchStream
/// }
/// class ScanInput {
///     -ProjectionMapper mapper
///     -Option~TimeRange~ time_range
///     -Option~Predicate~ predicate
///     -Vec~MemtableRef~ memtables
///     -Vec~FileHandle~ files
/// }
/// class ProjectionMapper {
///     ~output_schema() SchemaRef
///     ~convert(Batch) RecordBatch
/// }
/// ScanRegion -- Scanner
/// ScanRegion o-- ScanRequest
/// Scanner o-- SeqScan
/// Scanner o-- UnorderedScan
/// SeqScan o-- ScanInput
/// UnorderedScan o-- ScanInput
/// Scanner -- SendableRecordBatchStream
/// ScanInput o-- ProjectionMapper
/// SeqScan -- SendableRecordBatchStream
/// UnorderedScan -- SendableRecordBatchStream
/// ```
pub(crate) struct ScanRegion {
    /// Version of the region at scan.
    version: VersionRef,
    /// Access layer of the region.
    access_layer: AccessLayerRef,
    /// Scan request.
    request: ScanRequest,
    /// Cache.
    cache_strategy: CacheStrategy,
    /// Maximum number of SST files to scan concurrently.
    max_concurrent_scan_files: usize,
    scan_memory_tracker: Option<QueryMemoryTracker>,
    experimental_metadata_aggr: bool,
    /// Whether to ignore inverted index.
    ignore_inverted_index: bool,
    /// Whether to ignore fulltext index.
    ignore_fulltext_index: bool,
    /// Whether to ignore bloom filter.
    ignore_bloom_filter: bool,
    /// Start time of the scan task.
    start_time: Option<Instant>,
    /// Whether to filter out the deleted rows.
    /// Usually true for normal read, and false for scan for compaction.
    filter_deleted: bool,
    /// Files and exact sequence capability selected together by the engine.
    exact_selection: Option<(Vec<FileHandle>, Option<SequenceRange>)>,
    /// Counters that should receive query-load metrics.
    query_stat_counters: Option<RegionQueryStatCounters>,
    /// Whether scanned batches keep the time index and internal columns even if the
    /// query doesn't need them.
    keep_fixed_columns: bool,
    #[cfg(feature = "enterprise")]
    extension_range_provider: Option<BoxedExtensionRangeProvider>,
}

impl ScanRegion {
    /// Creates a [ScanRegion].
    pub(crate) fn new(
        version: VersionRef,
        access_layer: AccessLayerRef,
        request: ScanRequest,
        cache_strategy: CacheStrategy,
    ) -> ScanRegion {
        ScanRegion {
            version,
            access_layer,
            request,
            cache_strategy,
            max_concurrent_scan_files: DEFAULT_MAX_CONCURRENT_SCAN_FILES,
            scan_memory_tracker: None,
            experimental_metadata_aggr: false,
            ignore_inverted_index: false,
            ignore_fulltext_index: false,
            ignore_bloom_filter: false,
            start_time: None,
            filter_deleted: true,
            exact_selection: None,
            query_stat_counters: None,
            keep_fixed_columns: false,
            #[cfg(feature = "enterprise")]
            extension_range_provider: None,
        }
    }

    /// Sets counters that should receive query-load metrics.
    #[must_use]
    pub(crate) fn with_query_stat_counters(mut self, counters: RegionQueryStatCounters) -> Self {
        self.query_stat_counters = Some(counters);
        self
    }

    /// Sets maximum number of SST files to scan concurrently.
    #[must_use]
    pub(crate) fn with_max_concurrent_scan_files(
        mut self,
        max_concurrent_scan_files: usize,
    ) -> Self {
        self.max_concurrent_scan_files = max_concurrent_scan_files;
        self
    }

    pub(crate) fn with_scan_memory_tracker(mut self, tracker: QueryMemoryTracker) -> Self {
        self.scan_memory_tracker = Some(tracker);
        self
    }

    /// Enables optional exact-count preparation for hinted scalar count scans.
    pub(crate) fn with_experimental_metadata_aggr(mut self, enabled: bool) -> Self {
        self.experimental_metadata_aggr = enabled;
        self
    }

    /// Sets whether to ignore inverted index.
    #[must_use]
    pub(crate) fn with_ignore_inverted_index(mut self, ignore: bool) -> Self {
        self.ignore_inverted_index = ignore;
        self
    }

    /// Sets whether to ignore fulltext index.
    #[must_use]
    pub(crate) fn with_ignore_fulltext_index(mut self, ignore: bool) -> Self {
        self.ignore_fulltext_index = ignore;
        self
    }

    /// Sets whether to ignore bloom filter.
    #[must_use]
    pub(crate) fn with_ignore_bloom_filter(mut self, ignore: bool) -> Self {
        self.ignore_bloom_filter = ignore;
        self
    }

    #[must_use]
    pub(crate) fn with_start_time(mut self, now: Instant) -> Self {
        self.start_time = Some(now);
        self
    }

    #[cfg(feature = "enterprise")]
    pub(crate) async fn leader_tail(
        self,
        upper: SequenceNumber,
        read: crate::extension::NarthexReadRequest,
    ) -> Result<ScanBatchStream> {
        // Field predicates, deletes and the final limit belong after the merge
        // with persisted samples. The original limit remains a read hint.
        let keys_only = matches!(read, crate::extension::NarthexReadRequest::Series(_));
        let input = self.scan_input_with_keys_only(keys_only).await?;
        crate::read::series_scan::prepared::narthex::leader_tail(input, upper, read)
    }

    pub(crate) fn set_filter_deleted(&mut self, filter_deleted: bool) {
        self.filter_deleted = filter_deleted;
    }

    /// Keeps the time index and internal columns in scanned batches, for callers that
    /// read raw batches.
    pub(crate) fn keep_fixed_columns(&mut self) {
        self.keep_fixed_columns = true;
    }

    pub(crate) fn with_exact_selection(
        mut self,
        exact_selection: (Vec<FileHandle>, Option<SequenceRange>),
    ) -> Self {
        self.exact_selection = Some(exact_selection);
        self
    }

    #[cfg(feature = "enterprise")]
    pub(crate) fn set_extension_range_provider(
        &mut self,
        extension_range_provider: BoxedExtensionRangeProvider,
    ) {
        self.extension_range_provider = Some(extension_range_provider);
    }

    /// Returns a [Scanner] to scan the region.
    #[tracing::instrument(skip_all, fields(region_id = %self.region_id()))]
    pub(crate) async fn scanner(self) -> Result<Scanner> {
        if self.use_series_scan() {
            self.series_scan().await.map(Scanner::Series)
        } else if self.use_unordered_scan() {
            // If table is append only and there is no series row selector, we use unordered scan in query.
            // We still use seq scan in compaction.
            self.unordered_scan().await.map(Scanner::Unordered)
        } else {
            self.seq_scan().await.map(Scanner::Seq)
        }
    }

    /// Returns a [RegionScanner] to scan the region.
    #[tracing::instrument(
        level = tracing::Level::DEBUG,
        skip_all,
        fields(region_id = %self.region_id())
    )]
    pub(crate) async fn region_scanner(self) -> Result<RegionScannerRef> {
        if self.use_series_scan() {
            self.series_scan()
                .await
                .map(|scanner| Box::new(scanner) as _)
        } else if self.use_unordered_scan() {
            self.unordered_scan()
                .await
                .map(|scanner| Box::new(scanner) as _)
        } else {
            self.seq_scan().await.map(|scanner| Box::new(scanner) as _)
        }
    }

    /// Scan sequentially.
    #[tracing::instrument(skip_all, fields(region_id = %self.region_id()))]
    pub(crate) async fn seq_scan(self) -> Result<SeqScan> {
        let by_key = self.request.read_policy == ScanReadPolicy::BulkOnce
            && self.request.distribution.is_none();
        let input = self.scan_input().await?;
        if by_key && let Some(order) = KeyOrderedRanges::try_new(&input).await? {
            return Ok(SeqScan::with_key_ordered_ranges(input, order));
        }
        Ok(SeqScan::new(input))
    }

    /// Unordered scan.
    #[tracing::instrument(skip_all, fields(region_id = %self.region_id()))]
    pub(crate) async fn unordered_scan(self) -> Result<UnorderedScan> {
        let keep_fixed_columns = self.keep_fixed_columns;
        let mut input = self.scan_input().await?;
        // The projection mapper only reads the projected columns; nothing else in an
        // unordered scan reads the fixed columns under these conditions.
        input.skip_fixed_columns = !keep_fixed_columns
            && input.series_row_selector.is_none()
            && input.sequence_range.is_none()
            && !input
                .read_cols
                .column_ids_iter()
                .any(|id| id == input.region_metadata().time_index_column().column_id);
        // Each part reads a subset of the columns of `input`.
        if let Some(ScanSplitPlan::TermRows(plan)) = &mut input.split {
            plan.proven.skip_fixed_columns = input.skip_fixed_columns;
            plan.residual.skip_fixed_columns = input.skip_fixed_columns;
        }
        let query_start = input.query_start.unwrap_or_else(Instant::now);
        let ranges = RangeMeta::unordered_scan_ranges(&input).await;
        READ_SST_COUNT.observe(input.num_files() as f64);
        let stream_ctx = StreamContext::with_ranges(input, ranges, query_start);
        Ok(UnorderedScan::new(stream_ctx))
    }

    /// Scans by series.
    #[tracing::instrument(skip_all, fields(region_id = %self.region_id()))]
    pub(crate) async fn series_scan(self) -> Result<SeriesScan> {
        let input = self.scan_input().await?;
        Ok(SeriesScan::new(input))
    }

    /// Returns true if the region can use unordered scan for current request.
    fn use_unordered_scan(&self) -> bool {
        // We use unordered scan when:
        // 1. The region is in append mode.
        // 2. There is no series row selector.
        // 3. The required distribution is None or TimeSeriesDistribution::TimeWindowed.
        //
        // We still use seq scan in compaction.
        self.version.options.append_mode
            && self.request.series_row_selector.is_none()
            && (self.request.distribution.is_none()
                || self.request.distribution == Some(TimeSeriesDistribution::TimeWindowed))
    }

    /// Returns true if the request is a row count that the term postings of
    /// an append-mode region's files may answer.
    fn may_split_term_count(&self) -> bool {
        self.use_unordered_scan()
            && self.experimental_metadata_aggr
            && !self.ignore_fulltext_index
            && aggr::counts_term_rows(&self.version.metadata, &self.request)
    }

    /// Returns true if the region can use series scan for current request.
    fn use_series_scan(&self) -> bool {
        self.request.distribution == Some(TimeSeriesDistribution::PerSeries)
            || self.version.options.sst_format == Some(crate::sst::FormatType::Narthex)
    }

    /// Returns whether this request reads a normal append region with field filtering.
    fn allows_json_path_directory(&self) -> bool {
        self.version.options.append_mode
            && pre_filter_mode(
                self.version.options.append_mode,
                self.version.options.merge_mode(),
            ) == PreFilterMode::All
            && self.version.options.sst_format != Some(crate::sst::FormatType::Narthex)
            && !self.use_series_scan()
            && self.request.series_row_selector.is_none()
            && !self.request.exact_sequence_range
            && !self.request.skip_sst_files
            && self.request.metadata_tag_scan.is_none()
            && self.request.metadata_aggr_hint.is_none()
            && self.filter_deleted
    }

    /// Selects SST files through the pinned JSON2 path directory.
    ///
    /// The directory returns ordinal candidates only for predicates whose paths every file
    /// must hold. Original time and sequence filters still apply to the selected handles.
    fn select_json_path_files(
        &self,
        metadata: &RegionMetadataRef,
        extension_replaces_local_view: bool,
    ) -> Option<(Vec<FileHandle>, Arc<JsonPathDirectory>)> {
        if extension_replaces_local_view || !self.allows_json_path_directory() {
            return None;
        }
        let targets = collect_json2_non_null_paths(&self.request.filters, metadata);
        if targets.is_empty() {
            return None;
        }
        let directory = self.version.ssts.json_path_directory();
        let initial = directory.candidate_ordinals(metadata.as_ref(), &targets)?;
        let time_index = metadata.time_index_column();
        let unit = time_index.column_schema.data_type.as_timestamp()?.unit();
        let time_range =
            build_time_range_predicate(&time_index.column_schema.name, unit, &self.request.filters);
        let sst_min_sequence = self.request.sst_min_sequence.and_then(NonZeroU64::new);
        let levels = self.version.ssts.levels();
        let mut learned = false;
        if self.cache_strategy.sst_meta_cache_enabled() {
            let uncovered = directory.uncovered_candidates(metadata, &targets, &initial)?;
            for ordinal in uncovered {
                let slot = directory.file_slot(ordinal)?;
                let handle = levels
                    .get(slot.level as usize)?
                    .files
                    .get(&slot.region_file_id.file_id())?;
                if handle.file_id() != slot.region_file_id || handle.level() != slot.level {
                    return None;
                }
                if !file_matches_sst_filter(handle, &time_range, sst_min_sequence) {
                    continue;
                }
                if let Some(cached) = self
                    .cache_strategy
                    .get_sst_meta_data_from_mem_cache(handle.file_id(), PageIndexPolicy::Skip)
                    .now_or_never()
                    .flatten()
                    && let Some(stats) = cached.path_stats()
                {
                    let parquet = cached.parquet_metadata();
                    learned = true;
                    directory.learn(
                        handle,
                        cached.region_metadata().as_ref(),
                        parquet.file_metadata().schema_descr(),
                        stats,
                    );
                }
            }
        }
        let candidates = if learned {
            directory.candidate_ordinals(metadata.as_ref(), &targets)?
        } else {
            initial
        };
        let mut files = Vec::with_capacity(candidates.len() as usize);
        for ordinal in candidates.iter() {
            let slot = directory.file_slot(ordinal)?;
            let handle = levels
                .get(slot.level as usize)?
                .files
                .get(&slot.region_file_id.file_id())?;
            if handle.file_id() != slot.region_file_id || handle.level() != slot.level {
                return None;
            }
            if file_matches_sst_filter(handle, &time_range, sst_min_sequence) {
                files.push(handle.clone());
            }
        }
        Some((files, directory))
    }

    /// Creates a scan input.
    #[tracing::instrument(skip_all, fields(region_id = %self.region_id()))]
    pub(crate) async fn scan_input(self) -> Result<ScanInput> {
        self.scan_input_with_keys_only(false).await
    }

    async fn scan_input_with_keys_only(mut self, keys_only: bool) -> Result<ScanInput> {
        let metadata_tag_scan = self.request.metadata_tag_scan.clone();
        if metadata_tag_scan.is_some() {
            if self.version.options.sst_format != Some(crate::sst::FormatType::Narthex) {
                return InvalidRequestSnafu {
                    region_id: self.region_id(),
                    reason: "metadata tag scans require a Narthex format region".to_string(),
                }
                .fail();
            }
            if self.request.limit.is_some() {
                return InvalidRequestSnafu {
                    region_id: self.region_id(),
                    reason: "metadata tag scans cannot carry a limit".to_string(),
                }
                .fail();
            }
            if self.request.metadata_aggr_hint.is_some() {
                return InvalidRequestSnafu {
                    region_id: self.region_id(),
                    reason: "metadata tag scans cannot carry a metadata aggregate hint".to_string(),
                }
                .fail();
            }
            if self.request.memtable_min_sequence.is_some()
                || self.request.memtable_max_sequence.is_some()
            {
                return InvalidRequestSnafu {
                    region_id: self.region_id(),
                    reason: "metadata tag scans cannot carry an explicit memtable_min_sequence or memtable_max_sequence"
                        .to_string(),
                }
                .fail();
            }
            if self.request.sst_min_sequence.is_some()
                || self.request.skip_sst_files
                || self.request.snapshot_on_scan
                || self.request.exact_sequence_range
            {
                return InvalidRequestSnafu {
                    region_id: self.region_id(),
                    reason: "metadata tag scans cannot carry snapshot or sequence semantics"
                        .to_string(),
                }
                .fail();
            }
            if self.request.series_row_selector.is_some()
                || self.request.distribution.is_some()
                || self.request.output_ordering.is_some()
            {
                return InvalidRequestSnafu {
                    region_id: self.region_id(),
                    reason: "metadata tag scans cannot carry a row selector, distribution, or ordering hint"
                        .to_string(),
                }
                .fail();
            }
        }
        // Only SeqScan, and UnorderedScan for term counts, consume a split.
        // Other scanners can still use a full count when every source is
        // covered.
        let allow_partial =
            (!self.use_unordered_scan() || self.may_split_term_count()) && !self.use_series_scan();
        let time_range = self.build_time_range_predicate();
        #[cfg(feature = "enterprise")]
        let (extension_ranges, replace_memtables) = if !self.request.skip_sst_files
            && let Some(provider) = self.extension_range_provider.take()
        {
            let format = self.version.options.sst_format.unwrap_or_default();
            let sources = provider
                .find_sources(
                    format,
                    self.version.flushed_sequence,
                    time_range,
                    &self.request,
                )
                .await?;
            let prepared = sources.prepare(&mut self.version, &self.request)?;
            if prepared.replaces_local_view {
                // A denied exact read can still carry a preselected local file list.
                // Re-select from the new version without changing the denial.
                self.exact_selection = None;
            }
            (Some(prepared.ranges), prepared.replaces_local_view)
        } else {
            (None, false)
        };
        let metadata = &self.version.metadata;
        let sst_min_sequence = self.request.sst_min_sequence.and_then(NonZeroU64::new);
        let predicate = PredicateGroup::new(metadata, &self.request.filters)?;

        let read_col_ids =
            self.build_read_col_ids(self.request.projection.as_deref(), &predicate)?;
        let read_cols = self.build_read_columns(&read_col_ids)?;

        // The mapper always computes projected column ids as the schema of SSTs may change.
        let projection = self
            .request
            .projection
            .clone()
            .unwrap_or_else(|| (0..metadata.column_metadatas.len()).collect());
        let mapper = FlatProjectionMapper::new_with_read_columns(metadata, projection, read_cols)?;
        let mapper = if self.request.preserve_pk_dictionary_encoding {
            mapper.with_pk_dictionary_encoding()
        } else {
            mapper
        };
        let proven_reader = match aggr::term_column(metadata, &self.request) {
            Some(column_id) if self.experimental_metadata_aggr && !self.ignore_fulltext_index => {
                self.proven_reader(column_id)?
            }
            _ => None,
        };

        #[cfg(feature = "enterprise")]
        let extension_replaces_local_view = replace_memtables;
        #[cfg(not(feature = "enterprise"))]
        let extension_replaces_local_view = false;
        let (files, sequence_range, json_path_directory) =
            if let Some((files, sequence_range)) = self.exact_selection.take() {
                (files, sequence_range, None)
            } else if let Some((files, directory)) =
                self.select_json_path_files(metadata, extension_replaces_local_view)
            {
                (files, None, Some(directory))
            } else {
                let (files, sequence_range) = exact_sequence_range(&self.request, &self.version)?;
                (files, sequence_range, None)
            };
        if sst_min_sequence.is_some() && sequence_range.is_some() {
            return SequenceRangeUnsupportedSnafu {
                region_id: self.region_id(),
                min_seq: self.request.memtable_min_sequence.unwrap_or_default(),
                max_seq: self.request.memtable_max_sequence.unwrap_or_default(),
                reason:
                    "sst_min_sequence pruning hint is incompatible with exact sequence-range reads"
                        .to_string(),
            }
            .fail();
        }
        #[cfg(not(feature = "enterprise"))]
        let replace_memtables = false;
        let memtables = if replace_memtables {
            Vec::new()
        } else {
            self.version.memtables.list_memtables_with_time_ranges()
        };
        // Skip empty memtables and memtables out of time range.
        let mut mem_range_builders = Vec::new();
        // Narthex may serve raw-series output, which deduplicates append rows.
        // Keep field predicates residual so they cannot hide the newest row.
        // TODO: Derive effective append/merge options from raw-series read intent
        // before building ranges, and use them for both prefiltering and merging.
        // Append-mode raw reads should use append=false and LastRow for any format,
        // including Parquet; non-append reads should retain their merge mode, and
        // ordinary batch reads should retain the region options. This would replace
        // this format check and the extra LastRow reader in prepared series scans.
        let filter_mode =
            if self.version.options.sst_format == Some(crate::sst::FormatType::Narthex) {
                PreFilterMode::SkipFields
            } else {
                pre_filter_mode(
                    self.version.options.append_mode,
                    self.version.options.merge_mode(),
                )
            };

        let keys_only = keys_only || metadata_tag_scan.is_some();
        for (m, partition_range) in memtables {
            // check if memtable is empty by reading stats.
            let Some((start, end)) = m.stats().time_range() else {
                continue;
            };
            // The time range of the memtable is inclusive.
            let memtable_range = TimestampRange::new_inclusive(Some(start), Some(end));
            if !memtable_range.intersects(&time_range) {
                continue;
            }
            let options = RangesOptions::default().with_sequence(SequenceRange::new(
                self.request.memtable_min_sequence,
                self.request.memtable_max_sequence,
            ));
            let ranges_in_memtable = if keys_only {
                m.ranges(None, options.with_keys_only(true))?
            } else {
                m.ranges(
                    Some(&read_col_ids),
                    options
                        .with_predicate(predicate.clone())
                        .with_pre_filter_mode(filter_mode),
                )?
            };
            // A range bounds its rows by its captured content when it has one,
            // otherwise by its partition: memtables may keep accepting writes
            // after the range is built, but only inside their partition.
            let partition_range = partition_range.to_inclusive();
            for range in ranges_in_memtable.ranges.into_values() {
                let stats = range.stats().clone();
                let container = range.captured_time_range().or(partition_range);
                if keys_only
                    && let Some((start, end)) = container
                    && !TimestampRange::new_inclusive(Some(start), Some(end))
                        .intersects(&time_range)
                {
                    continue;
                }
                let builder = MemRangeBuilder::new(range, stats);
                mem_range_builders.push(match container {
                    Some(container) => builder.with_container_time_range(container),
                    None => builder,
                });
            }
        }

        let region_id = self.region_id();
        debug!(
            "Scan region {}, request: {:?}, time range: {:?}, memtables: {}, ssts_to_read: {}, append_mode: {}",
            region_id,
            self.request,
            time_range,
            mem_range_builders.len(),
            files.len(),
            self.version.options.append_mode,
        );

        // The index appliers read the cache strategy before the input builder applies the policy.
        self.cache_strategy = self
            .cache_strategy
            .with_read_policy(self.request.read_policy);
        let (non_field_filters, field_filters) = self.partition_by_field_filters();
        let inverted_index_appliers = [
            self.build_invereted_index_applier(&non_field_filters),
            self.build_invereted_index_applier(&field_filters),
        ];
        let bloom_filter_appliers = [
            self.build_bloom_filter_applier(&non_field_filters),
            self.build_bloom_filter_applier(&field_filters),
        ];
        let fulltext_index_appliers = [
            self.build_fulltext_index_applier(&non_field_filters),
            self.build_fulltext_index_applier(&field_filters),
        ];

        // Queries share the version's storage alias and window width; each file
        // adds its own path, size, owner and time bounds.
        #[cfg(feature = "enterprise")]
        let remote_read = self.cache_strategy.remote_cache().map(|_| {
            Arc::new(RemoteReadContext {
                storage_name: self.version.options.storage.clone(),
                time_window_size: self
                    .version
                    .compaction_time_window
                    .map(|window| window.as_secs() as i64),
                logical_region_id: Some(self.version.metadata.region_id),
            })
        });
        #[cfg(feature = "enterprise")]
        let input = ScanInput::builder(self.access_layer, mapper)
            .with_time_range(Some(time_range))
            .with_remote_read(remote_read);
        #[cfg(not(feature = "enterprise"))]
        let input = ScanInput::builder(self.access_layer, mapper).with_time_range(Some(time_range));
        let input = input
            .with_predicate(predicate)
            .with_memtables(mem_range_builders)
            .with_files(files)
            .with_json_path_directory(json_path_directory)
            .with_ignore_file_not_found(*QUERY_IGNORE_FILE_NOT_FOUND)
            .with_narthex_format(
                self.version.options.sst_format == Some(crate::sst::FormatType::Narthex),
            )
            .with_narthex_series_indexes(
                self.version
                    .ssts
                    .series_indexes()
                    .values()
                    .cloned()
                    .collect(),
            )
            .with_primary_key_mapper(self.version.ssts.primary_key_mapper())
            .with_cache(self.cache_strategy)
            .with_inverted_index_appliers(inverted_index_appliers)
            .with_bloom_filter_index_appliers(bloom_filter_appliers)
            .with_fulltext_index_appliers(fulltext_index_appliers)
            .with_max_concurrent_scan_files(self.max_concurrent_scan_files)
            .with_scan_memory_tracker(self.scan_memory_tracker)
            .with_start_time(self.start_time)
            .with_append_mode(self.version.options.append_mode)
            .with_filter_deleted(self.filter_deleted)
            .with_merge_mode(self.version.options.merge_mode())
            .with_series_row_selector(self.request.series_row_selector)
            .with_distribution(self.request.distribution)
            .with_read_policy(self.request.read_policy)
            .with_explain_flat_format(
                self.version.options.sst_format == Some(crate::sst::FormatType::Flat),
            )
            .with_snapshot_sequence(
                self.request
                    .snapshot_on_scan
                    .then_some(self.request.memtable_max_sequence)
                    .flatten(),
            )
            .with_sequence_range(sequence_range)
            .with_query_stat_counters(self.query_stat_counters)
            .with_metadata_tag_scan(metadata_tag_scan.clone());
        #[cfg(feature = "enterprise")]
        let input = if let Some(ranges) = extension_ranges {
            if sequence_range.is_some() {
                // Defense in depth: the engine already rejects exact
                // sequence-range reads on follower regions with an extension
                // provider, but if one ever reaches the reader, fail closed
                // here rather than letting unfiltered extension streams bypass
                // the row-level sequence filter and emit out-of-range rows.
                return SequenceRangeUnsupportedSnafu {
                    region_id,
                    min_seq: self.request.memtable_min_sequence.unwrap_or_default(),
                    max_seq: self.request.memtable_max_sequence.unwrap_or_default(),
                    reason:
                        "exact sequence-range reads are unsupported when an extension range provider is present"
                            .to_string(),
                }
                .fail();
            }

            debug!("Find extension ranges: {ranges:?}");
            input.with_extension_ranges(ranges)
        } else {
            input
        };
        let mut input = input.build();
        input.row_preserving_request = request_preserves_rows(&self.request);
        if input.allows_exact_row_count() && input.files.is_empty() && input.memtables.is_empty() {
            input.metadata_aggr_stats = Some(MetadataAggrStats::exact_rows(0));
        }
        if self.experimental_metadata_aggr
            && let Some(hint) = self.request.metadata_aggr_hint.as_ref()
            && !hint.is_empty()
            && !(hint.required_columns.is_empty()
                && (input.metadata_aggr_stats.is_some()
                    || (input.append_mode
                        && input.predicate_group().predicate_without_region().is_none()
                        && input.source_row_counts_are_exact())))
        {
            // Reuse the scan's manifest time pruning, even for manifests from
            // older offline tools.
            match aggr::prepare(&input, &self.request, hint, allow_partial)
                .boxed()
                .await
            {
                Some(aggr::MetadataAggr::Exact(stats)) => input.metadata_aggr_stats = Some(stats),
                Some(aggr::MetadataAggr::Split(plan)) => {
                    input.split = Some(ScanSplitPlan::Statistics(plan));
                }
                None => {}
            }
        }
        if input.can_narrow_file_rows() {
            if let Some(plan) = proven_reader
                .and_then(|reader| TermSelectionPlan::new(&input, &self.request, reader))
            {
                input.split = Some(ScanSplitPlan::TermRows(Box::new(plan)));
            } else if self.experimental_metadata_aggr
                && let Some(topk) = aggr::TimeTopKRows::new(&input, &self.request)
            {
                input.file_rows = Some(aggr::FileRows::TimeTopK(Arc::new(topk)));
            }
        }
        Ok(input)
    }

    /// Builds how the files whose postings prove the rows of the term filters
    /// on `column_id` are read: without the term filters and without that
    /// column.
    fn proven_reader(&self, column_id: ColumnId) -> Result<Option<ProvenReader>> {
        let metadata = &self.version.metadata;
        let Some(column_index) = metadata.column_index_by_id(column_id) else {
            return Ok(None);
        };
        let projection: Vec<usize> = self
            .request
            .projection
            .clone()
            .unwrap_or_else(|| (0..metadata.column_metadatas.len()).collect())
            .into_iter()
            .filter(|index| *index != column_index)
            .collect();
        let filters = aggr::without_term_filters(&self.request.filters);
        let predicate = PredicateGroup::new(metadata, &filters)?;
        let read_col_ids = self.build_read_col_ids(Some(&projection), &predicate)?;
        let read_cols = self.build_read_columns(&read_col_ids)?;
        let mapper =
            FlatProjectionMapper::new_with_read_columns(metadata, projection, read_cols.clone())?;
        let mapper = if self.request.preserve_pk_dictionary_encoding {
            mapper.with_pk_dictionary_encoding()
        } else {
            mapper
        };
        Ok(Some(ProvenReader {
            predicate,
            read_cols,
            mapper: Arc::new(mapper),
        }))
    }

    /// Builds the deduplicated root column ids required by the projection and
    /// predicate.
    fn build_read_col_ids(
        &self,
        projection: Option<&[usize]>,
        predicate: &PredicateGroup,
    ) -> Result<Vec<ColumnId>> {
        let metadata = &self.version.metadata;
        let Some(projection) = projection else {
            return Ok(metadata
                .column_metadatas
                .iter()
                .map(|col| col.column_id)
                .collect());
        };

        let mut read_col_ids = Vec::new();
        let mut seen = HashSet::new();
        for idx in projection {
            let col_id = metadata
                .column_metadatas
                .get(*idx)
                .with_context(|| InvalidRequestSnafu {
                    region_id: metadata.region_id,
                    reason: format!("projection index {} is out of bounds", idx),
                })?
                .column_id;
            let inserted = seen.insert(col_id);
            if !inserted && self.request.metadata_tag_scan.is_some() {
                return InvalidRequestSnafu {
                    region_id: metadata.region_id,
                    reason: "metadata tag scan projection contains duplicate columns".to_string(),
                }
                .fail();
            }
            // DataFusion's logical `OptimizeProjections` rule deduplicates pushed-down
            // projection indices via `RequiredIndices::compact()`.
            debug_assert!(
                inserted,
                "projection contains duplicate column id: {}",
                col_id
            );
            // Keep the projection order.
            read_col_ids.push(col_id);
        }

        if projection.is_empty() {
            let time_index = metadata.time_index_column().column_id;
            if seen.insert(time_index) {
                read_col_ids.push(time_index);
            }
        }

        let mut extra_col_names = HashSet::new();
        let mut cols = HashSet::new();

        if let Some(p) = predicate.predicate_without_region() {
            for expr in p.exprs() {
                cols.clear();
                if expr_to_columns(expr, &mut cols).is_err() {
                    continue;
                }
                extra_col_names.extend(cols.iter().map(|col| col.name.clone()));
            }
        }

        if let Some(expr) = predicate.region_partition_expr() {
            expr.collect_column_names(&mut extra_col_names);
        }

        if !extra_col_names.is_empty() {
            for col in &metadata.column_metadatas {
                if extra_col_names.remove(&col.column_schema.name) && !seen.contains(&col.column_id)
                {
                    read_col_ids.push(col.column_id);
                }
            }
            if !extra_col_names.is_empty() {
                warn!(
                    "Some columns in filters are not found in region {}: {:?}",
                    metadata.region_id, extra_col_names
                );
            }
        }
        Ok(read_col_ids)
    }

    /// Builds logical read columns and attaches JSON2 target types when needed.
    ///
    /// The behavior about JSON2 is as follows:
    /// - JSON2 columns without hints use Variant to read the whole column.
    /// - Hints targeting non-JSON2 read columns are rejected.
    fn build_read_columns(&self, col_ids: &[ColumnId]) -> Result<ReadColumns> {
        let metadata = &self.version.metadata;
        let json_type_hint = &self.request.json_type_hint;

        let has_json2 = metadata
            .schema
            .arrow_schema()
            .fields()
            .iter()
            .any(is_json2_extension_type);

        if !has_json2 && json_type_hint.is_empty() {
            return Ok(ReadColumns::new(col_ids.iter().copied()));
        }

        let mut json_target_types = BTreeMap::new();
        for &col_id in col_ids {
            let Some(col) = metadata.column_by_id(col_id) else {
                continue;
            };
            let col_name = &col.column_schema.name;
            let hint = json_type_hint.get(col_name);
            if !col.column_schema.data_type.is_json2() {
                ensure!(
                    hint.is_none(),
                    InvalidRequestSnafu {
                        region_id: metadata.region_id,
                        reason: format!(
                            "JSON type hint targets non-JSON2 column {} (id: {}, type: {})",
                            col_name, col_id, col.column_schema.data_type
                        ),
                    }
                );
                continue;
            }
            let target_type = hint.cloned().unwrap_or(JsonNativeType::Variant);
            json_target_types.insert(col_id, target_type);
        }
        Ok(ReadColumns::new(col_ids.iter().copied()).with_json_target_types(json_target_types))
    }

    fn region_id(&self) -> RegionId {
        self.version.metadata.region_id
    }

    /// Build time range predicate from filters.
    fn build_time_range_predicate(&self) -> TimestampRange {
        let time_index = self.version.metadata.time_index_column();
        let unit = time_index
            .column_schema
            .data_type
            .as_timestamp()
            .expect("Time index must have timestamp-compatible type")
            .unit();
        build_time_range_predicate(&time_index.column_schema.name, unit, &self.request.filters)
    }

    /// Partitions filters into two groups: non-field filters and field filters.
    /// Returns `(non_field_filters, field_filters)`.
    fn partition_by_field_filters(&self) -> (Vec<Expr>, Vec<Expr>) {
        let field_columns = self
            .version
            .metadata
            .field_columns()
            .map(|col| &col.column_schema.name)
            .collect::<HashSet<_>>();

        let mut columns = HashSet::new();

        self.request.filters.iter().cloned().partition(|expr| {
            columns.clear();
            // `expr_to_columns` won't return error.
            if expr_to_columns(expr, &mut columns).is_err() {
                // If we can't extract columns, treat it as non-field filter
                return true;
            }
            // Return true for non-field filters (partition puts true cases in first vec)
            !columns
                .iter()
                .any(|column| field_columns.contains(&column.name))
        })
    }

    /// Use the latest schema to build the inverted index applier.
    fn build_invereted_index_applier(&self, filters: &[Expr]) -> Option<InvertedIndexApplierRef> {
        if self.ignore_inverted_index {
            return None;
        }

        let file_cache = self.cache_strategy.write_cache().map(|w| w.file_cache());
        let inverted_index_cache = self.cache_strategy.inverted_index_cache().cloned();

        let puffin_metadata_cache = self.cache_strategy.puffin_metadata_cache().cloned();

        InvertedIndexApplierBuilder::new(
            self.access_layer.table_dir().to_string(),
            self.access_layer.path_type(),
            self.access_layer.object_store().clone(),
            self.version.metadata.as_ref(),
            self.version.metadata.inverted_indexed_column_ids(
                self.version
                    .options
                    .index_options
                    .inverted_index
                    .ignore_column_ids
                    .iter(),
            ),
            self.access_layer.puffin_manager_factory().clone(),
        )
        .with_file_cache(file_cache, self.cache_strategy.download_on_miss())
        .with_inverted_index_cache(inverted_index_cache)
        .with_puffin_metadata_cache(puffin_metadata_cache)
        .build(filters)
        .inspect_err(|err| warn!(err; "Failed to build invereted index applier"))
        .ok()
        .flatten()
        .map(Arc::new)
    }

    /// Use the latest schema to build the bloom filter index applier.
    fn build_bloom_filter_applier(&self, filters: &[Expr]) -> Option<BloomFilterIndexApplierRef> {
        if self.ignore_bloom_filter {
            return None;
        }

        let file_cache = self.cache_strategy.write_cache().map(|w| w.file_cache());
        let bloom_filter_index_cache = self.cache_strategy.bloom_filter_index_cache().cloned();
        let puffin_metadata_cache = self.cache_strategy.puffin_metadata_cache().cloned();

        BloomFilterIndexApplierBuilder::new(
            self.access_layer.table_dir().to_string(),
            self.access_layer.path_type(),
            self.access_layer.object_store().clone(),
            self.version.metadata.as_ref(),
            self.access_layer.puffin_manager_factory().clone(),
        )
        .with_file_cache(file_cache, self.cache_strategy.download_on_miss())
        .with_bloom_filter_index_cache(bloom_filter_index_cache)
        .with_puffin_metadata_cache(puffin_metadata_cache)
        .build(filters)
        .inspect_err(|err| warn!(err; "Failed to build bloom filter index applier"))
        .ok()
        .flatten()
        .map(Arc::new)
    }

    /// Use the latest schema to build the fulltext index applier.
    fn build_fulltext_index_applier(&self, filters: &[Expr]) -> Option<FulltextIndexApplierRef> {
        if self.ignore_fulltext_index {
            return None;
        }

        let file_cache = self.cache_strategy.write_cache().map(|w| w.file_cache());
        let puffin_metadata_cache = self.cache_strategy.puffin_metadata_cache().cloned();
        let bloom_filter_index_cache = self.cache_strategy.bloom_filter_index_cache().cloned();
        FulltextIndexApplierBuilder::new(
            self.access_layer.table_dir().to_string(),
            self.access_layer.path_type(),
            self.access_layer.object_store().clone(),
            self.access_layer.puffin_manager_factory().clone(),
            self.version.metadata.as_ref(),
        )
        .with_file_cache(file_cache, self.cache_strategy.download_on_miss())
        .with_puffin_metadata_cache(puffin_metadata_cache)
        .with_bloom_filter_cache(bloom_filter_index_cache)
        .build(filters)
        .inspect_err(|err| warn!(err; "Failed to build fulltext index applier"))
        .ok()
        .flatten()
        .map(Arc::new)
    }
}

/// Returns true if the time range of a SST `file` matches the `predicate`.
pub(crate) fn file_in_range(file: &FileHandle, predicate: &TimestampRange) -> bool {
    if predicate == &TimestampRange::min_to_max() {
        return true;
    }
    // end timestamp of a SST is inclusive.
    let (start, end) = file.time_range();
    let file_ts_range = TimestampRange::new_inclusive(Some(start), Some(end));
    file_ts_range.intersects(predicate)
}

fn file_matches_sst_filter(
    file: &FileHandle,
    time_range: &TimestampRange,
    sst_min_sequence: Option<NonZeroU64>,
) -> bool {
    file_in_range(file, time_range)
        && match (sst_min_sequence, file.meta_ref().sequence) {
            (Some(min_sequence), Some(file_sequence)) => file_sequence > min_sequence,
            // A missing file sequence is treated as newer than the SST pruning hint.
            (Some(_), None) | (None, _) => true,
        }
}

/// Whether the scan request leaves the source rows visible before predicates.
pub(crate) fn request_preserves_rows(request: &ScanRequest) -> bool {
    request.series_row_selector.is_none()
        && request.limit.is_none()
        && request.memtable_min_sequence.is_none()
        && request.memtable_max_sequence.is_none()
        && request.sst_min_sequence.is_none()
        && !request.snapshot_on_scan
        && !request.exact_sequence_range
        && !request.skip_sst_files
}

/// Returns true if `time_range` contains the inclusive time range of `file`.
fn time_range_covers_file(time_range: Option<&TimestampRange>, file: &FileHandle) -> bool {
    let Some(time_range) = time_range else {
        return false;
    };
    let (start, end) = file.time_range();
    time_range.contains(&start) && time_range.contains(&end)
}

/// A scan of the rows matching term filters split into the files whose
/// postings prove those rows, read without the filtered column, and the rest.
/// Which files are proven is decided once when either part first reads a
/// file, so the parts read disjoint files whose union is every source.
pub(crate) struct TermSelectionPlan {
    /// Input of the files that may be proven.
    pub(crate) proven: ScanInput,
    /// Input of every source, skipping the files that turn out proven.
    pub(crate) residual: ScanInput,
}

/// How the files of a [TermSelectionPlan] whose rows postings prove are read.
pub(crate) struct ProvenReader {
    predicate: PredicateGroup,
    read_cols: ReadColumns,
    mapper: Arc<FlatProjectionMapper>,
}

impl TermSelectionPlan {
    fn new(input: &ScanInput, request: &ScanRequest, reader: ProvenReader) -> Option<Self> {
        let decision = Arc::new(aggr::TermDecision::new(input, request)?);
        let mut proven = input.with_sources(decision.files().to_vec(), Vec::new())?;
        proven.region_partition_expr = reader.predicate.region_partition_expr().cloned();
        proven.predicate = reader.predicate;
        proven.read_cols = reader.read_cols;
        proven.mapper = reader.mapper;
        proven.file_rows = Some(aggr::FileRows::Proven(decision.clone()));
        let mut residual = input.with_sources(input.files.clone(), input.memtables.clone())?;
        residual.file_rows = Some(aggr::FileRows::Residual(decision));
        // Neither part is a series scan, so neither keeps the distribution.
        proven.distribution = None;
        residual.distribution = None;
        Some(Self { proven, residual })
    }
}

/// Sources of a scan split off for an optimizer rule. See [ScanSplit].
pub(crate) enum ScanSplitPlan {
    Statistics(aggr::StatisticsSplitPlan),
    TermRows(Box<TermSelectionPlan>),
}

impl ScanSplitPlan {
    fn kind(&self) -> ScanSplitKind {
        match self {
            ScanSplitPlan::Statistics(_) => ScanSplitKind::Statistics,
            ScanSplitPlan::TermRows(_) => ScanSplitKind::TermRows,
        }
    }
}

/// Returns the metadata statistics of `split`, prepared for a scanner with
/// `properties`. See [RegionScanner::statistics_split_stats].
pub(crate) fn split_stats<'a>(
    split: &'a Option<ScanSplitPlan>,
    properties: &ScannerProperties,
) -> Option<&'a MetadataAggrStats> {
    match split {
        Some(ScanSplitPlan::Statistics(plan)) if !properties.distinguish_partition_range => {
            Some(&plan.stats)
        }
        _ => None,
    }
}

/// Takes `split`, prepared for a scanner of `input` with `properties`, if it
/// is of `kind`. `part` builds the scanner of each part from its input. The
/// residual of a statistics split reads the remaining files and every
/// memtable of `input`. See [RegionScanner::take_split].
pub(crate) fn take_split(
    split: &mut Option<ScanSplitPlan>,
    kind: ScanSplitKind,
    properties: &ScannerProperties,
    input: &ScanInput,
    part: impl Fn(ScanInput) -> RegionScannerRef,
) -> Option<ScanSplit> {
    if properties.distinguish_partition_range || split.as_ref()?.kind() != kind {
        return None;
    }
    match split.take()? {
        ScanSplitPlan::Statistics(plan) => {
            let files = plan
                .remaining_file_indices
                .iter()
                .map(|&index| input.files[index].clone())
                .collect();
            let residual = input.with_sources(files, input.memtables.clone())?;
            Some(ScanSplit::Statistics(StatisticsSplit {
                stats: plan.stats,
                residual: part(residual),
            }))
        }
        ScanSplitPlan::TermRows(plan) => Some(ScanSplit::TermRows(TermRowsSplit {
            proven: part(plan.proven),
            residual: part(plan.residual),
        })),
    }
}

/// Common input for different scanners.
pub struct ScanInput {
    /// Statistics proven against this read view and the complete static predicate.
    pub(crate) metadata_aggr_stats: Option<MetadataAggrStats>,
    /// Whether the request leaves the source rows visible before predicates.
    row_preserving_request: bool,
    /// Sources split off for an optimizer rule, taken by the scanner.
    pub(crate) split: Option<ScanSplitPlan>,
    /// How the scan narrows the rows it reads of each file, if it does.
    pub(crate) file_rows: Option<aggr::FileRows>,
    /// Region SST access layer.
    pub(crate) access_layer: AccessLayerRef,
    /// Maps projected Batches to RecordBatches.
    pub(crate) mapper: Arc<FlatProjectionMapper>,
    /// Hint that the scan streams metadata tag values instead of samples.
    pub(crate) metadata_tag_scan: Option<MetadataTagScan>,
    /// The columns to read from memtables and SSTs.
    /// Notice this is different from the columns in `mapper` which are projected columns.
    /// But this read columns might also include non-projected columns needed for filtering.
    pub(crate) read_cols: ReadColumns,
    /// Time range filter for time index.
    pub(crate) time_range: Option<TimestampRange>,
    /// Cached analysis of the finalized scan request.
    scan_analysis: Option<ScanAnalysis>,
    /// Predicate to push down.
    pub(crate) predicate: PredicateGroup,
    /// Region partition expr applied at read time.
    region_partition_expr: Option<PartitionExpr>,
    /// Memtable range builders for memtables in the time range..
    pub(crate) memtables: Vec<MemRangeBuilder>,
    /// Handles to SST files to scan.
    pub(crate) files: Vec<FileHandle>,
    pub(crate) narthex_series_indexes: Vec<FileHandle>,
    /// Narthex regions require prepared reads, even before the first flush.
    pub(crate) narthex_format: bool,
    /// Shares the pinned schema's encoded defaults across parallel range readers.
    primary_key_mapper: OnceLock<Arc<PrimaryKeyRangeMapper>>,
    /// Scan-wide hint for rows in an execution batch.
    batch_size: usize,
    /// Cache.
    pub(crate) cache_strategy: CacheStrategy,
    /// Ignores file not found error.
    ignore_file_not_found: bool,
    /// Maximum number of SST files to scan concurrently.
    pub(crate) max_concurrent_scan_files: usize,
    /// Shared scan quota for projected SST row groups; absent during compaction.
    scan_memory_tracker: Option<QueryMemoryTracker>,
    /// Index appliers.
    inverted_index_appliers: [Option<InvertedIndexApplierRef>; 2],
    bloom_filter_index_appliers: [Option<BloomFilterIndexApplierRef>; 2],
    fulltext_index_appliers: [Option<FulltextIndexApplierRef>; 2],
    /// Start time of the query.
    pub(crate) query_start: Option<Instant>,
    /// The region is using append mode.
    pub(crate) append_mode: bool,
    /// Whether to remove deletion markers.
    pub(crate) filter_deleted: bool,
    /// Mode to merge duplicate rows.
    pub(crate) merge_mode: MergeMode,
    /// Hint to select rows from time series.
    pub(crate) series_row_selector: Option<TimeSeriesRowSelector>,
    /// Hint for the required distribution of the scanner.
    pub(crate) distribution: Option<TimeSeriesDistribution>,
    /// Whether the region's configured SST format is flat.
    explain_flat_format: bool,
    /// Snapshot upper bound bound at scan open and propagated back to the caller.
    pub(crate) snapshot_sequence: Option<SequenceNumber>,
    /// Set only when the region preserves per-row sequences
    /// (`preserve_row_sequence` on an append-only table) and the scan
    /// carries an explicit exact range. When set, SST readers apply the same
    /// `(checkpoint, upper_bound]` row-level filter as memtables.
    pub(crate) sequence_range: Option<SequenceRange>,
    /// Whether this scan is for compaction.
    pub(crate) compaction: bool,
    /// Whether SST batches may leave out the time index and internal columns. See
    /// [ParquetReaderBuilder::skip_fixed_columns](crate::sst::parquet::reader::ParquetReaderBuilder::skip_fixed_columns).
    pub(crate) skip_fixed_columns: bool,
    /// Max number of compaction inputs decoded concurrently ahead of the merge.
    /// Values below 2 decode inputs on the merging task.
    pub(crate) compaction_read_parallelism: usize,
    /// Compaction-only JSON2 physical rewrite targets.
    json2_rewrite_targets: Json2RewriteTargets,
    /// File-level JSON2 path directory of the pinned version.
    json_path_directory: Option<Arc<JsonPathDirectory>>,
    /// Counters that should receive query-load metrics.
    pub(crate) query_stat_counters: Option<RegionQueryStatCounters>,
    /// Remote-cache settings of the region, absent when no shared cache exists.
    #[cfg(feature = "enterprise")]
    pub(crate) remote_read: Option<Arc<RemoteReadContext>>,
    #[cfg(feature = "enterprise")]
    extension_ranges: Vec<ExtensionRange>,
}

/// Cached output of scan request analysis: the optional range-cache fingerprint
/// plus the derived implied time range used by range cache and prefilter.
#[derive(Clone)]
struct ScanAnalysis {
    /// `None` when the scan is not eligible for range caching.
    fingerprint: Option<ScanRequestFingerprint>,
    /// `Some(r)` = all time-only predicates are guaranteed true on `r` (in the
    /// column's `TimeUnit`).
    /// `None`    = there is no analyzable time-only predicate or at least one
    /// predicate could not be proven (e.g. `OR`), so the time-filter
    /// optimization is disabled for this scan.
    implied_time_range: Option<TimestampRange>,
}

/// Builder for a finalized [ScanInput].
pub(crate) struct ScanInputBuilder {
    input: ScanInput,
    read_policy: ScanReadPolicy,
}

impl ScanInput {
    /// Returns this scan restricted to the given sources, sharing the read
    /// view and every query setting. Opens no SST data.
    pub(crate) fn with_sources(
        &self,
        files: Vec<FileHandle>,
        memtables: Vec<MemRangeBuilder>,
    ) -> Option<Self> {
        #[cfg(feature = "enterprise")]
        if !self.extension_ranges.is_empty() {
            return None;
        }
        Some(Self {
            metadata_aggr_stats: None,
            row_preserving_request: self.row_preserving_request,
            split: None,
            file_rows: None,
            metadata_tag_scan: self.metadata_tag_scan.clone(),
            access_layer: self.access_layer.clone(),
            mapper: self.mapper.clone(),
            read_cols: self.read_cols.clone(),
            time_range: self.time_range,
            scan_analysis: self.scan_analysis.clone(),
            predicate: self.predicate.clone(),
            region_partition_expr: self.region_partition_expr.clone(),
            memtables,
            files,
            narthex_series_indexes: self.narthex_series_indexes.clone(),
            narthex_format: self.narthex_format,
            primary_key_mapper: self.primary_key_mapper.clone(),
            batch_size: self.batch_size,
            cache_strategy: self.cache_strategy.clone(),
            ignore_file_not_found: self.ignore_file_not_found,
            max_concurrent_scan_files: self.max_concurrent_scan_files,
            scan_memory_tracker: self.scan_memory_tracker.clone(),
            inverted_index_appliers: self.inverted_index_appliers.clone(),
            bloom_filter_index_appliers: self.bloom_filter_index_appliers.clone(),
            fulltext_index_appliers: self.fulltext_index_appliers.clone(),
            query_start: self.query_start,
            append_mode: self.append_mode,
            filter_deleted: self.filter_deleted,
            merge_mode: self.merge_mode,
            series_row_selector: self.series_row_selector,
            distribution: self.distribution,
            explain_flat_format: self.explain_flat_format,
            snapshot_sequence: self.snapshot_sequence,
            sequence_range: self.sequence_range,
            compaction: self.compaction,
            skip_fixed_columns: self.skip_fixed_columns,
            compaction_read_parallelism: self.compaction_read_parallelism,
            json2_rewrite_targets: self.json2_rewrite_targets.clone(),
            json_path_directory: self.json_path_directory.clone(),
            query_stat_counters: self.query_stat_counters.clone(),
            #[cfg(feature = "enterprise")]
            remote_read: self.remote_read.clone(),
            #[cfg(feature = "enterprise")]
            extension_ranges: Vec::new(),
        })
    }

    /// Creates a new [ScanInputBuilder].
    #[must_use]
    pub(crate) fn builder(
        access_layer: AccessLayerRef,
        mapper: FlatProjectionMapper,
    ) -> ScanInputBuilder {
        ScanInputBuilder {
            input: ScanInput {
                metadata_aggr_stats: None,
                row_preserving_request: true,
                split: None,
                file_rows: None,
                metadata_tag_scan: None,
                access_layer,
                read_cols: mapper.read_columns().clone(),
                mapper: Arc::new(mapper),
                time_range: None,
                scan_analysis: None,
                predicate: PredicateGroup::default(),
                region_partition_expr: None,
                memtables: Vec::new(),
                files: Vec::new(),
                narthex_series_indexes: Vec::new(),
                narthex_format: false,
                primary_key_mapper: OnceLock::new(),
                batch_size: crate::sst::parquet::DEFAULT_READ_BATCH_SIZE,
                cache_strategy: CacheStrategy::Disabled,
                ignore_file_not_found: false,
                max_concurrent_scan_files: DEFAULT_MAX_CONCURRENT_SCAN_FILES,
                scan_memory_tracker: None,
                inverted_index_appliers: [None, None],
                bloom_filter_index_appliers: [None, None],
                fulltext_index_appliers: [None, None],
                query_start: None,
                append_mode: false,
                filter_deleted: true,
                merge_mode: MergeMode::default(),
                series_row_selector: None,
                distribution: None,
                explain_flat_format: false,
                snapshot_sequence: None,
                sequence_range: None,
                compaction: false,
                skip_fixed_columns: false,
                compaction_read_parallelism: 1,
                json2_rewrite_targets: Arc::default(),
                json_path_directory: None,
                query_stat_counters: None,
                #[cfg(feature = "enterprise")]
                remote_read: None,
                #[cfg(feature = "enterprise")]
                extension_ranges: Vec::new(),
            },
            read_policy: ScanReadPolicy::Default,
        }
    }

    /// Returns the scan-wide hint for rows in an execution batch.
    pub(crate) fn batch_size(&self) -> usize {
        self.batch_size
    }

    /// Interprets file statistics using this scan's pinned schema.
    pub(crate) fn primary_key_mapper(&self) -> &PrimaryKeyRangeMapper {
        self.primary_key_mapper
            .get_or_init(|| Arc::new(PrimaryKeyRangeMapper::new(self.region_metadata().clone())))
    }

    /// Returns the range implied by the range-cache time filters.
    pub(crate) fn implied_time_range(&self) -> Option<&TimestampRange> {
        self.scan_analysis
            .as_ref()
            .expect("ScanInput must be built")
            .implied_time_range
            .as_ref()
    }

    /// Returns the fingerprint for partition range caching.
    pub(crate) fn scan_fingerprint(&self) -> Option<&ScanRequestFingerprint> {
        // Cached ranges hold every row of their sources.
        if self.file_rows.is_some() {
            return None;
        }
        self.scan_analysis
            .as_ref()
            .expect("ScanInput must be built")
            .fingerprint
            .as_ref()
    }
}

impl ScanInputBuilder {
    fn with_primary_key_mapper(mut self, mapper: Arc<PrimaryKeyRangeMapper>) -> Self {
        self.input.primary_key_mapper = OnceLock::from(mapper);
        self
    }

    /// Sets time range filter for time index.
    #[must_use]
    pub(crate) fn with_time_range(mut self, time_range: Option<TimestampRange>) -> Self {
        self.input.time_range = time_range;
        self
    }

    /// Sets predicate to push down.
    #[must_use]
    pub(crate) fn with_predicate(mut self, predicate: PredicateGroup) -> Self {
        self.input.region_partition_expr = predicate.region_partition_expr().cloned();
        self.input.predicate = predicate;
        self
    }

    /// Builds a finalized [ScanInput] and computes its scan analysis.
    #[must_use]
    pub(crate) fn build(mut self) -> ScanInput {
        if self.input.compaction {
            self.input.scan_memory_tracker = None;
        }
        self.input.cache_strategy = self.input.cache_strategy.with_read_policy(self.read_policy);
        let input = &self.input;
        let eligible = !input.compaction
            && !input.files.is_empty()
            && matches!(input.cache_strategy, CacheStrategy::EnableAll(_));

        let metadata = input.region_metadata();
        let tag_names: HashSet<&str> = metadata
            .column_metadatas
            .iter()
            .filter(|col| col.semantic_type == SemanticType::Tag)
            .map(|col| col.column_schema.name.as_str())
            .collect();

        let time_index = metadata.time_index_column();
        let time_index_name = time_index.column_schema.name.clone();
        let ts_col_unit = time_index
            .column_schema
            .data_type
            .as_timestamp()
            .expect("Time index must have timestamp-compatible type")
            .unit();

        let exprs = input
            .predicate_group()
            .predicate_without_region()
            .map(|predicate| predicate.exprs())
            .unwrap_or_default();

        let mut filters = Vec::new();
        let mut time_only_exprs: Vec<&Expr> = Vec::new();
        let mut has_tag_filter = false;
        let mut columns = HashSet::new();

        for expr in exprs {
            columns.clear();
            let is_time_only = match expr_to_columns(expr, &mut columns) {
                Ok(()) if !columns.is_empty() => {
                    has_tag_filter |= columns
                        .iter()
                        .any(|col| tag_names.contains(col.name.as_str()));
                    columns.iter().all(|col| col.name == time_index_name)
                }
                _ => false,
            };

            // `date_bin`/`date_trunc` are recognized by the derive extractor but
            // skipped by this one. They stay in `filters` (the fingerprint) because
            // `implied_time_range_from_exprs` cannot use them, and putting them in
            // `time_only_exprs` would make the walker return `None` and prevent it
            // from stripping sibling plain time bounds. Other shapes, including
            // `OR`, keep the previous `time_only_exprs` routing.
            if is_time_only
                && extract_time_range_without_bucketing(&time_index_name, ts_col_unit, expr)
                    .is_some()
            {
                time_only_exprs.push(expr);
            } else if eligible {
                filters.push(expr.to_string());
            }
        }

        let implied_time_range =
            implied_time_range_from_exprs(&time_index_name, ts_col_unit, &time_only_exprs);

        // We only cache requests that have tag filters to avoid caching all series.
        let fingerprint = if eligible && has_tag_filter {
            let mut time_filters: Vec<String> =
                time_only_exprs.iter().map(|e| e.to_string()).collect();

            // Ensure the filters are sorted for consistent fingerprinting.
            filters.sort_unstable();
            time_filters.sort_unstable();
            let read_columns = input.read_cols.clone();
            let fingerprint = crate::read::range_cache::ScanRequestFingerprintBuilder {
                read_column_types: read_columns
                    .column_ids_iter()
                    .map(|id| {
                        read_columns
                            .json_target_type(id)
                            .cloned()
                            .map(ConcreteDataType::json2)
                            .or_else(|| {
                                metadata
                                    .column_by_id(id)
                                    .map(|col| col.column_schema.data_type.clone())
                            })
                    })
                    .collect(),
                read_columns,
                filters,
                time_filters,
                series_row_selector: input.series_row_selector,
                append_mode: input.append_mode,
                filter_deleted: input.filter_deleted,
                merge_mode: input.merge_mode,
                sequence_range: input.sequence_range,
                partition_expr_version: metadata.partition_expr_version,
            }
            .build();
            Some(fingerprint)
        } else {
            None
        };

        self.input.scan_analysis = Some(ScanAnalysis {
            fingerprint,
            implied_time_range,
        });
        self.input
    }

    /// Sets memtable range builders.
    #[must_use]
    pub(crate) fn with_memtables(mut self, memtables: Vec<MemRangeBuilder>) -> Self {
        self.input.memtables = memtables;
        self
    }

    /// Requires prepared reads even when this narthex region has no SSTs yet.
    #[must_use]
    pub(crate) fn with_narthex_format(mut self, narthex_format: bool) -> Self {
        self.input.narthex_format = narthex_format;
        self
    }

    /// Sets the pinned authoritative series indexes.
    pub(crate) fn with_narthex_series_indexes(mut self, indexes: Vec<FileHandle>) -> Self {
        self.input.narthex_series_indexes = indexes;
        self
    }

    pub(crate) fn with_files(mut self, files: Vec<FileHandle>) -> Self {
        self.input.files = files;
        self
    }

    /// Sets the scan-wide hint for rows in an execution batch.
    #[must_use]
    pub(crate) fn with_batch_size(mut self, batch_size: usize) -> Self {
        self.input.batch_size = batch_size;
        self
    }

    /// Sets cache for this query.
    #[must_use]
    pub(crate) fn with_cache(mut self, cache: CacheStrategy) -> Self {
        self.input.cache_strategy = cache;
        self
    }

    /// Sets the shared cache a read may consult before the object store.
    #[cfg(feature = "enterprise")]
    #[must_use]
    pub(crate) fn with_remote_read(mut self, remote_read: Option<Arc<RemoteReadContext>>) -> Self {
        self.input.remote_read = remote_read;
        self
    }

    /// Ignores file not found error.
    #[must_use]
    pub(crate) fn with_ignore_file_not_found(mut self, ignore: bool) -> Self {
        self.input.ignore_file_not_found = ignore;
        self
    }

    /// Sets maximum number of SST files to scan concurrently.
    #[must_use]
    pub(crate) fn with_max_concurrent_scan_files(
        mut self,
        max_concurrent_scan_files: usize,
    ) -> Self {
        self.input.max_concurrent_scan_files = max_concurrent_scan_files;
        self
    }

    pub(crate) fn with_scan_memory_tracker(mut self, tracker: Option<QueryMemoryTracker>) -> Self {
        self.input.scan_memory_tracker = tracker;
        self
    }

    /// Sets inverted index appliers.
    #[must_use]
    pub(crate) fn with_inverted_index_appliers(
        mut self,
        appliers: [Option<InvertedIndexApplierRef>; 2],
    ) -> Self {
        self.input.inverted_index_appliers = appliers;
        self
    }

    /// Sets bloom filter appliers.
    #[must_use]
    pub(crate) fn with_bloom_filter_index_appliers(
        mut self,
        appliers: [Option<BloomFilterIndexApplierRef>; 2],
    ) -> Self {
        self.input.bloom_filter_index_appliers = appliers;
        self
    }

    /// Sets fulltext index appliers.
    #[must_use]
    pub(crate) fn with_fulltext_index_appliers(
        mut self,
        appliers: [Option<FulltextIndexApplierRef>; 2],
    ) -> Self {
        self.input.fulltext_index_appliers = appliers;
        self
    }

    /// Sets start time of the query.
    #[must_use]
    pub(crate) fn with_start_time(mut self, now: Option<Instant>) -> Self {
        self.input.query_start = now;
        self
    }

    #[must_use]
    pub(crate) fn with_append_mode(mut self, is_append_mode: bool) -> Self {
        self.input.append_mode = is_append_mode;
        self
    }

    pub(crate) fn with_query_stat_counters(
        mut self,
        counters: Option<RegionQueryStatCounters>,
    ) -> Self {
        self.input.query_stat_counters = counters;
        self
    }

    /// Sets whether to remove deletion markers during scan.
    #[must_use]
    pub(crate) fn with_filter_deleted(mut self, filter_deleted: bool) -> Self {
        self.input.filter_deleted = filter_deleted;
        self
    }

    /// Sets the merge mode.
    #[must_use]
    pub(crate) fn with_merge_mode(mut self, merge_mode: MergeMode) -> Self {
        self.input.merge_mode = merge_mode;
        self
    }

    /// Sets how the scan uses caches that only pay off when it is repeated.
    #[must_use]
    pub(crate) fn with_read_policy(mut self, read_policy: ScanReadPolicy) -> Self {
        self.read_policy = read_policy;
        self
    }

    /// Sets the distribution hint.
    #[must_use]
    pub(crate) fn with_distribution(
        mut self,
        distribution: Option<TimeSeriesDistribution>,
    ) -> Self {
        self.input.distribution = distribution;
        self
    }

    /// Sets the metadata tag scan hint.
    #[must_use]
    pub(crate) fn with_metadata_tag_scan(
        mut self,
        metadata_tag_scan: Option<MetadataTagScan>,
    ) -> Self {
        self.input.metadata_tag_scan = metadata_tag_scan;
        self
    }

    /// Sets whether the region's configured SST format is flat for explain output.
    #[must_use]
    pub(crate) fn with_explain_flat_format(mut self, explain_flat_format: bool) -> Self {
        self.input.explain_flat_format = explain_flat_format;
        self
    }

    /// Sets the time series row selector.
    #[must_use]
    pub(crate) fn with_series_row_selector(
        mut self,
        series_row_selector: Option<TimeSeriesRowSelector>,
    ) -> Self {
        self.input.series_row_selector = series_row_selector;
        self
    }

    #[must_use]
    pub(crate) fn with_snapshot_sequence(
        mut self,
        snapshot_sequence: Option<SequenceNumber>,
    ) -> Self {
        self.input.snapshot_sequence = snapshot_sequence;
        self
    }

    #[must_use]
    pub(crate) fn with_sequence_range(mut self, sequence_range: Option<SequenceRange>) -> Self {
        self.input.sequence_range = sequence_range;
        self
    }

    /// Sets whether this scan is for compaction.
    #[must_use]
    pub(crate) fn with_compaction(mut self, compaction: bool) -> Self {
        self.input.compaction = compaction;
        self
    }

    /// Sets the max number of compaction inputs decoded concurrently.
    #[must_use]
    pub(crate) fn with_compaction_read_parallelism(mut self, parallelism: usize) -> Self {
        self.input.compaction_read_parallelism = parallelism;
        self
    }

    /// Sets compaction-only JSON2 physical rewrite targets.
    #[must_use]
    pub(crate) fn with_json2_rewrite_targets(mut self, targets: Json2RewriteTargets) -> Self {
        self.input.json2_rewrite_targets = targets;
        self
    }

    /// Sets the file-level JSON2 path directory of the pinned version.
    #[must_use]
    pub(crate) fn with_json_path_directory(
        mut self,
        directory: Option<Arc<JsonPathDirectory>>,
    ) -> Self {
        self.input.json_path_directory = directory;
        self
    }

    #[cfg(feature = "enterprise")]
    #[must_use]
    pub(crate) fn with_extension_ranges(mut self, extension_ranges: Vec<ExtensionRange>) -> Self {
        self.input.extension_ranges = extension_ranges;
        self
    }
}

impl ScanInput {
    pub(crate) fn requires_narthex_preparation(&self) -> bool {
        self.narthex_format
    }

    /// Whether the scan may read only some rows of its files: it has no
    /// statistics split, and Narthex series preparation doesn't need every
    /// row.
    fn can_narrow_file_rows(&self) -> bool {
        self.split.is_none() && !self.requires_narthex_preparation()
    }

    #[cfg(feature = "enterprise")]
    pub(crate) fn has_flat_extension_ranges(&self) -> bool {
        self.extension_ranges
            .iter()
            .any(|range| matches!(range, ExtensionRange::Flat(_)))
    }

    #[cfg(not(feature = "enterprise"))]
    pub(crate) fn has_flat_extension_ranges(&self) -> bool {
        false
    }

    pub(crate) fn uses_scan_memory_limit(&self) -> bool {
        let covered = self
            .scan_memory_tracker
            .as_ref()
            .is_some_and(|tracker| tracker.limit() > 0);
        covered && !self.has_flat_extension_ranges()
    }

    /// Builds memtable ranges to scan by `index`.
    pub(crate) fn build_mem_ranges(&self, index: RowGroupIndex) -> SmallVec<[MemtableRange; 2]> {
        let memtable = &self.memtables[index.index];
        let mut ranges = SmallVec::new();
        memtable.build_ranges(index.row_group_index, &mut ranges);
        ranges
    }

    pub(crate) fn predicate_for_file(&self, file: &FileHandle) -> Option<Predicate> {
        if self.should_skip_region_partition(file) {
            self.predicate.predicate_without_region().cloned()
        } else {
            self.predicate.predicate().cloned()
        }
    }

    fn should_skip_region_partition(&self, file: &FileHandle) -> bool {
        match (
            self.region_partition_expr.as_ref(),
            file.meta_ref().partition_expr.as_ref(),
        ) {
            (Some(region_expr), Some(file_expr)) => region_expr == file_expr.as_ref(),
            _ => false,
        }
    }

    /// Tries to build file-level pruning statistics from the [FileHandle]'s time range and
    /// primary key range, without reading any parquet metadata.
    ///
    /// Returns `None` if timestamp unit conversion overflows (conservative: keep the file).
    fn try_file_level_pruning_stats<'a>(
        &'a self,
        file: &'a FileHandle,
    ) -> Option<FileLevelPruningStats<'a>> {
        let (ts_min, ts_max) = file.time_range();
        let time_index = self.mapper.metadata().time_index_column();
        let time_index_unit = time_index.column_schema.data_type.as_timestamp()?.unit();

        // Convert file timestamps to the time index column's unit. Use `convert_to_ceil` for
        // the upper bound to avoid accidentally shrinking the manifest range.
        let min_ts = ts_min.convert_to(time_index_unit)?;
        let max_ts = ts_max.convert_to_ceil(time_index_unit)?;

        Some(FileLevelPruningStats {
            min_scalar: timestamp_to_scalar_value(time_index_unit, Some(min_ts.value())),
            max_scalar: timestamp_to_scalar_value(time_index_unit, Some(max_ts.value())),
            time_index_col_name: time_index.column_schema.name.clone(),
            first_primary_key: self.first_primary_key_stats(file),
        })
    }

    /// Returns the first primary key column of `file`. Its range is decoded only when pruning
    /// asks for the column.
    fn first_primary_key_stats<'a>(
        &'a self,
        file: &'a FileHandle,
    ) -> Option<FirstPrimaryKeyStats<'a>> {
        let metadata = self.mapper.metadata();
        let column = metadata.column_by_id(*metadata.primary_key.first()?)?;
        Some(FirstPrimaryKeyStats {
            input: self,
            file,
            column,
            range: OnceLock::new(),
        })
    }

    /// Decodes the min and max of `column`, the first primary key column, from the primary key
    /// range of `file`.
    fn decode_first_primary_key_range(
        &self,
        file: &FileHandle,
        column: &ColumnMetadata,
    ) -> Option<(ArrayRef, ArrayRef)> {
        use datatypes::data_type::DataType as _;

        let metadata = self.mapper.metadata();
        let (min, max) = file.primary_key_range(self.primary_key_mapper())?;
        let codec = build_primary_key_codec_with_fields(
            metadata.primary_key_encoding,
            std::iter::once((
                column.column_id,
                SortField::new(column.column_schema.data_type.clone()),
            )),
        );
        let to_array = |bytes: &[u8]| -> Option<ArrayRef> {
            let value = codec.decode_leftmost(bytes).ok()??;
            let mut builder = column.column_schema.data_type.create_mutable_vector(1);
            builder.try_push_value_ref(&value.as_value_ref()).ok()?;
            Some(builder.to_vector().to_arrow_array())
        };
        Some((to_array(&min)?, to_array(&max)?))
    }

    /// Checks whether a file can be definitively pruned using only its manifest-level
    /// time and primary key ranges and the current predicate, without reading any parquet
    /// metadata.
    ///
    /// Returns `true` if [PruningStatistics] proves the file cannot contain matching rows.
    #[inline]
    pub(crate) fn can_manifest_prune_file(&self, file: &FileHandle) -> bool {
        let predicate = self.predicate_for_file(file);
        self.manifest_prunes_file(file, predicate.as_ref())
    }

    fn manifest_prunes_file(&self, file: &FileHandle, predicate: Option<&Predicate>) -> bool {
        if let Some(pred) = predicate
            && !pred.is_empty()
            && let Some(file_level_stats) = self.try_file_level_pruning_stats(file)
        {
            let pruning_results = pred.prune_with_stats(
                &file_level_stats,
                self.mapper.metadata().schema.arrow_schema(),
            );
            pruning_results.first() == Some(&false)
        } else {
            false
        }
    }

    /// Prunes a file to scan and returns the builder to build readers.
    ///
    /// This is the public entry point used by direct tests and non-pruner callers.
    /// It performs its own manifest-level pruning check internally.
    #[tracing::instrument(
        skip_all,
        fields(
            region_id = %self.region_metadata().region_id,
            file_id = %file.file_id()
        )
    )]
    pub async fn prune_file(
        &self,
        file: &FileHandle,
        pre_filter_mode: PreFilterMode,
        reader_metrics: &mut ReaderMetrics,
    ) -> Result<FileRangeBuilder> {
        let predicate = self.predicate_for_file(file);

        // Early file-level pruning using manifest ranges before any parquet metadata access.
        if self.manifest_prunes_file(file, predicate.as_ref()) {
            reader_metrics.filter_metrics.files_manifest_pruned += 1;
            return Ok(FileRangeBuilder::default());
        }

        self.prune_file_after_manifest_check(file, pre_filter_mode, predicate, reader_metrics)
            .await
    }

    /// Second half of `prune_file` — performs the actual parquet metadata /
    /// reader setup. Callers that already performed manifest-level pruning
    /// (e.g. the `Pruner` via its shared `manifest_pruned_files` cache) should
    /// call this directly to avoid a redundant manifest check.
    ///
    /// `predicate` is the result of `self.predicate_for_file(file)` computed
    /// externally so the caller can reuse it if needed.
    pub(crate) async fn prune_file_after_manifest_check(
        &self,
        file: &FileHandle,
        pre_filter_mode: PreFilterMode,
        predicate: Option<Predicate>,
        reader_metrics: &mut ReaderMetrics,
    ) -> Result<FileRangeBuilder> {
        let (proven_rows, footer_cache_miss) = match &self.file_rows {
            None => (None, false),
            Some(file_rows) => match file_rows.select(file).await {
                aggr::FileSelection::Skip => return Ok(FileRangeBuilder::default()),
                aggr::FileSelection::Read {
                    rows,
                    footer_cache_miss,
                } => (rows, footer_cache_miss),
            },
        };
        let may_build_selective_row_selection = predicate.is_some() || proven_rows.is_some();
        let postpone_time_index_filter = time_range_covers_file(self.implied_time_range(), file);
        let reader = self
            .access_layer
            .read_sst(file.clone())
            .memory_tracker(self.scan_memory_tracker.clone())
            .predicate(predicate)
            .projection(Some(self.read_cols.clone()))
            .json2_rewrite_targets(self.json2_rewrite_targets.clone())
            .json_path_directory(self.json_path_directory.clone())
            .cache(self.cache_strategy.clone());
        #[cfg(feature = "enterprise")]
        let reader = reader.remote_read(self.remote_read.clone());
        let reader = reader
            .inverted_index_appliers(self.inverted_index_appliers.clone())
            .bloom_filter_index_appliers(self.bloom_filter_index_appliers.clone())
            .fulltext_index_appliers(self.fulltext_index_appliers.clone());
        let reader = reader.batch_size(self.batch_size);
        let reader = if !self.compaction && may_build_selective_row_selection {
            reader.deferred_optional_page_index()
        } else {
            reader
        };
        let res = reader
            .expected_metadata(Some(self.mapper.metadata().clone()))
            .compaction(self.compaction)
            .pre_filter_mode(pre_filter_mode)
            .postpone_time_index_filter(postpone_time_index_filter)
            .skip_fixed_columns(
                (self.skip_fixed_columns && !self.compaction).then(|| self.mapper.clone()),
            )
            .proven_rows(proven_rows)
            .footer_cache_miss(footer_cache_miss)
            .build_reader_input(reader_metrics)
            .await;
        let read_input = match res {
            Ok(x) => x,
            Err(e) => {
                if e.is_object_not_found() && self.ignore_file_not_found {
                    error!(e; "File to scan does not exist, region_id: {}, file: {}", file.region_id(), file.file_id());
                    return Ok(FileRangeBuilder::default());
                } else {
                    return Err(e);
                }
            }
        };

        let Some((mut file_range_ctx, selection)) = read_input else {
            return Ok(FileRangeBuilder::default());
        };

        let need_compat = !compat::has_same_columns_and_pk_encoding(
            &self.mapper,
            file_range_ctx.read_format(),
            self.compaction,
        );
        if need_compat {
            // They have different schema. We need to adapt the batch first so the
            // mapper can convert it.
            let compat = FlatCompatBatch::try_new(
                &self.mapper,
                file_range_ctx.read_format(),
                self.compaction,
            )?;
            ensure!(
                compat.is_none() || file_range_ctx.read_format().has_fixed_columns(),
                UnexpectedSnafu {
                    reason: "schema compatibility needs the fixed columns the reader skipped",
                }
            );
            file_range_ctx.set_compat_batch(compat);
        }
        Ok(FileRangeBuilder::new(Arc::new(file_range_ctx), selection))
    }

    /// Scans flat sources (RecordBatch streams) in parallel.
    ///
    /// # Panics if the input doesn't allow parallel scan.
    #[tracing::instrument(
        skip(self, sources, semaphore),
        fields(
            region_id = %self.region_metadata().region_id,
            source_count = sources.len()
        )
    )]
    pub(crate) fn create_parallel_flat_sources(
        &self,
        sources: Vec<BoxedRecordBatchStream>,
        semaphore: Arc<Semaphore>,
        channel_size: usize,
    ) -> Result<Vec<BoxedRecordBatchStream>> {
        if sources.len() <= 1 {
            return Ok(sources);
        }

        // Spawn a task for each source.
        let sources = sources
            .into_iter()
            .map(|source| {
                let (sender, mut receiver) = mpsc::channel(channel_size);
                let task = self.spawn_flat_scan_task(source, semaphore.clone(), sender);
                // The channel also closes when the task panics, so check how the
                // task ended before reporting the end of the source.
                let stream = try_stream! {
                    while let Some(batch) = receiver.recv().await {
                        yield batch?;
                    }
                    task.await.context(JoinSnafu)?;
                };
                Box::pin(stream) as _
            })
            .collect();
        Ok(sources)
    }

    /// Spawns a task to scan a flat source (RecordBatch stream) asynchronously.
    #[tracing::instrument(
        skip(self, input, semaphore, sender),
        fields(region_id = %self.region_metadata().region_id)
    )]
    pub(crate) fn spawn_flat_scan_task(
        &self,
        mut input: BoxedRecordBatchStream,
        semaphore: Arc<Semaphore>,
        sender: mpsc::Sender<Result<RecordBatch>>,
    ) -> JoinHandle<()> {
        let region_id = self.region_metadata().region_id;
        let span = tracing::info_span!(
            "ScanInput::parallel_scan_task",
            region_id = %region_id,
            stream_kind = "flat"
        );
        common_runtime::spawn_query(
            async move {
                loop {
                    // We release the permit before sending result to avoid the task waiting on
                    // the channel with the permit held.
                    let maybe_batch = {
                        tokio::select! {
                            // Cancellation or early completion can drop the receiver while
                            // we wait for a permit or I/O. Exit and drop the
                            // input to release its reservations without waiting for a batch.
                            _ = sender.closed() => break,
                            batch = async {
                                // Safety: We never close the semaphore.
                                let _permit = semaphore.acquire().await.unwrap();
                                input.next().await
                            } => batch,
                        }
                    };
                    match maybe_batch {
                        Some(Ok(batch)) => {
                            // The receiver is gone when the query is cancelled or finishes early,
                            // so stop reading the source.
                            if let Err(e) = sender.send(Ok(batch)).await {
                                debug!(
                                    "Stop parallel scan task, receiver dropped, region_id: {}, error: {}",
                                    region_id, e
                                );
                                break;
                            }
                        }
                        Some(Err(e)) => {
                            let _ = sender.send(Err(e)).await;
                            break;
                        }
                        None => break,
                    }
                }
            }
            .instrument(span),
        )
    }

    /// Whether this read path preserves the ordinary row visibility semantics.
    pub(crate) fn allows_exact_row_count(&self) -> bool {
        #[cfg(feature = "enterprise")]
        if !self.extension_ranges.is_empty() {
            return false;
        }
        self.row_preserving_request
            && !self.compaction
            && self.series_row_selector.is_none()
            && self.snapshot_sequence.is_none()
            && self.sequence_range.is_none()
            && !self.requires_narthex_preparation()
    }

    /// Rejects scanners that cannot serve a metadata tag scan.
    pub(crate) fn reject_metadata_tag_scan(&self) -> Result<()> {
        if self.metadata_tag_scan.is_some() {
            return InvalidRequestSnafu {
                region_id: self.region_metadata().region_id,
                reason: "metadata tag scans require the Narthex series metadata stream".to_string(),
            }
            .fail();
        }
        Ok(())
    }

    /// Whether all timestamps in the file can be represented in the current
    /// time-index unit. An older SST can overflow after a precision widening.
    pub(crate) fn file_time_bounds_fit(&self, file: &FileHandle) -> bool {
        let Some(timestamp_type) = self
            .region_metadata()
            .time_index_column()
            .column_schema
            .data_type
            .as_timestamp()
        else {
            return false;
        };
        let (start, end) = file.time_range();
        let unit = timestamp_type.unit();
        start <= end
            && start.unit() == end.unit()
            && start.unit().factor() >= unit.factor()
            && start.convert_to(unit).is_some()
            && end.convert_to(unit).is_some()
    }

    /// Whether physical source row counts are known and equal the rows visible
    /// to this region, before applying query predicates.
    fn source_row_counts_are_exact(&self) -> bool {
        self.allows_exact_row_count()
            && self.files.iter().all(|file| {
                // Legacy SST metadata uses zero for unknown row counts.
                file.num_rows() > 0
                    && self.file_time_bounds_fit(file)
                    // Historical SSTs can be shared and still need partition filtering.
                    && (self.region_partition_expr.is_none()
                        || self.should_skip_region_partition(file))
            })
            && self.memtables.iter().all(|memtable| {
                memtable.has_fixed_rows()
                    && (self.region_partition_expr.is_none() || memtable.matches_region_partition())
            })
    }

    pub(crate) fn scanner_properties(&self) -> ScannerProperties {
        let metadata_tag_scan = self.metadata_tag_scan.is_some();
        let rows = if metadata_tag_scan {
            None
        } else {
            self.checked_total_rows()
        };
        let exact = self.append_mode
            && rows.is_some_and(|rows| i64::try_from(rows).is_ok())
            && self.source_row_counts_are_exact();
        let mut properties = ScannerProperties::default()
            .with_append_mode(self.append_mode)
            .with_total_rows(rows.unwrap_or(usize::MAX))
            .with_total_rows_is_exact(exact)
            .with_metadata_aggr_stats(self.metadata_aggr_stats.clone())
            .with_num_sst_files(self.num_files());
        if let Some(counters) = self.query_stat_counters.clone() {
            properties.set_query_stat_counters(counters);
        }
        properties
    }

    fn checked_total_rows(&self) -> Option<usize> {
        let rows = self
            .files
            .iter()
            .map(FileHandle::num_rows)
            .chain(self.memtables.iter().map(|m| m.stats().num_rows()))
            .try_fold(0usize, usize::checked_add)?;
        #[cfg(feature = "enterprise")]
        let rows = self
            .extension_ranges
            .iter()
            .try_fold(rows, |total, range| {
                total.checked_add(usize::try_from(range.info().num_rows()).ok()?)
            })?;
        Some(rows)
    }

    pub(crate) fn predicate_group(&self) -> &PredicateGroup {
        &self.predicate
    }

    /// Returns number of memtables to scan.
    pub(crate) fn num_memtables(&self) -> usize {
        self.memtables.len()
    }

    /// Returns number of SST files to scan.
    pub(crate) fn num_files(&self) -> usize {
        self.files.len()
    }

    /// Gets the file handle from a row group index.
    pub(crate) fn file_from_index(&self, index: RowGroupIndex) -> &FileHandle {
        let file_index = index.index - self.num_memtables();
        &self.files[file_index]
    }

    pub fn region_metadata(&self) -> &RegionMetadataRef {
        self.mapper.metadata()
    }

    fn range_pre_filter_mode(&self, source_count: usize) -> PreFilterMode {
        // A single LastNonNull source can retain delete markers and multiple versions
        // of a row. Field filters must leave all of them available for deduplication.
        if source_count <= 1 && self.merge_mode == MergeMode::LastRow {
            return PreFilterMode::All;
        }

        pre_filter_mode(self.append_mode, self.merge_mode)
    }
}

#[cfg(feature = "enterprise")]
impl ScanInput {
    pub(crate) fn extension_ranges(&self) -> &[ExtensionRange] {
        &self.extension_ranges
    }

    /// Looks up an extension range by its index across all sources.
    pub(crate) fn extension_range(&self, index: usize) -> Option<&ExtensionRange> {
        let offset = index.checked_sub(self.num_memtables() + self.num_files())?;
        self.extension_ranges.get(offset)
    }
}

/// Lightweight [PruningStatistics] that only uses the time range and first primary key range
/// known by the file handle, avoiding any parquet metadata reads. Used for early file-level
/// pruning before accessing row-group-level statistics.
pub(crate) struct FileLevelPruningStats<'a> {
    /// Scalar value for the file's minimum timestamp in the time index column's unit.
    pub(crate) min_scalar: ScalarValue,
    /// Scalar value for the file's maximum timestamp in the time index column's unit.
    pub(crate) max_scalar: ScalarValue,
    /// Name of the time index column.
    pub(crate) time_index_col_name: String,
    /// First primary key column; `None` when the region has no primary key.
    pub(crate) first_primary_key: Option<FirstPrimaryKeyStats<'a>>,
}

/// Min and max of the first primary key column of a file, decoded from the file's primary key
/// range on first use. Predicates that do not reference the column skip the decoding.
pub(crate) struct FirstPrimaryKeyStats<'a> {
    input: &'a ScanInput,
    file: &'a FileHandle,
    column: &'a ColumnMetadata,
    range: OnceLock<Option<(ArrayRef, ArrayRef)>>,
}

impl FirstPrimaryKeyStats<'_> {
    fn range_of(&self, column: &Column) -> Option<&(ArrayRef, ArrayRef)> {
        if column.name != self.column.column_schema.name {
            return None;
        }
        self.range
            .get_or_init(|| {
                self.input
                    .decode_first_primary_key_range(self.file, self.column)
            })
            .as_ref()
    }
}

impl PruningStatistics for FileLevelPruningStats<'_> {
    fn min_values(&self, column: &Column) -> Option<ArrayRef> {
        if column.name == self.time_index_col_name {
            ScalarValue::iter_to_array(std::iter::once(self.min_scalar.clone())).ok()
        } else {
            let (min, _) = self.first_primary_key.as_ref()?.range_of(column)?;
            Some(min.clone())
        }
    }

    fn max_values(&self, column: &Column) -> Option<ArrayRef> {
        if column.name == self.time_index_col_name {
            ScalarValue::iter_to_array(std::iter::once(self.max_scalar.clone())).ok()
        } else {
            let (_, max) = self.first_primary_key.as_ref()?.range_of(column)?;
            Some(max.clone())
        }
    }

    fn num_containers(&self) -> usize {
        1
    }

    fn null_counts(&self, column: &Column) -> Option<ArrayRef> {
        if column.name == self.time_index_col_name {
            // The time index column is NOT NULL.
            Some(Arc::new(UInt64Array::from(vec![0u64])))
        } else {
            None
        }
    }

    fn row_counts(&self) -> Option<ArrayRef> {
        None
    }

    fn contained(&self, _column: &Column, _values: &HashSet<ScalarValue>) -> Option<BooleanArray> {
        None
    }
}

#[cfg(test)]
impl ScanInput {
    /// Returns SST file ids to scan.
    pub(crate) fn file_ids(&self) -> Vec<crate::sst::file::RegionFileId> {
        self.files.iter().map(|file| file.file_id()).collect()
    }

    pub(crate) fn index_ids(&self) -> Vec<crate::sst::file::RegionIndexId> {
        self.files.iter().map(|file| file.index_id()).collect()
    }
}

fn pre_filter_mode(append_mode: bool, merge_mode: MergeMode) -> PreFilterMode {
    if append_mode {
        return PreFilterMode::All;
    }

    match merge_mode {
        MergeMode::LastRow => PreFilterMode::SkipFields,
        MergeMode::LastNonNull => PreFilterMode::SkipFields,
    }
}

/// Selects the SST files for a scan and, when requested, determines whether
/// the selected files support an exact sequence-range scan.
///
/// Files excluded by the request time range are not selected: `(C, H]` rows are
/// a subset of the query's time-range rows, so a time-pruned file cannot
/// contribute a row to `(C, H]`.
///
/// Unmarked local files use `FileMeta.sequence` as an admission barrier rather
/// than a row maximum. Region edits allocate this barrier; compaction inherits
/// the maximum input bound without assigning a new barrier. `C >= barrier`
/// proves Flow has already consumed the entire file, so such a file is excluded
/// before the capability check. An unknown bound cannot prove this exclusion.
///
/// A foreign file is different: the parquet reader virtualizes every row to its
/// target-local `FileMeta.sequence`. Consequently, a present sequence is the
/// only trust requirement for a foreign file; its source marker is irrelevant.
/// A foreign file without that barrier is retained as a failed-closed error so
/// it cannot be mistaken for a local sequence domain. This check is performed
/// even when another exact-range capability condition would return `None`.
pub(crate) fn exact_sequence_range(
    request: &ScanRequest,
    version: &crate::region::version::Version,
) -> Result<(Vec<FileHandle>, Option<SequenceRange>)> {
    if request.skip_sst_files {
        return Ok((Vec::new(), None));
    }

    let time_index = version.metadata.time_index_column();
    let unit = time_index
        .column_schema
        .data_type
        .as_timestamp()
        .expect("Time index must have timestamp-compatible type")
        .unit();
    let time_range =
        build_time_range_predicate(&time_index.column_schema.name, unit, &request.filters);
    let min = request.memtable_min_sequence;
    let mut check_capability = request.exact_sequence_range && min.is_some();
    let sst_min_sequence = request.sst_min_sequence.and_then(NonZeroU64::new);
    let mut files = Vec::new();
    let mut files_allow_exact_range = true;

    for file in version
        .ssts
        .levels()
        .iter()
        .flat_map(|level| level.files.values())
        .filter(|file| file_matches_sst_filter(file, &time_range, sst_min_sequence))
    {
        let meta = file.meta_ref();
        if request.exact_sequence_range
            && !min.is_none_or(|min| meta.sequence.is_none_or(|sequence| sequence.get() > min))
        {
            continue;
        }

        if let Some(min) = min
            && check_capability
        {
            if meta.region_id != version.metadata.region_id && meta.sequence.is_none() {
                return RegionSequenceDomainBrokenSnafu {
                    region_id: version.metadata.region_id,
                    file_region_id: meta.region_id,
                    file_id: meta.file_id,
                }
                .fail();
            }
            if meta.region_id == version.metadata.region_id
                && !file.is_effective_target_sequence_trusted(version.metadata.region_id)
                && meta.sequence.is_none_or(|barrier| barrier.get() > min)
            {
                // Match the capability helper's short-circuit behavior: once
                // an unadmitted local file is found, later files cannot change
                // the result or expose a foreign-domain error.
                files_allow_exact_range = false;
                check_capability = false;
            }
        }
        files.push(file.clone());
    }

    let sequence_range = match (
        request.exact_sequence_range,
        min,
        version.options.preserve_row_sequence,
        request.memtable_max_sequence,
        files_allow_exact_range,
    ) {
        (true, Some(min), true, Some(max), true) => Some(SequenceRange::GtLtEq { min, max }),
        _ => None,
    };
    Ok((files, sequence_range))
}

/// Metadata totals for distinct SST files, not post-filter rows or actual read bytes.
/// Older files may have unknown row and row-group counts represented by zero.
#[derive(Default, serde::Serialize)]
struct FileSummary {
    files: usize,
    rows: u64,
    row_groups: u64,
    size: u64,
    index_size: u64,
}

impl FileSummary {
    fn new<'a>(files: impl IntoIterator<Item = &'a FileHandle>) -> Self {
        let mut summary = Self::default();
        for file in files {
            summary.files += 1;
            summary.rows += file.meta_ref().num_rows;
            summary.row_groups += file.meta_ref().num_row_groups;
            summary.size += file.size();
            summary.index_size += file.index_size();
        }
        summary
    }
}

/// Keeps the existing debug-list spacing while escaping strings as JSON, including
/// control characters for which Rust's Debug escaping is not valid JSON.
struct ExplainString<'a>(&'a str);

impl fmt::Debug for ExplainString<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&serde_json::to_string(self.0).map_err(|_| fmt::Error)?)
    }
}

fn explain_json_type(target: &JsonNativeType) -> JsonValue {
    match target {
        JsonNativeType::Object(fields) => fields
            .iter()
            .map(|(name, ty)| (name.clone(), explain_json_type(ty)))
            .collect(),
        JsonNativeType::Array(item) => JsonValue::Array(vec![explain_json_type(item)]),
        JsonNativeType::Number(number) => json!(number),
        JsonNativeType::Null
        | JsonNativeType::Bool
        | JsonNativeType::String
        | JsonNativeType::Variant => json!(target),
    }
}

/// Context shared by different streams from a scanner.
/// It contains the input and ranges to scan.
pub struct StreamContext {
    /// Input memtables and files.
    pub input: ScanInput,
    /// Metadata for partition ranges.
    pub(crate) ranges: Vec<RangeMeta>,
    // Metrics:
    /// The start time of the query.
    pub(crate) query_start: Instant,
}

/// Properties of a scanner that reads part of the sources of `parent`, such as
/// the residual of a statistics split: its rows are no longer the whole result,
/// and it keeps the region identity of `parent`.
pub(crate) fn residual_properties(
    residual: ScannerProperties,
    parent: &ScannerProperties,
) -> ScannerProperties {
    let mut properties = residual
        .with_total_rows_is_exact(false)
        .with_metadata_aggr_stats(None);
    properties.set_logical_region(parent.is_logical_region());
    if let Some(region_id) = parent.query_load_region_id() {
        properties.set_query_load_region_id(region_id);
    }
    properties
}

impl StreamContext {
    /// See [RegionScanner::time_range_fingerprints].
    ///
    /// A memtable read yields no rows outside the time range of the scan range that holds
    /// it, even rows written while the scan runs: bulk memtables read the parts captured
    /// when the scan was built, and other memtables are cut to that time range. The time
    /// range can be wider than the memtable, as a sequential scan merges overlapping
    /// memtable and file ranges. So every range with a memtable source makes its whole
    /// time range unfingerprintable, and no other range gets rows from memtables. A time
    /// range that no such range and no file overlaps has no rows.
    ///
    /// Each file and memtable range is matched to the time ranges it overlaps by binary
    /// search, so the cost grows with the sources and their overlaps, not with the number
    /// of time ranges times the number of sources.
    pub(crate) fn time_range_fingerprints(
        &self,
        ranges: &[(Timestamp, Timestamp)],
    ) -> Vec<TimeRangeRows> {
        debug_assert!(ranges.windows(2).all(|w| w[0].1 <= w[1].0));
        let unknown = || vec![TimeRangeRows::Unknown; ranges.len()];
        let input = &self.input;
        #[cfg(feature = "enterprise")]
        if !input.extension_ranges.is_empty() {
            return unknown();
        }
        // A snapshot bound hides rows of files that keep their source sequences, and two
        // scans of the same files can bind different bounds. A series row selector picks
        // rows across the whole scan, so a file outside the range can change the rows
        // selected inside it.
        // Which rows of a file a narrowed scan reads isn't part of the file
        // metadata: a postings read that fails once leaves a file whole.
        if input.sequence_range.is_some()
            || input.snapshot_sequence.is_some()
            || input.compaction
            || !input.filter_deleted
            || input.series_row_selector.is_some()
            || input.file_rows.is_some()
        {
            return unknown();
        }
        // The time ranges overlapping the inclusive `[min, max]`.
        let overlapping = |(min, max): (Timestamp, Timestamp)| {
            ranges.partition_point(|(_, end)| *end <= min)
                ..ranges.partition_point(|(start, _)| *start <= max)
        };

        let mut reads_memtable = vec![false; ranges.len()];
        for range in &self.ranges {
            if range
                .row_group_indices
                .iter()
                .any(|index| self.is_mem_range_index(*index))
            {
                for i in overlapping(range.time_range) {
                    reads_memtable[i] = true;
                }
            }
        }
        let mut files = vec![Vec::new(); ranges.len()];
        for file in &input.files {
            let meta = file.meta_ref();
            let key = (
                file.file_id().file_id(),
                file.region_id().as_u64(),
                meta.index_version,
                meta.sequence.map_or(0, |s| s.get()),
                meta.preserve_row_sequence,
            );
            for i in overlapping(file.time_range()) {
                if !reads_memtable[i] {
                    files[i].push(key);
                }
            }
        }

        let metadata = input.region_metadata();
        let mut header = Vec::with_capacity(32);
        header.extend_from_slice(&metadata.region_id.as_u64().to_le_bytes());
        header.extend_from_slice(&metadata.schema_version.to_le_bytes());
        header.extend_from_slice(&metadata.partition_expr_version.to_le_bytes());
        // The version decides most comparisons; the expression itself makes equality exact.
        let partition_expr = metadata.partition_expr.as_deref().unwrap_or_default();
        header.extend_from_slice(&(partition_expr.len() as u64).to_le_bytes());
        header.extend_from_slice(partition_expr.as_bytes());
        header.push(input.append_mode as u8);
        header.push(match input.merge_mode {
            MergeMode::LastRow => 0,
            MergeMode::LastNonNull => 1,
        });

        reads_memtable
            .into_iter()
            .zip(files)
            .map(|(reads_memtable, mut files)| {
                if reads_memtable {
                    return TimeRangeRows::Unknown;
                }
                if files.is_empty() {
                    return TimeRangeRows::Empty;
                }
                files.sort_unstable();
                let mut bytes = Vec::with_capacity(header.len() + files.len() * 41);
                bytes.extend_from_slice(&header);
                for (file_id, source_region, index_version, sequence, preserve_row_sequence) in
                    files
                {
                    bytes.extend_from_slice(file_id.as_bytes());
                    bytes.extend_from_slice(&source_region.to_le_bytes());
                    bytes.extend_from_slice(&index_version.to_le_bytes());
                    bytes.extend_from_slice(&sequence.to_le_bytes());
                    bytes.push(preserve_row_sequence as u8);
                }
                TimeRangeRows::Fingerprint(TimeRangeFingerprint::new(bytes))
            })
            .collect()
    }

    /// Creates a new [StreamContext] for [SeqScan].
    pub(crate) fn seq_scan_ctx(input: ScanInput) -> Self {
        let query_start = input.query_start.unwrap_or_else(Instant::now);
        let ranges = RangeMeta::seq_scan_ranges(&input);
        READ_SST_COUNT.observe(input.num_files() as f64);
        Self::with_ranges(input, ranges, query_start)
    }

    /// Creates a new [StreamContext] with the caller's range layout.
    pub(crate) fn with_ranges(
        input: ScanInput,
        ranges: Vec<RangeMeta>,
        query_start: Instant,
    ) -> Self {
        Self {
            input,
            ranges,
            query_start,
        }
    }

    /// Returns true if the index refers to a memtable.
    pub(crate) fn is_mem_range_index(&self, index: RowGroupIndex) -> bool {
        self.input.num_memtables() > index.index
    }

    pub(crate) fn is_file_range_index(&self, index: RowGroupIndex) -> bool {
        !self.is_mem_range_index(index)
            && index.index < self.input.num_files() + self.input.num_memtables()
    }

    pub(crate) fn range_pre_filter_mode(&self, part_range: &PartitionRange) -> PreFilterMode {
        let range_meta = &self.ranges[part_range.identifier];
        let source_count = range_meta.indices.len();

        self.input.range_pre_filter_mode(source_count)
    }

    /// Retrieves the partition ranges.
    pub(crate) fn partition_ranges(&self) -> Vec<PartitionRange> {
        self.ranges
            .iter()
            .enumerate()
            .map(|(idx, range_meta)| range_meta.new_partition_range(idx))
            .collect()
    }

    /// Returns a context that reads `part`, keeping the current grouping of
    /// its ranges. The sources of `part` must be some files of this context
    /// and either all or none of its memtables.
    pub(crate) fn with_part(&self, part: ScanInput) -> Self {
        let input = &self.input;
        debug_assert!(part.num_memtables() == 0 || part.num_memtables() == input.num_memtables());
        let part_files: HashMap<_, _> = part
            .files
            .iter()
            .enumerate()
            .map(|(index, file)| (file.file_id(), part.num_memtables() + index))
            .collect();
        let mapping: Vec<_> = (0..input.num_memtables())
            .map(|index| (index < part.num_memtables()).then_some(index))
            .chain(
                input
                    .files
                    .iter()
                    .map(|file| part_files.get(&file.file_id()).copied()),
            )
            .collect();
        let ranges = self
            .ranges
            .iter()
            .filter_map(|range| range.remap_sources(&mapping, &part))
            .collect();
        Self::with_ranges(part, ranges, self.query_start)
    }

    /// Formats a region scanner for an EXPLAIN plan.
    pub(crate) fn format_scan(
        &self,
        scanner: &dyn RegionScanner,
        metrics: &PartitionMetricsList,
        mode: Option<&str>,
        format: DisplayFormatType,
        f: &mut fmt::Formatter,
    ) -> fmt::Result {
        let name = scanner.name();
        let region = self.input.mapper.metadata().region_id;
        match format {
            DisplayFormatType::TreeRender => {
                let partitions = scanner.properties().num_partitions();
                write!(f, "{name}\nregion={region}\npartitions={partitions}")?;
                if let Some(mode) = mode {
                    write!(f, "\nmode={mode}")?;
                }
            }
            DisplayFormatType::Default | DisplayFormatType::Verbose => {
                let verbose = matches!(format, DisplayFormatType::Verbose);
                write!(f, "{name}: region={region}, ")?;
                self.format_for_explain(verbose, f)?;
                if let Some(mode) = mode {
                    write!(f, r#", "mode":"{mode}""#)?;
                }
                if verbose {
                    metrics.format_verbose_metrics(f)?;
                }
            }
        }
        Ok(())
    }

    /// Format the context for explain.
    fn format_for_explain(&self, verbose: bool, f: &mut fmt::Formatter) -> fmt::Result {
        let (mut num_mem_ranges, mut num_file_ranges, mut num_other_ranges) = (0, 0, 0);
        for range_meta in &self.ranges {
            for idx in &range_meta.row_group_indices {
                if self.is_mem_range_index(*idx) {
                    num_mem_ranges += 1;
                } else if self.is_file_range_index(*idx) {
                    num_file_ranges += 1;
                } else {
                    num_other_ranges += 1;
                }
            }
        }
        if verbose {
            write!(f, "{{")?;
        }
        write!(
            f,
            r#""partition_count":{{"count":{}, "mem_ranges":{}, "files":{}, "file_ranges":{}"#,
            self.ranges.len(),
            num_mem_ranges,
            self.input.num_files(),
            num_file_ranges,
        )?;
        if num_other_ranges > 0 {
            write!(f, r#", "other_ranges":{}"#, num_other_ranges)?;
        }
        write!(f, "}}")?;

        if let Some(selector) = &self.input.series_row_selector {
            write!(f, ", \"selector\":\"{}\"", selector)?;
        }
        if let Some(distribution) = &self.input.distribution {
            write!(f, ", \"distribution\":\"{}\"", distribution)?;
        }

        self.format_scan_details(f)?;
        if verbose {
            let targets = self.input.read_cols.json_target_types();
            if !targets.is_empty() {
                let metadata = self.input.mapper.metadata();
                let mut named_targets = BTreeMap::new();
                for (&id, target) in targets.iter() {
                    let column = metadata.column_by_id(id).ok_or(fmt::Error)?;
                    named_targets.insert(&column.column_schema.name, explain_json_type(target));
                }
                write!(
                    f,
                    ", \"json_target_types\": {}",
                    serde_json::to_string(&named_targets).map_err(|_| fmt::Error)?
                )?;
            }
            self.format_verbose_content(f)?;
        }

        Ok(())
    }

    fn format_scan_details(&self, f: &mut fmt::Formatter) -> fmt::Result {
        let output_schema = self.input.mapper.output_schema();
        if !output_schema.is_empty() {
            write!(f, ", \"projection\": ")?;
            f.debug_list()
                .entries(
                    output_schema
                        .column_schemas()
                        .iter()
                        .map(|col| ExplainString(&col.name)),
                )
                .finish()?;
        }
        if let Some(predicate) = self.input.predicate.predicate() {
            if !predicate.exprs().is_empty() {
                let exprs: Vec<_> = predicate.exprs().iter().map(|e| e.to_string()).collect();
                write!(f, ", \"filters\": ")?;
                f.debug_list()
                    .entries(exprs.iter().map(|e| ExplainString(e)))
                    .finish()?;
            }
            if !predicate.dyn_filters().is_empty() {
                let filters: Vec<_> = predicate
                    .dyn_filters()
                    .iter()
                    .map(|filter| filter.to_string())
                    .collect();
                write!(f, ", \"dyn_filters\": ")?;
                f.debug_list()
                    .entries(filters.iter().map(|filter| ExplainString(filter)))
                    .finish()?;
            }
        }
        if let Some(time_range) = &self.input.time_range {
            write!(
                f,
                ", \"time_range\": {:?}",
                ExplainString(&time_range.to_string())
            )?;
        }
        let summary = FileSummary::new(&self.input.files);
        write!(
            f,
            ", \"file_summary\": {}",
            serde_json::to_string(&summary).map_err(|_| fmt::Error)?
        )?;

        // Source indices are unique within a range even when a file is split into
        // row groups. Memtables and extension sources must not count as files.
        let file_offset = self.input.num_memtables();
        let file_end = file_offset + self.input.num_files();
        let mut max_range = None;
        let mut max_files = 0;
        for range in &self.ranges {
            let files = range
                .indices
                .iter()
                .filter(|source| (file_offset..file_end).contains(&source.index))
                .count();
            if files > max_files {
                max_files = files;
                max_range = Some(range);
            }
        }
        if let Some(range) = max_range {
            let summary = FileSummary::new(range.indices.iter().filter_map(|source| {
                source
                    .index
                    .checked_sub(file_offset)
                    .and_then(|index| self.input.files.get(index))
            }));
            let (start, end) = range.time_range;
            // RangeMeta bounds are inclusive, just like the verbose file list.
            let summary = serde_json::json!({
                "time_range_start": format!("{}::{}", start.value(), start.unit()),
                "time_range_end": format!("{}::{}", end.value(), end.unit()),
                "files": summary.files,
                "rows": summary.rows,
                "row_groups": summary.row_groups,
                "size": summary.size,
                "index_size": summary.index_size,
                "estimated_rows": range.num_rows,
            });
            write!(f, ", \"max_part_range\": {summary}")?;
        }
        Ok(())
    }

    fn format_verbose_content(&self, f: &mut fmt::Formatter) -> fmt::Result {
        struct FileWrapper<'a> {
            file: &'a FileHandle,
        }

        impl fmt::Debug for FileWrapper<'_> {
            fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
                let (start, end) = self.file.time_range();
                write!(
                    f,
                    r#"{{"file_id":"{}","level":{},"time_range_start":"{}::{}","time_range_end":"{}::{}","rows":{},"size":{},"index_size":{}}}"#,
                    self.file.file_id(),
                    self.file.level(),
                    start.value(),
                    start.unit(),
                    end.value(),
                    end.unit(),
                    self.file.num_rows(),
                    self.file.size(),
                    self.file.index_size()
                )
            }
        }

        struct InputWrapper<'a> {
            input: &'a ScanInput,
        }

        #[cfg(feature = "enterprise")]
        impl InputWrapper<'_> {
            fn format_extension_ranges(&self, f: &mut fmt::Formatter) -> fmt::Result {
                if self.input.extension_ranges.is_empty() {
                    return Ok(());
                }

                let mut delimiter = "";
                write!(f, ", extension_ranges: [")?;
                for range in self.input.extension_ranges() {
                    write!(f, "{}{:?}", delimiter, range)?;
                    delimiter = ", ";
                }
                write!(f, "]")?;
                Ok(())
            }
        }

        impl fmt::Debug for InputWrapper<'_> {
            fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
                for (name, files) in [
                    ("files", &self.input.files),
                    ("series_files", &self.input.narthex_series_indexes),
                ] {
                    if !files.is_empty() {
                        write!(f, ", \"{name}\": ")?;
                        f.debug_list()
                            .entries(files.iter().map(|file| FileWrapper { file }))
                            .finish()?;
                    }
                }
                write!(f, ", \"flat_format\": {}", self.input.explain_flat_format)?;
                #[cfg(feature = "enterprise")]
                self.format_extension_ranges(f)?;

                Ok(())
            }
        }

        write!(f, "{:?}", InputWrapper { input: &self.input })
    }

    /// Add new dynamic filters to the predicates.
    /// Safe after stream creation; in-flight reads may still observe an older snapshot.
    pub(crate) fn add_dyn_filter_to_predicate(
        self: &Arc<Self>,
        filter_exprs: Vec<Arc<dyn datafusion::physical_plan::PhysicalExpr>>,
    ) -> Vec<bool> {
        let mut supported = Vec::with_capacity(filter_exprs.len());
        let filter_expr = filter_exprs
            .into_iter()
            .filter_map(|expr| {
                if let Ok(dyn_filter) = (expr as Arc<dyn std::any::Any + Send + Sync + 'static>)
                .downcast::<datafusion::physical_plan::expressions::DynamicFilterPhysicalExpr>()
            {
                supported.push(true);
                Some(dyn_filter)
            } else {
                supported.push(false);
                None
            }
            })
            .collect();
        self.input.predicate.add_dyn_filters(filter_expr);
        supported
    }
}

/// Predicates to evaluate.
/// It only keeps filters that [SimpleFilterEvaluator] supports.
#[derive(Clone, Default)]
pub struct PredicateGroup {
    time_filters: Option<Arc<Vec<SimpleFilterEvaluator>>>,
    /// Predicate that includes request filters and region partition expr (if any).
    predicate_all: Predicate,
    /// Predicate that only includes request filters.
    predicate_without_region: Predicate,
    /// Region partition expression restored from metadata.
    region_partition_expr: Option<PartitionExpr>,
}

impl PredicateGroup {
    /// Creates a new `PredicateGroup` from exprs according to the metadata.
    pub fn new(metadata: &RegionMetadata, exprs: &[Expr]) -> Result<Self> {
        let mut combined_exprs = exprs.to_vec();
        let mut region_partition_expr = None;

        if let Some(expr_json) = metadata.partition_expr.as_ref()
            && !expr_json.is_empty()
            && let Some(expr) = PartitionExpr::from_json_str(expr_json)
                .context(InvalidPartitionExprSnafu { expr: expr_json })?
        {
            let logical_expr = expr
                .try_as_logical_expr()
                .context(InvalidPartitionExprSnafu {
                    expr: expr_json.clone(),
                })?;

            // Persisted partition bounds retain their original types after schema changes.
            let schema = metadata
                .schema
                .arrow_schema()
                .clone()
                .to_dfschema_ref()
                .context(EvalPartitionFilterSnafu)?;
            let simplifier = ExprSimplifier::new(
                SimplifyContext::builder()
                    .with_schema(schema.clone())
                    .build(),
            );
            let logical_expr = simplifier
                .coerce(logical_expr, &schema)
                .and_then(|expr| simplifier.simplify(expr))
                .context(EvalPartitionFilterSnafu)?;
            combined_exprs.push(logical_expr);
            region_partition_expr = Some(expr);
        }

        let mut time_filters = Vec::with_capacity(combined_exprs.len());
        // Columns in the expr.
        let mut columns = HashSet::new();
        for expr in &combined_exprs {
            columns.clear();
            let Some(filter) = Self::expr_to_filter(expr, metadata, &mut columns) else {
                continue;
            };
            time_filters.push(filter);
        }
        let time_filters = if time_filters.is_empty() {
            None
        } else {
            Some(Arc::new(time_filters))
        };

        let predicate_all = Predicate::new(combined_exprs);
        let predicate_without_region = Predicate::new(exprs.to_vec());

        Ok(Self {
            time_filters,
            predicate_all,
            predicate_without_region,
            region_partition_expr,
        })
    }

    /// Returns time filters.
    pub(crate) fn time_filters(&self) -> Option<Arc<Vec<SimpleFilterEvaluator>>> {
        self.time_filters.clone()
    }

    /// Returns predicate of all exprs (including region partition expr if present).
    pub(crate) fn predicate(&self) -> Option<&Predicate> {
        if self.predicate_all.is_empty() {
            None
        } else {
            Some(&self.predicate_all)
        }
    }

    /// Returns predicate that excludes region partition expr.
    pub(crate) fn predicate_without_region(&self) -> Option<&Predicate> {
        if self.predicate_without_region.is_empty() {
            None
        } else {
            Some(&self.predicate_without_region)
        }
    }

    /// Add dynamic filters in the predicates.
    pub(crate) fn add_dyn_filters(&self, dyn_filters: Vec<Arc<DynamicFilterPhysicalExpr>>) {
        self.predicate_all.add_dyn_filters(dyn_filters.clone());
        self.predicate_without_region.add_dyn_filters(dyn_filters);
    }

    /// Removes dynamic filters while preserving the static and region predicates.
    pub(crate) fn clear_dyn_filters(&self) {
        self.predicate_all.clear_dyn_filters();
        self.predicate_without_region.clear_dyn_filters();
    }

    /// Returns the region partition expr from metadata, if any.
    pub(crate) fn region_partition_expr(&self) -> Option<&PartitionExpr> {
        self.region_partition_expr.as_ref()
    }

    fn expr_to_filter(
        expr: &Expr,
        metadata: &RegionMetadata,
        columns: &mut HashSet<Column>,
    ) -> Option<SimpleFilterEvaluator> {
        columns.clear();
        // `expr_to_columns` won't return error.
        // We still ignore these expressions for safety.
        expr_to_columns(expr, columns).ok()?;
        if columns.len() > 1 {
            // Simple filter doesn't support multiple columns.
            return None;
        }
        let column = columns.iter().next()?;
        let column_meta = metadata.column_by_name(&column.name)?;
        if column_meta.semantic_type == SemanticType::Timestamp {
            SimpleFilterEvaluator::try_new(expr)
        } else {
            None
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::sync::Arc;

    use common_time::timestamp::{TimeUnit, Timestamp};
    use datafusion::physical_plan::expressions::{
        binary as physical_binary, col as physical_col, lit as physical_lit,
    };
    use datafusion_common::ScalarValue;
    use datafusion_expr::{Operator, col, lit};
    use datatypes::arrow::datatypes::{
        DataType as ArrowDataType, Field, Schema as ArrowSchema, TimeUnit as ArrowTimeUnit,
    };
    use datatypes::prelude::ConcreteDataType;
    use datatypes::schema::ColumnSchema;
    use datatypes::types::json_type::JsonObjectType;
    use datatypes::value::Value;
    use partition::expr::col as partition_col;
    use store_api::metadata::{ColumnMetadata, RegionMetadataBuilder};
    use store_api::storage::{RegionId, TimeSeriesDistribution, TimeSeriesRowSelector};

    use super::*;
    use crate::cache::CacheManager;
    use crate::read::range_cache::ScanRequestFingerprintBuilder;
    use crate::sst::file::FileMeta;
    use crate::test_util::memtable_util::metadata_with_primary_key;
    use crate::test_util::scheduler_util::SchedulerEnv;

    #[test]
    fn test_explain_json_type_nested_array() {
        let target =
            JsonNativeType::Array(Box::new(JsonNativeType::Object(JsonObjectType::from([
                ("Number".to_string(), JsonNativeType::u64()),
                ("Object".to_string(), JsonNativeType::f64()),
            ]))));
        assert_eq!(
            explain_json_type(&target),
            json!([{"Number": "U64", "Object": "F64"}])
        );
    }

    async fn new_scan_input(metadata: RegionMetadataRef, filters: Vec<Expr>) -> ScanInputBuilder {
        let env = SchedulerEnv::new().await;
        let mapper = FlatProjectionMapper::new(&metadata, [0, 2, 3]).unwrap();
        let predicate = PredicateGroup::new(metadata.as_ref(), &filters).unwrap();
        let file = FileHandle::new(
            crate::sst::file::FileMeta::default(),
            Arc::new(crate::sst::file_purger::NoopFilePurger),
        );

        ScanInput::builder(env.access_layer.clone(), mapper)
            .with_predicate(predicate)
            .with_cache(CacheStrategy::EnableAll(Arc::new(
                CacheManager::builder()
                    .range_result_cache_size(1024)
                    .build(),
            )))
            .with_files(vec![file])
    }

    #[tokio::test]
    async fn test_query_missing_sst() {
        use crate::memtable::time_partition::TimePartitions;
        use crate::region::version::VersionBuilder;
        use crate::sst::file_purger::NoopFilePurger;
        use crate::test_util::memtable_util::EmptyMemtableBuilder;

        let env = SchedulerEnv::new().await;
        let metadata = Arc::new(metadata_with_primary_key(vec![0, 1], false));
        let mutable = TimePartitions::new(
            metadata.clone(),
            Arc::new(EmptyMemtableBuilder::default()),
            0,
            None,
        );
        let version = VersionBuilder::new(metadata, mutable)
            .add_files(
                Arc::new(NoopFilePurger),
                std::iter::once(FileMeta::default()),
            )
            .build();
        let input = ScanRegion::new(
            Arc::new(version),
            env.access_layer.clone(),
            ScanRequest::default(),
            CacheStrategy::Disabled,
        )
        .scan_input()
        .await
        .unwrap();
        let result = input
            .prune_file(
                &input.files[0],
                PreFilterMode::SkipFields,
                &mut ReaderMetrics::default(),
            )
            .await;
        if std::env::var(QUERY_IGNORE_FILE_NOT_FOUND_ENV).as_deref() == Ok("true") {
            let mut ranges = SmallVec::new();
            result.unwrap().build_ranges(-1, &mut ranges);
            assert!(ranges.is_empty());
        } else {
            assert!(
                result
                    .err()
                    .expect("missing SST must fail the query")
                    .is_object_not_found()
            );
        }
    }

    #[test]
    fn test_partition_time_filter_after_unit_widening() {
        use datatypes::arrow::array::TimestampMicrosecondArray;

        let bound = Value::Timestamp(Timestamp::new_millisecond(1));
        for (expr, expected) in [
            (
                partition_col("ts").lt(bound.clone()),
                vec![true, false, false],
            ),
            (partition_col("ts").gt_eq(bound), vec![false, true, true]),
        ] {
            let mut builder = RegionMetadataBuilder::new(RegionId::new(1, 1));
            builder.push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new(
                    "ts",
                    ConcreteDataType::timestamp_microsecond_datatype(),
                    false,
                ),
                semantic_type: SemanticType::Timestamp,
                column_id: 0,
            });
            builder.primary_key(vec![]);
            builder.partition_expr_json(Some(expr.as_json_str().unwrap()));
            let metadata = builder.build().unwrap();
            let group = PredicateGroup::new(&metadata, &[]).unwrap();
            let filters = group.time_filters().unwrap();
            let input: ArrayRef = Arc::new(TimestampMicrosecondArray::from(vec![999, 1000, 1001]));
            assert_eq!(filters.len(), 1);
            assert_eq!(
                filters[0].evaluate_array(&input).unwrap(),
                datafusion_common::arrow::buffer::BooleanBuffer::from(expected),
            );
        }
    }

    #[test]
    fn test_partition_time_filter_overflow_after_unit_widening() {
        // Year 3000 fits milliseconds but overflows nanoseconds.
        let bound = Value::Timestamp(Timestamp::new_millisecond(32_503_680_000_000));
        let expr = partition_col("ts").lt(bound);
        let mut builder = RegionMetadataBuilder::new(RegionId::new(1, 1));
        builder.push_column_metadata(ColumnMetadata {
            column_schema: ColumnSchema::new(
                "ts",
                ConcreteDataType::timestamp_nanosecond_datatype(),
                false,
            ),
            semantic_type: SemanticType::Timestamp,
            column_id: 0,
        });
        builder.primary_key(vec![]);
        builder.partition_expr_json(Some(expr.as_json_str().unwrap()));
        let metadata = builder.build().unwrap();

        let error = PredicateGroup::new(&metadata, &[])
            .err()
            .expect("an overflowing partition bound must fail scan construction");
        let crate::error::Error::EvalPartitionFilter { error, .. } = error else {
            panic!("unexpected error: {error:?}");
        };
        assert!(
            error
                .to_string()
                .contains("converted value exceeds the representable i64 range"),
            "{error}"
        );
    }

    #[tokio::test]
    async fn test_total_rows_is_exact_with_legacy_file() {
        let file_meta = FileMeta {
            num_rows: 10,
            ..Default::default()
        };
        let mut json = serde_json::to_value(&file_meta).unwrap();
        json.as_object_mut().unwrap().remove("num_rows");
        let legacy_meta = serde_json::from_value::<FileMeta>(json).unwrap();
        assert_eq!(legacy_meta.num_rows, 0);

        let metadata = Arc::new(metadata_with_primary_key(vec![0, 1], false));
        for (file_metas, expected_rows, exact) in [
            (vec![file_meta.clone()], 10, true),
            (vec![legacy_meta.clone()], 0, false),
            (vec![file_meta, legacy_meta], 10, false),
            (
                vec![
                    FileMeta {
                        num_rows: usize::MAX as u64,
                        ..Default::default()
                    };
                    2
                ],
                usize::MAX,
                false,
            ),
        ] {
            let files = file_metas
                .into_iter()
                .map(|meta| {
                    FileHandle::new(meta, Arc::new(crate::sst::file_purger::NoopFilePurger))
                })
                .collect();
            let input = new_scan_input(metadata.clone(), vec![])
                .await
                .with_append_mode(true)
                .with_files(files)
                .build();
            let properties = input.scanner_properties();
            assert_eq!(properties.total_rows(), expected_rows);
            assert_eq!(properties.total_rows_is_exact(), exact);
        }
    }

    #[tokio::test]
    async fn test_total_rows_is_exact_after_partition_filter() {
        let expr = partition_col("k0").gt_eq(Value::String("foo".into()));
        let other = partition_col("k0").gt_eq(Value::String("bar".into()));
        for (region_expr, file_exprs, exact) in [
            (None, vec![None], true),
            (None, vec![Some(expr.clone())], true),
            (Some(expr.clone()), vec![], true),
            (Some(expr.clone()), vec![Some(expr.clone())], true),
            (Some(expr.clone()), vec![None], false),
            (Some(expr.clone()), vec![Some(other)], false),
            (Some(expr.clone()), vec![Some(expr), None], false),
        ] {
            let mut builder =
                RegionMetadataBuilder::from_existing(metadata_with_primary_key(vec![0, 1], false));
            builder.partition_expr_json(region_expr.map(|expr| expr.as_json_str().unwrap()));
            let metadata = Arc::new(builder.build_without_validation().unwrap());
            let files = file_exprs
                .into_iter()
                .map(|partition_expr| {
                    FileHandle::new(
                        FileMeta {
                            num_rows: 1,
                            partition_expr: partition_expr.map(Into::into),
                            ..Default::default()
                        },
                        Arc::new(crate::sst::file_purger::NoopFilePurger),
                    )
                })
                .collect();
            let input = new_scan_input(metadata, vec![])
                .await
                .with_files(files)
                .with_append_mode(true)
                .build();
            assert_eq!(input.scanner_properties().total_rows_is_exact(), exact);
        }
    }

    /// Helper to create a timestamp millisecond literal.
    fn ts_lit(val: i64) -> datafusion_expr::Expr {
        lit(ScalarValue::TimestampMillisecond(Some(val), None))
    }

    fn metadata_with_time_index_unit(unit: TimeUnit) -> RegionMetadataRef {
        let mut builder = RegionMetadataBuilder::new(RegionId::new(123, 456));
        builder
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new(
                    "k0".to_string(),
                    ConcreteDataType::string_datatype(),
                    false,
                ),
                semantic_type: SemanticType::Tag,
                column_id: 0,
            })
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new(
                    "k1".to_string(),
                    ConcreteDataType::uint32_datatype(),
                    false,
                ),
                semantic_type: SemanticType::Tag,
                column_id: 1,
            })
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new(
                    "ts".to_string(),
                    ConcreteDataType::timestamp_datatype(unit),
                    false,
                ),
                semantic_type: SemanticType::Timestamp,
                column_id: 2,
            })
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new(
                    "v0".to_string(),
                    ConcreteDataType::int64_datatype(),
                    true,
                ),
                semantic_type: SemanticType::Field,
                column_id: 3,
            })
            .primary_key(vec![0, 1]);

        Arc::new(builder.build().unwrap())
    }

    fn file_handle_with_time_range(start: Timestamp, end: Timestamp) -> FileHandle {
        FileHandle::new(
            FileMeta {
                time_range: (start, end),
                ..Default::default()
            },
            Arc::new(crate::sst::file_purger::NoopFilePurger),
        )
    }

    #[test]
    fn test_time_range_covers_file() {
        let file = file_handle_with_time_range(
            Timestamp::new_millisecond(1000),
            Timestamp::new_millisecond(2000),
        );

        assert!(!time_range_covers_file(None, &file));
        assert!(time_range_covers_file(
            Some(&TimestampRange::min_to_max()),
            &file
        ));
        assert!(time_range_covers_file(
            Some(&TimestampRange::new_inclusive(
                Some(Timestamp::new_millisecond(1000)),
                Some(Timestamp::new_millisecond(2000)),
            )),
            &file
        ));
        assert!(time_range_covers_file(
            TimestampRange::with_unit(500, 3000, TimeUnit::Millisecond).as_ref(),
            &file
        ));
        assert!(!time_range_covers_file(
            TimestampRange::with_unit(1000, 2000, TimeUnit::Millisecond).as_ref(),
            &file
        ));
        assert!(!time_range_covers_file(
            TimestampRange::with_unit(1001, 3000, TimeUnit::Millisecond).as_ref(),
            &file
        ));
        assert!(!time_range_covers_file(
            Some(&TimestampRange::empty()),
            &file
        ));

        let seconds_file = file_handle_with_time_range(
            Timestamp::new(1, TimeUnit::Second),
            Timestamp::new(2, TimeUnit::Second),
        );
        assert!(time_range_covers_file(
            TimestampRange::with_unit(1000, 2001, TimeUnit::Millisecond).as_ref(),
            &seconds_file
        ));
    }

    #[tokio::test]
    async fn test_scan_input_builder_computes_scan_analysis() {
        let metadata = metadata_with_time_index_unit(TimeUnit::Millisecond);
        let env = SchedulerEnv::new().await;
        let file = file_handle_with_time_range(
            Timestamp::new_millisecond(1000),
            Timestamp::new_millisecond(2000),
        );

        let make_input = |filters: &[Expr]| {
            let mapper = FlatProjectionMapper::new(&metadata, [0, 2, 3]).unwrap();
            ScanInput::builder(env.access_layer.clone(), mapper)
                .with_predicate(PredicateGroup::new(&metadata, filters).unwrap())
                .build()
        };

        let covered = make_input(&[col("ts").gt_eq(ts_lit(500)), col("ts").lt(ts_lit(3000))]);
        assert!(time_range_covers_file(covered.implied_time_range(), &file));

        // The convex hull of this disjunction covers the file, but most rows do
        // not satisfy it. The strict implied-range analysis must reject it.
        let disjoint = make_input(&[col("ts").eq(ts_lit(1000)).or(col("ts").eq(ts_lit(2000)))]);
        assert!(disjoint.implied_time_range().is_none());
        assert!(!time_range_covers_file(
            disjoint.implied_time_range(),
            &file
        ));

        let replaced = ScanInput::builder(
            env.access_layer.clone(),
            FlatProjectionMapper::new(&metadata, [0, 2, 3]).unwrap(),
        )
        .with_predicate(PredicateGroup::new(&metadata, &[col("ts").gt(ts_lit(3000))]).unwrap())
        .build();
        assert!(!time_range_covers_file(
            replaced.implied_time_range(),
            &file
        ));
    }

    #[tokio::test]
    async fn test_scan_input_uses_explicit_batch_size() {
        let metadata = Arc::new(metadata_with_primary_key(vec![0, 1], false));
        let mapper = FlatProjectionMapper::new(&metadata, [0, 2, 3]).unwrap();
        let env = SchedulerEnv::new().await;
        let input = ScanInput::builder(env.access_layer.clone(), mapper).build();
        assert_eq!(
            crate::sst::parquet::DEFAULT_READ_BATCH_SIZE,
            input.batch_size()
        );

        let mapper = FlatProjectionMapper::new(&metadata, [0, 2, 3]).unwrap();
        let input = ScanInput::builder(env.access_layer.clone(), mapper)
            .with_compaction(true)
            .with_batch_size(256)
            .build();
        assert_eq!(256, input.batch_size());

        let mapper = FlatProjectionMapper::new(&metadata, [0, 2, 3]).unwrap();
        let input = ScanInput::builder(env.access_layer.clone(), mapper)
            .with_batch_size(256)
            .with_compaction(true)
            .with_compaction(false)
            .build();
        assert_eq!(256, input.batch_size());
    }

    #[tokio::test]
    async fn test_build_scan_fingerprint_for_eligible_scan() {
        let metadata = Arc::new(metadata_with_primary_key(vec![0, 1], false));
        let input = new_scan_input(
            metadata.clone(),
            vec![
                col("ts").gt_eq(ts_lit(1000)),
                col("k0").eq(lit("foo")),
                col("v0").gt(lit(1)),
            ],
        )
        .await
        .with_distribution(Some(TimeSeriesDistribution::PerSeries))
        .with_series_row_selector(Some(TimeSeriesRowSelector::LastRow { after_merge: true }))
        .with_merge_mode(MergeMode::LastNonNull)
        .with_filter_deleted(false)
        .build();

        let fingerprint = input.scan_fingerprint().unwrap();

        let expected = ScanRequestFingerprintBuilder {
            read_columns: input.read_cols.clone(),
            read_column_types: vec![
                metadata
                    .column_by_id(0)
                    .map(|col| col.column_schema.data_type.clone()),
                metadata
                    .column_by_id(2)
                    .map(|col| col.column_schema.data_type.clone()),
                metadata
                    .column_by_id(3)
                    .map(|col| col.column_schema.data_type.clone()),
            ],
            filters: vec![
                col("k0").eq(lit("foo")).to_string(),
                col("v0").gt(lit(1)).to_string(),
            ],
            time_filters: vec![col("ts").gt_eq(ts_lit(1000)).to_string()],
            series_row_selector: Some(TimeSeriesRowSelector::LastRow { after_merge: true }),
            append_mode: false,
            filter_deleted: false,
            merge_mode: MergeMode::LastNonNull,
            sequence_range: None,
            partition_expr_version: 0,
        }
        .build();
        assert_eq!(&expected, fingerprint);
        assert_eq!(
            input.series_row_selector,
            Some(TimeSeriesRowSelector::LastRow { after_merge: true })
        );
    }

    #[tokio::test]
    async fn test_build_scan_fingerprint_keeps_date_trunc_and_plain_bound_separate() {
        let metadata = Arc::new(metadata_with_primary_key(vec![0, 1], false));
        let date_trunc =
            datafusion::functions::datetime::date_trunc().call(vec![lit("day"), col("ts")]);
        let input = new_scan_input(
            metadata,
            vec![
                date_trunc.gt_eq(ts_lit(1000)),
                col("ts").gt_eq(ts_lit(2000)),
                col("k0").eq(lit("foo")),
            ],
        )
        .await
        .build();

        let fingerprint = input.scan_fingerprint().unwrap();
        // The implication walker cannot use `date_trunc`, so it stays in the
        // fingerprint and must not disable stripping of the sibling plain bound.
        assert!(
            fingerprint
                .filters()
                .iter()
                .any(|filter| filter.contains("date_trunc"))
        );
        assert_eq!(
            vec![col("ts").gt_eq(ts_lit(2000)).to_string()],
            fingerprint.time_filters().to_vec()
        );
    }

    #[tokio::test]
    async fn test_build_scan_fingerprint_requires_tag_filter() {
        let metadata = Arc::new(metadata_with_primary_key(vec![0, 1], false));
        let input = new_scan_input(
            metadata,
            vec![col("ts").gt_eq(lit(1000)), col("v0").gt(lit(1))],
        )
        .await
        .build();

        assert!(input.scan_fingerprint().is_none());
    }

    #[tokio::test]
    async fn test_build_scan_fingerprint_respects_scan_eligibility() {
        let metadata = Arc::new(metadata_with_primary_key(vec![0, 1], false));
        let filters = vec![col("k0").eq(lit("foo"))];

        let disabled = ScanInput::builder(
            SchedulerEnv::new().await.access_layer.clone(),
            FlatProjectionMapper::new(&metadata, [0, 2, 3].into_iter()).unwrap(),
        )
        .with_predicate(PredicateGroup::new(metadata.as_ref(), &filters).unwrap())
        .build();
        assert!(disabled.scan_fingerprint().is_none());

        let bulk_once = new_scan_input(metadata.clone(), filters.clone())
            .await
            .with_read_policy(ScanReadPolicy::BulkOnce)
            .build();
        assert!(bulk_once.scan_fingerprint().is_none());

        let compaction = new_scan_input(metadata.clone(), filters.clone())
            .await
            .with_compaction(true)
            .build();
        assert!(compaction.scan_fingerprint().is_none());

        // No files to read.
        let no_files = new_scan_input(metadata, filters)
            .await
            .with_files(vec![])
            .build();
        assert!(no_files.scan_fingerprint().is_none());
    }

    #[tokio::test]
    async fn test_build_scan_fingerprint_tracks_schema_and_partition_expr_changes() {
        let base = metadata_with_primary_key(vec![0, 1], false);
        let mut builder = RegionMetadataBuilder::from_existing(base);
        let partition_expr = partition_col("k0")
            .gt_eq(Value::String("foo".into()))
            .as_json_str()
            .unwrap();
        builder.partition_expr_json(Some(partition_expr));
        let metadata = Arc::new(builder.build_without_validation().unwrap());

        let input = new_scan_input(metadata.clone(), vec![col("k0").eq(lit("foo"))])
            .await
            .build();
        let fingerprint = input.scan_fingerprint().unwrap();

        let expected = ScanRequestFingerprintBuilder {
            read_columns: input.read_cols.clone(),
            read_column_types: vec![
                metadata
                    .column_by_id(0)
                    .map(|col| col.column_schema.data_type.clone()),
                metadata
                    .column_by_id(2)
                    .map(|col| col.column_schema.data_type.clone()),
                metadata
                    .column_by_id(3)
                    .map(|col| col.column_schema.data_type.clone()),
            ],
            filters: vec![col("k0").eq(lit("foo")).to_string()],
            time_filters: vec![],
            series_row_selector: None,
            append_mode: false,
            filter_deleted: true,
            merge_mode: MergeMode::LastRow,
            sequence_range: None,
            partition_expr_version: metadata.partition_expr_version,
        }
        .build();
        assert_eq!(&expected, fingerprint);
        assert_ne!(0, metadata.partition_expr_version);
    }

    #[tokio::test]
    async fn test_build_scan_fingerprint_uses_json_target_types() {
        let mut builder = RegionMetadataBuilder::new(RegionId::new(123, 456));
        builder
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new(
                    "k0".to_string(),
                    ConcreteDataType::string_datatype(),
                    false,
                ),
                semantic_type: SemanticType::Tag,
                column_id: 0,
            })
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new(
                    "ts".to_string(),
                    ConcreteDataType::timestamp_millisecond_datatype(),
                    false,
                ),
                semantic_type: SemanticType::Timestamp,
                column_id: 1,
            })
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new(
                    "j".to_string(),
                    ConcreteDataType::json2(JsonNativeType::Variant),
                    true,
                ),
                semantic_type: SemanticType::Field,
                column_id: 2,
            })
            .primary_key(vec![0]);
        let metadata = Arc::new(builder.build().unwrap());

        let make_input = |target_type| async {
            let env = SchedulerEnv::new().await;
            let read_cols = ReadColumns::new([0, 1, 2])
                .with_json_target_types(BTreeMap::from([(2, target_type)]));
            let mapper =
                FlatProjectionMapper::new_with_read_columns(&metadata, vec![0, 1, 2], read_cols)
                    .unwrap();
            let predicate =
                PredicateGroup::new(metadata.as_ref(), &[col("k0").eq(lit("foo"))]).unwrap();
            let file = FileHandle::new(
                FileMeta::default(),
                Arc::new(crate::sst::file_purger::NoopFilePurger),
            );
            ScanInput::builder(env.access_layer.clone(), mapper)
                .with_predicate(predicate)
                .with_cache(CacheStrategy::EnableAll(Arc::new(
                    CacheManager::builder()
                        .range_result_cache_size(1024)
                        .build(),
                )))
                .with_files(vec![file])
                .build()
        };

        let int_target = JsonNativeType::i64();
        let string_target = JsonNativeType::String;
        let int_input = make_input(int_target.clone()).await;
        let string_input = make_input(string_target).await;
        let int_fingerprint = int_input.scan_fingerprint().unwrap();
        let string_fingerprint = string_input.scan_fingerprint().unwrap();

        assert_ne!(int_fingerprint, string_fingerprint);
        assert_eq!(
            Some(&Some(ConcreteDataType::json2(int_target))),
            int_fingerprint.read_column_types().get(2)
        );
    }

    #[tokio::test]
    async fn test_scan_input_rejects_json_type_hint_for_non_json2_column() {
        let mut builder = RegionMetadataBuilder::new(RegionId::new(123, 456));
        builder
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new(
                    "k0".to_string(),
                    ConcreteDataType::string_datatype(),
                    false,
                ),
                semantic_type: SemanticType::Tag,
                column_id: 0,
            })
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new(
                    "ts".to_string(),
                    ConcreteDataType::timestamp_millisecond_datatype(),
                    false,
                ),
                semantic_type: SemanticType::Timestamp,
                column_id: 1,
            })
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new(
                    "j".to_string(),
                    ConcreteDataType::json2(JsonNativeType::Object(JsonObjectType::from([(
                        "a".to_string(),
                        JsonNativeType::i64(),
                    )]))),
                    true,
                ),
                semantic_type: SemanticType::Field,
                column_id: 2,
            })
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new(
                    "v0".to_string(),
                    ConcreteDataType::int64_datatype(),
                    true,
                ),
                semantic_type: SemanticType::Field,
                column_id: 3,
            })
            .primary_key(vec![0]);
        let metadata = Arc::new(builder.build().unwrap());
        let mutable = crate::memtable::time_partition::TimePartitions::new(
            metadata.clone(),
            Arc::new(crate::test_util::memtable_util::EmptyMemtableBuilder::default()),
            0,
            None,
        );
        let version = Arc::new(
            crate::region::version::VersionBuilder::new(metadata.clone(), mutable).build(),
        );
        let env = SchedulerEnv::new().await;
        let request = ScanRequest {
            projection: Some(vec![0, 1, 2, 3]),
            json_type_hint: std::collections::HashMap::from([(
                "v0".to_string(),
                JsonNativeType::i64(),
            )]),
            ..Default::default()
        };

        let err = ScanRegion::new(
            version,
            env.access_layer.clone(),
            request,
            CacheStrategy::Disabled,
        )
        .scan_input()
        .await;
        let Err(err) = err else {
            panic!("scan input should reject JSON type hint for non-JSON2 column");
        };

        assert!(err.to_string().contains("non-JSON2 column v0"));
    }

    #[test]
    fn test_update_dyn_filters_with_empty_base_predicates() {
        let metadata = Arc::new(metadata_with_primary_key(vec![0, 1], false));
        let predicate_group = PredicateGroup::new(metadata.as_ref(), &[]).unwrap();
        assert!(predicate_group.predicate().is_none());
        assert!(predicate_group.predicate_without_region().is_none());

        let dyn_filter = Arc::new(DynamicFilterPhysicalExpr::new(vec![], physical_lit(false)));
        predicate_group.add_dyn_filters(vec![dyn_filter]);

        let predicate_all = predicate_group.predicate().unwrap();
        assert!(predicate_all.exprs().is_empty());
        assert_eq!(1, predicate_all.dyn_filters().len());

        let predicate_without_region = predicate_group.predicate_without_region().unwrap();
        assert!(predicate_without_region.exprs().is_empty());
        assert_eq!(1, predicate_without_region.dyn_filters().len());
    }

    #[test]
    fn test_clear_dyn_filters_preserves_predicate_group_static_filters() {
        let metadata = Arc::new(metadata_with_primary_key(vec![0, 1], false));
        let static_filters = vec![col("k0").eq(lit("foo"))];
        let predicate_group = PredicateGroup::new(metadata.as_ref(), &static_filters).unwrap();
        let dynamic_filter = Arc::new(DynamicFilterPhysicalExpr::new(vec![], physical_lit(true)));
        predicate_group.add_dyn_filters(vec![dynamic_filter.clone()]);

        predicate_group.clear_dyn_filters();
        // Updating the old producer cannot add its wrapper to a new execution.
        dynamic_filter.update(physical_lit(false)).unwrap();

        for predicate in [
            predicate_group.predicate().unwrap(),
            predicate_group.predicate_without_region().unwrap(),
        ] {
            assert_eq!(predicate.exprs(), static_filters);
            assert!(predicate.dyn_filters().is_empty());
        }
    }

    #[test]
    fn test_file_level_pruning_stats_prunes_old_file() {
        let ts_col_name = "ts";
        let predicate = Predicate::new(vec![col(ts_col_name).gt(ts_lit(1000))]);
        let arrow_schema = Arc::new(ArrowSchema::new(vec![Field::new(
            ts_col_name,
            ArrowDataType::Timestamp(ArrowTimeUnit::Millisecond, None),
            false,
        )]));

        // File with time range [0ms, 500ms] is completely before `ts > 1000ms`.
        let stats = FileLevelPruningStats {
            min_scalar: ScalarValue::TimestampMillisecond(Some(0), None),
            max_scalar: ScalarValue::TimestampMillisecond(Some(500), None),
            time_index_col_name: ts_col_name.to_string(),
            first_primary_key: None,
        };
        assert_eq!(
            vec![false],
            predicate.prune_with_stats(&stats, &arrow_schema)
        );

        // File with time range [0ms, 2000ms] overlaps `ts > 1000ms`, so keep it.
        let stats = FileLevelPruningStats {
            min_scalar: ScalarValue::TimestampMillisecond(Some(0), None),
            max_scalar: ScalarValue::TimestampMillisecond(Some(2000), None),
            time_index_col_name: ts_col_name.to_string(),
            first_primary_key: None,
        };
        assert_eq!(
            vec![true],
            predicate.prune_with_stats(&stats, &arrow_schema)
        );
    }

    #[test]
    fn test_file_level_pruning_stats_no_predicate_keeps_all() {
        let predicate = Predicate::new(vec![]);
        assert!(predicate.is_empty());

        let stats = FileLevelPruningStats {
            min_scalar: ScalarValue::TimestampMillisecond(Some(0), None),
            max_scalar: ScalarValue::TimestampMillisecond(Some(500), None),
            time_index_col_name: "ts".to_string(),
            first_primary_key: None,
        };
        let arrow_schema = Arc::new(ArrowSchema::new(Vec::<Field>::new()));
        assert_eq!(
            vec![true],
            predicate.prune_with_stats(&stats, &arrow_schema)
        );
    }

    #[tokio::test]
    async fn test_file_level_pruning_stats_ceil_max_unit_conversion() {
        let metadata = metadata_with_time_index_unit(TimeUnit::Millisecond);
        let input = new_scan_input(metadata, vec![]).await.build();
        let file = file_handle_with_time_range(
            Timestamp::new(1_000_001, TimeUnit::Nanosecond),
            Timestamp::new(1_000_001, TimeUnit::Nanosecond),
        );

        let stats = input.try_file_level_pruning_stats(&file).unwrap();
        assert_eq!(
            ScalarValue::TimestampMillisecond(Some(1), None),
            stats.min_scalar
        );
        assert_eq!(
            ScalarValue::TimestampMillisecond(Some(2), None),
            stats.max_scalar
        );

        // The actual max timestamp is slightly greater than 1ms. It must be kept for `ts > 1ms`.
        let predicate = Predicate::new(vec![col("ts").gt(ts_lit(1))]);
        assert_eq!(
            vec![true],
            predicate.prune_with_stats(&stats, input.mapper.metadata().schema.arrow_schema())
        );
    }

    #[tokio::test]
    async fn test_file_level_pruning_stats_overflow_keeps_file() {
        let metadata = metadata_with_time_index_unit(TimeUnit::Nanosecond);
        let input = new_scan_input(metadata, vec![]).await.build();
        let file = file_handle_with_time_range(
            Timestamp::new(0, TimeUnit::Second),
            Timestamp::new(i64::MAX, TimeUnit::Second),
        );

        assert!(input.try_file_level_pruning_stats(&file).is_none());
    }

    #[test]
    fn test_file_level_pruning_stats_keeps_inclusive_boundary() {
        let ts_col_name = "ts";
        let predicate = Predicate::new(vec![col(ts_col_name).gt_eq(ts_lit(1000))]);
        let arrow_schema = Arc::new(ArrowSchema::new(vec![Field::new(
            ts_col_name,
            ArrowDataType::Timestamp(ArrowTimeUnit::Millisecond, None),
            false,
        )]));
        let stats = FileLevelPruningStats {
            min_scalar: ScalarValue::TimestampMillisecond(Some(0), None),
            max_scalar: ScalarValue::TimestampMillisecond(Some(1000), None),
            time_index_col_name: ts_col_name.to_string(),
            first_primary_key: None,
        };

        assert_eq!(
            vec![true],
            predicate.prune_with_stats(&stats, &arrow_schema)
        );
    }

    #[tokio::test]
    async fn test_file_level_pruning_with_dyn_filter_only_predicate() {
        let metadata = Arc::new(metadata_with_primary_key(vec![0, 1], false));
        let mapper = FlatProjectionMapper::new(&metadata, [0, 2, 3]).unwrap();
        let predicate_group = PredicateGroup::new(metadata.as_ref(), &[]).unwrap();
        predicate_group.add_dyn_filters(vec![Arc::new(DynamicFilterPhysicalExpr::new(
            vec![],
            physical_lit(false),
        ))]);
        let input = ScanInput::builder(SchedulerEnv::new().await.access_layer.clone(), mapper)
            .with_predicate(predicate_group)
            .build();
        let file = file_handle_with_time_range(
            Timestamp::new_millisecond(0),
            Timestamp::new_millisecond(1000),
        );
        let mut reader_metrics = ReaderMetrics::default();

        let builder = input
            .prune_file(&file, PreFilterMode::SkipFields, &mut reader_metrics)
            .await
            .unwrap();

        assert_eq!(1, reader_metrics.filter_metrics.files_manifest_pruned);
        let mut ranges = SmallVec::new();
        builder.build_ranges(-1, &mut ranges);
        assert!(ranges.is_empty());
    }

    #[tokio::test]
    async fn test_manifest_pruning_uses_first_primary_key_range() {
        let metadata = Arc::new(metadata_with_primary_key(vec![0, 1], false));
        let mapper = FlatProjectionMapper::new(&metadata, [0, 2, 3]).unwrap();
        let predicate_group = PredicateGroup::new(
            metadata.as_ref(),
            &[datafusion_expr::col("k0").eq(datafusion_expr::lit("b"))],
        )
        .unwrap();
        let input = ScanInput::builder(SchedulerEnv::new().await.access_layer.clone(), mapper)
            .with_predicate(predicate_group)
            .build();
        use mito_codec::row_converter::PrimaryKeyCodec as _;

        let key = |k0: &str| {
            let mut bytes = Vec::new();
            mito_codec::row_converter::DensePrimaryKeyCodec::new(&metadata)
                .encode_values(
                    &[
                        (0, datatypes::value::Value::from(k0)),
                        (1, datatypes::value::Value::from(1u32)),
                    ],
                    &mut bytes,
                )
                .unwrap();
            bytes::Bytes::from(bytes)
        };
        let file = |range: Option<(&str, &str)>| {
            FileHandle::new(
                FileMeta {
                    region_id: metadata.region_id,
                    time_range: (
                        Timestamp::new_millisecond(0),
                        Timestamp::new_millisecond(1000),
                    ),
                    primary_key_min: range.map(|(min, _)| key(min)),
                    primary_key_max: range.map(|(_, max)| key(max)),
                    ..Default::default()
                },
                Arc::new(crate::sst::file_purger::NoopFilePurger),
            )
        };

        // Files whose first-tag range excludes `k0 = 'b'` are pruned before reading their footer.
        assert!(input.can_manifest_prune_file(&file(Some(("a", "a")))));
        assert!(input.can_manifest_prune_file(&file(Some(("c", "d")))));
        assert!(!input.can_manifest_prune_file(&file(Some(("a", "c")))));
        assert!(!input.can_manifest_prune_file(&file(Some(("b", "b")))));
        // Files without a recorded range are kept.
        assert!(!input.can_manifest_prune_file(&file(None)));
        // A range hydrated from the footer when the region opens also prunes the file.
        let hydrated = file(None);
        hydrated.set_primary_key_range((key("c"), key("d")));
        assert!(input.can_manifest_prune_file(&hydrated));
    }

    #[tokio::test]
    async fn test_manifest_pruning_topk_disjoint_ssts() {
        use api::v1::Rows;
        use datafusion::datasource::memory::MemorySourceConfig;
        use datafusion::execution::context::TaskContext;
        use datafusion::physical_expr::PhysicalSortExpr;
        use datafusion::physical_plan::sorts::sort::SortExec;
        use datafusion::physical_plan::{ExecutionPlan, collect};
        use datatypes::arrow::array::{Float64Array, StringArray, TimestampMillisecondArray};
        use datatypes::arrow::compute::SortOptions;
        use datatypes::arrow::record_batch::RecordBatch;
        use store_api::region_engine::RegionEngine;
        use store_api::region_request::RegionRequest;

        use crate::config::MitoConfig;
        use crate::test_util::{
            CreateRequestBuilder, TestEnv, build_rows, flush_region, put_rows, rows_schema,
        };

        let mut env = TestEnv::new().await;
        let engine = env
            .create_engine(MitoConfig {
                min_compaction_interval: std::time::Duration::from_secs(60 * 60),
                schedule_compaction_after_edit: false,
                ..Default::default()
            })
            .await;
        let region_id = RegionId::new(123, 456);
        let request = CreateRequestBuilder::new()
            .insert_option("append_mode", "true")
            .insert_option("compaction.type", "twcs")
            .insert_option("compaction.twcs.trigger_file_num", "100")
            .build();
        let row_schema = rows_schema(&request);
        engine
            .handle_request(region_id, RegionRequest::Create(request))
            .await
            .unwrap();
        for (start, end) in [(0, 2), (10, 11), (20, 22)] {
            let mut rows = build_rows(start, end);
            if start == 0 {
                rows[0].values[1].value_data = None;
            }
            put_rows(
                &engine,
                region_id,
                Rows {
                    schema: row_schema.clone(),
                    rows,
                },
            )
            .await;
            flush_region(&engine, region_id, None).await;
        }
        let region = engine.get_region(region_id).unwrap();
        let version = region.version();
        let mut files = version.ssts.levels()[0]
            .files
            .values()
            .cloned()
            .collect::<Vec<_>>();
        files.sort_by_key(|file| file.meta_ref().time_range.0);
        assert_eq!(files.len(), 3, "three disjoint flushed SSTs");
        for (file, (min, max)) in files
            .iter()
            .zip([(0, 1_000), (10_000, 10_000), (20_000, 21_000)])
        {
            assert_eq!(
                file.time_range(),
                (
                    Timestamp::new_millisecond(min),
                    Timestamp::new_millisecond(max)
                )
            );
        }
        let access_layer = region.access_layer();
        for file in &files {
            let path = file.file_path(access_layer.table_dir(), access_layer.path_type());
            assert!(access_layer.object_store().exists(&path).await.unwrap());
        }
        let metadata = version.metadata.clone();
        let arrow_schema = metadata.schema.arrow_schema();
        let ts_expr = physical_col("ts", arrow_schema.as_ref()).unwrap();
        let value_expr = physical_col("field_0", arrow_schema.as_ref()).unwrap();
        let sort_options = SortOptions {
            descending: true,
            nulls_first: false,
        };
        // Fill the real TopK heap with (10s, 100). The oldest SST contains a
        // NULL field_0; the manifest has no statistics for that field.
        let seed = RecordBatch::try_new(
            arrow_schema.clone(),
            vec![
                Arc::new(StringArray::from(vec![Some("seed")])),
                Arc::new(Float64Array::from(vec![Some(100.0)])),
                Arc::new(TimestampMillisecondArray::from(vec![10_000])),
            ],
        )
        .unwrap();
        let source =
            MemorySourceConfig::try_new_exec(&[vec![seed]], arrow_schema.clone(), None).unwrap();
        let sort = SortExec::new(
            [
                PhysicalSortExpr {
                    expr: ts_expr,
                    options: sort_options,
                },
                PhysicalSortExpr {
                    expr: value_expr,
                    options: sort_options,
                },
            ]
            .into(),
            source,
        )
        .with_fetch(Some(1));
        let expr = sort
            .dynamic_expressions_produced()
            .into_iter()
            .next()
            .unwrap();
        let dynamic_filter = (expr as Arc<dyn std::any::Any + Send + Sync>)
            .downcast::<DynamicFilterPhysicalExpr>()
            .unwrap();
        let predicate_group = PredicateGroup::new(metadata.as_ref(), &[]).unwrap();
        predicate_group.add_dyn_filters(vec![dynamic_filter]);
        let mapper = FlatProjectionMapper::new(&metadata, [0, 1, 2]).unwrap();
        let input = ScanInput::builder(region.access_layer(), mapper)
            .with_predicate(predicate_group)
            .with_files(files.clone())
            .build();
        assert!(
            !input.can_manifest_prune_file(&files[0]),
            "uninitialized TopK keeps every SST"
        );
        collect(Arc::new(sort), Arc::new(TaskContext::default()))
            .await
            .unwrap();
        assert!(
            input.can_manifest_prune_file(&files[0]),
            "a disjoint SST must be pruned despite unknown nullable secondary statistics"
        );
        let mut metrics = ReaderMetrics::default();
        let builder = input
            .prune_file(&files[0], PreFilterMode::SkipFields, &mut metrics)
            .await
            .unwrap();
        let mut ranges = SmallVec::new();
        builder.build_ranges(-1, &mut ranges);
        assert!(ranges.is_empty());
        assert_eq!(metrics.filter_metrics.files_manifest_pruned, 1);
        assert!(
            !input.can_manifest_prune_file(&files[1]),
            "same-prefix SST must be kept for better suffixes"
        );
        assert!(
            !input.can_manifest_prune_file(&files[2]),
            "better timestamp SST must be kept"
        );
    }

    #[tokio::test]
    async fn test_manifest_pruning_observes_dynamic_filter_update() {
        let metadata = Arc::new(metadata_with_primary_key(vec![0, 1], false));
        let mapper = FlatProjectionMapper::new(&metadata, [0, 2, 3]).unwrap();
        let predicate_group = PredicateGroup::new(metadata.as_ref(), &[]).unwrap();
        let arrow_schema = metadata.schema.arrow_schema();
        let ts_expr = physical_col("ts", arrow_schema.as_ref()).unwrap();
        let dyn_filter = Arc::new(DynamicFilterPhysicalExpr::new(
            vec![ts_expr.clone()],
            physical_lit(true),
        ));
        predicate_group.add_dyn_filters(vec![dyn_filter.clone()]);
        let input = ScanInput::builder(SchedulerEnv::new().await.access_layer.clone(), mapper)
            .with_predicate(predicate_group)
            .build();
        let file = file_handle_with_time_range(
            Timestamp::new_millisecond(0),
            Timestamp::new_millisecond(1000),
        );

        assert!(!input.can_manifest_prune_file(&file));

        let updated = physical_binary(
            ts_expr,
            Operator::Gt,
            physical_lit(ScalarValue::TimestampMillisecond(Some(1000), None)),
            arrow_schema.as_ref(),
        )
        .unwrap();
        dyn_filter.update(updated).unwrap();

        assert!(input.can_manifest_prune_file(&file));
        input.predicate.clear_dyn_filters();
        assert!(!input.can_manifest_prune_file(&file));
    }

    #[tokio::test]
    async fn test_range_pre_filter_mode() {
        let metadata = Arc::new(metadata_with_primary_key(vec![0, 1], false));
        let cases = [
            (true, MergeMode::LastRow, 1, PreFilterMode::All),
            (false, MergeMode::LastNonNull, 1, PreFilterMode::SkipFields),
            (false, MergeMode::LastNonNull, 2, PreFilterMode::SkipFields),
            (false, MergeMode::LastRow, 1, PreFilterMode::All),
            (false, MergeMode::LastRow, 2, PreFilterMode::SkipFields),
            (true, MergeMode::LastRow, 2, PreFilterMode::All),
        ];

        for (append_mode, merge_mode, source_count, expected_mode) in cases {
            let input = new_scan_input(metadata.clone(), vec![])
                .await
                .with_append_mode(append_mode)
                .with_merge_mode(merge_mode)
                .build();

            assert_eq!(expected_mode, input.range_pre_filter_mode(source_count));
        }
    }

    #[tokio::test]
    async fn test_exact_sequence_selection_preserves_range_and_fallback() {
        let request = ScanRequest {
            exact_sequence_range: true,
            memtable_min_sequence: Some(1),
            memtable_max_sequence: Some(2),
            ..Default::default()
        };
        let metadata = Arc::new(metadata_with_primary_key(vec![0, 1], false));
        let mutable = crate::memtable::time_partition::TimePartitions::new(
            metadata.clone(),
            Arc::new(crate::test_util::memtable_util::EmptyMemtableBuilder::default()),
            0,
            None,
        );
        let version = Arc::new(
            crate::region::version::VersionBuilder::new(metadata, mutable)
                .options(crate::region::options::RegionOptions {
                    preserve_row_sequence: true,
                    ..Default::default()
                })
                .build(),
        );
        let (files, range) = exact_sequence_range(&request, &version).unwrap();
        assert!(files.is_empty());
        assert_eq!(Some(SequenceRange::GtLtEq { min: 1, max: 2 }), range);

        #[cfg(feature = "enterprise")]
        {
            struct Provider;
            impl crate::extension::ExtensionRangeProvider for Provider {}

            // The engine denies exactness on followers but keeps its file selection.
            // Only an actual exact range is incompatible with extension streams.
            let env = SchedulerEnv::new().await;
            let scan = || {
                let mut scan = ScanRegion::new(
                    version.clone(),
                    env.access_layer.clone(),
                    request.clone(),
                    CacheStrategy::Disabled,
                );
                scan.set_extension_range_provider(Box::new(Provider));
                scan
            };
            assert!(matches!(
                scan().scan_input().await,
                Err(crate::error::Error::SequenceRangeUnsupported { .. })
            ));
            let input = scan()
                .with_exact_selection((files, None))
                .scan_input()
                .await
                .unwrap();
            assert!(input.sequence_range.is_none());
        }

        let skip_sst_request = ScanRequest {
            skip_sst_files: true,
            ..request
        };
        let (files, range) = exact_sequence_range(&skip_sst_request, &version).unwrap();
        assert!(files.is_empty());
        assert_eq!(None, range);
    }

    #[test]
    fn test_exact_sequence_selection_checks_selected_files() {
        use std::num::NonZeroU64;

        use crate::test_util::new_noop_file_purger;

        let request = ScanRequest {
            exact_sequence_range: true,
            memtable_min_sequence: Some(5),
            memtable_max_sequence: Some(10),
            ..Default::default()
        };
        let metadata = Arc::new(metadata_with_primary_key(vec![0, 1], false));
        let mutable = crate::memtable::time_partition::TimePartitions::new(
            metadata.clone(),
            Arc::new(crate::test_util::memtable_util::EmptyMemtableBuilder::default()),
            0,
            None,
        );
        let target_region_id = metadata.region_id;

        // Files at or below the cursor are excluded. Among the remaining files,
        // marked locals are exact-capable while unmarked locals deny exactness.
        for (sequence, marked, expected_files, expected_range) in [
            (NonZeroU64::new(5), false, false, true),
            (NonZeroU64::new(5), true, false, true),
            (NonZeroU64::new(100), false, true, false),
            (None, false, true, false),
            (None, true, true, true),
        ] {
            let version = crate::region::version::VersionBuilder::new(
                metadata.clone(),
                mutable.new_with_part_duration(None, None),
            )
            .options(crate::region::options::RegionOptions {
                preserve_row_sequence: true,
                ..Default::default()
            })
            .add_files(
                new_noop_file_purger(),
                [FileMeta {
                    region_id: target_region_id,
                    sequence,
                    preserve_row_sequence: marked,
                    ..Default::default()
                }]
                .into_iter(),
            )
            .build();
            let (files, range) = exact_sequence_range(&request, &version).unwrap();
            assert_eq!(expected_files, !files.is_empty());
            assert_eq!(expected_range, range.is_some());
        }

        // Foreign files use the target-local barrier, regardless of their
        // source marker. A missing barrier fails closed.
        for (sequence, marked, expected_count, expected_error) in [
            (NonZeroU64::new(5), false, 0, false),
            (NonZeroU64::new(6), false, 1, false),
            (NonZeroU64::new(11), true, 1, false),
            (None, true, 1, true),
        ] {
            let file_id = store_api::storage::FileId::random();
            let version = crate::region::version::VersionBuilder::new(
                metadata.clone(),
                mutable.new_with_part_duration(None, None),
            )
            .options(crate::region::options::RegionOptions {
                preserve_row_sequence: true,
                ..Default::default()
            })
            .add_files(
                new_noop_file_purger(),
                [FileMeta {
                    region_id: RegionId::new(1, 2),
                    file_id,
                    sequence,
                    preserve_row_sequence: marked,
                    ..Default::default()
                }]
                .into_iter(),
            )
            .build();
            let result = exact_sequence_range(&request, &version);
            if expected_error {
                assert!(result.is_err());
            } else {
                let (files, range) = result.unwrap();
                assert_eq!(expected_count, files.len());
                assert!(range.is_some());
            }
        }

        // Foreign-domain validation still takes precedence over preserve mode
        // and a missing upper bound once the file is selected.
        let request = ScanRequest {
            memtable_max_sequence: None,
            ..request
        };
        let version = crate::region::version::VersionBuilder::new(metadata, mutable)
            .options(crate::region::options::RegionOptions {
                preserve_row_sequence: false,
                ..Default::default()
            })
            .add_files(
                new_noop_file_purger(),
                [FileMeta {
                    region_id: RegionId::new(1, 2),
                    ..Default::default()
                }]
                .into_iter(),
            )
            .build();
        assert!(exact_sequence_range(&request, &version).is_err());
    }

    #[tokio::test]
    async fn test_marked_scan_admission_rejects_unsupported_request_fields() {
        use crate::memtable::time_partition::TimePartitions;
        use crate::region::version::VersionBuilder;
        use crate::test_util::memtable_util::EmptyMemtableBuilder;

        let env = SchedulerEnv::new().await;
        let metadata = Arc::new(metadata_with_primary_key(vec![0, 1], false));
        let mutable = TimePartitions::new(
            metadata.clone(),
            Arc::new(EmptyMemtableBuilder::default()),
            0,
            None,
        );
        let version = Arc::new(
            VersionBuilder::new(metadata, mutable)
                .options(crate::region::options::RegionOptions {
                    sst_format: Some(crate::sst::FormatType::Narthex),
                    ..Default::default()
                })
                .build(),
        );
        let scan_input = |request: ScanRequest| {
            let version = version.clone();
            let access_layer = env.access_layer.clone();
            async move {
                ScanRegion::new(version, access_layer, request, CacheStrategy::Disabled)
                    .scan_input()
                    .await
            }
        };

        let cases = [
            (
                "limit",
                ScanRequest {
                    limit: Some(1),
                    ..Default::default()
                },
            ),
            (
                "memtable min sequence",
                ScanRequest {
                    memtable_min_sequence: Some(1),
                    ..Default::default()
                },
            ),
            (
                "distribution",
                ScanRequest {
                    distribution: Some(TimeSeriesDistribution::PerSeries),
                    ..Default::default()
                },
            ),
        ];

        for (case, request) in cases {
            let input = scan_input(request.clone())
                .await
                .unwrap_or_else(|err| panic!("normal scan with {case} must stay supported: {err}"));
            assert!(input.metadata_tag_scan.is_none());

            let result = scan_input(ScanRequest {
                metadata_tag_scan: Some(MetadataTagScan::Logical(1)),
                ..request
            })
            .await;
            let Err(err) = result else {
                panic!("marked scan must reject unsupported field: {case}");
            };
            assert!(
                err.to_string().contains("metadata tag scans cannot carry"),
                "{case}: {err}"
            );
        }

        let input = scan_input(ScanRequest {
            metadata_tag_scan: Some(MetadataTagScan::Logical(1)),
            ..Default::default()
        })
        .await
        .unwrap();
        assert!(input.metadata_tag_scan.is_some());

        assert!(
            matches!(
                scan_input(ScanRequest {
                    projection: Some(vec![0, 0]),
                    metadata_tag_scan: Some(MetadataTagScan::Logical(1)),
                    ..Default::default()
                })
                .await,
                Err(err)
                    if err
                        .to_string()
                        .contains("metadata tag scan projection contains duplicate columns")
            ),
            "marked scan must reject duplicate projection columns"
        );
    }

    #[tokio::test]
    async fn test_parallel_flat_source_reports_panic_instead_of_end() {
        use datatypes::arrow::array::Int64Array;

        let metadata = Arc::new(metadata_with_primary_key(vec![0, 1], false));
        let mapper = FlatProjectionMapper::new(&metadata, [0, 2, 3]).unwrap();
        let env = SchedulerEnv::new().await;
        let input = ScanInput::builder(env.access_layer.clone(), mapper).build();

        let schema = Arc::new(ArrowSchema::new(vec![Field::new(
            "v",
            ArrowDataType::Int64,
            false,
        )]));
        let batch =
            RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(vec![1]))]).unwrap();
        let complete = futures::stream::iter([Ok(batch.clone())]).boxed();
        let panicking = futures::stream::iter([Ok(batch)])
            .chain(futures::stream::once(async { panic!("source panicked") }))
            .boxed();

        let streams = input
            .create_parallel_flat_sources(vec![complete, panicking], Arc::new(Semaphore::new(2)), 1)
            .unwrap();
        let mut results = Vec::new();
        for stream in streams {
            let items: Vec<_> = stream.collect().await;
            results.push(items);
        }

        assert_eq!(1, results[0].len());
        assert!(results[0][0].is_ok());
        // A truncated source must never look like a complete one.
        assert_eq!(2, results[1].len());
        assert!(results[1][0].is_ok());
        assert!(
            matches!(results[1][1], Err(crate::error::Error::Join { .. })),
            "{:?}",
            results[1][1]
        );
    }

    #[tokio::test]
    async fn test_parallel_flat_source_stops_after_receiver_dropped() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        use datatypes::arrow::array::Int64Array;

        const SOURCE_BATCHES: usize = 10_000;

        let metadata = Arc::new(metadata_with_primary_key(vec![0, 1], false));
        let mapper = FlatProjectionMapper::new(&metadata, [0, 2, 3]).unwrap();
        let env = SchedulerEnv::new().await;
        let input = ScanInput::builder(env.access_layer.clone(), mapper).build();

        let schema = Arc::new(ArrowSchema::new(vec![Field::new(
            "v",
            ArrowDataType::Int64,
            false,
        )]));
        let batch =
            RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(vec![1]))]).unwrap();
        let pulled = Arc::new(AtomicUsize::new(0));
        let mut released = Vec::new();
        let sources = (0..2)
            .map(|_| {
                let (release_tx, release_rx) = tokio::sync::oneshot::channel::<()>();
                released.push(release_rx);
                let batch = batch.clone();
                let pulled = pulled.clone();
                futures::stream::iter(0..SOURCE_BATCHES)
                    .map(move |_| {
                        // Dropped together with the source stream.
                        let _ = &release_tx;
                        pulled.fetch_add(1, Ordering::Relaxed);
                        Ok(batch.clone())
                    })
                    .boxed()
            })
            .collect();

        let streams = input
            .create_parallel_flat_sources(sources, Arc::new(Semaphore::new(2)), 1)
            .unwrap();
        drop(streams);

        for release_rx in released {
            tokio::time::timeout(std::time::Duration::from_secs(10), release_rx)
                .await
                .unwrap()
                .unwrap_err();
        }
        // Each task may have read a few batches ahead into its channel before the
        // receiver went away, but must not drain the rest of its source.
        assert!(pulled.load(Ordering::Relaxed) < 100);
    }

    fn json2_scan_metadata() -> RegionMetadataRef {
        use api::v1::SemanticType;

        let mut builder = RegionMetadataBuilder::new(RegionId::new(1, 1));
        builder
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new(
                    "j".to_string(),
                    ConcreteDataType::json2(JsonNativeType::object()),
                    true,
                ),
                semantic_type: SemanticType::Field,
                column_id: 0,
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
        builder.primary_key(vec![]);
        Arc::new(builder.build().unwrap())
    }

    fn json_get_eq(path: &str, value: i64) -> Expr {
        use common_function::scalars::json::json_get::JsonGetWithType;
        use datafusion_expr::expr::ScalarFunction;

        datafusion_expr::binary_expr(
            Expr::ScalarFunction(ScalarFunction::new_udf(
                JsonGetWithType::udf(),
                vec![col("j"), lit(path)],
            )),
            Operator::Eq,
            lit(value),
        )
    }

    async fn json2_scan_version(
        metadata: &RegionMetadataRef,
        files: Vec<FileMeta>,
        append_mode: bool,
        preserve_row_sequence: bool,
    ) -> Arc<crate::region::version::Version> {
        use crate::memtable::time_partition::TimePartitions;
        use crate::region::options::RegionOptions;
        use crate::region::version::VersionBuilder;
        use crate::test_util::memtable_util::EmptyMemtableBuilder;
        use crate::test_util::new_noop_file_purger;

        let mutable = TimePartitions::new(
            metadata.clone(),
            Arc::new(EmptyMemtableBuilder::default()),
            0,
            None,
        );
        Arc::new(
            VersionBuilder::new(metadata.clone(), mutable)
                .options(RegionOptions {
                    append_mode,
                    preserve_row_sequence,
                    ..Default::default()
                })
                .add_files(new_noop_file_purger(), files.into_iter())
                .build(),
        )
    }

    fn json2_cached_metadata(
        metadata: &RegionMetadataRef,
        value: &str,
    ) -> Arc<crate::cache::CachedSstMeta> {
        use crate::sst::parquet::PARQUET_METADATA_KEY;
        use crate::sst::parquet::json_path_stats::PathStatsBuilder;
        use datatypes::arrow::array::{ArrayRef, StringArray, StructArray};
        use datatypes::arrow::datatypes::Fields;
        use datatypes::arrow::record_batch::RecordBatch;
        use datatypes::extension::json::{JSON2_REMAINDER_FIELD_NAME, Json2ExtensionType};
        use parquet::arrow::ArrowWriter;
        use parquet::file::metadata::KeyValue;
        use parquet::file::properties::WriterProperties;
        use parquet::variant::json_to_variant;

        let json: ArrayRef = Arc::new(StringArray::from(vec![Some(value)]));
        let remainder = json_to_variant(&json).unwrap();
        let children = Fields::from(vec![Arc::new(remainder.field(JSON2_REMAINDER_FIELD_NAME))]);
        let array: ArrayRef = Arc::new(StructArray::new(
            children.clone(),
            vec![ArrayRef::from(remainder)],
            None,
        ));
        let field = Field::new("j", ArrowDataType::Struct(children), true)
            .with_extension_type(Json2ExtensionType::default());
        let batch =
            RecordBatch::try_new(Arc::new(ArrowSchema::new(vec![field])), vec![array]).unwrap();
        let mut stats = PathStatsBuilder::new(1);
        stats.update(&batch);
        let props = WriterProperties::builder()
            .set_key_value_metadata(Some(vec![
                KeyValue::new(
                    PARQUET_METADATA_KEY.to_string(),
                    metadata.to_json().unwrap(),
                ),
                stats.finish().unwrap(),
            ]))
            .build();
        let mut writer = ArrowWriter::try_new(Vec::new(), batch.schema(), Some(props)).unwrap();
        writer.write(&batch).unwrap();
        let parquet = writer.close().unwrap();
        Arc::new(crate::cache::CachedSstMeta::try_new("json2-cache-test", parquet).unwrap())
    }

    #[tokio::test]
    async fn test_read_scan_region_json2_cache_hydration_snapshots_and_late_misses() {
        use crate::region::version::VersionBuilder;
        use crate::test_util::new_noop_file_purger;
        use std::collections::HashSet;
        use store_api::storage::FileId;

        let metadata = json2_scan_metadata();
        let make_file = |sequence| FileMeta {
            region_id: metadata.region_id,
            file_id: FileId::random(),
            level: 0,
            time_range: (
                Timestamp::new_millisecond(0),
                Timestamp::new_millisecond(100),
            ),
            sequence: std::num::NonZeroU64::new(sequence),
            json2_path_stats_trusted: true,
            ..Default::default()
        };
        let a = make_file(15);
        let b = make_file(5);
        let c = make_file(20);
        let version_a = json2_scan_version(&metadata, vec![a.clone()], true, false).await;
        let manager = Arc::new(
            CacheManager::builder()
                .sst_meta_cache_size(16 * 1024 * 1024)
                .build(),
        );
        let missing = json2_cached_metadata(&metadata, r#"{"other":1}"#);
        let matching = json2_cached_metadata(&metadata, r#"{"wanted":1}"#);
        let file_id =
            |file: &FileMeta| crate::sst::file::RegionFileId::new(file.region_id, file.file_id);
        manager
            .put_sst_meta_data(file_id(&a), missing.clone())
            .await;
        let env = SchedulerEnv::new().await;
        let scan = |version: VersionRef, sequence: Option<u64>| {
            ScanRegion::new(
                version,
                env.access_layer.clone(),
                ScanRequest {
                    filters: vec![json_get_eq("wanted", 1)],
                    sst_min_sequence: sequence,
                    ..Default::default()
                },
                CacheStrategy::EnableAll(manager.clone()),
            )
        };
        let ids = |files: &[FileHandle]| {
            files
                .iter()
                .map(FileHandle::file_id)
                .collect::<HashSet<_>>()
        };
        let selected_a = scan(version_a.clone(), None).scan_input().await.unwrap();
        assert!(selected_a.files.is_empty());
        let directory_a = version_a.ssts.json_path_directory();
        let a_handle = version_a.ssts.levels()[0]
            .files
            .get(&a.file_id)
            .unwrap()
            .clone();
        assert_eq!(
            1,
            directory_a.covered_count_for_test(metadata.column_by_name("j").unwrap())
        );
        let fresh = JsonPathDirectory::for_handles([a_handle.clone()]);
        let mut changed = a.clone();
        changed.sequence = std::num::NonZeroU64::new(99);
        let stale = a_handle.with_updated_index(changed);
        assert!(!fresh.allows_handle(&stale));
        fresh.learn(
            &stale,
            &metadata,
            missing.parquet_metadata().file_metadata().schema_descr(),
            missing.path_stats().unwrap(),
        );
        assert_eq!(
            0,
            fresh.covered_count_for_test(metadata.column_by_name("j").unwrap())
        );
        fresh.learn(
            &a_handle,
            &metadata,
            missing.parquet_metadata().file_metadata().schema_descr(),
            missing.path_stats().unwrap(),
        );
        assert_eq!(
            1,
            fresh.covered_count_for_test(metadata.column_by_name("j").unwrap())
        );

        let version_ab = Arc::new(
            VersionBuilder::from_version(version_a.clone())
                .add_files(new_noop_file_purger(), [b.clone()].into_iter())
                .build(),
        );
        let directory_ab = version_ab.ssts.json_path_directory();
        assert!(!Arc::ptr_eq(&directory_a, &directory_ab));
        assert_eq!(
            0,
            directory_ab.covered_count_for_test(metadata.column_by_name("j").unwrap())
        );
        let first = scan(version_ab.clone(), None).scan_input().await.unwrap();
        assert_eq!(HashSet::from([file_id(&b)]), ids(&first.files));
        assert_eq!(
            1,
            directory_ab.covered_count_for_test(metadata.column_by_name("j").unwrap())
        );
        manager
            .put_sst_meta_data(file_id(&b), matching.clone())
            .await;
        let second = scan(version_ab.clone(), None).scan_input().await.unwrap();
        assert_eq!(HashSet::from([file_id(&b)]), ids(&second.files));
        assert_eq!(
            2,
            directory_ab.covered_count_for_test(metadata.column_by_name("j").unwrap())
        );
        assert!(
            scan(version_ab.clone(), Some(10))
                .scan_input()
                .await
                .unwrap()
                .files
                .is_empty()
        );

        manager.remove_parquet_meta_data(file_id(&a)).await;
        manager
            .put_sst_meta_data(file_id(&a), matching.clone())
            .await;
        assert_eq!(
            HashSet::from([file_id(&b)]),
            ids(&scan(version_ab.clone(), None)
                .scan_input()
                .await
                .unwrap()
                .files),
        );
        manager.remove_parquet_meta_data(file_id(&a)).await;
        manager
            .put_sst_meta_data(file_id(&a), missing.clone())
            .await;

        let version_bc = Arc::new(
            VersionBuilder::from_version(version_ab.clone())
                .remove_files([a.clone()].into_iter())
                .add_files(new_noop_file_purger(), [c.clone()].into_iter())
                .build(),
        );
        let directory_bc = version_bc.ssts.json_path_directory();
        assert!(!Arc::ptr_eq(&directory_ab, &directory_bc));
        assert_eq!(
            0,
            directory_bc.covered_count_for_test(metadata.column_by_name("j").unwrap())
        );
        directory_bc.learn(
            &a_handle,
            &metadata,
            missing.parquet_metadata().file_metadata().schema_descr(),
            missing.path_stats().unwrap(),
        );
        let first = scan(version_bc.clone(), None).scan_input().await.unwrap();
        assert_eq!(HashSet::from([file_id(&b), file_id(&c)]), ids(&first.files));
        assert_eq!(
            1,
            directory_bc.covered_count_for_test(metadata.column_by_name("j").unwrap())
        );
        manager
            .put_sst_meta_data(file_id(&c), missing.clone())
            .await;
        let second = scan(version_bc.clone(), None).scan_input().await.unwrap();
        assert_eq!(HashSet::from([file_id(&b)]), ids(&second.files));
        assert_eq!(
            2,
            directory_bc.covered_count_for_test(metadata.column_by_name("j").unwrap())
        );
        assert_eq!(
            HashSet::from([file_id(&b)]),
            ids(&scan(version_ab.clone(), None)
                .scan_input()
                .await
                .unwrap()
                .files)
        );

        let mut untrusted_b = b.clone();
        untrusted_b.json2_path_stats_trusted = false;
        let version_untrusted = Arc::new(
            VersionBuilder::from_version(version_ab.clone())
                .add_files(new_noop_file_purger(), [untrusted_b].into_iter())
                .build(),
        );
        let untrusted_dir = version_untrusted.ssts.json_path_directory();
        let trusted_handle = version_ab.ssts.levels()[0].files.get(&b.file_id).unwrap();
        assert!(!untrusted_dir.allows_handle(trusted_handle));
        untrusted_dir.learn(
            trusted_handle,
            &metadata,
            missing.parquet_metadata().file_metadata().schema_descr(),
            missing.path_stats().unwrap(),
        );
        let input = ScanRegion::new(
            version_untrusted.clone(),
            env.access_layer.clone(),
            ScanRequest {
                filters: vec![json_get_eq("absent", 1)],
                ..Default::default()
            },
            CacheStrategy::EnableAll(manager.clone()),
        )
        .scan_input()
        .await
        .unwrap();
        assert_eq!(HashSet::from([file_id(&b)]), ids(&input.files));
        assert_eq!(
            1,
            untrusted_dir.covered_count_for_test(metadata.column_by_name("j").unwrap())
        );
        assert_eq!(
            HashSet::from([file_id(&b)]),
            ids(&scan(version_ab, None).scan_input().await.unwrap().files)
        );
        assert!(
            scan(version_a, None)
                .scan_input()
                .await
                .unwrap()
                .files
                .is_empty()
        );
    }

    #[tokio::test]
    async fn test_read_scan_region_json2_directory_cold_hot_file_selection() {
        use store_api::storage::FileId;

        let metadata = json2_scan_metadata();
        let file_metas = (0..1000)
            .map(|_| FileMeta {
                region_id: metadata.region_id,
                file_id: FileId::random(),
                level: 0,
                json2_path_stats_trusted: true,
                ..Default::default()
            })
            .collect::<Vec<_>>();
        let version = json2_scan_version(&metadata, file_metas, true, false).await;
        let env = SchedulerEnv::new().await;
        let scan = |path: &'static str| {
            let version = version.clone();
            let access_layer = env.access_layer.clone();
            async move {
                ScanRegion::new(
                    version,
                    access_layer,
                    ScanRequest {
                        filters: vec![json_get_eq(path, 1)],
                        ..Default::default()
                    },
                    CacheStrategy::Disabled,
                )
                .scan_input()
                .await
                .unwrap()
            }
        };

        // Cold directory: every file is unknown and stays selected.
        let cold = scan("rare.x").await;
        assert_eq!(1000, cold.files.len());
        assert!(cold.json_path_directory.is_some());

        let directory = version.ssts.json_path_directory();
        let column = metadata.column_by_name("j").unwrap();
        for ordinal in 0..1000u32 {
            directory.seed_covered_for_test(ordinal, column);
        }
        let rare_slot = directory.file_slot(997).unwrap();
        directory.seed_present_for_test(997, column, &["rare", "x"]);
        for ordinal in 0..4u32 {
            directory.seed_present_for_test(ordinal, column, &["common", "x"]);
        }

        let hot = scan("rare.x").await;
        assert_eq!(1, hot.files.len());
        assert_eq!(rare_slot.region_file_id, hot.files[0].file_id());
        assert!(hot.json_path_directory.is_some());

        let missing = scan("missing.x").await;
        assert!(missing.files.is_empty());
        assert!(missing.json_path_directory.is_some());

        let common = scan("common.x").await;
        assert_eq!(4, common.files.len());
    }

    #[tokio::test]
    async fn test_read_scan_region_json2_directory_keeps_time_and_sequence_filters() {
        use crate::sst::file::RegionFileId;
        use store_api::storage::FileId;

        let metadata = json2_scan_metadata();
        let make_file = |start: i64, end: i64, sequence: Option<u64>| FileMeta {
            region_id: metadata.region_id,
            file_id: FileId::random(),
            level: 0,
            time_range: (
                Timestamp::new_millisecond(start),
                Timestamp::new_millisecond(end),
            ),
            sequence: sequence.and_then(std::num::NonZeroU64::new),
            json2_path_stats_trusted: true,
            ..Default::default()
        };
        let file_a = make_file(0, 100, Some(5));
        let file_b = make_file(200, 300, Some(20));
        let file_c = make_file(400, 500, None);
        let version = json2_scan_version(
            &metadata,
            vec![file_a.clone(), file_b.clone(), file_c.clone()],
            true,
            false,
        )
        .await;
        let directory = version.ssts.json_path_directory();
        let column = metadata.column_by_name("j").unwrap();
        let expected_ids = [&file_a, &file_b, &file_c]
            .iter()
            .map(|file| RegionFileId::new(metadata.region_id, file.file_id))
            .collect::<Vec<_>>();
        for ordinal in 0..3u32 {
            directory.seed_covered_for_test(ordinal, column);
            directory.seed_present_for_test(ordinal, column, &["p", "x"]);
        }
        let sorted = |mut ids: Vec<RegionFileId>| {
            ids.sort_by_key(|id| id.to_string());
            ids
        };
        let filtered_ids = |files: &[FileHandle]| {
            sorted(files.iter().map(FileHandle::file_id).collect::<Vec<_>>())
        };
        let env = SchedulerEnv::new().await;
        let scan = |filters: Vec<Expr>| {
            let version = version.clone();
            let access_layer = env.access_layer.clone();
            async move {
                ScanRegion::new(
                    version,
                    access_layer,
                    ScanRequest {
                        filters,
                        ..Default::default()
                    },
                    CacheStrategy::Disabled,
                )
                .scan_input()
                .await
                .unwrap()
            }
        };

        let by_time = scan(vec![json_get_eq("p.x", 1), col("ts").gt_eq(ts_lit(150))]).await;
        assert_eq!(
            sorted(expected_ids[1..].to_vec()),
            filtered_ids(&by_time.files)
        );

        let by_sequence = ScanRegion::new(
            version.clone(),
            env.access_layer.clone(),
            ScanRequest {
                filters: vec![json_get_eq("p.x", 1), col("ts").gt_eq(ts_lit(150))],
                sst_min_sequence: Some(10),
                ..Default::default()
            },
            CacheStrategy::Disabled,
        )
        .scan_input()
        .await
        .unwrap();
        assert_eq!(
            sorted(expected_ids[1..].to_vec()),
            filtered_ids(&by_sequence.files)
        );

        let mut request = ScanRequest {
            filters: vec![json_get_eq("p.x", 1)],
            sst_min_sequence: Some(20),
            ..Default::default()
        };
        let by_sst_sequence = ScanRegion::new(
            version.clone(),
            env.access_layer.clone(),
            request.clone(),
            CacheStrategy::Disabled,
        )
        .scan_input()
        .await
        .unwrap();
        assert_eq!(
            sorted(expected_ids[2..].to_vec()),
            filtered_ids(&by_sst_sequence.files)
        );

        request.skip_sst_files = true;
        let skipped = ScanRegion::new(
            version.clone(),
            env.access_layer.clone(),
            request,
            CacheStrategy::Disabled,
        )
        .scan_input()
        .await
        .unwrap();
        assert!(skipped.files.is_empty());
        assert!(skipped.json_path_directory.is_none());
    }

    #[tokio::test]
    async fn test_read_scan_region_json2_directory_matches_ordinary_file_selection() {
        use crate::sst::file::RegionFileId;
        use store_api::storage::FileId;

        let metadata = json2_scan_metadata();
        let files = [
            (0, 100, Some(9), true),
            (100, 200, Some(10), true),
            (200, 300, Some(11), true),
            (100, 200, None, true),
            (100, 200, Some(11), false),
        ]
        .into_iter()
        .enumerate()
        .map(|(index, (start, end, sequence, candidate))| {
            (
                FileMeta {
                    region_id: metadata.region_id,
                    file_id: FileId::random(),
                    level: (index % 2) as _,
                    time_range: (
                        Timestamp::new_millisecond(start),
                        Timestamp::new_millisecond(end),
                    ),
                    sequence: sequence.and_then(NonZeroU64::new),
                    json2_path_stats_trusted: true,
                    ..Default::default()
                },
                candidate,
            )
        })
        .collect::<Vec<_>>();
        let version = json2_scan_version(
            &metadata,
            files.iter().map(|(file, _)| file.clone()).collect(),
            true,
            false,
        )
        .await;
        let directory = version.ssts.json_path_directory();
        let column = metadata.column_by_name("j").unwrap();
        for ordinal in 0..files.len() as u32 {
            let slot = directory.file_slot(ordinal).unwrap();
            let (_, candidate) = files
                .iter()
                .find(|(file, _)| {
                    RegionFileId::new(file.region_id, file.file_id) == slot.region_file_id
                })
                .unwrap();
            directory.seed_covered_for_test(ordinal, column);
            if *candidate {
                directory.seed_present_for_test(ordinal, column, &["p", "x"]);
            }
        }
        let ids = |indexes: &[usize]| {
            indexes
                .iter()
                .map(|&index| RegionFileId::new(metadata.region_id, files[index].0.file_id))
                .collect::<HashSet<_>>()
        };
        let file_ids = |handles: &[FileHandle]| {
            handles
                .iter()
                .map(FileHandle::file_id)
                .collect::<HashSet<_>>()
        };
        let candidates = ids(&[0, 1, 2, 3]);
        let env = SchedulerEnv::new().await;
        for (time_filters, min_sequence, ordinary_ids, expected) in [
            (vec![], None, vec![0, 1, 2, 3, 4], vec![0, 1, 2, 3]),
            (vec![], Some(0), vec![0, 1, 2, 3, 4], vec![0, 1, 2, 3]),
            (vec![], Some(10), vec![2, 3, 4], vec![2, 3]),
            (
                vec![col("ts").gt_eq(ts_lit(100))],
                None,
                vec![0, 1, 2, 3, 4],
                vec![0, 1, 2, 3],
            ),
            (
                vec![col("ts").gt(ts_lit(100))],
                None,
                vec![1, 2, 3, 4],
                vec![1, 2, 3],
            ),
            (vec![col("ts").lt(ts_lit(100))], None, vec![0], vec![0]),
            (
                vec![col("ts").eq(ts_lit(100))],
                None,
                vec![0, 1, 3, 4],
                vec![0, 1, 3],
            ),
            (
                vec![col("ts").gt_eq(ts_lit(100)), col("ts").lt(ts_lit(201))],
                Some(10),
                vec![2, 3, 4],
                vec![2, 3],
            ),
            (vec![col("ts").gt_eq(ts_lit(301))], Some(10), vec![], vec![]),
            (vec![], Some(u64::MAX), vec![3], vec![3]),
        ] {
            let request = ScanRequest {
                filters: std::iter::once(json_get_eq("p.x", 1))
                    .chain(time_filters)
                    .collect(),
                sst_min_sequence: min_sequence,
                ..Default::default()
            };
            let (ordinary, sequence_range) = exact_sequence_range(&request, &version).unwrap();
            assert!(sequence_range.is_none());
            let ordinary = file_ids(&ordinary);
            assert_eq!(ids(&ordinary_ids), ordinary, "request: {request:?}");
            let expected = ids(&expected);
            assert_eq!(
                expected,
                ordinary.intersection(&candidates).copied().collect(),
                "request: {request:?}"
            );
            let input = ScanRegion::new(
                version.clone(),
                env.access_layer.clone(),
                request.clone(),
                CacheStrategy::Disabled,
            )
            .scan_input()
            .await
            .unwrap();
            assert!(input.json_path_directory.is_some(), "request: {request:?}");
            assert_eq!(expected, file_ids(&input.files), "request: {request:?}");
        }
    }

    #[tokio::test]
    async fn test_read_scan_region_json2_directory_safety_fallbacks() {
        use store_api::storage::FileId;

        let metadata = json2_scan_metadata();
        let file_metas = (0..3)
            .map(|_| FileMeta {
                region_id: metadata.region_id,
                file_id: FileId::random(),
                level: 0,
                json2_path_stats_trusted: true,
                ..Default::default()
            })
            .collect::<Vec<_>>();
        let version = json2_scan_version(&metadata, file_metas, true, true).await;
        let directory = version.ssts.json_path_directory();
        let column = metadata.column_by_name("j").unwrap();
        for ordinal in 0..3u32 {
            directory.seed_covered_for_test(ordinal, column);
        }
        directory.seed_present_for_test(1, column, &["p", "x"]);
        let env = SchedulerEnv::new().await;
        let scan = |version: Arc<crate::region::version::Version>, request: ScanRequest| {
            let access_layer = env.access_layer.clone();
            async move {
                ScanRegion::new(version, access_layer, request, CacheStrategy::Disabled)
                    .scan_input()
                    .await
                    .unwrap()
            }
        };

        let exact = scan(
            version.clone(),
            ScanRequest {
                filters: vec![json_get_eq("p.x", 1)],
                exact_sequence_range: true,
                memtable_min_sequence: Some(5),
                memtable_max_sequence: Some(10),
                ..Default::default()
            },
        )
        .await;
        assert_eq!(3, exact.files.len());
        assert!(exact.json_path_directory.is_none());

        let non_append_meta = metadata.clone();
        let non_append = json2_scan_version(
            &non_append_meta,
            (0..3)
                .map(|_| FileMeta {
                    region_id: non_append_meta.region_id,
                    file_id: FileId::random(),
                    level: 0,
                    ..Default::default()
                })
                .collect(),
            false,
            false,
        )
        .await;
        let all_files = scan(
            non_append.clone(),
            ScanRequest {
                filters: vec![json_get_eq("p.x", 1)],
                ..Default::default()
            },
        )
        .await;
        assert_eq!(3, all_files.files.len());
        assert!(all_files.json_path_directory.is_none());
    }
}
