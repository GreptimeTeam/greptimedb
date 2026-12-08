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

mod aggr;
pub(crate) use aggr::StatisticsSplitPlan;
#[cfg(any(test, feature = "test", feature = "testing"))]
pub use aggr::overlap as metadata_aggr_overlap;

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::fmt;
use std::num::NonZeroU64;
use std::ops::{BitAnd, BitOrAssign};
use std::sync::{Arc, Mutex, OnceLock};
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
use datafusion::physical_plan::PhysicalExpr;
use datafusion::physical_plan::expressions::DynamicFilterPhysicalExpr;
use datafusion_common::pruning::PruningStatistics;
use datafusion_common::{Column, ScalarValue, ToDFSchema};
use datafusion_expr::Expr;
use datafusion_expr::simplify::SimplifyContext;
use datafusion_expr::utils::expr_to_columns;
use datatypes::arrow::array::{Array as _, ArrayRef, BooleanArray, UInt64Array};
use datatypes::arrow::buffer::BooleanBuffer;
use datatypes::extension::json::is_json2_extension_type;
use datatypes::prelude::ConcreteDataType;
use datatypes::types::json_type::JsonNativeType;
use datatypes::value::{Value, timestamp_to_scalar_value};
use futures::{FutureExt, StreamExt};
use mito_codec::row_converter::{SortField, build_primary_key_codec_with_fields};
use partition::expr::{Operand, PartitionExpr, RestrictedOp};
use serde_json::{Value as JsonValue, json};
use smallvec::SmallVec;
use snafu::{OptionExt, ResultExt, ensure};
use store_api::metadata::{ColumnMetadata, RegionMetadata, RegionMetadataRef};
use store_api::region_engine::{
    PartitionRange, RegionScanner, RegionScannerRef, ScannerProperties, TimeRangeFingerprint,
};
use store_api::storage::{
    ColumnId, CreatorCursorShards, CursorShard, RegionId, ScanRequest, SequenceNumber,
    SequenceRange, TimeSeriesDistribution, TimeSeriesRowSelector,
};
use table::predicate::{
    Predicate, build_time_range_predicate, extract_time_range_without_bucketing,
};
use tokio::sync::{Semaphore, mpsc};
use tokio::task::JoinHandle;

use crate::access_layer::AccessLayerRef;
use crate::cache::CacheStrategy;
use crate::config::DEFAULT_MAX_CONCURRENT_SCAN_FILES;
use crate::error::{
    ComputeArrowSnafu, EvalPartitionFilterSnafu, InvalidPartitionExprSnafu, InvalidRequestSnafu,
    JoinSnafu, PieceLayoutMismatchSnafu, RegionSequenceDomainBrokenSnafu, Result,
    SequenceRangeUnsupportedSnafu, UnexpectedSnafu,
};
#[cfg(feature = "enterprise")]
use crate::extension::{BoxedExtensionRange, BoxedExtensionRangeProvider};
use crate::memtable::{MemtableRange, RangesOptions};
use crate::metrics::READ_SST_COUNT;
use crate::read::compat::{self, FlatCompatBatch};
use crate::read::flat_projection::FlatProjectionMapper;
use crate::read::piece_cursor::PieceCursorBound;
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
use crate::sst::parquet::flat_format::sequence_column_index;
use crate::sst::parquet::reader::ReaderMetrics;
use crate::sst::primary_key::PrimaryKeyRangeMapper;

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
    /// Pinned index snapshot and its storage for candidate discovery.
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
    /// Whether to ignore range indexes during scans.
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

    pub(crate) fn set_filter_deleted(&mut self, filter_deleted: bool) {
        self.filter_deleted = filter_deleted;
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
        let input = self.scan_input().await?;
        Ok(SeqScan::new(input))
    }

    /// Unordered scan.
    #[tracing::instrument(skip_all, fields(region_id = %self.region_id()))]
    pub(crate) async fn unordered_scan(self) -> Result<UnorderedScan> {
        let input = self.scan_input().await?;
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

    /// Returns true if the region can use series scan for current request.
    fn use_series_scan(&self) -> bool {
        self.request.distribution == Some(TimeSeriesDistribution::PerSeries)
            || self.version.options.sst_format == Some(crate::sst::FormatType::Narthex)
    }

    /// The cursor shards this exact read filters with: validated against the request's own exact
    /// range, and capped by this region's snapshot `H`.
    ///
    /// Four checks happen here, before any file is pruned or any row is read:
    ///
    /// 1. a shard whose upper bound sits below its own cursor is an invalid request, not an empty
    ///    range: it would silently deliver nothing for a piece that claims to owe rows;
    /// 2. a physical-sequence read needs the exact `(C, H]` it is a row-level form of, so a scan
    ///    that could not prove one fails closed instead of reading through the non-exact path;
    /// 3. the request floor `C` is the region-level lower bound used to prune files, and it is a
    ///    *conservative* one only while it does not exceed a shard's own floor: a shard consumed
    ///    less than `C` still owes the rows in between, and pruning them away would truncate the
    ///    delta. Such a request is refused rather than narrowed;
    /// 4. a shard states its value domain by an identity this build must be able to read back, so
    ///    a malformed one fails the request itself instead of the pruning of a file later on.
    ///
    /// The own region's shards are then capped at `H`: a row this region numbered above the
    /// read's own snapshot does not exist yet in this read, so no piece owes it. A creator's
    /// shards are left alone, because the holder's `H` states nothing about another region's
    /// numbers.
    fn exact_creator_cursor_shards(
        &self,
        sequence_range: Option<SequenceRange>,
    ) -> Result<Option<CreatorCursorShards>> {
        let Some(shards) = self.request.creator_cursor_shards.clone() else {
            if self.request.read_row_sequence {
                return SequenceRangeUnsupportedSnafu {
                    region_id: self.region_id(),
                    min_seq: self.request.memtable_min_sequence.unwrap_or_default(),
                    max_seq: self.request.memtable_max_sequence.unwrap_or_default(),
                    reason: "a physical-sequence read states no cursor shard, so it cannot tell \
                             which rows it already consumed"
                        .to_string(),
                }
                .fail();
            }
            return Ok(None);
        };
        if !self.request.read_row_sequence {
            return Ok(Some(shards));
        }
        if shards
            .values()
            .all(|region_shards| region_shards.is_empty())
        {
            return SequenceRangeUnsupportedSnafu {
                region_id: self.region_id(),
                min_seq: self.request.memtable_min_sequence.unwrap_or_default(),
                max_seq: self.request.memtable_max_sequence.unwrap_or_default(),
                reason: "a physical-sequence read states no cursor shard, so it cannot tell \
                         which rows it already consumed"
                    .to_string(),
            }
            .fail();
        }
        let Some(SequenceRange::GtLtEq {
            min: floor,
            max: own_upper,
        }) = sequence_range
        else {
            return SequenceRangeUnsupportedSnafu {
                region_id: self.region_id(),
                min_seq: self.request.memtable_min_sequence.unwrap_or_default(),
                max_seq: self.request.memtable_max_sequence.unwrap_or_default(),
                reason: "a physical-sequence read requires the exact `(min, max]` range it is a \
                         row-level form of, and this scan could not prove one"
                    .to_string(),
            }
            .fail();
        };

        let own_region = self.region_id().as_u64();
        let mut normalized = BTreeMap::new();
        for (region, region_shards) in shards.iter() {
            let mut capped = Vec::with_capacity(region_shards.len());
            for shard in region_shards {
                if shard.until.is_some_and(|until| until < shard.seq) {
                    return InvalidRequestSnafu {
                        region_id: self.region_id(),
                        reason: format!(
                            "cursor shard of region {region} states an upper bound {} below its \
                             own cursor {}, which owes no row at all",
                            shard.until.unwrap_or_default(),
                            shard.seq
                        ),
                    }
                    .fail();
                }
                let mut shard = shard.clone();
                if *region == own_region {
                    if shard.seq < floor {
                        return SequenceRangeUnsupportedSnafu {
                            region_id: self.region_id(),
                            min_seq: floor,
                            max_seq: own_upper,
                            reason: format!(
                                "the request floor {floor} exceeds the floor {} of a cursor shard \
                                 of this region, so the shard still owes rows the file-level \
                                 bound would prune",
                                shard.seq
                            ),
                        }
                        .fail();
                    }
                    shard.until = Some(shard.until.map_or(own_upper, |until| until.min(own_upper)));
                }
                // A bound that names no expression selects the whole domain, so only an identity
                // this build cannot decode is refused. It is request state, not a file: the prune
                // worker that would otherwise meet it reports it as a file that failed to prune.
                if let Some(identity) = shard.partition_expr.as_deref() {
                    let _ = PartitionExpr::from_json_str(identity).with_context(|_| {
                        InvalidPartitionExprSnafu {
                            expr: identity.to_string(),
                        }
                    })?;
                }
                capped.push(shard);
            }
            normalized.insert(*region, capped);
        }

        Ok(Some(Arc::new(normalized)))
    }

    /// The value domains this region **actually** holds, keyed by the region that created the
    /// data, read from the metadata this scan itself reads with — never from the request, and
    /// never only from the flushed files.
    ///
    /// * This region's own rows are written and routed under the value domain its metadata states
    ///   right now ([`RegionMetadata::partition_expr`]), so that is the domain they are read in: a
    ///   region that has been routed to another domain holds its own rows in that one, whether
    ///   they are still in a memtable or already flushed. Inferring the domain from the flushed
    ///   files alone would state the one the previous routing used, and a file written under a
    ///   wider domain than this region now routes in contributes no row outside the routing
    ///   domain anyway, because the region filter drops them.
    /// * An adopted file's rows are read under the domain its creator wrote it in, narrowed by
    ///   the domain this holder routes in ([`narrow_piece_domain`]). Neither the holder's whole
    ///   domain nor the creator's original one stands in for that: the first would claim rows of
    ///   other domains, the second rows this holder never delivers.
    ///
    /// This region states its own domain whether or not it holds a row of it yet: a holder that is
    /// still empty writes into that domain, and a piece read of it has to state which piece of it
    /// the caller has already consumed. Only the creators of adopted files come and go with the
    /// files themselves.
    ///
    /// `None` states the whole value domain, which is what an unpartitioned region or a
    /// whole-domain file states.
    fn held_piece_layout(&self) -> BTreeMap<u64, Vec<PieceDomain>> {
        let own = self.region_id().as_u64();
        let own_domain = self.region_piece_domain();
        let mut held: BTreeMap<u64, Vec<PieceDomain>> = BTreeMap::new();
        held.entry(own).or_default().push(own_domain.clone());
        for file in self
            .version
            .ssts
            .levels()
            .iter()
            .flat_map(|level| level.files.values())
        {
            let meta = file.meta_ref();
            // This region's own files are read under its routing domain, which is already stated.
            if meta.region_id.as_u64() == own {
                continue;
            }
            let domain = narrow_piece_domain(meta.partition_expr.as_deref(), own_domain.as_ref());
            // A file whose rows all fall outside the domain this holder routes in delivers no
            // row: it is no part of the layout of what is read here.
            if piece_domain_is_empty(&domain) {
                continue;
            }
            held.entry(meta.region_id.as_u64())
                .or_default()
                .push(domain);
        }
        held
    }

    /// The value domain this region routes and writes its own rows in, as its metadata states it.
    fn region_piece_domain(&self) -> PieceDomain {
        // A metadata expression this build cannot read back is not a domain to compare with: the
        // read fails when the layout is stated rather than reading under a domain nobody proved.
        crate::region::parse_partition_expr(self.version.metadata.partition_expr.as_deref())
            .ok()
            .flatten()
    }

    /// The layout this region holds, shaped as the caller's own dispatch is: one entry per
    /// creator, one shard per domain it holds of that creator.
    ///
    /// The shards state no sequence: the report proves which domains a creator's data lives in,
    /// not how far a read of it has come, so every entry states 0. A domain a creator holds no
    /// row in any more is no part of the layout: this states where the data is, not what a
    /// previous shape left behind.
    fn discovered_piece_layout(&self) -> CreatorCursorShards {
        Arc::new(
            self.held_piece_layout()
                .into_iter()
                .map(|(creator, domains)| {
                    let shards = piece_domain_identities(&reduced_piece_domains(&domains))
                        .into_iter()
                        .map(|domain| CursorShard::new(domain, 0))
                        .collect();
                    (creator, shards)
                })
                .collect(),
        )
    }

    /// Compares the layout the request states with the data this region actually holds, per
    /// creator, before a file is selected or a row is read.
    ///
    /// A request of a piece read states, per creator, the pieces it expects to read; a piece is a
    /// value domain the creator's data was written under. This region holds, per creator, the
    /// domains it actually reads rows in — its own routing domain and every adopted file's domain
    /// narrowed by it ([`Self::held_piece_layout`]) — which a repartition changes under the
    /// caller: a split hands a target files of the source's domain, a merge gathers several
    /// creators under one holder, and a re-routed region keeps writing rows the dispatch does not
    /// describe yet. The stated layout then describes a previous shape, and reading on would
    /// deliver rows no piece of it accounts for — or deliver a domain's rows twice, once per
    /// holder that inherited it.
    ///
    /// So the two must state the **same value domains**, in both directions, creator by creator:
    /// a creator this region holds rows of must be stated, a stated creator must be one this
    /// region holds rows of, and the domains on both sides must be the same set. The comparison
    /// is over the values the domains admit, not over the number of entries: one domain stated as
    /// two adjacent pieces is the same domain, and the pieces then keep their own cursors.
    ///
    /// A layout that does not describe the data held fails the round instead of reading it, and
    /// the refusal names the layout this region holds, which is what the caller corrects the next
    /// round with. That includes a creator whose pieces are all read out: it is still a piece the
    /// caller states, and its absence from the data held is as much a disagreement as any other.
    fn validate_piece_layout(&self) -> Result<()> {
        if !self.request.read_row_sequence {
            return Ok(());
        }
        let Some(stated) = self.request.creator_cursor_shards.as_ref() else {
            // No dispatch at all: `exact_creator_cursor_shards` refuses it, and there is no
            // stated layout to disagree with.
            return Ok(());
        };
        let held = self.held_piece_layout();
        let mut creators: BTreeSet<u64> = held.keys().copied().collect();
        creators.extend(stated.keys().copied());

        for creator in creators {
            let actual = held.get(&creator).map(Vec::as_slice).unwrap_or_default();
            let Some(shards) = stated.get(&creator) else {
                return self.refuse_layout(format!(
                    "it reads rows of region {creator}, but the request states no piece of \
                         that region: a piece read that omits a creator it holds cannot tell \
                         which rows of it the caller already consumed"
                ));
            };
            if shards.is_empty() {
                return self.refuse_layout(format!(
                    "it reads rows of region {creator}, but the request states no piece of it \
                     (an empty creator group): a piece read that names no piece of a region it \
                     holds cannot tell which rows of it the caller already consumed"
                ));
            }
            if actual.is_empty() {
                return self.refuse_layout(format!(
                    "the request states a piece of region {creator}, which this region reads no \
                     row of: a piece of a creator whose data is not here has nothing to read"
                ));
            }
            let stated_domains = piece_domain_set(shards)?;
            if piece_domain_sets_equal(&stated_domains, actual) {
                continue;
            }
            return self.refuse_layout(format!(
                "the request states {} for region {creator}, but this region reads {}: the two \
                 must be the same value domains before a row is read",
                describe_piece_domains(&stated_domains),
                describe_piece_domains(actual)
            ));
        }
        Ok(())
    }

    /// Fails the round with the layout this region holds.
    fn refuse_layout(&self, reason: String) -> Result<()> {
        PieceLayoutMismatchSnafu {
            region_id: self.region_id(),
            reason,
            discovered: self.discovered_piece_layout(),
        }
        .fail()
    }

    /// Creates a scan input.
    #[tracing::instrument(skip_all, fields(region_id = %self.region_id()))]
    async fn scan_input(mut self) -> Result<ScanInput> {
        if self.request.read_row_sequence && self.use_series_scan() {
            // The series reader builds its own streams from the series it collects and never
            // applies a per-piece cursor, so it cannot serve a physical-sequence read.
            return SequenceRangeUnsupportedSnafu {
                region_id: self.region_id(),
                min_seq: self.request.memtable_min_sequence.unwrap_or_default(),
                max_seq: self.request.memtable_max_sequence.unwrap_or_default(),
                reason: "a physical-sequence read is unsupported on a per-series or narthex scan"
                    .to_string(),
            }
            .fail();
        }
        self.validate_piece_layout()?;
        // Only SeqScan consumes a split. Other scanners can still use a
        // full count when every source is covered.
        let allow_partial = !self.use_unordered_scan() && !self.use_series_scan();
        let metadata = &self.version.metadata;
        let sst_min_sequence = self.request.sst_min_sequence.and_then(NonZeroU64::new);
        let time_range = self.build_time_range_predicate();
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

        let (files, sequence_range) =
            if let Some((files, sequence_range)) = self.exact_selection.take() {
                (files, sequence_range)
            } else {
                exact_sequence_range(&self.request, &self.version)?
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
        let creator_cursor_shards = self.exact_creator_cursor_shards(sequence_range)?;
        let memtables = self.version.memtables.list_memtables_with_time_ranges();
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
            let ranges_in_memtable = m.ranges(
                Some(&read_col_ids),
                RangesOptions::default()
                    .with_predicate(predicate.clone())
                    .with_sequence(SequenceRange::new(
                        self.request.memtable_min_sequence,
                        self.request.memtable_max_sequence,
                    ))
                    .with_pre_filter_mode(filter_mode),
            )?;
            // A range bounds its rows by its captured content when it has one,
            // otherwise by its partition: memtables may keep accepting writes
            // after the range is built, but only inside their partition.
            let partition_range = partition_range.to_inclusive();
            mem_range_builders.extend(ranges_in_memtable.ranges.into_values().map(|v| {
                let stats = v.stats().clone();
                let container = v.captured_time_range().or(partition_range);
                let builder = MemRangeBuilder::new(v, stats);
                match container {
                    Some(time_range) => builder.with_container_time_range(time_range),
                    None => builder,
                }
            }));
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

        let input = ScanInput::builder(self.access_layer, mapper)
            .with_time_range(Some(time_range))
            .with_predicate(predicate)
            .with_memtables(mem_range_builders)
            .with_files(files)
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
            .with_read_row_sequence(self.request.read_row_sequence)
            .with_creator_slice_cursors(creator_cursor_shards)
            .with_query_stat_counters(self.query_stat_counters);
        #[cfg(feature = "enterprise")]
        let input = if !self.request.skip_sst_files
            && let Some(provider) = self.extension_range_provider
        {
            if sequence_range.is_some() || self.request.read_row_sequence {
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
            let ranges = provider
                .find_extension_ranges(self.version.flushed_sequence, time_range, &self.request)
                .await?;
            debug!("Find extension ranges: {ranges:?}");
            input.with_extension_ranges(ranges)
        } else {
            input
        };
        let mut input = input.build();
        input.row_preserving_request = request_preserves_rows(&self.request);
        if self.experimental_metadata_aggr
            && self.request.metadata_aggr_hint
            && !(input.append_mode
                && input.predicate_group().predicate_without_region().is_none()
                && input.source_row_counts_are_exact())
        {
            // Reuse the scan's manifest time pruning, even for manifests from
            // older offline tools.
            match aggr::prepare(&input, &self.request, allow_partial)
                .boxed()
                .await
            {
                Some(aggr::MetadataAggr::Exact(rows)) => input.exact_num_rows = Some(rows),
                Some(aggr::MetadataAggr::Split(plan)) => input.statistics_split = Some(plan),
                None => {}
            }
        }
        Ok(input)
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

        // A physical-sequence read resolves a row's piece from the columns its expression
        // references, so those columns must be read too. They are internal: the output projection
        // happens after the flat batch, so adding them does not change the result schema.
        if self.request.read_row_sequence
            && let Some(cursors) = &self.request.creator_cursor_shards
        {
            for shard in cursors.values().flatten() {
                let Some(identity) = shard.partition_expr.as_deref() else {
                    continue;
                };
                let Ok(Some(expr)) = PartitionExpr::from_json_str(identity) else {
                    // An unreadable identity keeps the conservative file-level bound; the reader
                    // reaches the same conclusion when it compiles the pieces.
                    continue;
                };
                expr.collect_column_names(&mut extra_col_names);
            }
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
        .with_file_cache(file_cache)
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
        .with_file_cache(file_cache)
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
        .with_file_cache(file_cache)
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
fn file_in_range(file: &FileHandle, predicate: &TimestampRange) -> bool {
    if predicate == &TimestampRange::min_to_max() {
        return true;
    }
    // end timestamp of a SST is inclusive.
    let (start, end) = file.time_range();
    let file_ts_range = TimestampRange::new_inclusive(Some(start), Some(end));
    file_ts_range.intersects(predicate)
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
        && !request.read_row_sequence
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

/// Common input for different scanners.
pub struct ScanInput {
    /// Count proven against this read view and the complete static predicate.
    pub(crate) exact_num_rows: Option<usize>,
    /// Whether the request leaves the source rows visible before predicates.
    row_preserving_request: bool,
    /// Exact and residual sources of a hinted COUNT, taken by the scanner.
    pub(crate) statistics_split: Option<StatisticsSplitPlan>,
    /// Pinned series-index snapshot and its storage, when configured.
    /// Whether to ignore range indexes while retaining series-index candidate discovery.
    /// Region SST access layer.
    pub(crate) access_layer: AccessLayerRef,
    /// Maps projected Batches to RecordBatches.
    pub(crate) mapper: Arc<FlatProjectionMapper>,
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
    /// Whether the scan keeps the physical `__sequence` column of a file another region
    /// created and filters its rows by [`ScanInput::creator_slice_cursors`].
    pub(crate) read_row_sequence: bool,
    /// Per-region piece cursors of a physical-sequence read, keyed by the region that allocated
    /// the numbers ([`ScanRequest::creator_cursor_shards`]).
    pub(crate) creator_slice_cursors: Option<Arc<BTreeMap<u64, Vec<CursorShard>>>>,
    /// The compiled row selectors of the pieces this read attributes rows by, shared by every
    /// range reader that decides a batch of them.
    piece_selectors: Arc<Mutex<PieceSelectors>>,
    /// Whether this scan is for compaction.
    pub(crate) compaction: bool,
    /// Max number of compaction inputs decoded concurrently ahead of the merge.
    /// Values below 2 decode inputs on the merging task.
    pub(crate) compaction_read_parallelism: usize,
    /// Compaction-only JSON2 physical rewrite targets.
    json2_rewrite_targets: Json2RewriteTargets,
    /// Counters that should receive query-load metrics.
    pub(crate) query_stat_counters: Option<RegionQueryStatCounters>,
    #[cfg(feature = "enterprise")]
    extension_ranges: Vec<BoxedExtensionRange>,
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
            exact_num_rows: None,
            row_preserving_request: self.row_preserving_request,
            statistics_split: None,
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
            read_row_sequence: self.read_row_sequence,
            creator_slice_cursors: self.creator_slice_cursors.clone(),
            piece_selectors: self.piece_selectors.clone(),
            compaction: self.compaction,
            compaction_read_parallelism: self.compaction_read_parallelism,
            json2_rewrite_targets: self.json2_rewrite_targets.clone(),
            query_stat_counters: self.query_stat_counters.clone(),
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
                exact_num_rows: None,
                row_preserving_request: true,
                statistics_split: None,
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
                read_row_sequence: false,
                creator_slice_cursors: None,
                piece_selectors: Arc::new(Mutex::new(PieceSelectors::default())),
                compaction: false,
                compaction_read_parallelism: 1,
                json2_rewrite_targets: Arc::default(),
                query_stat_counters: None,
                #[cfg(feature = "enterprise")]
                extension_ranges: Vec::new(),
            },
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
        let input = &self.input;
        // A physical-sequence read filters rows by the cursor of the piece each row belongs to,
        // and a cached range result carries no record of which piece produced a row: replaying
        // one for a different (or no) cursor set would hand the caller rows this read already
        // consumed. Such a read therefore keeps no range-cache entry of its own and never reuses
        // one.
        let eligible = !input.compaction
            && !input.files.is_empty()
            && !input.read_row_sequence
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
            } else {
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

    /// Sets the distribution hint.
    #[must_use]
    pub(crate) fn with_distribution(
        mut self,
        distribution: Option<TimeSeriesDistribution>,
    ) -> Self {
        self.input.distribution = distribution;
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

    /// Sets whether the scan reads the physical row sequences of adopted files.
    #[must_use]
    pub(crate) fn with_read_row_sequence(mut self, read_row_sequence: bool) -> Self {
        self.input.read_row_sequence = read_row_sequence;
        self
    }

    /// Sets the per-region piece cursors a physical-sequence read filters with.
    #[must_use]
    pub(crate) fn with_creator_slice_cursors(
        mut self,
        creator_slice_cursors: Option<Arc<BTreeMap<u64, Vec<CursorShard>>>>,
    ) -> Self {
        self.input.creator_slice_cursors = creator_slice_cursors;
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

    #[cfg(feature = "enterprise")]
    #[must_use]
    pub(crate) fn with_extension_ranges(
        mut self,
        extension_ranges: Vec<BoxedExtensionRange>,
    ) -> Self {
        self.input.extension_ranges = extension_ranges;
        self
    }
}

impl ScanInput {
    pub(crate) fn requires_narthex_preparation(&self) -> bool {
        self.narthex_format
    }

    pub(crate) fn uses_scan_memory_limit(&self) -> bool {
        let covered = self
            .scan_memory_tracker
            .as_ref()
            .is_some_and(|tracker| tracker.limit() > 0);
        #[cfg(feature = "enterprise")]
        let covered = covered && self.extension_ranges.is_empty();
        covered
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
        let may_build_selective_row_selection = predicate.is_some();
        let postpone_time_index_filter = time_range_covers_file(self.implied_time_range(), file);
        let decode_pk_values = !self.compaction
            && self
                .mapper
                .read_columns()
                .column_ids_iter()
                .any(|column_id| self.mapper.metadata().primary_key.contains(&column_id));
        let reader = self
            .access_layer
            .read_sst(file.clone())
            .memory_tracker(self.scan_memory_tracker.clone())
            .predicate(predicate)
            .projection(Some(self.read_cols.clone()))
            .json2_rewrite_targets(self.json2_rewrite_targets.clone())
            .cache(self.cache_strategy.clone())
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
            .decode_primary_key_values(decode_pk_values)
            .read_row_sequence(self.read_row_sequence)
            .creator_slice_cursors(self.creator_mode_cursors(file))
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
    }

    pub(crate) fn scanner_properties(&self) -> ScannerProperties {
        let rows = self.checked_total_rows();
        let exact = self.append_mode
            && rows.is_some_and(|rows| i64::try_from(rows).is_ok())
            && self.source_row_counts_are_exact();
        let mut properties = ScannerProperties::default()
            .with_append_mode(self.append_mode)
            .with_total_rows(rows.unwrap_or(usize::MAX))
            .with_total_rows_is_exact(exact)
            .with_exact_num_rows(self.exact_num_rows);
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
                total.checked_add(usize::try_from(range.num_rows()).ok()?)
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

    /// The pieces of this region's own numbering the request states, if it states any.
    fn own_piece_shards(&self) -> Option<Vec<CursorShard>> {
        let own = self.region_metadata().region_id.as_u64();
        self.creator_slice_cursors
            .as_ref()
            .and_then(|cursors| cursors.get(&own))
            .filter(|shards| !shards.is_empty())
            .cloned()
    }

    /// Filters a batch of this region's own memtable rows down to the rows the pieces it was
    /// given still owe, before any of them is delivered.
    ///
    /// A memtable range is bounded by one floor for the whole region, so a row a more advanced
    /// piece has already consumed would otherwise be delivered by a lagging piece's read. Each row
    /// is therefore decided against the piece whose expression selects it: it is delivered only
    /// while that piece still owes its number, exactly as a file's rows are.
    ///
    /// A row no expression selects is kept while any piece still owes its number: the pieces need
    /// not cover every value domain, they only keep the rows they do not owe out. A batch is left
    /// alone only when the request states no piece of this region at all — then one region-level
    /// floor bounds every own row.
    pub(crate) fn strict_memtable_piece_filter(
        &self,
        batch: RecordBatch,
    ) -> Result<Option<RecordBatch>> {
        if !self.read_row_sequence {
            return Ok(Some(batch));
        }
        if batch.num_rows() == 0 {
            return Ok(None);
        }
        let Some(shards) = self.own_piece_shards() else {
            return Ok(Some(batch));
        };
        let sequence_column = delivered_sequences(&batch).with_context(|| UnexpectedSnafu {
            reason: format!(
                "the physical-sequence read of region {} cannot decide its own rows without \
                 their row sequence column",
                self.region_metadata().region_id
            ),
        })?;
        let selecting = self.piece_expression_masks(&shards, &batch)?;
        let owed = owed_piece_rows(&shards, sequence_column)?;

        // A row is kept while a piece that selects it still owes its number, and the pieces may
        // overlap, so every selecting piece is consulted instead of one piece per row.
        let attributed = rows_selected_by_any_piece(&selecting, batch.num_rows());
        let mut kept = BooleanBuffer::new_unset(batch.num_rows());
        for (selects, owes) in selecting.iter().zip(&owed) {
            kept.bitor_assign(&selects.bitand(owes));
        }
        // A row no expression selects has no piece to be delivered under.
        let unattributed = !&attributed;
        if unattributed.set_indices().next().is_some() {
            // Such a row is kept while some piece still owes it: the pieces need not cover every
            // value domain, they only keep the rows they do not owe out.
            let mut owed_any = BooleanBuffer::new_unset(batch.num_rows());
            for owes in &owed {
                owed_any.bitor_assign(owes);
            }
            kept.bitor_assign(&unattributed.bitand(&owed_any));
        }
        if kept.count_set_bits() == 0 {
            return Ok(None);
        }
        let mask = BooleanArray::new(kept, None);
        let filtered = datatypes::arrow::compute::filter_record_batch(&batch, &mask)
            .context(ComputeArrowSnafu)?;
        Ok(Some(filtered))
    }

    /// The rows of `batch` each piece expression selects, in shard order: a piece that names no
    /// expression selects every row, so its mask is stated as such.
    fn piece_expression_masks(
        &self,
        shards: &[CursorShard],
        batch: &RecordBatch,
    ) -> Result<Vec<BooleanBuffer>> {
        let mut masks = Vec::with_capacity(shards.len());
        for shard in shards {
            let Some(selector) = self.piece_selector(shard, &batch.schema())? else {
                masks.push(BooleanBuffer::new_set(batch.num_rows()));
                continue;
            };
            masks.push(selected_rows(selector.as_ref(), batch)?);
        }
        Ok(masks)
    }

    /// The compiled expression of the piece `shard` names, or `None` for a piece that selects the
    /// whole domain.
    ///
    /// Every batch of every range this read delivers is attributed by the same handful of pieces,
    /// so an expression is compiled once for the batch schema it runs against — a converted batch
    /// that states another schema recompiles them — instead of once per batch.
    fn piece_selector(
        &self,
        shard: &CursorShard,
        schema: &datatypes::arrow::datatypes::SchemaRef,
    ) -> Result<Option<Arc<dyn PhysicalExpr>>> {
        let mut selectors = self
            .piece_selectors
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        selectors.recompile_for(schema);
        if let Some(selector) = selectors
            .compiled
            .iter()
            .find(|selector| selector.identity.as_deref() == shard.partition_expr.as_deref())
        {
            return Ok(selector.filter.clone());
        }

        let identity = shard.partition_expr.as_deref();
        let compiled = match identity {
            Some(identity) => {
                let expr =
                    PartitionExpr::from_json_str(identity).context(InvalidPartitionExprSnafu {
                        expr: identity.to_string(),
                    })?;
                // An identity that names no expression reads back as the whole domain, the way the
                // reader collapses such a piece.
                expr.map(|expr| {
                    expr.try_as_physical_expr(schema)
                        .context(InvalidPartitionExprSnafu {
                            expr: identity.to_string(),
                        })
                })
                .transpose()?
            }
            None => None,
        };
        selectors.compiled.push(PieceSelector {
            identity: shard.partition_expr.clone(),
            filter: compiled.clone(),
        });
        Ok(compiled)
    }

    /// Whether `file` was created by another region, i.e. its rows carry a number this region
    /// never allocated.
    pub(crate) fn is_foreign_file(&self, file: &FileHandle) -> bool {
        file.meta_ref().region_id != self.region_metadata().region_id
    }

    /// The file-level row filter of a physical-sequence read of `file`: the piece cursors of the
    /// region that allocated its numbers, which is what bounds the file before any row is read.
    ///
    /// The cursors are the pieces of the file's own region, and the filter is the *conservative*
    /// one they allow: the least advanced cursor bounds the file from below, and from above only
    /// when every piece states a bound — the greatest of them, since a row above its own piece's
    /// bound is refused per row, but a row below another piece's bound must not be dropped here.
    /// The per-row rule ([`ScanInput::creator_slice_cursors`]) is the exact one.
    ///
    /// A region's **own** files are bounded the same way, and additionally by the scan's own
    /// `H`: their rows carry this region's numbers, so `H` bounds them whenever no piece states a
    /// bound. A creator's numbers are not bounded by any statement of this region, so an adopted
    /// file stays unbounded above instead.
    ///
    /// `None` means this scan has no cursor of the file's region (or is not a
    /// physical-sequence read at all).
    pub(crate) fn creator_domain_sequence_range(
        &self,
        file: &FileHandle,
    ) -> Result<Option<SequenceRange>> {
        if !self.read_row_sequence {
            return Ok(None);
        }
        let meta = file.meta_ref();
        let Some(cursors) = self
            .creator_slice_cursors
            .as_ref()
            .and_then(|cursors| cursors.get(&meta.region_id.as_u64()))
        else {
            return Ok(None);
        };
        let mut cursor: Option<SequenceNumber> = None;
        let mut bound: Option<SequenceNumber> = None;
        let mut every_bound = true;
        for shard in cursors {
            cursor = Some(cursor.map_or(shard.seq, |current| current.min(shard.seq)));
            match shard.until {
                Some(until) => bound = Some(bound.map_or(until, |current| current.max(until))),
                None => every_bound = false,
            }
        }
        // The own region's rows do not exist above the read's own snapshot, so `H` caps whatever
        // its shards state. A creator's numbers are not bounded by any statement of this region,
        // so an adopted file is left with the envelope its own shards allow.
        let own_bound = if meta.region_id == self.region_metadata().region_id {
            match self.sequence_range {
                Some(SequenceRange::GtLtEq { max, .. } | SequenceRange::LtEq { max }) => Some(max),
                _ => None,
            }
        } else {
            None
        };
        let bound = if every_bound { bound } else { None };
        let bound = match (own_bound, bound) {
            (Some(own), Some(bound)) => Some(bound.min(own)),
            (Some(own), None) => Some(own),
            (None, bound) => bound,
        };

        Ok(cursor.map(|min| match bound {
            Some(max) => SequenceRange::GtLtEq { min, max },
            None => SequenceRange::Gt { min },
        }))
    }

    /// The piece cursors a physical-sequence read of `file` decides each row against: those of
    /// the region that allocated its numbers.
    ///
    /// A file carrying this region's own numbers is read the same way — the cursors are then this
    /// region's own pieces — so that a row is compared against the cursor of the piece it belongs
    /// to rather than against one floor for the whole region.
    ///
    /// `None` means the per-row rule cannot narrow the file's floor any further: no cursor of the
    /// file's region is known (`row_sequence_filter` still fails an adopted file closed).
    pub(crate) fn creator_mode_cursors(&self, file: &FileHandle) -> Option<Arc<Vec<CursorShard>>> {
        if !self.read_row_sequence {
            return None;
        }
        let meta = file.meta_ref();
        self.creator_slice_cursors
            .as_ref()?
            .get(&meta.region_id.as_u64())
            .map(|shards| Arc::new(shards.clone()))
    }

    /// The row filter a physical-sequence read applies to `file` at file granularity: the cursors
    /// of the region that allocated its numbers, never this region's own `(C, H]` for a number it
    /// did not allocate.
    ///
    /// A file of **this** region whose region states no cursor keeps the scan's own `(C, H]`: its
    /// rows carry this region's numbers, and the selection proved the column holds them
    /// (`FileMeta::has_original_row_sequences`), so the bound applies without asking the
    /// target-effective marker, which states nothing about the encoded bytes. For a file of
    /// another region that bound is no answer — the holder's `(C, H]` states nothing about a
    /// number another region allocated — so a file whose creator states no cursor fails closed.
    ///
    /// `Ok(None)` only when the scan is not a physical-sequence read.
    pub(crate) fn row_sequence_filter(&self, file: &FileHandle) -> Result<Option<SequenceRange>> {
        if !self.read_row_sequence {
            return Ok(None);
        }
        if let Some(range) = self.creator_domain_sequence_range(file)? {
            return Ok(Some(range));
        }
        if !self.is_foreign_file(file) {
            return Ok(self.sequence_range);
        }
        let (min_seq, max_seq) = match self.sequence_range {
            Some(SequenceRange::GtLtEq { min, max }) => (min, max),
            Some(SequenceRange::Gt { min }) => (min, 0),
            Some(SequenceRange::LtEq { max }) => (0, max),
            None => (0, 0),
        };
        let meta = file.meta_ref();
        SequenceRangeUnsupportedSnafu {
            region_id: self.region_metadata().region_id,
            min_seq,
            max_seq,
            reason: format!(
                "the physical-sequence read of adopted file {} has no cursor of its creator \
                 region {}, so its rows cannot be split into consumed and live ones",
                meta.file_id, meta.region_id
            ),
        }
        .fail()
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
    #[cfg(feature = "enterprise")]
    pub(crate) fn extension_ranges(&self) -> &[BoxedExtensionRange] {
        &self.extension_ranges
    }

    /// Get a boxed [ExtensionRange] by the index in all ranges.
    #[cfg(feature = "enterprise")]
    pub(crate) fn extension_range(&self, i: usize) -> &BoxedExtensionRange {
        &self.extension_ranges[i - self.num_memtables() - self.num_files()]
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

/// One value domain as this layer compares it: `None` is the whole domain.
type PieceDomain = Option<PartitionExpr>;

/// The rows a file is read with: the domain its creator wrote it in, narrowed by the domain this
/// holder routes in, because the region filter drops the rows outside it.
///
/// `None` is the whole domain, which contributes nothing to narrow.
fn narrow_piece_domain(
    file: Option<&PartitionExpr>,
    holder: Option<&PartitionExpr>,
) -> PieceDomain {
    match (file, holder) {
        (None, holder) => holder.cloned(),
        (file, None) => file.cloned(),
        (Some(file), Some(holder)) => {
            // The two domains are the same exactly when they name the same expression, which is
            // the common case: stating their conjunction would describe the same rows in a form
            // the dispatch does not name.
            if file == holder {
                Some(file.clone())
            } else {
                Some(file.clone().and(holder.clone()))
            }
        }
    }
}

/// The domains a creator's stated pieces name; a piece whose identity this build cannot read back
/// fails the request itself, because it names no domain to compare with the one held.
fn piece_domain_set(shards: &[CursorShard]) -> Result<Vec<PieceDomain>> {
    shards
        .iter()
        .map(|shard| match shard.partition_expr.as_deref() {
            // An identity that names no expression selects the creator's whole domain.
            None => Ok(None),
            Some(identity) => {
                PartitionExpr::from_json_str(identity).with_context(|_| InvalidPartitionExprSnafu {
                    expr: identity.to_string(),
                })
            }
        })
        .collect()
}

/// Whether the two sets of domains admit the same rows.
///
/// The sets are compared over the values they admit, never over the number of entries: one domain
/// a dispatch states as several adjacent pieces is the same domain, and the pieces keep their own
/// cursors. Domains this layer cannot reduce to one column's intervals are compared by the
/// expression they name, so an undecidable pair is unequal rather than silently accepted.
fn piece_domain_sets_equal(stated: &[PieceDomain], actual: &[PieceDomain]) -> bool {
    if let (Some(stated_union), Some(actual_union)) =
        (piece_domain_union(stated), piece_domain_union(actual))
    {
        return stated_union == actual_union;
    }
    let stated = piece_domain_identities(stated);
    let actual = piece_domain_identities(actual);
    stated == actual
}

/// The canonical identities of `domains`, deduplicated, for stating a layout back.
fn piece_domain_identities(domains: &[PieceDomain]) -> Vec<Option<String>> {
    let mut identities: Vec<Option<String>> = domains
        .iter()
        .map(|domain| domain.as_ref().and_then(|expr| expr.as_json_str().ok()))
        .collect();
    identities.sort();
    identities.dedup();
    identities
}

/// `domains` rendered for a refusal: the value domains it names.
fn describe_piece_domains(domains: &[PieceDomain]) -> String {
    let names: Vec<String> = piece_domain_identities(domains)
        .into_iter()
        .map(|identity| identity.unwrap_or_else(|| "whole value domain".to_string()))
        .collect();
    format!("[{}]", names.join(", "))
}

/// A set of value domains reduced to the values it admits.
#[derive(Debug, Clone, PartialEq, Eq)]
enum PieceDomainUnion {
    /// Every value: a whole domain on either side.
    Whole,
    /// One column's intervals, sorted and merged; a value outside them is not admitted.
    Intervals {
        column: String,
        ranges: Vec<PieceValueRange>,
    },
}

/// One interval of a column's values; `inclusive` says whether the bound itself is admitted.
#[derive(Debug, Clone, PartialEq, Eq)]
struct PieceValueRange {
    lower: Option<(Value, bool)>,
    upper: Option<(Value, bool)>,
}

impl PieceValueRange {
    fn is_empty(&self) -> bool {
        let (Some((lower, lower_inclusive)), Some((upper, upper_inclusive))) =
            (&self.lower, &self.upper)
        else {
            return false;
        };
        match lower.partial_cmp(upper) {
            Some(std::cmp::Ordering::Less) => false,
            Some(std::cmp::Ordering::Greater) => true,
            Some(std::cmp::Ordering::Equal) => !(*lower_inclusive && *upper_inclusive),
            // Values of different types never bound one interval.
            None => true,
        }
    }

    /// Whether `self` ends where `next` begins or after it, so the two admit one interval.
    fn meets(&self, next: &Self) -> bool {
        match (&self.upper, &next.lower) {
            (None, _) | (_, None) => true,
            (Some((upper, upper_inclusive)), Some((lower, lower_inclusive))) => {
                match upper.partial_cmp(lower) {
                    Some(std::cmp::Ordering::Less) => false,
                    Some(std::cmp::Ordering::Equal) => *upper_inclusive || *lower_inclusive,
                    Some(std::cmp::Ordering::Greater) => true,
                    None => false,
                }
            }
        }
    }

    fn merge_with(&mut self, next: &Self) {
        let take_next_upper = match (&self.upper, &next.upper) {
            (None, _) => false,
            (Some(_), None) => true,
            (Some((upper, upper_inclusive)), Some((next_upper, next_inclusive))) => {
                match upper.partial_cmp(next_upper) {
                    Some(std::cmp::Ordering::Less) => true,
                    Some(std::cmp::Ordering::Equal) => *next_inclusive && !*upper_inclusive,
                    _ => false,
                }
            }
        };
        if take_next_upper {
            self.upper = next.upper.clone();
        }
    }
}

/// `domains` as the value domains they reduce to, so a layout states the domain it holds rather
/// than the conjunction a file's domain and the holder's window happened to form.
fn reduced_piece_domains(domains: &[PieceDomain]) -> Vec<PieceDomain> {
    domains
        .iter()
        .map(
            |domain| match piece_domain_union(std::slice::from_ref(domain)) {
                Some(PieceDomainUnion::Whole) => None,
                Some(PieceDomainUnion::Intervals { column, ranges }) => {
                    piece_domain_from_ranges(&column, &ranges).unwrap_or_else(|| domain.clone())
                }
                None => domain.clone(),
            },
        )
        .collect()
}

/// The expression of one column's single interval, or `None` for the whole domain or a shape this
/// layer does not state back (several intervals are stated by the domains they came from).
fn piece_domain_from_ranges(column: &str, ranges: &[PieceValueRange]) -> Option<PieceDomain> {
    let [range] = ranges else {
        return None;
    };
    let mut expr: Option<PartitionExpr> = None;
    if let Some((value, inclusive)) = &range.lower {
        let op = if *inclusive {
            RestrictedOp::GtEq
        } else {
            RestrictedOp::Gt
        };
        expr = Some(PartitionExpr::new(
            Operand::Column(column.to_string()),
            op,
            Operand::Value(value.clone()),
        ));
    }
    if let Some((value, inclusive)) = &range.upper {
        let op = if *inclusive {
            RestrictedOp::LtEq
        } else {
            RestrictedOp::Lt
        };
        let upper = PartitionExpr::new(
            Operand::Column(column.to_string()),
            op,
            Operand::Value(value.clone()),
        );
        expr = Some(match expr {
            Some(lower) => lower.and(upper),
            None => upper,
        });
    }
    Some(expr)
}

/// Whether `domain` admits no row at all, so no read here delivers one of it.
fn piece_domain_is_empty(domain: &PieceDomain) -> bool {
    matches!(
        piece_domain_union(std::slice::from_ref(domain)),
        Some(PieceDomainUnion::Intervals { ranges, .. }) if ranges.is_empty()
    )
}

/// The values `domains` admit together, or `None` when this layer cannot reduce them: a domain
/// that is not one column's comparisons, values of different types, or an unreadable expression.
///
/// A partition expression states a value domain as a conjunction of comparisons on one column in
/// every shape this read meets (a routed window, a file's window, a piece that slices one), so the
/// reduction is one column's interval arithmetic. Anything else is left undecided on purpose.
fn piece_domain_union(domains: &[PieceDomain]) -> Option<PieceDomainUnion> {
    let mut column: Option<String> = None;
    let mut ranges: Vec<PieceValueRange> = Vec::new();
    for domain in domains {
        let Some(expr) = domain else {
            return Some(PieceDomainUnion::Whole);
        };
        let mut comparisons = Vec::new();
        if !collect_piece_comparisons(expr, &mut comparisons) {
            return None;
        }
        let mut range = PieceValueRange {
            lower: None,
            upper: None,
        };
        for (name, op, value) in comparisons {
            if column.as_deref().is_some_and(|column| column != name) {
                return None;
            }
            column = Some(name);
            match op {
                RestrictedOp::Gt | RestrictedOp::GtEq => {
                    let inclusive = op == RestrictedOp::GtEq;
                    let lower = narrow_piece_lower(range.lower.take(), (value, inclusive))?;
                    range.lower = lower;
                }
                RestrictedOp::Lt | RestrictedOp::LtEq => {
                    let inclusive = op == RestrictedOp::LtEq;
                    let upper = narrow_piece_upper(range.upper.take(), (value, inclusive))?;
                    range.upper = upper;
                }
                // `=` and `<>` are not the shape a routed window or a piece states.
                _ => return None,
            }
        }
        if !range.is_empty() {
            ranges.push(range);
        }
    }
    let column = column?;
    let ranges = merge_piece_ranges(ranges)?;
    Some(PieceDomainUnion::Intervals { column, ranges })
}

/// The tighter of two lower bounds.
fn narrow_piece_lower(
    current: Option<(Value, bool)>,
    bound: (Value, bool),
) -> Option<Option<(Value, bool)>> {
    Some(match current {
        None => Some(bound),
        Some(current) => match bound.0.partial_cmp(&current.0)? {
            std::cmp::Ordering::Greater => Some(bound),
            std::cmp::Ordering::Equal => Some((current.0, current.1 && bound.1)),
            std::cmp::Ordering::Less => Some(current),
        },
    })
}

/// The tighter of two upper bounds.
fn narrow_piece_upper(
    current: Option<(Value, bool)>,
    bound: (Value, bool),
) -> Option<Option<(Value, bool)>> {
    Some(match current {
        None => Some(bound),
        Some(current) => match bound.0.partial_cmp(&current.0)? {
            std::cmp::Ordering::Less => Some(bound),
            std::cmp::Ordering::Equal => Some((current.0, current.1 && bound.1)),
            std::cmp::Ordering::Greater => Some(current),
        },
    })
}

/// Sorts `ranges` by their lower bound and merges the ones that admit adjacent values.
fn merge_piece_ranges(ranges: Vec<PieceValueRange>) -> Option<Vec<PieceValueRange>> {
    let mut sorted: Vec<PieceValueRange> = Vec::with_capacity(ranges.len());
    for range in ranges {
        let mut position = sorted.len();
        for (index, existing) in sorted.iter().enumerate() {
            if lower_precedes(&range, existing)? {
                position = index;
                break;
            }
        }
        sorted.insert(position, range);
    }
    let mut merged: Vec<PieceValueRange> = Vec::with_capacity(sorted.len());
    for range in sorted {
        match merged.last_mut() {
            Some(last) if last.meets(&range) => last.merge_with(&range),
            _ => merged.push(range),
        }
    }
    Some(merged)
}

/// Whether `left`'s lower bound sorts before `right`'s; `None` when the two cannot be ordered.
fn lower_precedes(left: &PieceValueRange, right: &PieceValueRange) -> Option<bool> {
    Some(match (&left.lower, &right.lower) {
        (None, None) => false,
        (None, Some(_)) => true,
        (Some(_), None) => false,
        (Some((left, left_inclusive)), Some((right, right_inclusive))) => {
            match left.partial_cmp(right)? {
                std::cmp::Ordering::Less => true,
                std::cmp::Ordering::Greater => false,
                std::cmp::Ordering::Equal => *left_inclusive && !*right_inclusive,
            }
        }
    })
}

/// Collects the comparisons a value domain states, or `false` for a shape this layer does not
/// reduce: a disjunction, a comparison against something that is not a literal, or a hash.
fn collect_piece_comparisons(
    expr: &PartitionExpr,
    out: &mut Vec<(String, RestrictedOp, Value)>,
) -> bool {
    match expr.op {
        RestrictedOp::And => {
            let (Operand::Expr(left), Operand::Expr(right)) = (&*expr.lhs, &*expr.rhs) else {
                return false;
            };
            collect_piece_comparisons(left, out) && collect_piece_comparisons(right, out)
        }
        RestrictedOp::Gt | RestrictedOp::GtEq | RestrictedOp::Lt | RestrictedOp::LtEq => {
            let (Operand::Column(column), Operand::Value(value)) = (&*expr.lhs, &*expr.rhs) else {
                return false;
            };
            out.push((column.clone(), expr.op.clone(), value.clone()));
            true
        }
        _ => false,
    }
}

/// One piece this read attributes rows by, compiled for the schema of the batches it decides.
struct PieceSelector {
    /// The identity of the piece ([`CursorShard::partition_expr`]), `None` for a piece that names
    /// no expression and therefore selects every row.
    identity: Option<String>,
    /// The expression selecting the piece's rows; `None` for the piece above.
    filter: Option<Arc<dyn PhysicalExpr>>,
}

/// The pieces this read attributes rows by, compiled for the schema its batches carry.
#[derive(Default)]
struct PieceSelectors {
    /// The schema the selectors below were compiled against; a batch that states another one
    /// replaces every one of them.
    schema: Option<datatypes::arrow::datatypes::SchemaRef>,
    compiled: Vec<PieceSelector>,
}

impl PieceSelectors {
    /// Compiles every selector again when `schema` is not the one they were compiled for.
    fn recompile_for(&mut self, schema: &datatypes::arrow::datatypes::SchemaRef) {
        if self.schema.as_ref().is_some_and(|compiled| {
            Arc::ptr_eq(compiled, schema) || compiled.as_ref() == schema.as_ref()
        }) {
            return;
        }
        self.schema = Some(schema.clone());
        self.compiled.clear();
    }
}

/// The rows of `batch` that `selector` selects, a null result counting as unselected the way the
/// reader's own piece filter counts it.
fn selected_rows(selector: &dyn PhysicalExpr, batch: &RecordBatch) -> Result<BooleanBuffer> {
    let selected = selector
        .evaluate(batch)
        .context(EvalPartitionFilterSnafu)?
        .into_array(batch.num_rows())
        .context(EvalPartitionFilterSnafu)?;
    let selected = selected
        .as_any()
        .downcast_ref::<BooleanArray>()
        .with_context(|| UnexpectedSnafu {
            reason: format!("the piece expression {selector} does not select a boolean column"),
        })?;
    let mut mask = selected.values().clone();
    if let Some(nulls) = selected.nulls() {
        mask = mask.bitand(nulls.inner());
    }
    Ok(mask)
}

/// The rows of a batch some piece expression selects.
///
/// This is the union over the pieces: two distinct expressions of one domain can select the same
/// row, and a piece that names no expression selects every row.
fn rows_selected_by_any_piece(selecting: &[BooleanBuffer], num_rows: usize) -> BooleanBuffer {
    let mut selected = BooleanBuffer::new_unset(num_rows);
    for selects in selecting {
        selected.bitor_assign(selects);
    }
    selected
}

/// The rows each piece still owes, one mask per piece in shard order.
fn owed_piece_rows(
    shards: &[CursorShard],
    sequence_column: &UInt64Array,
) -> Result<Vec<BooleanBuffer>> {
    shards
        .iter()
        .map(|shard| {
            shard
                .rows_owed()
                .filter(sequence_column)
                .map(|owed| owed.values().clone())
        })
        .collect::<std::result::Result<Vec<_>, _>>()
        .context(ComputeArrowSnafu)
}

/// The `__sequence` column of a flat batch, one value per delivered row.
///
/// The internal columns trail the flat format, so the sequence column is the second to last one.
fn delivered_sequences(batch: &RecordBatch) -> Option<&UInt64Array> {
    let num_columns = batch.num_columns();
    if num_columns < 2 || batch.num_rows() == 0 {
        return None;
    }
    batch
        .column(sequence_column_index(num_columns))
        .as_any()
        .downcast_ref::<UInt64Array>()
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
///
/// A physical-sequence read ([`ScanRequest::read_row_sequence`]) does not virtualize
/// anything: it compares every row against the cursor of the region that allocated its
/// number. The barrier and the target-effective marker then say nothing about the encoded
/// numbers, so the file-level capability such a read needs is proof of them
/// (`FileMeta::has_original_row_sequences`). Every file the time range selects must
/// carry that proof before the file is pruned or a row of it is compared, which is the
/// single gate: a file whose bytes are a uniform barrier, a folded version, or an
/// unproved legacy encoding has no physical maximum a cursor bounds, so pruning it by
/// its barrier or filtering its rows by it would report an empty or a partial success.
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
    let physical_read = request.read_row_sequence;
    let mut files = Vec::new();
    let mut files_allow_exact_range = true;

    for file in version
        .ssts
        .levels()
        .iter()
        .flat_map(|level| level.files.values())
        .filter(|file| file_in_range(file, &time_range))
    {
        let meta = file.meta_ref();
        // The single proof gate of a physical-sequence read: it runs for every file the time
        // range selects, before a barrier prunes it or a creator cursor bounds a row of it.
        if physical_read && !meta.has_original_row_sequences() {
            return SequenceRangeUnsupportedSnafu {
                region_id: version.metadata.region_id,
                min_seq: min.unwrap_or_default(),
                max_seq: request.memtable_max_sequence.unwrap_or_default(),
                reason: format!(
                    "the physical-sequence read of file {} of region {} cannot prove that its \
                     bytes carry the numbers the allocating region assigned to its rows, so \
                     neither its barrier nor a creator cursor can tell which of them a read \
                     already consumed",
                    meta.file_id, meta.region_id
                ),
            }
            .fail();
        }
        // A physical-sequence read keeps the creator's numbers, which the barrier does not bound:
        // the file is kept and filtered by the creator's cursors.
        let keeps_foreign_sequence_domain =
            physical_read && meta.region_id != version.metadata.region_id;
        let selected = (!request.exact_sequence_range
            || keeps_foreign_sequence_domain
            || min.is_none_or(|min| meta.sequence.is_none_or(|sequence| sequence.get() > min)))
            && match (sst_min_sequence, meta.sequence) {
                (Some(min_sequence), Some(file_sequence)) => file_sequence > min_sequence,
                // A missing file sequence is treated as newer than the SST
                // pruning hint, matching scan input construction.
                (Some(_), None) | (None, _) => true,
            };
        if !selected {
            continue;
        }

        // The target-effective capability checks describe a read that virtualizes rows at the
        // barrier, which a proven physical read does not do: its proof replaces them.
        if !physical_read
            && let Some(min) = min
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

impl StreamContext {
    /// See [RegionScanner::time_range_fingerprint].
    ///
    /// A memtable read yields no rows outside the time range of the scan range that holds
    /// it, even rows written while the scan runs: bulk memtables read the parts captured
    /// when the scan was built, and other memtables are cut to that time range. The time
    /// range can be wider than the memtable, as a sequential scan merges overlapping
    /// memtable and file ranges. So every range with a memtable source makes its whole
    /// time range unfingerprintable, and no other range gets rows from memtables.
    pub(crate) fn time_range_fingerprint(
        &self,
        start: Timestamp,
        end: Timestamp,
    ) -> Option<TimeRangeFingerprint> {
        let input = &self.input;
        #[cfg(feature = "enterprise")]
        if !input.extension_ranges.is_empty() {
            return None;
        }
        // A snapshot bound hides rows of files that keep their source sequences, and two
        // scans of the same files can bind different bounds. A series row selector picks
        // rows across the whole scan, so a file outside the range can change the rows
        // selected inside it.
        if input.sequence_range.is_some()
            || input.snapshot_sequence.is_some()
            || input.compaction
            || !input.filter_deleted
            || input.series_row_selector.is_some()
        {
            return None;
        }
        let overlaps = |(min, max): (Timestamp, Timestamp)| min < end && max >= start;
        let reads_memtable = |range: &RangeMeta| {
            range
                .row_group_indices
                .iter()
                .any(|index| self.is_mem_range_index(*index))
        };
        if self
            .ranges
            .iter()
            .any(|range| reads_memtable(range) && overlaps(range.time_range))
        {
            return None;
        }

        let metadata = input.region_metadata();
        let mut files: Vec<_> = input
            .files
            .iter()
            .filter(|file| overlaps(file.time_range()))
            .map(|file| {
                let meta = file.meta_ref();
                (
                    file.file_id().file_id(),
                    file.region_id().as_u64(),
                    meta.index_version,
                    meta.sequence.map_or(0, |s| s.get()),
                    meta.preserve_row_sequence,
                )
            })
            .collect();
        files.sort_unstable();

        let mut bytes = Vec::with_capacity(32 + files.len() * 41);
        bytes.extend_from_slice(&metadata.region_id.as_u64().to_le_bytes());
        bytes.extend_from_slice(&metadata.schema_version.to_le_bytes());
        bytes.extend_from_slice(&metadata.partition_expr_version.to_le_bytes());
        // The version decides most comparisons; the expression itself makes equality exact.
        let partition_expr = metadata.partition_expr.as_deref().unwrap_or_default();
        bytes.extend_from_slice(&(partition_expr.len() as u64).to_le_bytes());
        bytes.extend_from_slice(partition_expr.as_bytes());
        bytes.push(input.append_mode as u8);
        bytes.push(match input.merge_mode {
            MergeMode::LastRow => 0,
            MergeMode::LastNonNull => 1,
        });
        for (file_id, source_region, index_version, sequence, preserve_row_sequence) in files {
            bytes.extend_from_slice(file_id.as_bytes());
            bytes.extend_from_slice(&source_region.to_le_bytes());
            bytes.extend_from_slice(&index_version.to_le_bytes());
            bytes.extend_from_slice(&sequence.to_le_bytes());
            bytes.push(preserve_row_sequence as u8);
        }
        Some(TimeRangeFingerprint::new(bytes))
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
                if !self.input.files.is_empty() {
                    write!(f, ", \"files\": ")?;
                    f.debug_list()
                        .entries(self.input.files.iter().map(|file| FileWrapper { file }))
                        .finish()?;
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

    #[test]
    fn test_exact_sequence_selection_preserves_range_and_fallback() {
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

    /// A physical-sequence read refuses a file whose bytes carry no proven allocator numbers,
    /// even when the file's barrier would prune it at the request floor: pruning it would report
    /// the delta as complete while the caller may still owe its rows.
    #[test]
    fn test_exact_sequence_selection_refuses_an_unproved_physical_file() {
        use std::num::NonZeroU64;

        use crate::test_util::new_noop_file_purger;

        let metadata = Arc::new(metadata_with_primary_key(vec![0, 1], false));
        let mutable = crate::memtable::time_partition::TimePartitions::new(
            metadata.clone(),
            Arc::new(crate::test_util::memtable_util::EmptyMemtableBuilder::default()),
            0,
            None,
        );
        let version = crate::region::version::VersionBuilder::new(metadata.clone(), mutable)
            .options(crate::region::options::RegionOptions {
                preserve_row_sequence: true,
                ..Default::default()
            })
            .add_files(
                new_noop_file_purger(),
                [FileMeta {
                    region_id: metadata.region_id,
                    sequence: NonZeroU64::new(3),
                    preserve_row_sequence: true,
                    ..Default::default()
                }]
                .into_iter(),
            )
            .build();
        let request = ScanRequest {
            exact_sequence_range: true,
            read_row_sequence: true,
            memtable_min_sequence: Some(3),
            memtable_max_sequence: Some(20),
            creator_cursor_shards: Some(Arc::new(BTreeMap::from([(
                metadata.region_id.as_u64(),
                vec![CursorShard::whole_domain(3)],
            )]))),
            ..Default::default()
        };
        let err = exact_sequence_range(&request, &version).unwrap_err();
        assert!(
            matches!(err, crate::error::Error::SequenceRangeUnsupported { .. }),
            "a physical read must refuse a file whose bytes carry no proven numbers: {err}"
        );

        // The unopted read keeps the target-effective rule: the barrier at the floor proves the
        // file disjoint, so it is pruned and the exact range stays available.
        let unopted = ScanRequest {
            read_row_sequence: false,
            creator_cursor_shards: None,
            ..request.clone()
        };
        let (files, range) = exact_sequence_range(&unopted, &version).unwrap();
        assert!(files.is_empty());
        assert_eq!(Some(SequenceRange::GtLtEq { min: 3, max: 20 }), range);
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
}
