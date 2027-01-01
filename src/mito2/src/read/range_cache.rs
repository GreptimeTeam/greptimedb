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

//! Utilities for the partition range scan result cache.

use std::future::Future;
use std::hash::{BuildHasher, Hash, Hasher};
use std::mem;
use std::sync::Arc;

#[cfg(any(test, feature = "test"))]
use async_stream::try_stream;
use common_base::hash::FixedRandomState;
use datafusion_expr::Expr;
#[cfg(test)]
use datatypes::arrow::record_batch::RecordBatch;
use datatypes::prelude::ConcreteDataType;
#[cfg(any(test, feature = "test"))]
use futures::TryStreamExt;
use store_api::region_engine::PartitionRange;
use store_api::storage::{FileId, RegionId, SequenceRange, TimeSeriesRowSelector};
pub(crate) use table::predicate::implied_time_range_from_exprs;

#[cfg(test)]
use crate::cache::range_cache::{RANGE_CACHE_COMPACT_THRESHOLD_BYTES, RangeScanCacheValue};
use crate::cache::{CacheStrategy, predicate_expr_size};
use crate::error::Result;
use crate::read::BoxedRecordBatchStream;
use crate::read::pruner::PartitionPruner;
use crate::read::read_columns::ReadColumns;
use crate::read::scan_region::{RangeCacheMode, StreamContext};
use crate::read::scan_util::PartitionMetrics;
use crate::region::options::MergeMode;
#[cfg(any(test, feature = "test"))]
use crate::sst::parquet::DEFAULT_READ_BATCH_SIZE;
use crate::sst::parquet::file_range::PreFilterMode;

/// Fingerprint of the scan request fields that affect partition range cache reuse.
///
/// It records a normalized view of the projected columns and filters, plus
/// scan options that can change the returned rows. Schema-dependent metadata
/// and the partition expression version are included so cached results are not
/// reused across incompatible schema or partitioning changes.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct ScanRequestFingerprint {
    /// Projection and filters without the time index and partition exprs.
    inner: Arc<SharedScanRequestFingerprint>,
    /// Filters with the time index column.
    time_filters: Option<Arc<RangeFilters>>,
    series_row_selector: Option<TimeSeriesRowSelector>,
    append_mode: bool,
    filter_deleted: bool,
    merge_mode: MergeMode,
    /// Exact sequence range applied row-level on SST reads, or `None` for scans
    /// without row-level sequence filtering. Kept in the cache key so filtered
    /// range results are never reused for scans with a different (or no) range.
    sequence_range: Option<SequenceRange>,
    stage: RangeScanStage,
    /// File interpretation and snapshot guards, aligned with the key's row groups.
    file_reads: Option<Arc<Vec<FileReadFingerprint>>>,
    /// We keep the partition expr version to ensure we won't reuse the fingerprint after we change the partition expr.
    /// We store the version instead of the whole partition expr or partition expr filters.
    partition_expr_version: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum RangeScanStage {
    Data,
    /// Source batches may be split for a later cross-range merge. Keep their
    /// cached batch boundaries separate from ordinary sequential scans.
    DataForCrossRangeMerge,
}

#[derive(Debug)]
pub(crate) struct ScanRequestFingerprintBuilder {
    pub(crate) read_columns: ReadColumns,
    pub(crate) read_column_types: Vec<Option<ConcreteDataType>>,
    pub(crate) filters: Vec<Expr>,
    pub(crate) time_filters: Vec<Expr>,
    pub(crate) series_row_selector: Option<TimeSeriesRowSelector>,
    pub(crate) append_mode: bool,
    pub(crate) filter_deleted: bool,
    pub(crate) merge_mode: MergeMode,
    pub(crate) sequence_range: Option<SequenceRange>,
    pub(crate) partition_expr_version: u64,
}

impl ScanRequestFingerprintBuilder {
    pub(crate) fn build(self) -> ScanRequestFingerprint {
        let Self {
            read_columns,
            read_column_types,
            filters,
            time_filters,
            series_row_selector,
            append_mode,
            filter_deleted,
            merge_mode,
            sequence_range,
            partition_expr_version,
        } = self;

        ScanRequestFingerprint {
            inner: Arc::new(SharedScanRequestFingerprint {
                read_columns,
                read_column_types,
                filters: RangeFilters::new(filters),
            }),
            time_filters: (!time_filters.is_empty())
                .then(|| Arc::new(RangeFilters::new(time_filters))),
            series_row_selector,
            append_mode,
            filter_deleted,
            merge_mode,
            sequence_range,
            stage: RangeScanStage::Data,
            file_reads: None,
            partition_expr_version,
        }
    }
}

/// Inputs affecting a file read's output.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct FileReadFingerprint {
    target_schema_version: u64,
    source_region: RegionId,
    file_sequence: Option<u64>,
    preserve_row_sequence: bool,
    inherits_source_sequence: bool,
    snapshot_sequence: Option<u64>,
    pre_filter_mode: PreFilterMode,
}

/// Non-copiable struct of the fingerprint.
#[derive(Debug, PartialEq, Eq, Hash)]
struct SharedScanRequestFingerprint {
    /// Logical columns of the projection.
    read_columns: ReadColumns,
    /// Column types of the projection.
    /// We keep this to ensure we won't reuse the fingerprint after a schema change.
    read_column_types: Vec<Option<ConcreteDataType>>,
    /// Filters without the time index column and region partition exprs.
    filters: RangeFilters,
}

/// Range lookups reuse the same predicates across many row groups. Cache
/// their hash and size, but compare expressions for equality because displaying
/// an IN list can lose the boundaries between string literals.
#[derive(Debug)]
struct RangeFilters {
    exprs: Vec<Expr>,
    hash: u64,
    heap_size: usize,
}

impl RangeFilters {
    fn new(mut exprs: Vec<Expr>) -> Self {
        let state = FixedRandomState::new();
        // Conjunct order does not matter. A tie may cost a cache hit but
        // cannot make distinct lists equal.
        exprs.sort_by_cached_key(|expr| state.hash_one(expr));
        let hash = state.hash_one(&exprs);
        let heap_size = (exprs.capacity() - exprs.len()) * size_of::<Expr>()
            + exprs.iter().map(predicate_expr_size).sum::<usize>();
        Self {
            exprs,
            hash,
            heap_size,
        }
    }
}

impl PartialEq for RangeFilters {
    fn eq(&self, other: &Self) -> bool {
        self.hash == other.hash && self.exprs == other.exprs
    }
}

impl Eq for RangeFilters {}

impl Hash for RangeFilters {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.hash.hash(state);
    }
}

impl ScanRequestFingerprint {
    #[cfg(test)]
    pub(crate) fn read_columns(&self) -> &ReadColumns {
        &self.inner.read_columns
    }

    #[cfg(test)]
    pub(crate) fn read_column_types(&self) -> &[Option<ConcreteDataType>] {
        &self.inner.read_column_types
    }

    #[cfg(test)]
    pub(crate) fn filters(&self) -> &[Expr] {
        &self.inner.filters.exprs
    }

    #[cfg(test)]
    pub(crate) fn time_filters(&self) -> &[Expr] {
        self.time_filters
            .as_deref()
            .map(|filters| filters.exprs.as_slice())
            .unwrap_or(&[])
    }

    pub(crate) fn without_time_filters(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
            time_filters: None,
            series_row_selector: self.series_row_selector,
            append_mode: self.append_mode,
            filter_deleted: self.filter_deleted,
            merge_mode: self.merge_mode,
            sequence_range: self.sequence_range,
            file_reads: self.file_reads.clone(),
            stage: self.stage,
            partition_expr_version: self.partition_expr_version,
        }
    }

    pub(crate) fn estimated_size(&self) -> usize {
        mem::size_of::<SharedScanRequestFingerprint>()
            + self.file_reads.as_ref().map_or(0, |files| {
                mem::size_of::<Vec<FileReadFingerprint>>()
                    + files.capacity() * mem::size_of::<FileReadFingerprint>()
            })
            + self.inner.read_columns.estimated_size()
            + self.inner.read_column_types.capacity() * mem::size_of::<Option<ConcreteDataType>>()
            + self.inner.filters.heap_size
            + self
                .time_filters
                .as_ref()
                .map_or(0, |filters| size_of::<RangeFilters>() + filters.heap_size)
    }
}

/// Cache key for range scan outputs.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct RangeScanCacheKey {
    pub(crate) region_id: RegionId,
    /// Sorted file/row-group identities for merged results.
    pub(crate) row_groups: Vec<(FileId, i64)>,
    pub(crate) scan: ScanRequestFingerprint,
}

impl RangeScanCacheKey {
    pub(crate) fn for_cross_range_merge(mut self) -> Self {
        debug_assert_eq!(self.scan.stage, RangeScanStage::Data);
        self.scan.stage = RangeScanStage::DataForCrossRangeMerge;
        self
    }

    pub(crate) fn estimated_size(&self) -> usize {
        mem::size_of::<Self>()
            + self.row_groups.capacity() * mem::size_of::<(FileId, i64)>()
            + self.scan.estimated_size()
    }
}

/// Returns whether the range result cache may serve partition ranges of this scan.
pub(crate) fn may_cache_range_results(stream_ctx: &StreamContext) -> bool {
    stream_ctx.input.cache_strategy.has_range_result_cache()
        && stream_ctx.input.scan_fingerprint().is_some()
}

/// Builds a cache key for the given partition range if it is eligible for caching.
pub(crate) fn build_range_cache_key(
    stream_ctx: &StreamContext,
    part_range: &PartitionRange,
    partition_pruner: Option<&PartitionPruner>,
) -> Option<RangeScanCacheKey> {
    if !may_cache_range_results(stream_ctx) {
        return None;
    }
    let fingerprint = stream_ctx.input.scan_fingerprint()?;

    let range_meta = &stream_ctx.ranges[part_range.identifier];
    let mut files = Vec::with_capacity(range_meta.row_group_indices.len());
    for index in &range_meta.row_group_indices {
        if !stream_ctx.is_file_range_index(*index) {
            return None;
        }
        let handle = stream_ctx.input.file_from_index(*index);
        let file = handle.meta_ref();
        files.push((
            (handle.file_id().file_id(), index.row_group_index),
            FileReadFingerprint {
                target_schema_version: stream_ctx.input.region_metadata().schema_version,
                source_region: handle.region_id(),
                file_sequence: file.sequence.map(|sequence| sequence.get()),
                preserve_row_sequence: file.preserve_row_sequence,
                inherits_source_sequence: file.inherits_source_sequence,
                snapshot_sequence: stream_ctx.input.snapshot_sequence,
                pre_filter_mode: partition_pruner.map_or_else(
                    || stream_ctx.range_pre_filter_mode(part_range),
                    |pruner| pruner.pre_filter_mode(index.index - stream_ctx.input.num_memtables()),
                ),
            },
        ));
    }
    if files.is_empty() {
        return None;
    }
    files.sort_unstable_by(|a, b| {
        a.0.0
            .as_bytes()
            .cmp(b.0.0.as_bytes())
            .then(a.0.1.cmp(&b.0.1))
    });
    let (row_groups, file_reads): (Vec<_>, Vec<_>) = files.into_iter().unzip();

    // If the implied range covers this partition's `FileTimeRange`, drop
    // time-only predicates from the cache key so that queries with different
    // but equally-covering time bounds share an entry. `None` means there is no
    // analyzable time-only predicate or some predicate had an unsupported shape
    // (e.g. `OR`), so we keep the fingerprint unchanged. When `time_filters` is
    // already empty, cloning the fingerprint is equivalent to stripping them.
    let (file_min, file_max) = range_meta.time_range;
    let covers = match stream_ctx.input.implied_time_range() {
        // An empty implied range can never cover a non-empty file range, so
        // short-circuit.
        Some(implied) if !implied.is_empty() => {
            // `file_min`/`file_max` may use a different unit than the implied
            // range: after the time index unit was widened, pre-alter files
            // still carry the old unit while the implied range uses the
            // current column unit. `Timestamp` comparisons normalize units,
            // so `contains` compares instants and stays sound across units.
            implied.contains(&file_min) && implied.contains(&file_max)
        }
        _ => false,
    };
    let mut scan = if covers {
        fingerprint.without_time_filters()
    } else {
        fingerprint.clone()
    };
    scan.file_reads = Some(Arc::new(file_reads));
    Some(RangeScanCacheKey {
        region_id: stream_ctx.input.region_metadata().region_id,
        row_groups,
        scan,
    })
}

/// Cache access for one range, including the SST handles that guard publication.
pub(crate) struct CachedRangeReader<'a> {
    pub(crate) stream_ctx: &'a StreamContext,
    pub(crate) part_range: &'a PartitionRange,
    pub(crate) key: Option<RangeScanCacheKey>,
    pub(crate) metrics: &'a PartitionMetrics,
}

impl CachedRangeReader<'_> {
    pub(crate) async fn build<F, Fut>(self, build: F) -> Result<(BoxedRecordBatchStream, usize)>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<(BoxedRecordBatchStream, usize)>>,
    {
        let Some(key) = self.key else {
            return build().await;
        };
        let files: Vec<_> = self.stream_ctx.ranges[self.part_range.identifier]
            .row_group_indices
            .iter()
            .map(|index| self.stream_ctx.input.file_from_index(*index).clone())
            .collect();
        // Scanner filters are pruning hints. For DataFusion pushdown, RegionScanExec
        // still checks the live filter on output batches after projection and deduplication.
        match self.stream_ctx.input.predicate_group().range_cache_mode() {
            RangeCacheMode::Bypass => return build().await,
            RangeCacheMode::Shared => (),
            RangeCacheMode::ReadOnly => {
                if let Some(cache) = self.stream_ctx.input.cache_strategy.range_result_cache()
                    && let Some(hit) = cache.read_only(
                        &key,
                        &files,
                        self.metrics.range_cache_metrics_reporter().as_ref(),
                    )
                {
                    return Ok(hit);
                }
                return build().await;
            }
        }
        load_shared_range(
            &self.stream_ctx.input.cache_strategy,
            key,
            self.metrics,
            files,
            build,
        )
        .await
    }
}

/// Joins an active scan while retaining independently advancing stream cursors.
#[cfg(any(test, feature = "test"))]
pub(crate) async fn get_or_load_range_result<F, Fut>(
    strategy: &CacheStrategy,
    key: RangeScanCacheKey,
    part_metrics: &PartitionMetrics,
    build: F,
) -> Result<(BoxedRecordBatchStream, usize)>
where
    F: FnOnce() -> Fut,
    Fut: Future<Output = Result<(BoxedRecordBatchStream, usize)>>,
{
    load_shared_range(strategy, key, part_metrics, Vec::new(), build).await
}

async fn load_shared_range<F, Fut>(
    strategy: &CacheStrategy,
    key: RangeScanCacheKey,
    part_metrics: &PartitionMetrics,
    files: Vec<crate::sst::file::FileHandle>,
    build: F,
) -> Result<(BoxedRecordBatchStream, usize)>
where
    F: FnOnce() -> Fut,
    Fut: Future<Output = Result<(BoxedRecordBatchStream, usize)>>,
{
    let Some(cache) = strategy.range_result_cache() else {
        return build().await;
    };
    cache
        .read(
            key,
            part_metrics.range_cache_metrics_reporter(),
            files,
            build,
        )
        .await
}

/// Benchmarks the production range-result loader with a fresh cache per call.
///
/// A zero capacity disables caching. A nonzero capacity measures cold construction,
/// including staging and consumption; background compaction may outlive the stream.
/// It does not measure warm reuse or concurrent load sharing.
/// This avoids exposing `RangeScanCacheKey`, `ScanRequestFingerprint`, and
/// `PartitionMetrics` publicly.
#[cfg(feature = "test")]
pub fn bench_cache_flat_range_stream(
    stream: BoxedRecordBatchStream,
    cache_size_bytes: u64,
    region_id: RegionId,
) -> BoxedRecordBatchStream {
    use std::time::Instant;

    use datafusion::physical_plan::metrics::ExecutionPlanMetricsSet;

    use crate::region::options::MergeMode;

    let cache_manager = Arc::new(
        crate::cache::CacheManager::builder()
            .range_result_cache_size(cache_size_bytes)
            .build(),
    );
    let cache_strategy = CacheStrategy::EnableAll(cache_manager);

    let fingerprint = ScanRequestFingerprintBuilder {
        read_columns: ReadColumns::new(std::iter::empty()),
        read_column_types: vec![],
        filters: vec![],
        time_filters: vec![],
        series_row_selector: None,
        append_mode: false,
        filter_deleted: false,
        merge_mode: MergeMode::LastRow,
        sequence_range: None,
        partition_expr_version: 0,
    }
    .build();

    let key = RangeScanCacheKey {
        region_id,
        row_groups: vec![],
        scan: fingerprint,
    };

    let metrics_set = ExecutionPlanMetricsSet::new();
    let part_metrics =
        PartitionMetrics::new(region_id, 0, "bench", Instant::now(), false, &metrics_set);

    Box::pin(try_stream! {
        let (mut stream, _) = get_or_load_range_result(
            &cache_strategy,
            key,
            &part_metrics,
            || async { Ok((stream, DEFAULT_READ_BATCH_SIZE)) },
        ).await?;
        while let Some(batch) = stream.try_next().await? {
            yield batch;
        }
    })
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroU64;
    use std::sync::Arc;
    use std::time::Instant;

    use common_time::Timestamp;
    use common_time::range::TimestampRange;
    use common_time::timestamp::TimeUnit;
    use datafusion::physical_plan::metrics::ExecutionPlanMetricsSet;
    use datafusion_common::ScalarValue;
    use datafusion_expr::{Between, Expr, col, ident, lit};
    use smallvec::smallvec;
    use store_api::region_engine::TimeRangeRows;
    use store_api::storage::{FileId, RegionId, ScanReadPolicy};

    use super::*;
    use crate::cache::CacheManager;
    use crate::read::flat_projection::FlatProjectionMapper;
    use crate::read::pruner::Pruner;
    use crate::read::range::{RangeMeta, RowGroupIndex, SourceIndex};
    use crate::read::scan_region::{PredicateGroup, ScanInput, StreamContext};
    use crate::sst::file::FileTimeRange;
    use crate::test_util::memtable_util::metadata_with_primary_key;
    use crate::test_util::scheduler_util::SchedulerEnv;
    use crate::test_util::sst_util::sst_file_handle_with_file_id;

    fn test_cache_strategy() -> CacheStrategy {
        CacheStrategy::EnableAll(Arc::new(
            CacheManager::builder()
                .range_result_cache_size(1024 * 1024)
                .build(),
        ))
    }

    fn test_scan_fingerprint(
        filters: Vec<Expr>,
        time_filters: Vec<Expr>,
        series_row_selector: Option<TimeSeriesRowSelector>,
        filter_deleted: bool,
        partition_expr_version: u64,
    ) -> ScanRequestFingerprint {
        let read_columns = ReadColumns::new([1, 2]);
        ScanRequestFingerprintBuilder {
            read_columns,
            read_column_types: vec![None, None],
            filters,
            time_filters,
            series_row_selector,
            append_mode: false,
            filter_deleted,
            merge_mode: MergeMode::LastRow,
            sequence_range: None,
            partition_expr_version,
        }
        .build()
    }

    fn test_cache_context(strategy: &CacheStrategy) -> (RangeScanCacheKey, PartitionMetrics) {
        let region_id = RegionId::new(1, 1);
        let key = RangeScanCacheKey {
            region_id,
            row_groups: vec![],
            scan: test_scan_fingerprint(vec![], vec![], None, false, 0),
        };

        let metrics_set = ExecutionPlanMetricsSet::new();
        let part_metrics =
            PartitionMetrics::new(region_id, 0, "test", Instant::now(), false, &metrics_set);

        assert!(strategy.get_range_result(&key).is_none());
        (key, part_metrics)
    }

    async fn new_stream_context(
        filters: Vec<Expr>,
        query_time_range: Option<TimestampRange>,
        partition_time_range: FileTimeRange,
    ) -> (StreamContext, PartitionRange) {
        let env = SchedulerEnv::new().await;
        let metadata = Arc::new(metadata_with_primary_key(vec![0, 1], false));
        let mapper = FlatProjectionMapper::new(&metadata, [0, 2, 3]).unwrap();
        let predicate = PredicateGroup::new(metadata.as_ref(), &filters).unwrap();
        let file_id = FileId::random();
        let file = sst_file_handle_with_file_id(
            file_id,
            partition_time_range.0.value(),
            partition_time_range.1.value(),
        );
        let input = ScanInput::builder(env.access_layer.clone(), mapper)
            .with_predicate(predicate)
            .with_time_range(query_time_range)
            .with_files(vec![file])
            .with_cache(test_cache_strategy())
            .build();
        let range_meta = RangeMeta {
            time_range: partition_time_range,
            indices: smallvec![SourceIndex {
                index: 0,
                num_row_groups: 1,
            }],
            row_group_indices: smallvec![RowGroupIndex {
                index: 0,
                row_group_index: 0,
            }],
            num_rows: 10,
            num_rows_unknown: false,
        };
        let partition_range = range_meta.new_partition_range(0);
        let stream_ctx = StreamContext {
            input,
            ranges: vec![range_meta],
            query_start: Instant::now(),
        };

        (stream_ctx, partition_range)
    }

    #[rstest::rstest]
    #[case(true)]
    #[case(false)]
    #[tokio::test]
    async fn test_shared_range_read_preserves_batches_when_admission_budget_is_exhausted(
        #[case] cached: bool,
    ) {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let (mut ctx, range) =
            new_stream_context(vec![col("k0").eq(lit("a"))], None, FileTimeRange::default()).await;
        ctx.input.cache_strategy = CacheStrategy::EnableAll(Arc::new(
            CacheManager::builder()
                .range_result_cache_size(1024 * 1024)
                .build(),
        ));
        let memory = ctx
            .input
            .cache_strategy
            .range_result_cache()
            .unwrap()
            .retention_memory();
        let available = memory.available_permits();
        // A tiny cache still has one rounded-up permit. Hold the entire budget
        // so compaction cannot reacquire it and admit the small test batches.
        let blocker = (!cached).then(|| {
            let permit = memory
                .try_acquire(available * memory.permit_bytes())
                .unwrap();
            assert_eq!(0, memory.available_permits());
            permit
        });
        let key = build_range_cache_key(&ctx, &range, None).unwrap();
        let (_, metrics) = test_cache_context(&ctx.input.cache_strategy);
        let calls = Arc::new(AtomicUsize::new(0));
        let expected = vec![make_batch(&[1, 2]), make_batch(&[3, 4, 5])];
        let batches = expected.clone();
        let count = calls.clone();
        let (stream, _) = CachedRangeReader {
            stream_ctx: &ctx,
            part_range: &range,
            key: Some(key.clone()),
            metrics: &metrics,
        }
        .build(move || async move {
            count.fetch_add(1, Ordering::Relaxed);
            Ok((
                Box::pin(futures::stream::iter(batches.into_iter().map(Ok)))
                    as BoxedRecordBatchStream,
                DEFAULT_READ_BATCH_SIZE,
            ))
        })
        .await
        .unwrap();
        let actual: Vec<_> = stream.try_collect().await.unwrap();
        assert_eq!(actual, expected);
        assert_eq!(calls.load(Ordering::Relaxed), 1);
        if cached {
            wait_cached(&ctx.input.cache_strategy, &key).await;
        }
        assert_eq!(
            ctx.input.cache_strategy.get_range_result(&key).is_some(),
            cached
        );
        drop(blocker);
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while memory.available_permits() != available {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("finalization did not release the source reservation");
    }

    #[tokio::test]
    async fn test_cancelling_a_partial_load_releases_its_reservation() {
        let strategy = test_cache_strategy();
        let worker = strategy.range_result_cache().unwrap().clone();
        let capacity = worker.retention_memory().available_permits();
        let (key, metrics) = test_cache_context(&strategy);
        let (mut stream, _) =
            get_or_load_range_result(&strategy, key.clone(), &metrics, || async {
                Ok((
                    Box::pin(try_stream! {
                        yield make_batch(&[1, 2, 3]);
                        std::future::pending::<()>().await;
                    }) as BoxedRecordBatchStream,
                    DEFAULT_READ_BATCH_SIZE,
                ))
            })
            .await
            .unwrap();
        assert!(stream.try_next().await.unwrap().is_some());
        assert!(worker.retention_memory().available_permits() < capacity);
        drop(stream);
        assert_eq!(worker.retention_memory().available_permits(), capacity);
        assert!(worker.get(&key).is_none());
    }

    #[tokio::test]
    async fn test_follower_can_finish_without_polling_the_first_range_stream() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let (ctx, range) =
            new_stream_context(vec![col("k0").eq(lit("a"))], None, FileTimeRange::default()).await;
        let key = build_range_cache_key(&ctx, &range, None).unwrap();
        let (_, metrics) = test_cache_context(&ctx.input.cache_strategy);
        let gate = Arc::new(tokio::sync::Semaphore::new(0));
        let calls = Arc::new(AtomicUsize::new(0));
        let count = calls.clone();
        let loader_gate = gate.clone();
        let build = move || async move {
            count.fetch_add(1, Ordering::Relaxed);
            Ok((
                Box::pin(try_stream! {
                    let _permit = loader_gate.acquire().await.unwrap();
                    yield make_batch(&[1, 2, 3]);
                }) as BoxedRecordBatchStream,
                DEFAULT_READ_BATCH_SIZE,
            ))
        };
        let (first, _) = CachedRangeReader {
            stream_ctx: &ctx,
            part_range: &range,
            key: Some(key.clone()),
            metrics: &metrics,
        }
        .build(build.clone())
        .await
        .unwrap();
        let (second, _) = CachedRangeReader {
            stream_ctx: &ctx,
            part_range: &range,
            key: Some(key),
            metrics: &metrics,
        }
        .build(build)
        .await
        .unwrap();
        gate.add_permits(1);
        let second_batches: Vec<_> =
            tokio::time::timeout(std::time::Duration::from_secs(5), second.try_collect())
                .await
                .expect("a follower must not depend on polling the first query")
                .unwrap();
        let first_batches: Vec<_> = first.try_collect().await.unwrap();
        assert_eq!(first_batches, second_batches);
        assert_eq!(second_batches, vec![make_batch(&[1, 2, 3])]);
        assert_eq!(calls.load(Ordering::Relaxed), 1);
    }

    /// Helper to create a timestamp millisecond literal.
    fn ts_lit(val: i64) -> Expr {
        lit(ScalarValue::TimestampMillisecond(Some(val), None))
    }

    async fn assert_range_cache_filters(
        filters: Vec<Expr>,
        query_time_range: Option<TimestampRange>,
        partition_time_range: FileTimeRange,
        expected_filters: Vec<Expr>,
        expected_time_filters: Vec<Expr>,
    ) {
        let (stream_ctx, part_range) =
            new_stream_context(filters, query_time_range, partition_time_range).await;

        let key = build_range_cache_key(&stream_ctx, &part_range, None).unwrap();

        assert_eq!(
            key.scan.filters(),
            RangeFilters::new(expected_filters).exprs.as_slice()
        );
        assert_eq!(
            key.scan.time_filters(),
            RangeFilters::new(expected_time_filters).exprs.as_slice()
        );
    }

    #[tokio::test]
    async fn test_range_cache_time_filter_key_cases() {
        let partition = (
            Timestamp::new_millisecond(1000),
            Timestamp::new_millisecond(2000),
        );

        struct Case {
            filters: Vec<Expr>,
            query_time_range: Option<TimestampRange>,
            expected_filters: Vec<Expr>,
            expected_time_filters: Vec<Expr>,
        }

        // Time filters are stripped only when their implied range fully covers
        // the partition's file-time range. `is_not_null(ts)` stays in regular
        // filters because it is not routed into `time_filters`.
        for case in [
            Case {
                filters: vec![
                    col("ts").gt_eq(ts_lit(1000)),
                    col("ts").lt(ts_lit(2001)),
                    col("ts").is_not_null(),
                    col("k0").eq(lit("foo")),
                ],
                query_time_range: TimestampRange::with_unit(1000, 2002, TimeUnit::Millisecond),
                expected_filters: vec![col("k0").eq(lit("foo")), col("ts").is_not_null()],
                expected_time_filters: vec![],
            },
            Case {
                filters: vec![
                    col("ts").gt_eq(ts_lit(500)),
                    col("ts").lt(ts_lit(3000)),
                    col("k0").eq(lit("foo")),
                ],
                query_time_range: TimestampRange::with_unit(500, 3000, TimeUnit::Millisecond),
                expected_filters: vec![col("k0").eq(lit("foo"))],
                expected_time_filters: vec![],
            },
            Case {
                filters: vec![
                    col("ts").gt_eq(ts_lit(1000)),
                    col("ts").lt_eq(ts_lit(2000)),
                    col("k0").eq(lit("foo")),
                ],
                query_time_range: TimestampRange::with_unit(1000, 2001, TimeUnit::Millisecond),
                expected_filters: vec![col("k0").eq(lit("foo"))],
                expected_time_filters: vec![],
            },
            Case {
                filters: vec![
                    col("ts").between(ts_lit(1000), ts_lit(2000)),
                    col("k0").eq(lit("foo")),
                ],
                query_time_range: TimestampRange::with_unit(1000, 2001, TimeUnit::Millisecond),
                expected_filters: vec![col("k0").eq(lit("foo"))],
                expected_time_filters: vec![],
            },
            Case {
                filters: vec![col("ts").gt_eq(ts_lit(1200)), col("k0").eq(lit("foo"))],
                query_time_range: TimestampRange::with_unit(1200, 2001, TimeUnit::Millisecond),
                expected_filters: vec![col("k0").eq(lit("foo"))],
                expected_time_filters: vec![col("ts").gt_eq(ts_lit(1200))],
            },
            Case {
                filters: vec![
                    col("ts").gt_eq(ts_lit(1500)),
                    col("ts").is_not_null(),
                    col("k0").eq(lit("foo")),
                ],
                query_time_range: None,
                expected_filters: vec![col("k0").eq(lit("foo")), col("ts").is_not_null()],
                expected_time_filters: vec![col("ts").gt_eq(ts_lit(1500))],
            },
        ] {
            assert_range_cache_filters(
                case.filters,
                case.query_time_range,
                partition,
                case.expected_filters,
                case.expected_time_filters,
            )
            .await;
        }
    }

    #[tokio::test]
    async fn test_two_distinct_queries_share_cache_key_when_both_cover() {
        let partition_range = (
            Timestamp::new_millisecond(1000),
            Timestamp::new_millisecond(2000),
        );

        let (ctx_a, part_a) = new_stream_context(
            vec![
                col("ts").gt_eq(ts_lit(500)),
                col("ts").lt(ts_lit(3000)),
                col("k0").eq(lit("foo")),
            ],
            TimestampRange::with_unit(500, 3000, TimeUnit::Millisecond),
            partition_range,
        )
        .await;
        let (ctx_b, part_b) = new_stream_context(
            vec![
                col("ts").gt_eq(ts_lit(100)),
                col("ts").lt(ts_lit(5000)),
                col("k0").eq(lit("foo")),
            ],
            TimestampRange::with_unit(100, 5000, TimeUnit::Millisecond),
            partition_range,
        )
        .await;

        let key_a = build_range_cache_key(&ctx_a, &part_a, None).unwrap();
        let key_b = build_range_cache_key(&ctx_b, &part_b, None).unwrap();
        assert_eq!(key_a.scan, key_b.scan);
        assert!(key_a.scan.time_filters().is_empty());
    }

    #[tokio::test]
    async fn test_scan_stages_have_separate_cache_keys() {
        let partition_range = (
            Timestamp::new_millisecond(1000),
            Timestamp::new_millisecond(2000),
        );
        let (ctx, part_range) =
            new_stream_context(vec![col("k0").eq(lit("foo"))], None, partition_range).await;

        let data_key = build_range_cache_key(&ctx, &part_range, None).unwrap();
        let merge_key = data_key.clone().for_cross_range_merge();
        assert_ne!(merge_key, data_key);
        assert_eq!(merge_key.row_groups, data_key.row_groups);
        assert_eq!(merge_key, data_key.clone().for_cross_range_merge());
    }

    #[tokio::test]
    async fn test_disables_optimization_on_or_clause() {
        let partition_range = (
            Timestamp::new_millisecond(1000),
            Timestamp::new_millisecond(2000),
        );

        let or_a = col("ts").gt_eq(ts_lit(1000)).or(col("ts").lt(ts_lit(500)));
        let or_b = col("ts").gt_eq(ts_lit(900)).or(col("ts").lt(ts_lit(400)));

        let (ctx_a, part_a) = new_stream_context(
            vec![or_a.clone(), col("k0").eq(lit("foo"))],
            None,
            partition_range,
        )
        .await;
        let (ctx_b, part_b) = new_stream_context(
            vec![or_b.clone(), col("k0").eq(lit("foo"))],
            None,
            partition_range,
        )
        .await;

        assert!(ctx_a.input.implied_time_range().is_none());
        let key_a = build_range_cache_key(&ctx_a, &part_a, None).unwrap();
        let key_b = build_range_cache_key(&ctx_b, &part_b, None).unwrap();
        assert_ne!(key_a.scan, key_b.scan);
        assert_eq!(key_a.scan.time_filters(), &[or_a]);
    }

    #[tokio::test]
    async fn test_empty_implied_range_does_not_panic_on_non_ms_file_range() {
        // Contradictory time predicates make the implied range empty. The
        // empty range's sentinel timestamps use `Timestamp::default()` (ms),
        // so without the `is_empty()` short-circuit the unit asserts would
        // panic against a non-ms `range_meta.time_range`.
        let partition = (
            Timestamp::new_millisecond(1000),
            Timestamp::new_millisecond(2000),
        );

        let (mut ctx, part_range) = new_stream_context(
            vec![
                col("ts").gt_eq(ts_lit(1500)),
                col("ts").lt(ts_lit(1500)),
                col("k0").eq(lit("foo")),
            ],
            TimestampRange::with_unit(1500, 3000, TimeUnit::Millisecond),
            partition,
        )
        .await;

        assert!(ctx.input.implied_time_range().unwrap().is_empty());
        ctx.ranges[0].time_range = (
            Timestamp::new(1_000_000_000, TimeUnit::Nanosecond),
            Timestamp::new(2_000_000_000, TimeUnit::Nanosecond),
        );

        let key = build_range_cache_key(&ctx, &part_range, None).unwrap();
        // Empty implied range cannot cover, so time filters stay in the key.
        assert!(!key.scan.time_filters().is_empty());
    }

    #[tokio::test]
    async fn test_mixed_unit_file_range_is_compared_by_instant() {
        // After the time index unit was widened, pre-alter files keep the old
        // unit while `scan_implied_time_range` uses the current column unit.
        // The coverage decision must compare instants across units instead of
        // asserting unit equality (which panicked here for widened regions).
        let partition = (
            Timestamp::new_millisecond(1000),
            Timestamp::new_millisecond(2000),
        );

        // Covering: the implied range [0, 3000)ms contains the file range
        // [1s, 2s] expressed in microseconds; time filters are dropped from
        // the key.
        let (mut ctx, part_range) = new_stream_context(
            vec![
                col("ts").gt_eq(ts_lit(0)),
                col("ts").lt(ts_lit(3000)),
                col("k0").eq(lit("foo")),
            ],
            TimestampRange::with_unit(0, 3000, TimeUnit::Millisecond),
            partition,
        )
        .await;
        ctx.ranges[0].time_range = (
            Timestamp::new_microsecond(1_000_000),
            Timestamp::new_microsecond(2_000_000),
        );
        let key = build_range_cache_key(&ctx, &part_range, None).unwrap();
        assert!(key.scan.time_filters().is_empty());

        // Not covering: the implied range [1500, 3000)ms excludes the file's
        // 1s lower bound; time filters stay in the key.
        let (mut ctx, part_range) = new_stream_context(
            vec![
                col("ts").gt_eq(ts_lit(1500)),
                col("ts").lt(ts_lit(3000)),
                col("k0").eq(lit("foo")),
            ],
            TimestampRange::with_unit(1500, 3000, TimeUnit::Millisecond),
            partition,
        )
        .await;
        ctx.ranges[0].time_range = (
            Timestamp::new_microsecond(1_000_000),
            Timestamp::new_microsecond(2_000_000),
        );
        let key = build_range_cache_key(&ctx, &part_range, None).unwrap();
        assert!(!key.scan.time_filters().is_empty());
    }

    fn ms_ts(v: i64) -> Timestamp {
        Timestamp::new_millisecond(v)
    }

    fn implied_ms(expr: Expr) -> Option<TimestampRange> {
        implied_time_range_from_exprs("ts", TimeUnit::Millisecond, &[&expr])
    }

    #[test]
    fn test_implied_time_range_supported_exprs() {
        for (expr, expected) in [
            (
                col("ts").gt_eq(ts_lit(1000)),
                Some(TimestampRange::from_start(ms_ts(1000))),
            ),
            (
                col("ts").gt(ts_lit(1000)),
                Some(TimestampRange::from_start(ms_ts(1001))),
            ),
            (
                col("ts").lt_eq(ts_lit(2000)),
                Some(TimestampRange::until_end(ms_ts(2000), true)),
            ),
            (
                col("ts").lt(ts_lit(2000)),
                Some(TimestampRange::until_end(ms_ts(2000), false)),
            ),
            (
                col("ts").eq(ts_lit(1500)),
                Some(TimestampRange::single(ms_ts(1500))),
            ),
            (
                ts_lit(1000).lt_eq(col("ts")),
                Some(TimestampRange::from_start(ms_ts(1000))),
            ),
            (
                col("ts").between(ts_lit(1000), ts_lit(2000)),
                Some(TimestampRange::new_inclusive(
                    Some(ms_ts(1000)),
                    Some(ms_ts(2000)),
                )),
            ),
            (
                col("ts")
                    .gt_eq(ts_lit(1000))
                    .and(col("ts").lt(ts_lit(2000))),
                TimestampRange::with_unit(1000, 2000, TimeUnit::Millisecond),
            ),
            (
                col("ts")
                    .gt_eq(ts_lit(1000))
                    .and(col("ts").lt(ts_lit(5000)))
                    .and(col("ts").lt_eq(ts_lit(3000))),
                TimestampRange::with_unit(1000, 3001, TimeUnit::Millisecond),
            ),
        ] {
            assert_eq!(implied_ms(expr), expected);
        }

        assert_eq!(
            implied_time_range_from_exprs("ts", TimeUnit::Millisecond, &[]),
            None
        );
    }

    #[test]
    fn test_implied_time_range_unsupported_exprs() {
        let not_between = Expr::Between(Between {
            expr: Box::new(col("ts")),
            negated: true,
            low: Box::new(ts_lit(1000)),
            high: Box::new(ts_lit(2000)),
        });

        for expr in [
            not_between,
            col("ts").gt_eq(ts_lit(1000)).or(col("ts").lt(ts_lit(500))),
            Expr::Not(Box::new(col("ts").gt_eq(ts_lit(1000)))),
            col("ts").in_list(vec![ts_lit(1000), ts_lit(2000)], false),
            col("ts").gt_eq(col("other")),
            col("other_ts").gt_eq(ts_lit(1000)),
        ] {
            assert!(implied_ms(expr).is_none());
        }
    }

    #[test]
    fn test_implied_time_range_unit_conversion() {
        let second_1 = lit(ScalarValue::TimestampSecond(Some(1), None));
        let ns_1500 = lit(ScalarValue::TimestampNanosecond(Some(1_500_000_000), None));
        let ns_1500_5 = lit(ScalarValue::TimestampNanosecond(Some(1_500_500_000), None));

        for (expr, expected) in [
            (
                col("ts").gt_eq(second_1.clone()),
                Some(TimestampRange::from_start(ms_ts(1000))),
            ),
            (
                col("ts").lt_eq(second_1),
                Some(TimestampRange::until_end(ms_ts(1000), true)),
            ),
            (
                col("ts").eq(ns_1500),
                Some(TimestampRange::single(ms_ts(1500))),
            ),
            (col("ts").eq(ns_1500_5.clone()), None),
            (
                col("ts").gt_eq(ns_1500_5.clone()),
                Some(TimestampRange::from_start(ms_ts(1501))),
            ),
            (
                col("ts").lt_eq(ns_1500_5.clone()),
                Some(TimestampRange::until_end(ms_ts(1500), true)),
            ),
            (
                col("ts").gt(ns_1500_5.clone()),
                Some(TimestampRange::from_start(ms_ts(1501))),
            ),
            (
                col("ts").lt(ns_1500_5),
                Some(TimestampRange::until_end(ms_ts(1501), false)),
            ),
        ] {
            assert_eq!(implied_ms(expr), expected);
        }
    }

    #[test]
    fn test_implied_time_range_dotted_mixed_case_column() {
        // `col()` would split `Tag.X` into the qualified column `tag."x"`.
        let expr = ident("Tag.X").gt_eq(ts_lit(1000));

        assert_eq!(
            Some(TimestampRange::from_start(ms_ts(1000))),
            implied_time_range_from_exprs("Tag.X", TimeUnit::Millisecond, &[&expr])
        );
    }

    #[test]
    fn test_range_filters_compare_expressions_independently_of_order_and_allocation() {
        let tag = col("k0").eq(lit("bar"));
        let value = "a".repeat(4096);
        let mut reserved = value.clone();
        reserved.reserve(8192);
        let predicate = |s| {
            let value = Expr::Literal(ScalarValue::Utf8(Some(s)), None);
            col("k1").in_list(vec![value, lit("b")], false)
        };
        let compact = RangeFilters::new(vec![tag.clone(), predicate(value)]);
        let larger = RangeFilters::new(vec![predicate(reserved), tag.clone()]);
        assert!(compact.heap_size >= 4096);
        assert!(larger.heap_size > compact.heap_size);
        assert_eq!(compact, larger);

        let mut other = RangeFilters::new(vec![tag, predicate("c".to_string())]);
        other.hash = compact.hash;
        assert_ne!(compact, other);
    }

    #[test]
    fn test_selector_after_merge_changes_fingerprint() {
        let ordinary = test_scan_fingerprint(
            vec![col("k0").eq(lit("foo"))],
            vec![],
            Some(TimeSeriesRowSelector::LastRow { after_merge: false }),
            true,
            0,
        );
        let after_merge = test_scan_fingerprint(
            vec![col("k0").eq(lit("foo"))],
            vec![],
            Some(TimeSeriesRowSelector::LastRow { after_merge: true }),
            true,
            0,
        );

        assert_ne!(ordinary, after_merge);
    }

    #[test]
    fn test_true_selector_after_merge_is_preserved_by_fingerprint_transforms() {
        let normalized =
            test_scan_fingerprint(vec![col("k0").eq(lit("foo"))], vec![], None, true, 0);

        assert!(normalized.time_filters().is_empty());

        let fingerprint = test_scan_fingerprint(
            vec![col("k0").eq(lit("foo"))],
            vec![col("ts").gt_eq(ts_lit(1000))],
            Some(TimeSeriesRowSelector::LastRow { after_merge: true }),
            true,
            7,
        );

        let reset = fingerprint.without_time_filters();

        assert_eq!(reset.read_columns(), fingerprint.read_columns());
        assert_eq!(reset.read_column_types(), fingerprint.read_column_types());
        assert_eq!(reset.filters(), fingerprint.filters());
        assert!(reset.time_filters().is_empty());
        assert_eq!(reset.series_row_selector, fingerprint.series_row_selector);
        assert_eq!(
            fingerprint.series_row_selector,
            Some(TimeSeriesRowSelector::LastRow { after_merge: true })
        );
        assert_eq!(reset.append_mode, fingerprint.append_mode);
        assert_eq!(reset.filter_deleted, fingerprint.filter_deleted);
        assert_eq!(reset.merge_mode, fingerprint.merge_mode);
        assert_eq!(
            reset.partition_expr_version,
            fingerprint.partition_expr_version
        );
    }

    fn test_schema() -> Arc<datatypes::arrow::datatypes::Schema> {
        use datatypes::arrow::datatypes::{DataType as ArrowDataType, Field, Schema};

        Arc::new(Schema::new(vec![Field::new(
            "value",
            ArrowDataType::Int64,
            false,
        )]))
    }

    fn make_batch(values: &[i64]) -> RecordBatch {
        use datatypes::arrow::array::Int64Array;

        RecordBatch::try_new(
            test_schema(),
            vec![Arc::new(Int64Array::from(values.to_vec()))],
        )
        .unwrap()
    }

    fn make_large_binary_batch(rows: usize, bytes_per_row: usize) -> RecordBatch {
        use datatypes::arrow::array::BinaryArray;
        use datatypes::arrow::datatypes::{DataType as ArrowDataType, Field, Schema};

        let schema = Arc::new(Schema::new(vec![Field::new(
            "value",
            ArrowDataType::Binary,
            false,
        )]));
        let payloads: Vec<_> = (0..rows)
            .map(|i| vec![(i % 256) as u8; bytes_per_row])
            .collect();
        let values = payloads.iter().map(Vec::as_slice).collect::<Vec<_>>();

        RecordBatch::try_new(schema, vec![Arc::new(BinaryArray::from_vec(values))]).unwrap()
    }

    fn source_stream(batches: Vec<RecordBatch>) -> BoxedRecordBatchStream {
        Box::pin(futures::stream::iter(batches.into_iter().map(Ok)))
    }

    async fn wait_cached(
        strategy: &CacheStrategy,
        key: &RangeScanCacheKey,
    ) -> Arc<RangeScanCacheValue> {
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                if let Some(value) = strategy.get_range_result(key) {
                    return value;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("range result was not published")
    }

    #[tokio::test]
    async fn test_merged_key_covers_files_and_snapshot_independently_of_order() {
        let (context, range) = new_stream_context(
            vec![col("k0").eq(lit("a"))],
            None,
            (
                Timestamp::new_millisecond(0),
                Timestamp::new_millisecond(10),
            ),
        )
        .await;
        let mut context = Arc::new(context);
        let first = build_range_cache_key(&context, &range, None).unwrap();
        let file = sst_file_handle_with_file_id(FileId::random(), 0, 10);
        Arc::get_mut(&mut context).unwrap().input.files.push(file);
        Arc::get_mut(&mut context).unwrap().ranges[0]
            .indices
            .push(SourceIndex {
                index: 1,
                num_row_groups: 1,
            });
        Arc::get_mut(&mut context).unwrap().ranges[0]
            .row_group_indices
            .push(RowGroupIndex {
                index: 1,
                row_group_index: -1,
            });
        let whole = build_range_cache_key(&context, &range, None).unwrap();
        assert_eq!(whole.row_groups.len(), 2);
        assert!(
            whole
                .row_groups
                .iter()
                .any(|(_, row_group)| *row_group == -1)
        );
        assert_ne!(first, whole);
        Arc::get_mut(&mut context).unwrap().ranges[0]
            .row_group_indices
            .swap(0, 1);
        let reordered = build_range_cache_key(&context, &range, None).unwrap();
        assert_eq!(whole, reordered);
        Arc::get_mut(&mut context).unwrap().input.snapshot_sequence = Some(42);
        let snapshot = build_range_cache_key(&context, &range, None).unwrap();
        assert_ne!(snapshot, reordered);
        assert_eq!(snapshot.scan.stage, RangeScanStage::Data);
        let sources = snapshot.scan.file_reads.as_ref().unwrap();
        assert_eq!(sources.len(), 2);
        assert!(
            sources
                .iter()
                .all(|source| source.snapshot_sequence == Some(42))
        );

        // The same file read at its own sequences and at the import sequence.
        Arc::get_mut(&mut context).unwrap().input.snapshot_sequence = None;
        let bounds = [(
            Timestamp::new_millisecond(0),
            Timestamp::new_millisecond(100),
        )];
        let keys = [false, true].map(|inherits_source_sequence| {
            let input = &mut Arc::get_mut(&mut context).unwrap().input;
            let file = input.files.last_mut().unwrap();
            let mut meta = file.meta_ref().clone();
            meta.sequence = NonZeroU64::new(5);
            meta.inherits_source_sequence = inherits_source_sequence;
            *file = file.with_updated_index(meta);
            let rows = context.time_range_fingerprints(&bounds);
            assert!(matches!(rows[0], TimeRangeRows::Fingerprint(_)));
            (rows, build_range_cache_key(&context, &range, None).unwrap())
        });
        assert_ne!(keys[0].0, keys[1].0);
        assert_ne!(keys[0].1, keys[1].1);
    }

    fn new_partition_pruner(
        context: &Arc<StreamContext>,
        range: &PartitionRange,
    ) -> Arc<PartitionPruner> {
        let pruner = Arc::new(Pruner::new(context.clone(), 1));
        pruner.add_partition_ranges(std::slice::from_ref(range));
        Arc::new(PartitionPruner::new(pruner, std::slice::from_ref(range)))
    }

    async fn sst_range_stream(
        context: &Arc<StreamContext>,
        range: &PartitionRange,
        metrics: &PartitionMetrics,
        partition: Arc<PartitionPruner>,
        semaphore: Option<Arc<tokio::sync::Semaphore>>,
    ) -> BoxedRecordBatchStream {
        crate::read::seq_scan::SeqScan::build_flat_partition_range_read(
            context,
            range,
            crate::read::seq_scan::FlatReadMode::Sequential,
            metrics,
            partition,
            semaphore.clone(),
            semaphore,
        )
        .await
        .unwrap()
        .0
    }

    fn u64_values(batches: &[RecordBatch], name: &str) -> Vec<Option<u64>> {
        batches
            .iter()
            .flat_map(|batch| {
                batch
                    .column_by_name(name)
                    .unwrap()
                    .as_any()
                    .downcast_ref::<datatypes::arrow::array::UInt64Array>()
                    .unwrap()
                    .iter()
            })
            .collect()
    }

    async fn write_overlapping_sst_files(
        env: &SchedulerEnv,
    ) -> (
        store_api::metadata::RegionMetadataRef,
        Vec<crate::sst::file::FileHandle>,
    ) {
        use datatypes::arrow::array::UInt64Array;
        use parquet::arrow::ArrowWriter;
        use parquet::file::metadata::KeyValue;
        use parquet::file::properties::WriterProperties;
        use store_api::region_request::PathType;

        use crate::sst::file::{FileHandle, FileMeta};
        use crate::sst::parquet::PARQUET_METADATA_KEY;
        use crate::test_util::sst_util::{
            new_record_batch_with_custom_sequence, sst_region_metadata,
        };

        let metadata = Arc::new(sst_region_metadata());
        let mut files = Vec::new();
        for sequence in [1, 2] {
            let props = WriterProperties::builder()
                .set_key_value_metadata(Some(vec![KeyValue::new(
                    PARQUET_METADATA_KEY.to_string(),
                    metadata.to_json().unwrap(),
                )]))
                .build();
            let first = new_record_batch_with_custom_sequence(&["a", "x"], 0, 2, sequence);
            let mut bytes = Vec::new();
            let mut writer = ArrowWriter::try_new(&mut bytes, first.schema(), Some(props)).unwrap();
            for start in [0, 2] {
                let batch =
                    new_record_batch_with_custom_sequence(&["a", "x"], start, start + 2, sequence);
                let mut columns = batch.columns().to_vec();
                columns[2] = Arc::new(UInt64Array::from(vec![
                    sequence * 100 + start as u64,
                    sequence * 100 + start as u64 + 1,
                ]));
                writer
                    .write(&RecordBatch::try_new(batch.schema(), columns).unwrap())
                    .unwrap();
                writer.flush().unwrap();
            }
            writer.close().unwrap();
            let file = FileHandle::new(
                FileMeta {
                    region_id: metadata.region_id,
                    file_id: FileId::random(),
                    time_range: (Timestamp::new_millisecond(0), Timestamp::new_millisecond(3)),
                    file_size: bytes.len() as u64,
                    num_rows: 4,
                    num_row_groups: 2,
                    preserve_row_sequence: true,
                    ..Default::default()
                },
                crate::test_util::new_noop_file_purger(),
            );
            env.access_layer
                .object_store()
                .write(&file.file_path("", PathType::Bare), bytes)
                .await
                .unwrap();
            files.push(file);
        }
        (metadata, files)
    }

    #[tokio::test]
    async fn test_range_cache_keeps_cross_sst_dedup_and_task_membership() {
        use store_api::storage::consts::SEQUENCE_COLUMN_NAME;

        for capacity in [0, 1024, 1024 * 1024] {
            let env = SchedulerEnv::new().await;
            let (metadata, files) = write_overlapping_sst_files(&env).await;
            let strategy = CacheStrategy::EnableAll(Arc::new(
                CacheManager::builder()
                    .range_result_cache_size(capacity)
                    .build(),
            ));
            for (case, (max_sequence, last_row)) in [
                (1, false),
                (2, false),
                (1, false),
                (2, true),
                (2, false),
                (1, true),
            ]
            .into_iter()
            .enumerate()
            {
                let mapper =
                    FlatProjectionMapper::new(&metadata, 0..metadata.column_metadatas.len())
                        .unwrap();
                let input = ScanInput::builder(env.access_layer.clone(), mapper)
                    .with_files(files.clone())
                    .with_cache(strategy.clone())
                    .with_append_mode(false)
                    .with_predicate(
                        PredicateGroup::new(&metadata, &[col("tag_0").eq(lit("a"))]).unwrap(),
                    )
                    .with_batch_size(1)
                    .with_snapshot_sequence(Some(max_sequence))
                    .with_series_row_selector(
                        last_row.then_some(TimeSeriesRowSelector::LastRow { after_merge: true }),
                    )
                    .with_sequence_range(Some(SequenceRange::GtLtEq {
                        min: 0,
                        max: max_sequence,
                    }))
                    .build();
                let context = Arc::new(StreamContext::seq_scan_ctx(input));
                assert_eq!(context.ranges.len(), 1);
                assert_eq!(context.ranges[0].row_group_indices.len(), 2);
                let range = context.ranges[0].new_partition_range(0);
                let (_, metrics) = test_cache_context(&strategy);
                for run in 0..2 {
                    let partition = new_partition_pruner(&context, &range);
                    let semaphore = Arc::new(tokio::sync::Semaphore::new(1));
                    let batches = tokio::time::timeout(std::time::Duration::from_secs(5), async {
                        let mut stream = sst_range_stream(
                            &context,
                            &range,
                            &metrics,
                            partition,
                            Some(semaphore.clone()),
                        )
                        .await;
                        // The first scan at snapshot 2 has no completed cache entry.
                        if capacity > 0 && case == 1 && run == 0 {
                            assert!(build_range_cache_key(&context, &range, None).is_some());
                            let (_, follower_metrics) = test_cache_context(&strategy);
                            let follower = sst_range_stream(
                                &context,
                                &range,
                                &follower_metrics,
                                new_partition_pruner(&context, &range),
                                Some(semaphore.clone()),
                            )
                            .await;
                            let first = stream.try_next().await.unwrap().unwrap();
                            assert!(first.num_rows() < 4);
                            drop(stream);
                            let batches = follower.try_collect::<Vec<_>>().await.unwrap();
                            assert!(batches.len() > 1);
                            assert_eq!(batches.first().unwrap(), &first);
                            assert_eq!(semaphore.available_permits(), 1);
                            let owner: serde_json::Value =
                                serde_json::from_str(&format!("{metrics:?}")).unwrap();
                            let follower: serde_json::Value =
                                serde_json::from_str(&format!("{follower_metrics:?}")).unwrap();
                            assert!(owner["metrics"]["num_file_ranges"].as_u64().unwrap() > 0);
                            assert_eq!(follower["metrics"]["num_file_ranges"], 0);
                            batches
                        } else {
                            stream.try_collect::<Vec<_>>().await.unwrap()
                        }
                    })
                    .await
                    .unwrap();
                    assert!(
                        u64_values(&batches, SEQUENCE_COLUMN_NAME)
                            .iter()
                            .all(|sequence| *sequence == Some(max_sequence))
                    );
                    let values = u64_values(&batches, "field_0")
                        .into_iter()
                        .map(Option::unwrap)
                        .collect::<Vec<_>>();
                    let expected = if last_row {
                        vec![max_sequence * 100 + 3]
                    } else {
                        (0..4).map(|offset| max_sequence * 100 + offset).collect()
                    };
                    assert_eq!(values, expected);
                }
                if capacity > 1024 {
                    let key = build_range_cache_key(&context, &range, None).unwrap();
                    let value = wait_cached(&strategy, &key).await;
                    assert!(value.cached_batches().next().is_some());
                }
            }
        }
    }

    /// What one query observed while reading partition ranges.
    #[derive(Debug, PartialEq)]
    struct RangeScanStats {
        rows: u64,
        cache_hits: u64,
        cache_misses: u64,
        /// File builders that had to load metadata and prune a file.
        builder_misses: u64,
    }

    /// Reads the ranges of a single file in order with a new pruner, as one query does.
    async fn scan_file_ranges(
        context: &Arc<StreamContext>,
        ranges: &[PartitionRange],
    ) -> RangeScanStats {
        let pruner = Arc::new(Pruner::new(context.clone(), 1));
        pruner.add_partition_ranges(ranges);
        let partition = Arc::new(PartitionPruner::new(pruner.clone(), ranges));
        let (_, metrics) = test_cache_context(&test_cache_strategy());
        let mut rows = 0;
        for (i, range) in ranges.iter().enumerate() {
            let stream = sst_range_stream(context, range, &metrics, partition.clone(), None).await;
            assert_eq!(ranges.len() - i - 1, pruner.test_remaining_ranges(0));
            let batches: Vec<_> = stream.try_collect().await.unwrap();
            rows += batches.iter().map(|batch| batch.num_rows()).sum::<usize>();
        }
        assert!(!pruner.test_has_builder(0));

        let metrics: serde_json::Value = serde_json::from_str(&format!("{metrics:?}")).unwrap();
        let metric = |name: &str| metrics["metrics"][name].as_u64().unwrap_or(0);
        RangeScanStats {
            rows: rows as u64,
            cache_hits: metric("range_cache_hit"),
            cache_misses: metric("range_cache_miss"),
            builder_misses: metric("pruner_cache_miss"),
        }
    }

    /// Returns a scan with a new cache over one file, whose two row groups cover the
    /// timestamps [0, 1] and [2, 3].
    async fn new_file_scan(
        env: &SchedulerEnv,
        min_ts: i64,
        read_policy: ScanReadPolicy,
    ) -> (Arc<StreamContext>, [PartitionRange; 2]) {
        let (metadata, mut files) = write_overlapping_sst_files(env).await;
        files.truncate(1);
        let mapper =
            FlatProjectionMapper::new(&metadata, 0..metadata.column_metadatas.len()).unwrap();
        let filters = [col("tag_0").eq(lit("a")), col("ts").gt_eq(ts_lit(min_ts))];
        let input = ScanInput::builder(env.access_layer.clone(), mapper)
            .with_files(files)
            .with_cache(test_cache_strategy())
            .with_predicate(PredicateGroup::new(&metadata, &filters).unwrap())
            .with_read_policy(read_policy)
            .build();
        let context = Arc::new(StreamContext::seq_scan_ctx(input));
        let ranges = context.partition_ranges().try_into().unwrap();
        (context, ranges)
    }

    #[rstest::rstest]
    #[case(false)]
    #[case(true)]
    #[tokio::test]
    async fn test_range_cache_distinguishes_equal_display_in_lists(#[case] matching_first: bool) {
        let env = SchedulerEnv::new().await;
        let (metadata, files) = write_overlapping_sst_files(&env).await;
        // One literal contains the delimiter used by Display between two values.
        let separator = "\"), Utf8(\"";
        let tag = col("tag_0");
        let miss = tag
            .clone()
            .in_list(vec![lit(format!("a{separator}b")), lit("c")], false);
        let hit = tag.in_list(vec![lit("a"), lit(format!("b{separator}c"))], false);
        assert_ne!(miss, hit);
        assert_eq!(miss.to_string(), hit.to_string());

        // Only the range cache is enabled. The first group has two rows with tag_0 = 'a'.
        let strategy = test_cache_strategy();
        for matches in [matching_first, !matching_first] {
            let expr = if matches { &hit } else { &miss };
            let mapper =
                FlatProjectionMapper::new(&metadata, 0..metadata.column_metadatas.len()).unwrap();
            let input = ScanInput::builder(env.access_layer.clone(), mapper)
                .with_files(vec![files[0].clone()])
                .with_cache(strategy.clone())
                .with_predicate(PredicateGroup::new(&metadata, std::slice::from_ref(expr)).unwrap())
                .build();
            let context = Arc::new(StreamContext::seq_scan_ctx(input));
            let range = context.ranges[0].new_partition_range(0);
            let key = build_range_cache_key(&context, &range, None).unwrap();
            let ranges = std::slice::from_ref(&range);
            let cold = scan_file_ranges(&context, ranges).await;
            assert_eq!(cold.rows, if matches { 2 } else { 0 });
            assert_eq!((cold.cache_hits, cold.cache_misses), (0, 1));
            wait_cached(&strategy, &key).await;
            let warm = scan_file_ranges(&context, ranges).await;
            assert_eq!(cold.rows, warm.rows);
            assert_eq!((warm.cache_hits, warm.cache_misses), (1, 0));
        }
    }

    fn range_cache_generation(context: &StreamContext) -> u64 {
        let (CacheStrategy::EnableAll(manager) | CacheStrategy::BulkOnce(manager)) =
            &context.input.cache_strategy
        else {
            unreachable!("the scan has a cache manager");
        };
        let strategy = CacheStrategy::EnableAll(manager.clone());
        strategy.range_result_cache().unwrap().generation()
    }

    #[tokio::test]
    async fn dynamic_scan_reuses_static_ranges_without_publishing_misses() {
        use datafusion::physical_plan::expressions::{
            DynamicFilterPhysicalExpr, binary as physical_binary, col as physical_col,
            lit as physical_lit,
        };
        use datafusion_expr::Operator;

        let env = SchedulerEnv::new().await;
        let (context, ranges) = new_file_scan(&env, 0, ScanReadPolicy::Default).await;
        use crate::read::seq_scan::read_ahead_across_ranges;
        assert!(!read_ahead_across_ranges(&context));
        let predicates = context.input.predicate_group();
        // A selective predicate on the value column. It cannot prune the file at the
        // manifest and keeps the second row group, so both ranges reach their cache
        // lookup instead of being skipped before it.
        let schema = context.input.region_metadata().schema.arrow_schema();
        let selective = physical_binary(
            physical_col("field_0", schema.as_ref()).unwrap(),
            Operator::GtEq,
            physical_lit(102u64),
            schema.as_ref(),
        )
        .unwrap();
        let filter = Arc::new(DynamicFilterPhysicalExpr::new(vec![], selective));
        assert!(predicates.add_dyn_filters(vec![filter.clone()]));
        assert!(read_ahead_across_ranges(&context));
        let generation = range_cache_generation(&context);
        let cold = scan_file_ranges(&context, &ranges).await;
        assert_eq!(0, cold.cache_hits);
        // Both ranges miss in `read_only` and read the SSTs without publishing.
        assert_eq!(2, cold.cache_misses);
        assert_eq!(2, cold.rows);
        assert_eq!(1, cold.builder_misses);
        assert_eq!(generation, range_cache_generation(&context));

        let retired = context.clone();
        let mut context = context;
        StreamContext::reset_execution(&mut context);
        // A detached task reaching admission after reset must bypass even a cold cache.
        let late = scan_file_ranges(&retired, &ranges).await;
        assert_eq!((0, 0), (late.cache_hits, late.cache_misses));
        assert_eq!(4, scan_file_ranges(&context, &ranges).await.rows);
        for range in &ranges {
            let key = build_range_cache_key(&context, range, None).unwrap();
            wait_cached(&context.input.cache_strategy, &key).await;
        }
        StreamContext::reset_execution(&mut context);
        let predicates = context.input.predicate_group();
        filter.update(physical_lit(true)).unwrap();
        assert!(predicates.add_dyn_filters(vec![filter]));
        let warm = scan_file_ranges(&context, &ranges).await;
        assert_eq!(2, warm.cache_hits);
        assert_eq!(0, warm.builder_misses);
        // At this layer the full static batches precede the live output filter.
        assert_eq!(4, warm.rows);
    }

    #[tokio::test]
    async fn test_pruned_range_found_by_a_miss_is_cached() {
        let env = SchedulerEnv::new().await;
        let (context, [pruned, kept]) = new_file_scan(&env, 2, ScanReadPolicy::Default).await;
        let first = scan_file_ranges(&context, &[pruned, kept]).await;
        assert_eq!(
            RangeScanStats {
                rows: 2,
                cache_hits: 0,
                cache_misses: 2,
                builder_misses: 1,
            },
            first
        );
        let strategy = &context.input.cache_strategy;
        let pruned_key = build_range_cache_key(&context, &pruned, None).unwrap();
        let kept_key = build_range_cache_key(&context, &kept, None).unwrap();
        assert!(
            wait_cached(strategy, &pruned_key)
                .await
                .cached_batches()
                .next()
                .is_none()
        );
        wait_cached(strategy, &kept_key).await;

        let second = scan_file_ranges(&context, &[pruned, kept]).await;
        assert_eq!(
            RangeScanStats {
                rows: 2,
                cache_hits: 2,
                cache_misses: 0,
                builder_misses: 0,
            },
            second
        );
    }

    #[tokio::test]
    async fn test_known_pruned_ranges_skip_range_cache_lookup() {
        let env = SchedulerEnv::new().await;
        // Reading the kept row group leaves a ready file builder that prunes the other one.
        let (context, [pruned, kept]) = new_file_scan(&env, 2, ScanReadPolicy::Default).await;
        let stats = scan_file_ranges(&context, &[kept, pruned]).await;
        assert_eq!(
            RangeScanStats {
                rows: 2,
                cache_hits: 0,
                cache_misses: 1,
                builder_misses: 1,
            },
            stats
        );
        let pruned_key = build_range_cache_key(&context, &pruned, None).unwrap();
        let kept_key = build_range_cache_key(&context, &kept, None).unwrap();
        let strategy = &context.input.cache_strategy;
        wait_cached(strategy, &kept_key).await;
        assert!(strategy.get_range_result(&pruned_key).is_none());
        assert_eq!(2, range_cache_generation(&context));

        // The manifest prunes the whole file.
        let (context, ranges) = new_file_scan(&env, 100, ScanReadPolicy::Default).await;
        let stats = scan_file_ranges(&context, &ranges).await;
        assert_eq!(
            RangeScanStats {
                rows: 0,
                cache_hits: 0,
                cache_misses: 0,
                builder_misses: 0,
            },
            stats
        );
        assert_eq!(0, range_cache_generation(&context));
    }

    #[tokio::test]
    async fn test_cache_hit_releases_file_builder_of_pruned_range() {
        let env = SchedulerEnv::new().await;
        let (context, [pruned, kept]) = new_file_scan(&env, 2, ScanReadPolicy::Default).await;
        scan_file_ranges(&context, &[kept]).await;
        let kept_key = build_range_cache_key(&context, &kept, None).unwrap();
        wait_cached(&context.input.cache_strategy, &kept_key).await;

        // The pruned row group misses and builds the file builder, then the kept one hits.
        // scan_file_ranges() checks that the hit releases the builder.
        let stats = scan_file_ranges(&context, &[pruned, kept]).await;
        assert_eq!(
            RangeScanStats {
                rows: 2,
                cache_hits: 1,
                cache_misses: 1,
                builder_misses: 1,
            },
            stats
        );
    }

    #[tokio::test]
    async fn test_shared_load_follower_releases_its_file_ranges() {
        let env = SchedulerEnv::new().await;
        let (context, [_, kept]) = new_file_scan(&env, 2, ScanReadPolicy::Default).await;
        let (_, metrics) = test_cache_context(&test_cache_strategy());
        let ranges = [kept, kept];
        let pruner = Arc::new(Pruner::new(context.clone(), 1));
        pruner.add_partition_ranges(&ranges);
        let partition = Arc::new(PartitionPruner::new(pruner.clone(), &ranges));

        let owner = sst_range_stream(&context, &kept, &metrics, partition.clone(), None).await;
        assert_eq!(1, pruner.test_remaining_ranges(0));
        assert!(pruner.test_has_builder(0));
        let follower = sst_range_stream(&context, &kept, &metrics, partition, None).await;
        assert_eq!(1, range_cache_generation(&context));
        assert_eq!(0, pruner.test_remaining_ranges(0));
        assert!(!pruner.test_has_builder(0));

        let owner: Vec<_> = owner.try_collect().await.unwrap();
        let follower: Vec<_> = follower.try_collect().await.unwrap();
        assert_eq!(owner, follower);
    }

    #[tokio::test]
    async fn test_bulk_once_ranges_bypass_range_cache() {
        let env = SchedulerEnv::new().await;
        let (context, ranges) = new_file_scan(&env, 2, ScanReadPolicy::BulkOnce).await;
        assert!(context.input.scan_fingerprint().is_none());
        for _ in 0..2 {
            let stats = scan_file_ranges(&context, &ranges).await;
            assert_eq!(
                RangeScanStats {
                    rows: 2,
                    cache_hits: 0,
                    cache_misses: 0,
                    builder_misses: 1,
                },
                stats
            );
        }
        assert_eq!(0, range_cache_generation(&context));
    }

    fn range_cache_strategy(capacity: u64) -> CacheStrategy {
        CacheStrategy::EnableAll(Arc::new(
            CacheManager::builder()
                .range_result_cache_size(capacity)
                .build(),
        ))
    }

    #[tokio::test]
    async fn test_shared_slices_compact_before_budget_fallback() {
        for (capacity, count) in [(64 * 1024, 16), (16 * 1024 * 1024, 128)] {
            let strategy = range_cache_strategy(capacity);
            let (key, metrics) = test_cache_context(&strategy);
            let backing = make_large_binary_batch(1024, 256);
            let mut batches: Vec<_> = (0..count).map(|i| backing.slice(i, 1)).collect();
            batches.insert(count / 2, backing.slice(count / 2, 0));
            let input = batches.clone();
            let (mut owner, _) =
                get_or_load_range_result(&strategy, key.clone(), &metrics, || async {
                    Ok((source_stream(input), 1))
                })
                .await
                .unwrap();
            let (slow, _) = get_or_load_range_result(&strategy, key.clone(), &metrics, || async {
                panic!("reader must share sliced source")
            })
            .await
            .unwrap();
            for expected in &batches[..count * 3 / 4] {
                assert_eq!(&owner.try_next().await.unwrap().unwrap(), expected);
            }
            let (late, _) = get_or_load_range_result(&strategy, key.clone(), &metrics, || async {
                panic!("compacted source must still admit readers")
            })
            .await
            .unwrap();
            drop(owner);
            assert_eq!(slow.try_collect::<Vec<_>>().await.unwrap(), batches);
            assert_eq!(late.try_collect::<Vec<_>>().await.unwrap(), batches);
            let value = wait_cached(&strategy, &key).await;
            assert!(value.estimated_size() < 64 * 1024);
            assert_eq!(
                get_or_load_range_result(&strategy, key.clone(), &metrics, || async {
                    panic!("cached result")
                })
                .await
                .unwrap()
                .0
                .try_collect::<Vec<_>>()
                .await
                .unwrap(),
                batches
            );
        }
    }

    #[tokio::test]
    async fn test_failed_shared_stream_does_not_poison_a_later_request() {
        let strategy = test_cache_strategy();
        let (key, metrics) = test_cache_context(&strategy);
        let (mut failed, _) =
            get_or_load_range_result(&strategy, key.clone(), &metrics, || async {
                let source = futures::stream::iter(vec![
                    Ok(make_batch(&[7])),
                    Err(crate::error::UnexpectedSnafu {
                        reason: "transient source error",
                    }
                    .build()),
                ]);
                Ok((Box::pin(source) as BoxedRecordBatchStream, 3))
            })
            .await
            .unwrap();
        // Keep a second reader alive so the failed generation remains registered.
        let (mut existing, _) =
            get_or_load_range_result(&strategy, key.clone(), &metrics, || async {
                panic!("existing reader must share the source")
            })
            .await
            .unwrap();
        assert_eq!(failed.try_next().await.unwrap().unwrap(), make_batch(&[7]));
        let error = failed.try_next().await.unwrap_err();
        let crate::error::Error::LoadRangeResult { source, .. } = error else {
            panic!("expected shared source error, got {error:?}");
        };
        assert!(
            matches!(source.as_ref(), crate::error::Error::Unexpected { reason, .. }
            if reason == "transient source error")
        );
        let expected = make_batch(&[1, 2, 3]);
        // The failed source is still pinned by the existing reader. The retry opens its
        // own ordinary stream when the failed source refuses new subscribers.
        let (retry, _) = get_or_load_range_result(&strategy, key, &metrics, || async {
            Ok((source_stream(vec![expected.clone()]), 3))
        })
        .await
        .unwrap();
        assert_eq!(retry.try_collect::<Vec<_>>().await.unwrap(), vec![expected]);
        assert_eq!(
            existing.try_next().await.unwrap().unwrap(),
            make_batch(&[7])
        );
        let error = existing.try_next().await.unwrap_err();
        let crate::error::Error::LoadRangeResult { source, .. } = error else {
            panic!("expected shared source error, got {error:?}");
        };
        assert!(
            matches!(source.as_ref(), crate::error::Error::Unexpected { reason, .. }
            if reason == "transient source error")
        );
    }

    #[tokio::test]
    async fn test_shared_ranges_build_once_before_consumers_poll() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::time::Duration;

        for enabled in [false, true] {
            let strategy = range_cache_strategy(if enabled { 1024 * 1024 } else { 0 });
            let (key, metrics) = test_cache_context(&strategy);
            let builds = AtomicUsize::new(0);
            let gate = Arc::new(tokio::sync::Semaphore::new(0));
            let produced = Arc::new(AtomicUsize::new(0));
            let expected: Vec<_> = (0..32).map(|n| make_batch(&[n])).collect();
            let mut requests = (0..8)
                .map(|_| {
                    Box::pin(get_or_load_range_result(
                        &strategy,
                        key.clone(),
                        &metrics,
                        || async {
                            builds.fetch_add(1, Ordering::Relaxed);
                            let produced = produced.clone();
                            let gate = gate.clone();
                            let stream = Box::pin(try_stream! {
                                gate.acquire().await.unwrap().forget();
                                for n in 0..32 {
                                    tokio::task::yield_now().await;
                                    produced.fetch_add(1, Ordering::Relaxed);
                                    yield make_batch(&[n]);
                                }
                            });
                            Ok((stream as BoxedRecordBatchStream, 3))
                        },
                    ))
                })
                .collect::<Vec<_>>();
            // Polling all builders to completion must not require consuming any
            // returned stream, matching the series distributor's construction order.
            let streams = tokio::time::timeout(
                Duration::from_secs(5),
                futures::future::join_all(&mut requests),
            )
            .await
            .unwrap();
            assert_eq!(builds.load(Ordering::Relaxed), if enabled { 1 } else { 8 });
            gate.add_permits(8);
            let results = futures::future::join_all(
                streams
                    .into_iter()
                    .map(|stream| stream.unwrap().0.try_collect::<Vec<_>>()),
            )
            .await;
            for result in results {
                assert_eq!(result.unwrap(), expected);
            }
            assert_eq!(
                produced.load(Ordering::Relaxed),
                if enabled { 32 } else { 256 }
            );
        }
    }

    #[tokio::test]
    async fn test_oversized_shared_range_keeps_existing_readers_and_declines_new_readers() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let reads = Arc::new(AtomicUsize::new(0));
        let count = reads.clone();
        let strategy = range_cache_strategy(1024);
        let (key, metrics) = test_cache_context(&strategy);
        let expected = vec![
            make_batch(&[1]),
            make_batch(&[2, 3]),
            make_batch(&vec![5; 256]),
            make_batch(&[4]),
        ];
        let input = expected.clone();
        let (mut owner, _) = get_or_load_range_result(&strategy, key.clone(), &metrics, || async {
            let source = futures::stream::iter(input.into_iter().map(move |batch| {
                count.fetch_add(1, Ordering::Relaxed);
                Ok(batch)
            }));
            Ok((Box::pin(source) as BoxedRecordBatchStream, 1))
        })
        .await
        .unwrap();
        assert_eq!(reads.load(Ordering::Relaxed), 0);
        let limiter = strategy.range_result_cache().unwrap().retention_memory();
        assert_eq!(limiter.available_permits(), 1);
        assert!(strategy.get_range_result(&key).is_none());
        let (mut follower, _) =
            get_or_load_range_result(&strategy, key.clone(), &metrics, || async {
                panic!("existing follower must share")
            })
            .await
            .unwrap();
        assert_eq!(owner.try_next().await.unwrap().unwrap(), expected[0]);
        assert_eq!(owner.try_next().await.unwrap().unwrap(), expected[1]);
        assert_eq!(owner.try_next().await.unwrap().unwrap(), expected[2]);
        let (late, _) = get_or_load_range_result(&strategy, key.clone(), &metrics, || async {
            Ok((source_stream(vec![make_batch(&[9])]), 1))
        })
        .await
        .unwrap();
        assert_eq!(
            late.try_collect::<Vec<_>>().await.unwrap(),
            vec![make_batch(&[9])]
        );
        // The first two batch views share one compacted allocation reservation.
        assert_eq!(limiter.available_permits(), 0);
        assert_eq!(follower.try_next().await.unwrap().unwrap(), expected[0]);
        assert_eq!(limiter.available_permits(), 0);
        assert_eq!(follower.try_next().await.unwrap().unwrap(), expected[1]);
        assert_eq!(limiter.available_permits(), 1);
        assert_eq!(
            follower.try_collect::<Vec<_>>().await.unwrap(),
            expected[2..]
        );
        assert_eq!(
            owner.try_collect::<Vec<_>>().await.unwrap(),
            vec![make_batch(&[4])]
        );
        assert!(strategy.get_range_result(&key).is_none());
        assert_eq!(reads.load(Ordering::Relaxed), 4);
        assert_eq!(limiter.available_permits(), 1);
        let (retry, _) = get_or_load_range_result(&strategy, key.clone(), &metrics, || async {
            Ok((source_stream(vec![]), 1))
        })
        .await
        .unwrap();
        assert!(retry.try_collect::<Vec<_>>().await.unwrap().is_empty());
        wait_cached(&strategy, &key).await;
    }

    #[tokio::test]
    async fn test_dropping_reader_releases_unpolled_or_pending_source() {
        for polled in [false, true] {
            let strategy = test_cache_strategy();
            let (key, metrics) = test_cache_context(&strategy);
            let source_gate = Arc::new(tokio::sync::Semaphore::new(1));
            let permit = source_gate.clone().acquire_owned().await.unwrap();
            let (mut stream, _) =
                get_or_load_range_result(&strategy, key.clone(), &metrics, || async {
                    let source = Box::pin(try_stream! {
                        let _permit = permit;
                        std::future::pending::<()>().await;
                        yield make_batch(&[1]);
                    });
                    Ok((source as BoxedRecordBatchStream, 1))
                })
                .await
                .unwrap();
            assert_eq!(source_gate.available_permits(), 0);
            if polled {
                let next = stream.try_next();
                tokio::pin!(next);
                assert!(futures::poll!(&mut next).is_pending());
            }
            assert_eq!(source_gate.available_permits(), 0);
            drop(stream);
            assert_eq!(source_gate.available_permits(), 1);
            assert!(strategy.get_range_result(&key).is_none());
            let (retry, _) = get_or_load_range_result(&strategy, key, &metrics, || async {
                Ok((source_stream(vec![make_batch(&[2])]), 1))
            })
            .await
            .unwrap();
            assert_eq!(
                retry.try_collect::<Vec<_>>().await.unwrap(),
                vec![make_batch(&[2])]
            );
        }
    }

    #[tokio::test]
    async fn test_cancelling_initial_reader_preserves_followers_and_releases_memory() {
        let strategy = test_cache_strategy();
        let (key, metrics) = test_cache_context(&strategy);
        let limiter = strategy.range_result_cache().unwrap().retention_memory();
        let initial = limiter.available_permits();
        let gate = Arc::new(tokio::sync::Notify::new());
        let producer_gate = gate.clone();
        let (mut owner, _) = get_or_load_range_result(&strategy, key.clone(), &metrics, || async {
            let source = Box::pin(try_stream! {
                yield make_batch(&[1]);
                producer_gate.notified().await;
                yield make_batch(&[2]);
            });
            Ok((source as BoxedRecordBatchStream, 1))
        })
        .await
        .unwrap();
        let (mut follower, _) =
            get_or_load_range_result(&strategy, key.clone(), &metrics, || async {
                panic!("follower must share")
            })
            .await
            .unwrap();
        assert_eq!(limiter.available_permits(), initial);
        assert_eq!(owner.try_next().await.unwrap().unwrap(), make_batch(&[1]));
        assert!(limiter.available_permits() < initial);
        drop(owner);
        assert_eq!(
            follower.try_next().await.unwrap().unwrap(),
            make_batch(&[1])
        );
        gate.notify_one();
        assert_eq!(
            follower.try_next().await.unwrap().unwrap(),
            make_batch(&[2])
        );
        // Stop before EOF: unfinished results must not be cached.
        drop(follower);
        assert_eq!(limiter.available_permits(), initial);
        assert!(strategy.get_range_result(&key).is_none());
    }

    #[tokio::test]
    async fn test_completed_stream_does_not_wait_for_cache_compaction() {
        let strategy = test_cache_strategy();
        let (key, metrics) = test_cache_context(&strategy);
        let limiter = strategy.range_concat_memory().unwrap();
        let permit = limiter
            .acquire(limiter.available_permits() * limiter.permit_bytes())
            .await
            .unwrap();
        let expected = vec![make_batch(&[1]), make_batch(&[2])];
        let input = expected.clone();
        let (stream, _) = get_or_load_range_result(&strategy, key.clone(), &metrics, || async {
            Ok((source_stream(input), 1))
        })
        .await
        .unwrap();
        assert_eq!(stream.try_collect::<Vec<_>>().await.unwrap(), expected);
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while limiter.waited_acquires() == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("background compaction did not reach its memory wait");
        assert!(strategy.get_range_result(&key).is_none());
        let (joined, _) = get_or_load_range_result(&strategy, key.clone(), &metrics, || async {
            panic!("finalizing scan must remain discoverable")
        })
        .await
        .unwrap();
        assert_eq!(joined.try_collect::<Vec<_>>().await.unwrap(), expected);
        drop(permit);
        wait_cached(&strategy, &key).await;
    }

    #[tokio::test]
    async fn test_range_load_compacts_at_thresholds_and_keeps_tail() {
        let row_batch = make_batch(&vec![1; DEFAULT_READ_BATCH_SIZE / 2 + 1]);
        // Two batches exceed the byte threshold without reaching the row threshold.
        let byte_batch = make_large_binary_batch(1024, 4097);
        assert!(byte_batch.num_rows() * 2 <= DEFAULT_READ_BATCH_SIZE);
        assert!(byte_batch.get_array_memory_size() * 2 > RANGE_CACHE_COMPACT_THRESHOLD_BYTES);
        assert!(row_batch.get_array_memory_size() * 2 < RANGE_CACHE_COMPACT_THRESHOLD_BYTES);
        for batches in [
            vec![],
            vec![make_batch(&[1, 2]), make_batch(&[3]), make_batch(&[4, 5])],
            vec![make_batch(&[1, 2, 3])],
            vec![row_batch.clone(), row_batch.clone(), row_batch],
            vec![byte_batch.clone(), byte_batch.clone(), byte_batch],
        ] {
            let input_size = batches
                .iter()
                .map(RecordBatch::get_array_memory_size)
                .sum::<usize>();
            let strategy = range_cache_strategy((input_size * 2).max(1024 * 1024) as u64);
            let (key, metrics) = test_cache_context(&strategy);
            let input = batches.clone();
            let expected_batch_size = 7;
            let (stream, batch_size) =
                get_or_load_range_result(&strategy, key.clone(), &metrics, || async move {
                    Ok((source_stream(input), expected_batch_size))
                })
                .await
                .unwrap();
            assert_eq!(batch_size, expected_batch_size);
            assert_eq!(stream.try_collect::<Vec<_>>().await.unwrap(), batches);
            let value = wait_cached(&strategy, &key).await;
            let expected_lengths = if batches.is_empty() {
                vec![]
            } else if batches.iter().map(RecordBatch::num_rows).sum::<usize>() <= 5 {
                vec![batches.iter().map(RecordBatch::num_rows).collect()]
            } else {
                vec![
                    vec![batches[0].num_rows(), batches[1].num_rows()],
                    vec![batches[2].num_rows()],
                ]
            };
            assert_eq!(
                value
                    .cached_batches()
                    .map(|(_, lengths)| lengths.to_vec())
                    .collect::<Vec<_>>(),
                expected_lengths
            );
            assert_eq!(
                value.estimated_batches_size(),
                value
                    .cached_batches()
                    .map(|(batch, _)| batch.get_array_memory_size())
                    .sum::<usize>()
            );
            let (hit, batch_size) = get_or_load_range_result(&strategy, key, &metrics, || async {
                panic!("completed range must be reused without rebuilding");
            })
            .await
            .unwrap();
            assert_eq!(batch_size, expected_batch_size);
            assert_eq!(hit.try_collect::<Vec<_>>().await.unwrap(), batches);
        }
    }
}
