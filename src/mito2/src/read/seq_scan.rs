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

//! Sequential scan.

use std::fmt;
use std::sync::Arc;
use std::time::Instant;

use async_stream::try_stream;
use common_error::ext::BoxedError;
use common_recordbatch::util::ChainedRecordBatchStream;
use common_recordbatch::{RecordBatchStreamWrapper, SendableRecordBatchStream};
use common_telemetry::tracing;
use datafusion::physical_plan::metrics::ExecutionPlanMetricsSet;
use datafusion::physical_plan::{DisplayAs, DisplayFormatType};
use datatypes::schema::SchemaRef;
use futures::{StreamExt, TryStreamExt};
use snafu::ensure;
use store_api::metadata::RegionMetadataRef;
use store_api::region_engine::{
    MetadataAggrStats, PartitionRange, PrepareRequest, QueryScanContext, RegionScanner,
    RegionScannerRef, ScanSplit, ScanSplitKind, ScannerProperties, TableScanProgress,
};
use store_api::storage::TimeSeriesRowSelector;
use tokio::sync::Semaphore;

use crate::error::{PartitionOutOfRangeSnafu, Result, TooManyFilesToReadSnafu};
use crate::metrics::{READ_SST_COUNT, SCAN_MAX_CONCURRENT_FILES};
use crate::read::flat_dedup::{FlatDedupReader, FlatLastNonNull, FlatLastRow};
use crate::read::flat_merge::FlatMergeReader;
use crate::read::key_order::{KeyOrderedRanges, last_table};
use crate::read::last_row::FlatLastRowReader;
use crate::read::pruner::{PartitionPruner, Pruner};
use crate::read::range::RangeMeta;
use crate::read::range_cache::{CachedRangeReader, build_range_cache_key, may_cache_range_results};
use crate::read::read_ahead::read_ahead_enabled;
use crate::read::scan_region::{
    ScanInput, ScanSplitPlan, StreamContext, residual_properties, split_stats, take_split,
};
use crate::read::scan_util::{
    BATCH_SIZE_THRESHOLD, MIN_COMPACTION_SPLIT_ROWS, PartitionMetrics, PartitionMetricsList,
    SplitRecordBatchStream, build_flat_file_ranges, compute_parallel_channel_size,
    prepare_flat_mem_stream, scan_flat_mem_ranges, should_split_flat_batches_for_merge,
};
use crate::read::stream::{ConvertBatchStream, ScanBatch, ScanBatchStream, spawn_compact_stream};
use crate::read::{BoxedRecordBatchStream, ScannerMetrics, scan_util};
use crate::region::options::MergeMode;
use crate::sst::parquet::DEFAULT_READ_BATCH_SIZE;

/// Selects how flat merged sources are deduplicated.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum FlatDedupMode {
    /// Deduplicate non-append scans by the configured merge mode.
    Default,
    /// Skip deduplication because every source is already resolved.
    Skip,
    /// Deduplicate append raw series rows by highest sequence, dropping deletes.
    AppendLastRow,
}

/// Describes where flat source batches will be merged.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum FlatReadMode {
    /// Each range is consumed independently.
    Sequential,
    /// Range outputs feed a later SeriesScan merge.
    CrossRangeMerge,
    /// Sources from all ranges feed the compaction merge.
    Compaction,
}

/// Scans a region and returns rows in a sorted sequence.
///
/// The output order is always `order by primary keys, time index` inside every
/// [`PartitionRange`]. Each "partition" may contains many [`PartitionRange`]s.
pub struct SeqScan {
    /// Shares narthex candidate discovery across batch-output partitions.
    narthex_preparation: Option<Arc<crate::read::series_scan::prepared::Preparation>>,
    /// Sources split off for an optimizer rule, if any.
    split: Option<ScanSplitPlan>,
    /// Whether `prepare` replaced the ranges with ones that are not a regrouping of the
    /// ranges the scanner was built with. Once set it stays set.
    ranges_narrowed: bool,
    /// Properties of the scanner.
    properties: ScannerProperties,
    /// Context of streams.
    stream_ctx: Arc<StreamContext>,
    /// Shared pruner for file range building.
    pruner: Arc<Pruner>,
    /// Metrics for each partition.
    /// The scanner only sets in query and keeps it empty during compaction.
    metrics_list: PartitionMetricsList,
}

impl SeqScan {
    /// Creates a new [SeqScan] with the given input.
    /// If `input.compaction` is true, the scanner will not attempt to split ranges.
    pub(crate) fn new(input: ScanInput) -> Self {
        Self::with_stream_ctx(StreamContext::seq_scan_ctx(input))
    }

    /// Creates a new [SeqScan] that numbers its ranges in key order.
    pub(crate) fn with_key_ordered_ranges(input: ScanInput, order: KeyOrderedRanges) -> Self {
        let query_start = input.query_start.unwrap_or_else(Instant::now);
        READ_SST_COUNT.observe(input.num_files() as f64);
        let mut scan =
            Self::with_stream_ctx(StreamContext::with_ranges(input, order.ranges, query_start));
        let progress = Arc::new(TableScanProgress::new(order.first_tables));
        scan.properties = scan.properties.with_table_progress(Some(progress));
        scan
    }

    fn with_stream_ctx(mut stream_ctx: StreamContext) -> Self {
        let split = stream_ctx.input.split.take();
        let mut properties = stream_ctx.input.scanner_properties();
        let stream_ctx = Arc::new(stream_ctx);
        properties.partitions = vec![stream_ctx.partition_ranges()];

        // Create the shared pruner with number of workers equal to CPU cores.
        let num_workers = common_stat::get_total_cpu_cores().max(1);
        let pruner = Arc::new(Pruner::new(stream_ctx.clone(), num_workers));

        Self {
            narthex_preparation: stream_ctx
                .input
                .requires_narthex_preparation()
                .then(|| Arc::new(crate::read::series_scan::prepared::Preparation::default())),
            split,
            ranges_narrowed: false,
            properties,
            stream_ctx,
            pruner,
            metrics_list: PartitionMetricsList::default(),
        }
    }

    /// Returns a scanner of `stream_ctx`, which reads part of the sources of
    /// a scanner with `parent` properties.
    pub(crate) fn part(stream_ctx: StreamContext, parent: &ScannerProperties) -> RegionScannerRef {
        let mut part = Self::with_stream_ctx(stream_ctx);
        part.properties = residual_properties(part.properties, parent);
        Box::new(part)
    }

    /// Builds a stream for the query.
    ///
    /// The returned stream is not partitioned and will contains all the data. If want
    /// partitioned scan, use [`RegionScanner::scan_partition`].
    #[tracing::instrument(
        skip_all,
        fields(region_id = %self.stream_ctx.input.mapper.metadata().region_id)
    )]
    pub fn build_stream(&self) -> Result<SendableRecordBatchStream, BoxedError> {
        let metrics_set = ExecutionPlanMetricsSet::new();
        let ctx = QueryScanContext::default();
        let streams = (0..self.properties.partitions.len())
            .map(|partition: usize| self.scan_partition(&ctx, &metrics_set, partition))
            .collect::<Result<Vec<_>, _>>()?;

        let aggr_stream = ChainedRecordBatchStream::new(streams).map_err(BoxedError::new)?;
        Ok(Box::pin(aggr_stream))
    }

    /// Scan [`Batch`] in all partitions one by one.
    pub(crate) fn scan_all_partitions(&self) -> Result<ScanBatchStream> {
        let ctx = QueryScanContext::default();
        let metrics_set = ExecutionPlanMetricsSet::new();

        let streams = (0..self.properties.partitions.len())
            .map(|partition| {
                let metrics = self.new_partition_metrics(false, &metrics_set, partition);
                self.scan_flat_batch_in_partition(partition, metrics, &ctx)
            })
            .collect::<Result<Vec<_>>>()?;

        Ok(Box::pin(futures::stream::iter(streams).flatten()))
    }

    /// Builds a [BoxedRecordBatchStream] from sequential scan for flat format compaction.
    ///
    /// # Panics
    /// Panics if the compaction flag is not set.
    pub(crate) async fn build_flat_reader_for_compaction(&self) -> Result<BoxedRecordBatchStream> {
        assert!(self.stream_ctx.input.compaction);

        // Compaction merges all input files together instead of scanning ranges sequentially.
        SCAN_MAX_CONCURRENT_FILES
            .with_label_values(&["compaction"])
            .observe(self.stream_ctx.input.num_files() as f64);

        let metrics_set = ExecutionPlanMetricsSet::new();
        let part_metrics = self.new_partition_metrics(false, &metrics_set, 0);
        debug_assert_eq!(1, self.properties.partitions.len());
        let partition_ranges = &self.properties.partitions[0];

        if self.stream_ctx.input.requires_narthex_preparation() {
            return crate::read::series_scan::prepared::compact_samples(
                &self.stream_ctx,
                partition_ranges,
                &part_metrics,
                QueryScanContext::default().memory_pool,
            )
            .await;
        }

        let reader = Self::merge_all_flat_ranges_for_compaction(
            &self.stream_ctx,
            partition_ranges,
            &part_metrics,
            self.pruner.clone(),
        )
        .await?;
        Ok(reader)
    }

    /// Builds a merge reader that reads all flat ranges.
    /// Callers MUST not split ranges before calling this method.
    async fn merge_all_flat_ranges_for_compaction(
        stream_ctx: &Arc<StreamContext>,
        partition_ranges: &[PartitionRange],
        part_metrics: &PartitionMetrics,
        pruner: Arc<Pruner>,
    ) -> Result<BoxedRecordBatchStream> {
        pruner.add_partition_ranges(partition_ranges);
        let partition_pruner = Arc::new(PartitionPruner::new(pruner, partition_ranges));

        let mut sources = Vec::new();
        for part_range in partition_ranges {
            build_flat_sources(
                stream_ctx,
                part_range,
                FlatReadMode::Compaction,
                part_metrics,
                partition_pruner.clone(),
                &mut sources,
                None,
            )
            .await?;
        }

        common_telemetry::debug!(
            "Build flat reader to read all parts, region_id: {}, num_part_ranges: {}, num_sources: {}",
            stream_ctx.input.mapper.metadata().region_id,
            partition_ranges.len(),
            sources.len()
        );
        let channel_size = compaction_input_channel_size();
        let parallelism = stream_ctx.input.compaction_read_parallelism;
        if parallelism > 1 && sources.len() > 1 {
            // More permits than inputs cannot increase concurrency. Clamping also
            // keeps oversized user settings below the semaphore's permit limit.
            let semaphore = Arc::new(Semaphore::new(parallelism.min(sources.len())));
            sources = sources
                .into_iter()
                .map(|source| spawn_compact_stream(source, channel_size, Some(semaphore.clone())))
                .collect();
        }
        Self::build_flat_reader_from_sources(stream_ctx, sources, None, None, false, channel_size)
            .await
    }

    /// Builds a flat reader to read sources that returns RecordBatch.
    /// If `semaphore` is provided, reads sources in parallel if possible.
    /// If `skip_dedup` is true, the merged stream is returned without applying flat dedup.
    #[tracing::instrument(level = tracing::Level::DEBUG, skip_all)]
    pub(crate) async fn build_flat_reader_from_sources(
        stream_ctx: &StreamContext,
        mut sources: Vec<BoxedRecordBatchStream>,
        semaphore: Option<Arc<Semaphore>>,
        part_metrics: Option<&PartitionMetrics>,
        skip_dedup: bool,
        channel_size: usize,
    ) -> Result<BoxedRecordBatchStream> {
        if let Some(semaphore) = semaphore.as_ref() {
            // Read sources in parallel.
            if sources.len() > 1 {
                sources = stream_ctx.input.create_parallel_flat_sources(
                    sources,
                    semaphore.clone(),
                    channel_size,
                )?;
            }
        }

        let dedup = if skip_dedup {
            FlatDedupMode::Skip
        } else {
            FlatDedupMode::Default
        };
        Self::merge_flat_sources(
            stream_ctx,
            sources,
            part_metrics,
            dedup,
            stream_ctx
                .input
                .mapper
                .input_arrow_schema(stream_ctx.input.compaction),
            stream_ctx.input.mapper.field_column_start(),
        )
        .await
    }

    /// Merges flat batches with an explicit schema, including identity-only samples.
    pub(crate) async fn merge_flat_sources(
        stream_ctx: &StreamContext,
        mut sources: Vec<BoxedRecordBatchStream>,
        part_metrics: Option<&PartitionMetrics>,
        dedup: FlatDedupMode,
        schema: datatypes::arrow::datatypes::SchemaRef,
        field_column_start: usize,
    ) -> Result<BoxedRecordBatchStream> {
        let reader: BoxedRecordBatchStream = if sources.len() == 1 {
            // Currently, we can't skip dedup when there is only one source because
            // that source may have duplicate rows.
            sources.pop().unwrap()
        } else {
            let metrics_reporter = part_metrics.map(|m| m.merge_metrics_reporter());
            let reader = FlatMergeReader::new(
                schema,
                sources,
                stream_ctx.input.batch_size(),
                metrics_reporter,
            )
            .await?;
            Box::pin(reader.into_stream())
        };

        let merge_mode = match dedup {
            FlatDedupMode::Skip => None,
            FlatDedupMode::Default if stream_ctx.input.append_mode => None,
            FlatDedupMode::Default => Some(stream_ctx.input.merge_mode),
            FlatDedupMode::AppendLastRow => Some(MergeMode::LastRow),
        };
        let dedup_metrics_reporter = part_metrics.map(|m| m.dedup_metrics_reporter());
        let reader = if let Some(merge_mode) = merge_mode {
            match merge_mode {
                MergeMode::LastRow => Box::pin(
                    FlatDedupReader::new(
                        reader,
                        FlatLastRow::new(stream_ctx.input.filter_deleted),
                        dedup_metrics_reporter,
                    )
                    .into_stream(),
                ) as _,
                MergeMode::LastNonNull => Box::pin(
                    FlatDedupReader::new(
                        reader,
                        FlatLastNonNull::new(field_column_start, stream_ctx.input.filter_deleted),
                        dedup_metrics_reporter,
                    )
                    .into_stream(),
                ) as _,
            }
        } else {
            reader
        };

        let reader = match &stream_ctx.input.series_row_selector {
            Some(TimeSeriesRowSelector::LastRow { .. }) => {
                Box::pin(FlatLastRowReader::new(reader).into_stream()) as _
            }
            None => reader,
        };

        Ok(reader)
    }

    /// Builds a flat read stream for one partition range.
    pub(crate) async fn build_flat_partition_range_read(
        stream_ctx: &Arc<StreamContext>,
        part_range: &PartitionRange,
        read_mode: FlatReadMode,
        part_metrics: &PartitionMetrics,
        partition_pruner: Arc<PartitionPruner>,
        file_scan_semaphore: Option<Arc<Semaphore>>,
        merge_semaphore: Option<Arc<Semaphore>>,
    ) -> Result<(BoxedRecordBatchStream, usize)> {
        if may_cache_range_results(stream_ctx)
            && partition_pruner.try_skip_pruned_partition_range(part_range, part_metrics)
        {
            return Ok((Box::pin(futures::stream::empty()), DEFAULT_READ_BATCH_SIZE));
        }
        let cache_key =
            build_range_cache_key(stream_ctx, part_range, Some(&partition_pruner)).map(|key| {
                if read_mode == FlatReadMode::CrossRangeMerge {
                    key.for_cross_range_merge()
                } else {
                    key
                }
            });
        let ctx = stream_ctx.clone();
        let range = *part_range;
        let metrics = part_metrics.clone();
        let pruner = partition_pruner.clone();
        let mut built = false;
        let source = CachedRangeReader {
            stream_ctx,
            part_range,
            key: cache_key,
            metrics: part_metrics,
        }
        .build(|| {
            built = true;
            async move {
                Self::build_uncached_partition_range(
                    &ctx,
                    &range,
                    read_mode,
                    &metrics,
                    pruner,
                    file_scan_semaphore,
                    merge_semaphore,
                )
                .await
            }
        })
        .await?;
        if !built {
            partition_pruner.skip_partition_range(part_range, part_metrics);
        }
        Ok(source)
    }

    async fn build_uncached_partition_range(
        stream_ctx: &Arc<StreamContext>,
        part_range: &PartitionRange,
        read_mode: FlatReadMode,
        part_metrics: &PartitionMetrics,
        partition_pruner: Arc<PartitionPruner>,
        file_scan_semaphore: Option<Arc<Semaphore>>,
        merge_semaphore: Option<Arc<Semaphore>>,
    ) -> Result<(BoxedRecordBatchStream, usize)> {
        let mut sources = Vec::new();
        let split_batch_size = build_flat_sources(
            stream_ctx,
            part_range,
            read_mode,
            part_metrics,
            partition_pruner,
            &mut sources,
            file_scan_semaphore,
        )
        .await?;
        let estimated_rows_per_batch = split_batch_size.unwrap_or(DEFAULT_READ_BATCH_SIZE);
        let channel_size = compute_parallel_channel_size(estimated_rows_per_batch);
        let stream = Self::build_flat_reader_from_sources(
            stream_ctx,
            sources,
            merge_semaphore,
            Some(part_metrics),
            false,
            channel_size,
        )
        .await?;

        Ok((stream, estimated_rows_per_batch))
    }

    /// Scans the given partition when the part list is set properly.
    /// Otherwise the returned stream might not contains any data.
    fn scan_partition_impl(
        &self,
        ctx: &QueryScanContext,
        metrics_set: &ExecutionPlanMetricsSet,
        partition: usize,
    ) -> Result<SendableRecordBatchStream> {
        if ctx.explain_verbose {
            common_telemetry::info!(
                "SeqScan partition {}, region_id: {}",
                partition,
                self.stream_ctx.input.region_metadata().region_id
            );
        }

        let metrics = self.new_partition_metrics(ctx.explain_verbose, metrics_set, partition);
        let input = &self.stream_ctx.input;

        let batch_stream = self.scan_flat_batch_in_partition(partition, metrics.clone(), ctx)?;
        let record_batch_stream = ConvertBatchStream::new(batch_stream, input, metrics);

        Ok(Box::pin(RecordBatchStreamWrapper::new(
            input.mapper.output_schema(),
            Box::pin(record_batch_stream),
        )))
    }

    #[tracing::instrument(
        skip_all,
        fields(
            region_id = %self.stream_ctx.input.mapper.metadata().region_id,
            partition = partition
        )
    )]
    fn scan_flat_batch_in_partition(
        &self,
        partition: usize,
        part_metrics: PartitionMetrics,
        ctx: &QueryScanContext,
    ) -> Result<ScanBatchStream> {
        ensure!(
            partition < self.properties.partitions.len(),
            PartitionOutOfRangeSnafu {
                given: partition,
                all: self.properties.partitions.len(),
            }
        );

        if let Some(preparation) = &self.narthex_preparation {
            return Ok(crate::read::series_scan::prepared::scan_batches(
                preparation.clone(),
                self.stream_ctx.clone(),
                self.properties
                    .partitions
                    .iter()
                    .flatten()
                    .copied()
                    .collect(),
                partition,
                self.properties.partitions.len().max(1),
                part_metrics,
                ctx.memory_pool.clone(),
            ));
        }

        if self.properties.partitions[partition].is_empty() {
            return Ok(Box::pin(futures::stream::empty()));
        }

        let stream_ctx = self.stream_ctx.clone();
        let semaphore = self.new_semaphore(partition);
        let partition_ranges = self.properties.partitions[partition].clone();
        let compaction = self.stream_ctx.input.compaction;
        let file_scan_semaphore = if compaction { None } else { semaphore.clone() };
        let table_progress = self.properties.table_progress().cloned();
        let pruner = self.pruner.clone();
        // Initializes ref counts for the pruner.
        // If we call scan_batch_in_partition() multiple times but don't read all batches from the stream,
        // then the ref count won't be decremented.
        // This is a rare case and keeping all remaining entries still uses less memory than a per partition cache.
        pruner.add_partition_ranges(&partition_ranges);
        let mut partition_pruner = PartitionPruner::new(pruner, &partition_ranges);
        // Files built concurrently start their first reads together, so reading the
        // next file ahead would hide no wait and mostly read bytes for files built first.
        if file_scan_semaphore.is_none() && read_ahead_across_ranges(&stream_ctx) {
            partition_pruner = partition_pruner.with_read_ahead(false);
        }
        let partition_pruner = Arc::new(partition_pruner);

        let stream = try_stream! {
            part_metrics.on_first_poll();
            // Start fetch time before building sources so scan cost contains
            // build part cost.
            let mut fetch_start = Instant::now();

            // Scans each part.
            for (index, part_range) in partition_ranges.iter().copied().enumerate() {
                let next_range = partition_ranges.get(index + 1).map(|range| range.identifier);
                let (mut reader, _) = Self::build_flat_partition_range_read(
                    &stream_ctx,
                    &part_range,
                    if compaction {
                        FlatReadMode::Compaction
                    } else {
                        FlatReadMode::Sequential
                    },
                    &part_metrics,
                    partition_pruner.clone(),
                    file_scan_semaphore.clone(),
                    semaphore.clone(),
                )
                .await?;

                let mut metrics = ScannerMetrics {
                    scan_cost: fetch_start.elapsed(),
                    ..Default::default()
                };
                fetch_start = Instant::now();

                while let Some(record_batch) = reader.try_next().await? {
                    metrics.scan_cost += fetch_start.elapsed();
                    metrics.num_batches += 1;
                    metrics.num_rows += record_batch.num_rows();

                    debug_assert!(record_batch.num_rows() > 0);
                    if record_batch.num_rows() == 0 {
                        fetch_start = Instant::now();
                        continue;
                    }

                    if let Some(progress) = &table_progress
                        && let Some(table) = last_table(&record_batch)
                    {
                        progress.advance(partition, table, next_range);
                    }

                    let yield_start = Instant::now();
                    yield ScanBatch::RecordBatch(record_batch);
                    metrics.yield_cost += yield_start.elapsed();

                    fetch_start = Instant::now();
                }

                metrics.scan_cost += fetch_start.elapsed();
                fetch_start = Instant::now();
                part_metrics.merge_metrics(&metrics);
            }

            part_metrics.on_finish();
        };
        Ok(Box::pin(stream))
    }

    fn new_semaphore(&self, partition: usize) -> Option<Arc<Semaphore>> {
        // Each partition owns an independent semaphore (never shared across partitions) whose
        // permits sum exactly to `target_partitions` across `0..num_partitions`.
        partition_semaphore_permits(
            self.properties.target_partitions(),
            self.properties.num_partitions(),
            partition,
        )
        .map(|permits| Arc::new(Semaphore::new(permits)))
    }

    /// Creates a new partition metrics instance.
    /// Sets the partition metrics for the given partition if it is not for compaction.
    fn new_partition_metrics(
        &self,
        explain_verbose: bool,
        metrics_set: &ExecutionPlanMetricsSet,
        partition: usize,
    ) -> PartitionMetrics {
        let metrics = PartitionMetrics::new(
            self.stream_ctx.input.mapper.metadata().region_id,
            partition,
            get_scanner_type(self.stream_ctx.input.compaction),
            self.stream_ctx.query_start,
            explain_verbose,
            metrics_set,
        );

        if !self.stream_ctx.input.compaction {
            self.metrics_list.set(partition, metrics.clone());
        }

        metrics
    }

    /// Finds the maximum number of files to read in a single partition range.
    fn max_files_in_partition(ranges: &[RangeMeta], partition_ranges: &[PartitionRange]) -> usize {
        partition_ranges
            .iter()
            .map(|part_range| {
                let range_meta = &ranges[part_range.identifier];
                range_meta.indices.len()
            })
            .max()
            .unwrap_or(0)
    }

    /// Checks resource limit for the scanner.
    pub(crate) fn check_scan_limit(&self) -> Result<()> {
        // Check max file count limit for all partitions since we scan them in parallel.
        let total_max_files: usize = self
            .properties
            .partitions
            .iter()
            .map(|partition| Self::max_files_in_partition(&self.stream_ctx.ranges, partition))
            .sum();

        if !self.stream_ctx.input.compaction {
            SCAN_MAX_CONCURRENT_FILES
                .with_label_values(&["query"])
                .observe(total_max_files as f64);
        }
        if self.stream_ctx.input.uses_scan_memory_limit() {
            return Ok(());
        }

        let max_concurrent_files = self.stream_ctx.input.max_concurrent_scan_files;
        if total_max_files > max_concurrent_files {
            return TooManyFilesToReadSnafu {
                actual: total_max_files,
                max: max_concurrent_files,
            }
            .fail();
        }

        Ok(())
    }
}

impl RegionScanner for SeqScan {
    fn name(&self) -> &str {
        "SeqScan"
    }

    fn statistics_split_stats(&self) -> Option<&MetadataAggrStats> {
        split_stats(&self.split, &self.properties)
    }

    fn take_split(&mut self, kind: ScanSplitKind) -> Option<ScanSplit> {
        // Parts keep the original deduplication groups.
        take_split(
            &mut self.split,
            kind,
            &self.properties,
            &self.stream_ctx.input,
            |input| Self::part(self.stream_ctx.with_part(input), &self.properties),
        )
    }

    fn properties(&self) -> &ScannerProperties {
        &self.properties
    }

    fn schema(&self) -> SchemaRef {
        self.stream_ctx.input.mapper.output_schema()
    }

    fn metadata(&self) -> RegionMetadataRef {
        self.stream_ctx.input.mapper.metadata().clone()
    }

    fn scan_partition(
        &self,
        ctx: &QueryScanContext,
        metrics_set: &ExecutionPlanMetricsSet,
        partition: usize,
    ) -> Result<SendableRecordBatchStream, BoxedError> {
        self.scan_partition_impl(ctx, metrics_set, partition)
            .map_err(BoxedError::new)
    }

    fn prepare(&mut self, request: PrepareRequest) -> Result<(), BoxedError> {
        if let Some(preparation) = &mut self.narthex_preparation {
            *preparation = Arc::new(crate::read::series_scan::prepared::Preparation::default());
        }
        if !self.properties.prepare(request) {
            self.split = None;
            self.ranges_narrowed = true;
        }

        self.check_scan_limit().map_err(BoxedError::new)?;

        Ok(())
    }

    fn has_predicate_without_region(&self) -> bool {
        let predicate = self
            .stream_ctx
            .input
            .predicate_group()
            .predicate_without_region();
        predicate.is_some()
    }

    fn time_range_fingerprints(
        &self,
        ranges: &[(common_time::Timestamp, common_time::Timestamp)],
    ) -> Vec<store_api::region_engine::TimeRangeRows> {
        if self.ranges_narrowed {
            return vec![store_api::region_engine::TimeRangeRows::Unknown; ranges.len()];
        }
        self.stream_ctx.time_range_fingerprints(ranges)
    }

    fn add_dyn_filter_to_predicate(
        &mut self,
        filter_exprs: Vec<Arc<dyn datafusion::physical_plan::PhysicalExpr>>,
    ) -> Vec<bool> {
        if self.stream_ctx.input.requires_narthex_preparation() {
            // Prepared ordinals are immutable. Keep changing filters in the caller
            // rather than claiming pushdown that discovery cannot honor.
            return vec![false; filter_exprs.len()];
        }
        let matched = self.stream_ctx.add_dyn_filter_to_predicate(filter_exprs);
        if matched.iter().copied().any(std::convert::identity) {
            // Prepared counts did not see the dynamic predicate.
            self.properties.mask_for_dyn_filters();
            self.split = None;
        }
        matched
    }

    fn dyn_filters(&self) -> Vec<Arc<dyn datafusion::physical_plan::PhysicalExpr>> {
        self.stream_ctx.dyn_filters()
    }

    fn reset_state(&mut self) {
        if let Some(preparation) = &mut self.narthex_preparation {
            *preparation = Arc::default();
        }
        self.properties.clear_dyn_filters_mask();
        self.stream_ctx.input.predicate.clear_dyn_filters();
        let num_workers = common_stat::get_total_cpu_cores().max(1);
        self.pruner = Arc::new(Pruner::new(self.stream_ctx.clone(), num_workers));
        self.metrics_list = PartitionMetricsList::default();
    }

    fn set_logical_region(&mut self, logical_region: bool) {
        self.properties.set_logical_region(logical_region);
    }

    fn set_query_load_region_id(&mut self, region_id: store_api::storage::RegionId) {
        self.properties.set_query_load_region_id(region_id);
    }

    fn snapshot_sequence(&self) -> Option<u64> {
        self.stream_ctx.input.snapshot_sequence
    }
}

impl DisplayAs for SeqScan {
    fn fmt_as(&self, t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        self.stream_ctx
            .format_scan(self, &self.metrics_list, None, t, f)
    }
}

impl fmt::Debug for SeqScan {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SeqScan")
            .field("num_ranges", &self.stream_ctx.ranges.len())
            .finish()
    }
}

/// Channel capacity of each compaction input read in its own task.
pub(crate) fn compaction_input_channel_size() -> usize {
    compute_parallel_channel_size(DEFAULT_READ_BATCH_SIZE)
}

/// Returns whether a sequential scan reads row groups ahead across the partition
/// ranges of a partition. Not when the range result cache may serve a range, whose
/// row groups would be read for nothing. A dynamic scan only replays published
/// static results though: its cold misses build the ranges themselves and never
/// fill the cache, so it keeps reading ahead. A range that a warm cache serves
/// then drops the read prefetched for it.
fn read_ahead_across_ranges(stream_ctx: &StreamContext) -> bool {
    read_ahead_enabled(&stream_ctx.input)
        && (!may_cache_range_results(stream_ctx) || has_dyn_filters(stream_ctx))
}

/// Returns whether the scan carries dynamic filters, whose range cache lookups
/// never publish a result.
fn has_dyn_filters(stream_ctx: &StreamContext) -> bool {
    stream_ctx
        .input
        .predicate_group()
        .predicate()
        .is_some_and(|predicate| !predicate.dyn_filters().is_empty())
}

/// Builds flat sources for the partition range and push them to the `sources` vector.
/// Returns the estimated rows per batch after splitting if splitting is applied, or `None`.
pub(crate) async fn build_flat_sources(
    stream_ctx: &Arc<StreamContext>,
    part_range: &PartitionRange,
    read_mode: FlatReadMode,
    part_metrics: &PartitionMetrics,
    partition_pruner: Arc<PartitionPruner>,
    sources: &mut Vec<BoxedRecordBatchStream>,
    semaphore: Option<Arc<Semaphore>>,
) -> Result<Option<usize>> {
    let compaction = read_mode == FlatReadMode::Compaction;
    // Gets range meta.
    let range_meta = &stream_ctx.ranges[part_range.identifier];
    #[cfg(debug_assertions)]
    if compaction {
        // Compaction expects input sources are not been split.
        debug_assert_eq!(range_meta.indices.len(), range_meta.row_group_indices.len());
        for (i, row_group_idx) in range_meta.row_group_indices.iter().enumerate() {
            // It should scan all row groups.
            debug_assert_eq!(
                -1, row_group_idx.row_group_index,
                "Expect {} range scan all row groups, given: {}",
                i, row_group_idx.row_group_index,
            );
        }
    }

    let read_type = if compaction {
        "compaction"
    } else {
        "seq_scan_files"
    };
    let num_indices = range_meta.row_group_indices.len();
    if num_indices == 0 {
        return Ok(None);
    }

    sources.reserve(num_indices);
    let mut ordered_sources = Vec::with_capacity(num_indices);
    ordered_sources.resize_with(num_indices, || None);
    let mut file_scan_tasks = Vec::new();
    let mut file_ranges = Vec::new();
    let mut may_have_delete_sources = false;
    let pre_filter_mode = stream_ctx.range_pre_filter_mode(part_range);

    for (position, index) in range_meta.row_group_indices.iter().enumerate() {
        if stream_ctx.is_mem_range_index(*index) {
            may_have_delete_sources |= !stream_ctx.input.memtables[index.index].stats().put_only;
            let stream = scan_flat_mem_ranges(
                stream_ctx.clone(),
                part_metrics.clone(),
                *index,
                range_meta.time_range,
            );
            ordered_sources[position] = Some(prepare_flat_mem_stream(stream_ctx.clone(), stream));
        } else if stream_ctx.is_file_range_index(*index) {
            // Common manifest-level fast-skip shared by SeqScan and UnorderedScan.
            // Compaction should keep reading its selected input ranges completely.
            if !compaction
                && partition_pruner.try_skip_manifest_pruned_file_range(*index, part_metrics)
            {
                continue;
            }
            if let Some(semaphore_ref) = semaphore.as_ref() {
                // run in parallel, controlled by semaphore
                let stream_ctx = stream_ctx.clone();
                let part_metrics = part_metrics.clone();
                let partition_pruner = partition_pruner.clone();
                let semaphore = Arc::clone(semaphore_ref);
                let row_group_index = *index;
                file_scan_tasks.push(async move {
                    let _permit = semaphore.acquire().await.unwrap();
                    let ranges = build_flat_file_ranges(
                        &stream_ctx,
                        &part_metrics,
                        row_group_index,
                        read_type,
                        &partition_pruner,
                    )
                    .await?;
                    Ok((position, ranges))
                });
            } else {
                // no semaphore, run sequentially
                let ranges = build_flat_file_ranges(
                    stream_ctx,
                    part_metrics,
                    *index,
                    read_type,
                    &partition_pruner,
                )
                .await?;
                file_ranges.push((position, ranges));
            }
        } else {
            may_have_delete_sources = true;
            let stream = scan_util::maybe_scan_flat_other_ranges(
                stream_ctx,
                *index,
                part_metrics,
                pre_filter_mode,
            )
            .await?;
            ordered_sources[position] = Some(stream);
        }
    }

    if !file_scan_tasks.is_empty() {
        file_ranges.extend(futures::future::try_join_all(file_scan_tasks).await?);
    }
    // A delete in another row group can hide the row picked before the merge and drop the
    // older put under it. The delete has the key of that row, so both are in this partition
    // range. Extension ranges do not report deletes.
    let pre_merge_last_row = stream_ctx.input.append_mode
        || (matches!(
            stream_ctx.input.series_row_selector,
            Some(TimeSeriesRowSelector::LastRow { after_merge: false })
        ) && !may_have_delete_sources
            && file_ranges
                .iter()
                .all(|(_, ranges)| !ranges.may_contain_delete()));
    for (position, ranges) in file_ranges {
        ordered_sources[position] =
            Some(ranges.into_stream(stream_ctx.clone(), part_metrics.clone(), pre_merge_last_row));
    }

    // SeriesScan also merges range outputs. Split at the source, before deduplication
    // and LastRow selection, so their output batching is preserved by the range cache.
    let needs_merge =
        ordered_sources.iter().flatten().count() > 1 || (compaction && stream_ctx.ranges.len() > 1);
    let split_batch_size = if needs_merge || read_mode == FlatReadMode::CrossRangeMerge {
        should_split_flat_batches_for_merge(stream_ctx, range_meta).filter(|rows_per_series| {
            // A single-source range only benefits at the downstream merge. Tiny
            // splits add cache replay, channel and distribution work per batch.
            if !needs_merge && *rows_per_series < BATCH_SIZE_THRESHOLD as usize {
                return false;
            }
            // Compaction writes every merged batch out, so splitting short series
            // would hand the SST writer and indexer one tiny batch per series.
            !compaction || *rows_per_series >= MIN_COMPACTION_SPLIT_ROWS
        })
    } else {
        None
    };
    let should_split = split_batch_size.is_some();

    for stream in ordered_sources.into_iter().flatten() {
        if should_split {
            sources.push(Box::pin(SplitRecordBatchStream::new(stream)));
        } else {
            sources.push(stream);
        }
    }

    if should_split {
        common_telemetry::debug!(
            "Splitting record batches, region: {}, sources: {}, part_range: {:?}",
            stream_ctx.input.region_metadata().region_id,
            sources.len(),
            part_range,
        );
    }

    Ok(split_batch_size)
}

#[cfg(test)]
impl SeqScan {
    /// Returns the input.
    pub(crate) fn input(&self) -> &ScanInput {
        &self.stream_ctx.input
    }
}

/// Computes the per-partition concurrency permit budget for `SeqScan`.
///
/// Distributes the scanner's total concurrency budget `scanner_target_partitions` (`C`)
/// across `num_partitions` (`P`) via remainder-fair division so the effective permits
/// across `0..P` sum strictly to `C`. Returns `None` when a partition needs at most one
/// serial task (`permits <= 1`).
pub(crate) fn partition_semaphore_permits(
    scanner_target_partitions: usize,
    num_partitions: usize,
    partition: usize,
) -> Option<usize> {
    let p = num_partitions.max(1);
    if scanner_target_partitions <= p || partition >= p {
        return None;
    }
    let base = scanner_target_partitions / p;
    let extra = usize::from(partition < (scanner_target_partitions % p));
    let permits = base + extra;
    (permits > 1).then_some(permits)
}

/// Returns the scanner type.
fn get_scanner_type(compaction: bool) -> &'static str {
    if compaction {
        "SeqScan(compaction)"
    } else {
        "SeqScan"
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_partition_semaphore_permits_exact_budget_division() {
        let quotas = |p: usize, c: usize| -> Vec<Option<usize>> {
            (0..p)
                .map(|idx| partition_semaphore_permits(c, p, idx))
                .collect()
        };
        let effective_sum = |p: usize, c: usize| -> usize {
            (0..p)
                .map(|idx| partition_semaphore_permits(c, p, idx).unwrap_or(1))
                .sum()
        };

        // P = 1, C = 8 -> [Some(8)], sum = 8
        assert_eq!(quotas(1, 8), vec![Some(8)]);
        assert_eq!(effective_sum(1, 8), 8);

        // P = 3, C = 8 -> [Some(3), Some(3), Some(2)], sum = 8 (never overshoots to 9)
        assert_eq!(quotas(3, 8), vec![Some(3), Some(3), Some(2)]);
        assert_eq!(effective_sum(3, 8), 8);

        // P = 4, C = 8 -> [Some(2), Some(2), Some(2), Some(2)], sum = 8
        assert_eq!(quotas(4, 8), vec![Some(2), Some(2), Some(2), Some(2)]);
        assert_eq!(effective_sum(4, 8), 8);

        // P = 3, C = 4 -> [Some(2), None, None], effective sum = 2 + 1 + 1 = 4
        assert_eq!(quotas(3, 4), vec![Some(2), None, None]);
        assert_eq!(effective_sum(3, 4), 4);

        // P = C -> all None, effective sum = P
        assert_eq!(quotas(4, 4), vec![None, None, None, None]);
        assert_eq!(effective_sum(4, 4), 4);
    }

    #[tokio::test]
    async fn dynamic_cold_scans_keep_cross_range_read_ahead() {
        use std::sync::Arc;

        use datafusion::physical_plan::expressions::{
            DynamicFilterPhysicalExpr, lit as physical_lit,
        };
        use datafusion_expr::{col, lit};
        use store_api::storage::FileId;

        use crate::cache::{CacheManager, CacheStrategy};
        use crate::read::flat_projection::FlatProjectionMapper;
        use crate::read::scan_region::{PredicateGroup, ScanInput, StreamContext};
        use crate::test_util::memtable_util::metadata_with_primary_key;
        use crate::test_util::scheduler_util::SchedulerEnv;
        use crate::test_util::sst_util::sst_file_handle_with_file_id;

        let env = SchedulerEnv::new().await;
        let metadata = Arc::new(metadata_with_primary_key(vec![0, 1], false));
        let mapper = FlatProjectionMapper::new(&metadata, [0, 2, 3]).unwrap();
        let predicate = PredicateGroup::new(&metadata, &[col("k0").eq(lit("a"))]).unwrap();
        let strategy = CacheStrategy::EnableAll(Arc::new(
            CacheManager::builder()
                .range_result_cache_size(1024 * 1024)
                .build(),
        ));
        let input = ScanInput::builder(env.access_layer.clone(), mapper)
            .with_predicate(predicate)
            .with_files(vec![sst_file_handle_with_file_id(FileId::random(), 0, 3)])
            .with_cache(strategy)
            .build();
        let context = StreamContext::seq_scan_ctx(input);
        // A static scan may be served by the range cache, so it reads no row groups ahead.
        assert!(!read_ahead_across_ranges(&context));

        let filter = Arc::new(DynamicFilterPhysicalExpr::new(vec![], physical_lit(true)));
        assert!(
            context
                .input
                .predicate_group()
                .add_dyn_filters(vec![filter])
        );
        // A dynamic miss reads the row groups itself, so it still reads them ahead.
        assert!(read_ahead_across_ranges(&context));
    }
}
