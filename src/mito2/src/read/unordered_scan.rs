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

//! Unordered scanner.

use std::fmt;
use std::sync::Arc;
use std::time::Instant;

use async_stream::{stream, try_stream};
use common_error::ext::BoxedError;
use common_recordbatch::{RecordBatchStreamWrapper, SendableRecordBatchStream};
use common_telemetry::{tracing, warn};
use datafusion::physical_plan::metrics::ExecutionPlanMetricsSet;
use datafusion::physical_plan::{DisplayAs, DisplayFormatType};
use datatypes::arrow::record_batch::RecordBatch;
use datatypes::schema::SchemaRef;
use futures::{Stream, StreamExt};
use snafu::ensure;
use store_api::metadata::RegionMetadataRef;
use store_api::region_engine::{
    MetadataAggrStats, PrepareRequest, QueryScanContext, RegionScanner, RegionScannerRef,
    ScannerProperties, StatisticsSplit, TermSelection,
};

use crate::error::{PartitionOutOfRangeSnafu, Result};
use crate::read::pruner::{PartitionPruner, Pruner};
use crate::read::read_ahead::read_ahead_enabled;
#[cfg(test)]
use crate::read::scan_region::ScanInput;
use crate::read::scan_region::{
    StatisticsSplitPlan, StreamContext, TermSelectionPlan, residual_properties,
};
use crate::read::scan_util::{
    PartitionMetrics, PartitionMetricsList, prepare_flat_mem_stream, scan_flat_file_ranges,
    scan_flat_mem_ranges,
};
use crate::read::stream::{ConvertBatchStream, ScanBatch, ScanBatchStream};
use crate::read::{ScannerMetrics, scan_util};

/// Scans a region without providing any output ordering guarantee.
///
/// Only an append only table should use this scanner.
///
/// Batches from different sources in one scan don't share a schema. Memtable batches
/// keep the full flat layout, ending with the time index, `__primary_key`,
/// `__sequence`, and `__op_type`. With [ScanInput::skip_fixed_columns] set, SST batches
/// of flat files with dense primary keys that need no schema compatibility hold only
/// the projected columns; other SST batches keep the full layout, and
/// `FlatReadFormat::has_fixed_columns` tells which. The projected columns keep their
/// positions in both, and
/// [FlatProjectionMapper](crate::read::flat_projection::FlatProjectionMapper) gives every
/// batch the same output schema, so stages before it must not read the trailing columns
/// by position. `MitoEngine::scan_batch` keeps the full layout through
/// `ScanRegion::keep_fixed_columns`.
pub struct UnorderedScan {
    /// Exact and residual sources prepared for a term COUNT, if any.
    statistics_split: Option<StatisticsSplitPlan>,
    /// Proven and residual inputs prepared for a term row selection, if any.
    term_selection: Option<Box<TermSelectionPlan>>,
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
    metrics_list: PartitionMetricsList,
}

impl UnorderedScan {
    /// Creates a new [UnorderedScan].
    pub(crate) fn new(mut stream_ctx: StreamContext) -> Self {
        let statistics_split = stream_ctx.input.statistics_split.take();
        let term_selection = stream_ctx.input.term_selection.take();
        let input = &stream_ctx.input;
        let mut properties = input.scanner_properties();
        let stream_ctx = Arc::new(stream_ctx);
        properties.partitions = vec![stream_ctx.partition_ranges()];

        // Create the shared pruner with number of workers equal to CPU cores.
        let num_workers = common_stat::get_total_cpu_cores().max(1);
        let pruner = Arc::new(Pruner::new(stream_ctx.clone(), num_workers));

        Self {
            statistics_split,
            term_selection,
            ranges_narrowed: false,
            properties,
            stream_ctx,
            pruner,
            metrics_list: PartitionMetricsList::default(),
        }
    }

    /// Scans the region and returns a stream.
    #[tracing::instrument(
        skip_all,
        fields(region_id = %self.stream_ctx.input.mapper.metadata().region_id)
    )]
    pub(crate) async fn build_stream(&self) -> Result<SendableRecordBatchStream, BoxedError> {
        let metrics_set = ExecutionPlanMetricsSet::new();
        let part_num = self.properties.num_partitions();
        let ctx = QueryScanContext::default();
        let streams = (0..part_num)
            .map(|i| self.scan_partition(&ctx, &metrics_set, i))
            .collect::<Result<Vec<_>, BoxedError>>()?;
        let stream = stream! {
            for mut stream in streams {
                while let Some(rb) = stream.next().await {
                    yield rb;
                }
            }
        };
        let stream = Box::pin(RecordBatchStreamWrapper::new(
            self.schema(),
            Box::pin(stream),
        ));
        Ok(stream)
    }

    /// Scans a [PartitionRange] by its `identifier` and returns a flat stream of RecordBatch.
    #[tracing::instrument(
        skip_all,
        fields(
            region_id = %stream_ctx.input.region_metadata().region_id,
            part_range_id = part_range_id
        )
    )]
    fn scan_flat_partition_range(
        stream_ctx: Arc<StreamContext>,
        part_range_id: usize,
        part_metrics: PartitionMetrics,
        partition_pruner: Arc<PartitionPruner>,
    ) -> impl Stream<Item = Result<RecordBatch>> {
        try_stream! {
            // Gets range meta.
            let range_meta = &stream_ctx.ranges[part_range_id];
            let part_range = range_meta.new_partition_range(part_range_id);
            let pre_filter_mode = stream_ctx.range_pre_filter_mode(&part_range);
            for index in &range_meta.row_group_indices {
                if stream_ctx.is_mem_range_index(*index) {
                    let stream = scan_flat_mem_ranges(
                        stream_ctx.clone(),
                        part_metrics.clone(),
                        *index,
                        range_meta.time_range,
                    );
                    let stream = prepare_flat_mem_stream(stream_ctx.clone(), stream);
                    for await record_batch in stream {
                        yield record_batch?;
                    }
                } else if stream_ctx.is_file_range_index(*index) {
                    // Common manifest-level fast-skip shared by UnorderedScan and SeqScan.
                    if partition_pruner
                        .try_skip_manifest_pruned_file_range(*index, &part_metrics)
                    {
                        continue;
                    }
                    let stream = scan_flat_file_ranges(
                        stream_ctx.clone(),
                        part_metrics.clone(),
                        *index,
                        "unordered_scan_files",
                        partition_pruner.clone(),
                    ).await?;
                    for await record_batch in stream {
                        yield record_batch?;
                    }
                } else {
                    let stream = scan_util::maybe_scan_flat_other_ranges(
                        &stream_ctx,
                        *index,
                        &part_metrics,
                        pre_filter_mode,
                    ).await?;
                    for await record_batch in stream {
                        yield record_batch?;
                    }
                }
            }
        }
    }

    /// Scan [`Batch`] in all partitions one by one.
    pub(crate) fn scan_all_partitions(&self) -> Result<ScanBatchStream> {
        let metrics_set = ExecutionPlanMetricsSet::new();

        let streams = (0..self.properties.partitions.len())
            .map(|partition| {
                let metrics = self.partition_metrics(false, partition, &metrics_set);
                self.scan_flat_batch_in_partition(partition, metrics)
            })
            .collect::<Result<Vec<_>>>()?;

        Ok(Box::pin(futures::stream::iter(streams).flatten()))
    }

    fn partition_metrics(
        &self,
        explain_verbose: bool,
        partition: usize,
        metrics_set: &ExecutionPlanMetricsSet,
    ) -> PartitionMetrics {
        let part_metrics = PartitionMetrics::new(
            self.stream_ctx.input.mapper.metadata().region_id,
            partition,
            "UnorderedScan",
            self.stream_ctx.query_start,
            explain_verbose,
            metrics_set,
        );
        self.metrics_list.set(partition, part_metrics.clone());
        part_metrics
    }

    #[tracing::instrument(
        skip_all,
        fields(
            region_id = %self.stream_ctx.input.mapper.metadata().region_id,
            partition = partition
        )
    )]
    fn scan_partition_impl(
        &self,
        ctx: &QueryScanContext,
        metrics_set: &ExecutionPlanMetricsSet,
        partition: usize,
    ) -> Result<SendableRecordBatchStream> {
        if ctx.explain_verbose {
            common_telemetry::info!(
                "UnorderedScan partition {}, region_id: {}",
                partition,
                self.stream_ctx.input.region_metadata().region_id
            );
        }

        let metrics = self.partition_metrics(ctx.explain_verbose, partition, metrics_set);
        let input = &self.stream_ctx.input;

        let batch_stream = self.scan_flat_batch_in_partition(partition, metrics.clone())?;

        let record_batch_stream = ConvertBatchStream::new(
            batch_stream,
            input.mapper.clone(),
            input.cache_strategy.clone(),
            metrics,
        );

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
    ) -> Result<ScanBatchStream> {
        ensure!(
            partition < self.properties.partitions.len(),
            PartitionOutOfRangeSnafu {
                given: partition,
                all: self.properties.partitions.len(),
            }
        );

        let stream_ctx = self.stream_ctx.clone();
        let part_ranges = self.properties.partitions[partition].clone();
        let pruner = self.pruner.clone();
        // Initializes ref counts for the pruner.
        // If we call scan_batch_in_partition() multiple times but don't read all batches from the stream,
        // then the ref count won't be decremented.
        // This is a rare case and keeping all remaining entries still uses less memory than a per partition cache.
        pruner.add_partition_ranges(&part_ranges);
        let mut partition_pruner = PartitionPruner::new(pruner, &part_ranges);
        if read_ahead_enabled(&stream_ctx.input) {
            partition_pruner = partition_pruner.with_read_ahead(true);
        }
        let partition_pruner = Arc::new(partition_pruner);

        let stream = try_stream! {
            part_metrics.on_first_poll();

            // Scans each part.
            for part_range in part_ranges {
                let mut metrics = ScannerMetrics::default();
                let mut fetch_start = Instant::now();

                let stream = Self::scan_flat_partition_range(
                    stream_ctx.clone(),
                    part_range.identifier,
                    part_metrics.clone(),
                    partition_pruner.clone(),
                );
                for await record_batch in stream {
                    let record_batch = record_batch?;
                    metrics.scan_cost += fetch_start.elapsed();
                    metrics.num_batches += 1;
                    metrics.num_rows += record_batch.num_rows();

                    debug_assert!(record_batch.num_rows() > 0);
                    if record_batch.num_rows() == 0 {
                        continue;
                    }

                    let yield_start = Instant::now();
                    yield ScanBatch::RecordBatch(record_batch);
                    metrics.yield_cost += yield_start.elapsed();

                    fetch_start = Instant::now();
                }

                metrics.scan_cost += fetch_start.elapsed();
                part_metrics.merge_metrics(&metrics);
            }

            part_metrics.on_finish();
        };
        Ok(Box::pin(stream))
    }
}

impl RegionScanner for UnorderedScan {
    fn name(&self) -> &str {
        "UnorderedScan"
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

    fn statistics_split_stats(&self) -> Option<&MetadataAggrStats> {
        if self.properties.distinguish_partition_range {
            return None;
        }
        self.statistics_split.as_ref().map(|plan| &plan.stats)
    }

    fn take_statistics_split(&mut self) -> Option<StatisticsSplit> {
        if self.properties.distinguish_partition_range {
            return None;
        }
        let plan = self.statistics_split.as_ref()?;
        let mut residual = Self::new(self.stream_ctx.residual(&plan.remaining_file_indices)?);
        residual.properties = residual_properties(residual.properties, &self.properties);
        let plan = self.statistics_split.take()?;
        residual.term_selection = plan.term_selection;
        Some(StatisticsSplit {
            stats: plan.stats,
            residual: Box::new(residual) as RegionScannerRef,
        })
    }

    fn take_term_selection(&mut self) -> Option<TermSelection> {
        if self.properties.distinguish_partition_range {
            return None;
        }
        let plan = self.term_selection.take()?;
        // Both parts read a subset of the sources of this scan, so they reuse
        // its ranges instead of building their own.
        let part = |input| -> RegionScannerRef {
            let mut part = Self::new(self.stream_ctx.with_part(input));
            part.properties = residual_properties(part.properties, &self.properties);
            Box::new(part)
        };
        Some(TermSelection {
            proven: part(plan.proven),
            residual: part(plan.residual),
        })
    }

    fn prepare(&mut self, request: PrepareRequest) -> Result<(), BoxedError> {
        if !self.properties.prepare(request) {
            self.statistics_split = None;
            self.term_selection = None;
            self.ranges_narrowed = true;
        }

        Ok(())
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

    /// If this scanner have predicate other than region partition exprs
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
        let matched = self.stream_ctx.add_dyn_filter_to_predicate(filter_exprs);
        if matched.iter().copied().any(std::convert::identity) {
            self.properties.mask_for_dyn_filters();
            // Prepared counts did not see the dynamic predicate.
            self.statistics_split = None;
            self.term_selection = None;
        }
        matched
    }

    fn reset_state(&mut self) {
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

impl DisplayAs for UnorderedScan {
    fn fmt_as(&self, t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        self.stream_ctx
            .format_scan(self, &self.metrics_list, None, t, f)
    }
}

impl fmt::Debug for UnorderedScan {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("UnorderedScan")
            .field("num_ranges", &self.stream_ctx.ranges.len())
            .finish()
    }
}

#[cfg(test)]
impl UnorderedScan {
    /// Returns the input.
    pub(crate) fn input(&self) -> &ScanInput {
        &self.stream_ctx.input
    }
}
