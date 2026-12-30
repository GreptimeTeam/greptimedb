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

mod partial_stat_aggr;
mod term_selection;

use std::collections::{BinaryHeap, HashSet};
use std::pin::Pin;
use std::sync::{Arc, Mutex, RwLock, TryLockError};
use std::task::{Context, Poll};
use std::time::Instant;

use api::v1::SemanticType;
use common_error::ext::{BoxedError, PlainError};
use common_error::status_code::StatusCode;
use common_query::series_frame::{
    PendingBatching, SequenceValidator, frame_schema_with, pack_raw_series_with,
    raw_series_frame_schema_with_ordering,
};
use common_recordbatch::adapter::{
    RecordBatchStreamAdapter, RegionQueryStatCounters, SERIES_SCAN_EXEC_NAME,
};
use common_recordbatch::recordbatch::raw_series_chunk_memory_size;
use common_recordbatch::{
    DfRecordBatch, DfSendableRecordBatchStream, MemoryTrackedStream, QueryMemoryTracker,
    RecordBatch, SendableRecordBatchStream,
};
use common_telemetry::tracing::Span;
use common_telemetry::tracing_context::TracingContext;
use common_telemetry::warn;
use common_time::Timestamp;
use datafusion_common::Result as DfResult;
use datafusion_common::config::ConfigExtension;
use datafusion_common::extensions_options;
use datafusion_common::stats::Precision;
use datafusion_common::tree_node::TreeNodeRecursion;
use datafusion_common::{ColumnStatistics, DataFusionError, Statistics};
use datafusion_execution::TaskContext;
use datafusion_expr::Operator;
use datafusion_physical_expr::expressions::{
    BinaryExpr, Column, DynamicFilterPhysicalExpr, is_null,
};
use datafusion_physical_expr::{
    EquivalenceProperties, Partitioning, PhysicalExpr, PhysicalSortExpr, conjunction,
};
use datafusion_physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion_physical_plan::filter::batch_filter;
use datafusion_physical_plan::filter_pushdown::{
    ChildPushdownResult, FilterPushdownPhase, FilterPushdownPropagation, PushedDown,
};
use datafusion_physical_plan::metrics::{ExecutionPlanMetricsSet, MetricsSet};
use datafusion_physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties,
    RecordBatchStream as DfRecordBatchStream, StatisticsArgs, apply_expression_roots,
};
use datatypes::arrow::datatypes::SchemaRef as ArrowSchemaRef;
use datatypes::compute::SortOptions;
use datatypes::series::SeriesOrdering;
use datatypes::series::frame::{FrameLabelMode, LabelDecodeSpec, SeriesIdentityEncoding};
use datatypes::series::raw::RawSeriesChunk;
use datatypes::series::samples::{FieldSpec, SeriesSchema};
use futures::{Stream, StreamExt};
use store_api::metadata::RegionMetadataRef;
use store_api::metric_engine_consts::{
    DATA_SCHEMA_TABLE_ID_COLUMN_NAME, DATA_SCHEMA_TSID_COLUMN_NAME,
};
use store_api::region_engine::{
    BoundTag, DictionaryCountBatch, DictionaryCountStream, ExactValueStat, MetadataAggrStats,
    PartitionRange, PrepareRequest, QueryScanContext, RawLabelSource, RawSeriesStream,
    RegionScannerRef, ScanSplit, ScanSplitKind, SendableRawSeriesStream, TableScanProgress,
    TimeRangeRows,
};
use store_api::storage::{ColumnId, RegionId, ScanRequest, TimeSeriesDistribution};

use crate::table::metrics::StreamMetrics;

pub use partial_stat_aggr::{PartialStatAggrExec, PartialStatAggrRule};
pub use term_selection::TermSelectionRule;

/// The name of [`RegionScanExec`] plan node.
pub const REGION_SCAN_EXEC_NAME: &str = "RegionScanExec";

/// Records which output partitions of one [`RegionScanExec`] reached their end.
///
/// A partition counts as finished only when its stream ended normally, which for
/// this plan is the same moment the region scanner reports its own normal
/// completion: the scanner calls `on_finish(true)` as its stream body returns and
/// only reaches that point when the read loop drained without an error, while a
/// dropped stream takes the scanner's `on_finish(false)` path instead.
///
/// Callers use this as a conservative "the source read everything it was asked
/// to read" signal. Anything short of every partition finishing, including a
/// scan with no partitions at all, reads as unfinished.
#[derive(Debug)]
pub struct ScanCompletion {
    finished: Mutex<Vec<bool>>,
}

impl ScanCompletion {
    /// Creates completion state for `total_partitions` output partitions.
    pub fn new(total_partitions: usize) -> Self {
        Self {
            finished: Mutex::new(vec![false; total_partitions]),
        }
    }

    /// Returns true only when every output partition finished.
    ///
    /// A scan without partitions has not proven anything and reads as unfinished.
    pub fn all_finished(&self) -> bool {
        let finished = self.finished.lock().unwrap();
        !finished.is_empty() && finished.iter().all(|partition| *partition)
    }

    fn mark_finished(&self, partition: usize) {
        if let Some(slot) = self.finished.lock().unwrap().get_mut(partition) {
            *slot = true;
        }
    }

    fn fresh(&self) -> Self {
        Self::new(self.finished.lock().unwrap().len())
    }
}

/// A plan to read multiple partitions from a region of a table.
#[derive(Clone)]
pub struct RegionScanExec {
    scanner: Arc<RwLock<RegionScannerRef>>,
    arrow_schema: ArrowSchemaRef,
    /// The expected output ordering for the plan.
    output_ordering: Option<Vec<PhysicalSortExpr>>,
    metric: ExecutionPlanMetricsSet,
    properties: Arc<PlanProperties>,
    append_mode: bool,
    total_rows: usize,
    is_partition_set: bool,
    // TODO(ruihang): handle TimeWindowed dist via this parameter
    distribution: Option<TimeSeriesDistribution>,
    explain_verbose: bool,
    query_memory_tracker: Option<QueryMemoryTracker>,
    /// Dynamic filters accepted by the scanner and applied to decoded output batches.
    /// The wrappers themselves remain live and are updated by their producers.
    pushed_dyn_filters: Arc<Mutex<Vec<Arc<dyn PhysicalExpr>>>>,
    /// Which output partitions reached their end.
    completion: Arc<ScanCompletion>,
    /// The request the scanner was built from.
    request: Arc<ScanRequest>,
}

impl std::fmt::Debug for RegionScanExec {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RegionScanExec")
            .field("scanner", &self.scanner)
            .field("arrow_schema", &self.arrow_schema)
            .field("output_ordering", &self.output_ordering)
            .field("metric", &self.metric)
            .field("properties", &self.properties)
            .field("append_mode", &self.append_mode)
            .field("total_rows", &self.total_rows)
            .field("is_partition_set", &self.is_partition_set)
            .field("distribution", &self.distribution)
            .field("explain_verbose", &self.explain_verbose)
            .field("pushed_dyn_filters", &self.pushed_dyn_filters)
            .finish()
    }
}

extensions_options! {
    /// Enables automatic budgeting of scan output partitions and scanner concurrency.
    pub struct AdaptiveScanParallelism {
        /// Whether the physical optimizer budgets scan parallelism automatically.
        pub enabled: bool, default = false
    }
}

impl ConfigExtension for AdaptiveScanParallelism {
    const PREFIX: &'static str = "adaptive_scan_parallelism";
}

/// Default minimum row count required before opening an additional scan output partition.
pub const DEFAULT_MIN_ROWS_PER_SCAN_PARTITION: usize = 8_192;

/// Computes the effective balancing weight for a [`PartitionRange`], substituting
/// `max(range.num_rows, unknown_fallback_weight)` for ranges with unknown row counts
/// so mixed ranges preserve at least their known row subtotal.
pub fn effective_partition_range_weight(
    range: &PartitionRange,
    unknown_fallback_weight: usize,
) -> usize {
    if range.has_unknown_rows() {
        range.num_rows.max(unknown_fallback_weight)
    } else {
        range.num_rows
    }
}

/// Computes the fallback balancing weight for unknown-row [`PartitionRange`]s in `ranges`.
pub fn unknown_partition_range_weight(
    ranges: &[PartitionRange],
    min_rows_per_partition: usize,
) -> usize {
    let max_known = ranges
        .iter()
        .filter(|range| !range.has_unknown_rows())
        .map(|range| range.num_rows)
        .max()
        .unwrap_or(0);
    max_known.max(min_rows_per_partition).max(1)
}

/// Cross-Parquet and Narthex scheduling heuristic: rows per series at the high end
/// of a Narthex IPC point range.
const SERIES_SCAN_ROWS_PER_SERIES: usize = 8;

fn ceil_sqrt(value: usize) -> usize {
    let root = value.isqrt();
    root + (root * root != value) as usize
}

/// Computes the partition count for a series scan.
///
/// Known rows are summed with saturation; `ceil(sqrt(ceil(rows / 8)))` is the
/// partition budget. The result is at least the SST file count and capped at
/// `target`; empty ranges use one partition and unknown rows keep `target`.
pub fn series_scan_partitions(
    ranges: &[PartitionRange],
    num_sst_files: usize,
    target: usize,
) -> usize {
    let target = target.max(1);
    if ranges.is_empty() {
        return 1;
    }
    if ranges.iter().any(PartitionRange::has_unknown_rows) {
        return target;
    }
    let total_rows = ranges
        .iter()
        .map(|range| range.num_rows)
        .fold(0usize, usize::saturating_add);
    let series_budget = ceil_sqrt(total_rows.div_ceil(SERIES_SCAN_ROWS_PER_SERIES));
    series_budget.max(num_sst_files).clamp(1, target)
}

/// Distribute [`PartitionRange`]s to each partition.
///
/// Currently we assign ranges to partitions according to their rows so each partition
/// has similar number of rows. This method always return `expected_partition_num` partitions.
pub fn assign_partition_ranges(
    ranges: Vec<PartitionRange>,
    expected_partition_num: usize,
) -> Vec<Vec<PartitionRange>> {
    assign_partition_ranges_with_min_rows(
        ranges,
        expected_partition_num,
        DEFAULT_MIN_ROWS_PER_SCAN_PARTITION,
    )
}

/// Distributes [`PartitionRange`]s across `expected_partition_num` partitions using
/// `(accumulated_weight, partition_range_count, partition_idx)` min-heap ordering so
/// `ranges.len() >= expected_partition_num` never produces an empty partition.
pub fn assign_partition_ranges_with_min_rows(
    mut ranges: Vec<PartitionRange>,
    expected_partition_num: usize,
    min_rows_per_partition: usize,
) -> Vec<Vec<PartitionRange>> {
    let expected_partition_num = expected_partition_num.max(1);
    if ranges.is_empty() {
        // Returns empty partitions.
        return vec![vec![]; expected_partition_num];
    }

    if ranges.len() == 1 {
        let mut vec = vec![vec![]; expected_partition_num];
        vec[0] = ranges;
        return vec;
    }

    let unknown_weight = unknown_partition_range_weight(&ranges, min_rows_per_partition);
    // Sort ranges by effective weight in descending order (stable to keep input tie order).
    ranges.sort_by_key(|b| std::cmp::Reverse(effective_partition_range_weight(b, unknown_weight)));
    let mut partition_ranges = vec![vec![]; expected_partition_num];

    #[derive(Eq, PartialEq)]
    struct HeapNode {
        accumulated_weight: usize,
        range_count: usize,
        partition_idx: usize,
    }

    impl Ord for HeapNode {
        fn cmp(&self, other: &Self) -> std::cmp::Ordering {
            // Reverse for min-heap over `(accumulated_weight, range_count, partition_idx)`.
            (
                self.accumulated_weight,
                self.range_count,
                self.partition_idx,
            )
                .cmp(&(
                    other.accumulated_weight,
                    other.range_count,
                    other.partition_idx,
                ))
                .reverse()
        }
    }

    impl PartialOrd for HeapNode {
        fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
            Some(self.cmp(other))
        }
    }

    let mut part_heap =
        BinaryHeap::from_iter((0..expected_partition_num).map(|partition_idx| HeapNode {
            accumulated_weight: 0,
            range_count: 0,
            partition_idx,
        }));

    // Assigns each range to the partition with the smallest `(weight, count, idx)`.
    for range in ranges {
        let mut node = part_heap.pop().unwrap();
        let partition_idx = node.partition_idx;
        let weight = effective_partition_range_weight(&range, unknown_weight);
        node.accumulated_weight = node.accumulated_weight.saturating_add(weight);
        node.range_count += 1;
        partition_ranges[partition_idx].push(range);
        part_heap.push(node);
    }

    partition_ranges
}

impl RegionScanExec {
    pub fn new(
        scanner: RegionScannerRef,
        request: ScanRequest,
        query_memory_tracker: Option<QueryMemoryTracker>,
    ) -> DfResult<Self> {
        let arrow_schema = scanner.schema().arrow_schema().clone();
        let scanner_props = scanner.properties();
        let mut num_output_partition = scanner_props.num_partitions();
        // The meaning of word "partition" is different in different context. For datafusion
        // it's about "parallelism" and for storage it's about "data range". Thus here we add
        // a special case to handle the situation where the number of storage partition is 0.
        if num_output_partition == 0 {
            num_output_partition = 1;
        }

        let metadata = scanner.metadata();
        // Keep the primary key columns in the order reported by the metadata (for a metric
        // region that is the physical row key order). Reordering them would let a projected
        // logical tag look like a prefix of the row key, which yields ordering and
        // partitioning claims the scanner cannot honour.
        let pk_names = metadata
            .primary_key_columns()
            .map(|col| col.column_schema.name.clone())
            .collect::<Vec<_>>();
        // A region emits rows ordered by its primary key columns and then by the time
        // index column. A primary key column that is not projected is absent from the
        // arrow schema, and it also breaks the ordering of every primary key column that
        // follows it (e.g. the physical `__table_id`/`__tsid` prefix of a metric region
        // when reading a logical table). Thus only the longest fully projected prefix of
        // the primary key can describe the output ordering, and that prefix can be empty.
        let projected_pk_prefix_len = pk_names
            .iter()
            .position(|name| Column::new_with_schema(name, &arrow_schema).is_err())
            .unwrap_or(pk_names.len());
        // Whether the projected prefix covers the whole row key.
        let all_pk_projected = projected_pk_prefix_len == pk_names.len();
        let projected_pk_names = &pk_names[..projected_pk_prefix_len];
        let pk_columns = pk_names
            .iter()
            .filter_map(
                |col| Some(Arc::new(Column::new_with_schema(col, &arrow_schema).ok()?) as _),
            )
            .collect::<Vec<_>>();
        let pk_sort_columns: Vec<PhysicalSortExpr> = projected_pk_names
            .iter()
            .filter_map(|col| {
                Some(PhysicalSortExpr::new(
                    Arc::new(Column::new_with_schema(col, &arrow_schema).ok()?) as _,
                    SortOptions {
                        descending: false,
                        nulls_first: true,
                    },
                ))
            })
            .collect::<Vec<_>>();
        let ts_col: Option<PhysicalSortExpr> = (|| {
            Some(PhysicalSortExpr::new(
                Arc::new(
                    Column::new_with_schema(
                        &metadata.time_index_column().column_schema.name,
                        &arrow_schema,
                    )
                    .ok()?,
                ) as _,
                SortOptions {
                    descending: false,
                    nulls_first: true,
                },
            ))
        })();

        let eq_props = match request.distribution {
            Some(TimeSeriesDistribution::PerSeries) => {
                let mut orderings = Vec::with_capacity(2);

                let mut pk_time_ordering = pk_sort_columns.clone();
                // The time index column extends the ordering only when the whole row key
                // precedes it; otherwise rows of different series can interleave.
                if all_pk_projected && let Some(ts) = ts_col.clone() {
                    pk_time_ordering.push(ts);
                }
                orderings.push(pk_time_ordering);

                // Only logical metric scans constrain the physical key to one source table.
                // A shared table can have the same TSID under different table IDs.
                if scanner_props.is_logical_region()
                    && let (Ok(tsid_col), Some(ts)) = (
                        Column::new_with_schema(DATA_SCHEMA_TSID_COLUMN_NAME, &arrow_schema),
                        ts_col.clone(),
                    )
                {
                    orderings.push(vec![
                        PhysicalSortExpr::new(
                            Arc::new(tsid_col) as _,
                            SortOptions {
                                descending: false,
                                nulls_first: true,
                            },
                        ),
                        ts,
                    ]);
                }

                EquivalenceProperties::new_with_orderings(arrow_schema.clone(), orderings)
            }
            Some(TimeSeriesDistribution::TimeWindowed) => {
                let mut pk_time_ordering = pk_sort_columns.clone();
                if let Some(ts) = ts_col.clone() {
                    pk_time_ordering.insert(0, ts);
                }
                EquivalenceProperties::new_with_orderings(
                    arrow_schema.clone(),
                    vec![pk_time_ordering],
                )
            }
            None => EquivalenceProperties::new(arrow_schema.clone()),
        };

        let partitioning = match request.distribution {
            Some(TimeSeriesDistribution::PerSeries) => {
                match Column::new_with_schema(DATA_SCHEMA_TSID_COLUMN_NAME, &arrow_schema) {
                    Ok(tsid_col) if scanner_props.is_logical_region() => {
                        Partitioning::Hash(vec![Arc::new(tsid_col) as _], num_output_partition)
                    }
                    _ if pk_columns.len() == pk_names.len() => {
                        Partitioning::Hash(pk_columns.clone(), num_output_partition)
                    }
                    _ => Partitioning::UnknownPartitioning(num_output_partition),
                }
            }
            Some(TimeSeriesDistribution::TimeWindowed) | None => {
                Partitioning::UnknownPartitioning(num_output_partition)
            }
        };

        let properties = Arc::new(PlanProperties::new(
            eq_props,
            partitioning,
            EmissionType::Incremental,
            Boundedness::Bounded,
        ));
        let append_mode = scanner_props.append_mode();
        let total_rows = scanner_props.total_rows();

        Ok(Self {
            scanner: Arc::new(RwLock::new(scanner)),
            arrow_schema,
            output_ordering: None,
            metric: ExecutionPlanMetricsSet::new(),
            properties,
            append_mode,
            total_rows,
            is_partition_set: false,
            distribution: request.distribution,
            explain_verbose: false,
            query_memory_tracker,
            pushed_dyn_filters: Arc::new(Mutex::new(Vec::new())),
            completion: Arc::new(ScanCompletion::new(num_output_partition)),
            // Last: this moves `request`, so every read of it above must
            // already have happened.
            request: Arc::new(request),
        })
    }

    /// Get the partition ranges of the scanner. This method will collapse the ranges into
    /// a single vector.
    pub fn get_partition_ranges(&self) -> Vec<PartitionRange> {
        let scanner = self.scanner.read().unwrap();
        let raw_ranges = &scanner.properties().partitions;

        // collapse the ranges
        let mut ranges = Vec::with_capacity(raw_ranges.len());
        for partition in raw_ranges {
            ranges.extend_from_slice(partition);
        }

        ranges
    }

    /// Similar to [`Self::get_partition_ranges`] but don't collapse the ranges.
    pub fn get_uncollapsed_partition_ranges(&self) -> Vec<Vec<PartitionRange>> {
        let scanner = self.scanner.read().unwrap();
        scanner.properties().partitions.clone()
    }

    /// Returns the progress of the scan if its ranges are numbered in key order.
    pub fn table_progress(&self) -> Option<Arc<TableScanProgress>> {
        let scanner = self.scanner.read().unwrap();
        scanner.properties().table_progress().cloned()
    }

    pub fn is_partition_set(&self) -> bool {
        self.is_partition_set
    }

    /// Returns the query-local id of the plan position this scan reads for.
    ///
    /// `None` means the query layer did not bind this scan to a position, so its
    /// completion cannot be attributed to one.
    pub fn scan_id(&self) -> Option<u32> {
        self.request.scan_id
    }

    /// Returns the region this scan reads from.
    pub fn region_id(&self) -> RegionId {
        self.scanner.read().unwrap().metadata().region_id
    }

    /// Returns the upper sequence bound this scan was bound to.
    ///
    /// This is the `H` of the exact `(C, H]` range the query layer bound, and is
    /// the value a completion proves once every partition finished.
    pub fn sequence_upper_bound(&self) -> Option<u64> {
        self.request.memtable_max_sequence
    }

    /// Returns which output partitions of this scan reached their end.
    pub fn completion(&self) -> &Arc<ScanCompletion> {
        &self.completion
    }

    /// Returns true when this logical-region scan may be planned with only the logical tags its
    /// own output schema projects.
    pub fn supports_partial_label_projection(&self) -> bool {
        let scanner = self.scanner.read().unwrap();
        scanner.properties().is_logical_region()
            && scanner.raw_series_identity_encoding() == SeriesIdentityEncoding::MetricId
    }

    /// Returns the number of distinct SST files scanned by this scanner.
    pub fn num_sst_files(&self) -> usize {
        self.scanner.read().unwrap().properties().num_sst_files()
    }

    pub fn request(&self) -> &ScanRequest {
        &self.request
    }

    /// Count one projected string path only when every source row contributes.
    /// A residual dynamic filter must still see the original rows.
    pub fn scan_dictionary_counts(
        &self,
        path: Arc<[String]>,
        partition: usize,
        context: &TaskContext,
    ) -> Option<DictionaryCountStream> {
        if !self.pushed_dyn_filters.lock().unwrap().is_empty()
            || self.arrow_schema.fields().len() != 1
            || path.first()? != self.arrow_schema.field(0).name()
            || !self.request.filters.is_empty()
            || self.request.limit.is_some()
        {
            return None;
        }
        let span = region_scan_span(context, partition);
        let _enter = span.enter();
        let scanner = self.scanner.read().unwrap();
        let schema = scanner.schema();
        let mut stream =
            scanner.scan_dictionary_counts(path, self.explain_verbose, &self.metric, partition)?;
        drop(scanner);
        drop(_enter);
        let metrics = StreamMetrics::new(&self.metric, partition);
        let mut tracker = self
            .query_memory_tracker
            .as_ref()
            .map(QueryMemoryTracker::new_stream_tracker);
        let mut start = None;
        Some(Box::pin(futures::stream::poll_fn(move |cx| {
            let _enter = span.enter();
            start.get_or_insert_with(Instant::now);
            let result = {
                let _timer = metrics.poll_timer();
                std::task::ready!(stream.poll_next_unpin(cx))
            };
            let Some(item) = result else {
                return Poll::Ready(None);
            };
            let item = item?;
            if let Some(start) = start.take() {
                metrics.record_await_duration(start.elapsed());
            }
            let (rows, bytes) = match &item {
                DictionaryCountBatch::Rows(batch) => {
                    let batch = RecordBatch::from_df_record_batch(schema.clone(), batch.clone());
                    (batch.num_rows(), batch.logical_slice_memory_size())
                }
                DictionaryCountBatch::Counts(counts) => {
                    let strings = counts
                        .iter()
                        .filter_map(|(key, _)| key.as_ref())
                        .map(String::len)
                        .sum::<usize>();
                    (counts.len(), size_of_val(counts.as_slice()) + strings)
                }
            };
            if let Some(tracker) = &mut tracker {
                tracker.track(bytes).map_err(BoxedError::new)?;
            }
            metrics.record_output(rows);
            metrics.record_output_bytes(bytes);
            Poll::Ready(Some(Ok(item)))
        })))
    }

    pub fn scanner_metadata(&self) -> RegionMetadataRef {
        self.scanner.read().unwrap().metadata()
    }

    /// Returns true if the scan reads a metric engine region, either a logical region or
    /// the physical region shared by logical regions.
    pub fn reads_metric_region(&self) -> bool {
        let scanner = self.scanner.read().unwrap();
        scanner.properties().is_logical_region()
            || scanner
                .metadata()
                .column_by_name(DATA_SCHEMA_TABLE_ID_COLUMN_NAME)
                .is_some()
    }

    /// Returns true if dynamic filters were pushed into this scan.
    pub fn has_pushed_dyn_filters(&self) -> bool {
        !self.pushed_dyn_filters.lock().unwrap().is_empty()
    }

    /// See [store_api::region_engine::RegionScanner::time_range_fingerprints].
    pub fn time_range_fingerprints(&self, ranges: &[(Timestamp, Timestamp)]) -> Vec<TimeRangeRows> {
        self.scanner.read().unwrap().time_range_fingerprints(ranges)
    }

    pub fn scanner_type(&self) -> String {
        let scanner = self.scanner.read().unwrap();
        scanner.name().to_string()
    }

    /// Returns the internal concurrency target configured on the underlying scanner.
    pub fn scanner_target_partitions(&self) -> usize {
        self.scanner
            .read()
            .unwrap()
            .properties()
            .target_partitions()
    }

    /// Returns true if static scanner statistics prove this scan produces 0 rows.
    pub fn is_proven_empty(&self) -> bool {
        if self.has_pushed_dyn_filters() {
            return false;
        }
        let scanner = self.scanner.read().unwrap();
        let rows = scanner.properties().exact_num_rows().or_else(|| {
            (self.append_mode
                && scanner.properties().total_rows_is_exact()
                && !scanner.has_predicate_without_region())
            .then_some(self.total_rows)
        });
        rows == Some(0)
    }

    /// Updates partition ranges while decoupling DataFusion's output partition count
    /// (`partitions.len().max(1)`) from the scanner's internal concurrency budget
    /// (`scanner_target_partitions`).
    pub fn with_adaptive_partitions(
        &self,
        partitions: Vec<Vec<PartitionRange>>,
        scanner_target_partitions: usize,
    ) -> Result<Self, BoxedError> {
        if self.is_partition_set {
            warn!("Setting partition ranges more than once for RegionScanExec");
        }

        let output_partitions = partitions.len().max(1);
        let scanner_target_partitions = scanner_target_partitions.max(output_partitions);

        let mut properties = self.properties.as_ref().clone();
        let new_partitioning = match properties.partitioning {
            Partitioning::Hash(ref columns, _) => {
                Partitioning::Hash(columns.clone(), output_partitions)
            }
            _ => Partitioning::UnknownPartitioning(output_partitions),
        };
        properties.partitioning = new_partitioning;

        {
            let mut scanner = self.scanner.write().unwrap();
            scanner.prepare(
                PrepareRequest::default()
                    .with_ranges(partitions)
                    .with_target_partitions(scanner_target_partitions),
            )?;
        }

        Ok(Self {
            scanner: self.scanner.clone(),
            arrow_schema: self.arrow_schema.clone(),
            output_ordering: self.output_ordering.clone(),
            metric: self.metric.clone(),
            properties: Arc::new(properties),
            append_mode: self.append_mode,
            total_rows: self.total_rows,
            is_partition_set: true,
            distribution: self.distribution,
            explain_verbose: self.explain_verbose,
            query_memory_tracker: self.query_memory_tracker.clone(),
            pushed_dyn_filters: self.pushed_dyn_filters.clone(),
            // The new layout has different partitions, so completions recorded
            // against the old one say nothing about it.
            completion: Arc::new(ScanCompletion::new(output_partitions)),
            request: self.request.clone(),
        })
    }

    /// Update the partition ranges of underlying scanner.
    pub fn with_new_partitions(
        &self,
        partitions: Vec<Vec<PartitionRange>>,
        target_partitions: usize,
    ) -> Result<Self, BoxedError> {
        if self.is_partition_set {
            warn!("Setting partition ranges more than once for RegionScanExec");
        }

        let mut properties = self.properties.as_ref().clone();
        let new_partitioning = match properties.partitioning {
            Partitioning::Hash(ref columns, _) => {
                Partitioning::Hash(columns.clone(), target_partitions)
            }
            _ => Partitioning::UnknownPartitioning(target_partitions),
        };
        properties.partitioning = new_partitioning;

        {
            let mut scanner = self.scanner.write().unwrap();
            scanner.prepare(
                PrepareRequest::default()
                    .with_ranges(partitions)
                    .with_target_partitions(target_partitions),
            )?;
        }

        Ok(Self {
            scanner: self.scanner.clone(),
            arrow_schema: self.arrow_schema.clone(),
            output_ordering: self.output_ordering.clone(),
            metric: self.metric.clone(),
            properties: Arc::new(properties),
            append_mode: self.append_mode,
            total_rows: self.total_rows,
            is_partition_set: true,
            distribution: self.distribution,
            explain_verbose: self.explain_verbose,
            query_memory_tracker: self.query_memory_tracker.clone(),
            pushed_dyn_filters: self.pushed_dyn_filters.clone(),
            // The new layout has different partitions, so completions recorded
            // against the old one say nothing about it.
            completion: Arc::new(ScanCompletion::new(target_partitions)),
            request: self.request.clone(),
        })
    }

    pub fn distribution(&self) -> Option<TimeSeriesDistribution> {
        self.distribution
    }

    pub fn with_distinguish_partition_range(&self, distinguish_partition_range: bool) {
        let mut scanner = self.scanner.write().unwrap();
        // set distinguish_partition_range won't fail
        let _ = scanner.prepare(
            PrepareRequest::default().with_distinguish_partition_range(distinguish_partition_range),
        );
    }

    pub fn time_index(&self) -> String {
        self.scanner
            .read()
            .unwrap()
            .metadata()
            .time_index_column()
            .column_schema
            .name
            .clone()
    }

    pub fn tag_columns(&self) -> Vec<String> {
        self.scanner
            .read()
            .unwrap()
            .metadata()
            .primary_key_columns()
            .map(|col| col.column_schema.name.clone())
            .collect()
    }

    pub fn set_explain_verbose(&mut self, explain_verbose: bool) {
        self.explain_verbose = explain_verbose;
    }

    /// Resolves a projected column name against the scanner's physical region
    /// metadata snapshot.
    pub fn column_id_by_name(&self, name: &str) -> Option<ColumnId> {
        self.scanner
            .read()
            .unwrap()
            .metadata()
            .column_by_name(name)
            .map(|col| col.column_id)
    }

    /// Clones prepared metadata statistics for a complete scan without a
    /// residual split, provided the scan has not been partitioned or given
    /// dynamic filters.
    pub fn peek_complete_metadata_aggr_stats(&self) -> Option<MetadataAggrStats> {
        if self.is_partition_set || !self.pushed_dyn_filters.lock().unwrap().is_empty() {
            return None;
        }
        let scanner = self.scanner.read().unwrap();
        if scanner.statistics_split_stats().is_some() {
            return None;
        }
        scanner.properties().metadata_aggr_stats().cloned()
    }

    /// Clones the metadata statistics of a prepared split without consuming
    /// the split.
    pub fn peek_statistics_split_stats(&self) -> Option<MetadataAggrStats> {
        if self.is_partition_set || !self.pushed_dyn_filters.lock().unwrap().is_empty() {
            return None;
        }
        self.scanner
            .read()
            .unwrap()
            .statistics_split_stats()
            .cloned()
    }

    /// Takes the statistics split the scanner prepared for metadata
    /// aggregation. Returns the proven metadata statistics and a scan of the
    /// residual sources with this scan's settings. Returns `None` if there is
    /// no split, or if the scan was partitioned or received dynamic filters
    /// since the split was prepared.
    pub fn take_statistics_split(&self) -> DfResult<Option<(MetadataAggrStats, Self)>> {
        let Some(ScanSplit::Statistics(split)) = self.take_split(ScanSplitKind::Statistics) else {
            return Ok(None);
        };
        // `new` only reads the distribution from the request.
        let request = ScanRequest {
            distribution: self.distribution,
            ..Default::default()
        };
        let mut residual = Self::new(split.residual, request, self.query_memory_tracker.clone())?;
        residual.output_ordering = self.output_ordering.clone();
        residual.explain_verbose = self.explain_verbose;
        Ok(Some((split.stats, residual)))
    }

    /// Takes the term selection the scanner prepared. Returns a scan of the
    /// proven rows without the filtered column and a scan of the other rows
    /// with the original filters, neither with this scan's distribution or
    /// ordering. Returns `None` if there is no selection, or if the scan was
    /// partitioned or received dynamic filters.
    pub fn take_term_selection(&self) -> DfResult<Option<(Self, Self)>> {
        let Some(ScanSplit::TermRows(selection)) = self.take_split(ScanSplitKind::TermRows) else {
            return Ok(None);
        };
        let part = |scanner| {
            let mut part = Self::new(
                scanner,
                ScanRequest::default(),
                self.query_memory_tracker.clone(),
            )?;
            part.explain_verbose = self.explain_verbose;
            Ok::<_, DataFusionError>(part)
        };
        Ok(Some((part(selection.proven)?, part(selection.residual)?)))
    }

    /// Takes the split of `kind` the scanner prepared, unless the scan was
    /// partitioned or received dynamic filters since.
    fn take_split(&self, kind: ScanSplitKind) -> Option<ScanSplit> {
        if self.is_partition_set || !self.pushed_dyn_filters.lock().unwrap().is_empty() {
            return None;
        }
        self.scanner.write().unwrap().take_split(kind)
    }

    /// Adds dynamic filters directly to the underlying region scanner predicate.
    ///
    /// This is the same mutation path used by DataFusion child-filter pushdown. Remote dynamic
    /// filter updates install their shared runtime wrapper through this method at scan build time
    /// and later update the wrapper state out-of-band.
    pub fn add_dyn_filters_to_predicate(
        &self,
        filter_exprs: Vec<Arc<dyn PhysicalExpr>>,
    ) -> Vec<bool> {
        self.scanner
            .write()
            .unwrap()
            .add_dyn_filter_to_predicate(filter_exprs)
    }

    pub fn query_load_region_id(&self) -> Option<u64> {
        self.scanner
            .read()
            .unwrap()
            .properties()
            .query_load_region_id()
            .map(|region_id| region_id.as_u64())
    }

    pub fn query_stat_counters(&self) -> Option<RegionQueryStatCounters> {
        self.scanner
            .read()
            .unwrap()
            .properties()
            .query_stat_counters()
    }

    /// Resolves authorized logical names against this prepared scanner's physical metadata,
    /// then selects a native raw-series leaf.
    ///
    /// The caller is responsible for authorizing the logical table and supplying its complete
    /// logical tag names and requested field names. This method resolves them only against this
    /// scanner's metadata snapshot.
    pub fn try_to_named_series_scan(
        self: Arc<Self>,
        metric_name: &str,
        logical_tags: &[String],
        field_names: &[String],
    ) -> DfResult<Option<Arc<SeriesScanExec>>> {
        // Raw series streams do not report per-scan partition completion.
        if self.scan_id().is_some() {
            return Ok(None);
        }
        if !self.is_partition_set || field_names.is_empty() {
            return Ok(None);
        }
        if !self.pushed_dyn_filters.lock().unwrap().is_empty() {
            return Ok(None);
        }
        let (metadata, expected_field_ids, fields, tags) = {
            let scanner = self.scanner.read().unwrap();
            let metadata = scanner.metadata();
            let primary_key_ids = metadata
                .primary_key_columns()
                .map(|column| column.column_id)
                .collect::<HashSet<_>>();
            let mut names = HashSet::new();
            let mut column_ids = HashSet::new();
            let mut tags = Vec::with_capacity(logical_tags.len());
            for name in logical_tags {
                if !names.insert(name.as_str())
                    || name == "__name__"
                    || store_api::metric_engine_consts::is_metric_engine_internal_column(name)
                    || store_api::storage::consts::is_internal_column(name)
                {
                    return Ok(None);
                }
                let Some(column) = metadata.column_by_name(name) else {
                    return Ok(None);
                };
                if column.semantic_type != SemanticType::Tag
                    || store_api::storage::consts::ReservedColumnId::is_reserved(column.column_id)
                    || !primary_key_ids.contains(&column.column_id)
                    || !column_ids.insert(column.column_id)
                {
                    return Ok(None);
                }
                tags.push(BoundTag {
                    column_id: column.column_id,
                    name: Arc::from(name.as_str()),
                });
            }

            let mut fields = Vec::with_capacity(field_names.len());
            let mut expected_field_ids = Vec::with_capacity(field_names.len());
            for name in field_names {
                if !names.insert(name.as_str())
                    || name == "__name__"
                    || store_api::metric_engine_consts::is_metric_engine_internal_column(name)
                    || store_api::storage::consts::is_internal_column(name)
                {
                    return Ok(None);
                }
                let Some(column) = metadata.column_by_name(name) else {
                    return Ok(None);
                };
                if column.semantic_type != SemanticType::Field
                    || store_api::storage::consts::ReservedColumnId::is_reserved(column.column_id)
                    || !column_ids.insert(column.column_id)
                {
                    return Ok(None);
                }
                expected_field_ids.push(column.column_id);
                fields.push(FieldSpec {
                    name: Arc::from(name.as_str()),
                });
            }
            (metadata, expected_field_ids, fields, tags)
        };
        // The requested field sequence must exactly match the scanner's projected field IDs.
        let projected = self
            .arrow_schema
            .fields()
            .iter()
            .filter_map(|field| {
                metadata
                    .column_by_name(field.name())
                    .filter(|column| column.semantic_type == SemanticType::Field)
                    .map(|column| column.column_id)
            })
            .collect::<Vec<_>>();
        if expected_field_ids != projected {
            return Ok(None);
        }
        let source = RawLabelSource::PrimaryKey {
            metric_name: Arc::from(metric_name),
            physical_metadata: metadata,
            logical_tags: tags.into(),
        };
        let schema = Arc::new(SeriesSchema {
            fields: fields.into(),
            eval_grid: None,
        });
        let Some(native) = self.try_to_series_scan(source)? else {
            return Ok(None);
        };
        if native.series_schema.eval_grid.is_some()
            || native.series_schema.fields.len() != schema.fields.len()
            || native
                .series_schema
                .fields
                .iter()
                .zip(schema.fields.iter())
                .any(|(actual, expected)| actual.name != expected.name)
        {
            return Ok(None);
        }
        Ok(Some(native))
    }

    /// Builds a native raw-series leaf when the scanner's current preparation supports it.
    /// Finish partition preparation before selecting or executing this leaf. Callers must
    /// already have resolved the authorized scanner and logical binding; this method does not
    /// authenticate them.
    pub fn try_to_series_scan(
        self: Arc<Self>,
        label_source: RawLabelSource,
    ) -> DfResult<Option<Arc<SeriesScanExec>>> {
        // Raw series streams do not report per-scan partition completion.
        if self.scan_id().is_some() {
            return Ok(None);
        }
        if !self.pushed_dyn_filters.lock().unwrap().is_empty() {
            return Ok(None);
        }
        let scanner = self.scanner.read().unwrap();
        let Some(schema) = scanner
            .raw_series_schema(&label_source)
            .map_err(|e| DataFusionError::External(Box::new(e)))?
        else {
            return Ok(None);
        };
        let ordering = scanner
            .raw_series_ordering()
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
        // A scan's planned ordering is a guarantee its own partitions keep. Interleaved is a
        // transport annotation for fragments several producers contribute; it is not something a
        // single scanner can promise, so a scan that planned it is refused here.
        if ordering == SeriesOrdering::Interleaved {
            return Err(DataFusionError::Plan(
                "a scan cannot plan interleaved raw series ordering".into(),
            ));
        }
        let frame_labels = if scanner
            .raw_series_has_explicit_labels(&label_source)
            .map_err(|e| DataFusionError::External(Box::new(e)))?
        {
            RawLabelSource::Explicit
        } else {
            label_source.clone()
        };
        let arrow_schema =
            scanner
                .raw_series_identity_encoding()
                .declare(raw_series_frame_schema_with_ordering(
                    &schema,
                    &frame_labels,
                    ordering,
                )?);
        let partition_count = scanner.properties().num_partitions().max(1);
        let properties = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(arrow_schema.clone()),
            Partitioning::UnknownPartitioning(partition_count),
            EmissionType::Incremental,
            Boundedness::Bounded,
        ));
        drop(scanner);
        Ok(Some(Arc::new(SeriesScanExec {
            scan: self,
            label_source: frame_labels,
            scan_binding: label_source,
            series_schema: schema,
            arrow_schema,
            ordering,
            properties,
        })))
    }
}

/// Native physical leaf that packs a prepared region scanner's raw series chunks.
/// Do not prepare, reset, or execute concurrently through scanner aliases.
pub struct SeriesScanExec {
    label_source: RawLabelSource,
    scan: Arc<RegionScanExec>,
    scan_binding: RawLabelSource,
    series_schema: Arc<SeriesSchema>,
    arrow_schema: ArrowSchemaRef,
    ordering: SeriesOrdering,
    properties: Arc<PlanProperties>,
}

impl std::fmt::Debug for SeriesScanExec {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let source = match &self.scan_binding {
            RawLabelSource::Explicit => "explicit",
            RawLabelSource::PrimaryKey { .. } => "primary_key",
        };
        f.debug_struct("SeriesScanExec")
            .field("source", &source)
            .field("fields", &self.series_schema.fields.len())
            .field(
                "partitions",
                &self.properties.output_partitioning().partition_count(),
            )
            .finish()
    }
}

impl SeriesScanExec {
    /// Returns the immutable label binding supplied to the storage scan.
    pub fn scan_binding(&self) -> &RawLabelSource {
        &self.scan_binding
    }

    /// Returns the label representation carried by output frames.
    pub fn label_source(&self) -> &RawLabelSource {
        &self.label_source
    }

    /// Returns true if the underlying scan reads one logical metric region, including a
    /// physical metric region constrained by a table-ID filter.
    pub fn is_logical_region(&self) -> bool {
        self.scan
            .scanner
            .read()
            .unwrap()
            .properties()
            .is_logical_region()
    }

    pub fn series_schema(&self) -> &Arc<SeriesSchema> {
        &self.series_schema
    }

    /// Returns the producer ordering captured when this scan was prepared.
    pub fn raw_series_ordering(&self) -> SeriesOrdering {
        self.ordering
    }

    pub fn query_load_region_id(&self) -> Option<u64> {
        self.scan.query_load_region_id()
    }

    pub fn query_stat_counters(&self) -> Option<RegionQueryStatCounters> {
        self.scan.query_stat_counters()
    }
}

impl SeriesScanExec {
    /// Opens a typed scan when the scan is not governed by the frame memory tracker.
    ///
    /// The typed consumer accounts for retained chunks separately. Scans that enforce frame
    /// memory limits still execute through the tracked RecordBatch path.
    pub fn execute_raw_series(
        &self,
        partition: usize,
        context: &TaskContext,
    ) -> DfResult<Option<SendableRawSeriesStream>> {
        if self.scan.query_memory_tracker.is_some() {
            return Ok(None);
        }
        let (inner, span) = self.open_raw_series(partition, context)?;
        let decode = inner.label_decode_spec();
        let labels = if decode.is_some() {
            FrameLabelMode::Key
        } else {
            FrameLabelMode::Explicit
        };
        if inner.identity_encoding().declare(frame_schema_with(
            inner.schema(),
            labels,
            decode,
            inner.ordering(),
        )?) != self.arrow_schema
        {
            return Err(DataFusionError::Execution(
                "raw series label representation changed after planning".into(),
            ));
        }
        Ok(Some(Box::pin(RawScanStream {
            validator: SequenceValidator::new(inner.ordering()),
            label_mode: labels,
            done: false,
            inner,
            metric: StreamMetrics::new(&self.scan.metric, partition),
            span,
            await_timer: None,
        })))
    }

    fn open_raw_series(
        &self,
        partition: usize,
        context: &TaskContext,
    ) -> DfResult<(SendableRawSeriesStream, Span)> {
        let partitions = self.properties.output_partitioning().partition_count();
        if partition >= partitions {
            return Err(DataFusionError::Execution(format!(
                "partition {partition} out of bounds for {partitions} partitions"
            )));
        }
        if !self.scan.pushed_dyn_filters.lock().unwrap().is_empty() {
            return Err(DataFusionError::Execution(
                "dynamic filters changed after native series planning".into(),
            ));
        }
        let tracing_context = TracingContext::from_json(context.session_id().as_str());
        let span = tracing_context.attach(common_telemetry::tracing::info_span!(
            "read_from_region",
            partition = partition
        ));
        let _enter = span.enter();
        let ctx = QueryScanContext {
            explain_verbose: self.scan.explain_verbose,
            memory_pool: context.memory_pool().clone(),
        };
        let scanner = self.scan.scanner.read().unwrap();
        let current = scanner
            .raw_series_schema(&self.scan_binding)
            .map_err(|e| DataFusionError::External(Box::new(e)))?
            .ok_or_else(|| {
                DataFusionError::Execution("raw series capability changed after planning".into())
            })?;
        let current_ordering = scanner
            .raw_series_ordering()
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
        let frame_labels = if scanner
            .raw_series_has_explicit_labels(&self.scan_binding)
            .map_err(|e| DataFusionError::External(Box::new(e)))?
        {
            RawLabelSource::Explicit
        } else {
            self.scan_binding.clone()
        };
        let current_frame =
            scanner
                .raw_series_identity_encoding()
                .declare(raw_series_frame_schema_with_ordering(
                    &current,
                    &frame_labels,
                    current_ordering,
                )?);
        if current_frame != self.arrow_schema
            || scanner.properties().num_partitions().max(1) != partitions
        {
            return Err(DataFusionError::Execution(
                "raw series schema or prepared partitions changed after planning".into(),
            ));
        }
        let raw = scanner
            .scan_series_partition(&ctx, &self.scan.metric, partition, &self.scan_binding)
            .map_err(|e| DataFusionError::External(Box::new(e)))?
            .ok_or_else(|| {
                DataFusionError::Execution(
                    "raw series capability disappeared during execution".into(),
                )
            })?;
        if raw.ordering() != current_ordering {
            return Err(DataFusionError::Execution(
                "raw series stream ordering does not match its planned guarantee".into(),
            ));
        }
        if raw.schema().fields.len() != self.series_schema.fields.len()
            || raw
                .schema()
                .fields
                .iter()
                .zip(self.series_schema.fields.iter())
                .any(|(a, b)| a.name != b.name)
            || raw.schema().eval_grid.is_some()
            || !same_label_source(raw.label_source(), &self.scan_binding)
        {
            return Err(DataFusionError::Execution(
                "raw series stream does not match its planned binding".into(),
            ));
        }
        drop(_enter);
        Ok((raw, span))
    }
}

struct RawScanStream {
    validator: SequenceValidator,
    label_mode: FrameLabelMode,
    done: bool,
    inner: SendableRawSeriesStream,
    metric: StreamMetrics,
    span: Span,
    await_timer: Option<Instant>,
}

impl Stream for RawScanStream {
    type Item = Result<RawSeriesChunk, BoxedError>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        if this.done {
            return Poll::Ready(None);
        }
        let budget = std::task::ready!(tokio::task::coop::poll_proceed(cx));
        let _enter = this.span.enter();
        let timer = this.metric.poll_timer();
        this.await_timer.get_or_insert(Instant::now());
        let result = this.inner.as_mut().poll_next(cx);
        drop(timer);
        let Poll::Ready(chunk) = result else {
            return Poll::Pending;
        };
        budget.made_progress();
        if let Some(started) = this.await_timer.take() {
            this.metric.record_await_duration(started.elapsed());
        }
        match chunk {
            Some(Ok(chunk)) => {
                let validation = (|| {
                    this.validator.validate(&chunk).map_err(raw_scan_error)?;
                    if chunk.metric.is_some() != (this.label_mode == FrameLabelMode::Explicit) {
                        return Err(raw_scan_error(
                            "raw chunk label mode does not match frame mode",
                        ));
                    }
                    RawSeriesChunk::try_new(
                        this.inner.schema(),
                        chunk.identity,
                        chunk.metric,
                        chunk.time,
                        chunk.fields,
                        chunk.is_last,
                    )
                    .map_err(BoxedError::new)
                })();
                if let Ok(chunk) = &validation {
                    this.metric.record_output(chunk.time.len());
                    this.metric
                        .record_output_bytes(raw_series_chunk_memory_size(chunk));
                } else {
                    this.done = true;
                }
                Poll::Ready(Some(validation))
            }
            Some(Err(error)) => {
                this.done = true;
                Poll::Ready(Some(Err(error)))
            }
            None => {
                this.done = true;
                Poll::Ready(
                    this.validator
                        .finish()
                        .err()
                        .map(|error| Err(raw_scan_error(error))),
                )
            }
        }
    }
}

fn raw_scan_error(error: impl std::fmt::Display) -> BoxedError {
    BoxedError::new(PlainError::new(error.to_string(), StatusCode::Unexpected))
}

impl RawSeriesStream for RawScanStream {
    fn identity_encoding(&self) -> datatypes::series::frame::SeriesIdentityEncoding {
        self.inner.identity_encoding()
    }
    fn schema(&self) -> &Arc<SeriesSchema> {
        self.inner.schema()
    }

    fn label_source(&self) -> &RawLabelSource {
        self.inner.label_source()
    }

    fn label_decode_spec(&self) -> Option<&LabelDecodeSpec> {
        self.inner.label_decode_spec()
    }

    fn ordering(&self) -> SeriesOrdering {
        self.inner.ordering()
    }
}

fn same_label_source(left: &RawLabelSource, right: &RawLabelSource) -> bool {
    match (left, right) {
        (RawLabelSource::Explicit, RawLabelSource::Explicit) => true,
        (
            RawLabelSource::PrimaryKey {
                metric_name: lm,
                physical_metadata: lp,
                logical_tags: lt,
            },
            RawLabelSource::PrimaryKey {
                metric_name: rm,
                physical_metadata: rp,
                logical_tags: rt,
            },
        ) => {
            lm == rm
                && Arc::ptr_eq(lp, rp)
                && lt.len() == rt.len()
                && lt
                    .iter()
                    .zip(rt.iter())
                    .all(|(l, r)| l.name == r.name && l.column_id == r.column_id)
        }
        _ => false,
    }
}

impl DisplayAs for SeriesScanExec {
    fn fmt_as(&self, t: DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        let source = match &self.scan_binding {
            RawLabelSource::Explicit => "explicit",
            RawLabelSource::PrimaryKey { .. } => "primary_key",
        };
        write!(
            f,
            "SeriesScanExec: source={source}, fields={}, partitions={}",
            self.series_schema.fields.len(),
            self.properties.output_partitioning().partition_count()
        )?;
        if matches!(t, DisplayFormatType::Verbose) {
            f.write_str(", ")?;
            self.scan.fmt_as(t, f)?;
        }
        Ok(())
    }
}

impl ExecutionPlan for SeriesScanExec {
    fn schema(&self) -> ArrowSchemaRef {
        self.arrow_schema.clone()
    }
    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }
    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![]
    }
    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> datafusion_common::Result<TreeNodeRecursion>,
    ) -> datafusion_common::Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }
    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> datafusion_common::Result<Arc<dyn ExecutionPlan>> {
        if !children.is_empty() {
            return Err(DataFusionError::Plan("SeriesScanExec is a leaf".into()));
        }
        Ok(self)
    }
    fn name(&self) -> &str {
        SERIES_SCAN_EXEC_NAME
    }
    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.scan.metric.clone_inner())
    }
    fn reset_state(self: Arc<Self>) -> DfResult<Arc<dyn ExecutionPlan>> {
        self.scan.scanner.write().unwrap().reset_state();
        self.scan.pushed_dyn_filters.lock().unwrap().clear();
        Ok(self)
    }
    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> DfResult<DfSendableRecordBatchStream> {
        let (raw, span) = self.open_raw_series(partition, &context)?;
        let _enter = span.enter();
        // This stream is polled by the query engine's DataFusion execution, whose runtimes are
        // built with the time driver enabled, so the packer may hold a partially filled batch across
        // a pending period instead of publishing one batch per source wakeup.
        let packed = pack_raw_series_with(raw, PendingBatching::Deadline)?;
        if packed.schema() != self.arrow_schema {
            return Err(DataFusionError::Execution(
                "raw series label representation changed after planning".into(),
            ));
        }
        let stream = RecordBatchStreamAdapter::try_new(packed)
            .map_err(|e| DataFusionError::External(Box::new(BoxedError::new(e))))?;
        let stream: SendableRecordBatchStream = Box::pin(stream);
        let stream = if let Some(tracker) = &self.scan.query_memory_tracker {
            Box::pin(MemoryTrackedStream::new(stream, tracker.clone())) as SendableRecordBatchStream
        } else {
            stream
        };
        drop(_enter);
        Ok(Box::pin(StreamWithMetricWrapper {
            stream,
            metric: StreamMetrics::new(&self.scan.metric, partition),
            span,
            await_timer: None,
            dyn_filter: None,
        }))
    }
}

fn region_scan_span(context: &TaskContext, partition: usize) -> Span {
    let tracing_context = TracingContext::from_json(context.session_id().as_str());
    tracing_context.attach(common_telemetry::tracing::info_span!(
        "read_from_region",
        partition = partition
    ))
}

impl ExecutionPlan for RegionScanExec {
    fn schema(&self) -> ArrowSchemaRef {
        self.arrow_schema.clone()
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![]
    }

    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> datafusion_common::Result<TreeNodeRecursion>,
    ) -> datafusion_common::Result<TreeNodeRecursion> {
        let pushed_dyn_filters = self.pushed_dyn_filters.lock().unwrap().clone();
        let scanner_dyn_filters = self
            .scanner
            .try_read()
            .map(|scanner| scanner.dyn_filters())
            .unwrap_or_default();
        apply_expression_roots(
            self.output_ordering
                .iter()
                .flat_map(|ordering| ordering.iter().map(|sort_expr| &sort_expr.expr))
                .chain(pushed_dyn_filters.iter())
                .chain(
                    scanner_dyn_filters.iter().filter(|expr| {
                        !pushed_dyn_filters.iter().any(|existing| existing == *expr)
                    }),
                ),
            f,
        )
    }

    fn with_new_children(
        self: Arc<Self>,
        _children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> datafusion_common::Result<Arc<dyn ExecutionPlan>> {
        Ok(self)
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> datafusion_common::Result<DfSendableRecordBatchStream> {
        let span = region_scan_span(&context, partition);
        let enter = span.enter();

        let ctx = QueryScanContext {
            explain_verbose: self.explain_verbose,
            memory_pool: context.memory_pool().clone(),
        };
        let stream = self
            .scanner
            .read()
            .unwrap()
            .scan_partition(&ctx, &self.metric, partition)
            .map_err(|e| DataFusionError::External(Box::new(e)))?;

        let stream = if let Some(tracker) = &self.query_memory_tracker {
            Box::pin(MemoryTrackedStream::new(stream, tracker.clone()))
        } else {
            stream
        };

        drop(enter);
        let dyn_filter = {
            let filters = self.pushed_dyn_filters.lock().unwrap().clone();
            let guarded_filters = filters.into_iter().map(|filter| {
                filter.children().iter().try_fold(
                    filter.clone() as Arc<dyn PhysicalExpr>,
                    |acc, child| {
                        let guarded: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
                            acc,
                            Operator::Or,
                            is_null((*child).clone())?,
                        ));
                        Ok::<_, datafusion_common::DataFusionError>(guarded)
                    },
                )
            });
            let guarded_filters = guarded_filters.collect::<DfResult<Vec<_>>>()?;
            (!guarded_filters.is_empty()).then(|| conjunction(guarded_filters))
        };
        let stream_metrics = StreamMetrics::new(&self.metric, partition);
        let stream = Box::pin(StreamWithMetricWrapper {
            stream,
            metric: stream_metrics,
            span,
            await_timer: None,
            dyn_filter,
        });
        if self.scan_id().is_none() {
            return Ok(stream);
        }
        Ok(Box::pin(CompletionTrackedStream {
            stream,
            completion: Some(self.completion.clone()),
            partition,
        }))
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metric.clone_inner())
    }

    fn reset_state(self: Arc<Self>) -> DfResult<Arc<dyn ExecutionPlan>> {
        self.scanner.write().unwrap().reset_state();
        self.pushed_dyn_filters.lock().unwrap().clear();
        // A reset plan is planned for execution again, so the completions of the
        // previous run must not carry over.
        if self.scan_id().is_none() {
            return Ok(self);
        }
        // Already-open streams keep the old tracker, even if they drain after reset.
        let mut next = (*self).clone();
        next.completion = Arc::new(self.completion.fresh());
        Ok(Arc::new(next))
    }

    fn statistics_from_inputs(
        &self,
        _input_stats: &[Arc<Statistics>],
        args: &StatisticsArgs,
    ) -> DfResult<Arc<Statistics>> {
        if args.partition().is_some() || !self.pushed_dyn_filters.lock().unwrap().is_empty() {
            return Ok(Arc::new(Statistics::new_unknown(self.schema().as_ref())));
        }

        let scanner = self.scanner.read().unwrap();
        let metadata = scanner.metadata();
        let prepared = scanner.properties().metadata_aggr_stats();
        let rows = prepared.and_then(|stats| stats.exact_rows).or_else(|| {
            (self.append_mode
                && scanner.properties().total_rows_is_exact()
                && !scanner.has_predicate_without_region())
            .then_some(self.total_rows)
        });
        let statistics = if let Some(rows) = rows {
            // Only publish column statistics that were proved under row-set
            // equivalence (`exact_rows.is_some()`). DataFusion answers
            // `count(col)` as `num_rows - null_count` and `count(DISTINCT col)`
            // as `distinct_count` without scanning, so unproven statistics must
            // stay absent.
            let column_statistics = self
                .arrow_schema
                .fields
                .iter()
                .map(|field| {
                    let col_stats = metadata.column_by_name(field.name()).and_then(|col| {
                        prepared.and_then(|stats| stats.columns.get(&col.column_id))
                    });
                    let null_count = if !field.is_nullable() {
                        Precision::Exact(0)
                    } else if let Some(nc) = col_stats.and_then(|cs| cs.null_count) {
                        Precision::Exact(nc)
                    } else {
                        Precision::Absent
                    };
                    let min_value = match col_stats.map(|cs| &cs.min_value) {
                        Some(ExactValueStat::Value(val))
                            if !val.is_null() && &val.data_type() == field.data_type() =>
                        {
                            Precision::Exact(val.clone())
                        }
                        _ => Precision::Absent,
                    };
                    let max_value = match col_stats.map(|cs| &cs.max_value) {
                        Some(ExactValueStat::Value(val))
                            if !val.is_null() && &val.data_type() == field.data_type() =>
                        {
                            Precision::Exact(val.clone())
                        }
                        _ => Precision::Absent,
                    };
                    ColumnStatistics {
                        null_count,
                        min_value,
                        max_value,
                        ..Default::default()
                    }
                })
                .collect();
            Statistics {
                num_rows: Precision::Exact(rows),
                total_byte_size: Default::default(),
                column_statistics,
            }
        } else {
            Statistics::new_unknown(&self.arrow_schema)
        };
        Ok(Arc::new(statistics))
    }

    fn name(&self) -> &str {
        REGION_SCAN_EXEC_NAME
    }

    fn handle_child_pushdown_result(
        &self,
        _phase: FilterPushdownPhase,
        child_pushdown_result: ChildPushdownResult,
        _config: &datafusion_common::config::ConfigOptions,
    ) -> DfResult<FilterPushdownPropagation<Arc<dyn ExecutionPlan>>> {
        let parent_filters = child_pushdown_result
            .parent_filters
            .into_iter()
            .map(|f| f.filter)
            .collect::<Vec<_>>();

        // `supported` holds the final per-parent `PushedDown` answers. Dynamic filters are accepted
        // because this scan filters decoded rows; scanner support only determines statistics pruning.
        let mut scanner_filters = Vec::with_capacity(parent_filters.len());
        // Maps compact scanner callback positions back to their original parent-filter positions.
        let mut scanner_filter_indices = Vec::with_capacity(parent_filters.len());
        let mut supported = vec![false; parent_filters.len()];
        {
            let mut exact_filters = self.pushed_dyn_filters.lock().unwrap();
            for (index, filter) in parent_filters.iter().enumerate() {
                if filter.downcast_ref::<DynamicFilterPhysicalExpr>().is_some() {
                    if exact_filters.iter().any(|existing| existing == filter) {
                        supported[index] = true;
                    } else {
                        exact_filters.push(filter.clone());
                        supported[index] = true;
                        scanner_filter_indices.push(index);
                        scanner_filters.push(filter.clone());
                    }
                } else {
                    scanner_filter_indices.push(index);
                    scanner_filters.push(filter.clone());
                }
            }
        }

        // Release the exact-filter lock before calling into the scanner.
        let scanner_supported = self.add_dyn_filters_to_predicate(scanner_filters);
        for (index, is_supported) in scanner_filter_indices.into_iter().zip(scanner_supported) {
            if parent_filters[index]
                .downcast_ref::<DynamicFilterPhysicalExpr>()
                .is_none()
            {
                supported[index] = is_supported;
            }
        }

        // DataFusion requires an updated node after installing the filters.
        let new_self = Arc::new(self.clone());

        Ok(FilterPushdownPropagation {
            filters: supported
                .into_iter()
                .map(|s| if s { PushedDown::Yes } else { PushedDown::No })
                .collect(),
            updated_node: Some(new_self),
        })
    }
}

impl DisplayAs for RegionScanExec {
    fn fmt_as(&self, t: DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        // The scanner contains all information needed to display the plan.
        // `execute()` holds only a shared read lock while starting a partition,
        // so `try_read()` stays non-blocking during scanner startup without
        // emitting `<locked>`, while still avoiding blocking if a mutating
        // planner or reset call holds the write lock.
        match self.scanner.try_read() {
            Ok(scanner) => scanner.fmt_as(t, f),
            Err(TryLockError::WouldBlock) => write!(f, "RegionScanExec <locked>"),
            Err(TryLockError::Poisoned(_)) => write!(f, "RegionScanExec <poisoned>"),
        }
    }
}

pub struct StreamWithMetricWrapper {
    stream: SendableRecordBatchStream,
    metric: StreamMetrics,
    span: Span,
    await_timer: Option<Instant>,
    dyn_filter: Option<Arc<dyn PhysicalExpr>>,
}

impl Stream for StreamWithMetricWrapper {
    type Item = DfResult<DfRecordBatch>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        let _enter = this.span.enter();
        let poll_timer = this.metric.poll_timer();
        this.await_timer.get_or_insert(Instant::now());
        let poll_result = this.stream.poll_next_unpin(cx);
        drop(poll_timer);
        match poll_result {
            Poll::Ready(Some(result)) => {
                if let Some(instant) = this.await_timer.take() {
                    let elapsed = instant.elapsed();
                    this.metric.record_await_duration(elapsed);
                }
                match result {
                    Ok(record_batch) => {
                        let record_batch = if let Some(predicate) = &this.dyn_filter {
                            let result = {
                                let _timer = this.metric.dynamic_filter_timer();
                                batch_filter(record_batch.df_record_batch(), predicate)
                            };
                            match result {
                                Ok(batch) => RecordBatch::from_df_record_batch(
                                    record_batch.schema.clone(),
                                    batch,
                                ),
                                Err(error) => return Poll::Ready(Some(Err(error))),
                            }
                        } else {
                            record_batch
                        };
                        this.metric
                            .record_output_bytes(record_batch.logical_slice_memory_size());
                        this.metric.record_output(record_batch.num_rows());
                        Poll::Ready(Some(Ok(record_batch.into_df_record_batch())))
                    }
                    Err(e) => Poll::Ready(Some(Err(DataFusionError::External(Box::new(e))))),
                }
            }
            Poll::Ready(None) => Poll::Ready(None),
            Poll::Pending => Poll::Pending,
        }
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.stream.size_hint()
    }
}

impl DfRecordBatchStream for StreamWithMetricWrapper {
    fn schema(&self) -> ArrowSchemaRef {
        self.stream.schema().arrow_schema().clone()
    }
}

/// Marks one [`RegionScanExec`] output partition as finished when its stream ends
/// normally.
///
/// Only `Ready(None)` counts. An error and a dropped stream both leave the
/// partition unproven, so a caller reading [`ScanCompletion::all_finished`] can
/// treat the result as a proof that the source drained this partition.
struct CompletionTrackedStream {
    stream: DfSendableRecordBatchStream,
    completion: Option<Arc<ScanCompletion>>,
    partition: usize,
}

impl Stream for CompletionTrackedStream {
    type Item = DfResult<DfRecordBatch>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        let poll_result = this.stream.poll_next_unpin(cx);
        match &poll_result {
            Poll::Ready(Some(Err(_))) => this.completion = None,
            Poll::Ready(None) => {
                if let Some(completion) = this.completion.take() {
                    completion.mark_finished(this.partition);
                }
            }
            _ => {}
        }
        poll_result
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.stream.size_hint()
    }
}

impl DfRecordBatchStream for CompletionTrackedStream {
    fn schema(&self) -> ArrowSchemaRef {
        self.stream.schema()
    }
}

#[cfg(test)]
#[path = "scan/series_tests.rs"]
mod series_tests;

#[cfg(test)]
mod test {
    use std::any::Any;
    use std::fmt;
    use std::sync::{Arc, Mutex};

    use api::v1::SemanticType;
    use common_error::ext::BoxedError;
    use common_recordbatch::{RecordBatch, RecordBatches, SendableRecordBatchStream};
    use datafusion::logical_expr::Operator;
    use datafusion::physical_expr::expressions::{
        BinaryExpr, Column, DynamicFilterPhysicalExpr, lit,
    };
    use datafusion::physical_plan::execution_plan::reset_plan_states;
    use datafusion::physical_plan::filter_pushdown::{
        ChildFilterPushdownResult, ChildPushdownResult,
    };
    use datafusion::physical_plan::metrics::MetricValue;
    use datafusion::physical_plan::{StatisticsArgs, StatisticsContext};
    use datafusion::prelude::SessionContext;
    use datatypes::arrow::array::Array;
    use datatypes::data_type::ConcreteDataType;
    use datatypes::schema::{ColumnSchema, Schema, SchemaRef};
    use datatypes::vectors::{Int32Vector, TimestampMillisecondVector, VectorRef};
    use futures::TryStreamExt;
    use store_api::codec::PrimaryKeyEncoding;
    use store_api::metadata::{ColumnMetadata, RegionMetadataBuilder};
    use store_api::metric_engine_consts::DATA_SCHEMA_TABLE_ID_COLUMN_NAME;
    use store_api::region_engine::{
        PrepareRequest, QueryScanContext, RegionScanner, ScannerProperties, SinglePartitionScanner,
    };
    use store_api::storage::consts::ReservedColumnId;
    use store_api::storage::{RegionId, TimeSeriesDistribution};

    use super::*;

    #[derive(Debug)]
    struct RepeatableScanner {
        batches: RecordBatches,
        properties: ScannerProperties,
        metadata: store_api::metadata::RegionMetadataRef,
        dynamic_filters: Arc<Mutex<Vec<Arc<DynamicFilterPhysicalExpr>>>>,
        observed_pool: Arc<Mutex<Option<Arc<dyn datafusion::execution::memory_pool::MemoryPool>>>>,
    }

    impl fmt::Display for RepeatableScanner {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            write!(f, "RepeatableScanner")
        }
    }

    impl DisplayAs for RepeatableScanner {
        fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            write!(f, "{self}")
        }
    }

    impl RegionScanner for RepeatableScanner {
        fn name(&self) -> &str {
            "RepeatableScanner"
        }

        fn properties(&self) -> &ScannerProperties {
            &self.properties
        }

        fn schema(&self) -> SchemaRef {
            self.batches.schema()
        }

        fn metadata(&self) -> store_api::metadata::RegionMetadataRef {
            self.metadata.clone()
        }

        fn prepare(&mut self, request: PrepareRequest) -> Result<(), BoxedError> {
            self.properties.prepare(request);
            Ok(())
        }

        fn scan_partition(
            &self,
            ctx: &QueryScanContext,
            _metrics_set: &ExecutionPlanMetricsSet,
            _partition: usize,
        ) -> Result<SendableRecordBatchStream, BoxedError> {
            *self.observed_pool.lock().unwrap() = Some(ctx.memory_pool.clone());
            Ok(self.batches.as_stream())
        }

        fn reset_state(&mut self) {
            self.dynamic_filters.lock().unwrap().clear();
        }

        fn has_predicate_without_region(&self) -> bool {
            false
        }

        fn add_dyn_filter_to_predicate(
            &mut self,
            filters: Vec<Arc<dyn PhysicalExpr>>,
        ) -> Vec<bool> {
            let mut dynamic_filters = self.dynamic_filters.lock().unwrap();
            filters
                .into_iter()
                .map(|filter| {
                    if let Ok(filter) = (filter as Arc<dyn Any + Send + Sync>)
                        .downcast::<DynamicFilterPhysicalExpr>()
                    {
                        dynamic_filters.push(filter);
                        true
                    } else {
                        false
                    }
                })
                .collect()
        }

        fn dyn_filters(&self) -> Vec<Arc<dyn PhysicalExpr>> {
            self.dynamic_filters
                .lock()
                .unwrap()
                .iter()
                .map(|filter| Arc::clone(filter) as Arc<dyn PhysicalExpr>)
                .collect()
        }

        fn set_logical_region(&mut self, logical_region: bool) {
            self.properties.set_logical_region(logical_region);
        }

        fn set_query_load_region_id(&mut self, region_id: RegionId) {
            self.properties.set_query_load_region_id(region_id);
        }
    }

    fn dynamic_filter_fixture(region_number: u32) -> (SchemaRef, RegionScanExec) {
        dynamic_filter_fixture_with_nulls(region_number, false)
    }

    fn dynamic_filter_test_data(
        region_number: u32,
        nullable: bool,
    ) -> (
        SchemaRef,
        RecordBatch,
        store_api::metadata::RegionMetadataRef,
    ) {
        let schema = Arc::new(Schema::new(vec![
            ColumnSchema::new("a", ConcreteDataType::int32_datatype(), nullable),
            ColumnSchema::new(
                "ts",
                ConcreteDataType::timestamp_millisecond_datatype(),
                false,
            ),
        ]));
        let a: VectorRef = if nullable {
            Arc::new(Int32Vector::from(vec![Some(1), None, Some(3), Some(4)]))
        } else {
            Arc::new(Int32Vector::from_slice([1, 2, 3, 4]))
        };
        let batch = RecordBatch::new(
            schema.clone(),
            vec![
                a,
                Arc::new(TimestampMillisecondVector::from_slice([1, 2, 3, 4])) as _,
            ],
        )
        .unwrap();
        let mut builder = RegionMetadataBuilder::new(RegionId::new(1234, region_number));
        builder
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new("a", ConcreteDataType::int32_datatype(), nullable),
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
            .primary_key(vec![]);
        (schema, batch, Arc::new(builder.build().unwrap()))
    }

    fn dynamic_filter_fixture_with_nulls(
        region_number: u32,
        nullable: bool,
    ) -> (SchemaRef, RegionScanExec) {
        let (schema, batch, metadata) = dynamic_filter_test_data(region_number, nullable);
        let recordbatches = RecordBatches::try_new(schema.clone(), vec![batch]).unwrap();
        let scanner = Box::new(SinglePartitionScanner::new(
            recordbatches.as_stream(),
            false,
            metadata,
            None,
        ));
        (
            schema,
            RegionScanExec::new(scanner, ScanRequest::default(), None).unwrap(),
        )
    }

    #[test]
    fn assign_partition_ranges_balances_rows_deterministically() {
        let ranges: Vec<_> = [100, 200, 150, 250]
            .into_iter()
            .enumerate()
            .map(|(identifier, num_rows)| PartitionRange {
                start: common_time::Timestamp::new(
                    identifier as i64,
                    common_time::timestamp::TimeUnit::Second,
                ),
                end: common_time::Timestamp::new(
                    identifier as i64 + 1,
                    common_time::timestamp::TimeUnit::Second,
                ),
                num_rows,
                identifier: identifier + 1,
                num_rows_unknown: false,
            })
            .collect();
        let assigned = assign_partition_ranges(ranges.clone(), 2);
        assert_eq!(
            assigned
                .iter()
                .map(|partition| {
                    partition
                        .iter()
                        .map(|range| range.identifier)
                        .collect::<Vec<_>>()
                })
                .collect::<Vec<_>>(),
            vec![vec![4, 1], vec![2, 3]]
        );
        let mut assigned_identifiers = assigned
            .iter()
            .flatten()
            .map(|range| range.identifier)
            .collect::<Vec<_>>();
        assigned_identifiers.sort_unstable();
        assert_eq!(assigned_identifiers, vec![1, 2, 3, 4]);

        let assigned = assign_partition_ranges(ranges.clone(), 5);
        assert_eq!(
            assigned
                .iter()
                .map(|partition| {
                    partition
                        .iter()
                        .map(|range| range.identifier)
                        .collect::<Vec<_>>()
                })
                .collect::<Vec<_>>(),
            vec![vec![4], vec![2], vec![3], vec![1], vec![]]
        );
        let mut assigned_identifiers = assigned
            .iter()
            .flatten()
            .map(|range| range.identifier)
            .collect::<Vec<_>>();
        assigned_identifiers.sort_unstable();
        assert_eq!(assigned_identifiers, vec![1, 2, 3, 4]);

        // Zero-row and unknown-row ranges with R == P must fill all P partitions (`[1, 1, 1, 1]`).
        for unknown in [false, true] {
            let zero_ranges: Vec<_> = (0..4)
                .map(|id| PartitionRange {
                    start: common_time::Timestamp::new_second(id as i64),
                    end: common_time::Timestamp::new_second(id as i64 + 1),
                    num_rows: 0,
                    identifier: id,
                    num_rows_unknown: unknown,
                })
                .collect();
            let assigned = assign_partition_ranges(zero_ranges, 4);
            assert_eq!(
                assigned.iter().map(Vec::len).collect::<Vec<_>>(),
                vec![1, 1, 1, 1],
                "unknown={unknown} must produce 0 empty partitions"
            );
        }

        assert_eq!(assign_partition_ranges(vec![], 5), vec![vec![]; 5]);
    }

    #[test]
    fn test_mixed_unknown_range_preserves_known_subtotal_weight() {
        let ranges = vec![
            PartitionRange {
                start: common_time::Timestamp::new_second(0),
                end: common_time::Timestamp::new_second(10),
                num_rows: 8_192,
                identifier: 0,
                num_rows_unknown: false,
            },
            PartitionRange {
                start: common_time::Timestamp::new_second(10),
                end: common_time::Timestamp::new_second(20),
                num_rows: 1_000_000,
                identifier: 1,
                num_rows_unknown: true,
            },
            PartitionRange {
                start: common_time::Timestamp::new_second(20),
                end: common_time::Timestamp::new_second(30),
                num_rows: 8_192,
                identifier: 2,
                num_rows_unknown: false,
            },
            PartitionRange {
                start: common_time::Timestamp::new_second(30),
                end: common_time::Timestamp::new_second(40),
                num_rows: 1_000_000,
                identifier: 3,
                num_rows_unknown: true,
            },
        ];

        let fallback = unknown_partition_range_weight(&ranges, DEFAULT_MIN_ROWS_PER_SCAN_PARTITION);
        assert_eq!(fallback, DEFAULT_MIN_ROWS_PER_SCAN_PARTITION);
        assert_eq!(
            effective_partition_range_weight(&ranges[1], fallback),
            1_000_000
        );
        assert_eq!(
            effective_partition_range_weight(&ranges[0], fallback),
            8_192
        );

        let assigned = assign_partition_ranges(ranges, 2);
        let big_per_partition: Vec<usize> = assigned
            .iter()
            .map(|p| p.iter().filter(|r| r.num_rows == 1_000_000).count())
            .collect();
        assert_eq!(
            big_per_partition,
            vec![1, 1],
            "two 1M-row mixed unknown ranges must be placed in separate partitions: {assigned:?}"
        );
    }

    #[test]
    fn test_series_scan_partitions_budget() {
        let ranges = |rows: &[usize]| -> Vec<PartitionRange> {
            rows.iter()
                .enumerate()
                .map(|(identifier, &num_rows)| PartitionRange {
                    start: common_time::Timestamp::new_second(identifier as i64 * 10),
                    end: common_time::Timestamp::new_second(identifier as i64 * 10 + 10),
                    num_rows,
                    identifier,
                    num_rows_unknown: false,
                })
                .collect()
        };

        assert_eq!(series_scan_partitions(&ranges(&[1]), 1, 184), 1);
        assert_eq!(series_scan_partitions(&ranges(&[1_024]), 1, 184), 12);
        assert_eq!(series_scan_partitions(&ranges(&[25_000]), 1, 184), 56);
        assert_eq!(series_scan_partitions(&ranges(&[250_000]), 1, 184), 177);
        assert_eq!(series_scan_partitions(&ranges(&[1_000; 25]), 1, 184), 56);

        assert_eq!(series_scan_partitions(&[], 8, 184), 1);
        assert_eq!(series_scan_partitions(&ranges(&[0]), 0, 184), 1);
        assert_eq!(series_scan_partitions(&ranges(&[1_000]), 0, 0), 1);

        let mut unknown = ranges(&[1_000]);
        unknown[0].num_rows_unknown = true;
        assert_eq!(series_scan_partitions(&unknown, 1, 184), 184);
        assert_eq!(series_scan_partitions(&unknown, 0, 0), 1);

        assert_eq!(series_scan_partitions(&ranges(&[1]), 4, 184), 4);
        assert_eq!(series_scan_partitions(&ranges(&[1_024]), 64, 184), 64);
        assert_eq!(series_scan_partitions(&ranges(&[1]), 256, 184), 184);

        let overflow = ranges(&[usize::MAX, usize::MAX, 1]);
        assert_eq!(series_scan_partitions(&overflow, 1, 184), 184);
    }

    #[test]
    fn named_series_scan_requires_prepared_scanner_and_valid_names() {
        let (_, plan) = dynamic_filter_fixture(5686);
        let plan = Arc::new(plan);
        assert!(
            plan.clone()
                .try_to_named_series_scan("cpu", &[], &["a".to_string()])
                .unwrap()
                .is_none()
        );

        let prepared = Arc::new(
            plan.with_new_partitions(vec![vec![]], 1)
                .expect("prepare scanner partitions"),
        );
        for (tags, fields) in [
            (vec![], vec!["missing".to_string()]),
            (vec!["a".to_string()], vec!["a".to_string()]),
            (
                vec![DATA_SCHEMA_TABLE_ID_COLUMN_NAME.to_string()],
                vec!["a".to_string()],
            ),
        ] {
            assert!(
                prepared
                    .clone()
                    .try_to_named_series_scan("cpu", &tags, &fields)
                    .unwrap()
                    .is_none()
            );
        }
    }

    #[test]
    fn test_per_series_partitioning_requires_all_primary_keys() {
        let full_schema = Arc::new(Schema::new(vec![
            ColumnSchema::new("marker", ConcreteDataType::int32_datatype(), false),
            ColumnSchema::new("host", ConcreteDataType::string_datatype(), false),
            ColumnSchema::new(
                "ts",
                ConcreteDataType::timestamp_millisecond_datatype(),
                false,
            ),
        ]));
        let mut builder = RegionMetadataBuilder::new(RegionId::new(1234, 5683));
        builder
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new(
                    "marker",
                    ConcreteDataType::int32_datatype(),
                    false,
                ),
                semantic_type: SemanticType::Tag,
                column_id: 1,
            })
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new(
                    "host",
                    ConcreteDataType::string_datatype(),
                    false,
                ),
                semantic_type: SemanticType::Tag,
                column_id: 2,
            })
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new(
                    "ts",
                    ConcreteDataType::timestamp_millisecond_datatype(),
                    false,
                ),
                semantic_type: SemanticType::Timestamp,
                column_id: 3,
            })
            .primary_key(vec![1, 2]);
        let metadata = Arc::new(builder.build().unwrap());

        for (schema, expected) in [
            (
                full_schema.clone(),
                Partitioning::Hash(
                    vec![
                        Arc::new(
                            Column::new_with_schema("marker", full_schema.arrow_schema()).unwrap(),
                        ) as _,
                        Arc::new(
                            Column::new_with_schema("host", full_schema.arrow_schema()).unwrap(),
                        ) as _,
                    ],
                    2,
                ),
            ),
            (
                Arc::new(Schema::new(vec![
                    ColumnSchema::new("marker", ConcreteDataType::int32_datatype(), false),
                    ColumnSchema::new(
                        "ts",
                        ConcreteDataType::timestamp_millisecond_datatype(),
                        false,
                    ),
                ])),
                Partitioning::UnknownPartitioning(2),
            ),
        ] {
            let batches = RecordBatches::try_new(schema, vec![]).unwrap();
            let scanner = Box::new(RepeatableScanner {
                batches,
                properties: ScannerProperties::new(vec![vec![], vec![]], false, 0),
                metadata: metadata.clone(),
                observed_pool: Default::default(),
                dynamic_filters: Arc::new(Mutex::new(Vec::new())),
            });
            let request = ScanRequest {
                distribution: Some(TimeSeriesDistribution::PerSeries),
                ..Default::default()
            };
            let plan = RegionScanExec::new(scanner, request, None).unwrap();
            let actual = plan.properties().output_partitioning();
            match (&actual, &expected) {
                (
                    Partitioning::UnknownPartitioning(actual_count),
                    Partitioning::UnknownPartitioning(expected_count),
                ) => assert_eq!(actual_count, expected_count),
                _ => assert_eq!(actual, &expected),
            }
        }
    }

    /// Returns whether the scan claims the given output ordering.
    fn claims_ordering(plan: &RegionScanExec, names: &[&str]) -> bool {
        plan.properties()
            .equivalence_properties()
            .ordering_satisfy(names.iter().map(|name| {
                PhysicalSortExpr::new(
                    Arc::new(Column::new_with_schema(name, &plan.arrow_schema).unwrap()),
                    SortOptions {
                        descending: false,
                        nulls_first: true,
                    },
                )
            }))
            .unwrap()
    }

    /// Column schema used by the ordering fixtures below.
    fn column_schema_of(name: &str) -> ColumnSchema {
        let data_type = match name {
            "ts" => ConcreteDataType::timestamp_millisecond_datatype(),
            DATA_SCHEMA_TABLE_ID_COLUMN_NAME => ConcreteDataType::uint32_datatype(),
            DATA_SCHEMA_TSID_COLUMN_NAME => ConcreteDataType::uint64_datatype(),
            _ => ConcreteDataType::string_datatype(),
        };
        ColumnSchema::new(name, data_type, false)
    }

    /// The scan must describe its output ordering with the primary key order reported by
    /// the metadata. Sorting the names (the removed logical-table workaround) would let a
    /// projected column look like a row key prefix and claim an ordering the scanner does
    /// not produce; the time index only extends a fully projected row key.
    #[test]
    fn test_per_series_ordering_follows_metadata_pk_order() {
        // Deliberately not alphabetical: sorting these names would give `[a, b, z]`.
        let mut builder = RegionMetadataBuilder::new(RegionId::new(1234, 5690));
        for (index, name) in ["z", "a", "b", "ts"].into_iter().enumerate() {
            builder.push_column_metadata(ColumnMetadata {
                column_schema: column_schema_of(name),
                semantic_type: if name == "ts" {
                    SemanticType::Timestamp
                } else {
                    SemanticType::Tag
                },
                column_id: index as u32 + 1,
            });
        }
        builder.primary_key(vec![1, 2, 3]);
        let metadata = Arc::new(builder.build().unwrap());

        // The claims must not depend on the scanner reporting a logical region.
        for logical_region in [false, true] {
            for (projection, claimed, unclaimed) in [
                // Missing the first key: neither the remaining keys nor the time index are
                // ordered.
                (
                    vec!["a", "b", "ts"],
                    vec![],
                    vec![vec!["a"], vec!["b"], vec!["ts"], vec!["a", "b"]],
                ),
                // Missing a key in the middle: only the prefix before it is ordered.
                (
                    vec!["z", "b", "ts"],
                    vec![vec!["z"]],
                    vec![vec!["b"], vec!["z", "b"], vec!["z", "ts"]],
                ),
                // A valid but incomplete prefix: the time index is not ordered after it.
                (
                    vec!["z", "a", "ts"],
                    vec![vec!["z"], vec!["z", "a"]],
                    vec![vec!["a", "z"], vec!["z", "a", "ts"]],
                ),
                // The whole row key followed by the time index.
                (
                    vec!["z", "a", "b", "ts"],
                    vec![vec!["z", "a", "b"], vec!["z", "a", "b", "ts"]],
                    vec![vec!["a"], vec!["a", "b", "z"]],
                ),
            ] {
                let schema = Arc::new(Schema::new(
                    projection
                        .iter()
                        .map(|name| column_schema_of(name))
                        .collect(),
                ));
                let mut properties = ScannerProperties::new(vec![vec![], vec![]], false, 0);
                properties.set_logical_region(logical_region);
                let scanner = Box::new(RepeatableScanner {
                    batches: RecordBatches::try_new(schema, vec![]).unwrap(),
                    properties,
                    metadata: metadata.clone(),
                    dynamic_filters: Arc::new(Mutex::new(Vec::new())),
                    observed_pool: Default::default(),
                });
                let plan = RegionScanExec::new(
                    scanner,
                    ScanRequest {
                        distribution: Some(TimeSeriesDistribution::PerSeries),
                        ..Default::default()
                    },
                    None,
                )
                .unwrap();

                for ordering in claimed {
                    assert!(
                        claims_ordering(&plan, &ordering),
                        "logical_region={logical_region} projection {projection:?} must claim \
                         ordering {ordering:?}"
                    );
                }
                for ordering in unclaimed {
                    assert!(
                        !claims_ordering(&plan, &ordering),
                        "logical_region={logical_region} projection {projection:?} must not \
                         claim ordering {ordering:?}"
                    );
                }
            }
        }
    }

    /// Metric TSID properties require projecting `__tsid` and restricting the scan to one
    /// `__table_id`; hiding the physical row-key prefix must not claim a visible tag or time as
    /// order or hash partition columns.
    #[test]
    fn test_metric_projection_claims_only_projected_row_key_prefix() {
        for encoding in [PrimaryKeyEncoding::Dense, PrimaryKeyEncoding::Sparse] {
            check_metric_projection_ordering(encoding);
        }
    }

    fn check_metric_projection_ordering(encoding: PrimaryKeyEncoding) {
        let mut builder = RegionMetadataBuilder::new(RegionId::new(1234, 5691));
        builder.primary_key_encoding(encoding);
        for (name, column_id) in [
            (
                DATA_SCHEMA_TABLE_ID_COLUMN_NAME,
                ReservedColumnId::table_id(),
            ),
            (DATA_SCHEMA_TSID_COLUMN_NAME, ReservedColumnId::tsid()),
            ("A", 1),
            ("marker", 2),
            ("ts", 3),
        ] {
            builder.push_column_metadata(ColumnMetadata {
                column_schema: column_schema_of(name),
                semantic_type: if name == "ts" {
                    SemanticType::Timestamp
                } else {
                    SemanticType::Tag
                },
                column_id,
            });
        }
        // The physical row key order: `__table_id`, `__tsid`, then the tag columns.
        builder.primary_key(vec![
            ReservedColumnId::table_id(),
            ReservedColumnId::tsid(),
            1,
            2,
        ]);
        let metadata = Arc::new(builder.build().unwrap());

        for (projection, logical_region, partitioned_by_tsid, claimed, unclaimed) in [
            (
                vec![DATA_SCHEMA_TABLE_ID_COLUMN_NAME, "A", "ts"],
                false,
                false,
                vec![vec![DATA_SCHEMA_TABLE_ID_COLUMN_NAME]],
                vec![vec!["A"], vec![DATA_SCHEMA_TABLE_ID_COLUMN_NAME, "ts"]],
            ),
            // The logical projection drops the row key prefix, so `A` is not a prefix of the
            // row key and neither `A` nor `ts` is ordered.
            (
                vec!["A", "marker", "ts"],
                true,
                false,
                vec![],
                vec![vec!["A"], vec!["marker"], vec!["ts"], vec!["A", "ts"]],
            ),
            // Projecting internal `__tsid` plus the single-table filter preserves metric TSID properties.
            (
                vec![DATA_SCHEMA_TSID_COLUMN_NAME, "A", "marker", "ts"],
                true,
                true,
                vec![
                    vec![DATA_SCHEMA_TSID_COLUMN_NAME],
                    vec![DATA_SCHEMA_TSID_COLUMN_NAME, "ts"],
                ],
                vec![vec!["A"], vec!["ts"], vec!["A", "ts"]],
            ),
            // Shared exemplar tables project TSID too, but span multiple source tables.
            (
                vec![DATA_SCHEMA_TSID_COLUMN_NAME, "A", "marker", "ts"],
                false,
                false,
                vec![],
                vec![
                    vec![DATA_SCHEMA_TSID_COLUMN_NAME],
                    vec![DATA_SCHEMA_TSID_COLUMN_NAME, "ts"],
                ],
            ),
        ] {
            let schema = Arc::new(Schema::new(
                projection
                    .iter()
                    .map(|name| column_schema_of(name))
                    .collect(),
            ));
            let mut properties = ScannerProperties::new(vec![vec![], vec![]], false, 0);
            properties.set_logical_region(logical_region);
            let scanner = Box::new(RepeatableScanner {
                batches: RecordBatches::try_new(schema, vec![]).unwrap(),
                properties,
                metadata: metadata.clone(),
                dynamic_filters: Arc::new(Mutex::new(Vec::new())),
                observed_pool: Default::default(),
            });
            let plan = RegionScanExec::new(
                scanner,
                ScanRequest {
                    distribution: Some(TimeSeriesDistribution::PerSeries),
                    filters: if partitioned_by_tsid {
                        vec![
                            datafusion_expr::col(DATA_SCHEMA_TABLE_ID_COLUMN_NAME)
                                .eq(datafusion_expr::lit(42u32)),
                        ]
                    } else {
                        vec![]
                    },
                    ..Default::default()
                },
                None,
            )
            .unwrap();

            let expected_partitioning = if partitioned_by_tsid {
                Partitioning::Hash(
                    vec![Arc::new(
                        Column::new_with_schema(DATA_SCHEMA_TSID_COLUMN_NAME, &plan.arrow_schema)
                            .unwrap(),
                    ) as _],
                    2,
                )
            } else {
                Partitioning::UnknownPartitioning(2)
            };
            match (&plan.properties.partitioning, &expected_partitioning) {
                (
                    Partitioning::UnknownPartitioning(actual_count),
                    Partitioning::UnknownPartitioning(expected_count),
                ) => assert_eq!(actual_count, expected_count, "projection {projection:?}"),
                (actual, expected) => assert_eq!(actual, expected, "projection {projection:?}"),
            }

            for ordering in claimed {
                assert!(
                    claims_ordering(&plan, &ordering),
                    "projection {projection:?} must claim ordering {ordering:?}"
                );
            }
            for ordering in unclaimed {
                assert!(
                    !claims_ordering(&plan, &ordering),
                    "projection {projection:?} must not claim ordering {ordering:?}"
                );
            }
        }
    }

    #[test]
    fn test_execute_forwards_runtime_memory_pool() {
        let (schema, batch, metadata) = dynamic_filter_test_data(5686, false);
        let observed_pool = Arc::new(Mutex::new(None));
        let scanner = RepeatableScanner {
            batches: RecordBatches::try_new(schema, vec![batch]).unwrap(),
            properties: ScannerProperties::default(),
            metadata,
            dynamic_filters: Default::default(),
            observed_pool: observed_pool.clone(),
        };
        let plan =
            Arc::new(RegionScanExec::new(Box::new(scanner), ScanRequest::default(), None).unwrap());
        for _ in 0..2 {
            let context = SessionContext::new().task_ctx();
            let pool = context.memory_pool().clone();
            drop(plan.execute(0, context).unwrap());
            assert!(Arc::ptr_eq(
                observed_pool.lock().unwrap().as_ref().unwrap(),
                &pool
            ));
            plan.scanner.write().unwrap().reset_state();
        }
    }

    #[test]
    fn test_count_statistics_require_exact_source_rows() {
        for (append_mode, exact, prepared, expected) in [
            (true, false, None, Precision::Absent),
            (true, true, None, Precision::Exact(3)),
            (false, true, None, Precision::Absent),
            (false, false, Some(2), Precision::Exact(2)),
        ] {
            // Column `a` is nullable and `ts` is not.
            let (schema, batch, metadata) = dynamic_filter_test_data(5685, true);
            let scanner = Box::new(RepeatableScanner {
                batches: RecordBatches::try_new(schema, vec![batch]).unwrap(),
                properties: ScannerProperties::default()
                    .with_append_mode(append_mode)
                    .with_total_rows(3)
                    .with_total_rows_is_exact(exact)
                    .with_exact_num_rows(prepared),
                metadata,
                dynamic_filters: Arc::new(Mutex::new(Vec::new())),
                observed_pool: Default::default(),
            });
            let plan = RegionScanExec::new(scanner, ScanRequest::default(), None).unwrap();
            let stats = StatisticsContext::new()
                .compute(&plan, &StatisticsArgs::new())
                .unwrap();
            assert_eq!(stats.num_rows, expected);
            if expected != Precision::Absent {
                let [a, ts] = stats.column_statistics.as_slice() else {
                    panic!("unexpected column statistics: {stats:?}");
                };
                assert_eq!(a.null_count, Precision::Absent);
                assert_eq!(ts.null_count, Precision::Exact(0));
                assert_eq!(a.distinct_count, Precision::Absent);
                assert_eq!(ts.distinct_count, Precision::Absent);
            }
            assert_eq!(
                StatisticsContext::new()
                    .compute(&plan, &StatisticsArgs::new().with_partition(Some(0)))
                    .unwrap()
                    .num_rows,
                Precision::Absent,
            );
        }
    }

    #[test]
    fn test_column_statistics_publish_only_under_row_set_equivalence() {
        use std::collections::HashMap;

        use datafusion_common::ScalarValue;
        use store_api::region_engine::ExactColumnStats;

        let (schema, batch, metadata) = dynamic_filter_test_data(5687, true);
        let ts_id = metadata.time_index_column().column_id;
        let min_ts = ScalarValue::TimestampMillisecond(Some(100), None);
        let max_ts = ScalarValue::TimestampMillisecond(Some(900), None);
        let mut columns = HashMap::new();
        columns.insert(
            ts_id,
            ExactColumnStats {
                null_count: Some(0),
                min_value: ExactValueStat::Value(min_ts.clone()),
                max_value: ExactValueStat::Value(max_ts.clone()),
            },
        );

        // Extrema-only proofs (`exact_rows: None`) must never publish row or
        // column statistics through `ExecutionPlan::statistics_from_inputs`.
        let extrema_only = Box::new(RepeatableScanner {
            batches: RecordBatches::try_new(schema.clone(), vec![batch.clone()]).unwrap(),
            properties: ScannerProperties::default().with_metadata_aggr_stats(Some(
                MetadataAggrStats {
                    exact_rows: None,
                    columns: columns.clone(),
                },
            )),
            metadata: metadata.clone(),
            dynamic_filters: Arc::new(Mutex::new(Vec::new())),
            observed_pool: Default::default(),
        });
        let extrema_plan = RegionScanExec::new(extrema_only, ScanRequest::default(), None).unwrap();
        let extrema_stats = StatisticsContext::new()
            .compute(&extrema_plan, &StatisticsArgs::new())
            .unwrap();
        assert_eq!(extrema_stats.num_rows, Precision::Absent);
        assert!(
            extrema_stats
                .column_statistics
                .iter()
                .all(|c| c.min_value == Precision::Absent && c.max_value == Precision::Absent)
        );

        // Row-set equivalent proofs publish exact bounds for matching columns.
        let row_set_exact = Box::new(RepeatableScanner {
            batches: RecordBatches::try_new(schema, vec![batch]).unwrap(),
            properties: ScannerProperties::default().with_metadata_aggr_stats(Some(
                MetadataAggrStats {
                    exact_rows: Some(3),
                    columns,
                },
            )),
            metadata,
            dynamic_filters: Arc::new(Mutex::new(Vec::new())),
            observed_pool: Default::default(),
        });
        let exact_plan = RegionScanExec::new(row_set_exact, ScanRequest::default(), None).unwrap();
        let exact_stats = StatisticsContext::new()
            .compute(&exact_plan, &StatisticsArgs::new())
            .unwrap();
        assert_eq!(exact_stats.num_rows, Precision::Exact(3));
        let [a_stats, ts_stats] = exact_stats.column_statistics.as_slice() else {
            panic!("unexpected column statistics: {exact_stats:?}");
        };
        assert_eq!(a_stats.min_value, Precision::Absent);
        assert_eq!(a_stats.max_value, Precision::Absent);
        assert_eq!(ts_stats.min_value, Precision::Exact(min_ts));
        assert_eq!(ts_stats.max_value, Precision::Exact(max_ts));
    }

    #[tokio::test]
    async fn test_reset_state_clears_dynamic_filters_for_repeatable_scanner() {
        let ctx = SessionContext::new();
        let (schema, batch, metadata) = dynamic_filter_test_data(5684, false);
        let scanner_dynamic_filters = Arc::new(Mutex::new(Vec::new()));
        let scanner = RepeatableScanner {
            batches: RecordBatches::try_new(schema.clone(), vec![batch.clone()]).unwrap(),
            properties: ScannerProperties::default(),
            metadata,
            dynamic_filters: scanner_dynamic_filters.clone(),
            observed_pool: Default::default(),
        };
        let plan =
            Arc::new(RegionScanExec::new(Box::new(scanner), ScanRequest::default(), None).unwrap());
        let dynamic_filter = Arc::new(DynamicFilterPhysicalExpr::new(
            vec![Arc::new(Column::new("a", 0))],
            lit(true),
        ));
        plan.handle_child_pushdown_result(
            FilterPushdownPhase::Post,
            ChildPushdownResult {
                parent_filters: vec![ChildFilterPushdownResult {
                    filter: dynamic_filter.clone(),
                    child_results: vec![PushedDown::No],
                }],
                self_filters: vec![],
            },
            &datafusion::config::ConfigOptions::default(),
        )
        .unwrap();
        dynamic_filter
            .update(Arc::new(BinaryExpr::new(
                Arc::new(Column::new("a", 0)),
                Operator::Gt,
                lit(2_i32),
            )))
            .unwrap();

        assert_eq!(
            plan.execute(0, ctx.task_ctx())
                .unwrap()
                .try_collect::<Vec<_>>()
                .await
                .unwrap()[0]
                .num_rows(),
            2
        );
        assert_eq!(
            batch_filter(
                batch.df_record_batch(),
                &(scanner_dynamic_filters.lock().unwrap()[0].clone() as Arc<dyn PhysicalExpr>)
            )
            .unwrap()
            .num_rows(),
            2
        );

        let reset_plan = reset_plan_states(plan).unwrap();
        assert!(scanner_dynamic_filters.lock().unwrap().is_empty());
        assert_eq!(
            batch_filter(
                batch.df_record_batch(),
                &(dynamic_filter.clone() as Arc<dyn PhysicalExpr>),
            )
            .unwrap()
            .num_rows(),
            2
        );
        dynamic_filter.update(lit(false)).unwrap();
        assert_eq!(
            reset_plan
                .execute(0, ctx.task_ctx())
                .unwrap()
                .try_collect::<Vec<_>>()
                .await
                .unwrap()[0]
                .num_rows(),
            4
        );

        let fresh_filter = Arc::new(DynamicFilterPhysicalExpr::new(
            vec![Arc::new(Column::new("a", 0))],
            lit(true),
        ));
        reset_plan
            .handle_child_pushdown_result(
                FilterPushdownPhase::Post,
                ChildPushdownResult {
                    parent_filters: vec![ChildFilterPushdownResult {
                        filter: fresh_filter.clone(),
                        child_results: vec![PushedDown::No],
                    }],
                    self_filters: vec![],
                },
                &datafusion::config::ConfigOptions::default(),
            )
            .unwrap();
        let stream = reset_plan.execute(0, ctx.task_ctx()).unwrap();
        fresh_filter
            .update(Arc::new(BinaryExpr::new(
                Arc::new(Column::new("a", 0)),
                Operator::Gt,
                lit(3_i32),
            )))
            .unwrap();
        assert_eq!(
            stream.try_collect::<Vec<_>>().await.unwrap()[0].num_rows(),
            1
        );
    }

    #[test]
    fn test_apply_expressions_visits_pushed_dynamic_filters() {
        let (_, plan) = dynamic_filter_fixture(5685);
        let dynamic_filter = Arc::new(DynamicFilterPhysicalExpr::new(
            vec![Arc::new(Column::new("a", 0))],
            lit(true),
        ));
        let propagation = plan
            .handle_child_pushdown_result(
                FilterPushdownPhase::Post,
                ChildPushdownResult {
                    parent_filters: vec![ChildFilterPushdownResult {
                        filter: dynamic_filter.clone(),
                        child_results: vec![PushedDown::No],
                    }],
                    self_filters: vec![],
                },
                &datafusion::config::ConfigOptions::default(),
            )
            .unwrap();
        assert!(matches!(propagation.filters.as_slice(), [PushedDown::Yes]));

        let mut visited = 0;
        assert_eq!(
            plan.apply_expressions(&mut |expr| {
                visited += 1;
                assert!(plan.pushed_dyn_filters.try_lock().is_ok());
                assert_eq!(expr.expression_id(), dynamic_filter.expression_id());
                assert_eq!(
                    expr.downcast_ref::<DynamicFilterPhysicalExpr>().unwrap(),
                    dynamic_filter.as_ref()
                );
                Ok(TreeNodeRecursion::Continue)
            })
            .unwrap(),
            TreeNodeRecursion::Continue
        );
        assert_eq!(visited, 1);

        assert_eq!(
            plan.apply_expressions(&mut |_| Ok(TreeNodeRecursion::Stop))
                .unwrap(),
            TreeNodeRecursion::Stop
        );

        // Direct scanner dynamic filter installation (`add_dyn_filters_to_predicate`)
        // must also be exposed by `apply_expressions` without duplicating filters
        // already present in `pushed_dyn_filters`.
        let (schema, batch, metadata) = dynamic_filter_test_data(5686, false);
        let scanner = RepeatableScanner {
            batches: RecordBatches::try_new(schema, vec![batch]).unwrap(),
            properties: ScannerProperties::default(),
            metadata,
            dynamic_filters: Arc::new(Mutex::new(Vec::new())),
            observed_pool: Default::default(),
        };
        let repeatable_plan =
            RegionScanExec::new(Box::new(scanner), ScanRequest::default(), None).unwrap();
        let _ = repeatable_plan
            .handle_child_pushdown_result(
                FilterPushdownPhase::Post,
                ChildPushdownResult {
                    parent_filters: vec![ChildFilterPushdownResult {
                        filter: dynamic_filter.clone(),
                        child_results: vec![PushedDown::No],
                    }],
                    self_filters: vec![],
                },
                &datafusion::config::ConfigOptions::default(),
            )
            .unwrap();
        let direct_filter = Arc::new(DynamicFilterPhysicalExpr::new(
            vec![Arc::new(Column::new("a", 0))],
            lit(true),
        ));
        assert_eq!(
            repeatable_plan.add_dyn_filters_to_predicate(vec![direct_filter.clone()]),
            vec![true]
        );
        let mut visited_ids = Vec::new();
        repeatable_plan
            .apply_expressions(&mut |expr| {
                visited_ids.push(expr.expression_id());
                Ok(TreeNodeRecursion::Continue)
            })
            .unwrap();
        assert_eq!(
            visited_ids,
            vec![
                dynamic_filter.expression_id(),
                direct_filter.expression_id()
            ]
        );
    }

    #[tokio::test]
    async fn test_live_dynamic_filter_is_applied_after_stream_creation() {
        let ctx = SessionContext::new();
        let (schema, plan) = dynamic_filter_fixture(5679);
        let filter = Arc::new(DynamicFilterPhysicalExpr::new(
            vec![Arc::new(Column::new("a", 0))],
            lit(true),
        ));
        let static_filter = Arc::new(BinaryExpr::new(
            Arc::new(Column::new("a", 0)),
            Operator::Gt,
            lit(0_i32),
        ));
        let propagation = plan
            .handle_child_pushdown_result(
                FilterPushdownPhase::Post,
                ChildPushdownResult {
                    parent_filters: vec![
                        ChildFilterPushdownResult {
                            filter: filter.clone(),
                            child_results: vec![PushedDown::No],
                        },
                        ChildFilterPushdownResult {
                            filter: static_filter,
                            child_results: vec![PushedDown::No],
                        },
                    ],
                    self_filters: vec![],
                },
                &datafusion::config::ConfigOptions::default(),
            )
            .unwrap();
        assert!(matches!(
            propagation.filters.as_slice(),
            [PushedDown::Yes, PushedDown::No]
        ));
        assert!(
            propagation
                .updated_node
                .as_ref()
                .unwrap()
                .downcast_ref::<RegionScanExec>()
                .is_some()
        );
        assert_eq!(plan.pushed_dyn_filters.lock().unwrap().len(), 1);
        let repeated = plan
            .handle_child_pushdown_result(
                FilterPushdownPhase::Post,
                ChildPushdownResult {
                    parent_filters: vec![ChildFilterPushdownResult {
                        filter: filter.clone(),
                        child_results: vec![PushedDown::No],
                    }],
                    self_filters: vec![],
                },
                &datafusion::config::ConfigOptions::default(),
            )
            .unwrap();
        assert!(matches!(repeated.filters.as_slice(), [PushedDown::Yes]));
        assert_eq!(plan.pushed_dyn_filters.lock().unwrap().len(), 1);
        let stream = plan.execute(0, ctx.task_ctx()).unwrap();
        filter
            .update(Arc::new(BinaryExpr::new(
                Arc::new(Column::new("a", 0)),
                Operator::Gt,
                lit(2_i32),
            )))
            .unwrap();
        let batches = stream.try_collect::<Vec<_>>().await.unwrap();
        let values = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<datatypes::arrow::array::Int32Array>()
            .unwrap();
        assert_eq!(values.values(), &[3, 4]);
        let metrics = plan.metrics().unwrap();
        assert_eq!(metrics.output_rows(), Some(2));
        let filter_cost = metrics.iter().find_map(|metric| match metric.value() {
            MetricValue::Time { name, time } if name == "dynamic_filter_cost" => Some(time.value()),
            _ => None,
        });
        assert!(filter_cost.is_some_and(|cost| cost > 0));
        let output_bytes = metrics.iter().find_map(|metric| match metric.value() {
            MetricValue::OutputBytes(count) => Some(count.value()),
            _ => None,
        });
        assert_eq!(
            output_bytes,
            Some(
                RecordBatch::from_df_record_batch(schema, batches[0].clone())
                    .logical_slice_memory_size(),
            )
        );
    }

    #[tokio::test]
    async fn test_dynamic_filter_keeps_null_rows() {
        let ctx = SessionContext::new();
        let (_, plan) = dynamic_filter_fixture_with_nulls(5681, true);
        let filter = Arc::new(DynamicFilterPhysicalExpr::new(
            vec![Arc::new(Column::new("a", 0))],
            lit(true),
        ));
        plan.handle_child_pushdown_result(
            FilterPushdownPhase::Post,
            ChildPushdownResult {
                parent_filters: vec![ChildFilterPushdownResult {
                    filter: filter.clone(),
                    child_results: vec![PushedDown::No],
                }],
                self_filters: vec![],
            },
            &datafusion::config::ConfigOptions::default(),
        )
        .unwrap();
        filter
            .update(Arc::new(BinaryExpr::new(
                Arc::new(Column::new("a", 0)),
                Operator::Gt,
                lit(2_i32),
            )))
            .unwrap();

        let batches = plan
            .execute(0, ctx.task_ctx())
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(batches.len(), 1);
        let values = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<datatypes::arrow::array::Int32Array>()
            .unwrap();
        assert_eq!(values.len(), 3);
        assert!(values.is_null(0));
        assert_eq!(values.value(1), 3);
        assert_eq!(values.value(2), 4);
    }

    #[tokio::test]
    async fn test_multi_child_dynamic_filter_guards_each_child() {
        let ctx = SessionContext::new();
        let schema = Arc::new(Schema::new(vec![
            ColumnSchema::new("a", ConcreteDataType::int32_datatype(), true),
            ColumnSchema::new("b", ConcreteDataType::int32_datatype(), true),
            ColumnSchema::new(
                "ts",
                ConcreteDataType::timestamp_millisecond_datatype(),
                false,
            ),
        ]));
        let batch = RecordBatch::new(
            schema.clone(),
            vec![
                Arc::new(Int32Vector::from(vec![Some(1), None, Some(3)])) as _,
                Arc::new(Int32Vector::from(vec![Some(10), Some(20), None])) as _,
                Arc::new(TimestampMillisecondVector::from_slice([1, 2, 3])) as _,
            ],
        )
        .unwrap();
        let recordbatches = RecordBatches::try_new(schema.clone(), vec![batch]).unwrap();
        let mut builder = RegionMetadataBuilder::new(RegionId::new(1234, 5683));
        builder
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new("a", ConcreteDataType::int32_datatype(), true),
                semantic_type: SemanticType::Field,
                column_id: 1,
            })
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new("b", ConcreteDataType::int32_datatype(), true),
                semantic_type: SemanticType::Field,
                column_id: 2,
            })
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new(
                    "ts",
                    ConcreteDataType::timestamp_millisecond_datatype(),
                    false,
                ),
                semantic_type: SemanticType::Timestamp,
                column_id: 3,
            })
            .primary_key(vec![]);
        let metadata = Arc::new(builder.build().unwrap());
        let scanner = Box::new(SinglePartitionScanner::new(
            recordbatches.as_stream(),
            false,
            metadata,
            None,
        ));
        let plan = RegionScanExec::new(scanner, ScanRequest::default(), None).unwrap();
        let filter = Arc::new(DynamicFilterPhysicalExpr::new(
            vec![
                Arc::new(Column::new("a", 0)),
                Arc::new(BinaryExpr::new(
                    Arc::new(Column::new("b", 1)),
                    Operator::Plus,
                    lit(1_i32),
                )),
            ],
            lit(true),
        ));
        plan.handle_child_pushdown_result(
            FilterPushdownPhase::Post,
            ChildPushdownResult {
                parent_filters: vec![ChildFilterPushdownResult {
                    filter: filter.clone(),
                    child_results: vec![PushedDown::No],
                }],
                self_filters: vec![],
            },
            &datafusion::config::ConfigOptions::default(),
        )
        .unwrap();
        filter
            .update(Arc::new(BinaryExpr::new(
                Arc::new(Column::new("a", 0)),
                Operator::Eq,
                lit(datafusion_common::ScalarValue::Int32(None)),
            )))
            .unwrap();

        let batches = plan
            .execute(0, ctx.task_ctx())
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(batches.len(), 1);
        let values = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<datatypes::arrow::array::Int32Array>()
            .unwrap();
        assert_eq!(values.len(), 2);
        assert!(values.is_null(0));
        assert_eq!(values.value(1), 3);
    }

    #[tokio::test]
    async fn test_multiple_dynamic_filters_are_conjoined() {
        let ctx = SessionContext::new();
        let (_, plan) = dynamic_filter_fixture(5680);
        let lower = Arc::new(DynamicFilterPhysicalExpr::new(
            vec![Arc::new(Column::new("a", 0))],
            lit(true),
        ));
        let upper = Arc::new(DynamicFilterPhysicalExpr::new(
            vec![Arc::new(Column::new("a", 0))],
            lit(true),
        ));
        let propagation = plan
            .handle_child_pushdown_result(
                FilterPushdownPhase::Post,
                ChildPushdownResult {
                    parent_filters: vec![
                        ChildFilterPushdownResult {
                            filter: lower.clone(),
                            child_results: vec![PushedDown::No],
                        },
                        ChildFilterPushdownResult {
                            filter: upper.clone(),
                            child_results: vec![PushedDown::No],
                        },
                    ],
                    self_filters: vec![],
                },
                &datafusion::config::ConfigOptions::default(),
            )
            .unwrap();
        assert!(matches!(
            propagation.filters.as_slice(),
            [PushedDown::Yes, PushedDown::Yes]
        ));
        let stream = plan.execute(0, ctx.task_ctx()).unwrap();
        lower
            .update(Arc::new(BinaryExpr::new(
                Arc::new(Column::new("a", 0)),
                Operator::Gt,
                lit(2_i32),
            )))
            .unwrap();
        upper
            .update(Arc::new(BinaryExpr::new(
                Arc::new(Column::new("a", 0)),
                Operator::Lt,
                lit(3_i32),
            )))
            .unwrap();
        let batches = stream.try_collect::<Vec<_>>().await.unwrap();
        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].num_rows(), 0);
        assert_eq!(plan.pushed_dyn_filters.lock().unwrap().len(), 2);
    }

    #[tokio::test]
    async fn test_simple_table_scan() {
        let ctx = SessionContext::new();
        let schema = Arc::new(Schema::new(vec![
            ColumnSchema::new("a", ConcreteDataType::int32_datatype(), false),
            ColumnSchema::new(
                "b",
                ConcreteDataType::timestamp_millisecond_datatype(),
                false,
            ),
        ]));

        let batch1 = RecordBatch::new(
            schema.clone(),
            vec![
                Arc::new(Int32Vector::from_slice([1, 2])) as _,
                Arc::new(TimestampMillisecondVector::from_slice([1000, 2000])) as _,
            ],
        )
        .unwrap();
        let batch2 = RecordBatch::new(
            schema.clone(),
            vec![
                Arc::new(Int32Vector::from_slice([3, 4, 5])) as _,
                Arc::new(TimestampMillisecondVector::from_slice([3000, 4000, 5000])) as _,
            ],
        )
        .unwrap();

        let recordbatches =
            RecordBatches::try_new(schema.clone(), vec![batch1.clone(), batch2.clone()]).unwrap();
        let stream = recordbatches.as_stream();

        let mut builder = RegionMetadataBuilder::new(RegionId::new(1234, 5678));
        builder
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new("a", ConcreteDataType::int32_datatype(), false),
                semantic_type: SemanticType::Tag,
                column_id: 1,
            })
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new(
                    "b",
                    ConcreteDataType::timestamp_millisecond_datatype(),
                    false,
                ),
                semantic_type: SemanticType::Timestamp,
                column_id: 2,
            })
            .primary_key(vec![1]);
        let region_metadata = Arc::new(builder.build().unwrap());

        let scanner = Box::new(SinglePartitionScanner::new(
            stream,
            false,
            region_metadata,
            None,
        ));
        let plan = RegionScanExec::new(scanner, ScanRequest::default(), None).unwrap();
        let actual: SchemaRef = Arc::new(
            plan.properties
                .eq_properties
                .schema()
                .clone()
                .try_into()
                .unwrap(),
        );
        assert_eq!(actual, schema);

        let stream = plan.execute(0, ctx.task_ctx()).unwrap();
        let recordbatches = stream.try_collect::<Vec<_>>().await.unwrap();
        assert_eq!(batch1.df_record_batch(), &recordbatches[0]);
        assert_eq!(batch2.df_record_batch(), &recordbatches[1]);

        let result = plan.execute(0, ctx.task_ctx());
        assert!(result.is_ok());
    }

    /// Builds a scan plan reading `partition_count` output partitions.
    fn completion_test_plan(partition_count: usize, request: ScanRequest) -> Arc<RegionScanExec> {
        let (schema, batch, metadata) = dynamic_filter_test_data(5683, false);
        let properties = ScannerProperties::new(vec![Vec::new(); partition_count], false, 0);
        let scanner = Box::new(RepeatableScanner {
            batches: RecordBatches::try_new(schema, vec![batch]).unwrap(),
            properties,
            metadata,
            dynamic_filters: Arc::new(Mutex::new(Vec::new())),
            observed_pool: Default::default(),
        });
        Arc::new(RegionScanExec::new(scanner, request, None).unwrap())
    }

    #[tokio::test]
    async fn test_scan_completion_marks_all_partitions_after_a_full_drain() {
        let ctx = SessionContext::new();
        let plan = completion_test_plan(
            2,
            ScanRequest {
                scan_id: Some(0),
                ..Default::default()
            },
        );

        for partition in 0..2 {
            plan.execute(partition, ctx.task_ctx())
                .unwrap()
                .try_collect::<Vec<_>>()
                .await
                .unwrap();
        }

        assert!(plan.completion().all_finished());
    }

    #[tokio::test]
    async fn test_scan_completion_stays_unproven_when_a_partition_is_not_read() {
        let ctx = SessionContext::new();
        let plan = completion_test_plan(
            2,
            ScanRequest {
                scan_id: Some(0),
                ..Default::default()
            },
        );

        plan.execute(0, ctx.task_ctx())
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();

        assert!(!plan.completion().all_finished());
    }

    #[tokio::test]
    async fn test_scan_completion_stays_unproven_when_the_stream_is_dropped() {
        let ctx = SessionContext::new();
        let plan = completion_test_plan(
            1,
            ScanRequest {
                scan_id: Some(0),
                ..Default::default()
            },
        );

        let mut stream = plan.execute(0, ctx.task_ctx()).unwrap();
        assert!(stream.next().await.is_some());
        // Dropping before the stream returns `None` must not count as a drain:
        // the source did not finish the range it was asked to read.
        drop(stream);

        assert!(!plan.completion().all_finished());
    }

    #[tokio::test]
    async fn test_scan_completion_is_rebuilt_by_with_new_partitions() {
        let ctx = SessionContext::new();
        let plan = completion_test_plan(
            2,
            ScanRequest {
                scan_id: Some(0),
                ..Default::default()
            },
        );

        for partition in 0..2 {
            plan.execute(partition, ctx.task_ctx())
                .unwrap()
                .try_collect::<Vec<_>>()
                .await
                .unwrap();
        }
        assert!(plan.completion().all_finished());

        // A different layout says nothing about the partitions that were
        // finished under the previous one.
        let rebuilt = plan.with_new_partitions(vec![Vec::new(); 4], 4).unwrap();
        assert!(!rebuilt.completion().all_finished());
    }

    #[tokio::test]
    async fn test_scan_completion_is_cleared_by_reset_state() {
        let ctx = SessionContext::new();
        let plan = completion_test_plan(
            1,
            ScanRequest {
                scan_id: Some(0),
                ..Default::default()
            },
        );

        plan.execute(0, ctx.task_ctx())
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert!(plan.completion().all_finished());

        let reset = reset_plan_states(plan.clone()).unwrap();
        let reset = reset.downcast_ref::<RegionScanExec>().unwrap();
        assert!(!reset.completion().all_finished());
        assert!(plan.completion().all_finished());
    }

    #[tokio::test]
    async fn test_scan_completion_old_stream_cannot_complete_reset_plan() {
        let ctx = SessionContext::new();
        let plan = completion_test_plan(
            1,
            ScanRequest {
                scan_id: Some(0),
                ..Default::default()
            },
        );
        let old = plan.execute(0, ctx.task_ctx()).unwrap();
        let reset = reset_plan_states(plan).unwrap();
        old.try_collect::<Vec<_>>().await.unwrap();
        assert!(
            !reset
                .downcast_ref::<RegionScanExec>()
                .unwrap()
                .completion()
                .all_finished()
        );
    }

    #[tokio::test]
    async fn test_scan_completion_error_then_eof_is_not_a_drain() {
        let completion = Arc::new(ScanCompletion::new(1));
        let stream = datafusion::physical_plan::stream::RecordBatchStreamAdapter::new(
            Arc::new(datafusion::arrow::datatypes::Schema::empty()),
            futures::stream::iter([Err(DataFusionError::Execution("scan failed".into()))]),
        );
        let mut tracked = CompletionTrackedStream {
            stream: Box::pin(stream),
            completion: Some(completion.clone()),
            partition: 0,
        };
        assert!(tracked.next().await.unwrap().is_err());
        assert!(tracked.next().await.is_none());
        assert!(!completion.all_finished());
    }

    #[test]
    fn test_scan_completion_of_a_scan_without_partitions_is_unproven() {
        assert!(!ScanCompletion::new(0).all_finished());
    }

    #[test]
    fn test_region_scan_exec_reads_scan_identity_from_the_request() {
        let request = ScanRequest {
            scan_id: Some(7),
            memtable_max_sequence: Some(42),
            ..Default::default()
        };
        let plan = completion_test_plan(1, request);

        assert_eq!(plan.scan_id(), Some(7));
        assert_eq!(plan.sequence_upper_bound(), Some(42));
    }

    #[test]
    fn test_region_scan_exec_without_a_bound_request_has_no_identity() {
        let plan = completion_test_plan(1, ScanRequest::default());

        assert_eq!(plan.scan_id(), None);
        assert_eq!(plan.sequence_upper_bound(), None);
    }

    #[tokio::test]
    async fn test_region_scan_exec_dyn_filter_mask_and_reset_state() {
        #[derive(Debug)]
        struct StreamFilteredExactScanner {
            schema: SchemaRef,
            metadata: store_api::metadata::RegionMetadataRef,
            properties: ScannerProperties,
        }

        impl DisplayAs for StreamFilteredExactScanner {
            fn fmt_as(
                &self,
                _t: DisplayFormatType,
                f: &mut std::fmt::Formatter,
            ) -> std::fmt::Result {
                write!(f, "StreamFilteredExactScanner")
            }
        }

        impl RegionScanner for StreamFilteredExactScanner {
            fn name(&self) -> &str {
                "StreamFilteredExactScanner"
            }

            fn properties(&self) -> &ScannerProperties {
                &self.properties
            }

            fn schema(&self) -> SchemaRef {
                self.schema.clone()
            }

            fn metadata(&self) -> store_api::metadata::RegionMetadataRef {
                self.metadata.clone()
            }

            fn prepare(&mut self, request: PrepareRequest) -> Result<(), BoxedError> {
                self.properties.prepare(request);
                Ok(())
            }

            fn scan_partition(
                &self,
                _ctx: &QueryScanContext,
                _metrics_set: &ExecutionPlanMetricsSet,
                _partition: usize,
            ) -> Result<SendableRecordBatchStream, BoxedError> {
                Ok(RecordBatches::try_new(self.schema.clone(), vec![])
                    .unwrap()
                    .as_stream())
            }

            fn has_predicate_without_region(&self) -> bool {
                false
            }

            fn add_dyn_filter_to_predicate(
                &mut self,
                filters: Vec<Arc<dyn PhysicalExpr>>,
            ) -> Vec<bool> {
                // Reject scanner pushdown so only `pushed_dyn_filters` guards the stream.
                vec![false; filters.len()]
            }

            fn set_logical_region(&mut self, logical_region: bool) {
                self.properties.set_logical_region(logical_region);
            }

            fn set_query_load_region_id(&mut self, region_id: RegionId) {
                self.properties.set_query_load_region_id(region_id);
            }
        }

        let schema = Arc::new(Schema::new(vec![
            ColumnSchema::new("a", ConcreteDataType::int32_datatype(), false),
            ColumnSchema::new(
                "ts",
                ConcreteDataType::timestamp_millisecond_datatype(),
                false,
            ),
        ]));
        let mut builder = RegionMetadataBuilder::new(RegionId::new(99, 1));
        builder
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new("a", ConcreteDataType::int32_datatype(), false),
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
        let metadata = Arc::new(builder.build().unwrap());

        let r0 = PartitionRange {
            start: common_time::Timestamp::new_millisecond(0),
            end: common_time::Timestamp::new_millisecond(50),
            num_rows: 2,
            identifier: 0,
            num_rows_unknown: false,
        };
        let r1 = PartitionRange {
            start: common_time::Timestamp::new_millisecond(50),
            end: common_time::Timestamp::new_millisecond(100),
            num_rows: 1,
            identifier: 1,
            num_rows_unknown: false,
        };
        let properties =
            ScannerProperties::new(vec![vec![r0, r1]], true, 3).with_total_rows_is_exact(true);
        let scanner = Box::new(StreamFilteredExactScanner {
            schema,
            metadata,
            properties,
        });
        let plan = Arc::new(RegionScanExec::new(scanner, ScanRequest::default(), None).unwrap());

        let num_rows = |exec: &dyn ExecutionPlan| {
            datafusion::physical_plan::StatisticsContext::new()
                .compute(exec, &StatisticsArgs::new())
                .unwrap()
                .num_rows
        };
        let pushdown = |exec: &RegionScanExec, filters: Vec<Arc<dyn PhysicalExpr>>| {
            exec.handle_child_pushdown_result(
                FilterPushdownPhase::Post,
                ChildPushdownResult {
                    parent_filters: filters
                        .into_iter()
                        .map(|filter| ChildFilterPushdownResult {
                            filter,
                            child_results: vec![PushedDown::No],
                        })
                        .collect(),
                    self_filters: vec![],
                },
                &datafusion::config::ConfigOptions::default(),
            )
            .unwrap()
        };

        assert_eq!(num_rows(plan.as_ref()), Precision::Exact(3));

        // Empty FilterPushdown and rejected static filters preserve exact statistics.
        pushdown(&plan, vec![]);
        assert_eq!(num_rows(plan.as_ref()), Precision::Exact(3));
        let rejected = pushdown(&plan, vec![lit(true)]);
        assert!(matches!(rejected.filters.as_slice(), [PushedDown::No]));
        assert_eq!(num_rows(plan.as_ref()), Precision::Exact(3));

        // Stream-wrapper dynamic filter masks statistics to Absent even when scanner returns false.
        let dyn_filter = Arc::new(DynamicFilterPhysicalExpr::new(
            vec![Arc::new(Column::new("a", 0))],
            lit(true),
        ));
        let accepted = pushdown(&plan, vec![dyn_filter.clone()]);
        assert!(matches!(accepted.filters.as_slice(), [PushedDown::Yes]));
        assert_eq!(num_rows(plan.as_ref()), Precision::Absent);

        // Subsequent empty or rejected pushdown calls must not clear the active mask.
        pushdown(&plan, vec![]);
        pushdown(&plan, vec![lit(true)]);
        assert_eq!(num_rows(plan.as_ref()), Precision::Absent);

        // Reordering whole-scan ranges and resetting restores Exact(3).
        let reordered = Arc::new(
            plan.with_new_partitions(vec![vec![r1], vec![r0]], 2)
                .unwrap(),
        );
        assert_eq!(num_rows(reordered.as_ref()), Precision::Absent);
        let reset = Arc::clone(&reordered).reset_state().unwrap();
        assert_eq!(num_rows(reset.as_ref()), Precision::Exact(3));

        // Subsetting ranges while filtered leaves reset_state() permanently Absent.
        pushdown(&reordered, vec![dyn_filter]);
        assert_eq!(num_rows(reordered.as_ref()), Precision::Absent);
        let narrowed = Arc::new(reordered.with_new_partitions(vec![vec![r0]], 1).unwrap());
        let reset_narrowed = narrowed.reset_state().unwrap();
        assert_eq!(num_rows(reset_narrowed.as_ref()), Precision::Absent);
    }

    #[test]
    fn test_region_scan_exec_fmt_as_non_blocking_during_concurrent_scan_partition() {
        use std::sync::mpsc;
        use std::time::Duration;

        #[derive(Debug)]
        struct BlockingScanScanner {
            schema: SchemaRef,
            metadata: store_api::metadata::RegionMetadataRef,
            properties: ScannerProperties,
            entered_tx: Mutex<Option<mpsc::Sender<()>>>,
            release_rx: Mutex<Option<mpsc::Receiver<()>>>,
        }

        impl DisplayAs for BlockingScanScanner {
            fn fmt_as(
                &self,
                _t: DisplayFormatType,
                f: &mut std::fmt::Formatter,
            ) -> std::fmt::Result {
                write!(f, "BlockingScanScanner")
            }
        }

        impl RegionScanner for BlockingScanScanner {
            fn name(&self) -> &str {
                "BlockingScanScanner"
            }

            fn properties(&self) -> &ScannerProperties {
                &self.properties
            }

            fn schema(&self) -> SchemaRef {
                self.schema.clone()
            }

            fn metadata(&self) -> store_api::metadata::RegionMetadataRef {
                self.metadata.clone()
            }

            fn prepare(&mut self, request: PrepareRequest) -> Result<(), BoxedError> {
                self.properties.prepare(request);
                Ok(())
            }

            fn scan_partition(
                &self,
                _ctx: &QueryScanContext,
                _metrics_set: &ExecutionPlanMetricsSet,
                _partition: usize,
            ) -> Result<SendableRecordBatchStream, BoxedError> {
                if let Some(tx) = self.entered_tx.lock().unwrap().take() {
                    let _ = tx.send(());
                }
                if let Some(rx) = self.release_rx.lock().unwrap().take() {
                    let _ = rx.recv();
                }
                Ok(RecordBatches::try_new(self.schema.clone(), vec![])
                    .unwrap()
                    .as_stream())
            }

            fn has_predicate_without_region(&self) -> bool {
                false
            }

            fn add_dyn_filter_to_predicate(
                &mut self,
                filters: Vec<Arc<dyn PhysicalExpr>>,
            ) -> Vec<bool> {
                vec![false; filters.len()]
            }

            fn set_logical_region(&mut self, logical_region: bool) {
                self.properties.set_logical_region(logical_region);
            }

            fn set_query_load_region_id(&mut self, region_id: RegionId) {
                self.properties.set_query_load_region_id(region_id);
            }
        }

        let schema = Arc::new(Schema::new(vec![
            ColumnSchema::new("a", ConcreteDataType::int32_datatype(), false),
            ColumnSchema::new(
                "ts",
                ConcreteDataType::timestamp_millisecond_datatype(),
                false,
            ),
        ]));
        let mut builder = RegionMetadataBuilder::new(RegionId::new(100, 1));
        builder
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new("a", ConcreteDataType::int32_datatype(), false),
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
        let metadata = Arc::new(builder.build().unwrap());

        let (entered_tx, entered_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let scanner = Box::new(BlockingScanScanner {
            schema,
            metadata,
            properties: ScannerProperties::new(vec![vec![]], false, 0),
            entered_tx: Mutex::new(Some(entered_tx)),
            release_rx: Mutex::new(Some(release_rx)),
        });
        let plan = Arc::new(RegionScanExec::new(scanner, ScanRequest::default(), None).unwrap());

        let exec_plan = Arc::clone(&plan);
        let ctx = SessionContext::new();
        let task_ctx = ctx.task_ctx();
        let exec_thread = std::thread::spawn(move || exec_plan.execute(0, task_ctx).unwrap());

        // Wait until `execute()` holds `plan.scanner`'s shared read lock inside `scan_partition()`.
        entered_rx.recv().unwrap();

        let (formatted_tx, formatted_rx) = mpsc::channel();
        let fmt_plan = Arc::clone(&plan);
        let fmt_thread = std::thread::spawn(move || {
            let rendered = datafusion::physical_plan::displayable(fmt_plan.as_ref())
                .one_line()
                .to_string();
            formatted_tx.send(rendered).unwrap();
        });

        // `fmt_as` must complete immediately without waiting for `scan_partition`
        // AND without falling back to `RegionScanExec <locked>`.
        let rendered = formatted_rx.recv_timeout(Duration::from_secs(5)).unwrap();
        assert_eq!(rendered.trim(), "BlockingScanScanner");

        release_tx.send(()).unwrap();
        let _stream = exec_thread.join().unwrap();
        fmt_thread.join().unwrap();

        // While a mutating caller holds the exclusive write lock, `fmt_as` remains
        // non-blocking and falls back to the `<locked>` placeholder.
        let _write_guard = plan.scanner.write().unwrap();
        let locked_rendered = datafusion::physical_plan::displayable(plan.as_ref())
            .one_line()
            .to_string();
        assert_eq!(locked_rendered.trim(), "RegionScanExec <locked>");
    }
}
