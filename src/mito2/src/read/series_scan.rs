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

//! Per-series scan implementation.

pub(crate) mod prepared;
mod raw;

use std::collections::HashSet;
use std::fmt;
#[cfg(test)]
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use api::v1::SemanticType;
use async_stream::try_stream;
use common_error::ext::BoxedError;
use common_query::native_histogram::is_native_histogram_value_type;
use common_recordbatch::util::ChainedRecordBatchStream;
use common_recordbatch::{RecordBatchStreamWrapper, SendableRecordBatchStream};
use common_telemetry::tracing::{self, Instrument};
use common_telemetry::{debug, warn};
use datafusion::physical_plan::metrics::{ExecutionPlanMetricsSet, MetricBuilder};
use datafusion::physical_plan::{DisplayAs, DisplayFormatType, PhysicalExpr};
use datafusion_common::tree_node::TreeNode;
use datafusion_expr::{Expr, Volatility};
use datatypes::arrow::array::BinaryArray;
use datatypes::arrow::datatypes::DataType as ArrowDataType;
use datatypes::arrow::record_batch::RecordBatch;
use datatypes::prelude::ConcreteDataType;
use datatypes::schema::SchemaRef;
use datatypes::series::SeriesOrdering;
use datatypes::series::samples::{FieldSpec, SeriesSchema};
use futures::{FutureExt, StreamExt, TryStreamExt};
use smallvec::SmallVec;
use snafu::{IntoError, OptionExt, ResultExt, ensure};
use store_api::metadata::RegionMetadataRef;
use store_api::metric_engine_consts::is_metric_engine_internal_column;
use store_api::region_engine::{
    PartitionRange, PrepareRequest, PreparedSeriesSource, QueryScanContext, RawLabelSource,
    RegionScanner, ScannerProperties, SendableRawSeriesStream,
};
use store_api::storage::TimeSeriesRowSelector;
use store_api::storage::consts::{ReservedColumnId, is_internal_column};
use table::predicate::Predicate;
use tokio::sync::Semaphore;
use tokio::sync::mpsc::error::TrySendError;
use tokio::sync::mpsc::{self, Receiver, Sender};

use crate::compaction::format_panic_reason;
use crate::error::{
    Error, InvalidRecordBatchSnafu, InvalidSenderSnafu, JoinSnafu, PartitionOutOfRangeSnafu,
    Result, ScanMultiTimesSnafu, ScanSeriesSnafu, TooManyFilesToReadSnafu, UnexpectedSnafu,
};
use crate::metrics::SCAN_MAX_CONCURRENT_FILES;
use crate::read::ScannerMetrics;
use crate::read::pruner::{PartitionPruner, Pruner};
use crate::read::scan_region::{ScanInput, StreamContext};
use crate::read::scan_util::{
    PartitionMetrics, PartitionMetricsList, SeriesDistributorMetrics, compute_average_batch_size,
    compute_parallel_channel_size,
};
use crate::read::seq_scan::{FlatReadMode, SeqScan};
use crate::read::stream::{ConvertBatchStream, ScanBatch, ScanBatchStream};
use crate::series_index::is_sparse_metric_metadata;
use crate::sst::parquet::flat_format::primary_key_column_index;
use crate::sst::parquet::format::PrimaryKeyArray;

/// Legacy data receivers for output partitions.
type LegacyReceiverList = Vec<Option<Receiver<Result<SeriesBatch>>>>;

#[derive(Clone)]
pub(crate) struct RawScanPreparation {
    schema: Arc<SeriesSchema>,
    fields: Vec<(usize, ConcreteDataType)>,
    predicates: Vec<Arc<dyn PhysicalExpr>>,
}

/// Memoized raw-scan preflight: the label binding it was computed for, and its answer.
///
/// A cached `None` means the scan cannot serve this label binding.
type PreflightCache = Option<(RawLabelSource, Option<RawScanPreparation>)>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SeriesScanMode {
    Prepared,
    Legacy,
}

impl SeriesScanMode {
    fn as_str(self) -> &'static str {
        match self {
            Self::Prepared => "prepared",
            Self::Legacy => "legacy",
        }
    }
}

/// Shared streamed window execution exposed to the output partitions of one scanner.
struct WindowStreamSlot {
    labels: RawLabelSource,
    opened: Vec<bool>,
    shared: Arc<prepared::SharedWindows>,
}

impl WindowStreamSlot {
    fn is_open(&self, partition: usize) -> bool {
        self.opened.get(partition).copied().unwrap_or(false)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ExecutionRoute {
    Raw,
    Batch,
}

#[derive(Debug, Clone, Copy)]
enum ScanLimitCheck {
    Ok,
    TooManyFiles { actual: usize, max: usize },
}

impl ScanLimitCheck {
    fn into_result(self) -> Result<()> {
        match self {
            Self::Ok => Ok(()),
            Self::TooManyFiles { actual, max } => TooManyFilesToReadSnafu { actual, max }.fail(),
        }
    }
}

struct RawExecutionState {
    ranges: Arc<Vec<PartitionRange>>,
    streamable: bool,
    limit: ScanLimitCheck,
    window: Option<WindowStreamSlot>,
}

struct ExecutionState {
    route: ExecutionRoute,
    raw: Option<RawExecutionState>,
}

struct RawExecutionPlan {
    ranges: Arc<Vec<PartitionRange>>,
    streamable: bool,
    limit: ScanLimitCheck,
}

fn mixed_execution_error() -> Error {
    InvalidRecordBatchSnafu {
        reason: "cannot mix streamed raw and batch series scans in one execution",
    }
    .build()
}

/// Scans a region and returns sorted rows of a series in the same partition.
///
/// The output order is always order by `(primary key, time index)` inside every
/// partition.
/// Always returns the same series (primary key) to the same partition.
pub struct SeriesScan {
    /// Implementation used by this scan.
    mode: SeriesScanMode,
    prepared: Arc<prepared::Preparation>,
    /// Whether `prepare` replaced the ranges with ones that are not a regrouping of the
    /// ranges the scanner was built with. Once set it stays set.
    ranges_narrowed: bool,
    /// Properties of the scanner.
    properties: ScannerProperties,
    /// Context of streams.
    stream_ctx: Arc<StreamContext>,
    /// Shared pruner for file range building.
    pruner: Arc<Pruner>,
    /// Legacy data receivers for each partition.
    legacy_receivers: Mutex<LegacyReceiverList>,
    /// Output route and shared multi-partition streamed state for the current execution.
    execution: Mutex<Option<ExecutionState>>,
    /// Metrics for each partition.
    /// The scanner only sets in query and keeps it empty during compaction.
    metrics_list: Arc<PartitionMetricsList>,
    /// Memoized result of [`Self::prepare_raw_scan`] for the label binding it was computed for.
    ///
    /// Preflight only reads pinned scanner state, and one execution asks for it once per output
    /// partition, so the first answer serves the rest. Errors are never stored, and every entry
    /// that mutates the state the answer depends on clears the entry. The guard is taken and
    /// released inside a synchronous call, so it never spans an await.
    preflight: Mutex<PreflightCache>,
    /// Test-only number of preflight computations performed by this scanner.
    ///
    /// A cached answer does not increment it, so a test can prove that a repeated preflight over
    /// the same pinned state is served from [`Self::preflight`].
    #[cfg(test)]
    preflight_runs: AtomicUsize,
}

impl SeriesScan {
    /// Creates a new [SeriesScan].
    pub(crate) fn new(input: ScanInput) -> Self {
        let mode = if input.requires_narthex_preparation() {
            SeriesScanMode::Prepared
        } else {
            SeriesScanMode::Legacy
        };
        let mut properties = input.scanner_properties();
        let stream_ctx = Arc::new(StreamContext::seq_scan_ctx(input));
        properties.partitions = vec![stream_ctx.partition_ranges()];

        // Create the shared pruner with number of workers equal to CPU cores.
        let num_workers = common_stat::get_total_cpu_cores().max(1);
        let pruner = Arc::new(Pruner::new(stream_ctx.clone(), num_workers));

        Self {
            mode,
            prepared: Arc::new(prepared::Preparation::default()),
            ranges_narrowed: false,
            properties,
            stream_ctx,
            pruner,
            legacy_receivers: Mutex::new(Vec::new()),
            execution: Mutex::new(None),
            metrics_list: Arc::new(PartitionMetricsList::default()),
            preflight: Mutex::new(None),
            #[cfg(test)]
            preflight_runs: AtomicUsize::new(0),
        }
    }

    /// Returns the number of preflight computations this scanner has run.
    ///
    /// Test-only: a memoized preflight does not count, so a test can distinguish a cache hit from a
    /// recomputation.
    #[cfg(test)]
    pub(crate) fn preflight_runs(&self) -> usize {
        self.preflight_runs.load(Ordering::Relaxed)
    }

    /// Drops the memoized preflight.
    ///
    /// Every entry point that mutates state the preflight reads calls this, so a stale answer can
    /// never outlive the state it was derived from.
    fn clear_preflight_cache(&self) {
        *self.preflight.lock().unwrap() = None;
    }

    /// Drops the current execution without interrupting streams that still hold it. The last
    /// dropped stream releases its producer and windows.
    fn clear_execution(&self) {
        *self.execution.lock().unwrap() = None;
    }

    fn ensure_batch_execution(&self) -> Result<()> {
        let mut guard = self.execution.lock().unwrap();
        match guard.as_ref().map(|state| state.route) {
            Some(ExecutionRoute::Raw) => Err(mixed_execution_error()),
            Some(ExecutionRoute::Batch) => Ok(()),
            None => {
                *guard = Some(ExecutionState {
                    route: ExecutionRoute::Batch,
                    raw: None,
                });
                Ok(())
            }
        }
    }

    fn raw_execution_plan(&self, partitions: usize) -> Result<RawExecutionPlan, BoxedError> {
        let ranges = Arc::new(
            self.properties
                .partitions
                .iter()
                .flatten()
                .copied()
                .collect::<Vec<_>>(),
        );
        let streamable = prepared::narthex::can_stream_windows(&self.stream_ctx, ranges.as_slice());
        let limit = self.scan_limit_check();
        if !streamable || partitions <= 1 {
            return Ok(RawExecutionPlan {
                ranges,
                streamable,
                limit,
            });
        }
        let mut guard = self.execution.lock().unwrap();
        match guard.as_ref().map(|state| state.route) {
            Some(ExecutionRoute::Batch) => return Err(BoxedError::new(mixed_execution_error())),
            Some(ExecutionRoute::Raw) => {}
            None => {
                *guard = Some(ExecutionState {
                    route: ExecutionRoute::Raw,
                    raw: Some(RawExecutionState {
                        ranges: ranges.clone(),
                        streamable,
                        limit,
                        window: None,
                    }),
                });
            }
        }
        let Some(raw) = guard.as_ref().and_then(|state| state.raw.as_ref()) else {
            return Err(BoxedError::new(mixed_execution_error()));
        };
        Ok(RawExecutionPlan {
            ranges: raw.ranges.clone(),
            streamable: raw.streamable,
            limit: raw.limit,
        })
    }

    /// Claims the next complete-series stream slot for `partition`.
    ///
    /// One scanner execution owns at most one shared window stream. A different binding, a
    /// repeated partition or a canceled execution is rejected explicitly instead of replaying
    /// or silently ending another partition's stream; a new execution starts after `prepare` or
    /// `reset_state`.
    #[allow(clippy::too_many_arguments)]
    fn window_claim(
        &self,
        ctx: &QueryScanContext,
        metrics_set: &ExecutionPlanMetricsSet,
        partition: usize,
        partitions: usize,
        label_source: &RawLabelSource,
        preparation: &RawScanPreparation,
        ranges: Arc<Vec<PartitionRange>>,
        metrics: PartitionMetrics,
    ) -> Result<prepared::WindowClaim, BoxedError> {
        let mut guard = self.execution.lock().unwrap();
        let Some(state) = guard.as_mut() else {
            return Err(BoxedError::new(mixed_execution_error()));
        };
        if state.route != ExecutionRoute::Raw {
            return Err(BoxedError::new(mixed_execution_error()));
        }
        let Some(raw) = state.raw.as_mut() else {
            return Err(BoxedError::new(mixed_execution_error()));
        };
        if let Some(slot) = raw.window.as_ref() {
            if !prepared::same_labels(&slot.labels, label_source) {
                return Err(BoxedError::new(
                    InvalidRecordBatchSnafu {
                        reason: "label binding changed after series preparation",
                    }
                    .build(),
                ));
            }
            if slot.is_open(partition) {
                return Err(BoxedError::new(ScanMultiTimesSnafu { partition }.build()));
            }
        } else {
            let shared = prepared::SharedWindows::new(
                self.stream_ctx.clone(),
                ranges.as_ref().clone(),
                label_source.clone(),
                preparation.clone(),
                ctx.memory_pool.clone(),
                partitions,
            );
            raw.window = Some(WindowStreamSlot {
                labels: label_source.clone(),
                opened: vec![false; partitions],
                shared,
            });
        }
        let Some(slot) = raw.window.as_mut() else {
            return Err(BoxedError::new(mixed_execution_error()));
        };
        let claim = slot
            .shared
            .try_claim(metrics, metrics_set.clone(), partition)?;
        slot.opened[partition] = true;
        Ok(claim)
    }

    /// Returns the memoized preflight, if it was computed for the same label binding.
    ///
    /// A binding only matches when its immutable identity matches as well: the preflight validates
    /// the pinned metadata snapshot and the label binding, so an answer for another binding must
    /// never be reused even when the labels look alike.
    fn cached_preflight(
        &self,
        label_source: &RawLabelSource,
    ) -> Option<Option<RawScanPreparation>> {
        let cache = self.preflight.lock().unwrap();
        let (cached_source, cached) = cache.as_ref()?;
        if !prepared::same_labels(cached_source, label_source) {
            return None;
        }
        Some(cached.clone())
    }

    /// Prepares the raw scan for the supplied label binding.
    ///
    /// The answer only depends on pinned scanner state plus the label binding, and an execution
    /// asks for it once per output partition, so it is memoized per binding. Only successful
    /// answers are stored: a rejected binding must fail on every call, not replay a rejection or
    /// hide a later one.
    fn prepare_raw_scan(
        &self,
        label_source: &RawLabelSource,
    ) -> Result<Option<RawScanPreparation>, BoxedError> {
        self.stream_ctx
            .input
            .reject_metadata_tag_scan()
            .map_err(BoxedError::new)?;
        if let Some(cached) = self.cached_preflight(label_source) {
            return Ok(cached);
        }
        let computed = self.prepare_raw_scan_uncached(label_source)?;
        if self.stream_ctx.input.requires_narthex_preparation() && computed.is_none() {
            return Err(BoxedError::new(
                InvalidRecordBatchSnafu {
                    reason: "Narthex raw scans require prepared-series support",
                }
                .build(),
            ));
        }
        // Both sides of the cache are cheap to clone, and callers own their copy: the merge schema
        // helper rewrites the field indices and predicates of the preparation it is given, which
        // must never reach the stored answer.
        *self.preflight.lock().unwrap() = Some((label_source.clone(), computed.clone()));
        Ok(computed)
    }

    /// Computes a fresh [`Self::prepare_raw_scan`] answer from the pinned scanner state.
    fn prepare_raw_scan_uncached(
        &self,
        label_source: &RawLabelSource,
    ) -> Result<Option<RawScanPreparation>, BoxedError> {
        #[cfg(test)]
        self.preflight_runs.fetch_add(1, Ordering::Relaxed);
        let input = &self.stream_ctx.input;
        let metadata = input.mapper.metadata();
        match label_source {
            RawLabelSource::PrimaryKey {
                physical_metadata,
                logical_tags,
                ..
            } => {
                if !Arc::ptr_eq(metadata, physical_metadata) {
                    debug!(
                        "Raw series scan preflight rejected metadata snapshot: region_id={}, physical_region_id={}, schema_version={}, physical_schema_version={}",
                        metadata.region_id,
                        physical_metadata.region_id,
                        metadata.schema_version,
                        physical_metadata.schema_version,
                    );
                    return Err(BoxedError::new(
                        InvalidRecordBatchSnafu {
                            reason: "raw label source metadata does not match scanner snapshot"
                                .to_string(),
                        }
                        .build(),
                    ));
                }
                let mut ids = HashSet::new();
                let mut names = HashSet::new();
                for tag in logical_tags.iter() {
                    let column = metadata.column_by_id(tag.column_id).filter(|column| {
                        column.semantic_type == SemanticType::Tag
                            && metadata.primary_key.contains(&tag.column_id)
                    });
                    let valid = column.is_some_and(|column| {
                        column.column_schema.name == tag.name.as_ref()
                            && tag.name.as_ref() != "__name__"
                            && !is_internal_column(tag.name.as_ref())
                            && !is_metric_engine_internal_column(tag.name.as_ref())
                            && !ReservedColumnId::is_reserved(tag.column_id)
                    });
                    let unique_id = valid && ids.insert(tag.column_id);
                    let unique_name = unique_id && names.insert(tag.name.as_ref());
                    if !valid || !unique_id || !unique_name {
                        debug!(
                            "Raw series scan preflight rejected label binding: region_id={}, column_id={}, binding_valid={}, unique_id={}, unique_name={}",
                            metadata.region_id, tag.column_id, valid, unique_id, unique_name,
                        );
                        return Err(BoxedError::new(
                            InvalidRecordBatchSnafu {
                                reason: "invalid raw label binding".to_string(),
                            }
                            .build(),
                        ));
                    }
                }
            }
            RawLabelSource::Explicit => {
                debug!(
                    "Raw series scan preflight rejected explicit labels: region_id={}",
                    metadata.region_id,
                );
                return Ok(None);
            }
        }
        let narthex = input.requires_narthex_preparation();
        if narthex && !is_sparse_metric_metadata(metadata) {
            return Ok(None);
        }
        let selected = input.mapper.output_schema();
        let mut fields = Vec::new();
        let mut specs = Vec::new();
        for output in selected.column_schemas() {
            let Some(column) = metadata.column_metadatas.iter().find(|column| {
                column.column_schema.name == output.name
                    && column.semantic_type == SemanticType::Field
            }) else {
                continue;
            };
            let Some((index, (_, data_type))) = input
                .mapper
                .batch_schema()
                .iter()
                .enumerate()
                .find(|(_, (id, _))| *id == column.column_id)
            else {
                debug!(
                    "Raw series scan preflight missing mapper field: region_id={}, column_id={}",
                    metadata.region_id, column.column_id,
                );
                return Err(BoxedError::new(
                    InvalidRecordBatchSnafu {
                        reason: format!(
                            "selected field {} is missing from mapper batch schema",
                            output.name
                        ),
                    }
                    .build(),
                ));
            };
            // The raw converter casts a numeric field to `Float64` and converts a native histogram
            // struct into histogram samples; nothing else has a raw representation.
            let numeric = if narthex {
                *data_type == ConcreteDataType::float64_datatype()
            } else {
                data_type.is_numeric()
            };
            if !numeric && !is_native_histogram_value_type(data_type) {
                debug!(
                    "Raw series scan preflight rejected field type: region_id={}, column_id={}",
                    metadata.region_id, column.column_id,
                );
                return Ok(None);
            }
            fields.push((index, data_type.clone()));
            specs.push(FieldSpec {
                name: Arc::from(output.name.as_str()),
            });
        }
        let last_row_selector = match input.series_row_selector {
            None => true,
            Some(TimeSeriesRowSelector::LastRow { after_merge: true }) if input.filter_deleted => {
                Self::raw_scan_filters_preserve_last_row(input)
            }
            Some(_) => false,
        };
        if fields.is_empty() || !last_row_selector {
            debug!(
                "Raw series scan preflight rejected scan options: region_id={}, selected_fields={}, append_mode={}, row_selector={}",
                metadata.region_id,
                fields.len(),
                input.append_mode,
                input.series_row_selector.is_some(),
            );
            return Ok(None);
        }
        let schema = Arc::new(SeriesSchema {
            fields: specs.into(),
            eval_grid: None,
        });
        let typed_schema = input.mapper.input_arrow_schema(false);
        let mut predicates = Vec::new();
        let predicate = if narthex {
            input.predicate_group().predicate()
        } else {
            // The ordinary scan applies region predicates before this residual filtering.
            input.predicate_group().predicate_without_region()
        };
        if let Some(predicate) = predicate {
            if !predicate.dyn_filters().is_empty() {
                debug!(
                    "Raw series scan preflight rejected dynamic predicate filters: region_id={}",
                    metadata.region_id,
                );
                return Ok(None);
            }
            for expr in predicate.exprs() {
                // Fresh execution properties cannot preserve Stable or query-dependent semantics.
                if expr
                    .exists(|node| {
                        Ok(matches!(node, Expr::ScalarFunction(function)
                            if function.func.signature().volatility != Volatility::Immutable)
                            || matches!(node, Expr::ScalarVariable(..)))
                    })
                    .unwrap_or(true)
                {
                    debug!(
                        "Raw series scan preflight rejected predicate volatility or variable: region_id={}",
                        metadata.region_id,
                    );
                    return Ok(None);
                }
                // Evaluate residuals with original types before raw conversion to Float64.
                let Ok(physical) = Predicate::to_physical_expr(expr, &typed_schema) else {
                    debug!(
                        "Raw series scan preflight failed predicate compilation: region_id={}",
                        metadata.region_id,
                    );
                    return Ok(None);
                };
                if !matches!(
                    physical.data_type(&typed_schema),
                    Ok(ArrowDataType::Boolean | ArrowDataType::Null)
                ) {
                    debug!(
                        "Raw series scan preflight rejected predicate type: region_id={}",
                        metadata.region_id,
                    );
                    return Ok(None);
                }
                predicates.push(physical);
            }
        }
        Ok(Some(RawScanPreparation {
            schema,
            fields,
            predicates,
        }))
    }

    /// Whether every residual predicate is applied before or implied by the scan window.
    ///
    /// Raw series reads evaluate residual predicates after the scan merge. The scan window
    /// must imply any residual time predicate, or it could reject the only row `LastRow` kept.
    fn raw_scan_filters_preserve_last_row(input: &ScanInput) -> bool {
        let metadata = input.region_metadata();
        let time_index = metadata.time_index_column();
        let time_name = &time_index.column_schema.name;
        let mut time_conjuncts = Vec::new();
        for conjunct in
            prepared::predicate_conjuncts(input.predicate_group().predicate_without_region())
        {
            let columns = conjunct.column_refs();
            if columns.is_empty() {
                return false;
            }
            if columns.iter().all(|column| {
                metadata
                    .column_by_name(&column.name)
                    .is_some_and(|column| column.semantic_type == SemanticType::Tag)
            }) {
                continue;
            }
            if columns
                .iter()
                .all(|column| column.name.as_str() == time_name.as_str())
            {
                time_conjuncts.push(conjunct);
                continue;
            }
            return false;
        }
        time_conjuncts.is_empty()
            || prepared::scan_range_implies_time_conjuncts(input, &time_conjuncts)
    }

    /// Starts scanner-wide preparation from the preflight already performed by the caller.
    fn prepare_series_with_raw(
        &self,
        ctx: &QueryScanContext,
        metrics_set: &ExecutionPlanMetricsSet,
        label_source: &RawLabelSource,
        partition: usize,
        preparation: Result<Option<RawScanPreparation>, BoxedError>,
    ) -> futures::future::BoxFuture<
        'static,
        Result<Option<Arc<dyn store_api::region_engine::PreparedSeriesSource>>, BoxedError>,
    > {
        let scan_pool = ctx.memory_pool.clone();
        let state = self.prepared.clone();
        let stream_ctx = self.stream_ctx.clone();
        let ranges = self
            .properties
            .partitions
            .iter()
            .flatten()
            .copied()
            .collect();
        let labels = label_source.clone();
        let metrics = new_partition_metrics(
            &self.stream_ctx,
            ctx.explain_verbose,
            metrics_set,
            partition,
            &self.metrics_list,
        );
        Box::pin(async move {
            let Some(preparation) = preparation? else {
                return Ok(None);
            };
            state
                .prepare(stream_ctx, ranges, labels, preparation, metrics, scan_pool)
                .await
                .map(Some)
        })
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
        if let Some(hint) = self.stream_ctx.input.metadata_tag_scan.as_ref() {
            let metrics = new_partition_metrics(
                &self.stream_ctx,
                ctx.explain_verbose,
                metrics_set,
                partition,
                &self.metrics_list,
            );
            ensure!(
                partition < self.properties.num_partitions(),
                PartitionOutOfRangeSnafu {
                    given: partition,
                    all: self.properties.num_partitions(),
                }
            );
            let ranges = self
                .properties
                .partitions
                .get(partition)
                .map(Vec::as_slice)
                .unwrap_or(&[]);
            let output_schema = self.stream_ctx.input.mapper.output_schema();
            let plan = prepared::narthex::MetadataTagPlan::new(
                self.stream_ctx.clone(),
                hint,
                ranges,
                partition,
                self.properties.num_partitions(),
                self.ranges_narrowed,
                self.properties.is_logical_region(),
            )?;
            let stream = plan
                .into_stream(ctx.memory_pool.clone(), metrics)
                .map_err(|error| {
                    common_recordbatch::error::ExternalSnafu.into_error(BoxedError::new(error))
                });
            return Ok(Box::pin(RecordBatchStreamWrapper::new(
                output_schema,
                stream,
            )));
        }

        let metrics = partition_metrics(
            &self.stream_ctx,
            ctx.explain_verbose,
            metrics_set,
            partition,
        );
        let batch_stream =
            self.scan_batch_in_partition(ctx, partition, metrics.clone(), metrics_set)?;
        self.metrics_list.set(partition, metrics.clone());

        let input = &self.stream_ctx.input;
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
    fn scan_batch_in_partition(
        &self,
        ctx: &QueryScanContext,
        partition: usize,
        part_metrics: PartitionMetrics,
        metrics_set: &ExecutionPlanMetricsSet,
    ) -> Result<ScanBatchStream> {
        if ctx.explain_verbose {
            common_telemetry::info!(
                "SeriesScan partition {}, region_id: {}",
                partition,
                self.stream_ctx.input.region_metadata().region_id
            );
        }

        ensure!(
            partition < self.properties.num_partitions(),
            PartitionOutOfRangeSnafu {
                given: partition,
                all: self.properties.num_partitions(),
            }
        );

        match self.mode {
            SeriesScanMode::Prepared => {
                self.ensure_batch_execution()?;
                Ok(prepared::scan_batches(
                    self.prepared.clone(),
                    self.stream_ctx.clone(),
                    self.properties
                        .partitions
                        .iter()
                        .flatten()
                        .copied()
                        .collect(),
                    partition,
                    self.properties.num_partitions().max(1),
                    part_metrics,
                    ctx.memory_pool.clone(),
                ))
            }
            SeriesScanMode::Legacy => self.scan_legacy_batch_in_partition(
                partition,
                part_metrics,
                metrics_set,
                ctx.explain_verbose,
            ),
        }
    }

    fn scan_legacy_batch_in_partition(
        &self,
        partition: usize,
        part_metrics: PartitionMetrics,
        metrics_set: &ExecutionPlanMetricsSet,
        explain_verbose: bool,
    ) -> Result<ScanBatchStream> {
        self.maybe_start_legacy_distributor(metrics_set, explain_verbose);
        let mut receiver = self.legacy_receivers.lock().unwrap()[partition]
            .take()
            .context(ScanMultiTimesSnafu { partition })?;
        let stream = try_stream! {
            part_metrics.on_first_poll();

            let mut fetch_start = Instant::now();
            let mut metrics = ScannerMetrics::default();
            while let Some(series) = receiver.recv().await {
                let series = series?;
                metrics.scan_cost += fetch_start.elapsed();
                metrics.num_batches += series.num_batches();
                metrics.num_rows += series.num_rows();

                let yield_start = Instant::now();
                yield ScanBatch::Series(series);
                metrics.yield_cost += yield_start.elapsed();
                fetch_start = Instant::now();
            }

            part_metrics.merge_metrics(&metrics);
            part_metrics.on_finish();
        };
        Ok(Box::pin(stream))
    }

    fn maybe_start_legacy_distributor(
        &self,
        metrics_set: &ExecutionPlanMetricsSet,
        explain_verbose: bool,
    ) {
        let mut rx_list = self.legacy_receivers.lock().unwrap();
        if !rx_list.is_empty() {
            return;
        }

        let (senders, receivers) = new_legacy_channel_list(self.properties.num_partitions());
        let mut distributor = SeriesDistributor {
            stream_ctx: self.stream_ctx.clone(),
            range_semaphore: Some(Arc::new(Semaphore::new(self.properties.num_partitions()))),
            final_merge_semaphore: Some(Arc::new(Semaphore::new(self.properties.num_partitions()))),
            partitions: self.properties.partitions.clone(),
            pruner: self.pruner.clone(),
            senders,
            metrics_set: metrics_set.clone(),
            metrics_list: self.metrics_list.clone(),
            explain_verbose,
        };
        let region_id = distributor.stream_ctx.input.mapper.metadata().region_id;
        let span = tracing::info_span!("SeriesScan::distributor", region_id = %region_id);
        common_runtime::spawn_query(
            async move {
                // A panic would drop the senders and every partition would end as
                // if the scan were complete, so report it to the partitions instead.
                if let Err(e) = catch_distributor_panic(distributor.execute()).await {
                    distributor.senders.send_error(e).await;
                }
            }
            .instrument(span),
        );

        *rx_list = receivers;
    }

    /// Scans the region and returns a stream.
    #[tracing::instrument(
        skip_all,
        fields(region_id = %self.stream_ctx.input.mapper.metadata().region_id)
    )]
    pub(crate) async fn build_stream(&self) -> Result<SendableRecordBatchStream, BoxedError> {
        let part_num = self.properties.num_partitions();
        let metrics_set = ExecutionPlanMetricsSet::default();
        let ctx = QueryScanContext::default();
        let streams = (0..part_num)
            .map(|i| self.scan_partition(&ctx, &metrics_set, i))
            .collect::<Result<Vec<_>, BoxedError>>()?;
        let chained_stream = ChainedRecordBatchStream::new(streams).map_err(BoxedError::new)?;
        Ok(Box::pin(chained_stream))
    }

    /// Scan [`Batch`] in all partitions one by one.
    pub(crate) fn scan_all_partitions(&self) -> Result<ScanBatchStream> {
        self.stream_ctx.input.reject_metadata_tag_scan()?;
        let metrics_set = ExecutionPlanMetricsSet::new();

        let ctx = QueryScanContext::default();
        let streams = (0..self.properties.partitions.len())
            .map(|partition| {
                let metrics = partition_metrics(&self.stream_ctx, false, &metrics_set, partition);
                let stream =
                    self.scan_batch_in_partition(&ctx, partition, metrics.clone(), &metrics_set)?;
                self.metrics_list.set(partition, metrics);
                Ok(stream)
            })
            .collect::<Result<Vec<_>>>()?;

        Ok(Box::pin(futures::stream::iter(streams).flatten()))
    }

    /// Checks resource limit for the scanner.
    pub(crate) fn check_scan_limit(&self) -> Result<()> {
        self.scan_limit_check().into_result()
    }

    fn scan_limit_check(&self) -> ScanLimitCheck {
        // Sum the total number of files across all partitions
        let total_files: usize = self
            .properties
            .partitions
            .iter()
            .flat_map(|partition| partition.iter())
            .map(|part_range| {
                let range_meta = &self.stream_ctx.ranges[part_range.identifier];
                range_meta.indices.len()
            })
            .sum();

        if !self.stream_ctx.input.compaction {
            SCAN_MAX_CONCURRENT_FILES
                .with_label_values(&["query"])
                .observe(total_files as f64);
        }
        if self.stream_ctx.input.uses_scan_memory_limit() {
            return ScanLimitCheck::Ok;
        }

        let max_concurrent_files = self.stream_ctx.input.max_concurrent_scan_files;
        if total_files > max_concurrent_files {
            return ScanLimitCheck::TooManyFiles {
                actual: total_files,
                max: max_concurrent_files,
            };
        }

        ScanLimitCheck::Ok
    }
}

/// Runs the distributor and turns a panic into an error for its partitions.
async fn catch_distributor_panic(run: impl Future<Output = ()>) -> Result<()> {
    std::panic::AssertUnwindSafe(run)
        .catch_unwind()
        .await
        .map_err(|payload| {
            let reason = format!(
                "Series distributor panicked: {}",
                format_panic_reason(payload.as_ref())
            );
            UnexpectedSnafu { reason }.build()
        })
}

fn new_legacy_channel_list(num_partitions: usize) -> (SenderList, LegacyReceiverList) {
    let (senders, receivers): (Vec<_>, Vec<_>) = (0..num_partitions)
        .map(|_| {
            let (sender, receiver) = mpsc::channel(1);
            (Some(sender), Some(receiver))
        })
        .unzip();
    (SenderList::new(senders), receivers)
}

impl RegionScanner for SeriesScan {
    fn name(&self) -> &str {
        "SeriesScan"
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

    fn raw_series_ordering(&self) -> Result<SeriesOrdering, BoxedError> {
        self.stream_ctx
            .input
            .reject_metadata_tag_scan()
            .map_err(BoxedError::new)?;
        // Both prepared-columnar and ordinary scans guarantee key/time order.
        Ok(SeriesOrdering::KeyThenTime)
    }

    fn raw_series_schema(
        &self,
        label_source: &RawLabelSource,
    ) -> Result<Option<Arc<SeriesSchema>>, BoxedError> {
        Ok(self
            .prepare_raw_scan(label_source)?
            .map(|preparation| preparation.schema))
    }

    fn raw_series_identity_encoding(&self) -> datatypes::series::frame::SeriesIdentityEncoding {
        if self.mode == SeriesScanMode::Prepared {
            datatypes::series::frame::SeriesIdentityEncoding::MetricId
        } else {
            Default::default()
        }
    }

    fn raw_series_has_explicit_labels(&self, labels: &RawLabelSource) -> Result<bool, BoxedError> {
        Ok(self.mode == SeriesScanMode::Prepared && self.prepare_raw_scan(labels)?.is_some())
    }

    fn scan_series_partition(
        &self,
        ctx: &QueryScanContext,
        metrics_set: &ExecutionPlanMetricsSet,
        partition: usize,
        label_source: &RawLabelSource,
    ) -> Result<Option<SendableRawSeriesStream>, BoxedError> {
        let Some(preparation) = self.prepare_raw_scan(label_source)? else {
            return Ok(None);
        };
        if self.mode == SeriesScanMode::Prepared {
            let partitions = self.properties.num_partitions().max(1);
            if partition >= partitions {
                return Err(BoxedError::new(
                    PartitionOutOfRangeSnafu {
                        given: partition,
                        all: partitions,
                    }
                    .build(),
                ));
            }
            let RawExecutionPlan {
                ranges: all_ranges,
                streamable,
                limit,
            } = self.raw_execution_plan(partitions)?;
            let schema = preparation.schema.clone();
            if partitions == 1 && streamable {
                let metrics = new_partition_metrics(
                    &self.stream_ctx,
                    ctx.explain_verbose,
                    metrics_set,
                    partition,
                    &self.metrics_list,
                );
                let stream_ctx = self.stream_ctx.clone();
                let labels = label_source.clone();
                let raw = preparation;
                let scan_pool = ctx.memory_pool.clone();
                let ranges = (*all_ranges).clone();
                let stream_metrics = metrics_set.clone();
                let stream = try_stream! {
                    let early_windows = MetricBuilder::new(&stream_metrics)
                        .counter("narthex_prepare_early_windows", partition);
                    let first_chunk_ns = MetricBuilder::new(&stream_metrics)
                        .subset_time("narthex_prepare_first_chunk_ns", partition);
                    let window_max_series = MetricBuilder::new(&stream_metrics)
                        .gauge("narthex_prepare_window_max_series", partition);
                    MetricBuilder::new(&stream_metrics)
                        .counter("narthex_prepare_window_partitions", partition)
                        .add(1);
                    // Starts on the first poll, before the producer spawns, and the first chunk
                    // clears it, so no later chunk pays for a clock read.
                    let mut first_chunk_started = Some(Instant::now());
                    limit.into_result().map_err(BoxedError::new)?;
                    let (sender, mut receiver) = mpsc::channel(1);
                    let producer = common_runtime::spawn_query(prepared::prepare_windows(
                        stream_ctx,
                        ranges,
                        labels.clone(),
                        raw,
                        metrics.clone(),
                        scan_pool,
                        sender,
                    ));
                    let _abort = crate::read::stream::AbortOnDrop(producer.abort_handle());
                    let mut output_metrics = prepared::OutputMetrics::start(metrics.clone());
                    while let Some(source) = receiver.recv().await {
                        early_windows.add(1);
                        window_max_series.set_max(source.num_series());
                        let mut reader = source.read_series(0..source.num_series())?;
                        while let Some(chunk) = reader.try_next().await? {
                            if let Some(started) = first_chunk_started.take() {
                                first_chunk_ns.add_duration(started.elapsed());
                            }
                            yield chunk;
                        }
                    }
                    let final_source = producer
                        .await
                        .context(JoinSnafu)
                        .map_err(BoxedError::new)?
                        .map_err(BoxedError::new)?;
                    window_max_series.set_max(final_source.num_series());
                    let mut reader = final_source.read_series(0..final_source.num_series())?;
                    while let Some(chunk) = reader.try_next().await? {
                        if let Some(started) = first_chunk_started.take() {
                            first_chunk_ns.add_duration(started.elapsed());
                        }
                        yield chunk;
                    }
                    output_metrics.mark_eof();
                };
                let stream = raw::from_stream(
                    schema,
                    label_source.clone(),
                    SeriesOrdering::KeyThenTime,
                    Box::pin(stream),
                );
                return Ok(Some(stream));
            }
            if streamable {
                limit.into_result().map_err(BoxedError::new)?;
                let metrics = partition_metrics(
                    &self.stream_ctx,
                    ctx.explain_verbose,
                    metrics_set,
                    partition,
                );
                let claim = self.window_claim(
                    ctx,
                    metrics_set,
                    partition,
                    partitions,
                    label_source,
                    &preparation,
                    all_ranges,
                    metrics.clone(),
                )?;
                self.metrics_list.set(partition, metrics.clone());
                #[cfg(test)]
                let region_id = self.stream_ctx.input.mapper.metadata().region_id;
                let stream_metrics = metrics_set.clone();
                let stream = try_stream! {
                    MetricBuilder::new(&stream_metrics)
                        .counter("narthex_prepare_window_partitions", partition)
                        .add(1);
                    let mut output_metrics = prepared::OutputMetrics::start(metrics.clone());
                    let mut first = true;
                    loop {
                        let Some(mut chunk) = claim.next_chunk().await? else {
                            break;
                        };
                        let mut reader = chunk.read_series(metrics.clone())?;
                        #[cfg(test)]
                        prepared::wait_window_chunk_gate(region_id).await;
                        while let Some(series_chunk) = reader.try_next().await? {
                            chunk.mark_delivered();
                            if first {
                                first = false;
                                claim.record_first_chunk();
                            }
                            yield series_chunk;
                        }
                        chunk.mark_complete();
                    }
                    output_metrics.mark_eof();
                };
                let stream = raw::from_stream(
                    schema,
                    label_source.clone(),
                    SeriesOrdering::KeyThenTime,
                    Box::pin(stream),
                );
                return Ok(Some(stream));
            }
            let preparation = limit
                .into_result()
                .map_err(BoxedError::new)
                .map(|_| Some(preparation));
            let future = self.prepare_series_with_raw(
                ctx,
                metrics_set,
                label_source,
                partition,
                preparation,
            );
            let labels = label_source.clone();
            let stream = try_stream! {
                let source = future.await?.ok_or_else(|| BoxedError::new(InvalidRecordBatchSnafu { reason: "columnar prepared capability disappeared" }.build()))?;
                let n = source.num_series() as u128;
                let start = (n * partition as u128 / partitions as u128) as usize;
                let end = (n * (partition + 1) as u128 / partitions as u128) as usize;
                let mut reader = source.read_series(start..end)?;
                while let Some(chunk) = reader.try_next().await? { yield chunk; }
            };
            return Ok(Some(raw::from_stream(
                schema,
                labels,
                SeriesOrdering::KeyThenTime,
                Box::pin(stream),
            )));
        }
        // Read Parquet regions through the ordinary per-series scan.
        let metrics = partition_metrics(
            &self.stream_ctx,
            ctx.explain_verbose,
            metrics_set,
            partition,
        );
        let batches = self
            .scan_batch_in_partition(ctx, partition, metrics.clone(), metrics_set)
            .map_err(BoxedError::new)?;
        self.metrics_list.set(partition, metrics.clone());
        Ok(Some(raw::make_stream(
            batches,
            preparation.schema,
            label_source.clone(),
            preparation.fields,
            move |cost| metrics.inc_convert_batch_cost(cost),
            preparation.predicates,
            SeriesOrdering::KeyThenTime,
            self.stream_ctx.input.append_mode,
        )))
    }

    fn prepare_series(
        &self,
        ctx: &QueryScanContext,
        metrics_set: &ExecutionPlanMetricsSet,
        label_source: &RawLabelSource,
    ) -> futures::future::BoxFuture<
        'static,
        Result<Option<Arc<dyn store_api::region_engine::PreparedSeriesSource>>, BoxedError>,
    > {
        if !self.stream_ctx.input.requires_narthex_preparation() {
            return Box::pin(async { Ok(None) });
        }
        let preparation = self
            .check_scan_limit()
            .map_err(BoxedError::new)
            .and_then(|_| self.prepare_raw_scan(label_source));
        self.prepare_series_with_raw(ctx, metrics_set, label_source, 0, preparation)
    }

    fn prepare(&mut self, request: PrepareRequest) -> Result<(), BoxedError> {
        self.prepared = Arc::new(prepared::Preparation::default());
        self.clear_preflight_cache();
        self.clear_execution();
        self.ranges_narrowed |= !self.properties.prepare(request);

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
            return vec![false; filter_exprs.len()];
        }
        let matched = self.stream_ctx.add_dyn_filter_to_predicate(filter_exprs);
        if matched.iter().copied().any(std::convert::identity) {
            self.properties.mask_for_dyn_filters();
            // The added filters change the predicate group the preflight inspects.
            self.clear_preflight_cache();
        }
        matched
    }

    fn reset_state(&mut self) {
        self.properties.clear_dyn_filters_mask();
        self.prepared = Arc::new(prepared::Preparation::default());
        self.clear_preflight_cache();
        self.clear_execution();
        self.stream_ctx.input.predicate.clear_dyn_filters();
        let num_workers = common_stat::get_total_cpu_cores().max(1);
        self.pruner = Arc::new(Pruner::new(self.stream_ctx.clone(), num_workers));
        self.legacy_receivers.lock().unwrap().clear();
        self.metrics_list = Arc::new(PartitionMetricsList::default());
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

impl DisplayAs for SeriesScan {
    fn fmt_as(&self, t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        self.stream_ctx
            .format_scan(self, &self.metrics_list, Some(self.mode.as_str()), t, f)
    }
}

impl fmt::Debug for SeriesScan {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SeriesScan")
            .field("mode", &self.mode)
            .field("num_ranges", &self.stream_ctx.ranges.len())
            .finish()
    }
}

#[cfg(test)]
impl SeriesScan {
    /// Returns the input.
    pub(crate) fn input(&self) -> &ScanInput {
        &self.stream_ctx.input
    }

    /// Returns the scan mode for tests.
    pub(crate) fn mode(&self) -> &'static str {
        self.mode.as_str()
    }
}

/// The distributor scans series and distributes them to different partitions.
struct SeriesDistributor {
    /// Context for the scan stream.
    stream_ctx: Arc<StreamContext>,
    /// Semaphore for file scanning and range-level merging.
    range_semaphore: Option<Arc<Semaphore>>,
    /// Semaphore for the final merge across all range streams.
    /// Must be separate from `range_semaphore` to avoid deadlock: final merge tasks
    /// hold a permit while waiting for data from range-level merge tasks, which also
    /// need permits to produce data.
    final_merge_semaphore: Option<Arc<Semaphore>>,
    /// Partition ranges to scan.
    partitions: Vec<Vec<PartitionRange>>,
    /// Shared pruner for file range building.
    pruner: Arc<Pruner>,
    /// Senders of all partitions.
    senders: SenderList,
    /// Metrics set to report.
    /// The distributor report the metrics as an additional partition.
    /// This may double the scan cost of the [SeriesScan] metrics. We can
    /// get per-partition metrics in verbose mode to see the metrics of the
    /// distributor.
    metrics_set: ExecutionPlanMetricsSet,
    metrics_list: Arc<PartitionMetricsList>,
    /// Whether to use verbose logging and collect detailed metrics.
    explain_verbose: bool,
}

impl SeriesDistributor {
    /// Executes the distributor.
    #[tracing::instrument(
        skip_all,
        fields(region_id = %self.stream_ctx.input.mapper.metadata().region_id)
    )]
    async fn execute(&mut self) {
        if let Err(e) = self.scan_partitions_flat().await {
            self.senders.send_error(e).await;
        }
    }

    /// Scans all parts in flat format using FlatSeriesBatchDivider.
    #[tracing::instrument(
        skip_all,
        fields(region_id = %self.stream_ctx.input.mapper.metadata().region_id)
    )]
    async fn scan_partitions_flat(&mut self) -> Result<()> {
        // Initialize reference counts for all partition ranges.
        for partition_ranges in &self.partitions {
            self.pruner.add_partition_ranges(partition_ranges);
        }

        // Create PartitionPruner covering all partitions
        let all_partition_ranges: Vec<_> = self.partitions.iter().flatten().cloned().collect();
        let needs_merge = all_partition_ranges.len() > 1;
        let partition_pruner = Arc::new(PartitionPruner::new(
            self.pruner.clone(),
            &all_partition_ranges,
        ));

        let part_metrics = new_partition_metrics(
            &self.stream_ctx,
            self.explain_verbose,
            &self.metrics_set,
            self.partitions.len(),
            &self.metrics_list,
        );
        part_metrics.on_first_poll();
        // Start fetch time before building sources so scan cost contains
        // build part cost.
        let mut fetch_start = Instant::now();

        // Builds one deduped stream per partition range, then merges across ranges.
        let build_start = Instant::now();
        let mut tasks = Vec::new();
        for partition in &self.partitions {
            for part_range in partition {
                let stream_ctx = self.stream_ctx.clone();
                let part_range = *part_range;
                let part_metrics = part_metrics.clone();
                let partition_pruner = partition_pruner.clone();
                let file_scan_semaphore = self.range_semaphore.clone();
                let merge_semaphore = self.range_semaphore.clone();
                tasks.push(common_runtime::spawn_query(async move {
                    SeqScan::build_flat_partition_range_read(
                        &stream_ctx,
                        &part_range,
                        if needs_merge {
                            FlatReadMode::CrossRangeMerge
                        } else {
                            FlatReadMode::Sequential
                        },
                        &part_metrics,
                        partition_pruner,
                        file_scan_semaphore,
                        merge_semaphore,
                    )
                    .await
                }));
            }
        }
        let mut range_streams = Vec::with_capacity(tasks.len());
        let mut estimated_batch_sizes = Vec::with_capacity(tasks.len());
        for task in tasks {
            let (stream, estimated_batch_size) = task.await.context(JoinSnafu)??;
            range_streams.push(stream);
            estimated_batch_sizes.push(estimated_batch_size);
        }
        let channel_size =
            compute_parallel_channel_size(compute_average_batch_size(estimated_batch_sizes));
        common_telemetry::debug!(
            "SeriesDistributor built {} range_streams, region: {}, build cost: {:?}, channel_size: {}",
            range_streams.len(),
            self.stream_ctx.input.region_metadata().region_id,
            build_start.elapsed(),
            channel_size,
        );

        // Each partition range stream is already deduped, so skip dedup here.
        // Use a separate semaphore for the final merge to avoid deadlock with
        // range-level merge tasks that share the range_semaphore.
        let mut reader = SeqScan::build_flat_reader_from_sources(
            &self.stream_ctx,
            range_streams,
            self.final_merge_semaphore.clone(),
            Some(&part_metrics),
            true,
            channel_size,
        )
        .await?;
        let split_selected_batches = self.stream_ctx.input.series_row_selector.is_some();
        let num_partitions = self.partitions.len().max(1);
        let split_threshold_rows = (self.stream_ctx.input.batch_size() / num_partitions).max(1);
        let mut metrics = SeriesDistributorMetrics::default();

        let mut divider = FlatSeriesBatchDivider::default();
        while let Some(record_batch) = reader.try_next().await? {
            metrics.scan_cost += fetch_start.elapsed();
            metrics.num_batches += 1;
            metrics.num_rows += record_batch.num_rows();

            debug_assert!(record_batch.num_rows() > 0);
            if record_batch.num_rows() == 0 {
                fetch_start = Instant::now();
                continue;
            }

            // Slice wide selected batches so complete series packages can spread across partitions.
            let pieces = if split_selected_batches && record_batch.num_rows() > split_threshold_rows
            {
                let target_rows = record_batch.num_rows().div_ceil(num_partitions);
                split_selected_batch(record_batch, target_rows)
            } else {
                let mut pieces: SmallVec<[RecordBatch; 4]> = SmallVec::new();
                pieces.push(record_batch);
                pieces
            };
            // Use divider to split series
            for piece in pieces {
                let divider_start = Instant::now();
                let series_batch = divider.push(piece);
                metrics.divider_cost += divider_start.elapsed();
                if let Some(series_batch) = series_batch {
                    let yield_start = Instant::now();
                    self.senders
                        .send_batch(SeriesBatch::Flat(series_batch))
                        .await?;
                    metrics.yield_cost += yield_start.elapsed();
                }
            }
            fetch_start = Instant::now();
        }

        // Send any remaining batch in the divider
        let divider_start = Instant::now();
        let series_batch = divider.finish();
        metrics.divider_cost += divider_start.elapsed();
        if let Some(series_batch) = series_batch {
            let yield_start = Instant::now();
            self.senders
                .send_batch(SeriesBatch::Flat(series_batch))
                .await?;
            metrics.yield_cost += yield_start.elapsed();
        }

        metrics.scan_cost += fetch_start.elapsed();
        metrics.num_series_send_full = self.senders.num_full;
        part_metrics.set_distributor_metrics(&metrics);

        part_metrics.on_finish();

        Ok(())
    }
}

/// Batches of complete series.
///
/// A package may hold rows of more than one series, and every series in it is complete: no later
/// package of the same stream holds more rows of those series.
#[derive(Debug)]
pub enum SeriesBatch {
    Flat(FlatSeriesBatch),
}

impl SeriesBatch {
    /// Returns the number of batches.
    pub fn num_batches(&self) -> usize {
        match self {
            SeriesBatch::Flat(flat_batch) => flat_batch.batches.len(),
        }
    }

    /// Returns the total number of rows across all batches.
    pub fn num_rows(&self) -> usize {
        match self {
            SeriesBatch::Flat(flat_batch) => flat_batch.batches.iter().map(|x| x.num_rows()).sum(),
        }
    }
}

/// Batches of the same series in flat format.
#[derive(Default, Debug)]
pub struct FlatSeriesBatch {
    pub batches: SmallVec<[RecordBatch; 4]>,
}

/// List of senders.
struct SenderList {
    senders: Vec<Option<Sender<Result<SeriesBatch>>>>,
    /// Number of None senders.
    num_nones: usize,
    /// Index of the current partition to send.
    sender_idx: usize,
    /// Number of full senders.
    num_full: usize,
}

impl SenderList {
    fn new(senders: Vec<Option<Sender<Result<SeriesBatch>>>>) -> Self {
        let num_nones = senders.iter().filter(|sender| sender.is_none()).count();
        Self {
            senders,
            num_nones,
            sender_idx: 0,
            num_full: 0,
        }
    }

    /// Finds a partition and tries to send the batch to the partition.
    /// Returns None if it sends successfully.
    fn try_send_batch(&mut self, mut batch: SeriesBatch) -> Result<Option<SeriesBatch>> {
        for _ in 0..self.senders.len() {
            ensure!(self.num_nones < self.senders.len(), InvalidSenderSnafu);

            let sender_idx = self.fetch_add_sender_idx();
            let Some(sender) = &self.senders[sender_idx] else {
                continue;
            };

            match sender.try_send(Ok(batch)) {
                Ok(()) => return Ok(None),
                Err(TrySendError::Full(res)) => {
                    self.num_full += 1;
                    // Safety: we send Ok.
                    batch = res.unwrap();
                }
                Err(TrySendError::Closed(res)) => {
                    self.senders[sender_idx] = None;
                    self.num_nones += 1;
                    // Safety: we send Ok.
                    batch = res.unwrap();
                }
            }
        }

        Ok(Some(batch))
    }

    /// Finds a partition and sends the batch to the partition.
    async fn send_batch(&mut self, batch: SeriesBatch) -> Result<()> {
        let Some(batch) = self.try_send_batch(batch)? else {
            return Ok(());
        };

        loop {
            ensure!(self.num_nones < self.senders.len(), InvalidSenderSnafu);

            // Waits on every partition at once and sends to whichever frees a slot first. A
            // consumer may leave partitions unpolled for a long time, e.g. one that drains them one
            // after another, and waiting on such a partition would stall the scan.
            let closed = {
                let reservations = self.senders.iter().enumerate().filter_map(|(idx, sender)| {
                    sender
                        .as_ref()
                        .map(|sender| Box::pin(async move { (idx, sender.reserve().await) }))
                });
                let ((idx, reserved), _, _) = futures::future::select_all(reservations).await;
                match reserved {
                    Ok(permit) => {
                        permit.send(Ok(batch));
                        return Ok(());
                    }
                    Err(_) => idx,
                }
            };
            self.senders[closed] = None;
            self.num_nones += 1;
        }
    }

    async fn send_error(&self, error: Error) {
        let error = Arc::new(error);
        // Sends to every partition at once, so a full partition that nobody
        // reads doesn't hold the error back from the others.
        futures::future::join_all(self.senders.iter().flatten().map(|sender| {
            let result = Err(error.clone()).context(ScanSeriesSnafu);
            async move {
                let _ = sender.send(result).await;
            }
        }))
        .await;
    }

    fn fetch_add_sender_idx(&mut self) -> usize {
        let sender_idx = self.sender_idx;
        self.sender_idx = (self.sender_idx + 1) % self.senders.len();
        sender_idx
    }
}

fn partition_metrics(
    stream_ctx: &StreamContext,
    explain_verbose: bool,
    metrics_set: &ExecutionPlanMetricsSet,
    partition: usize,
) -> PartitionMetrics {
    PartitionMetrics::new(
        stream_ctx.input.mapper.metadata().region_id,
        partition,
        "SeriesScan",
        stream_ctx.query_start,
        explain_verbose,
        metrics_set,
    )
}

fn new_partition_metrics(
    stream_ctx: &StreamContext,
    explain_verbose: bool,
    metrics_set: &ExecutionPlanMetricsSet,
    partition: usize,
    metrics_list: &PartitionMetricsList,
) -> PartitionMetrics {
    let metrics = partition_metrics(stream_ctx, explain_verbose, metrics_set, partition);
    metrics_list.set(partition, metrics.clone());
    metrics
}

/// A divider to split flat record batches by time series.
///
/// It only ensures rows of the same series are returned in the same [FlatSeriesBatch].
/// However, a [FlatSeriesBatch] may contain rows from multiple series.
#[derive(Default)]
struct FlatSeriesBatchDivider {
    buffer: FlatSeriesBatch,
}

impl FlatSeriesBatchDivider {
    /// Pushes a record batch into the divider.
    ///
    /// Returns a [FlatSeriesBatch] if we ensure the batch contains all rows of the series in it.
    fn push(&mut self, batch: RecordBatch) -> Option<FlatSeriesBatch> {
        // If buffer is empty
        if self.buffer.batches.is_empty() {
            self.buffer.batches.push(batch);
            return None;
        }

        // Gets the primary key column from the incoming batch.
        let pk_column_idx = primary_key_column_index(batch.num_columns());
        let batch_pk_column = batch.column(pk_column_idx);
        let batch_pk_array = batch_pk_column
            .as_any()
            .downcast_ref::<PrimaryKeyArray>()
            .unwrap();
        let batch_pk_values = batch_pk_array
            .values()
            .as_any()
            .downcast_ref::<BinaryArray>()
            .unwrap();
        // Gets the last primary key of the incoming batch.
        let batch_last_pk =
            primary_key_at(batch_pk_array, batch_pk_values, batch_pk_array.len() - 1);
        // Gets the last primary key of the buffer.
        // Safety: the buffer is not empty.
        let buffer_last_batch = self.buffer.batches.last().unwrap();
        let buffer_pk_column = buffer_last_batch.column(pk_column_idx);
        let buffer_pk_array = buffer_pk_column
            .as_any()
            .downcast_ref::<PrimaryKeyArray>()
            .unwrap();
        let buffer_pk_values = buffer_pk_array
            .values()
            .as_any()
            .downcast_ref::<BinaryArray>()
            .unwrap();
        let buffer_last_pk =
            primary_key_at(buffer_pk_array, buffer_pk_values, buffer_pk_array.len() - 1);

        // If last primary key in the batch is the same as last primary key in the buffer.
        if batch_last_pk == buffer_last_pk {
            self.buffer.batches.push(batch);
            return None;
        }
        // Otherwise, the batch must have a different primary key, we find the first offset of the
        // changed primary key.
        let batch_pk_keys = batch_pk_array.keys();
        let pk_indices = batch_pk_keys.values();
        let mut change_offset = 0;
        for (i, &key) in pk_indices.iter().enumerate() {
            let batch_pk = batch_pk_values.value(key as usize);

            if buffer_last_pk != batch_pk {
                change_offset = i;
                break;
            }
        }

        // Splits the batch at the change offset
        let (first_part, remaining_part) = if change_offset > 0 {
            let first_part = batch.slice(0, change_offset);
            let remaining_part = batch.slice(change_offset, batch.num_rows() - change_offset);
            (Some(first_part), Some(remaining_part))
        } else {
            (None, Some(batch))
        };

        // Creates the result from current buffer + first part of new batch
        let mut result = std::mem::take(&mut self.buffer);
        if let Some(first_part) = first_part {
            result.batches.push(first_part);
        }

        // Pushes remaining part to the buffer if it exists
        if let Some(remaining_part) = remaining_part {
            self.buffer.batches.push(remaining_part);
        }

        Some(result)
    }

    /// Returns the final [FlatSeriesBatch].
    fn finish(&mut self) -> Option<FlatSeriesBatch> {
        if self.buffer.batches.is_empty() {
            None
        } else {
            Some(std::mem::take(&mut self.buffer))
        }
    }
}

/// Helper function to extract primary key bytes at a specific index from [PrimaryKeyArray].
fn primary_key_at<'a>(
    primary_key: &PrimaryKeyArray,
    primary_key_values: &'a BinaryArray,
    index: usize,
) -> &'a [u8] {
    let key = primary_key.keys().value(index);
    primary_key_values.value(key as usize)
}

/// Slices selected rows at complete series boundaries.
///
/// A piece can exceed `target_rows` to keep its last series whole.
fn split_selected_batch(batch: RecordBatch, target_rows: usize) -> SmallVec<[RecordBatch; 4]> {
    let num_rows = batch.num_rows();
    let mut pieces = SmallVec::new();
    if target_rows == 0 || num_rows <= target_rows {
        pieces.push(batch);
        return pieces;
    }
    let pk_column_idx = primary_key_column_index(batch.num_columns());
    let pk_array = batch
        .column(pk_column_idx)
        .as_any()
        .downcast_ref::<PrimaryKeyArray>()
        .unwrap();
    let pk_values = pk_array
        .values()
        .as_any()
        .downcast_ref::<BinaryArray>()
        .unwrap();
    let mut start = 0;
    while num_rows - start > target_rows {
        let mut end = start + target_rows;
        let boundary_key = primary_key_at(pk_array, pk_values, end - 1);
        while end < num_rows && primary_key_at(pk_array, pk_values, end) == boundary_key {
            end += 1;
        }
        if end == num_rows {
            break;
        }
        pieces.push(batch.slice(start, end - start));
        start = end;
    }
    if start < num_rows {
        pieces.push(batch.slice(start, num_rows - start));
    }
    pieces
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use api::v1::OpType;
    use datatypes::arrow::array::{
        ArrayRef, BinaryDictionaryBuilder, Int64Array, StringDictionaryBuilder,
        TimestampMillisecondArray, UInt8Array, UInt64Array,
    };
    use datatypes::arrow::datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit, UInt32Type};
    use datatypes::arrow::record_batch::RecordBatch;

    use super::*;

    #[tokio::test]
    async fn distributor_does_not_stall_on_partitions_read_one_after_another() {
        const NUM_BATCHES: usize = 2000;
        let (mut senders, receivers) = new_legacy_channel_list(16);
        let producer = tokio::spawn(async move {
            for _ in 0..NUM_BATCHES {
                senders
                    .send_batch(SeriesBatch::Flat(FlatSeriesBatch::default()))
                    .await
                    .unwrap();
            }
        });
        // Reads partition 0 to its end before touching the next one, so all other partitions stay
        // full while the producer still has batches to send.
        let consume = async {
            let mut received = 0;
            for mut receiver in receivers.into_iter().flatten() {
                while let Some(batch) = receiver.recv().await {
                    batch.unwrap();
                    received += 1;
                }
            }
            received
        };
        let received = tokio::time::timeout(std::time::Duration::from_secs(1), consume)
            .await
            .expect("the distributor stalled on partitions the consumer was not reading");
        producer.await.unwrap();
        assert_eq!(NUM_BATCHES, received);
    }

    #[tokio::test]
    async fn distributor_panic_is_reported_to_every_partition() {
        let (mut senders, receivers) = new_legacy_channel_list(2);
        let result = catch_distributor_panic(async {
            senders
                .send_batch(SeriesBatch::Flat(FlatSeriesBatch::default()))
                .await
                .unwrap();
            panic!("distributor failed");
        })
        .await;
        let error = result.unwrap_err();
        assert!(error.to_string().contains("distributor failed"), "{error}");
        // Partitions are read while the error is sent, as during a query.
        let report = async move {
            senders.send_error(error).await;
        };
        let read = async {
            let mut errors = 0;
            let mut batches = 0;
            for mut receiver in receivers.into_iter().flatten() {
                // The partition that already got a batch sees the error after it.
                let mut last = None;
                while let Some(item) = receiver.recv().await {
                    if item.is_ok() {
                        batches += 1;
                    }
                    last = Some(item);
                }
                if last.is_some_and(|item| item.is_err()) {
                    errors += 1;
                }
            }
            (batches, errors)
        };
        let ((), (batches, errors)) =
            tokio::time::timeout(std::time::Duration::from_secs(10), async {
                tokio::join!(report, read)
            })
            .await
            .unwrap();
        assert_eq!(1, batches);
        assert_eq!(2, errors);
    }

    #[tokio::test]
    async fn distributor_error_reaches_a_partition_while_another_is_full() {
        let (mut senders, mut receivers) = new_legacy_channel_list(2);
        // Fills partition 0, which nobody reads in this test.
        senders
            .send_batch(SeriesBatch::Flat(FlatSeriesBatch::default()))
            .await
            .unwrap();
        let mut partition_1 = receivers[1].take().unwrap();
        let report = async move {
            senders
                .send_error(
                    UnexpectedSnafu {
                        reason: "distributor failed",
                    }
                    .build(),
                )
                .await;
        };
        let read = async move { partition_1.recv().await };
        let report = tokio::spawn(report);
        let first = tokio::time::timeout(std::time::Duration::from_secs(10), read)
            .await
            .expect("partition 1 never got the error");
        assert!(first.is_some_and(|item| item.is_err()));
        // Partition 0's pending send ends once its receiver is dropped.
        drop(receivers);
        report.await.unwrap();
    }

    fn new_test_record_batch(
        primary_keys: &[&[u8]],
        timestamps: &[i64],
        sequences: &[u64],
        op_types: &[OpType],
        fields: &[u64],
    ) -> RecordBatch {
        let num_rows = timestamps.len();
        debug_assert_eq!(sequences.len(), num_rows);
        debug_assert_eq!(op_types.len(), num_rows);
        debug_assert_eq!(fields.len(), num_rows);
        debug_assert_eq!(primary_keys.len(), num_rows);

        let columns: Vec<ArrayRef> = vec![
            build_test_pk_string_dict_array(primary_keys),
            Arc::new(Int64Array::from_iter(
                fields.iter().map(|v| Some(*v as i64)),
            )),
            Arc::new(TimestampMillisecondArray::from_iter_values(
                timestamps.iter().copied(),
            )),
            build_test_pk_array(primary_keys),
            Arc::new(UInt64Array::from_iter_values(sequences.iter().copied())),
            Arc::new(UInt8Array::from_iter_values(
                op_types.iter().map(|v| *v as u8),
            )),
        ];

        RecordBatch::try_new(build_test_flat_schema(), columns).unwrap()
    }

    fn build_test_pk_string_dict_array(primary_keys: &[&[u8]]) -> ArrayRef {
        let mut builder = StringDictionaryBuilder::<UInt32Type>::new();
        for &pk in primary_keys {
            let pk_str = std::str::from_utf8(pk).unwrap();
            builder.append(pk_str).unwrap();
        }
        Arc::new(builder.finish())
    }

    fn build_test_pk_array(primary_keys: &[&[u8]]) -> ArrayRef {
        let mut builder = BinaryDictionaryBuilder::<UInt32Type>::new();
        for &pk in primary_keys {
            builder.append(pk).unwrap();
        }
        Arc::new(builder.finish())
    }

    fn build_test_flat_schema() -> SchemaRef {
        let fields = vec![
            Field::new(
                "k0",
                DataType::Dictionary(Box::new(DataType::UInt32), Box::new(DataType::Utf8)),
                false,
            ),
            Field::new("field0", DataType::Int64, true),
            Field::new(
                "ts",
                DataType::Timestamp(TimeUnit::Millisecond, None),
                false,
            ),
            Field::new(
                "__primary_key",
                DataType::Dictionary(Box::new(DataType::UInt32), Box::new(DataType::Binary)),
                false,
            ),
            Field::new("__sequence", DataType::UInt64, false),
            Field::new("__op_type", DataType::UInt8, false),
        ];
        Arc::new(Schema::new(fields))
    }

    #[test]
    fn test_distributor_slices_selected_batch_at_series_boundaries() {
        let batch = new_test_record_batch(
            &[b"s1", b"s1", b"s2", b"s3", b"s3", b"s4", b"s5"],
            &[1000, 2000, 1000, 1000, 2000, 1000, 1000],
            &[1, 2, 3, 4, 5, 6, 7],
            &[
                OpType::Put,
                OpType::Put,
                OpType::Put,
                OpType::Put,
                OpType::Put,
                OpType::Put,
                OpType::Put,
            ],
            &[10, 20, 30, 40, 50, 60, 70],
        );
        let pieces = split_selected_batch(batch, 2);
        assert_eq!(3, pieces.len());

        let mut divider = FlatSeriesBatchDivider::default();
        let mut packages = Vec::new();
        for piece in pieces {
            if let Some(package) = divider.push(piece) {
                packages.push(package);
            }
        }
        if let Some(package) = divider.finish() {
            packages.push(package);
        }
        assert_eq!(3, packages.len());
        let fields = packages
            .iter()
            .map(|package| {
                package
                    .batches
                    .iter()
                    .flat_map(|batch| {
                        batch
                            .column(1)
                            .as_any()
                            .downcast_ref::<Int64Array>()
                            .unwrap()
                            .values()
                            .to_vec()
                    })
                    .collect::<Vec<_>>()
            })
            .collect::<Vec<_>>();
        assert_eq!(vec![vec![10, 20], vec![30, 40, 50], vec![60, 70]], fields);
    }

    #[test]
    fn test_distributor_keeps_narrow_selected_batch_whole() {
        let batch = new_test_record_batch(
            &[b"s1", b"s1", b"s2"],
            &[1000, 2000, 1000],
            &[1, 2, 3],
            &[OpType::Put, OpType::Put, OpType::Put],
            &[10, 20, 30],
        );
        let mut pieces = split_selected_batch(batch, 3).into_iter();
        let piece = pieces.next().unwrap();
        assert!(pieces.next().is_none());
        assert_eq!(3, piece.num_rows());

        let mut divider = FlatSeriesBatchDivider::default();
        assert!(divider.push(piece).is_none());
        let package = divider.finish().unwrap();
        assert_eq!(1, package.batches.len());
        assert_eq!(3, package.batches[0].num_rows());
    }

    #[test]
    fn test_empty_buffer_first_push() {
        let mut divider = FlatSeriesBatchDivider::default();
        let result = divider.finish();
        assert!(result.is_none());

        let mut divider = FlatSeriesBatchDivider::default();
        let batch = new_test_record_batch(
            &[b"series1", b"series1"],
            &[1000, 2000],
            &[1, 2],
            &[OpType::Put, OpType::Put],
            &[10, 20],
        );
        let result = divider.push(batch);
        assert!(result.is_none());
        assert_eq!(divider.buffer.batches.len(), 1);
    }

    #[test]
    fn test_same_series_accumulation() {
        let mut divider = FlatSeriesBatchDivider::default();

        let batch1 = new_test_record_batch(
            &[b"series1", b"series1"],
            &[1000, 2000],
            &[1, 2],
            &[OpType::Put, OpType::Put],
            &[10, 20],
        );

        let batch2 = new_test_record_batch(
            &[b"series1", b"series1"],
            &[3000, 4000],
            &[3, 4],
            &[OpType::Put, OpType::Put],
            &[30, 40],
        );

        divider.push(batch1);
        let result = divider.push(batch2);
        assert!(result.is_none());
        let series_batch = divider.finish().unwrap();
        assert_eq!(series_batch.batches.len(), 2);
    }

    #[test]
    fn test_series_boundary_detection() {
        let mut divider = FlatSeriesBatchDivider::default();

        let batch1 = new_test_record_batch(
            &[b"series1", b"series1"],
            &[1000, 2000],
            &[1, 2],
            &[OpType::Put, OpType::Put],
            &[10, 20],
        );

        let batch2 = new_test_record_batch(
            &[b"series2", b"series2"],
            &[3000, 4000],
            &[3, 4],
            &[OpType::Put, OpType::Put],
            &[30, 40],
        );

        divider.push(batch1);
        let series_batch = divider.push(batch2).unwrap();
        assert_eq!(series_batch.batches.len(), 1);

        assert_eq!(divider.buffer.batches.len(), 1);
    }

    #[test]
    fn test_series_boundary_within_batch() {
        let mut divider = FlatSeriesBatchDivider::default();

        let batch1 = new_test_record_batch(
            &[b"series1", b"series1"],
            &[1000, 2000],
            &[1, 2],
            &[OpType::Put, OpType::Put],
            &[10, 20],
        );

        let batch2 = new_test_record_batch(
            &[b"series1", b"series2"],
            &[3000, 4000],
            &[3, 4],
            &[OpType::Put, OpType::Put],
            &[30, 40],
        );

        divider.push(batch1);
        let series_batch = divider.push(batch2).unwrap();
        assert_eq!(series_batch.batches.len(), 2);
        assert_eq!(series_batch.batches[0].num_rows(), 2);
        assert_eq!(series_batch.batches[1].num_rows(), 1);

        assert_eq!(divider.buffer.batches.len(), 1);
        assert_eq!(divider.buffer.batches[0].num_rows(), 1);
    }

    #[test]
    fn test_series_splitting() {
        let mut divider = FlatSeriesBatchDivider::default();

        let batch1 = new_test_record_batch(&[b"series1"], &[1000], &[1], &[OpType::Put], &[10]);

        let batch2 = new_test_record_batch(
            &[b"series1", b"series2", b"series2", b"series3"],
            &[2000, 3000, 4000, 5000],
            &[2, 3, 4, 5],
            &[OpType::Put, OpType::Put, OpType::Put, OpType::Put],
            &[20, 30, 40, 50],
        );

        divider.push(batch1);
        let series_batch = divider.push(batch2).unwrap();
        assert_eq!(series_batch.batches.len(), 2);

        let total_rows: usize = series_batch.batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(total_rows, 2);

        let final_batch = divider.finish().unwrap();
        assert_eq!(final_batch.batches.len(), 1);
        assert_eq!(final_batch.batches[0].num_rows(), 3);
    }
}
