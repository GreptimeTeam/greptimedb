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

use std::collections::BTreeMap;
use std::fmt::{self, Display};
use std::future::Future;
use std::marker::PhantomData;
use std::pin::Pin;
use std::str::FromStr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};

use common_base::readable_size::ReadableSize;
use common_error::ext::BoxedError;
use common_telemetry::tracing::{Span, info_span};
use common_time::util::format_nanoseconds_human_readable;
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::SchemaRef as DfSchemaRef;
use datafusion::error::Result as DfResult;
use datafusion::execution::context::ExecutionProps;
use datafusion::logical_expr::Expr;
use datafusion::logical_expr::physical_planning_context::PhysicalPlanningContext;
use datafusion::logical_expr::utils::conjunction;
use datafusion::physical_expr::create_physical_expr;
use datafusion::physical_plan::metrics::{
    BaselineMetrics, CustomMetricValue, ExecutionPlanMetricsSet, MetricBuilder, MetricValue,
};
use datafusion::physical_plan::{
    DisplayFormatType, ExecutionPlan, ExecutionPlanVisitor, PhysicalExpr,
    RecordBatchStream as DfRecordBatchStream, accept,
};
use datafusion_common::arrow::error::ArrowError;
use datafusion_common::{DataFusionError, ToDFSchema};
use datatypes::arrow::array::Array;
use datatypes::arrow::datatypes::DataType as ArrowDataType;
use datatypes::schema::{ColumnExtType, Schema, SchemaRef};
use futures::ready;
use jsonb;
use pin_project::pin_project;
use snafu::ResultExt;

use crate::error::{self, Result};
use crate::filter::batch_filter;
use crate::{
    DfRecordBatch, DfSendableRecordBatchStream, OrderOption, RecordBatch, RecordBatchStream,
    SendableRecordBatchStream, Stream,
};

const REGION_SCAN_EXEC_NAME: &str = "RegionScanExec";
pub const SERIES_SCAN_EXEC_NAME: &str = "SeriesScanExec";

type FutureStream =
    Pin<Box<dyn std::future::Future<Output = Result<SendableRecordBatchStream>> + Send>>;

/// Casts the `RecordBatch`es of `stream` against the `output_schema`.
#[pin_project]
pub struct RecordBatchStreamTypeAdapter<T, E> {
    #[pin]
    stream: T,
    projected_schema: DfSchemaRef,
    projection: Vec<usize>,
    predicate: Option<Arc<dyn PhysicalExpr>>,
    phantom: PhantomData<E>,
}

impl<T, E> RecordBatchStreamTypeAdapter<T, E>
where
    T: Stream<Item = std::result::Result<DfRecordBatch, E>>,
    E: std::error::Error + Send + Sync + 'static,
{
    pub fn new(projected_schema: DfSchemaRef, stream: T, projection: Option<Vec<usize>>) -> Self {
        let projection = if let Some(projection) = projection {
            projection
        } else {
            (0..projected_schema.fields().len()).collect()
        };

        Self {
            stream,
            projected_schema,
            projection,
            predicate: None,
            phantom: Default::default(),
        }
    }

    pub fn with_filter(mut self, filters: Vec<Expr>) -> Result<Self> {
        let filters = if let Some(expr) = conjunction(filters) {
            let df_schema = self
                .projected_schema
                .clone()
                .to_dfschema_ref()
                .context(error::PhysicalExprSnafu)?;

            let filters = create_physical_expr(
                &expr,
                &df_schema,
                &ExecutionProps::new(),
                &PhysicalPlanningContext::default(),
            )
            .context(error::PhysicalExprSnafu)?;
            Some(filters)
        } else {
            None
        };
        self.predicate = filters;
        Ok(self)
    }
}

impl<T, E> DfRecordBatchStream for RecordBatchStreamTypeAdapter<T, E>
where
    T: Stream<Item = std::result::Result<DfRecordBatch, E>>,
    E: std::error::Error + Send + Sync + 'static,
{
    fn schema(&self) -> DfSchemaRef {
        self.projected_schema.clone()
    }
}

impl<T, E> Stream for RecordBatchStreamTypeAdapter<T, E>
where
    T: Stream<Item = std::result::Result<DfRecordBatch, E>>,
    E: std::error::Error + Send + Sync + 'static,
{
    type Item = DfResult<DfRecordBatch>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.project();

        let batch = futures::ready!(this.stream.poll_next(cx))
            .map(|r| r.map_err(|e| DataFusionError::External(Box::new(e))));

        let projected_schema = this.projected_schema.clone();
        let projection = this.projection.clone();
        let predicate = this.predicate.clone();

        let batch = batch.map(|b| {
            b.and_then(|b| {
                let projected_column = b.project(&projection)?;
                if projected_column.schema().fields.len() != projected_schema.fields.len() {
                   return Err(DataFusionError::ArrowError(Box::new(ArrowError::SchemaError(format!(
                        "Trying to cast a RecordBatch into an incompatible schema. RecordBatch: {}, Target: {}",
                        projected_column.schema(),
                        projected_schema,
                    ))), None));
                }

                let mut columns = Vec::with_capacity(projected_schema.fields.len());
                for (idx,field) in projected_schema.fields.iter().enumerate() {
                    let column = projected_column.column(idx);
                    let extype = field.metadata().get("greptime:type").and_then(|s| ColumnExtType::from_str(s).ok());
                    let output = custom_cast(&column, field.data_type(), extype)?;
                    columns.push(output)
                }
                let record_batch = DfRecordBatch::try_new(projected_schema, columns)?;
                let record_batch = if let Some(predicate) = predicate {
                    batch_filter(&record_batch, &predicate)?
                } else {
                    record_batch
                };
                Ok(record_batch)
            })
        });

        Poll::Ready(batch)
    }

    #[inline]
    fn size_hint(&self) -> (usize, Option<usize>) {
        self.stream.size_hint()
    }
}

/// Greptime SendableRecordBatchStream -> DataFusion RecordBatchStream.
/// The reverse one is [RecordBatchStreamAdapter].
pub struct DfRecordBatchStreamAdapter {
    stream: SendableRecordBatchStream,
}

impl DfRecordBatchStreamAdapter {
    pub fn new(stream: SendableRecordBatchStream) -> Self {
        Self { stream }
    }
}

impl DfRecordBatchStream for DfRecordBatchStreamAdapter {
    fn schema(&self) -> DfSchemaRef {
        self.stream.schema().arrow_schema().clone()
    }
}

impl Stream for DfRecordBatchStreamAdapter {
    type Item = DfResult<DfRecordBatch>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        match Pin::new(&mut self.stream).poll_next(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Some(recordbatch)) => match recordbatch {
                Ok(recordbatch) => Poll::Ready(Some(Ok(recordbatch.into_df_record_batch()))),
                Err(e) => Poll::Ready(Some(Err(DataFusionError::External(Box::new(
                    BoxedError::new(e),
                ))))),
            },
            Poll::Ready(None) => Poll::Ready(None),
        }
    }

    #[inline]
    fn size_hint(&self) -> (usize, Option<usize>) {
        self.stream.size_hint()
    }
}

/// DataFusion [SendableRecordBatchStream](DfSendableRecordBatchStream) -> Greptime [RecordBatchStream].
/// The reverse one is [DfRecordBatchStreamAdapter].
/// It can collect metrics from DataFusion execution plan.
pub struct RecordBatchStreamAdapter {
    schema: SchemaRef,
    stream: DfSendableRecordBatchStream,
    metrics: Option<BaselineMetrics>,
    /// Aggregated plan-level metrics. Resolved after an [ExecutionPlan] is finished.
    metrics_2: Metrics,
    query_load_region_id: Option<u64>,
    query_stat_counters: Option<RegionQueryStatCounters>,
    /// Display plan and metrics in verbose mode.
    explain_verbose: bool,
    span: Span,
}

/// Query statistic counters owned by a region.
#[derive(Debug, Clone)]
pub struct RegionQueryStatCounters {
    /// The total query CPU time in nanoseconds.
    pub query_cpu_time: Arc<AtomicU64>,
    /// The total scanned bytes.
    pub query_scanned_bytes: Arc<AtomicU64>,
}

/// Json encoded metrics. Contains metric from a whole plan tree.
enum Metrics {
    Unavailable,
    Unresolved(Arc<dyn ExecutionPlan>),
    PartialResolved(Arc<dyn ExecutionPlan>, RecordBatchMetrics),
    Resolved(RecordBatchMetrics),
}

impl RecordBatchStreamAdapter {
    pub fn try_new(stream: DfSendableRecordBatchStream) -> Result<Self> {
        let schema =
            Arc::new(Schema::try_from(stream.schema()).context(error::SchemaConversionSnafu)?);
        Ok(Self {
            schema,
            stream,
            metrics: None,
            metrics_2: Metrics::Unavailable,
            query_load_region_id: None,
            query_stat_counters: None,
            explain_verbose: false,
            span: Span::current(),
        })
    }

    pub fn try_new_with_span(stream: DfSendableRecordBatchStream, span: Span) -> Result<Self> {
        let schema =
            Arc::new(Schema::try_from(stream.schema()).context(error::SchemaConversionSnafu)?);
        let subspan = info_span!(parent: &span, "RecordBatchStreamAdapter");
        Ok(Self {
            schema,
            stream,
            metrics: None,
            metrics_2: Metrics::Unavailable,
            query_load_region_id: None,
            query_stat_counters: None,
            explain_verbose: false,
            span: subspan,
        })
    }

    pub fn set_metrics2(&mut self, plan: Arc<dyn ExecutionPlan>) {
        self.metrics_2 = Metrics::Unresolved(plan)
    }

    fn record_query_stats_on_drop(&self) {
        let Some(counters) = &self.query_stat_counters else {
            return;
        };

        match &self.metrics_2 {
            Metrics::Unresolved(df_plan) => {
                let metrics = collect_lightweight_query_load_metrics(
                    df_plan.as_ref(),
                    self.query_load_region_id,
                );
                record_query_stats(counters, &metrics);
            }
            Metrics::PartialResolved(_, metrics) | Metrics::Resolved(metrics) => {
                record_query_stats(counters, metrics);
            }
            Metrics::Unavailable => {}
        }
    }

    pub fn set_query_load_region_id(&mut self, region_id: Option<u64>) {
        self.query_load_region_id = region_id;
    }

    pub fn set_query_stat_counters(&mut self, counters: Option<RegionQueryStatCounters>) {
        self.query_stat_counters = counters;
    }

    /// Set the verbose mode for displaying plan and metrics.
    pub fn set_explain_verbose(&mut self, verbose: bool) {
        self.explain_verbose = verbose;
    }

    fn collect_plan_metrics(&self, df_plan: &Arc<dyn ExecutionPlan>) -> RecordBatchMetrics {
        collect_full_metrics(
            df_plan.as_ref(),
            self.explain_verbose,
            self.query_load_region_id,
        )
    }

    fn collect_partial_metrics(
        df_plan: &dyn ExecutionPlan,
        explain_verbose: bool,
        query_load_region_id: Option<u64>,
    ) -> RecordBatchMetrics {
        if explain_verbose {
            // Verbose in-progress snapshots have the same complete topology as
            // the final snapshot, but use compact (Default) plan formatting.
            collect_full_metrics(df_plan, false, query_load_region_id)
        } else {
            collect_lightweight_query_load_metrics(df_plan, query_load_region_id)
        }
    }

    fn update_plan_metrics(&mut self, final_metrics: bool) {
        if final_metrics {
            let df_plan = match &self.metrics_2 {
                Metrics::Unresolved(df_plan) | Metrics::PartialResolved(df_plan, _) => {
                    df_plan.clone()
                }
                Metrics::Unavailable | Metrics::Resolved(_) => return,
            };
            let metrics = self.collect_plan_metrics(&df_plan);
            self.metrics_2 = Metrics::Resolved(metrics);
        } else {
            let explain_verbose = self.explain_verbose;
            let query_load_region_id = self.query_load_region_id;
            match &mut self.metrics_2 {
                Metrics::Unresolved(df_plan) => {
                    let df_plan = df_plan.clone();
                    let metrics = Self::collect_partial_metrics(
                        df_plan.as_ref(),
                        explain_verbose,
                        query_load_region_id,
                    );
                    self.metrics_2 = Metrics::PartialResolved(df_plan, metrics);
                }
                Metrics::PartialResolved(df_plan, metrics) => {
                    *metrics = Self::collect_partial_metrics(
                        df_plan.as_ref(),
                        explain_verbose,
                        query_load_region_id,
                    );
                }
                Metrics::Unavailable | Metrics::Resolved(_) => {}
            }
        }
    }
}

fn is_region_scan_name(name: &str) -> bool {
    name == REGION_SCAN_EXEC_NAME || name == SERIES_SCAN_EXEC_NAME
}

/// Extracts total `output_bytes` from region scan plan nodes.
pub fn region_scan_output_bytes(metrics: &RecordBatchMetrics) -> usize {
    metrics
        .plan_metrics
        .iter()
        .filter(|pm| is_region_scan_name(&pm.plan_name))
        .flat_map(|pm| &pm.metrics)
        .filter_map(|(name, value)| (name == "output_bytes").then_some(*value))
        .sum()
}

fn record_query_stats(counters: &RegionQueryStatCounters, metrics: &RecordBatchMetrics) {
    counters
        .query_cpu_time
        .fetch_add(metrics.elapsed_compute as u64, Ordering::Relaxed);
    counters
        .query_scanned_bytes
        .fetch_add(region_scan_output_bytes(metrics) as u64, Ordering::Relaxed);
}

/// Collects the complete plan metrics used by terminal metrics and verbose analyze output.
fn collect_full_metrics(
    df_plan: &dyn ExecutionPlan,
    explain_verbose: bool,
    query_load_region_id: Option<u64>,
) -> RecordBatchMetrics {
    let mut metric_collector = MetricCollector::new(explain_verbose);
    accept(df_plan, &mut metric_collector).unwrap();
    metric_collector.record_batch_metrics.query_load_region_id = query_load_region_id;
    metric_collector.record_batch_metrics
}

/// Collects the minimal metrics needed for query-load reporting before EOF.
///
/// This intentionally avoids [`MetricCollector`]'s full per-plan aggregation,
/// sorting, and plan formatting work on the normal query hot path. The result
/// is still enough for early-stop/cancellation paths to report per-region CPU
/// time, scanned bytes, and physical-region attribution.
fn collect_lightweight_query_load_metrics(
    df_plan: &dyn ExecutionPlan,
    query_load_region_id: Option<u64>,
) -> RecordBatchMetrics {
    let mut metrics = RecordBatchMetrics {
        query_load_region_id,
        ..Default::default()
    };
    collect_lightweight_query_load_metrics_inner(df_plan, 0, &mut metrics);
    metrics
}

/// Recursively walks the physical plan and reads raw metric values without
/// formatting plan nodes.
fn collect_lightweight_query_load_metrics_inner(
    df_plan: &dyn ExecutionPlan,
    level: usize,
    record_batch_metrics: &mut RecordBatchMetrics,
) {
    let is_region_scan = is_region_scan_name(df_plan.name());
    let mut region_scan_output_bytes = None;

    if let Some(metrics) = df_plan.metrics() {
        for metric in metrics.iter() {
            let value = metric.value();
            match value {
                MetricValue::ElapsedCompute(elapsed_compute) => {
                    record_batch_metrics.elapsed_compute += elapsed_compute.value();
                }
                MetricValue::CurrentMemoryUsage(memory_usage) => {
                    record_batch_metrics.memory_usage += memory_usage.value();
                }
                _ => {}
            }

            if is_region_scan && value.name() == "output_bytes" {
                *region_scan_output_bytes.get_or_insert(0) += value.as_usize();
            }
        }
    }

    if let Some(output_bytes) = region_scan_output_bytes {
        record_batch_metrics.plan_metrics.push(PlanMetrics {
            plan: df_plan.name().to_string(),
            plan_name: df_plan.name().to_string(),
            level,
            metrics: vec![("output_bytes".to_string(), output_bytes)],
            native: None,
        });
    }

    for child in df_plan.children() {
        collect_lightweight_query_load_metrics_inner(
            child.as_ref(),
            level + 1,
            record_batch_metrics,
        );
    }
}

impl RecordBatchStream for RecordBatchStreamAdapter {
    fn name(&self) -> &str {
        "RecordBatchStreamAdapter"
    }

    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    fn metrics(&self) -> Option<RecordBatchMetrics> {
        match &self.metrics_2 {
            Metrics::Unresolved(df_plan) => {
                if self.explain_verbose {
                    Some(Self::collect_partial_metrics(
                        df_plan.as_ref(),
                        true,
                        self.query_load_region_id,
                    ))
                } else {
                    None
                }
            }
            Metrics::PartialResolved(df_plan, metrics) => Some(if self.explain_verbose {
                Self::collect_partial_metrics(df_plan.as_ref(), true, self.query_load_region_id)
            } else {
                metrics.clone()
            }),
            Metrics::Resolved(metrics) => Some(metrics.clone()),
            Metrics::Unavailable => None,
        }
    }

    fn output_ordering(&self) -> Option<&[OrderOption]> {
        None
    }
}

impl Stream for RecordBatchStreamAdapter {
    type Item = Result<RecordBatch>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let timer = self
            .metrics
            .as_ref()
            .map(|m| m.elapsed_compute().clone())
            .unwrap_or_default();
        let _guard = timer.timer();
        let poll_span = info_span!(parent: &self.span, "poll_next");
        let _entered = poll_span.enter();
        match Pin::new(&mut self.stream).poll_next(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Some(df_record_batch)) => {
                let df_record_batch = df_record_batch?;
                self.update_plan_metrics(false);
                Poll::Ready(Some(Ok(RecordBatch::from_df_record_batch(
                    self.schema(),
                    df_record_batch,
                ))))
            }
            Poll::Ready(None) => {
                self.update_plan_metrics(true);
                Poll::Ready(None)
            }
        }
    }

    #[inline]
    fn size_hint(&self) -> (usize, Option<usize>) {
        self.stream.size_hint()
    }
}

impl Drop for RecordBatchStreamAdapter {
    fn drop(&mut self) {
        self.record_query_stats_on_drop();
    }
}

/// An [ExecutionPlanVisitor] to collect metrics from a [ExecutionPlan].
pub struct MetricCollector {
    current_level: usize,
    pub record_batch_metrics: RecordBatchMetrics,
    verbose: bool,
}

impl MetricCollector {
    pub fn new(verbose: bool) -> Self {
        Self {
            current_level: 0,
            record_batch_metrics: RecordBatchMetrics::default(),
            verbose,
        }
    }
}

impl ExecutionPlanVisitor for MetricCollector {
    type Error = std::convert::Infallible;

    fn pre_visit(&mut self, plan: &dyn ExecutionPlan) -> std::result::Result<bool, Self::Error> {
        // skip if no metric available
        let Some(metric) = plan.metrics() else {
            self.record_batch_metrics.plan_metrics.push(PlanMetrics {
                plan: plan.name().to_string(),
                plan_name: plan.name().to_string(),
                level: self.current_level,
                metrics: vec![],
                native: None,
            });
            self.current_level += 1;
            return Ok(true);
        };

        // scrape plan metrics
        let metric = metric
            .aggregate_by_name()
            .sorted_for_display()
            .timestamps_removed();
        let mut plan_metric = PlanMetrics {
            plan: one_line(plan, self.verbose).to_string(),
            plan_name: plan.name().to_string(),
            level: self.current_level,
            metrics: Vec::with_capacity(metric.iter().size_hint().0),
            native: None,
        };
        for m in metric.iter() {
            // An operator that runs nodes inside itself registers the tree as one of its metric
            // values. It travels here, where a plain value cannot: the tree is structure, not a
            // figure, so it is reported apart from the flat list instead of being flattened into it.
            if let MetricValue::Custom { name, value } = m.value()
                && name.as_ref() == NATIVE_TREE_METRIC
            {
                if let Some(tree) = value.as_any().downcast_ref::<NativeTreeMetric>() {
                    plan_metric.native = Some(tree.report());
                }
                continue;
            }
            // Likewise a region scan reports the boundary it read each piece to, which is a set of
            // bounds and not a figure to add up with the rest.
            if let MetricValue::Custom { name, value } = m.value()
                && name.as_ref() == PIECE_WATERMARK_METRIC
            {
                if let Some(pieces) = value.as_any().downcast_ref::<PieceWatermarkAccumulator>() {
                    self.record_batch_metrics
                        .piece_watermarks
                        .extend(pieces.report());
                }
                continue;
            }
            plan_metric
                .metrics
                .push((m.value().name().to_string(), m.value().as_usize()));

            // aggregate high-level metrics
            match m.value() {
                MetricValue::ElapsedCompute(ec) => {
                    self.record_batch_metrics.elapsed_compute += ec.value()
                }
                MetricValue::CurrentMemoryUsage(m) => {
                    self.record_batch_metrics.memory_usage += m.value()
                }
                _ => {}
            }
        }
        self.record_batch_metrics.plan_metrics.push(plan_metric);

        self.current_level += 1;
        Ok(true)
    }

    fn post_visit(&mut self, _plan: &dyn ExecutionPlan) -> std::result::Result<bool, Self::Error> {
        self.current_level -= 1;
        Ok(true)
    }
}

/// Returns a single-line summary of the root of the plan.
/// If the `verbose` flag is set, it will display detailed information about the plan.
fn one_line(plan: &dyn ExecutionPlan, verbose: bool) -> impl fmt::Display + '_ {
    struct Wrapper<'a> {
        plan: &'a dyn ExecutionPlan,
        format_type: DisplayFormatType,
    }

    impl fmt::Display for Wrapper<'_> {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            self.plan.fmt_as(self.format_type, f)?;
            writeln!(f)
        }
    }

    let format_type = if verbose {
        DisplayFormatType::Verbose
    } else {
        DisplayFormatType::Default
    };
    Wrapper { plan, format_type }
}

/// [`RecordBatchMetrics`] carrys metrics value
/// from datanode to frontend through gRPC
#[derive(serde::Serialize, serde::Deserialize, Default, Debug, Clone)]
pub struct RecordBatchMetrics {
    // High-level aggregated metrics
    /// CPU consumption in nanoseconds
    pub elapsed_compute: usize,
    /// Memory used by the plan in bytes
    pub memory_usage: usize,
    // Detailed per-plan metrics
    /// An ordered list of plan metrics, from top to bottom in post-order.
    pub plan_metrics: Vec<PlanMetrics>,
    /// Region id that should receive query-load metrics for this scan.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub query_load_region_id: Option<u64>,
    /// Fine-grained watermarks for incremental-read checkpoint advancement.
    ///
    /// Each entry states a boundary one scanned region read one piece to. A consumer
    /// advancing an incremental read compares `creator` with `scanned_region`: they are
    /// equal in a normal round, and differ after a region was split or merged, because
    /// a file keeps the numbers of the region that allocated its rows.
    ///
    /// A datanode that has not been upgraded answers with the older region-keyed
    /// `region_watermarks` field instead, which is not read here, so its metrics arrive with
    /// this list empty. That is declared behaviour, not a decoding error: a round that states
    /// nothing cannot prove what it consumed, so a consumer advancing an incremental read
    /// falls back to a full snapshot recompute for as long as the rolling-upgrade window
    /// leaves such a datanode in the cluster, and resumes incremental advancement once every
    /// datanode reports this field. The read is pinned by
    /// `test_recordbatch_metrics_ignores_region_keyed_watermarks`.
    ///
    /// That fallback rests on [`Self::scanned_regions`]: the regions such a datanode's branches
    /// covered are named by the plan, so a region that arrives here with no entry is refused
    /// instead of read as "the round covered only the regions that spoke".
    ///
    /// Omitted when empty for backward compatibility.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub piece_watermarks: Vec<PieceWatermark>,
    /// The regions the query's plan scanned, whatever each of them reported.
    ///
    /// Stated by a reader that knows its own plan: every region the plan asked a scan of, in
    /// ascending order. It is what makes a terminal report comparable with the plan that
    /// produced it, because it does not come from the reports themselves.
    ///
    /// `None` states nothing about the plan — a reader that predates this field. `Some(empty)`
    /// is a statement that the plan read no region, which no delivery can stand in for.
    ///
    /// Omitted when absent for backward compatibility; an empty list is kept because it is a
    /// statement and not an absence.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scanned_regions: Option<Vec<u64>>,
}

/// One piece a region's scan read, and the boundary it read that piece to.
///
/// `scanned_region` is the holder that ran the scan; `creator` is the region that allocated the
/// sequence numbers of the piece; `seq_h` is the boundary the round completed the piece at, in
/// the creator's own clock; `partition_expr` is the piece — the expression of the cursor shard the
/// scan was asked for, `None` for a whole domain.
///
/// The figure states what the round **read**, not what it returned: a round that reads a range and
/// finds no row in it has still read the range, and the rows written into it later are above the
/// boundary it states. A piece the round did not prove it read to a boundary has no entry: a
/// figure invented for it would be accepted as proof the round read rows it never saw.
///
/// A holder states its own whole domain when the round read that domain as a whole — which is a
/// round that dispatched no piece of the holder's own numbering — and the pieces it dispatched
/// otherwise.
#[derive(serde::Serialize, serde::Deserialize, Debug, Clone, PartialEq, Eq)]
pub struct PieceWatermark {
    pub scanned_region: u64,
    pub creator: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub partition_expr: Option<String>,
    pub seq_h: u64,
}

/// The name a scan registers its [`PieceWatermarkAccumulator`] under inside its plan metrics.
pub const PIECE_WATERMARK_METRIC: &str = "piece_watermarks";

/// States the boundaries one scanned region proved it read, per piece, and reports them when read.
///
/// A scan registers this as one of its plan metrics ([`Self::register`]) and states the boundary
/// of every piece it dispatches before it runs ([`Self::state`]). The plan's metrics are only
/// final once the scan ran to its end, which is when a consumer reads the report: a round that
/// failed or stopped early never has its report read, so what a consumer sees is a round that
/// completed every piece it stated.
#[derive(Debug)]
pub struct PieceWatermarkAccumulator {
    /// The region that ran the scan.
    scanned_region: u64,
    state: Mutex<PieceWatermarkState>,
}

#[derive(Debug, Default)]
struct PieceWatermarkState {
    /// The boundary this scan read each piece to, keyed by the region that allocated the piece's
    /// numbers and the expression of the piece. A whole domain is the `None` expression.
    pieces: BTreeMap<(u64, Option<String>), u64>,
}

impl PieceWatermarkAccumulator {
    /// Creates an accumulator for a scan of `scanned_region`.
    pub fn new(scanned_region: u64) -> Self {
        Self {
            scanned_region,
            state: Mutex::new(PieceWatermarkState::default()),
        }
    }

    /// States that this scan reads the piece `(creator, partition_expr)` to `seq_h`.
    pub fn state(&self, creator: u64, partition_expr: Option<&str>, seq_h: u64) {
        let mut state = self.lock();
        let stated = state
            .pieces
            .entry((creator, partition_expr.map(str::to_string)))
            .or_default();
        *stated = (*stated).max(seq_h);
    }

    /// Whether this scan states no boundary at all.
    pub fn is_empty(&self) -> bool {
        self.lock().pieces.is_empty()
    }

    /// Forgets every boundary stated so far, so a scan that runs its pieces again reports only
    /// what the new execution read.
    pub fn clear(&self) {
        self.lock().pieces.clear();
    }

    /// The report this scan states: one entry per piece, in creator and expression order.
    pub fn report(&self) -> Vec<PieceWatermark> {
        self.lock()
            .pieces
            .iter()
            .map(|((creator, partition_expr), seq_h)| PieceWatermark {
                scanned_region: self.scanned_region,
                creator: *creator,
                partition_expr: partition_expr.clone(),
                seq_h: *seq_h,
            })
            .collect()
    }

    /// Registers this scan's report as one of `metrics_set`'s metrics.
    pub fn register(self: &Arc<Self>, metrics_set: &ExecutionPlanMetricsSet) {
        MetricBuilder::new(metrics_set).build(MetricValue::Custom {
            name: PIECE_WATERMARK_METRIC.into(),
            value: Arc::clone(self) as Arc<dyn CustomMetricValue>,
        });
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, PieceWatermarkState> {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}

impl Display for PieceWatermarkAccumulator {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "pieces of region {}", self.scanned_region)
    }
}

impl CustomMetricValue for PieceWatermarkAccumulator {
    fn new_empty(&self) -> Arc<dyn CustomMetricValue> {
        Arc::new(Self::new(self.scanned_region))
    }

    /// Combining takes the greatest boundary of each piece: every registration of one scan shares
    /// the same accumulator, and a piece stated twice states the same boundary or a wider one.
    fn aggregate(&self, other: Arc<dyn CustomMetricValue + 'static>) {
        let Some(other) = other.as_any().downcast_ref::<Self>() else {
            return;
        };
        if std::ptr::eq(self, other) {
            return;
        }
        // Read the other side first so the two sides are never locked at once.
        let pieces = other.lock().pieces.clone();
        let mut state = self.lock();
        for (piece, seq_h) in pieces {
            let stated = state.pieces.entry(piece).or_default();
            *stated = (*stated).max(seq_h);
        }
    }

    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    fn is_eq(&self, other: &Arc<dyn CustomMetricValue>) -> bool {
        other
            .as_any()
            .downcast_ref::<Self>()
            .is_some_and(|other| other.report() == self.report())
    }
}

/// Determines if a metric name represents a time measurement that should be formatted.
pub fn is_time_metric(metric_name: &str) -> bool {
    metric_name.contains("elapsed") || metric_name.contains("time") || metric_name.contains("cost")
}

/// Determines if a metric name represents a bytes measurement that should be formatted.
pub fn is_bytes_metric(metric_name: &str) -> bool {
    metric_name.contains("bytes") || metric_name.contains("mem")
}

/// Renders `bytes` the way a plan line reports a memory figure.
pub fn format_bytes_human_readable(bytes: usize) -> String {
    format!("{}", ReadableSize(bytes as u64))
}

/// Renders one metric as `label: value`, the way every `ANALYZE` line reports it.
///
/// A time is a readable duration, a byte count a readable size, and anything else a plain integer.
/// This is the one formatter for a plan line, so a node rendered by its own operator and a node
/// rendered by the collector read alike.
pub fn format_metric(label: &str, value: usize) -> String {
    if is_time_metric(label) {
        format!("{}: {}", label, format_nanoseconds_human_readable(value))
    } else if is_bytes_metric(label) {
        format!("{}: {}", label, format_bytes_human_readable(value))
    } else {
        format!("{}: {}", label, value)
    }
}

/// Only display `plan_metrics` with indent `  ` (2 spaces).
///
/// An operator's own figures go at the end of its own line, which is the line that names it. An
/// operator whose line continues - one that renders the nodes it runs below itself - therefore
/// keeps those figures rather than receiving every figure of the subtree it drew, and the lines it
/// drew keep the figures and the indentation they were rendered with, shifted to sit under it.
impl Display for RecordBatchMetrics {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        for metric in &self.plan_metrics {
            let indent = metric.level * 2;
            let mut lines = metric.plan.trim_end().lines();
            write!(
                f,
                "{:indent$}{} metrics=[",
                " ",
                lines.next().unwrap_or_default(),
            )?;
            for (label, value) in &metric.metrics {
                write!(f, "{}, ", format_metric(label, *value))?;
            }
            writeln!(f, "]")?;
            for line in lines {
                writeln!(f, "{:indent$}{line}", " ")?;
            }
        }

        Ok(())
    }
}

#[derive(serde::Serialize, serde::Deserialize, Default, Debug, Clone)]
pub struct PlanMetrics {
    /// The plan name
    pub plan: String,
    /// The stable execution plan name.
    #[serde(default)]
    pub plan_name: String,
    /// The level of the plan, starts from 0
    pub level: usize,
    /// An ordered key-value list of metrics.
    /// Key is metric label and value is metric value.
    pub metrics: Vec<(String, usize)>,
    /// The tree of nodes an operator runs inside itself, when it runs one.
    ///
    /// Such an operator reports its own figures through `metrics` and each node it runs through
    /// this: they are not the same operator, so they are not the same entry. Absent for every other
    /// operator, and for a record written before this field existed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub native: Option<NativeTreeMetrics>,
}

/// One node of a tree an operator runs inside itself, with the figures that node recorded.
///
/// The shape is the plan line's own: the node's line without figures, the figures, and the nodes
/// that consume its output, in the order the operator feeds them.
#[derive(serde::Serialize, serde::Deserialize, Default, Debug, Clone, PartialEq, Eq)]
pub struct NativeTreeMetrics {
    /// The node's line without figures, as `<kind>: <what it computes>`.
    pub line: String,
    /// An ordered key-value list of the figures this node recorded.
    #[serde(default)]
    pub metrics: Vec<(String, usize)>,
    /// The nodes that consume this one's output.
    #[serde(default)]
    pub children: Vec<NativeTreeMetrics>,
}

/// Builds the tree a reader sees, when it asks for it.
type NativeTreeReader = Arc<dyn Fn() -> NativeTreeMetrics + Send + Sync>;

/// The tree an operator runs, registered as one of that operator's metrics.
///
/// It is a metric value so it travels with the operator's own figures through the same collection
/// and the same record: a plan's figures are only final once it ran, which is when `ANALYZE` reads
/// them, so what is registered is how to read the tree rather than a copy of it.
pub struct NativeTreeMetric {
    /// Reads the tree as it is now. `None` for a value created to accumulate a combination.
    reader: Option<NativeTreeReader>,
    /// A report this value took over while combining with another, which wins over `reader`.
    adopted: Mutex<Option<NativeTreeMetrics>>,
}

/// The name an operator registers its tree under.
///
/// It carries the same `native.` prefix as the per-node figures so a reader that lists an
/// operator's own figures leaves it out.
pub const NATIVE_TREE_METRIC: &str = "native.tree";

impl NativeTreeMetric {
    /// Registers `reader` as the way to read the tree when it is asked for.
    pub fn new(reader: impl Fn() -> NativeTreeMetrics + Send + Sync + 'static) -> Self {
        Self {
            reader: Some(Arc::new(reader)),
            adopted: Mutex::new(None),
        }
    }

    /// The tree with the figures it has now.
    pub fn report(&self) -> NativeTreeMetrics {
        if let Some(adopted) = self
            .adopted
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
        {
            return adopted;
        }
        self.reader
            .as_ref()
            .map_or_else(NativeTreeMetrics::default, |reader| reader())
    }
}

impl std::fmt::Display for NativeTreeMetric {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "a tree of {} nodes", self.report().node_count())
    }
}

impl std::fmt::Debug for NativeTreeMetric {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("NativeTreeMetric").finish_non_exhaustive()
    }
}

impl NativeTreeMetrics {
    /// How many nodes this node and everything below it cover.
    pub fn node_count(&self) -> usize {
        1 + self
            .children
            .iter()
            .map(NativeTreeMetrics::node_count)
            .sum::<usize>()
    }
}

impl CustomMetricValue for NativeTreeMetric {
    /// A value to accumulate a combination into: it holds nothing until it combines with one.
    fn new_empty(&self) -> Arc<dyn CustomMetricValue> {
        Arc::new(Self {
            reader: None,
            adopted: Mutex::new(None),
        })
    }

    /// Combining takes the report of `other`, because one operator registers one tree: what a
    /// combination of two registrations would mean is not defined, and cannot happen today.
    fn aggregate(&self, other: Arc<dyn CustomMetricValue + 'static>) {
        let Some(other) = other.as_any().downcast_ref::<Self>() else {
            return;
        };
        *self
            .adopted
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(other.report());
    }

    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    fn is_eq(&self, other: &Arc<dyn CustomMetricValue>) -> bool {
        other
            .as_any()
            .downcast_ref::<Self>()
            .is_some_and(|other| other.report() == self.report())
    }
}

enum AsyncRecordBatchStreamAdapterState {
    Uninit(FutureStream),
    Ready(SendableRecordBatchStream),
    Failed,
}

pub struct AsyncRecordBatchStreamAdapter {
    schema: SchemaRef,
    state: AsyncRecordBatchStreamAdapterState,
}

impl AsyncRecordBatchStreamAdapter {
    pub fn new(schema: SchemaRef, stream: FutureStream) -> Self {
        Self {
            schema,
            state: AsyncRecordBatchStreamAdapterState::Uninit(stream),
        }
    }
}

impl RecordBatchStream for AsyncRecordBatchStreamAdapter {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    fn output_ordering(&self) -> Option<&[OrderOption]> {
        None
    }

    fn metrics(&self) -> Option<RecordBatchMetrics> {
        None
    }
}

impl Stream for AsyncRecordBatchStreamAdapter {
    type Item = Result<RecordBatch>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        loop {
            match &mut self.state {
                AsyncRecordBatchStreamAdapterState::Uninit(stream_future) => {
                    match ready!(Pin::new(stream_future).poll(cx)) {
                        Ok(stream) => {
                            self.state = AsyncRecordBatchStreamAdapterState::Ready(stream);
                            continue;
                        }
                        Err(e) => {
                            self.state = AsyncRecordBatchStreamAdapterState::Failed;
                            return Poll::Ready(Some(Err(e)));
                        }
                    };
                }
                AsyncRecordBatchStreamAdapterState::Ready(stream) => {
                    return Poll::Ready(ready!(Pin::new(stream).poll_next(cx)));
                }
                AsyncRecordBatchStreamAdapterState::Failed => return Poll::Ready(None),
            }
        }
    }

    // This is not supported for lazy stream.
    #[inline]
    fn size_hint(&self) -> (usize, Option<usize>) {
        (0, None)
    }
}

/// Custom cast function that handles Map -> Binary (JSON) conversion
fn custom_cast(
    array: &dyn Array,
    target_type: &ArrowDataType,
    extype: Option<ColumnExtType>,
) -> std::result::Result<Arc<dyn Array>, ArrowError> {
    if let ArrowDataType::Map(_, _) = array.data_type()
        && let ArrowDataType::Binary = target_type
    {
        return convert_map_to_json_binary(array, extype);
    }

    cast(array, target_type)
}

/// Convert a Map array to a Binary array containing JSON data
fn convert_map_to_json_binary(
    array: &dyn Array,
    extype: Option<ColumnExtType>,
) -> std::result::Result<Arc<dyn Array>, ArrowError> {
    use datatypes::arrow::array::{BinaryArray, MapArray};
    use serde_json::Value;

    let map_array = array
        .as_any()
        .downcast_ref::<MapArray>()
        .ok_or_else(|| ArrowError::CastError("Failed to downcast to MapArray".to_string()))?;

    let mut json_values = Vec::with_capacity(map_array.len());

    for i in 0..map_array.len() {
        if map_array.is_null(i) {
            json_values.push(None);
        } else {
            // Extract the map entry at index i
            let map_entry = map_array.value(i);
            let key_value_array = map_entry
                .as_any()
                .downcast_ref::<datatypes::arrow::array::StructArray>()
                .ok_or_else(|| {
                    ArrowError::CastError("Failed to downcast to StructArray".to_string())
                })?;

            // Convert to JSON object
            let mut json_obj = serde_json::Map::with_capacity(key_value_array.len());

            for j in 0..key_value_array.len() {
                if key_value_array.is_null(j) {
                    continue;
                }
                let key_field = key_value_array.column(0);
                let value_field = key_value_array.column(1);

                if key_field.is_null(j) {
                    continue;
                }

                let key = key_field
                    .as_any()
                    .downcast_ref::<datatypes::arrow::array::StringArray>()
                    .ok_or_else(|| {
                        ArrowError::CastError("Failed to downcast key to StringArray".to_string())
                    })?
                    .value(j);

                let value = if value_field.is_null(j) {
                    Value::Null
                } else {
                    let value_str = value_field
                        .as_any()
                        .downcast_ref::<datatypes::arrow::array::StringArray>()
                        .ok_or_else(|| {
                            ArrowError::CastError(
                                "Failed to downcast value to StringArray".to_string(),
                            )
                        })?
                        .value(j);
                    Value::String(value_str.to_string())
                };

                json_obj.insert(key.to_string(), value);
            }

            let json_value = Value::Object(json_obj);
            let json_bytes = match extype {
                Some(ColumnExtType::Json) => {
                    let json_string = match serde_json::to_string(&json_value) {
                        Ok(s) => s,
                        Err(e) => {
                            return Err(ArrowError::CastError(format!(
                                "Failed to serialize JSON: {}",
                                e
                            )));
                        }
                    };
                    match jsonb::parse_value_standard_mode(json_string.as_bytes()) {
                        Ok(jsonb_value) => jsonb_value.to_vec(),
                        Err(e) => {
                            return Err(ArrowError::CastError(format!(
                                "Failed to serialize JSONB: {}",
                                e
                            )));
                        }
                    }
                }
                _ => match serde_json::to_vec(&json_value) {
                    Ok(b) => b,
                    Err(e) => {
                        return Err(ArrowError::CastError(format!(
                            "Failed to serialize JSON: {}",
                            e
                        )));
                    }
                },
            };
            json_values.push(Some(json_bytes));
        }
    }

    let binary_array = BinaryArray::from_iter(json_values);
    Ok(Arc::new(binary_array))
}

#[cfg(test)]
mod test {
    use std::collections::VecDeque;
    use std::time::Duration;

    use common_error::ext::{ErrorExt, PlainError};
    use common_error::mock::MockError;
    use common_error::status_code::StatusCode;
    use datafusion::execution::TaskContext;
    use datafusion::physical_expr::{EquivalenceProperties, Partitioning};
    use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
    use datafusion::physical_plan::metrics::{ExecutionPlanMetricsSet, MetricBuilder, MetricsSet};
    use datafusion::physical_plan::{DisplayAs, PlanProperties};
    use datafusion_common::tree_node::TreeNodeRecursion;
    use datatypes::arrow::array::{ArrayRef, MapArray, StringArray, StructArray};
    use datatypes::arrow::buffer::OffsetBuffer;
    use datatypes::arrow::datatypes::Field;
    use datatypes::prelude::ConcreteDataType;
    use datatypes::schema::ColumnSchema;
    use datatypes::vectors::Int32Vector;
    use futures::StreamExt;
    use serde_json::json;
    use snafu::IntoError;

    use super::*;
    use crate::error::Error;
    use crate::{RecordBatchStreamWrapper, RecordBatches};

    #[derive(Debug)]
    struct TestMetricsExec {
        properties: Arc<PlanProperties>,
        metrics: ExecutionPlanMetricsSet,
        format_plan: bool,
        plan_name: &'static str,
    }

    impl TestMetricsExec {
        fn new(schema: DfSchemaRef) -> Self {
            Self::with_output_bytes(schema, &[24])
        }

        fn new_without_plan_formatting(schema: DfSchemaRef) -> Self {
            Self::with_output_bytes_and_formatting(schema, &[24], false, REGION_SCAN_EXEC_NAME)
        }

        fn with_output_bytes(schema: DfSchemaRef, output_bytes_by_partition: &[usize]) -> Self {
            Self::with_output_bytes_and_formatting(
                schema,
                output_bytes_by_partition,
                true,
                REGION_SCAN_EXEC_NAME,
            )
        }

        fn with_output_bytes_and_formatting(
            schema: DfSchemaRef,
            output_bytes_by_partition: &[usize],
            format_plan: bool,
            plan_name: &'static str,
        ) -> Self {
            let metrics = ExecutionPlanMetricsSet::new();
            let elapsed_compute = MetricBuilder::new(&metrics).elapsed_compute(0);
            elapsed_compute.add_duration(Duration::from_nanos(42));
            for (partition, output_bytes) in output_bytes_by_partition.iter().copied().enumerate() {
                let metric = MetricBuilder::new(&metrics).output_bytes(partition);
                metric.add(output_bytes);
            }

            Self {
                properties: Arc::new(PlanProperties::new(
                    EquivalenceProperties::new(schema),
                    Partitioning::UnknownPartitioning(output_bytes_by_partition.len().max(1)),
                    EmissionType::Incremental,
                    Boundedness::Bounded,
                )),
                metrics,
                format_plan,
                plan_name,
            }
        }
    }

    impl DisplayAs for TestMetricsExec {
        fn fmt_as(&self, t: DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result {
            assert!(
                self.format_plan,
                "non-verbose lightweight partial metrics must not format the plan"
            );
            write!(f, "{}", self.plan_name)?;
            if matches!(t, DisplayFormatType::Verbose) {
                write!(f, ": files=[file-1.parquet]")?;
            }
            Ok(())
        }
    }

    impl ExecutionPlan for TestMetricsExec {
        fn name(&self) -> &str {
            self.plan_name
        }

        fn properties(&self) -> &Arc<PlanProperties> {
            &self.properties
        }

        fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
            vec![]
        }

        fn apply_expressions(
            &self,
            _f: &mut dyn FnMut(
                &Arc<dyn PhysicalExpr>,
            ) -> datafusion_common::Result<TreeNodeRecursion>,
        ) -> datafusion_common::Result<TreeNodeRecursion> {
            Ok(TreeNodeRecursion::Continue)
        }

        fn with_new_children(
            self: Arc<Self>,
            _children: Vec<Arc<dyn ExecutionPlan>>,
        ) -> datafusion_common::Result<Arc<dyn ExecutionPlan>> {
            Ok(self)
        }

        fn execute(
            &self,
            _partition: usize,
            _context: Arc<TaskContext>,
        ) -> datafusion_common::Result<DfSendableRecordBatchStream> {
            unreachable!("the test passes a separate stream to RecordBatchStreamAdapter")
        }

        fn metrics(&self) -> Option<MetricsSet> {
            Some(self.metrics.clone_inner())
        }
    }

    #[test]
    fn test_lightweight_query_load_metrics_sums_series_scan_output_bytes() {
        let schema = Arc::new(Schema::new(vec![ColumnSchema::new(
            "a",
            ConcreteDataType::int32_datatype(),
            false,
        )]));
        let plan = TestMetricsExec::with_output_bytes_and_formatting(
            schema.arrow_schema().clone(),
            &[24, 18],
            true,
            SERIES_SCAN_EXEC_NAME,
        );

        let metrics = collect_lightweight_query_load_metrics(&plan, Some(42));

        assert_eq!(region_scan_output_bytes(&metrics), 42);
        assert_eq!(metrics.plan_metrics[0].plan_name, SERIES_SCAN_EXEC_NAME);

        let full_metrics = collect_full_metrics(&plan, false, Some(42));
        assert_eq!(region_scan_output_bytes(&full_metrics), 42);
    }

    #[test]
    fn test_lightweight_query_load_metrics_sums_region_scan_output_bytes() {
        let schema = Arc::new(Schema::new(vec![ColumnSchema::new(
            "a",
            ConcreteDataType::int32_datatype(),
            false,
        )]));
        let plan = TestMetricsExec::with_output_bytes(schema.arrow_schema().clone(), &[24, 18]);

        let metrics = collect_lightweight_query_load_metrics(&plan, Some(42));

        assert_eq!(metrics.query_load_region_id, Some(42));
        assert_eq!(region_scan_output_bytes(&metrics), 42);
        assert_eq!(metrics.plan_metrics.len(), 1);
        assert_eq!(
            metrics.plan_metrics[0].metrics,
            vec![("output_bytes".to_string(), 42)]
        );
    }

    #[tokio::test]
    async fn test_record_batch_stream_adapter_collects_lightweight_partial_metrics() {
        let schema = Arc::new(Schema::new(vec![ColumnSchema::new(
            "a",
            ConcreteDataType::int32_datatype(),
            false,
        )]));
        let batch1 = RecordBatch::new(
            schema.clone(),
            vec![Arc::new(Int32Vector::from_slice([1])) as _],
        )
        .unwrap()
        .into_df_record_batch();
        let batch2 = RecordBatch::new(
            schema.clone(),
            vec![Arc::new(Int32Vector::from_slice([2])) as _],
        )
        .unwrap()
        .into_df_record_batch();
        let df_stream = Box::pin(
            datafusion::physical_plan::stream::RecordBatchStreamAdapter::new(
                schema.arrow_schema().clone(),
                futures::stream::iter(vec![Ok(batch1), Ok(batch2)]),
            ),
        );
        let plan = Arc::new(TestMetricsExec::new_without_plan_formatting(
            schema.arrow_schema().clone(),
        ));

        let mut adapter = RecordBatchStreamAdapter::try_new(df_stream).unwrap();
        adapter.set_metrics2(plan);
        adapter.set_query_load_region_id(Some(42));

        assert!(adapter.metrics().is_none());
        assert!(adapter.next().await.unwrap().is_ok());
        let metrics = adapter
            .metrics()
            .expect("non-verbose queries need partial query-load metrics before EOF");
        assert_eq!(metrics.elapsed_compute, 42);
        assert_eq!(metrics.query_load_region_id, Some(42));
        assert_eq!(region_scan_output_bytes(&metrics), 24);
        assert_eq!(metrics.plan_metrics.len(), 1);
        assert_eq!(metrics.plan_metrics[0].plan, REGION_SCAN_EXEC_NAME);
        assert_eq!(metrics.plan_metrics[0].plan_name, REGION_SCAN_EXEC_NAME);
        assert!(
            metrics.plan_metrics[0]
                .metrics
                .iter()
                .any(|(name, value)| name == "output_bytes" && *value == 24)
        );
    }

    #[tokio::test]
    async fn test_record_batch_stream_adapter_uses_compact_partial_and_verbose_final_metrics() {
        let schema = Arc::new(Schema::new(vec![ColumnSchema::new(
            "a",
            ConcreteDataType::int32_datatype(),
            false,
        )]));
        let batch = RecordBatch::new(
            schema.clone(),
            vec![Arc::new(Int32Vector::from_slice([1])) as _],
        )
        .unwrap()
        .into_df_record_batch();
        let df_stream = Box::pin(
            datafusion::physical_plan::stream::RecordBatchStreamAdapter::new(
                schema.arrow_schema().clone(),
                futures::stream::iter(vec![Ok(batch)]),
            ),
        );
        let plan = Arc::new(TestMetricsExec::new(schema.arrow_schema().clone()));
        let mut adapter = RecordBatchStreamAdapter::try_new(df_stream).unwrap();
        adapter.set_metrics2(plan);
        adapter.set_explain_verbose(true);

        adapter.next().await.unwrap().unwrap();
        let partial = adapter.metrics().unwrap();
        assert_eq!(partial.plan_metrics.len(), 1);
        assert_eq!(partial.plan_metrics[0].plan.trim_end(), "RegionScanExec");
        assert!(!partial.plan_metrics[0].plan.contains("files"));

        assert!(adapter.next().await.is_none());
        let final_metrics = adapter.metrics().unwrap();
        assert!(final_metrics.plan_metrics[0].plan.contains("files"));
    }

    #[test]
    fn test_record_batch_stream_adapter_reuses_partial_query_stats_on_drop() {
        let schema = Arc::new(Schema::new(vec![ColumnSchema::new(
            "a",
            ConcreteDataType::int32_datatype(),
            false,
        )]));
        let df_stream = Box::pin(
            datafusion::physical_plan::stream::RecordBatchStreamAdapter::new(
                schema.arrow_schema().clone(),
                futures::stream::empty::<datafusion::error::Result<DfRecordBatch>>(),
            ),
        );
        let counters = RegionQueryStatCounters {
            query_cpu_time: Arc::new(AtomicU64::new(10)),
            query_scanned_bytes: Arc::new(AtomicU64::new(20)),
        };
        let stale_metrics = RecordBatchMetrics {
            elapsed_compute: 1,
            plan_metrics: vec![PlanMetrics {
                plan: REGION_SCAN_EXEC_NAME.to_string(),
                plan_name: REGION_SCAN_EXEC_NAME.to_string(),
                level: 0,
                metrics: vec![("output_bytes".to_string(), 2)],
                native: None,
            }],
            ..Default::default()
        };
        let adapter = RecordBatchStreamAdapter {
            schema: schema.clone(),
            stream: df_stream,
            metrics: None,
            metrics_2: Metrics::PartialResolved(
                Arc::new(TestMetricsExec::new(schema.arrow_schema().clone())),
                stale_metrics,
            ),
            query_load_region_id: None,
            query_stat_counters: Some(counters.clone()),
            explain_verbose: false,
            span: Span::current(),
        };

        drop(adapter);

        assert_eq!(counters.query_cpu_time.load(Ordering::Relaxed), 11);
        assert_eq!(counters.query_scanned_bytes.load(Ordering::Relaxed), 22);
    }

    #[tokio::test]
    async fn test_async_recordbatch_stream_adaptor() {
        struct MaybeErrorRecordBatchStream {
            items: Vec<Result<RecordBatch>>,
        }

        impl RecordBatchStream for MaybeErrorRecordBatchStream {
            fn schema(&self) -> SchemaRef {
                unimplemented!()
            }

            fn output_ordering(&self) -> Option<&[OrderOption]> {
                None
            }

            fn metrics(&self) -> Option<RecordBatchMetrics> {
                None
            }
        }

        impl Stream for MaybeErrorRecordBatchStream {
            type Item = Result<RecordBatch>;

            fn poll_next(
                mut self: Pin<&mut Self>,
                _: &mut Context<'_>,
            ) -> Poll<Option<Self::Item>> {
                if let Some(batch) = self.items.pop() {
                    Poll::Ready(Some(Ok(batch?)))
                } else {
                    Poll::Ready(None)
                }
            }
        }

        fn new_future_stream(
            maybe_recordbatches: Result<Vec<Result<RecordBatch>>>,
        ) -> FutureStream {
            Box::pin(async move {
                maybe_recordbatches
                    .map(|items| Box::pin(MaybeErrorRecordBatchStream { items }) as _)
            })
        }

        let schema = Arc::new(Schema::new(vec![ColumnSchema::new(
            "a",
            ConcreteDataType::int32_datatype(),
            false,
        )]));
        let batch1 = RecordBatch::new(
            schema.clone(),
            vec![Arc::new(Int32Vector::from_slice([1])) as _],
        )
        .unwrap();
        let batch2 = RecordBatch::new(
            schema.clone(),
            vec![Arc::new(Int32Vector::from_slice([2])) as _],
        )
        .unwrap();

        let success_stream = new_future_stream(Ok(vec![Ok(batch1.clone()), Ok(batch2.clone())]));
        let adapter = AsyncRecordBatchStreamAdapter::new(schema.clone(), success_stream);
        let collected = RecordBatches::try_collect(Box::pin(adapter)).await.unwrap();
        assert_eq!(
            collected,
            RecordBatches::try_new(schema.clone(), vec![batch2.clone(), batch1.clone()]).unwrap()
        );

        let poll_err_stream = new_future_stream(Ok(vec![
            Ok(batch1.clone()),
            Err(error::ExternalSnafu
                .into_error(BoxedError::new(MockError::new(StatusCode::Unknown)))),
        ]));
        let adapter = AsyncRecordBatchStreamAdapter::new(schema.clone(), poll_err_stream);
        let err = RecordBatches::try_collect(Box::pin(adapter))
            .await
            .unwrap_err();
        assert!(
            matches!(err, Error::External { .. }),
            "unexpected err {err}"
        );

        let failed_to_init_stream =
            new_future_stream(Err(error::ExternalSnafu
                .into_error(BoxedError::new(MockError::new(StatusCode::Internal)))));
        let adapter = AsyncRecordBatchStreamAdapter::new(schema.clone(), failed_to_init_stream);
        let err = RecordBatches::try_collect(Box::pin(adapter))
            .await
            .unwrap_err();
        assert!(
            matches!(err, Error::External { .. }),
            "unexpected err {err}"
        );
    }

    /// Invariant: both stream adapters must forward the original error as a
    /// typed `BoxedError` inside `DataFusionError::External`, so downstream
    /// status code recovery (the `Error::PollStream` arm of `Error::status_code`)
    /// keeps the original status code.
    #[test]
    fn test_df_record_batch_stream_adapter_preserves_typed_errors() {
        fn chain_has_marker(err: &(dyn std::error::Error + 'static), marker: &str) -> bool {
            let mut current = Some(err);
            while let Some(error) = current {
                if error.to_string().contains(marker) {
                    return true;
                }
                current = error.source();
            }
            false
        }

        fn assert_typed_external(
            df_error: &DataFusionError,
            expected: StatusCode,
            context: &str,
            marker: &str,
        ) {
            let DataFusionError::External(payload) = df_error else {
                panic!("{context}: expected DataFusionError::External, got {df_error:?}");
            };
            let Some(boxed) = payload.downcast_ref::<BoxedError>() else {
                panic!("{context}: external payload lost its typed BoxedError: {payload:?}");
            };
            assert_eq!(
                boxed.status_code(),
                expected,
                "{context}: original status code lost"
            );
            assert!(
                chain_has_marker(boxed, marker),
                "{context}: original error lost from the source chain: {payload:?}"
            );
        }

        let schema = Arc::new(Schema::new(vec![ColumnSchema::new(
            "a",
            ConcreteDataType::int32_datatype(),
            false,
        )]));
        let batch = RecordBatch::new(
            schema.clone(),
            vec![Arc::new(Int32Vector::from_slice([1])) as _],
        )
        .unwrap();
        let expected_df_batch = batch.clone().into_df_record_batch();

        // A stream is consumed once, so every adapter under test gets its own
        // fresh equivalent stream. Sequence: Pending -> batch -> typed error -> EOF.
        let make_stream = |marker: &str, status: StatusCode| -> SendableRecordBatchStream {
            let typed_error = error::ExternalSnafu
                .into_error(BoxedError::new(PlainError::new(marker.to_string(), status)));
            let mut items: VecDeque<Poll<Option<Result<RecordBatch>>>> = VecDeque::from([
                Poll::Pending,
                Poll::Ready(Some(Ok(batch.clone()))),
                Poll::Ready(Some(Err(typed_error))),
                Poll::Ready(None),
            ]);
            Box::pin(RecordBatchStreamWrapper::new(
                schema.clone(),
                futures::stream::poll_fn(move |_| items.pop_front().unwrap_or(Poll::Ready(None))),
            ))
        };

        let waker = futures::task::noop_waker_ref();
        let mut cx = Context::from_waker(waker);

        for status in [
            StatusCode::InvalidArguments,
            StatusCode::Internal,
            StatusCode::Unknown,
            StatusCode::RequestOutdated,
        ] {
            // Unique per case, so a match proves the *original* error survived.
            let marker = format!("df-record-batch-stream-adapter-typed-error-marker-{status}");

            // Greptime -> DataFusion forward adapter.
            let mut df_adapter = DfRecordBatchStreamAdapter::new(make_stream(&marker, status));
            assert_eq!(df_adapter.schema(), schema.arrow_schema().clone());
            assert!(
                matches!(Pin::new(&mut df_adapter).poll_next(&mut cx), Poll::Pending),
                "Pending must be preserved"
            );
            let Poll::Ready(Some(Ok(df_batch))) = Pin::new(&mut df_adapter).poll_next(&mut cx)
            else {
                panic!("expected the forwarded batch");
            };
            assert_eq!(df_batch.schema(), schema.arrow_schema().clone());
            assert_eq!(df_batch, expected_df_batch);
            let Poll::Ready(Some(Err(df_error))) = Pin::new(&mut df_adapter).poll_next(&mut cx)
            else {
                panic!("expected the forwarded error");
            };
            assert_typed_external(
                &df_error,
                status,
                &format!("forward adapter, status {status}"),
                &marker,
            );
            assert!(
                matches!(
                    Pin::new(&mut df_adapter).poll_next(&mut cx),
                    Poll::Ready(None)
                ),
                "EOF must be preserved"
            );

            // DataFusion -> Greptime adapter over another fresh equivalent
            // stream: Pending, batch, schema and EOF stay unchanged, and the
            // error is reported exactly once.
            let df_stream: DfSendableRecordBatchStream = Box::pin(DfRecordBatchStreamAdapter::new(
                make_stream(&marker, status),
            ));
            let mut roundtrip = RecordBatchStreamAdapter::try_new(df_stream).unwrap();
            assert_eq!(roundtrip.schema().arrow_schema(), schema.arrow_schema());
            assert!(
                matches!(Pin::new(&mut roundtrip).poll_next(&mut cx), Poll::Pending),
                "Pending must be preserved"
            );
            let Poll::Ready(Some(Ok(roundtrip_batch))) =
                Pin::new(&mut roundtrip).poll_next(&mut cx)
            else {
                panic!("expected the roundtripped batch");
            };
            assert_eq!(roundtrip_batch.schema, roundtrip.schema());
            assert_eq!(roundtrip_batch.df_record_batch(), &expected_df_batch);
            let Poll::Ready(Some(Err(roundtrip_error))) =
                Pin::new(&mut roundtrip).poll_next(&mut cx)
            else {
                panic!("expected the roundtripped error");
            };
            let Error::PollStream {
                error: df_error, ..
            } = &roundtrip_error
            else {
                panic!("expected a poll stream error, got {roundtrip_error:?}");
            };
            assert_eq!(roundtrip_error.status_code(), status);
            let expected_output = match status {
                StatusCode::Internal => "Internal error: 1003".to_string(),
                StatusCode::Unknown => "Internal error: 1000".to_string(),
                _ => marker.clone(),
            };
            assert_eq!(roundtrip_error.output_msg(), expected_output);
            assert_typed_external(
                df_error,
                status,
                &format!("roundtrip adapter, status {status}"),
                &marker,
            );
            assert!(
                matches!(
                    Pin::new(&mut roundtrip).poll_next(&mut cx),
                    Poll::Ready(None)
                ),
                "the roundtrip stream must end after the error"
            );
        }
    }

    #[test]
    fn test_convert_map_to_json_binary() {
        let keys = StringArray::from(vec![Some("a"), Some("b"), Some("c"), Some("x")]);
        let values = StringArray::from(vec![Some("1"), None, Some("3"), Some("42")]);
        let key_field = Arc::new(Field::new("key", ArrowDataType::Utf8, false));
        let value_field = Arc::new(Field::new("value", ArrowDataType::Utf8, true));
        let struct_type = ArrowDataType::Struct(vec![key_field, value_field].into());

        let entries_field = Arc::new(Field::new("entries", struct_type, false));

        let struct_array = StructArray::from(vec![
            (
                Arc::new(Field::new("key", ArrowDataType::Utf8, false)),
                Arc::new(keys) as ArrayRef,
            ),
            (
                Arc::new(Field::new("value", ArrowDataType::Utf8, true)),
                Arc::new(values) as ArrayRef,
            ),
        ]);

        let offsets = OffsetBuffer::from_lengths([3, 0, 1]);
        let nulls = datatypes::arrow::buffer::NullBuffer::from(vec![true, false, true]);

        let map_array = MapArray::new(
            entries_field,
            offsets,
            struct_array,
            Some(nulls), // nulls
            false,
        );

        let result = convert_map_to_json_binary(&map_array, None).unwrap();
        let binary_array = result
            .as_any()
            .downcast_ref::<datatypes::arrow::array::BinaryArray>()
            .unwrap();

        let expected_jsons = [
            Some(r#"{"a":"1","b":null,"c":"3"}"#),
            None,
            Some(r#"{"x":"42"}"#),
        ];

        for (i, _) in expected_jsons.iter().enumerate() {
            if let Some(expected) = &expected_jsons[i] {
                assert!(!binary_array.is_null(i));
                let actual_bytes = binary_array.value(i);
                let actual_str = std::str::from_utf8(actual_bytes).unwrap();
                assert_eq!(actual_str, *expected);
            } else {
                assert!(binary_array.is_null(i));
            }
        }

        let result_json =
            convert_map_to_json_binary(&map_array, Some(ColumnExtType::Json)).unwrap();
        let binary_array_json = result_json
            .as_any()
            .downcast_ref::<datatypes::arrow::array::BinaryArray>()
            .unwrap();

        for (i, _) in expected_jsons.iter().enumerate() {
            if expected_jsons[i].is_some() {
                assert!(!binary_array_json.is_null(i));
                let actual_bytes = binary_array_json.value(i);
                assert_ne!(actual_bytes, expected_jsons[i].unwrap().as_bytes());
            } else {
                assert!(binary_array_json.is_null(i));
            }
        }
    }

    #[test]
    fn test_record_query_stats_updates_region_counters() {
        let counters = RegionQueryStatCounters {
            query_cpu_time: Arc::new(AtomicU64::new(10)),
            query_scanned_bytes: Arc::new(AtomicU64::new(20)),
        };
        let metrics = RecordBatchMetrics {
            elapsed_compute: 2_000_000,
            plan_metrics: vec![PlanMetrics {
                plan: "RegionScanExec: region=1".to_string(),
                plan_name: REGION_SCAN_EXEC_NAME.to_string(),
                level: 0,
                metrics: vec![("output_bytes".to_string(), 42)],
                native: None,
            }],
            ..Default::default()
        };

        record_query_stats(&counters, &metrics);

        assert_eq!(counters.query_cpu_time.load(Ordering::Relaxed), 2_000_010);
        assert_eq!(counters.query_scanned_bytes.load(Ordering::Relaxed), 62);
    }

    #[test]
    fn test_record_batch_stream_adapter_records_query_stats_on_drop() {
        let schema = Arc::new(Schema::new(vec![ColumnSchema::new(
            "a",
            ConcreteDataType::int32_datatype(),
            false,
        )]));
        let df_stream = Box::pin(
            datafusion::physical_plan::stream::RecordBatchStreamAdapter::new(
                schema.arrow_schema().clone(),
                futures::stream::empty::<datafusion::error::Result<DfRecordBatch>>(),
            ),
        );
        let counters = RegionQueryStatCounters {
            query_cpu_time: Arc::new(AtomicU64::new(10)),
            query_scanned_bytes: Arc::new(AtomicU64::new(20)),
        };
        let metrics = RecordBatchMetrics {
            elapsed_compute: 2_000_000,
            plan_metrics: vec![PlanMetrics {
                plan: "RegionScanExec: region=1".to_string(),
                plan_name: REGION_SCAN_EXEC_NAME.to_string(),
                level: 0,
                metrics: vec![("output_bytes".to_string(), 42)],
                native: None,
            }],
            ..Default::default()
        };
        let adapter = RecordBatchStreamAdapter {
            schema,
            stream: df_stream,
            metrics: None,
            metrics_2: Metrics::Resolved(metrics),
            query_load_region_id: None,
            query_stat_counters: Some(counters.clone()),
            explain_verbose: false,
            span: Span::current(),
        };

        drop(adapter);

        assert_eq!(counters.query_cpu_time.load(Ordering::Relaxed), 2_000_010);
        assert_eq!(counters.query_scanned_bytes.load(Ordering::Relaxed), 62);
    }

    #[test]
    fn test_recordbatch_metrics_deserializes_without_piece_watermarks() {
        let metrics: RecordBatchMetrics = serde_json::from_value(json!({
            "elapsed_compute": 12,
            "memory_usage": 34,
            "plan_metrics": []
        }))
        .unwrap();

        assert!(metrics.piece_watermarks.is_empty());
        assert_eq!(metrics.elapsed_compute, 12);
        assert_eq!(metrics.memory_usage, 34);
    }

    /// A record written while watermarks were still per region reads as having delivered none.
    #[test]
    fn test_recordbatch_metrics_ignores_region_keyed_watermarks() {
        let metrics: RecordBatchMetrics = serde_json::from_value(json!({
            "elapsed_compute": 1,
            "memory_usage": 2,
            "plan_metrics": [],
            "region_watermarks": [{ "region_id": 42, "watermark": 7 }]
        }))
        .unwrap();

        assert!(metrics.piece_watermarks.is_empty());
    }

    #[test]
    fn test_plan_metrics_deserializes_without_plan_name() {
        let metrics: RecordBatchMetrics = serde_json::from_value(json!({
            "elapsed_compute": 12,
            "memory_usage": 34,
            "plan_metrics": [{
                "plan": "SeqScan: region=1",
                "level": 0,
                "metrics": []
            }]
        }))
        .unwrap();

        assert_eq!(metrics.plan_metrics[0].plan_name, "");
    }

    #[test]
    fn test_recordbatch_metrics_piece_watermarks_serde_roundtrip() {
        let metrics = RecordBatchMetrics {
            piece_watermarks: vec![
                PieceWatermark {
                    scanned_region: 7,
                    creator: 7,
                    partition_expr: None,
                    seq_h: 100,
                },
                PieceWatermark {
                    scanned_region: 3,
                    creator: 1,
                    partition_expr: Some(r#"{"Expr":{"op":"GtEq"}}"#.to_string()),
                    seq_h: 9,
                },
            ],
            ..Default::default()
        };

        let value = serde_json::to_value(&metrics).unwrap();
        assert_eq!(
            value.get("piece_watermarks").unwrap(),
            &json!([
                { "scanned_region": 7, "creator": 7, "seq_h": 100 },
                { "scanned_region": 3, "creator": 1, "partition_expr": r#"{"Expr":{"op":"GtEq"}}"#, "seq_h": 9 }
            ])
        );

        let decoded: RecordBatchMetrics = serde_json::from_value(value).unwrap();
        assert_eq!(decoded.piece_watermarks, metrics.piece_watermarks);
    }

    /// What the plan read and what the scans reported are two statements: a reader that states
    /// both is read back with both, and one that states neither keeps them apart as absent rather
    /// than as an empty list.
    #[test]
    fn test_recordbatch_metrics_keeps_the_plan_regions_apart_from_an_absence() {
        let metrics = RecordBatchMetrics {
            scanned_regions: Some(vec![3, 7]),
            ..Default::default()
        };
        let value = serde_json::to_value(&metrics).unwrap();
        assert_eq!(value.get("scanned_regions").unwrap(), &json!([3, 7]));
        assert!(value.get("piece_watermarks").is_none());

        let decoded: RecordBatchMetrics = serde_json::from_value(value).unwrap();
        assert_eq!(decoded.scanned_regions, Some(vec![3, 7]));

        let silent: RecordBatchMetrics = serde_json::from_value(json!({
            "elapsed_compute": 1,
            "memory_usage": 2,
            "plan_metrics": []
        }))
        .unwrap();
        assert_eq!(silent.scanned_regions, None);

        let empty_plan: RecordBatchMetrics = serde_json::from_value(json!({
            "elapsed_compute": 1,
            "memory_usage": 2,
            "plan_metrics": [],
            "scanned_regions": []
        }))
        .unwrap();
        assert_eq!(
            empty_plan.scanned_regions,
            Some(vec![]),
            "a plan that read no region is a statement, not an absence"
        );
    }

    fn plan_metrics(level: usize, plan: &str, metrics: &[(&str, usize)]) -> PlanMetrics {
        PlanMetrics {
            plan: plan.to_string(),
            plan_name: "Test".to_string(),
            level,
            metrics: metrics
                .iter()
                .map(|(label, value)| (label.to_string(), *value))
                .collect(),
            native: None,
        }
    }

    /// A one-line operator keeps its figures on its line, rendered as before: this is the shape
    /// every operator other than one that draws a subtree has always had.
    #[test]
    fn a_single_line_plan_keeps_its_figures_on_its_line() {
        let metrics = RecordBatchMetrics {
            plan_metrics: vec![
                plan_metrics(0, "CooperativeExec", &[("elapsed_compute", 1_000_000)]),
                plan_metrics(1, "RegionScanExec", &[("output_bytes", 2048)]),
            ],
            ..Default::default()
        };

        assert_eq!(
            metrics.to_string(),
            " CooperativeExec metrics=[elapsed_compute: 1.0ms, ]\n  RegionScanExec metrics=[output_bytes: 2.0KiB, ]\n"
        );
    }

    /// An operator that draws nodes below itself keeps its own figures on its own - first - line.
    /// Its subtree keeps the figures and the indentation it was rendered with, shifted to sit under
    /// the operator it hangs from.
    #[test]
    fn a_multi_line_plan_receives_its_figures_before_the_subtree_it_drew() {
        let metrics = RecordBatchMetrics {
            plan_metrics: vec![
                plan_metrics(
                    1,
                    "FusedSeriesExec: rate(x[5m])\n  Window: rate, metrics=[output_values: 3]\n    Input: source=0",
                    &[("elapsed_compute", 2_000_000)],
                ),
                plan_metrics(2, "RegionScanExec", &[("output_bytes", 4096)]),
            ],
            ..Default::default()
        };

        assert_eq!(
            metrics.to_string(),
            concat!(
                "  FusedSeriesExec: rate(x[5m]) metrics=[elapsed_compute: 2.0ms, ]\n",
                "    Window: rate, metrics=[output_values: 3]\n",
                "      Input: source=0\n",
                "    RegionScanExec metrics=[output_bytes: 4.0KiB, ]\n",
            )
        );
    }

    /// A record written before the native tree was carried here still reads, and a record without
    /// one does not grow a field: the payload is optional on the wire in both directions.
    #[test]
    fn a_plan_record_without_a_native_tree_reads_and_writes_no_field() {
        let older: PlanMetrics = serde_json::from_str(
            r#"{"plan":"CooperativeExec","plan_name":"CooperativeExec","level":0,"metrics":[]}"#,
        )
        .expect("a record written before the field existed reads");

        assert_eq!(older.native, None);
        let written = serde_json::to_value(&older).unwrap();
        assert!(written.get("native").is_none());
    }

    /// A tree crosses the record as structure: each node's line, its own figures, and its children.
    #[test]
    fn a_native_tree_round_trips_through_the_record() {
        let tree = NativeTreeMetrics {
            line: "Map: abs".to_string(),
            metrics: vec![("output_values".to_string(), 4)],
            children: vec![NativeTreeMetrics {
                line: "Input: raw samples source=0".to_string(),
                metrics: vec![],
                children: vec![],
            }],
        };
        let record = RecordBatchMetrics {
            plan_metrics: vec![PlanMetrics {
                plan: "FusedSeriesExec: abs(rate(x[5m]))".to_string(),
                plan_name: "FusedSeriesExec".to_string(),
                level: 0,
                metrics: vec![],
                native: Some(tree.clone()),
            }],
            ..Default::default()
        };

        let written = serde_json::to_string(&record).unwrap();
        let read: RecordBatchMetrics = serde_json::from_str(&written).unwrap();

        assert_eq!(read.plan_metrics[0].native, Some(tree));
    }

    /// A scan states its report as one of its own metrics: a reader of the plan reads the boundary
    /// of every piece the scan completed, without the report entering the flat figures of the plan
    /// line.
    #[test]
    fn a_piece_watermark_metric_reports_what_each_piece_read() {
        let plan = TestMetricsExec::new(
            Schema::new(vec![ColumnSchema::new(
                "a",
                ConcreteDataType::int32_datatype(),
                false,
            )])
            .arrow_schema()
            .clone(),
        );
        let pieces = Arc::new(PieceWatermarkAccumulator::new(3));
        pieces.state(1, None, 9);
        pieces.state(1, None, 4);
        pieces.state(3, Some("piece"), 2);
        pieces.register(&plan.metrics);

        let metrics = collect_full_metrics(&plan, false, None);
        assert_eq!(
            metrics.piece_watermarks,
            vec![
                PieceWatermark {
                    scanned_region: 3,
                    creator: 1,
                    partition_expr: None,
                    seq_h: 9,
                },
                PieceWatermark {
                    scanned_region: 3,
                    creator: 3,
                    partition_expr: Some("piece".to_string()),
                    seq_h: 2,
                },
            ],
            "each piece states one boundary, in creator and expression order, and of two \
             statements of one key the greater is the one that holds"
        );
        assert!(
            metrics.plan_metrics[0]
                .metrics
                .iter()
                .all(|(name, _)| name != PIECE_WATERMARK_METRIC),
            "the report is not one of the plan line's figures"
        );

        // A scan that dispatched no piece of its own states one boundary for its whole domain.
        let whole_domain = Arc::new(PieceWatermarkAccumulator::new(3));
        whole_domain.state(3, None, 12);
        let whole_domain_plan = TestMetricsExec::new(Schema::new(vec![]).arrow_schema().clone());
        whole_domain.register(&whole_domain_plan.metrics);
        assert_eq!(
            collect_full_metrics(&whole_domain_plan, false, None).piece_watermarks,
            vec![PieceWatermark {
                scanned_region: 3,
                creator: 3,
                partition_expr: None,
                seq_h: 12,
            }]
        );
    }

    /// Every piece a scan dispatched has its own entry: a scan of two pieces of its own numbering
    /// states both, and the whole domain it is held in is not one of them, because the round did
    /// not read that domain as a whole.
    #[test]
    fn a_piece_watermark_metric_states_one_entry_per_dispatched_piece() {
        let plan = TestMetricsExec::new(
            Schema::new(vec![ColumnSchema::new(
                "a",
                ConcreteDataType::int32_datatype(),
                false,
            )])
            .arrow_schema()
            .clone(),
        );
        let pieces = Arc::new(PieceWatermarkAccumulator::new(3));
        pieces.state(3, Some("left"), 7);
        pieces.state(3, Some("right"), 20);
        pieces.register(&plan.metrics);

        assert_eq!(
            collect_full_metrics(&plan, false, None).piece_watermarks,
            vec![
                PieceWatermark {
                    scanned_region: 3,
                    creator: 3,
                    partition_expr: Some("left".to_string()),
                    seq_h: 7,
                },
                PieceWatermark {
                    scanned_region: 3,
                    creator: 3,
                    partition_expr: Some("right".to_string()),
                    seq_h: 20,
                },
            ],
            "two dispatched pieces state two entries, each at the boundary read under it"
        );
    }

    /// A scan that states no piece registers no report, so a plan line carries no empty statement.
    #[test]
    fn a_piece_watermark_metric_reports_nothing_when_the_scan_states_no_piece() {
        let plan = TestMetricsExec::new(
            Schema::new(vec![ColumnSchema::new(
                "a",
                ConcreteDataType::int32_datatype(),
                false,
            )])
            .arrow_schema()
            .clone(),
        );
        let pieces = Arc::new(PieceWatermarkAccumulator::new(3));
        assert!(pieces.is_empty());
        pieces.register(&plan.metrics);

        assert!(
            collect_full_metrics(&plan, false, None)
                .piece_watermarks
                .is_empty()
        );
    }

    #[test]
    fn test_recordbatch_metrics_skips_empty_piece_watermarks_on_serialize() {
        let value = serde_json::to_value(RecordBatchMetrics::default()).unwrap();
        assert!(value.get("piece_watermarks").is_none());
    }
}
