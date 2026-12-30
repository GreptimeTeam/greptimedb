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

use std::collections::HashMap;
use std::fmt::{self, Display};
use std::future::Future;
use std::marker::PhantomData;
use std::pin::Pin;
use std::str::FromStr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::task::{Context, Poll};

use common_base::readable_size::ReadableSize;
use common_error::ext::BoxedError;
use common_telemetry::tracing::{Span, info_span};
use common_time::util::format_nanoseconds_human_readable;
use datafusion_common::Result as DfResult;
use datafusion_common::arrow::compute::cast;
use datafusion_common::arrow::datatypes::SchemaRef as DfSchemaRef;
use datafusion_common::arrow::error::ArrowError;
use datafusion_common::stats::Precision;
use datafusion_common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion_common::{DataFusionError, Statistics, ToDFSchema};
use datafusion_expr::Expr;
use datafusion_expr::execution_props::ExecutionProps;
use datafusion_expr::physical_planning_context::PhysicalPlanningContext;
use datafusion_expr::utils::conjunction;
use datafusion_physical_expr::create_physical_expr;
use datafusion_physical_expr::scalar_subquery::ScalarSubqueryExpr;
use datafusion_physical_plan::metrics::{BaselineMetrics, CustomMetricValue, MetricValue};
use datafusion_physical_plan::{
    ChildStats, DisplayFormatType, ExecutionPlan, ExecutionPlanVisitor, PhysicalExpr,
    RecordBatchStream as DfRecordBatchStream, StatisticsArgs, accept,
};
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

const LOCKED_REGION_SCAN_PLAN: &str = "RegionScanExec <locked>";

/// Lightweight generation stamp of dynamic expressions owned by a single [`ExecutionPlan`] node.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct DynamicExprStamp {
    expr_count: u32,
    resolved_subqueries: u32,
    generation_sum: u64,
    expr_id_xor: u64,
}

impl DynamicExprStamp {
    fn record_if_dynamic(&mut self, expr: &Arc<dyn PhysicalExpr>) {
        let generation = expr.snapshot_generation();
        if generation != 0 {
            self.expr_count = self.expr_count.saturating_add(1);
            self.generation_sum = self.generation_sum.wrapping_add(generation);
            if let Some(expr_id) = expr.expression_id() {
                self.expr_id_xor ^= expr_id.rotate_left(self.expr_count % 64);
            }
            return;
        }
        if let Some(subquery) = expr.downcast_ref::<ScalarSubqueryExpr>() {
            self.expr_count = self.expr_count.saturating_add(1);
            #[allow(deprecated)]
            if subquery.results().get(subquery.index()).is_some() {
                self.resolved_subqueries = self.resolved_subqueries.saturating_add(1);
            }
        }
    }
}

fn collect_tracked_dynamic_exprs(plan: &dyn ExecutionPlan) -> Vec<Arc<dyn PhysicalExpr>> {
    let mut tracked = Vec::new();
    let _ = plan.apply_expressions(&mut |root| {
        root.apply(|expr| {
            if expr.snapshot_generation() != 0 || expr.is::<ScalarSubqueryExpr>() {
                tracked.push(Arc::clone(expr));
            }
            Ok(TreeNodeRecursion::Continue)
        })
    });
    tracked
}

fn stamp_from_tracked_exprs(tracked_exprs: &[Arc<dyn PhysicalExpr>]) -> DynamicExprStamp {
    let mut stamp = DynamicExprStamp::default();
    for expr in tracked_exprs {
        stamp.record_if_dynamic(expr);
    }
    stamp
}

fn inspect_plan_dynamic_stamp(plan: &dyn ExecutionPlan) -> DynamicExprStamp {
    let mut stamp = DynamicExprStamp::default();
    let _ = plan.apply_expressions(&mut |root| {
        root.apply(|expr| {
            stamp.record_if_dynamic(expr);
            Ok(TreeNodeRecursion::Continue)
        })
    });
    stamp
}

enum CompactPlanCache {
    /// Plan node has fixed expressions with no dynamic state; format once and reuse.
    Static(OnceLock<String>),
    /// Plan node has pre-discovered dynamic expressions; refresh only when their stamp changes.
    Dynamic {
        tracked_exprs: Box<[Arc<dyn PhysicalExpr>]>,
        cached: Mutex<Option<(DynamicExprStamp, String)>>,
    },
    /// Plan node may attach dynamic filters via interior mutability (e.g. `RegionScanExec`);
    /// inspect its live expressions for stamp changes and avoid freezing transient `<locked>` text.
    LiveExpressions {
        cached: Mutex<Option<(DynamicExprStamp, String)>>,
    },
}

impl CompactPlanCache {
    fn for_plan(plan: &dyn ExecutionPlan) -> Self {
        if plan.name() == REGION_SCAN_EXEC_NAME {
            return Self::LiveExpressions {
                cached: Mutex::new(None),
            };
        }
        let tracked_exprs = collect_tracked_dynamic_exprs(plan);
        if tracked_exprs.is_empty() {
            Self::Static(OnceLock::new())
        } else {
            Self::Dynamic {
                tracked_exprs: tracked_exprs.into_boxed_slice(),
                cached: Mutex::new(None),
            }
        }
    }

    fn format_compact(&self, plan: &dyn ExecutionPlan) -> String {
        match self {
            Self::Static(cached) => cached
                .get_or_init(|| one_line(plan, false).to_string())
                .clone(),
            Self::Dynamic {
                tracked_exprs,
                cached,
            } => {
                let stamp = stamp_from_tracked_exprs(tracked_exprs);
                if let Some((cached_stamp, cached_plan)) = cached.lock().unwrap().as_ref()
                    && *cached_stamp == stamp
                {
                    return cached_plan.clone();
                }
                let formatted = one_line(plan, false).to_string();
                *cached.lock().unwrap() = Some((stamp, formatted.clone()));
                formatted
            }
            Self::LiveExpressions { cached } => {
                let stamp = inspect_plan_dynamic_stamp(plan);
                if let Some((cached_stamp, cached_plan)) = cached.lock().unwrap().as_ref()
                    && *cached_stamp == stamp
                {
                    return cached_plan.clone();
                }
                let formatted = one_line(plan, false).to_string();
                // A filter can change during formatting. Caching the old text under
                // the new generation would hide that update from later snapshots.
                if formatted.trim_end() != LOCKED_REGION_SCAN_PLAN
                    && inspect_plan_dynamic_stamp(plan) == stamp
                {
                    *cached.lock().unwrap() = Some((stamp, formatted.clone()));
                }
                formatted
            }
        }
    }
}

/// Cached compact (`verbose = false`) node descriptors in pre-order so mid-stream
/// `EXPLAIN ANALYZE` snapshots reuse formatted descriptions for static nodes while
/// refreshing nodes whose dynamic expressions change between batches.
struct CachedCompactPlanNode {
    compact_plan: CompactPlanCache,
    plan_name: String,
    level: usize,
}

fn collect_compact_plan_nodes(root: &dyn ExecutionPlan) -> Arc<[CachedCompactPlanNode]> {
    let mut nodes = Vec::new();
    collect_compact_plan_nodes_preorder(root, 0, &mut nodes);
    Arc::from(nodes)
}

fn collect_compact_plan_nodes_preorder(
    plan: &dyn ExecutionPlan,
    level: usize,
    out: &mut Vec<CachedCompactPlanNode>,
) {
    out.push(CachedCompactPlanNode {
        compact_plan: CompactPlanCache::for_plan(plan),
        plan_name: plan.name().to_string(),
        level,
    });
    for child in plan.children() {
        collect_compact_plan_nodes_preorder(child.as_ref(), level + 1, out);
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
    /// Cached compact (`verbose = false`) plan descriptions reused across mid-stream
    /// `EXPLAIN ANALYZE` snapshots so `fmt_as` is not re-executed on every batch.
    compact_plan_nodes: OnceLock<Arc<[CachedCompactPlanNode]>>,
    query_load_region_id: Option<u64>,
    query_stat_counters: Option<RegionQueryStatCounters>,
    /// Pre-execution estimated row counts captured once for `EXPLAIN ANALYZE`.
    estimated_rows: Option<Arc<[Option<EstimatedRows>]>>,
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
            compact_plan_nodes: OnceLock::new(),
            query_load_region_id: None,
            query_stat_counters: None,
            estimated_rows: None,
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
            compact_plan_nodes: OnceLock::new(),
            query_load_region_id: None,
            query_stat_counters: None,
            estimated_rows: None,
            explain_verbose: false,
            span: subspan,
        })
    }

    pub fn set_metrics2(&mut self, plan: Arc<dyn ExecutionPlan>) {
        self.metrics_2 = Metrics::Unresolved(plan);
        self.compact_plan_nodes = OnceLock::new();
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

    /// Attaches pre-execution estimated row counts captured before `execute`.
    pub fn set_estimated_rows(&mut self, estimated_rows: Option<Arc<[Option<EstimatedRows>]>>) {
        self.estimated_rows = estimated_rows;
    }

    /// Set the verbose mode for displaying plan and metrics.
    pub fn set_explain_verbose(&mut self, verbose: bool) {
        self.explain_verbose = verbose;
    }

    fn collect_plan_metrics(
        &self,
        df_plan: &dyn ExecutionPlan,
        verbose: bool,
    ) -> RecordBatchMetrics {
        collect_full_metrics(
            df_plan,
            verbose,
            self.query_load_region_id,
            self.estimated_rows.clone(),
        )
    }

    fn collect_cached_compact_plan_metrics(
        &self,
        df_plan: &dyn ExecutionPlan,
    ) -> RecordBatchMetrics {
        let cached_nodes = self
            .compact_plan_nodes
            .get_or_init(|| collect_compact_plan_nodes(df_plan));
        let mut metric_collector = MetricCollector::with_compact_plan_cache(
            self.estimated_rows.clone(),
            Arc::clone(cached_nodes),
        );
        accept(df_plan, &mut metric_collector).unwrap();
        metric_collector.record_batch_metrics.query_load_region_id = self.query_load_region_id;
        metric_collector.record_batch_metrics
    }

    fn update_plan_metrics(&mut self, final_metrics: bool) {
        let plan = match &self.metrics_2 {
            Metrics::Unresolved(plan) | Metrics::PartialResolved(plan, _) => plan,
            Metrics::Unavailable | Metrics::Resolved(_) => return,
        };
        if final_metrics {
            self.metrics_2 =
                Metrics::Resolved(self.collect_plan_metrics(plan.as_ref(), self.explain_verbose));
            return;
        }

        // Cache only query load for drop. ANALYZE samples the live plan in metrics().
        let load = collect_lightweight_query_load_metrics(plan.as_ref(), self.query_load_region_id);
        match &mut self.metrics_2 {
            Metrics::Unresolved(plan) => {
                self.metrics_2 = Metrics::PartialResolved(plan.clone(), load);
            }
            Metrics::PartialResolved(_, metrics) => *metrics = load,
            Metrics::Unavailable | Metrics::Resolved(_) => {}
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

/// Collects the complete plan metrics used by terminal metrics and ANALYZE snapshots.
fn collect_full_metrics(
    df_plan: &dyn ExecutionPlan,
    explain_verbose: bool,
    query_load_region_id: Option<u64>,
    estimated_rows: Option<Arc<[Option<EstimatedRows>]>>,
) -> RecordBatchMetrics {
    let mut metric_collector =
        MetricCollector::with_estimated_rows(explain_verbose, estimated_rows);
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
            estimated_rows: None,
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
            // A LIMIT can stop MergeScan before EOF, making this the last Stage 1
            // snapshot. Reuse cached compact descriptions and pre-execution estimates
            // while refreshing only live runtime counters.
            Metrics::Unresolved(plan) | Metrics::PartialResolved(plan, _)
                if self.explain_verbose || self.estimated_rows.is_some() =>
            {
                Some(self.collect_cached_compact_plan_metrics(plan.as_ref()))
            }
            Metrics::PartialResolved(_, metrics) | Metrics::Resolved(metrics) => {
                Some(metrics.clone())
            }
            Metrics::Unresolved(_) | Metrics::Unavailable => None,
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

/// Marker error returned when physical plan statistics evaluation fails for a node.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PlanStatisticsEvalError;

/// Dual-state memoized physical-plan statistics evaluator.
///
/// Mirrors DataFusion [`datafusion::physical_plan::StatisticsContext`] semantics
/// (`child_stats_requests`, `ChildStats::Skip` placeholders, and mandatory-child
/// error propagation) while caching both `Ok` and `Err` outcomes so pre-order
/// projection over every node runs in `O(N)`.
#[derive(Default)]
pub struct MemoizedPlanStatistics {
    cache: HashMap<
        (usize, Option<usize>),
        std::result::Result<Arc<Statistics>, PlanStatisticsEvalError>,
    >,
}

impl MemoizedPlanStatistics {
    /// Creates an empty per-walk statistics memoizer.
    pub fn new() -> Self {
        Self::default()
    }

    /// Evaluates statistics for `(plan, partition)`, caching both `Ok` and `Err`.
    pub fn compute(
        &mut self,
        plan: &dyn ExecutionPlan,
        partition: Option<usize>,
    ) -> std::result::Result<Arc<Statistics>, PlanStatisticsEvalError> {
        let key = (
            plan as *const dyn ExecutionPlan as *const () as usize,
            partition,
        );
        if let Some(cached) = self.cache.get(&key) {
            return cached.clone();
        }

        if let Some(idx) = partition {
            let partition_count = plan.properties().partitioning.partition_count();
            if idx >= partition_count {
                self.cache.insert(key, Err(PlanStatisticsEvalError));
                return Err(PlanStatisticsEvalError);
            }
        }

        let children = plan.children();
        let requests = plan.child_stats_requests(partition);
        if requests.len() != children.len() {
            self.cache.insert(key, Err(PlanStatisticsEvalError));
            return Err(PlanStatisticsEvalError);
        }

        let mut child_stats = Vec::with_capacity(children.len());
        for (child, directive) in children.into_iter().zip(requests) {
            match directive {
                ChildStats::At(p) => match self.compute(child.as_ref(), p) {
                    Ok(stats) => child_stats.push(stats),
                    Err(PlanStatisticsEvalError) => {
                        self.cache.insert(key, Err(PlanStatisticsEvalError));
                        return Err(PlanStatisticsEvalError);
                    }
                },
                ChildStats::Skip => {
                    child_stats.push(Arc::new(Statistics::new_unknown(child.schema().as_ref())));
                }
            }
        }

        let args = StatisticsArgs::new().with_partition(partition);
        let outcome = plan
            .statistics_from_inputs(&child_stats, &args)
            .map_err(|_| PlanStatisticsEvalError);
        self.cache.insert(key, outcome.clone());
        outcome
    }
}

/// Captures pre-order estimated row counts for `root` and all descendants.
pub fn collect_plan_estimated_rows(root: &dyn ExecutionPlan) -> Vec<Option<EstimatedRows>> {
    let mut memo = MemoizedPlanStatistics::new();
    let mut out = Vec::new();
    collect_plan_estimated_rows_preorder(root, &mut memo, &mut out);
    out
}

fn collect_plan_estimated_rows_preorder(
    plan: &dyn ExecutionPlan,
    memo: &mut MemoizedPlanStatistics,
    out: &mut Vec<Option<EstimatedRows>>,
) {
    let estimated = match memo.compute(plan, None) {
        Ok(stats) => EstimatedRows::from_precision(stats.num_rows),
        Err(PlanStatisticsEvalError) => None,
    };
    out.push(estimated);
    for child in plan.children() {
        collect_plan_estimated_rows_preorder(child.as_ref(), memo, out);
    }
}

/// An [ExecutionPlanVisitor] to collect metrics from a [ExecutionPlan].
pub struct MetricCollector {
    current_level: usize,
    visit_index: usize,
    estimated_rows: Option<Arc<[Option<EstimatedRows>]>>,
    compact_plan_nodes: Option<Arc<[CachedCompactPlanNode]>>,
    pub record_batch_metrics: RecordBatchMetrics,
    verbose: bool,
}

impl MetricCollector {
    pub fn new(verbose: bool) -> Self {
        Self::with_estimated_rows(verbose, None)
    }

    /// Creates a [`MetricCollector`] with optional pre-order estimated row counts.
    pub fn with_estimated_rows(
        verbose: bool,
        estimated_rows: Option<Arc<[Option<EstimatedRows>]>>,
    ) -> Self {
        Self {
            current_level: 0,
            visit_index: 0,
            estimated_rows,
            compact_plan_nodes: None,
            record_batch_metrics: RecordBatchMetrics::default(),
            verbose,
        }
    }

    fn with_compact_plan_cache(
        estimated_rows: Option<Arc<[Option<EstimatedRows>]>>,
        compact_plan_nodes: Arc<[CachedCompactPlanNode]>,
    ) -> Self {
        Self {
            current_level: 0,
            visit_index: 0,
            estimated_rows,
            compact_plan_nodes: Some(compact_plan_nodes),
            record_batch_metrics: RecordBatchMetrics::default(),
            verbose: false,
        }
    }
}

impl ExecutionPlanVisitor for MetricCollector {
    type Error = std::convert::Infallible;

    fn pre_visit(&mut self, plan: &dyn ExecutionPlan) -> std::result::Result<bool, Self::Error> {
        let node_index = self.visit_index;
        let node_estimated_rows = self
            .estimated_rows
            .as_ref()
            .and_then(|rows| rows.get(node_index).copied().flatten());
        let cached_node = self
            .compact_plan_nodes
            .as_ref()
            .and_then(|nodes| nodes.get(node_index));
        self.visit_index += 1;

        let plan_name = cached_node
            .map(|node| node.plan_name.clone())
            .unwrap_or_else(|| plan.name().to_string());
        let level = cached_node
            .map(|node| {
                debug_assert_eq!(node.level, self.current_level);
                node.level
            })
            .unwrap_or(self.current_level);

        // skip runtime metrics if unavailable, while preserving precomputed estimates
        let Some(metric) = plan.metrics() else {
            self.record_batch_metrics.plan_metrics.push(PlanMetrics {
                plan: plan_name.clone(),
                plan_name,
                level,
                metrics: vec![],
                native: None,
                estimated_rows: node_estimated_rows,
            });
            self.current_level += 1;
            return Ok(true);
        };

        // scrape plan metrics
        let metric = metric
            .aggregate_by_name()
            .sorted_for_display()
            .timestamps_removed();
        let formatted_plan = match cached_node {
            Some(node) if !self.verbose => node.compact_plan.format_compact(plan),
            _ => one_line(plan, self.verbose).to_string(),
        };
        let mut plan_metric = PlanMetrics {
            plan: formatted_plan,
            plan_name,
            level,
            metrics: Vec::with_capacity(metric.iter().size_hint().0),
            native: None,
            estimated_rows: node_estimated_rows,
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
    /// Per-region watermark for incremental-read checkpoint advancement.
    ///
    /// The watermark is the latest sequence (`seq`) this query round safely read
    /// for each participating region. Flow uses it to decide where the next
    /// incremental round can resume.
    ///
    /// - `Some(seq)`: the query proved it safely read up to `seq`; downstream
    ///   may advance the checkpoint to this value.
    /// - `None`: the region participated but the query could not prove a safe
    ///   read upper-bound, so the checkpoint must not advance for this region.
    ///
    /// Omitted when empty for backward compatibility.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub region_watermarks: Vec<RegionWatermarkEntry>,
    /// Per-scan, per-region watermark for incremental-read checkpoint
    /// advancement.
    ///
    /// Unlike [`RecordBatchMetrics::region_watermarks`], which collapses every
    /// scan of a region into one entry, this field keeps the scan position: one
    /// query may read the same region through several scans bound to different
    /// sequence ranges, and their proofs are not interchangeable.
    ///
    /// An entry is emitted only when the source proved it finished the exact
    /// range that scan was bound to. A scan whose partitions do not all finish
    /// emits no entry at all; the reader infers "not proven" from the entry
    /// being absent, because a stream that stops early never gets its metrics
    /// delivered.
    ///
    /// Omitted when empty for backward compatibility.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub scan_region_watermarks: Vec<ScanRegionWatermarkEntry>,
    /// While a bulk scan of a physical metric table runs in table order: a table id that
    /// no later row of the stream is below.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub table_watermark: Option<u32>,
}

#[derive(serde::Serialize, serde::Deserialize, Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct RegionWatermarkEntry {
    pub region_id: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub watermark: Option<u64>,
}

/// A watermark proof of one scan position of one region.
#[derive(serde::Serialize, serde::Deserialize, Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct ScanRegionWatermarkEntry {
    /// Query-local id of the scan position this proof belongs to.
    pub scan_id: u32,
    /// Region the proof was collected from.
    pub region_id: u64,
    /// `Some(seq)` when the scan finished reading every row in its bound range
    /// for this region; never `None`, as unproven scans emit no entry.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub watermark: Option<u64>,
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

impl RecordBatchMetrics {
    /// Formats `plan_metrics` for `EXPLAIN ANALYZE` (`verbose = false`) or
    /// `EXPLAIN ANALYZE VERBOSE` (`verbose = true`).
    pub fn display_with_verbose(&self, verbose: bool) -> impl fmt::Display + '_ {
        struct VerboseDisplay<'a> {
            metrics: &'a RecordBatchMetrics,
            verbose: bool,
        }

        impl fmt::Display for VerboseDisplay<'_> {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                for metric in &self.metrics.plan_metrics {
                    let indent = metric.level * 2;
                    let mut lines = metric.plan.trim_end().lines();
                    write!(
                        f,
                        "{:indent$}{} metrics=[",
                        " ",
                        lines.next().unwrap_or_default(),
                    )?;
                    let estimated_str = match metric.estimated_rows {
                        Some(est) if self.verbose || !metric.metrics.is_empty() => {
                            Some(est.to_string())
                        }
                        None if self.verbose && !metric.metrics.is_empty() => {
                            Some("Absent".to_string())
                        }
                        _ => None,
                    };
                    let mut emitted_estimated = false;
                    for (label, value) in &metric.metrics {
                        write!(f, "{}, ", format_metric(label, *value))?;
                        if !emitted_estimated && label == "elapsed_compute" {
                            if let Some(est) = &estimated_str {
                                write!(f, "estimated_rows: {est}, ")?;
                            }
                            emitted_estimated = true;
                        }
                    }
                    if !emitted_estimated && let Some(est) = &estimated_str {
                        write!(f, "estimated_rows: {est}, ")?;
                    }
                    writeln!(f, "]")?;
                    for line in lines {
                        writeln!(f, "{:indent$}{line}", " ")?;
                    }
                }

                Ok(())
            }
        }

        VerboseDisplay {
            metrics: self,
            verbose,
        }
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
        write!(f, "{}", self.display_with_verbose(false))
    }
}

/// Planner row-count estimate attached to one physical operator in [`PlanMetrics`].
#[derive(serde::Serialize, serde::Deserialize, Debug, Clone, Copy, PartialEq, Eq)]
#[serde(tag = "precision", content = "rows", rename_all = "lowercase")]
pub enum EstimatedRows {
    Exact(usize),
    Inexact(usize),
}

impl EstimatedRows {
    /// Converts a DataFusion row-count [`Precision`] into an optional [`EstimatedRows`].
    pub fn from_precision(precision: Precision<usize>) -> Option<Self> {
        match precision {
            Precision::Exact(rows) => Some(Self::Exact(rows)),
            Precision::Inexact(rows) => Some(Self::Inexact(rows)),
            Precision::Absent => None,
        }
    }
}

impl Display for EstimatedRows {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Exact(rows) => write!(f, "Exact({rows})"),
            Self::Inexact(rows) => write!(f, "Inexact({rows})"),
        }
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
    /// Pre-execution estimated output row count captured for `EXPLAIN ANALYZE`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub estimated_rows: Option<EstimatedRows>,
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

        let full_metrics = collect_full_metrics(&plan, false, Some(42), None);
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
        let estimate = Some(EstimatedRows::Inexact(42));
        adapter.set_estimated_rows(Some(Arc::from([estimate])));

        assert_eq!(
            adapter.metrics().unwrap().plan_metrics[0].estimated_rows,
            estimate
        );
        adapter.next().await.unwrap().unwrap();
        let partial = adapter.metrics().unwrap();
        assert_eq!(partial.plan_metrics.len(), 1);
        assert_eq!(partial.plan_metrics[0].estimated_rows, estimate);
        assert_eq!(partial.plan_metrics[0].plan.trim_end(), "RegionScanExec");
        assert!(!partial.plan_metrics[0].plan.contains("files"));

        assert!(adapter.next().await.is_none());
        let final_metrics = adapter.metrics().unwrap();
        assert_eq!(final_metrics.plan_metrics[0].estimated_rows, estimate);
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
                estimated_rows: None,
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
            compact_plan_nodes: OnceLock::new(),
            query_load_region_id: None,
            query_stat_counters: Some(counters.clone()),
            estimated_rows: None,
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
                estimated_rows: None,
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
                estimated_rows: None,
            }],
            ..Default::default()
        };
        let adapter = RecordBatchStreamAdapter {
            schema,
            stream: df_stream,
            metrics: None,
            metrics_2: Metrics::Resolved(metrics),
            compact_plan_nodes: OnceLock::new(),
            query_load_region_id: None,
            query_stat_counters: Some(counters.clone()),
            estimated_rows: None,
            explain_verbose: false,
            span: Span::current(),
        };

        drop(adapter);

        assert_eq!(counters.query_cpu_time.load(Ordering::Relaxed), 2_000_010);
        assert_eq!(counters.query_scanned_bytes.load(Ordering::Relaxed), 62);
    }

    #[test]
    fn test_recordbatch_metrics_deserializes_without_region_watermarks() {
        let metrics: RecordBatchMetrics = serde_json::from_value(json!({
            "elapsed_compute": 12,
            "memory_usage": 34,
            "plan_metrics": []
        }))
        .unwrap();

        assert!(metrics.region_watermarks.is_empty());
        assert_eq!(metrics.elapsed_compute, 12);
        assert_eq!(metrics.memory_usage, 34);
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
    fn test_recordbatch_metrics_region_watermarks_serde_roundtrip() {
        let metrics = RecordBatchMetrics {
            region_watermarks: vec![
                RegionWatermarkEntry {
                    region_id: 1,
                    watermark: Some(100),
                },
                RegionWatermarkEntry {
                    region_id: 2,
                    watermark: None,
                },
            ],
            ..Default::default()
        };

        let value = serde_json::to_value(&metrics).unwrap();
        assert_eq!(
            value.get("region_watermarks").unwrap(),
            &json!([
                { "region_id": 1, "watermark": 100 },
                { "region_id": 2 }
            ])
        );

        let decoded: RecordBatchMetrics = serde_json::from_value(value).unwrap();
        assert_eq!(decoded.region_watermarks, metrics.region_watermarks);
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
            estimated_rows: None,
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
                estimated_rows: None,
            }],
            ..Default::default()
        };

        let written = serde_json::to_string(&record).unwrap();
        let read: RecordBatchMetrics = serde_json::from_str(&written).unwrap();

        assert_eq!(read.plan_metrics[0].native, Some(tree));
    }

    #[test]
    fn test_table_watermark_wire() {
        // A generated encoding in the layout before the field (see the fixture's README), not a
        // capture from a release.
        let legacy: &[u8] = include_bytes!(
            "../../../../tests/compatibility/wire/table_watermark/legacy_record_batch_metrics.json"
        );
        let mut metrics: RecordBatchMetrics = serde_json::from_slice(legacy).unwrap();
        assert_eq!(metrics.table_watermark, None);
        assert_eq!(serde_json::to_vec(&metrics).unwrap(), legacy);

        metrics.table_watermark = Some(1025);
        let mut encoded = serde_json::to_value(&metrics).unwrap();
        let watermark = encoded.as_object_mut().unwrap().remove("table_watermark");
        assert_eq!(watermark, Some(json!(1025)));
        assert_eq!(
            encoded,
            serde_json::from_slice::<serde_json::Value>(legacy).unwrap()
        );
    }

    #[test]
    fn test_recordbatch_metrics_skips_empty_region_watermarks_on_serialize() {
        let value = serde_json::to_value(RecordBatchMetrics::default()).unwrap();
        assert!(value.get("region_watermarks").is_none());
    }

    #[test]
    fn test_record_batch_metrics_estimated_rows_wire_compatibility() {
        #[derive(serde::Deserialize)]
        struct LegacyRecordBatchMetrics {
            elapsed_compute: usize,
            memory_usage: usize,
            plan_metrics: Vec<LegacyPlanMetrics>,
            #[serde(default)]
            query_load_region_id: Option<u64>,
        }

        #[derive(serde::Deserialize)]
        struct LegacyPlanMetrics {
            plan: String,
            #[serde(default)]
            plan_name: String,
            level: usize,
            metrics: Vec<(String, usize)>,
        }

        let legacy_bytes = include_bytes!(
            "../../../../tests/compatibility/wire/record_batch_metrics_estimated_rows/legacy_record_batch_metrics.json"
        );
        let decoded_legacy: RecordBatchMetrics = serde_json::from_slice(legacy_bytes).unwrap();
        assert_eq!(decoded_legacy.plan_metrics.len(), 2);
        assert_eq!(decoded_legacy.plan_metrics[0].estimated_rows, None);
        assert_eq!(decoded_legacy.plan_metrics[1].estimated_rows, None);
        let reencoded_legacy = serde_json::to_vec(&decoded_legacy).unwrap();
        assert_eq!(reencoded_legacy.as_slice(), legacy_bytes.as_slice());

        let new_bytes = include_bytes!(
            "../../../../tests/compatibility/wire/record_batch_metrics_estimated_rows/estimated_rows_record_batch_metrics.json"
        );
        let decoded_new: RecordBatchMetrics = serde_json::from_slice(new_bytes).unwrap();
        assert_eq!(
            decoded_new.plan_metrics[0].estimated_rows,
            Some(EstimatedRows::Inexact(10))
        );
        assert_eq!(
            decoded_new.plan_metrics[1].estimated_rows,
            Some(EstimatedRows::Exact(3))
        );
        let reencoded_new = serde_json::to_vec(&decoded_new).unwrap();
        assert_eq!(reencoded_new.as_slice(), new_bytes.as_slice());

        // Forward compatibility: an older Frontend without `estimated_rows` decodes new Datanode payloads.
        let legacy_view: LegacyRecordBatchMetrics = serde_json::from_slice(new_bytes).unwrap();
        assert_eq!(legacy_view.elapsed_compute, 1500);
        assert_eq!(legacy_view.memory_usage, 4096);
        assert_eq!(legacy_view.query_load_region_id, Some(4398046511105));
        assert_eq!(legacy_view.plan_metrics.len(), 2);
        assert_eq!(legacy_view.plan_metrics[0].plan_name, "ProjectionExec");
        assert_eq!(legacy_view.plan_metrics[0].level, 0);
        assert_eq!(legacy_view.plan_metrics[1].plan_name, "RegionScanExec");
        assert_eq!(legacy_view.plan_metrics[1].metrics.len(), 3);
        assert!(!legacy_view.plan_metrics[1].plan.is_empty());
    }

    #[test]
    fn test_memoized_plan_statistics_matches_native_context_and_avoids_quadratic_recompute() {
        use std::sync::atomic::AtomicUsize;

        use datafusion::physical_expr::EquivalenceProperties;
        use datafusion::physical_plan::coop::CooperativeExec;
        use datafusion::physical_plan::limit::GlobalLimitExec;
        use datafusion::physical_plan::{
            ChildrenPropertiesMode, DisplayAs, Partitioning, PlanProperties,
            ReplaceChildrenOptions, StatisticsContext,
        };
        use datafusion_common::tree_node::TreeNodeRecursion;

        #[derive(Debug)]
        struct CountingStatsLeaf {
            schema: DfSchemaRef,
            properties: Arc<PlanProperties>,
            calls: Arc<AtomicUsize>,
            outcome: std::result::Result<Precision<usize>, ()>,
        }

        impl CountingStatsLeaf {
            fn new(
                schema: DfSchemaRef,
                calls: Arc<AtomicUsize>,
                outcome: std::result::Result<Precision<usize>, ()>,
            ) -> Arc<Self> {
                let properties = Arc::new(PlanProperties::new(
                    EquivalenceProperties::new(schema.clone()),
                    Partitioning::UnknownPartitioning(1),
                    datafusion::physical_plan::execution_plan::EmissionType::Incremental,
                    datafusion::physical_plan::execution_plan::Boundedness::Bounded,
                ));
                Arc::new(Self {
                    schema,
                    properties,
                    calls,
                    outcome,
                })
            }
        }

        impl DisplayAs for CountingStatsLeaf {
            fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                write!(f, "CountingStatsLeaf")
            }
        }

        impl ExecutionPlan for CountingStatsLeaf {
            fn name(&self) -> &str {
                "CountingStatsLeaf"
            }

            fn properties(&self) -> &Arc<PlanProperties> {
                &self.properties
            }

            fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
                vec![]
            }

            fn apply_expressions(
                &self,
                _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> DfResult<TreeNodeRecursion>,
            ) -> DfResult<TreeNodeRecursion> {
                Ok(TreeNodeRecursion::Continue)
            }

            fn replace_children(
                self: Arc<Self>,
                _children: Vec<Arc<dyn ExecutionPlan>>,
                _options: ReplaceChildrenOptions,
            ) -> DfResult<Arc<dyn ExecutionPlan>> {
                Ok(self)
            }

            fn with_new_children(
                self: Arc<Self>,
                _children: Vec<Arc<dyn ExecutionPlan>>,
            ) -> DfResult<Arc<dyn ExecutionPlan>> {
                Ok(self)
            }

            fn execute(
                &self,
                _partition: usize,
                _context: Arc<datafusion::execution::TaskContext>,
            ) -> DfResult<DfSendableRecordBatchStream> {
                unimplemented!()
            }

            fn statistics_from_inputs(
                &self,
                _inputs: &[Arc<Statistics>],
                _args: &StatisticsArgs,
            ) -> DfResult<Arc<Statistics>> {
                self.calls.fetch_add(1, Ordering::Relaxed);
                match self.outcome {
                    Ok(num_rows) => Ok(Arc::new(Statistics {
                        num_rows,
                        total_byte_size: Precision::Absent,
                        column_statistics: Statistics::unknown_column(&self.schema),
                    })),
                    Err(()) => Err(DataFusionError::Internal("stats error".to_string())),
                }
            }
        }

        #[derive(Debug)]
        struct SkipSecondChildExec {
            first: Arc<dyn ExecutionPlan>,
            skipped: Arc<dyn ExecutionPlan>,
            properties: Arc<PlanProperties>,
        }

        impl DisplayAs for SkipSecondChildExec {
            fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                write!(f, "SkipSecondChildExec")
            }
        }

        impl ExecutionPlan for SkipSecondChildExec {
            fn name(&self) -> &str {
                "SkipSecondChildExec"
            }

            fn properties(&self) -> &Arc<PlanProperties> {
                &self.properties
            }

            fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
                vec![&self.first, &self.skipped]
            }

            fn apply_expressions(
                &self,
                _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> DfResult<TreeNodeRecursion>,
            ) -> DfResult<TreeNodeRecursion> {
                Ok(TreeNodeRecursion::Continue)
            }

            fn replace_children(
                self: Arc<Self>,
                mut children: Vec<Arc<dyn ExecutionPlan>>,
                _options: ReplaceChildrenOptions,
            ) -> DfResult<Arc<dyn ExecutionPlan>> {
                let skipped = children.pop().unwrap();
                let first = children.pop().unwrap();
                Ok(Arc::new(Self {
                    properties: first.properties().clone(),
                    first,
                    skipped,
                }))
            }

            fn with_new_children(
                self: Arc<Self>,
                children: Vec<Arc<dyn ExecutionPlan>>,
            ) -> DfResult<Arc<dyn ExecutionPlan>> {
                self.replace_children(
                    children,
                    ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
                )
            }

            fn execute(
                &self,
                _partition: usize,
                _context: Arc<datafusion::execution::TaskContext>,
            ) -> DfResult<DfSendableRecordBatchStream> {
                unimplemented!()
            }

            fn child_stats_requests(&self, partition: Option<usize>) -> Vec<ChildStats> {
                vec![ChildStats::At(partition), ChildStats::Skip]
            }

            fn statistics_from_inputs(
                &self,
                inputs: &[Arc<Statistics>],
                _args: &StatisticsArgs,
            ) -> DfResult<Arc<Statistics>> {
                assert_eq!(inputs[1].num_rows, Precision::Absent);
                Ok(Arc::clone(&inputs[0]))
            }
        }

        let schema = Arc::new(datatypes::arrow::datatypes::Schema::new(vec![Field::new(
            "a",
            ArrowDataType::Int32,
            false,
        )]));

        // 1. GlobalLimitExec(10) over an Err leaf MUST propagate Err -> Absent (never fake Inexact(10)),
        //    and a deep chain over that Err leaf must invoke the leaf's statistics_from_inputs ONLY ONCE.
        let err_calls = Arc::new(AtomicUsize::new(0));
        let err_leaf: Arc<dyn ExecutionPlan> =
            CountingStatsLeaf::new(schema.clone(), err_calls.clone(), Err(()));
        let mut chain: Arc<dyn ExecutionPlan> =
            Arc::new(GlobalLimitExec::new(err_leaf, 0, Some(10)));
        for _ in 0..16 {
            chain = Arc::new(CooperativeExec::new(chain));
        }

        let native_ctx = StatisticsContext::new();
        assert!(
            native_ctx
                .compute(chain.as_ref(), &StatisticsArgs::new())
                .is_err()
        );
        err_calls.store(0, Ordering::Relaxed);

        let preorder = collect_plan_estimated_rows(chain.as_ref());
        assert_eq!(preorder.len(), 18);
        assert!(
            preorder.iter().all(Option::is_none),
            "Err under GlobalLimitExec(10) must never fabricate Inexact(10): {preorder:?}"
        );
        assert_eq!(
            err_calls.load(Ordering::Relaxed),
            1,
            "Dual-state cache must evaluate failing leaf only once across the entire chain"
        );

        // 2. ChildStats::Skip must evaluate the skipped child 0 times at the root.
        let first_calls = Arc::new(AtomicUsize::new(0));
        let skipped_calls = Arc::new(AtomicUsize::new(0));
        let first_leaf: Arc<dyn ExecutionPlan> =
            CountingStatsLeaf::new(schema.clone(), first_calls.clone(), Ok(Precision::Exact(7)));
        let skipped_leaf: Arc<dyn ExecutionPlan> =
            CountingStatsLeaf::new(schema, skipped_calls.clone(), Err(()));
        let skip_parent = SkipSecondChildExec {
            properties: first_leaf.properties().clone(),
            first: first_leaf,
            skipped: skipped_leaf,
        };
        let mut memo = MemoizedPlanStatistics::new();
        let root_stats = memo
            .compute(&skip_parent, None)
            .expect("skipped Err child must not fail parent");
        assert_eq!(root_stats.num_rows, Precision::Exact(7));
        assert_eq!(first_calls.load(Ordering::Relaxed), 1);
        assert_eq!(skipped_calls.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn test_record_batch_metrics_display_estimated_rows_modes() {
        let mut exact_scan = plan_metrics(
            1,
            "RegionScanExec",
            &[
                ("output_rows", 3),
                ("elapsed_compute", 1_000_000),
                ("output_bytes", 1024),
            ],
        );
        exact_scan.estimated_rows = Some(EstimatedRows::Exact(3));

        let absent_filter = plan_metrics(
            0,
            "FilterExec: a > 1",
            &[("output_rows", 2), ("elapsed_compute", 500_000)],
        );
        let metricless_coop = plan_metrics(0, "CooperativeExec", &[]);
        let mut metricless_empty = plan_metrics(0, "EmptyExec", &[]);
        metricless_empty.estimated_rows = Some(EstimatedRows::Exact(0));

        let metrics = RecordBatchMetrics {
            plan_metrics: vec![metricless_coop, metricless_empty, absent_filter, exact_scan],
            ..Default::default()
        };

        // Non-verbose EXPLAIN ANALYZE: metricless operators stay metrics=[], Absent omitted, Exact rendered after elapsed_compute.
        assert_eq!(
            metrics.display_with_verbose(false).to_string(),
            concat!(
                " CooperativeExec metrics=[]\n",
                " EmptyExec metrics=[]\n",
                " FilterExec: a > 1 metrics=[output_rows: 2, elapsed_compute: 500us, ]\n",
                "  RegionScanExec metrics=[output_rows: 3, elapsed_compute: 1.0ms, estimated_rows: Exact(3), output_bytes: 1.0KiB, ]\n",
            )
        );

        // Verbose EXPLAIN ANALYZE VERBOSE: CooperativeExec without estimate stays metrics=[],
        // metricless EmptyExec renders its known Exact(0), operators with metrics output Exact/Inexact/Absent.
        assert_eq!(
            metrics.display_with_verbose(true).to_string(),
            concat!(
                " CooperativeExec metrics=[]\n",
                " EmptyExec metrics=[estimated_rows: Exact(0), ]\n",
                " FilterExec: a > 1 metrics=[output_rows: 2, elapsed_compute: 500us, estimated_rows: Absent, ]\n",
                "  RegionScanExec metrics=[output_rows: 3, elapsed_compute: 1.0ms, estimated_rows: Exact(3), output_bytes: 1.0KiB, ]\n",
            )
        );
    }

    #[test]
    fn test_metric_collector_preserves_estimated_rows_without_runtime_metrics() {
        use datafusion::physical_plan::empty::EmptyExec;

        let schema = Arc::new(datatypes::arrow::datatypes::Schema::new(vec![Field::new(
            "a",
            ArrowDataType::Int32,
            false,
        )]));
        let empty = EmptyExec::new(schema);
        assert!(empty.metrics().is_none());

        let estimated = Arc::from(collect_plan_estimated_rows(&empty));
        let mut collector = MetricCollector::with_estimated_rows(true, Some(estimated));
        accept(&empty, &mut collector).unwrap();

        let collected = collector.record_batch_metrics;
        assert_eq!(collected.plan_metrics.len(), 1);
        assert!(collected.plan_metrics[0].metrics.is_empty());
        assert_eq!(
            collected.plan_metrics[0].estimated_rows,
            Some(EstimatedRows::Exact(0))
        );
    }

    #[tokio::test]
    async fn test_mid_stream_analyze_metrics_cache_compact_plan_formatting() {
        use std::sync::atomic::AtomicUsize;

        #[derive(Debug)]
        struct CountingFmtExec {
            properties: Arc<PlanProperties>,
            metrics: ExecutionPlanMetricsSet,
            output_rows: datafusion::physical_plan::metrics::Count,
            default_fmt_calls: Arc<AtomicUsize>,
            verbose_fmt_calls: Arc<AtomicUsize>,
        }

        impl CountingFmtExec {
            fn new(schema: DfSchemaRef) -> Self {
                let metrics = ExecutionPlanMetricsSet::new();
                let output_rows = MetricBuilder::new(&metrics).output_rows(0);
                Self {
                    properties: Arc::new(PlanProperties::new(
                        EquivalenceProperties::new(schema),
                        Partitioning::UnknownPartitioning(1),
                        EmissionType::Incremental,
                        Boundedness::Bounded,
                    )),
                    metrics,
                    output_rows,
                    default_fmt_calls: Arc::new(AtomicUsize::new(0)),
                    verbose_fmt_calls: Arc::new(AtomicUsize::new(0)),
                }
            }
        }

        impl DisplayAs for CountingFmtExec {
            fn fmt_as(
                &self,
                t: DisplayFormatType,
                f: &mut std::fmt::Formatter,
            ) -> std::fmt::Result {
                match t {
                    DisplayFormatType::Verbose => {
                        self.verbose_fmt_calls.fetch_add(1, Ordering::Relaxed);
                        write!(f, "RegionScanExec: files=[file-1.parquet]")
                    }
                    DisplayFormatType::Default | DisplayFormatType::TreeRender => {
                        self.default_fmt_calls.fetch_add(1, Ordering::Relaxed);
                        write!(f, "RegionScanExec")
                    }
                }
            }
        }

        impl ExecutionPlan for CountingFmtExec {
            fn name(&self) -> &str {
                REGION_SCAN_EXEC_NAME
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
                unreachable!("the test supplies a stream directly to RecordBatchStreamAdapter")
            }

            fn metrics(&self) -> Option<MetricsSet> {
                Some(self.metrics.clone_inner())
            }
        }

        let schema = Arc::new(Schema::new(vec![ColumnSchema::new(
            "a",
            ConcreteDataType::int32_datatype(),
            false,
        )]));

        let make_batches = |count: usize| -> Vec<DfResult<DfRecordBatch>> {
            (0..count)
                .map(|i| {
                    Ok(RecordBatch::new(
                        schema.clone(),
                        vec![Arc::new(Int32Vector::from_slice([i as i32])) as _],
                    )
                    .unwrap()
                    .into_df_record_batch())
                })
                .collect()
        };

        // 1. Non-verbose EXPLAIN ANALYZE with precomputed estimated_rows across 5 batches:
        //    fmt_as(Default) must run only once across all mid-stream metrics() calls while
        //    live output_rows counters still update per batch.
        let plan = Arc::new(CountingFmtExec::new(schema.arrow_schema().clone()));
        let df_stream = Box::pin(
            datafusion::physical_plan::stream::RecordBatchStreamAdapter::new(
                schema.arrow_schema().clone(),
                futures::stream::iter(make_batches(5)),
            ),
        );
        let mut adapter = RecordBatchStreamAdapter::try_new(df_stream).unwrap();
        adapter.set_metrics2(plan.clone());
        let estimate = Some(EstimatedRows::Inexact(5));
        adapter.set_estimated_rows(Some(Arc::from([estimate])));

        // Pre-batch snapshot initializes the compact cache once.
        let pre_batch = adapter.metrics().unwrap();
        assert_eq!(pre_batch.plan_metrics[0].plan.trim_end(), "RegionScanExec");
        assert_eq!(pre_batch.plan_metrics[0].estimated_rows, estimate);
        assert_eq!(plan.default_fmt_calls.load(Ordering::Relaxed), 1);
        assert_eq!(plan.verbose_fmt_calls.load(Ordering::Relaxed), 0);

        for expected_rows in 1..=5 {
            adapter.next().await.unwrap().unwrap();
            plan.output_rows.add(1);
            let snapshot = adapter.metrics().unwrap();
            assert_eq!(snapshot.plan_metrics[0].plan.trim_end(), "RegionScanExec");
            assert_eq!(snapshot.plan_metrics[0].estimated_rows, estimate);
            assert!(
                snapshot.plan_metrics[0]
                    .metrics
                    .iter()
                    .any(|(name, value)| name == "output_rows" && *value == expected_rows),
                "live output_rows must refresh on batch {expected_rows}: {:?}",
                snapshot.plan_metrics[0].metrics
            );
            assert_eq!(
                plan.default_fmt_calls.load(Ordering::Relaxed),
                1,
                "mid-stream metrics() must not re-run fmt_as on batch {expected_rows}"
            );
        }

        // Terminal EOF resolves final metrics once.
        assert!(adapter.next().await.is_none());
        let terminal = adapter.metrics().unwrap();
        assert_eq!(terminal.plan_metrics[0].estimated_rows, estimate);
        assert_eq!(plan.default_fmt_calls.load(Ordering::Relaxed), 2);
        assert_eq!(plan.verbose_fmt_calls.load(Ordering::Relaxed), 0);

        // 2. Verbose EXPLAIN ANALYZE across 3 batches:
        //    mid-stream snapshots cache compact Default formatting (1 call total),
        //    and terminal EOF formats Verbose once.
        let verbose_plan = Arc::new(CountingFmtExec::new(schema.arrow_schema().clone()));
        let df_stream = Box::pin(
            datafusion::physical_plan::stream::RecordBatchStreamAdapter::new(
                schema.arrow_schema().clone(),
                futures::stream::iter(make_batches(3)),
            ),
        );
        let mut verbose_adapter = RecordBatchStreamAdapter::try_new(df_stream).unwrap();
        verbose_adapter.set_metrics2(verbose_plan.clone());
        verbose_adapter.set_explain_verbose(true);
        verbose_adapter.set_estimated_rows(Some(Arc::from([estimate])));

        let _ = verbose_adapter.metrics().unwrap();
        for _ in 0..3 {
            verbose_adapter.next().await.unwrap().unwrap();
            verbose_plan.output_rows.add(1);
            let mid = verbose_adapter.metrics().unwrap();
            assert!(!mid.plan_metrics[0].plan.contains("files"));
            assert_eq!(verbose_plan.default_fmt_calls.load(Ordering::Relaxed), 1);
            assert_eq!(verbose_plan.verbose_fmt_calls.load(Ordering::Relaxed), 0);
        }

        assert!(verbose_adapter.next().await.is_none());
        let final_verbose = verbose_adapter.metrics().unwrap();
        assert!(final_verbose.plan_metrics[0].plan.contains("files"));
        assert_eq!(verbose_plan.default_fmt_calls.load(Ordering::Relaxed), 1);
        assert_eq!(verbose_plan.verbose_fmt_calls.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn test_mid_stream_analyze_metrics_refresh_dynamic_filters_before_eof() {
        use std::sync::atomic::AtomicUsize;

        use datafusion::logical_expr::Operator;
        use datafusion::physical_expr::expressions::{
            BinaryExpr, Column, DynamicFilterPhysicalExpr, lit,
        };
        use datafusion::physical_plan::apply_expression_roots;

        #[derive(Debug)]
        struct CountingStaticParentExec {
            plan_name: &'static str,
            input: Arc<dyn ExecutionPlan>,
            properties: Arc<PlanProperties>,
            metrics: ExecutionPlanMetricsSet,
            output_rows: datafusion::physical_plan::metrics::Count,
            default_fmt_calls: Arc<AtomicUsize>,
        }

        impl CountingStaticParentExec {
            fn new(plan_name: &'static str, input: Arc<dyn ExecutionPlan>) -> Self {
                let metrics = ExecutionPlanMetricsSet::new();
                let output_rows = MetricBuilder::new(&metrics).output_rows(0);
                let properties = Arc::clone(input.properties());
                Self {
                    plan_name,
                    input,
                    properties,
                    metrics,
                    output_rows,
                    default_fmt_calls: Arc::new(AtomicUsize::new(0)),
                }
            }
        }

        impl DisplayAs for CountingStaticParentExec {
            fn fmt_as(
                &self,
                _t: DisplayFormatType,
                f: &mut std::fmt::Formatter,
            ) -> std::fmt::Result {
                self.default_fmt_calls.fetch_add(1, Ordering::Relaxed);
                write!(f, "{}: static", self.plan_name)
            }
        }

        impl ExecutionPlan for CountingStaticParentExec {
            fn name(&self) -> &str {
                self.plan_name
            }

            fn properties(&self) -> &Arc<PlanProperties> {
                &self.properties
            }

            fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
                vec![&self.input]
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
                mut children: Vec<Arc<dyn ExecutionPlan>>,
            ) -> datafusion_common::Result<Arc<dyn ExecutionPlan>> {
                Ok(Arc::new(Self::new(self.plan_name, children.swap_remove(0))))
            }

            fn execute(
                &self,
                _partition: usize,
                _context: Arc<TaskContext>,
            ) -> datafusion_common::Result<DfSendableRecordBatchStream> {
                unreachable!("the test supplies a stream directly to RecordBatchStreamAdapter")
            }

            fn metrics(&self) -> Option<MetricsSet> {
                Some(self.metrics.clone_inner())
            }
        }

        #[derive(Debug)]
        struct CountingDynamicFilterExec {
            plan_name: &'static str,
            properties: Arc<PlanProperties>,
            metrics: ExecutionPlanMetricsSet,
            output_rows: datafusion::physical_plan::metrics::Count,
            dyn_filter: Arc<DynamicFilterPhysicalExpr>,
            default_fmt_calls: Arc<AtomicUsize>,
            update_after_render: Option<Arc<dyn PhysicalExpr>>,
        }

        impl CountingDynamicFilterExec {
            fn new(
                plan_name: &'static str,
                schema: DfSchemaRef,
                dyn_filter: Arc<DynamicFilterPhysicalExpr>,
            ) -> Self {
                let metrics = ExecutionPlanMetricsSet::new();
                let output_rows = MetricBuilder::new(&metrics).output_rows(0);
                Self {
                    plan_name,
                    properties: Arc::new(PlanProperties::new(
                        EquivalenceProperties::new(schema),
                        Partitioning::UnknownPartitioning(1),
                        EmissionType::Incremental,
                        Boundedness::Bounded,
                    )),
                    metrics,
                    output_rows,
                    dyn_filter,
                    default_fmt_calls: Arc::new(AtomicUsize::new(0)),
                    update_after_render: None,
                }
            }
        }

        impl DisplayAs for CountingDynamicFilterExec {
            fn fmt_as(
                &self,
                _t: DisplayFormatType,
                f: &mut std::fmt::Formatter,
            ) -> std::fmt::Result {
                let call = self.default_fmt_calls.fetch_add(1, Ordering::Relaxed);
                write!(
                    f,
                    "{}: \"dyn_filters\": [\"{}\"]",
                    self.plan_name, self.dyn_filter
                )?;
                // Model a concurrent update after rendering the old predicate but
                // before the cache reads the generation a second time.
                if call == 0
                    && let Some(next) = &self.update_after_render
                {
                    self.dyn_filter.update(Arc::clone(next)).unwrap();
                }
                Ok(())
            }
        }

        impl ExecutionPlan for CountingDynamicFilterExec {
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
                f: &mut dyn FnMut(
                    &Arc<dyn PhysicalExpr>,
                ) -> datafusion_common::Result<TreeNodeRecursion>,
            ) -> datafusion_common::Result<TreeNodeRecursion> {
                let filter: Arc<dyn PhysicalExpr> = self.dyn_filter.clone();
                apply_expression_roots([&filter], f)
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
                unreachable!("the test supplies a stream directly to RecordBatchStreamAdapter")
            }

            fn metrics(&self) -> Option<MetricsSet> {
                Some(self.metrics.clone_inner())
            }
        }

        let schema = Arc::new(Schema::new(vec![ColumnSchema::new(
            "a",
            ConcreteDataType::int32_datatype(),
            false,
        )]));

        let make_batches = |count: usize| -> Vec<DfResult<DfRecordBatch>> {
            (0..count)
                .map(|i| {
                    Ok(RecordBatch::new(
                        schema.clone(),
                        vec![Arc::new(Int32Vector::from_slice([i as i32])) as _],
                    )
                    .unwrap()
                    .into_df_record_batch())
                })
                .collect()
        };

        // A snapshot that straddles a filter update may show the old value.
        // The next snapshot must show the new value even without another update.
        let col_a: Arc<dyn PhysicalExpr> = Arc::new(Column::new("a", 0));
        let filter = Arc::new(DynamicFilterPhysicalExpr::new(
            vec![Arc::clone(&col_a)],
            lit(true),
        ));
        let mut scan = CountingDynamicFilterExec::new(
            REGION_SCAN_EXEC_NAME,
            schema.arrow_schema().clone(),
            filter,
        );
        scan.update_after_render =
            Some(Arc::new(BinaryExpr::new(col_a, Operator::Gt, lit(10_i32))));
        let cache = CompactPlanCache::for_plan(&scan);
        let first = cache.format_compact(&scan);
        let second = cache.format_compact(&scan);
        assert!(first.contains("DynamicFilter [ empty ]"), "{first}");
        assert!(
            second.contains("DynamicFilter [ a@0 > 10 ]"),
            "stale snapshot after update: {second}"
        );
        assert_eq!(cache.format_compact(&scan), second);
        assert_eq!(scan.default_fmt_calls.load(Ordering::Relaxed), 2);

        // Exercise both `RegionScanExec` (`LiveExpressions` path) and generic `FilterExec`
        // (`Dynamic` tracked-expression path) nested under static parent operators.
        for leaf_name in [REGION_SCAN_EXEC_NAME, "FilterExec"] {
            let col_a: Arc<dyn PhysicalExpr> = Arc::new(Column::new("a", 0));
            let dyn_filter = Arc::new(DynamicFilterPhysicalExpr::new(
                vec![Arc::clone(&col_a)],
                lit(true),
            ));
            let leaf = Arc::new(CountingDynamicFilterExec::new(
                leaf_name,
                schema.arrow_schema().clone(),
                Arc::clone(&dyn_filter),
            ));
            let coalesce = Arc::new(CountingStaticParentExec::new(
                "CoalesceBatchesExec",
                leaf.clone(),
            ));
            let projection = Arc::new(CountingStaticParentExec::new(
                "ProjectionExec",
                coalesce.clone(),
            ));

            let df_stream = Box::pin(
                datafusion::physical_plan::stream::RecordBatchStreamAdapter::new(
                    schema.arrow_schema().clone(),
                    futures::stream::iter(make_batches(4)),
                ),
            );
            let mut adapter = RecordBatchStreamAdapter::try_new(df_stream).unwrap();
            adapter.set_metrics2(projection.clone());
            let estimate = Some(EstimatedRows::Inexact(4));
            adapter.set_estimated_rows(Some(Arc::from([estimate, estimate, estimate])));

            // Pre-batch and Batch 1 snapshots share generation 1 (`DynamicFilter [ empty ]`),
            // so both static parents and the dynamic leaf format once.
            let pre_batch = adapter.metrics().unwrap();
            assert!(
                pre_batch.plan_metrics[2]
                    .plan
                    .contains("DynamicFilter [ empty ]"),
                "unexpected pre-batch leaf plan: {}",
                pre_batch.plan_metrics[2].plan
            );

            adapter.next().await.unwrap().unwrap();
            leaf.output_rows.add(1);
            coalesce.output_rows.add(1);
            projection.output_rows.add(1);
            let first_snapshot = adapter.metrics().unwrap();
            assert!(
                first_snapshot.plan_metrics[2]
                    .plan
                    .contains("DynamicFilter [ empty ]")
            );
            assert!(
                first_snapshot.plan_metrics[2]
                    .metrics
                    .contains(&("output_rows".to_string(), 1))
            );
            assert_eq!(projection.default_fmt_calls.load(Ordering::Relaxed), 1);
            assert_eq!(coalesce.default_fmt_calls.load(Ordering::Relaxed), 1);
            assert_eq!(leaf.default_fmt_calls.load(Ordering::Relaxed), 1);

            // Tighten the dynamic filter after the first mid-stream snapshot.
            dyn_filter
                .update(Arc::new(BinaryExpr::new(
                    Arc::clone(&col_a),
                    Operator::Gt,
                    lit(10_i32),
                )))
                .unwrap();

            // Next mid-stream snapshot (Batch 2, before EOF): leaf description refreshes to the
            // tightened predicate alongside `output_rows = 2`, while static parents stay cached.
            adapter.next().await.unwrap().unwrap();
            leaf.output_rows.add(1);
            coalesce.output_rows.add(1);
            projection.output_rows.add(1);
            let second_snapshot = adapter.metrics().unwrap();
            assert!(
                second_snapshot.plan_metrics[2]
                    .plan
                    .contains("DynamicFilter [ a@0 > 10 ]"),
                "expected tightened dynamic filter before EOF for {leaf_name}, got: {}",
                second_snapshot.plan_metrics[2].plan
            );
            assert!(
                second_snapshot.plan_metrics[2]
                    .metrics
                    .contains(&("output_rows".to_string(), 2))
            );
            assert_eq!(second_snapshot.plan_metrics[2].estimated_rows, estimate);
            assert_eq!(projection.default_fmt_calls.load(Ordering::Relaxed), 1);
            assert_eq!(coalesce.default_fmt_calls.load(Ordering::Relaxed), 1);
            assert_eq!(leaf.default_fmt_calls.load(Ordering::Relaxed), 2);

            // Batch 3 without another filter update, then early stop before Batch 4 / EOF
            // (simulating a parent LIMIT terminating polling early): no redundant re-format.
            adapter.next().await.unwrap().unwrap();
            leaf.output_rows.add(1);
            coalesce.output_rows.add(1);
            projection.output_rows.add(1);
            let early_stop_snapshot = adapter.metrics().unwrap();
            assert!(
                early_stop_snapshot.plan_metrics[2]
                    .plan
                    .contains("DynamicFilter [ a@0 > 10 ]")
            );
            assert!(
                early_stop_snapshot.plan_metrics[2]
                    .metrics
                    .contains(&("output_rows".to_string(), 3))
            );
            assert_eq!(projection.default_fmt_calls.load(Ordering::Relaxed), 1);
            assert_eq!(coalesce.default_fmt_calls.load(Ordering::Relaxed), 1);
            assert_eq!(leaf.default_fmt_calls.load(Ordering::Relaxed), 2);
            drop(adapter);
        }
    }
}
