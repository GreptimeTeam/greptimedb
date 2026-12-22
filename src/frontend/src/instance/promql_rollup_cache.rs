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

//! Cache-aware execution of one PromQL range query.
//!
//! A resident span answers the start of the request, one read answers the rest, and that
//! read is what fills the span the next request of the same shape is served from.

use std::sync::Arc;
use std::time::{Instant, SystemTime};

use async_trait::async_trait;
use client::OutputData;
use common_base::cancellation::{CancellableFuture, CancellationHandle};
use common_error::ext::BoxedError;
use common_query::promql_annotations::{PromqlAnnotationCollector, promql_annotation_collector};
use common_recordbatch::{RecordBatch, RecordBatches, SendableRecordBatchStream};
use common_telemetry::warn;
use datafusion::logical_expr::LogicalPlan;
use datatypes::schema::{Schema, SchemaRef};
use futures::TryStreamExt;
use promql_parser::parser::EvalStmt;
use query::parser::{PromQuery, QueryStatement};
use query::promql::planner::plan_is_native;
use query::promql::window::{WindowGrid, windowed_eval_stmt, windowed_source_tables};
use servers_api::error::{self as server_error, ExecuteQuerySnafu, UnexpectedResultSnafu};
use servers_api::prometheus_handler::PrometheusRangeBatchSinkRef;
use session::context::{QueryContextRef, REMOTE_QUERY_ID_EXTENSION_KEY, generate_remote_query_id};
use snafu::ResultExt;
use table::metadata::TableId;

use crate::instance::{Instance, map_query_output};
use crate::promql_query_cache::{
    CachedAnnotations, Cover, Fill, PlanSchema, PromqlRollupCache, QueryIdentity, QueryRoute,
    TimeChunk, clone_rows, one_batch, slice_batch, slice_span, span_mask, timestamp_column,
};

impl Instance {
    /// Serves a PromQL range query from the rollup cache, or reports that the
    /// original plan must run.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn cached_range_output(
        &self,
        query: &PromQuery,
        eval_stmt: &EvalStmt,
        alias: Option<String>,
        requires_output_ordering: bool,
        plan: &LogicalPlan,
        query_ctx: &QueryContextRef,
        cancellation_handle: Arc<CancellationHandle>,
        sink: Option<&PrometheusRangeBatchSinkRef>,
    ) -> server_error::Result<RangeOutcome> {
        let Some(cache) = self.promql_rollup_cache.as_ref() else {
            return Ok(RangeOutcome::Bypassed);
        };
        if rollup_cache_bypassed(query_ctx) {
            return Ok(RangeOutcome::Bypassed);
        }
        // An instant query is one point, and an entry holds the span of a grid a read covered.
        if eval_stmt.start == eval_stmt.end {
            return Ok(RangeOutcome::Bypassed);
        }
        // The cached path concatenates the spans of one request in time order, so it
        // answers an unordered result only. A request that demands ordered rows keeps
        // its own plan, which is the only one that knows the global ordering.
        if requires_output_ordering {
            return Ok(RangeOutcome::Bypassed);
        }
        // A snapshot or Flow incremental bound changes which rows a read may see.
        // The cache key does not encode either bound, so such a request must never
        // hit or fill the ordinary entries.
        if !query_ctx.snapshots().is_empty()
            || !query_ctx.sst_min_sequences().is_empty()
            || query_ctx
                .extensions()
                .keys()
                .any(|key| key.starts_with("flow."))
        {
            return Ok(RangeOutcome::Bypassed);
        }
        // Checked before the identity, so a bare selector never fills and never hits.
        if Self::windowed_expr_is_bare_selector(&eval_stmt.expr) {
            return Ok(RangeOutcome::Bypassed);
        }
        // The identity keys the request on the id each source table name resolves to
        // now, not on the names alone: a table created again under a dropped table's
        // name is another table, and its spans must not answer this one's requests.
        let Some(source_tables) = self.promql_rollup_source_tables(eval_stmt, query_ctx).await
        else {
            return Ok(RangeOutcome::Bypassed);
        };
        let Some(identity) = Self::range_query_identity(
            query,
            eval_stmt,
            alias.clone(),
            plan,
            query_ctx,
            source_tables,
        ) else {
            return Ok(RangeOutcome::Bypassed);
        };
        let executor = StatementWindowExecutor {
            instance: self,
            query_ctx: query_ctx.clone(),
            alias,
            cancellation_handle: cancellation_handle.clone(),
        };
        execute_range(
            &executor,
            cache,
            identity,
            eval_stmt,
            SystemTime::now(),
            sink,
            cancellation_handle,
        )
        .await
    }

    /// Reports the merged answer's warnings and infos the way the request's response
    /// reads them.
    ///
    /// The HTTP and gRPC front-ends open a collector for the request before calling
    /// in and report it afterwards, so replaying here is what makes a message of a
    /// window read under its own collector show up in the response. A hit replays
    /// nothing: a published fill holds rows only. The collector deduplicates, so
    /// replaying the same message twice reports it once. A request without a collector
    /// has nobody to report to and is left alone.
    pub(crate) fn record_annotations(query_ctx: &QueryContextRef, annotations: &CachedAnnotations) {
        if annotations.is_empty() {
            return;
        }
        let Some(query_id) = query_ctx.remote_query_id() else {
            return;
        };
        let collector = promql_annotation_collector(query_id);
        for warning in annotations.warnings() {
            collector.record_warning(warning.clone());
        }
        for info in annotations.infos() {
            collector.record_info(info.clone());
        }
    }

    /// Whether `expr` is a bare top-level selector, however it is parenthesised.
    ///
    /// Such a statement would be served by the cache, but it would be slower that way: a
    /// selector over many series is dominated by the scan and by serializing the rows, so a
    /// span served from memory trades that for a copy and a merge of the cached payload (and
    /// the fill pays for both), which measured slower in a local benchmark on a 2048-series
    /// selector. The window shapes the cache does help — `sum(rate(x[5m]))` and
    /// `rate(x[5m])` — separate the scan from the answer enough for the reuse to win, and
    /// keep the cached path.
    ///
    /// The bypass is a cache decision only: the statement is as valid as any other
    /// windowable one and runs its original plan, it just does not use the cache.
    fn windowed_expr_is_bare_selector(expr: &promql_parser::parser::Expr) -> bool {
        use promql_parser::parser::Expr;

        match expr {
            Expr::Paren(paren) => Self::windowed_expr_is_bare_selector(&paren.expr),
            Expr::VectorSelector(_) => true,
            _ => false,
        }
    }

    /// The `(name, id)` pair of every table the statement's named sources resolve to.
    ///
    /// The identity keys spans on the ids, so they are read from the catalog rather
    /// than taken from the names: a table dropped and created again under the same
    /// name has another id, and that is what tells its spans apart from the old
    /// ones. Each source name is resolved once.
    ///
    /// [`None`] when the expression names no cacheable table or any source name
    /// resolves to nothing this context can read: a request whose sources cannot all
    /// be identified keeps its original plan, since its spans could not be told
    /// apart from another table's either.
    pub(crate) async fn promql_rollup_source_tables(
        &self,
        eval_stmt: &EvalStmt,
        query_ctx: &QueryContextRef,
    ) -> Option<Vec<(String, TableId)>> {
        let source_tables = windowed_source_tables(&eval_stmt.expr).ok()?;
        let mut resolved = Vec::with_capacity(source_tables.len());
        for source_table in source_tables {
            let table_id = self
                .catalog_manager
                .table_id(
                    query_ctx.current_catalog(),
                    &query_ctx.current_schema(),
                    source_table,
                    Some(query_ctx.as_ref()),
                )
                .await
                .ok()??;
            resolved.push((source_table.to_string(), table_id));
        }
        Some(resolved)
    }

    /// The reusable half of this request, or [`None`] when a dimension does not fit
    /// the identity's integer fields, because a narrowed value would key the same
    /// span under a different grid.
    ///
    /// `source_tables` are the deterministic `(name, id)` pairs
    /// [`Instance::promql_rollup_source_tables`] resolved; the caller resolves them,
    /// because the names alone do not identify the tables.
    pub(crate) fn range_query_identity(
        query: &PromQuery,
        eval_stmt: &EvalStmt,
        alias: Option<String>,
        plan: &LogicalPlan,
        query_ctx: &QueryContextRef,
        source_tables: Vec<(String, TableId)>,
    ) -> Option<QueryIdentity> {
        Some(QueryIdentity {
            tenant: query_ctx.current_user().username().to_string(),
            catalog: query_ctx.current_catalog().to_string(),
            schema: query_ctx.current_schema(),
            query: query.query.clone(),
            source_tables,
            step_ms: i64::try_from(eval_stmt.interval.as_millis()).ok()?,
            lookback_ms: i64::try_from(eval_stmt.lookback_delta.as_millis()).ok()?,
            route: plan_route(plan),
            output_schema: PlanSchema::of(plan.schema().as_arrow()),
            alias,
            read_preference: Some(query_ctx.read_preference().to_string()),
        })
    }
}

/// Whether the request asked for this one query to skip the cache.
///
/// The hint is a flag, so a bare (empty) value means "set" as much as the spellings of
/// true do: `true`, any case of it, and `1`. A value of `false` or `0` leaves the cache
/// on; the hint channel can carry those, while the Prometheus HTTP parameter parsing only
/// ever stores `true`.
fn rollup_cache_bypassed(query_ctx: &QueryContextRef) -> bool {
    query_ctx
        .extension(session::hints::PROMQL_ROLLUP_CACHE_NOCACHE)
        .is_some_and(|value| value.is_empty() || value == "1" || value.eq_ignore_ascii_case("true"))
}

/// The planner that evaluated `plan`, which every cache key records.
///
/// Both routes evaluate the same expression on the same grid but build different
/// plans and different row layouts, so a span of one must never answer the other.
fn plan_route(plan: &LogicalPlan) -> QueryRoute {
    if plan_is_native(plan) {
        QueryRoute::Native
    } else {
        QueryRoute::Legacy
    }
}

/// Executes the subwindows of one range query through the statement executor.
///
/// A subwindow is planned and executed exactly as the request itself would be, so
/// route selection, planning, and execution behave the same; the request's
/// cancellation handle covers every window, and the caller's interceptors and
/// process-list entry stay around the whole call.
struct StatementWindowExecutor<'a> {
    instance: &'a Instance,
    query_ctx: QueryContextRef,
    alias: Option<String>,
    cancellation_handle: Arc<CancellationHandle>,
}

impl StatementWindowExecutor<'_> {
    /// The context the window is planned and executed under, and the collector its
    /// annotations land in.
    ///
    /// The request's collector is shared by every span of the request, so a reading
    /// of it cannot say which window recorded which message. A window therefore runs
    /// under a remote query id of its own: the planner looks the collector up by that
    /// id, so what the window records is attributable to it, and the caller replays
    /// it into the request's collector afterwards. A window always opens its own
    /// collector, so a message it records is never read as another window's.
    ///
    /// The context is a copy of the request's: extensions are not shared by a clone, so
    /// the window's id stays its own. The snapshot and SST-bound maps *are* shared, and
    /// are empty here because a request that carries either bypasses the cache before
    /// this point.
    fn window_context(&self) -> (QueryContextRef, PromqlAnnotationCollector) {
        let query_id = generate_remote_query_id();
        let collector = promql_annotation_collector(&query_id);
        let mut query_ctx = (*self.query_ctx).clone();
        query_ctx.set_extension(REMOTE_QUERY_ID_EXTENSION_KEY, query_id);
        (Arc::new(query_ctx), collector)
    }
}

#[async_trait]
impl WindowExecutor for StatementWindowExecutor<'_> {
    async fn execute_window_stream(
        &self,
        eval_stmt: EvalStmt,
    ) -> server_error::Result<(SendableRecordBatchStream, PromqlAnnotationCollector)> {
        let statement = QueryStatement::Promql(eval_stmt, self.alias.clone());
        let (query_ctx, collector) = self.window_context();
        let plan = self
            .instance
            .statement_executor
            .plan(&statement, query_ctx.clone())
            .await
            .map_err(BoxedError::new)
            .context(ExecuteQuerySnafu)?;
        // The cached path answers an unordered result only, and its spans are
        // concatenated in time order, which the sort would only undo.
        let plan = crate::instance::promql::remove_output_sort(plan);
        let output = CancellableFuture::new(
            self.instance.statement_executor.exec_plan(plan, query_ctx),
            self.cancellation_handle.clone(),
        )
        .await
        .map_err(|_| server_error::CancelledSnafu.build())?
        .map_err(BoxedError::new)
        .context(ExecuteQuerySnafu)?;
        let output = map_query_output(output)
            .map_err(BoxedError::new)
            .context(ExecuteQuerySnafu)?;
        let stream = match output.data {
            OutputData::RecordBatches(batches) => batches.as_stream(),
            OutputData::Stream(stream) => stream,
            OutputData::AffectedRows(_) => {
                return Err(UnexpectedResultSnafu {
                    reason: "a PromQL range query answered with affected rows".to_string(),
                }
                .build());
            }
        };
        Ok((stream, collector))
    }
}

/// Executes one PromQL evaluation subwindow.
#[async_trait]
pub(crate) trait WindowExecutor: Send + Sync {
    /// Executes one PromQL evaluation subwindow and exposes its rows as a stream, together
    /// with the collector its annotations land in.
    async fn execute_window_stream(
        &self,
        stmt: EvalStmt,
    ) -> server_error::Result<(SendableRecordBatchStream, PromqlAnnotationCollector)>;
}

/// What a cache-aware range execution produced.
#[derive(Debug)]
pub(crate) enum RangeOutcome {
    /// The merged answer of every span of the statement.
    Merged {
        rows: RecordBatches,
        /// What the served and executed spans recorded.
        annotations: CachedAnnotations,
    },
    /// Every batch of the answer was merged into the request's sink.
    Sinked {
        /// What the served and executed spans recorded.
        annotations: CachedAnnotations,
    },
    /// The request is left to the caller's own plan.
    ///
    /// The coverage bypasses are decided before anything executes. One is found after the
    /// read: rows of another schema, or rows outside the window they were read for, say the
    /// plan no longer describes storage, and then nothing of the request is cached.
    Bypassed,
}

/// Executes `stmt`, serving the contiguous part of its cacheable region the cache holds and
/// executing the rest as one read. `now` places the tail.
///
/// Nothing here is bypassed because of what the cache holds: the cover is what the resident
/// span answers from the request's first cacheable point, and the read covers everything
/// from the first point it does not to the end of the request, tail included. A request the
/// resident span does not reach at its first point has no cover at all, so its one read is
/// the whole region. That read is what the next request of the same shape is served from,
/// unless it ends before a gap to the resident span: the entry keeps the newer side.
///
/// When `sink` is given and there is a rest to read, each tail batch is validated and
/// merged as it arrives; a cached prefix, when the cover holds one, is sliced and merged
/// into the sink by an offloaded job while the tail read starts. A schema or coverage
/// violation discards the partial response and leaves the request to its own plan.
pub(crate) async fn execute_range<E>(
    executor: &E,
    cache: &PromqlRollupCache,
    identity: QueryIdentity,
    stmt: &EvalStmt,
    now: SystemTime,
    sink: Option<&PrometheusRangeBatchSinkRef>,
    cancellation_handle: Arc<CancellationHandle>,
) -> server_error::Result<RangeOutcome>
where
    E: WindowExecutor + ?Sized,
{
    let Ok(planned) = cache.plan(stmt, now) else {
        return Ok(RangeOutcome::Bypassed);
    };
    let cacheable = planned.cacheable();
    if cacheable.is_empty() {
        // Every point is recent enough that it must be read directly: that is the caller's
        // own plan, and splitting it would change nothing.
        return Ok(RangeOutcome::Bypassed);
    }
    let grid = planned.grid();
    let Ok(request_end_ms) = grid.point_ms(grid.points()) else {
        return Ok(RangeOutcome::Bypassed);
    };
    let identity = Arc::new(identity);

    // One read of the cache: the entry is the whole resident span of this request shape, so
    // what it answers is the contiguous part of the cacheable region that starts where the
    // request does.
    let cover = cache.cover(&identity, cacheable, Instant::now());
    // Everything past the cover is one read. The points at or after the cutoff are in it on
    // every request and are never stored: they may still be receiving data.
    let rest = TimeChunk::new(cover.cursor(), request_end_ms);
    if let Some(sink) = sink.filter(|_| !rest.is_empty()) {
        let outcome = execute_sinked_range(
            executor,
            cache,
            &identity,
            stmt,
            grid,
            &cover,
            rest,
            cacheable,
            sink,
            &cancellation_handle,
        )
        .await;
        // Only a bypass hands the request back to its own plan, so only it drops what the
        // sink already took; an error is the caller's to drop, and discarding here could
        // wait behind a prefix merge still running.
        if matches!(outcome, Ok(RangeOutcome::Bypassed)) {
            sink.discard();
        }
        return outcome;
    }
    let mut merged = MergedRows::default();
    for (fill, slice) in cover.slices() {
        let rows = served_fill_rows(fill, *slice)?;
        cache.note_hit();
        if !merged.push(rows) {
            return Ok(RangeOutcome::Bypassed);
        }
    }
    if rest.is_empty() {
        return merged.finish(CachedAnnotations::default());
    }
    let (rows, annotations) =
        collect_span(executor, stmt, grid, rest, &cancellation_handle).await?;
    if rows_outside(&rows, rest)? {
        // A window that read a point outside its own span did not answer the span it was
        // asked for: dropping those rows would look right and answer wrong, so nothing is
        // stored and the whole request bypasses.
        return Ok(RangeOutcome::Bypassed);
    }
    let payload = stored_fill(cache, &identity, &rows, rest, cacheable, &annotations)?;
    if !merged.push(rows) {
        return Ok(RangeOutcome::Bypassed);
    }
    // Nothing is published before the whole request joined the merge: a schema that changed
    // under the plan must leave the cache untouched rather than half filled. The cover is
    // never published again; only what this read covered is new.
    if let Some(fill) = payload {
        cache.publish(&identity, fill);
    }
    merged.finish(annotations)
}

/// Keeps an offloaded prefix conversion from outliving the request: a queued job
/// is aborted when its waiter is dropped, and a running one sees the request's
/// cancellation handle so it can stop between slices and batches.
struct PrefixJob<T> {
    handle: tokio::task::JoinHandle<T>,
    cancellation: Option<Arc<CancellationHandle>>,
}

impl<T> PrefixJob<T> {
    fn new(handle: tokio::task::JoinHandle<T>, cancellation: Arc<CancellationHandle>) -> Self {
        Self {
            handle,
            cancellation: Some(cancellation),
        }
    }

    async fn finish(mut self) -> Result<T, tokio::task::JoinError> {
        let result = (&mut self.handle).await;
        self.cancellation = None;
        result
    }
}

impl<T> Drop for PrefixJob<T> {
    fn drop(&mut self) {
        self.handle.abort();
        if let Some(cancellation) = self.cancellation.take() {
            cancellation.cancel();
        }
    }
}

/// Executes the rest of a request into `sink`, merging a cached prefix when the cover
/// holds one while the tail runs.
#[allow(clippy::too_many_arguments)]
async fn execute_sinked_range<E>(
    executor: &E,
    cache: &PromqlRollupCache,
    identity: &Arc<QueryIdentity>,
    stmt: &EvalStmt,
    grid: &WindowGrid,
    cover: &Cover,
    rest: TimeChunk,
    cacheable: TimeChunk,
    sink: &PrometheusRangeBatchSinkRef,
    cancellation_handle: &Arc<CancellationHandle>,
) -> server_error::Result<RangeOutcome>
where
    E: WindowExecutor + ?Sized,
{
    if cancellation_handle.is_cancelled() {
        return Err(server_error::CancelledSnafu.build());
    }
    let slices = cover.slices();
    let prefix_schema = match slices.split_first() {
        Some(((first_fill, _), rest_slices)) => {
            let prefix_schema = first_fill.rows.schema();
            if rest_slices
                .iter()
                .any(|(fill, _)| fill.rows.schema().arrow_schema() != prefix_schema.arrow_schema())
            {
                return Ok(RangeOutcome::Bypassed);
            }
            Some(prefix_schema)
        }
        None => None,
    };
    let hit_slices = slices.len();
    let prefix_job = if slices.is_empty() {
        None
    } else {
        let job_slices = slices.to_vec();
        let job_sink = Arc::clone(sink);
        let job_cancel = Arc::clone(cancellation_handle);
        Some(PrefixJob::new(
            common_runtime::spawn_blocking_query(move || {
                merge_prefix_batches(job_slices, &job_sink, &job_cancel)
            }),
            Arc::clone(cancellation_handle),
        ))
    };
    let prefix = async {
        if let Some(prefix_job) = prefix_job {
            prefix_job
                .finish()
                .await
                .context(server_error::JoinTaskSnafu)??;
        }
        Ok::<(), server_error::Error>(())
    };
    let tail = async {
        let (mut stream, collector) = execute_span_stream(executor, stmt, grid, rest).await?;
        let first = next_tail_batch(&mut stream, cancellation_handle).await?;
        Ok::<_, server_error::Error>((stream, collector, first))
    };
    // `try_join` returns as soon as either side fails, dropping the pending tail
    // future so a failed prefix does not wait for it. Polling the first tail batch
    // here starts the read while the prefix is still merging.
    let ((), (mut stream, collector, mut next_batch)) = CancellableFuture::new(
        futures::future::try_join(prefix, tail),
        Arc::clone(cancellation_handle),
    )
    .await
    .map_err(|_| server_error::CancelledSnafu.build())??;
    let stream_schema = stream.schema();
    let expected_schema = prefix_schema.as_ref().unwrap_or(&stream_schema);
    if stream_schema.arrow_schema() != expected_schema.arrow_schema() {
        return Ok(RangeOutcome::Bypassed);
    }
    let stored = TimeChunk::new(rest.start_ms(), rest.end_ms().min(cacheable.end_ms()));
    let stores_whole_rest = stored == rest;
    let mut stored_batches = Vec::new();
    loop {
        let Some(batch) = next_batch.take() else {
            break;
        };
        if batch.schema.arrow_schema() != expected_schema.arrow_schema()
            || batch_outside(&batch, rest)?
        {
            return Ok(RangeOutcome::Bypassed);
        }
        if !stored.is_empty() && batch.num_rows() > 0 {
            if stores_whole_rest {
                stored_batches.push(batch.clone());
            } else if let Some(kept) = slice_batch(&batch, stored)? {
                stored_batches.push(kept);
            }
        }
        if cancellation_handle.is_cancelled() {
            return Err(server_error::CancelledSnafu.build());
        }
        sink.merge_batch(batch)?;
        next_batch = next_tail_batch(&mut stream, cancellation_handle).await?;
    }
    if cancellation_handle.is_cancelled() {
        return Err(server_error::CancelledSnafu.build());
    }
    let mut warnings = Vec::new();
    let mut infos = Vec::new();
    collector.append_to(&mut warnings, &mut infos);
    let annotations = CachedAnnotations::new(warnings, infos);
    let payload = if stored.is_empty() || !annotations.is_empty() {
        None
    } else {
        let stored_rows = match RecordBatches::try_new(stream_schema, stored_batches) {
            Ok(rows) => rows,
            Err(_) => return Ok(RangeOutcome::Bypassed),
        };
        packed_fill(cache, identity, stored, stored_rows)
    };
    if cancellation_handle.is_cancelled() {
        return Err(server_error::CancelledSnafu.build());
    }
    for _ in 0..hit_slices {
        cache.note_hit();
    }
    if let Some(fill) = payload {
        cache.publish(identity, fill);
    }
    Ok(RangeOutcome::Sinked { annotations })
}

/// Slices the cached prefix fills and merges them into the request's sink.
fn merge_prefix_batches(
    slices: Vec<(Arc<Fill>, TimeChunk)>,
    sink: &PrometheusRangeBatchSinkRef,
    cancellation_handle: &CancellationHandle,
) -> server_error::Result<()> {
    for (fill, slice) in slices {
        if cancellation_handle.is_cancelled() {
            return Err(server_error::CancelledSnafu.build());
        }
        let rows = served_fill_rows(&fill, slice)?;
        for batch in rows.take() {
            if cancellation_handle.is_cancelled() {
                return Err(server_error::CancelledSnafu.build());
            }
            sink.merge_batch(batch)?;
        }
    }
    Ok(())
}

/// The rows of a cached fill that answer `slice`: the stored batches themselves when the
/// request serves the fill whole, and the rows its slice holds otherwise.
fn served_fill_rows(fill: &Fill, slice: TimeChunk) -> server_error::Result<RecordBatches> {
    if slice == fill.span {
        clone_rows(&fill.rows)
    } else {
        slice_span(&fill.rows, slice)
    }
}

/// The payload a completed read of `rest` may publish, when its storable part fits the cache.
///
/// Only a read that will be kept is packed into one batch: a span with no storable part,
/// a read that recorded a message, and a fill the budget cannot hold are not.
fn stored_fill(
    cache: &PromqlRollupCache,
    identity: &Arc<QueryIdentity>,
    rows: &RecordBatches,
    rest: TimeChunk,
    cacheable: TimeChunk,
    annotations: &CachedAnnotations,
) -> server_error::Result<Option<Fill>> {
    let stored = TimeChunk::new(rest.start_ms(), rest.end_ms().min(cacheable.end_ms()));
    if stored.is_empty() || !annotations.is_empty() {
        return Ok(None);
    }
    let rows = if stored == rest {
        clone_rows(rows)?
    } else {
        slice_span(rows, stored)?
    };
    Ok(packed_fill(cache, identity, stored, rows))
}

/// `rows` of `stored` as the one batch a published fill holds, when the budget can keep it.
///
/// The read is done and its answer is the request's: a payload the budget cannot hold
/// costs the entry, not the query. So does a pack that fails, which is logged: a shape
/// whose fills never pack would otherwise stop caching with nothing to show for it.
fn packed_fill(
    cache: &PromqlRollupCache,
    identity: &Arc<QueryIdentity>,
    stored: TimeChunk,
    rows: RecordBatches,
) -> Option<Fill> {
    let fill = Fill::new(stored, rows);
    if !cache.payload_fits(identity, &fill) {
        return None;
    }
    match one_batch(&fill.rows) {
        Ok(packed) => Some(Fill::new(stored, packed)),
        Err(error) => {
            warn!(error; "the rollup cache drops a fill of {stored:?} it cannot pack");
            None
        }
    }
}

/// Whether any row of `rows` falls outside `span`.
///
/// The bounds of a span are grid points and a window answers exactly its own points, so a row
/// outside them is an inconsistency between what was planned and what was read.
fn rows_outside(rows: &RecordBatches, span: TimeChunk) -> server_error::Result<bool> {
    for batch in rows.iter() {
        if batch_outside(batch, span)? {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Whether any row of one batch falls outside `span`.
fn batch_outside(batch: &RecordBatch, span: TimeChunk) -> server_error::Result<bool> {
    if batch.num_rows() == 0 {
        return Ok(false);
    }
    let column = timestamp_column(batch)?;
    // The mask keeps the ms fast path for a null-free millisecond column and decodes every
    // other one row by row, which is also where a row without a timestamp is an error.
    Ok(span_mask(batch, column, span)?.true_count() != batch.num_rows())
}

/// The evaluation window covering `span`, which the plan cut from `stmt`'s grid.
fn span_window(
    stmt: &EvalStmt,
    grid: &WindowGrid,
    span: TimeChunk,
) -> server_error::Result<EvalStmt> {
    let first = grid_index(grid, span.start_ms())?;
    let last = grid_index(grid, span.end_ms())?;
    windowed_eval_stmt(stmt, first, last).map_err(|error| {
        UnexpectedResultSnafu {
            reason: format!("the planned span {span:?} is not an evaluation window: {error}"),
        }
        .build()
    })
}

/// Executes the subwindow covering `span`, which the plan cut from `stmt`'s grid, and
/// collects its stream under the request's cancellation handle.
async fn collect_span<E>(
    executor: &E,
    stmt: &EvalStmt,
    grid: &WindowGrid,
    span: TimeChunk,
    cancellation_handle: &Arc<CancellationHandle>,
) -> server_error::Result<(RecordBatches, CachedAnnotations)>
where
    E: WindowExecutor + ?Sized,
{
    let (stream, collector) = execute_span_stream(executor, stmt, grid, span).await?;
    // The plan future is cancellable, but consuming its stream is where
    // most of a range query's work happens. Keep the collect future under
    // the same handle, so cancellation drops the stream and stops the
    // read rather than only its planning.
    let rows = CancellableFuture::new(
        RecordBatches::try_collect(stream),
        Arc::clone(cancellation_handle),
    )
    .await
    .map_err(|_| server_error::CancelledSnafu.build())?
    .map_err(BoxedError::new)
    .context(ExecuteQuerySnafu)?;
    let mut warnings = Vec::new();
    let mut infos = Vec::new();
    collector.append_to(&mut warnings, &mut infos);
    Ok((rows, CachedAnnotations::new(warnings, infos)))
}

/// Starts the subwindow covering `span` and returns its stream and annotations.
async fn execute_span_stream<E>(
    executor: &E,
    stmt: &EvalStmt,
    grid: &WindowGrid,
    span: TimeChunk,
) -> server_error::Result<(SendableRecordBatchStream, PromqlAnnotationCollector)>
where
    E: WindowExecutor + ?Sized,
{
    executor
        .execute_window_stream(span_window(stmt, grid, span)?)
        .await
}

/// Polls the next batch of a tail stream under the request's cancellation handle.
async fn next_tail_batch(
    stream: &mut SendableRecordBatchStream,
    cancellation_handle: &Arc<CancellationHandle>,
) -> server_error::Result<Option<RecordBatch>> {
    let batch = CancellableFuture::new(stream.try_next(), Arc::clone(cancellation_handle))
        .await
        .map_err(|_| server_error::CancelledSnafu.build())?
        .map_err(BoxedError::new)
        .context(ExecuteQuerySnafu)?;
    Ok(batch)
}

/// The index of the grid point at `ms`.
///
/// Planning only cuts spans on grid points, so a bound that is not one is an
/// internal inconsistency rather than a caller error.
fn grid_index(grid: &WindowGrid, ms: i64) -> server_error::Result<usize> {
    let offset = i128::from(ms) - i128::from(grid.start_ms());
    let step = i128::from(grid.step_ms());
    if offset < 0 || offset % step != 0 {
        return Err(UnexpectedResultSnafu {
            reason: format!("{ms} is not a point of the evaluation grid"),
        }
        .build());
    }
    usize::try_from(offset / step).map_err(|error| {
        UnexpectedResultSnafu {
            reason: format!("the evaluation grid index of {ms} overflows: {error}"),
        }
        .build()
    })
}

/// The rows of every span of one statement, concatenated under one schema.
#[derive(Default)]
struct MergedRows {
    schema: Option<SchemaRef>,
    rows: Vec<RecordBatch>,
}

impl MergedRows {
    /// Appends one span's rows, reporting whether they joined the result.
    ///
    /// A span whose schema differs from the result's cannot be concatenated with the
    /// spans around it, so the caller fails the request instead of reporting an answer
    /// no plan produced.
    fn push(&mut self, rows: RecordBatches) -> bool {
        let schema = rows.schema();
        match &self.schema {
            Some(expected) if expected.arrow_schema() != schema.arrow_schema() => return false,
            Some(_) => {}
            None => self.schema = Some(schema),
        }
        self.rows.extend(rows.take());
        true
    }

    /// The merged result: the spans' rows in time order, or the schema alone when
    /// every span was empty, together with everything the spans recorded.
    fn finish(self, annotations: CachedAnnotations) -> server_error::Result<RangeOutcome> {
        let schema = self.schema.unwrap_or_else(|| Arc::new(Schema::new(vec![])));
        let rows = RecordBatches::try_new(schema, self.rows)
            .map_err(BoxedError::new)
            .context(ExecuteQuerySnafu)?;
        Ok(RangeOutcome::Merged { rows, annotations })
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;
    use std::time::Duration;

    use common_recordbatch::RecordBatch;
    use datatypes::prelude::ConcreteDataType;
    use datatypes::schema::{ColumnSchema, Schema};
    use datatypes::vectors::{Int64Vector, TimestampMillisecondVector, VectorRef};
    use servers_api::prometheus_handler::PrometheusRangeBatchSink;

    use datatypes::arrow::array::{TimestampMicrosecondArray, TimestampMillisecondArray};

    use super::*;
    use crate::promql_query_cache::test_support::{
        HEAD_MS, SPAN_MS, SPAN_STEPS, STEP_MS, at, cache, grid_points, identity, identity_of,
        millis, points, points_in, rows_at, rows_in, rows_of, span, stmt_from,
    };
    use crate::promql_query_cache::{PromqlRollupCacheConfig, millisecond_values};

    /// An executor that answers one point past the end of every window it is asked for.
    struct StrayRowExecutor;

    #[async_trait]
    impl WindowExecutor for StrayRowExecutor {
        async fn execute_window_stream(
            &self,
            stmt: EvalStmt,
        ) -> server_error::Result<(SendableRecordBatchStream, PromqlAnnotationCollector)> {
            let mut points = grid_points(&stmt);
            let past = points.last().copied().unwrap_or_default() + STEP_MS;
            points.push(past);
            Ok((
                rows_at(&points).as_stream(),
                PromqlAnnotationCollector::default(),
            ))
        }
    }

    /// Publishes the rows a completed read of `span` answered, which is what a warm request
    /// fills for the part of its read before the cutoff.
    fn fill(cache: &PromqlRollupCache, span: TimeChunk) {
        fill_with(cache, span, rows_in(span));
    }

    /// Publishes `rows` as the rows a completed read of `span` answered.
    fn fill_with(cache: &PromqlRollupCache, span: TimeChunk, rows: RecordBatches) {
        cache.publish(&Arc::new(identity()), Fill::new(span, rows));
    }

    /// The fills the cache serves a request for `span` of `request_identity` from, in time
    /// order.
    fn resident(
        cache: &PromqlRollupCache,
        request_identity: &QueryIdentity,
        span: TimeChunk,
    ) -> Vec<Arc<Fill>> {
        let request_identity = Arc::new(request_identity.clone());
        cache
            .cover(&request_identity, span, Instant::now())
            .slices()
            .iter()
            .map(|(fill, _)| Arc::clone(fill))
            .collect()
    }

    /// The one fill the cache serves a request for `span` from.
    fn resident_fill(
        cache: &PromqlRollupCache,
        request_identity: &QueryIdentity,
        span: TimeChunk,
    ) -> Arc<Fill> {
        let fills = resident(cache, request_identity, span);
        assert_eq!(1, fills.len(), "the span is one resident fill");
        Arc::clone(&fills[0])
    }

    /// The points the resident span of `span` holds, or [`None`] when nothing answers it.
    ///
    /// Every published fill is one batch, so no hit assembles a span batch by batch.
    fn stored(cache: &PromqlRollupCache, span: TimeChunk) -> Option<Vec<i64>> {
        let fills = resident(cache, &identity(), span);
        if fills.is_empty() {
            return None;
        }
        let mut held = Vec::new();
        for fill in fills {
            assert!(
                fill.rows.iter().count() <= 1,
                "the fill of {span:?} holds {} batches",
                fill.rows.iter().count()
            );
            held.extend(points(&fill.rows));
        }
        Some(held)
    }

    /// One row per grid point of `stmt`, under the schema another table version produces:
    /// the same two columns and one the ALTER added.
    fn rows_with_another_schema(stmt: &EvalStmt) -> RecordBatches {
        let points = grid_points(stmt);
        let schema = Arc::new(Schema::new(vec![
            ColumnSchema::new(
                "greptime_timestamp",
                ConcreteDataType::timestamp_millisecond_datatype(),
                false,
            ),
            ColumnSchema::new("point", ConcreteDataType::int64_datatype(), false),
            ColumnSchema::new("extra", ConcreteDataType::int64_datatype(), false),
        ]));
        let columns: Vec<VectorRef> = vec![
            Arc::new(TimestampMillisecondVector::from_vec(points.clone())),
            Arc::new(Int64Vector::from_vec(points.clone())),
            Arc::new(Int64Vector::from_vec(points)),
        ];
        RecordBatches::try_new(
            schema.clone(),
            vec![RecordBatch::new(schema, columns).unwrap()],
        )
        .unwrap()
    }

    /// An executor that records the windows it was asked to plan and execute.
    #[derive(Default)]
    struct RecordingExecutor {
        windows: Mutex<Vec<(i64, i64)>>,
        /// Whether every window the executor runs fails.
        fails: bool,
        /// The warning every window the executor runs records.
        warns: Option<String>,
    }

    impl RecordingExecutor {
        /// An executor whose windows all fail.
        fn failing() -> Self {
            Self {
                fails: true,
                ..Default::default()
            }
        }

        /// An executor whose every window records `warning`, as a range function
        /// over a mixed float/native-histogram window does.
        fn warning(warning: &str) -> Self {
            Self {
                warns: Some(warning.to_string()),
                ..Default::default()
            }
        }

        /// The windows executed so far, as `(start_ms, end_ms)` pairs.
        fn windows(&self) -> Vec<(i64, i64)> {
            self.windows.lock().unwrap().clone()
        }
    }

    #[async_trait]
    impl WindowExecutor for RecordingExecutor {
        async fn execute_window_stream(
            &self,
            stmt: EvalStmt,
        ) -> server_error::Result<(SendableRecordBatchStream, PromqlAnnotationCollector)> {
            self.windows
                .lock()
                .unwrap()
                .push((millis(stmt.start), millis(stmt.end)));
            if self.fails {
                return Err(UnexpectedResultSnafu {
                    reason: "the executor was asked to fail".to_string(),
                }
                .build());
            }
            let collector = PromqlAnnotationCollector::default();
            if let Some(warning) = &self.warns {
                collector.record_warning(warning.clone());
            }
            Ok((rows_of(&stmt).as_stream(), collector))
        }
    }

    /// An executor that fails the test if it is asked to execute anything: a warm
    /// span must never reach it.
    struct ForbiddenExecutor;

    #[async_trait]
    impl WindowExecutor for ForbiddenExecutor {
        async fn execute_window_stream(
            &self,
            stmt: EvalStmt,
        ) -> server_error::Result<(SendableRecordBatchStream, PromqlAnnotationCollector)> {
            panic!(
                "a warm span was planned and executed: [{}, {}]",
                millis(stmt.start),
                millis(stmt.end)
            );
        }
    }

    /// An executor that answers every window as one batch per point, so a read of any width
    /// is several batches.
    struct PerPointBatchExecutor;

    #[async_trait]
    impl WindowExecutor for PerPointBatchExecutor {
        async fn execute_window_stream(
            &self,
            stmt: EvalStmt,
        ) -> server_error::Result<(SendableRecordBatchStream, PromqlAnnotationCollector)> {
            let points = grid_points(&stmt);
            let batches = points
                .iter()
                .map(|point| {
                    let rows = rows_at(&[*point]);
                    rows.take().pop().expect("one batch per point")
                })
                .collect::<Vec<_>>();
            let rows = RecordBatches::try_new(rows_at(&[]).schema(), batches).unwrap();
            Ok((rows.as_stream(), PromqlAnnotationCollector::default()))
        }
    }

    /// An executor that answers every point of its window but no row for the points of the
    /// second of the three spans the tests' statements cover.
    struct EmptyMiddleSpanExecutor;

    #[async_trait]
    impl WindowExecutor for EmptyMiddleSpanExecutor {
        async fn execute_window_stream(
            &self,
            stmt: EvalStmt,
        ) -> server_error::Result<(SendableRecordBatchStream, PromqlAnnotationCollector)> {
            let points = grid_points(&stmt)
                .into_iter()
                .filter(|ms| !(HEAD_MS + SPAN_MS..HEAD_MS + 2 * SPAN_MS).contains(ms))
                .collect::<Vec<_>>();
            Ok((
                rows_at(&points).as_stream(),
                PromqlAnnotationCollector::default(),
            ))
        }
    }

    /// An executor that answers under another schema, as a table altered under a running
    /// statement does.
    struct AnotherSchemaExecutor;

    #[async_trait]
    impl WindowExecutor for AnotherSchemaExecutor {
        async fn execute_window_stream(
            &self,
            stmt: EvalStmt,
        ) -> server_error::Result<(SendableRecordBatchStream, PromqlAnnotationCollector)> {
            Ok((
                rows_with_another_schema(&stmt).as_stream(),
                PromqlAnnotationCollector::default(),
            ))
        }
    }

    /// A one-way signal from the async tail to a blocking sink: once set, every
    /// wait returns immediately.
    #[derive(Default)]
    struct StartSignal {
        started: std::sync::Mutex<bool>,
        wake: std::sync::Condvar,
    }

    impl StartSignal {
        fn signal(&self) {
            *self.started.lock().unwrap() = true;
            self.wake.notify_all();
        }

        fn wait(&self) {
            let deadline = Instant::now() + Duration::from_secs(30);
            let mut started = self.started.lock().unwrap();
            while !*started {
                let Some(remaining) = deadline.checked_duration_since(Instant::now()) else {
                    return;
                };
                let (guard, _) = self.wake.wait_timeout(started, remaining).unwrap();
                started = guard;
            }
        }
    }

    /// A sink that counts the batches merged into it and signals the first one.
    struct RecordingSink {
        merged: Arc<std::sync::atomic::AtomicUsize>,
        first_merged: Arc<tokio::sync::Notify>,
        /// When set, every merge waits until the tail window has started.
        wait_for_tail: Option<Arc<StartSignal>>,
    }

    impl PrometheusRangeBatchSink for RecordingSink {
        fn merge_batch(&self, _batch: RecordBatch) -> server_error::Result<()> {
            if let Some(signal) = &self.wait_for_tail {
                signal.wait();
            }
            self.merged
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            self.first_merged.notify_one();
            Ok(())
        }
    }

    /// A sink that holds every merge on `release` and signals when one reaches it.
    struct HeldPrefixSink {
        entered: Arc<tokio::sync::Notify>,
        release: Arc<StartSignal>,
        merged: Arc<std::sync::atomic::AtomicUsize>,
        discarded: Arc<std::sync::atomic::AtomicBool>,
        done: Arc<tokio::sync::Notify>,
    }

    impl PrometheusRangeBatchSink for HeldPrefixSink {
        fn merge_batch(&self, _batch: RecordBatch) -> server_error::Result<()> {
            self.entered.notify_one();
            self.release.wait();
            self.merged
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Ok(())
        }

        fn discard(&self) {
            self.discarded
                .store(true, std::sync::atomic::Ordering::SeqCst);
        }
    }

    impl Drop for HeldPrefixSink {
        fn drop(&mut self) {
            self.done.notify_one();
        }
    }

    /// Releases a held start signal even when a test unwinds.
    struct ReleaseOnDrop(Arc<StartSignal>);

    impl Drop for ReleaseOnDrop {
        fn drop(&mut self) {
            self.0.signal();
        }
    }

    /// An executor that signals its window started and waits until the test releases it.
    struct HeldTailExecutor {
        started: Arc<tokio::sync::Notify>,
        started_signal: Arc<StartSignal>,
        release: Arc<tokio::sync::Notify>,
        dropped: Arc<std::sync::atomic::AtomicBool>,
    }

    struct DropFlag(Arc<std::sync::atomic::AtomicBool>);

    impl Drop for DropFlag {
        fn drop(&mut self) {
            self.0.store(true, std::sync::atomic::Ordering::SeqCst);
        }
    }

    #[async_trait]
    impl WindowExecutor for HeldTailExecutor {
        async fn execute_window_stream(
            &self,
            stmt: EvalStmt,
        ) -> server_error::Result<(SendableRecordBatchStream, PromqlAnnotationCollector)> {
            let _drop = DropFlag(Arc::clone(&self.dropped));
            self.started_signal.signal();
            self.started.notify_one();
            self.release.notified().await;
            Ok((
                rows_of(&stmt).as_stream(),
                PromqlAnnotationCollector::default(),
            ))
        }
    }

    /// An executor that is pending on its first poll and fails on the next.
    struct SecondPollFailExecutor {
        polls: std::sync::atomic::AtomicUsize,
    }

    #[async_trait]
    impl WindowExecutor for SecondPollFailExecutor {
        async fn execute_window_stream(
            &self,
            _stmt: EvalStmt,
        ) -> server_error::Result<(SendableRecordBatchStream, PromqlAnnotationCollector)> {
            std::future::poll_fn(|cx| {
                if self.polls.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 0 {
                    cx.waker().wake_by_ref();
                    std::task::Poll::Pending
                } else {
                    std::task::Poll::Ready(())
                }
            })
            .await;
            Err(UnexpectedResultSnafu {
                reason: "the tail failed".to_string(),
            }
            .build())
        }
    }

    /// An executor whose tail streams one batch, then holds the final batch.
    struct HeldFinalBatchExecutor {
        final_polled: Arc<tokio::sync::Notify>,
        release: Arc<tokio::sync::Notify>,
    }

    #[async_trait]
    impl WindowExecutor for HeldFinalBatchExecutor {
        async fn execute_window_stream(
            &self,
            stmt: EvalStmt,
        ) -> server_error::Result<(SendableRecordBatchStream, PromqlAnnotationCollector)> {
            let points = grid_points(&stmt);
            let split = points.len() / 2;
            let first_batch = rows_at(&points[..split])
                .take()
                .pop()
                .expect("one first batch");
            let last_batch = rows_at(&points[split..])
                .take()
                .pop()
                .expect("one final batch");
            let schema = first_batch.schema.clone();
            let final_polled = Arc::clone(&self.final_polled);
            let release = Arc::clone(&self.release);
            let stream = futures::stream::unfold(
                (Some(first_batch), Some(last_batch)),
                move |(first, last)| {
                    let final_polled = Arc::clone(&final_polled);
                    let release = Arc::clone(&release);
                    async move {
                        match (first, last) {
                            (Some(batch), other) => Some((
                                Ok::<_, common_recordbatch::error::Error>(batch),
                                (None, other),
                            )),
                            (None, Some(batch)) => {
                                final_polled.notify_one();
                                release.notified().await;
                                Some((Ok(batch), (None, None)))
                            }
                            (None, None) => None,
                        }
                    }
                },
            );
            Ok((
                Box::pin(common_recordbatch::RecordBatchStreamWrapper::new(
                    schema,
                    Box::pin(stream),
                )),
                PromqlAnnotationCollector::default(),
            ))
        }
    }

    /// An executor that streams a valid tail batch and then a batch beyond its window.
    struct LateInvalidBatchExecutor;

    #[async_trait]
    impl WindowExecutor for LateInvalidBatchExecutor {
        async fn execute_window_stream(
            &self,
            stmt: EvalStmt,
        ) -> server_error::Result<(SendableRecordBatchStream, PromqlAnnotationCollector)> {
            let points = grid_points(&stmt);
            let split = points.len() / 2;
            let first = rows_at(&points[..split]);
            let mut invalid_points = points[split..].to_vec();
            invalid_points.push(points.last().copied().unwrap_or_default() + STEP_MS);
            let last = rows_at(&invalid_points);
            let schema = first.schema();
            let batches = first
                .take()
                .into_iter()
                .chain(last.take())
                .collect::<Vec<_>>();
            let rows = RecordBatches::try_new(schema, batches).expect("one schema");
            Ok((rows.as_stream(), PromqlAnnotationCollector::default()))
        }
    }

    /// A sink that waits for the tail to start and then rejects its batch, as a
    /// conversion failure does.
    struct FailingSink {
        tail_started: Arc<StartSignal>,
        discarded: Arc<std::sync::atomic::AtomicBool>,
    }

    impl PrometheusRangeBatchSink for FailingSink {
        fn merge_batch(&self, _batch: RecordBatch) -> server_error::Result<()> {
            self.tail_started.wait();
            Err(UnexpectedResultSnafu {
                reason: "the sink rejected the batch".to_string(),
            }
            .build())
        }

        fn discard(&self) {
            self.discarded
                .store(true, std::sync::atomic::Ordering::SeqCst);
        }
    }

    /// A sink that records merges and whether its partial response was discarded.
    struct DiscardingSink {
        merged: Arc<std::sync::atomic::AtomicUsize>,
        discarded: Arc<std::sync::atomic::AtomicBool>,
    }

    impl PrometheusRangeBatchSink for DiscardingSink {
        fn merge_batch(&self, _batch: RecordBatch) -> server_error::Result<()> {
            self.merged
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Ok(())
        }

        fn discard(&self) {
            self.discarded
                .store(true, std::sync::atomic::Ordering::SeqCst);
        }
    }

    /// A sink that accepts the first `accept` batches and rejects the rest.
    struct RejectAfterSink {
        accepted: std::sync::atomic::AtomicUsize,
        accept: usize,
        discarded: Arc<std::sync::atomic::AtomicBool>,
    }

    impl PrometheusRangeBatchSink for RejectAfterSink {
        fn merge_batch(&self, _batch: RecordBatch) -> server_error::Result<()> {
            let index = self
                .accepted
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            if index < self.accept {
                Ok(())
            } else {
                Err(UnexpectedResultSnafu {
                    reason: "the sink rejected the tail batch".to_string(),
                }
                .build())
            }
        }

        fn discard(&self) {
            self.discarded
                .store(true, std::sync::atomic::Ordering::SeqCst);
        }
    }

    async fn run<E: WindowExecutor + ?Sized>(
        executor: &E,
        cache: &PromqlRollupCache,
        stmt: &EvalStmt,
    ) -> server_error::Result<RangeOutcome> {
        // The wall clock is the real one and the tail is empty, so every point of a
        // historical statement is cacheable, and an entry is younger than the ttl unless a
        // test says otherwise.
        execute_range(
            executor,
            cache,
            identity(),
            stmt,
            SystemTime::now(),
            None,
            Arc::new(CancellationHandle::default()),
        )
        .await
    }

    fn merged(outcome: RangeOutcome) -> RecordBatches {
        match outcome {
            RangeOutcome::Merged { rows, .. } => rows,
            RangeOutcome::Sinked { .. } => panic!("the request used a sink"),
            RangeOutcome::Bypassed => panic!("the statement was expected to be spanned"),
        }
    }

    fn recorded(outcome: &RangeOutcome) -> CachedAnnotations {
        match outcome {
            RangeOutcome::Merged { annotations, .. } => annotations.clone(),
            RangeOutcome::Sinked { .. } => panic!("the request used a sink"),
            RangeOutcome::Bypassed => panic!("the statement was expected to be spanned"),
        }
    }

    #[tokio::test]
    async fn a_cold_request_is_read_once_and_published() {
        let cache = cache();
        // Nothing is resident at the request's first point, so the whole cacheable region is
        // the one read, and it is published under the span it covered: that entry is the
        // prefix the next request of this shape is served from.
        let stmt = stmt_from("cpu", HEAD_MS, 60, STEP_MS);
        let executor = RecordingExecutor::default();

        let rows = merged(run(&executor, &cache, &stmt).await.unwrap());

        assert_eq!(
            vec![(HEAD_MS, HEAD_MS + 59 * STEP_MS)],
            executor.windows(),
            "a cold request reads its whole region once"
        );
        assert_eq!(points_in(span(HEAD_MS, 60)), points(&rows));
        assert_eq!(0, cache.hit_count(), "nothing was served");
        assert_eq!(1, cache.entry_count(), "the read is the one entry");
        assert_eq!(
            Some(points_in(span(HEAD_MS, 60))),
            stored(&cache, span(HEAD_MS, 60)),
            "the entry holds every point the read answered"
        );
    }

    #[tokio::test]
    async fn a_cold_request_leaves_the_prefix_the_next_one_slides_over() {
        let cache = cache();
        let cold = stmt_from("cpu", HEAD_MS, 60, STEP_MS);
        merged(
            run(&RecordingExecutor::default(), &cache, &cold)
                .await
                .unwrap(),
        );
        assert_eq!(1, cache.entry_count());

        // The same window one point later: fifty-nine of its sixty points are the entry the
        // cold request published, and only the point past it is read.
        let sliding = stmt_from("cpu", HEAD_MS + STEP_MS, 60, STEP_MS);
        let executor = RecordingExecutor::default();
        let rows = merged(run(&executor, &cache, &sliding).await.unwrap());

        assert_eq!(
            vec![(HEAD_MS + 60 * STEP_MS, HEAD_MS + 60 * STEP_MS)],
            executor.windows(),
            "only the point past the filled prefix reaches the executor"
        );
        assert_eq!(
            (1..61)
                .map(|index| HEAD_MS + index * STEP_MS)
                .collect::<Vec<_>>(),
            points(&rows)
        );
        assert_eq!(1, cache.hit_count(), "the cold request's entry was served");
    }

    #[tokio::test]
    async fn a_hit_reuses_the_payload_of_the_span_it_serves() {
        let cache = cache();
        fill(&cache, span(HEAD_MS, 40));

        // The same window one span later is answered by the part of the resident span it
        // shares, which is what a sliding dashboard does, and the points past it are the
        // one read.
        let sliding = stmt_from("cpu", HEAD_MS + SPAN_MS, 40, STEP_MS);
        let sliding_executor = RecordingExecutor::default();
        let slid = merged(run(&sliding_executor, &cache, &sliding).await.unwrap());

        assert_eq!(
            vec![(HEAD_MS + 40 * STEP_MS, HEAD_MS + 59 * STEP_MS)],
            sliding_executor.windows(),
            "only the part the resident span does not answer reaches the executor"
        );
        assert_eq!(
            (20..60)
                .map(|index| HEAD_MS + index * STEP_MS)
                .collect::<Vec<_>>(),
            points(&slid),
            "the request answers every point it asked for, in time order"
        );
        assert_eq!(1, cache.hit_count(), "one resident span was served");
        assert_eq!(
            1,
            cache.entry_count(),
            "the read past the span was appended to it"
        );
        assert_eq!(
            Some(points_in(span(HEAD_MS, 60))),
            stored(&cache, span(HEAD_MS, 60)),
            "the one entry holds the resident span and the read that extended it"
        );
    }

    #[test]
    fn a_millisecond_slice_keeps_the_rows_inside_its_span_in_order() {
        // A stored span holds the rows a read answered: they need not be sorted and a point
        // may repeat, so the mask keeps the read's order and every row of a repeated instant.
        let span = TimeChunk::new(HEAD_MS, HEAD_MS + 5 * STEP_MS);
        let rows = rows_at(&[
            HEAD_MS + 3 * STEP_MS,
            HEAD_MS,
            HEAD_MS + 5 * STEP_MS,
            -STEP_MS,
            HEAD_MS + STEP_MS,
            HEAD_MS + 3 * STEP_MS,
            HEAD_MS - 1,
            HEAD_MS + 4 * STEP_MS,
        ]);

        let sliced = slice_span(&rows, span).unwrap();
        assert_eq!(
            vec![
                HEAD_MS + 3 * STEP_MS,
                HEAD_MS,
                HEAD_MS + STEP_MS,
                HEAD_MS + 3 * STEP_MS,
                HEAD_MS + 4 * STEP_MS,
            ],
            points(&sliced),
            "a partial slice keeps the rows of its span in the order they were read"
        );
        assert_eq!(rows.schema().arrow_schema(), sliced.schema().arrow_schema());
    }

    #[test]
    fn a_column_that_is_not_millisecond_or_holds_nulls_takes_the_slow_path() {
        let micros = TimestampMicrosecondArray::from(vec![HEAD_MS * 1_000]);
        assert!(millisecond_values(&micros).is_none());
        let nullable = TimestampMillisecondArray::from_iter([Some(HEAD_MS), None]);
        assert!(millisecond_values(&nullable).is_none());
    }

    #[test]
    fn a_row_without_a_timestamp_is_still_an_error() {
        // A column with a null takes the generic branch, which decodes one row at a time: a row
        // without a timestamp is a broken result rather than a row outside the span.
        let schema = Arc::new(Schema::new(vec![
            ColumnSchema::new(
                "greptime_timestamp",
                ConcreteDataType::timestamp_millisecond_datatype(),
                true,
            ),
            ColumnSchema::new("point", ConcreteDataType::int64_datatype(), false),
        ]));
        let columns: Vec<VectorRef> = vec![
            Arc::new(TimestampMillisecondVector::from(vec![Some(HEAD_MS), None])),
            Arc::new(Int64Vector::from_vec(vec![HEAD_MS, HEAD_MS + STEP_MS])),
        ];
        let rows = RecordBatches::try_new(
            schema.clone(),
            vec![RecordBatch::new(schema, columns).unwrap()],
        )
        .unwrap();
        let span = TimeChunk::new(HEAD_MS, HEAD_MS + 2 * STEP_MS);

        let Err(outside) = rows_outside(&rows, span) else {
            panic!("a row without a timestamp is an error");
        };
        assert!(
            outside.to_string().contains("without a timestamp"),
            "the error names the broken row: {outside}"
        );
        let Err(sliced) = slice_span(&rows, span) else {
            panic!("a row without a timestamp is an error");
        };
        assert!(
            sliced.to_string().contains("without a timestamp"),
            "the error names the broken row: {sliced}"
        );
    }

    #[tokio::test]
    async fn a_whole_span_hit_serves_the_stored_batches() {
        let cache = cache();
        let resident = span(HEAD_MS, SPAN_STEPS);
        fill(&cache, resident);
        let fill = resident_fill(&cache, &identity(), resident);
        let resident_rows: &RecordBatches = &fill.rows;
        // Whether the result holds the payload's own batches rather than copies of their
        // buffers.
        let shares = |served: &RecordBatches, stored: &RecordBatches| {
            let served = served.iter().next().expect("the result holds a batch");
            let stored = stored.iter().next().expect("the payload holds a batch");
            Arc::ptr_eq(
                served.df_record_batch().column(0),
                stored.df_record_batch().column(0),
            )
        };

        // A request of the entry's own bounds serves it whole: nothing is cut out of it, so
        // its batches are handed out as they are.
        let exact = stmt_from("cpu", HEAD_MS, SPAN_STEPS as u64, STEP_MS);
        let served = merged(run(&ForbiddenExecutor, &cache, &exact).await.unwrap());
        assert_eq!(points(resident_rows), points(&served));
        assert!(
            shares(&served, resident_rows),
            "an exact hit re-slices nothing: it serves the stored batches"
        );

        // A sub-span of the entry is answered with the rows its slice holds, which no stored
        // batch can stand in for.
        let partial = stmt_from("cpu", HEAD_MS + 10 * STEP_MS, 10, STEP_MS);
        let served = merged(run(&ForbiddenExecutor, &cache, &partial).await.unwrap());
        assert_eq!(
            (10..20)
                .map(|index| HEAD_MS + index * STEP_MS)
                .collect::<Vec<_>>(),
            points(&served)
        );
        assert!(
            !shares(&served, resident_rows),
            "a partial hit filters the rows outside its slice"
        );
        assert_eq!(2, cache.hit_count());
    }

    #[tokio::test]
    async fn a_published_span_holds_one_batch() {
        let cache = cache();
        fill(&cache, span(HEAD_MS, SPAN_STEPS));
        // The read answers twenty batches for the twenty points past the prefix. What a hit
        // assembles is what is published, so the span is stored as one batch.
        let stmt = stmt_from("cpu", HEAD_MS, 40, STEP_MS);

        let rows = merged(run(&PerPointBatchExecutor, &cache, &stmt).await.unwrap());

        assert_eq!(points_in(span(HEAD_MS, 40)), points(&rows));
        assert_eq!(
            Some(points_in(span(HEAD_MS + SPAN_MS, 20))),
            stored(&cache, span(HEAD_MS + SPAN_MS, 20)),
            "the read of twenty batches is published as one"
        );
    }

    #[tokio::test]
    async fn an_edge_is_stored_as_the_span_it_read() {
        let cache = cache();
        fill(&cache, span(HEAD_MS, SPAN_STEPS));
        let stmt = stmt_from("cpu", HEAD_MS, 42, STEP_MS);
        let executor = RecordingExecutor::default();

        let rows = merged(run(&executor, &cache, &stmt).await.unwrap());

        assert_eq!(
            vec![(HEAD_MS + SPAN_MS, HEAD_MS + 41 * STEP_MS)],
            executor.windows(),
            "the points past the prefix are one window"
        );
        assert_eq!(
            Some(points_in(span(HEAD_MS + SPAN_MS, 22))),
            stored(&cache, span(HEAD_MS + SPAN_MS, 22)),
            "the edge that was read is the entry, unaligned end included"
        );
        assert_eq!(1, cache.entry_count());
        // The merged rows are in time order and hold every point once.
        assert_eq!(
            (0..42)
                .map(|index| HEAD_MS + index * STEP_MS)
                .collect::<Vec<_>>(),
            points(&rows)
        );
    }

    #[tokio::test]
    async fn the_tail_is_executed_directly_on_every_request() {
        let cache = cache();
        fill(&cache, span(HEAD_MS, SPAN_STEPS));
        let stmt = stmt_from("cpu", HEAD_MS, 40, STEP_MS);
        // The wall clock sits inside the coverage, so the last points are in the tail and
        // may not be cached however often they are asked for: only the part before the
        // cutoff is cacheable.
        let now = at(HEAD_MS + SPAN_MS);
        let expected = (0..40)
            .map(|index| HEAD_MS + index * STEP_MS)
            .collect::<Vec<_>>();
        for _ in 0..2 {
            let executor = RecordingExecutor::default();
            let rows = merged(
                execute_range(
                    &executor,
                    &cache,
                    identity(),
                    &stmt,
                    now,
                    None,
                    Arc::new(CancellationHandle::default()),
                )
                .await
                .unwrap(),
            );
            assert_eq!(expected, points(&rows));
            assert_eq!(
                vec![(HEAD_MS + SPAN_MS, HEAD_MS + 39 * STEP_MS)],
                executor.windows(),
                "the tail is read on every request and the prefix on none"
            );
        }
        // The prefix served both requests; the tail is never an entry.
        assert_eq!(1, cache.entry_count());
        assert_eq!(2, cache.hit_count());
    }

    #[tokio::test]
    async fn a_read_past_the_prefix_stores_only_the_points_before_the_cutoff() {
        let cache = cache();
        fill(&cache, span(HEAD_MS, SPAN_STEPS));
        // Forty points, and the cutoff sits five points past the prefix: the one read covers
        // the rest of the cacheable region and the whole tail, and only its older part is
        // published.
        let stmt = stmt_from("cpu", HEAD_MS, 40, STEP_MS);
        let now = at(HEAD_MS + 25 * STEP_MS);

        let executor = RecordingExecutor::default();
        merged(
            execute_range(
                &executor,
                &cache,
                identity(),
                &stmt,
                now,
                None,
                Arc::new(CancellationHandle::default()),
            )
            .await
            .unwrap(),
        );
        assert_eq!(
            vec![(HEAD_MS + SPAN_MS, HEAD_MS + 39 * STEP_MS)],
            executor.windows(),
            "the rest of the request is one read"
        );
        assert_eq!(
            Some(
                (20..25)
                    .map(|index| HEAD_MS + index * STEP_MS)
                    .collect::<Vec<_>>()
            ),
            stored(&cache, span(HEAD_MS + SPAN_MS, 5)),
            "the points past the cutoff are not stored"
        );
        assert_eq!(1, cache.entry_count(), "and nothing else is new");
    }

    #[tokio::test]
    async fn a_failing_read_publishes_nothing() {
        let cache = cache();
        fill(&cache, span(HEAD_MS, SPAN_STEPS));
        let stmt = stmt_from("cpu", HEAD_MS, 40, STEP_MS);
        // The one read fails, so nothing was consumed and nothing may be offered as a result
        // or as an entry.
        let failing = RecordingExecutor::failing();
        assert!(run(&failing, &cache, &stmt).await.is_err());
        assert_eq!(1, cache.entry_count(), "the failed read published nothing");
        assert_eq!(stored(&cache, span(HEAD_MS + SPAN_MS, 20)), None);
    }

    #[tokio::test]
    async fn a_read_of_another_schema_bypasses_the_cache() {
        let cache = cache();
        fill(&cache, span(HEAD_MS, SPAN_STEPS));
        // The read past the prefix ran after the table's schema changed, so its rows cannot
        // be concatenated with the prefix's: the request runs its original plan instead of
        // answering with a merge no plan produced.
        let stmt = stmt_from("cpu", HEAD_MS, 42, STEP_MS);
        assert!(
            matches!(
                run(&AnotherSchemaExecutor, &cache, &stmt).await.unwrap(),
                RangeOutcome::Bypassed
            ),
            "a read of another schema bypasses the cache instead of merging"
        );
        assert_eq!(
            1,
            cache.entry_count(),
            "a request that bypasses publishes nothing"
        );
    }

    #[tokio::test]
    async fn a_short_request_inside_a_resident_span_executes_nothing() {
        let cache = cache();
        fill(&cache, span(HEAD_MS, 40));

        // A five-point request inside the resident span is answered by a slice of it.
        let narrow = stmt_from("cpu", HEAD_MS + 7 * STEP_MS, 5, STEP_MS);
        let rows = merged(run(&ForbiddenExecutor, &cache, &narrow).await.unwrap());

        assert_eq!(
            (7..12)
                .map(|index| HEAD_MS + index * STEP_MS)
                .collect::<Vec<_>>(),
            points(&rows)
        );
        assert_eq!(1, cache.hit_count());
        assert_eq!(1, cache.entry_count(), "a hit stores nothing new");
    }

    #[tokio::test]
    async fn a_request_before_the_resident_span_reads_once_and_prepends() {
        let cache = cache();
        fill(&cache, span(HEAD_MS + 20 * STEP_MS, 40));
        // The resident span starts after the request's last point, so the cache answers
        // nothing of it: the whole region is one read, and what it stores abuts the resident
        // span, which makes it a prepend rather than a replacement.
        let stmt = stmt_from("cpu", HEAD_MS, 20, STEP_MS);
        let executor = RecordingExecutor::default();

        let rows = merged(run(&executor, &cache, &stmt).await.unwrap());

        assert_eq!(
            vec![(HEAD_MS, HEAD_MS + 19 * STEP_MS)],
            executor.windows(),
            "the whole region is one read"
        );
        assert_eq!(points_in(span(HEAD_MS, 20)), points(&rows));
        assert_eq!(0, cache.hit_count(), "nothing of it was resident");
        assert_eq!(
            1,
            cache.entry_count(),
            "the read prepended to the resident span instead of publishing beside it"
        );
        assert_eq!(
            Some(points_in(span(HEAD_MS, 60))),
            stored(&cache, span(HEAD_MS, 60)),
            "one entry holds the read and the span it abuts"
        );

        // The wider span answers the request that needed two spans before.
        let wider = stmt_from("cpu", HEAD_MS, 60, STEP_MS);
        let rows = merged(run(&ForbiddenExecutor, &cache, &wider).await.unwrap());
        assert_eq!(points_in(span(HEAD_MS, 60)), points(&rows));
        assert_eq!(2, cache.hit_count(), "both fills of the entry were served");
    }

    #[tokio::test]
    async fn a_request_before_a_gap_does_not_evict_the_live_span() {
        let cache = cache();
        let executor = RecordingExecutor::default();
        let at_step = |index: i64| HEAD_MS + index * STEP_MS;
        // One viewer slides a live window while another views an older window the live span
        // does not reach, on the same dashboard panel.
        let live = |slide: i64| stmt_from("cpu", at_step(100 + slide), 60, STEP_MS);
        let older = stmt_from("cpu", HEAD_MS, 20, STEP_MS);

        merged(run(&executor, &cache, &live(0)).await.unwrap());
        for slide in 1..=2 {
            let rows = merged(run(&executor, &cache, &older).await.unwrap());
            assert_eq!((0..20).map(at_step).collect::<Vec<_>>(), points(&rows));
            let rows = merged(run(&executor, &cache, &live(slide)).await.unwrap());
            assert_eq!(
                (100 + slide..160 + slide).map(at_step).collect::<Vec<_>>(),
                points(&rows)
            );
        }

        assert_eq!(
            vec![
                (at_step(100), at_step(159)),
                (HEAD_MS, at_step(19)),
                (at_step(160), at_step(160)),
                (HEAD_MS, at_step(19)),
                (at_step(161), at_step(161)),
            ],
            executor.windows(),
            "every live slide reads only its new point; the older window is read whole each time"
        );
    }

    #[tokio::test]
    async fn a_non_windowable_statement_bypasses_the_cache() {
        let cache = cache();
        // A selector offset makes the statement not windowable.
        let stmt = stmt_from("cpu offset 1m", HEAD_MS, 10, STEP_MS);

        assert!(matches!(
            run(&ForbiddenExecutor, &cache, &stmt).await.unwrap(),
            RangeOutcome::Bypassed
        ));
        assert_eq!(0, cache.entry_count());
    }

    #[tokio::test]
    async fn a_coverage_inside_the_tail_bypasses_the_cache() {
        let cache = cache();
        // Every point is at or after the cutoff, so nothing may be stored and the request is
        // the caller's own plan.
        let stmt = stmt_from("cpu", HEAD_MS, 19, STEP_MS);

        assert!(matches!(
            execute_range(
                &ForbiddenExecutor,
                &cache,
                identity(),
                &stmt,
                at(HEAD_MS - STEP_MS),
                None,
                Arc::new(CancellationHandle::default()),
            )
            .await
            .unwrap(),
            RangeOutcome::Bypassed
        ));
        assert_eq!(0, cache.entry_count());
    }

    #[tokio::test]
    async fn a_request_of_another_identity_is_not_served() {
        let cache = cache();
        fill(&cache, span(HEAD_MS, 40));
        assert_eq!(1, cache.entry_count());

        // The same series set on another step is another identity, so its spans are never
        // looked up in this one's: it is a cold request of its own identity.
        let stepped = stmt_from("cpu", HEAD_MS, 40, 2 * STEP_MS);
        let mut stepped_identity = identity();
        stepped_identity.step_ms = 2 * STEP_MS;
        let executor = RecordingExecutor::default();
        merged(
            execute_range(
                &executor,
                &cache,
                stepped_identity,
                &stepped,
                SystemTime::now(),
                None,
                Arc::new(CancellationHandle::default()),
            )
            .await
            .unwrap(),
        );
        assert_eq!(1, executor.windows().len(), "the other grid was read once");
        assert_eq!(0, cache.hit_count(), "nothing was served across identities");

        // A query that selects other series is another identity as well.
        let other = stmt_from("cpu{code=\"500\"}", HEAD_MS, 40, STEP_MS);
        let executor = RecordingExecutor::default();
        merged(
            execute_range(
                &executor,
                &cache,
                identity_of("rate(cpu{code=\"500\"}[5m])"),
                &other,
                SystemTime::now(),
                None,
                Arc::new(CancellationHandle::default()),
            )
            .await
            .unwrap(),
        );
        assert_eq!(
            1,
            executor.windows().len(),
            "the other series were read once"
        );
        assert_eq!(
            0,
            cache.hit_count(),
            "and served nothing of this identity's"
        );
        assert_eq!(
            3,
            cache.entry_count(),
            "each identity published its own span"
        );
    }

    #[tokio::test]
    async fn an_annotated_read_is_reported_but_never_published() {
        let cache = cache();
        fill(&cache, span(HEAD_MS, SPAN_STEPS));
        let stmt = stmt_from("cpu", HEAD_MS, 40, STEP_MS);
        let warning = "encountered a mix of float and native histogram samples";

        // The read past the prefix records the warning. The request that ran it reports the
        // message, and the read is not published: a message belongs to the window that
        // produced it, not to the points it stored.
        let annotated = RecordingExecutor::warning(warning);
        let cold = run(&annotated, &cache, &stmt).await.unwrap();
        assert_eq!(vec![warning.to_string()], recorded(&cold).warnings());
        assert_eq!(
            vec![(HEAD_MS + SPAN_MS, HEAD_MS + 39 * STEP_MS)],
            annotated.windows(),
            "the read past the prefix is the one that recorded the warning"
        );
        assert_eq!(
            1,
            cache.entry_count(),
            "the read that recorded a message published nothing"
        );
        assert_eq!(None, stored(&cache, span(HEAD_MS + SPAN_MS, 20)));

        // A lookup of the span that read covered misses, so the next request reads it again
        // instead of reporting a warning of a window it did not run.
        let again = RecordingExecutor::warning(warning);
        let warm = run(&again, &cache, &stmt).await.unwrap();
        assert_eq!(
            vec![(HEAD_MS + SPAN_MS, HEAD_MS + 39 * STEP_MS)],
            again.windows(),
            "the span the annotated read covered is read again"
        );
        assert_eq!(vec![warning.to_string()], recorded(&warm).warnings());
        let warm_points = points(&merged(warm));
        assert_eq!(points(&merged(cold)), warm_points);
        assert_eq!(
            2,
            cache.hit_count(),
            "each request served the prefix and read the rest"
        );

        // A read that recorded nothing is published, and the request after it is served.
        let silent = stmt_from("cpu", HEAD_MS, 40, STEP_MS);
        let filled = run(&RecordingExecutor::default(), &cache, &silent)
            .await
            .unwrap();
        assert!(recorded(&filled).is_empty());
        assert_eq!(warm_points, points(&merged(filled)));
        assert_eq!(
            Some(points_in(span(HEAD_MS + SPAN_MS, 20))),
            stored(&cache, span(HEAD_MS + SPAN_MS, 20)),
            "the silent read published the span it covered"
        );
        let served = merged(run(&ForbiddenExecutor, &cache, &silent).await.unwrap());
        assert_eq!(points_in(span(HEAD_MS, 40)), points(&served));
        assert_eq!(5, cache.hit_count(), "the silent fill is served whole");
    }

    #[tokio::test]
    async fn an_annotated_sinked_read_is_reported_but_never_published() {
        let cache = cache();
        let stmt = stmt_from("cpu", HEAD_MS, 40, STEP_MS);
        let warning = "encountered a mix of float and native histogram samples";
        let merged = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let sink: PrometheusRangeBatchSinkRef = Arc::new(RecordingSink {
            merged: Arc::clone(&merged),
            first_merged: Arc::new(tokio::sync::Notify::new()),
            wait_for_tail: None,
        });
        let annotated = RecordingExecutor::warning(warning);

        let outcome = execute_range(
            &annotated,
            &cache,
            identity(),
            &stmt,
            SystemTime::now(),
            Some(&sink),
            Arc::new(CancellationHandle::default()),
        )
        .await
        .unwrap();

        let RangeOutcome::Sinked { annotations } = outcome else {
            panic!("the request used a sink");
        };
        assert_eq!(vec![warning.to_string()], annotations.warnings());
        assert_eq!(
            vec![(HEAD_MS, HEAD_MS + 39 * STEP_MS)],
            annotated.windows(),
            "the read that recorded the warning covered the rest of the request"
        );
        assert_eq!(
            1,
            merged.load(std::sync::atomic::Ordering::SeqCst),
            "the warned read reached the sink"
        );
        assert_eq!(
            0,
            cache.entry_count(),
            "the sinked read that recorded a message published nothing"
        );
        assert_eq!(
            None,
            stored(&cache, span(HEAD_MS, 40)),
            "the span the annotated sinked read covered is not cached"
        );
    }

    #[test]
    fn a_read_over_the_byte_budget_does_not_fit() {
        // The bytes one span is charged, measured on a cache big enough to keep it.
        let measured = cache();
        fill(&measured, span(HEAD_MS, SPAN_STEPS));
        let per_span = measured.byte_count();

        // A budget one byte short of that span refuses the same payload, while the cache that
        // can hold it accepts it.
        let tiny =
            PromqlRollupCacheConfig::new(per_span - 1, Duration::ZERO, Duration::from_secs(3_600))
                .expect("the test configuration is valid");
        let budgeted = PromqlRollupCache::new(tiny);
        let test_identity = Arc::new(identity());
        let resident = span(HEAD_MS, SPAN_STEPS);
        let fill = Fill::new(resident, rows_in(resident));
        assert!(
            !budgeted.payload_fits(&test_identity, &fill),
            "a span charged more than the budget does not fit it"
        );
        assert!(measured.payload_fits(&test_identity, &fill));
    }

    #[tokio::test]
    async fn an_empty_read_is_stored_as_the_complete_answer_it_is() {
        let cache = cache();
        fill(&cache, span(HEAD_MS, SPAN_STEPS));
        // The read answers nothing for the twenty points it holds in the middle: it is still
        // read to the end, so their absence is part of the answer and of the entry.
        let stmt = stmt_from("cpu", HEAD_MS, 60, STEP_MS);
        let expected = (0..60)
            .map(|index| HEAD_MS + index * STEP_MS)
            .filter(|ms| !(HEAD_MS + SPAN_MS..HEAD_MS + 2 * SPAN_MS).contains(ms))
            .collect::<Vec<_>>();

        let cold = merged(run(&EmptyMiddleSpanExecutor, &cache, &stmt).await.unwrap());
        assert_eq!(expected, points(&cold));
        assert_eq!(
            1,
            cache.entry_count(),
            "the read that answered no rows for its middle extended the entry anyway"
        );

        // The warm request executes nothing at all, the points without rows included.
        let hits_before = cache.hit_count();
        let warm = merged(run(&ForbiddenExecutor, &cache, &stmt).await.unwrap());
        assert_eq!(expected, points(&warm));
        assert_eq!(
            hits_before + 2,
            cache.hit_count(),
            "both resident spans were served"
        );

        // A request for the points the read answered nothing for is answered from the entry,
        // under the schema of the read rather than as a batch without columns.
        let empty = stmt_from("cpu", HEAD_MS + SPAN_MS, SPAN_STEPS as u64, STEP_MS);
        let rows = merged(run(&ForbiddenExecutor, &cache, &empty).await.unwrap());
        assert!(points(&rows).is_empty());
        assert_eq!(
            rows_of(&empty).schema().arrow_schema(),
            rows.schema().arrow_schema(),
            "an empty span answers with the schema of the read behind it"
        );
    }

    #[test]
    fn a_nocache_hint_of_false_leaves_the_cache_on() {
        let ctx = |value: &str| {
            Arc::new(
                session::context::QueryContextBuilder::default()
                    .set_extension(
                        session::hints::PROMQL_ROLLUP_CACHE_NOCACHE.to_string(),
                        value.to_string(),
                    )
                    .build(),
            )
        };
        // The hint channel carries whatever the client sent, so only a value that says
        // "set" may bypass.
        for value in ["false", "0", "False"] {
            assert!(
                !rollup_cache_bypassed(&ctx(value)),
                "{value:?} must leave the cache on"
            );
        }
        for value in ["true", "TRUE", "1", ""] {
            assert!(rollup_cache_bypassed(&ctx(value)), "{value:?} must bypass");
        }
        assert!(
            !rollup_cache_bypassed(&Arc::new(
                session::context::QueryContextBuilder::default().build()
            )),
            "a request without the hint does not bypass"
        );
    }

    #[tokio::test]
    async fn two_adjacent_resident_spans_join_into_one_prefix() {
        let cache = cache();
        // Two adjacent resident spans, the second of them a single point: nothing about a
        // span key needs a minimum width, and the two are contiguous.
        fill(&cache, span(HEAD_MS, SPAN_STEPS));
        fill(&cache, span(HEAD_MS + SPAN_MS, 1));
        assert_eq!(1, cache.entry_count(), "the two fills are one entry");

        // The request starts one point into the first span and ends one point past the
        // second: one point is left over, and it is the only read.
        let stmt = stmt_from("cpu", HEAD_MS + STEP_MS, SPAN_STEPS as u64 + 2, STEP_MS);
        let executor = RecordingExecutor::default();
        let rows = merged(run(&executor, &cache, &stmt).await.unwrap());

        assert_eq!(
            vec![(HEAD_MS + 21 * STEP_MS, HEAD_MS + 22 * STEP_MS)],
            executor.windows(),
            "only the two points both resident spans leave out reach the executor"
        );
        assert_eq!(
            1,
            cache.entry_count(),
            "the read joined the entry, and the merged answer is not a fill"
        );
        assert_eq!(
            2,
            cache.hit_count(),
            "both resident spans contributed a slice"
        );
        assert_eq!(
            (0..SPAN_STEPS + 2)
                .map(|index| HEAD_MS + (index + 1) * STEP_MS)
                .collect::<Vec<_>>(),
            points(&rows)
        );
    }

    #[tokio::test]
    async fn another_phase_of_the_same_grid_is_never_served() {
        let cache = cache();
        fill(&cache, span(HEAD_MS, 40));

        // The same step half a step later keys another phase, so it is a cold request.
        let shifted = stmt_from("cpu", HEAD_MS + STEP_MS / 2, 40, STEP_MS);
        let executor = RecordingExecutor::default();
        merged(run(&executor, &cache, &shifted).await.unwrap());

        assert_eq!(1, executor.windows().len(), "the other phase was read once");
        assert_eq!(0, cache.hit_count(), "no span crosses a phase");
        assert_eq!(2, cache.entry_count(), "the read published its own phase");
    }

    #[tokio::test]
    async fn rows_outside_their_window_are_never_published() {
        let cache = cache();
        fill(&cache, span(HEAD_MS, SPAN_STEPS));
        let stmt = stmt_from("cpu", HEAD_MS, 40, STEP_MS);

        let outcome = run(&StrayRowExecutor, &cache, &stmt).await.unwrap();

        assert!(
            matches!(outcome, RangeOutcome::Bypassed),
            "a window whose rows leave it bypasses the cache"
        );
        assert_eq!(1, cache.entry_count(), "nothing of it is published");
    }

    #[test]
    fn concurrent_publishes_of_adjacent_spans_leave_one_entry() {
        let cache = Arc::new(cache());
        let first = span(HEAD_MS, SPAN_STEPS);
        let second = span(HEAD_MS + SPAN_MS, SPAN_STEPS);

        // Two writers of one request shape and grid reach the cache at the same time, each with
        // its own span. The merge runs under moka's per-key lock, so the two serialize and the
        // later one extends the entry the earlier one filled, whichever order they arrive in.
        let mut handles = Vec::new();
        for writer in [first, second] {
            let cache = Arc::clone(&cache);
            handles.push(std::thread::spawn(move || fill(&cache, writer)));
        }
        for handle in handles {
            handle.join().expect("the writer thread finished");
        }

        assert_eq!(1, cache.entry_count(), "the two writes are one entry");
        let both = span(HEAD_MS, 2 * SPAN_STEPS);
        let fills = resident(&cache, &identity(), both);
        assert_eq!(2, fills.len(), "the entry holds both adjacent fills");
        assert_eq!(first, fills[0].span, "the earlier span comes first");
        assert_eq!(second, fills[1].span, "the later span comes second");
        assert_eq!(points_in(first), points(&fills[0].rows));
        assert_eq!(points_in(second), points(&fills[1].rows));
        assert_eq!(
            Some(points_in(both)),
            stored(&cache, both),
            "and a request over both is served every point in time order"
        );
    }

    #[tokio::test]
    async fn the_cached_prefix_merges_into_the_sink_while_the_tail_is_held() {
        let cache = Arc::new(cache());
        fill(&cache, span(HEAD_MS, SPAN_STEPS));
        let stmt = stmt_from("cpu", HEAD_MS, 40, STEP_MS);
        let now = at(HEAD_MS + 25 * STEP_MS);
        let started = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        let started_signal = Arc::new(StartSignal::default());
        let executor = HeldTailExecutor {
            started: Arc::clone(&started),
            started_signal: Arc::clone(&started_signal),
            release: Arc::clone(&release),
            dropped: Arc::new(std::sync::atomic::AtomicBool::new(false)),
        };
        let merged = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let first_merged = Arc::new(tokio::sync::Notify::new());
        let sink: PrometheusRangeBatchSinkRef = Arc::new(RecordingSink {
            merged: Arc::clone(&merged),
            first_merged: Arc::clone(&first_merged),
            wait_for_tail: Some(started_signal),
        });
        let run_cache = Arc::clone(&cache);
        let task = tokio::spawn(async move {
            execute_range(
                &executor,
                &run_cache,
                identity(),
                &stmt,
                now,
                Some(&sink),
                Arc::new(CancellationHandle::default()),
            )
            .await
        });

        tokio::time::timeout(Duration::from_secs(5), started.notified())
            .await
            .expect("the tail started");
        tokio::time::timeout(Duration::from_secs(5), first_merged.notified())
            .await
            .expect("the cached prefix merged while the tail was held");
        assert_eq!(
            1,
            merged.load(std::sync::atomic::Ordering::SeqCst),
            "only the cached prefix reached the sink while the tail is incomplete"
        );

        release.notify_one();
        let outcome = task.await.expect("the range execution finished").unwrap();
        assert!(matches!(outcome, RangeOutcome::Sinked { .. }));
        assert_eq!(
            2,
            merged.load(std::sync::atomic::Ordering::SeqCst),
            "the verified tail joined the prefix in the sink"
        );
        assert_eq!(
            Some(points_in(span(HEAD_MS + SPAN_MS, 5))),
            stored(&cache, span(HEAD_MS + SPAN_MS, 5)),
            "the tail published only after its merge succeeded"
        );
    }

    #[tokio::test]
    async fn a_failed_prefix_returns_and_drops_a_pending_tail() {
        let cache = cache();
        fill(&cache, span(HEAD_MS, SPAN_STEPS));
        let stmt = stmt_from("cpu", HEAD_MS, 40, STEP_MS);
        let now = at(HEAD_MS + 25 * STEP_MS);
        let started = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        let dropped = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let started_signal = Arc::new(StartSignal::default());
        let executor = HeldTailExecutor {
            started,
            started_signal: Arc::clone(&started_signal),
            release,
            dropped: Arc::clone(&dropped),
        };
        let discarded = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let sink: PrometheusRangeBatchSinkRef = Arc::new(FailingSink {
            tail_started: started_signal,
            discarded: Arc::clone(&discarded),
        });

        let outcome = tokio::time::timeout(
            Duration::from_secs(5),
            execute_range(
                &executor,
                &cache,
                identity(),
                &stmt,
                now,
                Some(&sink),
                Arc::new(CancellationHandle::default()),
            ),
        )
        .await
        .expect("a failed prefix must not wait for a pending tail");

        assert!(outcome.is_err(), "the conversion failure is returned");
        assert!(
            dropped.load(std::sync::atomic::Ordering::SeqCst),
            "the pending tail future was dropped"
        );
        assert!(
            !discarded.load(std::sync::atomic::Ordering::SeqCst),
            "a failed request leaves the partial response to the caller to drop"
        );
        assert_eq!(0, cache.hit_count(), "a failed prefix counts no hit");
        assert_eq!(1, cache.entry_count(), "a failed request publishes nothing");
        assert_eq!(
            None,
            stored(&cache, span(HEAD_MS + SPAN_MS, 5)),
            "a failed request publishes no coverage"
        );
    }

    #[tokio::test]
    async fn cancelling_a_ready_tail_while_the_prefix_is_held_returns_cancelled() {
        let cache = cache();
        fill(&cache, span(HEAD_MS, SPAN_STEPS));
        let stmt = stmt_from("cpu", HEAD_MS, 40, STEP_MS);
        let now = at(HEAD_MS + 25 * STEP_MS);
        let handle = Arc::new(CancellationHandle::default());
        let release = Arc::new(StartSignal::default());
        let _release = ReleaseOnDrop(Arc::clone(&release));
        let merged = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let sink: PrometheusRangeBatchSinkRef = Arc::new(RecordingSink {
            merged: Arc::clone(&merged),
            first_merged: Arc::new(tokio::sync::Notify::new()),
            wait_for_tail: Some(Arc::clone(&release)),
        });
        let executor = RecordingExecutor::default();

        let outcome = {
            let mut run = Box::pin(execute_range(
                &executor,
                &cache,
                identity(),
                &stmt,
                now,
                Some(&sink),
                Arc::clone(&handle),
            ));

            assert!(futures::poll!(run.as_mut()).is_pending());
            assert_eq!(
                vec![(HEAD_MS + SPAN_MS, HEAD_MS + 39 * STEP_MS)],
                executor.windows(),
                "the tail ran and its first batch is ready on the first poll"
            );

            handle.cancel();
            futures::poll!(run.as_mut())
        };

        let error = match outcome {
            std::task::Poll::Ready(Err(error)) => error,
            other => {
                panic!("cancellation must return before the held prefix is released: {other:?}")
            }
        };
        assert!(
            matches!(&error, server_error::Error::Cancelled { .. }),
            "cancellation returns the cancelled error: {error}"
        );
        assert_eq!(
            0,
            merged.load(std::sync::atomic::Ordering::SeqCst),
            "the held prefix merged nothing before the cancellation returned"
        );
    }

    #[tokio::test]
    async fn a_failed_tail_returns_before_the_held_prefix_and_stops_it() {
        let cache = cache();
        let prefix_span = span(HEAD_MS, SPAN_STEPS);
        let points = points_in(prefix_span);
        let first = rows_at(&points[..10]);
        let second = rows_at(&points[10..]);
        let schema = first.schema();
        let rows = RecordBatches::try_new(
            schema,
            vec![
                first.take().pop().expect("one batch"),
                second.take().pop().expect("one batch"),
            ],
        )
        .unwrap();
        fill_with(&cache, prefix_span, rows);
        let stmt = stmt_from("cpu", HEAD_MS, 40, STEP_MS);
        let now = at(HEAD_MS + 25 * STEP_MS);
        let handle = Arc::new(CancellationHandle::default());
        let entered = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(StartSignal::default());
        let _release = ReleaseOnDrop(Arc::clone(&release));
        let merged = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let discarded = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let done = Arc::new(tokio::sync::Notify::new());
        let sink: PrometheusRangeBatchSinkRef = Arc::new(HeldPrefixSink {
            entered: Arc::clone(&entered),
            release: Arc::clone(&release),
            merged: Arc::clone(&merged),
            discarded: Arc::clone(&discarded),
            done: Arc::clone(&done),
        });
        let executor = SecondPollFailExecutor {
            polls: std::sync::atomic::AtomicUsize::new(0),
        };

        let outcome = {
            let mut run = Box::pin(execute_range(
                &executor,
                &cache,
                identity(),
                &stmt,
                now,
                Some(&sink),
                Arc::clone(&handle),
            ));

            assert!(futures::poll!(run.as_mut()).is_pending());
            tokio::time::timeout(Duration::from_secs(5), entered.notified())
                .await
                .expect("the prefix merge is running and held");
            futures::poll!(run.as_mut())
        };

        let error = match outcome {
            std::task::Poll::Ready(Err(error)) => error,
            other => {
                panic!("the tail error must return before the prefix is released: {other:?}")
            }
        };
        assert!(
            matches!(
                &error,
                server_error::Error::UnexpectedResult { reason, .. } if reason == "the tail failed"
            ),
            "the tail's own error is returned: {error}"
        );
        assert!(
            handle.is_cancelled(),
            "dropping the failed join cancels the prefix guard"
        );
        assert!(
            !discarded.load(std::sync::atomic::Ordering::SeqCst),
            "a failed request leaves the partial response to the caller to drop"
        );
        assert_eq!(0, cache.hit_count(), "a failed prefix counts no hit");
        assert_eq!(1, cache.entry_count(), "a failed request publishes nothing");
        assert_eq!(
            None,
            stored(&cache, span(HEAD_MS + SPAN_MS, 5)),
            "a failed request publishes no coverage"
        );

        drop(sink);
        release.signal();
        tokio::time::timeout(Duration::from_secs(5), done.notified())
            .await
            .expect("the cancelled prefix job finished");
        assert_eq!(
            1,
            merged.load(std::sync::atomic::Ordering::SeqCst),
            "the guard stops the prefix before its second batch"
        );
    }

    #[tokio::test]
    async fn the_prefix_and_first_tail_batch_reach_the_sink_before_the_final_batch() {
        let cache = Arc::new(cache());
        fill(&cache, span(HEAD_MS, SPAN_STEPS));
        let stmt = stmt_from("cpu", HEAD_MS, 40, STEP_MS);
        let now = at(HEAD_MS + 25 * STEP_MS);
        let final_polled = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        let executor = HeldFinalBatchExecutor {
            final_polled: Arc::clone(&final_polled),
            release: Arc::clone(&release),
        };
        let merged = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let sink: PrometheusRangeBatchSinkRef = Arc::new(RecordingSink {
            merged: Arc::clone(&merged),
            first_merged: Arc::new(tokio::sync::Notify::new()),
            wait_for_tail: None,
        });
        let run_cache = Arc::clone(&cache);
        let task = tokio::spawn(async move {
            execute_range(
                &executor,
                &run_cache,
                identity(),
                &stmt,
                now,
                Some(&sink),
                Arc::new(CancellationHandle::default()),
            )
            .await
        });

        tokio::time::timeout(Duration::from_secs(5), final_polled.notified())
            .await
            .expect("the tail reached its final batch");
        assert_eq!(
            2,
            merged.load(std::sync::atomic::Ordering::SeqCst),
            "the prefix and the first tail batch reached the sink while the final batch is held"
        );
        assert_eq!(
            None,
            stored(&cache, span(HEAD_MS + SPAN_MS, 5)),
            "nothing is published before the tail reaches EOF"
        );
        assert_eq!(0, cache.hit_count(), "no hit is counted before EOF");

        release.notify_one();
        let outcome = task.await.expect("the range execution finished").unwrap();
        assert!(matches!(outcome, RangeOutcome::Sinked { .. }));
        assert_eq!(
            3,
            merged.load(std::sync::atomic::Ordering::SeqCst),
            "the final tail batch joined the response after it was released"
        );
        assert_eq!(
            Some(points_in(span(HEAD_MS + SPAN_MS, 5))),
            stored(&cache, span(HEAD_MS + SPAN_MS, 5)),
            "the stored prefix of the tail published only after EOF"
        );
        assert_eq!(1, cache.hit_count());
    }

    #[tokio::test]
    async fn a_held_final_batch_on_a_cold_fill_publishes_only_the_cacheable_subset() {
        let cache = Arc::new(cache());
        let stmt = stmt_from("cpu", HEAD_MS, 40, STEP_MS);
        let now = at(HEAD_MS + 25 * STEP_MS);
        let final_polled = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        let executor = HeldFinalBatchExecutor {
            final_polled: Arc::clone(&final_polled),
            release: Arc::clone(&release),
        };
        let merged = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let sink: PrometheusRangeBatchSinkRef = Arc::new(RecordingSink {
            merged: Arc::clone(&merged),
            first_merged: Arc::new(tokio::sync::Notify::new()),
            wait_for_tail: None,
        });
        let run_cache = Arc::clone(&cache);
        let task = tokio::spawn(async move {
            execute_range(
                &executor,
                &run_cache,
                identity(),
                &stmt,
                now,
                Some(&sink),
                Arc::new(CancellationHandle::default()),
            )
            .await
        });

        tokio::time::timeout(Duration::from_secs(5), final_polled.notified())
            .await
            .expect("the cold read reached its final batch");
        assert_eq!(
            1,
            merged.load(std::sync::atomic::Ordering::SeqCst),
            "the first cold batch reached the sink while the final batch is held"
        );
        assert_eq!(0, cache.hit_count(), "a cold read serves no hit");
        assert_eq!(0, cache.entry_count(), "nothing is published before EOF");
        assert_eq!(
            None,
            stored(&cache, span(HEAD_MS, 40)),
            "no coverage is published before EOF"
        );

        release.notify_one();
        let outcome = task.await.expect("the range execution finished").unwrap();
        assert!(matches!(outcome, RangeOutcome::Sinked { .. }));
        assert_eq!(
            2,
            merged.load(std::sync::atomic::Ordering::SeqCst),
            "the final cold batch joined the response after it was released"
        );
        assert_eq!(0, cache.hit_count(), "a cold read serves no hit");
        assert_eq!(1, cache.entry_count(), "the completed read is one entry");
        assert_eq!(
            Some(points_in(span(HEAD_MS, 25))),
            stored(&cache, span(HEAD_MS, 40)),
            "only the complete cacheable subset is published"
        );
        assert_eq!(
            None,
            stored(&cache, span(HEAD_MS + 25 * STEP_MS, 15)),
            "the tail past the cutoff is not stored"
        );
    }

    #[tokio::test]
    async fn a_late_invalid_batch_bypasses_and_discards_the_partial_response() {
        // With and without a cached prefix, a tail batch past its window bypasses the
        // cache, leaves the rest to the original plan and discards what the sink took.
        for resident in [false, true] {
            let cache = cache();
            if resident {
                fill(&cache, span(HEAD_MS, SPAN_STEPS));
            }
            let stmt = stmt_from("cpu", HEAD_MS, 40, STEP_MS);
            let now = at(HEAD_MS + 25 * STEP_MS);
            let merged = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let discarded = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let sink: PrometheusRangeBatchSinkRef = Arc::new(DiscardingSink {
                merged: Arc::clone(&merged),
                discarded: Arc::clone(&discarded),
            });

            let outcome = execute_range(
                &LateInvalidBatchExecutor,
                &cache,
                identity(),
                &stmt,
                now,
                Some(&sink),
                Arc::new(CancellationHandle::default()),
            )
            .await
            .unwrap();

            assert!(matches!(outcome, RangeOutcome::Bypassed));
            assert_eq!(
                if resident { 2 } else { 1 },
                merged.load(std::sync::atomic::Ordering::SeqCst),
                "resident: {resident}: only the batches before the invalid one reached the sink"
            );
            assert!(
                discarded.load(std::sync::atomic::Ordering::SeqCst),
                "resident: {resident}: the partial response was discarded for the original plan"
            );
            assert_eq!(0, cache.hit_count(), "a bypass counts no hit");
            assert_eq!(
                u64::from(resident),
                cache.entry_count(),
                "resident: {resident}: a bypass publishes nothing"
            );
            assert_eq!(
                None,
                stored(&cache, span(HEAD_MS + SPAN_MS, 5)),
                "resident: {resident}: a bypass stores no tail coverage"
            );
        }
    }

    #[tokio::test]
    async fn a_tail_bypass_leaves_the_sink_unfinished() {
        let cache = cache();
        fill(&cache, span(HEAD_MS, SPAN_STEPS));
        let stmt = stmt_from("cpu", HEAD_MS, 42, STEP_MS);
        let merged = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let discarded = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let sink: PrometheusRangeBatchSinkRef = Arc::new(DiscardingSink {
            merged: Arc::clone(&merged),
            discarded: Arc::clone(&discarded),
        });

        let outcome = execute_range(
            &AnotherSchemaExecutor,
            &cache,
            identity(),
            &stmt,
            SystemTime::now(),
            Some(&sink),
            Arc::new(CancellationHandle::default()),
        )
        .await
        .unwrap();

        assert!(matches!(outcome, RangeOutcome::Bypassed));
        assert_eq!(
            1,
            merged.load(std::sync::atomic::Ordering::SeqCst),
            "only the cached prefix reached the sink; the mismatched tail did not"
        );
        assert!(
            discarded.load(std::sync::atomic::Ordering::SeqCst),
            "the mismatched tail discards the partial response for the original plan"
        );
        assert_eq!(
            1,
            cache.entry_count(),
            "a bypassed request publishes nothing"
        );
    }

    #[tokio::test]
    async fn a_full_hit_keeps_the_ordinary_result_path() {
        let cache = cache();
        fill(&cache, span(HEAD_MS, SPAN_STEPS));
        let stmt = stmt_from("cpu", HEAD_MS, SPAN_STEPS as u64, STEP_MS);
        let merged = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let sink: PrometheusRangeBatchSinkRef = Arc::new(RecordingSink {
            merged: Arc::clone(&merged),
            first_merged: Arc::new(tokio::sync::Notify::new()),
            wait_for_tail: None,
        });

        let outcome = execute_range(
            &ForbiddenExecutor,
            &cache,
            identity(),
            &stmt,
            SystemTime::now(),
            Some(&sink),
            Arc::new(CancellationHandle::default()),
        )
        .await
        .unwrap();

        assert!(
            matches!(outcome, RangeOutcome::Merged { .. }),
            "a full hit stays on the rows path"
        );
        assert_eq!(
            0,
            merged.load(std::sync::atomic::Ordering::SeqCst),
            "a full hit schedules no prefix merge"
        );
    }

    #[tokio::test]
    async fn a_rejected_suffix_merge_publishes_nothing() {
        let cache = cache();
        fill(&cache, span(HEAD_MS, SPAN_STEPS));
        let stmt = stmt_from("cpu", HEAD_MS, 40, STEP_MS);
        let now = at(HEAD_MS + 25 * STEP_MS);
        let discarded = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let sink: PrometheusRangeBatchSinkRef = Arc::new(RejectAfterSink {
            accepted: std::sync::atomic::AtomicUsize::new(0),
            accept: 1,
            discarded: Arc::clone(&discarded),
        });

        let outcome = execute_range(
            &RecordingExecutor::default(),
            &cache,
            identity(),
            &stmt,
            now,
            Some(&sink),
            Arc::new(CancellationHandle::default()),
        )
        .await;

        assert!(outcome.is_err(), "the tail merge failure is returned");
        assert!(
            !discarded.load(std::sync::atomic::Ordering::SeqCst),
            "a failed request leaves the partial response to the caller to drop"
        );
        let fills = resident(&cache, &identity(), span(HEAD_MS, 40));
        assert_eq!(1, fills.len(), "only the resident prefix fill remains");
        assert_eq!(span(HEAD_MS, SPAN_STEPS), fills[0].span);
        assert_eq!(
            Some(points_in(span(HEAD_MS, SPAN_STEPS))),
            stored(&cache, span(HEAD_MS, SPAN_STEPS)),
            "the resident coverage is unchanged"
        );
        assert_eq!(
            None,
            stored(&cache, span(HEAD_MS + SPAN_MS, 5)),
            "the rejected read published no coverage"
        );
    }
}
