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
use common_recordbatch::{RecordBatch, RecordBatches};
use common_telemetry::warn;
use datafusion::logical_expr::LogicalPlan;
use datatypes::schema::{Schema, SchemaRef};
use promql_parser::parser::EvalStmt;
use query::parser::{PromQuery, QueryStatement};
use query::promql::planner::plan_is_native;
use query::promql::window::{WindowGrid, windowed_eval_stmt, windowed_source_tables};
use servers_api::error::{self as server_error, ExecuteQuerySnafu, UnexpectedResultSnafu};
use session::context::{QueryContextRef, REMOTE_QUERY_ID_EXTENSION_KEY, generate_remote_query_id};
use snafu::ResultExt;
use table::metadata::TableId;

use crate::instance::{Instance, map_query_output};
use crate::promql_query_cache::{
    CachedAnnotations, Fill, PlanSchema, PromqlRollupCache, QueryIdentity, QueryRoute, TimeChunk,
    clone_rows, one_batch, slice_span, span_mask, timestamp_column,
};

impl Instance {
    /// Serves a PromQL range query from the rollup cache, or returns `None` to run the
    /// original plan. Every bypass below is decided before any span executes.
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
    ) -> server_error::Result<Option<RecordBatches>> {
        let Some(cache) = self.promql_rollup_cache.as_ref() else {
            return Ok(None);
        };
        // The cache stores tabular rows, including on a miss that fills a partial range.
        if query_ctx.promql_series_frame() || rollup_cache_bypassed(query_ctx) {
            return Ok(None);
        }
        // An instant query is one point, and an entry holds the span of a grid a read covered.
        if eval_stmt.start == eval_stmt.end {
            return Ok(None);
        }
        // The cached path concatenates the spans of one request in time order, so it
        // answers an unordered result only. A request that demands ordered rows keeps
        // its own plan, which is the only one that knows the global ordering.
        if requires_output_ordering {
            return Ok(None);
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
            return Ok(None);
        }
        // Checked before the identity, so a bare selector never fills and never hits.
        if Self::windowed_expr_is_bare_selector(&eval_stmt.expr) {
            return Ok(None);
        }
        // The identity keys the request on the id each source table name resolves to
        // now, not on the names alone: a table created again under a dropped table's
        // name is another table, and its spans must not answer this one's requests.
        let Some(source_tables) = self.promql_rollup_source_tables(eval_stmt, query_ctx).await
        else {
            return Ok(None);
        };
        let Some(identity) = Self::range_query_identity(
            query,
            eval_stmt,
            alias.clone(),
            plan,
            query_ctx,
            source_tables,
        ) else {
            return Ok(None);
        };
        let executor = StatementWindowExecutor {
            instance: self,
            query_ctx: query_ctx.clone(),
            alias,
            cancellation_handle: cancellation_handle.clone(),
        };
        match execute_range(
            &executor,
            cache,
            identity,
            eval_stmt,
            SystemTime::now(),
            &cancellation_handle,
        )
        .await?
        {
            RangeOutcome::Merged { rows, annotations } => {
                Self::record_annotations(query_ctx, &annotations);
                Ok(Some(rows))
            }
            RangeOutcome::Bypassed => Ok(None),
        }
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
/// cancellation handle covers the whole read of every window
/// ([`execute_range`] wraps it and checks it again before the answer is kept), and
/// the caller's interceptors and process-list entry stay around the whole call.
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
    fn window_context(&self) -> (QueryContextRef, Option<PromqlAnnotationCollector>) {
        let query_id = generate_remote_query_id();
        let collector = promql_annotation_collector(&query_id);
        let mut query_ctx = (*self.query_ctx).clone();
        query_ctx.set_extension(REMOTE_QUERY_ID_EXTENSION_KEY, query_id);
        (Arc::new(query_ctx), Some(collector))
    }
}

#[async_trait]
impl WindowExecutor for StatementWindowExecutor<'_> {
    async fn execute_window(&self, eval_stmt: EvalStmt) -> server_error::Result<WindowOutput> {
        let (query_ctx, collector) = self.window_context();
        let statement = QueryStatement::Promql(eval_stmt, self.alias.clone());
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
        // A plan that answers without yielding never gives the wrapper around this read a
        // poll to see a cancellation, so each step asks the handle itself before it runs.
        if self.cancellation_handle.is_cancelled() {
            return Err(server_error::CancelledSnafu.build());
        }
        let output = self
            .instance
            .statement_executor
            .exec_plan(plan, query_ctx)
            .await
            .map_err(BoxedError::new)
            .context(ExecuteQuerySnafu)?;
        let output = map_query_output(output)
            .map_err(BoxedError::new)
            .context(ExecuteQuerySnafu)?;
        let rows = match output.data {
            OutputData::RecordBatches(batches) => batches,
            OutputData::Stream(stream) => {
                if self.cancellation_handle.is_cancelled() {
                    return Err(server_error::CancelledSnafu.build());
                }
                RecordBatches::try_collect(stream)
                    .await
                    .map_err(BoxedError::new)
                    .context(ExecuteQuerySnafu)?
            }
            OutputData::AffectedRows(_) => {
                return Err(UnexpectedResultSnafu {
                    reason: "a PromQL range query answered with affected rows".to_string(),
                }
                .build());
            }
        };
        let mut warnings = Vec::new();
        let mut infos = Vec::new();
        if let Some(collector) = &collector {
            collector.append_to(&mut warnings, &mut infos);
        }
        Ok(WindowOutput {
            rows,
            annotations: CachedAnnotations::new(warnings, infos),
        })
    }
}

/// Executes one PromQL evaluation subwindow.
#[async_trait]
pub(crate) trait WindowExecutor: Send + Sync {
    /// Executes one PromQL evaluation subwindow and returns its rows fully consumed, so a
    /// fill never inserts a result it did not read to the end.
    async fn execute_window(&self, stmt: EvalStmt) -> server_error::Result<WindowOutput>;
}

/// What one evaluation window produced.
#[derive(Debug)]
pub(crate) struct WindowOutput {
    /// Every row the window read.
    pub rows: RecordBatches,
    /// The PromQL annotations the window's read recorded.
    pub annotations: CachedAnnotations,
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
/// `cancellation` is the request's own handle. A cancelled request answers nothing and
/// changes nothing here, so it neither counts a hit nor publishes a fill.
pub(crate) async fn execute_range<E>(
    executor: &E,
    cache: &PromqlRollupCache,
    identity: QueryIdentity,
    stmt: &EvalStmt,
    now: SystemTime,
    cancellation: &Arc<CancellationHandle>,
) -> server_error::Result<RangeOutcome>
where
    E: WindowExecutor + ?Sized,
{
    // Decided before the cache is read at all: a request cancelled before it started,
    // including one that is a hit from end to end, is not an answer.
    if cancellation.is_cancelled() {
        return Err(server_error::CancelledSnafu.build());
    }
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
    // request does. What it answers is counted only once the request is an answer.
    let cover = cache.cover(&identity, cacheable, Instant::now());
    let hits = cover.slices().len();
    let mut merged = MergedRows::default();
    for (fill, slice) in cover.slices() {
        // A hit is a read that already happened: its rows are cut to the part of it this
        // request serves — unless the request serves the fill whole, where the stored
        // batches are handed out as they are.
        let rows = if slice == &fill.span {
            clone_rows(&fill.rows)?
        } else {
            slice_span(&fill.rows, *slice)?
        };
        if !merged.push(rows) {
            return Ok(RangeOutcome::Bypassed);
        }
    }
    // Everything past the cover is one read. The points at or after the cutoff are in it on
    // every request and are never stored: they may still be receiving data.
    let rest = TimeChunk::new(cover.cursor(), request_end_ms);
    let (annotations, payload) = if rest.is_empty() {
        (CachedAnnotations::default(), None)
    } else {
        let window = CancellableFuture::new(
            execute_span(executor, stmt, grid, rest),
            Arc::clone(cancellation),
        )
        .await
        .map_err(|_| server_error::CancelledSnafu.build())??;
        if rows_outside(&window.rows, rest)? {
            // A window that read a point outside its own span did not answer the span it was
            // asked for: dropping those rows would look right and answer wrong, so nothing is
            // stored and the whole request bypasses.
            return Ok(RangeOutcome::Bypassed);
        }
        let stored = TimeChunk::new(rest.start_ms(), rest.end_ms().min(cacheable.end_ms()));
        let annotations = window.annotations;
        // Only a read that will be kept is packed into one batch: a span with no storable
        // part, a read that recorded a message, and a fill the budget cannot hold are not.
        let payload = if stored.is_empty() || !annotations.is_empty() {
            None
        } else {
            let rows = if stored == rest {
                clone_rows(&window.rows)?
            } else {
                slice_span(&window.rows, stored)?
            };
            let fill = Fill::new(stored, rows);
            // The read is done and its answer is the request's: a payload the budget cannot
            // hold costs the entry, not the query. So does a pack that fails, which is logged:
            // a shape whose fills never pack would otherwise stop caching with nothing to show
            // for it.
            if !cache.payload_fits(&identity, &fill) {
                None
            } else {
                match one_batch(&fill.rows) {
                    Ok(packed) => Some(Fill::new(stored, packed)),
                    Err(error) => {
                        warn!(error; "the rollup cache drops a fill of {stored:?} it cannot pack");
                        None
                    }
                }
            }
        };
        if !merged.push(window.rows) {
            return Ok(RangeOutcome::Bypassed);
        }
        (annotations, payload)
    };
    // Neither path reaches the cache before the whole answer is assembled: a schema that
    // changed under the plan must leave the cache untouched rather than half filled. A request
    // cancelled while a hit was sliced or a read was packed is not an answer either, so the
    // handle is asked once more before anything is counted or published. The cover is never
    // published again; only what this read covered is new.
    let outcome = merged.finish(annotations)?;
    if cancellation.is_cancelled() {
        return Err(server_error::CancelledSnafu.build());
    }
    for _ in 0..hits {
        cache.note_hit();
    }
    if let Some(fill) = payload {
        cache.publish(&identity, fill);
    }
    Ok(outcome)
}

/// Whether any row of `rows` falls outside `span`.
///
/// The bounds of a span are grid points and a window answers exactly its own points, so a row
/// outside them is an inconsistency between what was planned and what was read.
fn rows_outside(rows: &RecordBatches, span: TimeChunk) -> server_error::Result<bool> {
    for batch in rows.iter() {
        if batch.num_rows() == 0 {
            continue;
        }
        let column = timestamp_column(batch)?;
        // The mask keeps the ms fast path for a null-free millisecond column and decodes every
        // other one row by row, which is also where a row without a timestamp is an error.
        if span_mask(batch, column, span)?.true_count() != batch.num_rows() {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Executes the subwindow covering `span`, which the plan cut from `stmt`'s grid.
async fn execute_span<E>(
    executor: &E,
    stmt: &EvalStmt,
    grid: &WindowGrid,
    span: TimeChunk,
) -> server_error::Result<WindowOutput>
where
    E: WindowExecutor + ?Sized,
{
    let first = grid_index(grid, span.start_ms())?;
    let last = grid_index(grid, span.end_ms())?;
    let window = windowed_eval_stmt(stmt, first, last).map_err(|error| {
        UnexpectedResultSnafu {
            reason: format!("the planned span {span:?} is not an evaluation window: {error}"),
        }
        .build()
    })?;
    executor.execute_window(window).await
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
        async fn execute_window(&self, stmt: EvalStmt) -> server_error::Result<WindowOutput> {
            let mut points = grid_points(&stmt);
            let past = points.last().copied().unwrap_or_default() + STEP_MS;
            points.push(past);
            Ok(WindowOutput {
                rows: rows_at(&points),
                annotations: CachedAnnotations::default(),
            })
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
        /// The handle every window the executor runs cancels just before it answers.
        cancels: Option<Arc<CancellationHandle>>,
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

        /// An executor that cancels `cancellation` in the poll that answers its window.
        fn cancelling(cancellation: Arc<CancellationHandle>) -> Self {
            Self {
                cancels: Some(cancellation),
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
        async fn execute_window(&self, stmt: EvalStmt) -> server_error::Result<WindowOutput> {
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
            let annotations = match &self.warns {
                Some(warning) => CachedAnnotations::new(vec![warning.clone()], vec![]),
                None => CachedAnnotations::default(),
            };
            if let Some(cancellation) = &self.cancels {
                cancellation.cancel();
            }
            Ok(WindowOutput {
                rows: rows_of(&stmt),
                annotations,
            })
        }
    }

    /// An executor whose one read stays pending, so only a cancellation can finish it.
    struct PendingExecutor {
        /// Signalled when the read starts, so a test can cancel once it did.
        started: Arc<tokio::sync::Notify>,
    }

    #[async_trait]
    impl WindowExecutor for PendingExecutor {
        async fn execute_window(&self, _stmt: EvalStmt) -> server_error::Result<WindowOutput> {
            self.started.notify_one();
            Ok(std::future::pending().await)
        }
    }

    /// An executor that fails the test if it is asked to execute anything: a warm
    /// span must never reach it.
    struct ForbiddenExecutor;

    #[async_trait]
    impl WindowExecutor for ForbiddenExecutor {
        async fn execute_window(&self, stmt: EvalStmt) -> server_error::Result<WindowOutput> {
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
        async fn execute_window(&self, stmt: EvalStmt) -> server_error::Result<WindowOutput> {
            let points = grid_points(&stmt);
            let batches = points
                .iter()
                .map(|point| {
                    let rows = rows_at(&[*point]);
                    rows.take().pop().expect("one batch per point")
                })
                .collect::<Vec<_>>();
            Ok(WindowOutput {
                rows: RecordBatches::try_new(rows_at(&[]).schema(), batches).unwrap(),
                annotations: CachedAnnotations::default(),
            })
        }
    }

    /// An executor that answers every point of its window but no row for the points of the
    /// second of the three spans the tests' statements cover.
    struct EmptyMiddleSpanExecutor;

    #[async_trait]
    impl WindowExecutor for EmptyMiddleSpanExecutor {
        async fn execute_window(&self, stmt: EvalStmt) -> server_error::Result<WindowOutput> {
            let points = grid_points(&stmt)
                .into_iter()
                .filter(|ms| !(HEAD_MS + SPAN_MS..HEAD_MS + 2 * SPAN_MS).contains(ms))
                .collect::<Vec<_>>();
            Ok(WindowOutput {
                rows: rows_at(&points),
                annotations: CachedAnnotations::default(),
            })
        }
    }

    /// An executor that answers under another schema, as a table altered under a running
    /// statement does.
    struct AnotherSchemaExecutor;

    #[async_trait]
    impl WindowExecutor for AnotherSchemaExecutor {
        async fn execute_window(&self, stmt: EvalStmt) -> server_error::Result<WindowOutput> {
            Ok(WindowOutput {
                rows: rows_with_another_schema(&stmt),
                annotations: CachedAnnotations::default(),
            })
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
            &Arc::new(CancellationHandle::default()),
        )
        .await
    }

    fn merged(outcome: RangeOutcome) -> RecordBatches {
        match outcome {
            RangeOutcome::Merged { rows, .. } => rows,
            RangeOutcome::Bypassed => panic!("the statement was expected to be spanned"),
        }
    }

    fn recorded(outcome: &RangeOutcome) -> CachedAnnotations {
        match outcome {
            RangeOutcome::Merged { annotations, .. } => annotations.clone(),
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
                    &Arc::new(CancellationHandle::default()),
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
                &Arc::new(CancellationHandle::default()),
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
    async fn a_cancelled_pending_read_counts_no_hit_and_stores_nothing() {
        let cache = cache();
        // A third of the request is resident, so the request serves a prefix before the read
        // that never completes.
        let resident = span(HEAD_MS, SPAN_STEPS);
        fill(&cache, resident);
        let stmt = stmt_from("cpu", HEAD_MS, 60, STEP_MS);
        let cancellation = Arc::new(CancellationHandle::default());
        let started = Arc::new(tokio::sync::Notify::new());
        let executor = PendingExecutor {
            started: Arc::clone(&started),
        };
        // The read is pending when the request is cancelled, so only waking it can finish the
        // request.
        let cancel = async {
            started.notified().await;
            cancellation.cancel();
        };

        let (outcome, ()) = tokio::time::timeout(Duration::from_secs(1), async {
            tokio::join!(
                execute_range(
                    &executor,
                    &cache,
                    identity(),
                    &stmt,
                    SystemTime::now(),
                    &cancellation,
                ),
                cancel,
            )
        })
        .await
        .expect("a cancelled read returns instead of staying pending");

        let error = outcome.expect_err("a cancelled read is not an answer");
        assert!(
            matches!(error, server_error::Error::Cancelled { .. }),
            "the cancelled request reports it: {error}"
        );
        assert_eq!(0, cache.hit_count(), "the cancelled request counted no hit");
        assert_eq!(
            Some(points_in(resident)),
            stored(&cache, span(HEAD_MS, 60)),
            "the entry still holds only the primed prefix"
        );
    }

    #[tokio::test]
    async fn a_cancellation_in_the_last_read_poll_counts_no_hit_and_stores_nothing() {
        let cache = cache();
        // A third of the request is resident, so the request serves a prefix and one read
        // covers the rest, the storable part included.
        let resident = span(HEAD_MS, SPAN_STEPS);
        fill(&cache, resident);
        let stmt = stmt_from("cpu", HEAD_MS, 60, STEP_MS);
        let cancellation = Arc::new(CancellationHandle::default());
        // The read cancels the request in the poll that answers it, so it completes and the
        // cancellation is only observable afterwards, once its rows are packed.
        let executor = RecordingExecutor::cancelling(Arc::clone(&cancellation));

        let error = execute_range(
            &executor,
            &cache,
            identity(),
            &stmt,
            SystemTime::now(),
            &cancellation,
        )
        .await
        .expect_err("a cancelled read is not an answer");

        assert!(
            matches!(error, server_error::Error::Cancelled { .. }),
            "the cancelled request reports it: {error}"
        );
        assert_eq!(1, executor.windows().len(), "the read ran");
        assert_eq!(0, cache.hit_count(), "the cancelled request counted no hit");
        assert_eq!(
            Some(points_in(resident)),
            stored(&cache, span(HEAD_MS, 60)),
            "the packed read of the cancelled request is not stored"
        );
    }

    #[tokio::test]
    async fn a_cancelled_full_hit_serves_no_hit() {
        let cache = cache();
        let resident = span(HEAD_MS, SPAN_STEPS);
        fill(&cache, resident);
        // The whole request is the resident span, so it would be a hit from end to end.
        let stmt = stmt_from("cpu", HEAD_MS, SPAN_STEPS as u64, STEP_MS);
        let cancellation = Arc::new(CancellationHandle::default());
        cancellation.cancel();

        let error = execute_range(
            &ForbiddenExecutor,
            &cache,
            identity(),
            &stmt,
            SystemTime::now(),
            &cancellation,
        )
        .await
        .expect_err("a cancelled request is not an answer");

        assert!(
            matches!(error, server_error::Error::Cancelled { .. }),
            "the cancelled request reports it: {error}"
        );
        assert_eq!(0, cache.hit_count(), "the cancelled request counted no hit");
        assert_eq!(
            Some(points_in(resident)),
            stored(&cache, resident),
            "the entry still holds only the primed span"
        );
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
                &Arc::new(CancellationHandle::default()),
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
                &Arc::new(CancellationHandle::default()),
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
                &Arc::new(CancellationHandle::default()),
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
}
