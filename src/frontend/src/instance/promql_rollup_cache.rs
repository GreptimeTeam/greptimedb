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
//! [`PromqlRollupCache::plan`] splits the statement into the points that may be stored and
//! the tail, which never is. The request is answered as one contiguous prefix plus one read:
//! a coverage cursor cuts the prefix out of the resident spans, and everything past it — the
//! rest of the cacheable region and the tail — is one subwindow ([`windowed_eval_stmt`]),
//! read to the end and published under the part of it before the cutoff. A request no
//! resident span reaches back to has no prefix, so that read is the whole request, and it is
//! what fills the span the next request of the same shape is served from. A gap between two
//! resident spans ends the prefix there: the read covers the gap and everything past it —
//! the spans still resident beyond it included — so a hole costs a read, never the cache.
//! There is no single-flight: concurrent requests for one span each execute it.
//!
//! Annotations are recorded per window read, not per span: the executed window is one read,
//! so its messages ([`CachedAnnotations`]) are reported by the request that ran it and replayed
//! by a hit of the entry they were recorded on. A read that recorded any is not published,
//! because a message belongs to the window that produced it rather than to the points it
//! stored, and a hit of another sub-span would report a warning `nocache=1` does not.
//!
//! [`windowed_eval_stmt`]: query::promql::window::windowed_eval_stmt

use std::collections::BinaryHeap;
use std::sync::Arc;
use std::time::SystemTime;

use async_trait::async_trait;
use client::OutputData;
use common_base::cancellation::{CancellableFuture, CancellationHandle};
use common_error::ext::BoxedError;
use common_query::promql_annotations::{PromqlAnnotationCollector, promql_annotation_collector};
use common_recordbatch::recordbatch::merge_record_batches;
use common_recordbatch::{RecordBatch, RecordBatches};
use common_time::timestamp::TimeUnit;
use datafusion::logical_expr::LogicalPlan;
use datatypes::arrow::array::{BooleanArray, BooleanBuilder, TimestampMillisecondArray};
use datatypes::arrow::buffer::BooleanBuffer;
use datatypes::arrow::datatypes::{DataType as ArrowDataType, TimeUnit as ArrowTimeUnit};
use datatypes::schema::{Schema, SchemaRef};
use promql_parser::parser::EvalStmt;
use query::parser::{PromQuery, QueryStatement};
use query::promql::planner::plan_is_native;
use query::promql::window::{
    WindowGrid, max_input_range_ms, windowed_eval_stmt, windowed_source_table,
};
use servers::error::{self as server_error, ExecuteQuerySnafu, UnexpectedResultSnafu};
use session::context::{QueryContextRef, REMOTE_QUERY_ID_EXTENSION_KEY, generate_remote_query_id};
use snafu::ResultExt;
use table::metadata::TableId;

use crate::instance::{Instance, map_query_output};
use crate::promql_query_cache::{
    CachedAnnotations, Lookup, PlanOutcome, PlanSchema, PromqlRollupCache, QueryIdentity,
    QueryRoute, SpanKey, TimeChunk,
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
        if rollup_cache_bypassed(query_ctx) {
            return Ok(None);
        }
        // An instant query is one point, and the cache keys whole chunks of a grid.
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
        // The identity keys the request on the id the source table name resolves to
        // now, not on the name alone: a table created again under a dropped table's
        // name is another table, and its chunks must not answer this one's requests.
        let Some(table_id) = self
            .promql_rollup_source_table_id(eval_stmt, query_ctx)
            .await
        else {
            return Ok(None);
        };
        let Some(identity) =
            Self::range_query_identity(query, eval_stmt, alias.clone(), plan, query_ctx, table_id)
        else {
            return Ok(None);
        };
        let executor = StatementWindowExecutor {
            instance: self,
            query_ctx: query_ctx.clone(),
            alias,
            cancellation_handle,
        };
        match execute_range(&executor, cache, identity, eval_stmt, SystemTime::now()).await? {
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
    /// chunk served from memory (or of a window read under its own collector) show
    /// up in the response. The collector deduplicates, so replaying the same message
    /// twice reports it once. A request without a collector has nobody to report to
    /// and is left alone.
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
    /// chunk served from memory trades that for a copy and a merge of the cached payload
    /// (and the fill pays for both), which measured ~23% slower in a local benchmark on a
    /// 2048-series selector. The window shapes the cache does help — `sum(rate(x[5m]))`
    /// and `rate(x[5m])` — separate the scan from the answer enough for the reuse to win,
    /// and keep the cached path.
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

    /// The id of the table the statement's named source resolves to.
    ///
    /// The identity keys chunks on it, so it is read from the catalog rather than
    /// taken from the name: a table dropped and created again under the same name has
    /// another id, and that is what tells its chunks apart from the old ones.
    ///
    /// [`None`] when the expression names no cacheable table or the name resolves to
    /// nothing this context can read: a request whose table cannot be identified keeps
    /// its original plan, since its chunks could not be told apart from another
    /// table's either.
    async fn promql_rollup_source_table_id(
        &self,
        eval_stmt: &EvalStmt,
        query_ctx: &QueryContextRef,
    ) -> Option<TableId> {
        let source_table = windowed_source_table(&eval_stmt.expr).ok()?;
        self.catalog_manager
            .table_id(
                query_ctx.current_catalog(),
                &query_ctx.current_schema(),
                source_table,
                Some(query_ctx.as_ref()),
            )
            .await
            .ok()?
    }

    /// The reusable half of this request, or [`None`] when the expression has no
    /// source table or a dimension does not fit the identity's integer fields,
    /// because a narrowed value would key the same span under a different grid.
    ///
    /// `table_id` is the id [`Instance::promql_rollup_source_table_id`] resolved the
    /// statement's source table to; the caller resolves it, because the name alone
    /// does not identify the table.
    pub(crate) fn range_query_identity(
        query: &PromQuery,
        eval_stmt: &EvalStmt,
        alias: Option<String>,
        plan: &LogicalPlan,
        query_ctx: &QueryContextRef,
        table_id: TableId,
    ) -> Option<QueryIdentity> {
        Some(QueryIdentity {
            tenant: query_ctx.current_user().username().to_string(),
            catalog: query_ctx.current_catalog().to_string(),
            schema: query_ctx.current_schema(),
            query: query.query.clone(),
            source_table: windowed_source_table(&eval_stmt.expr).ok()?.to_string(),
            table_id,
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
/// plans and different row layouts, so a chunk of one must never answer the other.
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
    /// of it cannot say which chunk recorded which message. A window therefore runs
    /// under a remote query id of its own: the planner looks the collector up by that
    /// id, so what the window records is attributable to it, and the caller replays
    /// it into the request's collector afterwards. Every window gets one, whether or
    /// not the request opened a collector, so a chunk filled by a request that
    /// reports nothing still carries what its read recorded for the requests that do.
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
        let rows = match output.data {
            OutputData::RecordBatches(batches) => batches,
            OutputData::Stream(stream) => {
                // The plan future is cancellable, but consuming its stream is where
                // most of a range query's work happens. Keep the collect future under
                // the same handle, so cancellation drops the stream and stops the
                // read rather than only its planning.
                CancellableFuture::new(
                    RecordBatches::try_collect(stream),
                    self.cancellation_handle.clone(),
                )
                .await
                .map_err(|_| server_error::CancelledSnafu.build())?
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

/// Executes `stmt`, serving the contiguous prefix of its cacheable region from `cache` and
/// executing the rest as one read. `now` places the tail.
///
/// Nothing here is bypassed because of what the cache holds: the prefix is what the resident
/// spans cover from the first cacheable point to the first one they do not, and the read
/// covers everything from that first gap to the end of the request, tail included. A request
/// no resident span reaches back to has an empty prefix, so its one read is the whole region.
pub(crate) async fn execute_range<E>(
    executor: &E,
    cache: &PromqlRollupCache,
    identity: QueryIdentity,
    stmt: &EvalStmt,
    now: SystemTime,
) -> server_error::Result<RangeOutcome>
where
    E: WindowExecutor + ?Sized,
{
    // The history a span folds is recorded on its entry, so a plan that cannot bound it
    // cannot say what a fill of it depends on: the whole request keeps its own plan.
    let (Ok(input_range_ms), Ok(lookback_ms)) = (
        max_input_range_ms(&stmt.expr),
        i64::try_from(stmt.lookback_delta.as_millis()),
    ) else {
        return Ok(RangeOutcome::Bypassed);
    };
    let dependency_history_ms = input_range_ms.max(lookback_ms);
    let planned = match cache.plan(stmt, now) {
        PlanOutcome::Bypass(_) => return Ok(RangeOutcome::Bypassed),
        PlanOutcome::Planned(planned) => planned,
    };
    let cacheable = planned.cacheable();
    if cacheable.is_empty() {
        // Every point is recent enough that it must be read directly: that is the caller's
        // own plan, and splitting it would change nothing.
        return Ok(RangeOutcome::Bypassed);
    }
    let grid = WindowGrid::of(stmt).map_err(|error| {
        UnexpectedResultSnafu {
            reason: format!("the statement planned into spans has no evaluation grid: {error}"),
        }
        .build()
    })?;
    let identity = Arc::new(identity);

    // The index is a snapshot, and every candidate's span is cut to the cacheable region so
    // that a hit can never answer a point the tail owns.
    let mut hits = Vec::new();
    for key in cache.candidates(&identity, cacheable) {
        let Lookup::Hit {
            payload,
            annotations,
        } = cache.lookup(&key)
        else {
            continue;
        };
        let span = TimeChunk::new(
            key.start_ms().max(cacheable.start_ms()),
            key.end_ms().min(cacheable.end_ms()),
        );
        if span.is_empty() {
            continue;
        }
        hits.push(Hit {
            span,
            stored: key.span(),
            payload,
            annotations,
        });
    }
    hits.sort_by_key(|hit| (hit.span.start_ms(), hit.span.end_ms()));

    // The prefix is what the resident spans cover from the request's first cacheable point,
    // and the rest of the request is one read whether or not more spans are resident beyond
    // the first gap. A request with no prefix at all reads its whole cacheable region, and
    // that read is what the next request of the same shape is served from.
    let prefix = covering_prefix(&hits, cacheable);
    let cover_end = prefix
        .last()
        .map_or(cacheable.start_ms(), |(_, slice)| slice.end_ms());

    let mut merged = MergedRows::default();
    let mut warnings = Vec::new();
    let mut infos = Vec::new();
    for (index, slice) in prefix {
        let hit = &hits[index];
        // A hit is a read that already happened: its rows are cut to the part of it this
        // request serves — unless the request serves the whole span, where the payload's own
        // batches are handed out — and its messages replayed whole, because they describe the
        // read, not the points.
        let rows = if slice == hit.stored {
            clone_rows(&hit.payload)?
        } else {
            slice_span(&hit.payload, slice)?
        };
        cache.note_hit();
        if !merged.push(rows) {
            return Ok(RangeOutcome::Bypassed);
        }
        warnings.extend(hit.annotations.warnings().iter().cloned());
        infos.extend(hit.annotations.infos().iter().cloned());
    }
    // Everything past the prefix is one read. The points at or after the cutoff are in it on
    // every request and are never stored: they may still be receiving data.
    let rest = TimeChunk::new(
        cover_end,
        planned
            .tail()
            .map_or(cacheable.end_ms(), |tail| tail.end_ms()),
    );
    if rest.is_empty() {
        return merged.finish(CachedAnnotations::new(warnings, infos));
    }
    let window = execute_span(executor, stmt, &grid, rest).await?;
    if rows_outside(&window.rows, rest)? {
        // A window that read a point outside its own span did not answer the span it was
        // asked for: dropping those rows would look right and answer wrong, so nothing is
        // stored and the whole request bypasses.
        return Ok(RangeOutcome::Bypassed);
    }
    let stored = TimeChunk::new(rest.start_ms(), rest.end_ms().min(cacheable.end_ms()));
    // The key is the span this read would publish, and the payload is built before the rows
    // join the merge, which consumes them. The batches are reference counted, so the snapshot
    // shares their buffers instead of copying them where it can.
    let key = SpanKey::from_shared(Arc::clone(&identity), stored);
    let annotations = Arc::new(window.annotations);
    // Only a read that will be kept is packed into one batch. Two of them are not: a span
    // with no storable part, and one whose read recorded a message — a message belongs to the
    // window that produced it rather than to the points it stored, so a hit of another
    // sub-span would replay a warning `nocache=1` never reports. The rest are packed only if
    // the rows the entry would actually hold fit the budget: the uncached tail a read carries
    // past its last storable point is not part of the payload.
    let payload = if stored.is_empty() || !annotations.is_empty() {
        None
    } else {
        let rows = if stored == rest {
            clone_rows(&window.rows)?
        } else {
            slice_span(&window.rows, stored)?
        };
        // The read is done and its answer is the request's: a payload the budget cannot hold,
        // or a pack that fails, costs the entry rather than the query.
        if cache.payload_fits(&key, &rows, &annotations) {
            one_batch(rows).ok()
        } else {
            None
        }
    };
    warnings.extend(annotations.warnings().iter().cloned());
    infos.extend(annotations.infos().iter().cloned());
    if !merged.push(window.rows) {
        return Ok(RangeOutcome::Bypassed);
    }
    // Nothing is published before the whole request joined the merge: a schema that changed
    // under the plan must leave the cache untouched rather than half filled. The prefix is
    // never published again; only what this read covered is new.
    if let Some(payload) = payload {
        // The entry keeps the span of source data the read folded: the points it stored,
        // extended back by the history their first point reaches.
        let dependency = TimeChunk::new(
            stored.start_ms().saturating_sub(dependency_history_ms),
            stored.end_ms(),
        );
        cache.insert(&key, dependency, Arc::new(payload), annotations);
    }
    merged.finish(CachedAnnotations::new(warnings, infos))
}

/// The resident spans that answer one contiguous prefix of `cacheable`, with the slice each
/// of them serves, in the order those slices concatenate.
///
/// One forward sweep over the start-sorted `hits`: every span the cursor has reached is
/// offered, and the furthest end among them is the next slice, so a span the prefix has
/// already answered only ever contributes its uncovered remainder. The sweep stops at the
/// first point no reached span covers, and it never returns to a span past it — the caller
/// reads from that gap onward.
///
/// An empty answer is a request the cache holds no prefix for: nothing is resident at its
/// first cacheable point, so the whole region is the one read, and that read is what fills
/// the span the next request of the same shape is served from.
fn covering_prefix(hits: &[Hit], cacheable: TimeChunk) -> Vec<(usize, TimeChunk)> {
    let mut slices = Vec::new();
    let mut cursor = cacheable.start_ms();
    // The spans the cursor has reached, ordered by the end each one reaches: the largest is
    // the slice that keeps the prefix one read shorter. A tie on the end is broken by the
    // largest stored start, which is the span whose stored bounds begin at the cursor — the
    // exact hit, served by handing out its payload instead of cutting it.
    let mut reached: BinaryHeap<(i64, i64, usize)> = BinaryHeap::new();
    let mut next = 0;
    loop {
        while next < hits.len() && hits[next].span.start_ms() <= cursor {
            reached.push((hits[next].span.end_ms(), hits[next].stored.start_ms(), next));
            next += 1;
        }
        // A span that ends at or before the cursor has nothing left the prefix may serve.
        while reached.peek().is_some_and(|(end, _, _)| *end <= cursor) {
            reached.pop();
        }
        // Every other reached span ends at or before this one, so the next round discards it:
        // this slice answers its whole remainder.
        let Some((end, _, index)) = reached.pop() else {
            break;
        };
        slices.push((index, TimeChunk::new(cursor, end)));
        cursor = end;
    }
    slices
}

/// One resident span that answers part of the request.
struct Hit {
    /// The part of the span the request may serve, cut to the cacheable region.
    span: TimeChunk,
    /// The span the entry is stored under, which `span` is cut to.
    stored: TimeChunk,
    payload: Arc<RecordBatches>,
    annotations: Arc<CachedAnnotations>,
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
        for row in 0..batch.num_rows() {
            let ms = timestamp_ms(batch, column, row)?;
            if ms < span.start_ms() || ms >= span.end_ms() {
                return Ok(true);
            }
        }
    }
    Ok(false)
}

/// The rows of `rows` whose timestamp falls inside `span`.
///
/// A hit answers a sub-span of the span it was stored under, and the points a read stored are
/// a sub-span of the window it read; either way the rows outside `span` belong to another
/// span of the request.
fn slice_span(rows: &RecordBatches, span: TimeChunk) -> server_error::Result<RecordBatches> {
    let schema = rows.schema();
    let mut kept = Vec::new();
    for batch in rows.iter() {
        if batch.num_rows() == 0 {
            continue;
        }
        let column = timestamp_column(batch)?;
        let mask = span_mask(batch, column, span)?;
        let filtered =
            datatypes::arrow::compute::filter_record_batch(batch.df_record_batch(), &mask)
                .map_err(|error| {
                    UnexpectedResultSnafu {
                        reason: format!("a hit's rows cannot be sliced to {span:?}: {error}"),
                    }
                    .build()
                })?;
        kept.push(RecordBatch::from_df_record_batch(schema.clone(), filtered));
    }
    RecordBatches::try_new(schema, kept)
        .map_err(BoxedError::new)
        .context(ExecuteQuerySnafu)
}

/// The mask [`slice_span`] keeps the rows of `batch` inside `span` with.
///
/// A timezone-free millisecond column is already the unit of the span bounds and holds no
/// null, so its values are the instants to compare directly; every other column is decoded
/// and converted per row, which is what a table of another unit or with nulls needs.
fn span_mask(
    batch: &RecordBatch,
    column: usize,
    span: TimeChunk,
) -> server_error::Result<BooleanArray> {
    let inside = |ms: i64| ms >= span.start_ms() && ms < span.end_ms();
    let array = batch.column(column);
    if let ArrowDataType::Timestamp(ArrowTimeUnit::Millisecond, None) = array.data_type()
        && array.null_count() == 0
        && let Some(timestamps) = array.as_any().downcast_ref::<TimestampMillisecondArray>()
    {
        let values =
            BooleanBuffer::collect_bool(timestamps.len(), |row| inside(timestamps.value(row)));
        return Ok(BooleanArray::new(values, None));
    }
    let mut mask = BooleanBuilder::with_capacity(batch.num_rows());
    for row in 0..batch.num_rows() {
        mask.append_value(inside(timestamp_ms(batch, column, row)?));
    }
    Ok(mask.finish())
}

/// The index of the column a window's rows are timestamped by.
///
/// The timestamp is the first timestamp-typed column, which is how a PromQL result
/// carries its evaluation grid whatever the column prefix is configured to.
fn timestamp_column(batch: &RecordBatch) -> server_error::Result<usize> {
    (0..batch.num_columns())
        .find(|index| {
            matches!(
                batch.column(*index).data_type(),
                ArrowDataType::Timestamp(_, _)
            )
        })
        .ok_or_else(|| {
            UnexpectedResultSnafu {
                reason: "a PromQL range result holds no timestamp column".to_string(),
            }
            .build()
        })
}

/// The millisecond instant of row `row` in the timestamp `column` of `batch`.
fn timestamp_ms(batch: &RecordBatch, column: usize, row: usize) -> server_error::Result<i64> {
    let array = batch.column(column);
    if array.is_null(row) {
        return Err(UnexpectedResultSnafu {
            reason: "a PromQL range result holds a row without a timestamp".to_string(),
        }
        .build());
    }
    datatypes::arrow_array::timestamp_array_value(array, row)
        .convert_to(TimeUnit::Millisecond)
        .map(|timestamp| timestamp.value())
        .ok_or_else(|| {
            UnexpectedResultSnafu {
                reason: "a row's timestamp does not fit milliseconds".to_string(),
            }
            .build()
        })
}

/// A copy of `rows`, which the cache hands out by shared reference.
///
/// The batches themselves are reference counted, so a copy shares their buffers; only
/// the list of batches is new, which is what keeps a cached payload immutable while a
/// result of its own is merged with the spans around it.
fn clone_rows(rows: &RecordBatches) -> server_error::Result<RecordBatches> {
    RecordBatches::try_new(rows.schema(), rows.iter().cloned().collect())
        .map_err(BoxedError::new)
        .context(ExecuteQuerySnafu)
}

/// `rows` as one batch, which is what a published span holds.
///
/// A span cut out of a read holds one batch per batch of that read, and a hit assembles such
/// a payload batch by batch, which measured ~30% more expensive per chunk than assembling a
/// single-batch payload. The copy is paid once, when the span is published, against a read
/// that dominates it; a payload that is already one batch keeps its buffers.
fn one_batch(rows: RecordBatches) -> server_error::Result<RecordBatches> {
    let schema = rows.schema();
    let batches = rows.take();
    if batches.len() <= 1 {
        return RecordBatches::try_new(schema, batches)
            .map_err(BoxedError::new)
            .context(ExecuteQuerySnafu);
    }
    let merged = merge_record_batches(schema.clone(), &batches)
        .map_err(BoxedError::new)
        .context(ExecuteQuerySnafu)?;
    RecordBatches::try_new(schema, vec![merged])
        .map_err(BoxedError::new)
        .context(ExecuteQuerySnafu)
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
    use std::time::{Duration, UNIX_EPOCH};

    use common_recordbatch::RecordBatch;
    use datatypes::prelude::ConcreteDataType;
    use datatypes::schema::{ColumnSchema, Schema};
    use datatypes::vectors::{
        Int64Vector, StringVector, TimestampMicrosecondVector, TimestampMillisecondVector,
        VectorRef,
    };
    use promql_parser::parser::parse;

    use datatypes::arrow::array::{Int64Array, TimestampMillisecondArray};
    use datatypes::arrow::datatypes::{DataType as ArrowDataType, Field, Schema as ArrowSchema};

    use super::*;
    use crate::promql_query_cache::{Insert, PromqlRollupCacheConfig, QueryRoute};

    /// One minute, the step every test statement evaluates on.
    const STEP_MS: i64 = 60_000;
    /// The points one fixed-width test span holds.
    const SPAN_STEPS: usize = 20;
    /// The width of one fixed-width test span.
    const SPAN_MS: i64 = SPAN_STEPS as i64 * STEP_MS;
    /// A five-minute-aligned instant, standing in for 10:00.
    const HEAD_MS: i64 = 36_000_000;
    /// The id the table every test reads resolves to.
    const CPU_TABLE_ID: u32 = 1024;

    fn at(ms: i64) -> SystemTime {
        UNIX_EPOCH + Duration::from_millis(ms.unsigned_abs())
    }

    /// The millisecond instant `time` names.
    fn millis(time: SystemTime) -> i64 {
        query::promql::label_values::signed_millis_since_epoch(time).unwrap()
    }

    /// A statement from `start_ms` over `points` grid points, stepping `step_ms`.
    fn range_stmt(expr: &str, start_ms: i64, points: u64, step_ms: i64) -> EvalStmt {
        EvalStmt {
            expr: parse(expr).expect("the expression parses"),
            start: at(start_ms),
            end: at(start_ms + (points as i64 - 1) * step_ms),
            interval: Duration::from_millis(step_ms.unsigned_abs()),
            lookback_delta: Duration::from_secs(300),
        }
    }

    /// The output schema [`rows_of`] answers under.
    fn plan_schema() -> PlanSchema {
        PlanSchema::of(&ArrowSchema::new(vec![Field::new(
            "point",
            ArrowDataType::Int64,
            false,
        )]))
    }

    fn identity(query: &str) -> QueryIdentity {
        QueryIdentity {
            tenant: "greptime".to_string(),
            catalog: "greptime".to_string(),
            schema: "public".to_string(),
            query: query.to_string(),
            // Every test query reads cpu; a test that wants another series set states
            // it in the query text.
            source_table: "cpu".to_string(),
            table_id: CPU_TABLE_ID,
            step_ms: STEP_MS,
            lookback_ms: 300_000,
            route: QueryRoute::Legacy,
            output_schema: plan_schema(),
            alias: None,
            read_preference: None,
        }
    }

    /// A cache whose tail is empty, so every point of a historical statement is cacheable.
    fn test_cache() -> PromqlRollupCache {
        let config =
            PromqlRollupCacheConfig::new(1 << 20, Duration::ZERO, Duration::from_secs(3_600))
                .expect("the test configuration is valid");
        PromqlRollupCache::new(config)
    }

    /// Rows the descriptor tests do not read: they only assert what the index remembers.
    fn payload() -> Arc<RecordBatches> {
        Arc::new(RecordBatches::empty())
    }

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

    /// The points of `stmt`'s evaluation grid, in order.
    fn grid_points(stmt: &EvalStmt) -> Vec<i64> {
        let grid = WindowGrid::of(stmt).expect("a window is on a grid");
        (0..grid.points())
            .map(|index| grid.point_ms(index).expect("the point fits"))
            .collect()
    }

    /// One row per point of `points`, stamped with the point and holding it as an integer
    /// as well.
    fn rows_at(points: &[i64]) -> RecordBatches {
        let schema = Arc::new(Schema::new(vec![
            ColumnSchema::new(
                "greptime_timestamp",
                ConcreteDataType::timestamp_millisecond_datatype(),
                false,
            ),
            ColumnSchema::new("point", ConcreteDataType::int64_datatype(), false),
        ]));
        let columns: Vec<VectorRef> = vec![
            Arc::new(TimestampMillisecondVector::from_vec(points.to_vec())),
            Arc::new(Int64Vector::from_vec(points.to_vec())),
        ];
        RecordBatches::try_new(
            schema.clone(),
            vec![RecordBatch::new(schema, columns).unwrap()],
        )
        .unwrap()
    }

    /// One row per grid point of `stmt`.
    fn rows_of(stmt: &EvalStmt) -> RecordBatches {
        rows_at(&grid_points(stmt))
    }

    /// The half-open span of `points` grid points starting at `start_ms`.
    fn span(start_ms: i64, points: i64) -> TimeChunk {
        TimeChunk::new(start_ms, start_ms + points * STEP_MS)
    }

    /// The points of the tests' grid inside `span`.
    fn points_in(span: TimeChunk) -> Vec<i64> {
        (HEAD_MS..span.end_ms())
            .step_by(STEP_MS as usize)
            .filter(|ms| *ms >= span.start_ms())
            .collect()
    }

    /// One row per point of `span`, as a completed read of it answered.
    fn rows_in(span: TimeChunk) -> RecordBatches {
        rows_at(&points_in(span))
    }

    /// Stores the rows a completed read of `span` answered, which is what a warm request
    /// publishes for the part of its read before the cutoff.
    fn fill(cache: &PromqlRollupCache, span: TimeChunk) {
        fill_with(
            cache,
            span,
            Arc::new(rows_in(span)),
            CachedAnnotations::default(),
        );
    }

    /// Stores `rows` as the entry of `span`, with what the read behind them recorded.
    fn fill_with(
        cache: &PromqlRollupCache,
        span: TimeChunk,
        rows: Arc<RecordBatches>,
        annotations: CachedAnnotations,
    ) {
        let key = SpanKey::new(identity("cpu"), span);
        let inserted = cache.insert(&key, span, rows, Arc::new(annotations));
        assert_eq!(
            Insert::Stored,
            inserted,
            "the test entry of {span:?} is stored"
        );
    }

    /// The points the resident entry of `span` holds, or [`None`] when nothing is stored
    /// under it.
    ///
    /// Every published payload is one batch, so no hit assembles a span batch by batch.
    fn stored(cache: &PromqlRollupCache, span: TimeChunk) -> Option<Vec<i64>> {
        match cache.lookup(&SpanKey::new(identity("cpu"), span)) {
            Lookup::Hit { payload, .. } => {
                assert!(
                    payload.iter().count() <= 1,
                    "the entry of {span:?} holds {} batches",
                    payload.iter().count()
                );
                Some(points(&payload))
            }
            Lookup::Miss(_) => None,
        }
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

    /// The length of the label [`wide_rows`] writes into every row.
    const WIDE_LABEL_BYTES: usize = 256;

    /// One row per grid point of `stmt` in one batch, under a label column wide enough
    /// that a span's share of the batch dwarfs what an entry's key and overhead add.
    fn wide_rows(stmt: &EvalStmt) -> RecordBatches {
        let points = grid_points(stmt);
        let labels = vec!["x".repeat(WIDE_LABEL_BYTES); points.len()];
        let schema = Arc::new(Schema::new(vec![
            ColumnSchema::new(
                "greptime_timestamp",
                ConcreteDataType::timestamp_millisecond_datatype(),
                false,
            ),
            ColumnSchema::new("label", ConcreteDataType::string_datatype(), false),
        ]));
        let columns: Vec<VectorRef> = vec![
            Arc::new(TimestampMillisecondVector::from_vec(points)),
            Arc::new(StringVector::from(labels)),
        ];
        RecordBatches::try_new(
            schema.clone(),
            vec![RecordBatch::new(schema, columns).unwrap()],
        )
        .unwrap()
    }

    /// Every point a result holds, in row order.
    fn points(result: &RecordBatches) -> Vec<i64> {
        let mut points = Vec::new();
        for batch in result.iter() {
            let column = batch
                .column_by_name("point")
                .expect("the result holds the point column")
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("the point column is an integer column");
            points.extend(column.values().iter().copied());
        }
        points
    }

    /// An executor that records the windows it was asked to plan and execute.
    #[derive(Default)]
    struct RecordingExecutor {
        windows: Mutex<Vec<(i64, i64)>>,
        /// The zero-based call at which the executor fails, when one is set.
        fail_at: Option<usize>,
        /// The warning every window the executor runs records.
        warns: Option<String>,
    }

    impl RecordingExecutor {
        fn failing_at(call: usize) -> Self {
            Self {
                fail_at: Some(call),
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
        async fn execute_window(&self, stmt: EvalStmt) -> server_error::Result<WindowOutput> {
            let call = {
                let mut windows = self.windows.lock().unwrap();
                windows.push((millis(stmt.start), millis(stmt.end)));
                windows.len() - 1
            };
            if self.fail_at == Some(call) {
                return Err(UnexpectedResultSnafu {
                    reason: format!("the executor was asked to fail on call {call}"),
                }
                .build());
            }
            let annotations = match &self.warns {
                Some(warning) => CachedAnnotations::new(vec![warning.clone()], vec![]),
                None => CachedAnnotations::default(),
            };
            Ok(WindowOutput {
                rows: rows_of(&stmt),
                annotations,
            })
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

    /// An executor that answers every window with the one wide batch of [`wide_rows`],
    /// so a span is always a slice of a batch larger than itself.
    struct WideBatchExecutor;

    #[async_trait]
    impl WindowExecutor for WideBatchExecutor {
        async fn execute_window(&self, stmt: EvalStmt) -> server_error::Result<WindowOutput> {
            Ok(WindowOutput {
                rows: wide_rows(&stmt),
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
        query: &str,
    ) -> server_error::Result<RangeOutcome> {
        // The wall clock is the real one and the tail is empty, so every point of a
        // historical statement is cacheable, and an entry is younger than the ttl unless a
        // test says otherwise.
        execute_range(executor, cache, identity(query), stmt, SystemTime::now()).await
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
        let cache = test_cache();
        // Nothing is resident at the request's first point, so the whole cacheable region is
        // the one read, and it is published under the span it covered: that entry is the
        // prefix the next request of this shape is served from.
        let stmt = range_stmt("cpu", HEAD_MS, 60, STEP_MS);
        let executor = RecordingExecutor::default();

        let rows = merged(run(&executor, &cache, &stmt, "cpu").await.unwrap());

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
        // The entry records the span of source data the read folded: its output span, back to
        // the history its first point reaches.
        let key = SpanKey::new(identity("cpu"), span(HEAD_MS, 60));
        assert_eq!(
            Some(TimeChunk::new(HEAD_MS - 300_000, HEAD_MS + 60 * STEP_MS)),
            cache.entry_dependency(&key)
        );
    }

    #[tokio::test]
    async fn a_cold_request_leaves_the_prefix_the_next_one_slides_over() {
        let cache = test_cache();
        let cold = range_stmt("cpu", HEAD_MS, 60, STEP_MS);
        merged(
            run(&RecordingExecutor::default(), &cache, &cold, "cpu")
                .await
                .unwrap(),
        );
        assert_eq!(1, cache.entry_count());

        // The same window one point later: fifty-nine of its sixty points are the entry the
        // cold request published, and only the point past it is read.
        let sliding = range_stmt("cpu", HEAD_MS + STEP_MS, 60, STEP_MS);
        let executor = RecordingExecutor::default();
        let rows = merged(run(&executor, &cache, &sliding, "cpu").await.unwrap());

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
        let cache = test_cache();
        fill(&cache, span(HEAD_MS, 40));

        // The same window one span later is answered by the part of the resident span it
        // shares, which is what a sliding dashboard does, and the points past it are the
        // one read.
        let sliding = range_stmt("cpu", HEAD_MS + SPAN_MS, 40, STEP_MS);
        let sliding_executor = RecordingExecutor::default();
        let slid = merged(
            run(&sliding_executor, &cache, &sliding, "cpu")
                .await
                .unwrap(),
        );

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
        assert_eq!(2, cache.entry_count(), "the read past it was published");
    }

    /// One row per element of `micros`, its point column repeating the value it holds, so a
    /// kept row is identifiable after a slice.
    fn rows_at_microseconds(micros: &[i64]) -> RecordBatches {
        let schema = Arc::new(Schema::new(vec![
            ColumnSchema::new(
                "greptime_timestamp",
                ConcreteDataType::timestamp_microsecond_datatype(),
                false,
            ),
            ColumnSchema::new("point", ConcreteDataType::int64_datatype(), false),
        ]));
        let columns: Vec<VectorRef> = vec![
            Arc::new(TimestampMicrosecondVector::from_vec(micros.to_vec())),
            Arc::new(Int64Vector::from_vec(micros.to_vec())),
        ];
        RecordBatches::try_new(
            schema.clone(),
            vec![RecordBatch::new(schema, columns).unwrap()],
        )
        .unwrap()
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
            HEAD_MS + STEP_MS,
            HEAD_MS + 3 * STEP_MS,
            HEAD_MS - 1,
            HEAD_MS + 4 * STEP_MS,
        ]);

        let batch = rows.iter().next().expect("the rows are one batch");
        let mask = span_mask(batch, 0, span).unwrap();
        assert_eq!(
            BooleanArray::from(vec![true, true, false, true, true, false, true]),
            mask,
            "the mask keeps the start and drops the end"
        );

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
    fn a_slice_below_the_epoch_keeps_the_same_bounds() {
        let span = TimeChunk::new(-5 * STEP_MS, -STEP_MS);
        let rows = rows_at(&[-6 * STEP_MS, -5 * STEP_MS, -3 * STEP_MS, -STEP_MS, 0]);

        let sliced = slice_span(&rows, span).unwrap();

        assert_eq!(vec![-5 * STEP_MS, -3 * STEP_MS], points(&sliced));
    }

    #[test]
    fn a_millisecond_timestamp_is_its_own_instant() {
        // The bounds are milliseconds, so a millisecond row needs no conversion at all: its
        // value is the instant compared, at the extremes of i64 included.
        let instants = [i64::MIN, -1, 0, STEP_MS, i64::MAX];
        let rows = rows_at(&instants);
        let batch = rows.iter().next().expect("the rows are one batch");
        for (row, instant) in instants.iter().enumerate() {
            assert_eq!(*instant, timestamp_ms(batch, 0, row).unwrap());
        }

        let sliced = slice_span(&rows, TimeChunk::new(i64::MIN, i64::MAX)).unwrap();

        assert_eq!(
            vec![i64::MIN, -1, 0, STEP_MS],
            points(&sliced),
            "the extremes are kept and the end stays exclusive"
        );
    }

    #[test]
    fn a_microsecond_column_is_converted_row_by_row() {
        // Another unit is decoded and converted per row: a microsecond inside a millisecond
        // of the start is kept, the one just before it is not.
        let span = TimeChunk::new(HEAD_MS, HEAD_MS + 2 * STEP_MS);
        let rows = rows_at_microseconds(&[
            (HEAD_MS + 2 * STEP_MS) * 1_000,
            HEAD_MS * 1_000 - 1,
            HEAD_MS * 1_000,
            HEAD_MS * 1_000 + 999,
            (HEAD_MS + 2 * STEP_MS) * 1_000 - 1,
            (HEAD_MS + 3 * STEP_MS) * 1_000,
        ]);

        let sliced = slice_span(&rows, span).unwrap();

        assert_eq!(
            vec![
                HEAD_MS * 1_000,
                HEAD_MS * 1_000 + 999,
                (HEAD_MS + 2 * STEP_MS) * 1_000 - 1,
            ],
            points(&sliced),
            "the end stays exclusive and a microsecond before the start is dropped"
        );
    }

    #[test]
    fn a_row_without_a_timestamp_is_still_an_error() {
        let schema = Arc::new(Schema::new(vec![
            ColumnSchema::new(
                "greptime_timestamp",
                ConcreteDataType::timestamp_millisecond_datatype(),
                true,
            ),
            ColumnSchema::new("point", ConcreteDataType::int64_datatype(), false),
        ]));
        let timestamps = TimestampMillisecondArray::from_iter([Some(HEAD_MS), None]);
        let columns: Vec<VectorRef> = vec![
            Arc::new(TimestampMillisecondVector::new(timestamps)),
            Arc::new(Int64Vector::from_vec(vec![0, STEP_MS])),
        ];
        let rows = RecordBatches::try_new(
            schema.clone(),
            vec![RecordBatch::new(schema, columns).unwrap()],
        )
        .unwrap();

        let error = slice_span(&rows, TimeChunk::new(HEAD_MS, HEAD_MS + SPAN_MS)).unwrap_err();

        assert!(
            error.to_string().contains("without a timestamp"),
            "a row without a timestamp is an error, not a dropped row: {error}"
        );
    }

    #[tokio::test]
    async fn a_whole_span_hit_serves_the_stored_batches() {
        let cache = test_cache();
        let resident = span(HEAD_MS, SPAN_STEPS as i64);
        fill(&cache, resident);
        let Lookup::Hit { payload, .. } = cache.lookup(&SpanKey::new(identity("cpu"), resident))
        else {
            panic!("the filled span is resident");
        };
        let resident_rows: &RecordBatches = &payload;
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
        let exact = range_stmt("cpu", HEAD_MS, SPAN_STEPS as u64, STEP_MS);
        let served = merged(
            run(&ForbiddenExecutor, &cache, &exact, "cpu")
                .await
                .unwrap(),
        );
        assert_eq!(points(resident_rows), points(&served));
        assert!(
            shares(&served, resident_rows),
            "an exact hit re-slices nothing: it serves the stored batches"
        );

        // A sub-span of the entry is answered with the rows its slice holds, which no stored
        // batch can stand in for.
        let partial = range_stmt("cpu", HEAD_MS + 10 * STEP_MS, 10, STEP_MS);
        let served = merged(
            run(&ForbiddenExecutor, &cache, &partial, "cpu")
                .await
                .unwrap(),
        );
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
    async fn a_stored_span_is_charged_the_rows_it_holds() {
        let cache = test_cache();
        fill_with(
            &cache,
            span(HEAD_MS, SPAN_STEPS as i64),
            Arc::new(wide_rows(&range_stmt(
                "cpu",
                HEAD_MS,
                SPAN_STEPS as u64,
                STEP_MS,
            ))),
            CachedAnnotations::default(),
        );
        // The read past the prefix is published as the read's own batch: it is charged what
        // it holds, and nothing is cut out of a larger buffer.
        let stmt = range_stmt("cpu", HEAD_MS, 40, STEP_MS);
        let window_bytes = u64::try_from(
            wide_rows(&range_stmt(
                "cpu",
                HEAD_MS + SPAN_MS,
                SPAN_STEPS as u64,
                STEP_MS,
            ))
            .iter()
            .map(|batch| batch.buffer_memory_size())
            .sum::<usize>(),
        )
        .unwrap();

        merged(run(&WideBatchExecutor, &cache, &stmt, "cpu").await.unwrap());

        assert_eq!(2, cache.entry_count());
        assert!(
            cache.byte_count() >= window_bytes,
            "the entry is charged the rows it holds: {} bytes charged for one \
             {window_bytes}-byte window",
            cache.byte_count()
        );
    }

    #[tokio::test]
    async fn a_published_span_holds_one_batch() {
        let cache = test_cache();
        fill(&cache, span(HEAD_MS, SPAN_STEPS as i64));
        // The read answers twenty batches for the twenty points past the prefix. What a hit
        // assembles is what is published, so the span is stored as one batch.
        let stmt = range_stmt("cpu", HEAD_MS, 40, STEP_MS);

        let rows = merged(
            run(&PerPointBatchExecutor, &cache, &stmt, "cpu")
                .await
                .unwrap(),
        );

        assert_eq!(points_in(span(HEAD_MS, 40)), points(&rows));
        assert_eq!(
            Some(points_in(span(HEAD_MS + SPAN_MS, 20))),
            stored(&cache, span(HEAD_MS + SPAN_MS, 20)),
            "the read of twenty batches is published as one"
        );
    }

    #[tokio::test]
    async fn an_edge_is_stored_as_the_span_it_read() {
        let cache = test_cache();
        fill(&cache, span(HEAD_MS, SPAN_STEPS as i64));
        // Forty-two points: an unaligned two-point edge is no longer a reason to keep the
        // read out of the cache — the key is the span that was read.
        let stmt = range_stmt("cpu", HEAD_MS, 42, STEP_MS);
        let executor = RecordingExecutor::default();

        let rows = merged(run(&executor, &cache, &stmt, "cpu").await.unwrap());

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
        assert_eq!(2, cache.entry_count());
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
        let cache = test_cache();
        fill(&cache, span(HEAD_MS, SPAN_STEPS as i64));
        let stmt = range_stmt("cpu", HEAD_MS, 40, STEP_MS);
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
                execute_range(&executor, &cache, identity("cpu"), &stmt, now)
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
        let cache = test_cache();
        fill(&cache, span(HEAD_MS, SPAN_STEPS as i64));
        // Forty points, and the cutoff sits five points past the prefix: the one read covers
        // the rest of the cacheable region and the whole tail, and only its older part is
        // published.
        let stmt = range_stmt("cpu", HEAD_MS, 40, STEP_MS);
        let now = at(HEAD_MS + 25 * STEP_MS);

        let executor = RecordingExecutor::default();
        merged(
            execute_range(&executor, &cache, identity("cpu"), &stmt, now)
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
        assert_eq!(2, cache.entry_count(), "and nothing else is new");
    }

    #[tokio::test]
    async fn a_failing_read_publishes_nothing() {
        let cache = test_cache();
        fill(&cache, span(HEAD_MS, SPAN_STEPS as i64));
        let stmt = range_stmt("cpu", HEAD_MS, 40, STEP_MS);
        // The one read fails, so nothing was consumed and nothing may be offered as a result
        // or as an entry.
        let failing = RecordingExecutor::failing_at(0);
        assert!(run(&failing, &cache, &stmt, "cpu").await.is_err());
        assert_eq!(1, cache.entry_count(), "the failed read published nothing");
        assert_eq!(stored(&cache, span(HEAD_MS + SPAN_MS, 20)), None);
    }

    #[tokio::test]
    async fn a_read_of_another_schema_bypasses_the_cache() {
        let cache = test_cache();
        fill(&cache, span(HEAD_MS, SPAN_STEPS as i64));
        // The read past the prefix ran after the table's schema changed, so its rows cannot
        // be concatenated with the prefix's: the request runs its original plan instead of
        // answering with a merge no plan produced.
        let stmt = range_stmt("cpu", HEAD_MS, 42, STEP_MS);
        assert!(
            matches!(
                run(&AnotherSchemaExecutor, &cache, &stmt, "cpu")
                    .await
                    .unwrap(),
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
        let cache = test_cache();
        fill(&cache, span(HEAD_MS, 40));

        // A five-point request inside the resident span is answered by a slice of it: a short
        // query used to have to cover a whole chunk and never reached the cache at all.
        let narrow = range_stmt("cpu", HEAD_MS + 7 * STEP_MS, 5, STEP_MS);
        let rows = merged(
            run(&ForbiddenExecutor, &cache, &narrow, "cpu")
                .await
                .unwrap(),
        );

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
    async fn a_request_inside_one_resident_span_executes_nothing() {
        let cache = test_cache();
        fill(&cache, span(HEAD_MS, 60));
        // The request is inside the resident span on both ends: there is no point left to
        // read, so nothing executes.
        let stmt = range_stmt("cpu", HEAD_MS + 10 * STEP_MS, 40, STEP_MS);

        let rows = merged(run(&ForbiddenExecutor, &cache, &stmt, "cpu").await.unwrap());

        assert_eq!(points_in(span(HEAD_MS + 10 * STEP_MS, 40)), points(&rows));
        assert_eq!(1, cache.hit_count(), "the one span was served");
        assert_eq!(1, cache.entry_count(), "a full hit stores nothing new");
    }

    #[tokio::test]
    async fn a_sliding_request_is_served_its_prefix_and_reads_one_tail() {
        let cache = test_cache();
        fill(&cache, span(HEAD_MS, 60));
        // One point further on than the resident span reaches: the shared 59 points are
        // served, and the one point past them is the only read.
        let stmt = range_stmt("cpu", HEAD_MS + STEP_MS, 60, STEP_MS);
        let executor = RecordingExecutor::default();

        let rows = merged(run(&executor, &cache, &stmt, "cpu").await.unwrap());

        assert_eq!(
            vec![(HEAD_MS + 60 * STEP_MS, HEAD_MS + 60 * STEP_MS)],
            executor.windows(),
            "only the point past the prefix reaches the executor"
        );
        assert_eq!(
            (1..61)
                .map(|index| HEAD_MS + index * STEP_MS)
                .collect::<Vec<_>>(),
            points(&rows),
            "the answer is every point of the request, in time order"
        );
        assert_eq!(1, cache.hit_count());
        assert_eq!(
            Some(vec![HEAD_MS + 60 * STEP_MS]),
            stored(&cache, span(HEAD_MS + 60 * STEP_MS, 1)),
            "the point that was read is the entry"
        );
        assert_eq!(
            2,
            cache.entry_count(),
            "and the prefix is not published again"
        );
    }

    #[tokio::test]
    async fn a_request_past_the_resident_span_reads_one_tail() {
        let cache = test_cache();
        fill(&cache, span(HEAD_MS, 60));
        // Twenty points past the end of the resident span: the prefix is served and the
        // twenty points are one read, not one read per span of the cache's own choosing.
        let stmt = range_stmt("cpu", HEAD_MS, 80, STEP_MS);
        let executor = RecordingExecutor::default();

        let rows = merged(run(&executor, &cache, &stmt, "cpu").await.unwrap());

        assert_eq!(
            vec![(HEAD_MS + 60 * STEP_MS, HEAD_MS + 79 * STEP_MS)],
            executor.windows(),
            "the points past the prefix are one read"
        );
        assert_eq!(
            (0..80)
                .map(|index| HEAD_MS + index * STEP_MS)
                .collect::<Vec<_>>(),
            points(&rows)
        );
        assert_eq!(1, cache.hit_count());
        // The read is published under the span it covered, and the entry records the source
        // data it folded: back to the history its first point reaches.
        let tail = span(HEAD_MS + 60 * STEP_MS, 20);
        let key = SpanKey::new(identity("cpu"), tail);
        assert_eq!(
            Some(TimeChunk::new(tail.start_ms() - 300_000, tail.end_ms())),
            cache.entry_dependency(&key)
        );
        assert_eq!(2, cache.entry_count());
    }

    #[tokio::test]
    async fn a_hole_after_the_prefix_is_read_once_with_the_rest_of_the_request() {
        let cache = test_cache();
        fill(&cache, span(HEAD_MS, 20));
        fill(&cache, span(HEAD_MS + 40 * STEP_MS, 20));
        // Both ends of the request are resident, but the twenty points between them are not:
        // the prefix ends at the gap, and everything from it onward — the gap, the resident
        // span past it and the tail — is one read.
        let stmt = range_stmt("cpu", HEAD_MS, 60, STEP_MS);
        let executor = RecordingExecutor::default();

        let rows = merged(run(&executor, &cache, &stmt, "cpu").await.unwrap());

        assert_eq!(
            vec![(HEAD_MS + 20 * STEP_MS, HEAD_MS + 59 * STEP_MS)],
            executor.windows(),
            "the gap and everything past it are one read"
        );
        assert_eq!(
            points_in(span(HEAD_MS, 60)),
            points(&rows),
            "the answer holds every point of the request"
        );
        assert_eq!(1, cache.hit_count(), "the prefix before the gap was served");
        assert_eq!(
            Some(points_in(span(HEAD_MS + 20 * STEP_MS, 40))),
            stored(&cache, span(HEAD_MS + 20 * STEP_MS, 40)),
            "the read is published under the span it covered"
        );
        assert_eq!(
            3,
            cache.entry_count(),
            "the two resident spans and the read"
        );

        // The gap is filled now, so the repeat is answered by the resident spans alone.
        let rows = merged(run(&ForbiddenExecutor, &cache, &stmt, "cpu").await.unwrap());

        assert_eq!(points_in(span(HEAD_MS, 60)), points(&rows));
        assert_eq!(
            3,
            cache.hit_count(),
            "the repeat serves the gap without a read"
        );
    }

    #[tokio::test]
    async fn a_request_starting_before_the_cache_is_read_once_and_published() {
        let cache = test_cache();
        fill(&cache, span(HEAD_MS + 20 * STEP_MS, 40));
        // The resident span starts after the request's first point, so the cache holds no
        // prefix for it: the whole region is the one read, and it is published as one span.
        // The resident span stays; the next request of this shape is served from the wider
        // entry the read published.
        let stmt = range_stmt("cpu", HEAD_MS, 60, STEP_MS);
        let executor = RecordingExecutor::default();

        let rows = merged(run(&executor, &cache, &stmt, "cpu").await.unwrap());

        assert_eq!(
            vec![(HEAD_MS, HEAD_MS + 59 * STEP_MS)],
            executor.windows(),
            "the whole region is one read"
        );
        assert_eq!(points_in(span(HEAD_MS, 60)), points(&rows));
        assert_eq!(0, cache.hit_count(), "no span of it was served");
        assert_eq!(2, cache.entry_count(), "the read published the wider span");
        assert_eq!(
            Some(points_in(span(HEAD_MS, 60))),
            stored(&cache, span(HEAD_MS, 60))
        );

        // The next request of the same shape is served whole, from the wider entry.
        let repeated = range_stmt("cpu", HEAD_MS, 60, STEP_MS);
        let rows = merged(
            run(&ForbiddenExecutor, &cache, &repeated, "cpu")
                .await
                .unwrap(),
        );
        assert_eq!(points_in(span(HEAD_MS, 60)), points(&rows));
        assert_eq!(1, cache.hit_count(), "the wider entry serves the repeat");
    }

    #[tokio::test]
    async fn a_statement_outside_the_allowlist_bypasses_the_cache() {
        let cache = test_cache();
        // `avg` is not the one aggregate the window allowlist admits.
        let stmt = range_stmt("avg(cpu)", HEAD_MS, 10, STEP_MS);

        assert!(matches!(
            run(&ForbiddenExecutor, &cache, &stmt, "avg(cpu)")
                .await
                .unwrap(),
            RangeOutcome::Bypassed
        ));
        assert_eq!(0, cache.entry_count());
    }

    #[tokio::test]
    async fn a_coverage_inside_the_tail_bypasses_the_cache() {
        let cache = test_cache();
        // Every point is at or after the cutoff, so nothing may be stored and the request is
        // the caller's own plan.
        let stmt = range_stmt("cpu", HEAD_MS, 19, STEP_MS);

        assert!(matches!(
            execute_range(
                &ForbiddenExecutor,
                &cache,
                identity("cpu"),
                &stmt,
                at(HEAD_MS - STEP_MS),
            )
            .await
            .unwrap(),
            RangeOutcome::Bypassed
        ));
        assert_eq!(0, cache.entry_count());
    }

    #[tokio::test]
    async fn a_request_of_another_identity_is_not_served() {
        let cache = test_cache();
        fill(&cache, span(HEAD_MS, 40));
        assert_eq!(1, cache.entry_count());

        // The same series set on another step is another identity, so its spans are never
        // looked up in this one's: it is a cold request of its own identity.
        let stepped = range_stmt("cpu", HEAD_MS, 40, 2 * STEP_MS);
        let mut stepped_identity = identity("cpu");
        stepped_identity.step_ms = 2 * STEP_MS;
        let executor = RecordingExecutor::default();
        merged(
            execute_range(
                &executor,
                &cache,
                stepped_identity,
                &stepped,
                SystemTime::now(),
            )
            .await
            .unwrap(),
        );
        assert_eq!(1, executor.windows().len(), "the other grid was read once");
        assert_eq!(0, cache.hit_count(), "nothing was served across identities");

        // A query that selects other series is another identity as well.
        let other = range_stmt("cpu{code=\"500\"}", HEAD_MS, 40, STEP_MS);
        let executor = RecordingExecutor::default();
        merged(
            run(&executor, &cache, &other, "cpu{code=\"500\"}")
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
        let cache = test_cache();
        fill(&cache, span(HEAD_MS, SPAN_STEPS as i64));
        let stmt = range_stmt("cpu", HEAD_MS, 40, STEP_MS);
        let warning = "encountered a mix of float and native histogram samples";

        // The read past the prefix records the warning. The request that ran it reports the
        // message, and the read is not published: a message belongs to the window that
        // produced it, not to the points it stored.
        let annotated = RecordingExecutor::warning(warning);
        let cold = run(&annotated, &cache, &stmt, "cpu").await.unwrap();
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
        let warm = run(&again, &cache, &stmt, "cpu").await.unwrap();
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
        let silent = range_stmt("cpu", HEAD_MS, 40, STEP_MS);
        let filled = run(&RecordingExecutor::default(), &cache, &silent, "cpu")
            .await
            .unwrap();
        assert!(recorded(&filled).is_empty());
        assert_eq!(warm_points, points(&merged(filled)));
        assert_eq!(
            Some(points_in(span(HEAD_MS + SPAN_MS, 20))),
            stored(&cache, span(HEAD_MS + SPAN_MS, 20)),
            "the silent read published the span it covered"
        );
        let served = merged(
            run(&ForbiddenExecutor, &cache, &silent, "cpu")
                .await
                .unwrap(),
        );
        assert_eq!(points_in(span(HEAD_MS, 40)), points(&served));
        assert_eq!(5, cache.hit_count(), "the silent fill is served whole");
    }

    #[tokio::test]
    async fn a_read_over_the_byte_budget_is_never_published() {
        // The bytes one span is charged, measured on a cache big enough to keep it.
        let measured = test_cache();
        fill(&measured, span(HEAD_MS, SPAN_STEPS as i64));
        let per_span = measured.byte_count();

        // A budget one byte short of that span: the same payload is refused before it is
        // packed, while the cache that can hold it accepts it.
        let tiny =
            PromqlRollupCacheConfig::new(per_span - 1, Duration::ZERO, Duration::from_secs(3_600))
                .expect("the test configuration is valid");
        let budgeted = PromqlRollupCache::new(tiny);
        let key = SpanKey::new(identity("cpu"), span(HEAD_MS, SPAN_STEPS as i64));
        let rows = rows_in(key.span());
        assert!(
            !budgeted.payload_fits(&key, &rows, &CachedAnnotations::default()),
            "a span charged more than the budget does not fit it"
        );
        assert!(measured.payload_fits(&key, &rows, &CachedAnnotations::default()));

        // The request answers every point anyway, and the read the budget could not hold
        // publishes nothing: the request after it reads the region again instead of being
        // served from an entry the budget would evict.
        let stmt = range_stmt("cpu", HEAD_MS, 40, STEP_MS);
        let cold = merged(
            run(&RecordingExecutor::default(), &budgeted, &stmt, "cpu")
                .await
                .unwrap(),
        );
        assert_eq!(points_in(span(HEAD_MS, 40)), points(&cold));
        assert_eq!(
            0,
            budgeted.entry_count(),
            "the read over the budget published nothing"
        );

        let again = RecordingExecutor::default();
        let warm = merged(run(&again, &budgeted, &stmt, "cpu").await.unwrap());
        assert_eq!(points(&cold), points(&warm));
        assert_eq!(
            vec![(HEAD_MS, HEAD_MS + 39 * STEP_MS)],
            again.windows(),
            "the whole region is read again"
        );
        assert_eq!(0, budgeted.hit_count(), "nothing was served");
    }

    #[tokio::test]
    async fn a_span_hit_replays_the_annotations_of_the_read_that_filled_it() {
        let cache = test_cache();
        // One read filled forty points and recorded its warning once.
        let warning = "encountered a mix of float and native histogram samples";
        fill_with(
            &cache,
            span(HEAD_MS, 40),
            Arc::new(rows_in(span(HEAD_MS, 40))),
            CachedAnnotations::new(vec![warning.to_string()], vec![]),
        );

        // A request for the second half alone is served a slice of that span, and with it
        // the messages of the read that filled it: annotations belong to the read, which
        // covered points outside the slice.
        let second = range_stmt("cpu", HEAD_MS + SPAN_MS, SPAN_STEPS as u64, STEP_MS);
        let warm = run(&ForbiddenExecutor, &cache, &second, "cpu")
            .await
            .unwrap();
        assert_eq!(
            vec![warning.to_string()],
            recorded(&warm).warnings(),
            "the slice replays the read that filled it, not its own attribution"
        );
        assert_eq!(1, cache.hit_count());
    }

    #[tokio::test]
    async fn a_read_that_records_an_annotation_publishes_nothing() {
        let cache = test_cache();
        fill(&cache, span(HEAD_MS, SPAN_STEPS as i64));
        // Forty-two points: the read past the prefix is one unaligned span, and it is not
        // published, because the message it recorded belongs to the window it ran.
        let stmt = range_stmt("cpu", HEAD_MS, 42, STEP_MS);
        let executor = RecordingExecutor::warning("the edge span warned");

        let cold = run(&executor, &cache, &stmt, "cpu").await.unwrap();
        assert_eq!(1, cache.entry_count(), "the edge read is not an entry");
        assert_eq!(
            vec!["the edge span warned".to_string()],
            recorded(&cold).warnings(),
            "the read recorded one message"
        );

        // Nothing was published, so the next request runs the same read and reports the
        // message of its own window rather than replaying the first one's.
        let warm = run(
            &RecordingExecutor::warning("the edge span warned"),
            &cache,
            &stmt,
            "cpu",
        )
        .await
        .unwrap();
        assert_eq!(
            vec!["the edge span warned".to_string()],
            recorded(&warm).warnings()
        );
        assert_eq!(points(&merged(cold)), points(&merged(warm)));
        assert_eq!(1, cache.entry_count());
    }

    #[tokio::test]
    async fn an_empty_read_is_stored_as_the_complete_answer_it_is() {
        let cache = test_cache();
        fill(&cache, span(HEAD_MS, SPAN_STEPS as i64));
        // The read answers nothing for the twenty points it holds in the middle: it is still
        // read to the end, so their absence is part of the answer and of the entry.
        let stmt = range_stmt("cpu", HEAD_MS, 60, STEP_MS);
        let expected = (0..60)
            .map(|index| HEAD_MS + index * STEP_MS)
            .filter(|ms| !(HEAD_MS + SPAN_MS..HEAD_MS + 2 * SPAN_MS).contains(ms))
            .collect::<Vec<_>>();

        let cold = merged(
            run(&EmptyMiddleSpanExecutor, &cache, &stmt, "cpu")
                .await
                .unwrap(),
        );
        assert_eq!(expected, points(&cold));
        assert_eq!(
            2,
            cache.entry_count(),
            "the span that read no rows for its middle is an entry anyway"
        );

        // The warm request executes nothing at all, the points without rows included.
        let hits_before = cache.hit_count();
        let warm = merged(run(&ForbiddenExecutor, &cache, &stmt, "cpu").await.unwrap());
        assert_eq!(expected, points(&warm));
        assert_eq!(
            hits_before + 2,
            cache.hit_count(),
            "both resident spans were served"
        );

        // A request for the points the read answered nothing for is answered from the entry,
        // under the schema of the read rather than as a batch without columns.
        let empty = range_stmt("cpu", HEAD_MS + SPAN_MS, SPAN_STEPS as u64, STEP_MS);
        let rows = merged(
            run(&ForbiddenExecutor, &cache, &empty, "cpu")
                .await
                .unwrap(),
        );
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
    async fn a_span_without_annotations_stays_empty_across_hits() {
        let cache = test_cache();
        fill(&cache, span(HEAD_MS, 40));
        let stmt = range_stmt("cpu", HEAD_MS, 40, STEP_MS);

        let warm = run(&ForbiddenExecutor, &cache, &stmt, "cpu").await.unwrap();
        assert!(recorded(&warm).is_empty());
    }

    #[tokio::test]
    async fn two_adjacent_resident_spans_join_into_one_prefix() {
        let cache = test_cache();
        // Two adjacent resident spans, the second of them a single point: nothing about a
        // span key needs a minimum width, and the two are contiguous.
        fill(&cache, span(HEAD_MS, SPAN_STEPS as i64));
        fill(&cache, span(HEAD_MS + SPAN_MS, 1));
        assert_eq!(2, cache.entry_count());

        // The request starts one point into the first span and ends one point past the
        // second: one point is left over, and it is the only read.
        let stmt = range_stmt("cpu", HEAD_MS + STEP_MS, SPAN_STEPS as u64 + 2, STEP_MS);
        let executor = RecordingExecutor::default();
        let rows = merged(run(&executor, &cache, &stmt, "cpu").await.unwrap());

        assert_eq!(
            vec![(HEAD_MS + 21 * STEP_MS, HEAD_MS + 22 * STEP_MS)],
            executor.windows(),
            "only the two points both resident spans leave out reach the executor"
        );
        assert_eq!(
            3,
            cache.entry_count(),
            "the only new span is the read, not the merged answer"
        );
        assert_eq!(
            2,
            cache.hit_count(),
            "both resident spans contributed a slice"
        );
        assert_eq!(
            (0..SPAN_STEPS as i64 + 2)
                .map(|index| HEAD_MS + (index + 1) * STEP_MS)
                .collect::<Vec<_>>(),
            points(&rows)
        );
    }

    #[tokio::test]
    async fn overlapping_resident_spans_answer_a_request_without_executing() {
        let cache = test_cache();
        // Two spans that overlap each other, the second reaching past the first: a request
        // for the whole range is answered by the two of them and reads nothing.
        fill(&cache, span(HEAD_MS, 50));
        fill(&cache, span(HEAD_MS + 40 * STEP_MS, 60));
        assert_eq!(2, cache.entry_count());

        let stmt = range_stmt("cpu", HEAD_MS, 100, STEP_MS);
        let rows = merged(run(&ForbiddenExecutor, &cache, &stmt, "cpu").await.unwrap());

        // The overlap is answered once: the second span only contributes the part the first
        // does not cover, so no point is merged twice.
        assert_eq!(
            (0..100)
                .map(|index| HEAD_MS + index * STEP_MS)
                .collect::<Vec<_>>(),
            points(&rows)
        );
        assert_eq!(
            2,
            cache.hit_count(),
            "two slices, not three: the overlap is answered once"
        );
        assert_eq!(2, cache.entry_count());
    }

    #[tokio::test]
    async fn another_phase_of_the_same_grid_is_never_served() {
        let cache = test_cache();
        fill(&cache, span(HEAD_MS, 40));

        // The same step, but starting half a step later: its points are not the resident
        // span's points, so nothing of it may answer this request. It is a cold request of
        // its own phase, and its read publishes an entry of that phase.
        let shifted = range_stmt("cpu", HEAD_MS + STEP_MS / 2, 40, STEP_MS);
        let executor = RecordingExecutor::default();
        merged(run(&executor, &cache, &shifted, "cpu").await.unwrap());

        assert_eq!(1, executor.windows().len(), "the other phase was read once");
        assert_eq!(0, cache.hit_count(), "no span crosses a phase");
        assert_eq!(2, cache.entry_count(), "the read published its own phase");
    }

    #[tokio::test]
    async fn rows_outside_their_window_are_never_published() {
        let cache = test_cache();
        fill(&cache, span(HEAD_MS, SPAN_STEPS as i64));
        let stmt = range_stmt("cpu", HEAD_MS, 40, STEP_MS);

        // A window that answers a point past its own end did not answer the span it was
        // asked for: dropping the row would look right and answer wrong.
        let outcome = run(&StrayRowExecutor, &cache, &stmt, "cpu").await.unwrap();

        assert!(
            matches!(outcome, RangeOutcome::Bypassed),
            "a window whose rows leave it bypasses the cache"
        );
        assert_eq!(1, cache.entry_count(), "nothing of it is published");
        assert_eq!(
            1,
            cache.partition_count(),
            "and no descriptor is left behind"
        );
    }

    #[test]
    fn a_descriptor_lives_and_dies_with_its_entry() {
        let cache = test_cache();
        let span = TimeChunk::new(HEAD_MS, HEAD_MS + SPAN_STEPS as i64 * STEP_MS);
        let key = SpanKey::new(identity("cpu"), span);
        let request = TimeChunk::new(HEAD_MS, HEAD_MS + SPAN_STEPS as i64 * STEP_MS);
        let identity = Arc::new(identity("cpu"));

        assert_eq!(
            cache.insert(&key, span, payload(), Arc::default()),
            Insert::Stored
        );
        assert_eq!(1, cache.candidates(&identity, request).len());
        assert_eq!(
            cache.descriptor_generation(&key),
            cache.entry_generation(&key)
        );

        // Replacing the same key keeps exactly one descriptor, and it names the newer entry.
        assert_eq!(
            cache.insert(&key, span, payload(), Arc::default()),
            Insert::Stored
        );
        assert_eq!(
            1,
            cache.candidates(&identity, request).len(),
            "a replacement leaves one descriptor"
        );
        assert_eq!(
            cache.descriptor_generation(&key),
            cache.entry_generation(&key)
        );

        // Clearing the cache drops every descriptor with its entry.
        cache.clear();
        assert_eq!(0, cache.partition_count());
        assert!(cache.candidates(&identity, request).is_empty());
    }

    #[test]
    fn concurrent_inserts_of_one_key_leave_one_descriptor() {
        let cache = Arc::new(test_cache());
        let span = TimeChunk::new(HEAD_MS, HEAD_MS + SPAN_STEPS as i64 * STEP_MS);
        let key = SpanKey::new(identity("cpu"), span);

        // The hook sleeps inside publication, so a writer that reaches the cache while another
        // one describes it waits for it: the two writes serialize and still have to leave one
        // entry and the descriptor of that entry.
        cache.set_describe_hook(Some(Arc::new(|| {
            std::thread::sleep(Duration::from_millis(50));
        })));
        let mut handles = Vec::new();
        for _ in 0..2 {
            let cache = Arc::clone(&cache);
            let key = key.clone();
            handles.push(std::thread::spawn(move || {
                cache.insert(&key, span, payload(), Arc::default());
            }));
        }
        for handle in handles {
            handle.join().expect("the writer thread finished");
        }

        // Whatever order the two writes reach moka in, the index describes exactly the entry
        // that is resident, at the generation that entry was written with.
        assert_eq!(1, cache.entry_count(), "the two writes are one entry");
        assert_eq!(
            cache.descriptor_generation(&key),
            cache.entry_generation(&key),
            "the descriptor names the entry that is resident"
        );
    }
}
