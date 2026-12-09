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
//! [`PromqlRollupCache::plan`] splits the statement into canonical chunks and direct
//! spans. A hit serves the stored rows; a run of adjacent misses executes one subwindow
//! ([`windowed_eval_stmt`]) covering the whole run, reads it to the end, and publishes
//! each chunk of it under the sequence the read reported; a direct span (the partial
//! chunks at either edge and the tail) is executed and never inserted. There is no
//! single-flight: concurrent misses on one chunk each execute it.
//!
//! A fill is published only when the read behind it reported the region sequences it
//! opened at and named exactly the table the request was admitted for: a payload whose
//! read cannot be ordered against a background invalidation, or that was read from
//! another incarnation of the name, is never published, and the request answers from the
//! rows it read.
//!
//! Annotations are recorded per window read, not per chunk: a run of consecutive misses
//! is one read, so every chunk of the run carries that read's warnings and infos
//! ([`CachedAnnotations`]). A hit replays the messages of the read behind it, which may
//! mention points outside the chunk it serves.
//!
//! [`windowed_eval_stmt`]: query::promql::window::windowed_eval_stmt

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::SystemTime;

use async_trait::async_trait;
use client::OutputData;
use common_base::cancellation::{CancellableFuture, CancellationHandle};
use common_error::ext::BoxedError;
use common_query::promql_annotations::{PromqlAnnotationCollector, promql_annotation_collector};
use common_recordbatch::{RecordBatch, RecordBatches};
use common_time::timestamp::TimeUnit;
use datafusion::logical_expr::LogicalPlan;
use datafusion::physical_plan::ExecutionPlan;
use datatypes::arrow::datatypes::DataType as ArrowDataType;
use datatypes::schema::{Schema, SchemaRef};
use promql_parser::parser::EvalStmt;
use query::metrics::terminal_recordbatch_metrics_from_plan;
use query::options::FLOW_RETURN_REGION_SEQ;
use query::parser::{PromQuery, QueryStatement};
use query::plan::scanned_table_ids;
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
    Admission, CachedAnnotations, ChunkPlan, DirectSpan, Lookup, PlanSchema, PromqlRollupCache,
    QueryIdentity, QueryRoute, SourceTable, TimeChunk, TimeChunkKey,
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
        // The original plan and the id the name resolves to must name the same table
        // incarnation. A table can be rebuilt under its name between planning this request
        // and resolving that name; admitting the new incarnation here would let the request
        // hit its chunks even though its own plan read the old table. The window replan is
        // checked again before publication, because the name can move once more while the
        // request reads.
        if scanned_table_ids(plan) != BTreeSet::from([table_id]) {
            return Ok(None);
        }
        let Some(identity) =
            Self::range_query_identity(query, eval_stmt, alias.clone(), plan, query_ctx, table_id)
        else {
            return Ok(None);
        };
        // Admitting registers the source table for the background refresher; it never
        // probes, and it never waits. A table no round has proved yet executes and fills
        // exactly like a proved one, but serves nothing from memory.
        let admission = cache.admit(&SourceTable::from(&identity), std::time::Instant::now());
        let executor = StatementWindowExecutor {
            instance: self,
            query_ctx: query_ctx.clone(),
            alias,
            cancellation_handle,
        };
        match execute_range(
            &executor,
            cache,
            identity,
            eval_stmt,
            SystemTime::now(),
            &admission,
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
    /// [`None`] when the expression names no admitted table or the name resolves to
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
    /// admitted source table or a dimension does not fit the identity's integer fields,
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
    /// The read reports the region sequences it opened at, which is what orders a fill
    /// against a background invalidation. A read that cannot report them is never
    /// published, so the hint is part of the cached path rather than an optimization.
    fn window_context(&self) -> (QueryContextRef, Option<PromqlAnnotationCollector>) {
        let query_id = generate_remote_query_id();
        let collector = promql_annotation_collector(&query_id);
        let mut query_ctx = (*self.query_ctx).clone();
        query_ctx.set_extension(REMOTE_QUERY_ID_EXTENSION_KEY, query_id);
        query_ctx.set_extension(FLOW_RETURN_REGION_SEQ, "true");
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
        // The tables this window's own plan reads, taken from the plan before it is executed
        // and before its sort is removed. A window is planned from scratch, so planning it can
        // resolve another incarnation of the source table than the request was admitted for —
        // a metric logical table rebuilt under its name keeps the name and moves its id — and a
        // payload read from the other one must not be published under the admitted one's key.
        let source_table_ids = scanned_table_ids(&plan);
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
        // The plan outlives the rows, and its terminal region metrics are the read's own
        // report of the sequences it opened at. They are read once the rows are fully
        // consumed, so a streamed window reports its finished scan and not the scan it was
        // still running.
        let executed = output.meta.plan.clone();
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
        let read_through = region_sequence_of(executed);
        let mut warnings = Vec::new();
        let mut infos = Vec::new();
        if let Some(collector) = &collector {
            collector.append_to(&mut warnings, &mut infos);
        }
        Ok(WindowOutput {
            rows,
            annotations: CachedAnnotations::new(warnings, infos),
            read_through,
            source_table_ids,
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
    /// The source sequence the read reached, per region.
    ///
    /// It is read from the request's terminal region metrics, which the window asks for
    /// with the region-sequence hint. Empty means the read did not report it, and a window
    /// that cannot report it is never published: a payload nothing can order against an
    /// invalidation must not be served. A window served from memory publishes nothing, so
    /// it reports nothing.
    pub read_through: BTreeMap<u64, u64>,
    /// The catalog tables the window's own plan read.
    ///
    /// A fill publishes only when this is exactly the one table the request was admitted
    /// for: a replan can resolve another incarnation of the same name — a metric logical
    /// table rebuilt under it — and a payload read from *that* table must not be stored
    /// under the key of the admitted one. Empty means the plan reported no identity at
    /// all, which is the same refusal. A window served from memory publishes nothing, so
    /// it reports nothing.
    pub source_table_ids: BTreeSet<TableId>,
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
    /// Nothing was executed; the caller runs its original plan.
    ///
    /// One bypass is found after the first span: spans that disagree on their schema say
    /// an ALTER landed under the plan, and the request still runs that plan.
    Bypassed,
}

/// Executes `stmt`, serving its chunks from `cache` and executing only the spans the
/// plan says must be read. `now` places the tail and is what the fill of every miss
/// captures before it reads.
///
/// `admission` is the state of the request's source table, captured before the request read
/// anything: whether a chunk may be served is re-read from the table under its lock on every
/// lookup, and every fill of the request is judged against the cursors that state has
/// committed by the time it returns.
pub(crate) async fn execute_range<E>(
    executor: &E,
    cache: &PromqlRollupCache,
    identity: QueryIdentity,
    stmt: &EvalStmt,
    now: SystemTime,
    admission: &Admission,
) -> server_error::Result<RangeOutcome>
where
    E: WindowExecutor + ?Sized,
{
    // The entire request must bypass if its input dependency cannot be bounded: deciding
    // this before planning or executing any span avoids a partial fill.
    let (Ok(input_range_ms), Ok(lookback_ms)) = (
        max_input_range_ms(&stmt.expr),
        i64::try_from(stmt.lookback_delta.as_millis()),
    ) else {
        return Ok(RangeOutcome::Bypassed);
    };
    let dependency_history_ms = input_range_ms.max(lookback_ms);
    let planned = match cache.plan(identity, stmt, now) {
        ChunkPlan::Bypass(_) => return Ok(RangeOutcome::Bypassed),
        ChunkPlan::Planned(planned) => planned,
    };
    if planned.chunks().is_empty() {
        // Everything would be read directly: splitting it would change nothing.
        return Ok(RangeOutcome::Bypassed);
    }
    let grid = WindowGrid::of(stmt).map_err(|error| {
        UnexpectedResultSnafu {
            reason: format!("the statement planned into chunks has no evaluation grid: {error}"),
        }
        .build()
    })?;

    // A lookup is local, so resolving every span first is what tells the misses that are
    // adjacent apart from the hits between them.
    let steps = resolve(cache, admission, planned.chunks(), planned.direct(), now);
    let mut merged = MergedRows::default();
    let mut warnings = Vec::new();
    let mut infos = Vec::new();
    let mut next = 0;
    while next < steps.len() {
        let annotations = match &steps[next] {
            Step::Hit {
                payload,
                annotations,
            } => {
                let rows = clone_rows(payload)?;
                next += 1;
                if !merged.push(rows) {
                    return Ok(RangeOutcome::Bypassed);
                }
                annotations.clone()
            }
            Step::Direct(direct) => {
                let window = execute_span(executor, stmt, &grid, direct.span()).await?;
                next += 1;
                if !merged.push(window.rows) {
                    return Ok(RangeOutcome::Bypassed);
                }
                Arc::new(window.annotations)
            }
            Step::Miss(_) => {
                // Consecutive misses are one region of the coverage, so one window answers
                // all of them: a cold request pays one planning and one scan for the run
                // rather than one of each per chunk.
                let mut keys = Vec::new();
                while let Some(Step::Miss(key)) = steps.get(next) {
                    keys.push(*key);
                    next += 1;
                }
                let Some(annotations) = fill_misses(
                    executor,
                    cache,
                    admission,
                    &keys,
                    stmt,
                    &grid,
                    now,
                    dependency_history_ms,
                    &mut merged,
                )
                .await?
                else {
                    return Ok(RangeOutcome::Bypassed);
                };
                annotations
            }
        };
        warnings.extend(annotations.warnings().iter().cloned());
        infos.extend(annotations.infos().iter().cloned());
    }
    merged.finish(CachedAnnotations::new(warnings, infos))
}

/// One span of the plan, resolved against the cache before anything is executed.
#[derive(Debug)]
enum Step<'a> {
    /// A chunk that is resident: its rows and messages are served as they are.
    Hit {
        payload: Arc<RecordBatches>,
        annotations: Arc<CachedAnnotations>,
    },
    /// A chunk that is not resident: it is read and, if the read joins the result,
    /// stored.
    Miss(&'a TimeChunkKey),
    /// A span that must be read and must never be stored.
    Direct(&'a DirectSpan),
}

/// Every span of the plan in time order, each resolved to what serving it takes.
///
/// A chunk the cache must not answer — its key is another table's — is treated as a miss:
/// the read still answers the request, and the cache refuses to publish it for the same
/// reason it refused to serve it.
fn resolve<'a>(
    cache: &PromqlRollupCache,
    admission: &Admission,
    chunks: &'a [TimeChunkKey],
    direct: &'a [DirectSpan],
    now: SystemTime,
) -> Vec<Step<'a>> {
    ascending_spans(chunks, direct)
        .into_iter()
        .map(|span| match span {
            Span::Chunk(key) => match cache.lookup(admission, key, now) {
                Lookup::Hit {
                    payload,
                    annotations,
                } => Step::Hit {
                    payload,
                    annotations,
                },
                Lookup::Miss(_) | Lookup::Bypass(_) => Step::Miss(key),
            },
            Span::Direct(direct) => Step::Direct(direct),
        })
        .collect()
}

/// Reads the consecutive chunks of `keys` as one window, stores what each of them read,
/// and adds their rows to `merged`.
///
/// The chunks of `keys` are adjacent, so one execution covers them all and the rows it
/// returned are split back into the chunks they belong to: a chunk is the unit a lookup
/// serves, so it is also the unit a fill stores. A chunk the window answered no row for is
/// stored too, as the empty answer it is: the window was read to the end, so its emptiness
/// is complete and re-reading it would repeat a read that already said so. Answers [`None`]
/// when the rows do not join the result, in which case nothing was stored.
///
/// Annotations belong to the read, not to the chunk: one window answered the whole run, so
/// every chunk of it stores the same [`CachedAnnotations`] and a hit of any one of them
/// replays what that read said, including messages about points outside the chunk served.
///
/// The run is one fill: the guard is declared before the read, with the run's whole input
/// history as its dependency, and every chunk of the run is published against it or not at
/// all. What is published is what the read reported — the region sequences it opened at — so
/// a chunk the run read is never stored under a table or a sequence the read cannot vouch for.
#[allow(clippy::too_many_arguments)]
async fn fill_misses<E>(
    executor: &E,
    cache: &PromqlRollupCache,
    admission: &Admission,
    keys: &[&TimeChunkKey],
    stmt: &EvalStmt,
    grid: &WindowGrid,
    now: SystemTime,
    dependency_history_ms: i64,
    merged: &mut MergedRows,
) -> server_error::Result<Option<Arc<CachedAnnotations>>>
where
    E: WindowExecutor + ?Sized,
{
    let chunks = keys.iter().map(|key| key.chunk()).collect::<Vec<_>>();
    let (Some(first), Some(last)) = (chunks.first(), chunks.last()) else {
        // `keys` is the run of misses the caller found, so it is never empty.
        return Ok(None);
    };
    // The history the run folds, which is what a dirty source range has to reach to make
    // this read stale. It is declared before the read, so the fill is judged against the
    // cursors the table has committed by the time it returns.
    let dependency = TimeChunk::new(
        first.start_ms().saturating_sub(dependency_history_ms),
        last.end_ms(),
    );
    let fill = cache.begin_fill(admission, dependency, now);
    let window = execute_span(
        executor,
        stmt,
        grid,
        TimeChunk::new(first.start_ms(), last.end_ms()),
    )
    .await?;
    let parts = split_window(window.rows, &chunks)?;
    // A chunk's payload is taken before its rows join the merge, which consumes them; it
    // is stored only once the whole run joined it, so a schema that changed under the plan
    // stores nothing.
    let payloads = parts
        .iter()
        .map(clone_rows)
        .collect::<server_error::Result<Vec<_>>>()?;
    for rows in parts {
        if !merged.push(rows) {
            return Ok(None);
        }
    }
    // The key is the admitted table's incarnation, and planning the window again is what
    // could resolve another one under the same name: a metric logical table rebuilt under it
    // keeps the name and only moves its id, so the replanned window may read table B while
    // the key would store its rows as table A's. Only a window that read exactly the admitted
    // table is published; one that read nothing identifiable, another table, or several
    // tables answers the request with the rows it read and leaves the cache alone.
    let publishable = window.source_table_ids.len() == 1
        && window
            .source_table_ids
            .contains(&admission.table().table_id());
    let annotations = Arc::new(window.annotations);
    if publishable {
        for (key, payload) in keys.iter().zip(payloads) {
            cache.insert(
                &fill,
                key,
                &window.read_through,
                Arc::new(payload),
                annotations.clone(),
            );
        }
    }
    Ok(Some(annotations))
}

/// The rows of one executed window, split into the rows of each chunk of `chunks`.
///
/// The chunks are consecutive, so a row's timestamp alone says which of them it belongs
/// to and a window cannot produce a point outside them. The window's row order is
/// preserved within every chunk, so merging the chunks in order keeps the whole result's
/// order. A chunk the window produced no row for comes back empty.
fn split_window(
    rows: RecordBatches,
    chunks: &[TimeChunk],
) -> server_error::Result<Vec<RecordBatches>> {
    let schema = rows.schema();
    let mut parts = chunks.iter().map(|_| Vec::new()).collect::<Vec<_>>();
    for batch in rows.take() {
        if batch.num_rows() == 0 {
            continue;
        }
        let column = timestamp_column(&batch)?;
        let mut first = 0;
        let mut current = chunk_of(chunks, timestamp_ms(&batch, column, 0)?)?;
        for row in 1..batch.num_rows() {
            let index = chunk_of(chunks, timestamp_ms(&batch, column, row)?)?;
            if index != current {
                parts[current].push(slice_batch(&batch, first, row - first)?);
                first = row;
                current = index;
            }
        }
        parts[current].push(slice_batch(&batch, first, batch.num_rows() - first)?);
    }
    parts
        .into_iter()
        .map(|batches| {
            let batches = match own_batch(&schema, batches)? {
                Some(batch) => vec![batch],
                None => Vec::new(),
            };
            RecordBatches::try_new(schema.clone(), batches)
                .map_err(BoxedError::new)
                .context(ExecuteQuerySnafu)
        })
        .collect()
}

/// The rows of one chunk as a batch of its own, or [`None`] when it holds no rows.
///
/// A slice shares the buffers of the batch it was cut from, and `buffer_memory_size` reports
/// those buffers whole: a chunk cut from a window's batch would be charged the whole batch,
/// and the batch would stay alive as long as any chunk holds a slice of it. Concatenating
/// copies exactly the rows the chunk holds, so its weight is its own size and evicting it
/// frees what it was charged.
fn own_batch(
    schema: &SchemaRef,
    batches: Vec<RecordBatch>,
) -> server_error::Result<Option<RecordBatch>> {
    if batches.is_empty() {
        return Ok(None);
    }
    // `concat` answers a lone input with a slice of itself, so the empty batch is what makes
    // a chunk cut from a single batch take the copying path.
    let empty = RecordBatch::new_empty(schema.clone());
    let owned = datatypes::arrow::compute::concat_batches(
        schema.arrow_schema(),
        std::iter::once(empty.df_record_batch())
            .chain(batches.iter().map(|batch| batch.df_record_batch())),
    )
    .map_err(|error| {
        UnexpectedResultSnafu {
            reason: format!("a chunk's rows cannot be copied into a batch of their own: {error}"),
        }
        .build()
    })?;
    Ok(Some(RecordBatch::from_df_record_batch(
        schema.clone(),
        owned,
    )))
}

/// `count` rows of `batch`, starting at `first`.
fn slice_batch(
    batch: &RecordBatch,
    first: usize,
    count: usize,
) -> server_error::Result<RecordBatch> {
    batch
        .slice(first, count)
        .map_err(BoxedError::new)
        .context(ExecuteQuerySnafu)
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

/// The index of the chunk of `chunks` that holds `ms`.
///
/// The chunks are consecutive and were cut from the statement's grid, so a point outside
/// them is an internal inconsistency rather than a caller error.
fn chunk_of(chunks: &[TimeChunk], ms: i64) -> server_error::Result<usize> {
    let index = chunks.partition_point(|chunk| chunk.end_ms() <= ms);
    match chunks.get(index) {
        Some(chunk) if chunk.start_ms() <= ms => Ok(index),
        _ => Err(UnexpectedResultSnafu {
            reason: format!("a window read the point {ms}, which no chunk of its run covers"),
        }
        .build()),
    }
}

/// The source sequence a window's read opened at, per region, or nothing when the plan did
/// not report it.
///
/// The map is what a fill publishes with and what a lookup compares against an
/// invalidation, so it is taken from the read itself and never derived from a clock.
fn region_sequence_of(executed: Option<Arc<dyn ExecutionPlan>>) -> BTreeMap<u64, u64> {
    let Some(metrics) = executed.and_then(terminal_recordbatch_metrics_from_plan) else {
        return BTreeMap::new();
    };
    // Every participating region has to be proved. A region the plan could not bound makes
    // the whole read unbindable, and the collection is all-or-nothing so that no region is
    // silently dropped from the vector a fill publishes with.
    metrics
        .region_watermarks
        .into_iter()
        .map(|entry| {
            entry
                .watermark
                .map(|watermark| (entry.region_id, watermark))
        })
        .collect::<Option<BTreeMap<_, _>>>()
        .unwrap_or_default()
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

/// One span of the statement, in the order the result must hold its rows.
#[derive(Debug, Clone, Copy)]
enum Span<'a> {
    /// A cacheable chunk: served from memory or filled.
    Chunk(&'a TimeChunkKey),
    /// A span that must be read and must not be cached.
    Direct(&'a DirectSpan),
}

/// The chunks and direct spans of a plan, interleaved in increasing time.
fn ascending_spans<'a>(chunks: &'a [TimeChunkKey], direct: &'a [DirectSpan]) -> Vec<Span<'a>> {
    let mut spans = Vec::with_capacity(chunks.len() + direct.len());
    let (mut next_chunk, mut next_direct) = (0, 0);
    while next_chunk < chunks.len() || next_direct < direct.len() {
        let take_chunk = match (chunks.get(next_chunk), direct.get(next_direct)) {
            (Some(chunk), Some(span)) => chunk.chunk().start_ms() <= span.span().start_ms(),
            (Some(_), None) => true,
            (None, Some(_)) => false,
            (None, None) => break,
        };
        if take_chunk {
            spans.push(Span::Chunk(&chunks[next_chunk]));
            next_chunk += 1;
        } else {
            spans.push(Span::Direct(&direct[next_direct]));
            next_direct += 1;
        }
    }
    spans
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
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::{Duration, Instant, UNIX_EPOCH};

    use common_recordbatch::RecordBatch;
    use datatypes::prelude::ConcreteDataType;
    use datatypes::schema::{ColumnSchema, Schema};
    use datatypes::vectors::{Int64Vector, StringVector, TimestampMillisecondVector, VectorRef};
    use promql_parser::parser::parse;

    use datatypes::arrow::array::Int64Array;
    use datatypes::arrow::datatypes::{DataType as ArrowDataType, Field, Schema as ArrowSchema};

    use super::*;
    use crate::promql_query_cache::{
        DirtySpan, PromqlRollupCacheConfig, QueryRoute, SourceTable, TableProof,
    };

    /// One minute, the step every test statement evaluates on.
    const STEP_MS: i64 = 60_000;
    /// The fewest steps one chunk holds, and the width every test plans with.
    const CHUNK_STEPS: usize = 20;
    /// The twenty-step chunk the tests plan with.
    const CHUNK_MS: i64 = CHUNK_STEPS as i64 * STEP_MS;
    /// The five-minute chunk target the tests configure: shorter than the floor, so the
    /// floor decides the width.
    const CHUNK_TARGET: Duration = Duration::from_secs(300);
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

    /// A cache whose tail is empty, so every point of a historical statement is
    /// cacheable, and whose chunk is five steps of a one-minute grid.
    fn test_cache() -> PromqlRollupCache {
        let config = PromqlRollupCacheConfig::new(
            1 << 20,
            Duration::ZERO,
            CHUNK_TARGET,
            Duration::from_secs(1),
            Duration::from_secs(3_600),
        )
        .expect("the test configuration is valid");
        PromqlRollupCache::new(config)
    }

    /// The source sequence every executing window reports, past the cursor the test
    /// baseline commits.
    fn window_sequence() -> BTreeMap<u64, u64> {
        BTreeMap::from([(1, 100)])
    }

    /// The source table of [`identity`].
    fn source_table() -> SourceTable {
        SourceTable::from(&identity("cpu"))
    }

    /// Admits the test source table, proves it once, and answers the admission a request
    /// gets afterwards.
    ///
    /// The first round of a table is its baseline and replaces the state the table is
    /// registered under, so the admission comes after it. A later call does not probe again:
    /// a round that found the whole table dirty would drop what earlier requests filled.
    fn open(cache: &PromqlRollupCache) -> Admission {
        let table = source_table();
        cache.admit(&table, Instant::now());
        if cache.cursors(&table).is_empty() {
            cache.record_refresh(
                &table,
                TableProof {
                    cursors: BTreeMap::from([(1, 11)]),
                    source_version: 1,
                    dirty: DirtySpan::Everything,
                },
            );
        }
        cache.admit(&table, Instant::now())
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
    /// that a chunk's share of the batch dwarfs what an entry's key and overhead add.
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
                read_through: window_sequence(),
                source_table_ids: BTreeSet::from([CPU_TABLE_ID]),
            })
        }
    }

    /// An executor that fails the test if it is asked to execute anything: a warm
    /// chunk must never reach it.
    struct ForbiddenExecutor;

    #[async_trait]
    impl WindowExecutor for ForbiddenExecutor {
        async fn execute_window(&self, stmt: EvalStmt) -> server_error::Result<WindowOutput> {
            panic!(
                "a warm chunk was planned and executed: [{}, {}]",
                millis(stmt.start),
                millis(stmt.end)
            );
        }
    }

    /// An executor that answers every window with the one wide batch of [`wide_rows`],
    /// so a chunk is always a slice of a batch larger than itself.
    struct WideBatchExecutor;

    #[async_trait]
    impl WindowExecutor for WideBatchExecutor {
        async fn execute_window(&self, stmt: EvalStmt) -> server_error::Result<WindowOutput> {
            Ok(WindowOutput {
                rows: wide_rows(&stmt),
                annotations: CachedAnnotations::default(),
                read_through: window_sequence(),
                source_table_ids: BTreeSet::from([CPU_TABLE_ID]),
            })
        }
    }

    /// An executor that answers every point of its window but no row for the points of the
    /// second of the three chunks the tests' statements cover.
    struct EmptyMiddleChunkExecutor;

    #[async_trait]
    impl WindowExecutor for EmptyMiddleChunkExecutor {
        async fn execute_window(&self, stmt: EvalStmt) -> server_error::Result<WindowOutput> {
            let points = grid_points(&stmt)
                .into_iter()
                .filter(|ms| !(HEAD_MS + CHUNK_MS..HEAD_MS + 2 * CHUNK_MS).contains(ms))
                .collect::<Vec<_>>();
            Ok(WindowOutput {
                rows: rows_at(&points),
                annotations: CachedAnnotations::default(),
                read_through: window_sequence(),
                source_table_ids: BTreeSet::from([CPU_TABLE_ID]),
            })
        }
    }

    /// An executor that answers its later windows under another schema, as a table
    /// altered under a running statement does.
    #[derive(Default)]
    struct SchemaChangingExecutor {
        windows: AtomicUsize,
    }

    #[async_trait]
    impl WindowExecutor for SchemaChangingExecutor {
        async fn execute_window(&self, stmt: EvalStmt) -> server_error::Result<WindowOutput> {
            let rows = if self.windows.fetch_add(1, Ordering::AcqRel) == 0 {
                rows_of(&stmt)
            } else {
                rows_with_another_schema(&stmt)
            };
            Ok(WindowOutput {
                rows,
                annotations: CachedAnnotations::default(),
                read_through: window_sequence(),
                source_table_ids: BTreeSet::from([CPU_TABLE_ID]),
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
        // historical statement is cacheable, and an entry is younger than the max age
        // unless a test says otherwise.
        let admission = open(cache);
        execute_range(
            executor,
            cache,
            identity(query),
            stmt,
            SystemTime::now(),
            &admission,
        )
        .await
    }

    fn merged(outcome: RangeOutcome) -> RecordBatches {
        match outcome {
            RangeOutcome::Merged { rows, .. } => rows,
            RangeOutcome::Bypassed => panic!("the statement was expected to be chunked"),
        }
    }

    fn recorded(outcome: &RangeOutcome) -> CachedAnnotations {
        match outcome {
            RangeOutcome::Merged { annotations, .. } => annotations.clone(),
            RangeOutcome::Bypassed => panic!("the statement was expected to be chunked"),
        }
    }

    #[tokio::test]
    async fn a_cold_plan_reads_every_consecutive_miss_as_one_window() {
        let cache = test_cache();
        // Sixty points are exactly three twenty-step chunks: no partial chunk at either
        // end, so the cold request is all misses.
        let stmt = range_stmt("cpu", HEAD_MS, 60, STEP_MS);
        let cold = RecordingExecutor::default();

        let cold_rows = merged(run(&cold, &cache, &stmt, "cpu").await.unwrap());

        assert_eq!(
            vec![(HEAD_MS, HEAD_MS + 3 * CHUNK_MS - STEP_MS)],
            cold.windows(),
            "the three missed chunks are executed as one window"
        );
        assert_eq!(3, cache.entry_count(), "each chunk is stored on its own");
        assert_eq!(
            0,
            cache.hit_count(),
            "nothing was served, so the request was cold"
        );

        // The warm request executes nothing at all: every chunk it asked for is resident.
        let warm = RecordingExecutor::default();
        let warm_rows = merged(run(&warm, &cache, &stmt, "cpu").await.unwrap());
        assert!(
            warm.windows().is_empty(),
            "a warm request executes no window: {:?}",
            warm.windows()
        );
        assert_eq!(3, cache.hit_count(), "all three chunks were served");
        assert_eq!(points(&cold_rows), points(&warm_rows));
    }

    #[tokio::test]
    async fn a_hit_reuses_the_payload_of_the_chunk_it_serves() {
        let cache = test_cache();
        let stmt = range_stmt("cpu", HEAD_MS, 40, STEP_MS);
        let cold = RecordingExecutor::default();
        let cold_rows = merged(run(&cold, &cache, &stmt, "cpu").await.unwrap());

        // The same request one chunk later shares the second chunk only, which is
        // what a sliding dashboard does.
        let sliding = range_stmt("cpu", HEAD_MS + CHUNK_MS, 40, STEP_MS);
        let sliding_executor = RecordingExecutor::default();
        let slid = merged(
            run(&sliding_executor, &cache, &sliding, "cpu")
                .await
                .unwrap(),
        );

        assert_eq!(
            vec![(HEAD_MS + 2 * CHUNK_MS, HEAD_MS + 3 * CHUNK_MS - STEP_MS)],
            sliding_executor.windows(),
            "only the chunk that was not cached reaches the executor"
        );
        let expected = (0..40)
            .map(|index| HEAD_MS + index * STEP_MS)
            .collect::<Vec<_>>();
        assert_eq!(expected, points(&cold_rows));
        assert_eq!(
            expected
                .iter()
                .cloned()
                .skip(CHUNK_STEPS)
                .chain((40..60).map(|index| HEAD_MS + index * STEP_MS))
                .collect::<Vec<_>>(),
            points(&slid)
        );
        assert_eq!(1, cache.hit_count(), "one chunk was served");
        assert_eq!(3, cache.entry_count(), "the third chunk was filled");
    }

    #[tokio::test]
    async fn a_split_chunk_is_charged_for_its_own_rows_not_the_window_batch() {
        let cache = test_cache();
        // Forty points are two whole chunks, and the window answers both out of one
        // batch: every chunk is a slice of the same buffers.
        let stmt = range_stmt("cpu", HEAD_MS, 40, STEP_MS);
        let window_bytes = u64::try_from(
            wide_rows(&stmt)
                .iter()
                .map(|batch| batch.buffer_memory_size())
                .sum::<usize>(),
        )
        .unwrap();

        merged(run(&WideBatchExecutor, &cache, &stmt, "cpu").await.unwrap());

        assert_eq!(2, cache.entry_count());
        assert!(
            cache.byte_count() < 2 * window_bytes,
            "a chunk is charged its own rows, not the batch it was cut from: {} bytes \
             charged for one {window_bytes}-byte window",
            cache.byte_count()
        );
    }

    #[tokio::test]
    async fn a_direct_span_is_executed_but_not_inserted() {
        let cache = test_cache();
        // Forty-two points: two whole chunks and a two-point edge that may not be
        // keyed as a chunk.
        let stmt = range_stmt("cpu", HEAD_MS, 42, STEP_MS);
        let executor = RecordingExecutor::default();

        let rows = merged(run(&executor, &cache, &stmt, "cpu").await.unwrap());

        assert_eq!(
            vec![
                (HEAD_MS, HEAD_MS + 2 * CHUNK_MS - STEP_MS),
                (HEAD_MS + 2 * CHUNK_MS, HEAD_MS + 2 * CHUNK_MS + STEP_MS),
            ],
            executor.windows(),
            "the two missed chunks are one window and the edge span another"
        );
        assert_eq!(2, cache.entry_count(), "the edge span is not an entry");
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
        let stmt = range_stmt("cpu", HEAD_MS, 40, STEP_MS);
        // The wall clock sits on a chunk boundary inside the coverage, so the last
        // points are in the tail and may not be cached however often they are asked
        // for. Forty points are two chunks; the tail starts where the second one does, so
        // only the first is cacheable.
        let now = at(HEAD_MS + CHUNK_MS);
        let expected = (0..40)
            .map(|index| HEAD_MS + index * STEP_MS)
            .collect::<Vec<_>>();
        let mut readings = Vec::new();
        for _ in 0..2 {
            let executor = RecordingExecutor::default();
            let admission = open(&cache);
            let rows = merged(
                execute_range(&executor, &cache, identity("cpu"), &stmt, now, &admission)
                    .await
                    .unwrap(),
            );
            assert_eq!(expected, points(&rows));
            readings.push(executor.windows());
        }
        assert_eq!(
            vec![
                vec![
                    (HEAD_MS, HEAD_MS + CHUNK_MS - STEP_MS),
                    (HEAD_MS + CHUNK_MS, HEAD_MS + 39 * STEP_MS),
                ],
                // The second request is served the chunk and reads only the tail.
                vec![(HEAD_MS + CHUNK_MS, HEAD_MS + 39 * STEP_MS)],
            ],
            readings,
            "the cacheable chunk is read once and the tail on every request"
        );
        // The first chunk was filled once and served the second time; the tail is
        // never an entry.
        assert_eq!(1, cache.entry_count());
        assert_eq!(1, cache.hit_count());
    }

    #[tokio::test]
    async fn contiguous_direct_spans_are_read_as_one_window() {
        let cache = test_cache();
        // Forty points are two whole chunks, and the cutoff sits five points into the
        // second one: its edge and its tail are contiguous, so they are one span and one
        // read rather than two that meet.
        let stmt = range_stmt("cpu", HEAD_MS, 40, STEP_MS);
        let now = at(HEAD_MS + CHUNK_MS + 5 * STEP_MS);
        let ChunkPlan::Planned(planned) = cache.plan(identity("cpu"), &stmt, now) else {
            panic!("the statement is planned into chunks");
        };
        assert_eq!(
            vec![TimeChunk::new(HEAD_MS + CHUNK_MS, HEAD_MS + 40 * STEP_MS)],
            planned
                .direct()
                .iter()
                .map(|span| span.span())
                .collect::<Vec<_>>(),
            "the edge and the tail of the last region are one span"
        );

        let executor = RecordingExecutor::default();
        let admission = open(&cache);
        merged(
            execute_range(&executor, &cache, identity("cpu"), &stmt, now, &admission)
                .await
                .unwrap(),
        );
        assert_eq!(
            vec![
                (HEAD_MS, HEAD_MS + CHUNK_MS - STEP_MS),
                (HEAD_MS + CHUNK_MS, HEAD_MS + 39 * STEP_MS),
            ],
            executor.windows(),
            "one window for the chunk and one for the whole direct span"
        );
    }

    #[tokio::test]
    async fn a_failed_fill_publishes_no_rows_and_inserts_no_partial_chunk() {
        let cache = test_cache();
        let stmt = range_stmt("cpu", HEAD_MS, 40, STEP_MS);
        // The first span fails, so nothing was consumed and nothing may be offered
        // as a result or as an entry.
        let failing = RecordingExecutor::failing_at(0);
        assert!(run(&failing, &cache, &stmt, "cpu").await.is_err());
        assert_eq!(0, cache.entry_count());

        // Forty-two points are the two chunks and a two-point edge, so the edge is a window
        // of its own: failing it leaves the answer an error rather than the first window,
        // and the chunks that were read to the end stay as the complete entries they are.
        let cache = test_cache();
        let edged = range_stmt("cpu", HEAD_MS, 42, STEP_MS);
        let failing = RecordingExecutor::failing_at(1);
        assert!(run(&failing, &cache, &edged, "cpu").await.is_err());
        assert_eq!(2, cache.entry_count());
    }

    #[tokio::test]
    async fn a_schema_change_between_two_spans_bypasses_the_cache() {
        let cache = test_cache();
        // Forty-two points: two whole chunks and a two-point edge, so the chunks and the
        // edge are two windows and the ALTER can land between them.
        let stmt = range_stmt("cpu", HEAD_MS, 42, STEP_MS);
        // The second window is read after the table's schema changed, so its rows cannot
        // be concatenated with the first's: the request runs its original plan instead of
        // answering with a merge no plan produced.
        let executor = SchemaChangingExecutor::default();
        assert!(
            matches!(
                run(&executor, &cache, &stmt, "cpu").await.unwrap(),
                RangeOutcome::Bypassed
            ),
            "a span of another schema bypasses the cache instead of merging"
        );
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
    async fn a_coverage_without_a_cacheable_chunk_bypasses_the_cache() {
        let cache = test_cache();
        // Nineteen points are shorter than one chunk, so every point is an edge span.
        let stmt = range_stmt("cpu", HEAD_MS, 19, STEP_MS);

        assert!(matches!(
            run(&ForbiddenExecutor, &cache, &stmt, "cpu").await.unwrap(),
            RangeOutcome::Bypassed
        ));
        assert_eq!(0, cache.entry_count());
    }

    #[tokio::test]
    async fn a_request_of_another_identity_is_not_served() {
        let cache = test_cache();
        let stmt = range_stmt("cpu", HEAD_MS, 40, STEP_MS);
        merged(
            run(&RecordingExecutor::default(), &cache, &stmt, "cpu")
                .await
                .unwrap(),
        );
        assert_eq!(2, cache.entry_count());

        // The same series set on another step keys its chunks as spans of another
        // grid, so the chunks of this one cannot answer it.
        let stepped = range_stmt("cpu", HEAD_MS, 40, 2 * STEP_MS);
        let mut stepped_identity = identity("cpu");
        stepped_identity.step_ms = 2 * STEP_MS;
        let executor = RecordingExecutor::default();
        let admission = open(&cache);
        merged(
            execute_range(
                &executor,
                &cache,
                stepped_identity,
                &stepped,
                SystemTime::now(),
                &admission,
            )
            .await
            .unwrap(),
        );
        assert!(!executor.windows().is_empty(), "the other grid was read");
        assert_eq!(0, cache.hit_count(), "nothing was served across grids");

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
        assert_eq!(0, cache.hit_count());
    }

    #[tokio::test]
    async fn a_hit_reports_the_annotations_of_the_read_it_serves() {
        let cache = test_cache();
        let stmt = range_stmt("cpu", HEAD_MS, 40, STEP_MS);
        let cold =
            RecordingExecutor::warning("encountered a mix of float and native histogram samples");

        // The fill records the warning; the request that filled reports it once.
        let filled = run(&cold, &cache, &stmt, "cpu").await.unwrap();
        assert_eq!(
            vec!["encountered a mix of float and native histogram samples".to_string()],
            recorded(&filled).warnings()
        );

        // The warm request executes nothing and still reports the warning of the
        // read it is served, exactly once.
        let warm = run(&ForbiddenExecutor, &cache, &stmt, "cpu").await.unwrap();
        assert_eq!(
            vec!["encountered a mix of float and native histogram samples".to_string()],
            recorded(&warm).warnings()
        );
        assert!(recorded(&warm).infos().is_empty());
        assert_eq!(points(&merged(filled)), points(&merged(warm)));
    }

    #[tokio::test]
    async fn a_chunk_hit_replays_the_annotations_of_the_read_that_filled_it() {
        let cache = test_cache();
        // Forty points are one run of two missed chunks, so one read filled both and
        // recorded its warning once.
        let stmt = range_stmt("cpu", HEAD_MS, 40, STEP_MS);
        let cold =
            RecordingExecutor::warning("encountered a mix of float and native histogram samples");
        merged(run(&cold, &cache, &stmt, "cpu").await.unwrap());
        assert_eq!(2, cache.entry_count());

        // A request for the second chunk alone is served that chunk, and with it the
        // messages of the read that filled the run it belonged to: annotations belong to
        // the read, which covered points of both chunks.
        let second = range_stmt("cpu", HEAD_MS + CHUNK_MS, CHUNK_STEPS as u64, STEP_MS);
        let warm = run(&ForbiddenExecutor, &cache, &second, "cpu")
            .await
            .unwrap();
        assert_eq!(
            vec!["encountered a mix of float and native histogram samples".to_string()],
            recorded(&warm).warnings(),
            "the chunk replays the read that filled it, not its own attribution"
        );
        assert_eq!(1, cache.hit_count());
    }

    #[tokio::test]
    async fn a_direct_span_records_annotations_without_being_inserted() {
        let cache = test_cache();
        // Forty-two points: two whole chunks and a two-point edge that may not be keyed
        // as a chunk.
        let stmt = range_stmt("cpu", HEAD_MS, 42, STEP_MS);
        let executor = RecordingExecutor::warning("the edge span warned");

        let cold = run(&executor, &cache, &stmt, "cpu").await.unwrap();
        assert_eq!(2, cache.entry_count(), "the edge span is not an entry");
        assert_eq!(
            vec!["the edge span warned".to_string()],
            recorded(&cold).warnings(),
            "the three spans recorded one message between them"
        );

        // The warm request reads only the edge span again, and still reports the
        // message once rather than once per span.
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
    }

    #[tokio::test]
    async fn an_empty_chunk_is_stored_as_the_complete_answer_it_is() {
        let cache = test_cache();
        // Sixty points are three whole chunks, and the read answers nothing for the middle
        // one: it was still read to the end, so its emptiness is the answer.
        let stmt = range_stmt("cpu", HEAD_MS, 60, STEP_MS);
        let expected = (0..60)
            .map(|index| HEAD_MS + index * STEP_MS)
            .filter(|ms| !(HEAD_MS + CHUNK_MS..HEAD_MS + 2 * CHUNK_MS).contains(ms))
            .collect::<Vec<_>>();

        let cold = merged(
            run(&EmptyMiddleChunkExecutor, &cache, &stmt, "cpu")
                .await
                .unwrap(),
        );
        assert_eq!(expected, points(&cold));
        assert_eq!(
            3,
            cache.entry_count(),
            "the chunk that read no rows is an entry too"
        );

        // The warm request executes nothing at all, the empty chunk included.
        let warm = merged(run(&ForbiddenExecutor, &cache, &stmt, "cpu").await.unwrap());
        assert_eq!(expected, points(&warm));
        assert_eq!(3, cache.hit_count(), "all three chunks were served");

        // A request that is the empty chunk alone is answered from the entry, under the
        // schema of the read rather than as a batch without columns.
        let empty = range_stmt("cpu", HEAD_MS + CHUNK_MS, CHUNK_STEPS as u64, STEP_MS);
        let rows = merged(
            run(&ForbiddenExecutor, &cache, &empty, "cpu")
                .await
                .unwrap(),
        );
        assert!(points(&rows).is_empty());
        assert_eq!(
            rows_of(&empty).schema().arrow_schema(),
            rows.schema().arrow_schema(),
            "an empty chunk answers with the schema of the read behind it"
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
    async fn a_chunk_without_annotations_stays_empty_across_hits() {
        let cache = test_cache();
        let stmt = range_stmt("cpu", HEAD_MS, 40, STEP_MS);
        let filled = run(&RecordingExecutor::default(), &cache, &stmt, "cpu")
            .await
            .unwrap();
        assert!(recorded(&filled).is_empty());

        let warm = run(&ForbiddenExecutor, &cache, &stmt, "cpu").await.unwrap();
        assert!(recorded(&warm).is_empty());
    }
}
