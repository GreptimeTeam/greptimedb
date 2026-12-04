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
//! spans. A hit serves the stored rows; a miss executes the chunk's subwindow
//! ([`windowed_eval_stmt`]), reads it to the end, and inserts it; a direct span (the
//! partial chunks at either edge and the tail) is executed and never inserted. There
//! is no single-flight: concurrent misses on one chunk each execute it.
//!
//! Annotations are recorded per window read, not per chunk: a run of consecutive misses
//! is one read, so every chunk of the run carries that read's warnings and infos
//! ([`CachedAnnotations`]). A hit replays the messages of the read behind it, which may
//! mention points outside the chunk it serves.
//!
//! [`windowed_eval_stmt`]: query::promql::window::windowed_eval_stmt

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
use datatypes::arrow::datatypes::DataType as ArrowDataType;
use datatypes::schema::{Schema, SchemaRef};
use promql_parser::parser::EvalStmt;
use query::parser::{PromQuery, QueryStatement};
use query::promql::planner::plan_is_native;
use query::promql::window::{WindowGrid, windowed_eval_stmt, windowed_source_table};
use servers::error::{self as server_error, ExecuteQuerySnafu, UnexpectedResultSnafu};
use session::context::{QueryContextRef, REMOTE_QUERY_ID_EXTENSION_KEY, generate_remote_query_id};
use snafu::ResultExt;
use table::metadata::TableId;

use crate::instance::{Instance, map_query_output};
use crate::promql_query_cache::{
    CachedAnnotations, ChunkPlan, DirectSpan, Lookup, PlanSchema, PromqlRollupCache, QueryIdentity,
    QueryRoute, TimeChunk, TimeChunkKey,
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
    /// Nothing was executed; the caller runs its original plan.
    ///
    /// One bypass is found after the first span: spans that disagree on their schema say
    /// an ALTER landed under the plan, and the request still runs that plan.
    Bypassed,
}

/// Executes `stmt`, serving its chunks from `cache` and executing only the spans the
/// plan says must be read. `now` places the tail.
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
    let steps = resolve(cache, planned.chunks(), planned.direct());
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
                let Some(annotations) =
                    fill_misses(executor, cache, &keys, stmt, &grid, &mut merged).await?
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
fn resolve<'a>(
    cache: &PromqlRollupCache,
    chunks: &'a [TimeChunkKey],
    direct: &'a [DirectSpan],
) -> Vec<Step<'a>> {
    ascending_spans(chunks, direct)
        .into_iter()
        .map(|span| match span {
            Span::Chunk(key) => match cache.lookup(key) {
                Lookup::Hit {
                    payload,
                    annotations,
                } => Step::Hit {
                    payload,
                    annotations,
                },
                Lookup::Miss(_) => Step::Miss(key),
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
async fn fill_misses<E>(
    executor: &E,
    cache: &PromqlRollupCache,
    keys: &[&TimeChunkKey],
    stmt: &EvalStmt,
    grid: &WindowGrid,
    merged: &mut MergedRows,
) -> server_error::Result<Option<Arc<CachedAnnotations>>>
where
    E: WindowExecutor + ?Sized,
{
    let chunks = keys.iter().map(|key| key.chunk()).collect::<Vec<_>>();
    let window = match (chunks.first(), chunks.last()) {
        (Some(first), Some(last)) => {
            execute_span(
                executor,
                stmt,
                grid,
                TimeChunk::new(first.start_ms(), last.end_ms()),
            )
            .await?
        }
        // `keys` is the run of misses the caller found, so it is never empty.
        _ => return Ok(None),
    };
    let fill = validate_fill(window.rows, &chunks)?;
    let parts = split_window(fill, &chunks)?;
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
    let annotations = Arc::new(window.annotations);
    for (key, payload) in keys.iter().zip(payloads) {
        cache.insert(key, Arc::new(payload), annotations.clone());
    }
    Ok(Some(annotations))
}

/// What one scan of a batch proved about the points it holds.
#[derive(Debug, Clone, Copy)]
struct BatchBounds {
    /// The index of the column the batch is timestamped by.
    column: usize,
    /// The earliest point of the batch.
    min_ms: i64,
    /// The latest point of the batch.
    max_ms: i64,
    /// Whether the points are non-decreasing in row order.
    ascending: bool,
}

/// How far one scan of a batch says the batch can be split without reading it again.
#[derive(Debug, Clone, Copy)]
enum BatchProof {
    /// The batch holds no rows.
    Empty,
    /// Every point of the batch was read, and all of them are inside the chunks.
    Proven(BatchBounds),
    /// The batch must be split row by row: a point of it is outside the chunks, or the
    /// chunks are not adjacent, or the batch was never scanned.
    Fallback,
}

/// A window's rows, with what one scan of each of their batches proved.
struct ValidatedFill {
    rows: RecordBatches,
    proof: Vec<BatchProof>,
}

/// The share of one batch in one chunk of the window.
enum Piece {
    /// A batch whose every point belongs to this chunk, held as it is.
    Whole(RecordBatch),
    /// Rows cut out of a batch that spans more than this chunk.
    Sliced(Vec<RecordBatch>),
}

/// The pieces of one chunk, in the order the window produced them.
#[derive(Default)]
struct Part {
    pieces: Vec<Piece>,
}

/// Reads every batch of `rows` once and records what that read proved about where its
/// points belong.
///
/// The proof is what keeps [`split_window`] from looking up a chunk for every point: a
/// batch whose points all lie in one chunk is served as the batch it is, and only a batch
/// that crosses a boundary costs a handful of binary searches. A batch holding a point
/// outside the chunks, or a run of chunks that is not adjacent, is marked
/// [`BatchProof::Fallback`] and split row by row, which is what reports the error a point
/// outside the run is.
fn validate_fill(rows: RecordBatches, chunks: &[TimeChunk]) -> server_error::Result<ValidatedFill> {
    // `fill_misses` fills a run of adjacent chunks. A run that is not adjacent may hold
    // points between its chunks that no chunk covers, so only a row-by-row walk can tell
    // which of its rows are inside.
    let adjacent = !chunks.is_empty()
        && chunks
            .windows(2)
            .all(|pair| pair[0].end_ms() == pair[1].start_ms());
    let (start_ms, end_ms) = match (chunks.first(), chunks.last()) {
        (Some(first), Some(last)) => (first.start_ms(), last.end_ms()),
        _ => (0, 0),
    };
    let mut proof = Vec::new();
    for batch in rows.iter() {
        if batch.num_rows() == 0 {
            proof.push(BatchProof::Empty);
            continue;
        }
        if !adjacent {
            proof.push(BatchProof::Fallback);
            continue;
        }
        let column = timestamp_column(batch)?;
        let mut min_ms = i64::MAX;
        let mut max_ms = i64::MIN;
        let mut previous = None;
        let mut ascending = true;
        let mut inside = true;
        for row in 0..batch.num_rows() {
            let ms = timestamp_ms(batch, column, row)?;
            if ms < start_ms || ms >= end_ms {
                inside = false;
                break;
            }
            min_ms = min_ms.min(ms);
            max_ms = max_ms.max(ms);
            if let Some(previous) = previous {
                ascending &= previous <= ms;
            }
            previous = Some(ms);
        }
        proof.push(if inside {
            BatchProof::Proven(BatchBounds {
                column,
                min_ms,
                max_ms,
                ascending,
            })
        } else {
            BatchProof::Fallback
        });
    }
    Ok(ValidatedFill { rows, proof })
}

/// The rows of one executed window, split into the rows of each chunk of `chunks`.
///
/// The chunks are consecutive, so a row's timestamp alone says which of them it belongs
/// to and a window cannot produce a point outside them. The window's row order is
/// preserved within every chunk, so merging the chunks in order keeps the whole result's
/// order. A chunk the window produced no row for comes back empty.
///
/// A batch the proof puts inside one chunk becomes that chunk's row rather than a copy of
/// it; a batch that crosses a boundary while ascending is cut at the boundaries it
/// crosses; any other batch is split row by row.
fn split_window(
    fill: ValidatedFill,
    chunks: &[TimeChunk],
) -> server_error::Result<Vec<RecordBatches>> {
    let ValidatedFill { rows, proof } = fill;
    let schema = rows.schema();
    let mut parts = chunks.iter().map(|_| Part::default()).collect::<Vec<_>>();
    for (batch, proof) in rows.take().into_iter().zip(proof) {
        match proof {
            BatchProof::Empty => {}
            BatchProof::Proven(bounds) => split_batch_at_bounds(batch, bounds, chunks, &mut parts)?,
            BatchProof::Fallback => split_batch_per_row(&batch, chunks, &mut parts)?,
        }
    }
    parts
        .into_iter()
        .map(|part| own_part(&schema, part))
        .collect()
}

/// Gives every chunk of `chunks` the rows of `batch` that fall in it, as the bounds
/// [`validate_fill`] proved say.
fn split_batch_at_bounds(
    batch: RecordBatch,
    bounds: BatchBounds,
    chunks: &[TimeChunk],
    parts: &mut [Part],
) -> server_error::Result<()> {
    let first = chunk_of(chunks, bounds.min_ms)?;
    let last = chunk_of(chunks, bounds.max_ms)?;
    if first == last {
        // Every point of the batch is in one chunk, so that chunk holds the batch instead
        // of a copy of its rows, in the order the window produced them.
        parts[first].pieces.push(Piece::Whole(batch));
        return Ok(());
    }
    if !bounds.ascending {
        // The points cross a boundary and go back in time, so only a row-by-row walk can
        // say which chunk each of them belongs to.
        return split_batch_per_row(&batch, chunks, parts);
    }
    for index in first..=last {
        let left = lower_bound_ms(
            &batch,
            bounds.column,
            bounds.min_ms.max(chunks[index].start_ms()),
        )?;
        let right = lower_bound_ms(&batch, bounds.column, chunks[index].end_ms())?;
        if left < right {
            parts[index].pieces.push(Piece::Sliced(vec![slice_batch(
                &batch,
                left,
                right - left,
            )?]));
        }
    }
    Ok(())
}

/// The index of the first row of the ascending `batch` whose point is at or after
/// `target`.
///
/// A row exactly on a boundary belongs to the chunk that starts there, which is what
/// [`chunk_of`] says of it as well.
fn lower_bound_ms(batch: &RecordBatch, column: usize, target: i64) -> server_error::Result<usize> {
    let (mut low, mut high) = (0, batch.num_rows());
    while low < high {
        let middle = low + (high - low) / 2;
        if timestamp_ms(batch, column, middle)? < target {
            low = middle + 1;
        } else {
            high = middle;
        }
    }
    Ok(low)
}

/// Gives every chunk of `chunks` the rows of `batch` that fall in it, one row at a time.
///
/// This is the path of a batch the proof cannot vouch for. It keeps the window's row
/// order, and a point no chunk covers is the error [`chunk_of`] answers.
fn split_batch_per_row(
    batch: &RecordBatch,
    chunks: &[TimeChunk],
    parts: &mut [Part],
) -> server_error::Result<()> {
    let column = timestamp_column(batch)?;
    let mut first = 0;
    let mut current = chunk_of(chunks, timestamp_ms(batch, column, 0)?)?;
    for row in 1..batch.num_rows() {
        let index = chunk_of(chunks, timestamp_ms(batch, column, row)?)?;
        if index != current {
            parts[current].pieces.push(Piece::Sliced(vec![slice_batch(
                batch,
                first,
                row - first,
            )?]));
            first = row;
            current = index;
        }
    }
    parts[current].pieces.push(Piece::Sliced(vec![slice_batch(
        batch,
        first,
        batch.num_rows() - first,
    )?]));
    Ok(())
}

/// One chunk's pieces as the batches its payload holds, in the order the window produced
/// them.
fn own_part(schema: &SchemaRef, part: Part) -> server_error::Result<RecordBatches> {
    let mut batches = Vec::with_capacity(part.pieces.len());
    for piece in part.pieces {
        match piece {
            Piece::Whole(batch) => batches.push(batch),
            Piece::Sliced(slices) => {
                if let Some(batch) = own_batch(schema, slices)? {
                    batches.push(batch);
                }
            }
        }
    }
    RecordBatches::try_new(schema.clone(), batches)
        .map_err(BoxedError::new)
        .context(ExecuteQuerySnafu)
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
    use std::time::{Duration, UNIX_EPOCH};

    use common_recordbatch::RecordBatch;
    use datatypes::prelude::ConcreteDataType;
    use datatypes::schema::{ColumnSchema, Schema};
    use datatypes::vectors::{
        Int64Vector, StringVector, TimestampMillisecondVector, TimestampSecondVector, VectorRef,
    };
    use promql_parser::parser::parse;

    use datatypes::arrow::array::Int64Array;
    use datatypes::arrow::datatypes::{DataType as ArrowDataType, Field, Schema as ArrowSchema};

    use super::*;
    use crate::promql_query_cache::{PromqlRollupCacheConfig, QueryRoute};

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
    /// The ttl every test configures.
    const TTL: Duration = Duration::from_secs(3_600);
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
        let config = PromqlRollupCacheConfig::new(1 << 20, Duration::ZERO, CHUNK_TARGET, TTL)
            .expect("the test configuration is valid");
        PromqlRollupCache::new(config)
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

    /// One batch of one row per point of `points`, under the [`rows_at`] schema.
    fn batch_of(points: &[i64]) -> RecordBatch {
        let mut batches = rows_at(points).take();
        assert_eq!(1, batches.len(), "the helper builds one batch");
        batches.remove(0)
    }

    /// One batch of one row per point of `points`, timestamped in whole seconds.
    fn seconds_batch_of(points: &[i64]) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![
            ColumnSchema::new(
                "greptime_timestamp",
                ConcreteDataType::timestamp_second_datatype(),
                false,
            ),
            ColumnSchema::new("point", ConcreteDataType::int64_datatype(), false),
        ]));
        let seconds = points
            .iter()
            .map(|ms| ms.div_euclid(1_000))
            .collect::<Vec<_>>();
        let columns: Vec<VectorRef> = vec![
            Arc::new(TimestampSecondVector::from_vec(seconds)),
            Arc::new(Int64Vector::from_vec(points.to_vec())),
        ];
        RecordBatch::new(schema, columns).unwrap()
    }

    /// `batches` as the rows of one window.
    fn fill_of(batches: Vec<RecordBatch>) -> RecordBatches {
        let schema = batches
            .first()
            .map(|batch| batch.schema.clone())
            .expect("a window holds at least one batch");
        RecordBatches::try_new(schema, batches).expect("the batches share their schema")
    }

    /// Three adjacent chunks of [`CHUNK_MS`], the first starting at `start_ms`.
    fn adjacent_chunks(start_ms: i64) -> Vec<TimeChunk> {
        (0..3)
            .map(|index| {
                let start = start_ms + index * CHUNK_MS;
                TimeChunk::new(start, start + CHUNK_MS)
            })
            .collect()
    }

    /// The address of the buffer the timestamp column of `batch` reads, which tells the
    /// batch itself from a copy of its rows.
    fn timestamp_buffer(batch: &RecordBatch) -> *const u8 {
        batch.column(0).to_data().buffers()[0].as_ptr()
    }

    /// The points of every chunk of `parts`, in chunk order.
    fn all_points(parts: &[RecordBatches]) -> Vec<Vec<i64>> {
        parts.iter().map(points).collect()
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

    /// An executor that answers its window with one batch per [`CHUNK_STEPS`] points
    /// and records the batches it returned.
    #[derive(Default)]
    struct PerChunkBatchExecutor {
        batches: Mutex<Vec<RecordBatch>>,
    }

    impl PerChunkBatchExecutor {
        /// The batches the executor returned, in window order.
        fn batches(&self) -> Vec<RecordBatch> {
            self.batches.lock().unwrap().clone()
        }
    }

    #[async_trait]
    impl WindowExecutor for PerChunkBatchExecutor {
        async fn execute_window(&self, stmt: EvalStmt) -> server_error::Result<WindowOutput> {
            let batches = grid_points(&stmt)
                .chunks(CHUNK_STEPS)
                .map(batch_of)
                .collect::<Vec<_>>();
            self.batches.lock().unwrap().extend(batches.iter().cloned());
            Ok(WindowOutput {
                rows: RecordBatches::try_new(batches[0].schema.clone(), batches).unwrap(),
                annotations: CachedAnnotations::default(),
            })
        }
    }

    /// An executor that answers one point past the last point of its window, as a read
    /// that ran past the chunks it was asked for does.
    struct StrayRowExecutor {
        stray_ms: i64,
    }

    #[async_trait]
    impl WindowExecutor for StrayRowExecutor {
        async fn execute_window(&self, stmt: EvalStmt) -> server_error::Result<WindowOutput> {
            let mut points = grid_points(&stmt);
            let last = points.last().copied().unwrap_or_default();
            points.push(last + self.stray_ms);
            Ok(WindowOutput {
                rows: rows_at(&points),
                annotations: CachedAnnotations::default(),
            })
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
        // historical statement is cacheable, and an entry is younger than the ttl
        // unless a test says otherwise.
        execute_range(executor, cache, identity(query), stmt, SystemTime::now()).await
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
            let rows = merged(
                execute_range(&executor, &cache, identity("cpu"), &stmt, now)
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
        merged(
            execute_range(&executor, &cache, identity("cpu"), &stmt, now)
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
    fn a_batch_inside_one_chunk_is_shared_not_copied() {
        let chunks = adjacent_chunks(HEAD_MS);
        let batch = batch_of(&[HEAD_MS + 5 * STEP_MS, HEAD_MS + 7 * STEP_MS]);
        let window_buffer = timestamp_buffer(&batch);

        let parts = split_window(
            validate_fill(fill_of(vec![batch]), &chunks).unwrap(),
            &chunks,
        )
        .unwrap();

        assert_eq!(
            vec![
                vec![HEAD_MS + 5 * STEP_MS, HEAD_MS + 7 * STEP_MS],
                vec![],
                vec![],
            ],
            all_points(&parts)
        );
        let stored = parts[0].iter().collect::<Vec<_>>();
        assert_eq!(
            1,
            stored.len(),
            "the chunk holds the one batch it was given"
        );
        assert_eq!(
            window_buffer,
            timestamp_buffer(stored[0]),
            "a batch that belongs to one chunk is stored by reference, not copied"
        );
    }

    #[test]
    fn a_crossing_sorted_batch_is_split_at_the_boundary() {
        let chunks = adjacent_chunks(HEAD_MS);
        let boundary = HEAD_MS + CHUNK_MS;
        // The batch ascends across the first two chunks, and the boundary instant appears
        // twice: a point exactly on a boundary belongs to the chunk that starts there.
        let batch = batch_of(&[boundary - STEP_MS, boundary, boundary, boundary + STEP_MS]);

        let parts = split_window(
            validate_fill(fill_of(vec![batch]), &chunks).unwrap(),
            &chunks,
        )
        .unwrap();

        assert_eq!(
            vec![
                vec![boundary - STEP_MS],
                vec![boundary, boundary, boundary + STEP_MS],
                vec![],
            ],
            all_points(&parts),
            "the batch is cut at the boundary it crosses, keeping every row and its order"
        );
    }

    #[test]
    fn an_unsorted_crossing_batch_falls_back_row_by_row() {
        let chunks = adjacent_chunks(HEAD_MS);
        let boundary = HEAD_MS + CHUNK_MS;
        // The points cross the boundary and go back in time, so cutting the batch at the
        // boundary would have to sort it, which the row path does not do.
        let batch = batch_of(&[
            boundary + 2 * STEP_MS,
            boundary + STEP_MS,
            HEAD_MS + STEP_MS,
            HEAD_MS + 2 * STEP_MS,
        ]);

        let parts = split_window(
            validate_fill(fill_of(vec![batch]), &chunks).unwrap(),
            &chunks,
        )
        .unwrap();

        assert_eq!(
            vec![
                vec![HEAD_MS + STEP_MS, HEAD_MS + 2 * STEP_MS],
                vec![boundary + 2 * STEP_MS, boundary + STEP_MS],
                vec![],
            ],
            all_points(&parts),
            "a batch that goes back in time is split row by row, not reordered"
        );
    }

    #[test]
    fn a_non_monotonic_batch_inside_one_chunk_is_kept_whole() {
        let chunks = adjacent_chunks(HEAD_MS);
        // The points of one evaluation step come from different series, so their times go
        // back and forth inside the chunk.
        let batch = batch_of(&[
            HEAD_MS + 2 * STEP_MS,
            HEAD_MS,
            HEAD_MS + 3 * STEP_MS,
            HEAD_MS + STEP_MS,
        ]);
        let window_buffer = timestamp_buffer(&batch);

        let parts = split_window(
            validate_fill(fill_of(vec![batch]), &chunks).unwrap(),
            &chunks,
        )
        .unwrap();

        assert_eq!(
            vec![
                vec![
                    HEAD_MS + 2 * STEP_MS,
                    HEAD_MS,
                    HEAD_MS + 3 * STEP_MS,
                    HEAD_MS + STEP_MS,
                ],
                vec![],
                vec![],
            ],
            all_points(&parts),
            "a chunk that holds every point of the batch keeps the order it has"
        );
        assert_eq!(
            window_buffer,
            timestamp_buffer(parts[0].iter().next().unwrap())
        );
    }

    #[test]
    fn an_empty_batch_is_skipped() {
        let chunks = adjacent_chunks(HEAD_MS);
        let first = batch_of(&[HEAD_MS + STEP_MS, HEAD_MS + 2 * STEP_MS]);
        let empty = batch_of(&[]);
        let last = batch_of(&[HEAD_MS + 2 * CHUNK_MS + STEP_MS]);

        let parts = split_window(
            validate_fill(fill_of(vec![first, empty, last]), &chunks).unwrap(),
            &chunks,
        )
        .unwrap();

        assert_eq!(
            vec![
                vec![HEAD_MS + STEP_MS, HEAD_MS + 2 * STEP_MS],
                vec![],
                vec![HEAD_MS + 2 * CHUNK_MS + STEP_MS],
            ],
            all_points(&parts)
        );
        assert_eq!(1, parts[0].iter().count(), "an empty batch adds no batch");
        assert_eq!(1, parts[2].iter().count());
    }

    #[test]
    fn a_fill_with_non_contiguous_chunks_uses_the_row_path() {
        // Two chunks with a hole between them, which is what a fill of two chunks that are
        // not neighbours would cover.
        let chunks = vec![
            TimeChunk::new(HEAD_MS, HEAD_MS + CHUNK_MS),
            TimeChunk::new(HEAD_MS + 2 * CHUNK_MS, HEAD_MS + 3 * CHUNK_MS),
        ];
        // Both points are inside the run and would be bisected if the chunks were
        // adjacent; a hole can hold points that no chunk covers, so the rows are walked.
        let batch = batch_of(&[HEAD_MS + STEP_MS, HEAD_MS + 2 * CHUNK_MS + STEP_MS]);
        let parts = split_window(
            validate_fill(fill_of(vec![batch]), &chunks).unwrap(),
            &chunks,
        )
        .unwrap();
        assert_eq!(
            vec![
                vec![HEAD_MS + STEP_MS],
                vec![HEAD_MS + 2 * CHUNK_MS + STEP_MS],
            ],
            all_points(&parts)
        );

        // A point in the hole belongs to no chunk, so the walk reports it.
        let in_the_hole = batch_of(&[HEAD_MS + CHUNK_MS + STEP_MS]);
        let fill = validate_fill(fill_of(vec![in_the_hole]), &chunks).unwrap();
        assert!(split_window(fill, &chunks).is_err());
    }

    #[test]
    fn points_before_the_epoch_are_split_like_any_other() {
        let chunks = adjacent_chunks(-3 * CHUNK_MS);
        let boundary = -2 * CHUNK_MS;
        let batch = batch_of(&[boundary - STEP_MS, boundary, boundary + STEP_MS]);

        let parts = split_window(
            validate_fill(fill_of(vec![batch]), &chunks).unwrap(),
            &chunks,
        )
        .unwrap();

        assert_eq!(
            vec![
                vec![boundary - STEP_MS],
                vec![boundary, boundary + STEP_MS],
                vec![],
            ],
            all_points(&parts)
        );
    }

    #[test]
    fn a_batch_in_seconds_is_split_by_its_milliseconds() {
        let chunks = adjacent_chunks(HEAD_MS);
        let boundary = HEAD_MS + CHUNK_MS;
        let batch = seconds_batch_of(&[boundary - 2 * STEP_MS, boundary, boundary + 2 * STEP_MS]);

        let parts = split_window(
            validate_fill(fill_of(vec![batch]), &chunks).unwrap(),
            &chunks,
        )
        .unwrap();

        assert_eq!(
            vec![
                vec![boundary - 2 * STEP_MS],
                vec![boundary, boundary + 2 * STEP_MS],
                vec![],
            ],
            all_points(parts.as_slice()),
            "the chunk a point belongs to is its instant, whatever unit its column is in"
        );
    }

    #[tokio::test]
    async fn a_row_outside_the_run_is_an_error_and_stores_nothing() {
        let cache = test_cache();
        // Forty points are two whole chunks, and the read answers one point well past the
        // second one: no chunk of the run covers it.
        let stmt = range_stmt("cpu", HEAD_MS, 40, STEP_MS);
        let executor = StrayRowExecutor {
            stray_ms: 10 * CHUNK_MS,
        };

        assert!(run(&executor, &cache, &stmt, "cpu").await.is_err());
        assert_eq!(0, cache.entry_count(), "a failed fill stores nothing");
        assert_eq!(0, cache.hit_count());
    }

    #[tokio::test]
    async fn a_filled_chunk_holds_the_batch_the_window_returned() {
        let cache = test_cache();
        // Forty points are two whole chunks, and the window answers each of them with a
        // batch of its own, so neither chunk needs a copy of its rows.
        let stmt = range_stmt("cpu", HEAD_MS, 40, STEP_MS);
        let executor = PerChunkBatchExecutor::default();

        merged(run(&executor, &cache, &stmt, "cpu").await.unwrap());

        let window_batches = executor.batches();
        assert_eq!(2, window_batches.len(), "one batch per chunk of the window");
        let ChunkPlan::Planned(planned) = cache.plan(identity("cpu"), &stmt, SystemTime::now())
        else {
            panic!("the statement is planned into chunks");
        };
        let stored = planned
            .chunks()
            .iter()
            .map(|key| match cache.lookup(key) {
                Lookup::Hit { payload, .. } => payload,
                Lookup::Miss(reason) => panic!("the chunk was filled: {reason:?}"),
            })
            .collect::<Vec<_>>();
        assert_eq!(2, stored.len());
        for (index, (stored, window)) in stored.iter().zip(&window_batches).enumerate() {
            let batches = stored.iter().collect::<Vec<_>>();
            assert_eq!(
                1,
                batches.len(),
                "chunk {index} holds the batch it was given"
            );
            assert_eq!(
                timestamp_buffer(window),
                timestamp_buffer(batches[0]),
                "chunk {index} shares the window's batch instead of copying its rows"
            );
        }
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
