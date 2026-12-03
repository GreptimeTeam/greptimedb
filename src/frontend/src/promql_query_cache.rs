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

//! Frontend-local, read-through cache of PromQL range-query chunks.
//!
//! A key is the request's [`QueryIdentity`] plus a [`TimeChunk`] aligned to absolute
//! time: with grid phase `p` and chunk length `c` (the configured `chunk` rounded down
//! to whole steps, at least 20), chunk `k` is `[p + k*c, p + (k+1)*c)`, so a sliding
//! window keeps its interior chunks. Only whole chunks older than `now - tail` are
//! cached; a partial edge of the coverage is served by slicing it out of the canonical
//! chunk that contains it ([`Edge::FromChunk`]), and the tail is read as it is.
//!
//! Freshness is the entry's age alone: an entry is served until `ttl`, so a late or
//! backfilled row inside a cached chunk stays invisible for up to `ttl`. Entries are
//! weighted by payload, annotation and key bytes against `max_bytes`.

use std::collections::HashMap;
use std::fmt;
use std::sync::Arc;
#[cfg(any(test, feature = "testing"))]
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime};

use common_recordbatch::RecordBatches;
use datatypes::arrow::datatypes::{Schema as ArrowSchema, SchemaRef as ArrowSchemaRef};
use moka::sync::Cache;
use promql_parser::parser::EvalStmt;
use query::promql::label_values::signed_millis_since_epoch;
use query::promql::window::{WindowError, WindowGrid, is_windowable};
use table::metadata::TableId;

/// The placeholder a [`QueryIdentity`] prints instead of its query text.
const REDACTED_QUERY: &str = "<redacted>";

/// What every entry is charged beyond the bytes of its key and its payload.
///
/// The entry itself and the map's own bookkeeping are heap-allocated too; without a
/// fixed charge an empty result would weigh almost nothing and the cache could hold
/// unbounded entries.
const ENTRY_OVERHEAD_BYTES: u64 = 256;

/// The planner that evaluated a PromQL query.
///
/// Both routes evaluate the same expression on the same grid but build different
/// plans, so a result produced by one is not reused for the other.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum QueryRoute {
    /// The legacy `query::promql::planner` route.
    Legacy,
    /// The native `query::promql::native_compile` route.
    Native,
}

/// The output schema of the plan a request was cut from, as a key compares it.
///
/// The schema is a key dimension because a table can change its schema while keeping its
/// id: the metric engine alters a table in place when a new label appears, so a chunk
/// filled before the ALTER and one read after it hold different rows under the same
/// `table_id`, and a hit of the first must never be merged with a fill of the second.
///
/// The arrow schema is the comparison itself: `Field` and `Schema` compare and hash the
/// same name, type, nullability and metadata, and both sort a metadata map's keys before
/// reading them, so the order one of them happens to iterate in cannot split a single
/// schema into two keys.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct PlanSchema(ArrowSchemaRef);

impl PlanSchema {
    /// The schema `schema` describes.
    pub fn of(schema: &ArrowSchema) -> Self {
        Self(Arc::new(schema.clone()))
    }

    /// The heap bytes an entry is charged for the schema it is keyed by.
    ///
    /// The fields' names and metadata are what a schema holds, and [`FIELD_BYTES`] stands
    /// in for the field, its name's allocation, and the schema's own vectors, which are not
    /// measured one by one.
    fn bytes(&self) -> u64 {
        let schema = &self.0;
        schema
            .fields()
            .iter()
            .map(|field| {
                FIELD_BYTES
                    .saturating_add(text_bytes(field.name()))
                    .saturating_add(metadata_bytes(field.metadata()))
            })
            .fold(metadata_bytes(schema.metadata()), u64::saturating_add)
    }
}

/// What one field of a key's schema is charged beyond the bytes of its text.
const FIELD_BYTES: u64 = 64;

/// The bytes a metadata map's keys and values hold.
fn metadata_bytes(metadata: &HashMap<String, String>) -> u64 {
    metadata
        .iter()
        .map(|(key, value)| text_bytes(key).saturating_add(text_bytes(value)))
        .fold(0, u64::saturating_add)
}

/// The bytes a text holds.
fn text_bytes(text: &str) -> u64 {
    u64::try_from(text.len()).unwrap_or(u64::MAX)
}

/// Every dimension two requests must agree on before one may reuse the other's
/// chunks.
///
/// This is the reusable half of a request: it carries no window, so two requests
/// that ask for overlapping windows of the same query produce the same identity
/// and can share every canonical chunk they have in common. A missing dimension
/// would let one request answer another's points, which is why the list is
/// exhaustive rather than minimal.
///
/// The query text and source table are redacted in [`fmt::Debug`], since a query
/// name and its selectors can carry tenant data; the alias and the read preference
/// are not query text and are printed.
#[derive(Clone, PartialEq, Eq, Hash)]
pub struct QueryIdentity {
    /// The tenant the query runs as.
    pub tenant: String,
    /// The catalog the query reads.
    pub catalog: String,
    /// The schema (database) the query reads.
    pub schema: String,
    /// The query text exactly as the caller wrote it.
    pub query: String,
    /// The expression's named source table, without catalog or schema.
    pub source_table: String,
    /// The id of the table [`QueryIdentity::source_table`] resolved to.
    ///
    /// A name alone does not identify the data: a table dropped and created again
    /// under the same name is a different table with different rows, so a chunk
    /// keyed on the name would answer one table's points from another's rows.
    pub table_id: TableId,
    /// The evaluation step, in milliseconds.
    ///
    /// A chunk keyed on one grid must never be served to another, so the step is a
    /// key dimension: two requests that evaluate on different grids are two
    /// identities. The caller reads it from the statement it evaluates, which is what
    /// makes a mismatch impossible rather than something planning has to reject.
    pub step_ms: i64,
    /// The lookback delta planning applies, in milliseconds.
    ///
    /// Nothing in today's window allowlist reads `lookback_delta`: only subqueries do, and
    /// no subquery is windowable, so this dimension currently separates no two requests
    /// and must stay anyway. The day the allowlist admits an expression that reads the
    /// delta — `deriv`, `predict_linear`, `holt_winters`, a subquery — two requests over
    /// one chunk with different deltas answer different points, and a key without it would
    /// serve one request's points to the other. Widening the allowlist has to keep this
    /// field; removing it is not a cleanup, it is a correctness bug waiting for that day.
    pub lookback_ms: i64,
    /// The planner that evaluated the query.
    pub route: QueryRoute,
    /// The output schema of the plan that was cut into chunks.
    ///
    /// Two requests over one table can carry the same `table_id` and still answer
    /// differently shaped rows, because an ALTER changes the schema in place. The
    /// dimension is what keeps the chunks of one shape from answering the other, and it
    /// is the plan's own output schema, so a request cannot declare a shape it does not
    /// produce.
    pub output_schema: PlanSchema,
    /// The optional output alias of a PromQL statement
    /// (`QueryStatement::Promql(_, alias)`).
    ///
    /// The alias renames the result's columns without changing the expression, so
    /// two requests that differ only in it must not share entries.
    pub alias: Option<String>,
    /// The read preference the request ran under, as
    /// `QueryContext::read_preference()` spells it.
    ///
    /// It can change which replica serves the query, so it is part of the identity
    /// even while every session accepts the same preference. `None` means the
    /// caller has not threaded one through; the cache never substitutes a default.
    pub read_preference: Option<String>,
}

impl fmt::Debug for QueryIdentity {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("QueryIdentity")
            .field("tenant", &self.tenant)
            .field("catalog", &self.catalog)
            .field("schema", &self.schema)
            .field("query", &REDACTED_QUERY)
            .field("source_table", &REDACTED_QUERY)
            .field("table_id", &self.table_id)
            .field("step_ms", &self.step_ms)
            .field("lookback_ms", &self.lookback_ms)
            .field("route", &self.route)
            .field("output_schema", &self.output_schema)
            .field("alias", &self.alias)
            .field("read_preference", &self.read_preference)
            .finish()
    }
}

/// The coverage one request asked for, in milliseconds.
///
/// It is deliberately not part of any key: it says which points a plan must cover
/// exactly once, not which results are interchangeable. `end_ms` is the last
/// requested grid point, so the coverage is inclusive there and half-open in the
/// plans this module returns.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct QuerySpan {
    start_ms: i64,
    end_ms: i64,
}

impl QuerySpan {
    /// The coverage `[start_ms, end_ms]`.
    pub fn new(start_ms: i64, end_ms: i64) -> Self {
        Self { start_ms, end_ms }
    }

    /// The first requested grid point.
    #[cfg(test)]
    pub fn start_ms(&self) -> i64 {
        self.start_ms
    }

    /// The last requested grid point.
    #[cfg(test)]
    pub fn end_ms(&self) -> i64 {
        self.end_ms
    }
}

/// A half-open `[start, end)` span of output grid points, in milliseconds.
///
/// Both bounds lie on the evaluation grid of the statement the span was planned
/// from: `start` is a grid point, and `end` is either the next grid point past the
/// last point the span holds or the instant one step past the statement's last
/// point. Spans are never rounded to wall-clock buckets.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct TimeChunk {
    start_ms: i64,
    end_ms: i64,
}

impl TimeChunk {
    /// A half-open `[start_ms, end_ms)` span.
    pub fn new(start_ms: i64, end_ms: i64) -> Self {
        Self { start_ms, end_ms }
    }

    /// The first millisecond of the span.
    pub fn start_ms(&self) -> i64 {
        self.start_ms
    }

    /// The millisecond just past the span.
    pub fn end_ms(&self) -> i64 {
        self.end_ms
    }
}

/// Why a span is executed as it is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DirectReason {
    /// A partial chunk at one end of the request, or the gaps around the cacheable
    /// chunks. Its points are cacheable in principle, but the chunk that holds them is
    /// not one the cache may answer from: it reaches past `now - tail`, reaches before
    /// the epoch, or does not hold the span whole.
    Edge,
    /// Points at or after `now - tail`, which may still be receiving data.
    Tail,
}

/// One span of a plan that is not a whole chunk of the request: an edge of the coverage,
/// or the tail.
///
/// An edge of the coverage lies inside one canonical chunk — the one that ends where the
/// request's first whole chunk starts, or the one that starts where its last one ends — so
/// planning names the chunk the span was cut from. That name is a [`TimeChunk`] rather
/// than a key because planning has no identity; [`PromqlRollupCache::plan`] keys it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EdgeSpan {
    span: TimeChunk,
    reason: DirectReason,
    /// The canonical chunk the span was cut from, when a hit may serve it from there.
    containing: Option<TimeChunk>,
}

impl EdgeSpan {
    /// The span to serve.
    pub fn span(&self) -> TimeChunk {
        self.span
    }

    /// Why the span is not served from memory.
    pub fn reason(&self) -> DirectReason {
        self.reason
    }

    /// The canonical chunk a hit serves the span from, when one does.
    pub fn containing(&self) -> Option<TimeChunk> {
        self.containing
    }

    /// The same span, keeping `containing` only when a hit may serve the span out of it.
    ///
    /// A chunk answers the span only when the cache may hold it at all — no point before
    /// the epoch, none at or after `now - tail` — and when the span lies inside it: a span
    /// that an edge and a tail merged into reaches past the chunk it started in, and is
    /// read as it is.
    fn servable(self, cutoff_ms: i64) -> Self {
        let containing = self.containing.filter(|chunk| {
            chunk.start_ms() >= 0
                && chunk.end_ms() <= cutoff_ms
                && chunk.start_ms() <= self.span.start_ms()
                && self.span.end_ms() <= chunk.end_ms()
        });
        Self { containing, ..self }
    }
}

/// One span of a planned statement that is not a whole chunk of the request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Edge {
    /// A span no chunk can serve: it is executed as it is, and never stored.
    Direct {
        /// The span to execute.
        span: TimeChunk,
        /// Why no chunk serves it.
        reason: DirectReason,
    },
    /// A partial span inside the canonical chunk `key`.
    ///
    /// A hit slices the span's rows out of the chunk's payload; a miss executes the span
    /// and stores nothing, because a partial read is not a whole chunk.
    FromChunk {
        /// The canonical chunk that contains `span`.
        key: TimeChunkKey,
        /// The part of that chunk this statement asks for.
        span: TimeChunk,
    },
}

impl Edge {
    /// The span to serve.
    pub fn span(&self) -> TimeChunk {
        match self {
            Self::Direct { span, .. } | Self::FromChunk { span, .. } => *span,
        }
    }

    /// Why no chunk serves the span, when none does.
    #[cfg(test)]
    pub fn reason(&self) -> DirectReason {
        match self {
            Self::Direct { reason, .. } => *reason,
            Self::FromChunk { .. } => DirectReason::Edge,
        }
    }

    /// The canonical chunk a hit serves the span from, when one does.
    pub fn containing(&self) -> Option<&TimeChunkKey> {
        match self {
            Self::Direct { .. } => None,
            Self::FromChunk { key, .. } => Some(key),
        }
    }
}

/// The cache key of one materialized chunk.
///
/// The identity is shared rather than copied: one request plans many chunks of the
/// same identity, and a long query text would otherwise be duplicated once per key.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct TimeChunkKey {
    identity: Arc<QueryIdentity>,
    chunk: TimeChunk,
}

impl TimeChunkKey {
    /// The key of the canonical `chunk` of `identity`.
    pub fn new(identity: QueryIdentity, chunk: TimeChunk) -> Self {
        Self::from_shared(Arc::new(identity), chunk)
    }

    /// The key of `chunk` of an identity the caller already shares.
    fn from_shared(identity: Arc<QueryIdentity>, chunk: TimeChunk) -> Self {
        Self { identity, chunk }
    }

    /// The canonical span the chunk covers.
    pub fn chunk(&self) -> TimeChunk {
        self.chunk
    }

    /// How many keys share this key's identity allocation, this one included.
    #[cfg(test)]
    pub fn identity_share_count(&self) -> usize {
        Arc::strong_count(&self.identity)
    }

    /// The heap bytes the key's identity holds, which is what an entry is charged for
    /// it.
    ///
    /// Every dimension that is text is a heap allocation, and the query text is the
    /// caller's own string: a long selector costs as much to key as to hold. One
    /// request shares its identity between all of its keys, so this charges that text
    /// once per entry and over-states what an entry adds — an upper bound, which is
    /// what a budget wants. The two integers are covered by the per-entry overhead.
    fn bytes(&self) -> u64 {
        let identity = &self.identity;
        [
            Some(&identity.tenant),
            Some(&identity.catalog),
            Some(&identity.schema),
            Some(&identity.query),
            Some(&identity.source_table),
            identity.alias.as_ref(),
            identity.read_preference.as_ref(),
        ]
        .into_iter()
        .flatten()
        .map(|text| u64::try_from(text.len()).unwrap_or(u64::MAX))
        .sum::<u64>()
        .saturating_add(identity.output_schema.bytes())
    }
}

/// Why a statement or a chunk must not be cached.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BypassReason {
    /// The expression is outside the windowable allowlist
    /// ([`query::promql::window::is_windowable`]).
    NotWindowable,
    /// The statement's span or its step cannot be planned into chunks.
    InvalidSpan,
    /// The grid arithmetic, or a chunk bound, cannot be represented.
    Overflow,
}

impl fmt::Display for BypassReason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NotWindowable => f.write_str("the expression is not windowable"),
            Self::InvalidSpan => f.write_str("the statement cannot be split into chunks"),
            Self::Overflow => f.write_str("a chunk bound overflows the time grid"),
        }
    }
}

impl std::error::Error for BypassReason {}

impl From<WindowError> for BypassReason {
    fn from(error: WindowError) -> Self {
        match error {
            WindowError::NotEligible => Self::NotWindowable,
            WindowError::InvalidSpan => Self::InvalidSpan,
            WindowError::Overflow => Self::Overflow,
        }
    }
}

/// The cacheable chunks and the edge spans of one statement.
///
/// The chunks and the edge spans partition the requested coverage exactly once each, in
/// increasing order of time: the edge spans are disjoint, and together with the chunks they
/// leave neither a gap nor an overlap.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChunkSpans {
    span: QuerySpan,
    chunks: Vec<TimeChunk>,
    edges: Vec<EdgeSpan>,
    tail: Option<TimeChunk>,
}

impl ChunkSpans {
    /// The coverage, chunks, edge spans, and tail.
    pub fn into_parts(self) -> (QuerySpan, Vec<TimeChunk>, Vec<EdgeSpan>, Option<TimeChunk>) {
        (self.span, self.chunks, self.edges, self.tail)
    }
}

/// Plans the cacheable chunks and the direct spans of `stmt` as of `now`.
///
/// The rule, in one place:
///
/// - chunk bounds are canonical: the configured `chunk` is a target that is
///   aligned down to a whole number of the statement's steps, floored at
///   [`MIN_CHUNK_STEPS`], so with phase `p = start_ms.rem_euclid(step_ms)` and the
///   aligned chunk length `c` a bound is `p + k * c`;
/// - a chunk is cacheable only when every one of its points is requested and every
///   one of them is older than `now - tail`;
/// - everything else — the partial chunks at either end and the whole tail — is returned
///   as an [`EdgeSpan`], because a partial chunk must never be keyed as a full one. An
///   edge span names the canonical chunk it lies in; the tail names none.
///
/// Chunking selects output points only: the evaluator still has to read the input
/// history each point folds.
pub fn plan_chunks(
    stmt: &EvalStmt,
    tail: Duration,
    chunk: Duration,
    now: SystemTime,
) -> Result<ChunkSpans, BypassReason> {
    if !is_windowable(&stmt.expr) {
        return Err(BypassReason::NotWindowable);
    }
    let grid = WindowGrid::of(stmt)?;
    let chunk_in_steps = chunk_steps(chunk, grid.step_ms())?;
    // The aligned chunk, not the configured target: `chunk_in_steps` whole steps.
    let chunk_ms = i64::try_from(chunk_in_steps)
        .ok()
        .and_then(|steps| steps.checked_mul(grid.step_ms()))
        .ok_or(BypassReason::Overflow)?;
    let now_ms = signed_millis_since_epoch(now).map_err(|_| BypassReason::Overflow)?;
    let tail_ms = i64::try_from(tail.as_millis()).unwrap_or(i64::MAX);
    let cutoff_ms = now_ms.saturating_sub(tail_ms);

    let points = grid.points();
    let span = QuerySpan::new(grid.start_ms(), grid.last_ms());
    // The first requested point that must be read directly because of the tail.
    let tail_start = first_index_at_or_after(&grid, cutoff_ms)?;

    // The first canonical chunk bound at or after the coverage starts.
    let first_chunk = first_canonical_chunk(&grid, chunk_ms)?;
    // Chunks may only cover points before the tail cutoff.
    let cacheable_end = points.min(tail_start);

    let mut chunks = Vec::new();
    let mut next = first_chunk;
    while next.saturating_add(chunk_in_steps) <= cacheable_end {
        let start_ms = grid.point_ms(next)?;
        let end_ms = grid.point_ms(next + chunk_in_steps)?;
        chunks.push(TimeChunk::new(start_ms, end_ms));
        next += chunk_in_steps;
    }

    // What is left over: before the first chunk, and after the last one. With no
    // cacheable chunk both ends collapse into one region covering the whole
    // request.
    let head_end = if chunks.is_empty() { 0 } else { first_chunk };
    let tail_from = if chunks.is_empty() { 0 } else { next };
    // The canonical chunk each edge lies in: the one that ends where the first whole chunk
    // starts, and the one that starts where the last one ends. Both are canonical bounds of
    // this grid, so the chunk holding an edge is one of the cache's own chunks. With no whole
    // chunk the coverage is one region whose both ends lie in the chunk that holds its first
    // point, which is the one that ends at the first canonical bound.
    let head_chunk = canonical_chunk_before(&grid, chunk_ms, first_chunk)?;
    let tail_chunk = if chunks.is_empty() {
        head_chunk
    } else {
        canonical_chunk_after(&grid, chunk_ms, next)?
    };
    let mut edges = Vec::new();
    let head_tail = push_direct_region(&grid, &mut edges, 0, head_end, tail_start, head_chunk)?;
    let last_tail =
        push_direct_region(&grid, &mut edges, tail_from, points, tail_start, tail_chunk)?;
    // Merging folds a region's tail part into the edge span before it, and the merged span
    // keeps the edge reason, so the tail is the one the region reported instead of the one
    // a scan of reasons would find.
    let tail = head_tail.or(last_tail);

    Ok(ChunkSpans {
        span,
        chunks,
        edges: edges
            .into_iter()
            .map(|edge| edge.servable(cutoff_ms))
            .collect(),
        tail,
    })
}

/// The fewest steps one chunk holds.
///
/// A chunk of a fixed duration degrades to a single point at a coarse step: seven days at
/// ten-minute steps is a thousand points, so a five-minute target would key one chunk per
/// point and pay the cache's per-entry cost a thousand times for no reuse. Sizing the
/// chunk in steps instead makes the chunk count track the points a query asks for rather
/// than the range it spans.
const MIN_CHUNK_STEPS: u64 = 20;

/// The configured target chunk as a whole number of steps of `step_ms`.
///
/// The target is global while the step belongs to the query, so it is rounded *down* to a
/// whole number of steps and floored at [`MIN_CHUNK_STEPS`], and the result is the chunk
/// planning uses. Every step therefore plans: no query bypasses merely because the target
/// is not a multiple of its step, and none is cut into one-point chunks merely because its
/// step is coarse. For one step the result is one fixed length, so the canonical bounds of
/// a sliding window do not move.
///
/// Only an arithmetic that cannot be represented fails, with
/// [`BypassReason::Overflow`]; `step_ms` is positive by construction
/// ([`WindowGrid`] rejects anything else).
fn chunk_steps(chunk: Duration, step_ms: i64) -> Result<u64, BypassReason> {
    let chunk_ms = i64::try_from(chunk.as_millis()).map_err(|_| BypassReason::Overflow)?;
    let steps = (i128::from(chunk_ms) / i128::from(step_ms)).max(i128::from(MIN_CHUNK_STEPS));
    u64::try_from(steps).map_err(|_| BypassReason::Overflow)
}

/// `value / divisor` rounded towards positive infinity, for a positive `divisor`.
///
/// The signed `div_ceil` is not stable yet, and the bounds below may lie before the
/// epoch, where truncating division would round the wrong way.
fn div_ceil(value: i128, divisor: i128) -> i128 {
    let quotient = value.div_euclid(divisor);
    if value.rem_euclid(divisor) == 0 {
        quotient
    } else {
        quotient + 1
    }
}

/// The first grid index whose point is at or after `ms`, clamped to the grid.
fn first_index_at_or_after(grid: &WindowGrid, ms: i64) -> Result<u64, BypassReason> {
    let delta = i128::from(ms) - i128::from(grid.start_ms());
    let index = div_ceil(delta, i128::from(grid.step_ms()));
    let index = index.clamp(0, i128::from(grid.points()));
    u64::try_from(index).map_err(|_| BypassReason::Overflow)
}

/// The grid index of the first canonical chunk bound at or after the grid starts.
///
/// Canonical bounds are `phase + k * chunk`, with the phase read from the grid, so
/// this is the smallest such bound that is not before the grid's first point.
fn first_canonical_chunk(grid: &WindowGrid, chunk_ms: i64) -> Result<u64, BypassReason> {
    let phase = i128::from(grid.phase_ms());
    let chunk = i128::from(chunk_ms);
    let start = i128::from(grid.start_ms());
    let bound = div_ceil(start - phase, chunk) * chunk + phase;
    let index = (bound - start) / i128::from(grid.step_ms());
    u64::try_from(index).map_err(|_| BypassReason::Overflow)
}

/// The canonical chunk that ends at grid index `index`.
///
/// Canonical bounds are `phase + k*c`, so the whole chunk that starts at a bound ends at the
/// next one, and the chunk that ends at it is the one before: the chunk an edge span cut off
/// at the request's first whole chunk lies in.
fn canonical_chunk_before(
    grid: &WindowGrid,
    chunk_ms: i64,
    index: u64,
) -> Result<TimeChunk, BypassReason> {
    let end_ms = grid.point_ms(index)?;
    let start_ms = end_ms.checked_sub(chunk_ms).ok_or(BypassReason::Overflow)?;
    Ok(TimeChunk::new(start_ms, end_ms))
}

/// The canonical chunk that starts at grid index `index`: the one the edge span after the
/// request's last whole chunk lies in.
fn canonical_chunk_after(
    grid: &WindowGrid,
    chunk_ms: i64,
    index: u64,
) -> Result<TimeChunk, BypassReason> {
    let start_ms = grid.point_ms(index)?;
    let end_ms = start_ms
        .checked_add(chunk_ms)
        .ok_or(BypassReason::Overflow)?;
    Ok(TimeChunk::new(start_ms, end_ms))
}

/// Appends the edge spans that the grid indexes `[from, to)` split into at `tail_start`,
/// answering the tail part it covers.
///
/// `containing` is the canonical chunk the region's edge lies in.
fn push_direct_region(
    grid: &WindowGrid,
    edges: &mut Vec<EdgeSpan>,
    from: u64,
    to: u64,
    tail_start: u64,
    containing: TimeChunk,
) -> Result<Option<TimeChunk>, BypassReason> {
    let tail_from = from.max(tail_start).min(to);
    push_direct_span(
        grid,
        edges,
        from,
        tail_from,
        DirectReason::Edge,
        Some(containing),
    )?;
    if tail_from >= to {
        return Ok(None);
    }
    push_direct_span(grid, edges, tail_from, to, DirectReason::Tail, None)?;
    Ok(Some(TimeChunk::new(
        grid.point_ms(tail_from)?,
        grid.point_ms(to)?,
    )))
}

/// Appends one span, merging it into the previous one when they are contiguous.
///
/// A merged span keeps the reason and the containing chunk of its first part, so a span that
/// an edge and a tail part both cover reads as the edge it starts with: both are read the
/// same way.
fn push_direct_span(
    grid: &WindowGrid,
    edges: &mut Vec<EdgeSpan>,
    from: u64,
    to: u64,
    reason: DirectReason,
    containing: Option<TimeChunk>,
) -> Result<(), BypassReason> {
    if from >= to {
        return Ok(());
    }
    let start_ms = grid.point_ms(from)?;
    let end_ms = grid.point_ms(to)?;
    if let Some(last) = edges.last_mut()
        && last.span.end_ms() == start_ms
    {
        last.span = TimeChunk::new(last.span.start_ms(), end_ms);
        return Ok(());
    }
    edges.push(EdgeSpan {
        span: TimeChunk::new(start_ms, end_ms),
        reason,
        containing,
    });
    Ok(())
}

/// Why a lookup misses.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MissReason {
    /// No entry holds this chunk.
    ///
    /// An entry that reached [`PromqlRollupCacheConfig::ttl`] is such an absence: moka
    /// drops it on its own clock, and the cache keeps no second one to report the
    /// expiry separately.
    NotFound,
}

/// The outcome of one [`PromqlRollupCache::lookup`].
#[derive(Debug, PartialEq)]
pub enum Lookup {
    /// The whole materialized chunk.
    Hit {
        /// The complete result of the chunk.
        payload: Arc<RecordBatches>,
        /// The warnings and infos the read behind `payload` recorded.
        annotations: Arc<CachedAnnotations>,
    },
    /// The chunk cannot be served; execute storage and fill it.
    Miss(MissReason),
}

/// The outcome of one [`PromqlRollupCache::insert`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Insert {
    /// The payload became the entry of the chunk.
    Stored,
    /// The chunk weighs more than a cache weight can express, so it is not stored.
    ///
    /// A weight is a `u32`, and clamping such a chunk to the largest one would charge
    /// it a few bytes while it holds gigabytes. The read that produced it is served as
    /// usual; only the entry is refused.
    TooLarge,
}

/// Why a [`PromqlRollupCacheConfig`] is unusable.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConfigError {
    /// The cache must be allowed some bytes.
    Bytes,
    /// A chunk must cover at least one millisecond.
    Chunk,
    /// An entry must live at least one millisecond, and no longer than the longest ttl
    /// moka accepts ([`MAX_TTL`]).
    Ttl,
}

impl fmt::Display for ConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Bytes => f.write_str("the cache byte budget must be positive"),
            Self::Chunk => f.write_str("the chunk duration must be positive"),
            Self::Ttl => f.write_str("the ttl must be positive and no longer than 365000 days"),
        }
    }
}

impl std::error::Error for ConfigError {}

/// The longest ttl a moka builder accepts: 365,000 days, a little under 1,000 years.
///
/// moka panics on a longer `time_to_live`, so a configuration is rejected here rather
/// than by starting the cache.
pub const MAX_TTL: Duration = Duration::from_secs(365_000 * 86_400);

/// The bounds a [`PromqlRollupCache`] enforces.
///
/// `tail` is a [`Duration`], so it is non-negative by construction and needs no
/// check; `max_bytes`, `chunk`, and `ttl` all have to be positive, and `ttl` also has
/// to fit what moka's builder accepts ([`MAX_TTL`]).
///
/// `chunk` cannot be resolved into a chunk length here, because the length is the
/// target aligned down to the query's steps and the step belongs to the query, not
/// the cache: planning aligns it, so the cache never bypasses a query merely because
/// the target is not a multiple of its step.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PromqlRollupCacheConfig {
    max_bytes: u64,
    tail: Duration,
    chunk: Duration,
    ttl: Duration,
}

impl PromqlRollupCacheConfig {
    /// The validated configuration of a cache.
    pub fn new(
        max_bytes: u64,
        tail: Duration,
        chunk: Duration,
        ttl: Duration,
    ) -> Result<Self, ConfigError> {
        if max_bytes == 0 {
            return Err(ConfigError::Bytes);
        }
        if chunk.is_zero() {
            return Err(ConfigError::Chunk);
        }
        if ttl.is_zero() || ttl > MAX_TTL {
            return Err(ConfigError::Ttl);
        }
        Ok(Self {
            max_bytes,
            tail,
            chunk,
            ttl,
        })
    }

    /// The bytes resident entries may occupy before eviction.
    pub fn max_bytes(&self) -> u64 {
        self.max_bytes
    }

    /// How close to the wall clock output points stop being cacheable.
    pub fn tail(&self) -> Duration {
        self.tail
    }

    /// The target span of the grid one chunk covers.
    ///
    /// It is a target, not the length used: planning aligns it down to a whole
    /// number of the statement's steps, at least one, so a query at a coarser step
    /// than this target gets one step per chunk.
    pub fn chunk(&self) -> Duration {
        self.chunk
    }

    /// How long an entry is served, counted from the instant it was filled.
    pub fn ttl(&self) -> Duration {
        self.ttl
    }
}

/// A statement planned into the chunk keys a lookup uses, plus the spans no whole chunk of
/// its own covers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlannedChunks {
    span: QuerySpan,
    chunks: Vec<TimeChunkKey>,
    edges: Vec<Edge>,
    tail: Option<TimeChunk>,
}

impl PlannedChunks {
    /// The coverage every span below partitions.
    #[cfg(test)]
    pub fn span(&self) -> QuerySpan {
        self.span
    }

    /// The cacheable chunks of the statement, in time order.
    pub fn chunks(&self) -> &[TimeChunkKey] {
        &self.chunks
    }

    /// The spans that are not whole chunks of the statement, in time order.
    pub fn edges(&self) -> &[Edge] {
        &self.edges
    }

    /// The part of the coverage at or after `now - tail`.
    #[cfg(test)]
    pub fn tail(&self) -> Option<TimeChunk> {
        self.tail
    }
}

/// The result of planning a statement against a cache.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ChunkPlan {
    /// The statement must not use the cache at all.
    Bypass(BypassReason),
    /// The statement's cacheable chunks and the spans to read directly.
    Planned(PlannedChunks),
}

/// The PromQL annotations (warnings and infos) one chunk's read recorded.
///
/// A hit serves the rows of a read that already happened, so it cannot re-run the
/// code that observed what the read saw. Recording those observations beside the
/// rows lets a served chunk report the same warnings and infos a fresh read of it
/// reported, instead of dropping them because the evaluation was skipped.
///
/// Both lists are sorted and deduplicated, exactly as the collector a request
/// reports from keeps them, so replaying them cannot duplicate a message.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CachedAnnotations {
    warnings: Vec<String>,
    infos: Vec<String>,
}

impl CachedAnnotations {
    /// The annotations of one read, sorted and deduplicated.
    pub fn new(mut warnings: Vec<String>, mut infos: Vec<String>) -> Self {
        warnings.sort();
        warnings.dedup();
        infos.sort();
        infos.dedup();
        Self { warnings, infos }
    }

    /// The warnings the read recorded, in order.
    pub fn warnings(&self) -> &[String] {
        &self.warnings
    }

    /// The infos the read recorded, in order.
    pub fn infos(&self) -> &[String] {
        &self.infos
    }

    /// Whether the read recorded nothing.
    pub fn is_empty(&self) -> bool {
        self.warnings.is_empty() && self.infos.is_empty()
    }

    /// The heap bytes these messages hold, which is what an entry is charged for
    /// them.
    ///
    /// The text is the whole cost: the two lists and their pointers are covered by
    /// the per-entry overhead every entry pays.
    fn bytes(&self) -> u64 {
        self.warnings
            .iter()
            .chain(self.infos.iter())
            .map(|message| u64::try_from(message.len()).unwrap_or(u64::MAX))
            .sum()
    }
}

/// One cached chunk: the complete materialized result and the read that made it.
#[derive(Debug, Clone)]
struct Entry {
    payload: Arc<RecordBatches>,
    /// What the read that produced `payload` recorded, served with it.
    annotations: Arc<CachedAnnotations>,
    /// The bytes this entry is charged: its key, its payload, its annotations, and a
    /// fixed overhead.
    weight: u32,
}

impl Entry {
    /// The bytes one entry is charged, or [`None`] when they do not fit a cache weight.
    ///
    /// The key and the annotations count: a chunk whose read recorded a long message,
    /// or one reached by a long selector, costs more to keep than the same rows under
    /// a short key and no message, so eviction stays within the budget the
    /// configuration names.
    fn weigh(
        key: &TimeChunkKey,
        payload: &RecordBatches,
        annotations: &CachedAnnotations,
    ) -> Option<u32> {
        let data: usize = payload
            .iter()
            .map(|batch| batch.buffer_memory_size())
            .sum::<usize>();
        let bytes = u64::try_from(data)
            .unwrap_or(u64::MAX)
            .saturating_add(key.bytes())
            .saturating_add(annotations.bytes())
            .saturating_add(ENTRY_OVERHEAD_BYTES);
        cache_weight(bytes)
    }
}

/// `bytes` as a cache weight, or [`None`] when it is larger than a weight can express.
///
/// Clamping instead would charge a multi-gigabyte chunk a few bytes and let it stay
/// resident however small the budget is.
fn cache_weight(bytes: u64) -> Option<u32> {
    u32::try_from(bytes).ok()
}

/// A bounded, frontend-local, read-through cache of whole PromQL chunks.
///
/// The cache is read-through: [`PromqlRollupCache::lookup`] answers from memory or says
/// why it cannot, and the caller executes storage and calls [`PromqlRollupCache::insert`].
/// Entries leave for three reasons only — they reach
/// [`PromqlRollupCacheConfig::ttl`], moka evicts them once the byte budget is spent, or the
/// reset endpoint empties the cache ([`PromqlRollupCache::clear`]) — so nothing on the
/// request path has to observe the source at all. The cache is a bounded-staleness
/// one: `ttl` is the whole freshness rule, and the reset is its escape hatch.
pub struct PromqlRollupCache {
    config: PromqlRollupCacheConfig,
    entries: Cache<TimeChunkKey, Entry>,
    /// How many lookups were answered from an existing entry.
    #[cfg(any(test, feature = "testing"))]
    hits: AtomicU64,
}

impl PromqlRollupCache {
    /// A cache bounded by `config`.
    pub fn new(config: PromqlRollupCacheConfig) -> Self {
        let entries = Cache::builder()
            .max_capacity(config.max_bytes())
            .time_to_live(config.ttl())
            .weigher(|_key: &TimeChunkKey, entry: &Entry| entry.weight)
            .build();
        Self {
            config,
            entries,
            #[cfg(any(test, feature = "testing"))]
            hits: AtomicU64::new(0),
        }
    }

    /// The configuration this cache enforces.
    pub fn config(&self) -> &PromqlRollupCacheConfig {
        &self.config
    }

    /// How many entries the cache holds once pending maintenance has run.
    ///
    /// The gauges report it after a fill and after a reset, so a request path never
    /// pays for it: a lookup reads at most one entry and never walks the map. Tests
    /// also state with it that a request filled exactly the chunks it read, or that it
    /// filled nothing because it never took the cached path.
    pub fn entry_count(&self) -> u64 {
        self.entries.run_pending_tasks();
        self.entries.entry_count()
    }

    /// The bytes the resident entries are charged once pending maintenance has run:
    /// their weights, summed.
    ///
    /// Like [`Self::entry_count`], it is read when the gauges are updated (after a
    /// fill and after a reset), and never on a lookup, which stays one map read.
    pub fn byte_count(&self) -> u64 {
        self.entries.run_pending_tasks();
        self.entries.weighted_size()
    }

    /// How many lookups this cache has answered from an existing entry.
    ///
    /// Only a served entry advances it: a miss and a fill never do.
    #[cfg(any(test, feature = "testing"))]
    pub fn hit_count(&self) -> u64 {
        self.hits.load(Ordering::SeqCst)
    }

    /// Empties the cache, dropping every entry of every request.
    ///
    /// This is the local reset behind `POST /debug/reset_promql_rollup_cache`; it does not
    /// touch source data or other frontends.
    pub fn clear(&self) {
        self.entries.invalidate_all();
        self.entries.run_pending_tasks();
    }

    /// Plans `stmt` of `identity` into chunk keys and edge spans as of `now`.
    ///
    /// An edge span is served out of the stored chunk that contains it when one can answer
    /// it; the rest is the caller's to send to storage, and their points are never cached.
    pub fn plan(&self, identity: QueryIdentity, stmt: &EvalStmt, now: SystemTime) -> ChunkPlan {
        match plan_chunks(stmt, self.config.tail(), self.config.chunk(), now) {
            Err(reason) => ChunkPlan::Bypass(reason),
            Ok(spans) => {
                let (span, chunks, edges, tail) = spans.into_parts();
                // One allocation for every key of this request: a year of five-minute
                // chunks is a hundred thousand keys, and none of them may copy the query.
                let identity = Arc::new(identity);
                let chunks = chunks
                    .into_iter()
                    .map(|chunk| TimeChunkKey::from_shared(identity.clone(), chunk))
                    .collect();
                let edges = edges
                    .into_iter()
                    .map(|edge| match edge.containing() {
                        Some(chunk) => Edge::FromChunk {
                            key: TimeChunkKey::from_shared(identity.clone(), chunk),
                            span: edge.span(),
                        },
                        None => Edge::Direct {
                            span: edge.span(),
                            reason: edge.reason(),
                        },
                    })
                    .collect();
                ChunkPlan::Planned(PlannedChunks {
                    span,
                    chunks,
                    edges,
                    tail,
                })
            }
        }
    }

    /// Tries to serve `key` from memory.
    ///
    /// An entry that reached [`PromqlRollupCacheConfig::ttl`] is simply absent: moka owns
    /// that clock.
    pub fn lookup(&self, key: &TimeChunkKey) -> Lookup {
        let Some(entry) = self.entries.get(key) else {
            return Lookup::Miss(MissReason::NotFound);
        };
        // The entry is served: nothing else in this cache counts as a hit.
        #[cfg(any(test, feature = "testing"))]
        self.hits.fetch_add(1, Ordering::SeqCst);
        Lookup::Hit {
            payload: entry.payload,
            annotations: entry.annotations,
        }
    }

    /// Stores what a read of `key` produced.
    ///
    /// The chunk is stored as it is: the cache has no notion of a read being
    /// un-publishable, so the caller's insert is the whole decision. The one exception is
    /// a chunk that would weigh more than a cache weight can express
    /// ([`Insert::TooLarge`]), because charging it anything less would let it outlive the
    /// budget.
    pub fn insert(
        &self,
        key: &TimeChunkKey,
        payload: Arc<RecordBatches>,
        annotations: Arc<CachedAnnotations>,
    ) -> Insert {
        let Some(weight) = Entry::weigh(key, &payload, &annotations) else {
            return Insert::TooLarge;
        };
        let entry = Entry {
            weight,
            payload,
            annotations,
        };
        self.entries.insert(key.clone(), entry);
        Insert::Stored
    }
}

#[cfg(test)]
mod tests {
    use std::collections::hash_map::DefaultHasher;
    use std::hash::{Hash, Hasher};
    use std::time::UNIX_EPOCH;

    use datatypes::arrow::datatypes::{DataType as ArrowDataType, Field};
    use promql_parser::parser::parse;

    use super::*;

    /// The hash a schema keys an entry by.
    fn hash_of(schema: &PlanSchema) -> u64 {
        let mut hasher = DefaultHasher::new();
        schema.hash(&mut hasher);
        hasher.finish()
    }

    /// One minute, the step every clock-aligned test uses.
    const STEP_MS: i64 = 60_000;
    /// The fewest steps a chunk of a one-minute grid may hold.
    const CHUNK_STEPS: i64 = MIN_CHUNK_STEPS as i64;
    /// The twenty-step chunk every clock-aligned test plans with.
    const CHUNK_MS: i64 = CHUNK_STEPS * STEP_MS;
    /// The chunk target every test configures: coarser than one step, so the floor is
    /// what decides the width.
    const CHUNK_TARGET: Duration = Duration::from_secs(300);
    /// The same target as the chunk the aligned length comes out at.
    const CHUNK: Duration = Duration::from_millis(CHUNK_MS as u64);
    /// A five-minute-aligned instant, standing in for 10:00.
    const HEAD_MS: i64 = 36_000_000;
    /// A wall clock far enough past every test window that no point is in its tail.
    const LATER_MS: i64 = HEAD_MS + 24 * 3_600_000;
    /// The ttl every test configures.
    const TTL: Duration = Duration::from_secs(3_600);
    /// The id the table every test names resolves to.
    const TABLE_ID: TableId = 1024;
    /// The id a table created under a name another table was dropped from gets.
    const RECREATED_TABLE_ID: TableId = 2048;

    fn at(ms: i64) -> SystemTime {
        let duration = Duration::from_millis(ms.unsigned_abs());
        if ms >= 0 {
            UNIX_EPOCH + duration
        } else {
            UNIX_EPOCH - duration
        }
    }

    /// A statement from `start_ms` to `end_ms` (inclusive), stepping `step_ms`.
    fn stmt_between(expr: &str, start_ms: i64, end_ms: i64, step_ms: i64) -> EvalStmt {
        EvalStmt {
            expr: parse(expr).expect("the expression parses"),
            start: at(start_ms),
            end: at(end_ms),
            interval: Duration::from_millis(step_ms.unsigned_abs()),
            lookback_delta: Duration::from_secs(300),
        }
    }

    /// A statement of `points` points from `start_ms`.
    fn stmt_from(expr: &str, start_ms: i64, points: u64, step_ms: i64) -> EvalStmt {
        let end_ms = start_ms + (points as i64 - 1) * step_ms;
        stmt_between(expr, start_ms, end_ms, step_ms)
    }

    /// The output schema every test's plan produces.
    fn output_schema() -> PlanSchema {
        PlanSchema::of(&ArrowSchema::new(vec![Field::new(
            "greptime_value",
            ArrowDataType::Float64,
            true,
        )]))
    }

    fn identity() -> QueryIdentity {
        QueryIdentity {
            tenant: "greptime".to_string(),
            catalog: "greptime".to_string(),
            schema: "public".to_string(),
            query: "rate(http_requests_total[5m])".to_string(),
            source_table: "http_requests_total".to_string(),
            table_id: TABLE_ID,
            step_ms: STEP_MS,
            lookback_ms: 300_000,
            route: QueryRoute::Legacy,
            output_schema: output_schema(),
            alias: None,
            read_preference: None,
        }
    }

    /// The key of chunk `index` after [`HEAD_MS`], so `-1` ends where the first starts.
    fn chunk_key_at(index: i64) -> TimeChunkKey {
        let start = HEAD_MS + index * CHUNK_MS;
        TimeChunkKey::new(identity(), TimeChunk::new(start, start + CHUNK_MS))
    }

    fn payload() -> Arc<RecordBatches> {
        Arc::new(RecordBatches::empty())
    }

    fn config() -> PromqlRollupCacheConfig {
        config_targeting(CHUNK_TARGET)
    }

    /// The test configuration with `chunk` as its target chunk duration.
    fn config_targeting(chunk: Duration) -> PromqlRollupCacheConfig {
        PromqlRollupCacheConfig::new(1 << 20, Duration::ZERO, chunk, TTL)
            .expect("the test configuration is valid")
    }

    fn cache() -> PromqlRollupCache {
        PromqlRollupCache::new(config())
    }

    /// A cache whose target chunk is `chunk`, everything else as [`config`] has it.
    fn cache_targeting(chunk: Duration) -> PromqlRollupCache {
        PromqlRollupCache::new(config_targeting(chunk))
    }

    fn planned(
        cache: &PromqlRollupCache,
        stmt: &EvalStmt,
        now: SystemTime,
    ) -> (QuerySpan, Vec<TimeChunk>, Vec<Edge>, Option<TimeChunk>) {
        planned_for(identity(), cache, stmt, now)
    }

    #[allow(clippy::type_complexity)]
    fn planned_for(
        identity: QueryIdentity,
        cache: &PromqlRollupCache,
        stmt: &EvalStmt,
        now: SystemTime,
    ) -> (QuerySpan, Vec<TimeChunk>, Vec<Edge>, Option<TimeChunk>) {
        match cache.plan(identity, stmt, now) {
            ChunkPlan::Planned(planned) => (
                planned.span(),
                planned.chunks().iter().map(|key| key.chunk()).collect(),
                planned.edges().to_vec(),
                planned.tail(),
            ),
            ChunkPlan::Bypass(reason) => panic!("the statement should plan: {reason}"),
        }
    }

    /// Every span a plan returns, in time order, must partition the coverage exactly
    /// once, and an edge span served out of a chunk must lie inside it.
    fn assert_partition(span: QuerySpan, chunks: &[TimeChunk], edges: &[Edge]) {
        for edge in edges {
            if let Some(key) = edge.containing() {
                let chunk = key.chunk();
                assert!(
                    chunk.start_ms() <= edge.span().start_ms()
                        && edge.span().end_ms() <= chunk.end_ms(),
                    "{edge:?} is not inside the chunk it names: {chunk:?}"
                );
            }
        }
        let mut spans: Vec<TimeChunk> = chunks
            .iter()
            .copied()
            .chain(edges.iter().map(|edge| edge.span()))
            .collect();
        spans.sort_by_key(|span| span.start_ms());
        assert_eq!(
            spans.first().map(|span| span.start_ms()),
            Some(span.start_ms())
        );
        let mut previous_end = span.start_ms();
        for chunk in &spans {
            assert_eq!(
                chunk.start_ms(),
                previous_end,
                "gap or overlap at {chunk:?}"
            );
            assert!(chunk.start_ms() < chunk.end_ms(), "empty span {chunk:?}");
            previous_end = chunk.end_ms();
        }
        assert!(
            previous_end > span.end_ms(),
            "the last span must reach past the last point of {span:?}"
        );
    }

    #[test]
    fn a_sliding_window_reuses_every_interior_chunk() {
        let cache = cache();
        // Forty points one minute apart cover two whole chunks of twenty steps each.
        let first = stmt_from("rate(http_requests_total[5m])", HEAD_MS, 40, STEP_MS);
        let (_, chunks, direct, _) = planned(&cache, &first, at(LATER_MS));
        assert_eq!(
            chunks,
            vec![
                TimeChunk::new(HEAD_MS, HEAD_MS + CHUNK_MS),
                TimeChunk::new(HEAD_MS + CHUNK_MS, HEAD_MS + 2 * CHUNK_MS),
            ]
        );
        assert!(direct.is_empty());

        // Sliding the window by one chunk keeps both chunks and moves the coverage.
        let second = stmt_from(
            "rate(http_requests_total[5m])",
            HEAD_MS + CHUNK_MS,
            40,
            STEP_MS,
        );
        let (_, chunks, _, _) = planned(&cache, &second, at(LATER_MS));
        assert_eq!(
            chunks,
            vec![
                TimeChunk::new(HEAD_MS + CHUNK_MS, HEAD_MS + 2 * CHUNK_MS),
                TimeChunk::new(HEAD_MS + 2 * CHUNK_MS, HEAD_MS + 3 * CHUNK_MS),
            ]
        );
    }

    #[test]
    fn an_edge_span_is_keyed_by_the_chunk_that_contains_it() {
        let cache = cache();
        // Forty-two points one step into a canonical chunk: one whole chunk in the middle,
        // a partial head before it and a partial tail after it.
        let stmt = stmt_from(
            "rate(http_requests_total[5m])",
            HEAD_MS + STEP_MS,
            42,
            STEP_MS,
        );
        let (span, chunks, edges, tail) = planned(&cache, &stmt, at(LATER_MS));
        assert_partition(span, &chunks, &edges);
        assert_eq!(tail, None);
        assert_eq!(
            chunks,
            vec![TimeChunk::new(HEAD_MS + CHUNK_MS, HEAD_MS + 2 * CHUNK_MS)]
        );

        let head = edges.first().expect("the request has a head edge");
        assert_eq!(
            Some(TimeChunk::new(HEAD_MS, HEAD_MS + CHUNK_MS)),
            head.containing().map(|key| key.chunk()),
            "the head edge is keyed by the chunk before the first whole one"
        );
        assert_eq!(
            TimeChunk::new(HEAD_MS + STEP_MS, HEAD_MS + CHUNK_MS),
            head.span()
        );

        let last = edges.last().expect("the request has a tail edge");
        assert_eq!(
            Some(TimeChunk::new(
                HEAD_MS + 2 * CHUNK_MS,
                HEAD_MS + 3 * CHUNK_MS
            )),
            last.containing().map(|key| key.chunk()),
            "the tail edge is keyed by the chunk after the last whole one"
        );
        assert_eq!(
            TimeChunk::new(HEAD_MS + 2 * CHUNK_MS, HEAD_MS + 2 * CHUNK_MS + 3 * STEP_MS),
            last.span()
        );

        // A span whose containing chunk starts before the epoch is read as it is: the chunk
        // is not one the cache may hold, however old its points are.
        let pre_epoch = stmt_from("rate(http_requests_total[5m])", -STEP_MS, 42, STEP_MS);
        let (span, chunks, edges, _) = planned(&cache, &pre_epoch, at(LATER_MS));
        assert_partition(span, &chunks, &edges);
        assert_eq!(
            TimeChunk::new(-STEP_MS, 0),
            edges.first().expect("the request has a head edge").span()
        );
        assert!(
            edges
                .first()
                .is_some_and(|edge| edge.containing().is_none()),
            "the chunk that holds the head edge reaches before the epoch"
        );
    }

    #[test]
    fn a_plan_keys_every_one_of_its_chunks_with_one_identity() {
        let cache = cache();
        // Two chunks stand in for the hundred thousand a year of twenty-step ones would
        // make: one allocation is the whole claim.
        let stmt = stmt_from("rate(http_requests_total[5m])", HEAD_MS, 40, STEP_MS);
        let ChunkPlan::Planned(planned) = cache.plan(identity(), &stmt, at(LATER_MS)) else {
            panic!("the statement should plan");
        };
        let chunks = planned.chunks();
        assert_eq!(chunks.len(), 2);
        // `plan` drops the reference it made the keys with, so one count per key is a
        // single shared allocation; a copy per key would count one for each.
        assert!(
            chunks
                .iter()
                .all(|key| key.identity_share_count() == chunks.len()),
            "every key of a plan must share one identity allocation"
        );
    }

    #[test]
    fn the_tail_is_measured_from_now_not_from_the_query_end() {
        let cache = cache();
        let stmt = stmt_from("rate(http_requests_total[5m])", HEAD_MS, 40, STEP_MS);
        // A wall clock inside the statement's own coverage puts the last points in the
        // tail even though the query asks for them.
        let now_ms = HEAD_MS + CHUNK_MS;
        let (span, chunks, direct, tail) = planned(&cache, &stmt, at(now_ms));
        assert_partition(span, &chunks, &direct);
        assert_eq!(chunks.len(), 1);
        assert!(tail.is_some_and(|tail| tail.end_ms() > now_ms));
        assert!(
            direct
                .iter()
                .any(|span| span.reason() == DirectReason::Tail),
            "the points at or after the cutoff are direct: {direct:?}"
        );
    }

    #[test]
    fn a_step_without_whole_milliseconds_is_not_plannable() {
        // The step is a key dimension rather than something planning cross-checks,
        // because the identity is built from the statement it keys. A step that has no
        // whole millisecond is the one case the two could disagree on, and the grid
        // refuses it before a key is made.
        let cache = cache();
        let mut stmt = stmt_from("rate(http_requests_total[5m])", HEAD_MS, 10, STEP_MS);
        stmt.interval = Duration::from_micros(500);
        assert_eq!(
            cache.plan(identity(), &stmt, at(LATER_MS)),
            ChunkPlan::Bypass(BypassReason::InvalidSpan)
        );
    }

    #[test]
    fn a_target_chunk_is_aligned_down_to_whole_steps() {
        // 90 seconds against a 60-second step is one step, not one and a half: the query
        // plans instead of bypassing, and every chunk is the twenty-step floor.
        let cache = cache_targeting(Duration::from_secs(90));
        let stmt = stmt_from("rate(http_requests_total[5m])", HEAD_MS, 40, STEP_MS);
        let (span, chunks, direct, _) = planned(&cache, &stmt, at(LATER_MS));
        assert_partition(span, &chunks, &direct);
        assert!(direct.is_empty());
        assert_eq!(2, chunks.len());
        assert!(
            chunks
                .iter()
                .all(|chunk| chunk.end_ms() - chunk.start_ms() == CHUNK_MS),
            "every chunk is the floor: {chunks:?}"
        );
        assert_eq!(
            chunks.first(),
            Some(&TimeChunk::new(HEAD_MS, HEAD_MS + CHUNK_MS))
        );

        // A sliding window therefore keeps the same canonical bounds: one step later,
        // the interior chunks are the very same spans.
        let slid = stmt_from(
            "rate(http_requests_total[5m])",
            HEAD_MS + STEP_MS,
            40,
            STEP_MS,
        );
        let (_, slid_chunks, _, _) = planned(&cache, &slid, at(LATER_MS));
        assert_eq!(&chunks[1..], &slid_chunks[..chunks.len() - 1]);

        // A 5m target against a 2m step is above the floor: twenty steps of two minutes
        // make 40m chunks.
        let two_min = 2 * STEP_MS;
        let cache = cache_targeting(CHUNK_TARGET);
        let stmt = stmt_from("rate(http_requests_total[5m])", HEAD_MS, 40, two_min);
        let (span, chunks, direct, _) = planned_for(
            QueryIdentity {
                step_ms: two_min,
                ..identity()
            },
            &cache,
            &stmt,
            at(LATER_MS),
        );
        assert_partition(span, &chunks, &direct);
        assert!(direct.is_empty());
        assert_eq!(
            chunks,
            vec![
                TimeChunk::new(HEAD_MS, HEAD_MS + CHUNK_STEPS * two_min),
                TimeChunk::new(
                    HEAD_MS + CHUNK_STEPS * two_min,
                    HEAD_MS + 2 * CHUNK_STEPS * two_min
                ),
            ]
        );
    }

    #[test]
    fn a_chunk_is_at_least_the_minimum_steps_wide() {
        // A five-minute target against a ten-minute step cannot hold even one step, so
        // the floor decides the width rather than the target.
        assert_eq!(
            Ok(MIN_CHUNK_STEPS),
            chunk_steps(Duration::from_secs(300), 600_000)
        );
        // Fifteen seconds divide the same target into exactly the floor: the floor does
        // not change a chunk it agrees with.
        assert_eq!(
            Ok(MIN_CHUNK_STEPS),
            chunk_steps(Duration::from_secs(300), 15_000)
        );
        // Above the floor, the target is still aligned down to whole steps.
        assert_eq!(Ok(30), chunk_steps(Duration::from_secs(300), 10_000));
    }

    #[test]
    fn a_coarse_step_chunks_by_points_not_by_range() {
        // Seven days at ten-minute steps is a thousand and eight points. One chunk per
        // point would key all of them separately; twenty steps per chunk leaves fifty
        // chunks and an eight-point remainder.
        let cache = cache_targeting(CHUNK_TARGET);
        let ten_min = 600_000;
        let stmt = stmt_between(
            "rate(http_requests_total[5m])",
            HEAD_MS,
            HEAD_MS + 1007 * ten_min,
            ten_min,
        );
        let (span, chunks, direct, _) = planned_for(
            QueryIdentity {
                step_ms: ten_min,
                ..identity()
            },
            &cache,
            &stmt,
            at(HEAD_MS + 8 * 24 * 3_600_000),
        );
        assert_partition(span, &chunks, &direct);
        assert_eq!(50, chunks.len());
        assert!(
            chunks
                .iter()
                .all(|chunk| chunk.end_ms() - chunk.start_ms() == MIN_CHUNK_STEPS as i64 * ten_min),
            "every chunk is the floor: {chunks:?}"
        );
        // The points that did not fill a whole chunk are read directly.
        assert_eq!(
            8,
            direct
                .iter()
                .map(|span| (span.span().end_ms() - span.span().start_ms()) / ten_min)
                .sum::<i64>()
        );
    }

    #[test]
    fn a_small_step_keeps_its_chunking() {
        // Fifteen-second steps divide the five-minute target into exactly twenty steps,
        // so six hours is still the seventy-two chunks it was before the floor.
        let cache = cache_targeting(CHUNK_TARGET);
        let stmt = stmt_between(
            "rate(http_requests_total[5m])",
            HEAD_MS,
            HEAD_MS + 1440 * 15_000,
            15_000,
        );
        let (span, chunks, direct, _) = planned_for(
            QueryIdentity {
                step_ms: 15_000,
                ..identity()
            },
            &cache,
            &stmt,
            at(LATER_MS),
        );
        assert_partition(span, &chunks, &direct);
        assert_eq!(72, chunks.len());
        assert!(
            chunks
                .iter()
                .all(|chunk| chunk.end_ms() - chunk.start_ms() == 300_000),
            "every chunk is the five-minute target: {chunks:?}"
        );
    }

    #[test]
    fn a_target_coarser_than_the_step_chunks_the_minimum_steps() {
        // A 1m target against a 2m step cannot hold even one step, so planning keeps the
        // floor rather than an empty or one-point chunk.
        let two_min = 2 * STEP_MS;
        let cache = cache_targeting(Duration::from_secs(60));
        let stmt = stmt_from("rate(http_requests_total[5m])", HEAD_MS, 20, two_min);
        let (span, chunks, direct, _) = planned_for(
            QueryIdentity {
                step_ms: two_min,
                ..identity()
            },
            &cache,
            &stmt,
            at(LATER_MS),
        );
        assert_partition(span, &chunks, &direct);
        assert!(direct.is_empty());
        assert_eq!(
            chunks,
            vec![TimeChunk::new(HEAD_MS, HEAD_MS + CHUNK_STEPS * two_min)]
        );
    }

    #[test]
    fn a_non_windowable_expression_bypasses_the_cache() {
        let cache = cache();
        let stmt = stmt_from("http_requests_total + other_metric", HEAD_MS, 10, STEP_MS);
        assert_eq!(
            cache.plan(identity(), &stmt, at(LATER_MS)),
            ChunkPlan::Bypass(BypassReason::NotWindowable)
        );
    }

    #[test]
    fn an_identity_prints_its_context_but_never_its_query_text() {
        let printed = format!("{:?}", identity());
        assert!(printed.contains("greptime"));
        assert!(printed.contains("public"));
        assert!(!printed.contains("http_requests_total"));
        assert!(printed.contains(REDACTED_QUERY));
        assert!(
            printed.contains(&TABLE_ID.to_string()),
            "the table id is part of the key, so it is printed: {printed}"
        );
    }

    #[test]
    fn a_chunk_is_never_served_to_another_table_of_the_same_name() {
        let cache = cache();
        let key = chunk_key_at(0);
        assert_eq!(
            cache.insert(&key, payload(), Arc::default()),
            Insert::Stored
        );

        // Dropping the table and creating it again under the same name leaves the
        // request otherwise identical and changes only the id the name resolves to.
        let recreated = TimeChunkKey::new(
            QueryIdentity {
                table_id: RECREATED_TABLE_ID,
                ..identity()
            },
            key.chunk(),
        );
        assert_eq!(cache.lookup(&recreated), Lookup::Miss(MissReason::NotFound));
        assert_eq!(
            cache.entry_count(),
            1,
            "the chunk of the table that still exists is untouched"
        );
    }

    #[test]
    fn a_chunk_of_another_output_schema_is_another_entry() {
        let cache = cache();
        let key = chunk_key_at(0);
        assert_eq!(
            cache.insert(&key, payload(), Arc::default()),
            Insert::Stored
        );

        // The metric engine alters a table in place when a new label appears: the name,
        // the id it resolves to, and every other dimension stay the same, and only the
        // shape of the rows changes, so a chunk of the table before the ALTER must not
        // answer the request after it.
        let altered = TimeChunkKey::new(
            QueryIdentity {
                output_schema: PlanSchema::of(&ArrowSchema::new(vec![
                    Field::new("greptime_value", ArrowDataType::Float64, true),
                    Field::new("host", ArrowDataType::Utf8, true),
                ])),
                ..identity()
            },
            key.chunk(),
        );
        assert_eq!(cache.lookup(&altered), Lookup::Miss(MissReason::NotFound));
        // ... while the shape that filled it is served.
        assert!(matches!(cache.lookup(&key), Lookup::Hit { .. }));
        assert_eq!(cache.entry_count(), 1);
    }

    #[test]
    fn a_schemas_metadata_order_does_not_split_its_identity() {
        // The same metadata inserted in another order is one schema: arrow's `Eq` and
        // `Hash` both read a metadata map's keys sorted, so neither the order the map
        // iterates in nor the order it was built in can key one shape twice.
        let schema = |entries: [(&str, &str); 2]| {
            let metadata = entries
                .into_iter()
                .map(|(key, value)| (key.to_string(), value.to_string()))
                .collect::<HashMap<_, _>>();
            PlanSchema::of(&ArrowSchema::new(vec![
                Field::new("greptime_value", ArrowDataType::Float64, true).with_metadata(metadata),
            ]))
        };
        let first = schema([("unit", "seconds"), ("kind", "gauge")]);
        let second = schema([("kind", "gauge"), ("unit", "seconds")]);
        assert_eq!(first, second);
        assert_eq!(hash_of(&first), hash_of(&second));
    }

    #[test]
    fn a_missed_chunk_is_filled_and_then_hit() {
        let cache = cache();
        let key = chunk_key_at(0);
        assert_eq!(cache.lookup(&key), Lookup::Miss(MissReason::NotFound));
        assert_eq!(
            cache.insert(&key, payload(), Arc::default()),
            Insert::Stored
        );
        assert!(matches!(cache.lookup(&key), Lookup::Hit { .. }));
        assert_eq!(cache.hit_count(), 1);
        assert_eq!(cache.entry_count(), 1);
    }

    #[tokio::test]
    async fn an_entry_older_than_the_ttl_never_serves() {
        // A ttl short enough to wait out: the age moka counts is the cache's whole
        // freshness rule, so an entry leaves by reaching it and for no other reason.
        let config =
            PromqlRollupCacheConfig::new(1 << 20, Duration::ZERO, CHUNK, Duration::from_millis(50))
                .expect("the test configuration is valid");
        let cache = PromqlRollupCache::new(config);
        let key = chunk_key_at(0);
        assert_eq!(
            cache.insert(&key, payload(), Arc::default()),
            Insert::Stored
        );
        assert!(matches!(cache.lookup(&key), Lookup::Hit { .. }));

        tokio::time::sleep(Duration::from_millis(200)).await;

        // Past the ttl nothing is served, even though nothing else happened: the age
        // alone decides.
        assert_eq!(cache.lookup(&key), Lookup::Miss(MissReason::NotFound));
    }

    #[test]
    fn the_byte_budget_bounds_the_entries() {
        // An empty result costs its key and the fixed overhead, so a budget of two of
        // them holds two.
        let per_entry = u64::from(
            Entry::weigh(&chunk_key_at(0), &payload(), &CachedAnnotations::default())
                .expect("the test entry fits a weight"),
        );
        let tiny = PromqlRollupCacheConfig::new(per_entry * 2, Duration::ZERO, CHUNK, TTL)
            .expect("the test configuration is valid");
        let cache = PromqlRollupCache::new(tiny);
        for index in 0..6 {
            let key = chunk_key_at(index);
            cache.insert(&key, payload(), Arc::default());
        }
        assert_eq!(cache.entry_count(), 2);
    }

    #[test]
    fn a_long_key_is_charged_to_the_entry_that_holds_it() {
        // An empty result holds no payload bytes, so its key is what it costs: a long
        // selector returning nothing must not be charged like a short one.
        let short = chunk_key_at(0);
        let selector = format!(
            "rate(http_requests_total{{code=\"{}\"}}[5m])",
            "5".repeat(200)
        );
        let long = TimeChunkKey::new(
            QueryIdentity {
                query: selector.clone(),
                ..identity()
            },
            short.chunk(),
        );
        let empty = payload();
        let annotations = CachedAnnotations::default();

        let short_weight = u64::from(
            Entry::weigh(&short, &empty, &annotations).expect("the short key fits a weight"),
        );
        let long_weight = u64::from(
            Entry::weigh(&long, &empty, &annotations).expect("the long key fits a weight"),
        );
        assert_eq!(short_weight, ENTRY_OVERHEAD_BYTES + short.bytes());
        assert_eq!(
            long_weight - short_weight,
            u64::try_from(selector.len() - identity().query.len()).unwrap(),
            "the entry is charged every byte the key's text holds"
        );
    }

    #[test]
    fn a_chunk_too_large_for_a_weight_is_never_stored() {
        // A weight is a `u32`: a chunk that does not fit one must be refused rather than
        // clamped, which would charge it a few bytes and let it stay resident.
        assert_eq!(Some(42), cache_weight(42));
        assert_eq!(Some(u32::MAX), cache_weight(u64::from(u32::MAX)));
        assert_eq!(None, cache_weight(u64::from(u32::MAX) + 1));
        assert_eq!(None, cache_weight(u64::MAX));
    }

    #[test]
    fn configuration_validation_rejects_disabled_bounds() {
        assert_eq!(
            PromqlRollupCacheConfig::new(0, Duration::ZERO, CHUNK, TTL),
            Err(ConfigError::Bytes)
        );
        assert_eq!(
            PromqlRollupCacheConfig::new(1 << 20, Duration::ZERO, Duration::ZERO, TTL),
            Err(ConfigError::Chunk)
        );
        assert_eq!(
            PromqlRollupCacheConfig::new(1 << 20, Duration::ZERO, CHUNK, Duration::ZERO),
            Err(ConfigError::Ttl)
        );
        // A zero tail is a valid configuration: it caches every point the query asks
        // for, which is what a test that runs at wall-clock time wants.
        assert!(PromqlRollupCacheConfig::new(1 << 20, Duration::ZERO, CHUNK, TTL).is_ok());
        // The longest ttl moka accepts is valid, and a millisecond more is not: a longer
        // one would panic the builder instead of failing here.
        assert!(PromqlRollupCacheConfig::new(1 << 20, Duration::ZERO, CHUNK, MAX_TTL).is_ok());
        assert_eq!(
            PromqlRollupCacheConfig::new(
                1 << 20,
                Duration::ZERO,
                CHUNK,
                MAX_TTL + Duration::from_millis(1)
            ),
            Err(ConfigError::Ttl)
        );
    }
}
