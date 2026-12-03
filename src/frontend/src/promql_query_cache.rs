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
//! cached; the partial edges and the tail are [`DirectSpan`]s.
//!
//! Freshness is probed, not timed: a background refresher reads every active source
//! table's per-region sequence once per `refresh_interval` and drops the chunks whose
//! input the new rows reach, so a late or backfilled write reaches a served chunk
//! within one round. `max_age` is only the last-resort backstop behind that probe — a
//! chunk older than it is not served whatever the probe says — and a table no round
//! has proved yet is never served at all. Entries are weighted by payload, annotation
//! and key bytes against `max_bytes`.

use std::collections::{BTreeMap, HashMap};
use std::fmt;
#[cfg(any(test, feature = "testing"))]
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime};

use common_recordbatch::RecordBatches;
use common_telemetry::debug;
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

/// How long a source table stays active after the last request admitted for it.
///
/// A table is only refreshed while requests keep reading it: one that no request
/// has admitted for this long stops being probed and its entries are dropped, so a
/// frontend that once saw many tables does not probe them forever. The next request
/// for it registers it again and bypasses until a background round proves it.
const IDLE_TABLE_TIMEOUT: Duration = Duration::from_secs(600);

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

/// One catalog table a request reads, as the cache registers it for the refresher.
///
/// It is what the cache registers a table under and what invalidation matches on:
/// a bare table name would let a dirty `public.cpu` invalidate another schema's
/// `cpu`, so every comparison uses all three parts. The id is part of it too,
/// because a table rebuilt under its own name is another table: what a round proved
/// about the old incarnation says nothing about the new one.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct SourceTable {
    catalog: String,
    schema: String,
    table: String,
    table_id: TableId,
}

impl SourceTable {
    /// The table `catalog.schema.table` with id `table_id`.
    pub fn new(
        catalog: impl Into<String>,
        schema: impl Into<String>,
        table: impl Into<String>,
        table_id: TableId,
    ) -> Self {
        Self {
            catalog: catalog.into(),
            schema: schema.into(),
            table: table.into(),
            table_id,
        }
    }

    /// The catalog the table lives in.
    pub fn catalog(&self) -> &str {
        &self.catalog
    }

    /// The schema the table lives in.
    pub fn schema(&self) -> &str {
        &self.schema
    }

    /// The table name, without its catalog or schema.
    pub fn table(&self) -> &str {
        &self.table
    }

    /// The id of this table incarnation.
    pub fn table_id(&self) -> TableId {
        self.table_id
    }

    /// Whether `identity` reads this table.
    fn owns(&self, identity: &QueryIdentity) -> bool {
        identity.catalog == self.catalog
            && identity.schema == self.schema
            && identity.source_table == self.table
            && identity.table_id == self.table_id
    }
}

impl From<&QueryIdentity> for SourceTable {
    fn from(identity: &QueryIdentity) -> Self {
        Self::new(
            identity.catalog.clone(),
            identity.schema.clone(),
            identity.source_table.clone(),
            identity.table_id,
        )
    }
}

impl fmt::Display for SourceTable {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}.{}.{}", self.catalog, self.schema, self.table)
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

    /// Whether the span holds no millisecond at all.
    pub fn is_empty(&self) -> bool {
        self.start_ms >= self.end_ms
    }
}

/// Whether the read `current` may replace a payload the read `resident` produced.
///
/// The two have to report the same regions: a read that touched fewer cannot be shown to
/// describe the same data, so it replaces nothing. Then `current` has to be at least as far
/// everywhere and strictly further in at least one region — a read of the same sequence says
/// nothing new about the source. An entry past the last-resort age backstop is the exception:
/// refreshing it is worth a read of the same sequence, because nothing else would ever replace
/// it.
fn may_replace(
    current: &BTreeMap<u64, u64>,
    resident: &BTreeMap<u64, u64>,
    resident_expired: bool,
) -> bool {
    if current.len() != resident.len()
        || resident.keys().any(|region| !current.contains_key(region))
    {
        return false;
    }
    let mut further = false;
    for (region, previous) in resident {
        let now = current[region];
        if now < *previous {
            return false;
        }
        further |= now > *previous;
    }
    further || resident_expired
}

/// Whether the read `read_through` covers the `committed` cursors of a table.
///
/// The read has to report exactly the regions the committed cursors name — the same key set,
/// neither a subset nor a superset — and be at least as far in every one of them: a read that
/// opened exactly at a committed sequence saw everything that sequence described, so equality
/// is enough. A different set of regions is not a comparison at all: a read that saw fewer
/// regions cannot be shown to describe the same data, and one that saw more may have read
/// regions this table never committed.
///
/// Empty cursors are the cold case: a table with no proved domain cannot publish, so a read
/// that reports anything at all is the most this helper can ask for. It is a documentation of
/// the last line of defence rather than a path a publication takes, since a table with no
/// cursors is never ready.
fn covers(committed: &BTreeMap<u64, u64>, read_through: &BTreeMap<u64, u64>) -> bool {
    if committed.is_empty() {
        return !read_through.is_empty();
    }
    read_through.len() == committed.len()
        && committed.iter().all(|(region, sequence)| {
            read_through
                .get(region)
                .is_some_and(|read| read >= sequence)
        })
}

/// How one round's `high` vector relates to the cursors a table committed.
///
/// The two vectors describe regions, so they can only be compared when they name the same
/// ones. A route that gained or lost a region changes the keys, and a vector has to be
/// renamed rather than merged: a region the table no longer has would keep a bound of
/// another route, and a region it gained would hide behind the others' progress.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Domain {
    /// The table has committed no cursors yet, so the round is its baseline.
    Baseline,
    /// The round names the committed regions and none of them went back.
    Same,
    /// The round names another set of regions: the route moved.
    Rekeyed,
    /// The round names the committed regions but one of them went back, so it is not a
    /// later round of this table at all.
    Regressed,
}

/// The [`Domain`] a round's `high` vector sits in, seen from the committed `cursors`.
fn domain_of(committed: &BTreeMap<u64, u64>, high: &BTreeMap<u64, u64>) -> Domain {
    if committed.is_empty() {
        return Domain::Baseline;
    }
    // Equal lengths and a subset of the committed keys is the same key set.
    if committed.len() != high.len() || committed.keys().any(|region| !high.contains_key(region)) {
        return Domain::Rekeyed;
    }
    if committed
        .iter()
        .any(|(region, cursor)| high[region] < *cursor)
    {
        return Domain::Regressed;
    }
    Domain::Same
}

/// Whether `left` and `right` share at least one millisecond.
///
/// Both spans are half-open, so a span ending where the other starts does not
/// overlap it, and an empty span overlaps nothing.
fn overlaps(left: TimeChunk, right: TimeChunk) -> bool {
    !left.is_empty()
        && !right.is_empty()
        && left.start_ms() < right.end_ms()
        && right.start_ms() < left.end_ms()
}

/// Why a span must be executed without the cache.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DirectReason {
    /// A partial chunk at one end of the request, or the gaps around the cacheable
    /// chunks. Its points are cacheable in principle but this request does not
    /// cover a whole canonical chunk there.
    Edge,
    /// Points at or after `now - tail`, which may still be receiving data.
    Tail,
}

/// A span the caller must execute directly, and why.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DirectSpan {
    span: TimeChunk,
    reason: DirectReason,
}

impl DirectSpan {
    /// The span to execute without the cache.
    pub fn span(&self) -> TimeChunk {
        self.span
    }

    /// Why the span is not cacheable.
    #[cfg(test)]
    pub fn reason(&self) -> DirectReason {
        self.reason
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

    /// The request identity the chunk belongs to.
    pub fn identity(&self) -> &QueryIdentity {
        &self.identity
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
    /// The chunk belongs to another table than the one the request was admitted for, so
    /// the cache answers nothing rather than another table's rows.
    ForeignTable,
}

impl fmt::Display for BypassReason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NotWindowable => f.write_str("the expression is not windowable"),
            Self::InvalidSpan => f.write_str("the statement cannot be split into chunks"),
            Self::Overflow => f.write_str("a chunk bound overflows the time grid"),
            Self::ForeignTable => f.write_str("the chunk belongs to another source table"),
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

/// The cacheable chunks and the direct spans of one statement.
///
/// The chunks and the direct spans partition the requested coverage exactly once
/// each, in increasing order of time: the direct spans are disjoint, and together
/// with the chunks they leave neither a gap nor an overlap.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChunkSpans {
    span: QuerySpan,
    chunks: Vec<TimeChunk>,
    direct: Vec<DirectSpan>,
    tail: Option<TimeChunk>,
}

impl ChunkSpans {
    /// The coverage, chunks, direct spans, and tail.
    pub fn into_parts(
        self,
    ) -> (
        QuerySpan,
        Vec<TimeChunk>,
        Vec<DirectSpan>,
        Option<TimeChunk>,
    ) {
        (self.span, self.chunks, self.direct, self.tail)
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
/// - everything else — the partial chunks at either end and the whole tail — is
///   returned as [`DirectSpan`]s, because a partial chunk must never be keyed as a
///   full one.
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
    let mut direct = Vec::new();
    let head_tail = push_direct_region(&grid, &mut direct, 0, head_end, tail_start)?;
    let last_tail = push_direct_region(&grid, &mut direct, tail_from, points, tail_start)?;
    // Merging folds a region's tail part into the edge span before it, and the merged span
    // keeps the edge reason, so the tail is the one the region reported instead of the one
    // a scan of reasons would find.
    let tail = head_tail.or(last_tail);

    Ok(ChunkSpans {
        span,
        chunks,
        direct,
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

/// Appends the direct spans that the grid indexes `[from, to)` split into at
/// `tail_start`, answering the tail part it covers.
fn push_direct_region(
    grid: &WindowGrid,
    direct: &mut Vec<DirectSpan>,
    from: u64,
    to: u64,
    tail_start: u64,
) -> Result<Option<TimeChunk>, BypassReason> {
    let tail_from = from.max(tail_start).min(to);
    push_direct_span(grid, direct, from, tail_from, DirectReason::Edge)?;
    if tail_from >= to {
        return Ok(None);
    }
    push_direct_span(grid, direct, tail_from, to, DirectReason::Tail)?;
    Ok(Some(TimeChunk::new(
        grid.point_ms(tail_from)?,
        grid.point_ms(to)?,
    )))
}

/// Appends one direct span, merging it into the previous one when they are contiguous.
///
/// A merged span keeps the reason of its first part, so a span that an edge and a tail
/// part both cover reads as the edge it starts with: both are read the same way.
fn push_direct_span(
    grid: &WindowGrid,
    direct: &mut Vec<DirectSpan>,
    from: u64,
    to: u64,
    reason: DirectReason,
) -> Result<(), BypassReason> {
    if from >= to {
        return Ok(());
    }
    let start_ms = grid.point_ms(from)?;
    let end_ms = grid.point_ms(to)?;
    if let Some(last) = direct.last_mut()
        && last.span.end_ms() == start_ms
    {
        last.span = TimeChunk::new(last.span.start_ms(), end_ms);
        return Ok(());
    }
    direct.push(DirectSpan {
        span: TimeChunk::new(start_ms, end_ms),
        reason,
    });
    Ok(())
}

/// Why a lookup misses.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MissReason {
    /// No entry holds this chunk.
    NotFound,
    /// The entry was filled longer ago than the last-resort age backstop allows.
    ///
    /// This is an age miss, not a freshness miss: freshness is the background rounds'
    /// job, and an entry only reaches this age when what the sequence probe cannot
    /// describe — or the refresher itself — left it resident.
    Expired {
        /// How long ago the fill captured its read.
        age: Duration,
    },
    /// No background round has proved the table since it was registered, so nothing
    /// of it may be served.
    TableNotProved,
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
    /// The chunk must not go through the cache at all.
    Bypass(BypassReason),
}

/// The outcome of one [`PromqlRollupCache::insert`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Insert {
    /// The payload became the entry of the chunk.
    Stored,
    /// The fill was not published: the key does not belong to the admitted table, the table
    /// is not proved any more, it was restarted or forgotten after the request was admitted, or
    /// the read did not cover the committed cursors, so the payload may answer with data
    /// nothing vouches for.
    Rejected,
    /// The chunk weighs more than a cache weight can express, so it is not stored.
    ///
    /// A weight is a `u32`, and clamping such a chunk to the largest one would charge
    /// it a few bytes while it holds gigabytes. The read that produced it is served as
    /// usual; only the entry is refused.
    TooLarge,
}

/// What one background probe round of a source table found changed.
///
/// The probe reports the timestamp spans of the rows written after the round's
/// cursors, but a sequence can also advance without leaving a timestamp behind (a
/// DELETE whose row the ordinary scan no longer returns). The three answers keep
/// those cases apart, because "nothing changed" must not evict and "something
/// changed somewhere" must.
///
/// It is one field of [`TableProof`], the whole of what a round proved.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DirtySpan {
    /// Nothing changed since the last successful round: every entry stays.
    Nothing,
    /// Only rows inside these half-open timestamp spans changed.
    ///
    /// The spans are the probe's occupied groups after it merged the overlapping and
    /// adjacent ones, and there is at least one of them: a round with no span at all
    /// found no timestamp to bound and is one of the other two cases. Grouping the delta
    /// instead of folding it into one hull is what keeps two far-apart late writes from
    /// invalidating everything between them.
    Hulls(Vec<TimeChunk>),
    /// Rows changed at timestamps the probe cannot bound, so every entry of the
    /// table goes.
    Everything,
}

/// What the cache remembers about one source table incarnation.
///
/// The background refresher is the only writer of the cursors and the readiness; the
/// request path only registers the table, reads its readiness, and compares the vector its
/// read reported with the committed cursors when it publishes. There is no per-query state:
/// the committed cursors are the single publication floor of the table.
///
/// A round that cannot be applied to what is committed does not empty a state: it registers a
/// replacement (see [`PromqlRollupCache::record_refresh`]), so the state a request was admitted
/// under stays identifiable and becomes inert.
#[derive(Debug)]
pub(crate) struct TableState {
    table: SourceTable,
    inner: Mutex<TableStateInner>,
}

#[derive(Debug, Default)]
struct TableStateInner {
    /// The per-region sequence the background refresher has proved up to.
    ///
    /// Its keys are the table's committed region domain, and it is both the probe's lower
    /// bound and the floor a publication has to cover: a fill publishes only when its read
    /// reported exactly these regions and is at least as far in every one of them, so a
    /// payload materialized before a dirty round cannot be published after it. It is empty
    /// until the table's first round, and a table with no cursors is never ready.
    cursors: BTreeMap<u64, u64>,
    /// The metadata version of the source table these cursors were committed against.
    ///
    /// A schema change moves it without moving any sequence, and a schema change can change
    /// the value of rows that are already stored — a column dropped and added back under the
    /// same name and type answers its default for the same timestamps — so a round of another
    /// version restarts the table exactly like a change it cannot bound.
    ///
    /// The table's id needs no field here: it is part of the [`SourceTable`] the state is
    /// registered under, so a rebuilt table is another table altogether.
    source_version: Option<u64>,
    /// Whether a background round has proved this table since it was registered.
    ///
    /// A lookup is answered only for a ready table, and so is a publication: an unproved
    /// table's entries may predate writes that nobody has looked at yet, so serving or
    /// storing them would answer with data no probe has vouched for.
    ready: bool,
    /// When a request last admitted this table, which is what keeps it active.
    last_used: Option<Instant>,
}

impl TableState {
    fn new(table: SourceTable) -> Self {
        Self {
            table,
            inner: Mutex::new(TableStateInner::default()),
        }
    }

    /// The table this state belongs to.
    fn table(&self) -> &SourceTable {
        &self.table
    }
}

/// What one request may do with one source table.
///
/// It is captured once per request, before the first read, so every chunk of the
/// request is answered against one table state even if the refresher finishes a
/// round while the request runs.
///
/// It is not a claim that the table is servable: readiness is re-read under the table
/// lock on every lookup, so a failing round stops the serving at the next chunk. Nor does it
/// outlive a restart of the table, the round that establishes its baseline included: the state it
/// captured is replaced then, and its lookups miss and its publications are refused for the rest
/// of the request.
pub struct Admission {
    state: Arc<TableState>,
}

impl Admission {
    /// The table the request reads.
    pub fn table(&self) -> &SourceTable {
        self.state.table()
    }
}

impl fmt::Debug for Admission {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Admission")
            .field("table", &self.state.table())
            .finish()
    }
}

/// What one fill read before it publishes.
///
/// It holds the table state the request was admitted under, the input dependency the run of
/// chunks folded, and the instant it captured before reading storage. It registers nothing: the
/// committed cursors of the table are the only floor a publication is judged against, and the
/// identity of the state is what refuses a fill of a table that was restarted or forgotten while
/// it read.
///
/// One guard covers a whole run of adjacent chunks, because one window answered all of them: the
/// key each chunk is stored under is given to [`PromqlRollupCache::insert`] per chunk, and the
/// dependency it records is the one the run declared — the span every chunk of the run was read
/// from, so a round that finds a write anywhere in it drops them together.
#[derive(Debug)]
pub struct FillGuard {
    state: Arc<TableState>,
    dependency: TimeChunk,
    captured_at: SystemTime,
}

/// What one successful background round of a source table proved.
///
/// It is the round's whole proof: the complete per-region cursors it reached, the metadata
/// version it read them at, and what it found changed. A round whose proof cannot be applied
/// to what the table committed (a region that went back, a vector of another region domain)
/// is not one of these: it is [`None`], and the caller closes the table instead.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableProof {
    /// The per-region sequence the round reached, in the regions a request's read reports.
    pub cursors: BTreeMap<u64, u64>,
    /// The metadata version the table had when the round started.
    pub source_version: u64,
    /// What the round found changed since the cursors it started from.
    pub dirty: DirtySpan,
}

/// Why a [`PromqlRollupCacheConfig`] is unusable.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConfigError {
    /// The cache must be allowed some bytes.
    Bytes,
    /// A chunk must cover at least one millisecond.
    Chunk,
    /// The probe period must cover at least one millisecond.
    RefreshInterval,
    /// An entry must live at least one millisecond.
    MaxAge,
}

impl fmt::Display for ConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Bytes => f.write_str("the cache byte budget must be positive"),
            Self::Chunk => f.write_str("the chunk duration must be positive"),
            Self::RefreshInterval => f.write_str("the refresh interval must be positive"),
            Self::MaxAge => f.write_str("the max age must be positive"),
        }
    }
}

impl std::error::Error for ConfigError {}

/// The bounds a [`PromqlRollupCache`] enforces.
///
/// `tail` is a [`Duration`], so it is non-negative by construction and needs no
/// check; `max_bytes`, `chunk`, `refresh_interval`, and `max_age` all have to be
/// positive.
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
    refresh_interval: Duration,
    max_age: Duration,
}

impl PromqlRollupCacheConfig {
    /// The validated configuration of a cache.
    pub fn new(
        max_bytes: u64,
        tail: Duration,
        chunk: Duration,
        refresh_interval: Duration,
        max_age: Duration,
    ) -> Result<Self, ConfigError> {
        if max_bytes == 0 {
            return Err(ConfigError::Bytes);
        }
        if chunk.is_zero() {
            return Err(ConfigError::Chunk);
        }
        if refresh_interval.is_zero() {
            return Err(ConfigError::RefreshInterval);
        }
        if max_age.is_zero() {
            return Err(ConfigError::MaxAge);
        }
        Ok(Self {
            max_bytes,
            tail,
            chunk,
            refresh_interval,
            max_age,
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

    /// How often the background refresher probes an active source table.
    ///
    /// It is the only thing this period controls: a request reads the table's
    /// readiness instead of waiting for, or measuring, a round.
    pub fn refresh_interval(&self) -> Duration {
        self.refresh_interval
    }

    /// The last-resort age backstop: how old an entry may grow before it stops being
    /// served, counted from the instant its fill captured before reading storage.
    ///
    /// It is not the freshness bound; the background rounds are. It is what takes an
    /// entry out when neither a round nor the idle timeout ever would, so it is a
    /// backstop, and the default hour is enough for an in-memory cache.
    pub fn max_age(&self) -> Duration {
        self.max_age
    }
}

/// A statement planned into the chunk keys a lookup uses, plus what to read
/// directly.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlannedChunks {
    span: QuerySpan,
    chunks: Vec<TimeChunkKey>,
    direct: Vec<DirectSpan>,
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

    /// The spans to execute without the cache, in time order.
    pub fn direct(&self) -> &[DirectSpan] {
        &self.direct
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
    /// The span of source data the payload was materialized from.
    ///
    /// A dirty input range invalidates the entry when it overlaps this span, not the chunk's
    /// own output span: the history a chunk folded can reach before its first output point,
    /// and — for a chunk filled by a run of chunks — the whole span that read covered.
    dependency: TimeChunk,
    /// When the fill that produced the payload captured its read, which its age is
    /// counted from.
    filled_at: SystemTime,
    /// The source sequence the read behind the payload reached, per region.
    ///
    /// It is what the read itself observed, kept with the payload as the record of how
    /// current it is. Nothing on the lookup path compares it — a round invalidates by
    /// dropping the entries its spans reach — and a read that could not report it is never
    /// published.
    read_through: BTreeMap<u64, u64>,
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
/// Entries are evicted by moka in admission order once the byte budget is spent, which is
/// bounded but not a strict recency ordering.
///
/// Two pieces of state decide what a request may do: the entries, and one
/// [`TableState`] per source table incarnation a request has been admitted for. The
/// background refresher is the only writer of a table's cursors and its readiness; a request
/// only registers its table, reads its readiness, and compares the vector its read reported
/// with the committed cursors when it publishes.
pub struct PromqlRollupCache {
    config: PromqlRollupCacheConfig,
    entries: Cache<TimeChunkKey, Entry>,
    /// The active source tables, keyed by name and table id.
    ///
    /// The map is the cache's record of what to refresh: a table is registered by
    /// the first request admitted for it, kept active while requests keep admitting
    /// it, and dropped once no request has for [`IDLE_TABLE_TIMEOUT`].
    tables: Mutex<HashMap<SourceTable, Arc<TableState>>>,
    /// How many lookups were answered from an existing entry.
    #[cfg(any(test, feature = "testing"))]
    hits: AtomicU64,
}

impl PromqlRollupCache {
    /// A cache bounded by `config`.
    pub fn new(config: PromqlRollupCacheConfig) -> Self {
        let entries = Cache::builder()
            .max_capacity(config.max_bytes())
            .weigher(|_key: &TimeChunkKey, entry: &Entry| entry.weight)
            .build();
        Self {
            config,
            entries,
            tables: Mutex::new(HashMap::new()),
            #[cfg(any(test, feature = "testing"))]
            hits: AtomicU64::new(0),
        }
    }

    /// The configuration this cache enforces.
    pub fn config(&self) -> &PromqlRollupCacheConfig {
        &self.config
    }

    /// How many entries the cache holds once pending maintenance has run.
    #[cfg(any(test, feature = "testing"))]
    pub fn entry_count(&self) -> u64 {
        self.entries.run_pending_tasks();
        self.entries.entry_count()
    }

    /// The bytes the resident entries are charged once pending maintenance has run.
    #[cfg(any(test, feature = "testing"))]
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

    /// Plans `stmt` of `identity` into chunk keys and direct spans as of `now`.
    ///
    /// The returned direct spans are the caller's to send to storage; their points
    /// are never cached.
    pub fn plan(&self, identity: QueryIdentity, stmt: &EvalStmt, now: SystemTime) -> ChunkPlan {
        match plan_chunks(stmt, self.config.tail(), self.config.chunk(), now) {
            Err(reason) => ChunkPlan::Bypass(reason),
            Ok(spans) => {
                let (span, chunks, direct, tail) = spans.into_parts();
                // One allocation for every key of this request: a year of five-minute
                // chunks is a hundred thousand keys, and none of them may copy the query.
                let identity = Arc::new(identity);
                let chunks = chunks
                    .into_iter()
                    .map(|chunk| TimeChunkKey::from_shared(identity.clone(), chunk))
                    .collect();
                ChunkPlan::Planned(PlannedChunks {
                    span,
                    chunks,
                    direct,
                    tail,
                })
            }
        }
    }

    /// Registers `table` as active for one request and captures the state its
    /// lookups and fills are validated against.
    ///
    /// Admission never fails and never waits for the background refresher: whether a
    /// table may be served is decided per lookup, and a cold or unproved table simply
    /// answers [`MissReason::TableNotProved`] until a round succeeds. Registering here
    /// is also what keeps the table on the refresher's list, and what a table is
    /// idle-evicted by.
    pub fn admit(&self, table: &SourceTable, now: Instant) -> Admission {
        let state = {
            let mut tables = self.tables.lock().unwrap();
            Arc::clone(
                tables
                    .entry(table.clone())
                    .or_insert_with(|| Arc::new(TableState::new(table.clone()))),
            )
        };
        // Registered under the table lock, so the refresh round that decides what to
        // probe sees this request before it decides the table is idle.
        state.inner.lock().unwrap().last_used = Some(now);
        Admission { state }
    }

    /// Tries to serve `key` from memory as of `now`.
    ///
    /// The table's readiness is read under its lock on every call, so a round that
    /// fails while the request runs stops the serving at the next chunk. This is local
    /// and infallible: it reads at most one entry, never storage, and never waits for
    /// an in-flight fill or for cache maintenance.
    ///
    /// The age check is the last-resort backstop only: an entry older than
    /// [`PromqlRollupCacheConfig::max_age`] is a [`MissReason::Expired`] age miss, but a
    /// younger entry is not thereby fresh — freshness is what the background rounds
    /// established, and a lookup never re-establishes it.
    ///
    /// A key that does not belong to the admitted table — another name, or another
    /// incarnation of the same name — is refused before the readiness or the entry is read, so a
    /// caller that pairs the wrong two answers nothing rather than another table's chunk.
    pub fn lookup(&self, admission: &Admission, key: &TimeChunkKey, now: SystemTime) -> Lookup {
        if !admission.state.table().owns(key.identity()) {
            return Lookup::Bypass(BypassReason::ForeignTable);
        }
        // The readiness and the entry are read under the same lock, so a restart cannot slip
        // between them: a request admitted under a state that is no longer registered sees that
        // state closed, and can never be served an entry the replacement filled. Nothing here
        // awaits, so the lock is held for a read of one entry and no longer.
        let (filled_at, payload, annotations) = {
            let inner = admission.state.inner.lock().unwrap();
            if !inner.ready {
                return Lookup::Miss(MissReason::TableNotProved);
            }
            let Some(entry) = self.entries.get(key) else {
                return Lookup::Miss(MissReason::NotFound);
            };
            (entry.filled_at, entry.payload, entry.annotations)
        };
        let age = now.duration_since(filled_at).unwrap_or_default();
        if age > self.config.max_age() {
            return Lookup::Miss(MissReason::Expired { age });
        }
        // The entry is served: nothing else in this cache counts as a hit.
        #[cfg(any(test, feature = "testing"))]
        self.hits.fetch_add(1, Ordering::SeqCst);
        Lookup::Hit {
            payload,
            annotations,
        }
    }

    /// Declares the fill of a run of chunks that read storage, and answers the guard
    /// [`PromqlRollupCache::insert`] judges the read against.
    ///
    /// `dependency` is the span of source data the read touches, which a round compares
    /// with its dirty spans. `captured_at` is the instant the fill captured before it
    /// read, which the entry's age is counted from.
    ///
    /// Nothing is registered: the returned [`FillGuard`] carries the state the request was
    /// admitted under, and [`PromqlRollupCache::insert`] judges the read against the cursors
    /// that state has committed by the time the fill returns. A table that had no committed
    /// domain yet, or no longer the one it had, refuses the publication there.
    pub fn begin_fill(
        &self,
        admission: &Admission,
        dependency: TimeChunk,
        captured_at: SystemTime,
    ) -> FillGuard {
        FillGuard {
            state: Arc::clone(&admission.state),
            dependency,
            captured_at,
        }
    }

    /// Stores `payload` as the whole result of the chunk `key` of a declared `fill`.
    ///
    /// The publication is refused unless, under the registry lock and then the table lock:
    ///
    /// - the fill's key belongs to the admitted table, so a read of another name or of another
    ///   incarnation of the same name is never stored under this key;
    /// - the table is still registered under the state the request was admitted under, so a
    ///   restarted or forgotten table never receives a read of the one it replaced;
    /// - the table is ready, so nothing is ever published into a table no round has proved;
    /// - the read reported exactly the regions the table's committed cursors name and got at
    ///   least as far in every one of them, so a payload materialized before a dirty round
    ///   cannot be published after it, and a read of other regions (which cannot be ordered
    ///   against the cursors at all) is not published either.
    ///
    /// Whatever is resident is the second bound: a read replaces it only when it reports the
    /// same regions, is at least as far everywhere, and is strictly further somewhere — an
    /// entry past the age backstop is the one exception, and a read of the same sequence may
    /// refresh it. The request that read a refused payload still gets it; the cache just does
    /// not keep it. A chunk that would weigh more than a weight can express
    /// ([`Insert::TooLarge`]) is refused for the same reason it always was: charging it less
    /// would let it outlive the budget.
    ///
    /// The entry's input dependency is the span the fill declared: a dirty span invalidates
    /// the entry when it reaches that span, not the chunk's own output span, because the
    /// history a chunk folded can reach before its first point. A fill of a run of chunks
    /// declares the run's span, so every chunk of the run carries it and a round that finds a
    /// write anywhere in the run drops them together.
    pub fn insert(
        &self,
        fill: &FillGuard,
        key: &TimeChunkKey,
        read_through: &BTreeMap<u64, u64>,
        payload: Arc<RecordBatches>,
        annotations: Arc<CachedAnnotations>,
    ) -> Insert {
        // The key is the admitted table's, and only a read of that incarnation may be stored
        // under it: a read of another table would answer this table's requests with rows it
        // never produced.
        if !fill.state.table().owns(key.identity()) {
            return Insert::Rejected;
        }
        // A read that could not report the source sequence it reached cannot be ordered
        // against the committed cursors, so it is not published at all.
        if read_through.is_empty() {
            return Insert::Rejected;
        }
        // Registry before table state, the order every writer here uses.
        let tables = self.tables.lock().unwrap();
        let current = tables.get(fill.state.table());
        if !current.is_some_and(|current| Arc::ptr_eq(current, &fill.state)) {
            return Insert::Rejected;
        }
        let inner = fill.state.inner.lock().unwrap();
        // An unproved table has no cursor floor a read could cover, and its entries would
        // answer with data no round has vouched for.
        if !inner.ready {
            return Insert::Rejected;
        }
        // The committed cursors are the publication floor of the table: the read has to have
        // covered exactly the regions they name, at least as far in each.
        if !covers(&inner.cursors, read_through) {
            return Insert::Rejected;
        }
        if let Some(resident) = self.entries.get(key) {
            // The resident payload's age is measured at the instant this request captured,
            // which is the request's own clock and not the wall clock of the insertion. It
            // decides only whether the last-resort age backstop was reached, which is what
            // lets a read of the same sequence still replace such a payload.
            let age = fill
                .captured_at
                .duration_since(resident.filled_at)
                .unwrap_or_default();
            let expired = age > self.config.max_age();
            if !may_replace(read_through, &resident.read_through, expired) {
                return Insert::Rejected;
            }
        }
        let Some(weight) = Entry::weigh(key, &payload, &annotations) else {
            return Insert::TooLarge;
        };
        let entry = Entry {
            payload,
            annotations,
            weight,
            dependency: fill.dependency,
            filled_at: fill.captured_at,
            read_through: read_through.clone(),
        };
        self.entries.insert(key.clone(), entry);
        Insert::Stored
    }

    /// The active source tables a background round must refresh, most recently used
    /// first.
    ///
    /// Tables no request has admitted for [`IDLE_TABLE_TIMEOUT`] are dropped here,
    /// together with the entries they left behind: a table nothing reads must not keep
    /// occupying the refresher's rounds or the byte budget. The next request for it
    /// registers a fresh state and is answered from storage until a round proves it.
    pub fn tables_to_refresh(&self, now: Instant) -> Vec<SourceTable> {
        let mut tables = self.tables.lock().unwrap();
        let mut active = Vec::with_capacity(tables.len());
        let mut idle = Vec::new();
        for (table, state) in tables.iter() {
            let last_used = state.inner.lock().unwrap().last_used;
            let is_idle = last_used
                .is_some_and(|used| now.saturating_duration_since(used) > IDLE_TABLE_TIMEOUT);
            if is_idle {
                idle.push(table.clone());
            } else {
                active.push((last_used, table.clone()));
            }
        }
        for table in idle {
            if let Some(state) = tables.remove(&table) {
                self.forget_table(&state);
            }
        }
        // Most recently used first, so a refresher that cannot keep up with every table
        // still keeps up with the ones requests are reading now.
        active.sort_by(|left, right| right.0.cmp(&left.0).then_with(|| left.1.cmp(&right.1)));
        active.into_iter().map(|(_, table)| table).collect()
    }

    /// The per-region cursors a background round of `table` starts from.
    ///
    /// They are also the floor every fill of the table has to cover, so a round starts exactly
    /// where the last proved publication could have read up to.
    pub fn cursors(&self, table: &SourceTable) -> BTreeMap<u64, u64> {
        let Some(state) = self.table_state(table) else {
            return BTreeMap::new();
        };
        state.inner.lock().unwrap().cursors.clone()
    }

    /// Records one successful background round of `table`.
    ///
    /// A round that proved nothing changed keeps every entry and advances nothing but the
    /// cursors, the version, and the readiness. A round that found dirty spans, or a change
    /// it cannot bound, first drops the entries whose input dependency the change reaches and
    /// only then advances the cursors and the readiness. Nothing here waits for a fill: a fill
    /// that is still reading is refused when it tries to publish, because the cursors it has
    /// to cover have moved past it.
    ///
    /// Every round, a quiet one included, is first compared with the cursors the table
    /// committed: its vector has to name the same regions and go back in none of them. A
    /// region that went back is a vector of something the cache cannot describe, so the round
    /// proves nothing, the table stops being served, and nothing at all is advanced.
    ///
    /// A table's first round starts from zero cursors, so its delta covers every row the
    /// table has ever had. That round is the table's baseline, and it restarts the table: cold
    /// reads publish nothing ([`PromqlRollupCache::insert`] refuses them while the table is
    /// unready), but a fill that was admitted while the table was cold and publishes after the
    /// baseline would otherwise store a read taken under no domain.
    ///
    /// Two rounds cannot be applied to what is committed and instead restart the table from
    /// their own vector: one whose regions are of another domain — a route that gained or lost a
    /// region re-keys the cursors — and one that read another metadata version, because a schema
    /// change can answer differently for rows that are already stored even when no sequence
    /// moved. Each replaces the state the table is registered under, so nothing read before it
    /// can be published or served after it. Another table id restarts nothing here: the id is part
    /// of the registered [`SourceTable`], so it is a different table altogether.
    pub fn record_refresh(&self, table: &SourceTable, proof: TableProof) -> bool {
        let TableProof {
            cursors,
            source_version,
            dirty,
        } = proof;
        // The registry before the table state, the order [`PromqlRollupCache::insert`] uses: a
        // round that restarts the table swaps the state it is registered under while holding
        // both, so neither a publication nor an admission can observe the pair half swapped.
        let mut tables = self.tables.lock().unwrap();
        let Some(state) = tables.get(table).cloned() else {
            return true;
        };
        let high = cursors.clone();
        let mut inner = state.inner.lock().unwrap();
        // A vector that names no region is not a domain: it cannot be committed over anything,
        // and it is not a domain change to restart from either.
        if high.is_empty() {
            inner.ready = false;
            return false;
        }
        let restart = match domain_of(&inner.cursors, &high) {
            Domain::Regressed => {
                // The round's vector cannot replace what is committed — a region went back — so
                // the table proves nothing: it stops being served, nothing is committed, and the
                // cursors stay where they were so the next round sees the same delta.
                inner.ready = false;
                return false;
            }
            Domain::Rekeyed | Domain::Baseline => true,
            // A version moves no sequence, so it would otherwise pass as a quiet round.
            Domain::Same => inner.source_version != Some(source_version),
        };
        if restart {
            self.reset_table(&mut tables, table, &mut inner, cursors, source_version);
            return true;
        }
        match dirty {
            DirtySpan::Nothing => {}
            // `Hulls` is nonempty by construction, but an empty list must not turn a round
            // that advanced its cursors into a silent no-op. Treat a broken invariant as an
            // unbounded change rather than publishing entries the round did not cover.
            DirtySpan::Hulls(spans) if spans.is_empty() => self.invalidate(table, None),
            DirtySpan::Hulls(spans) => self.invalidate(table, Some(&spans)),
            DirtySpan::Everything => self.invalidate(table, None),
        }
        inner.cursors = cursors;
        inner.ready = true;
        inner.source_version = Some(source_version);
        true
    }

    /// Replaces the state `table` is registered under, restarting it from the round's `cursors`.
    ///
    /// This is what a round that cannot be applied to the committed state does: the table's first
    /// round, one of another region domain, and one of another metadata version. The entries go
    /// because their payloads were materialized from data the baseline, the new domain or the new
    /// version may describe differently.
    ///
    /// The state itself is replaced rather than emptied, and the replacement carries the round's
    /// vector and version as its baseline. A fill that is reading right now holds the state it
    /// was admitted under: emptying that one in place would let it publish into the cursors of a
    /// state that a later request was admitted under, because the identity would be the same. A
    /// replacement makes the publication fail on the identity of the state alone, and the
    /// readiness of the old state is closed, so nothing can be published into it nor served from
    /// it either.
    ///
    /// The registry stays held while the entries are dropped, so no publication — of the old state
    /// or of the replacement — can slip between the swap and the removals.
    fn reset_table(
        &self,
        tables: &mut HashMap<SourceTable, Arc<TableState>>,
        table: &SourceTable,
        inner: &mut TableStateInner,
        cursors: BTreeMap<u64, u64>,
        source_version: u64,
    ) {
        let last_used = inner.last_used;
        inner.ready = false;
        let regions = cursors.len();
        tables.insert(
            table.clone(),
            Arc::new(TableState {
                table: table.clone(),
                inner: Mutex::new(TableStateInner {
                    cursors,
                    source_version: Some(source_version),
                    ready: true,
                    last_used,
                }),
            }),
        );
        let dropped = self.invalidate_table(table);
        debug!(
            "Rollup cache restarted table {table} on {regions} regions of version {source_version} and dropped {dropped} entries",
        );
    }

    /// Records one failed background round of `table`.
    ///
    /// A failed round proves nothing, so the table stops being served until a later
    /// round succeeds. Its cursors stay where the last proved round left them, so the
    /// next round covers everything this one missed, and its entries stay resident:
    /// nothing says they are wrong, and a round that finds the change drops them.
    pub fn record_failure(&self, table: &SourceTable) {
        let Some(state) = self.table_state(table) else {
            return;
        };
        state.inner.lock().unwrap().ready = false;
    }

    /// The state `table` is registered under, if any request has admitted it.
    fn table_state(&self, table: &SourceTable) -> Option<Arc<TableState>> {
        self.tables.lock().unwrap().get(table).cloned()
    }

    /// Drops what an idle table left behind.
    ///
    /// The readiness closes and the entries are removed. A fill that was admitted under the
    /// evicted state is refused by [`PromqlRollupCache::insert`], because the registry no longer
    /// holds the state it captured and the fresh state the next request registers is a
    /// different one.
    fn forget_table(&self, state: &Arc<TableState>) {
        let mut inner = state.inner.lock().unwrap();
        inner.ready = false;
        inner.last_used = None;
        self.invalidate_table(state.table());
    }

    /// Invalidates `table` for `hulls` and drops the entries whose dependency any of them
    /// reaches.
    ///
    /// `hulls` are the half-open spans the round found dirty; `None` means the change cannot
    /// be bounded, so every entry of the table goes. An entry goes if its input dependency
    /// overlaps *any* span, and stays otherwise: entries of other tables, of this table whose
    /// dependency reaches none of the spans, and the chunks between two far-apart spans all
    /// stay resident.
    ///
    /// The removals happen under the table lock, while the cursors the round proved have not
    /// been committed yet: a fill that is still reading is refused at
    /// [`PromqlRollupCache::insert`] once they are, so nothing is published between the removals
    /// and the commit.
    fn invalidate(&self, table: &SourceTable, hulls: Option<&[TimeChunk]>) {
        let reaches = |dependency: TimeChunk| {
            hulls.is_none_or(|spans| spans.iter().any(|span| overlaps(dependency, *span)))
        };
        // The keys are collected first because the scan borrows the cache that the
        // removals mutate.
        let mut dirty = Vec::new();
        for (key, entry) in self.entries.iter() {
            if table.owns(key.identity()) && reaches(entry.dependency) {
                dirty.push(key);
            }
        }
        let mut removed = 0;
        for key in dirty {
            if self.entries.remove(key.as_ref()).is_some() {
                removed += 1;
            }
        }
        debug!(
            "Rollup cache dropped {} entries of table {} for {}",
            removed,
            table,
            match hulls {
                Some(spans) => format!(
                    "[{}]",
                    spans
                        .iter()
                        .map(|span| format!("[{}, {})", span.start_ms(), span.end_ms()))
                        .collect::<Vec<_>>()
                        .join(", ")
                ),
                None => "an unbounded change".to_string(),
            },
        );
    }

    /// Drops every entry of `table`, regardless of span, and returns how many were
    /// removed.
    fn invalidate_table(&self, table: &SourceTable) -> usize {
        let mut dirty = Vec::new();
        for (key, _) in self.entries.iter() {
            if table.owns(key.identity()) {
                dirty.push(key);
            }
        }
        dirty
            .into_iter()
            .filter(|key| self.entries.remove(key.as_ref()).is_some())
            .count()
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
    /// The probe period every test configures.
    const REFRESH: Duration = Duration::from_secs(1);
    /// The last-resort age backstop every test configures.
    const MAX_AGE: Duration = Duration::from_secs(3_600);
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
        PromqlRollupCacheConfig::new(1 << 20, Duration::ZERO, chunk, REFRESH, MAX_AGE)
            .expect("the test configuration is valid")
    }

    /// The source table of [`identity`].
    fn table() -> SourceTable {
        SourceTable::from(&identity())
    }

    /// A table that is not the one any test statement reads.
    fn other_table() -> SourceTable {
        SourceTable::new("greptime", "public", "other", TABLE_ID)
    }

    /// The metadata version every test round reports, so a round only restarts a table
    /// when the test says the version moved.
    const SOURCE_VERSION: u64 = 1;

    /// Admits the test table and opens it, as a background round that proved nothing
    /// changed would.
    ///
    /// The admission comes after the round: a table's first round is its baseline and replaces
    /// the state the table is registered under, so a request admitted before it holds a state
    /// that is no longer the registered one and neither serves nor fills.
    fn opened(cache: &PromqlRollupCache) -> Admission {
        cache.admit(&table(), Instant::now());
        proved(cache, [1], [11], SOURCE_VERSION, DirtySpan::Nothing);
        cache.admit(&table(), Instant::now())
    }

    /// Records one round of the test table with `regions` at `cursors`, `version`, and `dirty`.
    fn proved(
        cache: &PromqlRollupCache,
        regions: impl IntoIterator<Item = u64>,
        cursors: impl IntoIterator<Item = u64>,
        version: u64,
        dirty: DirtySpan,
    ) {
        cache.record_refresh(
            &table(),
            TableProof {
                cursors: regions.into_iter().zip(cursors).collect(),
                source_version: version,
                dirty,
            },
        );
    }

    /// The source sequence a test read reports, well past every test round's cursor.
    fn read_through() -> BTreeMap<u64, u64> {
        BTreeMap::from([(1, 100)])
    }

    /// One fill of `key` under `admission`, taken and published at `now`.
    fn fill(
        cache: &PromqlRollupCache,
        admission: &Admission,
        key: &TimeChunkKey,
        now: SystemTime,
    ) -> Insert {
        let guard = cache.begin_fill(admission, key.chunk(), now);
        cache.insert(&guard, key, &read_through(), payload(), Arc::default())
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
    ) -> (
        QuerySpan,
        Vec<TimeChunk>,
        Vec<DirectSpan>,
        Option<TimeChunk>,
    ) {
        planned_for(identity(), cache, stmt, now)
    }

    #[allow(clippy::type_complexity)]
    fn planned_for(
        identity: QueryIdentity,
        cache: &PromqlRollupCache,
        stmt: &EvalStmt,
        now: SystemTime,
    ) -> (
        QuerySpan,
        Vec<TimeChunk>,
        Vec<DirectSpan>,
        Option<TimeChunk>,
    ) {
        match cache.plan(identity, stmt, now) {
            ChunkPlan::Planned(planned) => (
                planned.span(),
                planned.chunks().iter().map(|key| key.chunk()).collect(),
                planned.direct().to_vec(),
                planned.tail(),
            ),
            ChunkPlan::Bypass(reason) => panic!("the statement should plan: {reason}"),
        }
    }

    /// Every span a plan returns, in time order, must partition the coverage exactly
    /// once.
    fn assert_partition(span: QuerySpan, chunks: &[TimeChunk], direct: &[DirectSpan]) {
        let mut spans: Vec<TimeChunk> = chunks
            .iter()
            .copied()
            .chain(direct.iter().map(|span| span.span()))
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
        let stmt = stmt_from("http_requests_total + 1", HEAD_MS, 10, STEP_MS);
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
        let admission = opened(&cache);
        let key = chunk_key_at(0);
        assert_eq!(fill(&cache, &admission, &key, at(LATER_MS)), Insert::Stored);

        // Dropping the table and creating it again under the same name leaves the
        // request otherwise identical and changes only the id the name resolves to.
        let recreated = TimeChunkKey::new(
            QueryIdentity {
                table_id: RECREATED_TABLE_ID,
                ..identity()
            },
            key.chunk(),
        );
        assert_eq!(
            cache.lookup(&admission, &recreated, at(LATER_MS)),
            Lookup::Bypass(BypassReason::ForeignTable),
            "the key is another incarnation's, so the cache answers nothing for it"
        );
        assert_eq!(
            cache.entry_count(),
            1,
            "the chunk of the table that still exists is untouched"
        );
    }

    #[test]
    fn a_chunk_of_another_output_schema_is_another_entry() {
        let cache = cache();
        let admission = opened(&cache);
        let key = chunk_key_at(0);
        assert_eq!(fill(&cache, &admission, &key, at(LATER_MS)), Insert::Stored);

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
        assert_eq!(
            cache.lookup(&admission, &altered, at(LATER_MS)),
            Lookup::Miss(MissReason::NotFound)
        );
        // ... while the shape that filled it is served.
        assert!(matches!(
            cache.lookup(&admission, &key, at(LATER_MS)),
            Lookup::Hit { .. }
        ));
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
        let admission = opened(&cache);
        let key = chunk_key_at(0);
        assert_eq!(
            cache.lookup(&admission, &key, at(LATER_MS)),
            Lookup::Miss(MissReason::NotFound)
        );
        assert_eq!(fill(&cache, &admission, &key, at(LATER_MS)), Insert::Stored);
        assert!(matches!(
            cache.lookup(&admission, &key, at(LATER_MS)),
            Lookup::Hit { .. }
        ));
        assert_eq!(cache.hit_count(), 1);
        assert_eq!(cache.entry_count(), 1);
    }

    #[test]
    fn an_unproved_table_never_serves_and_never_fills() {
        let cache = cache();
        // The request reads the chunk, but no round has proved the table yet: the read is not
        // published, because an entry only exists for a proved table, so nothing is left for a
        // lookup to answer with either.
        let admission = cache.admit(&table(), Instant::now());
        let key = chunk_key_at(0);
        assert_eq!(
            fill(&cache, &admission, &key, at(LATER_MS)),
            Insert::Rejected
        );
        assert_eq!(cache.entry_count(), 0);
        assert_eq!(
            cache.lookup(&admission, &key, at(LATER_MS)),
            Lookup::Miss(MissReason::TableNotProved)
        );
        // The table's first round is its baseline: it replaces the state the table is registered
        // under, so the request that was admitted before it is not admitted any more, and its next
        // read is refused on the identity of the state alone.
        proved(&cache, [1], [11], SOURCE_VERSION, DirtySpan::Nothing);
        assert_eq!(cache.entry_count(), 0, "no cold read was ever stored");
        assert_eq!(
            cache.lookup(&admission, &key, at(LATER_MS)),
            Lookup::Miss(MissReason::TableNotProved),
            "the state the request was admitted under is not the registered one"
        );
        assert_eq!(
            fill(&cache, &admission, &key, at(LATER_MS)),
            Insert::Rejected,
            "a fill of the state the baseline replaced publishes nothing"
        );
        // A request admitted after the baseline is served what it fills.
        let admission = cache.admit(&table(), Instant::now());
        assert_eq!(fill(&cache, &admission, &key, at(LATER_MS)), Insert::Stored);
        assert!(matches!(
            cache.lookup(&admission, &key, at(LATER_MS)),
            Lookup::Hit { .. }
        ));
    }

    #[test]
    fn a_failed_round_closes_the_table() {
        let cache = cache();
        let admission = opened(&cache);
        let key = chunk_key_at(0);
        fill(&cache, &admission, &key, at(LATER_MS));
        assert!(matches!(
            cache.lookup(&admission, &key, at(LATER_MS)),
            Lookup::Hit { .. }
        ));
        cache.record_failure(&table());
        assert_eq!(
            cache.lookup(&admission, &key, at(LATER_MS)),
            Lookup::Miss(MissReason::TableNotProved)
        );
        // The entry stays: nothing said it was wrong, and the next round decides.
        assert_eq!(cache.entry_count(), 1);
    }

    #[test]
    fn an_entry_older_than_the_max_age_never_serves() {
        // `max_age` is the backstop behind the probe, not the freshness rule: a proved
        // table still stops serving a chunk once the fill behind it is older than it.
        let cache = cache();
        let admission = opened(&cache);
        let key = chunk_key_at(0);
        let filled_at = SystemTime::now();
        assert_eq!(fill(&cache, &admission, &key, filled_at), Insert::Stored);
        assert!(matches!(
            cache.lookup(&admission, &key, filled_at),
            Lookup::Hit { .. }
        ));

        // Past the backstop nothing is served, even though the table is still proved and
        // nothing else happened: the age alone decides.
        let expiry = filled_at + MAX_AGE + Duration::from_millis(1);
        assert_eq!(
            cache.lookup(&admission, &key, expiry),
            Lookup::Miss(MissReason::Expired {
                age: MAX_AGE + Duration::from_millis(1)
            })
        );
        // The entry is still resident: an age miss is not an eviction, and a read of the
        // same sequence refreshes it.
        assert_eq!(cache.entry_count(), 1);
        assert_eq!(fill(&cache, &admission, &key, expiry), Insert::Stored);
        assert!(matches!(
            cache.lookup(&admission, &key, expiry),
            Lookup::Hit { .. }
        ));
    }

    #[test]
    fn a_fill_a_round_overtook_publishes_nothing() {
        let cache = cache();
        let admission = opened(&cache);
        let key = chunk_key_at(0);
        let slow = cache.begin_fill(&admission, key.chunk(), at(LATER_MS));
        proved(
            &cache,
            [1],
            [12],
            SOURCE_VERSION,
            DirtySpan::Hulls(vec![TimeChunk::new(HEAD_MS, HEAD_MS + 1)]),
        );
        // The read reached sequence 5 while the round committed up to 12, so its payload
        // predates what the round invalidated and is not kept.
        assert_eq!(
            cache.insert(
                &slow,
                &key,
                &BTreeMap::from([(1, 5)]),
                payload(),
                Arc::default()
            ),
            Insert::Rejected
        );
        assert_eq!(cache.entry_count(), 0);
        assert_eq!(
            cache.lookup(&admission, &key, at(LATER_MS)),
            Lookup::Miss(MissReason::NotFound)
        );

        // The fill that starts after the commit reads past the new cursors and publishes.
        assert_eq!(fill(&cache, &admission, &key, at(LATER_MS)), Insert::Stored);
        assert!(matches!(
            cache.lookup(&admission, &key, at(LATER_MS)),
            Lookup::Hit { .. }
        ));
    }

    #[test]
    fn a_read_that_is_not_newer_does_not_replace_a_payload() {
        let cache = cache();
        let admission = opened(&cache);
        let key = chunk_key_at(0);
        let newer = cache.begin_fill(&admission, key.chunk(), at(LATER_MS));
        assert_eq!(
            cache.insert(
                &newer,
                &key,
                &BTreeMap::from([(1, 20)]),
                payload(),
                Arc::default()
            ),
            Insert::Stored
        );
        // A read that finished later but got less far must not replace it.
        let older = cache.begin_fill(&admission, key.chunk(), at(LATER_MS));
        assert_eq!(
            cache.insert(
                &older,
                &key,
                &BTreeMap::from([(1, 10)]),
                payload(),
                Arc::default()
            ),
            Insert::Rejected
        );
        // A read of the same sequence says nothing new, so it does not replace the payload.
        let same = cache.begin_fill(&admission, key.chunk(), at(LATER_MS));
        assert_eq!(
            cache.insert(
                &same,
                &key,
                &BTreeMap::from([(1, 20)]),
                payload(),
                Arc::default()
            ),
            Insert::Rejected
        );
        // One that got further does.
        let further = cache.begin_fill(&admission, key.chunk(), at(LATER_MS));
        assert_eq!(
            cache.insert(
                &further,
                &key,
                &BTreeMap::from([(1, 21)]),
                payload(),
                Arc::default()
            ),
            Insert::Stored
        );
    }

    #[test]
    fn a_dirty_round_drops_the_chunks_whose_input_it_overlaps() {
        let cache = cache();
        let admission = opened(&cache);
        let first = chunk_key_at(0);
        let second = chunk_key_at(1);
        fill(&cache, &admission, &first, at(LATER_MS));
        fill(&cache, &admission, &second, at(LATER_MS));
        assert_eq!(cache.entry_count(), 2);

        // A row written one minute into the first chunk dirties only its dependency.
        proved(
            &cache,
            [1],
            [12],
            SOURCE_VERSION,
            DirtySpan::Hulls(vec![TimeChunk::new(
                HEAD_MS + STEP_MS,
                HEAD_MS + STEP_MS + 1,
            )]),
        );
        assert_eq!(cache.entry_count(), 1);
        assert_eq!(
            cache.lookup(&admission, &first, at(LATER_MS)),
            Lookup::Miss(MissReason::NotFound)
        );
        assert!(matches!(
            cache.lookup(&admission, &second, at(LATER_MS)),
            Lookup::Hit { .. }
        ));
    }

    #[test]
    fn two_far_apart_late_writes_drop_only_the_chunks_each_span_reaches() {
        let cache = cache();
        let admission = opened(&cache);
        let before = chunk_key_at(-1);
        let middle = chunk_key_at(0);
        let after = chunk_key_at(1);
        for key in [&before, &middle, &after] {
            fill(&cache, &admission, key, at(LATER_MS));
        }
        assert_eq!(cache.entry_count(), 3);

        // Two late writes a chunk apart: the probe grouped the delta, so the round carries
        // one span per write instead of one hull over both.
        proved(
            &cache,
            [1],
            [12],
            SOURCE_VERSION,
            DirtySpan::Hulls(vec![
                TimeChunk::new(HEAD_MS - CHUNK_MS, HEAD_MS - CHUNK_MS + 1),
                TimeChunk::new(HEAD_MS + CHUNK_MS, HEAD_MS + CHUNK_MS + 1),
            ]),
        );

        for key in [&before, &after] {
            assert_eq!(
                cache.lookup(&admission, key, at(LATER_MS)),
                Lookup::Miss(MissReason::NotFound),
                "a write inside {} reaches its own chunk",
                key.chunk().start_ms()
            );
        }
        // The chunk between the two writes depends on neither span, so it is still served:
        // a single hull over both writes would have taken it.
        assert!(matches!(
            cache.lookup(&admission, &middle, at(LATER_MS)),
            Lookup::Hit { .. }
        ));
        assert_eq!(cache.entry_count(), 1);
    }

    #[test]
    fn a_whole_table_change_drops_every_span_of_that_table() {
        let cache = cache();
        let admission = opened(&cache);
        fill(&cache, &admission, &chunk_key_at(0), at(LATER_MS));
        fill(&cache, &admission, &chunk_key_at(1), at(LATER_MS));
        proved(&cache, [1], [12], SOURCE_VERSION, DirtySpan::Everything);
        assert_eq!(cache.entry_count(), 0);
    }

    #[test]
    fn a_quiet_round_keeps_every_entry() {
        let cache = cache();
        let admission = opened(&cache);
        let key = chunk_key_at(0);
        fill(&cache, &admission, &key, at(LATER_MS));
        proved(&cache, [1], [11], SOURCE_VERSION, DirtySpan::Nothing);
        assert_eq!(cache.entry_count(), 1);
        assert!(matches!(
            cache.lookup(&admission, &key, at(LATER_MS)),
            Lookup::Hit { .. }
        ));
        // A fill that started before the quiet round still publishes: nothing was
        // invalidated.
        let other = chunk_key_at(1);
        let slow = cache.begin_fill(&admission, other.chunk(), at(LATER_MS));
        proved(&cache, [1], [11], SOURCE_VERSION, DirtySpan::Nothing);
        assert_eq!(
            cache.insert(&slow, &other, &read_through(), payload(), Arc::default()),
            Insert::Stored
        );
    }

    #[test]
    fn a_round_of_another_region_domain_restarts_the_table() {
        let cache = cache();
        let admission = opened(&cache);
        let key = chunk_key_at(0);
        fill(&cache, &admission, &key, at(LATER_MS));
        // A fill that is still reading when the route moves.
        let slow = cache.begin_fill(&admission, key.chunk(), at(LATER_MS));

        // The route gained a region. The round's vector and everything committed under the old
        // one are of different domains, so the table starts again instead of committing a mix
        // of the two.
        proved(&cache, [1, 2], [11, 4], SOURCE_VERSION, DirtySpan::Nothing);
        assert_eq!(cache.entry_count(), 0, "the entries of the old route go");
        assert_eq!(cache.cursors(&table()), BTreeMap::from([(1, 11), (2, 4)]));
        assert_eq!(
            cache.lookup(&admission, &key, at(LATER_MS)),
            Lookup::Miss(MissReason::TableNotProved),
            "the state the request was admitted under is not the registered one any more"
        );
        assert_eq!(
            cache.insert(&slow, &key, &read_through(), payload(), Arc::default()),
            Insert::Rejected,
            "a fill of the old domain is not published into the new one"
        );

        // A read of the new domain publishes — from a request admitted after the restart, because
        // the state the earlier ones captured is not the registered one any more — and the route
        // losing a region drops it again.
        let admission = cache.admit(&table(), Instant::now());
        let guard = cache.begin_fill(&admission, key.chunk(), at(LATER_MS));
        assert_eq!(
            cache.insert(
                &guard,
                &key,
                &BTreeMap::from([(1, 100), (2, 100)]),
                payload(),
                Arc::default()
            ),
            Insert::Stored
        );
        proved(&cache, [1], [12], SOURCE_VERSION, DirtySpan::Nothing);
        assert_eq!(cache.entry_count(), 0, "a shrunken route drops them too");
        assert_eq!(cache.cursors(&table()), BTreeMap::from([(1, 12)]));
    }

    #[test]
    fn a_round_of_another_table_version_restarts_the_table() {
        let cache = cache();
        let admission = opened(&cache);
        let key = chunk_key_at(0);
        fill(&cache, &admission, &key, at(LATER_MS));
        let slow = cache.begin_fill(&admission, key.chunk(), at(LATER_MS));

        // The schema moved while no sequence did. A column dropped and added back with a default
        // answers differently for rows that are already stored, so the same quiet vector is no
        // longer a proof.
        proved(&cache, [1], [11], SOURCE_VERSION + 1, DirtySpan::Nothing);
        assert_eq!(cache.entry_count(), 0, "a version change drops every entry");
        assert_eq!(
            cache.lookup(&admission, &key, at(LATER_MS)),
            Lookup::Miss(MissReason::TableNotProved),
            "the state the request was admitted under is not the registered one any more"
        );
        assert_eq!(
            cache.insert(&slow, &key, &read_through(), payload(), Arc::default()),
            Insert::Rejected,
            "a fill that read the old schema is never published"
        );
        assert_eq!(
            cache.cursors(&table()),
            BTreeMap::from([(1, 11)]),
            "the round of the new version is the new baseline"
        );

        // The next round of that version is quiet, and the one after it keeps the entry. The
        // request that fills it is admitted after the restart, as every request of a restarted
        // table is.
        proved(&cache, [1], [11], SOURCE_VERSION + 1, DirtySpan::Nothing);
        let admission = cache.admit(&table(), Instant::now());
        assert_eq!(fill(&cache, &admission, &key, at(LATER_MS)), Insert::Stored);
        proved(&cache, [1], [11], SOURCE_VERSION + 1, DirtySpan::Nothing);
        assert_eq!(cache.entry_count(), 1, "the same version keeps it");
    }

    #[test]
    fn a_rebuilt_table_of_the_same_name_is_another_table() {
        let cache = cache();
        let admission = opened(&cache);
        let key = chunk_key_at(0);
        fill(&cache, &admission, &key, at(LATER_MS));
        assert_eq!(cache.entry_count(), 1);

        // The table was rebuilt under its own name: its id moved while its metadata version and
        // its physical regions stayed the same. The id is part of the registered table, so the new
        // incarnation is a table of its own: cold, unproved, and unable to serve the entry of the
        // one it replaced.
        let rebuilt = SourceTable::new(
            "greptime",
            "public",
            "http_requests_total",
            RECREATED_TABLE_ID,
        );
        let rebuilt_key = TimeChunkKey::new(
            QueryIdentity {
                table_id: RECREATED_TABLE_ID,
                ..identity()
            },
            key.chunk(),
        );
        let rebuilt_admission = cache.admit(&rebuilt, Instant::now());
        assert_eq!(
            cache.lookup(&rebuilt_admission, &rebuilt_key, at(LATER_MS)),
            Lookup::Miss(MissReason::TableNotProved),
            "a rebuilt table is unproved"
        );
        assert_eq!(
            fill(&cache, &rebuilt_admission, &rebuilt_key, at(LATER_MS)),
            Insert::Rejected,
            "and therefore stores nothing"
        );
        // The entry of the old incarnation is untouched by the new one, and vice versa.
        assert_eq!(cache.entry_count(), 1);
        assert!(matches!(
            cache.lookup(&admission, &key, at(LATER_MS)),
            Lookup::Hit { .. }
        ));

        // Once the new incarnation is proved it fills and serves its own chunks, and its rounds
        // spare the entries of the one it replaced.
        cache.record_refresh(
            &rebuilt,
            TableProof {
                cursors: BTreeMap::from([(1, 11)]),
                source_version: SOURCE_VERSION,
                dirty: DirtySpan::Everything,
            },
        );
        let rebuilt_admission = cache.admit(&rebuilt, Instant::now());
        assert_eq!(
            fill(&cache, &rebuilt_admission, &rebuilt_key, at(LATER_MS)),
            Insert::Stored
        );
        assert_eq!(
            cache.entry_count(),
            2,
            "the entries of the old incarnation are not the new one's"
        );
        assert!(matches!(
            cache.lookup(&admission, &key, at(LATER_MS)),
            Lookup::Hit { .. }
        ));
    }

    #[test]
    fn a_table_round_spares_another_tables_entries() {
        let cache = cache();
        let admission = opened(&cache);
        let key = chunk_key_at(0);
        fill(&cache, &admission, &key, at(LATER_MS));

        // A whole-table change of another table reaches nothing here, even though that
        // table is registered and its round really runs.
        let _other = cache.admit(&other_table(), Instant::now());
        cache.record_refresh(
            &other_table(),
            TableProof {
                cursors: BTreeMap::from([(1, 3)]),
                source_version: SOURCE_VERSION,
                dirty: DirtySpan::Everything,
            },
        );
        assert_eq!(cache.entry_count(), 1);
        assert!(matches!(
            cache.lookup(&admission, &key, at(LATER_MS)),
            Lookup::Hit { .. }
        ));
    }

    #[test]
    fn an_idle_table_stops_being_refreshed_and_loses_its_entries() {
        let cache = cache();
        let admission = opened(&cache);
        let key = chunk_key_at(0);
        fill(&cache, &admission, &key, at(LATER_MS));
        assert_eq!(cache.tables_to_refresh(Instant::now()).len(), 1);

        let later = Instant::now() + IDLE_TABLE_TIMEOUT + Duration::from_secs(1);
        assert!(cache.tables_to_refresh(later).is_empty());
        assert_eq!(cache.entry_count(), 0);
    }

    #[test]
    fn the_byte_budget_bounds_the_entries() {
        // An empty result costs its key and the fixed overhead, so a budget of two of
        // them holds two.
        let per_entry = u64::from(
            Entry::weigh(&chunk_key_at(0), &payload(), &CachedAnnotations::default())
                .expect("the test entry fits a weight"),
        );
        let tiny =
            PromqlRollupCacheConfig::new(per_entry * 2, Duration::ZERO, CHUNK, REFRESH, MAX_AGE)
                .expect("the test configuration is valid");
        let cache = PromqlRollupCache::new(tiny);
        let admission = opened(&cache);
        for index in 0..6 {
            let key = chunk_key_at(index);
            assert_eq!(fill(&cache, &admission, &key, at(LATER_MS)), Insert::Stored);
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
        let positive = Duration::from_secs(1);
        assert_eq!(
            PromqlRollupCacheConfig::new(0, Duration::ZERO, CHUNK, positive, positive),
            Err(ConfigError::Bytes)
        );
        assert_eq!(
            PromqlRollupCacheConfig::new(
                1 << 20,
                Duration::ZERO,
                Duration::ZERO,
                positive,
                positive
            ),
            Err(ConfigError::Chunk)
        );
        assert_eq!(
            PromqlRollupCacheConfig::new(1 << 20, Duration::ZERO, CHUNK, Duration::ZERO, positive),
            Err(ConfigError::RefreshInterval)
        );
        // The backstop is a bound of its own: a zero one would stop serving every entry
        // the moment it was filled.
        assert_eq!(
            PromqlRollupCacheConfig::new(1 << 20, Duration::ZERO, CHUNK, positive, Duration::ZERO),
            Err(ConfigError::MaxAge)
        );
        // A zero tail is a valid configuration: it caches every point the query asks
        // for, which is what a test that runs at wall-clock time wants.
        let valid =
            PromqlRollupCacheConfig::new(1 << 20, Duration::ZERO, CHUNK, positive, positive)
                .expect("a positive configuration is valid");
        assert_eq!(valid.refresh_interval(), positive);
        assert_eq!(valid.max_age(), positive);
        assert_eq!(valid.max_bytes(), 1 << 20);
        assert_eq!(valid.chunk(), CHUNK);
        assert_eq!(valid.tail(), Duration::ZERO);
    }
}
