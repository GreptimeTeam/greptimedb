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

//! Frontend-local, read-through cache of PromQL range-query results.
//!
//! A key is the request's [`QueryIdentity`] plus the phase of the evaluation grid it reads;
//! an entry is the contiguous span of output points the cache has filled, as at most two
//! adjacent [`Fill`]s, served until `ttl` and weighted against `max_bytes`.

use std::cell::Cell;
use std::collections::HashMap;
use std::fmt;
#[cfg(any(test, feature = "testing"))]
use std::sync::Mutex;
#[cfg(any(test, feature = "testing"))]
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant, SystemTime};

use common_error::ext::BoxedError;
use common_recordbatch::recordbatch::merge_record_batches;
use common_recordbatch::{RecordBatch, RecordBatches};
use common_telemetry::warn;
use common_time::timestamp::TimeUnit;
use datatypes::arrow::array::{Array, BooleanArray, BooleanBuilder, TimestampMillisecondArray};
use datatypes::arrow::buffer::BooleanBuffer;
use datatypes::arrow::datatypes::{
    DataType as ArrowDataType, Schema as ArrowSchema, SchemaRef as ArrowSchemaRef,
    TimeUnit as ArrowTimeUnit,
};
use moka::ops::compute::{CompResult, Op};
use moka::sync::Cache;
use promql_parser::parser::EvalStmt;
use query::promql::label_values::signed_millis_since_epoch;
use query::promql::window::{WindowError, WindowGrid, is_windowable};
use servers_api::error::{self as server_error, ExecuteQuerySnafu, UnexpectedResultSnafu};
use snafu::ResultExt;
use table::metadata::TableId;

/// The placeholder a [`QueryIdentity`] prints instead of its query text.
const REDACTED_QUERY: &str = "<redacted>";

/// What every entry is charged beyond the bytes of its key and the rows it retains.
///
/// The entry, its two slots, the key's integers and the map's own bookkeeping are
/// heap-allocated too; without a fixed charge an empty result would weigh almost nothing and
/// the cache could hold unbounded entries.
const ENTRY_OVERHEAD_BYTES: u64 = 256;

/// What a retained [`Fill`] is charged beyond the rows it holds: the fill itself, the `Arc`
/// that keeps it alive, and the span it names.
const FILL_BYTES: u64 = 48;

/// What one field of a key's schema is charged beyond the bytes of its text.
const FIELD_BYTES: u64 = 64;

/// What packing two adjacent fills into one batch adds beyond the rows of both: the packed
/// batch's arrays and buffers, and the alignment `concat` rounds each new buffer up to.
const PACKED_BATCH_BYTES: u64 = 1024;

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
/// id: the metric engine alters a table in place when a new label appears, so a span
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
/// spans.
///
/// This is the reusable half of a request: it carries no window, so two requests
/// that ask for overlapping windows of the same query produce the same identity
/// and can share every span they have in common. A missing dimension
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
    /// under the same name is a different table with different rows, so a span
    /// keyed on the name would answer one table's points from another's rows.
    pub table_id: TableId,
    /// The evaluation step, in milliseconds.
    ///
    /// A span keyed on one grid must never be served to another, so the step is a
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
    /// one span with different deltas answer different points, and a key without it would
    /// serve one request's points to the other. Widening the allowlist has to keep this
    /// field; removing it is not a cleanup, it is a correctness bug waiting for that day.
    pub lookback_ms: i64,
    /// The planner that evaluated the query.
    pub route: QueryRoute,
    /// The output schema of the plan the spans were read from.
    ///
    /// Two requests over one table can carry the same `table_id` and still answer
    /// differently shaped rows, because an ALTER changes the schema in place. The
    /// dimension is what keeps the spans of one shape from answering the other, and it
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

impl QueryIdentity {
    /// The heap bytes the key's text holds, which is what an entry is charged for it.
    fn key_bytes(&self) -> u64 {
        [
            Some(&self.tenant),
            Some(&self.catalog),
            Some(&self.schema),
            Some(&self.query),
            Some(&self.source_table),
            self.alias.as_ref(),
            self.read_preference.as_ref(),
        ]
        .into_iter()
        .flatten()
        .map(|text| text_bytes(text))
        .fold(self.output_schema.bytes(), u64::saturating_add)
    }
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

/// A half-open `[start, end)` span of output grid points, in milliseconds.
///
/// Both bounds are points of the evaluation grid the span was planned from.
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

/// The key of one entry: a request's reusable half plus the phase of the grid it reads.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct IdentityPhase {
    identity: Arc<QueryIdentity>,
    /// The evaluation-grid phase of the request's first cacheable point: `start_ms` modulo
    /// the identity's step.
    phase_ms: i64,
}

/// One completed read's rows, kept as the immutable unit an entry is built from.
#[derive(Debug, Clone)]
pub struct Fill {
    /// The half-open output span the read covered, on the evaluation grid it planned from.
    pub span: TimeChunk,
    /// The rows the read answered for [`Fill::span`].
    pub rows: Arc<RecordBatches>,
    /// The heap bytes [`Fill::rows`] holds, which is what the entry retaining it is charged.
    pub retained_bytes: u64,
}

impl Fill {
    /// The fill of `span` holding `rows`.
    pub fn new(span: TimeChunk, rows: RecordBatches) -> Self {
        let retained_bytes = rows
            .iter()
            .map(|batch| batch.buffer_memory_size())
            .sum::<usize>();
        Self {
            span,
            rows: Arc::new(rows),
            retained_bytes: u64::try_from(retained_bytes).unwrap_or(u64::MAX),
        }
    }

    /// The millisecond just past the fill.
    fn end_ms(&self) -> i64 {
        self.span.end_ms()
    }
}

/// One entry: the contiguous span of output points the cache holds for one request shape, as
/// at most two adjacent fills.
#[derive(Debug)]
struct Value {
    first: Arc<Fill>,
    /// The fill that continues [`Value::first`], when the resident span is held as two:
    /// `first.span.end_ms() == second.span.start_ms()`.
    second: Option<Arc<Fill>>,
    /// The instant this entry stops being served, set by
    /// [`PromqlRollupCache::publish`] from the fill that started the span.
    deadline: Instant,
    /// The bytes this entry is charged, which the weigher returns as it is.
    weight: u32,
}

impl Value {
    /// The resident span: from the first fill's start to the last one's end.
    fn span(&self) -> TimeChunk {
        let end_ms = self
            .second
            .as_ref()
            .map_or_else(|| self.first.end_ms(), |second| second.end_ms());
        TimeChunk::new(self.first.span.start_ms(), end_ms)
    }
}

/// What one [`PromqlRollupCache::cover`] serves.
#[derive(Debug, Default)]
pub struct Cover {
    slices: Vec<(Arc<Fill>, TimeChunk)>,
    cursor: i64,
}

impl Cover {
    /// An answer the cache holds no points for, which may be served from `cursor` onward.
    fn empty(cursor: i64) -> Self {
        Self {
            slices: Vec::new(),
            cursor,
        }
    }

    /// The resident fills that answer the request, in time order, each with the part of its
    /// span the request serves.
    ///
    /// A slice is the fill's own span when the request serves it whole, so a caller can hand
    /// out the stored batches instead of cutting them.
    pub fn slices(&self) -> &[(Arc<Fill>, TimeChunk)] {
        &self.slices
    }

    /// The first millisecond the resident span does not answer.
    ///
    /// It is the request's own start when the cache answered nothing of it: a pan back to
    /// before the resident span is not a hit, because the points before it are not resident.
    pub fn cursor(&self) -> i64 {
        self.cursor
    }
}

/// What one [`PromqlRollupCache::publish`] did to the cache.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FillResult {
    /// Moka inserted a new entry or replaced the resident one.
    Stored,
    /// The fill was a no-op: the resident span already covered it, the entry kept its
    /// newer side across a gap, or a join could not be formed.
    Skipped,
    /// The fill's charge exceeded the configured budget or no cache weight can express it.
    TooLarge,
}

/// What placing one fill decided, before moka applies it.
enum Placement {
    Put(Arc<Value>),
    Nop,
    TooLarge,
}

/// Why a statement must not be cached.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BypassReason {
    /// The expression is outside the windowable allowlist
    /// ([`query::promql::window::is_windowable`]).
    NotWindowable,
    /// The statement's span or its step cannot be planned.
    InvalidSpan,
    /// The grid arithmetic cannot be represented.
    Overflow,
}

impl fmt::Display for BypassReason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NotWindowable => f.write_str("the expression is not windowable"),
            Self::InvalidSpan => f.write_str("the statement cannot be split into spans"),
            Self::Overflow => f.write_str("a span bound overflows the time grid"),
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

/// A statement planned against the cache: its evaluation grid, and the part of its coverage
/// whose points are old enough to be stored.
///
/// The cacheable region is `[first point, first point at or after the cutoff)`; every later
/// point is the tail, which is read directly and never stored.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SpanPlan {
    grid: WindowGrid,
    cacheable: TimeChunk,
}

impl SpanPlan {
    /// The grid the statement evaluates on.
    pub fn grid(&self) -> &WindowGrid {
        &self.grid
    }

    /// The points that may be stored, half-open: `[first point, first point at or after
    /// `now - tail`)`.
    ///
    /// Empty when every point is recent enough to be read directly.
    pub fn cacheable(&self) -> TimeChunk {
        self.cacheable
    }
}

/// Plans what part of `stmt` may be stored as of `now`.
///
/// The rule, in one place:
///
/// - the expression has to be inside the windowable allowlist, because only there does one
///   output point depend on nothing but its own window history — which is what makes the
///   rows of a completed read reusable for exactly the span it read;
/// - every point before `now - tail` is cacheable, and nothing at or after it is: those
///   points may still be receiving data, so they are read directly on every request.
///
/// Planning selects output points only: the evaluator still has to read the input history
/// each point folds.
pub fn plan_spans(
    stmt: &EvalStmt,
    tail: Duration,
    now: SystemTime,
) -> Result<SpanPlan, BypassReason> {
    if !is_windowable(&stmt.expr) {
        return Err(BypassReason::NotWindowable);
    }
    let grid = WindowGrid::of(stmt)?;
    let now_ms = signed_millis_since_epoch(now).map_err(|_| BypassReason::Overflow)?;
    let tail_ms = i64::try_from(tail.as_millis()).unwrap_or(i64::MAX);
    let cutoff_ms = now_ms.saturating_sub(tail_ms);

    // The first requested point that must be read directly because of the tail. The point
    // at the cutoff belongs to the tail: it is the first point `now - tail` may still move.
    let eligible = first_index_at_or_after(&grid, cutoff_ms)?;
    let eligible_ms = grid.point_ms(eligible)?;
    Ok(SpanPlan {
        grid,
        cacheable: TimeChunk::new(grid.start_ms(), eligible_ms),
    })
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

/// Why a [`PromqlRollupCacheConfig`] is unusable.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConfigError {
    /// The cache must be allowed some bytes.
    Bytes,
    /// An entry must live at least one millisecond, and no longer than the longest ttl
    /// moka accepts ([`MAX_TTL`]).
    Ttl,
}

impl fmt::Display for ConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Bytes => f.write_str("the cache byte budget must be positive"),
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
/// check; `max_bytes` and `ttl` both have to be positive, and `ttl` also has to fit
/// what moka's builder accepts ([`MAX_TTL`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PromqlRollupCacheConfig {
    max_bytes: u64,
    tail: Duration,
    ttl: Duration,
}

impl PromqlRollupCacheConfig {
    /// The validated configuration of a cache.
    pub fn new(max_bytes: u64, tail: Duration, ttl: Duration) -> Result<Self, ConfigError> {
        if max_bytes == 0 {
            return Err(ConfigError::Bytes);
        }
        if ttl.is_zero() || ttl > MAX_TTL {
            return Err(ConfigError::Ttl);
        }
        Ok(Self {
            max_bytes,
            tail,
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

    /// How long an entry is served, counted from the fill that started its span.
    pub fn ttl(&self) -> Duration {
        self.ttl
    }
}

/// The PromQL annotations (warnings and infos) one read recorded.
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
}

/// The bytes `fill` is charged beyond its key: the fill, and the rows it retains.
fn fill_bytes(fill: &Fill) -> Option<u64> {
    FILL_BYTES.checked_add(fill.retained_bytes)
}

/// The bytes an entry holding fills charged `fills` is charged: its own overhead, its key, and
/// one charge per fill.
///
/// The sum is checked rather than saturated: a value whose charge overflows is refused, never
/// charged the largest weight, because a few bytes would let a multi-gigabyte value outlive
/// the budget it does not fit.
fn entry_bytes(
    identity: &QueryIdentity,
    fills: impl IntoIterator<Item = Option<u64>>,
) -> Option<u64> {
    let mut bytes = ENTRY_OVERHEAD_BYTES.checked_add(identity.key_bytes())?;
    for fill in fills {
        bytes = bytes.checked_add(fill?)?;
    }
    Some(bytes)
}

/// The weight of an entry holding `first` and `second`, or [`None`] when the charge does not
/// fit a cache weight.
fn value_weight(
    identity: &QueryIdentity,
    first: Option<&Fill>,
    second: Option<&Fill>,
) -> Option<u32> {
    let fills = [first, second].into_iter().flatten().map(fill_bytes);
    u32::try_from(entry_bytes(identity, fills)?).ok()
}

/// The weight of an entry holding `kept` beside the two adjacent fills `left` and `right`
/// packed into one fill, which is what [`join`] would charge.
///
/// The packed fill carries the rows of both, so its charge follows from the two fills'
/// `retained_bytes` alone: it is known before a row is copied, which is what lets
/// [`PromqlRollupCache::place`] refuse a join the budget cannot keep and leave the resident
/// rows where they are.
fn packed_weight(identity: &QueryIdentity, kept: &Fill, left: &Fill, right: &Fill) -> Option<u32> {
    let rows = left.retained_bytes.checked_add(right.retained_bytes)?;
    let packed = FILL_BYTES.checked_add(rows.checked_add(PACKED_BATCH_BYTES)?)?;
    u32::try_from(entry_bytes(identity, [fill_bytes(kept), Some(packed)])?).ok()
}

/// The fill covering two adjacent fills, whose rows are physically joined into one batch.
///
/// Only the two fills on the edge being extended are joined; the rest of the entry keeps the
/// batches it was published with, so extending a growing span never copies its base.
fn join(left: &Fill, right: &Fill) -> Option<Fill> {
    let batches = left
        .rows
        .iter()
        .chain(right.rows.iter())
        .cloned()
        .collect::<Vec<_>>();
    let rows = match RecordBatches::try_new(left.rows.schema(), batches) {
        Ok(rows) => rows,
        Err(error) => {
            warn!(error; "the rollup cache cannot join two adjacent fills");
            return None;
        }
    };
    match one_batch(&rows) {
        Ok(joined) => Some(Fill::new(
            TimeChunk::new(left.span.start_ms(), right.end_ms()),
            joined,
        )),
        Err(error) => {
            warn!(error; "the rollup cache cannot pack two joined fills");
            None
        }
    }
}

/// The fill of `span` holding the rows of `fill` that fall inside it.
fn slice_fill(fill: &Fill, span: TimeChunk) -> Option<Fill> {
    let rows = slice_span(&fill.rows, span).ok()?;
    Some(Fill::new(span, rows))
}

/// The fills of `value` with `fill` prepended to them.
///
/// `fill` is adjacent to `value`'s first fill, so the two become the new first: the entry
/// holds two fills only when the fill meets the far end, and then the two it meets are joined
/// so that an entry never holds three.
fn prepended(value: &Value, fill: Fill) -> Option<(Arc<Fill>, Option<Arc<Fill>>)> {
    match &value.second {
        None => Some((Arc::new(fill), Some(Arc::clone(&value.first)))),
        Some(second) => Some((
            Arc::new(join(&fill, &value.first)?),
            Some(Arc::clone(second)),
        )),
    }
}

/// The fills of `value` with `fill` appended to them, which joins the two fills it meets for
/// the same reason [`prepended`] does.
fn appended(value: &Value, fill: Fill) -> Option<(Arc<Fill>, Option<Arc<Fill>>)> {
    match &value.second {
        None => Some((Arc::clone(&value.first), Some(Arc::new(fill)))),
        Some(second) => Some((
            Arc::clone(&value.first),
            Some(Arc::new(join(second, &fill)?)),
        )),
    }
}

/// A bounded, frontend-local, read-through cache of the spans PromQL range queries covered.
///
/// The cache is read-through: [`PromqlRollupCache::cover`] answers from memory or says it
/// cannot, and the caller executes storage and calls [`PromqlRollupCache::publish`]. Entries
/// leave for three reasons only — they reach [`PromqlRollupCacheConfig::ttl`], moka evicts
/// them once the byte budget is spent, or the reset endpoint empties the cache
/// ([`PromqlRollupCache::clear`]) — so nothing on the request path has to observe the source
/// at all. The cache is a bounded-staleness one: `ttl` is the whole freshness rule, and the
/// reset is its escape hatch.
///
/// One entry per request shape and grid holds the whole contiguous span the cache has filled
/// for it, so the questions the cache answers are the two moka alone cannot: which span is
/// resident (one `get`), and how a new fill joins it (one compute on the same key).
pub struct PromqlRollupCache {
    config: PromqlRollupCacheConfig,
    entries: Cache<IdentityPhase, Arc<Value>>,
    /// Exclusive for a reset, shared by everything that publishes.
    ///
    /// Same-key writes are already serialized by moka's per-key lock, so this is not about
    /// ordering two fills of one span; it is what keeps a reset from landing between the
    /// value a publication read and the value it stores. Different keys stay concurrent.
    publishing: RwLock<()>,
    /// How many selected slices were served from an existing entry.
    #[cfg(any(test, feature = "testing"))]
    hits: AtomicU64,
    /// Where a publication parks between reading the resident value and returning the
    /// operation that replaces it, so a test can make a reset meet it there.
    #[cfg(any(test, feature = "testing"))]
    publish_hook: Mutex<Option<Arc<dyn Fn() + Send + Sync>>>,
}

impl PromqlRollupCache {
    /// A cache bounded by `config`.
    pub fn new(config: PromqlRollupCacheConfig) -> Self {
        let entries = Cache::builder()
            .max_capacity(config.max_bytes())
            .time_to_live(config.ttl())
            .weigher(|_key: &IdentityPhase, value: &Arc<Value>| value.weight)
            .build();
        Self {
            config,
            entries,
            publishing: RwLock::new(()),
            #[cfg(any(test, feature = "testing"))]
            hits: AtomicU64::new(0),
            #[cfg(any(test, feature = "testing"))]
            publish_hook: Mutex::new(None),
        }
    }

    /// The configuration this cache enforces.
    pub fn config(&self) -> &PromqlRollupCacheConfig {
        &self.config
    }

    /// How many entries the cache holds once pending maintenance has run.
    ///
    /// No request path calls it: a lookup reads at most one entry and never walks the
    /// map. Tests state with it that a request filled exactly the span it read, or that
    /// it filled nothing because it never took the cached path.
    pub fn entry_count(&self) -> u64 {
        self.entries.run_pending_tasks();
        self.entries.entry_count()
    }

    /// The bytes the resident entries are charged once pending maintenance has run:
    /// their weights, summed.
    ///
    /// Like [`Self::entry_count`], no request path calls it and a lookup stays one map
    /// read.
    pub fn byte_count(&self) -> u64 {
        self.entries.run_pending_tasks();
        self.entries.weighted_size()
    }

    /// How many selected slices this cache has answered from an existing entry.
    ///
    /// Only a slice that joins the merged result advances it: a request the cache holds no
    /// prefix for, a miss and a fill never do.
    #[cfg(any(test, feature = "testing"))]
    pub fn hit_count(&self) -> u64 {
        self.hits.load(Ordering::SeqCst)
    }

    /// Records that one selected slice is served from an existing entry.
    ///
    /// The caller counts what it merges, not what it looked up: one entry holds the whole
    /// resident span, and a request can serve one slice of it or two.
    pub fn note_hit(&self) {
        #[cfg(any(test, feature = "testing"))]
        self.hits.fetch_add(1, Ordering::SeqCst);
    }

    /// Sets the hook [`PromqlRollupCache::publish`] runs between reading the resident value of
    /// its key and returning the operation that replaces it.
    ///
    /// A test parks a publication there to make a reset meet one that is already underway: the
    /// two are mutually exclusive, so the reset must wait for the publication to be stored
    /// before it stamps the cache.
    #[cfg(any(test, feature = "testing"))]
    pub fn set_publish_hook(&self, hook: Option<Arc<dyn Fn() + Send + Sync>>) {
        *self.publish_hook.lock().unwrap() = hook;
    }

    /// Runs the hook [`PromqlRollupCache::set_publish_hook`] installed, if one is.
    ///
    /// The mutex is released before the hook runs, so a hook that parks for a long time does
    /// not hold it while it does.
    #[cfg(any(test, feature = "testing"))]
    fn run_publish_hook(&self) {
        let hook = self.publish_hook.lock().unwrap().clone();
        if let Some(hook) = hook {
            hook();
        }
    }

    /// Empties the cache, dropping every entry of every request.
    ///
    /// This is the local reset behind `POST /debug/reset_promql_rollup_cache`; it does not
    /// touch source data or other frontends.
    ///
    /// A reset and a publication are mutually exclusive: it holds `publishing` exclusively, so
    /// it waits for every publication already underway, and none can start while it runs. An
    /// invalidation stamps the cache once and says nothing about what comes after it, so a
    /// fill whose compute read its value before the stamp would otherwise store it after the
    /// stamp and serve pre-reset rows afterwards.
    pub fn clear(&self) {
        let _reset = self.publishing.write().unwrap();
        self.entries.invalidate_all();
        self.entries.run_pending_tasks();
    }

    /// Plans what part of `stmt` may be stored as of `now`.
    ///
    /// The tail the plan leaves is the caller's to send to storage; its points are never
    /// cached.
    pub fn plan(&self, stmt: &EvalStmt, now: SystemTime) -> Result<SpanPlan, BypassReason> {
        plan_spans(stmt, self.config.tail(), now)
    }

    /// The part of `q` the resident span of `identity`'s grid answers, as of `now`.
    ///
    /// One `get`: the entry is the whole resident span, so the answer is either the contiguous
    /// part of it that starts where the request does, or nothing at all. A request that starts
    /// before the resident span is not a hit — the points before it are not resident, so the
    /// caller reads from its own first point and the fill that read publishes prepends,
    /// replaces or is dropped by [`PromqlRollupCache::publish`].
    pub fn cover(&self, identity: &Arc<QueryIdentity>, q: TimeChunk, now: Instant) -> Cover {
        let key = IdentityPhase {
            identity: Arc::clone(identity),
            phase_ms: q.start_ms().rem_euclid(identity.step_ms),
        };
        let Some(value) = self.entries.get(&key).filter(|value| now < value.deadline) else {
            return Cover::empty(q.start_ms());
        };
        let resident = value.span();
        if q.is_empty() || q.start_ms() < resident.start_ms() || q.start_ms() >= resident.end_ms() {
            return Cover::empty(q.start_ms());
        }
        // The served part ends where the request does or where the resident span does. It is
        // split only at the boundary between the two fills, and each part is the fill's own
        // span unless the request cuts it.
        let served_end = q.end_ms().min(resident.end_ms());
        let mut slices = Vec::with_capacity(2);
        let first_end = value.first.end_ms().min(served_end);
        if first_end > q.start_ms() {
            slices.push((
                Arc::clone(&value.first),
                TimeChunk::new(q.start_ms(), first_end),
            ));
        }
        if let Some(second) = &value.second {
            let start_ms = second.span.start_ms().max(q.start_ms());
            if served_end > start_ms {
                slices.push((Arc::clone(second), TimeChunk::new(start_ms, served_end)));
            }
        }
        Cover {
            slices,
            cursor: served_end,
        }
    }

    /// Whether a value holding `fill` alone would be within the configured byte budget.
    ///
    /// It is [`PromqlRollupCache::publish`]'s own charge, asked before the payload is packed:
    /// a caller that has to pack a read into the shape a fill holds pays that copy, so a span
    /// the cache cannot hold is refused first. A value no weight can express
    /// ([`value_weight`]) does not fit either.
    pub fn payload_fits(&self, identity: &Arc<QueryIdentity>, fill: &Fill) -> bool {
        let Some(weight) = value_weight(identity, Some(fill), None) else {
            return false;
        };
        u64::from(weight) <= self.config.max_bytes()
    }

    /// Publishes `fill` into the entry of `identity`'s grid.
    ///
    /// The fill is merged into whatever is resident, under moka's per-key lock, so two writes
    /// of one shape never interleave their merges:
    ///
    /// - nothing resident, a resident span that ends before a gap the fill starts after, or
    ///   one the fill covers: the fill becomes the entry, with a deadline of its own;
    /// - a resident span that starts after a gap the fill ends before: nothing, because the
    ///   entry keeps the newer data;
    /// - a resident span the fill touches: the fill is appended or prepended, and the entry
    ///   inherits the resident deadline, so a growing span is never served longer than the
    ///   fill that started it;
    /// - a partial overlap: the resident rows win on the overlap, so only the uncovered part
    ///   of the fill joins the entry;
    /// - a fill strictly inside the resident span: nothing, because every point of it is
    ///   answered already.
    ///
    /// A value whose charge does not fit the budget, or a weight, is not published at all:
    /// the resident span is left as it was rather than evicted for a fill the budget could
    /// never keep. A fill that only joins by packing an edge the budget cannot keep is refused
    /// before the pack, so the resident rows are neither copied nor replaced. An annotated read
    /// never reaches this method: a message belongs to the window that recorded it, not to the
    /// points it stored.
    ///
    /// A publication and a reset ([`PromqlRollupCache::clear`]) are mutually exclusive. The
    /// compute below reads the resident value and then returns the operation that replaces it,
    /// and an invalidation that landed between those two steps would be stamped before the
    /// fill is stored: the `Put` would then outlive the reset and serve pre-reset rows from
    /// then on. Holding `publishing` shared for the whole compute is what makes the reset wait
    /// instead; two publications of one key are already serialized by moka's per-key lock, and
    /// publications of different keys stay concurrent.
    ///
    /// Returns what the moka compute result reports: [`FillResult::Stored`] only for a real
    /// insert or replace, [`FillResult::TooLarge`] for a fill the budget or a weight refused,
    /// and [`FillResult::Skipped`] for a no-op.
    pub fn publish(&self, identity: &Arc<QueryIdentity>, fill: Fill) -> FillResult {
        let now = Instant::now();
        let key = IdentityPhase {
            identity: Arc::clone(identity),
            phase_ms: fill.span.start_ms().rem_euclid(identity.step_ms),
        };
        let _publishing = self.publishing.read().unwrap();
        let too_large = Cell::new(false);
        let computed = self.entries.entry(key).and_compute_with(|maybe| {
            let current = maybe.map(|entry| entry.into_value());
            #[cfg(any(test, feature = "testing"))]
            self.run_publish_hook();
            let (op, refused) = match self.place(identity, now, current, fill) {
                Placement::Put(value) => (Op::Put(value), false),
                Placement::Nop => (Op::Nop, false),
                Placement::TooLarge => (Op::Nop, true),
            };
            too_large.set(refused);
            op
        });
        match computed {
            CompResult::Inserted(_) | CompResult::ReplacedWith(_) => FillResult::Stored,
            CompResult::Unchanged(_) | CompResult::StillNone(_) | CompResult::Removed(_) => {
                if too_large.get() {
                    FillResult::TooLarge
                } else {
                    FillResult::Skipped
                }
            }
        }
    }

    /// What [`PromqlRollupCache::publish`] places into the value it finds.
    fn place(
        &self,
        identity: &QueryIdentity,
        now: Instant,
        current: Option<Arc<Value>>,
        fill: Fill,
    ) -> Placement {
        // An entry past its deadline is an absent one: it is replaced, never extended.
        let Some(current) = current.filter(|value| now < value.deadline) else {
            return self.weighed(identity, Arc::new(fill), None, now + self.config.ttl());
        };
        let resident = current.span();
        let span = fill.span;
        // One entry holds one span, so across a gap it keeps the side with newer data, not the
        // later write.
        if span.end_ms() < resident.start_ms() {
            return Placement::Nop;
        }
        let later = span.start_ms() > resident.end_ms();
        let covering = span.start_ms() <= resident.start_ms() && span.end_ms() >= resident.end_ms();
        if later || covering {
            return self.weighed(identity, Arc::new(fill), None, now + self.config.ttl());
        }
        if span.start_ms() >= resident.start_ms() && span.end_ms() <= resident.end_ms() {
            return Placement::Nop;
        }
        // Only the uncovered part of the fill joins the entry: the resident rows answer the
        // points the two share.
        let joined = if span.end_ms() == resident.start_ms() || span.start_ms() == resident.end_ms()
        {
            fill
        } else if span.start_ms() < resident.start_ms() {
            let Some(front) =
                slice_fill(&fill, TimeChunk::new(span.start_ms(), resident.start_ms()))
            else {
                return Placement::Nop;
            };
            front
        } else {
            let Some(back) = slice_fill(&fill, TimeChunk::new(resident.end_ms(), span.end_ms()))
            else {
                return Placement::Nop;
            };
            back
        };
        let prepend = joined.end_ms() == resident.start_ms();
        // An entry that already holds two fills packs the fill into the edge it meets, which
        // copies both. The charge that packed edge would be is known from the two fills alone,
        // so a join the budget or a weight cannot keep is refused here, before the copy: the
        // resident rows stay as they are, and a refresh that can never be kept stops paying
        // for the copy it would throw away.
        if let Some(second) = &current.second {
            let packed = if prepend {
                packed_weight(identity, second, &joined, &current.first)
            } else {
                packed_weight(identity, &current.first, second, &joined)
            };
            let Some(packed) = packed else {
                return Placement::TooLarge;
            };
            if u64::from(packed) > self.config.max_bytes() {
                return Placement::TooLarge;
            }
        }
        let extended = if prepend {
            prepended(&current, joined)
        } else {
            appended(&current, joined)
        };
        let Some((first, second)) = extended else {
            return Placement::Nop;
        };
        // The resident deadline is inherited: the new rows are served for as long as the rows
        // they join, not for a ttl of their own.
        self.weighed(identity, first, second, current.deadline)
    }

    /// The value of `first` and `second`, or [`Placement::TooLarge`] when its charge does
    /// not fit.
    fn weighed(
        &self,
        identity: &QueryIdentity,
        first: Arc<Fill>,
        second: Option<Arc<Fill>>,
        deadline: Instant,
    ) -> Placement {
        let Some(weight) = value_weight(identity, Some(first.as_ref()), second.as_deref()) else {
            return Placement::TooLarge;
        };
        if u64::from(weight) > self.config.max_bytes() {
            return Placement::TooLarge;
        }
        Placement::Put(Arc::new(Value {
            first,
            second,
            deadline,
            weight,
        }))
    }
}

/// The rows of `rows` whose timestamp falls inside `span`.
///
/// A hit answers a sub-span of the span it was stored under, and the points a read stored are
/// a sub-span of the window it read; either way the rows outside `span` belong to another
/// span of the request.
pub(crate) fn slice_span(
    rows: &RecordBatches,
    span: TimeChunk,
) -> server_error::Result<RecordBatches> {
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
/// A null-free millisecond column is compared without decoding it ([`millisecond_values`]);
/// every other column is decoded and converted row by row.
pub(crate) fn span_mask(
    batch: &RecordBatch,
    column: usize,
    span: TimeChunk,
) -> server_error::Result<BooleanArray> {
    let inside = |ms: i64| ms >= span.start_ms() && ms < span.end_ms();
    let array = batch.column(column);
    if let Some(timestamps) = millisecond_values(array) {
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

/// The millisecond values of `array`, when the mask can compare them without decoding them.
///
/// The span bounds are milliseconds, so a null-free millisecond column needs no conversion at
/// all: a timezone renames the instants rather than changing them, and its values are already
/// what the bounds are compared with.
pub(crate) fn millisecond_values(array: &dyn Array) -> Option<&TimestampMillisecondArray> {
    if !matches!(
        array.data_type(),
        ArrowDataType::Timestamp(ArrowTimeUnit::Millisecond, _)
    ) || array.null_count() != 0
    {
        return None;
    }
    array.as_any().downcast_ref::<TimestampMillisecondArray>()
}

/// The index of the column a window's rows are timestamped by.
///
/// The timestamp is the first timestamp-typed column, which is how a PromQL result
/// carries its evaluation grid whatever the column prefix is configured to.
pub(crate) fn timestamp_column(batch: &RecordBatch) -> server_error::Result<usize> {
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
pub(crate) fn timestamp_ms(
    batch: &RecordBatch,
    column: usize,
    row: usize,
) -> server_error::Result<i64> {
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

/// A copy of `rows`, which the cache hands out by shared reference: the batches themselves
/// stay shared, only the list of them is new.
pub(crate) fn clone_rows(rows: &RecordBatches) -> server_error::Result<RecordBatches> {
    RecordBatches::try_new(rows.schema(), rows.iter().cloned().collect())
        .map_err(BoxedError::new)
        .context(ExecuteQuerySnafu)
}

/// `rows` as one batch, which is what a published fill holds.
///
/// Rows that are already one batch keep their buffers.
pub(crate) fn one_batch(rows: &RecordBatches) -> server_error::Result<RecordBatches> {
    let schema = rows.schema();
    let batches = rows.iter().cloned().collect::<Vec<_>>();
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

#[cfg(any(test, feature = "testing"))]
pub(crate) mod test_support;

#[cfg(test)]
mod tests {
    use std::collections::hash_map::DefaultHasher;
    use std::hash::{Hash, Hasher};
    use std::sync::Barrier;

    use datatypes::arrow::datatypes::{DataType as ArrowDataType, Field};

    use super::test_support::{
        HEAD_MS, SPAN_MS, SPAN_STEPS, STEP_MS, TABLE_ID, TTL, at, cache, identity, instants, marks,
        points_in, rows_marked, shared, span, stmt_from,
    };
    use super::*;

    /// The hash a schema keys an entry by.
    fn hash_of(schema: &PlanSchema) -> u64 {
        let mut hasher = DefaultHasher::new();
        schema.hash(&mut hasher);
        hasher.finish()
    }

    /// A wall clock far enough past every test window that no point is in its tail.
    const LATER_MS: i64 = HEAD_MS + 24 * 3_600_000;
    /// The id a table created under a name another table was dropped from gets.
    const RECREATED_TABLE_ID: TableId = 2048;

    /// A fill of `span` holding one row per grid point of it, carrying `value`.
    fn marked(span: TimeChunk, value: i64) -> Fill {
        Fill::new(span, rows_marked(&points_in(span), value))
    }

    /// A fill of `span` holding one row per grid point of it.
    fn filled(span: TimeChunk) -> Fill {
        marked(span, 0)
    }

    /// Publishes `fill` as the test identity's rows.
    fn publish(cache: &PromqlRollupCache, fill: Fill) {
        cache.publish(&shared(), fill);
    }

    /// What the cache serves a request for `query` of the test identity.
    fn served(cache: &PromqlRollupCache, query: TimeChunk) -> Cover {
        served_at(cache, query, Instant::now())
    }

    /// What the cache serves a request for `query` of the test identity as of `now`.
    fn served_at(cache: &PromqlRollupCache, query: TimeChunk, now: Instant) -> Cover {
        cache.cover(&shared(), query, now)
    }

    /// The fills that answer a request for `query`, which the resident span must cover whole.
    fn fills(cache: &PromqlRollupCache, query: TimeChunk) -> Vec<(Arc<Fill>, TimeChunk)> {
        let cover = served(cache, query);
        assert_eq!(
            query.end_ms(),
            cover.cursor(),
            "the resident span covers {query:?}"
        );
        cover.slices().to_vec()
    }

    /// The plan of `stmt` as of `now`, or a panic when the statement bypasses.
    fn planned(cache: &PromqlRollupCache, stmt: &EvalStmt, now: SystemTime) -> SpanPlan {
        cache
            .plan(stmt, now)
            .unwrap_or_else(|reason| panic!("the statement should plan: {reason}"))
    }

    #[test]
    fn the_tail_is_measured_from_now_not_from_the_query_end() {
        let cache = cache();
        let stmt = stmt_from("rate(http_requests_total[5m])", HEAD_MS, 40, STEP_MS);
        // A wall clock inside the statement's own coverage puts the last points in the tail
        // even though the query asks for them.
        let now_ms = HEAD_MS + SPAN_MS;
        let plan = planned(&cache, &stmt, at(now_ms));
        assert_eq!(TimeChunk::new(HEAD_MS, now_ms), plan.cacheable());
    }

    #[test]
    fn the_cacheable_region_ends_at_the_first_point_at_the_cutoff() {
        // A cutoff that falls between two grid points ends the cacheable region at the first
        // point at or after it: the point on the cutoff itself is a tail point, because that
        // is the first instant a write can still move.
        let cache = cache();
        let stmt = stmt_from("rate(http_requests_total[5m])", HEAD_MS, 10, STEP_MS);
        let plan = planned(&cache, &stmt, at(HEAD_MS + 3 * STEP_MS + 1));
        assert_eq!(
            TimeChunk::new(HEAD_MS, HEAD_MS + 4 * STEP_MS),
            plan.cacheable()
        );

        // A cutoff before the first point leaves nothing cacheable, so the whole request is a
        // tail read.
        let plan = planned(&cache, &stmt, at(HEAD_MS - 1));
        assert!(plan.cacheable().is_empty());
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
            cache.plan(&stmt, at(LATER_MS)),
            Err(BypassReason::InvalidSpan)
        );
    }

    #[test]
    fn a_non_windowable_expression_bypasses_the_cache() {
        let cache = cache();
        let stmt = stmt_from("http_requests_total + 1", HEAD_MS, 10, STEP_MS);
        assert_eq!(
            cache.plan(&stmt, at(LATER_MS)),
            Err(BypassReason::NotWindowable)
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
    fn a_cold_fill_is_served_whole() {
        let cache = cache();
        let resident = span(HEAD_MS, SPAN_STEPS);
        publish(&cache, marked(resident, 1));

        let cover = served(&cache, resident);

        assert_eq!(1, cover.slices().len(), "the whole span is one slice");
        let (fill, slice) = &cover.slices()[0];
        assert_eq!(&resident, slice, "the request serves the fill whole");
        assert_eq!(&resident, &fill.span);
        assert_eq!(points_in(resident), instants(&fill.rows));
        assert_eq!(vec![1; SPAN_STEPS as usize], marks(&fill.rows));
        assert_eq!(resident.end_ms(), cover.cursor());
        assert_eq!(1, cache.entry_count(), "the fill is the one entry");
        assert_eq!(0, cache.hit_count(), "a lookup counts no hit of its own");
    }

    #[test]
    fn a_cold_cover_misses_and_points_at_the_requests_start() {
        let cache = cache();
        let resident = span(HEAD_MS, SPAN_STEPS);
        let request = span(HEAD_MS + 40 * STEP_MS, SPAN_STEPS);

        let cover = served(&cache, request);

        assert!(cover.slices().is_empty());
        assert_eq!(
            request.start_ms(),
            cover.cursor(),
            "nothing of it is resident"
        );
        assert_eq!(0, cache.entry_count(), "a miss stores nothing");
        // A pan back to before the resident span is not a hit either: the points before it
        // are not resident, so the request reads from its own first point.
        publish(&cache, filled(resident));
        let back = span(HEAD_MS - SPAN_STEPS, SPAN_STEPS);
        let cover = served(&cache, back);
        assert!(cover.slices().is_empty());
        assert_eq!(
            back.start_ms(),
            cover.cursor(),
            "a request that starts before the resident span reads from its own first point"
        );
    }

    #[test]
    fn an_append_and_a_prepend_keep_the_opposite_side() {
        let cache = cache();
        let identity = shared();
        let first = marked(span(HEAD_MS, SPAN_STEPS), 1);
        let first_rows = Arc::clone(&first.rows);
        cache.publish(&identity, first);

        // Appended: the resident fill is the first slot still, and the new one is the second.
        let second = marked(span(HEAD_MS + SPAN_MS, SPAN_STEPS), 2);
        let second_rows = Arc::clone(&second.rows);
        cache.publish(&identity, second);
        let slices = fills(&cache, span(HEAD_MS, 2 * SPAN_STEPS));
        assert_eq!(2, slices.len(), "the span is held as two fills");
        assert!(
            Arc::ptr_eq(&slices[0].0.rows, &first_rows),
            "an append adds a slot rather than copying the resident fill"
        );
        assert!(Arc::ptr_eq(&slices[1].0.rows, &second_rows));
        assert_eq!(1, cache.entry_count(), "the append extended one entry");

        // Prepended: the fill it meets is joined with it, so the far side is the one that
        // keeps the rows it was published with.
        let third = marked(span(HEAD_MS - SPAN_MS, SPAN_STEPS), 3);
        cache.publish(&identity, third);
        let slices = fills(&cache, span(HEAD_MS - SPAN_MS, 3 * SPAN_STEPS));
        assert_eq!(2, slices.len(), "a prepend leaves two fills as well");
        assert_eq!(
            span(HEAD_MS - SPAN_MS, 2 * SPAN_STEPS),
            slices[0].0.span,
            "the prepended fill and the fill it met are joined"
        );
        assert!(Arc::ptr_eq(&slices[1].0.rows, &second_rows));
        assert_eq!(
            [3; SPAN_STEPS as usize]
                .iter()
                .chain([1; SPAN_STEPS as usize].iter())
                .copied()
                .collect::<Vec<_>>(),
            marks(&slices[0].0.rows),
            "the joined fill keeps the rows of both, in time order"
        );
        assert_eq!(1, cache.entry_count());
    }

    #[test]
    fn a_third_fill_in_one_direction_joins_only_the_edge() {
        let cache = cache();
        let identity = shared();
        let first = marked(span(HEAD_MS, SPAN_STEPS), 1);
        let first_rows = Arc::clone(&first.rows);
        cache.publish(&identity, first);
        let second = marked(span(HEAD_MS + SPAN_MS, SPAN_STEPS), 2);
        let second_rows = Arc::clone(&second.rows);
        cache.publish(&identity, second);

        cache.publish(
            &identity,
            marked(span(HEAD_MS + 2 * SPAN_MS, SPAN_STEPS), 3),
        );

        let slices = fills(&cache, span(HEAD_MS, 3 * SPAN_STEPS));
        assert_eq!(2, slices.len(), "an entry never holds three fills");
        assert!(
            Arc::ptr_eq(&slices[0].0.rows, &first_rows),
            "the base of a growing span is never copied"
        );
        assert_eq!(
            span(HEAD_MS + SPAN_MS, 2 * SPAN_STEPS),
            slices[1].0.span,
            "only the two fills on the edge that grew are joined"
        );
        assert!(
            !Arc::ptr_eq(&slices[1].0.rows, &second_rows),
            "the joined edge is a copy"
        );
        assert_eq!(1, slices[1].0.rows.iter().count(), "and one batch");
        assert_eq!(
            [2; SPAN_STEPS as usize]
                .iter()
                .chain([3; SPAN_STEPS as usize].iter())
                .copied()
                .collect::<Vec<_>>(),
            marks(&slices[1].0.rows)
        );
        assert_eq!(
            points_in(span(HEAD_MS + SPAN_MS, 2 * SPAN_STEPS)),
            instants(&slices[1].0.rows)
        );
    }

    #[test]
    fn a_fill_that_covers_the_resident_span_replaces_it() {
        let cache = cache();
        publish(&cache, marked(span(HEAD_MS + SPAN_MS, SPAN_STEPS), 1));

        // The newer read covers every resident point and more, so every point it holds is its
        // own: a covering fill is a replacement, not a merge.
        publish(&cache, marked(span(HEAD_MS, 2 * SPAN_STEPS), 2));

        let slices = fills(&cache, span(HEAD_MS, 2 * SPAN_STEPS));
        assert_eq!(1, slices.len());
        assert_eq!(span(HEAD_MS, 2 * SPAN_STEPS), slices[0].0.span);
        assert_eq!(vec![2; 2 * SPAN_STEPS as usize], marks(&slices[0].0.rows));
        assert_eq!(1, cache.entry_count());
    }

    #[test]
    fn a_fill_inside_the_resident_span_is_dropped() {
        let cache = cache();
        publish(&cache, marked(span(HEAD_MS, 2 * SPAN_STEPS), 1));

        // Every point of the fill is resident already, so the resident rows answer them and
        // the fill changes nothing.
        publish(&cache, marked(span(HEAD_MS + SPAN_MS, SPAN_STEPS), 2));

        let slices = fills(&cache, span(HEAD_MS, 2 * SPAN_STEPS));
        assert_eq!(1, slices.len());
        assert_eq!(span(HEAD_MS, 2 * SPAN_STEPS), slices[0].0.span);
        assert_eq!(
            vec![1; 2 * SPAN_STEPS as usize],
            marks(&slices[0].0.rows),
            "the contained fill left the resident rows alone"
        );
    }

    #[test]
    fn a_partial_overlap_keeps_the_resident_rows() {
        // A fill that reaches back over the resident start supplies only the points before
        // it: the resident rows answer the overlap, so no point is served twice.
        let front = cache();
        publish(&front, marked(span(HEAD_MS, 2 * SPAN_STEPS), 1));
        publish(&front, marked(span(HEAD_MS - SPAN_MS, 2 * SPAN_STEPS), 2));

        let slices = fills(&front, span(HEAD_MS - SPAN_MS, 3 * SPAN_STEPS));
        assert_eq!(2, slices.len());
        assert_eq!(span(HEAD_MS - SPAN_MS, SPAN_STEPS), slices[0].0.span);
        assert_eq!(vec![2; SPAN_STEPS as usize], marks(&slices[0].0.rows));
        assert_eq!(span(HEAD_MS, 2 * SPAN_STEPS), slices[1].0.span);
        assert_eq!(
            vec![1; 2 * SPAN_STEPS as usize],
            marks(&slices[1].0.rows),
            "the overlap is answered by the resident fill"
        );

        // The same on the far side: only the points past the resident end are new.
        let back = cache();
        publish(&back, marked(span(HEAD_MS, 2 * SPAN_STEPS), 1));
        publish(&back, marked(span(HEAD_MS + SPAN_MS, 2 * SPAN_STEPS), 2));
        let slices = fills(&back, span(HEAD_MS, 3 * SPAN_STEPS));
        assert_eq!(2, slices.len());
        assert_eq!(span(HEAD_MS, 2 * SPAN_STEPS), slices[0].0.span);
        assert_eq!(vec![1; 2 * SPAN_STEPS as usize], marks(&slices[0].0.rows));
        assert_eq!(span(HEAD_MS + 2 * SPAN_MS, SPAN_STEPS), slices[1].0.span);
        assert_eq!(vec![2; SPAN_STEPS as usize], marks(&slices[1].0.rows));
    }

    #[test]
    fn a_fill_after_a_gap_replaces_the_resident_span() {
        let cache = cache();
        publish(&cache, marked(span(HEAD_MS, SPAN_STEPS), 1));

        // A gap: the two spans are not contiguous, so one entry cannot hold both, and the
        // fill holds the newer data.
        publish(&cache, marked(span(HEAD_MS + 2 * SPAN_MS, SPAN_STEPS), 2));

        let slices = fills(&cache, span(HEAD_MS + 2 * SPAN_MS, SPAN_STEPS));
        assert_eq!(1, slices.len());
        assert_eq!(span(HEAD_MS + 2 * SPAN_MS, SPAN_STEPS), slices[0].0.span);
        assert_eq!(vec![2; SPAN_STEPS as usize], marks(&slices[0].0.rows));
        assert_eq!(1, cache.entry_count());
        assert!(
            served(&cache, span(HEAD_MS, SPAN_STEPS))
                .slices()
                .is_empty(),
            "the span before the gap is gone"
        );
    }

    #[test]
    fn a_fill_before_a_gap_leaves_the_resident_span_and_its_deadline() {
        let cache = cache();
        let resident = span(HEAD_MS + 2 * SPAN_MS, SPAN_STEPS);
        publish(&cache, marked(resident, 1));
        let mid = Instant::now();

        // The fill holds older data than the resident span, so the entry keeps the resident
        // one, under the deadline it already had.
        publish(&cache, marked(span(HEAD_MS, SPAN_STEPS), 2));

        let slices = fills(&cache, resident);
        assert_eq!(1, slices.len());
        assert_eq!(resident, slices[0].0.span);
        assert_eq!(vec![1; SPAN_STEPS as usize], marks(&slices[0].0.rows));
        assert!(
            served_at(&cache, resident, mid + TTL).slices().is_empty(),
            "the dropped fill does not renew the resident deadline"
        );
    }

    #[test]
    fn an_entry_never_outlives_the_fill_that_started_it() {
        // Every write restarts moka's own clock, which is why the entry also carries the
        // deadline of the fill that started its span: extending the span must not extend how
        // long the oldest rows are served. Only `cover` decides what is served as of an
        // instant, so the deadline is read rather than waited out.
        let cache = cache();
        let first = span(HEAD_MS, SPAN_STEPS);
        publish(&cache, filled(first));
        // Taken between the two writes, and so within the first fill's deadline by a ttl.
        let mid = Instant::now();
        publish(&cache, filled(span(HEAD_MS + SPAN_MS, SPAN_STEPS)));

        // The second fill inherited the first one's deadline: a ttl after the write that
        // extended the span, nothing of the entry is served.
        assert!(
            served_at(&cache, first, mid + TTL).slices().is_empty(),
            "the fill that started the span is not served past its deadline"
        );
        assert!(
            served_at(&cache, span(HEAD_MS + SPAN_MS, SPAN_STEPS), mid + TTL)
                .slices()
                .is_empty(),
            "and neither is the half the later fill added"
        );

        // Before the deadline both fills of the entry are served.
        let both = span(HEAD_MS, 2 * SPAN_STEPS);
        let cover = served_at(&cache, both, mid);
        assert_eq!(
            2,
            cover.slices().len(),
            "both fills of the entry are served"
        );
        assert_eq!(both.end_ms(), cover.cursor());
    }

    #[test]
    fn a_reset_never_lands_behind_a_publication_that_is_underway() {
        let cache = Arc::new(cache());
        let resident = span(HEAD_MS, SPAN_STEPS);

        // The publication parks inside its compute: it has read the value it found, and it has
        // not returned the operation that stores the fill yet. That is the window a reset must
        // not land in.
        let parked = Arc::new(Barrier::new(2));
        let release = Arc::new(Barrier::new(2));
        cache.set_publish_hook(Some(Arc::new({
            let parked = Arc::clone(&parked);
            let release = Arc::clone(&release);
            move || {
                parked.wait();
                release.wait();
            }
        })));

        let writer = {
            let cache = Arc::clone(&cache);
            std::thread::spawn(move || publish(&cache, filled(resident)))
        };
        parked.wait();

        // The reset runs while that fill is on its way in. It waits for the publication, so it
        // stamps the cache after the fill was stored and never before.
        let clearing = Arc::new(Barrier::new(2));
        let resetter = {
            let cache = Arc::clone(&cache);
            let clearing = Arc::clone(&clearing);
            std::thread::spawn(move || {
                clearing.wait();
                cache.clear();
            })
        };
        clearing.wait();
        release.wait();
        writer.join().expect("the writer thread finished");
        resetter.join().expect("the reset thread finished");
        cache.set_publish_hook(None);

        assert!(
            served(&cache, resident).slices().is_empty(),
            "the fill that was underway when the reset ran is not served afterwards"
        );
        assert_eq!(0, cache.entry_count(), "the reset left no entry behind");
    }

    #[test]
    fn an_overweight_fill_leaves_the_resident_span_alone() {
        let identity = identity();
        let first = filled(span(HEAD_MS, SPAN_STEPS));
        let second = filled(span(HEAD_MS + SPAN_MS, SPAN_STEPS));
        let one =
            u64::from(value_weight(&identity, Some(&first), None).expect("one fill fits a weight"));
        let both = u64::from(
            value_weight(&identity, Some(&first), Some(&second)).expect("two fills fit a weight"),
        );
        assert!(both > one);

        // A budget that holds one fill and not two: the append is refused whole, and the
        // resident fill stays instead of being evicted for a value the budget cannot keep.
        let cache = PromqlRollupCache::new(
            PromqlRollupCacheConfig::new(both - 1, Duration::ZERO, TTL)
                .expect("the test configuration is valid"),
        );
        let shared = shared();
        assert_eq!(FillResult::Stored, cache.publish(&shared, first));
        assert_eq!(1, cache.entry_count());
        assert_eq!(FillResult::TooLarge, cache.publish(&shared, second));

        assert_eq!(1, cache.entry_count());
        let cover = served(&cache, span(HEAD_MS, SPAN_STEPS));
        assert_eq!(1, cover.slices().len());
        assert_eq!(span(HEAD_MS, SPAN_STEPS), cover.slices()[0].0.span);
        assert!(
            served(&cache, span(HEAD_MS + SPAN_MS, SPAN_STEPS))
                .slices()
                .is_empty(),
            "the fill the budget could not hold was not published at all"
        );
    }

    #[test]
    fn a_join_the_budget_cannot_keep_is_refused_before_it_copies() {
        // Two fills resident and a third that only joins by packing the second. The charge the
        // pack would be follows from the two fills alone, so a budget that cannot hold it
        // refuses the fill before the pack instead of copying rows it then throws away.
        let identity = identity();
        let first = marked(span(HEAD_MS, 2 * SPAN_STEPS), 1);
        let second = marked(span(HEAD_MS + 2 * SPAN_MS, 2 * SPAN_STEPS), 2);
        let third = marked(span(HEAD_MS + 4 * SPAN_MS, 2 * SPAN_STEPS), 3);
        let first_rows = Arc::clone(&first.rows);
        let second_rows = Arc::clone(&second.rows);
        let two = u64::from(
            value_weight(&identity, Some(&first), Some(&second)).expect("two fills fit a weight"),
        );
        let packed = u64::from(
            packed_weight(&identity, &first, &second, &third)
                .expect("the packed edge fits a weight"),
        );
        assert!(
            packed > two,
            "the packed edge is charged the rows of both fills and more"
        );
        let cache = PromqlRollupCache::new(
            PromqlRollupCacheConfig::new(packed - 1, Duration::ZERO, TTL)
                .expect("the test configuration is valid"),
        );
        let shared = shared();
        cache.publish(&shared, first);
        cache.publish(&shared, second);
        let resident = span(HEAD_MS, 4 * SPAN_STEPS);
        assert_eq!(
            2,
            served(&cache, resident).slices().len(),
            "the budget holds the two adjacent fills"
        );

        assert_eq!(FillResult::TooLarge, cache.publish(&shared, third));

        let cover = served(&cache, resident);
        assert_eq!(
            resident.end_ms(),
            cover.cursor(),
            "the refused fill left the resident span as it was"
        );
        assert_eq!(2, cover.slices().len(), "the refused fill added nothing");
        assert!(
            Arc::ptr_eq(&cover.slices()[0].0.rows, &first_rows),
            "the refused pack did not copy the base"
        );
        assert!(
            Arc::ptr_eq(&cover.slices()[1].0.rows, &second_rows),
            "the refused pack did not copy the edge it would have joined"
        );
        assert_eq!(
            span(HEAD_MS + 2 * SPAN_MS, 2 * SPAN_STEPS),
            cover.slices()[1].0.span
        );
        assert_eq!(1, cache.entry_count());
    }

    #[test]
    fn a_charge_that_does_not_fit_a_weight_is_refused() {
        let cache = cache();
        let shared = shared();
        let resident = span(HEAD_MS, SPAN_STEPS);
        cache.publish(&shared, filled(resident));

        // A weight is a `u32`, and a fill whose charge overflows one must be refused rather
        // than clamped: charging it the largest weight would let it stay resident.
        let huge = Fill {
            retained_bytes: u64::MAX,
            ..filled(span(HEAD_MS + SPAN_MS, SPAN_STEPS))
        };
        assert_eq!(None, value_weight(&identity(), Some(&huge), None));
        assert!(!cache.payload_fits(&shared, &huge));
        assert_eq!(FillResult::TooLarge, cache.publish(&shared, huge));

        let cover = served(&cache, resident);
        assert_eq!(1, cover.slices().len());
        assert_eq!(&resident, &cover.slices()[0].0.span);
        assert_eq!(1, cache.entry_count());
    }

    #[test]
    fn publishing_reports_stored_skipped_and_too_large() {
        let cache = cache();
        let shared = shared();
        let resident = span(HEAD_MS, 4 * SPAN_STEPS);

        assert_eq!(
            FillResult::Stored,
            cache.publish(&shared, filled(resident)),
            "a cold fill is inserted"
        );
        assert_eq!(
            FillResult::Stored,
            cache.publish(&shared, filled(resident)),
            "a covering fill replaces the resident entry"
        );
        assert_eq!(
            FillResult::Skipped,
            cache.publish(&shared, filled(span(HEAD_MS + SPAN_MS, SPAN_STEPS))),
            "a fill inside the resident span is a no-op"
        );

        let huge = Fill {
            retained_bytes: u64::MAX,
            ..filled(span(HEAD_MS + 4 * SPAN_MS, SPAN_STEPS))
        };
        assert_eq!(FillResult::TooLarge, cache.publish(&shared, huge));
        assert_eq!(1, cache.entry_count(), "only the stored entry remains");
    }

    #[test]
    fn an_empty_fill_still_covers_its_span() {
        // A read that answered no rows still covered its span, so its absence of rows is the
        // answer for those points and they are served rather than read again.
        let cache = cache();
        let resident = span(HEAD_MS, SPAN_STEPS);
        let empty = Fill::new(resident, rows_marked(&[], 0));
        publish(&cache, empty.clone());

        let cover = served(&cache, resident);

        assert_eq!(1, cover.slices().len());
        assert!(instants(&cover.slices()[0].0.rows).is_empty());
        assert!(
            cache.payload_fits(&shared(), &empty),
            "a span of empty rows is charged the key and the overhead, and fits"
        );
    }

    #[test]
    fn a_span_of_another_table_incarnation_is_another_entry() {
        let cache = cache();
        let resident = span(HEAD_MS, SPAN_STEPS);
        publish(&cache, filled(resident));

        // Dropping the table and creating it again under the same name leaves the request
        // otherwise identical and changes only the id the name resolves to.
        let recreated = Arc::new(QueryIdentity {
            table_id: RECREATED_TABLE_ID,
            ..identity()
        });
        let cover = cache.cover(&recreated, resident, Instant::now());
        assert!(
            cover.slices().is_empty(),
            "the key is another incarnation's, so nothing answers it"
        );
        assert_eq!(
            cache.entry_count(),
            1,
            "the span of the table that still exists is untouched"
        );
        assert_eq!(1, served(&cache, resident).slices().len());
    }

    #[test]
    fn a_span_of_another_output_schema_is_another_entry() {
        let cache = cache();
        let resident = span(HEAD_MS, SPAN_STEPS);
        publish(&cache, filled(resident));

        // The metric engine alters a table in place when a new label appears: the name,
        // the id it resolves to, and every other dimension stay the same, and only the
        // shape of the rows changes, so a span of the table before the ALTER must not
        // answer the request after it.
        let altered = Arc::new(QueryIdentity {
            output_schema: PlanSchema::of(&ArrowSchema::new(vec![
                Field::new("greptime_value", ArrowDataType::Float64, true),
                Field::new("host", ArrowDataType::Utf8, true),
            ])),
            ..identity()
        });
        let cover = cache.cover(&altered, resident, Instant::now());
        assert!(cover.slices().is_empty());
        // ... while the shape that filled it is served.
        assert_eq!(1, served(&cache, resident).slices().len());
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

    #[tokio::test]
    async fn an_entry_older_than_the_ttl_never_serves() {
        // A ttl short enough to wait out: the age moka counts is the cache's whole
        // freshness rule, so an entry leaves by reaching it and for no other reason.
        let config =
            PromqlRollupCacheConfig::new(1 << 20, Duration::ZERO, Duration::from_millis(50))
                .expect("the test configuration is valid");
        let cache = PromqlRollupCache::new(config);
        let resident = span(HEAD_MS, SPAN_STEPS);
        publish(&cache, filled(resident));
        assert_eq!(1, served(&cache, resident).slices().len());

        tokio::time::sleep(Duration::from_millis(200)).await;

        // Past the ttl nothing is served, even though nothing else happened: the age
        // alone decides.
        assert!(served(&cache, resident).slices().is_empty());
    }

    #[test]
    fn the_byte_budget_bounds_the_entries() {
        // An empty fill costs its key and the fixed overhead, so a budget of two of them
        // holds two entries.
        let per_entry = u64::from(
            value_weight(&identity(), Some(&filled(span(HEAD_MS, SPAN_STEPS))), None)
                .expect("the test fill fits a weight"),
        );
        let tiny = PromqlRollupCacheConfig::new(per_entry * 2, Duration::ZERO, TTL)
            .expect("the test configuration is valid");
        let cache = PromqlRollupCache::new(tiny);
        for index in 0..6u32 {
            let identity = Arc::new(QueryIdentity {
                table_id: TABLE_ID + index,
                ..identity()
            });
            cache.publish(&identity, filled(span(HEAD_MS, SPAN_STEPS)));
        }
        assert_eq!(cache.entry_count(), 2);
    }

    #[test]
    fn a_long_key_is_charged_to_the_entry_that_holds_it() {
        // An empty result holds no rows, so its key is what it costs: a long selector
        // returning nothing must not be charged like a short one.
        let short = identity();
        let selector = format!(
            "rate(http_requests_total{{code=\"{}\"}}[5m])",
            "5".repeat(200)
        );
        let long = QueryIdentity {
            query: selector.clone(),
            ..identity()
        };
        let fill = filled(span(HEAD_MS, SPAN_STEPS));

        let short_weight = u64::from(
            value_weight(&short, Some(&fill), None).expect("the short key fits a weight"),
        );
        let long_weight =
            u64::from(value_weight(&long, Some(&fill), None).expect("the long key fits a weight"));
        assert_eq!(
            short_weight,
            ENTRY_OVERHEAD_BYTES + FILL_BYTES + fill.retained_bytes + short.key_bytes()
        );
        assert_eq!(
            long_weight - short_weight,
            u64::try_from(selector.len() - identity().query.len()).unwrap(),
            "the entry is charged every byte the key's text holds"
        );
    }

    #[test]
    fn configuration_validation_rejects_disabled_bounds() {
        assert_eq!(
            PromqlRollupCacheConfig::new(0, Duration::ZERO, TTL),
            Err(ConfigError::Bytes)
        );
        assert_eq!(
            PromqlRollupCacheConfig::new(1 << 20, Duration::ZERO, Duration::ZERO),
            Err(ConfigError::Ttl)
        );
        // A zero tail is a valid configuration: it caches every point the query asks
        // for, which is what a test that runs at wall-clock time wants.
        let valid = PromqlRollupCacheConfig::new(1 << 20, Duration::ZERO, TTL)
            .expect("a positive configuration is valid");
        assert_eq!(valid.max_bytes(), 1 << 20);
        assert_eq!(valid.tail(), Duration::ZERO);
        assert_eq!(valid.ttl(), TTL);
        // The longest ttl moka accepts is valid, and a millisecond more is not: a longer
        // one would panic the builder instead of failing here.
        assert!(PromqlRollupCacheConfig::new(1 << 20, Duration::ZERO, MAX_TTL).is_ok());
        assert_eq!(
            PromqlRollupCacheConfig::new(
                1 << 20,
                Duration::ZERO,
                MAX_TTL + Duration::from_millis(1)
            ),
            Err(ConfigError::Ttl)
        );
    }
}
