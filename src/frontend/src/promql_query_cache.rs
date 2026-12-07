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
//! A key is the request's [`QueryIdentity`] plus the half-open output span one completed
//! execution actually covered: [`SpanKey`]. Nothing is aligned to a canonical grid, so a
//! short query stores the span it read and a sliding window slices every resident span it
//! overlaps instead of re-reading an aligned edge. The part of the request at or after
//! `now - tail` is never stored.
//!
//! Freshness is the entry's age alone: an entry is served until `ttl`, so a late or
//! backfilled row inside a stored span stays invisible for up to `ttl`. Entries are
//! weighted by payload, annotation and key bytes against `max_bytes`.

use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};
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

/// What an entry is charged for the descriptor that makes it findable.
///
/// A descriptor is a key clone, a generation and its `BTreeMap` bucket slot, and a resident
/// entry holds exactly one of them; charging it here keeps the index inside the byte budget
/// instead of outside it.
const DESCRIPTOR_BYTES: u64 = 192;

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

    /// Whether the span holds no millisecond at all.
    pub fn is_empty(&self) -> bool {
        self.start_ms >= self.end_ms
    }
}

/// The cache key of one materialized result: the request's identity plus the half-open
/// output span that one completed execution actually covered.
///
/// The identity is shared rather than copied: one request keys several spans of the same
/// identity, and a long query text would otherwise be duplicated once per key.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct SpanKey {
    identity: Arc<QueryIdentity>,
    start_ms: i64,
    end_ms: i64,
}

impl SpanKey {
    /// The key of the half-open output `span` of `identity`.
    pub fn new(identity: QueryIdentity, span: TimeChunk) -> Self {
        Self::from_shared(Arc::new(identity), span)
    }

    /// The key of `span` of an identity the caller already shares.
    pub(crate) fn from_shared(identity: Arc<QueryIdentity>, span: TimeChunk) -> Self {
        Self {
            identity,
            start_ms: span.start_ms(),
            end_ms: span.end_ms(),
        }
    }

    /// The half-open output span the entry covers.
    pub fn span(&self) -> TimeChunk {
        TimeChunk::new(self.start_ms, self.end_ms)
    }

    /// The first millisecond of the span.
    pub fn start_ms(&self) -> i64 {
        self.start_ms
    }

    /// The millisecond just past the span.
    pub fn end_ms(&self) -> i64 {
        self.end_ms
    }

    /// The grid phase of the span.
    fn phase_ms(&self) -> i64 {
        phase_of(&self.identity, self.start_ms)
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

/// The evaluation-grid phase of a span that starts at `start_ms`.
///
/// One helper derives it for every path — keying, indexing and the eviction listener — so no
/// path can place a span in another partition than the one it is looked up in.
fn phase_of(identity: &QueryIdentity, start_ms: i64) -> i64 {
    if identity.step_ms <= 0 {
        // Planning refuses a non-positive step; this only keeps a key constructible.
        return 0;
    }
    start_ms.rem_euclid(identity.step_ms)
}

/// The partition key of the secondary index: one identity on one grid phase.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct IdentityPhase {
    identity: Arc<QueryIdentity>,
    phase_ms: i64,
}

/// The resident spans of one `(identity, phase)`, ordered by start.
///
/// Only descriptors live here: the payloads are moka's, and the index says which spans can
/// answer a request. Spans may overlap, and several may start at the same millisecond.
#[derive(Debug, Default)]
struct SpanIndex {
    spans: BTreeMap<i64, Vec<SpanDescriptor>>,
}

/// One resident span, as the index remembers it.
///
/// The bounds are the key's, so a descriptor's bounds are its key's bounds by construction: a
/// stale descriptor can only cause a miss, never a wrong answer, and every candidate is
/// re-read from moka before it is served.
#[derive(Debug, Clone)]
struct SpanDescriptor {
    key: SpanKey,
    /// The generation of the entry this descriptor describes. A writer points it at whatever
    /// entry it finds resident, and the listener deletes it only when the generation of the
    /// removed entry is this one, so it always names the resident entry.
    generation: u64,
}

impl SpanDescriptor {
    /// The millisecond just past the span.
    fn end_ms(&self) -> i64 {
        self.key.end_ms()
    }
}

/// Points the descriptor of `key`'s span at `generation`, inserting it when the index holds
/// none for that span.
///
/// The generation is written as it is, higher or lower: publication of one key is serialized,
/// so the write that reaches the index is the one whose entry is resident, and the generation
/// it carries is the descriptor's however it compares with the one it replaces.
fn set_descriptor(index: &mut HashMap<IdentityPhase, SpanIndex>, key: &SpanKey, generation: u64) {
    let partition = index
        .entry(IdentityPhase {
            identity: Arc::clone(&key.identity),
            phase_ms: key.phase_ms(),
        })
        .or_default();
    let bucket = partition.spans.entry(key.start_ms).or_default();
    match bucket
        .iter_mut()
        .find(|descriptor| descriptor.end_ms() == key.end_ms())
    {
        Some(descriptor) => {
            descriptor.key = key.clone();
            descriptor.generation = generation;
        }
        None => bucket.push(SpanDescriptor {
            key: key.clone(),
            generation,
        }),
    }
}

/// Removes `key` from `index`, but only while `generation` is `None` or still the
/// descriptor's.
///
/// The eviction listener passes the generation of the entry it removed, so the descriptor of
/// a write that has already replaced it stays. A bucket or a partition that empties out is
/// dropped, so the index holds no state for a span that is gone.
fn remove_descriptor(
    index: &mut HashMap<IdentityPhase, SpanIndex>,
    key: &SpanKey,
    generation: Option<u64>,
) {
    let partition_key = IdentityPhase {
        identity: Arc::clone(&key.identity),
        phase_ms: key.phase_ms(),
    };
    let Some(partition) = index.get_mut(&partition_key) else {
        return;
    };
    let Some(bucket) = partition.spans.get_mut(&key.start_ms) else {
        return;
    };
    bucket.retain(|descriptor| {
        descriptor.end_ms() != key.end_ms()
            || matches!(generation, Some(generation) if descriptor.generation != generation)
    });
    if bucket.is_empty() {
        partition.spans.remove(&key.start_ms);
    }
    if partition.spans.is_empty() {
        index.remove(&partition_key);
    }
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

/// A statement planned against the cache: the coverage it asks for, the part of that
/// coverage whose points are old enough to be stored, and the tail.
///
/// The cacheable region and the tail partition the coverage exactly once, and both bounds
/// are grid points: the cacheable region is `[first point, first point at or after the
/// cutoff)` and the tail is the rest.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SpanPlan {
    span: QuerySpan,
    cacheable: TimeChunk,
    tail: Option<TimeChunk>,
}

impl SpanPlan {
    /// The coverage every span below partitions.
    #[cfg(test)]
    pub fn span(&self) -> QuerySpan {
        self.span
    }

    /// The points that may be stored, half-open: `[first point, first point at or after
    /// `now - tail`)`.
    ///
    /// Empty when every point is recent enough to be read directly.
    pub fn cacheable(&self) -> TimeChunk {
        self.cacheable
    }

    /// The points at or after `now - tail`, which are read directly and never stored.
    pub fn tail(&self) -> Option<TimeChunk> {
        self.tail
    }
}

/// The result of planning a statement against a cache.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PlanOutcome {
    /// The statement must not use the cache at all.
    Bypass(BypassReason),
    /// The statement's coverage, split at the tail.
    Planned(SpanPlan),
}

/// Plans what part of `stmt` may be stored as of `now`.
///
/// The rule, in one place:
///
/// - the expression has to be inside the windowable allowlist, because only there does one
///   output point depend on nothing but its own window history — which is what makes the
///   rows of a completed read reusable for exactly the span it read;
/// - every point before `now - tail` is cacheable, and nothing at or after it is: those
///   points may still be receiving data, so they are read directly on every request;
/// - nothing is aligned to a canonical grid. A span key is the span an execution actually
///   covered, so a short query stores the short span it read instead of bypassing.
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
    if grid.step_ms() <= 0 || grid.points() == 0 {
        return Err(BypassReason::InvalidSpan);
    }
    let now_ms = signed_millis_since_epoch(now).map_err(|_| BypassReason::Overflow)?;
    let tail_ms = i64::try_from(tail.as_millis()).unwrap_or(i64::MAX);
    let cutoff_ms = now_ms.saturating_sub(tail_ms);

    // The first requested point that must be read directly because of the tail. The point
    // at the cutoff belongs to the tail: it is the first point `now - tail` may still move.
    let eligible = first_index_at_or_after(&grid, cutoff_ms)?;
    let points = grid.points();
    let start_ms = grid.start_ms();
    let eligible_ms = grid.point_ms(eligible)?;
    let end_ms = grid.point_ms(points)?;
    Ok(SpanPlan {
        span: QuerySpan::new(start_ms, grid.last_ms()),
        cacheable: TimeChunk::new(start_ms, eligible_ms),
        tail: (eligible < points).then(|| TimeChunk::new(eligible_ms, end_ms)),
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

/// Why a lookup misses.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MissReason {
    /// No entry holds this span.
    ///
    /// An entry that reached [`PromqlRollupCacheConfig::ttl`] is such an absence: moka
    /// drops it on its own clock, and the cache keeps no second one to report the
    /// expiry separately.
    NotFound,
}

/// The outcome of one [`PromqlRollupCache::lookup`].
#[derive(Debug, PartialEq)]
pub enum Lookup {
    /// The whole materialized span.
    Hit {
        /// The complete result of the span.
        payload: Arc<RecordBatches>,
        /// The warnings and infos the read behind `payload` recorded.
        annotations: Arc<CachedAnnotations>,
    },
    /// The span cannot be served; execute storage and fill it.
    Miss(MissReason),
}

/// The outcome of one [`PromqlRollupCache::insert`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Insert {
    /// The payload became the entry of the span.
    Stored,
    /// The span weighs more than a cache weight can express, so it is not stored.
    ///
    /// A weight is a `u32`, and clamping such a span to the largest one would charge
    /// it a few bytes while it holds gigabytes. The read that produced it is served as
    /// usual; only the entry is refused.
    TooLarge,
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
///
/// There is no chunk length to resolve here: a span key is the span an execution
/// covered, so the cache has no grid of its own to align anything to.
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

    /// How long an entry is served, counted from the instant it was filled.
    pub fn ttl(&self) -> Duration {
        self.ttl
    }
}

/// The PromQL annotations (warnings and infos) one span's read recorded.
///
/// A hit serves the rows of a read that already happened, so it cannot re-run the
/// code that observed what the read saw. Recording those observations beside the
/// rows lets a served span report the same warnings and infos a fresh read of it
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

/// One cached span: the complete materialized result, the read that made it, and what the
/// cache remembers about that read.
#[derive(Debug, Clone)]
struct Entry {
    payload: Arc<RecordBatches>,
    /// What the read that produced `payload` recorded, served with it.
    annotations: Arc<CachedAnnotations>,
    /// The bytes this entry is charged: its key, its payload, its annotations, its
    /// descriptor, and a fixed overhead.
    weight: u32,
    /// The span of source data the payload was materialized from: the output span the
    /// execution covered, extended back by the input history its first point folds.
    ///
    /// Nothing on the request path reads it. It is recorded for the probe the design
    /// reserves — a later change invalidates the entries whose dependency a write reaches,
    /// not the ones whose output span it overlaps — so the day that probe comes back it
    /// finds the span every entry was read from already on the entry, and no rule of this
    /// cache depends on it today.
    #[allow(dead_code)]
    dependency: TimeChunk,
    /// Which write installed this entry, assigned as it is written and never reused.
    ///
    /// The eviction listener tells the descriptor of the entry it removes from the one a later
    /// write has already pointed at another entry by this value; the writer itself describes
    /// the entry it finds resident.
    generation: u64,
}

impl Entry {
    /// The bytes one entry is charged, or [`None`] when they do not fit a cache weight.
    ///
    /// The key and the annotations count: a span whose read recorded a long message, or one
    /// reached by a long selector, costs more to keep than the same rows under a short key
    /// and no message, so eviction stays within the budget the configuration names.
    fn weigh(
        key: &SpanKey,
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
            .saturating_add(DESCRIPTOR_BYTES)
            .saturating_add(ENTRY_OVERHEAD_BYTES);
        cache_weight(bytes)
    }
}

/// `bytes` as a cache weight, or [`None`] when it is larger than a weight can express.
///
/// Clamping instead would charge a multi-gigabyte span a few bytes and let it stay
/// resident however small the budget is.
fn cache_weight(bytes: u64) -> Option<u32> {
    u32::try_from(bytes).ok()
}

/// A bounded, frontend-local, read-through cache of the spans PromQL range queries covered.
///
/// The cache is read-through: [`PromqlRollupCache::lookup`] answers from memory or says it
/// cannot, and the caller executes storage and calls [`PromqlRollupCache::insert`]. Entries
/// leave for three reasons only — they reach [`PromqlRollupCacheConfig::ttl`], moka evicts
/// them once the byte budget is spent, or the reset endpoint empties the cache
/// ([`PromqlRollupCache::clear`]) — so nothing on the request path has to observe the source
/// at all. The cache is a bounded-staleness one: `ttl` is the whole freshness rule, and the
/// reset is its escape hatch.
///
/// The entries are moka's; the index beside them answers the one question moka cannot, which
/// is which resident spans reach into a request's coverage. It is a secondary index, never a
/// second owner: a payload lives in moka only, and a descriptor goes when its entry does.
pub struct PromqlRollupCache {
    config: PromqlRollupCacheConfig,
    entries: Cache<SpanKey, Entry>,
    /// The resident spans, as descriptors: which spans a request may find, and the generation
    /// of the entry each one describes.
    ///
    /// It is a secondary index over `entries`, never a second owner: a payload lives in moka
    /// only, and a descriptor is removed by the eviction listener that drops it. The lock is
    /// shared with that listener, so it is never held across a call that could run one.
    index: Arc<RwLock<HashMap<IdentityPhase, SpanIndex>>>,
    /// Serializes the publication of one write against another write of the same key and
    /// against [`PromqlRollupCache::clear`].
    ///
    /// A store and the descriptor that names it are one step, so the descriptor a write leaves
    /// behind names the entry that is resident, never one another write has already replaced.
    publish: Mutex<()>,
    /// The generation of the last entry written, which no write ever reuses.
    generations: AtomicU64,
    /// How many selected slices were served from an existing entry.
    #[cfg(any(test, feature = "testing"))]
    hits: AtomicU64,
    /// A step a test can run between updating a descriptor and rechecking what it described.
    #[cfg(any(test, feature = "testing"))]
    describe_hook: Mutex<Option<Arc<dyn Fn() + Send + Sync>>>,
}

impl PromqlRollupCache {
    /// A cache bounded by `config`.
    pub fn new(config: PromqlRollupCacheConfig) -> Self {
        let index: Arc<RwLock<HashMap<IdentityPhase, SpanIndex>>> =
            Arc::new(RwLock::new(HashMap::new()));
        let evicted = Arc::clone(&index);
        let entries = Cache::builder()
            .max_capacity(config.max_bytes())
            .time_to_live(config.ttl())
            .weigher(|_key: &SpanKey, entry: &Entry| entry.weight)
            // The listener only takes the index lock, so a removal never runs while a writer
            // holds it.
            .eviction_listener(move |key: Arc<SpanKey>, entry: Entry, _cause| {
                if let Ok(mut index) = evicted.write() {
                    remove_descriptor(&mut index, &key, Some(entry.generation));
                }
            })
            .build();
        Self {
            config,
            entries,
            index,
            publish: Mutex::new(()),
            generations: AtomicU64::new(0),
            #[cfg(any(test, feature = "testing"))]
            hits: AtomicU64::new(0),
            #[cfg(any(test, feature = "testing"))]
            describe_hook: Mutex::new(None),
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

    /// How many selected slices this cache has answered from an existing entry.
    ///
    /// Only a slice that joins the merged result advances it: a candidate the coverage
    /// cursor discarded, a miss and a fill never do.
    #[cfg(any(test, feature = "testing"))]
    pub fn hit_count(&self) -> u64 {
        self.hits.load(Ordering::SeqCst)
    }

    /// Records that one selected slice is served from an existing entry.
    ///
    /// The caller counts what it merges, not what it looked up: a resident span can be a
    /// candidate for a request whose coverage another span already answered.
    pub fn note_hit(&self) {
        #[cfg(any(test, feature = "testing"))]
        self.hits.fetch_add(1, Ordering::SeqCst);
    }

    /// Empties the cache, dropping every entry of every request.
    ///
    /// This is the local reset behind `POST /debug/reset_promql_rollup_cache`; it does not
    /// touch source data or other frontends.
    pub fn clear(&self) {
        // Held for the whole reset: a write that is halfway through publishing would otherwise
        // describe an entry that the reset has already dropped.
        let _clearing = self.publish.lock().unwrap();
        self.entries.invalidate_all();
        self.entries.run_pending_tasks();
        // The listener has already dropped the descriptors of the removed entries; clearing
        // here as well is what keeps the index empty even if a removal is still pending.
        self.index.write().unwrap().clear();
    }

    /// Plans what part of `stmt` may be stored as of `now`.
    ///
    /// The tail the plan leaves is the caller's to send to storage; its points are never
    /// cached.
    pub fn plan(&self, stmt: &EvalStmt, now: SystemTime) -> PlanOutcome {
        match plan_spans(stmt, self.config.tail(), now) {
            Err(reason) => PlanOutcome::Bypass(reason),
            Ok(plan) => PlanOutcome::Planned(plan),
        }
    }

    /// The resident spans of `identity` that may answer part of `span`.
    ///
    /// The answer is a snapshot of the index, taken under the index lock and released before
    /// anything else runs: a candidate is only a candidate, and every one of them still has
    /// to be read from [`PromqlRollupCache::lookup`] before it answers anything. Nothing here
    /// touches moka.
    pub fn candidates(&self, identity: &Arc<QueryIdentity>, span: TimeChunk) -> Vec<SpanKey> {
        if span.is_empty() {
            return Vec::new();
        }
        let partition_key = IdentityPhase {
            identity: Arc::clone(identity),
            phase_ms: phase_of(identity, span.start_ms()),
        };
        let index = self.index.read().unwrap();
        let Some(partition) = index.get(&partition_key) else {
            return Vec::new();
        };
        // Every span that starts inside the request is a candidate too, so the scan runs to
        // the request's end rather than to the only span whose start is the last one before
        // it.
        let mut candidates = Vec::new();
        for descriptors in partition.spans.range(..span.end_ms()).map(|(_, d)| d) {
            for descriptor in descriptors {
                if descriptor.end_ms() <= span.start_ms() {
                    continue;
                }
                candidates.push(descriptor.key.clone());
            }
        }
        candidates
    }

    /// The generation of the entry `key` is resident under, once pending maintenance has run.
    #[cfg(any(test, feature = "testing"))]
    pub fn entry_generation(&self, key: &SpanKey) -> Option<u64> {
        self.entries.run_pending_tasks();
        self.entries.get(key).map(|entry| entry.generation)
    }

    /// The generation the index describes `key` at, once pending maintenance has run.
    ///
    /// [`None`] when no descriptor names the key, which is the state a rolled-back or an
    /// evicted entry leaves behind.
    #[cfg(any(test, feature = "testing"))]
    pub fn descriptor_generation(&self, key: &SpanKey) -> Option<u64> {
        let partition_key = IdentityPhase {
            identity: Arc::clone(&key.identity),
            phase_ms: key.phase_ms(),
        };
        let index = self.index.read().unwrap();
        index
            .get(&partition_key)?
            .spans
            .get(&key.start_ms)?
            .iter()
            .find(|descriptor| descriptor.end_ms() == key.end_ms())
            .map(|descriptor| descriptor.generation)
    }

    /// The span of source data the entry of `key` was materialized from.
    ///
    /// Nothing on the request path asks: it is the record a probe reads, and the tests read
    /// it to keep what a fill declares honest.
    #[cfg(any(test, feature = "testing"))]
    pub fn entry_dependency(&self, key: &SpanKey) -> Option<TimeChunk> {
        self.entries.get(key).map(|entry| entry.dependency)
    }

    /// How many partitions the index holds.
    #[cfg(any(test, feature = "testing"))]
    pub fn partition_count(&self) -> usize {
        self.index.read().unwrap().len()
    }

    /// Sets the step that runs between updating a descriptor and rechecking what it described.
    #[cfg(any(test, feature = "testing"))]
    pub fn set_describe_hook(&self, hook: Option<Arc<dyn Fn() + Send + Sync>>) {
        *self.describe_hook.lock().unwrap() = hook;
    }

    /// Tries to serve `key` from memory.
    ///
    /// An entry that reached [`PromqlRollupCacheConfig::ttl`] is simply absent: moka owns
    /// that clock. Whether the entry is then served is the caller's coverage cursor to say,
    /// which is why a hit is counted by [`PromqlRollupCache::note_hit`] and not here.
    pub fn lookup(&self, key: &SpanKey) -> Lookup {
        let Some(entry) = self.entries.get(key) else {
            return Lookup::Miss(MissReason::NotFound);
        };
        Lookup::Hit {
            payload: entry.payload,
            annotations: entry.annotations,
        }
    }

    /// Whether `payload` would be storable as the entry of `key` under `annotations` within
    /// the configured byte budget.
    ///
    /// It is [`PromqlRollupCache::insert`]'s own weigh, asked before the payload is built: a
    /// caller that has to pack a read into the shape an entry holds pays that copy, so a span
    /// the cache cannot hold is refused first. Two cannot be held: one no weight can express
    /// ([`Insert::TooLarge`]), and one whose weight exceeds
    /// [`PromqlRollupCacheConfig::max_bytes`], which the budget could never keep resident.
    pub fn payload_fits(
        &self,
        key: &SpanKey,
        payload: &RecordBatches,
        annotations: &CachedAnnotations,
    ) -> bool {
        let Some(weight) = Entry::weigh(key, payload, annotations) else {
            return false;
        };
        u64::from(weight) <= self.config.max_bytes()
    }

    /// Stores `payload` as the whole result of `key`, recording `dependency` as the span of
    /// source data it was materialized from.
    ///
    /// The span is stored as it is: the cache has no notion of a read being un-publishable,
    /// so the caller's insert is the whole decision. The one exception is a span that would
    /// weigh more than a cache weight can express ([`Insert::TooLarge`]), because charging it
    /// anything less would let it outlive the budget.
    pub fn insert(
        &self,
        key: &SpanKey,
        dependency: TimeChunk,
        payload: Arc<RecordBatches>,
        annotations: Arc<CachedAnnotations>,
    ) -> Insert {
        let Some(weight) = Entry::weigh(key, &payload, &annotations) else {
            return Insert::TooLarge;
        };
        // The generation identifies the write the entry came from, not the write that ends up
        // resident: two writers of one key can take their generations in one order and reach
        // moka in another, so `describe` reads the resident entry instead of trusting this one.
        let generation = self.generations.fetch_add(1, Ordering::SeqCst) + 1;
        let entry = Entry {
            payload,
            annotations,
            weight,
            dependency,
            generation,
        };
        // The store and the descriptor that names it are one step: no second write of this key
        // can replace the entry the descriptor is about to adopt, so the descriptor names what
        // is resident even when this write's generation is the lower one.
        let _published = self.publish.lock().unwrap();
        self.entries.insert(key.clone(), entry);
        self.describe(key);
        Insert::Stored
    }

    /// Points `key`'s descriptor at the entry that is resident for it, removes the descriptor
    /// when nothing is, and repeats until the generation it wrote is still the resident one.
    ///
    /// The caller's own generation is not consulted: publication of one key is serialized, so
    /// the entry that is resident while this runs is the one the descriptor has to name, even
    /// when the writer that took the lower generation stored later. Writing that lowered
    /// generation into the descriptor is safe for the same reason — the write holding the
    /// publish lock is the only write that can change the entry, and this describes the entry
    /// that is there.
    ///
    /// The index lock is released before moka is read: a `get` may run housekeeping, which
    /// calls the eviction listener on this very thread, and the listener takes the same
    /// non-reentrant write lock.
    fn describe(&self, key: &SpanKey) {
        loop {
            // What this round writes: the resident entry's generation, or the absence of one.
            // Nothing but an eviction can change it before the index write below, because an
            // `insert` of this key holds the publish lock across the whole of `describe`.
            let resident = self.entries.get(key).map(|entry| entry.generation);
            {
                let mut index = self.index.write().unwrap();
                match resident {
                    Some(generation) => set_descriptor(&mut index, key, generation),
                    None => remove_descriptor(&mut index, key, None),
                }
            }
            #[cfg(any(test, feature = "testing"))]
            {
                let hook = self.describe_hook.lock().unwrap().clone();
                if let Some(hook) = hook {
                    hook();
                }
            }
            // An eviction between the read and the write leaves the descriptor naming an entry
            // that is gone, so the loop writes again until the generation it wrote is the one
            // that is still resident.
            if self.entries.get(key).map(|entry| entry.generation) == resident {
                return;
            }
        }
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
    /// The points one fixed-width test span holds.
    const SPAN_STEPS: i64 = 20;
    /// The width of one fixed-width test span.
    const SPAN_MS: i64 = SPAN_STEPS * STEP_MS;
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

    /// The key of the fixed-width test span that starts at `start_ms`.
    fn span_key(start_ms: i64) -> SpanKey {
        SpanKey::new(identity(), TimeChunk::new(start_ms, start_ms + SPAN_MS))
    }

    /// The key of test span `index` after [`HEAD_MS`], so `-1` ends where the first starts.
    fn chunk_key_at(index: i64) -> SpanKey {
        span_key(HEAD_MS + index * SPAN_MS)
    }

    fn payload() -> Arc<RecordBatches> {
        Arc::new(RecordBatches::empty())
    }

    fn config() -> PromqlRollupCacheConfig {
        PromqlRollupCacheConfig::new(1 << 20, Duration::ZERO, TTL)
            .expect("the test configuration is valid")
    }

    /// One fill of `key`: the read covered the key's own span.
    fn fill(cache: &PromqlRollupCache, key: &SpanKey) -> Insert {
        cache.insert(key, key.span(), payload(), Arc::default())
    }

    /// Stores `payload` under `key` as the write of `generation` would, without taking a
    /// generation of the cache's own.
    fn store_at(
        cache: &PromqlRollupCache,
        key: &SpanKey,
        generation: u64,
        payload: Arc<RecordBatches>,
    ) {
        let annotations = Arc::default();
        let weight = Entry::weigh(key, &payload, &annotations).expect("the test entry fits");
        cache.entries.insert(
            key.clone(),
            Entry {
                payload,
                annotations,
                weight,
                dependency: key.span(),
                generation,
            },
        );
    }

    fn cache() -> PromqlRollupCache {
        PromqlRollupCache::new(config())
    }

    /// The plan of `stmt` as of `now`, or a panic when the statement bypasses.
    fn planned(cache: &PromqlRollupCache, stmt: &EvalStmt, now: SystemTime) -> SpanPlan {
        match cache.plan(stmt, now) {
            PlanOutcome::Planned(plan) => plan,
            PlanOutcome::Bypass(reason) => panic!("the statement should plan: {reason}"),
        }
    }

    /// The cacheable region and the tail must partition the coverage exactly once, on grid
    /// points.
    fn assert_partition(span: QuerySpan, cacheable: TimeChunk, tail: Option<TimeChunk>) {
        assert_eq!(span.start_ms(), cacheable.start_ms());
        match tail {
            Some(tail) => {
                assert_eq!(
                    cacheable.end_ms(),
                    tail.start_ms(),
                    "the cacheable region and the tail must meet"
                );
                assert!(
                    tail.end_ms() > span.end_ms(),
                    "the tail must reach past the last point of {span:?}"
                );
            }
            None => assert!(
                cacheable.end_ms() > span.end_ms(),
                "without a tail the cacheable region must reach past the last point"
            ),
        }
        assert!(cacheable.start_ms() < cacheable.end_ms());
    }

    #[test]
    fn a_short_span_is_cacheable_whole() {
        // Twelve points, all older than the cutoff: the plan stores the whole span it asked
        // for, with no minimum width and no alignment to reach. A short query used to have no
        // whole chunk and bypassed the cache entirely.
        let cache = cache();
        let stmt = stmt_from("rate(http_requests_total[5m])", HEAD_MS, 12, STEP_MS);
        let plan = planned(&cache, &stmt, at(LATER_MS));
        assert_eq!(
            TimeChunk::new(HEAD_MS, HEAD_MS + 12 * STEP_MS),
            plan.cacheable()
        );
        assert_eq!(None, plan.tail());
        assert_partition(plan.span(), plan.cacheable(), plan.tail());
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
        assert!(plan.tail().is_some_and(|tail| tail.end_ms() > now_ms));
        assert_partition(plan.span(), plan.cacheable(), plan.tail());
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
        assert_partition(plan.span(), plan.cacheable(), plan.tail());

        // A cutoff before the first point leaves nothing cacheable, so the whole request is a
        // tail read.
        let plan = planned(&cache, &stmt, at(HEAD_MS - 1));
        assert!(plan.cacheable().is_empty());
        assert_eq!(
            Some(TimeChunk::new(HEAD_MS, HEAD_MS + 10 * STEP_MS)),
            plan.tail()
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
            cache.plan(&stmt, at(LATER_MS)),
            PlanOutcome::Bypass(BypassReason::InvalidSpan)
        );
    }

    #[test]
    fn a_non_windowable_expression_bypasses_the_cache() {
        let cache = cache();
        let stmt = stmt_from("http_requests_total + 1", HEAD_MS, 10, STEP_MS);
        assert_eq!(
            cache.plan(&stmt, at(LATER_MS)),
            PlanOutcome::Bypass(BypassReason::NotWindowable)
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
    fn candidates_include_every_span_that_reaches_into_the_request() {
        let cache = cache();
        // A long span and a short one nested inside its start, plus one that ends before the
        // request begins.
        let long = SpanKey::new(identity(), TimeChunk::new(HEAD_MS, HEAD_MS + 100 * STEP_MS));
        let nested = SpanKey::new(
            identity(),
            TimeChunk::new(HEAD_MS + 10 * STEP_MS, HEAD_MS + 12 * STEP_MS),
        );
        let early = SpanKey::new(
            identity(),
            TimeChunk::new(HEAD_MS - 10 * STEP_MS, HEAD_MS + 1),
        );
        for key in [&long, &nested, &early] {
            assert_eq!(fill(&cache, key), Insert::Stored);
        }

        // The request starts after the nested span ends, so that one is not a candidate; the
        // long span is, which only a scan of the whole start prefix finds.
        let request = TimeChunk::new(HEAD_MS + 20 * STEP_MS, HEAD_MS + 30 * STEP_MS);
        let identity = Arc::new(identity());
        let mut candidates = cache.candidates(&identity, request);
        candidates.sort_by_key(|key| key.start_ms());
        assert_eq!(
            vec![(HEAD_MS, HEAD_MS + 100 * STEP_MS)],
            candidates
                .iter()
                .map(|key| (key.start_ms(), key.end_ms()))
                .collect::<Vec<_>>()
        );

        // A span that ends exactly where the request starts is not a candidate either.
        let request = TimeChunk::new(HEAD_MS + 100 * STEP_MS, HEAD_MS + 110 * STEP_MS);
        assert!(cache.candidates(&identity, request).is_empty());
    }

    #[test]
    fn a_span_of_another_table_incarnation_is_another_entry() {
        let cache = cache();
        let key = chunk_key_at(0);
        assert_eq!(fill(&cache, &key), Insert::Stored);

        // Dropping the table and creating it again under the same name leaves the request
        // otherwise identical and changes only the id the name resolves to.
        let recreated = SpanKey::new(
            QueryIdentity {
                table_id: RECREATED_TABLE_ID,
                ..identity()
            },
            TimeChunk::new(key.start_ms(), key.end_ms()),
        );
        assert_eq!(
            cache.lookup(&recreated),
            Lookup::Miss(MissReason::NotFound),
            "the key is another incarnation's, so nothing answers it"
        );
        assert_eq!(
            cache.entry_count(),
            1,
            "the span of the table that still exists is untouched"
        );
        assert!(matches!(cache.lookup(&key), Lookup::Hit { .. }));
    }

    #[test]
    fn a_span_of_another_output_schema_is_another_entry() {
        let cache = cache();
        let key = chunk_key_at(0);
        assert_eq!(fill(&cache, &key), Insert::Stored);

        // The metric engine alters a table in place when a new label appears: the name,
        // the id it resolves to, and every other dimension stay the same, and only the
        // shape of the rows changes, so a span of the table before the ALTER must not
        // answer the request after it.
        let altered = SpanKey::new(
            QueryIdentity {
                output_schema: PlanSchema::of(&ArrowSchema::new(vec![
                    Field::new("greptime_value", ArrowDataType::Float64, true),
                    Field::new("host", ArrowDataType::Utf8, true),
                ])),
                ..identity()
            },
            TimeChunk::new(key.start_ms(), key.end_ms()),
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
    fn a_missed_span_is_filled_and_then_hit() {
        let cache = cache();
        let key = chunk_key_at(0);
        assert_eq!(cache.lookup(&key), Lookup::Miss(MissReason::NotFound));
        assert_eq!(fill(&cache, &key), Insert::Stored);
        assert!(matches!(cache.lookup(&key), Lookup::Hit { .. }));
        // A lookup answers the entry, it does not count a hit: only the caller's coverage
        // cursor knows which of the candidates it merged.
        assert_eq!(cache.hit_count(), 0);
        assert_eq!(cache.entry_count(), 1);
    }

    #[test]
    fn a_fill_records_the_span_of_source_data_it_read() {
        // The record a probe would read: the span the fill declared, kept beside the payload
        // and compared by nothing on the request path.
        let cache = cache();
        let key = chunk_key_at(0);
        let dependency = TimeChunk::new(key.start_ms() - 5 * STEP_MS, key.end_ms());
        assert_eq!(
            cache.insert(&key, dependency, payload(), Arc::default()),
            Insert::Stored
        );
        assert_eq!(Some(dependency), cache.entry_dependency(&key));
        assert_eq!(None, cache.entry_dependency(&chunk_key_at(1)));
    }

    #[test]
    fn a_write_that_stored_later_leaves_the_resident_entry_described() {
        // Two writes of one key take their generations in one order and reach moka in
        // another: the second write here took the lower generation and stored later, so it is
        // the resident entry and the descriptor has to name it.
        let cache = cache();
        let key = chunk_key_at(0);
        store_at(&cache, &key, 2, payload());
        cache.describe(&key);
        assert_eq!(Some(2), cache.descriptor_generation(&key));

        store_at(&cache, &key, 1, payload());
        cache.describe(&key);
        assert_eq!(Some(1), cache.descriptor_generation(&key));

        // A writer that describes again after another one stored must leave the descriptor of
        // the entry that is resident alone.
        cache.describe(&key);
        assert_eq!(Some(1), cache.descriptor_generation(&key));
        assert_eq!(Some(1), cache.entry_generation(&key));
    }

    #[tokio::test]
    async fn an_entry_older_than_the_ttl_never_serves() {
        // A ttl short enough to wait out: the age moka counts is the cache's whole
        // freshness rule, so an entry leaves by reaching it and for no other reason.
        let config =
            PromqlRollupCacheConfig::new(1 << 20, Duration::ZERO, Duration::from_millis(50))
                .expect("the test configuration is valid");
        let cache = PromqlRollupCache::new(config);
        let key = chunk_key_at(0);
        assert_eq!(fill(&cache, &key), Insert::Stored);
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
        let tiny = PromqlRollupCacheConfig::new(per_entry * 2, Duration::ZERO, TTL)
            .expect("the test configuration is valid");
        let cache = PromqlRollupCache::new(tiny);
        for index in 0..6 {
            let key = chunk_key_at(index);
            assert_eq!(fill(&cache, &key), Insert::Stored);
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
        let long = SpanKey::new(
            QueryIdentity {
                query: selector.clone(),
                ..identity()
            },
            TimeChunk::new(short.start_ms(), short.end_ms()),
        );
        let empty = payload();
        let annotations = CachedAnnotations::default();

        let short_weight = u64::from(
            Entry::weigh(&short, &empty, &annotations).expect("the short key fits a weight"),
        );
        let long_weight = u64::from(
            Entry::weigh(&long, &empty, &annotations).expect("the long key fits a weight"),
        );
        assert_eq!(
            short_weight,
            ENTRY_OVERHEAD_BYTES + DESCRIPTOR_BYTES + short.bytes()
        );
        assert_eq!(
            long_weight - short_weight,
            u64::try_from(selector.len() - identity().query.len()).unwrap(),
            "the entry is charged every byte the key's text holds"
        );
    }

    #[test]
    fn a_span_too_large_for_a_weight_is_never_stored() {
        // A weight is a `u32`: a span that does not fit one must be refused rather than
        // clamped, which would charge it a few bytes and let it stay resident.
        assert_eq!(Some(42), cache_weight(42));
        assert_eq!(Some(u32::MAX), cache_weight(u64::from(u32::MAX)));
        assert_eq!(None, cache_weight(u64::from(u32::MAX) + 1));
        assert_eq!(None, cache_weight(u64::MAX));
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
