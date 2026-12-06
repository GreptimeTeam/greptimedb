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

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};

use common_error::ext::{BoxedError, PlainError};
use common_error::status_code::StatusCode;
use common_meta::rpc::router::RegionRoute;
use common_query::{Output, OutputData};
use common_recordbatch::RecordBatch;
use common_recordbatch::adapter::RecordBatchMetrics;
use common_runtime::{RepeatedTask, TaskFunction, global_runtime};
use common_telemetry::{debug, warn};
use common_time::{Timestamp, timestamp::TimeUnit};
use datafusion::common::ScalarValue;
use datatypes::value::Value;
use futures::TryStreamExt;
use query::metrics::terminal_recordbatch_metrics_from_plan;
use query::options::{
    FLOW_INCREMENTAL_AFTER_SEQS, FLOW_INCREMENTAL_MODE, FLOW_INCREMENTAL_MODE_SEQUENCE_RANGE,
    FLOW_RETURN_REGION_SEQ, FLOW_SINK_TABLE_ID, INTERNAL_SEQUENCE_RANGE_PROBE,
};
use query::parser::QueryStatement;
use session::context::{QueryContext, QueryContextRef};
use snafu::{IntoError, OptionExt, ResultExt};
use sqlparser::ast::Ident;
use store_api::storage::RegionId;
use table::table_name::TableName;

use super::{Instance, parse_stmt};
use crate::error::{
    CatalogSnafu, CollectRecordbatchSnafu, Error, ExternalSnafu, Result, TableNotFoundSnafu,
};
use crate::promql_query_cache::{DirtySpan, PromqlRollupCache, SourceTable, TableProof, TimeChunk};

/// How many regions one probe round reports on.
fn probe_regions(table_id: u32, route: &RegionRoute) -> u64 {
    // A metric logical table owns the logical region IDs even though its route points
    // at a physical table, which is why the probe scans the queryable table.
    RegionId::new(table_id, route.region.id.region_number()).as_u64()
}

/// The physical region and the logical region of every region of one route, paired.
///
/// A round asks the probe in the logical domain — the one the table's own SQL names, and
/// the one [`probe_regions`] reconstructs — while the cache holds what a request's read
/// reported, and a request reads a metric logical table's *physical* regions. The region
/// number joins the two domains: a logical table owns `RegionId::new(logical_table_id, n)`
/// for the physical `RegionId::new(physical_table_id, n)` its regions were created from, so
/// `n` names one region in either domain.
///
/// `physical_table_id` is the table the resolver says the logical `logical_table_id` is
/// backed by, and every region of the route has to belong to it: a route that points
/// elsewhere describes regions of another table, and pairing its numbers would commit the
/// cursors of one table under the name of another.
///
/// `None` means the route cannot be paired one-to-one — it is empty, it repeats a region
/// number, or its regions do not all belong to the resolved physical table — and the round
/// must prove nothing: a guessed pair would advance a cursor of another region.
fn paired_regions(
    logical_table_id: u32,
    physical_table_id: u32,
    region_routes: &[RegionRoute],
) -> Option<Vec<(u64, u64)>> {
    let mut paired = Vec::with_capacity(region_routes.len());
    let mut numbers = BTreeSet::new();
    for route in region_routes {
        let physical = route.region.id;
        if physical.table_id() != physical_table_id || !numbers.insert(physical.region_number()) {
            return None;
        }
        paired.push((physical.as_u64(), probe_regions(logical_table_id, route)));
    }
    (!paired.is_empty()).then_some(paired)
}

/// The probe's bounds for `paired`, in the logical domain it asks in, taken from the
/// physical-domain `cursors` the cache holds.
///
/// A region the table did not have last round starts from zero, so its whole history is
/// part of this round's delta; a region it no longer has is dropped, and the next round
/// that has it again starts from zero.
fn logical_lower(paired: &[(u64, u64)], cursors: &BTreeMap<u64, u64>) -> BTreeMap<u64, u64> {
    paired
        .iter()
        .map(|(physical, logical)| (*logical, cursors.get(physical).copied().unwrap_or(0)))
        .collect()
}

/// The probe's logical-domain watermarks restated in the physical domain the cache holds.
///
/// The probe reports one watermark per region it was asked about, so a region without one
/// here, a region of an answer that is not in `paired`, or a repeated physical key means the
/// answer and the route do not describe the same regions one-to-one: [`None`], and no cursor
/// moves.
fn physical_watermarks(
    paired: &[(u64, u64)],
    high: &BTreeMap<u64, u64>,
) -> Option<BTreeMap<u64, u64>> {
    let mut physical = BTreeMap::new();
    for (physical_region, logical_region) in paired {
        let watermark = high.get(logical_region)?;
        if physical.insert(*physical_region, *watermark).is_some() {
            return None;
        }
    }
    // The answer names exactly the regions the route paired, no more and no fewer.
    (physical.len() == paired.len() && physical.len() == high.len()).then_some(physical)
}

/// How long one round lets a single source table's probe run.
///
/// Two refresh intervals, and never less than a second: the bound has to fit the normal
/// probe of a table with a slow query, while the floor keeps a very short refresh
/// interval from turning every ordinary probe into a timeout. Expressed against the
/// interval so a frontend configured to refresh slowly also waits longer before it
/// gives up on a table.
fn probe_timeout(cache: &PromqlRollupCache) -> Duration {
    cache
        .config()
        .refresh_interval()
        .saturating_mul(2)
        .max(Duration::from_secs(1))
}

/// The background refresher of the rollup cache.
///
/// One instance runs repeated rounds, one round over every active source table. The
/// rounds of one table are therefore sequential by construction: a table is probed
/// by at most one round at a time, and a slow table delays the others rather than
/// overlapping them.
///
/// It holds only a weak reference to its [`Instance`], so a frontend that shuts down
/// without stopping the task still lets the instance go, and the task itself is
/// owned by the instance and cancelled when that handle is dropped or stopped.
struct RollupCacheRefreshTask {
    instance: Weak<Instance>,
}

#[async_trait::async_trait]
impl TaskFunction<Error> for RollupCacheRefreshTask {
    fn name(&self) -> &str {
        "rollup_cache_refresh"
    }

    async fn call(&mut self) -> Result<()> {
        let Some(instance) = self.instance.upgrade() else {
            return Ok(());
        };
        instance.refresh_rollup_cache_once().await;
        Ok(())
    }
}

impl Instance {
    /// Starts the background refresher of the rollup cache, if one is installed.
    ///
    /// The task belongs to the instance and is stopped by
    /// [`Instance::stop_rollup_cache_refresher`], which is what `Frontend::shutdown`
    /// calls, so it never outlives the frontend it serves. Calling it twice is a
    /// no-op.
    pub fn start_rollup_cache_refresher(self: &Arc<Self>) -> Result<()> {
        let Some(cache) = self.promql_rollup_cache.as_ref() else {
            return Ok(());
        };
        let mut slot = self.promql_rollup_cache_refresher().lock().unwrap();
        if slot.as_ref().is_some_and(|task| task.started()) {
            return Ok(());
        }
        let task = RepeatedTask::new(
            cache.config().refresh_interval(),
            Box::new(RollupCacheRefreshTask {
                instance: Arc::downgrade(self),
            }),
        )
        // The first round runs at once: a table becomes servable a refresh interval
        // after the first request for it, not after two.
        .with_initial_delay(Some(Duration::ZERO));
        task.start(global_runtime())
            .map_err(BoxedError::new)
            .context(ExternalSnafu)?;
        *slot = Some(Arc::new(task));
        Ok(())
    }

    /// Stops the background refresher without waiting for an in-flight probe.
    ///
    /// The task is cancelled and aborted, so the round it is running is dropped at its
    /// next await point and this returns immediately: shutdown is not delayed by a probe
    /// of a slow table. A round that is dropped commits nothing, and the cursors stay
    /// where the last proved round left them, so the next refresher starts from the same
    /// delta.
    ///
    /// A frontend without a rollup cache, and one whose refresher was never started,
    /// stop successfully without doing anything.
    pub async fn stop_rollup_cache_refresher(&self) -> Result<()> {
        let task = self.promql_rollup_cache_refresher().lock().unwrap().take();
        if let Some(task) = task {
            task.stop_now()
                .map_err(BoxedError::new)
                .context(ExternalSnafu)?;
        }
        Ok(())
    }

    /// Runs one background round of the rollup cache, for a test that must not guess
    /// the timing of the refresher.
    ///
    /// Production starts the task instead ([`Instance::start_rollup_cache_refresher`]);
    /// this is the same round, invoked directly, and it exists only in a testing build
    /// so that an end-to-end test observes a round it ran rather than a period it
    /// waited for.
    #[cfg(any(test, feature = "testing"))]
    pub async fn refresh_rollup_cache_once_for_test(&self) {
        self.refresh_rollup_cache_once().await;
    }

    /// Runs one background round over every active source table of the rollup cache.
    ///
    /// Nothing here is on a request's path: a request reads the readiness the last
    /// round published, and a round that cannot prove a table closes that readiness
    /// instead of guessing.
    ///
    /// A probe is bounded by [`probe_timeout`]: a table whose probe outlives that bound
    /// is closed for this round and the round moves on, so one slow table cannot hold
    /// the round — and with it, shutdown — open indefinitely.
    pub(crate) async fn refresh_rollup_cache_once(&self) {
        let Some(cache) = self.promql_rollup_cache.as_ref() else {
            return;
        };
        let probe_timeout = probe_timeout(cache);
        let now = Instant::now();
        for table in cache.tables_to_refresh(now) {
            let probed =
                match tokio::time::timeout(probe_timeout, self.refresh_source_table(cache, &table))
                    .await
                {
                    Ok(probed) => probed,
                    Err(_) => {
                        // A probe that did not answer in time proved nothing, exactly like
                        // one that returned `None`: close the table and retry next round.
                        warn!("Rollup cache probe of {table} timed out after {probe_timeout:?}");
                        cache.record_failure(&table);
                        continue;
                    }
                };
            match probed {
                // A round that cannot commit its proof leaves the cursors where they were:
                // the next round sees the same delta and retries.
                Some(proof) => {
                    if !cache.record_refresh(&table, proof) {
                        debug!("Rollup cache could not commit a round of {table}");
                    }
                }
                None => cache.record_failure(&table),
            }
        }
    }

    /// Probes one source table and answers what the round proved: its new cursors, the
    /// metadata version it read them at, and what the probe found changed.
    ///
    /// [`None`] means the round proved nothing, and the caller must close the
    /// table's readiness. A round never advances a cursor without a proof: a removed
    /// row may advance a sequence without leaving a timestamp to invalidate by.
    ///
    /// The version is part of the proof, not a detail of it: a schema change moves the
    /// table's version without moving any sequence, and it can change what an already
    /// stored row means — a column dropped and added back with a default answers its
    /// default for timestamps that were written before the change — so the cache cannot
    /// keep serving what it read under another version. [`PromqlRollupCache::record_refresh`]
    /// therefore compares it with the version its cursors were committed at.
    ///
    /// The id is part of the proof for the same reason the version is: a metric logical table
    /// rebuilt under its own name keeps its version and the physical regions behind it, and
    /// only its logical id moves, so a round of another id proves nothing about what an entry
    /// was read from. The cache does not compare it, because the id is already part of the
    /// registered [`SourceTable`]: a round that resolves another id is a round of another
    /// table, and it proves nothing about this one.
    ///
    /// The probe asks about the table's own regions — the logical ones of a metric
    /// logical table — while the cursors it starts from, and the ones it answers, are
    /// keyed by the regions a request's read reports, which for that table are the
    /// physical ones. [`paired_regions`] is the only place the two domains meet.
    async fn refresh_source_table(
        &self,
        cache: &PromqlRollupCache,
        table: &SourceTable,
    ) -> Option<TableProof> {
        let table_name = TableName::new(table.catalog(), table.schema(), table.table());
        // The probe is not a request: it runs as the frontend, under the catalog and
        // schema the table lives in, and reads nothing that depends on who asked.
        let query_ctx = Arc::new(QueryContext::with(table.catalog(), table.schema()));
        let resolved = self
            .catalog_manager
            .table(
                &table_name.catalog_name,
                &table_name.schema_name,
                &table_name.table_name,
                Some(&query_ctx),
            )
            .await
            .ok()??;
        let info = resolved.table_info();
        let table_id = info.table_id();
        // A name can outlive the table that carried it: a metric logical table rebuilt under
        // its own name keeps the name and the physical regions behind it while its logical id
        // moves. What a request read under the old id is therefore no proof about the table the
        // name resolves to now, and a round that resolves another id closes the table instead of
        // committing cursors of one incarnation under the name of the other.
        if table_id != table.table_id() {
            return None;
        }
        // Taken before the probe and not after: a schema change that lands while the probe
        // runs then shows up as a version change in the next round, whereas a version read
        // after it would commit the new schema against rows read under the old one.
        let source_version = info.ident.version;
        let (physical_table_id, route) = self
            .partition_manager()
            .find_physical_table_route_with_id(table_id)
            .await
            .ok()?;
        let paired = paired_regions(table_id, physical_table_id, &route.region_routes)?;

        let lower = logical_lower(&paired, &cache.cursors(table));
        // The grouping width is the cache's chunk target, not anything a query chose: the
        // spans only have to be finer than the entries they invalidate, and one fixed width
        // keeps the probe's plan stable and its cost independent of the delta.
        let bucket_width = cache.config().chunk();
        // The spans-carrying form of the probe, because a round has to tell an answer that
        // outgrew what it retains apart from one that found nothing.
        let (high, spans) = self
            .probe_sequence_range_spans(&table_name, &lower, bucket_width, &query_ctx)
            .await
            .ok()?;
        if high.len() != lower.len()
            || high.keys().any(|region| !lower.contains_key(region))
            || high
                .iter()
                .any(|(region, watermark)| watermark < &lower[region])
        {
            return None;
        }
        // The probe answered in the domain it was asked in; the cache, the watermark it
        // commits and the read it compares against all speak the physical one.
        let changed = high != lower;
        let high = physical_watermarks(&paired, &high)?;
        let dirty = dirty_span(changed, spans);
        Some(TableProof {
            cursors: high,
            source_version,
            dirty,
        })
    }
}

/// How many spans one round retains from a grouped answer.
///
/// A delta of continuously dirty buckets answers one group per bucket, so at the default
/// five-minute chunk target a cap of 256 spans is about 21 hours of continuously dirty
/// buckets. A delta that outgrows it is a bulk rewrite of most of the table rather than late
/// writes, and evicting the table is cheaper than invalidating it span by span, so the cap is
/// where the round stops bounding the delta and evicts instead.
const MAX_RETAINED_SPANS: usize = 256;

/// What one grouped answer proved about the timestamps of its delta.
///
/// The two cases are different answers and not one answer with a flag: an answer with no
/// group at all says the delta changed no timestamp, while an answer with more groups than
/// [`MAX_RETAINED_SPANS`] says the delta reaches more of the table than spans can describe.
/// A plain `Vec` could not carry both, because both would be empty.
#[derive(Debug, Clone, PartialEq, Eq)]
enum ProbeSpans {
    /// Every occupied group of the delta, merged: at most [`MAX_RETAINED_SPANS`] spans.
    Bounded(Vec<TimeChunk>),
    /// The delta had more groups than a round retains.
    ///
    /// None of its spans are kept, not even the first ones: a prefix of the delta would
    /// invalidate that prefix and keep every entry after it, so the answer is the whole
    /// table's invalidation instead.
    Unbounded,
}

/// What one round's grouped answer proves, given whether its cursors moved.
///
/// One span per occupied group is what keeps two far-apart late writes from invalidating
/// everything between them. What a group cannot show is a row that is gone: a DELETE hidden
/// from the ordinary scan leaves no group, so a non-empty answer never proves that no other
/// timestamp was erased — a DELETE mixed with a distant visible write can still miss the
/// entry of the erased row, and that stays out of scope of this probe rather than being
/// claimed correct. An answer with no group at all is therefore the only one that speaks
/// about erasure: a cursor that moved without a timestamp can hide removed rows, so every
/// entry of the table goes, while a cursor that did not move proved a no-op and keeps the
/// entries it did not touch.
///
/// A delta too wide to bound goes the same way as a cursor that moved with no timestamp:
/// [`ProbeSpans::Unbounded`] evicts every entry whatever the cursors did, since the spans it
/// dropped may reach any of them.
fn dirty_span(changed: bool, spans: ProbeSpans) -> DirtySpan {
    match spans {
        ProbeSpans::Unbounded => DirtySpan::Everything,
        ProbeSpans::Bounded(spans) if !spans.is_empty() => DirtySpan::Hulls(spans),
        ProbeSpans::Bounded(_) if changed => DirtySpan::Everything,
        ProbeSpans::Bounded(_) => DirtySpan::Nothing,
    }
}

impl Instance {
    /// Reads the timestamp spans of one table's writes over each region's exclusive lower
    /// sequence and scan-open high watermark. An error means the caller must bypass or
    /// fully evict, never advance a cursor from a partial proof.
    ///
    /// The delta is grouped by `bucket_width` — a fixed width derived from the cache's chunk
    /// target, never from a query — and every occupied group answers the extrema of its own
    /// rows, so two far-apart late writes become two spans instead of one hull over
    /// everything between them. The width only decides how much of the gap one span may
    /// cover: a wider group invalidates more, never less, and the origin is the UTC epoch, so
    /// the buckets need no step, phase or per-query probe.
    ///
    /// This projection cannot prove the timestamps of erased rows. Callers must bypass or
    /// fully evict when rows may have been removed since `lower`.
    ///
    /// A delta too wide to bound — more than [`MAX_RETAINED_SPANS`] occupied groups — is an
    /// error here rather than a span list, because this form of the answer cannot say that
    /// the spans it carries are not the whole delta. A caller of it must bypass or fully
    /// evict, which is exactly what a failed probe means to it. A round uses
    /// [`Instance::probe_sequence_range_spans`], which tells that case apart.
    pub async fn probe_sequence_range(
        &self,
        table: &TableName,
        lower: &BTreeMap<u64, u64>,
        bucket_width: Duration,
        query_ctx: &QueryContextRef,
    ) -> Result<(BTreeMap<u64, u64>, Vec<TimeChunk>)> {
        let (high, spans) = self
            .probe_sequence_range_spans(table, lower, bucket_width, query_ctx)
            .await?;
        match spans {
            ProbeSpans::Bounded(spans) => Ok((high, spans)),
            ProbeSpans::Unbounded => Err(unavailable(format!(
                "the delta has more than {MAX_RETAINED_SPANS} timestamp spans"
            ))),
        }
    }

    /// The probe behind [`Instance::probe_sequence_range`], answering the spans it retained,
    /// or that it retained none because the delta outgrew them, rather than failing for the
    /// latter.
    ///
    /// Everything the public entry point documents about the probe holds here too; the one
    /// difference is how a delta too wide to bound is reported, so that a round can evict the
    /// table instead of treating the answer as a failed probe.
    async fn probe_sequence_range_spans(
        &self,
        table: &TableName,
        lower: &BTreeMap<u64, u64>,
        bucket_width: Duration,
        query_ctx: &QueryContextRef,
    ) -> Result<(BTreeMap<u64, u64>, ProbeSpans)> {
        if lower.is_empty() {
            return Err(unavailable("no lower region bounds"));
        }
        let width_ms = probe_width_millis(bucket_width)?;

        // Reusing snapshot maps can silently fence the query at an old high or mutate
        // the caller's snapshots. Construct an independent context while retaining the
        // request's identity, options and dialect.
        let options_ctx = query_ctx
            .query_option_snapshot()
            .map_err(|error| unavailable(error.to_string()))?;
        let mut wire_ctx = api::v1::QueryContext::from(&options_ctx);
        wire_ctx.snapshot_seqs = None;
        // A sink-table marker suppresses incremental semantics for that table.
        wire_ctx.extensions.remove(FLOW_SINK_TABLE_ID);
        let mut probe_ctx =
            QueryContext::try_from(wire_ctx).map_err(|error| unavailable(error.to_string()))?;
        probe_ctx.set_current_user(query_ctx.current_user());
        probe_ctx.set_extension(
            FLOW_INCREMENTAL_AFTER_SEQS,
            serde_json::to_string(lower).map_err(|error| unavailable(error.to_string()))?,
        );
        probe_ctx.set_extension(FLOW_INCREMENTAL_MODE, FLOW_INCREMENTAL_MODE_SEQUENCE_RANGE);
        probe_ctx.set_extension(FLOW_RETURN_REGION_SEQ, "true");
        probe_ctx.set_extension(INTERNAL_SEQUENCE_RANGE_PROBE, "true");
        let probe_ctx = Arc::new(probe_ctx);

        let resolved = self
            .catalog_manager
            .table(
                &table.catalog_name,
                &table.schema_name,
                &table.table_name,
                Some(&probe_ctx),
            )
            .await
            .context(CatalogSnafu)?
            .with_context(|| TableNotFoundSnafu {
                table_name: table.to_string(),
            })?;
        let info = resolved.table_info();
        let timestamp = info
            .meta
            .schema
            .timestamp_column()
            .ok_or_else(|| unavailable(format!("table {table} has no time-index column")))?;
        let quote = query_ctx.quote_style();
        // Aggregate in the engine: the probe only ever needs the spans of the incremental
        // delta, and pulling every changed timestamp back to the frontend to fold it row by
        // row turns a cheap probe into a wide scan. The bucket label stays in the engine —
        // the spans come from the extrema of each group, and nothing downstream orders,
        // keys or invalidates by a bucket.
        let quoted_timestamp = Ident::with_quote(quote, &timestamp.name);
        let sql = format!(
            "SELECT MIN({quoted_timestamp}), MAX({quoted_timestamp}) \
             FROM {}.{}.{} \
             GROUP BY date_bin(INTERVAL '{width_ms} milliseconds', {quoted_timestamp})",
            Ident::with_quote(quote, &table.catalog_name),
            Ident::with_quote(quote, &table.schema_name),
            Ident::with_quote(quote, &table.table_name),
        );
        let mut statements = parse_stmt(&sql, query_ctx.sql_dialect())?;
        if statements.len() != 1 {
            return Err(unavailable(
                "timestamp aggregate did not parse as one statement",
            ));
        }
        let stmt = QueryStatement::Sql(statements.remove(0));
        let plan = self
            .statement_executor
            .plan(&stmt, probe_ctx.clone())
            .await
            .map_err(BoxedError::new)
            .context(ExternalSnafu)?;
        let output = self
            .statement_executor
            .exec_plan(plan, probe_ctx)
            .await
            .map_err(BoxedError::new)
            .context(ExternalSnafu)?;
        collect_sequence_range(output, lower).await
    }
}

fn unavailable(reason: impl Into<String>) -> Error {
    ExternalSnafu.into_error(BoxedError::new(PlainError::new(
        format!(
            "Sequence-range timestamp probe unavailable: {}",
            reason.into()
        ),
        StatusCode::TableUnavailable,
    )))
}

/// The bucket width of the grouped probe, in whole milliseconds.
///
/// The width decides how much of the gap between two late writes one span may cover, so it
/// has to be a positive number of milliseconds the interval literal can carry: a zero or
/// unrepresentable width would answer a plan nobody asked for, and the caller closes the
/// table instead of probing with one. A positive target finer than the grid is grouped at one
/// millisecond, the finest bucket the probe has; a narrower group would only make the
/// invalidation finer, never wrong.
fn probe_width_millis(bucket_width: Duration) -> Result<i64> {
    if bucket_width.is_zero() {
        return Err(unavailable(
            "the rollup chunk target is not a positive span",
        ));
    }
    let millis = bucket_width.as_millis();
    if millis == 0 {
        return Ok(1);
    }
    i64::try_from(millis)
        .map_err(|_| unavailable("the rollup chunk target does not fit in milliseconds"))
}

/// Folds the grouped aggregate's answer into the cursors and the timestamp spans it proved.
///
/// Every batch, empty ones included, is drained before the terminal metrics are read: the
/// answer is only a proof once the whole stream has arrived, and a stream that fails
/// half-way commits nothing at all. Draining does not stop at the cap either: an answer that
/// outgrows the spans a round retains still ends with the watermarks its terminal metrics
/// prove, and only its spans are given up.
async fn collect_sequence_range(
    output: Output,
    lower: &BTreeMap<u64, u64>,
) -> Result<(BTreeMap<u64, u64>, ProbeSpans)> {
    let mut spans = SpanFold::new();
    let mut stream_metrics = None;
    match output.data {
        OutputData::AffectedRows(_) => {
            return Err(unavailable("timestamp aggregate returned affected rows"));
        }
        OutputData::RecordBatches(batches) => {
            for batch in batches.iter() {
                absorb_grouped_spans(batch, &mut spans)?;
            }
        }
        OutputData::Stream(mut stream) => {
            while let Some(batch) = stream.try_next().await.context(CollectRecordbatchSnafu)? {
                absorb_grouped_spans(&batch, &mut spans)?;
            }
            stream_metrics = stream.metrics();
        }
    }
    // The stream's terminal metrics contain the same merged proof as the plan when
    // available. Prefer the plan's correctness-first merge; non-stream outputs only
    // expose this plan after execution.
    let metrics = output
        .meta
        .plan
        .and_then(terminal_recordbatch_metrics_from_plan)
        .or(stream_metrics)
        .ok_or_else(|| unavailable("timestamp aggregate returned no region metrics"))?;
    let high = validate_watermarks(lower, &metrics)?;
    Ok((high, spans.finish()))
}

/// The spans one answer has folded so far, and whether it already outgrew them.
///
/// The fold is what bounds a round's memory by the cap: an answer is dropped as soon as it
/// holds one group more than [`MAX_RETAINED_SPANS`], so a delta of a million groups costs no
/// more than a delta of a few hundred. What it keeps is deliberately nothing rather than the
/// first few hundred spans — a prefix of the delta would invalidate that prefix and keep
/// every entry after it — and [`SpanFold::finish`] reports the answer as unbounded instead.
#[derive(Debug, Default)]
struct SpanFold {
    spans: Vec<TimeChunk>,
    unbounded: bool,
}

impl SpanFold {
    fn new() -> Self {
        Self::default()
    }

    /// Adds the span of one occupied group, or drops it once the answer is unbounded.
    ///
    /// A group beyond the cap is not retained, but it is still read first: the caller folds
    /// every row of every batch, so a malformed group stays a failed probe instead of being
    /// quietly skipped. The cap is on the answer, not on reading it.
    fn push(&mut self, span: TimeChunk) {
        if self.unbounded {
            return;
        }
        if self.spans.len() == MAX_RETAINED_SPANS {
            // Give up the spans already folded, so nothing of the answer is retained as a
            // prefix of a delta this round cannot describe.
            self.spans = Vec::new();
            self.unbounded = true;
            return;
        }
        self.spans.push(span);
    }

    /// What the answer proved: its merged spans, unless it outgrew them.
    fn finish(self) -> ProbeSpans {
        if self.unbounded {
            ProbeSpans::Unbounded
        } else {
            ProbeSpans::Bounded(merge_spans(self.spans))
        }
    }
}

/// Folds every row of one grouped batch into `spans`, an empty batch included.
///
/// The aggregate answers one row per occupied bucket over the two timestamp columns it was
/// asked for, so any other arity, and any row that does not hold two ordered timestamps, is
/// a failed probe rather than an empty one. No row at all is the ordinary answer of a delta
/// that changed no timestamp, and it proves no span.
fn absorb_grouped_spans(batch: &RecordBatch, spans: &mut SpanFold) -> Result<()> {
    if batch.num_columns() != 2 {
        return Err(unavailable(
            "timestamp aggregate did not answer two columns",
        ));
    }
    for row in 0..batch.num_rows() {
        spans.push(group_span(batch, row)?);
    }
    Ok(())
}

/// The half-open span one group occupies: the timestamps of its own rows, in milliseconds.
///
/// Both bounds are floored to the millisecond that contains them, and the span ends one
/// millisecond past the last one, so a sub-millisecond timestamp stays inside it and an
/// extra millisecond only costs a later miss. A group whose upper bound cannot be carried is
/// a failed probe: a span that silently stopped short would miss the rows beyond it.
fn group_span(batch: &RecordBatch, row: usize) -> Result<TimeChunk> {
    let min = group_timestamp(batch, 0, row)?;
    let max = group_timestamp(batch, 1, row)?;
    // MIN above MAX cannot be a hull of any row set, so the pair proves nothing.
    if min > max {
        return Err(unavailable("timestamp aggregate answered MIN above MAX"));
    }
    let min_ms = min
        .convert_to(TimeUnit::Millisecond)
        .ok_or_else(|| unavailable("the group's lower bound is not representable"))?;
    let max_ms = max
        .convert_to(TimeUnit::Millisecond)
        .ok_or_else(|| unavailable("the group's upper bound is not representable"))?;
    let end_ms = max_ms
        .value()
        .checked_add(1)
        .ok_or_else(|| unavailable("the group's upper bound is not representable"))?;
    Ok(TimeChunk::new(min_ms.value(), end_ms))
}

/// The spans of one grouped answer, sorted and merged.
///
/// Groups that overlap, and groups that merely touch — `[a, b)` and `[b, c)` — become one
/// span, because a dependency reaching either of them reaches the join. Two groups with a
/// gap between them never do: keeping that gap is the whole reason the delta is grouped.
fn merge_spans(mut spans: Vec<TimeChunk>) -> Vec<TimeChunk> {
    spans.sort_by_key(|span| (span.start_ms(), span.end_ms()));
    let mut merged: Vec<TimeChunk> = Vec::with_capacity(spans.len());
    for span in spans {
        match merged.last_mut() {
            Some(last) if span.start_ms() <= last.end_ms() => {
                if span.end_ms() > last.end_ms() {
                    let start_ms = last.start_ms();
                    *last = TimeChunk::new(start_ms, span.end_ms());
                }
            }
            _ => merged.push(span),
        }
    }
    merged
}

/// The `MIN` or `MAX` value of one group row, as a timestamp.
///
/// A batch hands out arrow arrays, so the cell is read through the datatypes helper that
/// reads a value out of one. A `NULL` extremum is not a proof — it names no millisecond of
/// the group — and neither is a column that answered some other type.
fn group_timestamp(batch: &RecordBatch, column: usize, row: usize) -> Result<Timestamp> {
    let array = batch.column(column);
    let scalar = ScalarValue::try_from_array(array, row)
        .map_err(|error| unavailable(format!("the group cell is unreadable: {error}")))?;
    let value = Value::try_from(scalar)
        .map_err(|error| unavailable(format!("the group cell is not a value: {error}")))?;
    match value {
        Value::Timestamp(timestamp) => Ok(timestamp),
        Value::Null => Err(unavailable("timestamp aggregate answered a NULL extremum")),
        other => Err(unavailable(format!(
            "timestamp aggregate answered {other:?} instead of a timestamp"
        ))),
    }
}

/// The per-region watermarks a probe proved, or why they prove nothing.
///
/// The proof has to name every region the probe asked about and no other, and no region
/// may report a watermark below the one it started from: a probe that misses a
/// participating region, adds one, leaves one unproved, or observes a regression cannot
/// be used to advance any cursor.
fn validate_watermarks(
    lower: &BTreeMap<u64, u64>,
    metrics: &RecordBatchMetrics,
) -> Result<BTreeMap<u64, u64>> {
    let mut high = BTreeMap::new();
    for entry in &metrics.region_watermarks {
        let Some(watermark) = entry.watermark else {
            return Err(unavailable(format!(
                "region {} participated but was not proved",
                entry.region_id
            )));
        };
        let Some(start) = lower.get(&entry.region_id) else {
            return Err(unavailable(format!(
                "region {} was not asked about",
                entry.region_id
            )));
        };
        if watermark < *start {
            return Err(unavailable(format!(
                "region {} reported a sequence below the one it started from",
                entry.region_id
            )));
        }
        if high.insert(entry.region_id, watermark).is_some() {
            return Err(unavailable(format!(
                "region {} was reported twice",
                entry.region_id
            )));
        }
    }
    if high.len() != lower.len() {
        return Err(unavailable(
            "the probe did not report every participating region",
        ));
    }
    Ok(high)
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;
    use std::pin::Pin;
    use std::task::{Context, Poll};

    use common_error::ext::ErrorExt;
    use common_meta::rpc::router::Region;
    use common_recordbatch::adapter::RegionWatermarkEntry;
    use common_recordbatch::error::CreateRecordBatchesSnafu;
    use common_recordbatch::{
        OrderOption, RecordBatchStream, RecordBatches, SendableRecordBatchStream,
    };
    use datatypes::arrow::array::TimestampMillisecondArray;
    use datatypes::prelude::ConcreteDataType;
    use datatypes::schema::{ColumnSchema, Schema, SchemaRef};
    use datatypes::vectors::{Int64Vector, TimestampMillisecondVector, VectorRef};
    use futures::Stream;

    use super::*;

    /// A two-column grouped answer: one `(MIN, MAX)` row per pair, `None` for a NULL.
    fn groups(rows: &[(Option<i64>, Option<i64>)]) -> RecordBatch {
        let column = |index: usize| -> VectorRef {
            let values = rows
                .iter()
                .map(|row| if index == 0 { row.0 } else { row.1 })
                .collect::<Vec<_>>();
            Arc::new(TimestampMillisecondVector::from(
                TimestampMillisecondArray::from(values),
            ))
        };
        let columns = vec![column(0), column(1)];
        let schema = Arc::new(Schema::new(
            (0..2)
                .map(|index| {
                    ColumnSchema::new(
                        format!("c{index}"),
                        ConcreteDataType::timestamp_millisecond_datatype(),
                        true,
                    )
                })
                .collect::<Vec<_>>(),
        ));
        RecordBatch::new(schema, columns).unwrap()
    }

    /// A grouped answer of two timestamp columns and no row at all.
    fn empty_groups() -> RecordBatch {
        groups(&[])
    }

    /// A batch of `columns` timestamp columns and no row at all.
    fn empty_batch(columns: usize) -> RecordBatch {
        let vectors: Vec<VectorRef> = (0..columns)
            .map(|_| {
                Arc::new(TimestampMillisecondVector::from(
                    TimestampMillisecondArray::from(Vec::<Option<i64>>::new()),
                )) as VectorRef
            })
            .collect();
        let schema = Arc::new(Schema::new(
            (0..columns)
                .map(|index| {
                    ColumnSchema::new(
                        format!("c{index}"),
                        ConcreteDataType::timestamp_millisecond_datatype(),
                        true,
                    )
                })
                .collect::<Vec<_>>(),
        ));
        RecordBatch::new(schema, vectors).unwrap()
    }

    /// A grouped answer whose columns are integers rather than timestamps.
    fn non_timestamp_groups() -> RecordBatch {
        let columns: Vec<VectorRef> = vec![
            Arc::new(Int64Vector::from_vec(vec![1000])),
            Arc::new(Int64Vector::from_vec(vec![2000])),
        ];
        let schema = Arc::new(Schema::new(vec![
            ColumnSchema::new("c0", ConcreteDataType::int64_datatype(), true),
            ColumnSchema::new("c1", ConcreteDataType::int64_datatype(), true),
        ]));
        RecordBatch::new(schema, columns).unwrap()
    }

    /// An aggregate answer of `columns` columns over `rows`, one row per inner slice.
    fn timestamp_batch(columns: usize, rows: &[Vec<Option<i64>>]) -> RecordBatch {
        let vectors: Vec<VectorRef> = (0..columns)
            .map(|index| {
                let values = rows
                    .iter()
                    .map(|row| row[index].expect("the test rows hold a timestamp"))
                    .collect::<Vec<_>>();
                Arc::new(TimestampMillisecondVector::from_values(values)) as VectorRef
            })
            .collect();
        let schema = Arc::new(Schema::new(
            (0..columns)
                .map(|index| {
                    ColumnSchema::new(
                        format!("c{index}"),
                        ConcreteDataType::timestamp_millisecond_datatype(),
                        true,
                    )
                })
                .collect::<Vec<_>>(),
        ));
        RecordBatch::new(schema, vectors).unwrap()
    }

    /// The per-region watermarks a probe reports.
    fn metrics(entries: &[(u64, Option<u64>)]) -> RecordBatchMetrics {
        RecordBatchMetrics {
            region_watermarks: entries
                .iter()
                .map(|(region_id, watermark)| RegionWatermarkEntry {
                    region_id: *region_id,
                    watermark: *watermark,
                })
                .collect(),
            ..Default::default()
        }
    }

    /// A route entry for one region, which is all the pairing reads of it.
    fn region_route(region_id: RegionId) -> RegionRoute {
        RegionRoute {
            region: Region {
                id: region_id,
                ..Default::default()
            },
            ..Default::default()
        }
    }

    /// The region id `table_id` owns for `region_number`, in whichever domain the id is
    /// asked for: the logical table's own, or the physical table's behind it.
    fn region_id(table_id: u32, region_number: u32) -> u64 {
        RegionId::new(table_id, region_number).as_u64()
    }

    const LOGICAL_TABLE_ID: u32 = 1025;
    const PHYSICAL_TABLE_ID: u32 = 1024;

    /// The route of a physical table with two regions, as the logical table's round sees it.
    fn physical_routes() -> Vec<RegionRoute> {
        (0..2)
            .map(|region_number| region_route(RegionId::new(PHYSICAL_TABLE_ID, region_number)))
            .collect()
    }

    #[test]
    fn sequence_range_pairs_each_logical_region_with_its_physical_region() {
        assert_eq!(
            paired_regions(LOGICAL_TABLE_ID, PHYSICAL_TABLE_ID, &physical_routes()).unwrap(),
            vec![
                (
                    region_id(PHYSICAL_TABLE_ID, 0),
                    region_id(LOGICAL_TABLE_ID, 0)
                ),
                (
                    region_id(PHYSICAL_TABLE_ID, 1),
                    region_id(LOGICAL_TABLE_ID, 1)
                ),
            ]
        );
        // A table that is not logical keeps both domains identical, so its round is the
        // identity mapping over the same region ids.
        assert_eq!(
            paired_regions(
                PHYSICAL_TABLE_ID,
                PHYSICAL_TABLE_ID,
                &[region_route(RegionId::new(PHYSICAL_TABLE_ID, 7))]
            )
            .unwrap(),
            vec![(
                region_id(PHYSICAL_TABLE_ID, 7),
                region_id(PHYSICAL_TABLE_ID, 7)
            )]
        );
    }

    #[test]
    fn sequence_range_rejects_a_route_it_cannot_pair_one_to_one() {
        // Nothing to probe proves nothing.
        assert!(paired_regions(LOGICAL_TABLE_ID, PHYSICAL_TABLE_ID, &[]).is_none());
        // One region number twice: a physical cursor would belong to two logical regions.
        assert!(
            paired_regions(
                LOGICAL_TABLE_ID,
                PHYSICAL_TABLE_ID,
                &[
                    region_route(RegionId::new(PHYSICAL_TABLE_ID, 0)),
                    region_route(RegionId::new(PHYSICAL_TABLE_ID, 1)),
                    region_route(RegionId::new(PHYSICAL_TABLE_ID, 0)),
                ]
            )
            .is_none()
        );
        // Regions of two tables: the route is not the one table the round is probing.
        assert!(
            paired_regions(
                LOGICAL_TABLE_ID,
                PHYSICAL_TABLE_ID,
                &[
                    region_route(RegionId::new(PHYSICAL_TABLE_ID, 0)),
                    region_route(RegionId::new(PHYSICAL_TABLE_ID + 9, 1)),
                ]
            )
            .is_none()
        );
    }

    #[test]
    fn sequence_range_rejects_a_route_of_another_physical_table() {
        // Every region belongs to one table, but not to the table the resolver named: the
        // route was swapped under the logical table, so the numbers it pairs name regions of
        // another table and no cursor may move.
        assert!(
            paired_regions(LOGICAL_TABLE_ID, PHYSICAL_TABLE_ID, &physical_routes()).is_some(),
            "the route the resolver named is the one that pairs"
        );
        assert!(
            paired_regions(LOGICAL_TABLE_ID, PHYSICAL_TABLE_ID + 1, &physical_routes()).is_none()
        );
        // One region of the route belongs elsewhere, so the whole route proves nothing.
        assert!(
            paired_regions(
                LOGICAL_TABLE_ID,
                PHYSICAL_TABLE_ID,
                &[
                    region_route(RegionId::new(PHYSICAL_TABLE_ID, 0)),
                    region_route(RegionId::new(PHYSICAL_TABLE_ID + 1, 1)),
                ]
            )
            .is_none()
        );
    }

    #[test]
    fn sequence_range_starts_the_probe_from_the_physical_cursors() {
        let paired =
            paired_regions(LOGICAL_TABLE_ID, PHYSICAL_TABLE_ID, &physical_routes()).unwrap();
        // The cursors the cache holds are the physical regions a request's read reported.
        let cursors = BTreeMap::from([(region_id(PHYSICAL_TABLE_ID, 0), 11)]);
        // The probe is asked about the logical regions, each starting from the sequence its
        // physical region got to; a region without a cursor starts from zero.
        assert_eq!(
            logical_lower(&paired, &cursors),
            BTreeMap::from([
                (region_id(LOGICAL_TABLE_ID, 0), 11),
                (region_id(LOGICAL_TABLE_ID, 1), 0)
            ])
        );
    }

    #[test]
    fn sequence_range_commits_a_logical_probe_answer_as_physical_cursors() {
        let paired =
            paired_regions(LOGICAL_TABLE_ID, PHYSICAL_TABLE_ID, &physical_routes()).unwrap();
        let lower = logical_lower(
            &paired,
            &BTreeMap::from([(region_id(PHYSICAL_TABLE_ID, 0), 11)]),
        );
        let high = validate_watermarks(
            &lower,
            &metrics(&[
                (region_id(LOGICAL_TABLE_ID, 0), Some(11)),
                (region_id(LOGICAL_TABLE_ID, 1), Some(4)),
            ]),
        )
        .unwrap();
        // The cursors and the watermark committed from them name the physical regions the
        // next read of the table will report.
        assert_eq!(
            physical_watermarks(&paired, &high).unwrap(),
            BTreeMap::from([
                (region_id(PHYSICAL_TABLE_ID, 0), 11),
                (region_id(PHYSICAL_TABLE_ID, 1), 4),
            ])
        );
    }

    #[test]
    fn sequence_range_rejects_a_probe_answer_that_misses_a_paired_region() {
        let paired =
            paired_regions(LOGICAL_TABLE_ID, PHYSICAL_TABLE_ID, &physical_routes()).unwrap();
        let complete = BTreeMap::from([
            (region_id(LOGICAL_TABLE_ID, 0), 11),
            (region_id(LOGICAL_TABLE_ID, 1), 4),
        ]);
        assert!(physical_watermarks(&paired, &complete).is_some());
        // An answer that leaves a paired region out cannot move either cursor.
        let missing = BTreeMap::from([(region_id(LOGICAL_TABLE_ID, 0), 11)]);
        assert!(physical_watermarks(&paired, &missing).is_none());
        // Neither can an answer that reports a region the route did not pair.
        let mut extra = complete.clone();
        extra.insert(region_id(LOGICAL_TABLE_ID, 2), 4);
        assert!(physical_watermarks(&paired, &extra).is_none());
        // A pairing that repeats a physical key is not one-to-one.
        assert!(
            physical_watermarks(
                &[
                    (
                        region_id(PHYSICAL_TABLE_ID, 0),
                        region_id(LOGICAL_TABLE_ID, 0)
                    ),
                    (
                        region_id(PHYSICAL_TABLE_ID, 0),
                        region_id(LOGICAL_TABLE_ID, 1)
                    ),
                ],
                &complete,
            )
            .is_none()
        );
    }

    /// What `batches` prove about the delta: the spans they fold into, or that they fold
    /// into more of them than a round retains.
    fn classify(batches: &[RecordBatch]) -> Result<ProbeSpans> {
        let mut spans = SpanFold::new();
        for batch in batches {
            absorb_grouped_spans(batch, &mut spans)?;
        }
        Ok(spans.finish())
    }

    /// The spans `batches` fold into, or why they fold into nothing.
    ///
    /// The tests that fold a small answer all assert its spans, so an answer that outgrows
    /// the cap fails the test rather than answering the spans it retained.
    fn fold(batches: &[RecordBatch]) -> Result<Vec<TimeChunk>> {
        match classify(batches)? {
            ProbeSpans::Bounded(spans) => Ok(spans),
            ProbeSpans::Unbounded => panic!("the answer should stay within the retained spans"),
        }
    }

    /// `count` groups spread far enough apart that no two of them merge into one span, one
    /// per `(start, start)` group.
    fn far_apart_groups(count: usize) -> RecordBatch {
        const GAP_MS: i64 = 60_000;
        let rows = (0..count)
            .map(|index| {
                let at = index as i64 * GAP_MS;
                (Some(at), Some(at))
            })
            .collect::<Vec<_>>();
        groups(&rows)
    }

    #[test]
    fn sequence_range_folds_each_group_into_its_own_span() {
        assert_eq!(
            fold(&[groups(&[
                (Some(1000), Some(3000)),
                (Some(5000), Some(5000))
            ])])
            .unwrap(),
            vec![TimeChunk::new(1000, 3001), TimeChunk::new(5000, 5001)]
        );
        // A singleton group is one millisecond wide, and the span is half-open: the
        // millisecond of the row is inside it, the next one is not.
        let singleton = fold(&[groups(&[(Some(7000), Some(7000))])]).unwrap();
        assert_eq!(singleton, vec![TimeChunk::new(7000, 7001)]);
        assert!(singleton[0].start_ms() <= 7000 && 7000 < singleton[0].end_ms());
        assert_eq!(singleton[0].end_ms(), 7001);
    }

    #[test]
    fn sequence_range_sorts_unordered_groups_across_batches() {
        // The engine answers the groups in no promised order, and one delta may arrive as
        // several batches.
        assert_eq!(
            fold(&[
                groups(&[(Some(9000), Some(9100)), (Some(1000), Some(1100))]),
                empty_groups(),
                groups(&[(Some(5000), Some(5000))]),
            ])
            .unwrap(),
            vec![
                TimeChunk::new(1000, 1101),
                TimeChunk::new(5000, 5001),
                TimeChunk::new(9000, 9101),
            ]
        );
    }

    #[test]
    fn sequence_range_merges_touching_and_overlapping_groups_but_never_bridges_a_gap() {
        // Adjacent spans join: `[0, 100)` and `[100, 200)` describe one stretch.
        assert_eq!(
            fold(&[groups(&[(Some(0), Some(99)), (Some(100), Some(199))])]).unwrap(),
            vec![TimeChunk::new(0, 200)]
        );
        // So do overlapping ones, whichever order they arrive in.
        assert_eq!(
            fold(&[groups(&[
                (Some(100), Some(299)),
                (Some(0), Some(199)),
                (Some(150), Some(160)),
            ])])
            .unwrap(),
            vec![TimeChunk::new(0, 300)]
        );
        // One millisecond of gap is a gap: the two groups stay two spans.
        assert_eq!(
            fold(&[groups(&[(Some(0), Some(99)), (Some(101), Some(199))])]).unwrap(),
            vec![TimeChunk::new(0, 100), TimeChunk::new(101, 200)]
        );
    }

    #[test]
    fn sequence_range_proves_no_span_for_an_empty_delta() {
        // Zero rows is the ordinary answer of a delta that changed no timestamp: it proves
        // no span rather than failing the probe.
        assert_eq!(fold(&[]).unwrap(), Vec::new());
        assert_eq!(fold(&[empty_groups()]).unwrap(), Vec::new());
        assert_eq!(fold(&[empty_groups(), empty_groups()]).unwrap(), Vec::new());
    }

    #[test]
    fn sequence_range_rejects_null_inverted_and_non_timestamp_extrema() {
        for batch in [
            // A NULL bound names no millisecond of the group, so it proves no span.
            groups(&[(Some(1000), None)]),
            groups(&[(None, Some(3000))]),
            groups(&[(None, None)]),
            // One well-formed group does not excuse a malformed one beside it.
            groups(&[(Some(1000), Some(1000)), (Some(3000), None)]),
            // MIN above MAX cannot be a hull of any row set.
            groups(&[(Some(3000), Some(1000))]),
            non_timestamp_groups(),
        ] {
            assert!(
                fold(&[batch]).is_err(),
                "the batch should not fold into spans"
            );
        }
    }

    #[test]
    fn sequence_range_rejects_wrong_arity() {
        for batches in [
            // One column.
            vec![timestamp_batch(1, &[vec![Some(1000)]])],
            // Three columns.
            vec![timestamp_batch(
                3,
                &[vec![Some(1000), Some(1000), Some(2000)]],
            )],
            // An empty batch still has to hold the two columns it was asked for.
            vec![groups(&[(Some(1000), Some(1000))]), empty_batch(1)],
            vec![empty_batch(3)],
        ] {
            assert!(
                fold(&batches).is_err(),
                "the batches should not fold into spans"
            );
        }
    }

    #[test]
    fn sequence_range_rejects_an_upper_bound_it_cannot_carry() {
        // The span ends one millisecond past MAX, so a MAX at the end of the range cannot
        // become a span without silently dropping the row behind it.
        assert!(fold(&[groups(&[(Some(0), Some(i64::MAX))])]).is_err());
    }

    #[test]
    fn sequence_range_width_is_a_positive_number_of_milliseconds() {
        assert_eq!(
            probe_width_millis(Duration::from_millis(300_000)).unwrap(),
            300_000
        );
        // A positive target finer than the bucket grid groups at one millisecond.
        assert_eq!(probe_width_millis(Duration::from_nanos(1)).unwrap(), 1);
        assert_eq!(probe_width_millis(Duration::from_micros(999)).unwrap(), 1);
        assert_eq!(probe_width_millis(Duration::from_micros(1_500)).unwrap(), 1);
        // Zero is not a width, and neither is a span no millisecond count can carry.
        assert!(probe_width_millis(Duration::ZERO).is_err());
        assert!(probe_width_millis(Duration::MAX).is_err());
    }

    #[test]
    fn sequence_range_maps_a_grouped_answer_to_its_dirty_span() {
        let span = TimeChunk::new(1000, 1001);
        let bounded = |spans: Vec<TimeChunk>| ProbeSpans::Bounded(spans);
        // Occupied groups are the spans, whether or not the cursors also moved.
        assert_eq!(
            dirty_span(true, bounded(vec![span])),
            DirtySpan::Hulls(vec![span])
        );
        assert_eq!(
            dirty_span(false, bounded(vec![span])),
            DirtySpan::Hulls(vec![span])
        );
        // No group at all: a quiet round keeps every entry, and a cursor that moved anyway
        // can only be describing rows the probe cannot see.
        assert_eq!(dirty_span(false, bounded(Vec::new())), DirtySpan::Nothing);
        assert_eq!(dirty_span(true, bounded(Vec::new())), DirtySpan::Everything);
    }

    #[test]
    fn sequence_range_evicts_everything_for_a_delta_it_cannot_bound() {
        // A delta with more groups than a round retains is not a quiet round and not the
        // spans it dropped: the entries those spans reached are unknown, so every entry of
        // the table goes, whether or not the cursors moved.
        assert_eq!(
            dirty_span(false, ProbeSpans::Unbounded),
            DirtySpan::Everything
        );
        assert_eq!(
            dirty_span(true, ProbeSpans::Unbounded),
            DirtySpan::Everything
        );
    }

    #[test]
    fn sequence_range_retains_exactly_the_cap_and_no_more() {
        // The cap itself is a bounded answer: the round still invalidates by spans.
        let at_cap = classify(&[far_apart_groups(MAX_RETAINED_SPANS)]).unwrap();
        let spans = match &at_cap {
            ProbeSpans::Bounded(spans) => spans.clone(),
            ProbeSpans::Unbounded => panic!("an answer of exactly the cap is bounded"),
        };
        assert_eq!(spans.len(), MAX_RETAINED_SPANS);
        assert_eq!(dirty_span(false, at_cap), DirtySpan::Hulls(spans));

        // One group more outgrows it, and the answer is no longer a span list.
        let over_cap = classify(&[far_apart_groups(MAX_RETAINED_SPANS + 1)]).unwrap();
        assert_eq!(over_cap, ProbeSpans::Unbounded);
        assert_eq!(dirty_span(false, over_cap), DirtySpan::Everything);
    }

    #[test]
    fn sequence_range_retains_no_prefix_of_an_answer_that_outgrows_the_cap() {
        // The cap is crossed half-way through the second batch. Every row of both batches is
        // still folded — reading them is what keeps a malformed group a failed probe — but
        // the spans folded before the cap are given up rather than kept as a prefix.
        let mut fold = SpanFold::new();
        let half = MAX_RETAINED_SPANS / 2;
        absorb_grouped_spans(&far_apart_groups(half), &mut fold).unwrap();
        absorb_grouped_spans(&far_apart_groups(half), &mut fold).unwrap();
        assert_eq!(fold.spans.len(), MAX_RETAINED_SPANS);
        assert!(!fold.unbounded);
        absorb_grouped_spans(&far_apart_groups(1), &mut fold).unwrap();
        assert!(fold.unbounded);
        assert!(
            fold.spans.is_empty(),
            "no span of an answer past the cap is retained"
        );
        assert_eq!(fold.finish(), ProbeSpans::Unbounded);

        // Rows after the cap are still read: a malformed one fails the probe instead of
        // being skipped along with the spans.
        let mut fold = SpanFold::new();
        absorb_grouped_spans(&far_apart_groups(MAX_RETAINED_SPANS + 1), &mut fold).unwrap();
        assert!(absorb_grouped_spans(&groups(&[(Some(1000), None)]), &mut fold).is_err());
        // Neither is an answer that outgrew the cap folded with the wrong arity.
        assert!(absorb_grouped_spans(&empty_batch(3), &mut fold).is_err());
    }

    #[test]
    fn sequence_range_counts_the_cap_per_group_not_per_merged_span() {
        // The cap counts the groups the engine answered — one row per occupied bucket — not
        // the spans they merge into, so a table dirty for longer than the cap's worth of
        // buckets evicts itself even though its buckets touch and would merge into one span.
        let buckets = MAX_RETAINED_SPANS + 1;
        let rows = (0..buckets)
            .map(|index| {
                let start = (index as i64) * 300_000;
                (Some(start), Some(start + 299_999))
            })
            .collect::<Vec<_>>();
        assert_eq!(classify(&[groups(&rows)]).unwrap(), ProbeSpans::Unbounded);
        // One bucket fewer is bounded, and its touching buckets still merge into one span.
        assert_eq!(
            classify(&[groups(&rows[..MAX_RETAINED_SPANS])]).unwrap(),
            ProbeSpans::Bounded(vec![TimeChunk::new(0, MAX_RETAINED_SPANS as i64 * 300_000)])
        );
    }

    #[test]
    fn sequence_range_rejects_missing_unproved_regressing_and_extra_watermarks() {
        let lower = BTreeMap::from([(1, 5), (2, 10)]);
        for entries in [
            vec![],
            vec![(1, Some(5))],
            vec![(1, Some(5)), (2, None)],
            vec![(1, Some(4)), (2, Some(10))],
            vec![(1, Some(5)), (2, Some(10)), (3, Some(20))],
            vec![(1, Some(5)), (1, Some(6)), (2, Some(10))],
        ] {
            assert!(
                validate_watermarks(&lower, &metrics(&entries)).is_err(),
                "{entries:?}"
            );
        }
        // A probe that saw nothing new proves exactly the cursors it started from.
        assert_eq!(
            validate_watermarks(&lower, &metrics(&[(1, Some(5)), (2, Some(10))])).unwrap(),
            lower
        );
        assert_eq!(
            validate_watermarks(&lower, &metrics(&[(1, Some(6)), (2, Some(12))])).unwrap(),
            BTreeMap::from([(1, 6), (2, 12)])
        );
    }

    #[tokio::test]
    async fn sequence_range_rejects_missing_metrics_and_affected_rows() {
        let lower = BTreeMap::from([(1, 0)]);
        assert_eq!(
            collect_sequence_range(Output::new_with_affected_rows(1), &lower)
                .await
                .unwrap_err()
                .status_code(),
            StatusCode::TableUnavailable
        );
        // Well-formed spans without terminal region metrics prove nothing about which
        // regions participated.
        let batch = groups(&[(Some(1000), Some(3000))]);
        let schema = batch.schema.clone();
        let batches = RecordBatches::try_new(schema, vec![batch]).unwrap();
        assert_eq!(
            collect_sequence_range(Output::new_with_record_batches(batches), &lower)
                .await
                .unwrap_err()
                .status_code(),
            StatusCode::TableUnavailable
        );
    }

    #[tokio::test]
    async fn sequence_range_commits_nothing_for_a_partial_stream() {
        let lower = BTreeMap::from([(1, 0)]);
        let batch = groups(&[(Some(1000), Some(3000))]);
        let schema = batch.schema.clone();
        // The first group arrives and the stream then fails: half an answer is no answer,
        // so neither the spans nor the watermarks reach the caller.
        let stream: SendableRecordBatchStream = Box::pin(ProbeStream {
            schema,
            batches: VecDeque::from([
                Ok(batch),
                Err(CreateRecordBatchesSnafu {
                    reason: "the probe stream broke".to_string(),
                }
                .build()),
            ]),
            metrics: Some(metrics(&[(1, Some(3))])),
        });
        // The probe stream's own error, not a proof: it carries no spans and no cursors.
        assert_eq!(
            collect_sequence_range(Output::new_with_stream(stream), &lower)
                .await
                .unwrap_err()
                .status_code(),
            StatusCode::Internal
        );
    }

    #[tokio::test]
    async fn sequence_range_drains_a_split_answer_past_the_cap_and_proves_its_watermarks() {
        let lower = BTreeMap::from([(1, 0)]);
        // The delta outgrows the cap in its second batch and a final empty batch follows it.
        // Every batch is still drained, so the watermarks the terminal metrics prove are the
        // answer's — and the spans are given up as unbounded rather than kept as a prefix.
        let first = far_apart_groups(MAX_RETAINED_SPANS / 2);
        let schema = first.schema.clone();
        let stream: SendableRecordBatchStream = Box::pin(ProbeStream {
            schema,
            batches: VecDeque::from([
                Ok(first),
                Ok(far_apart_groups(MAX_RETAINED_SPANS / 2 + 1)),
                Ok(empty_groups()),
            ]),
            metrics: Some(metrics(&[(1, Some(7))])),
        });
        let (high, spans) = collect_sequence_range(Output::new_with_stream(stream), &lower)
            .await
            .unwrap();
        // The answer advanced the cursor, and it is still an unbounded one: the table goes.
        assert_eq!(high, BTreeMap::from([(1, 7)]));
        assert_eq!(spans, ProbeSpans::Unbounded);
        assert_eq!(dirty_span(high != lower, spans), DirtySpan::Everything);
    }

    #[tokio::test]
    async fn sequence_range_commits_nothing_for_an_answer_that_fails_past_the_cap() {
        let lower = BTreeMap::from([(1, 0)]);
        // Outgrowing the cap is no reason to stop reading: the stream still has to end before
        // the answer is a proof, so a stream that breaks after the cap proves nothing at all —
        // not the cursors, and not the whole-table eviction an unbounded answer would carry.
        let first = far_apart_groups(MAX_RETAINED_SPANS + 1);
        let schema = first.schema.clone();
        let stream: SendableRecordBatchStream = Box::pin(ProbeStream {
            schema,
            batches: VecDeque::from([
                Ok(first),
                Err(CreateRecordBatchesSnafu {
                    reason: "the probe stream broke past the cap".to_string(),
                }
                .build()),
            ]),
            metrics: Some(metrics(&[(1, Some(7))])),
        });
        assert_eq!(
            collect_sequence_range(Output::new_with_stream(stream), &lower)
                .await
                .unwrap_err()
                .status_code(),
            StatusCode::Internal
        );
    }

    /// A record batch stream that yields `batches` and then ends, failing when the last item
    /// is an error, as a probe whose region read broke mid-answer does. `metrics` is the
    /// terminal proof it reports once it is drained.
    struct ProbeStream {
        schema: SchemaRef,
        batches: VecDeque<common_recordbatch::error::Result<RecordBatch>>,
        metrics: Option<RecordBatchMetrics>,
    }

    impl Stream for ProbeStream {
        type Item = common_recordbatch::error::Result<RecordBatch>;

        fn poll_next(mut self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Option<Self::Item>> {
            Poll::Ready(self.batches.pop_front())
        }
    }

    impl RecordBatchStream for ProbeStream {
        fn schema(&self) -> SchemaRef {
            self.schema.clone()
        }

        fn output_ordering(&self) -> Option<&[OrderOption]> {
            None
        }

        fn metrics(&self) -> Option<RecordBatchMetrics> {
            self.metrics.clone()
        }
    }
}
