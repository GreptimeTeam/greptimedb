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

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::hash::Hash;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use arrow::array::{AsArray, Int64Array, UInt32Array};
use arrow::compute::{cast, take_record_batch};
use arrow::datatypes::{DataType, Int64Type, Schema, SchemaRef};
use arrow::record_batch::RecordBatch;
use common_runtime::spawn_global;
use common_telemetry::warn;
use common_time::Timestamp;
use common_time::timestamp::TimeUnit;
use datafusion::datasource::memory::MemorySourceConfig;
use datafusion::execution::TaskContext;
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryReservation};
use datafusion::physical_expr::expressions::{
    BinaryExpr, Column, DynamicFilterPhysicalExpr, Literal,
};
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode};
use datafusion::physical_plan::metrics::{ExecutionPlanMetricsSet, MetricBuilder, MetricsSet};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    ColumnarValue, DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties,
    SendableRecordBatchStream, collect,
};
use datafusion_common::tree_node::TreeNodeRecursion;
use datafusion_common::{Result, ScalarValue, internal_err};
use datafusion_expr::Operator;
use datafusion_physical_expr::PhysicalExpr;
use futures::StreamExt;
use store_api::region_engine::TimeRangeRows;
use table::table::scan::RegionScanExec;

use crate::metrics::SLICE_AGG_CACHE_SLICES_TOTAL;

use crate::optimizer::slice_agg_cache::find_scan;
use crate::optimizer::slice_agg_cache::identity::PlanDigest;
use crate::optimizer::slice_agg_cache::store::{
    FingerprintDigest, SliceCacheStore, SliceEntry, SliceKey, fingerprint_digest,
};

/// Slices fingerprinted per call to the scanner.
const FINGERPRINT_BATCH: usize = 256;
/// Most ranges to scan that cached slices are pruned around.
const MAX_PRUNED_RANGES: usize = 64;

/// The start of the slice a timestamp falls in, in the unit of the timestamp.
#[derive(Debug, PartialEq, Eq, Hash)]
pub(super) struct SliceStartExpr {
    pub(super) name: String,
    pub(super) index: usize,
    pub(super) width: i64,
}

impl fmt::Display for SliceStartExpr {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "slice_start({}@{}, {})",
            self.name, self.index, self.width
        )
    }
}

impl PhysicalExpr for SliceStartExpr {
    fn data_type(&self, _input_schema: &Schema) -> Result<DataType> {
        Ok(DataType::Int64)
    }

    fn nullable(&self, input_schema: &Schema) -> Result<bool> {
        Ok(input_schema.field(self.index).is_nullable())
    }

    fn evaluate(&self, batch: &RecordBatch) -> Result<ColumnarValue> {
        let values = cast(batch.column(self.index), &DataType::Int64)?;
        let width = self.width;
        let starts: Int64Array = values
            .as_primitive::<Int64Type>()
            .unary(|v| v.div_euclid(width) * width);
        Ok(ColumnarValue::Array(Arc::new(starts)))
    }

    fn children(&self) -> Vec<&Arc<dyn PhysicalExpr>> {
        vec![]
    }

    fn with_new_children(
        self: Arc<Self>,
        _children: Vec<Arc<dyn PhysicalExpr>>,
    ) -> Result<Arc<dyn PhysicalExpr>> {
        Ok(self)
    }

    fn fmt_sql(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{self}")
    }
}

/// A partial aggregation evaluated per time slice through the cache.
///
/// `input` is the original partial aggregation, grouped by a key that gives each group's
/// slice. If that key is an added [SliceStartExpr], this operator removes it, so its
/// output schema is the original one.
pub(super) struct SliceAggExec {
    pub(super) input: Arc<dyn ExecutionPlan>,
    pub(super) schema: SchemaRef,
    pub(super) properties: Arc<PlanProperties>,
    pub(super) slice_column: SliceColumn,
    pub(super) ts_name: String,
    pub(super) ts_unit: TimeUnit,
    pub(super) width: i64,
    pub(super) slices: Vec<(i64, i64)>,
    pub(super) identity: PlanDigest,
    pub(super) store: Arc<SliceCacheStore>,
    /// Shared by the partitions of one execution.
    pub(super) state: Mutex<Option<Arc<ExecState>>>,
    pub(super) metrics: ExecutionPlanMetricsSet,
}

/// The slices of an execution by how the cache serves them.
#[derive(Default)]
struct SliceLookup {
    /// States of the cached slices.
    hits: Vec<RecordBatch>,
    hit_slices: HashSet<i64>,
    /// Slices to cache, by slice start.
    pending: HashMap<i64, (SliceKey, FingerprintDigest)>,
    /// Pending slices whose cached entry has another fingerprint.
    stale: usize,
    /// Slices the scanner reads no rows in, which are scanned but not cached.
    empty: usize,
    /// Ranges to scan, with adjacent slices merged.
    misses: Vec<(i64, i64)>,
}

pub(super) struct ExecState {
    identity: PlanDigest,
    store: Arc<SliceCacheStore>,
    /// Cached states, emitted by partition 0.
    hits: Mutex<Vec<RecordBatch>>,
    hit_slices: HashSet<i64>,
    /// Slices to cache once every partition has finished, by slice start.
    pending: HashMap<i64, (SliceKey, FingerprintDigest)>,
    /// States handed over by the partitions that finished.
    collected: Mutex<Vec<Collected>>,
    collected_bytes: AtomicUsize,
    /// The states exceeded [SliceCacheStore::max_collect_bytes].
    overflow: AtomicBool,
    running: AtomicUsize,
    /// Nothing is cached: the query memory pool refused the states.
    failed: AtomicBool,
}

/// States of slices to cache, slice column included, collected by one partition.
struct Collected {
    batches: Vec<RecordBatch>,
    /// Holds the size of `batches` in the query memory pool until they are cached.
    reservation: MemoryReservation,
}

impl Collected {
    fn clear(&mut self) {
        self.batches.clear();
        self.reservation.free();
    }
}

/// The output column of the partial aggregation that gives the slice of each group.
#[derive(Clone, Copy)]
pub(super) struct SliceColumn {
    pub(super) index: usize,
    /// Whether the column is an added [SliceStartExpr] to remove from the output.
    pub(super) added: bool,
    /// Units of the column in one unit of the time index.
    pub(super) scale: i64,
    pub(super) width: i64,
}

impl SliceColumn {
    fn starts(&self, batch: &RecordBatch) -> Result<Vec<i64>> {
        let values = cast(batch.column(self.index), &DataType::Int64)?;
        values
            .as_primitive::<Int64Type>()
            .iter()
            .map(|v| match v {
                Some(v) => Ok(v.div_euclid(self.scale).div_euclid(self.width) * self.width),
                None => internal_err!("slice column of a row is null"),
            })
            .collect()
    }

    fn strip(&self, batch: &RecordBatch, schema: &SchemaRef) -> Result<RecordBatch> {
        if !self.added {
            return Ok(batch.clone());
        }
        let mut columns = batch.columns().to_vec();
        columns.remove(self.index);
        Ok(RecordBatch::try_new(schema.clone(), columns)?)
    }
}

impl ExecState {
    /// Splits a batch of `input` by slice, drops cached slices and the slice column, and
    /// keeps the states of slices to cache in `collected`.
    fn split(
        &self,
        batch: RecordBatch,
        slice_column: SliceColumn,
        schema: &SchemaRef,
        collected: &mut Collected,
    ) -> Result<Vec<RecordBatch>> {
        // A partial aggregation that skips aggregating, as for `count(DISTINCT)` over many
        // values, passes every input row through; splitting them would cost more than the
        // aggregation itself.
        if self.hit_slices.is_empty() && (self.pending.is_empty() || self.gave_up()) {
            // Another partition may have given up after this one collected states.
            collected.clear();
            return Ok(vec![slice_column.strip(&batch, schema)?]);
        }
        let mut rows: HashMap<i64, Vec<u32>> = HashMap::new();
        for (row, start) in slice_column.starts(&batch)?.into_iter().enumerate() {
            if !self.hit_slices.contains(&start) {
                rows.entry(start).or_default().push(row as u32);
            }
        }
        let mut outputs = Vec::with_capacity(rows.len());
        for (start, indices) in rows {
            let indices = UInt32Array::from(indices);
            let whole = indices.len() == batch.num_rows();
            let part = if whole {
                batch.clone()
            } else {
                take_record_batch(&batch, &indices)?
            };
            if self.pending.contains_key(&start) {
                if self.gave_up() {
                    collected.clear();
                } else {
                    // The partial aggregation emits slices of one large batch. Kept as is, a
                    // slice would be sized, and cached, with the buffers of the whole batch.
                    let states = if whole {
                        take_record_batch(&batch, &indices)?
                    } else {
                        part.clone()
                    };
                    self.collect(states, collected);
                }
            }
            outputs.push(slice_column.strip(&part, schema)?);
        }
        Ok(outputs)
    }

    /// Keeps a batch of states to cache. Collecting stops for the whole execution once
    /// the states exceed [SliceCacheStore::max_collect_bytes] or the memory pool refuses
    /// them; the query goes on either way.
    fn collect(&self, part: RecordBatch, collected: &mut Collected) {
        let size = part.get_array_memory_size();
        if self.collected_bytes.fetch_add(size, Ordering::Relaxed) + size
            > self.store.max_collect_bytes
        {
            self.overflow.store(true, Ordering::SeqCst);
            self.give_up(collected);
            return;
        }
        if collected.reservation.try_grow(size).is_err() {
            self.failed.store(true, Ordering::SeqCst);
            self.give_up(collected);
            return;
        }
        collected.batches.push(part);
    }

    fn gave_up(&self) -> bool {
        self.overflow.load(Ordering::SeqCst) || self.failed.load(Ordering::SeqCst)
    }

    /// Releases the states of this partition and of those already finished, which would
    /// otherwise hold query memory until the query ends.
    fn give_up(&self, collected: &mut Collected) {
        collected.clear();
        self.collected.lock().unwrap().clear();
    }

    /// Called when a partition ran to its end. The last one hands the collected states to
    /// a background task that caches them, so the query does not wait for it; a failure
    /// there only costs later hits. A cancelled or failed partition never gets here, so
    /// `running` stays above zero and its execution caches nothing.
    fn finish_partition(
        self: &Arc<Self>,
        collected: Collected,
        partial: Arc<dyn ExecutionPlan>,
        slice_column: SliceColumn,
        schema: SchemaRef,
        context: Arc<TaskContext>,
    ) {
        {
            // Checked under the lock: a partition giving up clears the shared states after
            // setting its flag, so states pushed here are either cleared by it or see the
            // flag.
            let mut shared = self.collected.lock().unwrap();
            if self.gave_up() {
                shared.clear();
            } else if !collected.batches.is_empty() {
                shared.push(collected);
            }
        }
        if self.running.fetch_sub(1, Ordering::SeqCst) != 1 || self.failed.load(Ordering::SeqCst) {
            return;
        }
        if self.overflow.load(Ordering::SeqCst) {
            self.store.oversized.insert(self.identity, ());
            return;
        }
        let mut batches = Vec::new();
        let mut reservations = Vec::new();
        for collected in std::mem::take(&mut *self.collected.lock().unwrap()) {
            batches.extend(collected.batches);
            reservations.push(collected.reservation);
        }
        let state = self.clone();
        let _handle = spawn_global(async move {
            if let Err(e) = state
                .cache_states(batches, &partial, slice_column, &schema, context)
                .await
            {
                warn!("Failed to cache slice aggregate states: {e}");
            }
            drop(reservations);
        });
    }

    /// Every partition emits its own states for a group, so the states are first merged
    /// by a `PartialReduce` aggregation over the slice-grouped partial aggregation.
    async fn cache_states(
        &self,
        batches: Vec<RecordBatch>,
        partial: &Arc<dyn ExecutionPlan>,
        slice_column: SliceColumn,
        schema: &SchemaRef,
        context: Arc<TaskContext>,
    ) -> Result<()> {
        let Some(partial) = partial.downcast_ref::<AggregateExec>() else {
            return internal_err!("SliceAggExec input is not an aggregation");
        };
        let mut by_slice: HashMap<i64, Vec<RecordBatch>> = HashMap::new();
        if !batches.is_empty() {
            let states = MemorySourceConfig::try_new_exec(&[batches], partial.schema(), None)?;
            let reduce = AggregateExec::try_new(
                AggregateMode::PartialReduce,
                partial.group_expr().as_final(),
                partial.aggr_expr().to_vec(),
                vec![None; partial.aggr_expr().len()],
                states,
                partial.input_schema(),
            )?;
            for batch in collect(Arc::new(reduce), context).await? {
                let mut rows: HashMap<i64, Vec<u32>> = HashMap::new();
                for (row, start) in slice_column.starts(&batch)?.into_iter().enumerate() {
                    rows.entry(start).or_default().push(row as u32);
                }
                for (start, indices) in rows {
                    let part = take_record_batch(&batch, &UInt32Array::from(indices))?;
                    by_slice
                        .entry(start)
                        .or_default()
                        .push(slice_column.strip(&part, schema)?);
                }
            }
        }
        for (start, (key, fingerprint)) in &self.pending {
            self.store.entries.insert(
                key.clone(),
                Arc::new(SliceEntry {
                    fingerprint: *fingerprint,
                    batches: by_slice.remove(start).unwrap_or_default(),
                }),
            );
        }
        self.store.entries.run_pending_tasks();
        self.store.report_bytes();
        Ok(())
    }
}

impl SliceAggExec {
    fn timestamp_literal(&self, value: i64, data_type: &DataType) -> Arc<dyn PhysicalExpr> {
        let tz = match data_type {
            DataType::Timestamp(_, tz) => tz.clone(),
            _ => None,
        };
        let v = Some(value);
        Arc::new(Literal::new(match self.ts_unit {
            TimeUnit::Second => ScalarValue::TimestampSecond(v, tz),
            TimeUnit::Millisecond => ScalarValue::TimestampMillisecond(v, tz),
            TimeUnit::Microsecond => ScalarValue::TimestampMicrosecond(v, tz),
            TimeUnit::Nanosecond => ScalarValue::TimestampNanosecond(v, tz),
        }))
    }

    fn init(&self) -> Result<Arc<ExecState>> {
        let mut guard = self.state.lock().unwrap();
        if let Some(state) = guard.as_ref() {
            return Ok(state.clone());
        }
        let Some(scan) = find_scan(self.input.children()[0]) else {
            return internal_err!("SliceAggExec lost its region scan");
        };

        let lookup = self.look_up_slices(scan);
        // Rows of cached slices that are not pruned are dropped after aggregation, so a
        // predicate too fragmented to evaluate cheaply is not worth adding.
        if !lookup.hit_slices.is_empty() && lookup.misses.len() <= MAX_PRUNED_RANGES {
            self.prune_hit_slices(scan, &lookup.misses)?;
        }
        self.store.report_bytes();
        self.record_slice_metrics(&lookup);

        let state = Arc::new(ExecState {
            identity: self.identity,
            store: self.store.clone(),
            hits: Mutex::new(lookup.hits),
            hit_slices: lookup.hit_slices,
            pending: lookup.pending,
            collected: Mutex::new(Vec::new()),
            collected_bytes: AtomicUsize::new(0),
            overflow: AtomicBool::new(false),
            running: AtomicUsize::new(self.properties.partitioning.partition_count()),
            failed: AtomicBool::new(false),
        });
        *guard = Some(state.clone());
        Ok(state)
    }

    /// Looks each slice up in the cache against the fingerprint the scanner gives it.
    /// A slice the scanner reads no rows in is left to the scan, which costs nothing
    /// there; caching it would cost a lookup on every run.
    fn look_up_slices(&self, scan: &RegionScanExec) -> SliceLookup {
        let mut lookup = SliceLookup::default();
        // A fingerprint lists every file overlapping its slice, so fingerprints are taken
        // in batches to bound their memory when many files span many slices.
        for slices in self.slices.chunks(FINGERPRINT_BATCH) {
            let bounds: Vec<_> = slices
                .iter()
                .map(|&(lo, hi)| {
                    (
                        Timestamp::new(lo, self.ts_unit),
                        Timestamp::new(hi, self.ts_unit),
                    )
                })
                .collect();
            let rows = scan.time_range_fingerprints(&bounds);
            for (&(lo, hi), rows) in slices.iter().zip(rows) {
                let start = lo.div_euclid(self.width) * self.width;
                let key = SliceKey {
                    plan: self.identity,
                    start: lo,
                    end: hi,
                };
                // A slice the window cuts short gets other bounds once the window slides, so
                // caching it would only hold memory until the idle timeout.
                let fingerprint = match rows {
                    TimeRangeRows::Fingerprint(fingerprint) if hi - lo == self.width => {
                        Some(fingerprint_digest(&fingerprint))
                    }
                    TimeRangeRows::Empty => {
                        lookup.empty += 1;
                        None
                    }
                    _ => None,
                };
                if let Some(fingerprint) = fingerprint {
                    if let Some(entry) = self.store.entries.get(&key) {
                        if entry.fingerprint == fingerprint {
                            lookup.hits.extend(entry.batches.iter().cloned());
                            lookup.hit_slices.insert(start);
                            continue;
                        }
                        lookup.stale += 1;
                    }
                    lookup.pending.insert(start, (key, fingerprint));
                }
                match lookup.misses.last_mut() {
                    Some(last) if last.1 == lo => last.1 = hi,
                    _ => lookup.misses.push((lo, hi)),
                }
            }
        }
        lookup
    }

    /// Lets the scan skip the rows of cached slices. Correctness does not depend on it:
    /// [ExecState::split] drops the states of cached slices after aggregation.
    fn prune_hit_slices(&self, scan: &RegionScanExec, misses: &[(i64, i64)]) -> Result<()> {
        let schema = scan.schema();
        let index = schema.index_of(&self.ts_name)?;
        let data_type = schema.field(index).data_type();
        let column: Arc<dyn PhysicalExpr> = Arc::new(Column::new(&self.ts_name, index));
        let predicate = misses
            .iter()
            .map(|&(lo, hi)| -> Arc<dyn PhysicalExpr> {
                let ge = Arc::new(BinaryExpr::new(
                    column.clone(),
                    Operator::GtEq,
                    self.timestamp_literal(lo, data_type),
                ));
                let lt = Arc::new(BinaryExpr::new(
                    column.clone(),
                    Operator::Lt,
                    self.timestamp_literal(hi, data_type),
                ));
                Arc::new(BinaryExpr::new(ge, Operator::And, lt))
            })
            .reduce(|a, b| Arc::new(BinaryExpr::new(a, Operator::Or, b)))
            .unwrap_or_else(|| Arc::new(Literal::new(ScalarValue::Boolean(Some(false)))));
        let filter = Arc::new(DynamicFilterPhysicalExpr::new(
            vec![column],
            Arc::new(Literal::new(ScalarValue::Boolean(Some(true)))),
        ));
        filter.update(predicate)?;
        scan.add_dyn_filters_to_predicate(vec![filter]);
        Ok(())
    }

    fn record_slice_metrics(&self, lookup: &SliceLookup) {
        // `uncacheable` slices are cut short by the window or have no fingerprint, `stale`
        // ones a cached entry whose fingerprint differs, and `absent` ones no entry.
        let uncacheable =
            self.slices.len() - lookup.hit_slices.len() - lookup.pending.len() - lookup.empty;
        for (name, result, count) in [
            ("slice_hits", "hit", lookup.hit_slices.len()),
            ("slice_empty", "empty", lookup.empty),
            ("slice_stale", "stale", lookup.stale),
            (
                "slice_absent",
                "absent",
                lookup.pending.len() - lookup.stale,
            ),
            ("slice_uncacheable", "uncacheable", uncacheable),
        ] {
            MetricBuilder::new(&self.metrics)
                .global_counter(name)
                .add(count);
            SLICE_AGG_CACHE_SLICES_TOTAL
                .with_label_values(&[result])
                .inc_by(count as u64);
        }
    }
}

impl fmt::Debug for SliceAggExec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SliceAggExec")
            .field("slices", &self.slices.len())
            .finish()
    }
}

impl DisplayAs for SliceAggExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        write!(
            f,
            "SliceAggExec: slices={}, width={}",
            self.slices.len(),
            self.width
        )
    }
}

impl ExecutionPlan for SliceAggExec {
    fn name(&self) -> &str {
        "SliceAggExec"
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(Self {
            input: children[0].clone(),
            schema: self.schema.clone(),
            properties: self.properties.clone(),
            slice_column: self.slice_column,
            ts_name: self.ts_name.clone(),
            ts_unit: self.ts_unit,
            width: self.width,
            slices: self.slices.clone(),
            identity: self.identity,
            store: self.store.clone(),
            state: Mutex::new(None),
            metrics: ExecutionPlanMetricsSet::new(),
        }))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let elapsed_compute = MetricBuilder::new(&self.metrics).elapsed_compute(partition);
        let timer = elapsed_compute.timer();
        let state = self.init()?;
        timer.done();
        let hits = if partition == 0 {
            std::mem::take(&mut *state.hits.lock().unwrap())
        } else {
            Vec::new()
        };
        let mut input = self.input.execute(partition, context.clone())?;
        let partial = self.input.clone();
        let slice_column = self.slice_column;
        let schema = self.schema.clone();
        let mut collected = Collected {
            batches: Vec::new(),
            reservation: MemoryConsumer::new(format!("SliceAggExec[{partition}]"))
                .register(context.memory_pool()),
        };
        let stream = async_stream::try_stream! {
            for batch in hits {
                yield batch;
            }
            while let Some(batch) = input.next().await {
                let timer = elapsed_compute.timer();
                let outputs = state.split(batch?, slice_column, &schema, &mut collected)?;
                timer.done();
                for output in outputs {
                    yield output;
                }
            }
            state.finish_partition(collected, partial, slice_column, schema, context);
        };
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            self.schema.clone(),
            stream,
        )))
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }
}

#[cfg(test)]
mod tests {
    use arrow::datatypes::Field;
    use datafusion::execution::memory_pool::{GreedyMemoryPool, MemoryPool};
    use datafusion::physical_plan::empty::EmptyExec;

    use super::*;
    use crate::options::QueryOptions;

    fn exec_state() -> ExecState {
        exec_state_with(SliceCacheStore::new(&QueryOptions::default()), 1)
    }

    fn exec_state_with(store: SliceCacheStore, partitions: usize) -> ExecState {
        ExecState {
            identity: [0; 32],
            store: Arc::new(store),
            hits: Mutex::new(Vec::new()),
            hit_slices: HashSet::new(),
            pending: HashMap::new(),
            collected: Mutex::new(Vec::new()),
            collected_bytes: AtomicUsize::new(0),
            overflow: AtomicBool::new(false),
            running: AtomicUsize::new(partitions),
            failed: AtomicBool::new(false),
        }
    }

    fn collected(pool: &Arc<dyn MemoryPool>) -> Collected {
        Collected {
            batches: Vec::new(),
            reservation: MemoryConsumer::new("test").register(pool),
        }
    }

    fn finish(state: &Arc<ExecState>, collected: Collected) {
        let schema = batch().schema();
        state.finish_partition(
            collected,
            Arc::new(EmptyExec::new(schema.clone())),
            SliceColumn {
                index: 0,
                added: true,
                scale: 1,
                width: 1,
            },
            schema,
            Arc::new(TaskContext::default()),
        );
    }

    fn batch() -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)]));
        RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(vec![1; 1024]))]).unwrap()
    }

    /// A memory pool that refuses the states stops caching for the execution without
    /// failing the query, and releases what was reserved.
    #[test]
    fn test_collect_gives_up_when_memory_pool_refuses() {
        let state = exec_state();
        let pool: Arc<dyn MemoryPool> =
            Arc::new(GreedyMemoryPool::new(batch().get_array_memory_size() + 1));
        let mut collected = collected(&pool);
        state.collect(batch(), &mut collected);
        assert_eq!(1, collected.batches.len());
        assert!(!state.failed.load(Ordering::SeqCst));

        state.collect(batch(), &mut collected);
        assert!(state.failed.load(Ordering::SeqCst));
        assert!(collected.batches.is_empty());
        assert_eq!(0, pool.reserved());
    }

    /// Until every partition has finished, the states of those that did stay out of the
    /// cache: a cancelled partition never finishes, so its execution caches nothing.
    #[test]
    fn test_states_wait_for_every_partition() {
        let state = Arc::new(exec_state_with(
            SliceCacheStore::new(&QueryOptions::default()),
            2,
        ));
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(usize::MAX));
        let mut first = collected(&pool);
        state.collect(batch(), &mut first);
        finish(&state, first);

        assert_eq!(1, state.collected.lock().unwrap().len());
        assert_eq!(1, state.running.load(Ordering::SeqCst));
    }

    /// States over the collect limit stop caching for the plan and release the memory of
    /// the partitions that already finished.
    #[test]
    fn test_overflow_releases_finished_partitions() {
        let size = batch().get_array_memory_size();
        let mut store = SliceCacheStore::new(&QueryOptions::default());
        store.max_collect_bytes = size * 3 / 2;
        let state = Arc::new(exec_state_with(store, 2));
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(usize::MAX));

        let mut first = collected(&pool);
        state.collect(batch(), &mut first);
        finish(&state, first);
        assert_eq!(size, pool.reserved());

        let mut second = collected(&pool);
        state.collect(batch(), &mut second);
        assert_eq!(0, pool.reserved());

        finish(&state, second);
        assert!(state.collected.lock().unwrap().is_empty());
        assert!(state.store.oversized.contains_key(&state.identity));
    }

    /// A batch sliced out of a larger one is collected at the size of its own rows.
    #[test]
    fn test_split_collects_sliced_batch_at_its_own_size() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("slice", DataType::Int64, false),
            Field::new("v", DataType::Int64, false),
        ]));
        let large = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from(vec![0; 4096])),
                Arc::new(Int64Array::from(vec![1; 4096])),
            ],
        )
        .unwrap();
        let sliced = large.slice(0, 8);
        let mut state = exec_state();
        state.pending.insert(
            0,
            (
                SliceKey {
                    plan: [0; 32],
                    start: 0,
                    end: 1,
                },
                [0; 32],
            ),
        );
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(usize::MAX));
        let mut collected = collected(&pool);
        let output_schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)]));
        state
            .split(
                sliced,
                SliceColumn {
                    index: 0,
                    added: true,
                    scale: 1,
                    width: 1,
                },
                &output_schema,
                &mut collected,
            )
            .unwrap();

        assert_eq!(1, collected.batches.len());
        assert!(pool.reserved() < large.get_array_memory_size() / 16);
    }
}
