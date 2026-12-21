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

//! The local half of a materialized broadcast join, as a physical plan node.
//!
//! [`MaterializeExec`] runs the build side once on the frontend. Its output is shared
//! through a [`tokio::sync::OnceCell`] holding one shared future, so the two consumers - the
//! stage itself and the merge stage that binds the batches into the remote join template -
//! observe the same evaluation, the same value and the same failure:
//!
//! * the first caller drives the materialization, every later caller awaits the same future,
//!   which keeps its position in the build side's stream when a waiter goes away,
//! * the read runs inside the callers, not in a background task, so dropping every waiter
//!   pauses it,
//! * a failure is part of the cached outcome, so no later caller reads the build side again:
//!   parts of the build side cannot be polled twice.
//!
//! The materialization collects every batch of the build side and has no run-time row limit of its
//! own: whether a build side is small enough to broadcast is a planning decision, taken from the
//! table statistics (`MAX_BROADCAST_BUILD_BYTES` of the materialized broadcast join planner). The
//! collected batches are charged to the query's memory pool as they arrive, and stay charged for
//! as long as the stage caches them, so a pool that refuses the growth fails the materialization.
//! That failure is reported as [`BroadcastMaterializeError`], which identifies the stage in an
//! error chain: the query then falls back to the plan it would have run without the broadcast
//! (`DatafusionQueryEngine::exec_query_plan`), because nothing of this stage has been shipped to
//! the client yet.

use std::fmt::{self, Debug, Formatter};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use arrow::array::{Array, ArrayRef, BooleanBuilder, RecordBatch, UInt64Array, new_null_array};
use arrow::compute::filter_record_batch;
use arrow::record_batch::RecordBatchOptions;
use arrow::util::bit_util;
use arrow_schema::{Field, Schema, SchemaRef};
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryReservation};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    ChildrenPropertiesMode, DisplayAs, DisplayFormatType, Distribution, EmptyRecordBatchStream,
    ExecutionPlan, InputDistributionRequirements, Partitioning, PlanProperties,
    ReplaceChildrenOptions,
};
use datafusion_common::tree_node::TreeNodeRecursion;
use datafusion_common::utils::memory::RecordBatchMemoryCounter;
use datafusion_common::{DataFusionError, Result};
use datafusion_physical_expr::EquivalenceProperties;
use futures_util::future::{BoxFuture, Shared};
use futures_util::{FutureExt, StreamExt};
use tokio::sync::{OnceCell, watch};

/// The terminal outcome of the build side: the batches, or the error every caller observes.
type Evaluation = std::result::Result<Arc<MaterializedBuild>, Arc<DataFusionError>>;

/// One evaluation, cloned by every caller, so a waiter that is dropped resumes it instead of
/// starting the build side again.
type SharedEvaluation = Shared<BoxFuture<'static, Evaluation>>;

/// The build side collected on the frontend, and the memory it holds in the pool of the query.
///
/// The batches outlive the call that collected them: they stay in the evaluation cell of the
/// stage and are read by every later consumer. The reservation is kept with them, so the pool
/// accounts for the build side for as long as the stage holds it - a concurrent query cannot pass
/// admission against the same headroom - and returns the bytes only when the stage is dropped or
/// releases the build side.
struct MaterializedBuild {
    /// Empty once the query released the build side; guarded because the release happens through
    /// a clone of the stage while other consumers may still read it.
    contents: Mutex<Option<MaterializedContents>>,
}

struct MaterializedContents {
    batches: Vec<RecordBatch>,
    /// Returned to the pool of the query when the contents are dropped.
    _reservation: MemoryReservation,
}

impl MaterializedBuild {
    fn new(batches: Vec<RecordBatch>, reservation: MemoryReservation) -> Self {
        Self {
            contents: Mutex::new(Some(MaterializedContents {
                batches,
                _reservation: reservation,
            })),
        }
    }

    /// The batches of the build side, or `None` once the stage released them.
    fn batches(&self) -> Option<Vec<RecordBatch>> {
        lock(&self.contents)
            .as_ref()
            .map(|contents| contents.batches.clone())
    }

    /// Drops the contents and returns the reservation to the pool of the query.
    ///
    /// Returns whether there was a build side to release.
    fn release(&self) -> bool {
        lock(&self.contents).take().is_some()
    }
}

/// The error of a stage whose build side the query abandoned.
fn released_error() -> DataFusionError {
    DataFusionError::Execution(
        "the cached build side of the broadcast materialization was released".to_string(),
    )
}

/// The error of a build side that the query abandoned before it was collected.
fn cancelled_error() -> DataFusionError {
    DataFusionError::Execution(
        "the broadcast materialization was cancelled by the query that abandoned it".to_string(),
    )
}

/// The contents of `lock`, whether or not another thread panicked while holding it.
fn lock<T>(lock: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    lock.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// The failure of a broadcast materialization, as opposed to a failure of the rest of the query.
///
/// The resource failure of a time series query is reported as
/// [`DataFusionError::ResourcesExhausted`], which the query level fallback cannot tell apart from
/// any other resource failure, an unencodable or oversized payload is a plain
/// [`DataFusionError::External`], and so is the failure of a region that cannot run the remote
/// join. The materialization therefore reports its own failures, so that the consumer of the
/// output stream can recognize the stage in the error chain
/// ([`BroadcastMaterializeError::is_in_chain`]) and retry the query with the plan it would have
/// run without the broadcast.
#[derive(Debug)]
pub enum BroadcastMaterializeError {
    /// The memory pool of the query refused to hold another batch of the build side.
    ExceededMemoryPool {
        /// The bytes the stage asked the pool for.
        requested: usize,
        /// The rejection of the pool itself, so its message stays in the chain.
        source: DataFusionError,
    },
    /// The remote join with the bound build side could not be encoded.
    Encode {
        /// The failure of the encoder.
        message: String,
    },
    /// The encoded remote join is larger than one region request can carry.
    PayloadTooLarge {
        /// The size of the encoded remote join.
        payload: usize,
        /// The size one region request can carry.
        limit: usize,
    },
    /// A region that runs the remote join of the stage failed before it produced a batch.
    RemoteRegion {
        /// The failure the region reported, kept in the chain.
        source: common_error::ext::BoxedError,
    },
}

impl BroadcastMaterializeError {
    /// Whether `err` is, or wraps, a failure of a broadcast materialization.
    ///
    /// A failed stage reaches the consumer of the output stream through the error chain of the
    /// stream item (`common_recordbatch::Error` over `DataFusionError` over this error), so the
    /// source chain is walked instead of matching a single wrapper.
    pub fn is_in_chain(err: &(dyn std::error::Error + 'static)) -> bool {
        let mut current = Some(err);
        while let Some(err) = current {
            if err.downcast_ref::<Self>().is_some() {
                return true;
            }
            current = err.source();
        }
        false
    }
}

impl fmt::Display for BroadcastMaterializeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ExceededMemoryPool { requested, source } => write!(
                f,
                "broadcast materialize exceeded the memory pool: cannot reserve {requested} bytes \
                 of the build side: {source}"
            ),
            Self::Encode { message } => write!(
                f,
                "broadcast materialize could not encode the remote join: {message}"
            ),
            Self::PayloadTooLarge { payload, limit } => write!(
                f,
                "the encoded broadcast build side is {payload} bytes, above the {limit} bytes one \
                 region request can carry"
            ),
            Self::RemoteRegion { source } => write!(
                f,
                "the broadcast build side failed in a region before it produced a batch: {source}"
            ),
        }
    }
}

impl std::error::Error for BroadcastMaterializeError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::ExceededMemoryPool { source, .. } => Some(source),
            Self::RemoteRegion { source } => Some(source),
            Self::Encode { .. } | Self::PayloadTooLarge { .. } => None,
        }
    }
}

#[cfg(test)]
thread_local! {
    // Counts the plan checks on this thread, so a test can assert that a query does not look for a
    // stage to fall back from at all.
    static PLAN_CHECKS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Materializes the build side of a broadcast join and shares the batches with the
/// merge stage that publishes them.
#[derive(Clone)]
pub struct MaterializeExec {
    inner: Arc<Inner>,
}

struct Inner {
    build: Arc<dyn ExecutionPlan>,
    id_field: Option<Field>,
    schema: SchemaRef,
    evaluation: Arc<OnceCell<SharedEvaluation>>,
    /// Cancels a build side that is still being read, so the query that abandons the stage gives
    /// the memory it reserved back to the pool.
    cancelled: watch::Sender<bool>,
    /// Set once the query abandoned the stage, whatever its build side was doing at the time.
    released: AtomicBool,
    properties: Arc<PlanProperties>,
}

impl Debug for MaterializeExec {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.debug_struct("MaterializeExec")
            .field("build", &self.inner.build)
            .finish()
    }
}

fn properties_of(schema: &SchemaRef) -> Arc<PlanProperties> {
    Arc::new(PlanProperties::new(
        EquivalenceProperties::new(schema.clone()),
        Partitioning::UnknownPartitioning(1),
        EmissionType::Final,
        Boundedness::Bounded,
    ))
}

impl MaterializeExec {
    pub fn new(build: Arc<dyn ExecutionPlan>) -> Self {
        Self::new_with_id_field(build, None)
    }

    pub(crate) fn new_with_occurrence_id(build: Arc<dyn ExecutionPlan>, id_field: Field) -> Self {
        Self::new_with_id_field(build, Some(id_field))
    }

    fn new_with_id_field(build: Arc<dyn ExecutionPlan>, id_field: Option<Field>) -> Self {
        let build_schema = build.schema();
        let schema = match &id_field {
            Some(id_field) => {
                let mut fields = build_schema.fields().iter().cloned().collect::<Vec<_>>();
                fields.push(Arc::new(id_field.clone()));
                Arc::new(Schema::new_with_metadata(
                    fields,
                    build_schema.metadata().clone(),
                ))
            }
            None => build_schema,
        };
        // The receiver of the channel is created per build side, in `materialize`.
        let (cancelled, _) = watch::channel(false);
        Self {
            inner: Arc::new(Inner {
                properties: properties_of(&schema),
                schema,
                id_field,
                build,
                evaluation: Arc::new(OnceCell::new()),
                cancelled,
                released: AtomicBool::new(false),
            }),
        }
    }

    /// Whether `plan` holds this stage anywhere below it.
    ///
    /// Only a plan with the stage can fail on the materialization, so this is the one physical
    /// condition of the query level fallback.
    pub(crate) fn is_in_plan(plan: &Arc<dyn ExecutionPlan>) -> bool {
        #[cfg(test)]
        PLAN_CHECKS.with(|checks| checks.set(checks.get() + 1));

        if plan.downcast_ref::<MaterializeExec>().is_some() {
            return true;
        }
        plan.children().iter().any(|child| Self::is_in_plan(child))
    }

    /// The number of plan checks of the current thread.
    #[cfg(test)]
    pub(crate) fn plan_checks() -> usize {
        PLAN_CHECKS.with(|checks| checks.get())
    }

    /// Stops every stage of `plan` and returns the memory of their build sides to the pool of the
    /// query, so the plan that replaces them can ask for it.
    ///
    /// The plan is left in place: it is still referenced by the output metadata of the query, and
    /// a release through this call reaches it as well because every clone of a stage shares one
    /// evaluation cell.
    pub(crate) async fn release_cached_build(plan: &Arc<dyn ExecutionPlan>) {
        // Iterative, like the depth validation of the plan: a plan may be deeper than the stack.
        let mut pending = vec![plan.clone()];
        while let Some(plan) = pending.pop() {
            if let Some(stage) = plan.downcast_ref::<MaterializeExec>() {
                stage.release().await;
                continue;
            }
            pending.extend(plan.children().into_iter().cloned());
        }
    }

    /// Stops the build side of the stage and returns its memory to the pool of the query.
    ///
    /// A build side that is still being read holds the reservation of the batches it already
    /// collected, and the shared future it runs in stays alive in the evaluation cell of the
    /// stage. Cancelling it and awaiting its end drops those batches here, instead of leaving them
    /// with a future that nobody polls again, for the whole life of the plan the query abandoned.
    async fn release(&self) {
        self.inner.released.store(true, Ordering::SeqCst);
        // `send_replace` also stores when the build side subscribed already or not at all.
        self.inner.cancelled.send_replace(true);

        let Some(evaluation) = self.inner.evaluation.get() else {
            return;
        };
        if let Ok(build) = evaluation.clone().await {
            build.release();
        }
    }

    /// Evaluates the build side once and returns the shared batches.
    ///
    /// Every caller - the first output partition and the merge stage - goes through this
    /// method, so the build plan is read exactly once and a failure reaches all of them as a
    /// [`DataFusionError::Shared`], which keeps the original error in its chain.
    pub async fn materialize(&self, context: Arc<TaskContext>) -> Result<Vec<RecordBatch>> {
        let build = self.inner.build.clone();
        let id_field = self.inner.id_field.clone();
        let schema = self.inner.schema.clone();
        let cancelled = self.inner.cancelled.subscribe();
        let evaluation = self
            .inner
            .evaluation
            .get_or_init(|| {
                std::future::ready(
                    Self::evaluate(build, id_field, schema, context, cancelled)
                        .boxed()
                        .shared(),
                )
            })
            .await
            .clone();

        let outcome = evaluation.await;
        // A stage the query abandoned reports it, whether its build side failed, was cancelled or
        // had already finished.
        if self.inner.released.load(Ordering::SeqCst) {
            return Err(released_error());
        }
        let build = outcome.map_err(|error| DataFusionError::from(&error))?;
        build.batches().ok_or_else(released_error)
    }

    /// Rebuilds the stage over `build` with an empty evaluation cell: the cached outcome
    /// belongs to the previous build side.
    fn with_build(&self, build: Arc<dyn ExecutionPlan>) -> Self {
        Self::new_with_id_field(build, self.inner.id_field.clone())
    }

    /// Fully consumes the build side, whatever its size, as long as the memory pool of the query
    /// holds the batches it collects.
    ///
    /// The read stops when the query abandons the stage: the batches collected so far and their
    /// reservation are dropped with this future.
    async fn evaluate(
        build: Arc<dyn ExecutionPlan>,
        id_field: Option<Field>,
        schema: SchemaRef,
        context: Arc<TaskContext>,
        mut cancelled: watch::Receiver<bool>,
    ) -> Evaluation {
        // The receiver marks the current value as seen when it is created, so the state is read
        // once here: a stage that was already abandoned does not start reading at all.
        if *cancelled.borrow() {
            return Err(Arc::new(cancelled_error()));
        }

        // The build side is distributed by region: the physical optimizer coalesces its
        // partitions from the `SinglePartition` requirement below, so every region of the build
        // side is broadcast rather than only the first one.
        let mut stream = build.execute(0, context.clone()).map_err(Arc::new)?;

        // Charging the batches to the pool of the query keeps the read inside the query's memory
        // budget: a pool that refuses the growth fails the stage with the marker error, which the
        // query level fallback recognizes and answers by replanning without the broadcast. The
        // reservation is returned with the batches it holds, not with this read, so the pool
        // accounts for the build side for as long as the stage caches it.
        let reservation = MemoryConsumer::new("MaterializeExec").register(context.memory_pool());

        // One counter for the whole read: the columns of a batch decoded from one IPC or Flight
        // buffer are slices of that buffer, so summing the capacity of every column would charge
        // the same bytes once per column.
        let mut counter = RecordBatchMemoryCounter::new();

        let mut batches = Vec::new();
        let mut next_id = 0u64;
        loop {
            let next = tokio::select! {
                biased;
                _ = cancelled.changed() => return Err(Arc::new(cancelled_error())),
                next = stream.next() => next,
            };
            let Some(batch) = next else {
                break;
            };
            let batch = batch.map_err(Arc::new)?;
            let batch = if id_field.is_some() {
                let rows = batch.num_rows();
                let end = next_id.checked_add(rows as u64).ok_or_else(|| {
                    Arc::new(DataFusionError::Execution(
                        "the occurrence ids of the build side overflowed u64".to_string(),
                    ))
                })?;
                let ids = UInt64Array::from_iter_values(next_id..end);
                next_id = end;
                let mut columns = batch.columns().to_vec();
                columns.push(Arc::new(ids) as ArrayRef);
                RecordBatch::try_new_with_options(
                    schema.clone(),
                    columns,
                    &RecordBatchOptions::new().with_row_count(Some(rows)),
                )
                .map_err(|error| Arc::new(DataFusionError::from(error)))?
            } else {
                batch
            };
            let requested = counter.count_batch(&batch);
            reservation.try_grow(requested).map_err(|source| {
                Arc::new(DataFusionError::External(Box::new(
                    BroadcastMaterializeError::ExceededMemoryPool { requested, source },
                )))
            })?;
            batches.push(batch);
        }
        Ok(Arc::new(MaterializedBuild::new(batches, reservation)))
    }
}

impl DisplayAs for MaterializeExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut Formatter) -> fmt::Result {
        write!(f, "MaterializeExec")
    }
}

impl ExecutionPlan for MaterializeExec {
    fn name(&self) -> &str {
        "MaterializeExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.inner.properties
    }

    fn schema(&self) -> SchemaRef {
        self.inner.schema.clone()
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(
            &Arc<dyn datafusion_physical_expr::PhysicalExpr>,
        ) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        // The stage has no expressions of its own: it only ships the build side's batches.
        Ok(TreeNodeRecursion::Continue)
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.inner.build]
    }

    /// The build side is read as one stream, so the optimizer coalesces its partitions.
    fn input_distribution_requirements(&self) -> InputDistributionRequirements {
        InputDistributionRequirements::new(vec![Distribution::SinglePartition])
    }

    /// The stage reads the build side once, on partition 0: more input partitions would only be
    /// coalesced back, so no round-robin repartition is inserted above it.
    fn benefits_from_input_partitioning(&self) -> Vec<bool> {
        vec![false]
    }

    fn replace_children(
        self: Arc<Self>,
        mut children: Vec<Arc<dyn ExecutionPlan>>,
        _options: ReplaceChildrenOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if children.len() != 1 {
            return Err(DataFusionError::Internal(format!(
                "MaterializeExec expects exactly one child, got {}",
                children.len()
            )));
        }
        Ok(Arc::new(self.with_build(children.swap_remove(0))))
    }

    #[allow(deprecated)]
    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        self.replace_children(
            children,
            ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
        )
    }

    /// Drops the materialized batches: the build side is read again on the next poll.
    fn reset_state(self: Arc<Self>) -> Result<Arc<dyn ExecutionPlan>> {
        let build = self.inner.build.clone();
        Ok(Arc::new(self.with_build(build)))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let schema = self.schema();
        if partition != 0 {
            return Ok(Box::pin(EmptyRecordBatchStream::new(schema)));
        }

        let this = self.clone();
        let stream = async_stream::try_stream! {
            let batches = this.materialize(context).await?;
            for batch in batches {
                yield batch;
            }
        };

        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, stream)))
    }
}

/// Streams the matched rows of a preserved-build `LEFT` join and appends the null-extended build
/// rows that no probe region matched once every region finished.
///
/// The input batches carry the build columns, the internal occurrence-id column and the probe
/// columns of the remote `INNER` join. One stream consumes every input partition, records the
/// matched build ids, and rebuilds each batch with the schema of the `LEFT` join the stage
/// replaces, without the id column. Only a successful end of the input appends the unmatched
/// build rows, so an error or a dropped stream never reaches them.
#[derive(Clone)]
pub(crate) struct PreservedBuildJoinExec {
    input: Arc<dyn ExecutionPlan>,
    schema: SchemaRef,
    id_index: usize,
    materialize: Arc<MaterializeExec>,
    properties: Arc<PlanProperties>,
}

impl Debug for PreservedBuildJoinExec {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.debug_struct("PreservedBuildJoinExec")
            .field("id_index", &self.id_index)
            .finish()
    }
}

impl PreservedBuildJoinExec {
    pub(crate) fn new(
        input: Arc<dyn ExecutionPlan>,
        schema: SchemaRef,
        id_index: usize,
        materialize: Arc<MaterializeExec>,
    ) -> Self {
        let properties = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(schema.clone()),
            Partitioning::UnknownPartitioning(1),
            EmissionType::Both,
            Boundedness::Bounded,
        ));
        Self {
            input,
            schema,
            id_index,
            materialize,
            properties,
        }
    }
}

/// The materialized build stage in `plan`, which the preserved-build join shares with its merge
/// scan so both observe the same evaluation.
fn find_materialize_exec(plan: &Arc<dyn ExecutionPlan>) -> Option<Arc<MaterializeExec>> {
    let mut pending = vec![plan.clone()];
    while let Some(node) = pending.pop() {
        if let Some(stage) = node.downcast_ref::<MaterializeExec>() {
            return Some(Arc::new(stage.clone()));
        }
        pending.extend(node.children().into_iter().cloned());
    }
    None
}

/// The occurrence-id column of a batch of the remote join output at `id_index`.
fn preserved_build_ids<'a>(
    batch: &'a RecordBatch,
    id_index: usize,
    expected_columns: usize,
) -> Result<&'a UInt64Array> {
    if batch.num_columns() != expected_columns || id_index >= expected_columns {
        return Err(DataFusionError::Internal(format!(
            "PreservedBuildJoinExec expects {expected_columns} columns with the occurrence id at \
             {id_index}, got {} columns",
            batch.num_columns()
        )));
    }
    batch
        .column(id_index)
        .as_any()
        .downcast_ref::<UInt64Array>()
        .ok_or_else(|| {
            DataFusionError::Internal(format!(
                "PreservedBuildJoinExec expects a UInt64 occurrence id at column {id_index}, got \
                 {:?}",
                batch.column(id_index).data_type()
            ))
        })
}

/// The index of the build row `ids[row]` names, rejected when the id cannot address one of the
/// `total_ids` materialized build rows.
fn occurrence_id_index(ids: &UInt64Array, row: usize, total_ids: usize) -> Result<usize> {
    if ids.is_null(row) {
        return Err(DataFusionError::Internal(
            "PreservedBuildJoinExec observed a null occurrence id".to_string(),
        ));
    }
    let id = usize::try_from(ids.value(row)).map_err(|_| {
        DataFusionError::Internal(
            "PreservedBuildJoinExec observed an occurrence id above usize".to_string(),
        )
    })?;
    if id >= total_ids {
        return Err(DataFusionError::Internal(format!(
            "PreservedBuildJoinExec observed occurrence id {id} above the {total_ids} \
             materialized build rows"
        )));
    }
    Ok(id)
}

impl DisplayAs for PreservedBuildJoinExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut Formatter) -> fmt::Result {
        write!(f, "PreservedBuildJoinExec")
    }
}

impl ExecutionPlan for PreservedBuildJoinExec {
    fn name(&self) -> &str {
        "PreservedBuildJoinExec"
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

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(
            &Arc<dyn datafusion_physical_expr::PhysicalExpr>,
        ) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn input_distribution_requirements(&self) -> InputDistributionRequirements {
        InputDistributionRequirements::new(vec![Distribution::SinglePartition])
    }

    fn benefits_from_input_partitioning(&self) -> Vec<bool> {
        vec![false]
    }

    fn replace_children(
        self: Arc<Self>,
        mut children: Vec<Arc<dyn ExecutionPlan>>,
        _options: ReplaceChildrenOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if children.len() != 1 {
            return Err(DataFusionError::Internal(format!(
                "PreservedBuildJoinExec expects exactly one child, got {}",
                children.len()
            )));
        }
        let input = children.swap_remove(0);
        let materialize = find_materialize_exec(&input).ok_or_else(|| {
            DataFusionError::Internal(
                "PreservedBuildJoinExec expects its input to hold the materialized build stage"
                    .to_string(),
            )
        })?;
        Ok(Arc::new(Self::new(
            input,
            self.schema.clone(),
            self.id_index,
            materialize,
        )))
    }

    #[allow(deprecated)]
    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        self.replace_children(
            children,
            ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
        )
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let schema = self.schema.clone();
        if partition != 0 {
            return Ok(Box::pin(EmptyRecordBatchStream::new(schema)));
        }

        let this = self.clone();
        let stream = async_stream::try_stream! {
            let source: Arc<dyn ExecutionPlan> =
                if this.input.properties().output_partitioning().partition_count() > 1 {
                    Arc::new(CoalescePartitionsExec::new(Arc::clone(&this.input)))
                } else {
                    Arc::clone(&this.input)
                };
            let build_batches = this.materialize.materialize(context.clone()).await?;
            let total_ids: usize = build_batches.iter().map(RecordBatch::num_rows).sum();
            let bitmap_bytes = total_ids.div_ceil(8);
            let reservation =
                MemoryConsumer::new("PreservedBuildJoinExec").register(context.memory_pool());
            if bitmap_bytes > 0 {
                reservation.try_grow(bitmap_bytes).map_err(|source| {
                    DataFusionError::External(Box::new(
                        BroadcastMaterializeError::ExceededMemoryPool {
                            requested: bitmap_bytes,
                            source,
                        },
                    ))
                })?;
            }
            let mut matched = vec![0u8; bitmap_bytes];

            let expected_columns = this.schema.fields().len() + 1;
            let mut source_stream = source.execute(0, context)?;
            while let Some(batch) = source_stream.next().await {
                let batch = batch?;
                let ids = preserved_build_ids(&batch, this.id_index, expected_columns)?;
                for row in 0..batch.num_rows() {
                    let id = occurrence_id_index(ids, row, total_ids)?;
                    bit_util::set_bit(&mut matched, id);
                }
                let mut columns = Vec::with_capacity(this.schema.fields().len());
                for (index, column) in batch.columns().iter().enumerate() {
                    if index != this.id_index {
                        columns.push(column.clone());
                    }
                }
                if batch.num_rows() == 0 {
                    continue;
                }
                let batch = RecordBatch::try_new_with_options(
                    this.schema.clone(),
                    columns,
                    &RecordBatchOptions::new().with_row_count(Some(batch.num_rows())),
                )?;
                yield batch;
            }

            // MaterializeExec numbers the build rows contiguously from zero, so the bitmap
            // row of each local row is its offset in the build side.
            let mut id_offset = 0usize;
            for batch in &build_batches {
                let rows = batch.num_rows();
                if rows == 0 {
                    continue;
                }
                let _ = preserved_build_ids(batch, this.id_index, this.id_index + 1)?;
                let mut mask = BooleanBuilder::with_capacity(rows);
                let mut missed = 0usize;
                for row in 0..rows {
                    let is_missed = !bit_util::get_bit(&matched, id_offset + row);
                    if is_missed {
                        missed += 1;
                    }
                    mask.append_value(is_missed);
                }
                id_offset += rows;
                if missed == 0 {
                    continue;
                }
                let filtered = filter_record_batch(batch, &mask.finish())?;
                let mut columns: Vec<ArrayRef> = filtered.columns()[..this.id_index].to_vec();
                for field in this.schema.fields().iter().skip(this.id_index) {
                    columns.push(new_null_array(field.data_type(), missed));
                }
                let batch = RecordBatch::try_new_with_options(
                    this.schema.clone(),
                    columns,
                    &RecordBatchOptions::new().with_row_count(Some(missed)),
                )?;
                yield batch;
            }
        };

        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, stream)))
    }
}

/// A build side that counts its executions, so a test can assert the stage reads it once.
#[cfg(test)]
pub(crate) mod test_support {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use arrow::array::RecordBatch;
    use arrow_schema::SchemaRef;
    use datafusion::execution::{SendableRecordBatchStream, TaskContext};
    use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
    use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
    use datafusion::physical_plan::{
        DisplayAs, DisplayFormatType, ExecutionPlan, Partitioning, PlanProperties,
    };
    use datafusion_common::tree_node::TreeNodeRecursion;
    use datafusion_common::{DataFusionError, Result};
    use datafusion_physical_expr::{EquivalenceProperties, PhysicalExpr};

    /// Emits `batches`, then never produces another batch, and reports whether its stream was
    /// dropped: a build side whose next batch never arrives.
    #[derive(Debug)]
    pub(crate) struct PendingBuild {
        batches: Vec<RecordBatch>,
        schema: SchemaRef,
        properties: Arc<PlanProperties>,
        dropped: Arc<AtomicUsize>,
    }

    impl PendingBuild {
        pub(crate) fn new(
            batches: Vec<RecordBatch>,
            schema: SchemaRef,
        ) -> (Arc<Self>, Arc<AtomicUsize>) {
            let dropped = Arc::new(AtomicUsize::new(0));
            let properties = Arc::new(PlanProperties::new(
                EquivalenceProperties::new(schema.clone()),
                Partitioning::UnknownPartitioning(1),
                EmissionType::Final,
                Boundedness::Bounded,
            ));
            (
                Arc::new(Self {
                    batches,
                    schema,
                    properties,
                    dropped: dropped.clone(),
                }),
                dropped,
            )
        }
    }

    impl DisplayAs for PendingBuild {
        fn fmt_as(&self, _t: DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result {
            write!(f, "PendingBuild")
        }
    }

    impl ExecutionPlan for PendingBuild {
        fn name(&self) -> &str {
            "PendingBuild"
        }

        fn properties(&self) -> &Arc<PlanProperties> {
            &self.properties
        }

        fn schema(&self) -> SchemaRef {
            self.schema.clone()
        }

        fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
            vec![]
        }

        fn apply_expressions(
            &self,
            _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
        ) -> Result<TreeNodeRecursion> {
            Ok(TreeNodeRecursion::Continue)
        }

        fn with_new_children(
            self: Arc<Self>,
            _children: Vec<Arc<dyn ExecutionPlan>>,
        ) -> Result<Arc<dyn ExecutionPlan>> {
            Ok(self)
        }

        fn execute(
            &self,
            _partition: usize,
            _context: Arc<TaskContext>,
        ) -> Result<SendableRecordBatchStream> {
            let stream = PendingStream {
                batches: self.batches.clone().into_iter(),
                dropped: self.dropped.clone(),
            };
            Ok(Box::pin(RecordBatchStreamAdapter::new(
                self.schema.clone(),
                stream,
            )))
        }
    }

    /// Yields its batches and then never produces another one, and counts its drop.
    struct PendingStream {
        batches: std::vec::IntoIter<RecordBatch>,
        dropped: Arc<AtomicUsize>,
    }

    impl futures_util::Stream for PendingStream {
        type Item = Result<RecordBatch>;

        fn poll_next(
            mut self: std::pin::Pin<&mut Self>,
            _cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<Option<Self::Item>> {
            match self.batches.next() {
                Some(batch) => std::task::Poll::Ready(Some(Ok(batch))),
                // The next batch never arrives, and the reader is not woken up: it only makes
                // progress when the query cancels it.
                None => std::task::Poll::Pending,
            }
        }
    }

    impl Drop for PendingStream {
        fn drop(&mut self) {
            self.dropped.fetch_add(1, Ordering::SeqCst);
        }
    }

    /// Emits `batches` as its only partition and counts every execution.
    #[derive(Debug)]
    pub(crate) struct CountingBuild {
        batches: Vec<RecordBatch>,
        schema: SchemaRef,
        properties: Arc<PlanProperties>,
        executions: Arc<AtomicUsize>,
    }

    impl CountingBuild {
        pub(crate) fn new(
            batches: Vec<RecordBatch>,
            schema: SchemaRef,
        ) -> (Arc<Self>, Arc<AtomicUsize>) {
            let executions = Arc::new(AtomicUsize::new(0));
            let build = Arc::new(Self {
                properties: Arc::new(PlanProperties::new(
                    EquivalenceProperties::new(schema.clone()),
                    Partitioning::UnknownPartitioning(1),
                    EmissionType::Final,
                    Boundedness::Bounded,
                )),
                schema,
                batches,
                executions: executions.clone(),
            });
            (build, executions)
        }
    }

    impl DisplayAs for CountingBuild {
        fn fmt_as(&self, _t: DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result {
            write!(f, "CountingBuild")
        }
    }

    impl ExecutionPlan for CountingBuild {
        fn name(&self) -> &str {
            "CountingBuild"
        }

        fn properties(&self) -> &Arc<PlanProperties> {
            &self.properties
        }

        fn schema(&self) -> SchemaRef {
            self.schema.clone()
        }

        fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
            vec![]
        }

        fn apply_expressions(
            &self,
            _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
        ) -> Result<TreeNodeRecursion> {
            Ok(TreeNodeRecursion::Continue)
        }

        fn with_new_children(
            self: Arc<Self>,
            _children: Vec<Arc<dyn ExecutionPlan>>,
        ) -> Result<Arc<dyn ExecutionPlan>> {
            Ok(self)
        }

        fn execute(
            &self,
            _partition: usize,
            _context: Arc<TaskContext>,
        ) -> Result<SendableRecordBatchStream> {
            self.executions.fetch_add(1, Ordering::SeqCst);
            let batches: Vec<_> = self.batches.iter().cloned().map(Ok).collect();
            Ok(Box::pin(RecordBatchStreamAdapter::new(
                self.schema.clone(),
                futures::stream::iter(batches),
            )))
        }
    }

    /// Emits the number of the execution as its only row, so a test can tell the rounds of a
    /// re-execution apart.
    #[derive(Debug)]
    pub(crate) struct IncrementingBuild {
        schema: SchemaRef,
        properties: Arc<PlanProperties>,
        executions: Arc<AtomicUsize>,
    }

    impl IncrementingBuild {
        pub(crate) fn new(schema: SchemaRef) -> (Arc<Self>, Arc<AtomicUsize>) {
            let executions = Arc::new(AtomicUsize::new(0));
            let build = Arc::new(Self {
                properties: Arc::new(PlanProperties::new(
                    EquivalenceProperties::new(schema.clone()),
                    Partitioning::UnknownPartitioning(1),
                    EmissionType::Final,
                    Boundedness::Bounded,
                )),
                schema,
                executions: executions.clone(),
            });
            (build, executions)
        }
    }

    impl DisplayAs for IncrementingBuild {
        fn fmt_as(&self, _t: DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result {
            write!(f, "IncrementingBuild")
        }
    }

    impl ExecutionPlan for IncrementingBuild {
        fn name(&self) -> &str {
            "IncrementingBuild"
        }

        fn properties(&self) -> &Arc<PlanProperties> {
            &self.properties
        }

        fn schema(&self) -> SchemaRef {
            self.schema.clone()
        }

        fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
            vec![]
        }

        fn apply_expressions(
            &self,
            _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
        ) -> Result<TreeNodeRecursion> {
            Ok(TreeNodeRecursion::Continue)
        }

        fn with_new_children(
            self: Arc<Self>,
            _children: Vec<Arc<dyn ExecutionPlan>>,
        ) -> Result<Arc<dyn ExecutionPlan>> {
            Ok(self)
        }

        fn execute(
            &self,
            _partition: usize,
            _context: Arc<TaskContext>,
        ) -> Result<SendableRecordBatchStream> {
            let execution = self.executions.fetch_add(1, Ordering::SeqCst) + 1;
            let values = arrow::array::Int64Array::from(vec![execution as i64]);
            let batch = RecordBatch::try_new(self.schema.clone(), vec![Arc::new(values)])?;
            Ok(Box::pin(RecordBatchStreamAdapter::new(
                self.schema.clone(),
                futures::stream::iter(vec![Ok(batch)]),
            )))
        }
    }

    /// Fails instead of producing rows, and counts every execution like [`CountingBuild`].
    #[derive(Debug)]
    pub(crate) struct FailingBuild {
        schema: SchemaRef,
        properties: Arc<PlanProperties>,
        executions: Arc<AtomicUsize>,
        message: String,
    }

    impl FailingBuild {
        pub(crate) fn new(schema: SchemaRef, message: &str) -> (Arc<Self>, Arc<AtomicUsize>) {
            let executions = Arc::new(AtomicUsize::new(0));
            let build = Arc::new(Self {
                properties: Arc::new(PlanProperties::new(
                    EquivalenceProperties::new(schema.clone()),
                    Partitioning::UnknownPartitioning(1),
                    EmissionType::Final,
                    Boundedness::Bounded,
                )),
                schema,
                executions: executions.clone(),
                message: message.to_string(),
            });
            (build, executions)
        }
    }

    impl DisplayAs for FailingBuild {
        fn fmt_as(&self, _t: DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result {
            write!(f, "FailingBuild")
        }
    }

    impl ExecutionPlan for FailingBuild {
        fn name(&self) -> &str {
            "FailingBuild"
        }

        fn properties(&self) -> &Arc<PlanProperties> {
            &self.properties
        }

        fn schema(&self) -> SchemaRef {
            self.schema.clone()
        }

        fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
            vec![]
        }

        fn apply_expressions(
            &self,
            _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
        ) -> Result<TreeNodeRecursion> {
            Ok(TreeNodeRecursion::Continue)
        }

        fn with_new_children(
            self: Arc<Self>,
            _children: Vec<Arc<dyn ExecutionPlan>>,
        ) -> Result<Arc<dyn ExecutionPlan>> {
            Ok(self)
        }

        fn execute(
            &self,
            _partition: usize,
            _context: Arc<TaskContext>,
        ) -> Result<SendableRecordBatchStream> {
            self.executions.fetch_add(1, Ordering::SeqCst);
            let message = self.message.clone();
            Ok(Box::pin(RecordBatchStreamAdapter::new(
                self.schema.clone(),
                futures::stream::once(async move { Err(DataFusionError::Execution(message)) }),
            )))
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::test_support::{CountingBuild, FailingBuild, PendingBuild};
    use super::*;
    use arrow::array::{Int64Array, UInt64Array};
    use arrow::datatypes::{DataType, Field, Schema};
    use datafusion::execution::memory_pool::GreedyMemoryPool;
    use datafusion::execution::runtime_env::RuntimeEnvBuilder;
    use futures_util::TryStreamExt;

    fn int64_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![Field::new("a", DataType::Int64, false)]))
    }

    fn batch(values: Vec<i64>) -> RecordBatch {
        RecordBatch::try_new(int64_schema(), vec![Arc::new(Int64Array::from(values))]).unwrap()
    }

    fn materialize_exec(batches: Vec<RecordBatch>) -> (MaterializeExec, Arc<AtomicUsize>) {
        let (build, executions) = CountingBuild::new(batches, int64_schema());
        (MaterializeExec::new(build), executions)
    }

    fn execution_count(executions: &Arc<AtomicUsize>) -> usize {
        executions.load(Ordering::SeqCst)
    }

    fn context() -> Arc<TaskContext> {
        Arc::new(TaskContext::default())
    }

    /// A task context whose query memory pool holds at most `limit` bytes.
    fn context_with_memory_limit(limit: usize) -> Arc<TaskContext> {
        let runtime = RuntimeEnvBuilder::new()
            .with_memory_pool(Arc::new(GreedyMemoryPool::new(limit)))
            .build()
            .unwrap();
        Arc::new(TaskContext::default().with_runtime(Arc::new(runtime)))
    }

    /// The memory `batches` hold, counting each buffer once.
    fn counted_memory(batches: &[RecordBatch]) -> usize {
        let mut counter = RecordBatchMemoryCounter::new();
        batches.iter().map(|batch| counter.count_batch(batch)).sum()
    }

    #[tokio::test]
    async fn materializes_the_build_side_once() {
        let (exec, executions) = materialize_exec(vec![batch(vec![1, 2]), batch(vec![3])]);

        let batches = exec.materialize(context()).await.unwrap();
        assert_eq!(1, execution_count(&executions));
        assert_eq!(
            vec![batch(vec![1, 2]), batch(vec![3])],
            batches,
            "the build side is consumed batch by batch"
        );

        // The stage exposes a single output partition; the others are empty.
        assert!(matches!(
            exec.properties().partitioning,
            Partitioning::UnknownPartitioning(1)
        ));
        assert_eq!(1, exec.children().len());

        let stream = exec.execute(0, context()).unwrap();
        let batches: Vec<_> = stream.collect().await;
        assert_eq!(2, batches.len());
        assert_eq!(
            1,
            execution_count(&executions),
            "the output stream must reuse the shared evaluation"
        );

        let empty = exec.execute(1, context()).unwrap();
        let batches: Vec<_> = empty.collect().await;
        assert!(batches.is_empty());
    }

    #[tokio::test]
    async fn reset_state_clears_the_materialized_batches() {
        let (exec, executions) = materialize_exec(vec![batch(vec![7])]);
        let exec = Arc::new(exec);
        assert_eq!(
            vec![batch(vec![7])],
            exec.materialize(context()).await.unwrap()
        );
        assert_eq!(1, execution_count(&executions));

        let reset = exec.reset_state().unwrap();
        let reset = reset
            .downcast_ref::<MaterializeExec>()
            .expect("reset_state keeps the stage type");
        assert_eq!(
            vec![batch(vec![7])],
            reset.materialize(context()).await.unwrap()
        );
        assert_eq!(
            2,
            execution_count(&executions),
            "reset_state drops the materialized batches, so the build side is read again"
        );
    }

    /// A failed build side is part of the cached outcome: the second consumer of the stage
    /// observes the same failure instead of reading the build side again.
    #[tokio::test]
    async fn caches_a_failed_evaluation_for_every_consumer() {
        const MARKER: &str = "broadcast build side failed";
        let (build, executions) = FailingBuild::new(int64_schema(), MARKER);
        let exec = MaterializeExec::new(build);

        for _ in 0..3 {
            let error = exec
                .materialize(context())
                .await
                .expect_err("the build side fails");
            assert!(
                matches!(error, DataFusionError::Shared(_)),
                "a cached failure is shared with every consumer, got {error:?}"
            );
            let source = std::error::Error::source(&error)
                .and_then(|source| source.downcast_ref::<DataFusionError>())
                .expect("the shared error keeps the original error in its chain");
            assert!(
                matches!(source, DataFusionError::Execution(message) if message == MARKER),
                "the original error must stay reachable, got {source:?}"
            );
        }
        assert_eq!(
            1,
            execution_count(&executions),
            "a failure must be cached like a value"
        );

        let stream = exec.execute(0, context()).unwrap();
        let batches: Vec<_> = stream.collect().await;
        assert_eq!(1, batches.len());
        assert!(batches[0].is_err());
        assert_eq!(
            1,
            execution_count(&executions),
            "the output stream must reuse the cached failure"
        );
    }

    /// Replacing the build side drops the cached outcome: the batches of the previous child
    /// must not be returned for the new one.
    #[tokio::test]
    async fn replacing_the_build_side_drops_the_cached_batches() {
        let (exec, executions) = materialize_exec(vec![batch(vec![7])]);
        let exec = Arc::new(exec);
        assert_eq!(
            vec![batch(vec![7])],
            exec.materialize(context()).await.unwrap()
        );
        assert_eq!(1, execution_count(&executions));

        let (replacement, replacement_executions) =
            CountingBuild::new(vec![batch(vec![9])], int64_schema());
        let rebuilt = exec
            .replace_children(
                vec![replacement],
                ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
            )
            .unwrap();
        let rebuilt = rebuilt
            .downcast_ref::<MaterializeExec>()
            .expect("replacing the child keeps the stage type");

        assert_eq!(
            vec![batch(vec![9])],
            rebuilt.materialize(context()).await.unwrap(),
            "the new build side is read instead of the cached batches of the old one"
        );
        assert_eq!(1, execution_count(&replacement_executions));
    }

    /// A build side that the memory pool of the query does not hold fails the stage with the
    /// marker error, not with a plain resource error: the query level fallback recognizes the
    /// stage by it.
    #[tokio::test]
    async fn fails_with_the_marker_error_when_the_pool_refuses_the_build_side() {
        let build = batch(vec![1i64; 10_001]);
        let requested = RecordBatchMemoryCounter::new().count_batch(&build);
        let (exec, _) = materialize_exec(vec![build]);

        let err = exec
            .materialize(context_with_memory_limit(requested / 2))
            .await
            .expect_err("the pool holds less than one batch");
        assert!(
            BroadcastMaterializeError::is_in_chain(&err),
            "the failure must carry the marker error, got: {err:?}"
        );
        assert!(
            err.to_string()
                .contains("broadcast materialize exceeded the memory pool"),
            "unexpected message: {err}"
        );
    }

    /// A pool that holds the build side changes nothing: the batches are collected completely, and
    /// the stage keeps the reservation until it drops the cached build side.
    #[tokio::test]
    async fn keeps_the_build_side_reserved_until_the_stage_is_dropped() {
        let build = vec![batch(vec![1i64; 128]), batch(vec![2i64; 128])];
        let held = counted_memory(&build);
        let runtime = RuntimeEnvBuilder::new()
            .with_memory_pool(Arc::new(GreedyMemoryPool::new(held)))
            .build()
            .unwrap();
        let pool = runtime.memory_pool.clone();
        let context = Arc::new(TaskContext::default().with_runtime(Arc::new(runtime)));
        let (exec, _) = materialize_exec(build.clone());

        assert_eq!(0, pool.reserved());
        let batches = exec.materialize(context).await.unwrap();
        assert_eq!(build, batches);
        assert_eq!(
            held,
            pool.reserved(),
            "the build side stays charged to the pool while the stage caches it"
        );

        // The caller holds its own copy of the batches, but the reservation belongs to the stage.
        drop(exec);
        assert_eq!(
            0,
            pool.reserved(),
            "dropping the stage returns the reservation to the pool"
        );
        assert_eq!(build, batches);
    }

    /// Releasing a stage hands the memory of its build side back to the pool, and later consumers
    /// read the released state instead of the batches of a query that is no longer running.
    #[tokio::test]
    async fn releasing_the_cached_build_side_frees_the_pool() {
        let build = vec![batch(vec![1i64; 128])];
        let held = counted_memory(&build);
        let runtime = RuntimeEnvBuilder::new()
            .with_memory_pool(Arc::new(GreedyMemoryPool::new(held)))
            .build()
            .unwrap();
        let pool = runtime.memory_pool.clone();
        let context = Arc::new(TaskContext::default().with_runtime(Arc::new(runtime)));
        let (exec, executions) = materialize_exec(build.clone());
        let plan: Arc<dyn ExecutionPlan> = Arc::new(exec.clone());

        assert_eq!(build, exec.materialize(context.clone()).await.unwrap());
        assert_eq!(held, pool.reserved());

        MaterializeExec::release_cached_build(&plan).await;
        assert_eq!(
            0,
            pool.reserved(),
            "the reservation of the released build side is returned to the pool"
        );
        MaterializeExec::release_cached_build(&plan).await;
        assert_eq!(0, pool.reserved(), "a build side is released once");

        let err = exec
            .materialize(context)
            .await
            .expect_err("the build side of the stage was released");
        assert!(
            err.to_string().contains("was released"),
            "unexpected error: {err}"
        );
        assert_eq!(
            1,
            execution_count(&executions),
            "a released stage reads its build side again instead of reporting the release"
        );
    }

    /// A build side that is still being read is cancelled when the query abandons the stage: the
    /// batches it already reserved go back to the pool, its stream is dropped, and the stage
    /// reports the release to the reader that was still waiting for it.
    #[tokio::test]
    async fn releasing_a_stage_that_is_still_reading_cancels_the_build_side() {
        let build = vec![batch(vec![1i64; 128])];
        let held = counted_memory(&build);
        let runtime = RuntimeEnvBuilder::new()
            .with_memory_pool(Arc::new(GreedyMemoryPool::new(held)))
            .build()
            .unwrap();
        let pool = runtime.memory_pool.clone();
        let context = Arc::new(TaskContext::default().with_runtime(Arc::new(runtime)));

        let (pending, dropped) = PendingBuild::new(build, int64_schema());
        let exec = MaterializeExec::new(pending);
        let plan: Arc<dyn ExecutionPlan> = Arc::new(exec.clone());

        // The build side reads its batch and then waits for one that never arrives.
        let reader = exec.clone();
        let reading = tokio::spawn({
            let context = context.clone();
            async move { reader.materialize(context).await }
        });
        for _ in 0..100 {
            if pool.reserved() == held {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert_eq!(
            held,
            pool.reserved(),
            "the batch of the in-flight build side holds its reservation"
        );
        assert_eq!(0, dropped.load(Ordering::SeqCst));

        MaterializeExec::release_cached_build(&plan).await;
        assert_eq!(
            0,
            pool.reserved(),
            "the cancelled build side returns the reservation of its batches"
        );
        assert_eq!(
            1,
            dropped.load(Ordering::SeqCst),
            "the build side of the abandoned stage is cancelled"
        );

        let released = reading
            .await
            .unwrap()
            .expect_err("the stage was released while the build side was still being read");
        assert!(
            released.to_string().contains("was released"),
            "unexpected error: {released}"
        );
        let again = exec
            .materialize(context)
            .await
            .expect_err("the stage was released");
        assert!(
            again.to_string().contains("was released"),
            "unexpected error: {again}"
        );
    }

    /// The columns of a batch decoded from one buffer are slices of that buffer: the stage charges
    /// the shared bytes once, so a pool that holds them is not refused a build side that fits.
    #[tokio::test]
    async fn charges_a_buffer_shared_by_the_columns_of_a_batch_once() {
        let values = Int64Array::from(vec![1i64, 2, 3, 4]);
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int64, false),
            Field::new("b", DataType::Int64, false),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![Arc::new(values.slice(0, 2)), Arc::new(values.slice(2, 2))],
        )
        .unwrap();

        let over_counted = batch.get_array_memory_size();
        let counted = counted_memory(std::slice::from_ref(&batch));
        assert!(
            counted < over_counted,
            "both columns share one buffer, so counting them separately over-charges it: \
             {counted} vs {over_counted}"
        );

        let (exec, _) = materialize_exec(vec![batch.clone()]);
        let batches = exec
            .materialize(context_with_memory_limit(counted))
            .await
            .expect("the pool holds the shared buffer of the batch");
        assert_eq!(vec![batch], batches);
    }

    /// The marker error is found through the wrapping of a failed evaluation, which is how a
    /// failure of the build side reaches the consumer of the output stream.
    #[test]
    fn marker_error_is_found_through_the_error_chain() {
        let marker = BroadcastMaterializeError::ExceededMemoryPool {
            requested: 8,
            source: DataFusionError::ResourcesExhausted("the pool is full".to_string()),
        };
        assert_eq!(
            Some("Resources exhausted: the pool is full"),
            std::error::Error::source(&marker)
                .map(ToString::to_string)
                .as_deref(),
            "the rejection of the pool stays reachable through the marker"
        );

        let err = DataFusionError::Context(
            "executing the stage".to_string(),
            Box::new(DataFusionError::External(Box::new(marker))),
        );
        assert!(BroadcastMaterializeError::is_in_chain(&err));
        assert!(BroadcastMaterializeError::is_in_chain(
            &DataFusionError::External(Box::new(BroadcastMaterializeError::Encode {
                message: "the producer rejected the plan".to_string(),
            }))
        ));
        assert!(!BroadcastMaterializeError::is_in_chain(
            &DataFusionError::ResourcesExhausted("the pool is full".to_string())
        ));
    }

    fn preserved_build_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("b_id", DataType::Int64, false),
            Field::new("b_key", DataType::Int64, true),
        ]))
    }

    fn occurrence_id_field() -> Field {
        Field::new("__occurrence_id", DataType::UInt64, false)
    }

    fn preserved_build_with_ids_schema() -> SchemaRef {
        let build = preserved_build_schema();
        let mut fields = build.fields().iter().cloned().collect::<Vec<_>>();
        fields.push(Arc::new(occurrence_id_field()));
        Arc::new(Schema::new_with_metadata(fields, build.metadata().clone()))
    }

    fn preserved_remote_schema() -> SchemaRef {
        let with_ids = preserved_build_with_ids_schema();
        let mut fields = with_ids.fields().iter().cloned().collect::<Vec<_>>();
        fields.push(Arc::new(Field::new("p_id", DataType::Int64, false)));
        Arc::new(Schema::new(fields))
    }

    fn preserved_output_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("b_id", DataType::Int64, false),
            Field::new("b_key", DataType::Int64, true),
            Field::new("p_id", DataType::Int64, true),
        ]))
    }

    fn build_batch_of(rows: &[(i64, i64)]) -> RecordBatch {
        let ids = rows.iter().map(|(id, _)| *id).collect::<Vec<_>>();
        let keys = rows.iter().map(|(_, key)| *key).collect::<Vec<_>>();
        RecordBatch::try_new(
            preserved_build_schema(),
            vec![
                Arc::new(Int64Array::from(ids)) as _,
                Arc::new(Int64Array::from(keys)) as _,
            ],
        )
        .unwrap()
    }

    fn match_batch_of(rows: &[(i64, i64, u64, i64)]) -> RecordBatch {
        let ids = rows.iter().map(|(id, ..)| *id).collect::<Vec<_>>();
        let keys = rows.iter().map(|(_, key, ..)| *key).collect::<Vec<_>>();
        let occurrences = rows
            .iter()
            .map(|(_, _, occurrence, _)| *occurrence)
            .collect::<Vec<_>>();
        let probe_ids = rows.iter().map(|(_, _, _, p_id)| *p_id).collect::<Vec<_>>();
        RecordBatch::try_new(
            preserved_remote_schema(),
            vec![
                Arc::new(Int64Array::from(ids)) as _,
                Arc::new(Int64Array::from(keys)) as _,
                Arc::new(UInt64Array::from(occurrences)) as _,
                Arc::new(Int64Array::from(probe_ids)) as _,
            ],
        )
        .unwrap()
    }

    fn preserved_materialize(
        build_batches: Vec<RecordBatch>,
    ) -> (Arc<MaterializeExec>, Arc<AtomicUsize>) {
        let (build, executions) = CountingBuild::new(build_batches, preserved_build_schema());
        (
            Arc::new(MaterializeExec::new_with_occurrence_id(
                build,
                occurrence_id_field(),
            )),
            executions,
        )
    }

    fn preserved_build_join(
        build_batches: Vec<RecordBatch>,
        child: Arc<dyn ExecutionPlan>,
    ) -> (PreservedBuildJoinExec, Arc<AtomicUsize>) {
        let (materialize, executions) = preserved_materialize(build_batches);
        (
            PreservedBuildJoinExec::new(child, preserved_output_schema(), 2, materialize),
            executions,
        )
    }

    fn int64_values(batch: &RecordBatch, column: usize) -> Vec<i64> {
        batch
            .column(column)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .values()
            .to_vec()
    }

    #[tokio::test]
    async fn occurrence_ids_number_build_rows_across_batches() {
        let (exec, executions) = preserved_materialize(vec![
            build_batch_of(&[(1, 10)]),
            build_batch_of(&[(2, 20), (3, 30)]),
        ]);
        let schema = preserved_build_with_ids_schema();
        assert_eq!(schema, exec.schema());

        let batches = exec.materialize(context()).await.unwrap();
        assert_eq!(1, execution_count(&executions));
        for batch in &batches {
            assert_eq!(schema, batch.schema());
        }
        let occurrences = batches
            .iter()
            .flat_map(|batch| {
                batch
                    .column(2)
                    .as_any()
                    .downcast_ref::<UInt64Array>()
                    .unwrap()
                    .values()
                    .to_vec()
            })
            .collect::<Vec<_>>();
        assert_eq!(vec![0, 1, 2], occurrences);

        let reset = Arc::clone(&exec).reset_state().unwrap();
        assert_eq!(schema, reset.schema(), "reset_state keeps the id column");
        let (replacement, _) = CountingBuild::new(Vec::new(), preserved_build_schema());
        let rebuilt = Arc::clone(&exec)
            .replace_children(
                vec![replacement],
                ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
            )
            .unwrap();
        assert_eq!(
            schema,
            rebuilt.schema(),
            "replace_children keeps the id column"
        );
    }

    /// Matched rows stream with the internal id stripped and the nullable LEFT schema, while each
    /// unmatched build row is appended once after the global end of the probe stream, including
    /// duplicate projected values and rows from different build batches.
    #[tokio::test]
    async fn preserved_build_join_appends_unmatched_build_rows_after_eof() {
        let remote = vec![
            match_batch_of(&[(10, 100, 0, 1001), (10, 100, 0, 1002)]),
            match_batch_of(&[(30, 300, 3, 1003)]),
        ];
        let (child, _) = CountingBuild::new(remote, preserved_remote_schema());
        let (exec, executions) = preserved_build_join(
            vec![
                build_batch_of(&[(10, 100), (20, 200)]),
                build_batch_of(&[(20, 200), (30, 300)]),
            ],
            child,
        );

        let batches = exec
            .execute(0, context())
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(1, execution_count(&executions));
        for batch in &batches {
            assert_eq!(
                preserved_output_schema(),
                batch.schema(),
                "output drops the internal id and keeps the nullable LEFT schema"
            );
        }
        assert_eq!(2, batches[0].num_rows());
        assert_eq!(vec![1001, 1002], int64_values(&batches[0], 2));
        assert_eq!(1, batches[1].num_rows());
        assert_eq!(vec![1003], int64_values(&batches[1], 2));

        assert_eq!(2, batches.len() - 2, "both missed rows are appended");
        let mut missed_ids = Vec::new();
        let mut missed_keys = Vec::new();
        for batch in &batches[2..] {
            assert_eq!(1, batch.num_rows());
            missed_ids.extend(int64_values(batch, 0));
            missed_keys.extend(int64_values(batch, 1));
            let probe = batch
                .column(2)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            assert_eq!(1, probe.null_count());
        }
        assert_eq!(
            vec![20, 20],
            missed_ids,
            "duplicate missed build rows are kept once each, not deduplicated"
        );
        assert_eq!(vec![200, 200], missed_keys);
    }

    /// The matched bitmap packs eight ids per byte: ids on both sides of the byte boundary are
    /// recognized, and every unmatched build row is still appended once.
    #[tokio::test]
    async fn preserved_build_join_matches_rows_across_the_bitmap_byte_boundary() {
        let build = vec![
            build_batch_of(&(1i64..=8).map(|id| (id, id * 10)).collect::<Vec<_>>()),
            build_batch_of(&(9i64..=10).map(|id| (id, id * 10)).collect::<Vec<_>>()),
        ];
        let matched = |id: i64, occurrence: u64, p_id: i64| (id, id * 10, occurrence, p_id);
        let remote = vec![match_batch_of(&[
            matched(1, 0, 1001),
            matched(8, 7, 1002),
            matched(9, 8, 1003),
            matched(10, 9, 1004),
        ])];
        let (child, _) = CountingBuild::new(remote, preserved_remote_schema());
        let (exec, executions) = preserved_build_join(build, child);

        let batches = exec
            .execute(0, context())
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(1, execution_count(&executions));
        assert_eq!(2, batches.len());
        assert_eq!(4, batches[0].num_rows());
        assert_eq!(vec![1001, 1002, 1003, 1004], int64_values(&batches[0], 2));

        assert_eq!(preserved_output_schema(), batches[1].schema());
        assert_eq!(6, batches[1].num_rows());
        assert_eq!(
            vec![2, 3, 4, 5, 6, 7],
            int64_values(&batches[1], 0),
            "only the unmatched build rows of the first byte are appended"
        );
        let probe = batches[1]
            .column(2)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(6, probe.null_count());
    }

    /// The matched bitmap is charged to the query memory pool before it is allocated: a pool that
    /// holds the build side but not the bitmap fails the join with the marker error.
    #[tokio::test]
    async fn preserved_build_join_fails_when_the_pool_refuses_the_matched_bitmap() {
        let build = build_batch_of(&(1i64..=10).map(|id| (id, id * 10)).collect::<Vec<_>>());
        let (materialize, _) = preserved_materialize(vec![build.clone()]);
        let materialized = materialize.materialize(context()).await.unwrap();
        let held = counted_memory(&materialized);
        let bitmap_bytes = 10usize.div_ceil(8);
        assert_eq!(2, bitmap_bytes);

        let remote = vec![match_batch_of(&[(1, 10, 0, 1001)])];
        let (child, _) = CountingBuild::new(remote, preserved_remote_schema());
        let (exec, _) = preserved_build_join(vec![build], child);

        let mut stream = exec
            .execute(0, context_with_memory_limit(held + bitmap_bytes - 1))
            .unwrap();
        let error = stream
            .next()
            .await
            .expect("the pool refuses the bitmap")
            .expect_err("the bitmap does not fit the pool");
        assert!(
            BroadcastMaterializeError::is_in_chain(&error),
            "the failure must carry the marker error, got: {error:?}"
        );
        assert!(
            error
                .to_string()
                .contains(&format!("cannot reserve {bitmap_bytes} bytes")),
            "unexpected message: {error}"
        );
        assert!(
            stream.next().await.is_none(),
            "no matched row may stream when the bitmap does not fit the pool"
        );
    }

    /// A probe side without any batch leaves every build row unmatched, so all of them are
    /// appended null-extended once.
    #[tokio::test]
    async fn preserved_build_join_emits_every_build_row_when_probe_is_empty() {
        let (child, _) = CountingBuild::new(Vec::new(), preserved_remote_schema());
        let (exec, executions) = preserved_build_join(
            vec![build_batch_of(&[(1, 10)]), build_batch_of(&[(2, 20)])],
            child,
        );

        let batches = exec
            .execute(0, context())
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(1, execution_count(&executions));
        let rows = batches.iter().map(RecordBatch::num_rows).sum::<usize>();
        assert_eq!(2, rows);
        let mut ids = Vec::new();
        for batch in &batches {
            assert_eq!(preserved_output_schema(), batch.schema());
            ids.extend(int64_values(batch, 0));
            let probe = batch
                .column(2)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            assert_eq!(batch.num_rows(), probe.null_count());
        }
        assert_eq!(vec![1, 2], ids);

        let (empty_child, _) = CountingBuild::new(Vec::new(), preserved_remote_schema());
        let (empty_exec, _) = preserved_build_join(Vec::new(), empty_child);
        let batches = empty_exec
            .execute(0, context())
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert!(batches.is_empty(), "an empty build side yields no rows");
    }

    /// Yields its batches and then fails, so a test can assert what a failed stream never appends.
    struct FailingAfterBatches {
        schema: SchemaRef,
        batches: Vec<RecordBatch>,
        message: &'static str,
        properties: Arc<PlanProperties>,
    }

    impl FailingAfterBatches {
        fn new(schema: SchemaRef, batches: Vec<RecordBatch>, message: &'static str) -> Arc<Self> {
            Arc::new(Self {
                properties: Arc::new(PlanProperties::new(
                    EquivalenceProperties::new(schema.clone()),
                    Partitioning::UnknownPartitioning(1),
                    EmissionType::Incremental,
                    Boundedness::Bounded,
                )),
                schema,
                batches,
                message,
            })
        }
    }

    impl std::fmt::Debug for FailingAfterBatches {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.debug_struct("FailingAfterBatches").finish()
        }
    }

    impl DisplayAs for FailingAfterBatches {
        fn fmt_as(&self, _t: DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result {
            write!(f, "FailingAfterBatches")
        }
    }

    impl ExecutionPlan for FailingAfterBatches {
        fn name(&self) -> &str {
            "FailingAfterBatches"
        }

        fn properties(&self) -> &Arc<PlanProperties> {
            &self.properties
        }

        fn schema(&self) -> SchemaRef {
            self.schema.clone()
        }

        fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
            vec![]
        }

        fn apply_expressions(
            &self,
            _f: &mut dyn FnMut(
                &Arc<dyn datafusion_physical_expr::PhysicalExpr>,
            ) -> Result<TreeNodeRecursion>,
        ) -> Result<TreeNodeRecursion> {
            Ok(TreeNodeRecursion::Continue)
        }

        fn with_new_children(
            self: Arc<Self>,
            _children: Vec<Arc<dyn ExecutionPlan>>,
        ) -> Result<Arc<dyn ExecutionPlan>> {
            Ok(self)
        }

        fn execute(
            &self,
            _partition: usize,
            _context: Arc<TaskContext>,
        ) -> Result<SendableRecordBatchStream> {
            let mut items = self
                .batches
                .iter()
                .cloned()
                .map(Ok)
                .collect::<Vec<Result<RecordBatch>>>();
            items.push(Err(DataFusionError::Execution(self.message.to_string())));
            Ok(Box::pin(RecordBatchStreamAdapter::new(
                self.schema.clone(),
                futures::stream::iter(items),
            )))
        }
    }

    /// A failed probe stream must never append the unmatched build rows: only a successful global
    /// end of the probe stream finalizes the join.
    #[tokio::test]
    async fn preserved_build_join_never_finalizes_after_a_stream_error() {
        let child = FailingAfterBatches::new(
            preserved_remote_schema(),
            vec![match_batch_of(&[(1, 10, 0, 100)])],
            "region stream failed",
        );
        let (exec, executions) =
            preserved_build_join(vec![build_batch_of(&[(1, 10), (2, 20)])], child);

        let mut stream = exec.execute(0, context()).unwrap();
        let first = stream
            .next()
            .await
            .expect("the matched batch")
            .expect("the matched batch");
        assert_eq!(1, first.num_rows());
        let error = stream
            .next()
            .await
            .expect("the region error")
            .expect_err("the region error is reported");
        assert!(
            error.to_string().contains("region stream failed"),
            "unexpected error: {error}"
        );
        assert!(
            stream.next().await.is_none(),
            "no unmatched row may be appended after an error"
        );
        assert_eq!(1, execution_count(&executions));
    }

    #[tokio::test]
    async fn preserved_build_join_dropping_before_global_eof_releases_the_matched_bitmap() {
        let build = build_batch_of(&[(1, 10), (2, 20)]);
        let held = {
            let (measured, _) = preserved_materialize(vec![build.clone()]);
            counted_memory(&measured.materialize(context()).await.unwrap())
        };
        let bitmap_bytes = 2usize.div_ceil(8);

        let runtime = RuntimeEnvBuilder::new()
            .with_memory_pool(Arc::new(GreedyMemoryPool::new(held + bitmap_bytes)))
            .build()
            .unwrap();
        let pool = runtime.memory_pool.clone();
        let context = Arc::new(TaskContext::default().with_runtime(Arc::new(runtime)));

        let (child, dropped) = PendingBuild::new(
            vec![match_batch_of(&[(1, 10, 0, 1001)])],
            preserved_remote_schema(),
        );
        let (materialize, executions) = preserved_materialize(vec![build]);
        let exec = PreservedBuildJoinExec::new(child, preserved_output_schema(), 2, materialize);

        let mut stream = exec.execute(0, context).unwrap();
        let matched = stream
            .next()
            .await
            .expect("the matched probe batch")
            .expect("the matched probe batch");
        assert_eq!(
            1,
            matched.num_rows(),
            "only the matched probe row streams before global EOF"
        );
        assert_eq!(1, execution_count(&executions));
        assert_eq!(
            held + bitmap_bytes,
            pool.reserved(),
            "the materialized build and the matched bitmap are charged"
        );

        let mut next = stream.next();
        assert!(
            futures::poll!(&mut next).is_pending(),
            "the probe input is pending before its global end"
        );
        drop(next);
        assert_eq!(0, dropped.load(Ordering::SeqCst));

        drop(stream);
        assert_eq!(
            1,
            dropped.load(Ordering::SeqCst),
            "the pending probe input is dropped with the output stream"
        );
        assert_eq!(
            held,
            pool.reserved(),
            "dropping the stream before global EOF releases the matched bitmap"
        );
    }

    /// A failed build side is reported before any row, and it never appends unmatched rows either.
    #[tokio::test]
    async fn preserved_build_join_reports_a_build_error_without_rows() {
        let (build, executions) = FailingBuild::new(preserved_build_schema(), "build failed");
        let materialize = Arc::new(MaterializeExec::new_with_occurrence_id(
            build,
            occurrence_id_field(),
        ));
        let (child, _) = CountingBuild::new(
            vec![match_batch_of(&[(1, 10, 0, 100)])],
            preserved_remote_schema(),
        );
        let exec = PreservedBuildJoinExec::new(child, preserved_output_schema(), 2, materialize);

        let mut stream = exec.execute(0, context()).unwrap();
        let error = stream
            .next()
            .await
            .expect("an error item")
            .expect_err("the build side fails");
        let mut messages = error.to_string();
        let mut source = std::error::Error::source(&error);
        while let Some(err) = source {
            messages.push_str(&err.to_string());
            source = err.source();
        }
        assert!(
            messages.contains("build failed"),
            "the build failure stays reachable, got: {messages}"
        );
        assert!(stream.next().await.is_none());
        assert_eq!(1, execution_count(&executions));
    }
}
