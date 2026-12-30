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
//! The materialization collects every batch of the build side while it stays inside two bounds: the
//! bytes of the Arrow IPC stream that carries it ([`MAX_BROADCAST_BUILD_BYTES`]), counted as the
//! batches arrive, and the memory pool of the query, which holds the collected batches for as long
//! as the stage caches them. Either failure is reported as [`BroadcastMaterializeError`], which
//! identifies the stage in an error chain: the query then falls back to the plan it would have run
//! without the broadcast (`DatafusionQueryEngine::exec_query_plan`), because nothing of this stage
//! has been shipped to the client yet.

use std::fmt::{self, Debug, Formatter};
use std::io;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use arrow::array::RecordBatch;
use arrow::ipc::writer::StreamWriter;
use arrow_schema::{Schema, SchemaRef};
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryReservation};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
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

use crate::dist_plan::MAX_BROADCAST_BUILD_BYTES;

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

/// The failure of the stage, wrapped so that the query level fallback finds it in the chain.
fn marker_error(error: BroadcastMaterializeError) -> Arc<DataFusionError> {
    Arc::new(DataFusionError::External(Box::new(error)))
}

/// A sink that only adds up the bytes written to it, so an Arrow IPC writer measures the stream it
/// would produce without keeping it.
#[derive(Default)]
struct CountingSink {
    written: u64,
}

impl io::Write for CountingSink {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.written += bytes.len() as u64;
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// Measure the same stream as [`crate::dist_plan::MaterializedInput::encode_batches`],
/// including framing and padding. This adds an encoding pass, but no retained IPC copy.
struct EncodedBuild {
    writer: StreamWriter<CountingSink>,
    limit: u64,
}

impl EncodedBuild {
    fn new(schema: &Schema, limit: u64) -> std::result::Result<Self, BroadcastMaterializeError> {
        let writer = StreamWriter::try_new(CountingSink::default(), schema).map_err(|error| {
            BroadcastMaterializeError::Encode {
                message: error.to_string(),
            }
        })?;
        Ok(Self { writer, limit })
    }

    /// Appends `batch` to the measured stream, failing once it is above the bound.
    fn write(&mut self, batch: &RecordBatch) -> std::result::Result<(), BroadcastMaterializeError> {
        self.writer
            .write(batch)
            .map_err(|error| BroadcastMaterializeError::Encode {
                message: error.to_string(),
            })?;
        self.ensure_within_limit()
    }

    /// Frames the end of the stream, so the count covers the whole stream.
    fn finish(&mut self) -> std::result::Result<(), BroadcastMaterializeError> {
        self.writer
            .finish()
            .map_err(|error| BroadcastMaterializeError::Encode {
                message: error.to_string(),
            })?;
        self.ensure_within_limit()
    }

    fn ensure_within_limit(&self) -> std::result::Result<(), BroadcastMaterializeError> {
        let encoded = self.writer.get_ref().written;
        if encoded <= self.limit {
            return Ok(());
        }
        Err(BroadcastMaterializeError::BuildTooLarge {
            encoded,
            limit: self.limit,
        })
    }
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
    /// The encoded build side grew past the bytes one broadcast build side may carry.
    BuildTooLarge {
        /// The bytes the Arrow IPC stream of the build side has written.
        encoded: u64,
        /// The bytes one encoded build side may carry.
        limit: u64,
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
            Self::BuildTooLarge { encoded, limit } => write!(
                f,
                "broadcast materialize exceeded the build size limit: the encoded build side wrote \
                 {encoded} bytes, above the {limit} bytes a broadcast build side may carry"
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
            Self::Encode { .. } | Self::PayloadTooLarge { .. } | Self::BuildTooLarge { .. } => None,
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
    schema: SchemaRef,
    evaluation: Arc<OnceCell<SharedEvaluation>>,
    /// Cancels a build side that is still being read, so the query that abandons the stage gives
    /// the memory it reserved back to the pool.
    cancelled: watch::Sender<bool>,
    /// Set once the query abandoned the stage, whatever its build side was doing at the time.
    released: AtomicBool,
    /// The bytes of the encoded build side the stage reads before it fails, normally
    /// [`MAX_BROADCAST_BUILD_BYTES`]; a test lowers it to reach the bound with a small build side.
    encoded_build_limit: u64,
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
        Self::new_with_limit(build, MAX_BROADCAST_BUILD_BYTES)
    }

    /// The stage over `build`, failing the materialization once its encoded build side writes
    /// more than `encoded_build_limit` bytes.
    fn new_with_limit(build: Arc<dyn ExecutionPlan>, encoded_build_limit: u64) -> Self {
        let schema = build.schema();
        // The receiver of the channel is created per build side, in `materialize`.
        let (cancelled, _) = watch::channel(false);
        Self {
            inner: Arc::new(Inner {
                properties: properties_of(&schema),
                schema,
                build,
                evaluation: Arc::new(OnceCell::new()),
                cancelled,
                released: AtomicBool::new(false),
                encoded_build_limit,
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
        let limit = self.inner.encoded_build_limit;
        let cancelled = self.inner.cancelled.subscribe();
        let evaluation = self
            .inner
            .evaluation
            .get_or_init(|| {
                std::future::ready(
                    Self::evaluate(build, context, cancelled, limit)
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
        Self::new_with_limit(build, self.inner.encoded_build_limit)
    }

    /// Fully consumes the build side as long as it stays inside both bounds: the bytes of the IPC
    /// stream that carries it (`encoded_build_limit`) and the memory pool of the query.
    ///
    /// The read stops at the very batch that crosses either bound, so the rest of the build side is
    /// never pulled. It stops as well when the query abandons the stage: the batches collected so
    /// far and their reservation are dropped with this future.
    async fn evaluate(
        build: Arc<dyn ExecutionPlan>,
        context: Arc<TaskContext>,
        mut cancelled: watch::Receiver<bool>,
        encoded_build_limit: u64,
    ) -> Evaluation {
        // The receiver marks the current value as seen when it is created, so the state is read
        // once here: a stage that was already abandoned does not start reading at all.
        if *cancelled.borrow() {
            return Err(Arc::new(cancelled_error()));
        }

        // The schema the remote join carries for the build side, and the one the measured IPC
        // stream is framed with.
        let schema = build.schema();

        // The build side is distributed by region: the physical optimizer coalesces its
        // partitions from the `SinglePartition` requirement below, so every region of the build
        // side is broadcast rather than only the first one.
        let mut stream = build.execute(0, context.clone()).map_err(Arc::new)?;

        // Match MaterializedInput::encode_batches: the first batch supplies the schema.
        let mut encoded: Option<EncodedBuild> = None;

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
            // Charged before it is measured: a batch the pool already refuses is never encoded.
            let requested = counter.count_batch(&batch);
            reservation.try_grow(requested).map_err(|source| {
                marker_error(BroadcastMaterializeError::ExceededMemoryPool { requested, source })
            })?;
            let writer = match &mut encoded {
                Some(writer) => writer,
                None => encoded.insert(
                    EncodedBuild::new(&batch.schema(), encoded_build_limit)
                        .map_err(marker_error)?,
                ),
            };
            writer.write(&batch).map_err(marker_error)?;
            batches.push(batch);
        }
        // An empty build side ships its schema with an empty batch of that same schema, and every
        // stream ends with a marker: measure both, as the shipped stream does.
        let mut encoded = match encoded {
            Some(writer) => writer,
            None => {
                let mut writer =
                    EncodedBuild::new(&schema, encoded_build_limit).map_err(marker_error)?;
                writer
                    .write(&RecordBatch::new_empty(schema))
                    .map_err(marker_error)?;
                writer
            }
        };
        encoded.finish().map_err(marker_error)?;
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
        Ok(Arc::new(Self::new_with_limit(
            self.inner.build.clone(),
            self.inner.encoded_build_limit,
        )))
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
    use arrow::array::Int64Array;
    use arrow::datatypes::{DataType, Field, Schema};
    use datafusion::execution::memory_pool::GreedyMemoryPool;
    use datafusion::execution::runtime_env::RuntimeEnvBuilder;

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

    /// The bytes the Arrow IPC stream of `batches` occupies, the way the remote join ships them.
    fn ipc_stream_len(batches: &[RecordBatch]) -> usize {
        let schema =
            datafusion_common::DFSchema::try_from(int64_schema().as_ref().clone()).unwrap();
        crate::dist_plan::MaterializedInput::new(Arc::new(schema), batches.to_vec())
            .encode_batches()
            .unwrap()
            .len()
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

    /// The bound is checked on the bytes of the IPC stream that ships the build side, so a build
    /// side of exactly the bound passes and one byte above it is rejected with the marker error.
    #[tokio::test]
    async fn bounds_the_encoded_build_side() {
        for build in [vec![], vec![batch(vec![1i64; 64]), batch(vec![2i64; 32])]] {
            let encoded = ipc_stream_len(&build) as u64;
            let stage = |limit| {
                let (input, _) = CountingBuild::new(build.clone(), int64_schema());
                MaterializeExec::new_with_limit(input, limit)
            };
            assert_eq!(build, stage(encoded).materialize(context()).await.unwrap());
            let err = stage(encoded - 1).materialize(context()).await.unwrap_err();
            assert!(BroadcastMaterializeError::is_in_chain(&err));
            assert!(err.to_string().contains("exceeded the build size limit"));
        }
    }

    /// A build side that crosses the bound is rejected while it is read: the batches after the one
    /// that crosses it are never pulled, the bytes it reserved go back to the pool, and every later
    /// consumer reads the cached failure instead of the build side again.
    #[tokio::test]
    async fn stops_reading_a_build_side_above_the_bound() {
        let build = vec![batch(vec![1i64; 64]), batch(vec![2i64; 64])];
        let runtime = RuntimeEnvBuilder::new()
            .with_memory_pool(Arc::new(GreedyMemoryPool::new(counted_memory(&build[..1]))))
            .build()
            .unwrap();
        let pool = runtime.memory_pool.clone();
        let context = Arc::new(TaskContext::default().with_runtime(Arc::new(runtime)));

        // The first batch crosses the one byte bound on its own, and the build side after it never
        // arrives: a read that waited for it would not return.
        let (pending, dropped) = PendingBuild::new(build, int64_schema());
        let exec = MaterializeExec::new_with_limit(pending, 1);

        let err = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            exec.materialize(context.clone()),
        )
        .await
        .expect("must not wait for the rest of the build")
        .expect_err("the first batch crosses the bound");
        assert!(err.to_string().contains("exceeded the build size limit"));
        assert!(
            BroadcastMaterializeError::is_in_chain(&err),
            "the failure must carry the marker error, got: {err:?}"
        );
        assert_eq!(
            1,
            dropped.load(Ordering::SeqCst),
            "the abandoned build side is dropped with the batch that crossed the bound"
        );
        assert_eq!(
            0,
            pool.reserved(),
            "the bytes of the rejected build side do not stay reserved"
        );

        let again = exec
            .materialize(context)
            .await
            .expect_err("the failure is cached like a value");
        assert!(
            BroadcastMaterializeError::is_in_chain(&again),
            "the cached failure must carry the marker error, got: {again:?}"
        );
        assert_eq!(
            1,
            dropped.load(Ordering::SeqCst),
            "the cached failure does not read the build side again"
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
}
