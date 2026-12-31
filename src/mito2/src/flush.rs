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

//! Flush related utilities and structs.

use std::collections::HashMap;
use std::num::NonZeroU64;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use bytes::Bytes;
use common_meta::key::SchemaMetadataManagerRef;
use common_telemetry::{debug, error, info, warn};
use common_time::TimeToLive;
use datatypes::arrow::datatypes::SchemaRef;
use partition::expr::PartitionExpr;
use prometheus::{Histogram, IntCounter};
use smallvec::{SmallVec, smallvec};
use snafu::{ResultExt, ensure};
use store_api::metadata::RegionMetadataRef;
use store_api::region_request::RegionFlushReason;
use store_api::storage::{RegionId, SequenceNumber};
use strum::IntoStaticStr;
use tokio::sync::{Semaphore, mpsc, watch};

use crate::access_layer::{
    AccessLayerRef, EncodedSstIndexBuildParams, Metrics, OperationType, SstInfoArray,
    SstWriteRequest, WriteType,
};
use crate::cache::CacheManagerRef;
#[cfg(feature = "enterprise")]
use crate::cache::remote_cache::RemoteWriteContext;
use crate::compaction::{collect_json2_rewrite_plans, rewrite_json2_batch, rewrite_json2_schema};
use crate::config::{IndexBuildMode, MitoConfig};
use crate::engine::region_hook::{RegionHookRef, SstFileInfo};
use crate::error::{
    Error, FlushCancelledSnafu, FlushRegionSnafu, JoinSnafu, RegionBusySnafu, RegionClosedSnafu,
    RegionDroppedSnafu, RegionTruncatedSnafu, Result, UnexpectedSnafu,
};
use crate::manifest::action::{RegionEdit, RegionMetaAction, RegionMetaActionList};
use crate::memtable::bulk::ENCODE_ROW_THRESHOLD;
use crate::memtable::{
    BoxedRecordBatchIterator, EncodedData, EncodedRange, MemtableRange, MemtableRanges,
    RangesOptions, group_by_sequence,
};
use crate::metrics::{
    FLUSH_BYTES_TOTAL, FLUSH_ELAPSED, FLUSH_FAILURE_TOTAL, FLUSH_FILE_TOTAL, FLUSH_REQUESTS_TOTAL,
    INFLIGHT_FLUSH_COUNT, TAIL_REPLAY_BYTES_TOTAL, TAIL_REPLAY_ELAPSED, TAIL_REPLAY_FILE_TOTAL,
};
use crate::read::FlatSource;
use crate::read::flat_dedup::{FlatDedupIterator, FlatLastNonNull, FlatLastRow};
use crate::read::flat_merge::FlatMergeIterator;
use crate::region::options::{IndexOptions, MergeMode, RegionOptions};
use crate::region::version::{VersionControlData, VersionControlRef, VersionRef};
use crate::region::{ManifestContextRef, MitoRegion, parse_partition_expr};
use crate::request::{
    BackgroundNotify, DdlWaiter, FlushFailed, FlushFinished, OnFailure, OptionOutputTx, OutputTx,
    SenderBulkRequest, SenderWriteRequest, WorkerRequest, WorkerRequestWithTime,
};
use crate::schedule::CancellableTaskState;
use crate::schedule::scheduler::{Job, SchedulerRef};
use crate::series_index::cache::{
    SeriesIndexCache, SeriesSelection, WrittenSeriesDelta, region_owner,
};
use crate::series_index::coverage::CoverageBucketConfig;
use crate::series_index::samples::NarthexFlushOutputs;
#[cfg(feature = "enterprise")]
use crate::series_index::samples::bulk::NarthexPartWriteThrough;
use crate::sst::file::{
    FileMeta, FileMetaRef, RegionFileId, RowSequenceProvenance, UncommittedSsts,
};
use crate::sst::index::build::IndexBuildInputs;
use crate::sst::index::handler::IndexKindProviderRef;
use crate::sst::index::registry::IndexRegistry;
use crate::sst::index::stream::FlushIndexes;
use crate::sst::narthex::NarthexSeriesCacheOptions;
use crate::sst::parquet::metadata::{extract_primary_key_range, has_deduped_sst_marker};
use crate::sst::parquet::writer::SstWriteContext;
use crate::sst::parquet::{
    DEFAULT_READ_BATCH_SIZE, DEFAULT_ROW_GROUP_SIZE, SstInfo, WriteOptions, flat_format,
    row_group_size_for,
};
use crate::sst::{FlatSchemaOptions, FormatType, to_flat_sst_arrow_schema};
use crate::wal::DurabilityBarrier;
use crate::worker::WorkerListener;

/// A published covering row must outlive the cache entry that points at it, so the cache only
/// serves tables whose TTL cannot reclaim the window while it is cached.
fn allows_coverage(ttl: TimeToLive, bucket: CoverageBucketConfig) -> bool {
    match ttl {
        TimeToLive::Forever => true,
        TimeToLive::Instant => false,
        TimeToLive::Duration(duration) => {
            duration.as_secs() >= 4u64.saturating_mul(bucket.seconds() as u64)
        }
    }
}

/// Global write buffer (memtable) manager.
///
/// Tracks write buffer (memtable) usages and decide whether the engine needs to flush.
pub trait WriteBufferManager: Send + Sync + std::fmt::Debug {
    /// Returns whether to trigger the engine.
    fn should_flush_engine(&self) -> bool;

    /// Returns whether to stall write requests.
    fn should_stall(&self) -> bool;

    /// Reserves `mem` bytes.
    fn reserve_mem(&self, mem: usize);

    /// Tells the manager we are freeing `mem` bytes.
    ///
    /// We are in the process of freeing `mem` bytes, so it is not considered
    /// when checking the soft limit.
    fn schedule_free_mem(&self, mem: usize);

    /// We have freed `mem` bytes.
    fn free_mem(&self, mem: usize);

    /// Frees `mem` bytes that a memtable gives back while it is still alive. Unlike
    /// [Self::free_mem], it wakes the workers only when writes may be stalled on the
    /// global limit, so frequent small releases do not wake every worker.
    fn release_mem(&self, mem: usize) {
        self.free_mem(mem);
    }

    /// Returns the total memory used by memtables.
    fn memory_usage(&self) -> usize;

    /// Returns the mutable memtable memory limit.
    ///
    /// The write buffer manager should flush memtables when the mutable memory usage
    /// exceeds this limit.
    fn flush_limit(&self) -> usize;
}

pub type WriteBufferManagerRef = Arc<dyn WriteBufferManager>;

/// Default [WriteBufferManager] implementation.
///
/// Inspired by RocksDB's WriteBufferManager.
/// <https://github.com/facebook/rocksdb/blob/main/include/rocksdb/write_buffer_manager.h>
#[derive(Debug)]
pub struct WriteBufferManagerImpl {
    /// Write buffer size for the engine.
    global_write_buffer_size: usize,
    /// Mutable memtable memory size limit.
    mutable_limit: usize,
    /// Memory in used (e.g. used by mutable and immutable memtables).
    memory_used: AtomicUsize,
    /// Memory that hasn't been scheduled to free (e.g. used by mutable memtables).
    memory_active: AtomicUsize,
    /// Optional notifier.
    /// The manager can wake up the worker once we free the write buffer.
    notifier: Option<watch::Sender<()>>,
}

impl WriteBufferManagerImpl {
    /// Returns a new manager with specific `global_write_buffer_size`.
    pub fn new(global_write_buffer_size: usize) -> Self {
        Self {
            global_write_buffer_size,
            mutable_limit: Self::get_mutable_limit(global_write_buffer_size),
            memory_used: AtomicUsize::new(0),
            memory_active: AtomicUsize::new(0),
            notifier: None,
        }
    }

    /// Attaches a notifier to the manager.
    pub fn with_notifier(mut self, notifier: watch::Sender<()>) -> Self {
        self.notifier = Some(notifier);
        self
    }

    /// Returns memory usage of mutable memtables.
    pub fn mutable_usage(&self) -> usize {
        self.memory_active.load(Ordering::Relaxed)
    }

    /// Returns the size limit for mutable memtables.
    fn get_mutable_limit(global_write_buffer_size: usize) -> usize {
        // Reserves half of the write buffer for mutable memtable.
        global_write_buffer_size / 2
    }
}

impl WriteBufferManager for WriteBufferManagerImpl {
    fn should_flush_engine(&self) -> bool {
        let mutable_memtable_memory_usage = self.memory_active.load(Ordering::Relaxed);
        if mutable_memtable_memory_usage >= self.mutable_limit {
            debug!(
                "Engine should flush (over mutable limit), mutable_usage: {}, memory_usage: {}, mutable_limit: {}, global_limit: {}",
                mutable_memtable_memory_usage,
                self.memory_usage(),
                self.mutable_limit,
                self.global_write_buffer_size,
            );
            return true;
        }

        let memory_usage = self.memory_used.load(Ordering::Relaxed);
        memory_usage >= self.global_write_buffer_size
    }

    fn should_stall(&self) -> bool {
        self.memory_usage() >= self.global_write_buffer_size
    }

    fn reserve_mem(&self, mem: usize) {
        self.memory_used.fetch_add(mem, Ordering::Relaxed);
        self.memory_active.fetch_add(mem, Ordering::Relaxed);
    }

    fn schedule_free_mem(&self, mem: usize) {
        self.memory_active.fetch_sub(mem, Ordering::Relaxed);
    }

    fn free_mem(&self, mem: usize) {
        self.memory_used.fetch_sub(mem, Ordering::Relaxed);
        if let Some(notifier) = &self.notifier {
            // Notifies the worker after the memory usage is decreased. When we drop the memtable
            // outside of the worker, the worker may still stall requests because the memory usage
            // is not updated. So we need to notify the worker to handle stalled requests again.
            let _ = notifier.send(());
        }
    }

    fn release_mem(&self, mem: usize) {
        let previous = self.memory_used.fetch_sub(mem, Ordering::Relaxed);
        if previous >= self.global_write_buffer_size
            && let Some(notifier) = &self.notifier
        {
            let _ = notifier.send(());
        }
    }

    fn memory_usage(&self) -> usize {
        self.memory_used.load(Ordering::Relaxed)
    }

    fn flush_limit(&self) -> usize {
        self.mutable_limit
    }
}

/// Reason of a flush task.
#[derive(Debug, IntoStaticStr, Clone, Copy, PartialEq, Eq)]
pub enum FlushReason {
    /// Engine reaches flush threshold.
    EngineFull,
    /// Region reaches its write buffer threshold.
    RegionFull,
    /// Flush to relieve retained WAL pressure.
    WalPressure,
    /// Manual flush.
    Manual,
    /// Flush to alter table.
    Alter,
    /// Flush periodically.
    Periodically,
    /// Flush memtable during downgrading state.
    Downgrading,
    /// Enter staging mode.
    EnterStaging,
    /// Flush triggered before region migration.
    RegionMigration,
    /// Flush triggered by repartition procedure.
    Repartition,
    /// Flush triggered by remote WAL pruning.
    RemoteWalPrune,
    /// Flush before closing a region.
    Closing,
}

impl FlushReason {
    /// Get flush reason as static str.
    fn as_str(&self) -> &'static str {
        self.into()
    }

    /// Preserve lifecycle flushes when merging with ordinary requests.
    fn merge(self, other: Self) -> Self {
        match (self, other) {
            (Self::Closing, _) | (_, Self::Closing) => Self::Closing,
            (Self::Downgrading, _) | (_, Self::Downgrading) => Self::Downgrading,
            (Self::EnterStaging, _) | (_, Self::EnterStaging) => Self::EnterStaging,
            _ => self,
        }
    }
}

/// Whether a flush with `reason` builds its indexes in the background under `mode`.
pub(crate) fn builds_flush_indexes_async(mode: &IndexBuildMode, reason: FlushReason) -> bool {
    match mode {
        IndexBuildMode::Sync => false,
        IndexBuildMode::Async => true,
        // Publish before the region stops accepting background updates or
        // repartition takes a staging snapshot of the flushed files.
        IndexBuildMode::Auto => !matches!(
            reason,
            FlushReason::Closing | FlushReason::Downgrading | FlushReason::EnterStaging
        ),
    }
}

impl From<RegionFlushReason> for FlushReason {
    fn from(reason: RegionFlushReason) -> Self {
        match reason {
            RegionFlushReason::RegionMigration => FlushReason::RegionMigration,
            RegionFlushReason::Repartition => FlushReason::Repartition,
            RegionFlushReason::RemoteWalPrune => FlushReason::RemoteWalPrune,
            RegionFlushReason::Closing => FlushReason::Closing,
            RegionFlushReason::Downgrading => FlushReason::Downgrading,
        }
    }
}

/// Task to flush a region.
pub(crate) struct RegionFlushTask {
    /// Region to flush.
    pub(crate) region_id: RegionId,
    /// Reason to flush.
    pub(crate) reason: FlushReason,
    /// Flush result senders.
    pub(crate) senders: Vec<OutputTx>,
    /// Request sender to notify the worker.
    pub(crate) request_sender: mpsc::Sender<WorkerRequestWithTime>,
    pub(crate) listener: WorkerListener,
    pub(crate) manifest_ctx: ManifestContextRef,
    /// Writes the immutable memtables to SSTs.
    pub(crate) sst_writer: MemtableSstWriter,
    /// Waits until the WAL is durable through the entry id the flush records.
    pub(crate) durability_barrier: DurabilityBarrier,
}

/// Writes the immutable memtables of a version to level 0 SSTs, for a flush or a tail replay.
pub(crate) struct MemtableSstWriter {
    region_id: RegionId,
    /// Kind of the writes, which selects their metrics.
    kind: MemtableWriteKind,
    access_layer: AccessLayerRef,
    engine_config: Arc<MitoConfig>,
    row_group_size: Option<usize>,
    cache_manager: CacheManagerRef,
    /// Hook told of the written SSTs.
    hook: Option<RegionHookRef>,

    index_provider: Option<IndexKindProviderRef>,
    /// Index options for the region.
    index_options: IndexOptions,
    /// Streams a normal flush's batches to background index builds.
    flush_indexes: FlushIndexes,
    /// Semaphore to control concurrent SST writes.
    write_semaphore: Arc<Semaphore>,
    /// Partition expression of the region.
    ///
    /// This is used to generate the file meta.
    partition_expr: Option<String>,
    /// Cache that may omit series index rows already covered by a published index.
    series_cache: Option<Arc<SeriesIndexCache>>,
    /// Reads the effective TTL that gates the cache.
    schema_metadata_manager: Option<SchemaMetadataManagerRef>,
}

/// Shared-cache write-through settings of one flush's Narthex samples.
///
/// The authorization itself is opened per write: a queued flush may start after the
/// window it was planned in has ended, and only the window a write actually lands in
/// may share its parts.
#[cfg(feature = "enterprise")]
#[derive(Clone)]
struct NarthexRemoteWrite {
    /// Shared cache installed for this region.
    cache: crate::cache::remote_cache::RemoteCacheRef,
    /// Object store alias of the region.
    storage_name: Option<String>,
    /// Region that owns the parts.
    region_id: RegionId,
    /// Window width of the flushed version, in seconds.
    time_window_size: i64,
}

#[cfg(feature = "enterprise")]
impl NarthexRemoteWrite {
    /// Returns the authorization of the window that contains now, or `None` when the
    /// window cannot be aligned.
    fn open(&self) -> Option<Arc<RemoteWriteContext>> {
        RemoteWriteContext::for_narthex(
            self.cache.clone(),
            self.storage_name.clone(),
            self.region_id,
            self.time_window_size,
        )
    }
}

/// Kind of the writes of a [MemtableSstWriter].
#[derive(Clone, Copy)]
enum MemtableWriteKind {
    /// Writes of a flush, for the reason its log names.
    Flush(FlushReason),
    /// Writes of the replay of pending WAL tails.
    TailReplay,
}

impl MemtableWriteKind {
    /// Returns the [WriteType] of the writes' metrics.
    fn write_type(self) -> WriteType {
        match self {
            MemtableWriteKind::Flush(_) => WriteType::Flush,
            MemtableWriteKind::TailReplay => WriteType::TailReplay,
        }
    }
}

struct FlushTaskWaiters {
    region_id: RegionId,
    senders: Mutex<Vec<OutputTx>>,
}

impl FlushTaskWaiters {
    fn new(region_id: RegionId, senders: Vec<OutputTx>) -> Self {
        Self {
            region_id,
            senders: Mutex::new(senders),
        }
    }

    fn take(&self) -> Vec<OutputTx> {
        std::mem::take(&mut *self.senders.lock().unwrap())
    }

    fn on_failure(&self, err: Arc<Error>) {
        for sender in self.take() {
            sender.send(Err(err.clone()).context(FlushRegionSnafu {
                region_id: self.region_id,
            }));
        }
    }
}

impl Drop for FlushTaskWaiters {
    fn drop(&mut self) {
        self.on_failure(Arc::new(
            RegionBusySnafu {
                region_id: self.region_id,
            }
            .build(),
        ));
    }
}

impl RegionFlushTask {
    /// Push the sender if it is not none.
    pub(crate) fn push_sender(&mut self, mut sender: OptionOutputTx) {
        if let Some(sender) = sender.take_inner() {
            self.senders.push(sender);
        }
    }

    /// Updates the task and its writer to a lifecycle flush reason.
    fn set_reason(&mut self, reason: FlushReason) {
        self.reason = reason;
        if let MemtableWriteKind::Flush(current) = &mut self.sst_writer.kind {
            *current = reason;
        }
    }

    /// Consumes the task and notify the sender the job is success.
    fn on_success(self) {
        for sender in self.senders {
            sender.send(Ok(0));
        }
    }

    /// Send flush error to waiter.
    fn on_failure(&mut self, err: Arc<Error>) {
        for sender in self.senders.drain(..) {
            sender.send(Err(err.clone()).context(FlushRegionSnafu {
                region_id: self.region_id,
            }));
        }
    }

    /// Converts the flush task into a background job.
    ///
    /// We must call this in the region worker.
    fn into_flush_job(
        mut self,
        version_control: &VersionControlRef,
        state: CancellableTaskState,
    ) -> (Job, Arc<FlushTaskWaiters>) {
        // Get a version of this region before creating a job to get current
        // wal entry id, sequence and immutable memtables.
        let version_data = version_control.current();
        let waiters = Arc::new(FlushTaskWaiters::new(
            self.region_id,
            std::mem::take(&mut self.senders),
        ));
        let job_waiters = waiters.clone();

        let job = Box::pin(async move {
            self.senders = job_waiters.take();
            INFLIGHT_FLUSH_COUNT.inc();
            self.do_flush(version_data, state).await;
            INFLIGHT_FLUSH_COUNT.dec();
        });
        (job, waiters)
    }

    /// Runs the flush task.
    async fn do_flush(&mut self, version_data: VersionControlData, state: CancellableTaskState) {
        let timer = FLUSH_ELAPSED.with_label_values(&["total"]).start_timer();
        let uncommitted = UncommittedSsts::new(
            self.region_id,
            self.sst_writer.access_layer.clone(),
            Some(self.sst_writer.cache_manager.clone()),
        );
        // Only a normal Parquet flush streams its batches to background index
        // builds. Tail replays, Narthex writes and synchronous flushes keep their path.
        let stream_indexes = match self.sst_writer.kind {
            MemtableWriteKind::Flush(reason) => {
                builds_flush_indexes_async(&self.sst_writer.engine_config.index.build_mode, reason)
            }
            MemtableWriteKind::TailReplay => false,
        };
        self.sst_writer.flush_indexes = if stream_indexes
            && version_data.version.options.sst_format != Some(FormatType::Narthex)
        {
            FlushIndexes::new(
                version_data.version.metadata.clone(),
                self.sst_writer.index_options.clone(),
                self.sst_writer
                    .cache_manager
                    .flush_index_slots(self.sst_writer.engine_config.max_background_index_builds),
            )
        } else {
            FlushIndexes::default()
        };
        self.listener.on_flush_begin(self.region_id).await;
        let flush_result = if state.is_cancelled() {
            FlushCancelledSnafu.fail()
        } else {
            self.flush_memtables(&version_data, &state, &uncommitted)
                .await
        };

        let worker_request = match flush_result {
            Ok((edit, deltas)) => {
                let memtables_to_remove = version_data
                    .version
                    .memtables
                    .immutables()
                    .iter()
                    .map(|(mem, _)| mem.id())
                    .collect();
                let flush_finished = FlushFinished {
                    origin: self.manifest_ctx.clone(),
                    flush_indexes: std::mem::take(&mut self.sst_writer.flush_indexes),
                    region_id: self.region_id,
                    flush_reason: self.reason,
                    // The last entry has been flushed.
                    flushed_entry_id: version_data.last_entry_id,
                    senders: std::mem::take(&mut self.senders),
                    _timer: timer,
                    edit,
                    deltas,
                    memtables_to_remove,
                };
                WorkerRequest::Background {
                    region_id: self.region_id,
                    notify: BackgroundNotify::FlushFinished(flush_finished),
                }
            }
            Err(e) => {
                // No index build consumes these streams; dropping them cancels
                // any background build started by this flush.
                self.sst_writer.flush_indexes = FlushIndexes::default();
                let err = Arc::new(e);
                let failed = FlushFailed {
                    origin: self.manifest_ctx.clone(),
                    err: err.clone(),
                    senders: std::mem::take(&mut self.senders),
                };
                if failed.is_cancelled() {
                    info!("Flush cancelled for region {}", self.region_id);
                } else {
                    error!(err; "Failed to flush region {}", self.region_id);
                }
                // Discard the timer.
                timer.stop_and_discard();
                uncommitted.cleanup().await;

                WorkerRequest::Background {
                    region_id: self.region_id,
                    notify: BackgroundNotify::FlushFailed(failed),
                }
            }
        };
        self.send_worker_request(worker_request).await;
    }

    /// Flushes memtables to level 0 SSTs and updates the manifest.
    /// Returns the [RegionEdit] to apply.
    async fn flush_memtables(
        &self,
        version_data: &VersionControlData,
        state: &CancellableTaskState,
        uncommitted: &UncommittedSsts,
    ) -> Result<(RegionEdit, Vec<Arc<WrittenSeriesDelta>>)> {
        // We must use the immutable memtables list and entry ids from the `version_data`
        // for consistency as others might already modify the version in the `version_control`.
        let output = self
            .sst_writer
            .write_ssts(&version_data.version, state, uncommitted)
            .await?;

        // The manifest may name only a durable entry as flushed. A log store
        // that acknowledges appends before their entries are durable can have
        // handed out `last_entry_id` for an entry that is still in its backlog.
        // A DDL that cancels the flush must not wait behind that upload.
        let cancellation = state.cancel_token();
        tokio::select! {
            biased;
            _ = cancellation.cancelled() => return FlushCancelledSnafu.fail(),
            result = self.durability_barrier.wait(version_data.last_entry_id) => result?,
        }

        let mut edit = RegionEdit {
            files_to_add: output.samples,
            series_indexes_to_add: output.series_indexes,
            files_to_remove: Vec::new(),
            timestamp_ms: Some(chrono::Utc::now().timestamp_millis()),
            compaction_time_window: None,
            // The last entry has been flushed.
            flushed_entry_id: Some(version_data.last_entry_id),
            flushed_sequence: Some(version_data.committed_sequence),
            committed_sequence: None,
            ..Default::default()
        };
        info!("Applying {edit:?} to region {}", self.region_id);

        self.manifest_ctx.intern_edit_partition_exprs(&mut edit);
        let action_list = RegionMetaActionList::with_action(RegionMetaAction::Edit(edit.clone()));

        // Stop accepting cancellation once the flush is about to publish its manifest edit.
        if !state.mark_commit_started() {
            return FlushCancelledSnafu.fail();
        }
        self.listener.on_flush_commit_begin(self.region_id).await;

        let manifest_version = match self
            .manifest_ctx
            .update_manifest_for_flush(self.reason, action_list)
            .await
        {
            Ok(manifest_version) => {
                uncommitted.disarm_cleanup();
                // The edit that references these indexes is published, so no retry reuses them.
                uncommitted.release_series_index_records();
                manifest_version
            }
            Err(e) => {
                if e.may_have_persisted_manifest_update() {
                    for (memtable, _) in version_data.version.memtables.immutables() {
                        memtable.mark_possibly_flushed();
                    }
                    uncommitted.disarm_cleanup();
                } else {
                    info!(
                        "Cleaning uncommitted SSTs because the manifest update was not persisted, region: {}, job: flush, error: {:?}",
                        self.region_id, e
                    );
                    uncommitted.cleanup().await;
                }
                return Err(e);
            }
        };
        info!(
            "Successfully update manifest version to {manifest_version}, region: {}, reason: {}",
            self.region_id,
            self.reason.as_str()
        );

        Ok((edit, output.deltas))
    }

    /// Notify flush job status.
    pub(crate) async fn send_worker_request(&self, request: WorkerRequest) {
        if let Err(e) = self
            .request_sender
            .send(WorkerRequestWithTime::new(request))
            .await
        {
            let request = e.0.request;
            error!(
                "Failed to notify flush job status for region {}, request: {:?}",
                self.region_id, request
            );
            if let WorkerRequest::Background { notify, .. } = request {
                let err = RegionClosedSnafu {
                    region_id: self.region_id,
                }
                .build();
                match notify {
                    BackgroundNotify::FlushFinished(mut finished) => {
                        finished.on_failure(err);
                    }
                    BackgroundNotify::FlushFailed(failed) => {
                        let err = Arc::new(err);
                        for sender in failed.senders {
                            sender.send(Err(err.clone()).context(FlushRegionSnafu {
                                region_id: self.region_id,
                            }));
                        }
                    }
                    _ => {}
                }
            }
        }
    }

    /// Merge two flush tasks.
    fn merge(&mut self, mut other: RegionFlushTask) {
        assert_eq!(self.region_id, other.region_id);
        let reason = self.reason.merge(other.reason);
        if reason != self.reason {
            self.set_reason(reason);
        }
        self.senders.append(&mut other.senders);
    }
}

impl MemtableSstWriter {
    /// Creates a writer of the `region`'s immutable memtables for a flush with `reason`.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new_flush(
        region: &MitoRegion,
        reason: FlushReason,
        row_group_size: Option<usize>,
        engine_config: Arc<MitoConfig>,
        cache_manager: CacheManagerRef,
        write_semaphore: Arc<Semaphore>,
        series_cache: Option<Arc<SeriesIndexCache>>,
        schema_metadata_manager: Option<SchemaMetadataManagerRef>,
    ) -> Self {
        Self {
            series_cache,
            schema_metadata_manager,
            ..Self::new(
                MemtableWriteKind::Flush(reason),
                region,
                row_group_size,
                engine_config,
                cache_manager,
                write_semaphore,
            )
        }
    }

    /// Creates a writer of the `region`'s immutable memtables for a tail replay. Only
    /// [TailReplayLimits::new_sst_writer](crate::tail_replay::TailReplayLimits::new_sst_writer)
    /// calls it, with the replays' write semaphore.
    pub(crate) fn new_tail_replay(
        region: &MitoRegion,
        engine_config: Arc<MitoConfig>,
        cache_manager: CacheManagerRef,
        write_semaphore: Arc<Semaphore>,
    ) -> Self {
        Self::new(
            MemtableWriteKind::TailReplay,
            region,
            None,
            engine_config,
            cache_manager,
            write_semaphore,
        )
    }

    fn new(
        kind: MemtableWriteKind,
        region: &MitoRegion,
        row_group_size: Option<usize>,
        engine_config: Arc<MitoConfig>,
        cache_manager: CacheManagerRef,
        write_semaphore: Arc<Semaphore>,
    ) -> Self {
        Self {
            region_id: region.region_id,
            kind,
            access_layer: region.access_layer.clone(),
            engine_config,
            // The request-provided size (e.g. manual flush) takes precedence over the
            // region option.
            row_group_size: row_group_size.or(region.version().options.max_row_group_row_count),
            cache_manager,
            hook: region.manifest_ctx.hook(),
            index_provider: None,
            index_options: region.version().options.index_options.clone(),
            flush_indexes: FlushIndexes::default(),
            write_semaphore,
            partition_expr: region.metadata().partition_expr.clone(),
            series_cache: None,
            schema_metadata_manager: None,
        }
    }

    pub(crate) fn with_index_provider(mut self, provider: Option<IndexKindProviderRef>) -> Self {
        self.index_provider = provider;
        self
    }

    fn sample_index_inputs(&self, version: &VersionRef) -> Result<Option<IndexBuildInputs>> {
        if version.options.sst_format != Some(FormatType::Narthex) {
            return Ok(None);
        }
        let Some(provider) = &self.index_provider else {
            return Ok(None);
        };
        let registry = IndexRegistry::from_config(&self.engine_config, Some(provider.clone()))?;
        let plan = registry.plan_narthex_sample_indexes(
            &version.metadata,
            &self.index_options,
            crate::sst::index::IndexBuildType::Flush,
        );
        if plan.is_empty() {
            return Ok(None);
        }
        Ok(Some(IndexBuildInputs {
            plan: Arc::new(plan),
            inputs: Arc::from([]),
            input_puffin_manager: self.access_layer.build_puffin_manager(),
            ordered_path_inputs: Default::default(),
            can_merge_inputs: false,
            memory_limit: None,
            output_rows: None,
        }))
    }

    /// The cache only serves windows that TTL reclamation cannot reach.
    ///
    /// A table-level TTL overrides the database option, so it decides on its own when the
    /// metadata client cannot be read. Without one the effective TTL is unknown and the cache
    /// stays off.
    async fn cache_allows_coverage(&self, version: &VersionRef, cache: &SeriesIndexCache) -> bool {
        // A table-level TTL wins over the database option, so the metadata round trip cannot
        // change it. Skipping it keeps a covered flush from waiting on it.
        if let Some(ttl) = version.options.ttl
            && !version.options.compaction_override
        {
            return allows_coverage(ttl, cache.bucket());
        }
        let ttl = match &self.schema_metadata_manager {
            Some(manager) => {
                match crate::compaction::find_dynamic_options(
                    self.region_id,
                    &version.options,
                    manager,
                )
                .await
                {
                    Ok((_, ttl)) => ttl,
                    Err(error) => {
                        warn!(
                            error;
                            "Failed to read the effective TTL for the series index cache of region {}",
                            self.region_id
                        );
                        match version.options.ttl {
                            Some(ttl) => ttl,
                            None => return false,
                        }
                    }
                }
            }
            // A flush without a metadata client only sees a table-level TTL.
            None => match version.options.ttl {
                Some(ttl) => ttl,
                None => return false,
            },
        };
        allows_coverage(ttl, cache.bucket())
    }

    /// Returns the cache manager the written SSTs go through.
    pub(crate) fn cache_manager(&self) -> &CacheManagerRef {
        &self.cache_manager
    }

    /// Returns the settings a flush of `version` writes its Narthex samples through, or
    /// `None` when this write may not share anything.
    ///
    /// Only a flush of a Narthex region writes through. A Parquet SST keeps its own
    /// policy, and a replayed WAL tail is not a flush. The width comes from the version
    /// that is flushed, so every part of its files is routed by the same window.
    #[cfg(feature = "enterprise")]
    fn narthex_remote_write(&self, version: &VersionRef) -> Option<NarthexRemoteWrite> {
        if !matches!(self.kind, MemtableWriteKind::Flush(_))
            || version.options.sst_format != Some(FormatType::Narthex)
        {
            return None;
        }
        Some(NarthexRemoteWrite {
            cache: self.cache_manager.remote_cache()?.clone(),
            storage_name: version.options.storage.clone(),
            region_id: self.region_id,
            time_window_size: crate::compaction::progress::window_seconds(
                version.compaction_time_window,
            )?,
        })
    }

    /// Writes the immutable memtables of `version` to level 0 SSTs, which `uncommitted`
    /// tracks until a manifest edit references them, and returns their file metas. Its log
    /// names the flush reason, or the write type when the write is not a flush.
    pub(crate) async fn write_ssts(
        &self,
        version: &VersionRef,
        state: &CancellableTaskState,
        uncommitted: &UncommittedSsts,
    ) -> Result<FlushedSsts> {
        let timer = self.write_elapsed().start_timer();

        let mut write_opts = WriteOptions {
            write_buffer_size: self.engine_config.sst_write_buffer_size,
            float_field_encoding: version.options.float_field_encoding,
            ..Default::default()
        };
        if let Some(row_group_size) = self.row_group_size {
            write_opts.row_group_size = row_group_size;
        }

        let DoFlushMemtablesResult {
            file_metas,
            series_indexes,
            deltas,
            flushed_bytes,
            series_count,
            encoded_part_count,
            flush_metrics,
            sst_infos,
        } = self
            .do_flush_memtables(version, write_opts, state, uncommitted)
            .await?;

        if !file_metas.is_empty() {
            self.bytes_total().inc_by(flushed_bytes);
        }

        let mut file_ids = Vec::with_capacity(file_metas.len());
        let mut total_rows = 0;
        let mut total_bytes = 0;
        for meta in &file_metas {
            file_ids.push(meta.file_id);
            total_rows += meta.num_rows;
            total_bytes += meta.file_size;
        }
        info!(
            "Successfully flush memtables, region: {}, reason: {}, files: {:?}, series count: {}, total_rows: {}, total_bytes: {}, cost: {:?}, encoded_part_count: {}, metrics: {:?}",
            self.region_id,
            match self.kind {
                MemtableWriteKind::Flush(reason) => reason.as_str(),
                MemtableWriteKind::TailReplay => WriteType::TailReplay.into(),
            },
            file_ids,
            series_count,
            total_rows,
            total_bytes,
            timer.stop_and_record(),
            encoded_part_count,
            flush_metrics,
        );
        flush_metrics.observe();

        if let Some(hook) = &self.hook {
            let files: Vec<SstFileInfo<'_>> = sst_infos
                .iter()
                .zip(file_metas.iter())
                .map(|(sst_info, file_meta)| SstFileInfo {
                    sst_info_ref: sst_info,
                    file_meta,
                })
                .collect();
            hook.on_sst_files_written(self.region_id, &version.metadata, &files)
                .await;
        }

        Ok(FlushedSsts {
            samples: file_metas,
            series_indexes,
            deltas,
        })
    }

    async fn do_flush_memtables(
        &self,
        version: &VersionRef,
        write_opts: WriteOptions,
        state: &CancellableTaskState,
        uncommitted: &UncommittedSsts,
    ) -> Result<DoFlushMemtablesResult> {
        let memtables = version.memtables.immutables();
        let mut file_metas = Vec::with_capacity(memtables.len());
        let mut series_indexes = Vec::new();
        let mut flushed_bytes = 0;
        let mut series_count = 0;
        let mut encoded_part_count = 0;
        let mut flush_metrics = Metrics::new(self.kind.write_type());
        let partition_expr = parse_partition_expr(self.partition_expr.as_deref())?;
        let mut all_sst_infos = Vec::new();
        let sample_indexes = self.sample_index_inputs(version)?;
        let mut deltas = Vec::new();
        // Sketches read the index file itself, so a planned sketch keeps the full index.
        let narthex_region = version.options.sst_format == Some(FormatType::Narthex);
        #[cfg(feature = "enterprise")]
        let parquet_write = self.parquet_flush_context(version);
        let series_cache = match &self.series_cache {
            // A Parquet region never writes a Narthex index, so it is not a bypass.
            Some(_) if !narthex_region => None,
            Some(cache) if sample_indexes.is_some() => {
                crate::metrics::NARTHEX_SERIES_CACHE_GATE_TOTAL
                    .with_label_values(&[cache.role(), "sketch"])
                    .inc();
                None
            }
            Some(cache) => {
                if self.cache_allows_coverage(version, cache).await {
                    Some(cache.clone())
                } else {
                    crate::metrics::NARTHEX_SERIES_CACHE_GATE_TOTAL
                        .with_label_values(&[cache.role(), "ttl"])
                        .inc();
                    None
                }
            }
            None => None,
        };
        for (mem, _) in memtables {
            if mem.is_empty() {
                // Skip empty memtables.
                continue;
            }

            // Compact the memtable first, this waits the background compaction to finish.
            let compact_start = std::time::Instant::now();
            if let Err(e) = mem.compact(true) {
                common_telemetry::error!(e; "Failed to compact memtable before flush");
            }
            let compact_cost = compact_start.elapsed();
            flush_metrics.compact_memtable += compact_cost;

            let mem_stats = mem.stats();
            // Size batches and row groups by the decoded rows, not the held bytes: an encoded
            // memtable holds far fewer bytes than the batches it decodes to.
            let batch_size = crate::batch_size::estimate_batch_size([(
                mem_stats.num_rows() as u64,
                mem_stats.decoded_bytes() as u64,
            )]);
            let mut mem_write_opts = write_opts.clone();
            mem_write_opts.row_group_size = row_group_size_for(
                mem_stats.num_rows() as u64,
                mem_stats.decoded_bytes() as u64,
                write_opts.row_group_size,
            );
            // Sets `for_flush` flag and propagates the reader batch size.
            let mem_ranges = mem.ranges(
                None,
                RangesOptions::for_flush()
                    .with_metadata(&version.metadata)
                    .with_batch_size(batch_size),
            )?;
            let num_mem_ranges = mem_ranges.ranges.len();

            // Aggregate stats from all ranges
            let num_mem_rows = mem_ranges.num_rows();
            let memtable_series_count = mem_ranges.series_count();
            let memtable_id = mem.id();
            // Increases series count for each mem range. We consider each mem range has different series so
            // the counter may have more series than the actual series count.
            series_count += memtable_series_count;

            let flush_start = Instant::now();
            let FlushFlatMemResult {
                num_encoded,
                num_sources,
                results,
            } = self
                .flush_flat_mem_ranges(
                    version,
                    &mem_write_opts,
                    mem_ranges,
                    state,
                    uncommitted,
                    mem.is_possibly_flushed(),
                    sample_indexes.as_ref(),
                    series_cache.as_ref(),
                    #[cfg(feature = "enterprise")]
                    parquet_write.as_ref(),
                )
                .await?;
            encoded_part_count += num_encoded;
            for (source_idx, result) in results.into_iter().enumerate() {
                let FlushedSource {
                    max_sequence,
                    ssts: ssts_written,
                    index,
                    delta,
                    metrics,
                    original_row_sequences,
                } = result.map_err(map_flush_write_error)?;
                if let Some(mut index) = index {
                    index.partition_expr = partition_expr.clone().map(Into::into);
                    series_indexes.push(index.into());
                }
                deltas.extend(delta);
                if ssts_written.is_empty() {
                    // No data written.
                    continue;
                }

                common_telemetry::debug!(
                    "Region {} flush one memtable {} {}/{}, metrics: {:?}",
                    self.region_id,
                    memtable_id,
                    source_idx,
                    num_sources,
                    metrics
                );

                flush_metrics = flush_metrics.merge(metrics);

                for sst_info in &ssts_written {
                    flushed_bytes += sst_info.file_size;
                    let pk_range = sst_info
                        .file_metadata
                        .as_ref()
                        .and_then(|meta| extract_primary_key_range(meta, &version.metadata));
                    let dedup_marker_trusted = matches!(self.kind, MemtableWriteKind::Flush(_))
                        && sst_info
                            .file_metadata
                            .as_deref()
                            .is_some_and(has_deduped_sst_marker);
                    file_metas.push(
                        Self::new_file_meta(
                            self.region_id,
                            max_sequence,
                            sst_info,
                            partition_expr.clone(),
                            pk_range,
                            version.options.preserve_row_sequence,
                            dedup_marker_trusted,
                            original_row_sequences.then_some(RowSequenceProvenance::Original),
                        )?
                        .into(),
                    );
                }
                if self.hook.is_some() {
                    all_sst_infos.extend(ssts_written);
                }
            }

            common_telemetry::debug!(
                "Region {} flush {} memtables for {}, num_mem_ranges: {}, num_encoded: {}, num_rows: {}, flush_cost: {:?}, compact_cost: {:?}",
                self.region_id,
                num_sources,
                memtable_id,
                num_mem_ranges,
                num_encoded,
                num_mem_rows,
                flush_start.elapsed(),
                compact_cost,
            );
        }

        Ok(DoFlushMemtablesResult {
            file_metas,
            series_indexes,
            flushed_bytes,
            series_count,
            encoded_part_count,
            flush_metrics,
            sst_infos: all_sst_infos,
            deltas,
        })
    }

    /// Freeze the natural window once per flush, even if queued sources start later.
    #[cfg(feature = "enterprise")]
    fn parquet_flush_context(&self, version: &VersionRef) -> Option<Arc<RemoteWriteContext>> {
        use crate::cache::remote_cache::DEFAULT_BYPASS_QUEUE_CAPACITY;
        use crate::cache::window::align_window_start;
        use crate::compaction::progress::window_seconds;

        if !matches!(self.kind, MemtableWriteKind::Flush(_))
            || version.options.sst_format == Some(FormatType::Narthex)
        {
            return None;
        }
        let cache = self.cache_manager.remote_cache()?.clone();
        let time_window_size = window_seconds(version.compaction_time_window)?;
        let cache_window_start =
            align_window_start(common_time::Timestamp::current_millis(), time_window_size)?;
        Some(Arc::new(RemoteWriteContext {
            cache,
            storage_name: version.options.storage.clone(),
            logical_region_id: self.region_id,
            cache_window_start,
            time_window_size,
            // Allow two default 8 MiB staging reads without growing with user buffer sizes.
            max_pending_bytes: 2 * crate::sst::DEFAULT_WRITE_BUFFER_SIZE.as_bytes() as usize,
            queue_capacity: DEFAULT_BYPASS_QUEUE_CAPACITY,
        }))
    }

    #[allow(clippy::too_many_arguments)]
    async fn flush_flat_mem_ranges(
        &self,
        version: &VersionRef,
        write_opts: &WriteOptions,
        mem_ranges: MemtableRanges,
        state: &CancellableTaskState,
        uncommitted: &UncommittedSsts,
        preserve_encoded_ssts: bool,
        sample_indexes: Option<&IndexBuildInputs>,
        series_cache: Option<&Arc<SeriesIndexCache>>,
        #[cfg(feature = "enterprise")] parquet_write: Option<&Arc<RemoteWriteContext>>,
    ) -> Result<FlushFlatMemResult> {
        let batch_schema = to_flat_sst_arrow_schema(
            &version.metadata,
            &FlatSchemaOptions::from_encoding(version.metadata.primary_key_encoding),
        );
        let field_column_start =
            flat_format::field_column_start(&version.metadata, batch_schema.fields().len());
        let flat_sources = memtable_flat_sources(
            batch_schema,
            mem_ranges,
            &version.metadata,
            &version.options,
            field_column_start,
        )?;
        let file_total = self.file_total();
        let mut tasks = Vec::with_capacity(flat_sources.encoded.len() + flat_sources.sources.len());
        let num_encoded = flat_sources.encoded.len();
        let dedup_mode = (matches!(self.kind, MemtableWriteKind::Flush(_))
            && !version.options.append_mode)
            .then(|| version.options.merge_mode());
        // Opened per write below, so the window is the one the write starts in.
        #[cfg(feature = "enterprise")]
        let narthex_remote_write = self.narthex_remote_write(version);
        for (source, max_sequence) in flat_sources.sources {
            let write_request = self.new_write_request(
                version,
                max_sequence,
                source.with_dedup_mode(dedup_mode),
                sample_indexes.cloned(),
            );
            let narthex = write_request.sst_write_format == crate::sst::FormatType::Narthex;
            let flush_indexes = if narthex {
                FlushIndexes::default()
            } else {
                self.flush_indexes.clone()
            };
            // Flush sources are this region's own memtable rows, so their `__sequence`
            // values are the numbers its allocator assigned. The writer keeps them only
            // when it does not stamp a uniform sequence.
            let original_row_sequences = write_request.keeps_source_row_sequences();
            let access_layer = self.access_layer.clone();
            let write_opts = write_opts.clone();
            let semaphore = self.write_semaphore.clone();
            let uncommitted = uncommitted.clone();
            let write_type = self.kind.write_type();
            let region_id = self.region_id;
            #[cfg(feature = "enterprise")]
            let remote_write = parquet_write.cloned();
            #[cfg(feature = "enterprise")]
            let cancellation = remote_write.as_ref().map(|_| state.cancel_token());
            // A partition change replaces the rows a cached window stands for, so the window is
            // scoped to the routing version the rows are written under.
            let partition_expr_version = version.metadata.partition_expr_version;
            let cache = series_cache.map(|cache| NarthexSeriesCacheOptions {
                cache: cache.clone(),
                owner: region_owner(region_id),
                version: partition_expr_version,
                time_range: None,
            });
            #[cfg(feature = "enterprise")]
            let narthex_remote_write = narthex_remote_write.clone();
            let task = common_runtime::spawn_global(async move {
                let _permit = semaphore.acquire().await.unwrap();
                let mut metrics = Metrics::new(write_type);
                // A cancellation can abort the write after a file exists, so each file is tracked
                // before it is created.
                let context = SstWriteContext {
                    guard: Some(Arc::new(uncommitted.clone())),
                    flush_indexes,
                    #[cfg(feature = "enterprise")]
                    remote_write: if narthex {
                        narthex_remote_write
                            .as_ref()
                            .and_then(NarthexRemoteWrite::open)
                    } else {
                        remote_write
                    },
                    #[cfg(feature = "enterprise")]
                    cancellation,
                    #[cfg(not(feature = "enterprise"))]
                    cancellation: None,
                };
                let (ssts, index, delta) = if narthex {
                    let output = crate::sst::narthex::write_samples(
                        &access_layer,
                        write_request,
                        context,
                        true,
                        cache,
                    )
                    .await?;
                    (output.samples, output.series, output.delta.map(Arc::new))
                } else {
                    (
                        access_layer
                            .write_sst_with_context(
                                write_request,
                                &write_opts,
                                &mut metrics,
                                context,
                            )
                            .await?,
                        None,
                        None,
                    )
                };
                if let Some(index) = &index {
                    uncommitted.track_series_index(index);
                }
                uncommitted.track(&ssts);
                file_total.inc_by(ssts.len() as u64);
                Ok(FlushedSource {
                    max_sequence,
                    ssts,
                    index,
                    delta,
                    metrics,
                    original_row_sequences,
                })
            });
            tasks.push(task);
        }
        let build_index = match self.kind {
            MemtableWriteKind::Flush(reason) => {
                !builds_flush_indexes_async(&self.engine_config.index.build_mode, reason)
            }
            // Tail replay keeps its own path: only explicit async defers its indexes.
            MemtableWriteKind::TailReplay => {
                self.engine_config.index.build_mode != IndexBuildMode::Async
            }
        };
        for (mut encoded, max_sequence) in flat_sources.encoded {
            #[cfg(feature = "enterprise")]
            let context = SstWriteContext {
                remote_write: parquet_write.cloned(),
                cancellation: parquet_write.map(|_| state.cancel_token()),
                ..Default::default()
            };
            let access_layer = self.access_layer.clone();
            let cache_manager = self.cache_manager.clone();
            let region_id = self.region_id;
            let write_buffer_size = write_opts.write_buffer_size;
            let semaphore = self.write_semaphore.clone();
            let uncommitted = uncommitted.clone();
            let write_type = self.kind.write_type();
            let sample_indexes = sample_indexes.cloned();
            let index_build_params =
                (build_index || sample_indexes.is_some()).then(|| EncodedSstIndexBuildParams {
                    metadata: version.metadata.clone(),
                    index_options: self.index_options.clone(),
                    inverted_index_config: self.engine_config.inverted_index.clone(),
                    fulltext_index_config: self.engine_config.fulltext_index.clone(),
                    bloom_filter_index_config: self.engine_config.bloom_filter_index.clone(),
                });
            // A Parquet part is uploaded byte-for-byte, so it keeps the numbers the memtable's
            // encoder wrote. A Narthex part folds rows into sample blocks and has no such column.
            let original_row_sequences = matches!(&encoded.data, EncodedData::Parquet(_));
            // Encoded parts reuse their file IDs across retries. An earlier edit may already
            // reference these files. Otherwise track them before upload in case it is cancelled.
            if !preserve_encoded_ssts {
                match &encoded.data {
                    EncodedData::Parquet(_) => uncommitted.track_before_upload(
                        encoded.sst_info.file_id,
                        index_build_params.is_some(),
                    ),
                    EncodedData::Narthex(_) => {
                        uncommitted.track(std::slice::from_ref(&encoded.sst_info))
                    }
                }
            }
            let metadata = version.metadata.clone();
            let partition_expr_version = version.metadata.partition_expr_version;
            let cache = series_cache.map(|cache| NarthexSeriesCacheOptions {
                cache: cache.clone(),
                owner: region_owner(region_id),
                version: partition_expr_version,
                time_range: Some(encoded.sst_info.time_range),
            });
            #[cfg(feature = "enterprise")]
            let narthex_remote_write = narthex_remote_write.clone();
            let task = common_runtime::spawn_global(async move {
                let _permit = semaphore.acquire().await.unwrap();
                let mut metrics = Metrics::new(write_type);
                let (index, delta) = match &encoded.data {
                    EncodedData::Narthex(part) => {
                        // Both writers capture the same natural window. Each checks its
                        // own final time range, which may differ after series coverage.
                        #[cfg(feature = "enterprise")]
                        let remote_write = narthex_remote_write
                            .as_ref()
                            .and_then(NarthexRemoteWrite::open);
                        #[cfg(feature = "enterprise")]
                        let part_write_through =
                            remote_write.as_deref().map(|ctx| NarthexPartWriteThrough {
                                ctx,
                                file_time_end: encoded.sst_info.time_range.1,
                            });
                        let start = Instant::now();
                        access_layer
                            .put_narthex_part(
                                region_id,
                                part,
                                &cache_manager,
                                preserve_encoded_ssts,
                                #[cfg(feature = "enterprise")]
                                part_write_through,
                            )
                            .await?;
                        metrics.write_batch = start.elapsed();
                        // Both artifacts come from the attempt that uploaded this part, so a
                        // retry reuses that attempt's outputs instead of rebuilding them.
                        let cached = preserve_encoded_ssts
                            .then(|| part.flush_outputs())
                            .flatten();
                        let (index, samples_index, delta) = match cached {
                            Some(outputs) => {
                                // The reused index may already be published, so the record stays
                                // registered for this attempt and drops with the files.
                                uncommitted.track_series_index_record(
                                    part.file_id(),
                                    part.flush_outputs_handle(),
                                );
                                if let Some(series_index) = &outputs.series_index {
                                    uncommitted.track_series_index_record(
                                        series_index.file_id,
                                        part.flush_outputs_handle(),
                                    );
                                }
                                (outputs.series_index, outputs.samples_index, outputs.delta)
                            }
                            None => {
                                let samples_index = match (sample_indexes, index_build_params) {
                                    (Some(inputs), Some(params)) => {
                                        let start = Instant::now();
                                        let output = crate::sst::narthex::build_part_indexes(
                                            &access_layer,
                                            params,
                                            inputs,
                                            RegionFileId::new(region_id, part.file_id()),
                                            part,
                                        )
                                        .await?;
                                        metrics.update_index = start.elapsed();
                                        Some(output)
                                    }
                                    _ => None,
                                };
                                let unit = metadata.time_index_type().unit();
                                let selection = cache
                                    .as_ref()
                                    .map(|cache| cache.selection(unit))
                                    .unwrap_or_else(SeriesSelection::disabled);
                                if let Some(cache) = &cache
                                    && selection.role().is_none()
                                {
                                    crate::metrics::NARTHEX_SERIES_CACHE_FILES_TOTAL
                                        .with_label_values(&[cache.cache.role(), "bypass"])
                                        .inc();
                                }
                                let output = match crate::sst::narthex::write_bulk_series(
                                    &access_layer,
                                    cache_manager.write_cache(),
                                    metadata,
                                    part,
                                    encoded.sst_info.time_range,
                                    &uncommitted,
                                    selection,
                                    #[cfg(feature = "enterprise")]
                                    remote_write.clone(),
                                )
                                .await
                                {
                                    Ok(output) => output,
                                    Err(error) => {
                                        // The attempt discarded its own artifacts, so no record
                                        // of them may survive for a later retry to reuse.
                                        part.clear_flush_outputs();
                                        return Err(error);
                                    }
                                };
                                let delta = output.delta.map(Arc::new);
                                match &output.series {
                                    Some(series_index) => {
                                        uncommitted.track_series_index(series_index);
                                        uncommitted.track_series_index_record(
                                            series_index.file_id,
                                            part.flush_outputs_handle(),
                                        );
                                        uncommitted.track_series_index_record(
                                            part.file_id(),
                                            part.flush_outputs_handle(),
                                        );
                                        part.set_flush_outputs(NarthexFlushOutputs {
                                            series_index: Some(series_index.clone()),
                                            samples_index: samples_index.clone(),
                                            delta: delta.clone(),
                                        });
                                    }
                                    // Every row is covered by a published index: the sidecar is
                                    // still this attempt's artifact, so it stays reusable.
                                    None => match samples_index.as_ref() {
                                        Some(samples_index) => {
                                            uncommitted.track_series_index_record(
                                                part.file_id(),
                                                part.flush_outputs_handle(),
                                            );
                                            part.set_flush_outputs(NarthexFlushOutputs {
                                                series_index: None,
                                                samples_index: Some(samples_index.clone()),
                                                delta: None,
                                            });
                                        }
                                        None => part.clear_flush_outputs(),
                                    },
                                }
                                (output.series, samples_index, delta)
                            }
                        };
                        if let Some(samples_index) = samples_index {
                            encoded.sst_info.index_metadata = samples_index;
                        }
                        (index, delta)
                    }
                    EncodedData::Parquet(data) => {
                        access_layer
                            .put_sst(
                                data,
                                region_id,
                                &mut encoded.sst_info,
                                &cache_manager,
                                write_buffer_size,
                                index_build_params,
                                preserve_encoded_ssts,
                                &mut metrics,
                                #[cfg(feature = "enterprise")]
                                context,
                            )
                            .await?;
                        if !preserve_encoded_ssts {
                            uncommitted.track(std::slice::from_ref(&encoded.sst_info));
                        }
                        (None, None)
                    }
                };
                file_total.inc();
                Ok(FlushedSource {
                    max_sequence,
                    ssts: smallvec![encoded.sst_info],
                    index,
                    delta,
                    metrics,
                    original_row_sequences,
                })
            });
            tasks.push(task);
        }
        let num_sources = tasks.len();
        let abort_handles = tasks
            .iter()
            .map(|task| task.abort_handle())
            .collect::<Vec<_>>();
        let join_all = futures::future::join_all(tasks);
        tokio::pin!(join_all);
        let cancellation = state.cancel_token();
        let results = match tokio::select! {
            biased;
            _ = cancellation.cancelled() => None,
            results = join_all.as_mut() => Some(results),
        } {
            Some(results) => results
                .into_iter()
                .map(|result| result.context(JoinSnafu))
                .collect::<Result<Vec<_>>>()?,
            None => {
                for handle in abort_handles {
                    handle.abort();
                }
                // Wait until every writer observes the abort so cleanup cannot race with a late
                // finalized output.
                let _ = join_all.await;
                return FlushCancelledSnafu.fail();
            }
        };
        Ok(FlushFlatMemResult {
            num_encoded,
            num_sources,
            results,
        })
    }

    #[allow(clippy::too_many_arguments)]
    fn new_file_meta(
        region_id: RegionId,
        max_sequence: u64,
        sst_info: &SstInfo,
        partition_expr: Option<PartitionExpr>,
        primary_key_range: Option<(Bytes, Bytes)>,
        preserve_row_sequence: bool,
        dedup_marker_trusted: bool,
        row_sequence_provenance: Option<RowSequenceProvenance>,
    ) -> Result<FileMeta> {
        let (primary_key_min, primary_key_max) = match primary_key_range {
            Some((min, max)) => (Some(min), Some(max)),
            None => (None, None),
        };
        Ok(FileMeta {
            region_id,
            file_id: sst_info.file_id,
            time_range: sst_info.time_range,
            level: 0,
            file_size: sst_info.file_size,
            max_row_group_uncompressed_size: sst_info.max_row_group_uncompressed_size,
            max_row_group_decoded_size: sst_info.max_row_group_decoded_size,
            available_indexes: sst_info.index_metadata.build_available_indexes(),
            indexes: sst_info.index_metadata.build_indexes()?,
            json_path_set_bloom_columns: sst_info
                .index_metadata
                .build_json_path_set_bloom_columns()?,
            json_path_index_skips: sst_info.index_metadata.json_path_index_skips.clone(),
            index_file_size: sst_info.index_metadata.file_size,
            index_version: 0,
            num_rows: sst_info.num_rows as u64,
            num_row_groups: sst_info.num_row_groups,
            sequence: NonZeroU64::new(max_sequence),
            partition_expr: partition_expr.map(Into::into),
            num_series: sst_info.num_series,
            primary_key_min,
            primary_key_max,
            preserve_row_sequence,
            dedup_marker_trusted,
            row_sequence_provenance,
            copied_row_sequence: None,
            format: sst_info.format.clone(),
        })
    }

    fn new_write_request(
        &self,
        version: &VersionRef,
        max_sequence: u64,
        source: FlatSource,
        index_build_inputs: Option<IndexBuildInputs>,
    ) -> SstWriteRequest {
        let flat_format = version
            .options
            .sst_format
            .map(|f| f == FormatType::Flat)
            .unwrap_or(self.engine_config.default_flat_format);
        SstWriteRequest {
            index_build_inputs,
            op_type: OperationType::Flush,
            metadata: version.metadata.clone(),
            source,
            cache_manager: self.cache_manager.clone(),
            // Sources have disjoint sequence intervals. LastNonNull can still
            // contain Puts and retained delete barriers for the same row.
            max_sequence: (version.options.merge_mode() != MergeMode::LastNonNull)
                .then_some(max_sequence),
            sst_write_format: if version.options.sst_format == Some(FormatType::Narthex) {
                FormatType::Narthex
            } else if flat_format {
                FormatType::Flat
            } else {
                FormatType::PrimaryKey
            },
            preserve_row_sequence: version.options.preserve_row_sequence,
            index_options: self.index_options.clone(),
            index_config: self.engine_config.index.clone(),
            inverted_index_config: self.engine_config.inverted_index.clone(),
            fulltext_index_config: self.engine_config.fulltext_index.clone(),
            bloom_filter_index_config: self.engine_config.bloom_filter_index.clone(),
        }
    }

    /// Returns the histogram that times [Self::write_ssts] for this writer's kind.
    fn write_elapsed(&self) -> Histogram {
        match self.kind {
            MemtableWriteKind::TailReplay => {
                TAIL_REPLAY_ELAPSED.with_label_values(&["write_chunk"])
            }
            MemtableWriteKind::Flush(_) => FLUSH_ELAPSED.with_label_values(&["flush_memtables"]),
        }
    }

    /// Returns the counter of SST bytes this writer writes.
    fn bytes_total(&self) -> &'static IntCounter {
        match self.kind {
            MemtableWriteKind::TailReplay => &TAIL_REPLAY_BYTES_TOTAL,
            MemtableWriteKind::Flush(_) => &FLUSH_BYTES_TOTAL,
        }
    }

    /// Returns the counter of SST files this writer writes.
    fn file_total(&self) -> &'static IntCounter {
        match self.kind {
            MemtableWriteKind::TailReplay => &TAIL_REPLAY_FILE_TOTAL,
            MemtableWriteKind::Flush(_) => &FLUSH_FILE_TOTAL,
        }
    }
}

/// Sample SSTs and series indexes that must be published together.
#[derive(Debug, Default)]
pub(crate) struct FlushedSsts {
    pub(crate) samples: Vec<FileMetaRef>,
    pub(crate) series_indexes: Vec<FileMetaRef>,
    /// Rows of the written indexes, to apply once the manifest edit is published.
    pub(crate) deltas: Vec<Arc<WrittenSeriesDelta>>,
}

impl FlushedSsts {
    pub(crate) fn extend(&mut self, other: Self) {
        self.samples.extend(other.samples);
        self.series_indexes.extend(other.series_indexes);
        self.deltas.extend(other.deltas);
    }
}

// A writer can observe cancellation after select! polls the token but before join_all completes.
fn map_flush_write_error(err: Error) -> Error {
    match err {
        Error::SstWriteCancelled { .. } => FlushCancelledSnafu.build(),
        other => other,
    }
}

struct FlushFlatMemResult {
    num_encoded: usize,
    num_sources: usize,
    results: Vec<Result<FlushedSource>>,
}

struct FlushedSource {
    max_sequence: SequenceNumber,
    ssts: SstInfoArray,
    index: Option<FileMeta>,
    /// Rows the written index claims, applied after the manifest edit is published.
    delta: Option<Arc<WrittenSeriesDelta>>,
    metrics: Metrics,
    original_row_sequences: bool,
}

struct DoFlushMemtablesResult {
    file_metas: Vec<FileMetaRef>,
    series_indexes: Vec<FileMetaRef>,
    deltas: Vec<Arc<WrittenSeriesDelta>>,
    flushed_bytes: u64,
    series_count: usize,
    encoded_part_count: usize,
    flush_metrics: Metrics,
    sst_infos: Vec<SstInfo>,
}

struct FlatSources {
    sources: SmallVec<[(FlatSource, SequenceNumber); 4]>,
    encoded: SmallVec<[(EncodedRange, SequenceNumber); 4]>,
}

/// Builds sequence-disjoint sources and their maximum input sequences.
fn memtable_flat_sources(
    schema: SchemaRef,
    mem_ranges: MemtableRanges,
    metadata: &RegionMetadataRef,
    options: &RegionOptions,
    field_column_start: usize,
) -> Result<FlatSources> {
    let components = group_by_sequence(
        mem_ranges.ranges.into_values().collect(),
        |range: &MemtableRange| {
            let stats = range.stats();
            (stats.min_sequence, stats.max_sequence())
        },
    );
    let mut flat_sources = FlatSources {
        sources: SmallVec::new(),
        encoded: SmallVec::new(),
    };
    let components: Vec<_> = components
        .into_iter()
        .map(|component| {
            let direct = match component.as_slice() {
                [range] => range.encoded().filter(|encoded| match &encoded.data {
                    EncodedData::Parquet(_) => options.sst_format != Some(FormatType::Narthex),
                    // Schema-changing ALTER flushes before replacing the memtables. Tail
                    // replay builds and flushes each chunk with one metadata snapshot.
                    EncodedData::Narthex(_) => options.sst_format == Some(FormatType::Narthex),
                }),
                _ => None,
            };
            (component, direct)
        })
        .collect();
    let mut rows_remaining = components
        .iter()
        .filter(|(_, direct)| direct.is_none())
        .flat_map(|(component, _)| component.iter())
        .map(MemtableRange::num_rows)
        .sum::<usize>();
    let mut pending = Vec::new();
    let mut pending_rows = 0;
    for (component, direct) in components {
        if let Some(encoded) = direct {
            if !pending.is_empty() {
                flat_sources.sources.push(build_flush_source(
                    &schema,
                    std::mem::take(&mut pending),
                    metadata,
                    options,
                    field_column_start,
                )?);
                pending_rows = 0;
            }
            flat_sources
                .encoded
                .push((encoded, component[0].stats().max_sequence()));
            continue;
        }
        let component_rows = component.iter().map(MemtableRange::num_rows).sum::<usize>();
        pending_rows += component_rows;
        rows_remaining -= component_rows;
        pending.extend(component);
        // Only split between disjoint components, retaining the existing
        // minimum-size rule for the final source.
        if pending_rows >= *ENCODE_ROW_THRESHOLD
            && (rows_remaining == 0 || rows_remaining >= DEFAULT_ROW_GROUP_SIZE)
        {
            flat_sources.sources.push(build_flush_source(
                &schema,
                std::mem::take(&mut pending),
                metadata,
                options,
                field_column_start,
            )?);
            pending_rows = 0;
        }
    }
    if !pending.is_empty() {
        flat_sources.sources.push(build_flush_source(
            &schema,
            pending,
            metadata,
            options,
            field_column_start,
        )?);
    }
    Ok(flat_sources)
}

/// Builds one sequence-contiguous source, decoding encoded ranges if their
/// intervals overlap other ranges. JSON2 layouts are reconciled for this group.
fn build_flush_source(
    schema: &SchemaRef,
    ranges: Vec<MemtableRange>,
    metadata: &RegionMetadataRef,
    options: &RegionOptions,
    field_column_start: usize,
) -> Result<(FlatSource, SequenceNumber)> {
    let max_sequence = ranges
        .iter()
        .map(|range| range.stats().max_sequence())
        .max()
        .unwrap_or(0);
    if let [range] = ranges.as_slice() {
        // A single range needs no layout reconciliation, including legacy JSON2.
        let schema = range
            .record_batch_schema_hint()
            .unwrap_or_else(|| schema.clone());
        let iter = maybe_dedup_one(
            options.append_mode,
            options.merge_mode(),
            field_column_start,
            range.build_record_batch_iter(None, None)?,
        );
        return Ok((FlatSource::new_iter(schema, iter), max_sequence));
    }
    // Encoded ranges are decoded before merging, so their decoded size sizes the batches.
    let batch_size = crate::batch_size::estimate_batch_size(ranges.iter().map(|range| {
        let stats = range.stats();
        (stats.num_rows() as u64, stats.decoded_bytes() as u64)
    }));
    let schemas = ranges
        .iter()
        .map(|range| {
            (
                range
                    .record_batch_schema_hint()
                    .unwrap_or_else(|| schema.clone()),
                range.num_rows() as u64,
            )
        })
        .collect::<Vec<_>>();
    let plans = Arc::new(collect_json2_rewrite_plans(metadata, &schemas)?);
    let schema = rewrite_json2_schema(
        schemas.first().map(|(schema, _)| schema).unwrap_or(schema),
        &plans,
    );
    let mut iters = Vec::with_capacity(ranges.len());
    for range in ranges {
        if let Some(actual) = range.record_batch_schema_hint() {
            let actual = rewrite_json2_schema(&actual, &plans);
            ensure!(
                actual == schema,
                UnexpectedSnafu {
                    reason: format!(
                        "Different schemas found in a MemtableRanges, expected: {}, actual: {}",
                        schema, actual
                    ),
                }
            );
        }
        let iter = range.build_record_batch_iter(None, None)?;
        let iter: BoxedRecordBatchIterator = if plans.is_empty() {
            iter
        } else {
            let plans = plans.clone();
            Box::new(iter.map(move |batch| rewrite_json2_batch(batch?, &plans)))
        };
        iters.push(iter);
    }
    let iter = merge_and_dedup_with_batch_size(
        &schema,
        options.append_mode,
        options.merge_mode(),
        field_column_start,
        iters,
        batch_size,
    )?;
    Ok((FlatSource::new_iter(schema, iter), max_sequence))
}

/// Merges multiple record batch iterators and applies deduplication based on the specified mode.
///
/// This function is used during the flush process to combine data from multiple memtable ranges
/// into a single stream while handling duplicate records according to the configured merge strategy.
///
/// # Arguments
///
/// * `schema` - The Arrow schema reference that defines the structure of the record batches
/// * `append_mode` - When true, no deduplication is performed and all records are preserved.
///                  This is used for append-only workloads where duplicate handling is not required.
/// * `merge_mode` - The strategy used for deduplication when not in append mode:
///   - `MergeMode::LastRow`: Keeps the last record for each primary key
///   - `MergeMode::LastNonNull`: Keeps the last non-null values for each field
/// * `field_column_start` - The starting column index for fields in the record batch.
///                          Used when `MergeMode::LastNonNull` to identify which columns
///                          contain field values versus primary key columns.
/// * `input_iters` - A vector of record batch iterators to be merged and deduplicated
///
/// # Returns
///
/// Returns a boxed record batch iterator that yields the merged and potentially deduplicated
/// record batches.
///
/// # Behavior
///
/// 1. Creates a `FlatMergeIterator` to merge all input iterators in sorted order based on
///    primary key and timestamp
/// 2. If `append_mode` is true, returns the merge iterator directly without deduplication
/// 3. If `append_mode` is false, wraps the merge iterator with a `FlatDedupIterator` that
///    applies the specified merge mode:
///    - `LastRow`: Removes duplicate rows, keeping only the last one
///    - `LastNonNull`: Folds fields between delete markers, retaining every marker
///
/// # Examples
///
/// ```ignore
/// let merged_iter = merge_and_dedup(
///     &schema,
///     false,  // not append mode, apply dedup
///     MergeMode::LastRow,
///     2,  // fields start at column 2 after primary key columns
///     vec![iter1, iter2, iter3],
/// )?;
/// ```
pub fn merge_and_dedup(
    schema: &SchemaRef,
    append_mode: bool,
    merge_mode: MergeMode,
    field_column_start: usize,
    input_iters: Vec<BoxedRecordBatchIterator>,
) -> Result<BoxedRecordBatchIterator> {
    merge_and_dedup_with_batch_size(
        schema,
        append_mode,
        merge_mode,
        field_column_start,
        input_iters,
        DEFAULT_READ_BATCH_SIZE,
    )
}

/// Merges and optionally deduplicates record batch iterators with an explicit output batch size.
///
/// `batch_size` controls the target number of rows in batches assembled by the merge iterator and
/// is clamped to at least one. The other arguments have the same meaning as in
/// [`merge_and_dedup`].
pub fn merge_and_dedup_with_batch_size(
    schema: &SchemaRef,
    append_mode: bool,
    merge_mode: MergeMode,
    field_column_start: usize,
    input_iters: Vec<BoxedRecordBatchIterator>,
    batch_size: usize,
) -> Result<BoxedRecordBatchIterator> {
    let batch_size = batch_size.max(1);
    let merge_iter = FlatMergeIterator::new(schema.clone(), input_iters, batch_size)?;
    let maybe_dedup = if append_mode {
        // No dedup in append mode
        Box::new(merge_iter) as _
    } else {
        // Dedup according to merge mode.
        match merge_mode {
            MergeMode::LastRow => {
                Box::new(FlatDedupIterator::new(merge_iter, FlatLastRow::new(false))) as _
            }
            MergeMode::LastNonNull => Box::new(FlatDedupIterator::new(
                merge_iter,
                FlatLastNonNull::new(field_column_start, false),
            )) as _,
        }
    };
    Ok(maybe_dedup)
}

pub fn maybe_dedup_one(
    append_mode: bool,
    merge_mode: MergeMode,
    field_column_start: usize,
    input_iter: BoxedRecordBatchIterator,
) -> BoxedRecordBatchIterator {
    if append_mode {
        // No dedup in append mode
        input_iter
    } else {
        // Dedup according to merge mode.
        match merge_mode {
            MergeMode::LastRow => {
                Box::new(FlatDedupIterator::new(input_iter, FlatLastRow::new(false)))
            }
            MergeMode::LastNonNull => Box::new(FlatDedupIterator::new(
                input_iter,
                FlatLastNonNull::new(field_column_start, false),
            )),
        }
    }
}

/// Manages background flushes of a worker.
pub(crate) struct FlushScheduler {
    /// Tracks regions need to flush.
    region_status: HashMap<RegionId, FlushStatus>,
    /// Background job scheduler.
    scheduler: SchedulerRef,
}

impl FlushScheduler {
    /// Creates a new flush scheduler.
    pub(crate) fn new(scheduler: SchedulerRef) -> FlushScheduler {
        FlushScheduler {
            region_status: HashMap::new(),
            scheduler,
        }
    }

    /// Returns true if the region already requested flush.
    pub(crate) fn is_flush_requested(&self, region_id: RegionId) -> bool {
        self.region_status.contains_key(&region_id)
    }

    fn schedule_flush_task(
        &mut self,
        version_control: &VersionControlRef,
        mut task: RegionFlushTask,
    ) -> Result<CancellableTaskState> {
        let region_id = task.region_id;

        // If current region doesn't have flush status, we can flush the region directly.
        if let Err(e) = version_control.freeze_mutable() {
            error!(e; "Failed to freeze the mutable memtable for region {}", region_id);
            task.on_failure(Arc::new(RegionBusySnafu { region_id }.build()));

            return Err(e);
        }
        // Submit a flush job.
        let state = CancellableTaskState::new();
        let (job, waiters) = task.into_flush_job(version_control, state.clone());
        if let Err(e) = self.scheduler.schedule(job) {
            error!(e; "Failed to schedule flush job for region {}", region_id);
            waiters.on_failure(Arc::new(RegionBusySnafu { region_id }.build()));

            return Err(e);
        }
        Ok(state)
    }

    /// Schedules a flush `task` for specific `region`.
    pub(crate) fn schedule_flush(
        &mut self,
        region_id: RegionId,
        version_control: &VersionControlRef,
        mut task: RegionFlushTask,
    ) -> Result<()> {
        debug_assert_eq!(region_id, task.region_id);

        let version = version_control.current().version;
        if version.memtables.is_empty() {
            debug_assert!(!self.region_status.contains_key(&region_id));
            // The region has nothing to flush.
            task.on_success();
            return Ok(());
        }

        // Don't increase the counter if a region has nothing to flush.
        FLUSH_REQUESTS_TOTAL
            .with_label_values(&[task.reason.as_str()])
            .inc();

        // If current region has flush status, merge the task.
        if let Some(flush_status) = self.region_status.get_mut(&region_id) {
            if flush_status.drop_pending || flush_status.has_pending_lifecycle_ddl() {
                task.on_failure(Arc::new(FlushCancelledSnafu.build()));
                return Ok(());
            }
            // Checks whether we can flush the region now.
            debug!("Merging flush task for region {}", region_id);
            flush_status.merge_task(task);
            return Ok(());
        }

        let reason = task.reason;
        let state = self.schedule_flush_task(version_control, task)?;

        // Add this region to status map.
        let _ = self.region_status.insert(
            region_id,
            FlushStatus::new(region_id, version_control.clone(), state, reason),
        );

        Ok(())
    }

    /// Notifies the scheduler that the flush job is finished.
    ///
    /// Returns all pending requests if the region doesn't need to flush again.
    pub(crate) fn on_flush_success(
        &mut self,
        region_id: RegionId,
    ) -> Option<(
        Vec<DdlWaiter>,
        Vec<SenderWriteRequest>,
        Vec<SenderBulkRequest>,
    )> {
        let flush_status = self.region_status.get_mut(&region_id)?;
        // If region doesn't have any pending flush task, we need to remove it from the status.
        if flush_status.pending_task.is_none() {
            // The region doesn't have any pending flush task.
            // Safety: The flush status must exist.
            debug!(
                "Region {} doesn't have any pending flush task, removing it from the status",
                region_id
            );
            let flush_status = self.region_status.remove(&region_id).unwrap();
            return Some((
                flush_status.ddl_waiters,
                flush_status.pending_writes,
                flush_status.pending_bulk_writes,
            ));
        }

        // If region has pending task, but has nothing to flush, we need to remove it from the status.
        let version_data = flush_status.version_control.current();
        if version_data.version.memtables.is_empty() {
            // The region has nothing to flush, we also need to remove it from the status.
            // Safety: The pending task is not None.
            let task = flush_status.pending_task.take().unwrap();
            // The region has nothing to flush. We can notify pending task.
            task.on_success();
            debug!(
                "Region {} has nothing to flush, removing it from the status",
                region_id
            );
            // Safety: The flush status must exist.
            let flush_status = self.region_status.remove(&region_id).unwrap();
            return Some((
                flush_status.ddl_waiters,
                flush_status.pending_writes,
                flush_status.pending_bulk_writes,
            ));
        }

        // If region has pending task and has something to flush, we need to schedule it.
        debug!("Scheduling pending flush task for region {}", region_id);
        // Safety: The flush status must exist.
        let task = flush_status.pending_task.take().unwrap();
        let version_control = flush_status.version_control.clone();
        match self.schedule_flush_task(&version_control, task) {
            Ok(state) => {
                self.region_status.get_mut(&region_id).unwrap().state = state;
            }
            Err(err) => {
                error!(
                    err;
                    "Flush succeeded for region {region_id}, but failed to schedule next flush for it."
                );
                let flush_status = self.region_status.remove(&region_id).unwrap();
                flush_status.fail_all(Arc::new(RegionBusySnafu { region_id }.build()));
                return None;
            }
        }
        // We can flush the region again, keep it in the region status.
        None
    }

    /// Notifies the scheduler that the flush job failed.
    ///
    /// Returns waiters that must revalidate their operation after a cancellation.
    pub(crate) fn on_flush_failed(
        &mut self,
        region_id: RegionId,
        err: Arc<Error>,
    ) -> Vec<DdlWaiter> {
        if matches!(err.as_ref(), Error::FlushCancelled { .. }) {
            info!("Region {} flush was cancelled", region_id);
        } else {
            error!(err; "Region {} failed to flush, cancel all pending tasks", region_id);
            FLUSH_FAILURE_TOTAL.inc();
        }

        // Remove this region.
        let Some(flush_status) = self.region_status.remove(&region_id) else {
            return Vec::new();
        };

        flush_status.on_failure(err)
    }

    /// A drop stays with the worker while this flush crosses its terminal boundary.
    pub(crate) fn cancel_for_drop(&mut self, region_id: RegionId) -> bool {
        let Some(status) = self.region_status.get_mut(&region_id) else {
            return false;
        };
        if status.drop_pending {
            return false;
        }
        status.drop_pending = true;
        status.state.request_cancel();
        if let Some(mut task) = status.pending_task.take() {
            task.on_failure(Arc::new(FlushCancelledSnafu.build()));
        }
        true
    }

    /// Notifies the scheduler that the region is dropped.
    pub(crate) fn on_region_dropped(&mut self, region_id: RegionId) {
        self.remove_region_on_failure(
            region_id,
            Arc::new(RegionDroppedSnafu { region_id }.build()),
        );
    }

    /// Notifies the scheduler that the region is closed.
    pub(crate) fn on_region_closed(&mut self, region_id: RegionId) {
        let Some(flush_status) = self.region_status.remove(&region_id) else {
            return;
        };

        flush_status.on_region_closed(Arc::new(RegionClosedSnafu { region_id }.build()));
    }

    /// Notifies the scheduler that the region is truncated.
    pub(crate) fn on_region_truncated(&mut self, region_id: RegionId) {
        self.remove_region_on_failure(
            region_id,
            Arc::new(RegionTruncatedSnafu { region_id }.build()),
        );
    }

    fn remove_region_on_failure(&mut self, region_id: RegionId, err: Arc<Error>) {
        // Remove this region.
        let Some(flush_status) = self.region_status.remove(&region_id) else {
            return;
        };

        // Notifies all pending tasks.
        flush_status.fail_all(err);
    }

    /// Truncate cancels the flush. Other DDLs wait for it to complete.
    pub(crate) fn add_ddl_waiter(&mut self, waiter: DdlWaiter) {
        let Some(status) = self.region_status.get_mut(&waiter.region_id) else {
            waiter.resume();
            return;
        };
        if waiter.cancels_flush() {
            status.state.request_cancel();
        }
        status.ddl_waiters.push(waiter);
    }

    /// Add write request to pending queue.
    ///
    /// # Panics
    /// Panics if region didn't request flush.
    pub(crate) fn add_write_request_to_pending(&mut self, request: SenderWriteRequest) {
        let status = self
            .region_status
            .get_mut(&request.request.region_id)
            .unwrap();
        status.pending_writes.push(request);
    }

    /// Add bulk write request to pending queue.
    ///
    /// # Panics
    /// Panics if region didn't request flush.
    pub(crate) fn add_bulk_request_to_pending(&mut self, request: SenderBulkRequest) {
        let status = self.region_status.get_mut(&request.region_id).unwrap();
        status.pending_bulk_writes.push(request);
    }

    /// Returns true if the region has a close-time flush.
    pub(crate) fn has_close_time_flush(&self, region_id: RegionId) -> bool {
        self.region_status
            .get(&region_id)
            .is_some_and(|status| status.closing)
    }

    /// Returns true if the region has pending DDLs or a close-time flush.
    pub(crate) fn has_ddl_waiters(&self, region_id: RegionId) -> bool {
        self.region_status
            .get(&region_id)
            .map(|status| !status.ddl_waiters.is_empty() || status.closing)
            .unwrap_or(false)
    }
}

impl Drop for FlushScheduler {
    fn drop(&mut self) {
        for (region_id, flush_status) in self.region_status.drain() {
            // We are shutting down so notify all pending tasks.
            flush_status.fail_all(Arc::new(RegionClosedSnafu { region_id }.build()));
        }
    }
}

/// Flush status of a region scheduled by the [FlushScheduler].
///
/// Tracks running and pending flush tasks and all pending requests of a region.
struct FlushStatus {
    /// Current region.
    region_id: RegionId,
    /// Version control of the region.
    version_control: VersionControlRef,
    /// Cancellation state of the running flush.
    state: CancellableTaskState,
    /// Task waiting for next flush.
    pending_task: Option<RegionFlushTask>,
    /// Whether a pending drop prevents another flush.
    drop_pending: bool,
    /// Whether a close-time flush is in progress or pending.
    closing: bool,
    /// Reply handles for worker requests that depend on this flush.
    ddl_waiters: Vec<DdlWaiter>,
    /// Requests waiting to write after altering the region.
    pending_writes: Vec<SenderWriteRequest>,
    /// Bulk requests waiting to write after altering the region.
    pending_bulk_writes: Vec<SenderBulkRequest>,
}

impl FlushStatus {
    fn new(
        region_id: RegionId,
        version_control: VersionControlRef,
        state: CancellableTaskState,
        reason: FlushReason,
    ) -> FlushStatus {
        FlushStatus {
            region_id,
            version_control,
            state,
            pending_task: None,
            drop_pending: false,
            closing: reason == FlushReason::Closing,
            ddl_waiters: Vec::new(),
            pending_writes: Vec::new(),
            pending_bulk_writes: Vec::new(),
        }
    }

    /// Merges the task to pending task.
    fn merge_task(&mut self, mut task: RegionFlushTask) {
        let closing = self.closing || task.reason == FlushReason::Closing;
        if closing {
            self.closing = true;
            task.set_reason(FlushReason::Closing);
        }
        if let Some(pending) = &mut self.pending_task {
            pending.merge(task);
            if closing {
                pending.set_reason(FlushReason::Closing);
            }
        } else {
            self.pending_task = Some(task);
        }
    }

    fn has_pending_lifecycle_ddl(&self) -> bool {
        self.ddl_waiters.iter().any(DdlWaiter::cancels_flush)
    }

    /// A drop cancelling the flush must not fail earlier operations before the marker is written.
    fn on_failure(self, err: Arc<Error>) -> Vec<DdlWaiter> {
        if let Some(mut task) = self.pending_task {
            task.on_failure(err.clone());
        }
        let cancelled_by_drop =
            self.drop_pending && matches!(err.as_ref(), Error::FlushCancelled { .. });
        let mut lifecycle_ddls = Vec::new();
        for ddl in self.ddl_waiters {
            if ddl.resume_after_flush_failure(cancelled_by_drop) {
                lifecycle_ddls.push(ddl);
            } else {
                ddl.sender.send(Err(err.clone()).context(FlushRegionSnafu {
                    region_id: self.region_id,
                }));
            }
        }
        for write_req in self.pending_writes {
            write_req
                .sender
                .send(Err(err.clone()).context(FlushRegionSnafu {
                    region_id: self.region_id,
                }));
        }
        for bulk_req in self.pending_bulk_writes {
            bulk_req
                .sender
                .send(Err(err.clone()).context(FlushRegionSnafu {
                    region_id: self.region_id,
                }));
        }
        lifecycle_ddls
    }

    fn fail_all(self, err: Arc<Error>) {
        let region_id = self.region_id;
        let ddls = self.on_failure(err.clone());
        for ddl in ddls {
            ddl.sender
                .send(Err(err.clone()).context(FlushRegionSnafu { region_id }));
        }
    }

    fn on_region_closed(self, err: Arc<Error>) {
        if let Some(mut task) = self.pending_task {
            task.on_failure(err.clone());
        }

        for ddl in self.ddl_waiters {
            if ddl.succeeds_on_close() {
                ddl.sender.send(Ok(0));
            } else {
                ddl.sender.send(Err(err.clone()).context(FlushRegionSnafu {
                    region_id: self.region_id,
                }));
            }
        }

        for write_req in self.pending_writes {
            write_req
                .sender
                .send(Err(err.clone()).context(FlushRegionSnafu {
                    region_id: self.region_id,
                }));
        }
        for bulk_req in self.pending_bulk_writes {
            bulk_req
                .sender
                .send(Err(err.clone()).context(FlushRegionSnafu {
                    region_id: self.region_id,
                }));
        }
    }
}

#[cfg(test)]
mod tests {
    use api::v1::{OpType, Rows};
    use common_base::readable_size::ReadableSize;
    use common_error::ext::{ErrorExt, RetryHint};
    use common_error::status_code::StatusCode;
    use common_test_util::temp_dir::create_temp_dir;
    use datatypes::arrow::datatypes::Schema;
    use datatypes::arrow::record_batch::RecordBatch;
    use mito_codec::row_converter::build_primary_key_codec;
    use object_store::layers::mock::{
        Buffer, Delete, Deleter, Error as MockError, ErrorKind, Metadata, MockLayer,
        MockLayerBuilder, OpDelete, Result as MockResult, Write, Writer,
    };
    use object_store::services::Memory;
    use object_store::{ATOMIC_WRITE_DIR, ObjectStore};
    use store_api::region_request::PathType;
    use store_api::storage::FileId;
    use tokio::sync::oneshot;

    use super::*;
    use crate::access_layer::{AccessLayer, new_fs_cache_store};
    use crate::cache::CacheManager;
    use crate::cache::write_cache::{WriteCache, WriteCacheUploadStoreWrapper};
    use crate::error::InvalidSchedulerStateSnafu;
    use crate::memtable::bulk::part::BulkPartConverter;
    use crate::memtable::time_series::TimeSeriesMemtableBuilder;
    use crate::memtable::{
        IterBuilder, Memtable, MemtableRange, MemtableRangeContext, MemtableStats, RangesOptions,
    };
    use crate::request::{DdlWaitKind, WriteRequest};
    use crate::schedule::scheduler::Scheduler;
    use crate::sst::{FlatSchemaOptions, to_flat_sst_arrow_schema};
    use crate::test_util::memtable_util::{build_key_values_with_ts_seq_values, metadata_for_test};
    use crate::test_util::scheduler_util::{SchedulerEnv, VecScheduler};
    use crate::test_util::version_util::{VersionControlBuilder, write_rows_to_version};

    #[cfg(feature = "enterprise")]
    use crate::cache::remote_cache::RemoteCacheRef;
    #[cfg(feature = "enterprise")]
    use crate::cache::test_util::InMemoryRemoteCache;
    #[cfg(feature = "enterprise")]
    use crate::engine::MitoEngine;
    #[cfg(feature = "enterprise")]
    use crate::memtable::time_partition::TimePartitions;
    #[cfg(feature = "enterprise")]
    use crate::region::MitoRegionRef;
    #[cfg(feature = "enterprise")]
    use crate::region::version::VersionBuilder;
    #[cfg(feature = "enterprise")]
    use crate::test_util::memtable_util::EmptyMemtableBuilder;
    #[cfg(feature = "enterprise")]
    use crate::test_util::sst_util::new_sparse_primary_key;
    #[cfg(feature = "enterprise")]
    use crate::test_util::{TestEnv, sparse_metric_create_request, sparse_metric_put};
    #[cfg(feature = "enterprise")]
    use store_api::region_engine::RegionEngine;
    #[cfg(feature = "enterprise")]
    use store_api::region_request::RegionRequest;

    #[test]
    fn test_builds_flush_indexes_async_by_mode_and_reason() {
        use crate::config::IndexBuildMode;

        for reason in [
            FlushReason::Manual,
            FlushReason::RegionMigration,
            FlushReason::Periodically,
        ] {
            assert!(!builds_flush_indexes_async(&IndexBuildMode::Sync, reason));
            assert!(builds_flush_indexes_async(&IndexBuildMode::Async, reason));
            assert!(builds_flush_indexes_async(&IndexBuildMode::Auto, reason));
        }
        for reason in [
            FlushReason::Closing,
            FlushReason::Downgrading,
            FlushReason::EnterStaging,
        ] {
            assert_eq!(FlushReason::Manual.merge(reason), reason);
            assert_eq!(reason.merge(FlushReason::Manual), reason);
            assert!(!builds_flush_indexes_async(&IndexBuildMode::Sync, reason));
            // Explicit async keeps its behavior.
            assert!(builds_flush_indexes_async(&IndexBuildMode::Async, reason));
            assert!(!builds_flush_indexes_async(&IndexBuildMode::Auto, reason));
        }
    }

    #[tokio::test]
    async fn test_merge_flush_task_keeps_lifecycle_reason() {
        let env = SchedulerEnv::new().await;
        let (tx, _rx) = mpsc::channel(4);
        let builder = VersionControlBuilder::new();
        let region_id = builder.region_id();
        let version_control = Arc::new(builder.build());
        let version_data = version_control.current();
        let manifest_ctx = env
            .mock_manifest_context(version_data.version.metadata.clone())
            .await;

        // A closing task merged into a pending ordinary task must remain closing
        // so flat, encoded and worker index scheduling all stay synchronous.
        let mut pending = new_test_flush_task(
            &env,
            region_id,
            FlushReason::Manual,
            tx.clone(),
            manifest_ctx.clone(),
        );
        pending.merge(new_test_flush_task(
            &env,
            region_id,
            FlushReason::Closing,
            tx.clone(),
            manifest_ctx.clone(),
        ));
        assert_eq!(pending.reason, FlushReason::Closing);
        assert!(matches!(
            pending.sst_writer.kind,
            MemtableWriteKind::Flush(FlushReason::Closing)
        ));

        let mut status = FlushStatus {
            region_id,
            version_control: version_control.clone(),
            state: CancellableTaskState::new(),
            pending_task: Some(new_test_flush_task(
                &env,
                region_id,
                FlushReason::Manual,
                tx.clone(),
                manifest_ctx.clone(),
            )),
            drop_pending: false,
            closing: false,
            ddl_waiters: Vec::new(),
            pending_writes: Vec::new(),
            pending_bulk_writes: Vec::new(),
        };
        status.merge_task(new_test_flush_task(
            &env,
            region_id,
            FlushReason::Closing,
            tx.clone(),
            manifest_ctx.clone(),
        ));
        assert!(status.closing);
        let pending = status.pending_task.expect("pending flush task");
        assert_eq!(pending.reason, FlushReason::Closing);
        assert!(matches!(
            pending.sst_writer.kind,
            MemtableWriteKind::Flush(FlushReason::Closing)
        ));

        // A closing flag that already owns the region also makes a merged ordinary
        // task closing instead of keeping a reason that would build indexes async.
        let mut closing_status = FlushStatus {
            region_id,
            version_control,
            state: CancellableTaskState::new(),
            pending_task: None,
            drop_pending: false,
            closing: true,
            ddl_waiters: Vec::new(),
            pending_writes: Vec::new(),
            pending_bulk_writes: Vec::new(),
        };
        closing_status.merge_task(new_test_flush_task(
            &env,
            region_id,
            FlushReason::Manual,
            tx.clone(),
            manifest_ctx.clone(),
        ));
        let pending = closing_status
            .pending_task
            .expect("pending flush task while closing");
        assert_eq!(pending.reason, FlushReason::Closing);
        assert!(matches!(
            pending.sst_writer.kind,
            MemtableWriteKind::Flush(FlushReason::Closing)
        ));

        // A downgrading task also survives a merge with an ordinary pending task.
        let mut pending = new_test_flush_task(
            &env,
            region_id,
            FlushReason::Manual,
            tx.clone(),
            manifest_ctx.clone(),
        );
        pending.merge(new_test_flush_task(
            &env,
            region_id,
            FlushReason::Downgrading,
            tx,
            manifest_ctx,
        ));
        assert_eq!(pending.reason, FlushReason::Downgrading);
        assert!(matches!(
            pending.sst_writer.kind,
            MemtableWriteKind::Flush(FlushReason::Downgrading)
        ));
    }

    struct FailingScheduler;

    #[async_trait::async_trait]
    impl Scheduler for FailingScheduler {
        fn schedule(&self, _job: Job) -> Result<()> {
            InvalidSchedulerStateSnafu.fail()
        }

        async fn stop(&self, _await_termination: bool) -> Result<()> {
            Ok(())
        }
    }

    fn new_test_flush_task(
        env: &SchedulerEnv,
        region_id: RegionId,
        reason: FlushReason,
        request_sender: mpsc::Sender<WorkerRequestWithTime>,
        manifest_ctx: ManifestContextRef,
    ) -> RegionFlushTask {
        RegionFlushTask {
            region_id,
            reason,
            senders: Vec::new(),
            request_sender,
            listener: WorkerListener::default(),
            manifest_ctx,
            sst_writer: new_test_sst_writer(
                env,
                region_id,
                reason,
                Arc::new(CacheManager::default()),
            ),
            durability_barrier: DurabilityBarrier::noop(),
        }
    }

    fn new_test_sst_writer(
        env: &SchedulerEnv,
        region_id: RegionId,
        reason: FlushReason,
        cache_manager: CacheManagerRef,
    ) -> MemtableSstWriter {
        MemtableSstWriter {
            region_id,
            kind: MemtableWriteKind::Flush(reason),
            access_layer: env.access_layer.clone(),
            engine_config: Arc::new(MitoConfig::default()),
            row_group_size: None,
            cache_manager,
            hook: None,
            index_provider: None,
            index_options: IndexOptions::default(),
            flush_indexes: FlushIndexes::default(),
            write_semaphore: Arc::new(Semaphore::new(2)),
            partition_expr: None,
            series_cache: None,
            schema_metadata_manager: None,
        }
    }

    fn new_test_bulk_request(
        region_id: RegionId,
    ) -> (
        SenderBulkRequest,
        oneshot::Receiver<Result<store_api::region_request::AffectedRows>>,
    ) {
        let metadata = metadata_for_test();
        let schema = to_flat_sst_arrow_schema(
            &metadata,
            &FlatSchemaOptions::from_encoding(metadata.primary_key_encoding),
        );
        let pk_codec = build_primary_key_codec(&metadata);
        let mut converter = BulkPartConverter::new(&metadata, schema, 16, pk_codec, true);
        let kvs = build_key_values_with_ts_seq_values(
            &metadata,
            "bulk_key".to_string(),
            1,
            std::iter::once(1000i64),
            std::iter::once(Some(1.0f64)),
            1,
        );
        converter.append_key_values(&kvs).unwrap();
        let (sender, receiver) = oneshot::channel();

        (
            SenderBulkRequest {
                skip_wal: false,
                sender: OptionOutputTx::from(sender),
                region_id,
                request: converter.convert().unwrap(),
                region_metadata: Some(metadata),
                partition_expr_version: None,
            },
            receiver,
        )
    }

    fn new_test_write_request(
        region_id: RegionId,
    ) -> (
        SenderWriteRequest,
        oneshot::Receiver<Result<store_api::region_request::AffectedRows>>,
    ) {
        let (sender, receiver) = oneshot::channel();
        let request = WriteRequest::new(region_id, OpType::Put, Rows::default(), None).unwrap();
        (
            SenderWriteRequest {
                sender: OptionOutputTx::from(sender),
                request,
            },
            receiver,
        )
    }

    #[test]
    fn test_release_mem_wakes_workers_only_when_writes_may_stall() {
        let (sender, mut receiver) = watch::channel(());
        let manager = WriteBufferManagerImpl::new(100).with_notifier(sender);
        manager.reserve_mem(60);
        manager.release_mem(10);
        assert!(!receiver.has_changed().unwrap());

        manager.reserve_mem(50);
        assert!(manager.should_stall());
        manager.release_mem(10);
        assert!(receiver.has_changed().unwrap());
        receiver.mark_unchanged();

        // Freeing a dropped memtable always wakes the workers.
        manager.free_mem(10);
        assert!(receiver.has_changed().unwrap());
    }

    #[test]
    fn test_get_mutable_limit() {
        assert_eq!(4, WriteBufferManagerImpl::get_mutable_limit(8));
        assert_eq!(5, WriteBufferManagerImpl::get_mutable_limit(10));
        assert_eq!(32, WriteBufferManagerImpl::get_mutable_limit(64));
        assert_eq!(0, WriteBufferManagerImpl::get_mutable_limit(0));
    }

    #[test]
    fn test_over_mutable_limit() {
        // Mutable limit is 500.
        let manager = WriteBufferManagerImpl::new(1000);
        manager.reserve_mem(400);
        assert!(!manager.should_flush_engine());
        assert!(!manager.should_stall());

        // More than mutable limit.
        manager.reserve_mem(400);
        assert!(manager.should_flush_engine());

        // Freezes mutable.
        manager.schedule_free_mem(400);
        assert!(!manager.should_flush_engine());
        assert_eq!(800, manager.memory_used.load(Ordering::Relaxed));
        assert_eq!(400, manager.memory_active.load(Ordering::Relaxed));

        // Releases immutable.
        manager.free_mem(400);
        assert_eq!(400, manager.memory_used.load(Ordering::Relaxed));
        assert_eq!(400, manager.memory_active.load(Ordering::Relaxed));
    }

    #[test]
    fn test_over_global() {
        // Mutable limit is 500.
        let manager = WriteBufferManagerImpl::new(1000);
        manager.reserve_mem(1100);
        assert!(manager.should_stall());
        // Global usage is still 1100.
        manager.schedule_free_mem(200);
        assert!(manager.should_flush_engine());
        assert!(manager.should_stall());

        // More than global limit, mutable (1100-200-450=450) is less than mutable limit (< 500).
        manager.schedule_free_mem(450);
        assert!(manager.should_flush_engine());
        assert!(manager.should_stall());

        // Now mutable is enough.
        manager.reserve_mem(50);
        assert!(manager.should_flush_engine());
        manager.reserve_mem(100);
        assert!(manager.should_flush_engine());
    }

    #[test]
    fn test_manager_notify() {
        let (sender, receiver) = watch::channel(());
        let manager = WriteBufferManagerImpl::new(1000).with_notifier(sender);
        manager.reserve_mem(500);
        assert!(!receiver.has_changed().unwrap());
        manager.schedule_free_mem(500);
        assert!(!receiver.has_changed().unwrap());
        manager.free_mem(500);
        assert!(receiver.has_changed().unwrap());
    }

    #[tokio::test]
    async fn test_schedule_empty() {
        let env = SchedulerEnv::new().await;
        let (tx, _rx) = mpsc::channel(4);
        let mut scheduler = env.mock_flush_scheduler();
        let builder = VersionControlBuilder::new();

        let version_control = Arc::new(builder.build());
        let (output_tx, output_rx) = oneshot::channel();
        let manifest_ctx = env
            .mock_manifest_context(version_control.current().version.metadata.clone())
            .await;
        let mut task = new_test_flush_task(
            &env,
            builder.region_id(),
            FlushReason::Manual,
            tx,
            manifest_ctx,
        );
        task.push_sender(OptionOutputTx::from(output_tx));
        scheduler
            .schedule_flush(builder.region_id(), &version_control, task)
            .unwrap();
        assert!(scheduler.region_status.is_empty());
        let output = output_rx.await.unwrap().unwrap();
        assert_eq!(output, 0);
        assert!(scheduler.region_status.is_empty());
    }

    #[tokio::test]
    async fn test_schedule_flush_failure_notifies_waiter() {
        let env = SchedulerEnv::new()
            .await
            .scheduler(Arc::new(FailingScheduler));
        let (tx, _rx) = mpsc::channel(4);
        let mut scheduler = env.mock_flush_scheduler();
        let mut builder = VersionControlBuilder::new();
        builder.set_memtable_builder(Arc::new(TimeSeriesMemtableBuilder::default()));
        let version_control = Arc::new(builder.build());
        let version_data = version_control.current();
        write_rows_to_version(&version_data.version, "host0", 0, 10);
        let manifest_ctx = env
            .mock_manifest_context(version_data.version.metadata.clone())
            .await;
        let (output_tx, output_rx) = oneshot::channel();
        let mut task = new_test_flush_task(
            &env,
            builder.region_id(),
            FlushReason::Manual,
            tx,
            manifest_ctx,
        );
        task.push_sender(OptionOutputTx::from(output_tx));

        scheduler
            .schedule_flush(builder.region_id(), &version_control, task)
            .unwrap_err();

        let err = output_rx
            .await
            .expect("waiter must receive explicit error")
            .unwrap_err();
        assert_eq!(err.status_code(), StatusCode::RegionBusy);
    }

    #[tokio::test]
    async fn test_send_worker_request_failure_notifies_flush_finished_waiter() {
        let env = SchedulerEnv::new().await;
        let (tx, rx) = mpsc::channel(1);
        drop(rx);
        let builder = VersionControlBuilder::new();
        let version_control = Arc::new(builder.build());
        let manifest_ctx = env
            .mock_manifest_context(version_control.current().version.metadata.clone())
            .await;
        let task = new_test_flush_task(
            &env,
            builder.region_id(),
            FlushReason::Manual,
            tx,
            manifest_ctx,
        );
        let (output_tx, output_rx) = oneshot::channel();
        let request = WorkerRequest::Background {
            region_id: builder.region_id(),
            notify: BackgroundNotify::FlushFinished(FlushFinished {
                origin: task.manifest_ctx.clone(),
                flush_indexes: Default::default(),
                region_id: builder.region_id(),
                flush_reason: FlushReason::Manual,
                flushed_entry_id: 0,
                senders: vec![OutputTx::new(output_tx)],
                _timer: FLUSH_ELAPSED.with_label_values(&["total"]).start_timer(),
                edit: RegionEdit {
                    files_to_add: Vec::new(),
                    files_to_remove: Vec::new(),
                    timestamp_ms: None,
                    compaction_time_window: None,
                    flushed_entry_id: None,
                    flushed_sequence: None,
                    committed_sequence: None,
                    ..Default::default()
                },
                deltas: Vec::new(),
                memtables_to_remove: smallvec![],
            }),
        };

        task.send_worker_request(request).await;

        let output = output_rx.await.expect("waiter must receive explicit error");
        assert!(output.is_err());
    }

    #[tokio::test]
    async fn test_flush_failure_defers_waiter_notification_to_worker() {
        let env = SchedulerEnv::new().await;
        let (tx, mut rx) = mpsc::channel(1);
        let builder = VersionControlBuilder::new();
        let region_id = builder.region_id();
        let version_control = builder.build();
        let version_data = version_control.current();
        let manifest_ctx = env
            .mock_manifest_context(version_data.version.metadata.clone())
            .await;
        let mut task = new_test_flush_task(&env, region_id, FlushReason::Closing, tx, manifest_ctx);
        let (output_tx, mut output_rx) = oneshot::channel();
        task.push_sender(OptionOutputTx::from(output_tx));
        let state = CancellableTaskState::new();
        state.request_cancel();

        // Cancellation exercises the job's failure path without depending on I/O or scheduling.
        task.do_flush(version_data, state).await;
        let request = rx.try_recv().unwrap().request;
        assert!(matches!(
            output_rx.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        ));
        let WorkerRequest::Background {
            region_id: failed_region_id,
            notify: BackgroundNotify::FlushFailed(failed),
        } = request
        else {
            panic!("expected a flush failure notification");
        };
        assert_eq!(failed_region_id, region_id);
        assert_eq!(failed.senders.len(), 1);
        assert!(failed.is_cancelled());
    }

    #[tokio::test]
    async fn test_send_worker_request_failure_notifies_flush_failed_waiter() {
        let env = SchedulerEnv::new().await;
        let (tx, rx) = mpsc::channel(1);
        drop(rx);
        let builder = VersionControlBuilder::new();
        let version_control = Arc::new(builder.build());
        let manifest_ctx = env
            .mock_manifest_context(version_control.current().version.metadata.clone())
            .await;
        let task = new_test_flush_task(
            &env,
            builder.region_id(),
            FlushReason::Manual,
            tx,
            manifest_ctx,
        );
        let (output_tx, output_rx) = oneshot::channel();
        let request = WorkerRequest::Background {
            region_id: builder.region_id(),
            notify: BackgroundNotify::FlushFailed(FlushFailed {
                origin: task.manifest_ctx.clone(),
                err: Arc::new(
                    RegionBusySnafu {
                        region_id: builder.region_id(),
                    }
                    .build(),
                ),
                senders: vec![OutputTx::new(output_tx)],
            }),
        };

        task.send_worker_request(request).await;

        let err = output_rx
            .await
            .expect("waiter must receive explicit error")
            .unwrap_err();
        assert_eq!(err.status_code(), StatusCode::Cancelled);
    }

    #[tokio::test]
    async fn test_flush_waiters_drop_notifies_waiter() {
        let region_id = RegionId::new(1, 1);
        let (output_tx, output_rx) = oneshot::channel();
        let waiters = FlushTaskWaiters::new(region_id, vec![OutputTx::new(output_tx)]);

        drop(waiters);

        let err = output_rx
            .await
            .expect("waiter must receive explicit error")
            .unwrap_err();
        assert_eq!(err.status_code(), StatusCode::RegionBusy);
    }

    #[tokio::test]
    async fn test_flush_failure_notifies_pending_bulk_writes() {
        let region_id = RegionId::new(1, 1);
        let version_control = Arc::new(VersionControlBuilder::new().build());
        let (bulk_req, output_rx) = new_test_bulk_request(region_id);
        let status = FlushStatus {
            region_id,
            version_control,
            state: CancellableTaskState::new(),
            pending_task: None,
            drop_pending: false,
            closing: false,
            ddl_waiters: Vec::new(),
            pending_writes: Vec::new(),
            pending_bulk_writes: vec![bulk_req],
        };

        let ddl_waiters = status.on_failure(Arc::new(RegionClosedSnafu { region_id }.build()));
        assert!(ddl_waiters.is_empty());

        let err = output_rx
            .await
            .expect("pending bulk write must receive explicit error")
            .unwrap_err();
        assert_eq!(err.status_code(), StatusCode::Cancelled);
    }

    #[tokio::test]
    async fn test_flush_failure_retains_lifecycle_ddls_and_fails_pending_writes() {
        let region_id = RegionId::new(1, 1);
        let version_control = Arc::new(VersionControlBuilder::new().build());
        let (write_req, write_rx) = new_test_write_request(region_id);
        let (bulk_req, bulk_rx) = new_test_bulk_request(region_id);
        let (truncate_tx, mut truncate_rx) = oneshot::channel();

        let status = FlushStatus {
            region_id,
            version_control,
            state: CancellableTaskState::new(),
            pending_task: None,
            drop_pending: false,
            closing: false,
            ddl_waiters: vec![
                DdlWaiter::split(crate::request::SenderDdlRequest {
                    region_id,
                    sender: OptionOutputTx::from(truncate_tx),
                    request: crate::request::DdlRequest::Truncate(
                        store_api::region_request::RegionTruncateRequest::All,
                    ),
                })
                .0,
            ],
            pending_writes: vec![write_req],
            pending_bulk_writes: vec![bulk_req],
        };

        let ddls = status.on_failure(Arc::new(RegionBusySnafu { region_id }.build()));
        assert_eq!(1, ddls.len());
        assert!(matches!(ddls[0].kind(), DdlWaitKind::Truncate));

        let write_err = write_rx
            .await
            .expect("pending write must receive explicit error")
            .unwrap_err();
        assert_eq!(write_err.status_code(), StatusCode::RegionBusy);
        let bulk_err = bulk_rx
            .await
            .expect("pending bulk write must receive explicit error")
            .unwrap_err();
        assert_eq!(bulk_err.status_code(), StatusCode::RegionBusy);

        assert!(truncate_rx.try_recv().is_err());

        for ddl in ddls {
            ddl.sender.send(Ok(0));
        }
        assert_eq!(0, truncate_rx.await.unwrap().unwrap());
    }

    fn access_layer_on(env: &SchedulerEnv, table_dir: &str, store: ObjectStore) -> AccessLayerRef {
        Arc::new(AccessLayer::new(
            table_dir,
            PathType::Bare,
            store,
            env.access_layer.puffin_manager_factory().clone(),
            env.access_layer.intermediate_manager().clone(),
        ))
    }

    /// Counts the LIST operations on the directory of temporary files, and fails them if `fail`
    /// is set.
    fn temp_dir_list_layer(fail: bool) -> (MockLayer, Arc<AtomicUsize>) {
        let count = Arc::new(AtomicUsize::new(0));
        let lists = count.clone();
        let layer = MockLayerBuilder::default()
            .try_lister_factory(Arc::new(move |path, _, inner| {
                if path == ATOMIC_WRITE_DIR {
                    lists.fetch_add(1, Ordering::Relaxed);
                    if fail {
                        return Err(MockError::new(ErrorKind::Unexpected, "failed to list"));
                    }
                }
                Ok(inner)
            }))
            .build()
            .unwrap();
        (layer, count)
    }

    #[tokio::test]
    async fn test_uncommitted_ssts_cleanup_cancelled_narthex_series() {
        use crate::sst::file::{NarthexFileKind, RegionFileId};
        use crate::sst::location;
        use crate::sst::parquet::writer::SstWriteGuard;

        let mut env = SchedulerEnv::new().await;
        let (layer, temp_dir_lists) = temp_dir_list_layer(false);
        let store = env.access_layer.object_store().clone().layer(layer);
        env.access_layer = access_layer_on(&env, "", store);
        let region_id = RegionId::new(1, 1);
        let file_id = store_api::storage::FileId::random();
        let dir = location::narthex_series_index_dir(
            &env.access_layer.build_region_dir(region_id),
            file_id,
        );
        let part = location::narthex_part_path(&dir, 0, "series");
        let store = env.access_layer.object_store();
        let uncommitted = UncommittedSsts::new(region_id, env.access_layer.clone(), None);

        let (uploaded, first_part) = oneshot::channel();
        let task = tokio::spawn({
            let uncommitted = uncommitted.clone();
            let store = store.clone();
            let part = part.clone();
            async move {
                uncommitted
                    .before_create_narthex(
                        RegionFileId::new(region_id, file_id),
                        NarthexFileKind::SeriesIndex,
                    )
                    .await
                    .unwrap();
                store
                    .write(&part, Bytes::from_static(b"series"))
                    .await
                    .unwrap();
                uploaded.send(()).unwrap();
                std::future::pending::<()>().await;
            }
        });
        // Cancel after the upload and before any finalized metadata can be tracked.
        first_part.await.unwrap();
        assert_eq!(
            store.read(&part).await.unwrap().to_bytes(),
            b"series".as_slice()
        );
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());

        uncommitted.cleanup_for_test().await.unwrap();
        assert!(!store.exists(&part).await.unwrap());
        assert!(!store.exists(&dir).await.unwrap());
        assert_eq!(0, temp_dir_lists.load(Ordering::Relaxed));
    }

    #[tokio::test]
    async fn test_uncommitted_ssts_cleanup_finalized_file() {
        let env = SchedulerEnv::new().await;
        let region_id = RegionId::new(1, 1);
        let file_id = store_api::storage::FileId::random();
        let path = crate::sst::location::sst_file_path(
            env.access_layer.table_dir(),
            crate::sst::file::RegionFileId::new(region_id, file_id),
            env.access_layer.path_type(),
        );
        env.access_layer
            .object_store()
            .write(&path, Bytes::from_static(b"sst"))
            .await
            .unwrap();
        assert!(env.access_layer.object_store().exists(&path).await.unwrap());

        let uncommitted = UncommittedSsts::new(region_id, env.access_layer.clone(), None);
        uncommitted.track(&[SstInfo {
            file_id,
            ..Default::default()
        }]);
        assert_eq!(1, uncommitted.num_tracked_files());
        uncommitted.cleanup_for_test().await.unwrap();
        assert_eq!(0, uncommitted.num_tracked_files());

        // The object-store wrapper caches successful stat results, so list the directory instead
        // of using `exists()` again to verify the deletion.
        let entries = env
            .access_layer
            .object_store()
            .list(&env.access_layer.build_region_dir(region_id))
            .await
            .unwrap();
        assert!(entries.iter().all(|entry| entry.path() != path));
    }

    /// Cancels `state` and stalls when it is closed, so the writing task is aborted. The object
    /// exists by then only if `publish` is set.
    struct StallOnCloseWriter {
        inner: Writer,
        state: CancellableTaskState,
        publish: bool,
    }

    impl Write for StallOnCloseWriter {
        async fn write(&mut self, bs: Buffer) -> MockResult<()> {
            self.inner.write(bs).await
        }

        async fn close(&mut self) -> MockResult<Metadata> {
            if self.publish {
                self.inner.close().await?;
            }
            self.state.request_cancel();
            std::future::pending().await
        }

        async fn abort(&mut self) -> MockResult<()> {
            self.inner.abort().await
        }
    }

    struct StallAfterUploadStoreWrapper(MockLayer);

    impl WriteCacheUploadStoreWrapper for StallAfterUploadStoreWrapper {
        fn wrap(&self, store: ObjectStore, _op_type: OperationType) -> ObjectStore {
            store.layer(self.0.clone())
        }
    }

    fn stall_on_close_layer(state: &CancellableTaskState, publish: bool) -> MockLayer {
        let state = state.clone();
        MockLayerBuilder::default()
            .writer_factory(Arc::new(move |_, _, inner| {
                Box::new(StallOnCloseWriter {
                    inner,
                    state: state.clone(),
                    publish,
                })
            }))
            .build()
            .unwrap()
    }

    async fn new_cache_manager(
        env: &SchedulerEnv,
        local_store: ObjectStore,
        upload_store_wrapper: Option<Arc<dyn WriteCacheUploadStoreWrapper>>,
    ) -> CacheManagerRef {
        let write_cache = WriteCache::new(
            local_store,
            ReadableSize::mb(10),
            None,
            None,
            false,
            env.access_layer.puffin_manager_factory().clone(),
            env.access_layer.intermediate_manager().clone(),
            None,
        )
        .await
        .unwrap()
        .with_upload_store_wrapper(upload_store_wrapper);
        Arc::new(
            CacheManager::builder()
                .write_cache(Some(Arc::new(write_cache)))
                .build(),
        )
    }

    /// Writes one memtable until the store cancels `state`, then returns the files to clean up.
    async fn write_until_cancelled(
        env: &SchedulerEnv,
        cache_manager: CacheManagerRef,
        state: &CancellableTaskState,
    ) -> UncommittedSsts {
        let mut builder = VersionControlBuilder::new();
        builder.set_memtable_builder(Arc::new(TimeSeriesMemtableBuilder::default()));
        let version_control = builder.build();
        write_rows_to_version(&version_control.current().version, "host0", 0, 10);
        version_control.freeze_mutable().unwrap();
        let version = version_control.current().version;
        // Exercise cancellation with an otherwise eligible shared-cache stream.
        #[cfg(feature = "enterprise")]
        let (version, cache_manager, shared) = {
            let shared = Arc::new(crate::cache::test_util::InMemoryRemoteCache::default());
            let manager = CacheManager::builder()
                .write_cache(cache_manager.write_cache().cloned())
                .remote_cache(Some(shared.clone()))
                .build();
            let version = crate::region::version::VersionBuilder::from_version(version)
                .compaction_time_window(Some(std::time::Duration::from_secs(36500 * 86400)))
                .build();
            (Arc::new(version), Arc::new(manager), shared)
        };
        let writer = new_test_sst_writer(
            env,
            builder.region_id(),
            FlushReason::Manual,
            cache_manager.clone(),
        );
        let uncommitted = UncommittedSsts::new(
            builder.region_id(),
            env.access_layer.clone(),
            Some(cache_manager),
        );

        let result = tokio::time::timeout(
            std::time::Duration::from_secs(10),
            writer.write_ssts(&version, state, &uncommitted),
        )
        .await
        .expect("cancelled write must return");
        assert!(
            matches!(result, Err(Error::FlushCancelled { .. })),
            "{result:?}"
        );
        assert_eq!(1, uncommitted.num_tracked_files());
        #[cfg(feature = "enterprise")]
        shared.assert_nothing_published().await;
        uncommitted
    }

    async fn count_parquet_files(store: &ObjectStore) -> usize {
        let entries = store.list_with("/").recursive(true).await.unwrap();
        entries
            .iter()
            .filter(|entry| entry.path().ends_with(".parquet"))
            .count()
    }

    #[test]
    fn test_flush_write_error_mapping() {
        assert!(matches!(
            map_flush_write_error(crate::error::SstWriteCancelledSnafu.build()),
            Error::FlushCancelled { .. }
        ));
        assert!(matches!(
            map_flush_write_error(InvalidSchedulerStateSnafu.build()),
            Error::InvalidSchedulerState { .. }
        ));
    }

    #[tokio::test]
    async fn test_cancelled_write_deletes_uploaded_sst() {
        let env = SchedulerEnv::new().await;
        let state = CancellableTaskState::new();
        let layer = stall_on_close_layer(&state, true);
        let local_store = ObjectStore::new(Memory::default()).unwrap();
        let cache_manager = new_cache_manager(
            &env,
            local_store.clone(),
            Some(Arc::new(StallAfterUploadStoreWrapper(layer))),
        )
        .await;

        let uncommitted = write_until_cancelled(&env, cache_manager, &state).await;
        let remote_store = env.access_layer.object_store();
        assert_eq!(1, count_parquet_files(remote_store).await);
        assert_eq!(1, count_parquet_files(&local_store).await);

        uncommitted.cleanup_for_test().await.unwrap();
        assert_eq!(0, count_parquet_files(remote_store).await);
        assert_eq!(0, count_parquet_files(&local_store).await);
    }

    #[rstest::rstest]
    #[tokio::test]
    async fn test_cancelled_write_deletes_temp_file(#[values(false, true)] with_write_cache: bool) {
        let mut env = SchedulerEnv::new().await;
        let state = CancellableTaskState::new();
        let dir = create_temp_dir("cancelled-write-temp-file");
        let store = new_fs_cache_store(dir.path().to_str().unwrap())
            .await
            .unwrap()
            .layer(stall_on_close_layer(&state, false));
        let (list_layer, main_store_lists) = temp_dir_list_layer(false);
        let (main_store, cache_manager) = if with_write_cache {
            (
                env.access_layer.object_store().clone(),
                new_cache_manager(&env, store, None).await,
            )
        } else {
            (store, Arc::new(CacheManager::default()))
        };
        env.access_layer = access_layer_on(&env, "", main_store.layer(list_layer));
        let count_temp_files = || {
            std::fs::read_dir(dir.path().join(ATOMIC_WRITE_DIR))
                .unwrap()
                .filter(|entry| entry.as_ref().unwrap().path().is_file())
                .count()
        };

        let uncommitted = write_until_cancelled(&env, cache_manager, &state).await;
        assert_eq!(1, count_temp_files());

        uncommitted.cleanup_for_test().await.unwrap();
        assert_eq!(0, count_temp_files());
        assert_eq!(
            usize::from(!with_write_cache),
            main_store_lists.load(Ordering::Relaxed)
        );
    }

    /// Fails the first `failures` deletions of the paths that contain `failing`.
    struct FailingDeleter {
        inner: Deleter,
        failing: &'static str,
        failures: Arc<AtomicUsize>,
    }

    impl Delete for FailingDeleter {
        async fn delete(&mut self, path: &str, args: OpDelete) -> MockResult<()> {
            if path.contains(self.failing)
                && self
                    .failures
                    .try_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_sub(1))
                    .is_ok()
            {
                return Err(MockError::new(ErrorKind::Unexpected, "failed to delete"));
            }
            self.inner.delete(path, args).await
        }

        async fn close(&mut self) -> MockResult<()> {
            self.inner.close().await
        }
    }

    #[rstest::rstest]
    #[case::success(false, "", 0, 0, 0)]
    #[case::temp_files_not_listed(true, "", 0, 4, 0)]
    #[case::temp_files_not_deleted(false, ATOMIC_WRITE_DIR, usize::MAX, 4, 0)]
    #[case::first_temp_file_not_deleted(false, ATOMIC_WRITE_DIR, 1, 1, 0)]
    #[case::ssts_not_deleted(false, "sst-dir/", usize::MAX, 0, 2)]
    #[tokio::test]
    async fn test_uncommitted_ssts_cleanup_temp_files(
        #[case] fail_list: bool,
        #[case] failing: &'static str,
        #[case] failures: usize,
        #[case] expect_temp_files: usize,
        #[case] expect_ssts: usize,
        #[values(false, true)] with_write_cache: bool,
    ) {
        let env = SchedulerEnv::new().await;
        let (list_layer, temp_dir_lists) = temp_dir_list_layer(fail_list);
        let failures = Arc::new(AtomicUsize::new(failures));
        let delete_layer = MockLayerBuilder::default()
            .deleter_factory(Arc::new(move |inner| {
                Box::new(FailingDeleter {
                    inner,
                    failing,
                    failures: failures.clone(),
                })
            }))
            .build()
            .unwrap();
        let new_store = || {
            ObjectStore::new(Memory::default())
                .unwrap()
                .layer(list_layer.clone())
                .layer(delete_layer.clone())
        };
        let main_store = new_store();
        let access_layer = access_layer_on(&env, "sst-dir/", main_store.clone());
        let region_id = RegionId::new(1, 1);
        let (cache_manager, temp_store, prefix, initial_index) = if with_write_cache {
            let local_store = new_store();
            let cache_manager = new_cache_manager(&env, local_store.clone(), None).await;
            let prefix = format!("{ATOMIC_WRITE_DIR}{}.", region_id.as_u64());
            (Some(cache_manager), local_store, prefix, ".0.puffin")
        } else {
            let prefix = ATOMIC_WRITE_DIR.to_string();
            (None, main_store.clone(), prefix, ".puffin")
        };

        let temp_files = |file_id: FileId| {
            [".parquet", initial_index].map(|name| format!("{prefix}{file_id}{name}.suffix"))
        };
        let tracked = [FileId::random(), FileId::random()];
        // The files of another write, and a later index of a tracked file.
        let mut running = temp_files(FileId::random()).to_vec();
        running.push(format!("{prefix}{}.1.puffin.suffix", tracked[0]));
        for path in tracked
            .into_iter()
            .flat_map(temp_files)
            .chain(running.clone())
        {
            temp_store
                .write(&path, Bytes::from_static(b"data"))
                .await
                .unwrap();
        }
        for file_id in tracked {
            let path = crate::sst::location::sst_file_path(
                access_layer.table_dir(),
                RegionFileId::new(region_id, file_id),
                access_layer.path_type(),
            );
            main_store
                .write(&path, Bytes::from_static(b"data"))
                .await
                .unwrap();
        }

        let uncommitted = UncommittedSsts::new(region_id, access_layer, cache_manager);
        uncommitted.track(&tracked.map(|file_id| SstInfo {
            file_id,
            ..Default::default()
        }));
        let result = uncommitted.cleanup_for_test().await;
        assert_eq!(expect_ssts > 0, result.is_err(), "{result:?}");
        assert_eq!(1, temp_dir_lists.load(Ordering::Relaxed));

        let entries = temp_store.list_with("/").recursive(true).await.unwrap();
        let temp_left: Vec<_> = entries
            .iter()
            .map(|entry| entry.path().to_string())
            .filter(|path| path.starts_with(ATOMIC_WRITE_DIR) && !path.ends_with('/'))
            .collect();
        assert!(running.iter().all(|path| temp_left.contains(path)));
        assert_eq!(running.len() + expect_temp_files, temp_left.len());
        assert_eq!(expect_ssts, count_parquet_files(&main_store).await);
    }

    #[tokio::test]
    async fn test_region_closed_notifies_pending_requests() {
        let region_id = RegionId::new(1, 1);
        let version_control = Arc::new(VersionControlBuilder::new().build());
        let (write_req, write_rx) = new_test_write_request(region_id);
        let (bulk_req, bulk_rx) = new_test_bulk_request(region_id);
        let (ddl_tx, ddl_rx) = oneshot::channel();
        let status = FlushStatus {
            region_id,
            version_control,
            state: CancellableTaskState::new(),
            pending_task: None,
            drop_pending: false,
            closing: false,
            ddl_waiters: vec![
                DdlWaiter::split(crate::request::SenderDdlRequest {
                    region_id,
                    sender: OptionOutputTx::from(ddl_tx),
                    request: crate::request::DdlRequest::Truncate(
                        store_api::region_request::RegionTruncateRequest::All,
                    ),
                })
                .0,
            ],
            pending_writes: vec![write_req],
            pending_bulk_writes: vec![bulk_req],
        };

        status.on_region_closed(Arc::new(RegionClosedSnafu { region_id }.build()));

        for rx in [write_rx, bulk_rx] {
            let err = rx.await.unwrap().unwrap_err();
            assert_eq!(err.status_code(), StatusCode::Cancelled);
            assert_eq!(err.retry_hint(), RetryHint::RetryAfterRouteRefresh);
        }
        let err = ddl_rx.await.unwrap().unwrap_err();
        assert_eq!(err.status_code(), StatusCode::Cancelled);
        assert_eq!(err.retry_hint(), RetryHint::RetryAfterRouteRefresh);
    }

    #[tokio::test]
    async fn test_schedule_pending_request() {
        let job_scheduler = Arc::new(VecScheduler::default());
        let env = SchedulerEnv::new().await.scheduler(job_scheduler.clone());
        let (tx, _rx) = mpsc::channel(4);
        let mut scheduler = env.mock_flush_scheduler();
        let mut builder = VersionControlBuilder::new();
        // Overwrites the empty memtable builder.
        builder.set_memtable_builder(Arc::new(TimeSeriesMemtableBuilder::default()));
        let version_control = Arc::new(builder.build());
        // Writes data to the memtable so it is not empty.
        let version_data = version_control.current();
        write_rows_to_version(&version_data.version, "host0", 0, 10);
        let manifest_ctx = env
            .mock_manifest_context(version_data.version.metadata.clone())
            .await;
        // Creates 3 tasks.
        let mut tasks: Vec<_> = (0..3)
            .map(|_| {
                new_test_flush_task(
                    &env,
                    builder.region_id(),
                    FlushReason::Manual,
                    tx.clone(),
                    manifest_ctx.clone(),
                )
            })
            .collect();
        // Schedule first task.
        let task = tasks.pop().unwrap();
        scheduler
            .schedule_flush(builder.region_id(), &version_control, task)
            .unwrap();
        // Should schedule 1 flush.
        assert_eq!(1, scheduler.region_status.len());
        assert_eq!(1, job_scheduler.num_jobs());
        // Check the new version.
        let version_data = version_control.current();
        assert_eq!(0, version_data.version.memtables.immutables()[0].0.id());
        // Schedule remaining tasks.
        let output_rxs: Vec<_> = tasks
            .into_iter()
            .map(|mut task| {
                let (output_tx, output_rx) = oneshot::channel();
                task.push_sender(OptionOutputTx::from(output_tx));
                scheduler
                    .schedule_flush(builder.region_id(), &version_control, task)
                    .unwrap();
                output_rx
            })
            .collect();
        // Assumes the flush job is finished.
        version_control.apply_edit(
            Some(RegionEdit {
                files_to_add: Vec::new(),
                files_to_remove: Vec::new(),
                timestamp_ms: None,
                compaction_time_window: None,
                flushed_entry_id: None,
                flushed_sequence: None,
                committed_sequence: None,
                ..Default::default()
            }),
            &[0],
            builder.file_purger(),
        );
        scheduler.on_flush_success(builder.region_id());
        // No new flush task.
        assert_eq!(1, job_scheduler.num_jobs());
        // The flush status is cleared.
        assert!(scheduler.region_status.is_empty());
        for output_rx in output_rxs {
            let output = output_rx.await.unwrap().unwrap();
            assert_eq!(output, 0);
        }
    }

    // Verifies single-range flat flush path respects append_mode (no dedup) vs dedup when disabled.
    #[test]
    fn test_memtable_flat_sources_single_range_append_mode_behavior() {
        // Build test metadata and flat schema
        let metadata = metadata_for_test();
        let schema = to_flat_sst_arrow_schema(
            &metadata,
            &FlatSchemaOptions::from_encoding(metadata.primary_key_encoding),
        );

        // Prepare a bulk part containing duplicate rows for the same PK and timestamp
        // Two rows with identical keys and timestamps (ts = 1000), different field values
        let capacity = 16;
        let pk_codec = build_primary_key_codec(&metadata);
        let mut converter =
            BulkPartConverter::new(&metadata, schema.clone(), capacity, pk_codec, true);
        let kvs = build_key_values_with_ts_seq_values(
            &metadata,
            "dup_key".to_string(),
            1,
            vec![1000i64, 1000i64].into_iter(),
            vec![Some(1.0f64), Some(2.0f64)].into_iter(),
            1,
        );
        converter.append_key_values(&kvs).unwrap();
        let part = converter.convert().unwrap();

        // Helper to build MemtableRanges with a single range from one bulk part.
        // We use BulkMemtable directly because it produces record batch iterators.
        let build_ranges = |append_mode: bool| -> MemtableRanges {
            let memtable = crate::memtable::bulk::BulkMemtable::new(
                1,
                crate::memtable::bulk::BulkMemtableConfig::default(),
                metadata.clone(),
                None,
                None,
                append_mode,
                MergeMode::LastRow,
            );
            memtable.write_bulk(part.clone()).unwrap();
            memtable.ranges(None, RangesOptions::for_flush()).unwrap()
        };

        // Case 1: append_mode = false => dedup happens, total rows should be 1
        {
            let mem_ranges = build_ranges(false);
            assert_eq!(1, mem_ranges.ranges.len());

            let options = RegionOptions {
                append_mode: false,
                merge_mode: Some(MergeMode::LastRow),
                ..Default::default()
            };

            let flat_sources = memtable_flat_sources(
                schema.clone(),
                mem_ranges,
                &metadata,
                &options,
                metadata.primary_key.len(),
            )
            .unwrap();
            assert!(flat_sources.encoded.is_empty());
            assert_eq!(1, flat_sources.sources.len());

            // Consume the iterator and count rows
            let mut total_rows = 0usize;
            for (source, _sequence) in flat_sources.sources {
                total_rows += source
                    .take_iter()
                    .map(|x| x.unwrap().num_rows())
                    .sum::<usize>();
            }
            assert_eq!(1, total_rows, "dedup should keep a single row");
        }

        // Case 2: append_mode = true => no dedup, total rows should be 2
        {
            let mem_ranges = build_ranges(true);
            assert_eq!(1, mem_ranges.ranges.len());

            let options = RegionOptions {
                append_mode: true,
                ..Default::default()
            };

            let flat_sources = memtable_flat_sources(
                schema,
                mem_ranges,
                &metadata,
                &options,
                metadata.primary_key.len(),
            )
            .unwrap();
            assert!(flat_sources.encoded.is_empty());
            assert_eq!(1, flat_sources.sources.len());

            let mut total_rows = 0usize;
            for (source, _sequence) in flat_sources.sources {
                total_rows += source
                    .take_iter()
                    .map(|x| x.unwrap().num_rows())
                    .sum::<usize>();
            }
            assert_eq!(2, total_rows, "append_mode should preserve duplicates");
        }
    }

    #[tokio::test]
    async fn test_tail_replay_does_not_trust_a_preencoded_bulk_marker() {
        use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
        use store_api::region_engine::RegionEngine;
        use store_api::region_request::RegionRequest;

        use crate::test_util::{
            CreateRequestBuilder, TestEnv, build_rows_for_key, put_rows, rows_schema,
        };

        let mut env = TestEnv::new().await;
        let config = Arc::new(MitoConfig::default());
        let engine = env.create_engine(config.as_ref().clone()).await;
        let region_id = RegionId::new(1, 1);
        let create = CreateRequestBuilder::new()
            .insert_option("memtable.type", "bulk")
            .insert_option("memtable.bulk.merge_threshold", "2")
            .insert_option("memtable.bulk.encode_row_threshold", "1")
            .insert_option("memtable.bulk.encode_bytes_threshold", "1")
            .build();
        let schema = rows_schema(&create);
        engine
            .handle_request(region_id, RegionRequest::Create(create))
            .await
            .unwrap();
        for (start, end) in [(0, 3), (3, 6)] {
            put_rows(
                &engine,
                region_id,
                Rows {
                    schema: schema.clone(),
                    rows: build_rows_for_key("a", start, end, 0),
                },
            )
            .await;
        }
        let region = engine.get_region(region_id).unwrap();
        for memtable in region.version().memtables.list_memtables() {
            memtable.compact(false).unwrap();
        }
        region.version_control.freeze_mutable().unwrap();

        let cache = Arc::new(CacheManager::default());
        let writer = MemtableSstWriter::new_tail_replay(
            &region,
            config,
            cache.clone(),
            Arc::new(Semaphore::new(1)),
        );
        let uncommitted = UncommittedSsts::new(region_id, region.access_layer.clone(), Some(cache));
        let written = writer
            .do_flush_memtables(
                &region.version(),
                WriteOptions::default(),
                &CancellableTaskState::new(),
                &uncommitted,
            )
            .await
            .unwrap();
        assert_eq!(written.encoded_part_count, 1);
        let [file] = written.file_metas.as_slice() else {
            panic!("expected one SST");
        };
        assert_eq!(file.num_rows, 6);
        assert!(!file.dedup_marker_trusted);
        let bytes = region
            .access_layer
            .object_store()
            .read(&file.file_path(region.table_dir(), region.path_type()))
            .await
            .unwrap()
            .to_bytes();
        let reader = ParquetRecordBatchReaderBuilder::try_new(bytes).unwrap();
        assert!(has_deduped_sst_marker(reader.metadata()));
        uncommitted.cleanup().await;
        engine.stop().await.unwrap();
    }

    #[test]
    fn test_memtable_flat_sources_uses_non_encoded_schema() -> Result<()> {
        struct TestIterBuilder {
            schema: SchemaRef,
            batch: Option<RecordBatch>,
        }

        impl IterBuilder for TestIterBuilder {
            fn build(
                &self,
                _metrics: Option<crate::memtable::MemScanMetrics>,
            ) -> Result<crate::memtable::BoxedBatchIterator> {
                unimplemented!()
            }

            fn is_record_batch(&self) -> bool {
                true
            }

            fn build_record_batch(
                &self,
                _time_range: Option<(common_time::Timestamp, common_time::Timestamp)>,
                _metrics: Option<crate::memtable::MemScanMetrics>,
            ) -> Result<BoxedRecordBatchIterator> {
                let Some(batch) = self.batch.clone() else {
                    unimplemented!()
                };
                Ok(Box::new(std::iter::once(Ok(batch))))
            }

            fn record_batch_schema_hint(&self) -> Option<SchemaRef> {
                Some(self.schema.clone())
            }

            fn encoded_range(&self) -> Option<EncodedRange> {
                self.batch.is_none().then(|| EncodedRange {
                    data: EncodedData::Parquet(Bytes::new()),
                    sst_info: SstInfo::default(),
                    _charges: Vec::new(),
                })
            }
        }

        let metadata = metadata_for_test();
        let schema = to_flat_sst_arrow_schema(
            &metadata,
            &FlatSchemaOptions::from_encoding(metadata.primary_key_encoding),
        );
        let pk_codec = build_primary_key_codec(&metadata);
        let mut converter = BulkPartConverter::new(&metadata, schema.clone(), 1, pk_codec, true);
        let kvs = build_key_values_with_ts_seq_values(
            &metadata,
            "key".to_string(),
            1,
            std::iter::once(1000),
            std::iter::once(Some(1.0)),
            2,
        );
        converter.append_key_values(&kvs)?;
        let batch = converter.convert()?.batch;
        let encoded_schema = Arc::new(Schema::empty());

        let new_range = |id, builder| {
            MemtableRange::new(
                Arc::new(MemtableRangeContext::new(
                    id,
                    Box::new(builder),
                    Default::default(),
                )),
                MemtableStats {
                    num_rows: 1,
                    min_sequence: id as u64 + 1,
                    max_sequence: id as u64 + 1,
                    ..Default::default()
                },
            )
        };
        let mut ranges = std::collections::BTreeMap::new();
        ranges.insert(
            0,
            new_range(
                0,
                TestIterBuilder {
                    schema: encoded_schema.clone(),
                    batch: None,
                },
            ),
        );
        ranges.insert(
            1,
            new_range(
                1,
                TestIterBuilder {
                    schema: schema.clone(),
                    batch: Some(batch),
                },
            ),
        );

        let sources = memtable_flat_sources(
            encoded_schema,
            MemtableRanges { ranges },
            &metadata,
            &RegionOptions {
                append_mode: true,
                ..Default::default()
            },
            metadata.primary_key.len(),
        )?;
        assert_eq!(1, sources.encoded.len());
        assert_eq!(1, sources.sources.len());
        assert_eq!(&schema, sources.sources[0].0.schema());
        Ok(())
    }

    #[test]
    fn test_overlapping_ranges_merge_in_batches_sized_by_decoded_bytes() -> Result<()> {
        struct BatchIterBuilder(RecordBatch);

        impl IterBuilder for BatchIterBuilder {
            fn build(
                &self,
                _metrics: Option<crate::memtable::MemScanMetrics>,
            ) -> Result<crate::memtable::BoxedBatchIterator> {
                unimplemented!()
            }

            fn is_record_batch(&self) -> bool {
                true
            }

            fn build_record_batch(
                &self,
                _time_range: Option<(common_time::Timestamp, common_time::Timestamp)>,
                _metrics: Option<crate::memtable::MemScanMetrics>,
            ) -> Result<BoxedRecordBatchIterator> {
                Ok(Box::new(std::iter::once(Ok(self.0.clone()))))
            }

            fn record_batch_schema_hint(&self) -> Option<SchemaRef> {
                Some(self.0.schema())
            }
        }

        const ROWS: usize = 100;
        let metadata = metadata_for_test();
        let schema = to_flat_sst_arrow_schema(
            &metadata,
            &FlatSchemaOptions::from_encoding(metadata.primary_key_encoding),
        );
        let mut ranges = std::collections::BTreeMap::new();
        for id in 0..2 {
            let pk_codec = build_primary_key_codec(&metadata);
            let mut converter =
                BulkPartConverter::new(&metadata, schema.clone(), ROWS, pk_codec, true);
            // Interleaved timestamps, so the merge builds every output batch.
            converter.append_key_values(&build_key_values_with_ts_seq_values(
                &metadata,
                "key".to_string(),
                1,
                (0..ROWS as i64).map(|i| i * 2 + id as i64),
                std::iter::repeat_n(Some(1.0), ROWS),
                1,
            ))?;
            let batch = converter.convert()?.batch;
            // Encoded ranges hold far fewer bytes than their rows decode to; rows of 2 MiB
            // make batches of 32 rows.
            let stats = MemtableStats {
                estimated_bytes: 1024,
                decoded_bytes: Some(ROWS * 2 * 1024 * 1024),
                num_rows: ROWS,
                min_sequence: 1,
                max_sequence: 2,
                ..Default::default()
            };
            let context = MemtableRangeContext::new(
                id as u32,
                Box::new(BatchIterBuilder(batch)),
                Default::default(),
            );
            ranges.insert(id, MemtableRange::new(Arc::new(context), stats));
        }

        let mut sources = memtable_flat_sources(
            schema,
            MemtableRanges { ranges },
            &metadata,
            &RegionOptions {
                append_mode: true,
                ..Default::default()
            },
            metadata.primary_key.len(),
        )?;
        assert_eq!(1, sources.sources.len());
        let (source, _) = sources.sources.pop().unwrap();
        let batch_rows: Vec<_> = source
            .take_iter()
            .map(|batch| batch.map(|batch| batch.num_rows()))
            .collect::<Result<_>>()?;
        assert_eq!(2 * ROWS, batch_rows.iter().sum::<usize>());
        assert!(batch_rows.iter().all(|rows| *rows <= 32), "{batch_rows:?}");
        Ok(())
    }

    #[tokio::test]
    async fn test_schedule_pending_request_on_flush_success() {
        common_telemetry::init_default_ut_logging();
        let job_scheduler = Arc::new(VecScheduler::default());
        let env = SchedulerEnv::new().await.scheduler(job_scheduler.clone());
        let (tx, _rx) = mpsc::channel(4);
        let mut scheduler = env.mock_flush_scheduler();
        let mut builder = VersionControlBuilder::new();
        // Overwrites the empty memtable builder.
        builder.set_memtable_builder(Arc::new(TimeSeriesMemtableBuilder::default()));
        let version_control = Arc::new(builder.build());
        // Writes data to the memtable so it is not empty.
        let version_data = version_control.current();
        write_rows_to_version(&version_data.version, "host0", 0, 10);
        let manifest_ctx = env
            .mock_manifest_context(version_data.version.metadata.clone())
            .await;
        // Creates 2 tasks.
        let mut tasks: Vec<_> = (0..2)
            .map(|_| {
                new_test_flush_task(
                    &env,
                    builder.region_id(),
                    FlushReason::Manual,
                    tx.clone(),
                    manifest_ctx.clone(),
                )
            })
            .collect();
        // Schedule first task.
        let task = tasks.pop().unwrap();
        scheduler
            .schedule_flush(builder.region_id(), &version_control, task)
            .unwrap();
        // Should schedule 1 flush.
        assert_eq!(1, scheduler.region_status.len());
        assert_eq!(1, job_scheduler.num_jobs());
        // Schedule second task.
        let task = tasks.pop().unwrap();
        scheduler
            .schedule_flush(builder.region_id(), &version_control, task)
            .unwrap();
        assert!(
            scheduler
                .region_status
                .get(&builder.region_id())
                .unwrap()
                .pending_task
                .is_some()
        );

        // Check the new version.
        let version_data = version_control.current();
        assert_eq!(0, version_data.version.memtables.immutables()[0].0.id());
        // Assumes the flush job is finished.
        version_control.apply_edit(
            Some(RegionEdit {
                files_to_add: Vec::new(),
                files_to_remove: Vec::new(),
                timestamp_ms: None,
                compaction_time_window: None,
                flushed_entry_id: None,
                flushed_sequence: None,
                committed_sequence: None,
                ..Default::default()
            }),
            &[0],
            builder.file_purger(),
        );
        write_rows_to_version(&version_data.version, "host1", 0, 10);
        scheduler.on_flush_success(builder.region_id());
        assert_eq!(2, job_scheduler.num_jobs());
        // The pending task is cleared.
        assert!(
            scheduler
                .region_status
                .get(&builder.region_id())
                .unwrap()
                .pending_task
                .is_none()
        );
    }

    #[tokio::test]
    async fn test_schedule_pending_request_failure_drains_ddl_waiters() {
        common_telemetry::init_default_ut_logging();
        let job_scheduler = Arc::new(VecScheduler::default());
        let env = SchedulerEnv::new().await.scheduler(job_scheduler.clone());
        let (tx, _rx) = mpsc::channel(4);
        let mut scheduler = env.mock_flush_scheduler();
        let mut builder = VersionControlBuilder::new();
        builder.set_memtable_builder(Arc::new(TimeSeriesMemtableBuilder::default()));
        let version_control = Arc::new(builder.build());

        let version_data = version_control.current();
        write_rows_to_version(&version_data.version, "host0", 0, 10);
        let manifest_ctx = env
            .mock_manifest_context(version_data.version.metadata.clone())
            .await;

        let task = new_test_flush_task(
            &env,
            builder.region_id(),
            FlushReason::Manual,
            tx.clone(),
            manifest_ctx.clone(),
        );
        scheduler
            .schedule_flush(builder.region_id(), &version_control, task)
            .unwrap();

        let task = new_test_flush_task(
            &env,
            builder.region_id(),
            FlushReason::Closing,
            tx,
            manifest_ctx,
        );
        scheduler
            .schedule_flush(builder.region_id(), &version_control, task)
            .unwrap();

        let (sender, receiver) = oneshot::channel();
        scheduler.add_ddl_waiter(
            DdlWaiter::split(crate::request::SenderDdlRequest {
                sender: OptionOutputTx::from(sender),
                region_id: builder.region_id(),
                request: crate::request::DdlRequest::Close(
                    store_api::region_request::RegionCloseRequest::default(),
                ),
            })
            .0,
        );

        let version_data = version_control.current();
        version_control.apply_edit(
            Some(RegionEdit {
                files_to_add: Vec::new(),
                files_to_remove: Vec::new(),
                timestamp_ms: None,
                compaction_time_window: None,
                flushed_entry_id: None,
                flushed_sequence: None,
                committed_sequence: None,
                ..Default::default()
            }),
            &[0],
            builder.file_purger(),
        );
        write_rows_to_version(&version_data.version, "host1", 0, 10);

        scheduler.scheduler = Arc::new(FailingScheduler);
        scheduler.on_flush_success(builder.region_id());

        assert!(scheduler.region_status.is_empty());
        let err = receiver
            .await
            .expect("pending DDL must be notified")
            .unwrap_err();
        assert_eq!(err.status_code(), StatusCode::RegionBusy);
    }

    /// Exactly the parts the object store holds, sorted by path, with their bytes.
    #[cfg(feature = "enterprise")]
    type ObjectParts = Vec<(String, Bytes)>;

    /// Returns a cache manager whose shared cache is `cache`.
    #[cfg(feature = "enterprise")]
    fn cache_manager_with(cache: RemoteCacheRef) -> CacheManagerRef {
        Arc::new(CacheManager::builder().remote_cache(Some(cache)).build())
    }

    /// Returns a version with `options` and a persisted window of `window`.
    #[cfg(feature = "enterprise")]
    fn narthex_version(options: RegionOptions, window: Option<std::time::Duration>) -> VersionRef {
        let metadata = metadata_for_test();
        let mutable = TimePartitions::new(
            metadata.clone(),
            Arc::new(EmptyMemtableBuilder::default()),
            0,
            None,
        );
        Arc::new(
            VersionBuilder::new(metadata, mutable)
                .options(options)
                .compaction_time_window(window)
                .build(),
        )
    }

    /// One Narthex flush driven through an in-memory shared cache.
    #[cfg(feature = "enterprise")]
    struct CachedNarthexFlush {
        engine: MitoEngine,
        region: MitoRegionRef,
        memory: Arc<InMemoryRemoteCache>,
        written: DoFlushMemtablesResult,
        uncommitted: UncommittedSsts,
        /// Owns the data home the flush wrote to; dropped after the engine.
        _env: TestEnv,
    }

    #[cfg(feature = "enterprise")]
    impl CachedNarthexFlush {
        /// Writes one Narthex region whose rows end at `timestamp_millis` and flushes it.
        ///
        /// `encode` selects the encoded bulk path; when it is false the memtable thresholds
        /// are raised so the flush streams its samples instead. `write_cache` uploads the parts
        /// through the region's local write cache rather than to the object store directly.
        async fn flush(
            encode: bool,
            write_cache: bool,
            window: Option<&str>,
            timestamp_millis: i64,
        ) -> Self {
            let mut env = TestEnv::new().await;
            let config = Arc::new(MitoConfig::default());
            let engine = env.create_engine(config.as_ref().clone()).await;
            let region_id = RegionId::new(1, 1);
            let mut request = sparse_metric_create_request("narthex");
            if let Some(window) = window {
                request
                    .options
                    .insert("compaction.type".into(), "twcs".into());
                request
                    .options
                    .insert("compaction.twcs.time_window".into(), window.into());
            }
            if !encode {
                // Below the thresholds the flush streams the samples instead.
                request
                    .options
                    .insert("memtable.bulk.encode_row_threshold".into(), "1000".into());
                request.options.insert(
                    "memtable.bulk.encode_bytes_threshold".into(),
                    "1000000".into(),
                );
            }
            engine
                .handle_request(region_id, RegionRequest::Create(request))
                .await
                .unwrap();
            let region = engine.get_region(region_id).unwrap();
            let key = new_sparse_primary_key(&["api"], &region.metadata(), 42, 7);
            for offset in [2, 1, 0] {
                engine
                    .handle_request(
                        region_id,
                        sparse_metric_put(key.clone(), timestamp_millis - offset, Some(1.0)),
                    )
                    .await
                    .unwrap();
            }
            if encode {
                for memtable in region.version().memtables.list_memtables() {
                    memtable.compact(false).unwrap();
                }
            }
            region.version_control.freeze_mutable().unwrap();

            let memory = Arc::new(InMemoryRemoteCache::default());
            let cache: RemoteCacheRef = memory.clone();
            let write_cache = if write_cache {
                // Narthex publishes a closed staging file with an atomic rename.
                let local = env.data_home().join("narthex-write-cache");
                Some(
                    env.create_write_cache_from_path(local.to_str().unwrap(), ReadableSize::mb(32))
                        .await,
                )
            } else {
                None
            };
            let cache_manager: CacheManagerRef = Arc::new(
                CacheManager::builder()
                    .remote_cache(Some(cache))
                    .write_cache(write_cache)
                    .build(),
            );
            let writer = MemtableSstWriter::new_flush(
                &region,
                FlushReason::EngineFull,
                None,
                config,
                cache_manager.clone(),
                Arc::new(Semaphore::new(2)),
                None,
                None,
            );
            let uncommitted =
                UncommittedSsts::new(region_id, region.access_layer.clone(), Some(cache_manager));
            let written = writer
                .do_flush_memtables(
                    &region.version(),
                    WriteOptions::default(),
                    &CancellableTaskState::new(),
                    &uncommitted,
                )
                .await
                .unwrap();
            assert_eq!(written.encoded_part_count > 0, encode);
            Self {
                engine,
                region,
                memory,
                written,
                uncommitted,
                _env: env,
            }
        }

        /// Compare against both inventories, including every file in an encoded flush.
        async fn store_parts(&self) -> ObjectParts {
            let layer = &self.region.access_layer;
            let dir = layer.build_region_dir(self.region.region_id);
            let mut parts = Vec::new();
            for file in self
                .written
                .file_metas
                .iter()
                .chain(&self.written.series_indexes)
            {
                for (path, size) in file.narthex_objects(&dir).unwrap() {
                    let bytes = layer.object_store().read(&path).await.unwrap().to_bytes();
                    assert_eq!(bytes.len() as u64, size);
                    parts.push((path, bytes));
                }
            }
            parts.sort_by(|left, right| left.0.cmp(&right.0));
            parts
        }

        async fn finish(self) {
            self.uncommitted.cleanup().await;
            self.engine.stop().await.unwrap();
        }
    }

    /// Only a Narthex flush with a window and an installed cache may write through, and it
    /// carries the flushed version's width and the region's storage alias.
    #[cfg(feature = "enterprise")]
    #[tokio::test]
    async fn test_narthex_remote_write_needs_a_flush_with_a_window() {
        let env = SchedulerEnv::new().await;
        let region_id = RegionId::new(1024, 7);
        let cache: RemoteCacheRef = Arc::new(InMemoryRemoteCache::default());
        let writer = new_test_sst_writer(
            &env,
            region_id,
            FlushReason::EngineFull,
            cache_manager_with(cache.clone()),
        );
        let narthex = RegionOptions {
            sst_format: Some(FormatType::Narthex),
            storage: Some("S3".to_string()),
            ..Default::default()
        };
        let hour = Some(std::time::Duration::from_secs(3600));
        let version = narthex_version(narthex.clone(), hour);

        let wiring = writer
            .narthex_remote_write(&version)
            .expect("a Narthex flush may write through");
        assert_eq!(wiring.region_id, region_id);
        assert_eq!(wiring.storage_name.as_deref(), Some("S3"));
        assert_eq!(wiring.time_window_size, 3600);
        let ctx = wiring.open().expect("a whole hour aligns");
        assert_eq!(ctx.logical_region_id, region_id);
        assert_eq!(ctx.time_window_size, 3600);
        assert_eq!(ctx.cache_window_start % 3600, 0);

        let parquet = RegionOptions {
            sst_format: Some(FormatType::Flat),
            ..narthex.clone()
        };
        assert!(
            writer
                .narthex_remote_write(&narthex_version(parquet, hour))
                .is_none(),
            "a Parquet SST keeps its own write-through policy"
        );
        assert!(
            writer
                .narthex_remote_write(&narthex_version(narthex.clone(), None))
                .is_none(),
            "a region without a window has no window to align"
        );

        let uncached = new_test_sst_writer(
            &env,
            region_id,
            FlushReason::EngineFull,
            Arc::new(CacheManager::default()),
        );
        assert!(uncached.narthex_remote_write(&version).is_none());

        let mut replay = new_test_sst_writer(
            &env,
            region_id,
            FlushReason::EngineFull,
            cache_manager_with(cache),
        );
        replay.kind = MemtableWriteKind::TailReplay;
        assert!(
            replay.narthex_remote_write(&version).is_none(),
            "a replayed WAL tail is not a flush"
        );
    }

    #[cfg(feature = "enterprise")]
    #[rstest::rstest]
    #[tokio::test]
    async fn test_narthex_flush_publishes_uploaded_parts(
        #[values(false, true)] encoded: bool,
        #[values(false, true)] staged: bool,
    ) {
        // Both the fixed input timestamps and the test clock lie in the epoch window.
        let flush = CachedNarthexFlush::flush(encoded, staged, Some("36500d"), 1000).await;
        assert_eq!(flush.written.encoded_part_count > 0, encoded);
        let parts = flush.store_parts().await;
        assert!(parts.iter().any(|(path, _)| path.ends_with(".samples")));
        assert!(parts.iter().any(|(path, _)| path.ends_with(".series")));
        flush.memory.wait_published(parts.len()).await;
        let mut published = flush.memory.published();
        published.sort_by(|left, right| left.0.cmp(&right.0));
        assert_eq!(published, parts);
        flush.finish().await;
    }

    /// A file that ends in another window than the current one is not shared.
    #[cfg(feature = "enterprise")]
    #[rstest::rstest]
    #[tokio::test]
    async fn test_narthex_flush_skips_a_historical_window(#[values(false, true)] encoded: bool) {
        let now = common_time::util::current_time_millis();
        let flush =
            CachedNarthexFlush::flush(encoded, false, Some("1d"), now - 10 * 24 * 3_600_000).await;
        assert!(!flush.store_parts().await.is_empty());
        flush.memory.assert_nothing_published().await;
        flush.finish().await;
    }

    /// A region without a window writes nothing through.
    #[cfg(feature = "enterprise")]
    #[rstest::rstest]
    #[tokio::test]
    async fn test_narthex_flush_without_a_window_publishes_nothing(
        #[values(false, true)] encoded: bool,
    ) {
        let now = common_time::util::current_time_millis();
        let flush = CachedNarthexFlush::flush(encoded, false, None, now).await;
        assert!(!flush.store_parts().await.is_empty());
        flush.memory.assert_nothing_published().await;
        flush.finish().await;
    }
}
