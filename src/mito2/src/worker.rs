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

//! Structs and utilities for writing regions.

mod handle_alter;
mod handle_apply_staging;
mod handle_bulk_insert;
mod handle_catchup;
mod handle_close;
mod handle_compaction;
mod handle_copy_region;
mod handle_create;
mod handle_drop;
mod handle_enter_staging;
mod handle_flush;
mod handle_manifest;
mod handle_open;
mod handle_rebuild_index;
mod handle_reload;
mod handle_remap;
mod handle_tail_replay;
mod handle_truncate;
mod handle_write;

#[cfg(test)]
pub(crate) use handle_catchup::persist_backfilled_metadata_and_notify_if_fenced;
pub(crate) use handle_drop::remove_region_dir_once;
#[cfg(test)]
pub(crate) use handle_write::{test_hooks as write_test_hooks, tests::MockLogStore};

use std::collections::{HashMap, HashSet, VecDeque};
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Weak};
use std::time::Duration;

use common_base::Plugins;
use common_error::ext::BoxedError;
use common_meta::key::SchemaMetadataManagerRef;
use common_runtime::JoinHandle;
use common_stat::get_total_memory_bytes;
use common_telemetry::{debug, error, info, warn};
use futures::future::{join_all, try_join_all};
use object_store::manager::ObjectStoreManagerRef;
use prometheus::{Histogram, IntGauge};
use rand::{Rng, rng};
use snafu::ResultExt;
use store_api::logstore::LogStore;
use store_api::region_engine::{
    SetRegionRoleStateResponse, SetRegionRoleStateSuccess, SettableRegionRoleState,
};
use store_api::storage::{FileId, RegionId};
use tokio::sync::mpsc::{Receiver, Sender};
use tokio::sync::{Mutex, Semaphore, mpsc, oneshot, watch};

#[cfg(feature = "enterprise")]
use crate::cache::remote_cache::RemoteCacheRef;
use crate::cache::write_cache::{WriteCache, WriteCacheRef};
use crate::cache::{CacheManager, CacheManagerRef, WriteCacheUploadStoreWrapperRef};
use crate::compaction::memory_manager::{CompactionMemoryManager, new_compaction_memory_manager};
use crate::compaction::{CancelCompactionResult, CompactionCoordinator, CompactionScheduler};
use crate::config::MitoConfig;
use crate::error::{self, CreateDirSnafu, JoinSnafu, Result, WorkerStoppedSnafu};
use crate::flush::{FlushScheduler, WriteBufferManagerImpl, WriteBufferManagerRef};
use crate::gc::{GcLimiter, GcLimiterRef};
use crate::lease::{GrantedLeases, NodeLease};
use crate::manifest::action::RegionEdit;
use crate::memtable::bulk::CompactDispatcher;
use crate::memtable::{MemtableBuilderProvider, MemtableId};
use crate::metrics::{REGION_COUNT, REQUEST_WAIT_TIME, WRITE_INFLIGHT_BATCHES, WRITE_STALLING};
use crate::region::opener::PartitionExprFetcherRef;
use crate::region::{
    CatchupRegions, CatchupRegionsRef, MitoRegion, MitoRegionRef, OpeningRegions,
    OpeningRegionsRef, RegionMap, RegionMapRef,
};
use crate::request::{
    BackgroundNotify, BuildIndexRequest, BulkInsertRequest, DdlRequest, OptionOutputTx,
    SenderBulkRequest, SenderDdlRequest, SenderWriteRequest, WorkerRequest, WorkerRequestWithTime,
};
use crate::schedule::CancellableTaskState;
use crate::schedule::scheduler::{LocalScheduler, SchedulerRef};
use crate::series_index::SeriesIndexTaskState;
use crate::series_index::cache::SeriesIndexCache;
use crate::series_index::spawn_series_index_tasks;
use crate::sst::file::RegionFileId;
use crate::sst::file_ref::FileReferenceManagerRef;
use crate::sst::index::IndexBuildScheduler;
use crate::sst::index::handler::IndexKindProviderRef;
use crate::sst::index::intermediate::IntermediateManager;
use crate::sst::index::puffin_manager::PuffinManagerFactory;
use crate::sst::index::registry::{IndexRegistry, IndexRegistryRef};
use crate::tail_replay::TailReplayLimits;
#[cfg(feature = "hdfs-object-store")]
use crate::temp_file_sweeper;
use crate::time_provider::{StdTimeProvider, TimeProviderRef};
use crate::wal::Wal;
use crate::worker::handle_flush::StagingRegionsRef;
use crate::worker::handle_manifest::RegionEditQueues;
use crate::worker::handle_reload::warn_reload_refused;
use crate::worker::handle_write::{DrainReason, InFlightWrites};

/// Identifier for a worker.
pub(crate) type WorkerId = u32;

pub(crate) const DROPPING_MARKER_FILE: &str = ".dropping";

/// Interval to check whether regions should flush.
pub(crate) const CHECK_REGION_INTERVAL: Duration = Duration::from_secs(60);
/// Max delay to check region periodical tasks.
pub(crate) const MAX_INITIAL_CHECK_DELAY_SECS: u64 = 60 * 3;

#[cfg_attr(doc, aquamarine::aquamarine)]
/// A fixed size group of [RegionWorkers](RegionWorker).
///
/// A worker group binds each region to a specific [RegionWorker] and sends
/// requests to region's dedicated worker.
///
/// ```mermaid
/// graph LR
///
/// RegionRequest -- Route by region id --> Worker0 & Worker1
///
/// subgraph MitoEngine
///     subgraph WorkerGroup
///         Worker0["RegionWorker 0"]
///         Worker1["RegionWorker 1"]
///     end
/// end
///
/// Chan0[" Request channel 0"]
/// Chan1[" Request channel 1"]
/// WorkerThread1["RegionWorkerLoop 1"]
///
/// subgraph WorkerThread0["RegionWorkerLoop 0"]
///     subgraph RegionMap["RegionMap (regions bound to worker 0)"]
///         Region0["Region 0"]
///         Region2["Region 2"]
///     end
///     Buffer0["RequestBuffer"]
///
///     Buffer0 -- modify regions --> RegionMap
/// end
///
/// Worker0 --> Chan0
/// Worker1 --> Chan1
/// Chan0 --> Buffer0
/// Chan1 --> WorkerThread1
/// ```
pub(crate) struct WorkerGroup {
    /// Workers of the group.
    workers: Vec<RegionWorker>,
    /// Flush background job pool.
    flush_job_pool: SchedulerRef,
    /// Compaction background job pool.
    compact_job_pool: Arc<CompactionCoordinator>,
    /// Scheduler for index build jobs.
    index_build_job_pool: SchedulerRef,
    /// Scheduler for file purgers.
    purge_scheduler: SchedulerRef,
    /// Cache.
    cache_manager: CacheManagerRef,
    /// File reference manager.
    file_ref_manager: FileReferenceManagerRef,
    /// Gc limiter to limit concurrent gc jobs.
    gc_limiter: GcLimiterRef,
    node_lease: Arc<NodeLease>,
    granted_leases: Arc<GrantedLeases>,
    /// Object store manager.
    object_store_manager: ObjectStoreManagerRef,
    /// Puffin manager factory.
    puffin_manager_factory: PuffinManagerFactory,
    /// Intermediate manager.
    intermediate_manager: IntermediateManager,
    /// Schema metadata manager.
    schema_metadata_manager: SchemaMetadataManagerRef,
    /// Limits of the tail replays the workers run.
    #[cfg(test)]
    tail_replay_limits: TailReplayLimits,
}

impl WorkerGroup {
    /// Starts a worker group.
    ///
    /// The number of workers should be power of two.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn start<S: LogStore>(
        data_home: &str,
        config: Arc<MitoConfig>,
        log_store: Arc<S>,
        object_store_manager: ObjectStoreManagerRef,
        schema_metadata_manager: SchemaMetadataManagerRef,
        file_ref_manager: FileReferenceManagerRef,
        partition_expr_fetcher: PartitionExprFetcherRef,
        plugins: Plugins,
    ) -> Result<WorkerGroup> {
        let (flush_sender, flush_receiver) = watch::channel(());
        let write_buffer_manager = Arc::new(
            WriteBufferManagerImpl::new(config.global_write_buffer_size.as_bytes() as usize)
                .with_notifier(flush_sender.clone()),
        );
        let puffin_manager_factory = PuffinManagerFactory::new(
            &config.index.aux_path,
            config.index.staging_size.as_bytes(),
            Some(config.index.write_buffer_size.as_bytes() as _),
            config.index.staging_ttl,
        )
        .await?;
        let intermediate_manager = IntermediateManager::init_fs(&config.index.aux_path)
            .await?
            .with_buffer_size(Some(config.index.write_buffer_size.as_bytes() as _));
        let index_build_job_pool =
            Arc::new(LocalScheduler::new(config.max_background_index_builds));
        if let Err(error) = reclaim_legacy_series_cache(data_home).await {
            warn!(error; "Failed to remove retired series-index cache in {data_home}");
        }
        let flush_job_pool = Arc::new(LocalScheduler::new(config.max_background_flushes));
        let compact_job_pool = Arc::new(CompactionCoordinator::new_local(
            config.max_background_compactions,
        ));
        let series_dispatch_semaphore =
            Arc::new(Semaphore::new(config.max_background_compactions.max(1)));
        let memtable_compact_dispatcher =
            Arc::new(CompactDispatcher::new(config.max_background_compactions));
        let flush_semaphore = Arc::new(Semaphore::new(config.max_background_flushes));
        let tail_replay_limits = TailReplayLimits::new(&config);
        // We use another scheduler to avoid purge jobs blocking other jobs.
        let purge_scheduler = Arc::new(LocalScheduler::new(config.max_background_purges));
        let upload_store_wrapper = plugins.get::<WriteCacheUploadStoreWrapperRef>();
        // An installed shared cache serves reads; a write bypass additionally
        // needs the per-plan window that comes with a remote compaction job.
        #[cfg(feature = "enterprise")]
        let remote_cache = plugins.get::<RemoteCacheRef>();
        let write_cache = write_cache_from_config(
            &config,
            puffin_manager_factory.clone(),
            intermediate_manager.clone(),
            upload_store_wrapper,
        )
        .await?;
        let cache_manager = Arc::new({
            let builder = CacheManager::builder()
                .sst_meta_cache_size(config.sst_meta_cache_size.as_bytes())
                .vector_cache_size(config.vector_cache_size.as_bytes())
                .page_cache_size(config.page_cache_size.as_bytes())
                .selector_result_cache_size(config.selector_result_cache_size.as_bytes())
                .range_result_cache_size(config.range_result_cache_size.as_bytes())
                .prefilter_result_cache_size(config.prefilter_result_cache_size.as_bytes())
                .index_metadata_size(config.index.metadata_cache_size.as_bytes())
                .index_content_size(config.index.content_cache_size.as_bytes())
                .index_content_page_size(config.index.content_cache_page_size.as_bytes())
                .index_result_cache_size(config.index.result_cache_size.as_bytes())
                .puffin_metadata_size(config.index.metadata_cache_size.as_bytes())
                .write_cache(write_cache);
            #[cfg(feature = "enterprise")]
            let builder = builder.remote_cache(remote_cache);
            builder.build()
        });
        let time_provider = Arc::new(StdTimeProvider);
        let total_memory = get_total_memory_bytes();
        let total_memory = if total_memory > 0 {
            total_memory as u64
        } else {
            0
        };
        let compaction_limit_bytes = config
            .experimental_compaction_memory_limit
            .resolve(total_memory);
        let compaction_memory_manager =
            Arc::new(new_compaction_memory_manager(compaction_limit_bytes));
        let gc_limiter = Arc::new(GcLimiter::new(config.gc.max_concurrent_gc_job));
        // A sweep waits for a permit while a GC job takes one without waiting, so
        // sharing the GC limiter would fail GC jobs and report sweeps as GC jobs.
        // A datanode that allows no concurrent GC job runs no sweep either: a
        // limiter of zero would never hand out the permit the task waits for.
        #[cfg(feature = "hdfs-object-store")]
        let sweep_limiter = (config.gc.max_concurrent_gc_job > 0)
            .then(|| Arc::new(Semaphore::new(config.gc.max_concurrent_gc_job)));
        let node_lease = Arc::new(NodeLease::default());
        let granted_leases = Arc::new(GrantedLeases::default());
        let staging_regions = StagingRegionsRef::default();
        let inflight_write_bytes = Arc::new(AtomicUsize::new(0));
        let wal = Wal::new(log_store);

        let series_index_cache = build_series_index_cache(&config);
        let workers = (0..config.num_workers)
            .map(|id| {
                let id_string = id.to_string();
                WorkerStarter {
                    id: id as WorkerId,
                    config: config.clone(),
                    wal: wal.clone(),
                    object_store_manager: object_store_manager.clone(),
                    write_buffer_manager: write_buffer_manager.clone(),
                    index_build_job_pool: index_build_job_pool.clone(),
                    flush_job_pool: flush_job_pool.clone(),
                    compact_job_pool: compact_job_pool.clone(),
                    series_dispatch_semaphore: series_dispatch_semaphore.clone(),
                    purge_scheduler: purge_scheduler.clone(),
                    memtable_compact_dispatcher: memtable_compact_dispatcher.clone(),
                    listener: WorkerListener::default(),
                    cache_manager: cache_manager.clone(),
                    compaction_memory_manager: compaction_memory_manager.clone(),
                    puffin_manager_factory: puffin_manager_factory.clone(),
                    intermediate_manager: intermediate_manager.clone(),
                    time_provider: time_provider.clone(),
                    flush_sender: flush_sender.clone(),
                    flush_receiver: flush_receiver.clone(),
                    plugins: plugins.clone(),
                    schema_metadata_manager: schema_metadata_manager.clone(),
                    series_index_cache: series_index_cache.clone(),
                    file_ref_manager: file_ref_manager.clone(),
                    partition_expr_fetcher: partition_expr_fetcher.clone(),
                    flush_semaphore: flush_semaphore.clone(),
                    tail_replay_limits: tail_replay_limits.clone(),
                    #[cfg(feature = "hdfs-object-store")]
                    sweep_limiter: sweep_limiter.clone(),
                    node_lease: node_lease.clone(),
                    granted_leases: granted_leases.clone(),
                    staging_regions: staging_regions.clone(),
                    inflight_write_bytes: inflight_write_bytes.clone(),
                    stalling_count: WRITE_STALLING.with_label_values(&[&id_string]),
                }
                .start()
            })
            .collect::<Result<Vec<_>>>()?;

        Ok(WorkerGroup {
            workers,
            flush_job_pool,
            compact_job_pool,
            index_build_job_pool,
            purge_scheduler,
            cache_manager,
            file_ref_manager,
            gc_limiter,
            node_lease,
            granted_leases,
            #[cfg(test)]
            tail_replay_limits,
            object_store_manager,
            puffin_manager_factory,
            intermediate_manager,
            schema_metadata_manager,
        })
    }

    /// Stops the worker group.
    pub(crate) async fn stop(&self) -> Result<()> {
        info!("Stop region worker group");

        // TODO(yingwen): Do we need to stop gracefully?
        // Stops the scheduler gracefully.
        self.compact_job_pool.stop().await?;
        // Stops the scheduler gracefully.
        self.flush_job_pool.stop(true).await?;
        // Cancels queued edit preloads and their workers before stopping the purge scheduler,
        // so dropping their last FileHandle can still schedule a retired SST purge.
        if let Some(cache) = self.cache_manager.write_cache() {
            cache.stop_edit_preload().await;
        }
        // Stops the purge scheduler gracefully.
        self.purge_scheduler.stop(true).await?;
        // Stops the index build job pool gracefully.
        self.index_build_job_pool.stop(true).await?;

        try_join_all(self.workers.iter().map(|worker| worker.stop())).await?;

        Ok(())
    }

    /// Submits a request to a worker in the group.
    pub(crate) async fn submit_to_worker(
        &self,
        region_id: RegionId,
        request: WorkerRequest,
    ) -> Result<()> {
        self.worker(region_id).submit_request(request).await
    }

    /// Submits the writes of one request, those of each worker in one message, so that the
    /// worker handles them in one batch. The messages are sent concurrently, so a full worker
    /// queue holds back no other worker. A write whose worker has stopped receives the error a
    /// write submitted on its own gets.
    pub(crate) async fn submit_writes(&self, writes: Vec<SenderWriteRequest>) {
        let mut writes_by_worker: HashMap<usize, Vec<SenderWriteRequest>> = HashMap::new();
        for write in writes {
            let index = region_id_to_index(write.request.region_id, self.workers.len());
            writes_by_worker.entry(index).or_default().push(write);
        }
        join_all(
            writes_by_worker
                .into_iter()
                .map(|(index, writes)| async move {
                    let worker = &self.workers[index];
                    let Err(request) = worker
                        .try_submit_request(WorkerRequest::BatchWrite(writes))
                        .await
                    else {
                        return;
                    };
                    let WorkerRequest::BatchWrite(writes) = request else {
                        unreachable!("the worker returns the request it was given");
                    };
                    for write in writes {
                        write
                            .sender
                            .send(WorkerStoppedSnafu { id: worker.id }.fail());
                    }
                }),
        )
        .await;
    }

    /// Returns true if the specific region exists.
    pub(crate) fn is_region_exists(&self, region_id: RegionId) -> bool {
        self.worker(region_id).is_region_exists(region_id)
    }

    /// Returns true if the specific region is opening.
    pub(crate) fn is_region_opening(&self, region_id: RegionId) -> bool {
        self.worker(region_id).is_region_opening(region_id)
    }

    /// Returns true if the specific region is catching up.
    pub(crate) fn is_region_catching_up(&self, region_id: RegionId) -> bool {
        self.worker(region_id).is_region_catching_up(region_id)
    }

    /// Returns region of specific `region_id`.
    ///
    /// This method should not be public.
    pub(crate) fn get_region(&self, region_id: RegionId) -> Option<MitoRegionRef> {
        self.worker(region_id).get_region(region_id)
    }

    /// Returns cache of the group.
    pub(crate) fn cache_manager(&self) -> CacheManagerRef {
        self.cache_manager.clone()
    }

    pub(crate) fn file_ref_manager(&self) -> FileReferenceManagerRef {
        self.file_ref_manager.clone()
    }

    pub(crate) fn gc_limiter(&self) -> GcLimiterRef {
        self.gc_limiter.clone()
    }

    pub(crate) fn node_lease(&self) -> &NodeLease {
        &self.node_lease
    }

    /// Returns the latest lease each region of this group received.
    pub(crate) fn granted_leases(&self) -> &GrantedLeases {
        &self.granted_leases
    }

    /// Returns the limits of the tail replays the workers run.
    #[cfg(test)]
    pub(crate) fn tail_replay_limits(&self) -> &TailReplayLimits {
        &self.tail_replay_limits
    }

    /// Tells the worker of `region` that a lease ended its wait for its Leader lease, without
    /// waiting.
    pub(crate) fn notify_leader_lease_wait_ended(&self, region: &MitoRegionRef) {
        handle_catchup::notify_leader_lease_wait_ended(
            &self.worker(region.region_id).sender,
            region,
        );
    }

    /// Asks the worker of `region` to replay its pending tails, if it has any, without waiting.
    pub(crate) fn notify_writable(&self, region: &MitoRegionRef) {
        handle_tail_replay::notify_writable(&self.worker(region.region_id).sender, region);
    }

    pub(crate) fn node_lease_permit(&self) -> Arc<NodeLease> {
        self.node_lease.clone()
    }

    /// Asks the worker of `region` to cancel its tail replay, if one runs, without waiting.
    pub(crate) fn notify_cannot_replay(&self, region: &MitoRegionRef) {
        handle_tail_replay::notify_cannot_replay(&self.worker(region.region_id).sender, region);
    }

    /// Get worker for specific `region_id`.
    pub(crate) fn worker(&self, region_id: RegionId) -> &RegionWorker {
        let index = region_id_to_index(region_id, self.workers.len());

        &self.workers[index]
    }

    pub(crate) fn all_regions(&self) -> impl Iterator<Item = MitoRegionRef> + use<'_> {
        self.workers
            .iter()
            .flat_map(|worker| worker.regions.list_regions())
    }

    pub(crate) fn region_weak_refs(&self) -> impl Iterator<Item = Weak<MitoRegion>> + use<'_> {
        self.workers
            .iter()
            .flat_map(|worker| worker.regions.region_weak_refs())
    }

    pub(crate) fn object_store_manager(&self) -> &ObjectStoreManagerRef {
        &self.object_store_manager
    }

    pub(crate) fn puffin_manager_factory(&self) -> &PuffinManagerFactory {
        &self.puffin_manager_factory
    }

    pub(crate) fn intermediate_manager(&self) -> &IntermediateManager {
        &self.intermediate_manager
    }

    pub(crate) fn schema_metadata_manager(&self) -> &SchemaMetadataManagerRef {
        &self.schema_metadata_manager
    }
}

// Tests methods.
#[cfg(any(test, feature = "test"))]
impl WorkerGroup {
    /// Starts a worker group with `write_buffer_manager` and `listener` for tests.
    ///
    /// The number of workers should be power of two.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn start_for_test<S: LogStore>(
        data_home: &str,
        config: Arc<MitoConfig>,
        log_store: Arc<S>,
        object_store_manager: ObjectStoreManagerRef,
        write_buffer_manager: Option<WriteBufferManagerRef>,
        listener: Option<crate::engine::listener::EventListenerRef>,
        schema_metadata_manager: SchemaMetadataManagerRef,
        file_ref_manager: FileReferenceManagerRef,
        time_provider: TimeProviderRef,
        partition_expr_fetcher: PartitionExprFetcherRef,
    ) -> Result<WorkerGroup> {
        let (flush_sender, flush_receiver) = watch::channel(());
        let write_buffer_manager = write_buffer_manager.unwrap_or_else(|| {
            Arc::new(
                WriteBufferManagerImpl::new(config.global_write_buffer_size.as_bytes() as usize)
                    .with_notifier(flush_sender.clone()),
            )
        });
        let index_build_job_pool =
            Arc::new(LocalScheduler::new(config.max_background_index_builds));
        if let Err(error) = reclaim_legacy_series_cache(data_home).await {
            warn!(error; "Failed to remove retired series-index cache in {data_home}");
        }
        let flush_job_pool = Arc::new(LocalScheduler::new(config.max_background_flushes));
        let memtable_compact_dispatcher =
            Arc::new(CompactDispatcher::new(config.max_background_compactions));
        let compact_job_pool = Arc::new(CompactionCoordinator::new_local(
            config.max_background_compactions,
        ));
        let series_dispatch_semaphore =
            Arc::new(Semaphore::new(config.max_background_compactions.max(1)));
        let flush_semaphore = Arc::new(Semaphore::new(config.max_background_flushes));
        let tail_replay_limits = TailReplayLimits::new(&config);
        let purge_scheduler = Arc::new(LocalScheduler::new(config.max_background_flushes));
        let puffin_manager_factory = PuffinManagerFactory::new(
            &config.index.aux_path,
            config.index.staging_size.as_bytes(),
            Some(config.index.write_buffer_size.as_bytes() as _),
            config.index.staging_ttl,
        )
        .await?;
        let intermediate_manager = IntermediateManager::init_fs(&config.index.aux_path)
            .await?
            .with_buffer_size(Some(config.index.write_buffer_size.as_bytes() as _));
        let write_cache = write_cache_from_config(
            &config,
            puffin_manager_factory.clone(),
            intermediate_manager.clone(),
            None,
        )
        .await?;
        let cache_manager = Arc::new(
            CacheManager::builder()
                .sst_meta_cache_size(config.sst_meta_cache_size.as_bytes())
                .vector_cache_size(config.vector_cache_size.as_bytes())
                .page_cache_size(config.page_cache_size.as_bytes())
                .selector_result_cache_size(config.selector_result_cache_size.as_bytes())
                .range_result_cache_size(config.range_result_cache_size.as_bytes())
                .prefilter_result_cache_size(config.prefilter_result_cache_size.as_bytes())
                .write_cache(write_cache)
                .build(),
        );
        let total_memory = get_total_memory_bytes();
        let total_memory = if total_memory > 0 {
            total_memory as u64
        } else {
            0
        };
        let compaction_limit_bytes = config
            .experimental_compaction_memory_limit
            .resolve(total_memory);
        let compaction_memory_manager =
            Arc::new(new_compaction_memory_manager(compaction_limit_bytes));
        let gc_limiter = Arc::new(GcLimiter::new(config.gc.max_concurrent_gc_job));
        // A sweep waits for a permit while a GC job takes one without waiting, so
        // sharing the GC limiter would fail GC jobs and report sweeps as GC jobs.
        // A datanode that allows no concurrent GC job runs no sweep either: a
        // limiter of zero would never hand out the permit the task waits for.
        #[cfg(feature = "hdfs-object-store")]
        let sweep_limiter = (config.gc.max_concurrent_gc_job > 0)
            .then(|| Arc::new(Semaphore::new(config.gc.max_concurrent_gc_job)));
        let node_lease = Arc::new(NodeLease::default());
        let granted_leases = Arc::new(GrantedLeases::default());
        let staging_regions = StagingRegionsRef::default();
        let inflight_write_bytes = Arc::new(AtomicUsize::new(0));
        let wal = Wal::new(log_store);
        let series_index_cache = build_series_index_cache(&config);
        let workers = (0..config.num_workers)
            .map(|id| {
                #[cfg(test)]
                let stalling_count = IntGauge::new("test_write_stalling", "test").unwrap();
                #[cfg(not(test))]
                let stalling_count = {
                    let id_string = id.to_string();
                    WRITE_STALLING.with_label_values(&[&id_string])
                };
                WorkerStarter {
                    id: id as WorkerId,
                    config: config.clone(),
                    wal: wal.clone(),
                    object_store_manager: object_store_manager.clone(),
                    write_buffer_manager: write_buffer_manager.clone(),
                    index_build_job_pool: index_build_job_pool.clone(),
                    flush_job_pool: flush_job_pool.clone(),
                    compact_job_pool: compact_job_pool.clone(),
                    series_dispatch_semaphore: series_dispatch_semaphore.clone(),
                    purge_scheduler: purge_scheduler.clone(),
                    memtable_compact_dispatcher: memtable_compact_dispatcher.clone(),
                    listener: WorkerListener::new(listener.clone()),
                    cache_manager: cache_manager.clone(),
                    compaction_memory_manager: compaction_memory_manager.clone(),
                    puffin_manager_factory: puffin_manager_factory.clone(),
                    intermediate_manager: intermediate_manager.clone(),
                    time_provider: time_provider.clone(),
                    flush_sender: flush_sender.clone(),
                    flush_receiver: flush_receiver.clone(),
                    plugins: Plugins::new(),
                    schema_metadata_manager: schema_metadata_manager.clone(),
                    series_index_cache: series_index_cache.clone(),
                    file_ref_manager: file_ref_manager.clone(),
                    partition_expr_fetcher: partition_expr_fetcher.clone(),
                    flush_semaphore: flush_semaphore.clone(),
                    tail_replay_limits: tail_replay_limits.clone(),
                    #[cfg(feature = "hdfs-object-store")]
                    sweep_limiter: sweep_limiter.clone(),
                    node_lease: node_lease.clone(),
                    granted_leases: granted_leases.clone(),
                    staging_regions: staging_regions.clone(),
                    inflight_write_bytes: inflight_write_bytes.clone(),
                    stalling_count,
                }
                .start()
            })
            .collect::<Result<Vec<_>>>()?;

        Ok(WorkerGroup {
            workers,
            flush_job_pool,
            compact_job_pool,
            index_build_job_pool,
            purge_scheduler,
            cache_manager,
            file_ref_manager,
            gc_limiter,
            node_lease,
            granted_leases,
            #[cfg(test)]
            tail_replay_limits,
            object_store_manager,
            puffin_manager_factory,
            intermediate_manager,
            schema_metadata_manager,
        })
    }

    /// Returns the purge scheduler.
    pub(crate) fn purge_scheduler(&self) -> &SchedulerRef {
        &self.purge_scheduler
    }

    #[cfg(test)]
    pub(crate) fn stalling_count(&self, region_id: RegionId) -> i64 {
        self.worker(region_id).stalling_count.get()
    }

    /// Makes the worker of the region refuse requests as a stopped worker does.
    #[cfg(test)]
    pub(crate) fn refuse_requests(&self, region_id: RegionId) {
        self.worker(region_id).set_running(false);
    }
}

fn region_id_to_index(id: RegionId, num_workers: usize) -> usize {
    ((id.table_id() as usize % num_workers) + (id.region_number() as usize % num_workers))
        % num_workers
}

/// Reclaim the retired, versioned local sidecar cache. Only numeric region directories
/// belong to this format. Leave unrelated directories and the cache mount itself intact.
async fn reclaim_legacy_series_cache(data_home: &str) -> std::io::Result<()> {
    let root = Path::new(data_home).join("series_index");
    let marker = root.join("version");
    match tokio::fs::read(&marker).await {
        Ok(version) if version == b"1" => {}
        Ok(_) => return Ok(()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(e),
    }
    let mut entries = tokio::fs::read_dir(root).await?;
    while let Some(entry) = entries.next_entry().await? {
        let name = entry.file_name();
        if name
            .to_str()
            .is_some_and(|s| s.parse::<u64>().is_ok_and(|id| id.to_string() == s))
            && entry.file_type().await?.is_dir()
        {
            tokio::fs::remove_dir_all(entry.path()).await?;
        }
    }
    // An interrupted cleanup retries the remaining region directories on the next start.
    tokio::fs::remove_file(marker).await
}

pub async fn write_cache_from_config(
    config: &MitoConfig,
    puffin_manager_factory: PuffinManagerFactory,
    intermediate_manager: IntermediateManager,
    upload_store_wrapper: Option<WriteCacheUploadStoreWrapperRef>,
) -> Result<Option<WriteCacheRef>> {
    if !config.enable_write_cache {
        return Ok(None);
    }

    tokio::fs::create_dir_all(Path::new(&config.write_cache_path))
        .await
        .context(CreateDirSnafu {
            dir: &config.write_cache_path,
        })?;

    let cache = WriteCache::new_fs(
        &config.write_cache_path,
        config.write_cache_size,
        config.write_cache_ttl,
        Some(config.index_cache_percent),
        config.enable_refill_cache_on_read,
        puffin_manager_factory,
        intermediate_manager,
        config.manifest_cache_size,
    )
    .await?
    .with_upload_store_wrapper(upload_store_wrapper)
    .with_edit_preload(
        config.ingested_file_preload_concurrency,
        config.ingested_file_preload_max_bandwidth,
    );
    Ok(Some(Arc::new(cache)))
}

/// Computes a initial check delay for a worker.
pub(crate) fn worker_init_check_delay() -> Duration {
    let init_check_delay = rng().random_range(0..MAX_INITIAL_CHECK_DELAY_SECS);
    Duration::from_secs(init_check_delay)
}

/// Builds the process-wide series index cache.
///
/// A cache the configuration cannot honour is disabled with a warning: a write must never fail
/// because an optimization could not be set up.
fn build_series_index_cache(config: &MitoConfig) -> Option<Arc<SeriesIndexCache>> {
    let size = config.experimental_series_index_cache_size.as_bytes() as usize;
    if size == 0 {
        return None;
    }
    let bucket = config.experimental_series_index_coverage_bucket;
    let seconds = i64::try_from(bucket.as_secs()).ok();
    let Some(seconds) = seconds else {
        warn!("Disable the series index cache: coverage bucket {bucket:?} does not fit in seconds");
        return None;
    };
    match SeriesIndexCache::new(size, seconds, "datanode") {
        Ok(cache) => Some(cache),
        Err(error) => {
            warn!(error; "Disable the series index cache");
            None
        }
    }
}

/// Constructs the shared registry for region creation and index maintenance.
fn index_registry(
    config: &MitoConfig,
    provider: Option<IndexKindProviderRef>,
) -> Result<IndexRegistryRef> {
    IndexRegistry::from_config(config, provider).map(Arc::new)
}

/// Worker start config.
struct WorkerStarter<S> {
    id: WorkerId,
    config: Arc<MitoConfig>,
    wal: Wal<S>,
    object_store_manager: ObjectStoreManagerRef,
    write_buffer_manager: WriteBufferManagerRef,
    compact_job_pool: Arc<CompactionCoordinator>,
    /// Node-wide admission limit for in-flight series-index merges.
    series_dispatch_semaphore: Arc<Semaphore>,
    index_build_job_pool: SchedulerRef,
    flush_job_pool: SchedulerRef,
    purge_scheduler: SchedulerRef,
    memtable_compact_dispatcher: Arc<CompactDispatcher>,
    listener: WorkerListener,
    cache_manager: CacheManagerRef,
    compaction_memory_manager: Arc<CompactionMemoryManager>,
    puffin_manager_factory: PuffinManagerFactory,
    intermediate_manager: IntermediateManager,
    time_provider: TimeProviderRef,
    /// Watch channel sender to notify workers to handle stalled requests.
    flush_sender: watch::Sender<()>,
    /// Watch channel receiver to wait for background flush job.
    flush_receiver: watch::Receiver<()>,
    plugins: Plugins,
    schema_metadata_manager: SchemaMetadataManagerRef,
    series_index_cache: Option<Arc<SeriesIndexCache>>,
    file_ref_manager: FileReferenceManagerRef,
    partition_expr_fetcher: PartitionExprFetcherRef,
    flush_semaphore: Arc<Semaphore>,
    /// Limits of the node's tail replays.
    tail_replay_limits: TailReplayLimits,
    #[cfg(feature = "hdfs-object-store")]
    /// Limiter for the temporary file sweeps, or `None` if the datanode allows
    /// no concurrent GC job.
    sweep_limiter: Option<Arc<Semaphore>>,
    node_lease: Arc<NodeLease>,
    granted_leases: Arc<GrantedLeases>,
    staging_regions: StagingRegionsRef,
    /// Estimated size of the writes in flight in all workers.
    inflight_write_bytes: Arc<AtomicUsize>,
    stalling_count: IntGauge,
}

impl<S: LogStore> WorkerStarter<S> {
    /// Starts a region worker and its background thread.
    fn start(self) -> Result<RegionWorker> {
        let regions = Arc::new(RegionMap::default());
        let opening_regions = Arc::new(OpeningRegions::default());
        let catchup_regions = Arc::new(CatchupRegions::default());
        let (sender, receiver) = mpsc::channel(self.config.worker_channel_size);

        let running = Arc::new(AtomicBool::new(true));
        let (mut state, series_index_receiver) =
            SeriesIndexTaskState::new(self.id, self.config.worker_channel_size);
        state.worker = Some(sender.clone());
        let series_index_task_state = Arc::new(state);
        let series_index_handle = spawn_series_index_tasks(
            self.id,
            self.cache_manager.write_cache().cloned(),
            regions.clone(),
            self.schema_metadata_manager.clone(),
            series_index_task_state.clone(),
            series_index_receiver,
            self.config.experimental_series_index_maintenance_interval,
            self.time_provider.clone(),
            self.plugins.clone(),
            self.config.gc.unknown_file_lingering_time,
            self.series_dispatch_semaphore.clone(),
            self.series_index_cache.clone(),
        );
        let now = self.time_provider.current_time_millis();
        let id_string = self.id.to_string();
        #[cfg(test)]
        let worker_stalling_count = self.stalling_count.clone();
        let mut worker_thread = RegionWorkerLoop {
            id: self.id,
            config: self.config.clone(),
            regions: regions.clone(),
            copy_region_locks: handle_copy_region::CopyRegionLocks::default(),
            catchup_regions: catchup_regions.clone(),
            dropping_regions: Arc::new(RegionMap::default()),
            opening_regions: opening_regions.clone(),
            sender: sender.clone(),
            receiver,
            inflight_writes: InFlightWrites::new(
                self.id,
                self.inflight_write_bytes,
                WRITE_INFLIGHT_BATCHES.with_label_values(&[&id_string]),
            ),
            wal_flush_receiver: self.wal.subscribe_flush_candidates(),
            wal: self.wal,
            object_store_manager: self.object_store_manager.clone(),
            running: running.clone(),
            memtable_builder_provider: MemtableBuilderProvider::new(
                Some(self.write_buffer_manager.clone()),
                self.config.clone(),
                self.memtable_compact_dispatcher.clone(),
            ),
            purge_scheduler: self.purge_scheduler.clone(),
            write_buffer_manager: self.write_buffer_manager,
            index_build_scheduler: IndexBuildScheduler::new(
                self.index_build_job_pool,
                self.config.max_background_index_builds,
            ),
            series_index_task_state: series_index_task_state.clone(),
            flush_scheduler: FlushScheduler::new(self.flush_job_pool),
            compaction_scheduler: CompactionScheduler::new(
                self.compact_job_pool,
                sender.clone(),
                self.cache_manager.clone(),
                self.config.clone(),
                self.listener.clone(),
                self.plugins.clone(),
                self.compaction_memory_manager.clone(),
                self.config.experimental_compaction_on_exhausted,
            ),
            stalled_requests: StalledRequests::default(),
            listener: self.listener,
            cache_manager: self.cache_manager,
            puffin_manager_factory: self.puffin_manager_factory,
            intermediate_manager: self.intermediate_manager,
            time_provider: self.time_provider,
            last_periodical_check_millis: now,
            flush_sender: self.flush_sender,
            flush_receiver: self.flush_receiver,
            stalling_count: self.stalling_count,
            region_count: REGION_COUNT.with_label_values(&[&id_string]),
            request_wait_time: REQUEST_WAIT_TIME.with_label_values(&[&id_string]),
            region_edit_queues: RegionEditQueues::default(),
            pending_ddls: PendingDdls::default(),
            schema_metadata_manager: self.schema_metadata_manager,
            series_index_cache: self.series_index_cache,
            file_ref_manager: self.file_ref_manager.clone(),
            partition_expr_fetcher: self.partition_expr_fetcher,
            flush_semaphore: self.flush_semaphore,
            tail_replay_limits: self.tail_replay_limits,
            plugins: self.plugins,
            #[cfg(feature = "hdfs-object-store")]
            sweep_limiter: self.sweep_limiter,
            node_lease: self.node_lease,
            granted_leases: self.granted_leases,
            staging_regions: self.staging_regions,
            tail_replays: HashMap::new(),
            deferred_lease_work: HashMap::new(),
            series_cache_occupancy_task: None,
        };
        let handle = common_runtime::spawn_global(async move {
            worker_thread.run().await;
        });

        Ok(RegionWorker {
            id: self.id,
            regions,
            opening_regions,
            catchup_regions,
            sender,
            handle: Mutex::new(Some(handle)),
            series_index_handle: Mutex::new(Some(series_index_handle)),
            series_index_task_state,
            running,
            #[cfg(test)]
            memtable_compact_dispatcher: self.memtable_compact_dispatcher.clone(),
            #[cfg(test)]
            stalling_count: worker_stalling_count,
        })
    }
}

/// Worker to write and alter regions bound to it.
pub(crate) struct RegionWorker {
    /// Id of the worker.
    id: WorkerId,
    /// Regions bound to the worker.
    regions: RegionMapRef,
    /// The opening regions.
    opening_regions: OpeningRegionsRef,
    /// The catching up regions.
    catchup_regions: CatchupRegionsRef,
    /// Request sender.
    sender: Sender<WorkerRequestWithTime>,
    /// Handle to the worker thread.
    handle: Mutex<Option<JoinHandle<()>>>,
    /// Handle to the sequential series-index task.
    series_index_handle: Mutex<Option<JoinHandle<()>>>,
    /// Controls the worker-owned series-index task.
    series_index_task_state: Arc<SeriesIndexTaskState>,
    /// Whether to run the worker thread.
    running: Arc<AtomicBool>,
    #[cfg(test)]
    /// Dispatcher for bulk memtable compactions, shared by all workers in the group.
    /// Kept only so tests can check that every worker holds the same one.
    memtable_compact_dispatcher: Arc<CompactDispatcher>,
    #[cfg(test)]
    stalling_count: IntGauge,
}

impl RegionWorker {
    /// Returns the number of requests waiting in the worker's channel.
    #[cfg(test)]
    pub(crate) fn queued_requests(&self) -> usize {
        self.sender.max_capacity() - self.sender.capacity()
    }

    /// Submits request to background worker thread.
    async fn submit_request(&self, request: WorkerRequest) -> Result<()> {
        self.try_submit_request(request)
            .await
            .map_err(|_| WorkerStoppedSnafu { id: self.id }.build())
    }

    /// Submits request to background worker thread, or returns it if the worker is stopped.
    async fn try_submit_request(
        &self,
        request: WorkerRequest,
    ) -> std::result::Result<(), WorkerRequest> {
        if !self.is_running() {
            return Err(request);
        }
        let request_with_time = WorkerRequestWithTime::new(request);
        if let Err(mpsc::error::SendError(request_with_time)) =
            self.sender.send(request_with_time).await
        {
            warn!(
                "Worker {} is already exited but the running flag is still true",
                self.id
            );
            // Manually set the running flag to false to avoid printing more warning logs.
            self.set_running(false);
            self.series_index_task_state.stop();
            return Err(request_with_time.request);
        }

        Ok(())
    }

    /// Stop the worker.
    ///
    /// This method waits until the worker thread exists.
    async fn stop(&self) -> Result<()> {
        let handle = self.handle.lock().await.take();
        self.set_running(false);
        self.series_index_task_state.stop();

        let mut worker_result = Ok(());
        if let Some(handle) = handle {
            info!("Stop region worker {}", self.id);

            if self
                .sender
                .send(WorkerRequestWithTime::new(WorkerRequest::Stop))
                .await
                .is_err()
            {
                warn!("Worker {} is already exited before stop", self.id);
            }

            worker_result = handle.await.context(JoinSnafu);
        }
        let series_index_result = if let Some(handle) = self.series_index_handle.lock().await.take()
        {
            handle.await.context(JoinSnafu)
        } else {
            Ok(())
        };
        worker_result?;
        series_index_result?;

        Ok(())
    }

    /// Returns true if the worker is still running.
    fn is_running(&self) -> bool {
        self.running.load(Ordering::Relaxed)
    }

    /// Sets whether the worker is still running.
    fn set_running(&self, value: bool) {
        self.running.store(value, Ordering::Relaxed)
    }

    /// Returns true if the worker contains specific region.
    fn is_region_exists(&self, region_id: RegionId) -> bool {
        self.regions.is_region_exists(region_id)
    }

    /// Returns true if the region is opening.
    fn is_region_opening(&self, region_id: RegionId) -> bool {
        self.opening_regions.is_region_exists(region_id)
    }

    /// Returns true if the region is catching up.
    fn is_region_catching_up(&self, region_id: RegionId) -> bool {
        self.catchup_regions.is_region_exists(region_id)
    }

    /// Returns region of specific `region_id`.
    fn get_region(&self, region_id: RegionId) -> Option<MitoRegionRef> {
        self.regions.get_region(region_id)
    }

    #[cfg(test)]
    /// Returns the [OpeningRegionsRef].
    pub(crate) fn opening_regions(&self) -> &OpeningRegionsRef {
        &self.opening_regions
    }

    #[cfg(test)]
    /// Returns the [CatchupRegionsRef].
    pub(crate) fn catchup_regions(&self) -> &CatchupRegionsRef {
        &self.catchup_regions
    }

    #[cfg(test)]
    pub(crate) fn regions(&self) -> &RegionMapRef {
        &self.regions
    }
}

impl Drop for RegionWorker {
    fn drop(&mut self) {
        self.series_index_task_state.stop();
        if self.is_running() {
            self.set_running(false);
            // Once we drop the sender, the worker thread will receive a disconnected error.
        }
    }
}

type RequestBuffer = Vec<WorkerRequest>;

/// Buffer for stalled write requests.
///
/// Maintains stalled write requests, their estimated size, and the regions whose writes wait for
/// the end of staging to drain them.
#[derive(Default)]
pub(crate) struct StalledRequests {
    /// Stalled requests.
    /// Remember to use `StalledRequests::stalled_count()` to get the total number of stalled requests
    /// instead of `StalledRequests::requests.len()`.
    ///
    /// Key: RegionId
    /// Value: (estimated size, stalled requests)
    pub(crate) requests:
        HashMap<RegionId, (usize, Vec<SenderWriteRequest>, Vec<SenderBulkRequest>)>,
    /// Estimated size of all stalled requests.
    pub(crate) estimated_size: usize,
    /// Regions with writes stalled while they were ending staging. Later writes of these regions
    /// stall behind them until [BackgroundNotify::StagingEnded] handles them, so they keep their
    /// order.
    staging_drains: HashSet<RegionId>,
}

impl StalledRequests {
    /// Returns the estimated size of stalled requests for a region.
    pub(crate) fn estimated_size(&self, region_id: &RegionId) -> usize {
        self.requests
            .get(region_id)
            .map(|(size, _, _)| *size)
            .unwrap_or_default()
    }

    /// Appends stalled requests.
    pub(crate) fn append(
        &mut self,
        requests: &mut Vec<SenderWriteRequest>,
        bulk_requests: &mut Vec<SenderBulkRequest>,
    ) {
        for req in requests.drain(..) {
            self.push(req);
        }
        for req in bulk_requests.drain(..) {
            self.push_bulk(req);
        }
    }

    /// Pushes a stalled request to the buffer.
    pub(crate) fn push(&mut self, req: SenderWriteRequest) {
        let (size, requests, _) = self.requests.entry(req.request.region_id).or_default();
        let req_size = req.request.estimated_size();
        *size += req_size;
        self.estimated_size += req_size;
        requests.push(req);
    }

    pub(crate) fn push_bulk(&mut self, req: SenderBulkRequest) {
        let region_id = req.region_id;
        let (size, _, requests) = self.requests.entry(region_id).or_default();
        let req_size = req.request.estimated_size();
        *size += req_size;
        self.estimated_size += req_size;
        requests.push(req);
    }

    /// Removes stalled requests of specific region.
    pub(crate) fn remove(
        &mut self,
        region_id: &RegionId,
    ) -> (Vec<SenderWriteRequest>, Vec<SenderBulkRequest>) {
        if let Some((size, write_reqs, bulk_reqs)) = self.requests.remove(region_id) {
            self.estimated_size -= size;
            (write_reqs, bulk_reqs)
        } else {
            (vec![], vec![])
        }
    }

    /// Returns the total number of all stalled requests.
    pub(crate) fn stalled_count(&self) -> usize {
        self.requests
            .values()
            .map(|(_, reqs, bulk_reqs)| reqs.len() + bulk_reqs.len())
            .sum()
    }

    /// Records that `region_id` stalled a write while ending staging, so its later writes stall
    /// behind it until [Self::remove_staging_drain].
    pub(crate) fn add_staging_drain(&mut self, region_id: RegionId) {
        self.staging_drains.insert(region_id);
    }

    /// Returns whether writes of `region_id` stall behind the ones it stalled while ending
    /// staging.
    pub(crate) fn has_staging_drain(&self, region_id: &RegionId) -> bool {
        self.staging_drains.contains(region_id)
    }

    /// Lets later writes of `region_id` through once the end of staging drains its stalled ones.
    pub(crate) fn remove_staging_drain(&mut self, region_id: &RegionId) {
        self.staging_drains.remove(region_id);
    }
}

/// Has the worker handle the writes it stalled while the region was ending staging, and waits
/// until it has. Await it only as `MitoRegion::end_staging` does.
async fn drain_ended_staging(sender: &Sender<WorkerRequestWithTime>, region_id: RegionId) {
    let (drained, wait) = oneshot::channel();
    let notify = WorkerRequest::Background {
        region_id,
        notify: BackgroundNotify::StagingEnded(drained),
    };
    let _ = sender.send(WorkerRequestWithTime::new(notify)).await;
    let _ = wait.await;
}

/// Maximum number of pending DDL requests per region.
pub(crate) const MAX_PENDING_DDLS_PER_REGION: usize = 128;

/// Lifecycle requests waiting for a region manifest operation to finish.
#[derive(Default)]
struct PendingDdls(HashMap<RegionId, VecDeque<SenderDdlRequest>>);

impl PendingDdls {
    fn enqueue(&mut self, ddl: SenderDdlRequest) -> std::result::Result<(), SenderDdlRequest> {
        let queue = self.0.entry(ddl.region_id).or_default();
        if queue.len() >= MAX_PENDING_DDLS_PER_REGION {
            return Err(ddl);
        }
        debug!(
            region_id = %ddl.region_id,
            request = ?ddl.request,
            queue_len = queue.len() + 1,
            "Deferring DDL behind region manifest work"
        );
        queue.push_back(ddl);
        Ok(())
    }

    fn pop_front(&mut self, region_id: RegionId) -> Option<SenderDdlRequest> {
        let queue = self.0.get_mut(&region_id)?;
        let ddl = queue.pop_front();
        if queue.is_empty() {
            self.0.remove(&region_id);
        }
        ddl
    }

    fn remove(&mut self, region_id: RegionId) -> Option<VecDeque<SenderDdlRequest>> {
        self.0.remove(&region_id)
    }

    fn contains_region(&self, region_id: RegionId) -> bool {
        self.0.contains_key(&region_id)
    }

    fn has_close(&self, region_id: RegionId) -> bool {
        self.0.get(&region_id).is_some_and(|queue| {
            queue
                .iter()
                .any(|ddl| matches!(ddl.request, DdlRequest::Close(_)))
        })
    }

    fn has_enter_staging(&self, region_id: RegionId) -> bool {
        self.0.get(&region_id).is_some_and(|queue| {
            queue
                .iter()
                .any(|ddl| matches!(ddl.request, DdlRequest::EnterStaging(_)))
        })
    }

    fn front_is_enter_staging(&self, region_id: RegionId) -> bool {
        self.0
            .get(&region_id)
            .and_then(VecDeque::front)
            .is_some_and(|ddl| matches!(ddl.request, DdlRequest::EnterStaging(_)))
    }

    fn take_closes(&mut self, region_id: RegionId) -> Vec<SenderDdlRequest> {
        let Some(mut queue) = self.0.remove(&region_id) else {
            return Vec::new();
        };
        let mut matching = Vec::new();
        let mut remaining = VecDeque::new();
        while let Some(ddl) = queue.pop_front() {
            if matches!(ddl.request, DdlRequest::Close(_)) {
                matching.push(ddl);
            } else {
                remaining.push_back(ddl);
            }
        }
        if !remaining.is_empty() {
            self.0.insert(region_id, remaining);
        }
        matching
    }
}

/// Background worker loop to handle requests.
struct RegionWorkerLoop<S> {
    /// Id of the worker.
    id: WorkerId,
    /// Engine config.
    config: Arc<MitoConfig>,
    /// Regions bound to the worker.
    regions: RegionMapRef,
    /// Serializes COPY through publication and installation, including across region reopen.
    /// Task guards remove entries when the last active or queued COPY finishes.
    copy_region_locks: handle_copy_region::CopyRegionLocks,
    /// Regions that are not yet fully dropped.
    dropping_regions: RegionMapRef,
    /// Regions that are opening.
    opening_regions: OpeningRegionsRef,
    /// Regions that are catching up.
    catchup_regions: CatchupRegionsRef,
    /// Request sender.
    sender: Sender<WorkerRequestWithTime>,
    /// Request receiver.
    receiver: Receiver<WorkerRequestWithTime>,
    /// Writes whose WAL append is in flight.
    inflight_writes: InFlightWrites,
    /// WAL of the engine.
    wal: Wal<S>,
    /// Shared WAL pressure candidates, independently of memory-pressure wakeups.
    wal_flush_receiver: watch::Receiver<Arc<[RegionId]>>,
    /// Manages object stores for manifest and SSTs.
    object_store_manager: ObjectStoreManagerRef,
    /// Whether the worker thread is still running.
    running: Arc<AtomicBool>,
    /// Memtable builder provider for each region.
    memtable_builder_provider: MemtableBuilderProvider,
    /// Background purge job scheduler.
    purge_scheduler: SchedulerRef,
    /// Engine write buffer manager.
    write_buffer_manager: WriteBufferManagerRef,
    /// Scheduler for index build task.
    index_build_scheduler: IndexBuildScheduler,
    /// Controls the worker-owned series-index task.
    series_index_task_state: Arc<SeriesIndexTaskState>,
    /// Schedules background flush requests.
    flush_scheduler: FlushScheduler,
    /// Scheduler for compaction tasks.
    compaction_scheduler: CompactionScheduler,
    /// Stalled write requests.
    stalled_requests: StalledRequests,
    /// Event listener for tests.
    listener: WorkerListener,
    /// Cache.
    cache_manager: CacheManagerRef,
    /// Puffin manager factory for index.
    puffin_manager_factory: PuffinManagerFactory,
    /// Intermediate manager for inverted index.
    intermediate_manager: IntermediateManager,
    /// Provider to get current time.
    time_provider: TimeProviderRef,
    /// Last time to check regions periodically.
    last_periodical_check_millis: i64,
    /// Watch channel sender to notify workers to handle stalled requests.
    flush_sender: watch::Sender<()>,
    /// Watch channel receiver to wait for background flush job.
    flush_receiver: watch::Receiver<()>,
    /// Gauge of stalling request count.
    stalling_count: IntGauge,
    /// Gauge of regions in the worker.
    region_count: IntGauge,
    /// Histogram of request wait time for this worker.
    request_wait_time: Histogram,
    /// Queues for region edit requests.
    region_edit_queues: RegionEditQueues,
    /// DDL requests waiting for the current manifest operation to finish.
    pending_ddls: PendingDdls,
    /// Database level metadata manager.
    schema_metadata_manager: SchemaMetadataManagerRef,
    /// Cache of the Narthex series index rows the flush path may omit.
    series_index_cache: Option<Arc<SeriesIndexCache>>,
    /// Datanode level file references manager.
    file_ref_manager: FileReferenceManagerRef,
    /// Partition expr fetcher used to backfill partition expr on open for compatibility.
    partition_expr_fetcher: PartitionExprFetcherRef,
    /// Semaphore to control flush concurrency.
    flush_semaphore: Arc<Semaphore>,
    /// Limits of the node's tail replays.
    tail_replay_limits: TailReplayLimits,
    /// Plugins for flush hooks.
    plugins: Plugins,
    #[cfg(feature = "hdfs-object-store")]
    /// Limiter for the temporary file sweeps, or `None` if the datanode allows
    /// no concurrent GC job.
    sweep_limiter: Option<Arc<Semaphore>>,
    node_lease: Arc<NodeLease>,
    granted_leases: Arc<GrantedLeases>,
    /// Staging regions of this node that have received writes.
    staging_regions: StagingRegionsRef,
    /// Running tail replays and the instances they replay, which stay here until they report
    /// their end.
    tail_replays: HashMap<RegionId, (MitoRegionRef, CancellableTaskState)>,
    /// Work due once a region is a writable leader with its Leader lease, which
    /// `sweep_deferred_lease_work` runs then. Close and drop remove it; a catchup that reopens or
    /// replaces the region keeps it.
    deferred_lease_work: HashMap<RegionId, DeferredLeaseWork>,
    /// Scan of the series index cache table that publishes its gauges, while one is running.
    ///
    /// The scan visits every slot, so it runs on the blocking pool instead of the worker's
    /// request loop, and a periodical check only starts one when the previous scan is done.
    series_cache_occupancy_task: Option<common_runtime::JoinHandle<()>>,
}

/// Work a region runs once it is a writable leader with its Leader lease.
#[derive(Default)]
pub(crate) struct DeferredLeaseWork {
    /// Whether to build the indexes of the region's files that lack them, as the wait for the
    /// Leader lease refused them.
    pub(crate) missing_index_pass: bool,
    /// Whether to save the metadata the opener backfilled.
    pub(crate) backfill: bool,
    /// Index build retries the region's state refused, without their result senders.
    pub(crate) retries: Vec<BuildIndexRequest>,
}

impl<S: LogStore> RegionWorkerLoop<S> {
    /// Publishes a loaded region together with its resident compaction state.
    fn register_region(&mut self, region: MitoRegionRef) {
        if let Some(old) = self.regions.get_region(region.region_id) {
            if !Arc::ptr_eq(&old, &region) {
                self.series_index_task_state.cancel_instance(&old);
                self.series_index_task_state.forget_wake(region.region_id);
                // A reload, catchup or create opens a region from a manifest this node did not
                // write, so a window cached against the replaced instance no longer names a row
                // this region publishes.
                if let Some(cache) = &self.series_index_cache {
                    cache.invalidate_owner(crate::series_index::cache::region_owner(
                        region.region_id,
                    ));
                }
            }
            old.deactivate_region_manifest_size_metric();
            old.deactivate_sst_layout_metrics();
            self.cancel_tail_replay(region.region_id);
        }

        self.compaction_scheduler.register_region(
            &region.version_control,
            &region.access_layer,
            &region.compaction_state,
        );
        self.regions.insert_region(region.clone());
        region.activate_region_manifest_size_metric();
        region.activate_sst_layout_metrics();
        // A create can open an existing region as a writable leader.
        self.maybe_replay_tails(region.region_id);
    }

    /// Starts the worker loop.
    async fn run(&mut self) {
        let init_check_delay = worker_init_check_delay();
        info!(
            "Start region worker thread {}, init_check_delay: {:?}",
            self.id, init_check_delay
        );
        self.last_periodical_check_millis += init_check_delay.as_millis() as i64;

        // Buffer to retrieve requests from receiver.
        let mut write_req_buffer: Vec<SenderWriteRequest> =
            Vec::with_capacity(self.config.worker_request_batch_size);
        let mut bulk_req_buffer: Vec<SenderBulkRequest> =
            Vec::with_capacity(self.config.worker_request_batch_size);
        let mut ddl_req_buffer: Vec<SenderDdlRequest> =
            Vec::with_capacity(self.config.worker_request_batch_size);
        let mut general_req_buffer: Vec<WorkerRequest> =
            RequestBuffer::with_capacity(self.config.worker_request_batch_size);

        while self.running.load(Ordering::Relaxed) {
            // The rows of an applied write moved from in flight to the memtables, so its regions
            // may no longer need to stall. If the engine's write buffer stalls now, the stalled
            // writes stay queued for a later retry.
            while self.inflight_writes.take_retry_stalled() {
                self.maybe_flush_worker();
                if !self.write_buffer_manager.should_stall() {
                    self.pipeline_stalled_requests().await;
                }
            }

            // Clear the buffer before handling next batch of requests.
            write_req_buffer.clear();
            ddl_req_buffer.clear();
            general_req_buffer.clear();
            let mut bulk_insert_req_num = 0;

            let max_wait_time = self.time_provider.wait_duration(CHECK_REGION_INTERVAL);
            let sleep = tokio::time::sleep(max_wait_time);
            tokio::pin!(sleep);

            tokio::select! {
                request_opt = self.receiver.recv() => {
                    match request_opt {
                        Some(request_with_time) => {
                            // Observe the wait time
                            let wait_time = request_with_time.created_at.elapsed();
                            self.request_wait_time.observe(wait_time.as_secs_f64());

                            match request_with_time.request {
                                WorkerRequest::Write(sender_req) => write_req_buffer.push(sender_req),
                                WorkerRequest::BatchWrite(sender_reqs) => write_req_buffer.extend(sender_reqs),
                                WorkerRequest::Ddl(sender_req) => ddl_req_buffer.push(sender_req),
                                WorkerRequest::BulkInserts(bulk_insert) => {
                                    bulk_insert_req_num += 1;
                                    self.buffer_bulk_insert_request(bulk_insert, &mut bulk_req_buffer)
                                        .await;
                                }
                                req => general_req_buffer.push(req),
                            }
                        },
                        // The channel is disconnected.
                        None => break,
                    }
                }
                recv_res = self.flush_receiver.changed() => {
                    if recv_res.is_err() {
                        // The channel is disconnected.
                        break;
                    } else {
                        // Also flush this worker if other workers trigger flush as this worker may have
                        // a large memtable to flush. We may not have chance to flush that memtable if we
                        // never write to this worker. So only flushing other workers may not release enough
                        // memory.
                        self.maybe_flush_worker();
                        // A flush job is finished, handles stalled requests.
                        self.pipeline_stalled_requests().await;
                        continue;
                    }
                }
                result = self.wal_flush_receiver.changed() => {
                    if result.is_err() {
                        break;
                    }
                    let candidates = self.wal_flush_receiver.borrow_and_update().clone();
                    if let Err(e) = self.flush_for_wal_pressure(&candidates) {
                        error!(e; "Failed to flush regions under WAL pressure");
                    }
                    #[cfg(any(test, feature = "test"))]
                    if let Some(listener) = &self.listener.listener {
                        for &region_id in candidates.iter() {
                            if self.regions.get_region(region_id).is_some() {
                                listener.on_wal_pressure_checked(
                                    region_id,
                                    self.flush_scheduler.is_flush_requested(region_id),
                                );
                            }
                        }
                    }
                    // Notifications reset the loop's sleep, so they must also
                    // check periodic work even when the candidate list is empty.
                    self.handle_periodical_tasks().await;
                    continue;
                }
                result = self.inflight_writes.wait_front() => {
                    self.apply_front_write(result).await;
                    // Completions reset the loop's sleep too.
                    self.handle_periodical_tasks().await;
                    continue;
                }
                _ = &mut sleep => {
                    // Timeout. Checks periodical tasks.
                    self.handle_periodical_tasks().await;
                    continue;
                }
            }

            if self.flush_receiver.has_changed().unwrap_or(false) {
                // Always checks whether we could process stalled requests to avoid a request
                // hangs too long.
                // If the channel is closed, do nothing.
                self.pipeline_stalled_requests().await;
            }

            // Try to recv more requests from the channel.
            for _ in 1..self.config.worker_request_batch_size {
                // We have received one request so we start from 1.
                match self.receiver.try_recv() {
                    Ok(request_with_time) => {
                        // Observe the wait time
                        let wait_time = request_with_time.created_at.elapsed();
                        self.request_wait_time.observe(wait_time.as_secs_f64());

                        match request_with_time.request {
                            WorkerRequest::Write(sender_req) => write_req_buffer.push(sender_req),
                            WorkerRequest::BatchWrite(sender_reqs) => {
                                write_req_buffer.extend(sender_reqs)
                            }
                            WorkerRequest::Ddl(sender_req) => ddl_req_buffer.push(sender_req),
                            WorkerRequest::BulkInserts(bulk_insert) => {
                                bulk_insert_req_num += 1;
                                self.buffer_bulk_insert_request(bulk_insert, &mut bulk_req_buffer)
                                    .await
                            }
                            req => general_req_buffer.push(req),
                        }
                    }
                    // We still need to handle remaining requests.
                    Err(_) => break,
                }
            }

            self.listener.on_recv_requests(
                write_req_buffer.len()
                    + ddl_req_buffer.len()
                    + general_req_buffer.len()
                    + bulk_insert_req_num,
            );

            self.handle_requests(
                &mut write_req_buffer,
                &mut ddl_req_buffer,
                &mut general_req_buffer,
                &mut bulk_req_buffer,
            )
            .await;
            self.sweep_deferred_lease_work().await;

            self.handle_periodical_tasks().await;
        }

        self.drain_writes(DrainReason::Stop).await;
        self.clean().await;

        info!("Exit region worker thread {}", self.id);
    }

    async fn buffer_bulk_insert_request(
        &mut self,
        bulk_insert: BulkInsertRequest,
        bulk_requests: &mut Vec<SenderBulkRequest>,
    ) {
        let BulkInsertRequest {
            metadata,
            request,
            sender,
        } = bulk_insert;

        if let Some(region_metadata) = metadata {
            self.handle_bulk_insert_batch(region_metadata, request, bulk_requests, sender)
                .await;
        } else {
            error!("Cannot find region metadata for {}", request.region_id);
            sender.send(
                error::RegionNotFoundSnafu {
                    region_id: request.region_id,
                }
                .fail(),
            );
        }
    }

    /// Dispatches and processes requests.
    ///
    /// `general_requests` should not contain categorized write, ddl, or bulk insert requests.
    async fn handle_requests(
        &mut self,
        write_requests: &mut Vec<SenderWriteRequest>,
        ddl_requests: &mut Vec<SenderDdlRequest>,
        general_requests: &mut Vec<WorkerRequest>,
        bulk_requests: &mut Vec<SenderBulkRequest>,
    ) {
        // Any request other than a write may change a region's state.
        if !general_requests.is_empty() {
            let reason = if general_requests
                .iter()
                .any(|req| matches!(req, WorkerRequest::Stop))
            {
                DrainReason::Stop
            } else {
                DrainReason::Request
            };
            self.drain_writes(reason).await;
        }
        for worker_req in general_requests.drain(..) {
            match worker_req {
                WorkerRequest::Write(_) | WorkerRequest::BatchWrite(_) | WorkerRequest::Ddl(_) => {
                    // These requests are categorized before dispatching general requests.
                    continue;
                }
                WorkerRequest::BulkInserts(_) => unreachable!("bulk inserts are buffered"),
                WorkerRequest::Background { region_id, notify } => {
                    if matches!(
                        &notify,
                        BackgroundNotify::RegionEdit(edit_result)
                            if edit_result.update_region_state
                    ) {
                        // Region state must be Editing when reach here.
                        // This call only moves write/bulk write request into stall queue. When region edit result
                        // is processed inside handle_background_notify and region state is switched back to Writable,
                        // stalled request will be processed before the next region edit is dequeued from
                        // RegionEditQueue immediately in handle_region_edit_result. It not only ensured pending writes
                        // are processed in time, but also prevents them from starvation.
                        // TODO(hl): maybe we need to merge those queues for pending requests like pending_ddl,
                        // region edits and stalled request, so we can simplify the coordination between these queues.
                        self.handle_buffered_region_write_requests(
                            &region_id,
                            write_requests,
                            bulk_requests,
                        )
                        .await;
                    }
                    // For background notify, we handle it directly.
                    self.handle_background_notify(region_id, notify).await;
                }
                WorkerRequest::SetRegionRoleStateGracefully {
                    region_id,
                    region_role_state,
                    sender,
                } => {
                    self.set_role_state_gracefully(region_id, region_role_state, sender)
                        .await;
                }
                WorkerRequest::EditRegion(request) => {
                    self.handle_incoming_region_edit(request);
                }
                WorkerRequest::FinalizeLeasePromotion { region_id, sender } => {
                    self.finalize_lease_promotion(region_id, sender);
                }
                WorkerRequest::PauseCompaction { region_id, sender } => {
                    self.compaction_scheduler
                        .pause_compaction(region_id, sender);
                }
                WorkerRequest::CancelCompaction {
                    region_id,
                    task_id,
                    sender,
                } => {
                    let result = match self.compaction_scheduler.cancel_task(region_id, &task_id) {
                        CancelCompactionResult::CancelIssued
                        | CancelCompactionResult::AlreadyCancelling => Ok(1),
                        CancelCompactionResult::NotFound => Ok(0),
                        CancelCompactionResult::TooLateToCancel => error::InvalidRequestSnafu {
                            region_id,
                            reason: format!(
                                "Compaction task {task_id} has crossed its commit boundary"
                            ),
                        }
                        .fail(),
                        CancelCompactionResult::Unsupported => error::UnsupportedOperationSnafu {
                            err_msg: format!(
                                "Cancellation of remote compaction task {task_id} is unsupported"
                            ),
                        }
                        .fail(),
                    };
                    sender.send(result);
                }
                WorkerRequest::DiscardPendingTails {
                    region_id,
                    node_id,
                    sender,
                } => {
                    self.handle_discard_pending_tails(region_id, node_id, sender);
                }
                WorkerRequest::Stop => {
                    debug_assert!(!self.running.load(Ordering::Relaxed));
                }
                WorkerRequest::SyncRegion(req) => {
                    self.handle_region_sync(req).await;
                }
                WorkerRequest::RemapManifests(req) => {
                    self.handle_remap_manifests_request(req);
                }
                WorkerRequest::CopyRegionFrom(req) => {
                    self.handle_copy_region_from_request(req);
                }
            }
        }

        // Handles all write requests first. So we can alter regions without
        // considering existing write requests.
        if ddl_requests.is_empty() {
            self.pipeline_write_requests(write_requests, bulk_requests)
                .await;
        } else {
            self.submit_write_requests(write_requests, bulk_requests, true)
                .await;
            self.drain_writes(DrainReason::Request).await;
        }

        for ddl in ddl_requests.drain(..) {
            let region_id = ddl.region_id;
            if self.should_defer_region_ddl(&ddl) {
                self.enqueue_region_ddl(ddl);
            } else {
                self.execute_ddl_request(ddl).await;
            }
            self.dispatch_pending_region_requests(region_id).await;
        }
    }

    /// Takes and handles all ddl requests.
    async fn handle_ddl_requests(&mut self, ddl_requests: &mut Vec<SenderDdlRequest>) {
        for ddl in ddl_requests.drain(..) {
            self.execute_ddl_request(ddl).await;
        }
    }

    /// Executes an admitted request, including requests handed back by a scheduler.
    async fn execute_ddl_request(&mut self, ddl: SenderDdlRequest) {
        let res = match ddl.request {
            DdlRequest::Create(req) => self.handle_create_request(ddl.region_id, req).await,
            DdlRequest::Drop(req) => {
                self.handle_drop_request(ddl.region_id, req, ddl.sender)
                    .await;
                return;
            }
            DdlRequest::Open((req, wal_entry_receiver)) => {
                self.handle_open_request(ddl.region_id, req, wal_entry_receiver, ddl.sender)
                    .await;
                return;
            }
            DdlRequest::OfflineCleanup(req) => {
                self.handle_offline_cleanup_request(ddl.region_id, req)
                    .await
            }
            DdlRequest::Close(req) => {
                self.handle_close_request(ddl.region_id, req, ddl.sender)
                    .await;
                return;
            }
            DdlRequest::Alter(req) => {
                self.execute_alter_request(ddl.region_id, req, ddl.sender)
                    .await;
                return;
            }
            DdlRequest::Flush(req) => {
                self.handle_flush_request(ddl.region_id, req, ddl.sender);
                return;
            }
            DdlRequest::Compact(req) => {
                self.handle_compaction_request(ddl.region_id, req, ddl.sender)
                    .await;
                return;
            }
            DdlRequest::BuildIndex(req) => {
                self.handle_build_index_request(ddl.region_id, req, ddl.sender)
                    .await;
                return;
            }
            DdlRequest::Truncate(req) => {
                self.handle_truncate_request(ddl.region_id, req, ddl.sender)
                    .await;
                return;
            }
            DdlRequest::Catchup((req, wal_entry_receiver, takeover)) => {
                self.handle_catchup_request(
                    ddl.region_id,
                    req,
                    wal_entry_receiver,
                    takeover,
                    ddl.sender,
                )
                .await;
                return;
            }
            DdlRequest::EnterStaging(req) => {
                self.handle_enter_staging_request(
                    ddl.region_id,
                    req.partition_directive,
                    ddl.sender,
                )
                .await;
                return;
            }
            DdlRequest::ApplyStagingManifest(req) => {
                self.handle_apply_staging_manifest_request(ddl.region_id, req, ddl.sender)
                    .await;
                return;
            }
        };

        ddl.sender.send(res);
    }

    /// Handle periodical tasks such as region auto flush.
    async fn handle_periodical_tasks(&mut self) {
        let interval = CHECK_REGION_INTERVAL.as_millis() as i64;
        if self
            .time_provider
            .elapsed_since(self.last_periodical_check_millis)
            < interval
        {
            return;
        }
        // A reload reads the region's last entry id, which must cover every acknowledged write.
        let (reloads, refused): (Vec<_>, Vec<_>) = self
            .regions
            .list_regions()
            .into_iter()
            .filter(|region| self.is_reload_due(region))
            .partition(|region| region.is_follower());
        for region in refused {
            warn_reload_refused(&region);
        }
        if !reloads.is_empty() {
            self.drain_writes(DrainReason::Periodical).await;
        }

        self.last_periodical_check_millis = self.time_provider.current_time_millis();

        // One worker publishes the cache gauges: every worker shares the same cache, and the scan
        // reads the whole table. It runs on the blocking pool so the request loop keeps going,
        // and the next check only schedules again once this scan finished.
        if self.id == 0
            && let Some(cache) = &self.series_index_cache
            && self
                .series_cache_occupancy_task
                .as_ref()
                .is_none_or(|task| task.is_finished())
        {
            let cache = cache.clone();
            self.series_cache_occupancy_task =
                Some(common_runtime::spawn_blocking_global(move || {
                    cache.refresh_occupancy();
                }));
        }

        self.wal
            .refresh_flush_candidates(self.last_periodical_check_millis, CHECK_REGION_INTERVAL);
        if let Err(e) = self.flush_periodically() {
            error!(e; "Failed to flush regions periodically");
        }
        // Retries the reloads that failed, and starts those no notification started.
        for region in reloads {
            self.maybe_reload_region(region.region_id);
        }
    }

    /// Handles region background request
    async fn handle_background_notify(&mut self, region_id: RegionId, notify: BackgroundNotify) {
        // A reload that fails for good would otherwise restart itself forever.
        let is_reload_result = matches!(notify, BackgroundNotify::RegionReloaded { .. });
        let should_dispatch_pending = notify.should_dispatch_pending();
        match notify {
            BackgroundNotify::RegionOpened { region, registered } => {
                self.register_region(region);
                self.region_count.inc();

                // Finish this opening batch before the worker can process a close/reopen,
                // without waiting for the background opener to resume after the ACK.
                let senders = self.opening_regions.remove_sender(region_id);
                let _ = registered.send(());
                for sender in senders {
                    sender.send(Ok(0));
                }
            }
            BackgroundNotify::CompactionUnit(req) => {
                self.handle_compaction_unit(region_id, req).await;
            }
            BackgroundNotify::CompactionDdlComplete {
                generation,
                request_index,
            } => {
                self.compaction_scheduler
                    .on_ddl_complete(region_id, generation, request_index);
            }
            BackgroundNotify::CompactionPickFinished(req) => {
                self.handle_compaction_pick_finished(region_id, req).await
            }
            BackgroundNotify::FlushFinished(req) => {
                self.handle_flush_finished(region_id, req).await
            }
            BackgroundNotify::FlushFailed(req) => self.handle_flush_failed(region_id, req).await,
            BackgroundNotify::IndexBuildFinished(req) => {
                self.handle_index_build_finished(region_id, req).await
            }
            BackgroundNotify::IndexBuildStopped(req) => {
                self.handle_index_build_stopped(region_id, req).await
            }
            BackgroundNotify::IndexBuildRetry(req) => {
                self.handle_rebuild_index_inner(req, OptionOutputTx::new(None), true)
                    .await;
            }
            BackgroundNotify::CompactionFinished(req) => {
                self.handle_compaction_finished(region_id, req).await
            }
            BackgroundNotify::CompactionFailed(req) => self.handle_compaction_failure(req).await,
            BackgroundNotify::Truncate(req) => self.handle_truncate_result(req).await,
            BackgroundNotify::DiscardUnflushed(req) => {
                self.handle_discard_unflushed_result(req).await
            }
            BackgroundNotify::RegionChange(req) => {
                self.handle_manifest_region_change_result(req).await
            }
            BackgroundNotify::EnterStaging(req) => self.handle_enter_staging_result(req).await,
            BackgroundNotify::StagingEnded(drained) => {
                self.stalled_requests.remove_staging_drain(&region_id);
                self.handle_region_stalled_requests(&region_id, true).await;
                let _ = drained.send(());
            }
            BackgroundNotify::RegionEdit(req) => self.handle_region_edit_result(req).await,
            BackgroundNotify::CopyRegionFromFinished(req) => {
                self.handle_copy_region_from_finished(req).await
            }
            BackgroundNotify::RegionFenced => {}
            BackgroundNotify::RegionReloaded { old, result } => {
                self.handle_region_reloaded(region_id, old, result).await
            }
            BackgroundNotify::CaughtUpAgain(caught_up) => {
                self.handle_caught_up_again(region_id, caught_up).await
            }
            BackgroundNotify::HandedOver(handed_over) => {
                self.handle_handed_over(region_id, handed_over)
            }
            // The sweep after the batch runs the region's deferred work.
            BackgroundNotify::RegionBecameWritable => {
                self.maybe_replay_tails(region_id);
                self.listener.on_region_became_writable(region_id);
            }
            BackgroundNotify::LeaderLeaseWaitEnded => {
                self.handle_leader_lease_wait_ended(region_id).await
            }
            BackgroundNotify::BackfillDeferred { region } => self.handle_backfill_deferred(region),
            BackgroundNotify::RegionCannotReplay { region } => {
                self.handle_region_cannot_replay(region_id, region)
            }
            BackgroundNotify::TailReplayCommitted {
                region,
                edit,
                tails,
            } => {
                self.apply_tails_edit(region_id, &region, edit, &tails)
                    .await
            }
            BackgroundNotify::TailReplayEnded => self.handle_tail_replay_ended(region_id),
            BackgroundNotify::PendingTailsDiscarded {
                region,
                edit,
                tails,
                discarded,
                sender,
            } => {
                self.handle_pending_tails_discarded(
                    region_id, region, edit, tails, discarded, sender,
                )
                .await
            }
        }
        // Completion handlers may return early after releasing their scheduler. Dispatch
        // here covers those paths as well as their normal completion.
        if should_dispatch_pending {
            self.dispatch_pending_region_requests(region_id).await;
        }
        // A commit or a tail replay that found a newer manifest fenced the region before its job
        // reported here.
        if !is_reload_result {
            self.maybe_reload_region(region_id);
        }
    }

    /// Saves the metadata the opener backfilled for a region a Leader lease promoted, like the
    /// Leader case of `set_role_state_gracefully` but without its role change, which would end
    /// a staging session entered since the lease.
    fn finalize_lease_promotion(&mut self, region_id: RegionId, sender: oneshot::Sender<()>) {
        let Some(region) = self.regions.get_region(region_id) else {
            let _ = sender.send(());
            return;
        };
        #[cfg(feature = "hdfs-object-store")]
        let sweep_older_than = self.config.gc.unknown_file_lingering_time;
        #[cfg(feature = "hdfs-object-store")]
        let sweep_limiter = self.sweep_limiter.clone();
        let request_sender = self.sender.clone();
        common_runtime::spawn_global(async move {
            handle_catchup::persist_backfilled_metadata_and_notify_if_fenced(
                &request_sender,
                &region,
            )
            .await;
            // A staging session may still be writing its staging files.
            #[cfg(feature = "hdfs-object-store")]
            if region.may_finish_deferred_lease_work() {
                temp_file_sweeper::spawn_region_sweep(
                    region.access_layer(),
                    region_id,
                    sweep_older_than,
                    sweep_limiter,
                );
            }
            let _ = sender.send(());
        });
    }

    /// Handles `set_region_role_gracefully`.
    async fn set_role_state_gracefully(
        &mut self,
        region_id: RegionId,
        region_role_state: SettableRegionRoleState,
        mut sender: oneshot::Sender<SetRegionRoleStateResponse>,
    ) {
        let downgrade = region_role_state.is_downgrade();
        // A downgrade whose caller gave up is dropped here, before it fences writes, or under the
        // manifest lock, keeping the fence set here; the migration may have rolled back since.
        if downgrade && sender.is_closed() {
            info!("Region {region_id} drops a change to {region_role_state:?} nobody waits for");
            return;
        }
        if let Some(region) = self.regions.get_region(region_id) {
            if downgrade {
                // Fence writes here: writes the worker handles later see
                // Downgrading, and earlier ones have finished, as the worker
                // drained its writes in flight before this request. This only
                // changes a writable or staging leader, but always fences
                // promotions issued before.
                region.manifest_ctx.begin_downgrade(region_id);
                self.cancel_tail_replay(region_id);
            }
            #[cfg(feature = "hdfs-object-store")]
            let sweep_older_than = self.config.gc.unknown_file_lingering_time;
            #[cfg(feature = "hdfs-object-store")]
            let sweep_limiter = self.sweep_limiter.clone();
            let request_sender = self.sender.clone();
            // The next leader may read the entries up to the last entry a Follower reports from
            // this node's WAL.
            let durability_barrier = (region_role_state == SettableRegionRoleState::Follower)
                .then(|| self.wal.durability_barrier(region_id, &region.provider));
            // We need to do this in background as we need the manifest lock.
            common_runtime::spawn_global(async move {
                let drain = drain_ended_staging(&request_sender, region_id);
                let result = match region
                    .set_role_state_gracefully(region_role_state, drain, || sender.is_closed())
                    .await
                {
                    Ok(false) => {
                        info!(
                            "Region {region_id} drops a change to {region_role_state:?} nobody waits for"
                        );
                        return;
                    }
                    result => result.map(|_| region.version_control.current().last_entry_id),
                };
                if let Err(e) = &result {
                    error!(e; "Failed to set region {} role state to {:?}", region_id, region_role_state);
                }
                // A Follower reports its last entry id, read after writes are fenced, only once it
                // is durable; any other outcome is replied to at once.
                let (last_entry_id, barrier) = match (result, durability_barrier) {
                    (Ok(last_entry_id), Some(barrier)) => (last_entry_id, barrier),
                    (result, _) => {
                        #[cfg(feature = "hdfs-object-store")]
                        let is_leader =
                            result.is_ok() && region_role_state == SettableRegionRoleState::Leader;
                        let _ = sender.send(match result {
                            Ok(last_entry_id) => SetRegionRoleStateResponse::success(
                                SetRegionRoleStateSuccess::mito(last_entry_id),
                            ),
                            Err(e) => {
                                SetRegionRoleStateResponse::invalid_transition(BoxedError::new(e))
                            }
                        });
                        // Only a writable leader reclaims what a writer that died
                        // before it renamed its temporary file left behind.
                        #[cfg(feature = "hdfs-object-store")]
                        if is_leader {
                            temp_file_sweeper::spawn_region_sweep(
                                region.access_layer(),
                                region_id,
                                sweep_older_than,
                                sweep_limiter,
                            );
                        }
                        // The call commits outside the worker when it ends staging or backfills
                        // metadata.
                        handle_reload::notify_if_fenced(&request_sender, &region).await;
                        return;
                    }
                };
                handle_reload::notify_if_fenced(&request_sender, &region).await;
                // The wait below needs only the last entry id.
                drop(region);
                debug!(
                    "Region {} waits for its WAL through entry {}",
                    region_id, last_entry_id
                );
                let response = tokio::select! {
                    result = barrier.wait(last_entry_id) => match result {
                        Ok(()) => SetRegionRoleStateResponse::success(
                            SetRegionRoleStateSuccess::mito(last_entry_id),
                        ),
                        Err(e) => {
                            error!(e; "Failed to wait for the WAL of region {} through entry {}", region_id, last_entry_id);
                            SetRegionRoleStateResponse::invalid_transition(BoxedError::new(e))
                        }
                    },
                    _ = sender.closed() => {
                        debug!("Region {} stops waiting for its WAL: nobody waits for the reply", region_id);
                        return;
                    }
                };
                let _ = sender.send(response);
            });
        } else {
            let _ = sender.send(SetRegionRoleStateResponse::NotFound);
        }
    }
}

impl<S> RegionWorkerLoop<S> {
    /// Installs a published edit and schedules maintenance for newly visible samples.
    async fn apply_published_edit(
        &mut self,
        region: &MitoRegionRef,
        edit: RegionEdit,
        memtables_to_remove: &[MemtableId],
    ) {
        let published_indexes = !edit.series_indexes_to_add.is_empty();
        region.apply_published_edit(edit, memtables_to_remove).await;
        if published_indexes {
            self.series_index_task_state.wake(region.region_id);
        }
    }

    /// Cleans up the worker.
    async fn clean(&mut self) {
        for (_, state) in self.tail_replays.values() {
            let _ = state.request_cancel();
        }
        // Closes remaining regions.
        let regions = self.regions.list_regions();
        for region in &regions {
            region.deactivate_region_metrics();
            region.stop().await;
        }
        // Another engine may open these regions from the same storage after the stop. Regions
        // closed earlier are not waited for; a datanode or standalone shutdown closes every region
        // first, so there this only covers regions whose close failed.
        join_all(
            regions
                .iter()
                .map(|region| region.manifest_ctx.wait_for_checkpoint_after_stop()),
        )
        .await;

        self.regions.clear();
        for region in regions {
            self.granted_leases.remove(region.region_id);
            self.deferred_lease_work.remove(&region.region_id);
        }
    }

    /// Notifies the whole group that a flush job is finished so other
    /// workers can handle stalled requests.
    fn notify_group(&mut self) {
        // Notifies all receivers.
        let _ = self.flush_sender.send(());
        // Marks the receiver in current worker as seen so the loop won't be waked up immediately.
        self.flush_receiver.borrow_and_update();
    }
}

/// Wrapper that only calls event listener in tests.
#[derive(Default, Clone)]
pub(crate) struct WorkerListener {
    #[cfg(any(test, feature = "test"))]
    listener: Option<crate::engine::listener::EventListenerRef>,
}

impl WorkerListener {
    #[cfg(any(test, feature = "test"))]
    pub(crate) fn new(
        listener: Option<crate::engine::listener::EventListenerRef>,
    ) -> WorkerListener {
        WorkerListener { listener }
    }

    /// Notifies the background opener after the worker acknowledges region registration.
    pub(crate) async fn on_region_open_registered(&self, _region_id: RegionId) {
        #[cfg(any(test, feature = "test"))]
        if let Some(listener) = &self.listener {
            listener.on_region_open_registered(_region_id).await;
        }
    }

    /// The worker is about to replace a fenced region with its reload.
    pub(crate) async fn on_region_reload_swap(&self, _region_id: RegionId) {
        #[cfg(any(test, feature = "test"))]
        if let Some(listener) = &self.listener {
            listener.on_region_reload_swap(_region_id).await;
        }
    }

    /// A catchup is about to reopen the region.
    pub(crate) async fn on_catchup_reopen_begin(&self, _region_id: RegionId) {
        #[cfg(any(test, feature = "test"))]
        if let Some(listener) = &self.listener {
            listener.on_catchup_reopen_begin(_region_id).await;
        }
    }

    /// A tail replay is about to commit its result.
    pub(crate) async fn on_tail_commit_begin(&self, _region_id: RegionId) {
        #[cfg(any(test, feature = "test"))]
        if let Some(listener) = &self.listener {
            listener.on_tail_commit_begin(_region_id).await;
        }
    }

    /// A tail replay committed its result and has not told the worker yet.
    pub(crate) async fn on_tail_commit_end(&self, _region_id: RegionId) {
        #[cfg(any(test, feature = "test"))]
        if let Some(listener) = &self.listener {
            listener.on_tail_commit_end(_region_id).await;
        }
    }

    /// A discard of pending tails released the region's WAL.
    pub(crate) fn on_discarded_tails_wal_released(&self, _region_id: RegionId) {
        #[cfg(any(test, feature = "test"))]
        if let Some(listener) = &self.listener {
            listener.on_discarded_tails_wal_released(_region_id);
        }
    }

    /// The worker handled the end of the region's wait for its Leader lease.
    pub(crate) fn on_leader_lease_wait_ended(&self, _region_id: RegionId) {
        #[cfg(any(test, feature = "test"))]
        if let Some(listener) = &self.listener {
            listener.on_leader_lease_wait_ended(_region_id);
        }
    }

    /// The worker spawns the persisting of the region's backfilled metadata.
    pub(crate) fn on_persist_backfilled_metadata_begin(&self, _region_id: RegionId) {
        #[cfg(any(test, feature = "test"))]
        if let Some(listener) = &self.listener {
            listener.on_persist_backfilled_metadata_begin(_region_id);
        }
    }

    /// The spawned save of the region's backfilled metadata is about to take the manifest lock.
    pub(crate) async fn on_persist_backfilled_metadata_lock_begin(&self, _region_id: RegionId) {
        #[cfg(any(test, feature = "test"))]
        if let Some(listener) = &self.listener {
            listener
                .on_persist_backfilled_metadata_lock_begin(_region_id)
                .await;
        }
    }

    /// The worker starts the work due once the region is a writable leader with its Leader lease.
    pub(crate) async fn on_deferred_lease_work_begin(&self, _region_id: RegionId) {
        #[cfg(any(test, feature = "test"))]
        if let Some(listener) = &self.listener {
            listener.on_deferred_lease_work_begin(_region_id).await;
        }
    }

    /// An index build request passed the worker's checks of the region's state.
    pub(crate) async fn on_rebuild_index_admitted(&self, _region_id: RegionId) {
        #[cfg(any(test, feature = "test"))]
        if let Some(listener) = &self.listener {
            listener.on_rebuild_index_admitted(_region_id).await;
        }
    }

    /// The worker received a notification that a save of the region's backfilled metadata was
    /// deferred.
    pub(crate) fn on_backfill_deferred(&self, _region_id: RegionId) {
        #[cfg(any(test, feature = "test"))]
        if let Some(listener) = &self.listener {
            listener.on_backfill_deferred(_region_id);
        }
    }

    /// The worker handled a notification that the region became writable.
    pub(crate) fn on_region_became_writable(&self, _region_id: RegionId) {
        #[cfg(any(test, feature = "test"))]
        if let Some(listener) = &self.listener {
            listener.on_region_became_writable(_region_id);
        }
    }

    /// A tail replay checks for a Leader lease while it waits.
    pub(crate) fn on_tail_lease_check(&self, _region_id: RegionId) {
        #[cfg(any(test, feature = "test"))]
        if let Some(listener) = &self.listener {
            listener.on_tail_lease_check(_region_id);
        }
    }

    /// A replay waits for a permit.
    pub(crate) fn on_replay_permit_wait(&self, _region_id: RegionId) {
        #[cfg(any(test, feature = "test"))]
        if let Some(listener) = &self.listener {
            listener.on_replay_permit_wait(_region_id);
        }
    }

    /// A tail replay that found a newer manifest is about to wait to fence the region.
    pub(crate) fn on_tail_fence_begin(&self, _region_id: RegionId) {
        #[cfg(any(test, feature = "test"))]
        if let Some(listener) = &self.listener {
            listener.on_tail_fence_begin(_region_id);
        }
    }

    /// A round of tail replay failed.
    pub(crate) fn on_tail_replay_failed(&self, _region_id: RegionId, _error: &crate::error::Error) {
        #[cfg(any(test, feature = "test"))]
        if let Some(listener) = &self.listener {
            listener.on_tail_replay_failed(_region_id, _error);
        }
    }

    /// The worker learned that a tail replay ended.
    pub(crate) fn on_tail_replay_ended(&self, _region_id: RegionId) {
        #[cfg(any(test, feature = "test"))]
        if let Some(listener) = &self.listener {
            listener.on_tail_replay_ended(_region_id);
        }
    }

    /// Flush is finished successfully.
    pub(crate) fn on_flush_success(&self, region_id: RegionId) {
        #[cfg(any(test, feature = "test"))]
        if let Some(listener) = &self.listener {
            listener.on_flush_success(region_id);
        }
        // Avoid compiler warning.
        let _ = region_id;
    }

    /// Engine is stalled.
    pub(crate) fn on_write_stall(&self) {
        #[cfg(any(test, feature = "test"))]
        if let Some(listener) = &self.listener {
            listener.on_write_stall();
        }
    }

    /// A batch of writes is appended to the WAL.
    pub(crate) async fn on_write_wal_end(&self) {
        #[cfg(any(test, feature = "test"))]
        if let Some(listener) = &self.listener {
            listener.on_write_wal_end().await;
        }
    }

    pub(crate) async fn on_flush_begin(&self, region_id: RegionId) {
        #[cfg(any(test, feature = "test"))]
        if let Some(listener) = &self.listener {
            listener.on_flush_begin(region_id).await;
        }
        // Avoid compiler warning.
        let _ = region_id;
    }

    pub(crate) async fn on_flush_commit_begin(&self, _region_id: RegionId) {
        #[cfg(any(test, feature = "test"))]
        if let Some(listener) = &self.listener {
            listener.on_flush_commit_begin(_region_id).await;
        }
    }

    pub(crate) fn on_flush_cancel_requested(&self, _region_id: RegionId) {
        #[cfg(any(test, feature = "test"))]
        if let Some(listener) = &self.listener {
            listener.on_flush_cancel_requested(_region_id);
        }
    }

    pub(crate) fn on_later_drop_begin(&self, region_id: RegionId) -> Option<Duration> {
        #[cfg(any(test, feature = "test"))]
        if let Some(listener) = &self.listener {
            return listener.on_later_drop_begin(region_id);
        }
        // Avoid compiler warning.
        let _ = region_id;
        None
    }

    /// On later drop task is finished.
    pub(crate) fn on_later_drop_end(&self, region_id: RegionId, removed: bool) {
        #[cfg(any(test, feature = "test"))]
        if let Some(listener) = &self.listener {
            listener.on_later_drop_end(region_id, removed);
        }
        // Avoid compiler warning.
        let _ = region_id;
        let _ = removed;
    }

    pub(crate) async fn on_merge_ssts_finished(&self, region_id: RegionId) {
        #[cfg(any(test, feature = "test"))]
        if let Some(listener) = &self.listener {
            listener.on_merge_ssts_finished(region_id).await;
        }
        // Avoid compiler warning.
        let _ = region_id;
    }

    pub(crate) fn on_recv_requests(&self, request_num: usize) {
        #[cfg(any(test, feature = "test"))]
        if let Some(listener) = &self.listener {
            listener.on_recv_requests(request_num);
        }
        // Avoid compiler warning.
        let _ = request_num;
    }

    pub(crate) fn on_file_cache_filled(&self, _file_id: FileId) {
        #[cfg(any(test, feature = "test"))]
        if let Some(listener) = &self.listener {
            listener.on_file_cache_filled(_file_id);
        }
    }

    pub(crate) fn on_compaction_scheduled(&self, _region_id: RegionId) {
        #[cfg(any(test, feature = "test"))]
        if let Some(listener) = &self.listener {
            listener.on_compaction_scheduled(_region_id);
        }
    }

    pub(crate) async fn on_compaction_pick_begin(&self, _region_id: RegionId) {
        #[cfg(any(test, feature = "test"))]
        if let Some(listener) = &self.listener {
            listener.on_compaction_pick_begin(_region_id).await;
        }
    }

    pub(crate) async fn on_compaction_commit_begin(&self, _region_id: RegionId) {
        #[cfg(any(test, feature = "test"))]
        if let Some(listener) = &self.listener {
            listener.on_compaction_commit_begin(_region_id).await;
        }
    }

    /// Exposes a per-unit test gate before merge starts.
    pub(crate) async fn on_compaction_unit_merge_begin(&self, _region_id: RegionId, _plan_id: u64) {
        #[cfg(any(test, feature = "test"))]
        if let Some(listener) = &self.listener {
            listener
                .on_compaction_unit_merge_begin(_region_id, _plan_id)
                .await;
        }
    }

    /// Exposes a per-unit test gate between manifest commit and worker notification.
    pub(crate) async fn on_compaction_unit_committed(&self, _region_id: RegionId, _plan_id: u64) {
        #[cfg(any(test, feature = "test"))]
        if let Some(listener) = &self.listener {
            listener
                .on_compaction_unit_committed(_region_id, _plan_id)
                .await;
        }
    }

    /// Reports unit visibility to the test listener independently of request completion.
    pub(crate) fn on_compaction_unit_applied(&self, _region_id: RegionId, _plan_id: u64) {
        #[cfg(any(test, feature = "test"))]
        if let Some(listener) = &self.listener {
            listener.on_compaction_unit_applied(_region_id, _plan_id);
        }
    }

    pub(crate) async fn on_compaction_result_notified(&self, _region_id: RegionId) {
        #[cfg(any(test, feature = "test"))]
        if let Some(listener) = &self.listener {
            listener.on_compaction_result_notified(_region_id).await;
        }
    }

    pub(crate) fn on_compaction_cancel_requested(&self, _region_id: RegionId) {
        #[cfg(any(test, feature = "test"))]
        if let Some(listener) = &self.listener {
            listener.on_compaction_cancel_requested(_region_id);
        }
    }

    pub(crate) async fn on_notify_region_change_result_begin(&self, _region_id: RegionId) {
        #[cfg(any(test, feature = "test"))]
        if let Some(listener) = &self.listener {
            listener
                .on_notify_region_change_result_begin(_region_id)
                .await;
        }
    }

    pub(crate) async fn on_enter_staging_result_begin(&self, _region_id: RegionId) {
        #[cfg(any(test, feature = "test"))]
        if let Some(listener) = &self.listener {
            listener.on_enter_staging_result_begin(_region_id).await;
        }
    }

    pub(crate) async fn on_index_build_finish(&self, _region_file_id: RegionFileId) {
        #[cfg(any(test, feature = "test"))]
        if let Some(listener) = &self.listener {
            listener.on_index_build_finish(_region_file_id).await;
        }
    }

    pub(crate) async fn on_index_build_begin(&self, _region_file_id: RegionFileId) {
        #[cfg(any(test, feature = "test"))]
        if let Some(listener) = &self.listener {
            listener.on_index_build_begin(_region_file_id).await;
        }
    }

    pub(crate) async fn on_index_build_abort(&self, _region_file_id: RegionFileId) {
        #[cfg(any(test, feature = "test"))]
        if let Some(listener) = &self.listener {
            listener.on_index_build_abort(_region_file_id).await;
        }
    }

    pub(crate) async fn on_index_build_stopped(&self, _region_file_id: RegionFileId) {
        #[cfg(any(test, feature = "test"))]
        if let Some(listener) = &self.listener {
            listener.on_index_build_stopped(_region_file_id).await;
        }
    }

    pub(crate) async fn on_index_build_before_manifest_commit(
        &self,
        _region_file_id: RegionFileId,
    ) {
        #[cfg(any(test, feature = "test"))]
        if let Some(listener) = &self.listener {
            listener
                .on_index_build_before_manifest_commit(_region_file_id)
                .await;
        }
    }

    pub(crate) async fn on_index_build_manifest_committed(&self, _region_file_id: RegionFileId) {
        #[cfg(any(test, feature = "test"))]
        if let Some(listener) = &self.listener {
            listener
                .on_index_build_manifest_committed(_region_file_id)
                .await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_util::TestEnv;

    #[test]
    fn test_region_id_to_index() {
        let num_workers = 4;

        let region_id = RegionId::new(1, 2);
        let index = region_id_to_index(region_id, num_workers);
        assert_eq!(index, 3);

        let region_id = RegionId::new(2, 3);
        let index = region_id_to_index(region_id, num_workers);
        assert_eq!(index, 1);
    }

    #[tokio::test]
    async fn reclaim_retired_series_cache_on_restart() {
        let temp = common_test_util::temp_dir::create_temp_dir("retired-series-cache");
        let home = temp.path().to_str().unwrap();
        let root = temp.path().join("series_index");
        reclaim_legacy_series_cache(home).await.unwrap();
        assert!(!root.exists());

        let region = root.join("42");
        let sst = temp.path().join("authoritative");
        tokio::fs::create_dir_all(&region).await.unwrap();
        tokio::fs::write(region.join("series-index.json"), b"old")
            .await
            .unwrap();
        tokio::fs::write(&sst, b"sample data").await.unwrap();
        tokio::fs::write(root.join("unrelated"), b"keep")
            .await
            .unwrap();

        tokio::fs::write(root.join("version"), b"other")
            .await
            .unwrap();
        reclaim_legacy_series_cache(home).await.unwrap();
        assert!(region.exists());
        tokio::fs::write(root.join("version"), b"1").await.unwrap();
        for _ in 0..2 {
            reclaim_legacy_series_cache(home).await.unwrap();
            assert!(!region.exists());
            assert!(!root.join("version").exists());
            assert!(root.join("unrelated").is_file());
            assert_eq!(tokio::fs::read(&sst).await.unwrap(), b"sample data");
        }
    }

    #[tokio::test]
    async fn test_worker_group_start_stop() {
        for existing_index in [false, true] {
            // Use a fresh WAL directory for each case: stopping workers does not stop the log store.
            let env = TestEnv::with_prefix("group-stop").await;
            let root = env.data_home().join("series_index");
            if existing_index {
                tokio::fs::create_dir_all(&root).await.unwrap();
                tokio::fs::write(root.join("retained"), b"index")
                    .await
                    .unwrap();
            }
            let group = env
                .create_worker_group(MitoConfig {
                    num_workers: 4,

                    experimental_series_index_maintenance_interval: Duration::from_secs(3600),
                    ..Default::default()
                })
                .await;

            for worker in &group.workers {
                assert!(worker.series_index_handle.lock().await.is_some());
            }
            assert_eq!(root.is_dir(), existing_index);
            if existing_index {
                assert_eq!(
                    tokio::fs::read(root.join("retained")).await.unwrap(),
                    b"index"
                );
            }

            tokio::time::timeout(Duration::from_secs(5), group.stop())
                .await
                .expect("series-index tasks should stop without waiting for their interval")
                .unwrap();
        }
    }

    /// Checks that all workers in a group share one bulk memtable compaction dispatcher.
    #[tokio::test]
    async fn test_workers_share_memtable_compact_dispatcher() {
        let env = TestEnv::with_prefix("share-dispatcher").await;
        let group = env
            .create_worker_group(MitoConfig {
                num_workers: 4,
                ..Default::default()
            })
            .await;
        let first = &group.workers[0].memtable_compact_dispatcher;
        for (index, worker) in group.workers.iter().enumerate() {
            let current = &worker.memtable_compact_dispatcher;
            assert!(
                Arc::ptr_eq(first, current),
                "worker {index} has its own memtable compaction dispatcher"
            );
        }

        group.stop().await.unwrap();
    }
}
