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

//! Mito region engine.

#[cfg(test)]
mod abandoned_catchup_test;
#[cfg(test)]
mod alter_test;
#[cfg(test)]
mod append_mode_test;
#[cfg(test)]
mod basic_test;
#[cfg(test)]
mod batch_catchup_test;
#[cfg(test)]
mod batch_open_test;
#[cfg(test)]
mod bound_edit_toctou_test;
#[cfg(test)]
mod bulk_insert_validation_test;
#[cfg(test)]
mod bump_committed_sequence_test;
#[cfg(test)]
mod catchup_test;
#[cfg(test)]
mod close_test;
#[cfg(test)]
pub(crate) mod compaction_test;
#[cfg(test)]
mod create_test;
#[cfg(test)]
mod drop_test;
#[cfg(test)]
mod edit_region_test;
#[cfg(test)]
mod file_ref_test;
#[cfg(test)]
mod filter_deleted_test;
#[cfg(test)]
mod flush_test;
#[cfg(test)]
mod index_build_test;
#[cfg(test)]
mod lease_test;
#[cfg(any(test, feature = "test"))]
pub mod listener;
#[cfg(test)]
mod merge_mode_test;
#[cfg(test)]
mod metadata_aggr_test;
#[cfg(test)]
mod object_store_wal_recovery_test;
#[cfg(test)]
pub(crate) mod object_store_wal_test;
#[cfg(test)]
mod open_test;
#[cfg(test)]
mod parallel_test;
#[cfg(test)]
pub(crate) mod pending_tail_test;
#[cfg(test)]
mod projection_test;
#[cfg(test)]
mod prune_test;
pub mod region_hook;
#[cfg(all(test, feature = "enterprise"))]
mod remote_cache_test;
#[cfg(test)]
mod row_selector_test;
#[cfg(test)]
mod scan_bounds_test;
#[cfg(test)]
mod scan_corrupt;
#[cfg(test)]
mod scan_test;
#[cfg(test)]
mod sequence_test;
#[cfg(test)]
mod set_role_state_test;
#[cfg(test)]
mod skip_wal_test;
#[cfg(test)]
mod staging_test;
#[cfg(test)]
mod sync_test;
#[cfg(test)]
mod tail_replay_test;
#[cfg(test)]
mod truncate_test;
#[cfg(test)]
mod wal_replay_test;
#[cfg(test)]
mod write_pipeline_test;

#[cfg(test)]
mod copy_region_from_test;
#[cfg(test)]
mod remap_manifests_test;

#[cfg(test)]
mod apply_staging_manifest_test;
mod index_snapshot;
#[cfg(test)]
mod partition_filter_test;
mod puffin_index;
mod sketch;

use std::any::Any;
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, LazyLock, RwLock};
use std::time::{Duration, Instant};

use api::region::RegionResponse;
use async_trait::async_trait;
use common_base::Plugins;
use common_error::ext::BoxedError;
use common_meta::error::UnexpectedSnafu;
use common_meta::key::SchemaMetadataManagerRef;
use common_recordbatch::filter::MetadataFilter;
use common_recordbatch::{QueryMemoryTracker, SendableRecordBatchStream};
use common_stat::get_total_memory_bytes;
use common_telemetry::{debug, error, info, tracing, warn};
use common_wal::options::WalOptions;
use datafusion_common::ScalarValue;
use datafusion_expr::Expr;
use futures::FutureExt;
use futures::future::{self, join_all, try_join_all};
use futures::stream::{self, Stream, StreamExt};
use object_store::manager::ObjectStoreManagerRef;
use region_hook::RegionHookRef;
use snafu::{OptionExt, ResultExt, ensure};
use store_api::ManifestVersion;
use store_api::codec::PrimaryKeyEncoding;
use store_api::compaction_progress::{self as compaction_progress, CompactionProgressEntry};
use store_api::compaction_task::{self, CompactionTaskEntry};
use store_api::logstore::provider::{KafkaProvider, Provider};
use store_api::logstore::{EntryId, LogStore, ObjectStoreWalIoPermit};
use store_api::metadata::{ColumnMetadata, RegionMetadataRef};
use store_api::metric_engine_consts::{
    MANIFEST_INFO_EXTENSION_KEY, TABLE_COLUMN_METADATA_EXTENSION_KEY,
};
use store_api::region_engine::{
    BatchPutResponse, BatchResponses, MitoCopyRegionFromRequest, MitoCopyRegionFromResponse,
    RegionEngine, RegionManifestInfo, RegionRole, RegionScanBoundsOutcome, RegionScanBoundsRequest,
    RegionScannerRef, RegionStatistic, RemapManifestsRequest, RemapManifestsResponse,
    SetRegionRoleStateResponse, SettableRegionRoleState, SyncRegionFromRequest,
    SyncRegionFromResponse,
};
use store_api::region_info::RegionInfoEntry;
use store_api::region_request::{
    AffectedRows, RegionCatchupRequest, RegionOpenRequest, RegionPutRequest, RegionRequest,
};
use store_api::sketch::SketchReader;
use store_api::sst_entry::{self, ManifestSstEntry, PuffinIndexMetaEntry, StorageSstEntry};
use store_api::storage::{
    FileId, FileRefsManifest, RegionId, ReplicaRequirement, ScanRequest, SequenceNumber,
};
use tokio::sync::{Notify, Semaphore, oneshot};

use crate::access_layer::RegionFilePathFactory;
use crate::cache::{CacheManagerRef, CacheStrategy};
use crate::compaction::CompactionState;
use crate::config::{MitoConfig, ScanMemoryMode};
use crate::engine::index_snapshot::MitoIndexSnapshot;
use crate::engine::puffin_index::{IndexEntryContext, collect_index_entries_from_puffin};
use crate::error::{
    EngineStoppedSnafu, IncrementalQueryStaleSnafu, InvalidRequestSnafu, ListNodeWalSnafu,
    MitoManifestInfoSnafu, RecvSnafu, RegionNotFoundSnafu, RemoteWalUnsupportedSnafu, Result,
    SequenceRangeUnsupportedSnafu, SerdeJsonSnafu, SerializeColumnMetadataSnafu,
    SnapshotFenceStaleSnafu,
};
#[cfg(feature = "enterprise")]
use crate::extension::BoxedExtensionRangeProviderFactory;
use crate::gc::GcLimiterRef;
use crate::manifest::action::{RegionEdit, WalRecoveryEdit, cap_wal_release};
use crate::memtable::MemtableStats;
use crate::metrics::{
    HANDLE_REQUEST_ELAPSED, SCAN_MEMORY_EXHAUSTED_TOTAL, SCAN_MEMORY_USAGE_BYTES,
    SCAN_REQUESTS_REJECTED_TOTAL,
};
use crate::read::scan_region::{ScanRegion, Scanner, exact_sequence_range};
use crate::read::stream::ScanBatchStream;
use crate::region::catchup::{TakeoverPrepared, takeover_source};
use crate::region::opener::{PartitionExprFetcherRef, sanitize_open_request_options};
use crate::region::options::{RegionOptions, parse_wal_options};
use crate::region::version::VersionControlData;
use crate::region::{LeaderState, MitoRegion, MitoRegionRef, RegionMetadataLoader, RegionState};
use crate::request::{RegionEditKind, RegionEditRequest, WorkerRequest};
use crate::sst::FormatType;
use crate::sst::file::{FileFormat, FileMeta, RegionFileId, RegionIndexId};
use crate::sst::file_ref::FileReferenceManagerRef;
use crate::sst::index::handler::IndexKindProviderRef;
use crate::sst::index::intermediate::IntermediateManager;
use crate::sst::index::kind::{ExtensionIndexKind, IndexKind};
use crate::sst::index::puffin_manager::PuffinManagerFactory;
use crate::sst::index::sketch_reader::SketchReadHandlerRef;
use crate::sst::location::region_dir_from_table_dir;
use crate::wal::entry_distributor::{
    DEFAULT_ENTRY_RECEIVER_BUFFER_SIZE, WalSource, build_wal_entry_distributor_and_receivers,
};
use crate::wal::raw_entry_reader::{LogStoreRawEntryReader, RawEntryReader};
use crate::wal::{DurabilityBarrierFactory, Wal};
use crate::worker::WorkerGroup;

pub const MITO_ENGINE_NAME: &str = "mito";

pub struct MitoEngineBuilder<'a, S: LogStore> {
    data_home: &'a str,
    config: MitoConfig,
    log_store: Arc<S>,
    object_store_manager: ObjectStoreManagerRef,
    schema_metadata_manager: SchemaMetadataManagerRef,
    file_ref_manager: FileReferenceManagerRef,
    partition_expr_fetcher: PartitionExprFetcherRef,
    plugins: Plugins,
    #[cfg(feature = "enterprise")]
    extension_range_provider_factory: Option<BoxedExtensionRangeProviderFactory>,
}

impl<'a, S: LogStore> MitoEngineBuilder<'a, S> {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        data_home: &'a str,
        config: MitoConfig,
        log_store: Arc<S>,
        object_store_manager: ObjectStoreManagerRef,
        schema_metadata_manager: SchemaMetadataManagerRef,
        file_ref_manager: FileReferenceManagerRef,
        partition_expr_fetcher: PartitionExprFetcherRef,
        plugins: Plugins,
    ) -> Self {
        Self {
            data_home,
            config,
            log_store,
            object_store_manager,
            schema_metadata_manager,
            file_ref_manager,
            plugins,
            partition_expr_fetcher,
            #[cfg(feature = "enterprise")]
            extension_range_provider_factory: None,
        }
    }

    #[cfg(feature = "enterprise")]
    #[must_use]
    pub fn with_extension_range_provider_factory(
        self,
        extension_range_provider_factory: Option<BoxedExtensionRangeProviderFactory>,
    ) -> Self {
        Self {
            extension_range_provider_factory,
            ..self
        }
    }

    pub async fn try_build(mut self) -> Result<MitoEngine> {
        self.config.sanitize(self.data_home)?;

        let config = Arc::new(self.config);
        // Extract the region hook before `plugins` is moved into the WorkerGroup,
        // so the engine (and thus the GC worker) can fire `on_region_gc`.
        let region_hook = self.plugins.get::<RegionHookRef>();
        let sketch_read_handler = self.plugins.get::<SketchReadHandlerRef>();
        let index_provider = self.plugins.get::<IndexKindProviderRef>();
        let workers = WorkerGroup::start(
            self.data_home,
            config.clone(),
            self.log_store.clone(),
            self.object_store_manager,
            self.schema_metadata_manager,
            self.file_ref_manager,
            self.partition_expr_fetcher.clone(),
            self.plugins,
        )
        .await?;
        let durability_barrier_factory =
            Wal::new(self.log_store.clone()).durability_barrier_factory();
        let wal_raw_entry_reader = Arc::new(LogStoreRawEntryReader::new(self.log_store));
        let total_memory = get_total_memory_bytes().max(0) as u64;
        let scan_memory_limit = config.scan_memory_limit.resolve(total_memory) as usize;
        let scan_memory_tracker = QueryMemoryTracker::builder(scan_memory_limit)
            .optional_percent(crate::read::read_ahead::MEMORY_PERCENT)
            .on_update(|usage| {
                SCAN_MEMORY_USAGE_BYTES.set(usage as i64);
            })
            .on_exhausted(|| {
                SCAN_MEMORY_EXHAUSTED_TOTAL.inc();
            })
            .on_reject(|| {
                SCAN_REQUESTS_REJECTED_TOTAL.inc();
            })
            .build();

        let inner = EngineInner {
            workers,
            config,
            wal_raw_entry_reader: RwLock::new(Some(wal_raw_entry_reader)),
            durability_barrier_factory: RwLock::new(Some(durability_barrier_factory)),
            scan_memory_tracker,
            region_hook,
            sketch_read_handler,
            index_provider,
            heartbeat_request: Arc::new(Notify::new()),
            #[cfg(feature = "enterprise")]
            extension_range_provider_factory: None,
        };

        #[cfg(feature = "enterprise")]
        let inner =
            inner.with_extension_range_provider_factory(self.extension_range_provider_factory);

        Ok(MitoEngine {
            inner: Arc::new(inner),
        })
    }
}

/// Region engine implementation for timeseries data.
#[derive(Clone)]
pub struct MitoEngine {
    inner: Arc<EngineInner>,
}

impl MitoEngine {
    fn build_index_snapshot(&self, region_id: RegionId) -> Result<MitoIndexSnapshot, BoxedError> {
        let region = self.inner.find_region(region_id).map_err(BoxedError::new)?;
        let version = region.version();
        let manager = region
            .access_layer
            .build_puffin_manager()
            .with_puffin_metadata_cache(
                self.inner
                    .workers
                    .cache_manager()
                    .puffin_metadata_cache()
                    .cloned(),
            );
        Ok(MitoIndexSnapshot::new(
            version.metadata.clone(),
            version.ssts.clone(),
            manager,
        ))
    }

    /// Returns a new [MitoEngine] with specific `config`, `log_store` and `object_store`.
    #[allow(clippy::too_many_arguments)]
    pub async fn new<S: LogStore>(
        data_home: &str,
        config: MitoConfig,
        log_store: Arc<S>,
        object_store_manager: ObjectStoreManagerRef,
        schema_metadata_manager: SchemaMetadataManagerRef,
        file_ref_manager: FileReferenceManagerRef,
        partition_expr_fetcher: PartitionExprFetcherRef,
        plugins: Plugins,
    ) -> Result<MitoEngine> {
        let builder = MitoEngineBuilder::new(
            data_home,
            config,
            log_store,
            object_store_manager,
            schema_metadata_manager,
            file_ref_manager,
            partition_expr_fetcher,
            plugins,
        );
        builder.try_build().await
    }

    pub fn mito_config(&self) -> &MitoConfig {
        &self.inner.config
    }

    /// Returns whether the configured writer provides this extension index.
    pub fn supports_extension_index(&self, kind: ExtensionIndexKind) -> bool {
        self.inner.index_provider.as_ref().is_some_and(|provider| {
            provider
                .handlers()
                .iter()
                .any(|handler| handler.kinds().contains(&IndexKind::Extension(kind)))
        })
    }

    pub fn cache_manager(&self) -> CacheManagerRef {
        self.inner.workers.cache_manager()
    }

    pub fn file_ref_manager(&self) -> FileReferenceManagerRef {
        self.inner.workers.file_ref_manager()
    }

    pub fn gc_limiter(&self) -> GcLimiterRef {
        self.inner.workers.gc_limiter()
    }

    /// Makes regions acknowledge only writes whose WAL append completes within their lease.
    pub fn require_write_lease(&self) {
        self.inner.workers.node_lease().enable();
    }

    /// Returns the node-lease permission used to fence object-store WAL I/O.
    pub fn object_store_wal_io_permit(&self) -> Arc<dyn ObjectStoreWalIoPermit> {
        self.inner.workers.node_lease_permit()
    }

    /// Waits until the writes to the region that returned before this call are durable.
    ///
    /// Only a WAL that acknowledges an append before it is durable makes it wait, see
    /// [`LogStore::wait_durable`]. The wait holds neither the region nor its worker, so the region
    /// can be written, closed or dropped meanwhile.
    pub async fn wait_region_durable(&self, region_id: RegionId) -> Result<()> {
        self.inner.wait_region_durable(region_id).await
    }

    /// Returns what the engine notifies when it needs the leases of a heartbeat sent from now on,
    /// so the heartbeat task of the node sends a heartbeat soon.
    pub fn heartbeat_request(&self) -> Arc<Notify> {
        self.inner.heartbeat_request.clone()
    }

    /// Renews the lease of this node from a heartbeat response that carries region leases.
    pub fn renew_node_lease(&self, deadline: Instant) {
        self.inner.workers.node_lease().renew(deadline);
    }

    /// Records a lease of a heartbeat sent at `sent_at` as the latest one the region received, if
    /// it is the latest. The region may also be a region of a group that received the lease as a
    /// whole, such as the data region of a metric engine region. Only records it: the region's role
    /// does not change. Does nothing if the region is not open.
    pub fn record_granted_lease(
        &self,
        region_id: RegionId,
        sent_at: Instant,
        candidate_lease_id: Option<u64>,
    ) {
        self.inner
            .workers
            .granted_leases()
            .record(region_id, sent_at, candidate_lease_id, || {
                self.inner.find_region(region_id).is_ok()
            });
    }

    /// Extends the Leader deadline of a region as a Leader or StagingLeader lease that the region
    /// ignores does. Like [Self::record_granted_lease], it serves a region of a group that received
    /// the lease as a whole. Does nothing if the region is not open.
    pub fn extend_leader_deadline(&self, region_id: RegionId, deadline: Instant) {
        if let Ok(region) = self.inner.find_region(region_id) {
            region.manifest_ctx.leader_deadline.extend(deadline);
        }
    }

    /// Freezes the clock of the lease checks at `at`.
    #[cfg(any(test, feature = "test"))]
    pub fn freeze_lease_clock(&self, at: Instant) {
        self.inner.workers.node_lease().freeze_clock(at);
    }

    /// Returns the candidate lease id of the latest lease granted to the region.
    #[cfg(any(test, feature = "test"))]
    pub fn granted_candidate_lease_id(&self, region_id: RegionId) -> Option<u64> {
        self.inner
            .workers
            .granted_leases()
            .get(region_id)
            .and_then(|lease| lease.candidate_lease_id)
    }

    pub fn object_store_manager(&self) -> &ObjectStoreManagerRef {
        self.inner.workers.object_store_manager()
    }

    /// Returns the entry id through which this node may release the object store WAL of
    /// `region_id`: `entry_id`, capped by the pending tails of this node in the latest manifest
    /// of the region. Returns `None` if no manifest exists at the location of the region.
    ///
    /// `request` is the request that would open the region on this engine. The manifest is read
    /// from the object store, without the manifest cache and regardless of whether the region is
    /// open here, with the location, options and publication mode an open with `request` would
    /// use. The publication mode follows the lease setting of this engine, and the cap uses the
    /// node id of this engine.
    ///
    /// The bound keeps only the pending tails of this node, not the entries above the flushed
    /// entry id that no tail covers. The caller must ensure that this node no longer writes the
    /// region WAL (for example, the region is closed, is a follower, or its lease expired)
    /// and that the new writer has recorded all entries it still needs from this node as pending
    /// tails. Entries this node would replay on its own reopen are not kept. Each call reads the
    /// manifest as a region open does, so the caller bounds how many run concurrently.
    pub(crate) async fn wal_release_bound(
        &self,
        region_id: RegionId,
        mut request: RegionOpenRequest,
        entry_id: EntryId,
    ) -> Result<Option<EntryId>> {
        ensure!(
            request.engine == MITO_ENGINE_NAME,
            InvalidRequestSnafu {
                region_id,
                reason: format!("the request is for engine {}", request.engine),
            }
        );
        sanitize_open_request_options(&mut request.options);
        let options = RegionOptions::try_from_options(region_id, &request.options)?;
        ensure!(
            matches!(options.wal_options, WalOptions::ObjectStore(_)),
            InvalidRequestSnafu {
                region_id,
                reason: "the WAL of the region is not the object store WAL",
            }
        );

        let workers = &self.inner.workers;
        let file_ref_manager = workers.file_ref_manager();
        let node_id = file_ref_manager
            .node_id()
            .context(crate::error::UnexpectedSnafu {
                reason: "a node ID is required to read the WAL release bound",
            })?;
        let region_dir =
            region_dir_from_table_dir(&request.table_dir, region_id, request.path_type);
        let manifest = RegionMetadataLoader::new(
            self.inner.config.clone(),
            workers.object_store_manager().clone(),
            workers.node_lease().is_enabled(),
            file_ref_manager.file_metadata_interner.clone(),
        )
        .load_manifest(&region_dir, &options)
        .await?;
        Ok(manifest
            .map(|manifest| cap_wal_release(&manifest.pending_tails, Some(node_id), entry_id)))
    }

    pub fn puffin_manager_factory(&self) -> &PuffinManagerFactory {
        self.inner.workers.puffin_manager_factory()
    }

    pub fn intermediate_manager(&self) -> &IntermediateManager {
        self.inner.workers.intermediate_manager()
    }

    pub fn schema_metadata_manager(&self) -> &SchemaMetadataManagerRef {
        self.inner.workers.schema_metadata_manager()
    }

    /// Returns the registered region hook (if any), for the GC worker to fire
    /// [`RegionHook::on_region_gc`].
    pub fn region_hook(&self) -> Option<RegionHookRef> {
        self.inner.region_hook.clone()
    }

    /// Get all tmp ref files for given region ids, excluding files that's already in manifest.
    pub async fn get_snapshot_of_file_refs(
        &self,
        file_handle_regions: impl IntoIterator<Item = RegionId>,
        related_regions: HashMap<RegionId, HashSet<RegionId>>,
    ) -> Result<FileRefsManifest> {
        let file_ref_mgr = self.file_ref_manager();

        let file_handle_regions = file_handle_regions.into_iter().collect::<Vec<_>>();
        // Convert region IDs to MitoRegionRef objects, ignore regions that do not exist on current datanode
        // as regions on other datanodes are not managed by this engine.
        let query_regions: Vec<MitoRegionRef> = file_handle_regions
            .into_iter()
            .filter_map(|region_id| self.find_region(region_id))
            .collect();

        let dst_region_to_src_regions: Vec<(MitoRegionRef, HashSet<RegionId>)> = {
            let dst2src = related_regions
                .into_iter()
                .flat_map(|(src, dsts)| dsts.into_iter().map(move |dst| (dst, src)))
                .fold(
                    HashMap::<RegionId, HashSet<RegionId>>::new(),
                    |mut acc, (k, v)| {
                        let entry = acc.entry(k).or_default();
                        entry.insert(v);
                        acc
                    },
                );
            let mut dst_region_to_src_regions = Vec::with_capacity(dst2src.len());
            for (dst_region, srcs) in dst2src {
                let Some(region) = self.find_region(dst_region) else {
                    return RegionNotFoundSnafu {
                        region_id: dst_region,
                    }
                    .fail();
                };
                dst_region_to_src_regions.push((region, srcs));
            }
            dst_region_to_src_regions
        };

        file_ref_mgr
            .get_snapshot_of_file_refs(query_regions, dst_region_to_src_regions)
            .await
    }

    /// Returns true if the specific region exists.
    pub fn is_region_exists(&self, region_id: RegionId) -> bool {
        self.inner.workers.is_region_exists(region_id)
    }

    /// Returns true if the specific region exists.
    pub fn is_region_opening(&self, region_id: RegionId) -> bool {
        self.inner.workers.is_region_opening(region_id)
    }

    /// Returns true if the specific region is catching up.
    pub fn is_region_catching_up(&self, region_id: RegionId) -> bool {
        self.inner.workers.is_region_catching_up(region_id)
    }

    /// Returns the region disk/memory statistic.
    pub fn get_region_statistic(&self, region_id: RegionId) -> Option<RegionStatistic> {
        self.find_region(region_id)
            .map(|region| region.region_statistic())
    }

    /// Refreshes each live region's heartbeat sample while the caller is running.
    /// Returns false if the refresh was interrupted.
    pub fn refresh_region_storage_stats_while(&self, running: impl Fn() -> bool) -> bool {
        for region in self.inner.workers.region_weak_refs() {
            if !running() {
                return false;
            }
            MitoRegion::refresh_storage_stats(&region);
        }
        running()
    }

    /// Returns primary key encoding of the region.
    pub fn get_primary_key_encoding(&self, region_id: RegionId) -> Option<PrimaryKeyEncoding> {
        self.find_region(region_id)
            .map(|r| r.primary_key_encoding())
    }

    /// Returns the SST format the opened region actually stores.
    ///
    /// The manifest owns the format of an existing region, so an open request's options do
    /// not decide it: ask here instead of re-deriving it from the request that opened the
    /// region.
    pub fn get_sst_format(&self, region_id: RegionId) -> Option<FormatType> {
        self.find_region(region_id)
            .map(|r| r.version().options.sst_format.unwrap_or_default())
    }

    /// Handle substrait query and return a stream of record batches
    ///
    /// Notice that the output stream's ordering is not guranateed. If order
    /// matter, please use [`scanner`] to build a [`Scanner`] to consume.
    #[tracing::instrument(skip_all)]
    pub async fn scan_to_stream(
        &self,
        region_id: RegionId,
        request: ScanRequest,
    ) -> Result<SendableRecordBatchStream, BoxedError> {
        self.scanner(region_id, request)
            .await
            .map_err(BoxedError::new)?
            .scan()
            .await
    }

    /// Scan [`Batch`]es by [`ScanRequest`].
    pub async fn scan_batch(
        &self,
        region_id: RegionId,
        request: ScanRequest,
        filter_deleted: bool,
    ) -> Result<ScanBatchStream> {
        self.read_snapshot(region_id)?
            .scan_batch(request, filter_deleted)
            .await
    }

    /// Pins one region instance, its version and the role observed for that version.
    pub fn read_snapshot(&self, region_id: RegionId) -> Result<RegionReadSnapshot<'_>> {
        let query_start = Instant::now();
        let region = self.inner.find_region(region_id)?;
        let (version_data, state) = region
            .version_control
            .current_with_state(&region.manifest_ctx);
        Ok(RegionReadSnapshot {
            engine: &self.inner,
            region,
            version_data,
            state,
            query_start,
        })
    }

    /// Returns a scanner to scan for `request`.
    pub(crate) async fn scanner(
        &self,
        region_id: RegionId,
        request: ScanRequest,
    ) -> Result<Scanner> {
        self.scan_region(region_id, request)?.scanner().await
    }

    /// Scans a region.
    #[tracing::instrument(skip_all, fields(region_id = %region_id))]
    fn scan_region(&self, region_id: RegionId, request: ScanRequest) -> Result<ScanRegion> {
        self.read_snapshot(region_id)?.scan_region(request)
    }

    /// Edit region's metadata by [RegionEdit] directly. Use with care.
    /// Allows adding or removing data files and series indexes from the region.
    /// Other region editing intention will result in an "invalid request" error.
    /// Also note that if a region is to be edited directly, we MUST not write data to it thereafter.
    pub async fn edit_region(&self, region_id: RegionId, edit: RegionEdit) -> Result<()> {
        self.edit_region_with_kind(region_id, edit, RegionEditKind::Import { external: true })
            .await
    }

    /// Publishes newly written, region-local SSTs and counts their Parquet bytes as write load.
    /// The region remains writable. The worker assigns the files a new sequence and clears
    /// caller-supplied dedup trust. Newly visible files do not inherit sequence provenance
    /// from the caller. Already-visible files retain their sequence and metadata. Retrying a batch
    /// containing only visible files leaves the manifest and write-load counter unchanged.
    ///
    /// A stale routing version returns `PartitionExprVersionMismatch` with status
    /// `RequestOutdated` and the `RetryAfterRouteRefresh` hint.
    pub async fn ingest_ssts(
        &self,
        region_id: RegionId,
        files: Vec<FileMeta>,
        partition_expr_version: u64,
    ) -> Result<()> {
        let edit = RegionEdit {
            files_to_add: files.into_iter().map(Into::into).collect(),
            ..Default::default()
        };
        self.ingest_edit(region_id, edit, partition_expr_version)
            .await
    }

    /// Publishes a region-local samples file and its series index in a single manifest edit.
    /// Pass the descriptors returned by the writer and the partition expression version used to
    /// route the rows. After an ambiguous response, retry with the same pair. While the sample
    /// remains visible, a retry leaves its current series index intact, including after an index merge.
    /// A stale partition expression version has the same error and retry hint as [Self::ingest_ssts].
    pub async fn ingest_samples_with_series_index(
        &self,
        region_id: RegionId,
        samples: FileMeta,
        series_index: FileMeta,
        partition_expr_version: u64,
    ) -> Result<()> {
        ensure!(
            samples.region_id == region_id && series_index.region_id == region_id,
            InvalidRequestSnafu {
                region_id,
                reason: format!(
                    "Region-local samples and series index must belong to the target region, got {} and {}",
                    samples.region_id, series_index.region_id
                ),
            }
        );
        let edit = RegionEdit {
            files_to_add: vec![samples.into()],
            series_indexes_to_add: vec![series_index.into()],
            ..Default::default()
        };
        self.ingest_edit(region_id, edit, partition_expr_version)
            .await
    }

    /// Publishes region-local Narthex samples and, unless a published index already covers
    /// them, the series index that describes them.
    ///
    /// A missing index is accepted only while the current version holds a series index whose
    /// time range overlaps the samples; the worker rejects the edit otherwise. Pass the
    /// partition expression version the rows were routed with.
    pub async fn ingest_narthex_samples(
        &self,
        region_id: RegionId,
        samples: FileMeta,
        series_index: Option<FileMeta>,
        partition_expr_version: u64,
    ) -> Result<()> {
        let Some(index) = series_index else {
            let invalid = |reason: String| InvalidRequestSnafu { region_id, reason };
            ensure!(
                samples.region_id == region_id,
                invalid(format!(
                    "File {} belongs to region {}",
                    samples.file_id, samples.region_id
                ))
            );
            ensure!(
                matches!(samples.format, FileFormat::NarthexSamples(_)),
                invalid(format!(
                    "File {} is not a Narthex samples file",
                    samples.file_id
                ))
            );
            ensure!(
                samples.time_range.0 <= samples.time_range.1,
                invalid(format!(
                    "File {} has reversed time range {:?}",
                    samples.file_id, samples.time_range
                ))
            );
            let edit = RegionEdit {
                files_to_add: vec![samples.into()],
                ..Default::default()
            };
            return self
                .ingest_edit(region_id, edit, partition_expr_version)
                .await;
        };
        // A pair carries the same pairing rules as a group: the index must be an index, its range
        // must contain the samples, and no file id may repeat.
        self.ingest_narthex_group(region_id, vec![samples], index, partition_expr_version)
            .await
    }

    /// Atomically ingests sample files under a single series index.
    /// The index time range must contain every sample range and may be wider.
    /// The caller supplies exact index coverage and retries with the same file IDs.
    /// As with paired ingestion, the worker skips visible samples by ID. If all
    /// samples are visible or the list is empty, the index is left unchanged.
    /// A stale partition expression version has the same error and retry hint as [Self::ingest_ssts].
    pub async fn ingest_narthex_group(
        &self,
        region_id: RegionId,
        samples: Vec<FileMeta>,
        index: FileMeta,
        partition_expr_version: u64,
    ) -> Result<()> {
        let invalid = |reason: String| InvalidRequestSnafu { region_id, reason };
        ensure!(
            matches!(index.format, FileFormat::NarthexSeriesIndex(_)),
            invalid(format!(
                "File {} is not a Narthex series index",
                index.file_id
            ))
        );

        let mut ids = HashSet::with_capacity(samples.len() + 1);
        for file in std::iter::once(&index).chain(&samples) {
            let id = file.file_id;
            ensure!(
                file.region_id == region_id,
                invalid(format!("File {id} belongs to region {}", file.region_id))
            );
            ensure!(
                ids.insert(id),
                invalid(format!("Duplicate file ID {id} in Narthex group"))
            );
            ensure!(
                file.time_range.0 <= file.time_range.1,
                invalid(format!(
                    "File {id} has reversed time range {:?}",
                    file.time_range
                ))
            );
        }
        for sample in &samples {
            ensure!(
                matches!(sample.format, FileFormat::NarthexSamples(_)),
                invalid(format!(
                    "File {} is not a Narthex sample file",
                    sample.file_id
                ))
            );
            ensure!(
                index.time_range.0 <= sample.time_range.0
                    && sample.time_range.1 <= index.time_range.1,
                invalid(format!(
                    "Sample file {} range {:?} falls outside index {} range {:?}",
                    sample.file_id, sample.time_range, index.file_id, index.time_range
                ))
            );
        }
        let edit = RegionEdit {
            files_to_add: samples.into_iter().map(Into::into).collect(),
            series_indexes_to_add: vec![index.into()],
            ..Default::default()
        };
        self.ingest_edit(region_id, edit, partition_expr_version)
            .await
    }

    async fn ingest_edit(
        &self,
        region_id: RegionId,
        edit: RegionEdit,
        partition_expr_version: u64,
    ) -> Result<()> {
        self.edit_region_with_kind(
            region_id,
            edit,
            RegionEditKind::Ingest {
                partition_expr_version,
            },
        )
        .await
    }

    async fn edit_region_with_kind(
        &self,
        region_id: RegionId,
        edit: RegionEdit,
        kind: RegionEditKind,
    ) -> Result<()> {
        let _timer = HANDLE_REQUEST_ELAPSED
            .with_label_values(&["edit_region"])
            .start_timer();

        ensure!(
            is_valid_region_edit(&edit),
            InvalidRequestSnafu {
                region_id,
                reason: "invalid region edit"
            }
        );

        let (tx, rx) = oneshot::channel();
        let preload = match kind {
            RegionEditKind::Ingest { .. } => *PRELOAD_SST_ON_INGEST,
            RegionEditKind::Import { .. } => true,
        };
        let mut request = RegionEditRequest::new(region_id, edit, preload, tx);
        request.kind = kind;
        let request = WorkerRequest::EditRegion(request);
        self.inner
            .workers
            .submit_to_worker(region_id, request)
            .await?;
        rx.await.context(RecvSnafu)?
    }

    /// Pauses compaction on a loaded region and waits for any active cycle to finish.
    /// Writes and flushes continue while the caller holds the guard.
    /// The scheduler discards automatic follow-ups skipped during the pause. After the
    /// last guard is dropped, a fresh trigger can start another compaction cycle.
    pub async fn pause_compaction(
        &self,
        region_id: RegionId,
    ) -> Result<crate::compaction::CompactionGuard> {
        let (sender, receiver) = oneshot::channel();
        self.inner
            .workers
            .submit_to_worker(
                region_id,
                WorkerRequest::PauseCompaction { region_id, sender },
            )
            .await?;
        receiver.await.context(RecvSnafu)??.wait().await
    }

    /// Handles copy region from request.
    ///
    /// This method is only supported for internal use and is not exposed in the trait implementation.
    pub async fn copy_region_from(
        &self,
        region_id: RegionId,
        request: MitoCopyRegionFromRequest,
    ) -> Result<MitoCopyRegionFromResponse> {
        self.inner.copy_region_from(region_id, request).await
    }

    #[cfg(test)]
    pub(crate) fn get_region(&self, id: RegionId) -> Option<crate::region::MitoRegionRef> {
        self.find_region(id)
    }

    #[cfg(test)]
    pub(crate) fn stalling_count(&self, region_id: RegionId) -> i64 {
        self.inner.workers.stalling_count(region_id)
    }

    pub fn find_region(&self, region_id: RegionId) -> Option<MitoRegionRef> {
        self.inner.workers.get_region(region_id)
    }

    /// Returns all regions.
    pub fn regions(&self) -> Vec<MitoRegionRef> {
        self.inner.workers.all_regions().collect()
    }

    fn encode_manifest_info_to_extensions(
        region_id: &RegionId,
        manifest_info: RegionManifestInfo,
        extensions: &mut HashMap<String, Vec<u8>>,
    ) -> Result<()> {
        let region_manifest_info = vec![(*region_id, manifest_info)];

        extensions.insert(
            MANIFEST_INFO_EXTENSION_KEY.to_string(),
            RegionManifestInfo::encode_list(&region_manifest_info).context(SerdeJsonSnafu)?,
        );
        info!(
            "Added manifest info: {:?} to extensions, region_id: {:?}",
            region_manifest_info, region_id
        );
        Ok(())
    }

    fn encode_column_metadatas_to_extensions(
        region_id: &RegionId,
        column_metadatas: Vec<ColumnMetadata>,
        extensions: &mut HashMap<String, Vec<u8>>,
    ) -> Result<()> {
        extensions.insert(
            TABLE_COLUMN_METADATA_EXTENSION_KEY.to_string(),
            ColumnMetadata::encode_list(&column_metadatas).context(SerializeColumnMetadataSnafu)?,
        );
        info!(
            "Added column metadatas: {:?} to extensions, region_id: {:?}",
            column_metadatas, region_id
        );
        Ok(())
    }

    /// Returns whether the memtables of the region hold no rows, or `None` if it is not found.
    pub fn is_memtable_empty(&self, region_id: RegionId) -> Option<bool> {
        self.find_region(region_id)
            .map(|region| region.version().memtables.is_empty())
    }

    /// Find the current version's memtables and SSTs stats by region_id.
    /// The stats must be collected in one place one time to ensure data consistency.
    pub fn find_memtable_and_sst_stats(
        &self,
        region_id: RegionId,
    ) -> Result<(Vec<MemtableStats>, Vec<FileMeta>)> {
        self.read_snapshot(region_id)?.memtable_and_sst_stats()
    }

    /// Lists all SSTs from the manifest of all regions in the engine.
    pub async fn all_ssts_from_manifest(&self) -> Vec<ManifestSstEntry> {
        self.scan_ssts_from_manifest(&[], 1024)
            .flat_map(stream::iter)
            .collect()
            .await
    }

    /// Lazily emits bounded batches of manifest entries, pruning regions before
    /// opening their manifest snapshots and files before constructing entries.
    /// Filters are conservative; callers must retain their residual predicates.
    pub(crate) fn scan_ssts_from_manifest(
        &self,
        filters: &[Expr],
        batch_size: usize,
    ) -> futures::stream::BoxStream<'static, Vec<ManifestSstEntry>> {
        self.scan_ssts_from_manifest_projected(filters, batch_size, None)
    }

    /// Like [`Self::scan_ssts_from_manifest`], but avoids allocating unrequested
    /// variable-sized fields. The projection must include residual filter columns.
    pub fn scan_ssts_from_manifest_projected(
        &self,
        filters: &[Expr],
        batch_size: usize,
        projection: Option<&[usize]>,
    ) -> futures::stream::BoxStream<'static, Vec<ManifestSstEntry>> {
        let engine = self.clone();
        let projection = crate::region::ManifestSstProjection::new(projection);
        let filters = MetadataFilter::new(filters);
        Box::pin(async_stream::stream! {
            let node_id = engine.inner.workers.file_ref_manager().node_id();
            if !filters.matches(|column| match column {
                sst_entry::NODE_ID => Some(ScalarValue::UInt64(node_id)),
                _ => None,
            }) {
                return;
            }
            let mut batch = Vec::with_capacity(batch_size.max(1));
            for region in engine.inner.workers.all_regions() {
                if !manifest_region_matches(region.region_id, node_id, &filters)
                    || !filters.matches(|column| match column {
                        sst_entry::TABLE_DIR => Some(ScalarValue::Utf8(Some(region.table_dir().to_string()))),
                        _ => None,
                    })
                {
                    continue;
                }
                let mut entries = region.manifest_sst_stream(filters.clone(), projection);
                while let Some(mut entry) = entries.next().await {
                    entry.node_id = node_id;
                    batch.push(entry);
                    if batch.len() == batch_size.max(1) {
                        yield std::mem::replace(&mut batch, Vec::with_capacity(batch_size.max(1)));
                    }
                }
            }
            if !batch.is_empty() {
                yield batch;
            }
        })
    }

    /// Lists metadata about all puffin index targets stored in the engine.
    pub async fn all_index_metas(&self) -> Vec<PuffinIndexMetaEntry> {
        let node_id = self.inner.workers.file_ref_manager().node_id();
        let cache_manager = self.inner.workers.cache_manager();
        let puffin_metadata_cache = cache_manager.puffin_metadata_cache().cloned();
        let bloom_filter_cache = cache_manager.bloom_filter_index_cache().cloned();
        let inverted_index_cache = cache_manager.inverted_index_cache().cloned();

        let mut results = Vec::new();

        for region in self.inner.workers.all_regions() {
            let manifest_entries = region.manifest_sst_entries().await;
            let access_layer = region.access_layer.clone();
            let table_dir = access_layer.table_dir().to_string();
            let path_type = access_layer.path_type();
            let object_store = access_layer.object_store().clone();
            let puffin_factory = access_layer.puffin_manager_factory().clone();
            let path_factory = RegionFilePathFactory::new(table_dir, path_type);

            let entry_futures = manifest_entries.into_iter().map(|entry| {
                let object_store = object_store.clone();
                let path_factory = path_factory.clone();
                let puffin_factory = puffin_factory.clone();
                let puffin_metadata_cache = puffin_metadata_cache.clone();
                let bloom_filter_cache = bloom_filter_cache.clone();
                let inverted_index_cache = inverted_index_cache.clone();

                async move {
                    let Some(index_file_path) = entry.index_file_path.as_ref() else {
                        return Vec::new();
                    };

                    let index_version = entry.index_version;
                    let file_id = match FileId::parse_str(&entry.file_id) {
                        Ok(file_id) => file_id,
                        Err(err) => {
                            warn!(
                                err;
                                "Failed to parse puffin index file id, table_dir: {}, file_id: {}",
                                entry.table_dir,
                                entry.file_id
                            );
                            return Vec::new();
                        }
                    };
                    // The index file path is derived from the physical file owner. After
                    // repartition, `entry.region_id` is only the referring region.
                    let region_index_id = RegionIndexId::new(
                        RegionFileId::new(entry.origin_region_id, file_id),
                        index_version,
                    );
                    let context = IndexEntryContext {
                        table_dir: &entry.table_dir,
                        index_file_path: index_file_path.as_str(),
                        region_id: entry.region_id,
                        table_id: entry.table_id,
                        region_number: entry.region_number,
                        region_group: entry.region_group,
                        region_sequence: entry.region_sequence,
                        file_id: &entry.file_id,
                        index_file_size: entry.index_file_size,
                        node_id,
                    };

                    let manager = puffin_factory
                        .build(object_store, path_factory)
                        .with_puffin_metadata_cache(puffin_metadata_cache);

                    collect_index_entries_from_puffin(
                        manager,
                        region_index_id,
                        context,
                        bloom_filter_cache,
                        inverted_index_cache,
                    )
                    .await
                }
            });

            let mut meta_stream = stream::iter(entry_futures).buffer_unordered(8); // Parallelism is 8.
            while let Some(mut metas) = meta_stream.next().await {
                results.append(&mut metas);
            }
        }

        results
    }

    /// Reads current compaction cycles with conservative metadata predicate pruning.
    pub async fn inspect_compaction_tasks(
        &self,
        filters: &[Expr],
    ) -> Result<Vec<CompactionTaskEntry>> {
        let filters = MetadataFilter::new(filters);
        let node_id = self.inner.workers.file_ref_manager().node_id();
        let mut entries = Vec::new();
        for region in self.inner.workers.all_regions() {
            if !filters.matches(|column| match column {
                compaction_task::REGION_ID => {
                    Some(ScalarValue::UInt64(Some(region.region_id.as_u64())))
                }
                compaction_task::TABLE_ID => {
                    Some(ScalarValue::UInt32(Some(region.region_id.table_id())))
                }
                compaction_task::NODE_ID => Some(ScalarValue::UInt64(node_id)),
                _ => None,
            }) {
                continue;
            }
            // Clone only task handles under the region's lock. Snapshot materialization
            // and residual metadata filtering never hold that lock or queue worker work.
            let (active, pending) = CompactionState::current(&region.compaction_state);
            for task in active.into_iter().chain(pending) {
                let entry = task.snapshot(node_id);
                if entry.matches(&filters) {
                    entries.push(entry);
                }
            }
        }
        Ok(entries)
    }

    /// Lazily emits bounded batches of layout progress.
    ///
    /// The scan starts at execution time and walks the live regions through weak
    /// references, so a slow or cancelled query never pins a closed instance.
    /// Nodes and regions are pruned before their files are grouped into windows,
    /// and a batch is yielded as soon as it is full.
    pub fn scan_compaction_progress(
        &self,
        filters: &[Expr],
        batch_size: usize,
    ) -> futures::stream::BoxStream<'static, Result<Vec<CompactionProgressEntry>>> {
        self.scan_compaction_progress_projected(filters, batch_size, None)
    }

    /// Like [`Self::scan_compaction_progress`], but skips resolving the output
    /// split size when neither the projection nor a predicate needs it.
    pub fn scan_compaction_progress_projected(
        &self,
        filters: &[Expr],
        batch_size: usize,
        projection: Option<&[usize]>,
    ) -> futures::stream::BoxStream<'static, Result<Vec<CompactionProgressEntry>>> {
        use compaction_progress::{EXCESS_FILES, EXPECTED_FILES, LAYOUT_READINESS};

        let is_estimate =
            |name: &str| matches!(name, EXPECTED_FILES | LAYOUT_READINESS | EXCESS_FILES);
        let needs_file_estimate = projection.is_none_or(|indices| {
            let schema = CompactionProgressEntry::schema();
            indices.iter().any(|&i| {
                schema
                    .column_schemas()
                    .get(i)
                    .is_some_and(|c| is_estimate(&c.name))
            })
        }) || filters
            .iter()
            .any(|expr| expr.column_refs().iter().any(|c| is_estimate(&c.name)));
        let engine = self.clone();
        let filters = MetadataFilter::new(filters);
        Box::pin(async_stream::stream! {
            let node_id = engine.inner.workers.file_ref_manager().node_id();
            if !filters.matches(|column| match column {
                compaction_progress::NODE_ID => Some(ScalarValue::UInt64(node_id)),
                _ => None,
            }) {
                return;
            }
            let batch_size = batch_size.max(1);
            let mut batch = Vec::with_capacity(batch_size);
            let schema_metadata_manager = engine.inner.workers.schema_metadata_manager().clone();
            for region in engine.inner.workers.region_weak_refs() {
                let Some(region) = region.upgrade() else {
                    continue;
                };
                // A replaced instance can outlive its registration, but only the
                // registered one reports the current layout.
                match engine.inner.workers.get_region(region.region_id) {
                    Some(current) if Arc::ptr_eq(&current, &region) => {}
                    _ => continue,
                }
                if !filters.matches(|column| match column {
                    compaction_progress::REGION_ID => {
                        Some(ScalarValue::UInt64(Some(region.region_id.as_u64())))
                    }
                    compaction_progress::TABLE_ID => {
                        Some(ScalarValue::UInt32(Some(region.region_id.table_id())))
                    }
                    _ => None,
                }) {
                    continue;
                }
                let entries = match region
                    .compaction_progress_entries(node_id, &schema_metadata_manager, needs_file_estimate)
                    .await
                {
                    Ok(entries) => entries,
                    Err(error) => {
                        yield Err(error);
                        return;
                    }
                };
                for entry in entries {
                    if !entry.matches(&filters) {
                        continue;
                    }
                    batch.push(entry);
                    if batch.len() == batch_size {
                        yield Ok(std::mem::replace(
                            &mut batch,
                            Vec::with_capacity(batch_size),
                        ));
                    }
                }
            }
            if !batch.is_empty() {
                yield Ok(batch);
            }
        })
    }

    /// Lists region info entries of all regions in the engine.
    pub async fn all_region_infos(&self) -> Vec<RegionInfoEntry> {
        let node_id = self.inner.workers.file_ref_manager().node_id();
        self.inner
            .workers
            .all_regions()
            .map(|region| region.region_info_entry(node_id))
            .collect()
    }

    /// Lists all SSTs from the storage layer of all regions in the engine.
    pub fn all_ssts_from_storage(&self) -> impl Stream<Item = Result<StorageSstEntry>> {
        let node_id = self.inner.workers.file_ref_manager().node_id();
        let regions = self.inner.workers.all_regions();

        let mut layers_distinct_table_dirs = HashMap::new();
        for region in regions {
            let table_dir = region.access_layer.table_dir();
            if !layers_distinct_table_dirs.contains_key(table_dir) {
                layers_distinct_table_dirs
                    .insert(table_dir.to_string(), region.access_layer.clone());
            }
        }

        stream::iter(layers_distinct_table_dirs)
            .map(|(_, access_layer)| access_layer.storage_sst_entries())
            .flatten()
            .map(move |entry| {
                entry.map(move |mut entry| {
                    entry.node_id = node_id;
                    entry
                })
            })
    }
}

const PRELOAD_SST_ON_INGEST_ENV: &str = "GREPTIME_PRELOAD_SST_ON_INGEST";

/// Process-wide switch read once on the first ingest. Imports bypass it.
static PRELOAD_SST_ON_INGEST: LazyLock<bool> = LazyLock::new(|| {
    let value = std::env::var(PRELOAD_SST_ON_INGEST_ENV).ok();
    parse_preload_sst_on_ingest(value.as_deref())
});

fn parse_preload_sst_on_ingest(value: Option<&str>) -> bool {
    match value {
        Some("true") => true,
        None | Some("false") => false,
        Some(_) => {
            warn!(
                "Invalid {PRELOAD_SST_ON_INGEST_ENV}, expected true or false. SST preloading remains disabled"
            );
            false
        }
    }
}

/// Check whether the region edit is valid.
///
/// Only adding or removing files to region is considered valid now.
fn is_valid_region_edit(edit: &RegionEdit) -> bool {
    edit.has_file_changes()
        && matches!(
            edit,
            RegionEdit {
                files_to_add: _,
                files_to_remove: _,
                timestamp_ms: _,
                compaction_time_window: None,
                flushed_entry_id: None,
                flushed_sequence: None,
                ..
            }
        )
        && edit.wal_recovery == WalRecoveryEdit::default()
}

/// A region version and its observed role. Consumers can check the role and
/// use the same version without looking up the region again.
pub struct RegionReadSnapshot<'a> {
    engine: &'a EngineInner,
    region: MitoRegionRef,
    version_data: VersionControlData,
    state: RegionState,
    query_start: Instant,
}

impl RegionReadSnapshot<'_> {
    /// Returns the role observed when the version was pinned.
    pub fn role(&self) -> RegionRole {
        self.state.reported_role()
    }

    /// Collects memtable and SST statistics from the pinned version.
    pub fn memtable_and_sst_stats(&self) -> Result<(Vec<MemtableStats>, Vec<FileMeta>)> {
        let version = &self.version_data.version;
        version.ensure_no_pending_tails()?;
        let memtable_stats = version
            .memtables
            .list_memtables()
            .iter()
            .map(|x| x.stats())
            .collect::<Vec<_>>();

        let sst_stats = version
            .ssts
            .levels()
            .iter()
            .flat_map(|level| level.files().map(|x| x.meta_ref()))
            .cloned()
            .collect::<Vec<_>>();
        Ok((memtable_stats, sst_stats))
    }

    /// Scans the pinned version with the fixed columns retained.
    pub async fn scan_batch(
        self,
        request: ScanRequest,
        filter_deleted: bool,
    ) -> Result<ScanBatchStream> {
        let mut scan_region = self.scan_region(request)?;
        scan_region.set_filter_deleted(filter_deleted);
        scan_region.keep_fixed_columns();
        scan_region.scanner().await?.scan_batch()
    }

    #[tracing::instrument(skip_all, fields(region_id = %self.region.region_id))]
    fn scan_region(self, mut request: ScanRequest) -> Result<ScanRegion> {
        let Self {
            engine,
            region,
            version_data,
            state,
            query_start,
        } = self;
        let region_id = region.region_id;
        if request.replica_requirement == ReplicaRequirement::Leader
            && state == RegionState::Follower
        {
            return crate::error::RegionStateSnafu {
                region_id,
                state,
                expect: RegionState::Leader(LeaderState::NORMAL),
            }
            .fail();
        }
        let version = version_data.version;
        version.ensure_no_pending_tails()?;

        if request.snapshot_on_scan && request.memtable_max_sequence.is_none() {
            request.memtable_max_sequence = Some(version_data.committed_sequence);
        }

        // Select the files and decide the exact capability from the same version
        // snapshot. Keep them together so the reader cannot recompute either
        // side from a different file set.
        let exact_selection = if request.exact_sequence_range {
            match exact_sequence_range(&request, &version) {
                Ok((files, sequence_range)) => Some((files, sequence_range)),
                Err(err) => {
                    debug!(
                        "Scan region {} exact sequence range denied: min={:?}, max={:?}, denial_reason=foreign_file_missing_barrier",
                        region_id, request.memtable_min_sequence, request.memtable_max_sequence,
                    );
                    return Err(err);
                }
            }
        } else {
            None
        };
        let exact_sequence_range = exact_selection
            .as_ref()
            .and_then(|(_, sequence_range)| *sequence_range);

        // An extension range provider may contribute ranges on a follower
        // region, and extension streams are returned without a row-level
        // sequence filter (`scan_flat_extension_range`), so exactness cannot
        // be proven when one is attached. Treat the capability as missing so
        // the request fails closed below instead of emitting out-of-range
        // rows. See the injection point in `ScanRegion::scan_input`.
        #[cfg(feature = "enterprise")]
        let provider_factory = engine
            .extension_range_provider_factory
            .as_ref()
            .filter(|_| state == RegionState::Follower);
        #[cfg(feature = "enterprise")]
        let extension_provider_blocks_exact =
            provider_factory.is_some() && exact_sequence_range.is_some();
        #[cfg(not(feature = "enterprise"))]
        let extension_provider_blocks_exact = false;
        let exact_sequence_range = if extension_provider_blocks_exact {
            None
        } else {
            exact_sequence_range
        };
        let exact_selection = exact_selection.map(|(files, _)| (files, exact_sequence_range));
        let exact_denial_reason = if !request.exact_sequence_range {
            "not_requested"
        } else if request.skip_sst_files {
            "sst_files_skipped"
        } else if request.memtable_min_sequence.is_none() {
            "missing_lower_bound"
        } else if request.memtable_max_sequence.is_none() {
            "missing_upper_bound"
        } else if !version.options.preserve_row_sequence {
            "preserve_row_sequence_disabled"
        } else if extension_provider_blocks_exact {
            "extension_provider"
        } else if exact_sequence_range.is_none() {
            "selected_file_barrier_not_admitted"
        } else {
            "none"
        };

        debug!(
            "Scan region {} exact sequence range: requested={}, min={:?}, max={:?}, committed={}, flushed={}, available={}, selected_files={}, denial_reason={}",
            region_id,
            request.exact_sequence_range,
            request.memtable_min_sequence,
            request.memtable_max_sequence,
            version_data.committed_sequence,
            version.flushed_sequence,
            exact_sequence_range.is_some(),
            exact_selection.as_ref().map_or(0, |(files, _)| files.len()),
            exact_denial_reason,
        );
        validate_sequence_fences(
            &request,
            &version,
            region_id,
            exact_sequence_range.is_some(),
            extension_provider_blocks_exact,
        )?;

        // Get cache.
        let cache_manager = engine.workers.cache_manager();

        let scan_region = ScanRegion::new(
            version,
            region.access_layer.clone(),
            request,
            CacheStrategy::EnableAll(cache_manager),
        )
        .with_query_stat_counters(region.region_stats.query_stat_counters())
        .with_max_concurrent_scan_files(engine.config.max_concurrent_scan_files)
        .with_scan_memory_tracker(engine.scan_memory_tracker.clone())
        .with_experimental_metadata_aggr(engine.config.experimental_metadata_aggr)
        .with_ignore_inverted_index(engine.config.inverted_index.apply_on_query.disabled())
        .with_ignore_fulltext_index(engine.config.fulltext_index.apply_on_query.disabled())
        .with_ignore_bloom_filter(engine.config.bloom_filter_index.apply_on_query.disabled())
        .with_start_time(query_start);
        let scan_region = if let Some(selection) = exact_selection {
            scan_region.with_exact_selection(selection)
        } else {
            scan_region
        };

        #[cfg(feature = "enterprise")]
        let scan_region = if let Some(factory) = provider_factory {
            let mut scan_region = scan_region;
            scan_region
                .set_extension_range_provider(factory.create_extension_range_provider(region));
            scan_region
        } else {
            scan_region
        };

        Ok(scan_region)
    }
}

/// Inner struct of [MitoEngine].
struct EngineInner {
    /// Region workers group.
    workers: WorkerGroup,
    /// Config of the engine.
    config: Arc<MitoConfig>,
    /// The Wal raw entry reader. `None` once the engine is stopped, so that it no longer holds
    /// the log store and the owner of the log store can close it.
    wal_raw_entry_reader: RwLock<Option<Arc<dyn RawEntryReader>>>,
    /// Waits for the WAL of a region to be durable. `None` once the engine is stopped, for the same
    /// reason as `wal_raw_entry_reader`.
    durability_barrier_factory: RwLock<Option<DurabilityBarrierFactory>>,
    /// Memory tracker for table scans.
    scan_memory_tracker: QueryMemoryTracker,
    /// The region hook (if any) registered via plugins; exposed for the GC worker
    /// to fire [`RegionHook::on_region_gc`].
    region_hook: Option<RegionHookRef>,
    sketch_read_handler: Option<SketchReadHandlerRef>,
    index_provider: Option<IndexKindProviderRef>,
    /// Asks the heartbeat task of the node to send a heartbeat now, see
    /// [MitoEngine::heartbeat_request].
    heartbeat_request: Arc<Notify>,
    #[cfg(feature = "enterprise")]
    extension_range_provider_factory: Option<BoxedExtensionRangeProviderFactory>,
}

type RegionOpenRequests = Vec<(RegionId, RegionOpenRequest)>;

/// The requests of a batch open, grouped by how the regions read their WAL.
#[derive(Default)]
struct BatchOpenRequests {
    /// Requests of regions that use the Kafka WAL, by topic.
    topic_regions: HashMap<String, RegionOpenRequests>,
    object_store_regions: RegionOpenRequests,
    /// Requests of regions that each read their own WAL, or have none.
    remaining_regions: RegionOpenRequests,
}

fn prepare_batch_open_requests(requests: RegionOpenRequests) -> Result<BatchOpenRequests> {
    let mut batch = BatchOpenRequests::default();
    for (region_id, request) in requests {
        match parse_wal_options(&request.options).context(SerdeJsonSnafu)? {
            WalOptions::Kafka(options) => {
                batch
                    .topic_regions
                    .entry(options.topic)
                    .or_default()
                    .push((region_id, request));
            }
            WalOptions::ObjectStore(_) => batch.object_store_regions.push((region_id, request)),
            WalOptions::RaftEngine | WalOptions::Noop => {
                batch.remaining_regions.push((region_id, request));
            }
        }
    }

    Ok(batch)
}

impl EngineInner {
    #[cfg(feature = "enterprise")]
    #[must_use]
    fn with_extension_range_provider_factory(
        self,
        extension_range_provider_factory: Option<BoxedExtensionRangeProviderFactory>,
    ) -> Self {
        Self {
            extension_range_provider_factory,
            ..self
        }
    }

    /// Stop the inner engine.
    async fn stop(&self) -> Result<()> {
        self.workers.stop().await?;
        // Release the log store once the workers no longer use it.
        let _ = self.wal_raw_entry_reader.write().unwrap().take();
        let _ = self.durability_barrier_factory.write().unwrap().take();
        Ok(())
    }

    /// Returns the Wal raw entry reader, or an error once the engine is stopped.
    fn wal_raw_entry_reader(&self) -> Result<Arc<dyn RawEntryReader>> {
        self.wal_raw_entry_reader
            .read()
            .unwrap()
            .clone()
            .context(EngineStoppedSnafu)
    }

    /// See [MitoEngine::wait_region_durable].
    async fn wait_region_durable(&self, region_id: RegionId) -> Result<()> {
        let (barrier, last_entry_id) = {
            let region = self.find_region(region_id)?;
            let factory = self.durability_barrier_factory.read().unwrap();
            let factory = factory.as_ref().context(EngineStoppedSnafu)?;
            (
                factory(region_id, &region.provider),
                region.version_control.current().last_entry_id,
            )
        };
        barrier.wait(last_entry_id).await
    }

    fn find_region(&self, region_id: RegionId) -> Result<MitoRegionRef> {
        self.workers
            .get_region(region_id)
            .context(RegionNotFoundSnafu { region_id })
    }

    /// Get metadata of a region.
    ///
    /// Returns error if the region doesn't exist.
    fn get_metadata(&self, region_id: RegionId) -> Result<RegionMetadataRef> {
        // Reading a region doesn't need to go through the region worker thread.
        let region = self.find_region(region_id)?;
        Ok(region.metadata())
    }

    /// Opens regions whose entries one read of `source` distributes. Regions that share a log hold
    /// one of `permits` together; otherwise each holds one until it waits for entries.
    async fn open_regions_together(
        &self,
        source: WalSource,
        region_requests: RegionOpenRequests,
        permits: Arc<Semaphore>,
    ) -> Result<Vec<(RegionId, Result<AffectedRows>)>> {
        // Safety: the semaphore is never closed.
        let shared_permit = match &source {
            WalSource::Shared(_) => Some(permits.acquire().await.unwrap()),
            WalSource::PerRegion => None,
        };
        let now = Instant::now();
        let region_ids = region_requests
            .iter()
            .map(|(region_id, _)| *region_id)
            .collect::<Vec<_>>();
        let wal = match &source {
            WalSource::Shared(provider) => provider.to_string(),
            WalSource::PerRegion => "the object store WAL".to_string(),
        };
        let (distributor, entry_receivers) = build_wal_entry_distributor_and_receivers(
            source,
            self.wal_raw_entry_reader()?,
            &region_ids,
            DEFAULT_ENTRY_RECEIVER_BUFFER_SIZE,
        );

        let mut responses = Vec::with_capacity(region_requests.len());
        for ((region_id, request), mut entry_receiver) in
            region_requests.into_iter().zip(entry_receivers)
        {
            if shared_permit.is_none() {
                // Safety: the semaphore is never closed.
                entry_receiver.open_permit = Some(permits.clone().acquire_owned().await.unwrap());
            }
            let (request, receiver) =
                WorkerRequest::new_open_region_request(region_id, request, Some(entry_receiver));
            let submitted = self.workers.submit_to_worker(region_id, request).await;
            responses.push(async move {
                submitted?;
                receiver.await.context(RecvSnafu)?
            });
        }

        // Waits for entries distribution.
        let distribution =
            common_runtime::spawn_global(async move { distributor.distribute().await });
        // Waits for worker returns.
        let responses = join_all(responses).await;
        // A region that missed entries has reported its own error.
        if let Err(err) = distribution.await {
            error!(err; "WAL distribution of {} failed", wal);
        }

        let num_failure = responses.iter().filter(|r| r.is_err()).count();
        info!(
            "Opened {} regions for {}, failures: {}, elapsed: {:?}",
            region_ids.len() - num_failure,
            wal,
            num_failure,
            now.elapsed(),
        );
        Ok(region_ids.into_iter().zip(responses).collect())
    }

    async fn handle_batch_open_requests(
        &self,
        parallelism: usize,
        requests: RegionOpenRequests,
    ) -> Result<Vec<(RegionId, Result<AffectedRows>)>> {
        let semaphore = Arc::new(Semaphore::new(parallelism));
        let num_requests = requests.len();
        let BatchOpenRequests {
            topic_regions,
            mut object_store_regions,
            mut remaining_regions,
        } = prepare_batch_open_requests(requests)?;
        // A lone region reads its WAL directly.
        if object_store_regions.len() < 2 {
            remaining_regions.append(&mut object_store_regions);
        }
        let mut responses = Vec::with_capacity(num_requests);

        if !topic_regions.is_empty() {
            let mut tasks = Vec::with_capacity(topic_regions.len());
            for (topic, region_requests) in topic_regions {
                tasks.push(self.open_regions_together(
                    WalSource::Shared(Provider::kafka_provider(topic)),
                    region_requests,
                    semaphore.clone(),
                ))
            }
            let r = try_join_all(tasks).await?;
            responses.extend(r.into_iter().flatten());
        }

        if !object_store_regions.is_empty() {
            let r = self
                .open_regions_together(
                    WalSource::PerRegion,
                    object_store_regions,
                    semaphore.clone(),
                )
                .await?;
            responses.extend(r);
        }

        if !remaining_regions.is_empty() {
            let mut tasks = Vec::with_capacity(remaining_regions.len());
            let mut region_ids = Vec::with_capacity(remaining_regions.len());
            for (region_id, request) in remaining_regions {
                let semaphore_moved = semaphore.clone();
                region_ids.push(region_id);
                tasks.push(async move {
                    // Safety: semaphore must exist
                    let _permit = semaphore_moved.acquire().await.unwrap();
                    let (request, receiver) =
                        WorkerRequest::new_open_region_request(region_id, request, None);

                    self.workers.submit_to_worker(region_id, request).await?;

                    receiver.await.context(RecvSnafu)?
                })
            }

            let results = join_all(tasks).await;
            responses.extend(region_ids.into_iter().zip(results));
        }

        Ok(responses)
    }

    /// Prepares the takeovers among `requests`: catchups that make a region whose manifest is
    /// published conditionally writable and name a source but no entry it reported. It reads
    /// the latest manifest version in storage of each, noting when each read returned, then asks
    /// for one heartbeat for them all, then lists the WAL of each source once, so every listing
    /// follows every version read. Requests that are not takeovers are left to the worker, which
    /// also answers a region that is writable or busy. A failure is only that request's result.
    /// Returns what was prepared for each request, at the request's position.
    async fn prepare_takeovers(
        &self,
        parallelism: usize,
        requests: &[(RegionId, RegionCatchupRequest)],
    ) -> Vec<Option<Result<TakeoverPrepared>>> {
        let mut prepared = Vec::new();
        prepared.resize_with(requests.len(), || None);
        let mut takeovers = Vec::new();
        for (position, (region_id, request)) in requests.iter().enumerate() {
            let region_id = *region_id;
            let Some(region) = self.workers.get_region(region_id) else {
                continue;
            };
            let Some(source_node_id) = takeover_source(request, &region) else {
                continue;
            };
            let Some(candidate_lease_id) = request.candidate_lease_id else {
                let error = InvalidRequestSnafu {
                    region_id,
                    reason: "a takeover must name its candidate lease",
                };
                prepared[position] = Some(error.fail());
                continue;
            };
            takeovers.push((position, region, source_node_id, candidate_lease_id));
        }
        if takeovers.is_empty() {
            return prepared;
        }

        let semaphore = Semaphore::new(parallelism);
        let versions = join_all(takeovers.iter().map(|(_, region, _, _)| async {
            // Safety: the semaphore is never closed.
            let _permit = semaphore.acquire().await.unwrap();
            let version = region.manifest_ctx.latest_stored_version().await;
            (version, Instant::now())
        }))
        .await;
        // A heartbeat sent from now on is after every version read.
        self.heartbeat_request.notify_one();

        // The bound of each source's WAL, or the error of its listing.
        let mut bounds: HashMap<u64, std::result::Result<Option<EntryId>, Arc<BoxedError>>> =
            HashMap::new();
        for ((position, region, node_id, candidate_lease_id), (version, read_at)) in
            takeovers.into_iter().zip(versions)
        {
            let region_id = region.region_id;
            let result = async {
                let version = version?;
                // Entries written before ALTER enabled skip_wal may still need replay.
                let bound = match bounds.get(&node_id) {
                    Some(bound) => bound.clone(),
                    None => {
                        let bound = self
                            .wal_raw_entry_reader()?
                            .list_upper_bound(node_id, region_id)
                            .await
                            .map_err(Arc::new);
                        bounds.insert(node_id, bound.clone());
                        bound
                    }
                };
                let bound = bound.context(ListNodeWalSnafu { region_id, node_id })?;
                let bound = bound.context(RemoteWalUnsupportedSnafu { region_id, node_id })?;
                Ok(TakeoverPrepared {
                    version,
                    read_at,
                    bound,
                    candidate_lease_id,
                })
            }
            .await;
            prepared[position] = Some(result);
        }
        prepared
    }

    async fn catchup_topic_regions(
        &self,
        provider: Provider,
        region_requests: Vec<(RegionId, RegionCatchupRequest)>,
    ) -> Result<Vec<(RegionId, Result<AffectedRows>)>> {
        let now = Instant::now();
        let region_ids = region_requests
            .iter()
            .map(|(region_id, _)| *region_id)
            .collect::<Vec<_>>();
        let (distributor, entry_receivers) = build_wal_entry_distributor_and_receivers(
            WalSource::Shared(provider.clone()),
            self.wal_raw_entry_reader()?,
            &region_ids,
            DEFAULT_ENTRY_RECEIVER_BUFFER_SIZE,
        );

        let mut responses = Vec::with_capacity(region_requests.len());
        for ((region_id, request), entry_receiver) in
            region_requests.into_iter().zip(entry_receivers)
        {
            let (request, receiver) = WorkerRequest::new_catchup_region_request(
                region_id,
                request,
                Some(entry_receiver),
                None,
            );
            let submitted = self.workers.submit_to_worker(region_id, request).await;
            responses.push(async move {
                submitted?;
                receiver.await.context(RecvSnafu)?
            });
        }

        // Wait for entries distribution.
        let distribution =
            common_runtime::spawn_global(async move { distributor.distribute().await });
        // Wait for worker returns.
        let responses = join_all(responses).await;
        // A region that missed entries has reported its own error.
        if let Err(err) = distribution.await {
            error!(err; "WAL distribution of {} failed", provider);
        }

        let num_failure = responses.iter().filter(|r| r.is_err()).count();
        info!(
            "Caught up {} regions for topic '{}', failures: {}, elapsed: {:?}",
            region_ids.len() - num_failure,
            // Safety: provider is kafka provider.
            provider.as_kafka_provider().unwrap(),
            num_failure,
            now.elapsed(),
        );

        Ok(region_ids.into_iter().zip(responses).collect())
    }

    async fn handle_batch_catchup_requests(
        &self,
        parallelism: usize,
        requests: Vec<(RegionId, RegionCatchupRequest)>,
    ) -> Result<Vec<(RegionId, Result<AffectedRows>)>> {
        // A zero parallelism would hold every request on its permit.
        let parallelism = parallelism.max(1);
        let mut responses = Vec::with_capacity(requests.len());
        let mut topic_regions: HashMap<Arc<KafkaProvider>, Vec<_>> = HashMap::new();
        let mut remaining_region_requests = vec![];

        for (region_id, request) in requests {
            match self.workers.get_region(region_id) {
                Some(region) => match region.provider.as_kafka_provider() {
                    Some(provider) => {
                        topic_regions
                            .entry(provider.clone())
                            .or_default()
                            .push((region_id, request));
                    }
                    None => {
                        remaining_region_requests.push((region_id, request));
                    }
                },
                None => responses.push((region_id, RegionNotFoundSnafu { region_id }.fail())),
            }
        }

        let semaphore = Arc::new(Semaphore::new(parallelism));

        if !topic_regions.is_empty() {
            let mut tasks = Vec::with_capacity(topic_regions.len());
            for (provider, region_requests) in topic_regions {
                let semaphore_moved = semaphore.clone();
                tasks.push(async move {
                    // Safety: semaphore must exist
                    let _permit = semaphore_moved.acquire().await.unwrap();
                    self.catchup_topic_regions(Provider::Kafka(provider), region_requests)
                        .await
                })
            }

            let r = try_join_all(tasks).await?;
            responses.extend(r.into_iter().flatten());
        }

        if !remaining_region_requests.is_empty() {
            let takeovers = self
                .prepare_takeovers(parallelism, &remaining_region_requests)
                .await;
            let mut tasks = Vec::with_capacity(remaining_region_requests.len());
            let mut region_ids = Vec::with_capacity(remaining_region_requests.len());
            for ((region_id, request), takeover) in
                remaining_region_requests.into_iter().zip(takeovers)
            {
                // A failed preparation is answered by the worker, which first skips the catchup
                // of a region that is writable and awaits no Leader lease.
                let semaphore_moved = semaphore.clone();
                region_ids.push(region_id);
                tasks.push(async move {
                    // Safety: semaphore must exist
                    let _permit = semaphore_moved.acquire().await.unwrap();
                    let (request, receiver) = WorkerRequest::new_catchup_region_request(
                        region_id, request, None, takeover,
                    );

                    self.workers.submit_to_worker(region_id, request).await?;

                    receiver.await.context(RecvSnafu)?
                })
            }

            let results = join_all(tasks).await;
            responses.extend(region_ids.into_iter().zip(results));
        }

        Ok(responses)
    }

    /// Handles [RegionRequest] and return its executed result.
    async fn handle_request(
        &self,
        region_id: RegionId,
        request: RegionRequest,
    ) -> Result<AffectedRows> {
        let region_metadata = self.get_metadata(region_id).ok();
        let (request, receiver) =
            WorkerRequest::try_from_region_request(region_id, request, region_metadata)?;
        self.workers.submit_to_worker(region_id, request).await?;

        receiver.await.context(RecvSnafu)?
    }

    /// Returns the sequence of latest committed data.
    fn get_committed_sequence(&self, region_id: RegionId) -> Result<SequenceNumber> {
        // Reading a region doesn't need to go through the region worker thread.
        self.find_region(region_id)
            .map(|r| r.find_committed_sequence())
    }

    async fn scan_bounds(
        &self,
        region_id: RegionId,
        request: &RegionScanBoundsRequest,
    ) -> RegionScanBoundsOutcome {
        let Some(region) = self.workers.get_region(region_id) else {
            return RegionScanBoundsOutcome::default();
        };
        #[cfg(feature = "enterprise")]
        let has_extension_range_provider = self.extension_range_provider_factory.is_some();
        #[cfg(not(feature = "enterprise"))]
        let has_extension_range_provider = false;
        let version_data = region.version_control.current();
        if version_data.is_dropped {
            return RegionScanBoundsOutcome::default();
        }
        let cache_strategy = CacheStrategy::EnableAll(self.workers.cache_manager());
        crate::read::scan_region::bounds::scan_version_bounds(
            &version_data.version,
            &cache_strategy,
            has_extension_range_provider,
            request,
        )
        .await
    }

    /// Converts the [`RegionRole`]. Unlike lease and catchup promotions, a conversion to Leader
    /// does not check whether the region waits for a reload, and unlike a lease it is not held
    /// back while a catchup runs on the region.
    fn set_region_role(&self, region_id: RegionId, role: RegionRole) -> Result<()> {
        let region = self.find_region(region_id)?;
        let was_leader = region.region_role() == RegionRole::Leader;
        let previous = region.set_role(role);
        let mut ended_wait = None;
        if role == RegionRole::Leader && !was_leader {
            // No lease comes for a direct promotion, so it counts as one. A leader is not promoted.
            ended_wait = region.manifest_ctx.record_leader_lease(Instant::now());
        }
        self.notify_if_can_no_longer_replay(&region, previous);
        self.notify_if_became_writable(&region, previous);
        self.notify_if_leader_lease_wait_ended(&region, ended_wait);
        Ok(())
    }

    /// Asks the worker to cancel the tail replay of `region` if a role change left it unable to
    /// replay. `previous` is the state the change replaced; a later state could come from a
    /// concurrent promotion. A change to Leader only replaces states that cannot replay. A replay
    /// may wait on I/O that never notices the role change.
    fn notify_if_can_no_longer_replay(
        &self,
        region: &MitoRegionRef,
        previous: Option<RegionState>,
    ) {
        if previous.is_some_and(RegionState::can_replay_tails) {
            self.workers.notify_cannot_replay(region);
        }
    }

    /// Logs the end of the wait of `region` for its Leader lease, which lasted `waited`, and
    /// tells its worker to start what the wait deferred. Does nothing if the lease ended no wait
    /// or the region waits again, so a wait ends with one notification.
    fn notify_if_leader_lease_wait_ended(&self, region: &MitoRegionRef, waited: Option<Duration>) {
        let Some(waited) = waited else {
            return;
        };
        if region.manifest_ctx.awaits_leader_lease() {
            return;
        }
        info!(
            "Region {} received its Leader lease {:?} after a catchup made it writable",
            region.region_id, waited
        );
        self.workers.notify_leader_lease_wait_ended(region);
    }

    /// Tells the worker that a role change outside it made `region` a writable leader from the
    /// state `replaced`, so it replays the pending tails and runs the work due once the region is
    /// a writable leader with its Leader lease. The worker may already have started an ALTER or
    /// an edit of the region. Only a change that replaced a state that cannot replay tails (a
    /// staging, downgrading or follower region) sends it, so the Leader lease a writable leader
    /// receives with every heartbeat, which changes no state, sends none.
    fn notify_if_became_writable(&self, region: &MitoRegionRef, replaced: Option<RegionState>) {
        if replaced.is_some_and(|state| !state.can_replay_tails()) && region.can_replay_tails() {
            self.workers.notify_writable(region);
        }
    }

    /// Sets read-only for a region and ensures no more writes in the region after it returns.
    async fn set_region_role_state_gracefully(
        &self,
        region_id: RegionId,
        region_role_state: SettableRegionRoleState,
    ) -> Result<SetRegionRoleStateResponse> {
        // Notes: It acquires the mutable ownership to ensure no other threads,
        // Therefore, we submit it to the worker.
        let (request, receiver) =
            WorkerRequest::new_set_readonly_gracefully(region_id, region_role_state);
        self.workers.submit_to_worker(region_id, request).await?;

        receiver.await.context(RecvSnafu)
    }

    async fn sync_region(
        &self,
        region_id: RegionId,
        manifest_info: RegionManifestInfo,
    ) -> Result<(ManifestVersion, bool)> {
        ensure!(manifest_info.is_mito(), MitoManifestInfoSnafu);
        let manifest_version = manifest_info.data_manifest_version();
        let (request, receiver) =
            WorkerRequest::new_sync_region_request(region_id, manifest_version);
        self.workers.submit_to_worker(region_id, request).await?;

        receiver.await.context(RecvSnafu)?
    }

    async fn remap_manifests(
        &self,
        request: RemapManifestsRequest,
    ) -> Result<RemapManifestsResponse> {
        let region_id = request.region_id;
        let (request, receiver) = WorkerRequest::try_from_remap_manifests_request(request)?;
        self.workers.submit_to_worker(region_id, request).await?;
        let manifest_paths = receiver.await.context(RecvSnafu)??;
        Ok(RemapManifestsResponse { manifest_paths })
    }

    async fn copy_region_from(
        &self,
        region_id: RegionId,
        request: MitoCopyRegionFromRequest,
    ) -> Result<MitoCopyRegionFromResponse> {
        let (request, receiver) =
            WorkerRequest::try_from_copy_region_from_request(region_id, request)?;
        self.workers.submit_to_worker(region_id, request).await?;
        let response = receiver.await.context(RecvSnafu)??;
        Ok(response)
    }

    fn role(&self, region_id: RegionId) -> Option<RegionRole> {
        self.workers
            .get_region(region_id)
            .map(|region| region.region_role())
    }
}

fn validate_sequence_fences(
    request: &ScanRequest,
    version: &crate::region::version::Version,
    region_id: RegionId,
    exact_sequence_range_available: bool,
    extension_provider_blocks_exact: bool,
) -> Result<()> {
    if request.exact_sequence_range {
        // Exact `sequence_range` mode: when the capability is available the
        // requested (C, H] delta is enforced row-level on memtables and every
        // SST, so the lower/upper fences can be relaxed. When it is not, we
        // must fail with a structured stale/unsupported error so Flow falls
        // back instead of silently reading an approximate superset.
        if !exact_sequence_range_available {
            if let Some(given_seq) = request.memtable_min_sequence {
                let min_readable_seq = version.flushed_sequence;
                ensure!(
                    given_seq >= min_readable_seq,
                    IncrementalQueryStaleSnafu {
                        region_id,
                        given_seq,
                        min_readable_seq,
                    }
                );
            }

            if let Some(given_seq) = request.memtable_max_sequence {
                let min_enforceable_seq = version.flushed_sequence;
                ensure!(
                    given_seq >= min_enforceable_seq,
                    SnapshotFenceStaleSnafu {
                        region_id,
                        given_seq,
                        min_enforceable_seq,
                    }
                );
            }

            // Both bounds are enforceable against the flushed frontier, yet the
            // region cannot serve an exact row-level delta (preserve option off,
            // a file without the preserved-sequence marker, or a follower with
            // an extension range provider). Main semantics would silently
            // return rows outside (C, H], so fail instead.
            return SequenceRangeUnsupportedSnafu {
                region_id,
                min_seq: request.memtable_min_sequence.unwrap_or_default(),
                max_seq: request.memtable_max_sequence.unwrap_or_default(),
                reason: sequence_range_unsupported_reason(version, extension_provider_blocks_exact),
            }
            .fail();
        }
    } else {
        // Non-exact mode (including historical `memtable_only` scans): keep
        // main's fences exactly as-is. The preserve option never relaxes them
        // because `exact_sequence_range` is the only explicit exact intent.
        if let Some(given_seq) = request.memtable_min_sequence {
            let min_readable_seq = version.flushed_sequence;
            ensure!(
                given_seq >= min_readable_seq,
                IncrementalQueryStaleSnafu {
                    region_id,
                    given_seq,
                    min_readable_seq,
                }
            );
        }

        if let Some(given_seq) = request.memtable_max_sequence
            && !request.skip_sst_files
        {
            // Explicit snapshot fences that include SST reads are enforceable
            // only while the requested upper bound is not older than the
            // region's flushed frontier. If H has already been flushed into SST,
            // mito cannot apply a memtable-only sequence upper bound to that
            // SST scan, so fail and let Flow rebind the fenced repair instead
            // of reading rows beyond H.
            let min_enforceable_seq = version.flushed_sequence;
            ensure!(
                given_seq >= min_enforceable_seq,
                SnapshotFenceStaleSnafu {
                    region_id,
                    given_seq,
                    min_enforceable_seq,
                }
            );
        }
    }

    Ok(())
}

fn sequence_range_unsupported_reason(
    version: &crate::region::version::Version,
    extension_provider_blocks_exact: bool,
) -> String {
    if extension_provider_blocks_exact {
        "region is a follower with an extension range provider, whose streams cannot be filtered by sequence".to_string()
    } else if version.options.preserve_row_sequence {
        "region has files without preserved per-row sequences".to_string()
    } else {
        "region does not preserve per-row sequences (preserve_row_sequence is off)".to_string()
    }
}

fn map_batch_responses(responses: Vec<(RegionId, Result<AffectedRows>)>) -> BatchResponses {
    responses
        .into_iter()
        .map(|(region_id, response)| {
            (
                region_id,
                response.map(RegionResponse::new).map_err(BoxedError::new),
            )
        })
        .collect()
}

#[async_trait]
impl RegionEngine for MitoEngine {
    fn sketch_reader(&self) -> Option<&dyn SketchReader> {
        self.inner.sketch_read_handler.as_ref().map(|_| self as _)
    }

    fn name(&self) -> &str {
        MITO_ENGINE_NAME
    }

    #[tracing::instrument(skip_all)]
    async fn handle_batch_open_requests(
        &self,
        parallelism: usize,
        requests: Vec<(RegionId, RegionOpenRequest)>,
    ) -> Result<BatchResponses, BoxedError> {
        // TODO(weny): add metrics.
        self.inner
            .handle_batch_open_requests(parallelism, requests)
            .await
            .map(map_batch_responses)
            .map_err(BoxedError::new)
    }

    #[tracing::instrument(skip_all)]
    async fn handle_batch_catchup_requests(
        &self,
        parallelism: usize,
        requests: Vec<(RegionId, RegionCatchupRequest)>,
    ) -> Result<BatchResponses, BoxedError> {
        self.inner
            .handle_batch_catchup_requests(parallelism, requests)
            .await
            .map(map_batch_responses)
            .map_err(BoxedError::new)
    }

    /// Sends the puts to regions of the same worker in one message, so that the worker writes
    /// them in one batch and one WAL append. The messages are sent on their own task, so every
    /// response can be awaited at once.
    fn handle_batch_put_requests(
        self: Arc<Self>,
        requests: Vec<(RegionId, RegionPutRequest)>,
    ) -> Vec<BatchPutResponse> {
        let mut writes = Vec::with_capacity(requests.len());
        let mut responses = Vec::with_capacity(requests.len());
        for (region_id, request) in requests {
            let request = RegionRequest::Put(request);
            let timer = HANDLE_REQUEST_ELAPSED
                .with_label_values(&[request.request_type()])
                .start_timer();
            let region_metadata = self.inner.get_metadata(region_id).ok();
            let response =
                match WorkerRequest::try_from_region_request(region_id, request, region_metadata) {
                    Ok((WorkerRequest::Write(write), receiver)) => {
                        writes.push(write);
                        async move {
                            let _timer = timer;
                            receiver
                                .await
                                .context(RecvSnafu)
                                .flatten()
                                .map(RegionResponse::new)
                                .map_err(BoxedError::new)
                        }
                        .boxed()
                    }
                    Ok(_) => unreachable!("a put converts to a write"),
                    Err(e) => future::ready(Err(BoxedError::new(e))).boxed(),
                };
            responses.push((vec![region_id], response));
        }
        let inner = self.inner.clone();
        common_runtime::spawn_ingest(async move { inner.workers.submit_writes(writes).await });
        responses
    }

    #[tracing::instrument(skip_all)]
    async fn handle_request(
        &self,
        region_id: RegionId,
        request: RegionRequest,
    ) -> Result<RegionResponse, BoxedError> {
        let _timer = HANDLE_REQUEST_ELAPSED
            .with_label_values(&[request.request_type()])
            .start_timer();

        let is_alter = matches!(request, RegionRequest::Alter(_));
        let is_create = matches!(request, RegionRequest::Create(_));
        let mut response = self
            .inner
            .handle_request(region_id, request)
            .await
            .map(RegionResponse::new)
            .map_err(BoxedError::new)?;

        if is_alter {
            self.handle_alter_response(region_id, &mut response)
                .map_err(BoxedError::new)?;
        } else if is_create {
            self.handle_create_response(region_id, &mut response)
                .map_err(BoxedError::new)?;
        }

        Ok(response)
    }

    #[tracing::instrument(skip_all)]
    async fn handle_query(
        &self,
        region_id: RegionId,
        request: ScanRequest,
    ) -> Result<RegionScannerRef, BoxedError> {
        self.scan_region(region_id, request)
            .map_err(BoxedError::new)?
            .region_scanner()
            .await
            .map_err(BoxedError::new)
    }

    async fn scan_bounds(
        &self,
        region_id: RegionId,
        request: &RegionScanBoundsRequest,
    ) -> Result<RegionScanBoundsOutcome, BoxedError> {
        Ok(self.inner.scan_bounds(region_id, request).await)
    }

    fn query_memory_tracker(&self) -> Option<QueryMemoryTracker> {
        (self.inner.config.scan_memory_mode == ScanMemoryMode::Extended)
            .then(|| self.inner.scan_memory_tracker.clone())
    }

    async fn get_committed_sequence(
        &self,
        region_id: RegionId,
    ) -> Result<SequenceNumber, BoxedError> {
        self.inner
            .get_committed_sequence(region_id)
            .map_err(BoxedError::new)
    }

    /// Retrieve region's metadata.
    async fn get_metadata(
        &self,
        region_id: RegionId,
    ) -> std::result::Result<RegionMetadataRef, BoxedError> {
        self.inner.get_metadata(region_id).map_err(BoxedError::new)
    }

    /// Stop the engine.
    ///
    /// Stopping the engine doesn't stop the underlying log store as other components might
    /// still use it. (When no other components are referencing the log store, it will
    /// automatically shutdown.)
    async fn stop(&self) -> std::result::Result<(), BoxedError> {
        self.inner.stop().await.map_err(BoxedError::new)
    }

    fn region_statistic(&self, region_id: RegionId) -> Option<RegionStatistic> {
        self.get_region_statistic(region_id)
    }

    fn heartbeat_statistic(&self, region_id: RegionId) -> Option<RegionStatistic> {
        self.find_region(region_id)
            .map(|region| region.heartbeat_statistic())
    }

    fn set_region_role(&self, region_id: RegionId, role: RegionRole) -> Result<(), BoxedError> {
        self.inner
            .set_region_role(region_id, role)
            .map_err(BoxedError::new)
    }

    fn set_region_role_with_lease(
        &self,
        region_id: RegionId,
        role: RegionRole,
        sent_at: Instant,
        deadline: Instant,
        candidate_lease_id: Option<u64>,
    ) -> Result<bool, BoxedError> {
        // Before the role, so a lease the region ignores still counts.
        self.record_granted_lease(region_id, sent_at, candidate_lease_id);
        let region = self.inner.find_region(region_id).map_err(BoxedError::new)?;
        // Before the role, and even if the role leaves the region's state unchanged.
        if role.writable() {
            region.manifest_ctx.leader_deadline.extend(deadline);
        }
        if role == RegionRole::Leader {
            let promotion = region
                .manifest_ctx
                .promote_unless_downgrade_started_after(sent_at, region_id);
            self.inner
                .notify_if_became_writable(&region, promotion.replaced);
            self.inner
                .notify_if_leader_lease_wait_ended(&region, promotion.ended_wait);
            return Ok(promotion.promoted);
        }
        // The metasrv grants it to the leader of a region whose route is in staging, and unless a
        // catchup runs on the region it ends the wait for a Leader lease too.
        if role == RegionRole::StagingLeader && region.manifest_ctx.awaits_leader_lease() {
            let ended_wait = region.manifest_ctx.record_staging_leader_lease(sent_at);
            self.inner
                .notify_if_leader_lease_wait_ended(&region, ended_wait);
        }
        // A Follower lease carrying a candidate lease id goes to a migration's target. It leaves
        // the state of a region that awaits its Leader lease unchanged instead of demoting it, and
        // still counts as applied. Keep this out of `MitoRegion::set_role`, whose other callers
        // must demote such a region.
        let previous = if role == RegionRole::Follower && candidate_lease_id.is_some() {
            region.manifest_ctx.demote_candidate(region_id)
        } else {
            region.set_role(role)
        };
        self.inner.notify_if_can_no_longer_replay(&region, previous);
        Ok(true)
    }

    async fn persist_backfilled_metadata(&self, region_id: RegionId) -> Result<(), BoxedError> {
        let (sender, receiver) = oneshot::channel();
        self.inner
            .workers
            .submit_to_worker(
                region_id,
                WorkerRequest::FinalizeLeasePromotion { region_id, sender },
            )
            .await
            .map_err(BoxedError::new)?;
        receiver.await.context(RecvSnafu).map_err(BoxedError::new)
    }

    async fn set_region_role_state_gracefully(
        &self,
        region_id: RegionId,
        region_role_state: SettableRegionRoleState,
    ) -> Result<SetRegionRoleStateResponse, BoxedError> {
        let _timer = HANDLE_REQUEST_ELAPSED
            .with_label_values(&["set_region_role_state_gracefully"])
            .start_timer();

        self.inner
            .set_region_role_state_gracefully(region_id, region_role_state)
            .await
            .map_err(BoxedError::new)
    }

    async fn sync_region(
        &self,
        region_id: RegionId,
        request: SyncRegionFromRequest,
    ) -> Result<SyncRegionFromResponse, BoxedError> {
        let manifest_info = request
            .into_region_manifest_info()
            .context(UnexpectedSnafu {
                err_msg: "Expected a manifest info request",
            })
            .map_err(BoxedError::new)?;
        let (_, synced) = self
            .inner
            .sync_region(region_id, manifest_info)
            .await
            .map_err(BoxedError::new)?;

        Ok(SyncRegionFromResponse::Mito { synced })
    }

    async fn remap_manifests(
        &self,
        request: RemapManifestsRequest,
    ) -> Result<RemapManifestsResponse, BoxedError> {
        self.inner
            .remap_manifests(request)
            .await
            .map_err(BoxedError::new)
    }

    async fn wal_release_bound(
        &self,
        region_id: RegionId,
        request: RegionOpenRequest,
        entry_id: EntryId,
    ) -> Result<Option<EntryId>, BoxedError> {
        MitoEngine::wal_release_bound(self, region_id, request, entry_id)
            .await
            .map_err(BoxedError::new)
    }

    fn role(&self, region_id: RegionId) -> Option<RegionRole> {
        self.inner.role(region_id)
    }

    fn is_confirmed_leader(&self, region_id: RegionId) -> Option<bool> {
        self.find_region(region_id)
            .map(|region| region.is_confirmed_leader())
    }

    fn has_skip_wal_writes(&self, region_id: RegionId) -> bool {
        self.find_region(region_id)
            .is_some_and(|region| region.version().memtables.has_skip_wal_writes())
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

impl MitoEngine {
    fn handle_alter_response(
        &self,
        region_id: RegionId,
        response: &mut RegionResponse,
    ) -> Result<()> {
        if let Some(statistic) = self.region_statistic(region_id) {
            Self::encode_manifest_info_to_extensions(
                &region_id,
                statistic.manifest,
                &mut response.extensions,
            )?;
        }
        let column_metadatas = self
            .inner
            .find_region(region_id)
            .ok()
            .map(|r| r.metadata().column_metadatas.clone());
        if let Some(column_metadatas) = column_metadatas {
            Self::encode_column_metadatas_to_extensions(
                &region_id,
                column_metadatas,
                &mut response.extensions,
            )?;
        }
        Ok(())
    }

    fn handle_create_response(
        &self,
        region_id: RegionId,
        response: &mut RegionResponse,
    ) -> Result<()> {
        let column_metadatas = self
            .inner
            .find_region(region_id)
            .ok()
            .map(|r| r.metadata().column_metadatas.clone());
        if let Some(column_metadatas) = column_metadatas {
            Self::encode_column_metadatas_to_extensions(
                &region_id,
                column_metadatas,
                &mut response.extensions,
            )?;
        }
        Ok(())
    }
}

// Tests methods.
#[cfg(any(test, feature = "test"))]
#[allow(clippy::too_many_arguments)]
impl MitoEngine {
    /// Returns a new [MitoEngine] for tests.
    pub async fn new_for_test<S: LogStore>(
        data_home: &str,
        mut config: MitoConfig,
        log_store: Arc<S>,
        object_store_manager: ObjectStoreManagerRef,
        write_buffer_manager: Option<crate::flush::WriteBufferManagerRef>,
        listener: Option<crate::engine::listener::EventListenerRef>,
        time_provider: crate::time_provider::TimeProviderRef,
        schema_metadata_manager: SchemaMetadataManagerRef,
        file_ref_manager: FileReferenceManagerRef,
        partition_expr_fetcher: PartitionExprFetcherRef,
    ) -> Result<MitoEngine> {
        config.sanitize(data_home)?;

        let config = Arc::new(config);
        let durability_barrier_factory = Wal::new(log_store.clone()).durability_barrier_factory();
        let wal_raw_entry_reader = Arc::new(LogStoreRawEntryReader::new(log_store.clone()));
        let total_memory = get_total_memory_bytes().max(0) as u64;
        let scan_memory_limit = config.scan_memory_limit.resolve(total_memory) as usize;
        let scan_memory_tracker = QueryMemoryTracker::builder(scan_memory_limit)
            .optional_percent(crate::read::read_ahead::MEMORY_PERCENT)
            .on_update(|usage| {
                SCAN_MEMORY_USAGE_BYTES.set(usage as i64);
            })
            .on_exhausted(|| {
                SCAN_MEMORY_EXHAUSTED_TOTAL.inc();
            })
            .on_reject(|| {
                SCAN_REQUESTS_REJECTED_TOTAL.inc();
            })
            .build();
        Ok(MitoEngine {
            inner: Arc::new(EngineInner {
                workers: WorkerGroup::start_for_test(
                    data_home,
                    config.clone(),
                    log_store,
                    object_store_manager,
                    write_buffer_manager,
                    listener,
                    schema_metadata_manager,
                    file_ref_manager,
                    time_provider,
                    partition_expr_fetcher,
                )
                .await?,
                config,
                wal_raw_entry_reader: RwLock::new(Some(wal_raw_entry_reader)),
                durability_barrier_factory: RwLock::new(Some(durability_barrier_factory)),
                scan_memory_tracker,
                region_hook: None,
                sketch_read_handler: None,
                index_provider: None,
                heartbeat_request: Arc::new(Notify::new()),
                #[cfg(feature = "enterprise")]
                extension_range_provider_factory: None,
            }),
        })
    }

    /// Returns the purge scheduler.
    pub fn purge_scheduler(&self) -> &crate::schedule::scheduler::SchedulerRef {
        self.inner.workers.purge_scheduler()
    }
}

/// Evaluates region-constant predicates before visiting any of its files.
fn manifest_region_matches(
    region_id: RegionId,
    node_id: Option<u64>,
    filters: &MetadataFilter,
) -> bool {
    filters.matches(|column| {
        Some(match column {
            sst_entry::REGION_ID => ScalarValue::UInt64(Some(region_id.as_u64())),
            sst_entry::TABLE_ID => ScalarValue::UInt32(Some(region_id.table_id())),
            sst_entry::REGION_NUMBER => ScalarValue::UInt32(Some(region_id.region_number())),
            sst_entry::REGION_GROUP => ScalarValue::UInt8(Some(region_id.region_group())),
            sst_entry::REGION_SEQUENCE => ScalarValue::UInt32(Some(region_id.region_sequence())),
            sst_entry::NODE_ID => ScalarValue::UInt64(node_id),
            _ => return None,
        })
    })
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;
    use crate::sst::file::FileMeta;

    #[test]
    fn test_manifest_region_predicates() {
        use super::manifest_region_matches;
        use common_recordbatch::filter::MetadataFilter;
        use datafusion_expr::{col, lit};
        let region = store_api::storage::RegionId::new(42, 3);
        for (expr, expected) in [
            (col("region_id").eq(lit(region.as_u64())), true),
            (col("region_id").eq(lit(region.as_u64() + 1)), false),
            (col("table_id").eq(lit(42u32)), true),
            (col("node_id").is_null(), true),
            (col("file_size").gt(lit(100u64)), true),
            // A type mismatch is left to the residual filter, never pruned.
            (col("region_id").eq(lit("invalid")), true),
        ] {
            let filter = MetadataFilter::new(std::slice::from_ref(&expr));
            assert_eq!(
                manifest_region_matches(region, None, &filter),
                expected,
                "{expr}"
            );
        }
    }

    #[test]
    fn test_is_valid_region_edit() {
        for edit in [
            RegionEdit {
                series_indexes_to_add: vec![FileMeta::default().into()],
                ..Default::default()
            },
            RegionEdit {
                series_indexes_to_remove: vec![FileMeta::default().file_id()],
                ..Default::default()
            },
        ] {
            assert!(is_valid_region_edit(&edit));
            assert!(!is_valid_region_edit(&RegionEdit {
                flushed_entry_id: Some(1),
                ..edit
            }));
        }
        // Valid: has only "files_to_add"
        let edit = RegionEdit {
            files_to_add: vec![FileMeta::default().into()],
            files_to_remove: vec![],
            timestamp_ms: None,
            compaction_time_window: None,
            flushed_entry_id: None,
            flushed_sequence: None,
            committed_sequence: None,
            ..Default::default()
        };
        assert!(is_valid_region_edit(&edit));

        // Invalid: "files_to_add" and "files_to_remove" are both empty
        let edit = RegionEdit {
            files_to_add: vec![],
            files_to_remove: vec![],
            timestamp_ms: None,
            compaction_time_window: None,
            flushed_entry_id: None,
            flushed_sequence: None,
            committed_sequence: None,
            ..Default::default()
        };
        assert!(!is_valid_region_edit(&edit));

        // Valid: has only "files_to_remove"
        let edit = RegionEdit {
            files_to_add: vec![],
            files_to_remove: vec![FileMeta::default()],
            timestamp_ms: None,
            compaction_time_window: None,
            flushed_entry_id: None,
            flushed_sequence: None,
            committed_sequence: None,
            ..Default::default()
        };
        assert!(is_valid_region_edit(&edit));

        // Valid: both "files_to_add" and "files_to_remove" are not empty
        let edit = RegionEdit {
            files_to_add: vec![FileMeta::default().into()],
            files_to_remove: vec![FileMeta::default()],
            timestamp_ms: None,
            compaction_time_window: None,
            flushed_entry_id: None,
            flushed_sequence: None,
            committed_sequence: None,
            ..Default::default()
        };
        assert!(is_valid_region_edit(&edit));

        // Invalid: other fields are not all "None"s
        let edit = RegionEdit {
            files_to_add: vec![FileMeta::default().into()],
            files_to_remove: vec![],
            timestamp_ms: None,
            compaction_time_window: Some(Duration::from_secs(1)),
            flushed_entry_id: None,
            flushed_sequence: None,
            committed_sequence: None,
            ..Default::default()
        };
        assert!(!is_valid_region_edit(&edit));
        let edit = RegionEdit {
            files_to_add: vec![FileMeta::default().into()],
            files_to_remove: vec![],
            timestamp_ms: None,
            compaction_time_window: None,
            flushed_entry_id: Some(1),
            flushed_sequence: None,
            committed_sequence: None,
            ..Default::default()
        };
        assert!(!is_valid_region_edit(&edit));
        let edit = RegionEdit {
            files_to_add: vec![FileMeta::default().into()],
            files_to_remove: vec![],
            timestamp_ms: None,
            compaction_time_window: None,
            flushed_entry_id: None,
            flushed_sequence: Some(1),
            committed_sequence: None,
            ..Default::default()
        };
        assert!(!is_valid_region_edit(&edit));
        let edit = RegionEdit {
            files_to_add: vec![FileMeta::default().into()],
            files_to_remove: vec![],
            timestamp_ms: None,
            compaction_time_window: None,
            flushed_entry_id: None,
            flushed_sequence: None,
            committed_sequence: None,
            wal_recovery: WalRecoveryEdit {
                pending_tails: Some(vec![]),
                handoff_floor: None,
            },
            ..Default::default()
        };
        assert!(!is_valid_region_edit(&edit));
    }
}
