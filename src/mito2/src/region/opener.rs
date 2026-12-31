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

//! Region opener.

use std::any::TypeId;
use std::collections::HashMap;
use std::sync::atomic::{AtomicI64, AtomicU64};
use std::sync::{Arc, LazyLock};
use std::time::Instant;

use api::helper::{ColumnDataTypeWrapper, pb_value_to_value_ref};
use api::v1::value::ValueData;
use api::v1::{Rows, WalEntry};
use arrow_schema::extension::ExtensionType;
use common_telemetry::{debug, error, info, warn};
use common_wal::options::WalOptions;
use datatypes::extension::json::{Json2ExtensionType, JsonMetadata};
use futures::StreamExt;
use futures::future::BoxFuture;
use log_store::kafka::log_store::KafkaLogStore;
use log_store::noop::log_store::NoopLogStore;
use log_store::raft_engine::log_store::RaftEngineLogStore;
use mito_codec::key_values::decoded_columns;
use object_store::ObjectStore;
use object_store::manager::ObjectStoreManagerRef;
use object_store::util::{is_object_storage, normalize_dir};
use parquet::file::metadata::PageIndexPolicy;
use snafu::{IntoError, OptionExt, ResultExt, ensure};
use store_api::codec::{PrimaryKeyEncoding, infer_primary_key_encoding_from_hint};
use store_api::logstore::LogStore;
use store_api::logstore::provider::Provider;
use store_api::metadata::{
    ColumnMetadata, RegionMetadata, RegionMetadataBuilder, RegionMetadataRef,
};
use store_api::region_engine::RegionRole;
use store_api::region_request::{PathType, RegionRequirements};
use store_api::storage::{ColumnId, RegionId, SequenceNumber};
use tokio::sync::Semaphore;

use crate::access_layer::AccessLayer;
use crate::cache::file_cache::{FileCache, FileType, IndexKey};
use crate::cache::{CacheManagerRef, SstMetaPreparation, prepare_sst_meta};
use crate::config::MitoConfig;
use crate::engine::region_hook::RegionHookRef;
use crate::error;
use crate::error::{
    ApplyWalEntrySnafu, ConvertColumnDataTypeSnafu, DataTypeMismatchSnafu, EmptyRegionDirSnafu,
    InvalidMetadataSnafu, InvalidRegionOptionsSnafu, ObjectStoreNotFoundSnafu,
    RegionCorruptedSnafu, Result, StaleLogEntrySnafu,
};
use crate::lease::NodeLease;
use crate::manifest::action::RegionManifest;
use crate::manifest::manager::{RegionManifestManager, RegionManifestOptions};
use crate::memtable::bulk::part::BulkPart;
use crate::memtable::time_partition::TimePartitions;
use crate::memtable::{MemtableBuilderProvider, ensure_json2_uses_flat_format};
use crate::metrics::{
    CACHE_FILL_DOWNLOADED_FILES, CACHE_FILL_PENDING_FILES, WAL_REPLAY_SKIPPED_ROWS_TOTAL,
};
use crate::region::options::RegionOptions;
use crate::region::version::{Version, VersionBuilder, VersionControl, VersionControlRef};
use crate::region::{
    LeaderState, ManifestStats, MitoRegion, MitoRegionRef, RegionContext, RegionState, RegionStats,
    StorageStatsSnapshot,
};
use crate::region_write_ctx::{RegionWriteCtx, WriteSource};
use crate::request::{OptionOutputTx, check_sparse_key_column, check_sparse_rows};
use crate::schedule::scheduler::SchedulerRef;
use crate::sst::FormatType;
use crate::sst::file::{FileFormat, FileHandle};
use crate::sst::file_purger::create_file_purger;
use crate::sst::file_ref::FileReferenceManagerRef;
use crate::sst::index::IndexBuildType;
use crate::sst::index::handler::PlanContext;
use crate::sst::index::intermediate::IntermediateManager;
use crate::sst::index::puffin_manager::PuffinManagerFactory;
use crate::sst::index::registry::IndexRegistryRef;
use crate::sst::location::{self, region_dir_from_table_dir};
use crate::sst::parquet::metadata::{MetadataLoader, extract_primary_key_range};
use crate::sst::parquet::reader::MetadataCacheMetrics;
use crate::sst::version::SstStatistics;
use crate::time_provider::TimeProviderRef;
use crate::wal::entry_reader::WalEntryReader;
use crate::wal::{EntryId, Wal, WalRelease};

const PARQUET_META_PRELOAD_CONCURRENCY: usize = 8;

static PARQUET_META_PRELOAD_SEMAPHORE: LazyLock<Semaphore> =
    LazyLock::new(|| Semaphore::new(PARQUET_META_PRELOAD_CONCURRENCY));

fn initial_pruned_entry_id(wal_options: &WalOptions) -> EntryId {
    match wal_options {
        WalOptions::Kafka(options) => options.initial_pruned_entry_id.unwrap_or(0),
        WalOptions::RaftEngine | WalOptions::Noop | WalOptions::ObjectStore(_) => 0,
    }
}

fn maybe_upgrade_json2_layout(metadata: RegionMetadataRef) -> Result<RegionMetadataRef> {
    let mut upgrades = Vec::new();
    for (index, column) in metadata.column_metadatas.iter().enumerate() {
        if !column.column_schema.data_type.is_json2() {
            continue;
        }
        let Some(extension) = column
            .column_schema
            .extension_type::<Json2ExtensionType>()
            .context(DataTypeMismatchSnafu)?
        else {
            continue;
        };
        if extension.metadata().is_version_2() {
            continue;
        }
        upgrades.push((index, extension.metadata().json_settings().clone()));
    }

    if upgrades.is_empty() {
        return Ok(metadata);
    }

    let mut upgraded = metadata.as_ref().clone();
    for (index, settings) in upgrades {
        let extension = Json2ExtensionType::new(Arc::new(JsonMetadata::new(settings)));
        upgraded.column_metadatas[index]
            .column_schema
            .with_extension_type(&extension);
    }

    let builder = RegionMetadataBuilder::from_existing(upgraded);
    Ok(Arc::new(builder.build().context(InvalidMetadataSnafu)?))
}

/// A fetcher to retrieve partition expr for a region.
///
/// Compatibility: older regions didn't persist `partition_expr` in engine metadata,
/// while newer ones do. On open, we backfill it via this fetcher and persist it
/// to the manifest so future opens don't need refetching.
#[async_trait::async_trait]
pub trait PartitionExprFetcher {
    async fn fetch_expr(&self, region_id: RegionId) -> Option<String>;
}

pub type PartitionExprFetcherRef = Arc<dyn PartitionExprFetcher + Send + Sync>;

/// Builder to create a new [MitoRegion] or open an existing one.
pub(crate) struct RegionOpener {
    index_registry: Option<IndexRegistryRef>,
    region_id: RegionId,
    metadata_builder: Option<RegionMetadataBuilder>,
    memtable_builder_provider: MemtableBuilderProvider,
    object_store_manager: ObjectStoreManagerRef,
    table_dir: String,
    path_type: PathType,
    purge_scheduler: SchedulerRef,
    options: Option<RegionOptions>,
    cache_manager: Option<CacheManagerRef>,
    skip_wal_replay: bool,
    defer_cache_preload: bool,
    node_lease: Arc<NodeLease>,
    puffin_manager_factory: PuffinManagerFactory,
    intermediate_manager: IntermediateManager,
    time_provider: TimeProviderRef,
    stats: ManifestStats,
    wal_entry_reader: Option<Box<dyn WalEntryReader>>,
    replay_checkpoint: Option<u64>,
    file_ref_manager: FileReferenceManagerRef,
    partition_expr_fetcher: PartitionExprFetcherRef,
    hook: Option<RegionHookRef>,
}

impl RegionOpener {
    /// Returns a new opener.
    // TODO(LFC): Reduce the number of arguments.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        region_id: RegionId,
        table_dir: &str,
        path_type: PathType,
        node_lease: Arc<NodeLease>,
        memtable_builder_provider: MemtableBuilderProvider,
        object_store_manager: ObjectStoreManagerRef,
        purge_scheduler: SchedulerRef,
        puffin_manager_factory: PuffinManagerFactory,
        intermediate_manager: IntermediateManager,
        time_provider: TimeProviderRef,
        file_ref_manager: FileReferenceManagerRef,
        partition_expr_fetcher: PartitionExprFetcherRef,
    ) -> RegionOpener {
        RegionOpener {
            index_registry: None,
            region_id,
            metadata_builder: None,
            memtable_builder_provider,
            object_store_manager,
            table_dir: normalize_dir(table_dir),
            path_type,
            purge_scheduler,
            options: None,
            cache_manager: None,
            skip_wal_replay: false,
            defer_cache_preload: false,
            node_lease,
            puffin_manager_factory,
            intermediate_manager,
            time_provider,
            stats: ManifestStats::with_region_metrics(region_id),
            wal_entry_reader: None,
            replay_checkpoint: None,
            file_ref_manager,
            partition_expr_fetcher,
            hook: None,
        }
    }

    /// Sets the registry used to validate new-region index options.
    pub(crate) fn with_index_registry(mut self, registry: IndexRegistryRef) -> Self {
        self.index_registry = Some(registry);
        self
    }

    /// Sets the region hook for observing manifest mutations.
    pub(crate) fn hook(mut self, hook: Option<RegionHookRef>) -> Self {
        self.hook = hook;
        self
    }

    /// Sets metadata builder of the region to create.
    pub(crate) fn metadata_builder(mut self, builder: RegionMetadataBuilder) -> Self {
        self.metadata_builder = Some(builder);
        self
    }

    /// Computes the region directory from table_dir and region_id.
    fn region_dir(&self) -> String {
        region_dir_from_table_dir(&self.table_dir, self.region_id, self.path_type)
    }

    /// Builds the region metadata.
    ///
    /// # Panics
    /// - Panics if `options` is not set.
    /// - Panics if `metadata_builder` is not set.
    fn build_metadata(&mut self) -> Result<RegionMetadata> {
        let options = self.options.as_ref().unwrap();
        let mut metadata_builder = self.metadata_builder.take().unwrap();
        metadata_builder.primary_key_encoding(options.primary_key_encoding());
        metadata_builder.build().context(InvalidMetadataSnafu)
    }

    /// Parses and sets options for the region.
    pub(crate) fn parse_options(self, options: HashMap<String, String>) -> Result<Self> {
        let region_id = self.region_id;
        let options = self
            .memtable_builder_provider
            .parse_options(region_id, &options)?;
        self.options(options)
    }

    /// Sets the replay checkpoint for the region.
    pub(crate) fn replay_checkpoint(mut self, replay_checkpoint: Option<u64>) -> Self {
        self.replay_checkpoint = replay_checkpoint;
        self
    }

    /// If a [WalEntryReader] is set, the [RegionOpener] will use [WalEntryReader] instead of
    /// constructing a new one from scratch.
    pub(crate) fn wal_entry_reader(
        mut self,
        wal_entry_reader: Option<Box<dyn WalEntryReader>>,
    ) -> Self {
        self.wal_entry_reader = wal_entry_reader;
        self
    }

    /// Sets options for the region.
    pub(crate) fn options(mut self, options: RegionOptions) -> Result<Self> {
        options.validate()?;
        self.options = Some(options);
        Ok(self)
    }

    /// Ensures the current region request satisfies its requirements.
    pub(crate) fn ensure_region_requirements(
        &self,
        requirements: RegionRequirements,
    ) -> Result<()> {
        if !requirements.object_storage {
            return Ok(());
        }

        let options = self.options.as_ref().context(InvalidRegionOptionsSnafu {
            reason: "missing region options before requirement check".to_string(),
        })?;
        let object_store = get_object_store(&options.storage, &self.object_store_manager)?;

        ensure!(
            supports_open_region_object_storage_requirement(&object_store),
            error::RegionRequirementSnafu {
                region_id: self.region_id,
                requirement: "object storage",
                reason: "region data must be accessible from another datanode",
            }
        );

        Ok(())
    }

    /// Sets the cache manager for the region.
    pub(crate) fn cache(mut self, cache_manager: Option<CacheManagerRef>) -> Self {
        self.cache_manager = cache_manager;
        self
    }

    /// Sets the `skip_wal_replay`.
    pub(crate) fn skip_wal_replay(mut self, skip: bool) -> Self {
        self.skip_wal_replay = skip;
        self
    }

    /// Sets whether an opened region leaves its cache preloads to the caller, which starts them
    /// with [maybe_preload_caches] once it decides to keep the region.
    pub(crate) fn defer_cache_preload(mut self, defer: bool) -> Self {
        self.defer_cache_preload = defer;
        self
    }

    /// Writes region manifest and creates a new region if it does not exist.
    /// Opens the region if it already exists.
    ///
    /// # Panics
    /// - Panics if `metadata_builder` is not set.
    /// - Panics if `options` is not set.
    pub(crate) async fn create_or_open<S: LogStore>(
        mut self,
        config: &MitoConfig,
        wal: &Wal<S>,
    ) -> Result<MitoRegionRef> {
        let region_id = self.region_id;
        let region_dir = self.region_dir();
        let metadata = self.build_metadata()?;
        // Only an absent region may be created; an open error must not replace its manifest.
        match self.maybe_open(config, wal).await? {
            Some(region) => {
                let recovered = region.metadata();
                // Checks the schema of the region.
                let expect = &metadata;
                check_recovered_region(
                    &recovered,
                    expect.region_id,
                    &expect.column_metadatas,
                    &expect.primary_key,
                )?;
                // To keep consistency with Create behavior, set the opened Region to RegionRole::Leader.
                region.set_role(RegionRole::Leader);

                return Ok(region);
            }
            None => {
                debug!(
                    "No data under directory {}, region_id: {}",
                    region_dir, self.region_id
                );
            }
        }
        // Safety: must be set before calling this method.
        let mut options = self.options.take().unwrap();
        let object_store = get_object_store(&options.storage, &self.object_store_manager)?;
        let provider = self.provider(wal, &options.wal_options)?;
        let metadata = Arc::new(metadata);
        // Sets the sst_format based on options or flat_format flag
        let sst_format = if let Some(format) = options.sst_format {
            format
        } else if config.default_flat_format {
            options.sst_format = Some(FormatType::Flat);
            FormatType::Flat
        } else {
            // Default to PrimaryKeyParquet for newly created regions
            options.sst_format = Some(FormatType::PrimaryKey);
            FormatType::PrimaryKey
        };
        ensure_json2_uses_flat_format(&metadata, &options)?;
        options.validate_schema(&metadata)?;
        // Validate explicit new-region configuration before creating its manifest.
        // Opening an existing manifest above does not require its optional providers.
        if let Some(registry) = &self.index_registry {
            registry
                .validate(&PlanContext {
                    metadata: &metadata,
                    index_options: &options.index_options,
                    // Validate initial options without building indexes; extensions skip flush work.
                    build_type: IndexBuildType::Flush,
                    existing_indexes: &[],
                })
                .map_err(|err| {
                    InvalidRegionOptionsSnafu {
                        reason: err.to_string(),
                    }
                    .build()
                })?;
        }
        // The region's WAL history starts in this log store, so reopening
        // the region on it passes the history check without any entry. It is
        // recorded before the manifest exists: a log store that gave up its
        // history meanwhile fails the create before it leaves a manifest.
        wal.start_region_history(region_id, &provider)?;
        // Create a manifest manager for this region and writes regions to the manifest file.
        let mut region_manifest_options = RegionManifestOptions::new(
            config,
            &region_dir,
            &object_store,
            self.file_ref_manager.file_metadata_interner.clone(),
        )
        .with_conditional_publication(
            options.requires_conditional_manifest_publication(self.node_lease.is_enabled()),
        );
        // Set manifest cache if available
        region_manifest_options.manifest_cache = self
            .cache_manager
            .as_ref()
            .and_then(|cm| cm.write_cache())
            .and_then(|wc| wc.manifest_cache());
        // For remote WAL, we need to set flushed_entry_id to current topic's latest entry id.
        // Kafka WAL allocation also carries the topic's pruned entry id as a create-time hint.
        let flushed_entry_id = provider
            .initial_flushed_entry_id::<S>(wal.store())
            .max(initial_pruned_entry_id(&options.wal_options));
        let manifest_manager = RegionManifestManager::new(
            metadata.clone(),
            flushed_entry_id,
            region_manifest_options,
            sst_format,
            options.append_mode,
            &self.stats,
        )
        .await?;

        let memtable_builder = self.memtable_builder_provider.builder_for_options(&options);
        let part_duration = options.compaction.time_window();
        // Initial memtable id is 0.
        let mutable =
            TimePartitions::new(metadata.clone(), memtable_builder.clone(), 0, part_duration);

        debug!(
            "Create region {} with options: {:?}, default_flat_format: {}",
            region_id, options, config.default_flat_format
        );

        let version = VersionBuilder::new(metadata, mutable)
            .options(options)
            .flushed_entry_id(flushed_entry_id)
            .build();
        let version_control = Arc::new(VersionControl::new(version));
        let access_layer = Arc::new(AccessLayer::new(
            self.table_dir.clone(),
            self.path_type,
            object_store,
            self.puffin_manager_factory,
            self.intermediate_manager,
        ));
        let now = self.time_provider.current_time_millis();

        Ok(Arc::new(MitoRegion {
            region_id,
            compaction_state: Default::default(),
            version_control,
            access_layer: access_layer.clone(),
            // Region is writable after it is created.
            region_ctx: Arc::new(RegionContext::new(
                manifest_manager,
                RegionState::Leader(LeaderState::NORMAL),
                self.hook.clone(),
                self.node_lease.clone(),
            )),
            file_purger: create_file_purger(
                config.gc.enable,
                self.path_type,
                self.purge_scheduler,
                access_layer,
                self.cache_manager,
                self.file_ref_manager.clone(),
            ),
            provider,
            last_flush_millis: AtomicI64::new(now),
            last_schedule_compaction_millis: AtomicI64::new(now),
            time_provider: self.time_provider.clone(),
            topic_latest_entry_id: AtomicU64::new(flushed_entry_id),
            storage_stats: Default::default(),
            region_stats: RegionStats::new(),
            stats: self.stats,
        }))
    }

    /// Opens an existing region in read only mode.
    ///
    /// Returns error if the region doesn't exist.
    pub(crate) async fn open<S: LogStore>(
        mut self,
        config: &MitoConfig,
        wal: &Wal<S>,
    ) -> Result<MitoRegionRef> {
        let region_id = self.region_id;
        let region_dir = self.region_dir();
        let region = self
            .maybe_open(config, wal)
            .await?
            .with_context(|| EmptyRegionDirSnafu {
                region_id,
                region_dir: &region_dir,
            })?;

        ensure!(
            region.region_id == self.region_id,
            RegionCorruptedSnafu {
                region_id: self.region_id,
                reason: format!(
                    "recovered region has different region id {}",
                    region.region_id
                ),
            }
        );

        Ok(region)
    }

    fn provider<S: LogStore>(&self, wal: &Wal<S>, wal_options: &WalOptions) -> Result<Provider> {
        let provider = provider_from_wal_options::<S>(self.region_id, wal_options)?;
        wal.resolve_provider(self.region_id, provider)
    }

    /// Tries to open the region and returns `None` if the region directory is empty.
    /// A region it replays must find its WAL history in the log store, see
    /// [`check_wal_history`].
    async fn maybe_open<S: LogStore>(
        &mut self,
        config: &MitoConfig,
        wal: &Wal<S>,
    ) -> Result<Option<MitoRegionRef>> {
        let now = Instant::now();
        let mut region_options = self.options.as_ref().unwrap().clone();
        let object_storage = get_object_store(&region_options.storage, &self.object_store_manager)?;
        let mut region_manifest_options = RegionManifestOptions::new(
            config,
            &self.region_dir(),
            &object_storage,
            self.file_ref_manager.file_metadata_interner.clone(),
        )
        .with_conditional_publication(
            region_options.requires_conditional_manifest_publication(self.node_lease.is_enabled()),
        );
        // Set manifest cache if available
        region_manifest_options.manifest_cache = self
            .cache_manager
            .as_ref()
            .and_then(|cm| cm.write_cache())
            .and_then(|wc| wc.manifest_cache());
        let Some(manifest_manager) =
            RegionManifestManager::open(region_manifest_options, &self.stats).await?
        else {
            return Ok(None);
        };

        // Backfill `partition_expr` if missing. Use the backfilled metadata in-memory during this open.
        let manifest = manifest_manager.manifest();
        let metadata = if manifest.metadata.partition_expr.is_none()
            && let Some(expr_json) = self.partition_expr_fetcher.fetch_expr(self.region_id).await
        {
            let metadata = manifest.metadata.as_ref().clone();
            let mut builder = RegionMetadataBuilder::from_existing(metadata);
            builder.partition_expr_json(Some(expr_json));
            Arc::new(builder.build().context(InvalidMetadataSnafu)?)
        } else {
            manifest.metadata.clone()
        };
        let metadata = maybe_upgrade_json2_layout(metadata)?;
        // Updates the region options with the manifest.
        sanitize_region_options(&manifest, &mut region_options);
        ensure_json2_uses_flat_format(&metadata, &region_options)?;
        region_options.validate_schema(&metadata)?;

        let region_id = self.region_id;
        let provider = self.provider(wal, &region_options.wal_options)?;
        let wal_entry_reader = self
            .wal_entry_reader
            .take()
            .unwrap_or_else(|| wal.wal_entry_reader(&provider, region_id));
        let on_region_opened = wal.on_region_opened();
        let object_store = get_object_store(&region_options.storage, &self.object_store_manager)?;

        debug!(
            "Open region {} at {} with options: {:?}",
            region_id, self.table_dir, self.options
        );

        let access_layer = Arc::new(AccessLayer::new(
            self.table_dir.clone(),
            self.path_type,
            object_store,
            self.puffin_manager_factory.clone(),
            self.intermediate_manager.clone(),
        ));
        let file_purger = create_file_purger(
            config.gc.enable,
            self.path_type,
            self.purge_scheduler.clone(),
            access_layer.clone(),
            self.cache_manager.clone(),
            self.file_ref_manager.clone(),
        );
        // We should sanitize the region options before creating a new memtable.
        let memtable_builder = self
            .memtable_builder_provider
            .builder_for_options(&region_options);
        // Use compaction time window in the manifest if region doesn't provide
        // the time window option.
        let part_duration = region_options
            .compaction
            .time_window()
            .or(manifest.compaction_time_window);
        // Initial memtable id is 0.
        let mutable =
            TimePartitions::new(metadata.clone(), memtable_builder.clone(), 0, part_duration);

        // Updates region options by manifest before creating version.
        let mut sst_stats = SstStatistics::default();
        let version =
            version_builder_from_manifest_fields(&manifest, metadata, mutable, region_options)
                .add_series_indexes(
                    file_purger.clone(),
                    manifest
                        .series_indexes
                        .values()
                        .cloned()
                        .inspect(|meta| sst_stats.add_series_index(region_id, meta)),
                )
                .add_files(
                    file_purger.clone(),
                    manifest
                        .files
                        .values()
                        .cloned()
                        .inspect(|meta| sst_stats.add_file(region_id, meta)),
                )
                .build();
        let flushed_entry_id = version.flushed_entry_id;
        let version_control = Arc::new(VersionControl::new(version));

        let replay_from_entry_id = self
            .replay_checkpoint
            .unwrap_or_default()
            .max(flushed_entry_id);
        let topic_latest_entry_id = if !self.skip_wal_replay {
            check_wal_history(wal, &provider, &version_control.current().version).await?;
            let node_id = self.file_ref_manager.node_id();
            let replay_start = replay_from_entry_id.max(manifest.wal_replay_start(node_id));
            info!(
                "Start replaying memtable at replay_start: {} for region {}, replay_from_entry_id: {}, manifest version: {}, flushed entry id: {}, elapsed: {:?}",
                replay_start,
                region_id,
                replay_from_entry_id,
                manifest.manifest_version,
                flushed_entry_id,
                now.elapsed()
            );
            replay_memtable(
                &provider,
                wal_entry_reader,
                region_id,
                replay_start,
                WalRelease::keeping_tails(&manifest.pending_tails, node_id, replay_start),
                &version_control,
                WalReplayOptions::new(config),
                on_region_opened,
            )
            .await?;
            // For remote WAL, we need to set topic_latest_entry_id to current topic's latest entry id.
            // Only set after the WAL replay is completed.

            if provider.is_remote_wal() && version_control.current().version.memtables.is_empty() {
                wal.store()
                    .latest_entry_id(&provider)
                    .unwrap_or(replay_from_entry_id)
            } else if provider.is_remote_wal() {
                replay_from_entry_id
            } else {
                0
            }
        } else {
            info!(
                "Skip the WAL replay for region: {}, manifest version: {}, flushed_entry_id: {}, elapsed: {:?}",
                region_id,
                manifest.manifest_version,
                flushed_entry_id,
                now.elapsed()
            );

            if provider.is_remote_wal() {
                replay_from_entry_id
            } else {
                0
            }
        };

        if let Some(committed_in_manifest) = manifest.committed_sequence {
            let committed_after_replay = version_control.committed_sequence();
            if committed_in_manifest > committed_after_replay {
                info!(
                    "Overriding committed sequence, region: {}, flushed_sequence: {}, committed_sequence: {} -> {}",
                    self.region_id,
                    version_control.current().version.flushed_sequence,
                    version_control.committed_sequence(),
                    committed_in_manifest
                );
                version_control.set_committed_sequence(committed_in_manifest);
            }
        }

        let now = self.time_provider.current_time_millis();

        let region = MitoRegion {
            region_id: self.region_id,
            compaction_state: Default::default(),
            version_control: version_control.clone(),
            access_layer: access_layer.clone(),
            // Region is always opened in read only mode.
            region_ctx: Arc::new(RegionContext::new(
                manifest_manager,
                RegionState::Follower,
                self.hook.clone(),
                self.node_lease.clone(),
            )),
            file_purger,
            provider: provider.clone(),
            last_flush_millis: AtomicI64::new(now),
            last_schedule_compaction_millis: AtomicI64::new(now),
            time_provider: self.time_provider.clone(),
            topic_latest_entry_id: AtomicU64::new(topic_latest_entry_id),
            storage_stats: StorageStatsSnapshot::new(&version_control.current().version, sst_stats)
                .into(),
            region_stats: RegionStats::new(),
            stats: self.stats.clone(),
        };

        let region = Arc::new(region);

        if !self.defer_cache_preload {
            maybe_preload_caches(&region, config, &self.cache_manager);
        }

        Ok(Some(region))
    }
}

pub(crate) fn provider_from_wal_options<S: LogStore>(
    region_id: RegionId,
    wal_options: &WalOptions,
) -> Result<Provider> {
    match wal_options {
        WalOptions::RaftEngine => {
            ensure!(
                TypeId::of::<RaftEngineLogStore>() == TypeId::of::<S>()
                    || TypeId::of::<NoopLogStore>() == TypeId::of::<S>(),
                error::IncompatibleWalProviderChangeSnafu {
                    global: store_provider_name::<S>(),
                    region: "`raft_engine`",
                }
            );
            Ok(Provider::raft_engine_provider(region_id.as_u64()))
        }
        WalOptions::Kafka(options) => {
            ensure!(
                TypeId::of::<KafkaLogStore>() == TypeId::of::<S>()
                    || TypeId::of::<NoopLogStore>() == TypeId::of::<S>(),
                error::IncompatibleWalProviderChangeSnafu {
                    global: store_provider_name::<S>(),
                    region: "`kafka`",
                }
            );
            Ok(Provider::kafka_provider(options.topic.clone()))
        }
        WalOptions::ObjectStore(options) => {
            ensure!(
                TypeId::of::<RaftEngineLogStore>() != TypeId::of::<S>()
                    && TypeId::of::<KafkaLogStore>() != TypeId::of::<S>(),
                error::IncompatibleWalProviderChangeSnafu {
                    global: store_provider_name::<S>(),
                    region: "`object_store`",
                }
            );
            Ok(Provider::object_store_provider(
                region_id,
                options.prefix.clone(),
            ))
        }
        WalOptions::Noop => Ok(Provider::noop_provider()),
    }
}

/// Names the WAL provider of a node that refused a region because of its log
/// store `S`. No region is refused because of [`NoopLogStore`].
fn store_provider_name<S: LogStore>() -> &'static str {
    let store = TypeId::of::<S>();
    if store == TypeId::of::<RaftEngineLogStore>() {
        "`raft_engine`"
    } else if store == TypeId::of::<KafkaLogStore>() {
        "`kafka`"
    } else {
        "`object_store`"
    }
}

#[cfg(not(feature = "test-shared-fs-region-migration"))]
fn supports_open_region_object_storage_requirement(object_store: &ObjectStore) -> bool {
    is_object_storage(object_store)
}

#[cfg(feature = "test-shared-fs-region-migration")]
fn supports_open_region_object_storage_requirement(object_store: &ObjectStore) -> bool {
    // Integration tests can configure multiple datanodes to share the same
    // temporary home dir. That makes file storage accessible to all test
    // datanodes, but production file storage still does not satisfy this
    // requirement.
    is_object_storage(object_store)
        || object_store.info().scheme() == object_store::services::FS_SCHEME
}

/// Restores the version fields other than files and series indexes.
pub(crate) fn version_builder_from_manifest_fields(
    manifest: &RegionManifest,
    metadata: RegionMetadataRef,
    mutable: TimePartitions,
    region_options: RegionOptions,
) -> VersionBuilder {
    VersionBuilder::new(metadata, mutable)
        .flushed_entry_id(manifest.flushed_entry_id)
        .flushed_sequence(manifest.flushed_sequence)
        .truncated_entry_id(manifest.truncated_entry_id)
        .compaction_time_window(manifest.compaction_time_window)
        .options(region_options)
        .pending_tails(manifest.pending_tails.clone())
}

/// Updates region options by persistent options.
pub(crate) fn sanitize_region_options(manifest: &RegionManifest, options: &mut RegionOptions) {
    if let Some(encoding) = options.primary_key_encoding
        && encoding != manifest.metadata.primary_key_encoding
    {
        common_telemetry::warn!(
            "Overriding primary key encoding from {:?} to {:?} for region {}",
            encoding,
            manifest.metadata.primary_key_encoding,
            manifest.metadata.region_id,
        );
    }
    // The manifest owns the physical encoding for authoritative regions.
    if manifest.sst_format == FormatType::Narthex || options.sst_format == Some(FormatType::Narthex)
    {
        options.sst_format = Some(manifest.sst_format);
    }
    options.primary_key_encoding = Some(manifest.metadata.primary_key_encoding);
    if manifest.metadata.primary_key_encoding == PrimaryKeyEncoding::Sparse
        && options.sst_format.unwrap_or(manifest.sst_format) != FormatType::Narthex
    {
        options.sst_format = Some(FormatType::Flat);
    }
    // Caller options take precedence over the manifest, except JSON2 always requires flat output.
    let format = options.sst_format.unwrap_or(manifest.sst_format);
    // Older versions allowed JSON2 with primary-key output; recover without rewriting its history.
    if format != FormatType::Flat
        && manifest
            .metadata
            .column_metadatas
            .iter()
            .any(|column| column.column_schema.data_type.is_json2())
    {
        warn!(
            "Overriding SST format from {:?} to flat for existing JSON2 region {}",
            format, manifest.metadata.region_id,
        );
        options.sst_format = Some(FormatType::Flat);
    } else {
        if format != manifest.sst_format {
            warn!(
                "Overriding SST format from {:?} (manifest) to {:?} (options) for region {}",
                manifest.sst_format, format, manifest.metadata.region_id,
            );
        }
        options.sst_format = Some(format);
    }
    if let Some(manifest_append_mode) = manifest.append_mode
        && options.append_mode != manifest_append_mode
    {
        common_telemetry::warn!(
            "Overriding append_mode from {} to {} for region {}",
            options.append_mode,
            manifest_append_mode,
            manifest.metadata.region_id,
        );
        options.append_mode = manifest_append_mode;
    }
    if options.append_mode && options.merge_mode.take().is_some() {
        common_telemetry::warn!(
            "Ignoring merge_mode because append_mode is enabled for region {}",
            manifest.metadata.region_id,
        );
    }
}

/// Sanitizes open request options before parsing.
pub(crate) fn sanitize_open_request_options(options: &mut HashMap<String, String>) {
    let append_mode_enabled = options
        .get("append_mode")
        .is_some_and(|v| matches!(v.trim().to_ascii_lowercase().as_str(), "true" | "1"));

    if append_mode_enabled && options.remove("merge_mode").is_some() {
        common_telemetry::warn!(
            "Ignoring merge_mode in open request options because append_mode is enabled"
        );
    }
}

/// Returns an object store corresponding to `name`. If `name` is `None`, this method returns the default object store.
pub fn get_object_store(
    name: &Option<String>,
    object_store_manager: &ObjectStoreManagerRef,
) -> Result<object_store::ObjectStore> {
    if let Some(name) = name {
        Ok(object_store_manager
            .find(name)
            .with_context(|| ObjectStoreNotFoundSnafu {
                object_store: name.clone(),
            })?
            .clone())
    } else {
        Ok(object_store_manager.default_object_store().clone())
    }
}

/// Checks whether the recovered region has the same schema as region to create.
pub(crate) fn check_recovered_region(
    recovered: &RegionMetadata,
    region_id: RegionId,
    column_metadatas: &[ColumnMetadata],
    primary_key: &[ColumnId],
) -> Result<()> {
    if recovered.region_id != region_id {
        error!(
            "Recovered region {}, expect region {}",
            recovered.region_id, region_id
        );
        return RegionCorruptedSnafu {
            region_id,
            reason: format!(
                "recovered metadata has different region id {}",
                recovered.region_id
            ),
        }
        .fail();
    }
    if recovered.column_metadatas != column_metadatas {
        error!(
            "Unexpected schema in recovered region {}, recovered: {:?}, expect: {:?}",
            recovered.region_id, recovered.column_metadatas, column_metadatas
        );

        return RegionCorruptedSnafu {
            region_id,
            reason: "recovered metadata has different schema",
        }
        .fail();
    }
    if recovered.primary_key != primary_key {
        error!(
            "Unexpected primary key in recovered region {}, recovered: {:?}, expect: {:?}",
            recovered.region_id, recovered.primary_key, primary_key
        );

        return RegionCorruptedSnafu {
            region_id,
            reason: "recovered metadata has different primary key",
        }
        .fail();
    }

    Ok(())
}

/// Checks that the log store holds the WAL history of a region that writes
/// to the WAL through the largest replay watermark `version` persisted,
/// before the region is replayed. A region that skips the WAL keeps no
/// history there.
pub(crate) async fn check_wal_history<S: LogStore>(
    wal: &Wal<S>,
    provider: &Provider,
    version: &Version,
) -> Result<()> {
    if version.options.skip_wal {
        return Ok(());
    }
    let watermark = version
        .flushed_entry_id
        .max(version.truncated_entry_id.unwrap_or_default());
    wal.check_region_history(version.metadata.region_id, provider, watermark)
        .await
}

/// Options of WAL replay.
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct WalReplayOptions {
    /// Whether to allow stale entries read during replay.
    pub(crate) allow_stale_entries: bool,
    /// Whether to skip mutations that can't be applied instead of failing the replay.
    pub(crate) skip_unapplicable_entries: bool,
}

impl WalReplayOptions {
    pub(crate) fn new(config: &MitoConfig) -> Self {
        Self {
            allow_stale_entries: config.allow_stale_entries,
            skip_unapplicable_entries: config.skip_unapplicable_wal_entries,
        }
    }
}

/// Replays the mutations from WAL and inserts mutations to memtable of given region,
/// then releases the WAL as `release` says.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn replay_memtable<F>(
    provider: &Provider,
    mut wal_entry_reader: Box<dyn WalEntryReader>,
    region_id: RegionId,
    flushed_entry_id: EntryId,
    release: WalRelease,
    version_control: &VersionControlRef,
    options: WalReplayOptions,
    on_region_opened: F,
) -> Result<EntryId>
where
    F: FnOnce(RegionId, WalRelease, &Provider) -> BoxFuture<Result<()>> + Send,
{
    let now = Instant::now();
    let mut rows_replayed = 0;
    // Last entry id should start from flushed entry id since there might be no
    // data in the WAL.
    let mut last_entry_id = flushed_entry_id;
    let replay_from_entry_id = flushed_entry_id + 1;

    let mut wal_stream = wal_entry_reader.read(provider, replay_from_entry_id)?;
    while let Some(res) = wal_stream.next().await {
        let (entry_id, entry) = res?;
        if entry_id <= flushed_entry_id {
            warn!(
                "Stale WAL entries read during replay, region id: {}, flushed entry id: {}, entry id read: {}",
                region_id, flushed_entry_id, entry_id
            );
            ensure!(
                options.allow_stale_entries,
                StaleLogEntrySnafu {
                    region_id,
                    flushed_entry_id,
                    unexpected_entry_id: entry_id,
                }
            );
        }
        last_entry_id = last_entry_id.max(entry_id);
        rows_replayed += replay_entry(
            provider,
            region_id,
            version_control,
            entry_id,
            entry,
            last_entry_id,
            options.skip_unapplicable_entries,
        )
        .await?;
    }

    // TODO(weny): We need to update `flushed_entry_id` in the region manifest
    // to avoid reading potentially incomplete entries in the future.
    (on_region_opened)(region_id, release, provider).await?;

    let series_count = version_control.current().series_count();
    info!(
        "Replay WAL for region: {}, provider: {:?}, rows recovered: {}, replay from entry id: {}, last entry id: {}, total timeseries replayed: {}, elapsed: {:?}",
        region_id,
        provider,
        rows_replayed,
        replay_from_entry_id,
        last_entry_id,
        series_count,
        now.elapsed()
    );
    Ok(last_entry_id)
}

/// Writes WAL entry `entry_id` into the mutable memtable of `version_control`, keeping the
/// sequences the WAL recorded, and returns the number of rows applied. `last_entry_id` is the
/// largest entry id replayed so far, this one included.
///
/// A mutation or bulk part that can't be applied fails the replay before the sequences and
/// entry id are published, unless `skip_unapplicable_entries` is set. Then it is logged,
/// counted as skipped and not as applied, and the replay goes on. Rows it applied before the
/// failure stay, as they did when it was written.
pub(crate) async fn replay_entry(
    provider: &Provider,
    region_id: RegionId,
    version_control: &VersionControlRef,
    entry_id: EntryId,
    entry: WalEntry,
    last_entry_id: EntryId,
    skip_unapplicable_entries: bool,
) -> Result<usize> {
    let mut rows_replayed = 0;
    // The sequence and number of rows of each write, in the order of `write_errors`.
    let mut writes = Vec::with_capacity(entry.mutations.len() + entry.bulk_entries.len());
    let mut region_write_ctx = RegionWriteCtx::new(
        region_id,
        version_control,
        provider.clone(),
        // For WAL replay, we don't need to track the write bytes rate.
        None,
        WriteSource::WalReplay,
    );
    let region_metadata = region_write_ctx.version().metadata.clone();
    // Writes check their sparse keys before the WAL append, so an entry written before that check
    // existed may hold a malformed key. Such a write can't be applied.
    for mut mutation in entry.mutations {
        let mut sparse_keys = Ok(());
        if let Some(rows) = &mut mutation.rows {
            let encoding = infer_primary_key_encoding_from_hint(mutation.write_hint.as_ref());
            normalize_replayed_rows(region_id, &region_metadata, rows, encoding)?;
            if encoding == PrimaryKeyEncoding::Sparse {
                sparse_keys = check_sparse_rows(rows);
            }
        }
        let num_rows = mutation
            .rows
            .as_ref()
            .map(|rows| rows.rows.len())
            .unwrap_or(0);
        rows_replayed += num_rows;
        if let Err(err) = sparse_keys {
            skip_unapplicable(
                region_id,
                entry_id,
                mutation.sequence,
                num_rows,
                Arc::new(err),
                skip_unapplicable_entries,
            )?;
            rows_replayed -= num_rows;
            region_write_ctx.skip_rejected(mutation.sequence, num_rows);
            continue;
        }
        writes.push((mutation.sequence, num_rows));
        region_write_ctx.push_mutation(
            mutation.op_type,
            mutation.rows,
            mutation.write_hint,
            OptionOutputTx::none(),
            // We should respect the sequence in WAL during replay.
            Some(mutation.sequence),
            false,
        );
    }

    for bulk_entry in entry.bulk_entries {
        let mut part = BulkPart::try_from(bulk_entry)?;
        // The entry may miss columns added by a concurrent alter if it was
        // written by a writer with a stale schema (older versions kept the
        // stale raw data when filling missing columns). Fills missing
        // columns like the write path, otherwise the memtable rejects the
        // batch. Skips sparse batches as they don't carry tag columns by
        // design.
        part.fill_missing_columns(&region_metadata)?;
        rows_replayed += part.num_rows();
        // During replay, we should adopt the sequence from WAL.
        let bulk_sequence_from_wal = part.sequence;
        match check_sparse_key_column(part.batch.clone()) {
            Ok(batch) => part.batch = batch,
            Err(err) => {
                skip_unapplicable(
                    region_id,
                    entry_id,
                    bulk_sequence_from_wal,
                    part.num_rows(),
                    Arc::new(err),
                    skip_unapplicable_entries,
                )?;
                rows_replayed -= part.num_rows();
                region_write_ctx.skip_rejected(bulk_sequence_from_wal, part.num_rows());
                continue;
            }
        }
        writes.push((bulk_sequence_from_wal, part.num_rows()));
        ensure!(
            region_write_ctx.push_bulk(
                OptionOutputTx::none(),
                part,
                Some(bulk_sequence_from_wal),
                false
            ),
            RegionCorruptedSnafu {
                region_id,
                reason: "unable to replay memtable with bulk entries",
            }
        );
    }

    // set next_entry_id and write to memtable.
    region_write_ctx.set_next_entry_id(last_entry_id + 1);
    region_write_ctx.install_writes().await;
    for (i, err) in region_write_ctx.write_errors() {
        let (sequence, num_rows) = writes[i];
        skip_unapplicable(
            region_id,
            entry_id,
            sequence,
            num_rows,
            err.clone(),
            skip_unapplicable_entries,
        )?;
        rows_replayed -= num_rows;
    }
    // Publish the replayed sequences only after all rows (including bulk
    // parts) are installed, matching the write path ordering.
    region_write_ctx.publish_sequence_and_entry_id();
    Ok(rows_replayed)
}

/// Fails the replay on a write of WAL entry `entry_id` that can't be applied, or, when
/// `skip_unapplicable_entries` is set, logs the write and counts its rows as skipped.
fn skip_unapplicable(
    region_id: RegionId,
    entry_id: EntryId,
    sequence: SequenceNumber,
    num_rows: usize,
    err: Arc<error::Error>,
    skip_unapplicable_entries: bool,
) -> Result<()> {
    if !skip_unapplicable_entries {
        return Err(ApplyWalEntrySnafu {
            region_id,
            entry_id,
            sequence,
        }
        .into_error(err));
    }
    error!(
        err; "Skipped a write of WAL entry {} of region {} that can't be applied, sequence: {}, rows: {}",
        entry_id, region_id, sequence, num_rows
    );
    WAL_REPLAY_SKIPPED_ROWS_TOTAL.inc_by(num_rows as u64);
    Ok(())
}

/// Gives each column of a replayed mutation that `KeyValues` decodes the protobuf type of the
/// region column it is read as; the WAL column type is never converted. Columns that `KeyValues`
/// doesn't decode are left as they are. A list or struct value that can't be decoded with the
/// region type fails the replay with an error.
fn normalize_replayed_rows(
    region_id: RegionId,
    metadata: &RegionMetadata,
    rows: &mut Rows,
    primary_key_encoding: PrimaryKeyEncoding,
) -> Result<()> {
    let region_columns: Vec<_> = decoded_columns(metadata, rows, primary_key_encoding)
        .into_iter()
        .filter_map(|(index, region_column)| Some((index, region_column?)))
        .collect();
    for &(index, region_column) in &region_columns {
        let region_type = &region_column.column_schema.data_type;
        let (datatype, datatype_extension) = ColumnDataTypeWrapper::try_from(region_type.clone())
            .with_context(|_| ConvertColumnDataTypeSnafu {
                reason: format!(
                    "no protobuf type for column {} ({region_type:?})",
                    region_column.column_schema.name
                ),
            })?
            .into_parts();
        let column = &mut rows.schema[index];
        column.datatype = datatype as i32;
        column.datatype_extension = datatype_extension;
    }

    for row in &rows.rows {
        for &(index, _) in &region_columns {
            let value = &row.values[index];
            if !matches!(
                value.value_data,
                Some(ValueData::ListValue(_) | ValueData::StructValue(_))
            ) {
                continue;
            }
            let column = &rows.schema[index];
            pb_value_to_value_ref(value, column.datatype_extension.as_ref()).map_err(|err| {
                RegionCorruptedSnafu {
                    region_id,
                    reason: format!("invalid value in WAL column {}: {err}", column.column_name),
                }
                .build()
            })?;
        }
    }
    Ok(())
}

/// A task to load and fill the region file cache.
pub(crate) enum RegionLoadCacheTask {
    Open(MitoRegionRef),
    /// A test-only barrier that completes after every earlier queued task ran.
    #[cfg(test)]
    Barrier(tokio::sync::oneshot::Sender<()>),
}

impl RegionLoadCacheTask {
    pub(crate) async fn fill_cache(self, file_cache: &FileCache) {
        match self {
            Self::Open(region) => Self::fill_region_indexes(&region, file_cache).await,
            #[cfg(test)]
            Self::Barrier(done) => {
                let _ = done.send(());
            }
        }
    }

    async fn fill_region_indexes(region: &MitoRegionRef, file_cache: &FileCache) {
        let region_id = region.region_id;
        let table_dir = region.access_layer.table_dir();
        let path_type = region.access_layer.path_type();
        let object_store = region.access_layer.object_store();
        let version_control = &region.version_control;

        // Collects IndexKeys, file sizes, and max timestamps for files that need to be downloaded
        let mut files_to_download = Vec::new();
        let mut files_already_cached = 0;

        {
            let version = version_control.current().version;
            for level in version.ssts.levels() {
                for file_handle in level.files.values() {
                    let file_meta = file_handle.meta_ref();
                    if file_meta.has_downloadable_index() {
                        let puffin_key = IndexKey::new(
                            file_meta.region_id,
                            file_meta.file_id,
                            FileType::Puffin(file_meta.index_version),
                        );

                        if !file_cache.contains_key(&puffin_key) {
                            files_to_download.push((
                                puffin_key,
                                file_meta.index_file_size,
                                file_meta.time_range.1,
                                location::index_file_path(
                                    table_dir,
                                    file_meta.index_id(),
                                    path_type,
                                ),
                                None,
                            ));
                        } else {
                            files_already_cached += 1;
                        }
                    }
                }
            }
            for handle in version.ssts.series_indexes().values() {
                let meta = handle.meta_ref();
                let dir = region.access_layer.build_region_dir(meta.region_id);
                for (key, path, size) in IndexKey::narthex_objects(meta, &dir) {
                    if file_cache.contains_key(&key) {
                        files_already_cached += 1;
                    } else {
                        files_to_download.push((
                            key,
                            size,
                            meta.time_range.1,
                            path,
                            Some(handle.clone()),
                        ));
                    }
                }
            }
            // Releases the Version after the scope to avoid holding the memtables and file handles
            // for a long time.
        }

        // Sorts files by max timestamp in descending order to loads latest files first
        files_to_download.sort_by_key(|b| std::cmp::Reverse(b.2));

        let total_files = files_to_download.len() as i64;

        info!(
            "Starting background index cache preload for region {}, total_files_to_download: {}, files_already_cached: {}",
            region_id, total_files, files_already_cached
        );

        CACHE_FILL_PENDING_FILES.add(total_files);

        let mut files_downloaded = 0;
        let mut files_skipped_for_capacity = 0;

        let mut remaining = files_to_download.into_iter();
        while let Some((index_key, file_size, _max_timestamp, path, _pin)) = remaining.next() {
            let region_state = region.state();
            if !can_load_cache(region_state) {
                info!(
                    "Stopping index cache preload by state: {:?}, region: {}",
                    region_state, region_id
                );
                CACHE_FILL_PENDING_FILES.sub((remaining.len() + 1) as i64);
                break;
            }

            // Checks if adding this file would exceed capacity
            if !file_cache.can_preload(index_key, file_size) {
                files_skipped_for_capacity += 1;
                CACHE_FILL_PENDING_FILES.dec();
                continue;
            }

            match file_cache
                .download_preload(index_key, &path, object_store, file_size, None)
                .await
            {
                Ok(true) => {
                    debug!(
                        "Downloaded index file to write cache, region: {}, file_id: {}",
                        region_id, index_key.file_id
                    );
                    files_downloaded += 1;
                    CACHE_FILL_DOWNLOADED_FILES.inc_by(1);
                }
                Ok(false) => {}
                Err(e) => {
                    warn!(
                        e; "Failed to download index file to write cache, region: {}, file_id: {}",
                        region_id, index_key.file_id
                    );
                }
            }
            CACHE_FILL_PENDING_FILES.dec();
        }

        info!(
            "Completed background cache fill task for region {}, total_files: {}, files_downloaded: {}, files_already_cached: {}, files_skipped_for_capacity: {}",
            region_id,
            total_files,
            files_downloaded,
            files_already_cached,
            files_skipped_for_capacity
        );
    }
}

/// Preloads the index and SST metadata caches of an opened region in the background, as
/// configured.
pub(crate) fn maybe_preload_caches(
    region: &MitoRegionRef,
    config: &MitoConfig,
    cache_manager: &Option<CacheManagerRef>,
) {
    maybe_load_cache(region, config, cache_manager);
    maybe_preload_sst_meta_cache(region, config, cache_manager);
}

/// Loads all index (Puffin) files from the version into the write cache.
fn maybe_load_cache(
    region: &MitoRegionRef,
    config: &MitoConfig,
    cache_manager: &Option<CacheManagerRef>,
) {
    let Some(cache_manager) = cache_manager else {
        return;
    };
    let Some(write_cache) = cache_manager.write_cache() else {
        return;
    };

    let preload_enabled = config.preload_index_cache;
    if !preload_enabled {
        return;
    }

    let task = RegionLoadCacheTask::Open(region.clone());
    write_cache.load_region_cache(task);
}

/// Loads descriptors from resident objects or a local region backend during startup.
async fn preload_narthex_descriptor(
    manager: &CacheManagerRef,
    file: FileHandle,
    region_dir: &str,
    local_store: Option<&object_store::ObjectStore>,
) -> Result<bool> {
    let Some(context) = crate::cache::columnar::NarthexCache::preload(manager) else {
        return Ok(false);
    };
    let series = matches!(&file.meta_ref().format, FileFormat::NarthexSeriesIndex(_));
    let source = if let Some(store) = local_store {
        store.clone()
    } else if let Some(write) = manager.write_cache() {
        let disk = write.file_cache();
        let id = file.file_id();
        let is_resident =
            |kind| disk.contains_key(&IndexKey::new(id.region_id(), id.file_id(), kind));
        let resident = match &file.meta_ref().format {
            FileFormat::NarthexSamples(meta) => {
                (0..meta.parts.len()).all(|part| is_resident(FileType::Samples(part as u32)))
            }
            FileFormat::NarthexSeriesIndex(meta) => meta
                .parts
                .len()
                .checked_sub(1)
                .is_some_and(|part| is_resident(FileType::Series(part as u32))),
            FileFormat::Parquet => false,
        };
        if !resident {
            return Ok(false);
        }
        disk.local_store()
    } else {
        return Ok(false);
    };
    if series {
        crate::series_index::columnar::reader::ColumnarReader::open_cached(
            source,
            file,
            region_dir,
            Some(context),
        )
        .await?;
    } else {
        crate::series_index::samples::reader::SamplesReader::open_cached(
            source,
            file,
            region_dir,
            Some(context),
        )
        .await?;
    }
    Ok(true)
}

/// Preloads SST metadata into the in-memory SST meta cache on region open.
///
/// This improves the latency of the first query after server start by avoiding large Parquet
/// metadata reads on demand.
///
/// The preload is best-effort:
/// - Always tries to warm from the local write cache (file cache) first.
/// - If the region storage backend is local filesystem (`Scheme::Fs`), it may also load metadata
///   directly from the local store.
/// - It will not fetch metadata from remote object stores (S3/GCS/OSS/...).
/// - Parquet metadata is loaded from the newest file on, until the next one does not fit.
#[allow(clippy::too_many_arguments)]
async fn preload_sst_meta_cache_for_files(
    region_id: RegionId,
    cache_manager: CacheManagerRef,
    sst_meta_cache_capacity: u64,
    table_dir: String,
    path_type: PathType,
    object_store: object_store::ObjectStore,
    region_metadata: RegionMetadataRef,
    mut files: Vec<FileHandle>,
) -> usize {
    if !cache_manager.sst_meta_cache_enabled() || sst_meta_cache_capacity == 0 {
        return 0;
    }

    let allow_direct_load = object_store.info().scheme() == object_store::services::FS_SCHEME;

    // Sort by time range so we can prefer preloading newer files first.
    files.sort_by_key(|b| std::cmp::Reverse(b.meta_ref().time_range.1));

    let mut loaded = 0usize;
    let mut parquet_cache_full = false;
    for file_handle in files {
        let file_id = file_handle.file_id();
        if !matches!(
            file_handle.meta_ref().format,
            crate::sst::file::FileFormat::Parquet
        ) {
            let dir = region_dir_from_table_dir(&table_dir, file_id.region_id(), path_type);
            if preload_narthex_descriptor(
                &cache_manager,
                file_handle,
                &dir,
                allow_direct_load.then_some(&object_store),
            )
            .await
            .unwrap_or(false)
            {
                loaded += 1;
            }
            continue;
        }
        // Older files must not evict the newer ones that are already loaded.
        if parquet_cache_full {
            continue;
        }
        let mut cache_metrics = MetadataCacheMetrics::default();
        if let Some(metadata) = cache_manager
            .get_compact_sst_meta_data(file_id, PageIndexPolicy::Optional)
            .await
        {
            if file_handle.raw_primary_key_range().is_none()
                && let Some(primary_key_range) = extract_primary_key_range(
                    metadata.parquet_metadata().as_ref(),
                    &region_metadata,
                )
            {
                file_handle.set_primary_key_range(primary_key_range);
            }
            continue;
        }

        if let Some(write_cache) = cache_manager.write_cache() {
            let key = IndexKey::new(file_id.region_id(), file_id.file_id(), FileType::Parquet);
            if let Some(metadata) = write_cache
                .file_cache()
                .get_sst_meta_data(
                    key,
                    &mut cache_metrics,
                    PageIndexPolicy::Optional,
                    &common_runtime::global_runtime(),
                )
                .await
            {
                let decoded = metadata.decoded();
                if file_handle.raw_primary_key_range().is_none()
                    && let Some(primary_key_range) = extract_primary_key_range(
                        decoded.parquet_metadata().as_ref(),
                        &region_metadata,
                    )
                {
                    file_handle.set_primary_key_range(primary_key_range);
                }
                match metadata {
                    SstMetaPreparation::Prepared(metadata) => {
                        if cache_manager.put_compact_sst_meta_if_fits(file_id, metadata.compact) {
                            loaded += 1;
                        } else {
                            parquet_cache_full = true;
                        }
                    }
                    SstMetaPreparation::DecodedOnly { encoding_error, .. } => warn!(
                        encoding_error;
                        "Failed to encode file-cached SST metadata during preload, region: {}, file: {}",
                        region_id,
                        file_id.file_id()
                    ),
                }
                continue;
            }
        }

        if !allow_direct_load {
            continue;
        }

        let file_size = file_handle.meta_ref().file_size;
        let file_path = file_handle.file_path(&table_dir, path_type);
        let mut loader = MetadataLoader::new(object_store.clone(), &file_path, file_size);
        loader.with_page_index_policy(PageIndexPolicy::Optional);
        match loader.load(&mut cache_metrics).await {
            Ok(metadata) => {
                if let Some(primary_key_range) =
                    extract_primary_key_range(&metadata, &region_metadata)
                {
                    file_handle.set_primary_key_range(primary_key_range);
                }
                match prepare_sst_meta(
                    &file_path,
                    metadata,
                    // The SST can predate schema changes, so decode its embedded region metadata
                    // instead of substituting the region's current schema.
                    None,
                    PageIndexPolicy::Optional,
                    &common_runtime::global_runtime(),
                )
                .await
                {
                    Ok(SstMetaPreparation::Prepared(metadata)) => {
                        // Preload the compact canonical entry only. Query traffic promotes decoded
                        // entries into the separate acceleration tier according to actual demand.
                        if cache_manager.put_compact_sst_meta_if_fits(file_id, metadata.compact) {
                            loaded += 1;
                        } else {
                            parquet_cache_full = true;
                        }
                    }
                    Ok(SstMetaPreparation::DecodedOnly { encoding_error, .. }) => warn!(
                        encoding_error;
                        "Failed to encode preloaded parquet metadata, region: {}, file: {}",
                        region_id,
                        file_path
                    ),
                    Err(err) => {
                        warn!(
                            err; "Failed to prepare preloaded parquet metadata, region: {}, file: {}",
                            region_id, file_path
                        );
                    }
                }
            }
            Err(err) => {
                // Preloading is best-effort. Failure shouldn't affect region open.
                warn!(
                    err; "Failed to preload parquet metadata from local store, region: {}, file: {}",
                    region_id, file_path
                );
            }
        }
    }

    loaded
}

fn maybe_preload_sst_meta_cache(
    region: &MitoRegionRef,
    config: &MitoConfig,
    cache_manager: &Option<CacheManagerRef>,
) {
    let Some(cache_manager) = cache_manager else {
        return;
    };
    if !cache_manager.sst_meta_cache_enabled() {
        return;
    }

    // Skip if SST meta cache is disabled.
    if config.sst_meta_cache_size.as_bytes() == 0 {
        return;
    }
    if !config.preload_index_cache {
        return;
    }

    let region = region.clone();
    let cache_manager = cache_manager.clone();
    let sst_meta_cache_capacity = config.sst_meta_cache_size.as_bytes();

    tokio::spawn(async move {
        // Safety: semaphore must exist.
        let _permit = PARQUET_META_PRELOAD_SEMAPHORE.acquire().await.unwrap();

        let region_id = region.region_id;
        let table_dir = region.access_layer.table_dir().to_string();
        let path_type = region.access_layer.path_type();
        let object_store = region.access_layer.object_store().clone();
        let region_metadata = region.version_control.current().version.metadata.clone();

        // Collect SST files. Do not hold the version longer than needed.
        let mut files = Vec::new();
        {
            let version = region.version_control.current().version;
            files.extend(version.ssts.series_indexes().values().cloned());
            for level in version.ssts.levels() {
                for file_handle in level.files.values() {
                    files.push(file_handle.clone());
                }
            }
        }
        let preloading_start = Instant::now();
        let loaded = preload_sst_meta_cache_for_files(
            region_id,
            cache_manager,
            sst_meta_cache_capacity,
            table_dir,
            path_type,
            object_store,
            region_metadata,
            files,
        )
        .await;
        let preloading_cost = preloading_start.elapsed();

        if loaded > 0 {
            info!(
                "Preloaded SST metadata for region {}, loaded_files: {}, elapsed_ms: {}",
                region_id,
                loaded,
                preloading_cost.as_millis()
            );
        }
    });
}

fn can_load_cache(state: RegionState) -> bool {
    // A follower may warm the cache while opening.
    state
        .into_leader_state()
        .is_none_or(LeaderState::can_preload)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use store_api::codec::PrimaryKeyEncoding;

    use api::v1::helper::{tag_column_schema, time_index_column_schema};
    use api::v1::value::ValueData;
    use api::v1::{ColumnDataType, Mutation, OpType, Row, Rows, WalEntry};
    use arrow_schema::extension::ExtensionType;
    use common_base::readable_size::ReadableSize;
    use common_error::ext::WhateverResult;
    use common_test_util::temp_dir::create_temp_dir;
    use common_time::Timestamp;
    use common_wal::options::{KafkaWalOptions, ObjectStoreWalOptions, WalOptions};
    use datatypes::arrow::array::{ArrayRef, BinaryArray, Int64Array};
    use datatypes::arrow::record_batch::RecordBatch;
    use datatypes::extension::json::{Json2ExtensionType, JsonMetadata};
    use datatypes::json::JsonSettings;
    use datatypes::prelude::ConcreteDataType;
    use datatypes::schema::ColumnSchema;
    use datatypes::types::json_type::{JsonNativeType, JsonObjectType};
    use futures::FutureExt;
    use log_store::ObjectStoreLogStore;
    use log_store::kafka::log_store::KafkaLogStore;
    use log_store::noop::log_store::NoopLogStore;
    use log_store::raft_engine::log_store::RaftEngineLogStore;
    use object_store::ObjectStore;
    use object_store::services::{Fs, Memory, S3};
    use parquet::arrow::ArrowWriter;
    use parquet::file::metadata::{KeyValue, PageIndexPolicy};
    use parquet::file::properties::WriterProperties;
    use prost::Message;
    use store_api::logstore::LogStore;
    use store_api::logstore::entry::{Entry, NaiveEntry};
    use store_api::logstore::provider::Provider;
    use store_api::metadata::RegionMetadataBuilder;
    use store_api::region_request::PathType;
    use store_api::storage::{FileId, RegionId};

    use super::{
        WalReplayOptions, initial_pruned_entry_id, maybe_upgrade_json2_layout,
        preload_sst_meta_cache_for_files, provider_from_wal_options, replay_memtable,
        sanitize_region_options, supports_open_region_object_storage_requirement,
    };
    use crate::cache::CacheManager;
    use crate::cache::file_cache::{FileType, IndexKey};
    use crate::error;
    use crate::manifest::action::{RegionManifest, RemovedFilesRecord};
    use crate::memtable::time_series::TimeSeriesMemtableBuilder;
    use crate::metrics::WAL_REPLAY_SKIPPED_ROWS_TOTAL;
    use crate::region::options::{MergeMode, RegionOptions};
    use crate::region::version::VersionControlRef;
    use crate::sst::FormatType;
    use crate::sst::file::{FileHandle, FileMeta};
    use crate::sst::file_purger::NoopFilePurger;
    use crate::sst::parquet::PARQUET_METADATA_KEY;
    use crate::test_util::sst_util::sst_region_metadata;
    use crate::test_util::version_util::VersionControlBuilder;
    use crate::test_util::wal_util::MockRawEntryStream;
    use crate::test_util::{TestEnv, ts_ms_value};
    use crate::wal::WalRelease;
    use crate::wal::entry_reader::LogStoreEntryReader;

    fn build_test_manifest(sst_format: FormatType) -> RegionManifest {
        RegionManifest {
            metadata: Arc::new(sst_region_metadata()),
            files: Default::default(),
            removed_files: RemovedFilesRecord::default(),
            flushed_entry_id: 0,
            flushed_sequence: 0,
            committed_sequence: None,
            manifest_version: 0,
            truncated_entry_id: None,
            compaction_time_window: None,
            sst_format,
            append_mode: None,
            pending_tails: Default::default(),
            series_indexes: Default::default(),
            handoff_floors: Default::default(),
            owner: None,
        }
    }

    fn build_fs_object_store() -> ObjectStore {
        ObjectStore::new(Fs::default().root("/tmp")).unwrap()
    }

    #[test]
    fn test_provider_from_object_store_wal_options() {
        let region_id = RegionId::new(1, 2);
        let wal_options = WalOptions::ObjectStore(ObjectStoreWalOptions::new("wal".to_string()));

        let provider = provider_from_wal_options::<NoopLogStore>(region_id, &wal_options).unwrap();
        assert_eq!(
            Provider::object_store_provider(region_id, "wal".to_string()),
            provider
        );
    }

    #[test]
    fn test_incompatible_wal_provider_names_both_providers() {
        fn assert_incompatible<S: LogStore>(options: &WalOptions, global: &str, region: &str) {
            let err = provider_from_wal_options::<S>(RegionId::new(1, 2), options).unwrap_err();
            assert!(matches!(
                err,
                error::Error::IncompatibleWalProviderChange { .. }
            ));
            assert!(
                err.to_string().ends_with(&format!(
                    "Global provider: `{global}`, region provider: `{region}`"
                )),
                "unexpected error: {err}"
            );
        }

        let raft_engine = WalOptions::RaftEngine;
        assert_incompatible::<KafkaLogStore>(&raft_engine, "kafka", "raft_engine");
        assert_incompatible::<ObjectStoreLogStore>(&raft_engine, "object_store", "raft_engine");
        let kafka = WalOptions::Kafka(KafkaWalOptions::new("test_topic".to_string()));
        assert_incompatible::<RaftEngineLogStore>(&kafka, "raft_engine", "kafka");
        assert_incompatible::<ObjectStoreLogStore>(&kafka, "object_store", "kafka");
        let object_store = WalOptions::ObjectStore(ObjectStoreWalOptions::new("wal".to_string()));
        assert_incompatible::<RaftEngineLogStore>(&object_store, "raft_engine", "object_store");
        assert_incompatible::<KafkaLogStore>(&object_store, "kafka", "object_store");
    }

    #[test]
    fn test_initial_pruned_entry_id() {
        assert_eq!(0, initial_pruned_entry_id(&WalOptions::RaftEngine));
        assert_eq!(0, initial_pruned_entry_id(&WalOptions::Noop));
        assert_eq!(
            0,
            initial_pruned_entry_id(&WalOptions::ObjectStore(ObjectStoreWalOptions::new(
                "wal".to_string()
            )))
        );
        assert_eq!(
            0,
            initial_pruned_entry_id(&WalOptions::Kafka(KafkaWalOptions::new(
                "test_topic".to_string()
            )))
        );
        assert_eq!(
            42,
            initial_pruned_entry_id(&WalOptions::Kafka(KafkaWalOptions {
                topic: "test_topic".to_string(),
                initial_pruned_entry_id: Some(42),
            }))
        );
    }

    #[test]
    fn test_upgrade_json2_layout() -> WhateverResult<()> {
        let settings = JsonSettings::try_new(vec![], Some(3))?;
        let extension = Json2ExtensionType::new(Arc::new(JsonMetadata::new_v1(settings.clone())));
        let mut column = ColumnSchema::new(
            "field_0",
            ConcreteDataType::json2(JsonNativeType::Object(JsonObjectType::new())),
            true,
        );
        column.with_extension_type(&extension);

        let mut metadata = sst_region_metadata();
        metadata.column_metadatas[2].column_schema = column;
        let builder = RegionMetadataBuilder::from_existing(metadata);
        let metadata = Arc::new(builder.build()?);

        let upgraded = maybe_upgrade_json2_layout(metadata)?;
        let column = &upgraded.column_metadatas[2].column_schema;
        let extension = column.extension_type::<Json2ExtensionType>()?.unwrap();
        assert!(extension.metadata().is_version_2());
        assert_eq!(&settings, extension.metadata().json_settings());

        let arrow_schema = upgraded.schema.arrow_schema();
        let field = arrow_schema.field_with_name("field_0").unwrap();
        let extension = field.try_extension_type::<Json2ExtensionType>().unwrap();
        assert!(extension.metadata().is_version_2());

        let unchanged = maybe_upgrade_json2_layout(upgraded.clone())?;
        assert!(Arc::ptr_eq(&upgraded, &unchanged));
        Ok(())
    }

    #[test]
    #[cfg(not(feature = "test-shared-fs-region-migration"))]
    fn test_open_requirement_rejects_fs_object_store() {
        let object_store = build_fs_object_store();

        assert!(!supports_open_region_object_storage_requirement(
            &object_store
        ));
    }

    #[test]
    #[cfg(feature = "test-shared-fs-region-migration")]
    fn test_open_requirement_accepts_shared_fs_object_store_for_tests() {
        let object_store = build_fs_object_store();

        assert!(supports_open_region_object_storage_requirement(
            &object_store
        ));
    }

    #[test]
    fn test_open_requirement_accepts_s3_object_store() {
        let object_store = ObjectStore::new(
            S3::default()
                .bucket("test-bucket")
                .region("us-east-1")
                .disable_ec2_metadata(),
        )
        .unwrap();

        assert!(supports_open_region_object_storage_requirement(
            &object_store
        ));
    }

    #[test]
    fn test_sparse_reopen_uses_persisted_encoding_and_flat_sst() {
        for supplied in [None, Some(PrimaryKeyEncoding::Dense)] {
            let mut manifest = build_test_manifest(FormatType::PrimaryKey);
            Arc::make_mut(&mut manifest.metadata).primary_key_encoding = PrimaryKeyEncoding::Sparse;
            let mut options = RegionOptions {
                primary_key_encoding: supplied,
                sst_format: Some(FormatType::PrimaryKey),
                ..Default::default()
            };
            sanitize_region_options(&manifest, &mut options);
            assert_eq!(options.primary_key_encoding(), PrimaryKeyEncoding::Sparse);
            assert_eq!(options.sst_format, Some(FormatType::Flat));
        }
    }

    #[test]
    fn test_sanitize_region_options_options_format_wins() {
        // Manifest persisted PrimaryKey, but the re-parsed options now request Flat
        // (e.g., bulk memtable). The options' value must win.
        let manifest = build_test_manifest(FormatType::PrimaryKey);
        let mut options = RegionOptions {
            sst_format: Some(FormatType::Flat),
            ..Default::default()
        };
        sanitize_region_options(&manifest, &mut options);
        assert_eq!(options.sst_format, Some(FormatType::Flat));
    }

    #[test]
    fn test_sanitize_region_options_fills_from_manifest_when_unset() {
        // When the caller didn't specify sst_format, fall back to the manifest value
        // so downstream code always sees a concrete format.
        let manifest = build_test_manifest(FormatType::Flat);
        let mut options = RegionOptions {
            sst_format: None,
            ..Default::default()
        };
        sanitize_region_options(&manifest, &mut options);
        assert_eq!(options.sst_format, Some(FormatType::Flat));
    }

    #[rstest::rstest]
    fn test_sanitize_region_options_recovers_json2(
        #[values(FormatType::PrimaryKey, FormatType::Flat)] persisted: FormatType,
        #[values(None, Some(FormatType::PrimaryKey), Some(FormatType::Flat))] requested: Option<
            FormatType,
        >,
    ) {
        let mut manifest = build_test_manifest(persisted);
        let mut metadata = manifest.metadata.as_ref().clone();
        metadata.column_metadatas[2].column_schema.data_type =
            ConcreteDataType::json2(JsonNativeType::Object(JsonObjectType::new()));
        manifest.metadata = Arc::new(
            RegionMetadataBuilder::from_existing(metadata)
                .build()
                .unwrap(),
        );
        let mut options = RegionOptions {
            sst_format: requested,
            ..Default::default()
        };
        sanitize_region_options(&manifest, &mut options);
        assert_eq!(Some(FormatType::Flat), options.sst_format);
        assert_eq!(persisted, manifest.sst_format);
    }

    fn sst_parquet_bytes(batch: &RecordBatch) -> Vec<u8> {
        let key_value_meta = KeyValue::new(
            PARQUET_METADATA_KEY.to_string(),
            sst_region_metadata().to_json().unwrap(),
        );
        let props = WriterProperties::builder()
            .set_key_value_metadata(Some(vec![key_value_meta]))
            .build();

        let mut parquet_bytes = Vec::new();
        let mut writer =
            ArrowWriter::try_new(&mut parquet_bytes, batch.schema(), Some(props)).unwrap();
        writer.write(batch).unwrap();
        writer.close().unwrap();

        parquet_bytes
    }

    #[rstest::rstest]
    #[case::known_size(7, true)]
    #[case::unknown_size(0, false)]
    #[case::exceeds_budget(1024 * 1024, false)]
    #[tokio::test]
    async fn test_preload_column_only_index(
        #[case] index_file_size: u64,
        #[case] expected_cached: bool,
    ) {
        use store_api::region_engine::RegionEngine;
        use store_api::region_request::RegionRequest;

        use crate::manifest::action::RegionEdit;
        use crate::sst::file::{ColumnIndexMetadata, IndexType};
        use crate::test_util::CreateRequestBuilder;

        let mut env = TestEnv::new().await;
        let engine = env.create_engine(Default::default()).await;
        let region_id = RegionId::new(1, 1);
        engine
            .handle_request(
                region_id,
                RegionRequest::Create(CreateRequestBuilder::new().build()),
            )
            .await
            .unwrap();
        let region = engine.get_region(region_id).unwrap();
        let write_cache = env
            .create_write_cache(
                ObjectStore::new(Memory::default()).unwrap(),
                ReadableSize::mb(1),
            )
            .await;
        let meta = FileMeta {
            region_id,
            file_id: FileId::random(),
            index_file_size,
            index_version: 3,
            indexes: vec![ColumnIndexMetadata {
                column_id: 0,
                created_indexes: smallvec::smallvec![IndexType::HllIndex],
                ..Default::default()
            }],
            ..Default::default()
        };
        assert!(meta.available_indexes.is_empty());
        assert!(meta.exists_index());
        assert_eq!(meta.index_version(), Some(3));
        let key = IndexKey::new(region_id, meta.file_id, FileType::Puffin(3));
        let path = crate::sst::location::index_file_path(
            region.access_layer.table_dir(),
            meta.index_id(),
            region.access_layer.path_type(),
        );
        region
            .access_layer
            .object_store()
            .write(&path, b"payload".as_slice())
            .await
            .unwrap();
        region.version_control.apply_edit(
            Some(RegionEdit {
                files_to_add: vec![meta.into()],
                ..Default::default()
            }),
            &[],
            region.file_purger.clone(),
        );

        super::RegionLoadCacheTask::Open(region)
            .fill_cache(&write_cache.file_cache())
            .await;
        let file_cache = write_cache.file_cache();
        assert_eq!(file_cache.contains_key(&key), expected_cached);
        let cached_path = file_cache.cache_file_path(key);
        if expected_cached {
            assert_eq!(
                file_cache
                    .local_store()
                    .read(&cached_path)
                    .await
                    .unwrap()
                    .to_vec(),
                b"payload"
            );
        } else {
            assert!(!file_cache.local_store().exists(&cached_path).await.unwrap());
        }
    }

    #[tokio::test]
    async fn test_preload_sst_meta_cache_uses_file_cache() {
        let env = TestEnv::new().await;

        let local_store = ObjectStore::new(Memory::default()).unwrap();
        let write_cache = env
            .create_write_cache(local_store, ReadableSize::mb(1024))
            .await;
        let cache_manager = Arc::new(
            CacheManager::builder()
                .sst_meta_cache_size(1024 * 1024)
                .write_cache(Some(write_cache.clone()))
                .build(),
        );

        let region_id = RegionId::new(1, 1);
        let file_id = FileId::random();

        let col = Arc::new(Int64Array::from_iter_values([1, 2, 3])) as ArrayRef;
        let keys =
            ["a", "b", "c"].map(|tag| crate::test_util::sst_util::new_primary_key(&[tag, ""]));
        let primary_key = Arc::new(BinaryArray::from_iter_values(&keys)) as ArrayRef;
        let batch = RecordBatch::try_from_iter([
            ("col", col),
            (
                store_api::storage::consts::PRIMARY_KEY_COLUMN_NAME,
                primary_key,
            ),
        ])
        .unwrap();
        let parquet_bytes = sst_parquet_bytes(&batch);
        let file_size = parquet_bytes.len() as u64;

        let file_meta = FileMeta {
            region_id,
            file_id,
            time_range: (Timestamp::new_millisecond(0), Timestamp::new_millisecond(1)),
            level: 0,
            file_size,
            max_row_group_uncompressed_size: 0,
            available_indexes: Default::default(),
            indexes: vec![],
            index_file_size: 0,
            index_version: 0,
            num_rows: 3,
            num_row_groups: 1,
            sequence: None,
            partition_expr: None,
            num_series: 0,
            ..Default::default()
        };
        let file_handle = FileHandle::new(file_meta, Arc::new(NoopFilePurger));

        let table_dir = "test_table";
        let path_type = PathType::Bare;
        let remote_path = file_handle.file_path(table_dir, path_type);

        let source_store = ObjectStore::new(Memory::default()).unwrap();
        source_store
            .write(&remote_path, parquet_bytes)
            .await
            .unwrap();

        // Put the parquet file into the write cache, so file cache contains metadata.
        let index_key = IndexKey::new(region_id, file_id, FileType::Parquet);
        write_cache
            .file_cache()
            .download(index_key, &remote_path, &source_store, file_size)
            .await
            .unwrap();

        let region_file_id = file_handle.file_id();
        assert!(
            cache_manager
                .get_parquet_meta_data_from_mem_cache(region_file_id)
                .await
                .is_none()
        );

        let loaded = preload_sst_meta_cache_for_files(
            region_id,
            cache_manager.clone(),
            1024 * 1024,
            table_dir.to_string(),
            path_type,
            source_store.clone(),
            Arc::new(sst_region_metadata()),
            vec![file_handle.clone()],
        )
        .await;

        // Should warm the in-memory cache from the local file cache.
        assert_eq!(loaded, 1);
        assert!(
            cache_manager
                .get_compact_sst_meta_data(
                    region_file_id,
                    parquet::file::metadata::PageIndexPolicy::Optional,
                )
                .await
                .is_some()
        );
        assert!(file_handle.raw_primary_key_range().is_some());
    }

    #[tokio::test]
    async fn test_preload_sst_meta_cache_skips_files_not_in_file_cache() {
        let cache_manager = Arc::new(
            CacheManager::builder()
                .sst_meta_cache_size(1024 * 1024)
                .build(),
        );

        let region_id = RegionId::new(1, 1);
        let file_id = FileId::random();

        // Without a local file cache entry, preloading should skip the file.
        let file_meta = FileMeta {
            region_id,
            file_id,
            time_range: (Timestamp::new_millisecond(0), Timestamp::new_millisecond(1)),
            level: 0,
            file_size: 0,
            max_row_group_uncompressed_size: 0,
            available_indexes: Default::default(),
            indexes: vec![],
            index_file_size: 0,
            index_version: 0,
            num_rows: 3,
            num_row_groups: 1,
            sequence: None,
            partition_expr: None,
            num_series: 0,
            ..Default::default()
        };
        let file_handle = FileHandle::new(file_meta, Arc::new(NoopFilePurger));

        let table_dir = "test_table";
        let path_type = PathType::Bare;
        let remote_path = file_handle.file_path(table_dir, path_type);

        // Even if the remote object store has the file, we should not preload from it.
        let object_store = ObjectStore::new(Memory::default()).unwrap();
        object_store
            .write(&remote_path, b"noop".as_slice())
            .await
            .unwrap();

        let region_file_id = file_handle.file_id();
        assert!(
            cache_manager
                .get_parquet_meta_data_from_mem_cache(region_file_id)
                .await
                .is_none()
        );

        let loaded = preload_sst_meta_cache_for_files(
            region_id,
            cache_manager.clone(),
            1024 * 1024,
            table_dir.to_string(),
            path_type,
            object_store,
            Arc::new(sst_region_metadata()),
            vec![file_handle],
        )
        .await;

        assert_eq!(loaded, 0);
        assert!(
            cache_manager
                .get_parquet_meta_data_from_mem_cache(region_file_id)
                .await
                .is_none()
        );
    }

    #[tokio::test]
    async fn test_preload_sst_meta_cache_loads_from_local_fs() {
        let cache_manager = Arc::new(
            CacheManager::builder()
                .sst_meta_cache_size(1024 * 1024)
                .build(),
        );

        let region_id = RegionId::new(1, 1);
        let file_id = FileId::random();

        let col = Arc::new(Int64Array::from_iter_values([1, 2, 3])) as ArrayRef;
        let batch = RecordBatch::try_from_iter([("col", col)]).unwrap();
        let parquet_bytes = sst_parquet_bytes(&batch);

        // file_size is 0 when it's missing/defaulted in manifests; MetadataLoader::load will stat
        // the local filesystem to retrieve it.
        let file_meta = FileMeta {
            region_id,
            file_id,
            time_range: (Timestamp::new_millisecond(0), Timestamp::new_millisecond(1)),
            level: 0,
            file_size: 0,
            max_row_group_uncompressed_size: 0,
            available_indexes: Default::default(),
            indexes: vec![],
            index_file_size: 0,
            index_version: 0,
            num_rows: 3,
            num_row_groups: 1,
            sequence: None,
            partition_expr: None,
            num_series: 0,
            ..Default::default()
        };
        let file_handle = FileHandle::new(file_meta, Arc::new(NoopFilePurger));

        let table_dir = "test_table";
        let path_type = PathType::Bare;
        let file_path = file_handle.file_path(table_dir, path_type);

        let root = create_temp_dir("parquet-meta-preload");
        let object_store =
            ObjectStore::new(Fs::default().root(root.path().to_str().unwrap())).unwrap();
        object_store.write(&file_path, parquet_bytes).await.unwrap();

        let region_file_id = file_handle.file_id();
        assert!(
            cache_manager
                .get_parquet_meta_data_from_mem_cache(region_file_id)
                .await
                .is_none()
        );

        let loaded = preload_sst_meta_cache_for_files(
            region_id,
            cache_manager.clone(),
            1024 * 1024,
            table_dir.to_string(),
            path_type,
            object_store,
            Arc::new(sst_region_metadata()),
            vec![file_handle],
        )
        .await;

        assert_eq!(loaded, 1);
        assert!(
            cache_manager
                .get_compact_sst_meta_data(region_file_id, PageIndexPolicy::Optional)
                .await
                .is_some()
        );
    }

    #[tokio::test]
    async fn test_preload_sst_meta_cache_keeps_newest_files() {
        const NUM_FILES: usize = 64;
        let cache_manager = Arc::new(
            CacheManager::builder()
                .sst_meta_cache_size(32 * 1024)
                .build(),
        );
        let region_id = RegionId::new(1, 1);
        let col = Arc::new(Int64Array::from_iter_values([1, 2, 3])) as ArrayRef;
        let batch = RecordBatch::try_from_iter([("col", col)]).unwrap();
        let parquet_bytes = sst_parquet_bytes(&batch);
        let root = create_temp_dir("parquet-meta-preload-newest");
        let object_store =
            ObjectStore::new(Fs::default().root(root.path().to_str().unwrap())).unwrap();

        let mut files = Vec::with_capacity(NUM_FILES);
        for i in 0..NUM_FILES as i64 {
            let file_meta = FileMeta {
                region_id,
                file_id: FileId::random(),
                time_range: (Timestamp::new_millisecond(i), Timestamp::new_millisecond(i)),
                num_rows: 3,
                num_row_groups: 1,
                ..Default::default()
            };
            let file = FileHandle::new(file_meta, Arc::new(NoopFilePurger));
            object_store
                .write(
                    &file.file_path("test_table", PathType::Bare),
                    parquet_bytes.clone(),
                )
                .await
                .unwrap();
            files.push(file);
        }

        let loaded = preload_sst_meta_cache_for_files(
            region_id,
            cache_manager.clone(),
            32 * 1024,
            "test_table".to_string(),
            PathType::Bare,
            object_store,
            Arc::new(sst_region_metadata()),
            files.clone(),
        )
        .await;

        assert!(loaded > 0 && loaded < NUM_FILES, "loaded {loaded}");
        for (i, file) in files.iter().rev().enumerate() {
            let cached = cache_manager
                .get_compact_sst_meta_data(file.file_id(), PageIndexPolicy::Optional)
                .await
                .is_some();
            assert_eq!(i < loaded, cached, "file {i} from the newest");
        }
    }

    /// A mutation that puts one row with `tag_0` set to `tag`.
    fn put_mutation(sequence: u64, tag: ValueData) -> Mutation {
        Mutation {
            op_type: OpType::Put as i32,
            sequence,
            rows: Some(Rows {
                schema: vec![
                    time_index_column_schema("ts", ColumnDataType::TimestampMillisecond),
                    tag_column_schema("tag_0", ColumnDataType::String),
                ],
                rows: vec![Row {
                    values: vec![
                        ts_ms_value(1),
                        api::v1::Value {
                            value_data: Some(tag),
                        },
                    ],
                }],
            }),
            write_hint: None,
        }
    }

    /// A mutation whose primary key value can't be encoded: the schema declares
    /// `tag_0` as a string but the row carries an i64. `WriteRequest::new` rejects
    /// such rows, but replay doesn't validate WAL contents again.
    fn poison_mutation(sequence: u64) -> Mutation {
        put_mutation(sequence, ValueData::I64Value(42))
    }

    /// Replays `entries`, the mutations of WAL entries 1, 2, ..., into an empty region.
    async fn replay_entries(
        entries: Vec<Vec<Mutation>>,
        options: WalReplayOptions,
    ) -> (error::Result<u64>, VersionControlRef) {
        let mut builder = VersionControlBuilder::new();
        builder.set_memtable_builder(Arc::new(TimeSeriesMemtableBuilder::new(
            None,
            true,
            MergeMode::LastRow,
        )));
        let region_id = builder.region_id();
        let version_control = Arc::new(builder.build());
        let provider = Provider::raft_engine_provider(region_id.as_u64());
        let entries = entries
            .into_iter()
            .zip(1..)
            .map(|(mutations, entry_id)| {
                let entry = WalEntry {
                    mutations,
                    bulk_entries: vec![],
                };
                Entry::Naive(NaiveEntry {
                    provider: provider.clone(),
                    region_id,
                    entry_id,
                    data: entry.encode_to_vec(),
                })
            })
            .collect();
        let reader = Box::new(LogStoreEntryReader::new(MockRawEntryStream { entries }));

        let result = replay_memtable(
            &provider,
            reader,
            region_id,
            0,
            WalRelease::keeping_tails(&[], None, 0),
            &version_control,
            options,
            |_, _, _| async { Ok(()) }.boxed(),
        )
        .await;
        (result, version_control)
    }

    #[tokio::test]
    async fn test_replay_fails_on_entry_that_cannot_be_applied() {
        let (result, version_control) =
            replay_entries(vec![vec![poison_mutation(1)]], WalReplayOptions::default()).await;

        let current = version_control.current();
        // The open fails, and the watermark doesn't move past the entry.
        assert_eq!(
            (true, 0, 0),
            (
                result.is_err(),
                current.committed_sequence,
                current.last_entry_id
            ),
            "replay returned {result:?}, mutable memtable empty: {}",
            current.version.memtables.mutable.is_empty()
        );
    }

    #[tokio::test]
    async fn test_replay_skips_entry_that_cannot_be_applied() {
        let options = WalReplayOptions {
            skip_unapplicable_entries: true,
            ..Default::default()
        };
        let tag = || ValueData::StringValue("a".to_string());
        let skipped_rows = WAL_REPLAY_SKIPPED_ROWS_TOTAL.get();
        let (result, version_control) = replay_entries(
            vec![
                vec![put_mutation(1, tag()), poison_mutation(2)],
                vec![put_mutation(3, tag())],
            ],
            options,
        )
        .await;

        let current = version_control.current();
        // The replay goes on past the skipped mutation and publishes the entries.
        assert_eq!(
            (2, 3, 2, 2),
            (
                result.unwrap(),
                current.committed_sequence,
                current.last_entry_id,
                current.version.memtables.num_rows(),
            )
        );
        // Other tests in this process may skip rows too, so the counter grows by at least one.
        assert!(WAL_REPLAY_SKIPPED_ROWS_TOTAL.get() > skipped_rows);
    }
}
