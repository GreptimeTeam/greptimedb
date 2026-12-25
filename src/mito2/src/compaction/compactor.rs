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

mod remote_publication;

use std::collections::HashSet;
use std::num::NonZeroU64;
use std::ops::{Deref, DerefMut};
use std::sync::Arc;
use std::time::Duration;

use common_base::Plugins;
use common_meta::key::SchemaMetadataManagerRef;
use common_telemetry::{info, warn};
use common_time::TimeToLive;
use either::Either;
use futures::{StreamExt, stream};
use itertools::Itertools;
use object_store::manager::ObjectStoreManagerRef;
use partition::expr::PartitionExpr;
pub(crate) use remote_publication::RemotePublication;
use serde::{Deserialize, Serialize};
use snafu::{OptionExt, ResultExt};
use store_api::ManifestVersion;
use store_api::metadata::RegionMetadataRef;
use store_api::region_request::PathType;
use store_api::storage::{RegionId, SequenceNumber};
use tokio_util::sync::CancellationToken;

use crate::access_layer::{
    AccessLayer, AccessLayerRef, Metrics, OperationType, SstWriteRequest, WriteType,
};
#[cfg(feature = "enterprise")]
use crate::cache::remote_cache::{
    DEFAULT_BYPASS_PENDING_BYTES, DEFAULT_BYPASS_QUEUE_CAPACITY, RemoteCacheRef, RemoteReadContext,
    RemoteWriteContext,
};
use crate::cache::{CacheManager, CacheManagerRef};
use crate::compaction::picker::PickerOutput;
use crate::compaction::reader::{
    CompactionSstReaderBuilder, replace_sequences_outside, spawn_merge,
};
use crate::compaction::unit::CompactionUnit;
#[cfg(feature = "enterprise")]
use crate::compaction::unit::may_write_into_window;
use crate::compaction::{CompactionOutput, find_dynamic_options};
use crate::config::MitoConfig;
use crate::engine::region_hook::{RegionHookRef, SstFileInfo};
use crate::error;
use crate::error::{
    EmptyRegionDirSnafu, InvalidPartitionExprSnafu, ObjectStoreNotFoundSnafu, Result,
};
use crate::manifest::action::{RegionEdit, RegionMetaAction, RegionMetaActionList};
use crate::manifest::manager::{
    DecodedCheckpointCache, RegionManifestManager, RegionManifestOptions,
};
use crate::region::options::{MergeMode, RegionOptions};
use crate::region::version::VersionRef;
use crate::region::{LeaderState, ManifestContext, RegionState};
use crate::schedule::scheduler::LocalScheduler;
use crate::series_index::SeriesIndexMergeRegion;
use crate::sst::FormatType;
use crate::sst::file::{
    FileFormat, FileHandle, FileMeta, RegionFileId, RowSequenceProvenance, UncommittedSsts,
};
use crate::sst::file_metadata::{FileMetadataInterner, FileMetadataInternerRef};
use crate::sst::file_purger::LocalFilePurger;
use crate::sst::index::IndexBuildType;
use crate::sst::index::build::IndexBuildInputs;
use crate::sst::index::handler::{IndexKindProviderRef, PlanContext};
use crate::sst::index::intermediate::IntermediateManager;
use crate::sst::index::puffin_manager::PuffinManagerFactory;
use crate::sst::index::registry::{IndexBuildPlan, IndexRegistry};
use crate::sst::location::region_dir_from_table_dir;
use crate::sst::parquet::metadata::{extract_primary_key_range, has_deduped_sst_marker};
use crate::sst::parquet::parallel_writer::EncodeRuntime;
use crate::sst::parquet::writer::SstWriteContext;
use crate::sst::parquet::{SstInfo, WriteOptions};
use crate::sst::version::{SstVersion, SstVersionRef};

/// Region version for compaction that does not hold memtables.
#[derive(Clone)]
pub struct CompactionVersion {
    /// Metadata of the region.
    ///
    /// Altering metadata isn't frequent, storing metadata in Arc to allow sharing
    /// metadata and reuse metadata when creating a new `Version`.
    pub(crate) metadata: RegionMetadataRef,
    /// Options of the region.
    pub(crate) options: RegionOptions,
    /// SSTs of the region.
    pub(crate) ssts: SstVersionRef,
    /// Lower bound of pending memtable sequences from the same Version as `ssts`.
    /// None means no barrier; Some(0) conservatively represents an unknown bound.
    /// Keep only the value so background compaction cannot pin flushed memtables.
    pub(crate) memtable_min_sequence: Option<SequenceNumber>,
    /// Flushed sequence of the same Version as `ssts`.
    pub(crate) flushed_sequence: SequenceNumber,
    /// Inferred compaction time window.
    pub(crate) compaction_time_window: Option<Duration>,
}

impl From<VersionRef> for CompactionVersion {
    fn from(value: VersionRef) -> Self {
        Self {
            metadata: value.metadata.clone(),
            options: value.options.clone(),
            ssts: value.ssts.clone(),
            memtable_min_sequence: if value.options.merge_mode() == MergeMode::LastNonNull {
                value.memtables.min_sequence()
            } else {
                None
            },
            flushed_sequence: value.flushed_sequence,
            compaction_time_window: value.compaction_time_window,
        }
    }
}

/// Shared manifest-backed region resources for compaction and series-index merge execution.
#[derive(Clone)]
pub struct CompactionRegionBase {
    pub region_id: RegionId,
    pub region_options: RegionOptions,
    pub(crate) engine_config: Arc<MitoConfig>,
    pub(crate) region_metadata: RegionMetadataRef,
    /// Access layer to get the table path and path type.
    pub access_layer: AccessLayerRef,
    pub(crate) manifest_ctx: Arc<ManifestContext>,
    pub(crate) plugins: Plugins,
}

impl CompactionRegionBase {
    pub(crate) fn new(
        region_id: RegionId,
        region_options: RegionOptions,
        engine_config: Arc<MitoConfig>,
        region_metadata: RegionMetadataRef,
        access_layer: AccessLayerRef,
        manifest_ctx: Arc<ManifestContext>,
        plugins: Plugins,
    ) -> Self {
        Self {
            region_id,
            region_options,
            engine_config,
            region_metadata,
            access_layer,
            manifest_ctx,
            plugins,
        }
    }
}

/// CompactionRegion represents a region that needs to be compacted.
/// It's the subset of MitoRegion.
#[derive(Clone)]
pub struct CompactionRegion {
    pub base: CompactionRegionBase,
    pub(crate) cache_manager: CacheManagerRef,
    pub(crate) current_version: CompactionVersion,
    pub(crate) file_purger: Option<Arc<LocalFilePurger>>,
    pub(crate) ttl: Option<TimeToLive>,
    /// Datanode-side publication permit for an independently submitted remote unit.
    pub(crate) remote_publication: Option<RemotePublication>,

    /// Controls the parallelism of this compaction task. Default is 1.
    ///
    /// The parallel is inside this compaction task, not across different compaction tasks.
    /// It can be different windows of the same compaction task or something like this.
    pub max_parallelism: usize,
}

impl Deref for CompactionRegion {
    type Target = CompactionRegionBase;

    fn deref(&self) -> &Self::Target {
        &self.base
    }
}

impl DerefMut for CompactionRegion {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.base
    }
}

/// Execution resources for compaction, without a region-wide SST snapshot.
///
/// Inputs are owned by each output or unit so a slow sibling cannot retain
/// files that another unit has already replaced.
#[derive(Clone)]
pub struct CompactionContext {
    /// Region whose files are being compacted.
    pub region_id: RegionId,
    /// Region options including resolved dynamic compaction options.
    pub region_options: RegionOptions,
    /// Options from the version used to plan the merge.
    version_options: RegionOptions,
    pub(crate) engine_config: Arc<MitoConfig>,
    region_metadata: RegionMetadataRef,
    pub(crate) cache_manager: CacheManagerRef,
    pub(crate) access_layer: AccessLayerRef,
    manifest_ctx: Arc<ManifestContext>,
    plugins: Plugins,
    index_plan: Arc<IndexBuildPlan>,
    index_registry: Arc<IndexRegistry>,
    existing_index_inputs: Option<Arc<HashSet<RegionFileId>>>,
    /// Narthex samples always rebuild their sidecars from the merged rows.
    narthex: bool,
    /// Window a shared cache may accept this merge's outputs in, in seconds.
    /// `None` keeps the merge on the object store.
    #[cfg(feature = "enterprise")]
    cache_window_start: Option<i64>,
    /// Window width of the merge plan, in seconds.
    #[cfg(feature = "enterprise")]
    time_window_size: i64,
}

impl TryFrom<&CompactionRegion> for CompactionContext {
    type Error = error::Error;

    fn try_from(region: &CompactionRegion) -> Result<Self> {
        let registry = IndexRegistry::from_config(
            &region.engine_config,
            region.plugins.get::<IndexKindProviderRef>(),
        )?;
        // A samples file carries only extension indexes, so the format-agnostic plan would
        // both add built-in indexes it cannot store and miss the extension plan entirely.
        let narthex = region.region_options.sst_format == Some(FormatType::Narthex);
        let index_plan = Arc::new(if narthex {
            registry.plan_narthex_sample_indexes(
                &region.region_metadata,
                &region.current_version.options.index_options,
                IndexBuildType::Compact,
            )
        } else {
            registry.plan(&PlanContext {
                metadata: &region.region_metadata,
                index_options: &region.current_version.options.index_options,
                build_type: IndexBuildType::Compact,
                existing_indexes: &[],
            })
        });
        Ok(Self {
            region_id: region.region_id,
            region_options: region.region_options.clone(),
            version_options: region.current_version.options.clone(),
            engine_config: region.engine_config.clone(),
            region_metadata: region.region_metadata.clone(),
            cache_manager: region.cache_manager.clone(),
            access_layer: region.access_layer.clone(),
            manifest_ctx: region.manifest_ctx.clone(),
            plugins: region.plugins.clone(),
            index_plan,
            index_registry: Arc::new(registry),
            existing_index_inputs: None,
            narthex,
            #[cfg(feature = "enterprise")]
            cache_window_start: None,
            #[cfg(feature = "enterprise")]
            time_window_size: 0,
        })
    }
}

/// Builds a minimal [`CompactionRegion`] for tests that do not touch the access layer.
#[cfg(test)]
pub(crate) async fn new_test_compaction_region() -> CompactionRegion {
    let env = crate::test_util::scheduler_util::SchedulerEnv::new().await;
    test_compaction_region_in(&env).await
}

/// Keeps the manifest's backing store alive for tests that also publish an edit.
#[cfg(test)]
pub(crate) async fn test_compaction_region_in(
    env: &crate::test_util::scheduler_util::SchedulerEnv,
) -> CompactionRegion {
    let mut metadata = crate::test_util::memtable_util::metadata_for_test();
    Arc::make_mut(&mut metadata).region_id = RegionId::new(1, 1);
    let manifest_ctx = env.mock_manifest_context(metadata.clone()).await;
    CompactionRegion {
        base: CompactionRegionBase {
            region_id: metadata.region_id,
            region_options: RegionOptions::default(),
            engine_config: Arc::new(MitoConfig::default()),
            region_metadata: metadata.clone(),
            access_layer: env.access_layer.clone(),
            manifest_ctx,
            plugins: Plugins::new(),
        },
        cache_manager: Arc::new(CacheManager::default()),
        current_version: CompactionVersion {
            metadata: metadata.clone(),
            options: RegionOptions::default(),
            ssts: Arc::new(SstVersion::new(metadata)),
            memtable_min_sequence: None,
            flushed_sequence: 0,
            compaction_time_window: None,
        },
        file_purger: None,
        ttl: None,
        remote_publication: None,
        max_parallelism: 1,
    }
}

/// OpenCompactionRegionRequest represents the request to open a compaction region.
#[derive(Clone)]
pub struct OpenCompactionRegionRequest {
    pub region_id: RegionId,
    pub table_dir: String,
    pub path_type: PathType,
    pub region_options: RegionOptions,
    pub max_parallelism: usize,
    /// Plugins for the compaction region, used to look up the [`RegionHook`](crate::engine::region_hook::RegionHook).
    pub plugins: Plugins,
}

/// Opens manifest-backed compaction regions using executor-owned index resources.
///
/// Create one opener per auxiliary directory before accepting jobs and reuse it
/// for the executor's lifetime. Initialization recovers staging files and removes
/// stale intermediate files, so repeating it can delete another job's live files.
#[derive(Clone)]
pub struct CompactionRegionOpener {
    checkpoints: DecodedCheckpointCache,
    file_metadata_interner: FileMetadataInternerRef,
    mito_config: Arc<MitoConfig>,
    object_store_manager: ObjectStoreManagerRef,
    puffin_manager_factory: PuffinManagerFactory,
    intermediate_manager: IntermediateManager,
}

impl CompactionRegionOpener {
    /// Initializes the executor's index resources. The config must be sanitized
    /// and its auxiliary directory must not be owned by another engine or opener.
    pub async fn new(
        mito_config: MitoConfig,
        object_store_manager: ObjectStoreManagerRef,
    ) -> Result<Self> {
        let puffin_manager_factory = PuffinManagerFactory::new(
            &mito_config.index.aux_path,
            mito_config.index.staging_size.as_bytes(),
            Some(mito_config.index.write_buffer_size.as_bytes() as _),
            mito_config.index.staging_ttl,
        )
        .await?;
        let intermediate_manager =
            IntermediateManager::init_fs(&mito_config.index.aux_path).await?;

        Ok(Self {
            checkpoints: DecodedCheckpointCache::new(),
            file_metadata_interner: FileMetadataInterner::new(),
            mito_config: Arc::new(mito_config),
            object_store_manager,
            puffin_manager_factory,
            intermediate_manager,
        })
    }

    /// Opens the access layer and manifest shared by region-opening entry points.
    async fn open_manifest(
        &self,
        req: &OpenCompactionRegionRequest,
    ) -> Result<(
        AccessLayerRef,
        RegionManifestManager,
        RegionMetadataRef,
        RegionOptions,
    )> {
        let mito_config = &self.mito_config;
        let object_store = {
            let name = &req.region_options.storage;
            if let Some(name) = name {
                self.object_store_manager
                    .find(name)
                    .with_context(|| ObjectStoreNotFoundSnafu {
                        object_store: name.clone(),
                    })?
            } else {
                self.object_store_manager.default_object_store()
            }
        };

        let access_layer = Arc::new(AccessLayer::new(
            &req.table_dir,
            req.path_type,
            object_store.clone(),
            self.puffin_manager_factory.clone(),
            self.intermediate_manager.clone(),
        ));

        let manifest_manager = {
            let region_dir =
                region_dir_from_table_dir(&req.table_dir, req.region_id, req.path_type);
            let region_manifest_options = RegionManifestOptions::new(
                mito_config,
                &region_dir,
                object_store,
                self.file_metadata_interner.clone(),
            );

            RegionManifestManager::open_with_cache(
                region_manifest_options,
                &Default::default(),
                Some((&self.checkpoints, &req.region_options.storage)),
            )
            .await?
            .with_context(|| EmptyRegionDirSnafu {
                region_id: req.region_id,
                region_dir: region_dir_from_table_dir(&req.table_dir, req.region_id, req.path_type),
            })?
        };

        let manifest = manifest_manager.manifest();
        let mut region_options = req.region_options.clone();
        crate::region::opener::sanitize_region_options(&manifest, &mut region_options);
        let region_metadata = manifest.metadata.clone();
        Ok((
            access_layer,
            manifest_manager,
            region_metadata,
            region_options,
        ))
    }

    /// Opens a minimal target for one remote series-index merge without loading samples.
    pub async fn open_series_index_merge(
        &self,
        req: &OpenCompactionRegionRequest,
    ) -> Result<SeriesIndexMergeRegion> {
        let (access_layer, manifest_manager, region_metadata, region_options) =
            self.open_manifest(req).await?;
        let hook: Option<RegionHookRef> = req.plugins.get();
        let manifest_ctx = Arc::new(ManifestContext::new(
            manifest_manager,
            RegionState::Leader(LeaderState::NORMAL),
            hook,
            Default::default(),
        ));
        Ok(SeriesIndexMergeRegion::new(CompactionRegionBase::new(
            req.region_id,
            region_options,
            self.mito_config.clone(),
            region_metadata,
            access_layer,
            manifest_ctx,
            req.plugins.clone(),
        )))
    }

    /// Opens a region without reinitializing or cleaning shared index resources.
    pub async fn open(
        &self,
        req: &OpenCompactionRegionRequest,
        ttl_provider: Either<TimeToLive, SchemaMetadataManagerRef>,
    ) -> Result<CompactionRegion> {
        let mito_config = &self.mito_config;
        let (access_layer, manifest_manager, region_metadata, region_options) =
            self.open_manifest(req).await?;
        let manifest = manifest_manager.manifest();
        let compaction_time_window = manifest.compaction_time_window;
        let hook: Option<RegionHookRef> = req.plugins.get();
        let manifest_ctx = Arc::new(ManifestContext::new(
            manifest_manager,
            RegionState::Leader(LeaderState::NORMAL),
            hook,
            Default::default(),
        ));

        let file_purger = {
            let purge_scheduler = Arc::new(LocalScheduler::new(mito_config.max_background_purges));
            Arc::new(LocalFilePurger::new(
                purge_scheduler.clone(),
                access_layer.clone(),
                None,
            ))
        };

        let current_version = {
            let mut ssts = SstVersion::new(region_metadata.clone());
            ssts.add_files(file_purger.clone(), manifest.files.values().cloned());
            CompactionVersion {
                metadata: region_metadata.clone(),
                options: region_options.clone(),
                ssts: Arc::new(ssts),
                // Remote execution uses an already picked output. A manifest-only
                // opener cannot prove that a new LastNonNull pick is memtable-safe.
                memtable_min_sequence: Some(0),
                flushed_sequence: manifest.flushed_sequence,
                compaction_time_window,
            }
        };

        let ttl = match ttl_provider {
            // Use the specified ttl.
            Either::Left(ttl) => ttl,
            // Get the ttl from the schema metadata manager.
            Either::Right(schema_metadata_manager) => {
                let (_, ttl) =
                    find_dynamic_options(req.region_id, &region_options, &schema_metadata_manager)
                        .await
                        .unwrap_or_else(|e| {
                            warn!(e; "Failed to get ttl for region: {}", region_metadata.region_id);
                            (
                                crate::region::options::CompactionOptions::default(),
                                TimeToLive::default(),
                            )
                        });
                ttl
            }
        };

        let base = CompactionRegionBase::new(
            req.region_id,
            region_options,
            self.mito_config.clone(),
            region_metadata,
            access_layer,
            manifest_ctx,
            req.plugins.clone(),
        );
        Ok(CompactionRegion {
            base,
            // Lets the scan reuse the input footers read while planning the merge.
            cache_manager: Arc::new({
                let builder = CacheManager::builder()
                    .sst_meta_cache_size(mito_config.sst_meta_cache_size.as_bytes())
                    // This per-job cache has no readers for the newly written outputs.
                    .disable_sst_meta_cache_on_write();
                // A shared cache installed by the executor serves both reads and,
                // with a plan window, write-through.
                #[cfg(feature = "enterprise")]
                let builder = builder.remote_cache(req.plugins.get::<RemoteCacheRef>());
                builder.build()
            }),
            current_version,
            file_purger: Some(file_purger),
            ttl: Some(ttl),
            remote_publication: None,
            max_parallelism: req.max_parallelism,
        })
    }
}

impl CompactionRegion {
    /// Estimates the memory admission reserves for merging `unit`, with the read parallelism and
    /// merge mode the merge uses.
    pub(crate) fn estimated_memory_bytes(&self, unit: &CompactionUnit) -> u64 {
        let options = &self.current_version.options;
        unit.estimated_memory_bytes(
            compaction_output_parallelism(&self.region_options, &self.engine_config),
            !options.append_mode && options.merge_mode() == MergeMode::LastNonNull,
        )
    }

    /// Get the file purger of the compaction region.
    pub fn file_purger(&self) -> Option<Arc<LocalFilePurger>> {
        self.file_purger.clone()
    }

    /// Stop the file purger scheduler of the compaction region.
    pub async fn stop_purger_scheduler(&self) -> Result<()> {
        if let Some(file_purger) = &self.file_purger {
            file_purger.stop_scheduler().await
        } else {
            Ok(())
        }
    }

    /// Reports newly written SSTs before publication. For an independently submitted
    /// remote unit, [`Compactor::update_manifest`] does this after validating and
    /// claiming the result, rather than trusting this preliminary callback.
    pub async fn invoke_sst_hook(&self, merge_output: &MergeOutput) {
        if self.remote_publication.is_some() {
            return;
        }
        invoke_sst_hook(
            self.plugins.get(),
            self.region_id,
            &self.region_metadata,
            merge_output,
        )
        .await;
    }
}

async fn invoke_sst_hook(
    hook: Option<RegionHookRef>,
    region_id: RegionId,
    metadata: &RegionMetadataRef,
    merge_output: &MergeOutput,
) {
    let Some(hook) = hook else {
        return;
    };

    // Remote compaction deserializes `MergeOutput` over gRPC, where
    // `sst_infos` is `#[serde(skip)]`. Rebuild each `SstInfo` from the
    // matching `FileMeta` so the hook observes real ids/rows/sizes rather
    // than zeros — see [`sst_info_from_file_meta`] for what stays default.
    let synthesized: Vec<SstInfo>;
    let infos: &[SstInfo] = if merge_output.sst_infos.is_empty() {
        synthesized = merge_output
            .files_to_add
            .iter()
            .map(sst_info_from_file_meta)
            .collect();
        &synthesized
    } else {
        // `sst_infos` and `files_to_add` are documented as 1:1. If they
        // ever diverge, `zip` below would silently truncate; warn so the
        // mismatch is observable rather than dropping files from the hook.
        if merge_output.sst_infos.len() != merge_output.files_to_add.len() {
            warn!(
                "sst_infos length ({}) does not match files_to_add length ({}) for region {}",
                merge_output.sst_infos.len(),
                merge_output.files_to_add.len(),
                region_id
            );
        }
        &merge_output.sst_infos
    };

    let files: Vec<SstFileInfo<'_>> = merge_output
        .files_to_add
        .iter()
        .zip(infos)
        .map(|(meta, info)| SstFileInfo {
            sst_info_ref: info,
            file_meta: meta,
        })
        .collect();
    hook.on_sst_files_written(region_id, metadata, &files).await;
}

impl CompactionContext {
    /// Remote-cache settings shared by every input read of this merge.
    ///
    /// `None` only when no shared cache is configured. A plan without a usable
    /// window width still reads the cache; its objects then route to the unknown
    /// window instead of a node-specific one.
    #[cfg(feature = "enterprise")]
    fn remote_read_context(&self) -> Option<Arc<RemoteReadContext>> {
        self.cache_manager.remote_cache()?;
        Some(Arc::new(RemoteReadContext {
            storage_name: self.region_options.storage.clone(),
            time_window_size: (self.time_window_size > 0).then_some(self.time_window_size),
            logical_region_id: Some(self.region_id),
        }))
    }

    /// Authorization of one output bypass, or `None` when this merge may not
    /// write through.
    #[cfg(feature = "enterprise")]
    fn remote_write_context(&self) -> Option<Arc<RemoteWriteContext>> {
        let cache = self.cache_manager.remote_cache()?.clone();
        let cache_window_start = self.cache_window_start?;
        if self.time_window_size <= 0 {
            return None;
        }
        Some(Arc::new(RemoteWriteContext {
            cache,
            storage_name: self.region_options.storage.clone(),
            logical_region_id: self.region_id,
            cache_window_start,
            time_window_size: self.time_window_size,
            max_pending_bytes: DEFAULT_BYPASS_PENDING_BYTES,
            queue_capacity: DEFAULT_BYPASS_QUEUE_CAPACITY,
        }))
    }

    /// Missing sketch implementations must not block compaction after a downgrade.
    fn warn_missing_index_handlers<'a>(&self, inputs: impl Iterator<Item = &'a FileHandle>) {
        self.index_registry.warn_missing_compaction_handlers(
            &self.region_metadata,
            inputs.map(FileHandle::meta_ref),
        );
    }

    /// Checks each physical input once before output tasks begin. A missing input only skips
    /// reusing its imported summaries; the reader still fails the merge when it cannot read that
    /// input, unless the shared emergency switch allows skipping it.
    async fn prepare_index_inputs<'a>(
        &mut self,
        inputs: impl Iterator<Item = &'a FileHandle>,
        cancellation: &CancellationToken,
    ) -> Result<()> {
        if !self.index_plan.needs_input_reuse() || self.narthex {
            return Ok(());
        }
        let ids: HashSet<_> = inputs.map(FileHandle::file_id).collect();
        let access_layer = &self.access_layer;
        let existing = stream::iter(ids)
            .map(|id| async move {
                let path = crate::sst::location::sst_file_path(
                    access_layer.table_dir(),
                    id,
                    access_layer.path_type(),
                );
                matches!(access_layer.object_store().exists(&path).await, Ok(true)).then_some(id)
            })
            .buffer_unordered(8)
            .filter_map(|id| async move { id })
            .collect::<HashSet<_>>();
        // Read-only probes can be dropped without waiting for writer cleanup.
        let existing = tokio::select! {
            biased;
            _ = cancellation.cancelled() => return error::CompactionCancelledSnafu.fail(),
            existing = existing => existing,
        };
        // FileHandles protect ordinary purge; external object-store deletion can race.
        self.existing_index_inputs = Some(Arc::new(existing));
        Ok(())
    }

    /// Reports this unit's output metadata before publishing its manifest edit.
    pub(crate) async fn invoke_sst_hook(&self, merge_output: &MergeOutput) {
        invoke_sst_hook(
            self.plugins.get(),
            self.region_id,
            &self.region_metadata,
            merge_output,
        )
        .await;
    }

    /// Publishes outputs through the existing manifest validation and hook path.
    pub(crate) async fn update_manifest(
        &self,
        merge_output: MergeOutput,
    ) -> Result<(RegionEdit, ManifestVersion)> {
        let mut edit = merge_output.into_region_edit();
        self.manifest_ctx.intern_edit_partition_exprs(&mut edit);
        let actions = RegionMetaActionList::with_action(RegionMetaAction::Edit(edit.clone()));
        let version = self
            .manifest_ctx
            .update_manifest_for_compaction(actions)
            .await?;
        Ok((edit, version))
    }
}

/// Builds an [`SstInfo`] for the remote-compaction path by copying the scalar
/// fields that [`FileMeta`] also carries.
///
/// Remote compaction runs off-process and ships `MergeOutput` over the wire;
/// [`MergeOutput::sst_infos`] is `#[serde(skip)]` because the parquet footer
/// (`ParquetMetaData`) is not serde-serializable. To avoid feeding the hook
/// default (zero) values for real SSTs, this rebuilds the eight fields `FileMeta`
/// and `SstInfo` share: `file_id`, `time_range`, `file_size`,
/// `max_row_group_uncompressed_size`, `max_row_group_decoded_size`, `num_rows`,
/// `num_row_groups`, `num_series`.
///
/// Two fields stay default and **cannot be recovered on the datanode**:
/// - `file_metadata` — the parquet footer, whose column min/max/null-count
///   statistics are required by hooks building richer artifacts (e.g. an Iceberg
///   manifest). That data is produced by the compactor's writer and exists only
///   in the freshly-written SST on object storage.
/// - `index_metadata` — `FileMeta` tracks indexes via `available_indexes` /
///   `indexes`, not as an [`IndexOutput`].
///
/// A hook that needs column stats must fetch the footer from object storage
/// (the [`CompactionRegion`]'s `access_layer` reaches the store), or the footer
/// must be shipped over the wire (revisit the `#[serde(skip)]` on `sst_infos`).
/// `num_rows` may read `0` for legacy `FileMeta`s where the count is unknown.
fn sst_info_from_file_meta(meta: &FileMeta) -> SstInfo {
    SstInfo {
        file_id: meta.file_id,
        time_range: meta.time_range,
        file_size: meta.file_size,
        max_row_group_uncompressed_size: meta.max_row_group_uncompressed_size,
        max_row_group_decoded_size: meta.max_row_group_decoded_size,
        num_rows: meta.num_rows as usize,
        num_row_groups: meta.num_row_groups,
        num_series: meta.num_series,
        format: meta.format.clone(),
        ..Default::default()
    }
}

/// Parallelism of encoding an output, which is also the parallelism of reading its inputs.
/// Admission sizes the read-ahead with it, so every caller must use this function.
pub(crate) fn compaction_output_parallelism(
    region_options: &RegionOptions,
    engine_config: &MitoConfig,
) -> usize {
    region_options
        .compaction_output_parallelism_or(engine_config.experimental_compaction_output_parallelism)
}

/// `[MergeOutput]` represents the output of merging SST files.
#[derive(Default, Debug, Serialize, Deserialize)]
pub struct MergeOutput {
    pub files_to_add: Vec<FileMeta>,
    pub files_to_remove: Vec<FileMeta>,
    pub compaction_time_window: Option<i64>,
    #[serde(skip)]
    pub sst_infos: Vec<SstInfo>,
}

impl MergeOutput {
    fn into_region_edit(self) -> RegionEdit {
        RegionEdit {
            files_to_add: self.files_to_add.into_iter().map(Into::into).collect(),
            files_to_remove: self.files_to_remove,
            timestamp_ms: Some(chrono::Utc::now().timestamp_millis()),
            compaction_time_window: self
                .compaction_time_window
                .map(|seconds| Duration::from_secs(seconds as u64)),
            ..Default::default()
        }
    }

    pub fn is_empty(&self) -> bool {
        self.files_to_add.is_empty() && self.files_to_remove.is_empty()
    }

    pub fn input_file_size(&self) -> u64 {
        self.files_to_remove.iter().map(|f| f.file_size).sum()
    }

    pub fn output_file_size(&self) -> u64 {
        self.files_to_add.iter().map(|f| f.file_size).sum()
    }
}

/// Compactor is the trait that defines the compaction logic.
#[async_trait::async_trait]
pub trait Compactor: Send + Sync + 'static {
    /// Merge SST files for a region.
    ///
    /// A successful result removes every selected input and every expired SST, and adds the
    /// merged outputs. A merge that filters or deletes all of its rows still removes its inputs,
    /// so only an expiration-only plan returns no additions at all.
    ///
    /// Fails the whole plan if any selected input cannot be merged. Independent outputs may
    /// share an input SST, so publishing the outputs that did succeed would remove a file whose
    /// remaining rows were never rewritten. Outputs already written by the failing plan are
    /// unreferenced; the manifest-aware GC reclaims them, this call does not. The emergency
    /// switch shared with the query path, `GREPTIME_QUERY_IGNORE_FILE_NOT_FOUND`, turns a missing
    /// input into an empty one instead, which drops its rows when the edit is published.
    ///
    /// A cancelled plan returns the outputs that completed before cancellation, together with
    /// the expired SSTs. Callers decide from the task state whether such a partial result may be
    /// published, because the inputs of the skipped outputs are not in `files_to_remove`.
    ///
    /// `picker_output.cache_window_start` authorizes sharing this plan's outputs
    /// with a remote cache. A remote executor restores it from its job; local
    /// execution goes through `merge_unit` and carries no authorization.
    async fn merge_ssts(
        &self,
        compaction_region: &CompactionRegion,
        picker_output: PickerOutput,
    ) -> Result<MergeOutput>;

    /// Update the manifest after merging SST files.
    async fn update_manifest(
        &self,
        compaction_region: &CompactionRegion,
        merge_output: MergeOutput,
    ) -> Result<(RegionEdit, ManifestVersion)>;
}

/// Trait for merging a single compaction output into SST files.
///
/// This is extracted from `DefaultCompactor` to allow injecting mock
/// implementations in tests.
#[async_trait::async_trait]
pub trait SstMerger: Send + Sync + 'static {
    /// Merges an output, observing cancellation at safe boundaries and draining
    /// in-flight writers before returning.
    async fn merge_single_output(
        &self,
        context: CompactionContext,
        output: CompactionOutput,
        write_opts: WriteOptions,
        cancellation: CancellationToken,
    ) -> Result<(Vec<FileMeta>, Vec<SstInfo>)>;
}

/// The production [`SstMerger`] that reads, merges, and writes SST files.
#[derive(Clone)]
pub struct DefaultSstMerger;

/// File-level sequence metadata is independent of physical row encoding.
struct OutputSequenceMetadata {
    file_sequence: Option<NonZeroU64>,
    exact_sequence_trusted: bool,
}

/// Compaction does not admit new data, so it inherits the input sequence bounds
/// without allocating a new admission marker. Retaining physical row sequences
/// does not by itself restore exact-read capability for untrusted inputs.
fn output_sequence_metadata(
    context: &CompactionContext,
    inputs: &[FileHandle],
) -> OutputSequenceMetadata {
    let exact_sequence_trusted = context.region_options.preserve_row_sequence
        && inputs
            .iter()
            .all(|f| f.is_effective_target_sequence_trusted(context.region_id));
    OutputSequenceMetadata {
        file_sequence: known_max_input_sequence(inputs),
        exact_sequence_trusted,
    }
}

/// The sequence that can stand for output rows whose own ones no longer matter: all rows if
/// `filter_deleted` is set, otherwise only the rows outside `unselected_ranges`.
///
/// Readers resolve file overrides before merge and dedup, so raising a row's sequence could
/// promote it above a newer version outside this merge. No other SST holds a version of those
/// rows: none overlaps the inputs, or none covers the row's timestamp. Memtable rows and readable
/// snapshots are at or above the flushed sequence, so the new one must not exceed it. An imported
/// SST can, until the next flush. SSTs imported later are read at their admission sequence, which
/// is above every input's. Copied SSTs are numbered by their source region, so a copy needs an
/// empty target.
///
/// All checks hold only for the Version the inputs were picked from, so the output carries them:
/// a later flush raises the flushed sequence and can add an overlapping SST.
///
/// Limited to Narthex, where nearly random row sequences can outweigh the values.
fn uniform_output_sequence(
    context: &CompactionContext,
    output: &CompactionOutput,
) -> Option<SequenceNumber> {
    if !context.narthex || (!output.filter_deleted && output.unselected_ranges.is_none()) {
        return None;
    }
    known_max_input_sequence(&output.inputs)
        .map(NonZeroU64::get)
        .filter(|sequence| *sequence <= output.flushed_sequence)
}

/// Physical row-sequence proof for one output file of merging `inputs`.
///
/// Affirmative only when every contributing input states that its own encoded
/// numbers belong to this region's allocator and the writer keeps them instead of
/// stamping a uniform sequence. A target barrier, a foreign input, or an unproved
/// input cannot make the output prove itself.
fn output_row_sequence_provenance(
    region_id: RegionId,
    inputs: &[FileHandle],
    format: &FileFormat,
) -> Option<RowSequenceProvenance> {
    (matches!(format, FileFormat::Parquet)
        && inputs.iter().all(|input| {
            let meta = input.meta_ref();
            meta.region_id == region_id && meta.has_original_row_sequences()
        }))
    .then_some(RowSequenceProvenance::Original)
}

/// Computes the maximum target-domain sequence bound of the output of merging
/// `inputs`.
fn known_max_input_sequence(inputs: &[FileHandle]) -> Option<NonZeroU64> {
    crate::sst::file::known_max_input_sequence(inputs.iter().map(FileHandle::meta_ref))
}

/// Whole-input summaries require a complete output without file rollover.
fn can_reuse_output_inputs(output: &CompactionOutput, has_rollover: bool) -> bool {
    !has_rollover && output.output_time_range.is_none()
}

/// Whole-file summaries are usable only when reading needs no partition filtering.
fn output_matches_partition(
    output: &CompactionOutput,
    partition_expr: Option<&PartitionExpr>,
) -> bool {
    partition_expr.is_none()
        || output
            .inputs
            .iter()
            .all(|input| input.meta_ref().partition_expr.as_deref() == partition_expr)
}

fn reusable_index_inputs(
    outputs: &[CompactionOutput],
    has_rollover: bool,
) -> impl Iterator<Item = &FileHandle> {
    outputs
        .iter()
        .filter(move |output| can_reuse_output_inputs(output, has_rollover))
        .flat_map(|output| output.inputs.iter())
}

#[async_trait::async_trait]
impl SstMerger for DefaultSstMerger {
    async fn merge_single_output(
        &self,
        context: CompactionContext,
        output: CompactionOutput,
        write_opts: WriteOptions,
        cancellation: CancellationToken,
    ) -> Result<(Vec<FileMeta>, Vec<SstInfo>)> {
        let uncommitted = UncommittedSsts::new(
            context.region_id,
            context.access_layer.clone(),
            Some(context.cache_manager.clone()),
        );
        let result = self
            .merge_output(context, output, write_opts, &uncommitted, cancellation)
            .await;
        if result.is_err() {
            uncommitted.cleanup().await;
        } else {
            // Successful outputs are transferred to the caller for publication.
            uncommitted.disarm_cleanup();
        }
        match result {
            Err(error::Error::SstWriteCancelled { .. }) => error::CompactionCancelledSnafu.fail(),
            result => result,
        }
    }
}

impl DefaultSstMerger {
    async fn merge_output(
        &self,
        context: CompactionContext,
        output: CompactionOutput,
        write_opts: WriteOptions,
        uncommitted: &UncommittedSsts,
        cancellation: CancellationToken,
    ) -> Result<(Vec<FileMeta>, Vec<SstInfo>)> {
        let region_id = context.region_id;
        let index_options = context.version_options.index_options.clone();
        let append_mode = context.version_options.append_mode;
        let merge_mode = context.version_options.merge_mode();
        let flat_format = context
            .region_options
            .sst_format
            .map(|format| format == FormatType::Flat)
            .unwrap_or(context.engine_config.default_flat_format);

        let index_config = context.engine_config.index.clone();
        let inverted_index_config = context.engine_config.inverted_index.clone();
        let fulltext_index_config = context.engine_config.fulltext_index.clone();
        let bloom_filter_index_config = context.engine_config.bloom_filter_index.clone();

        let input_file_names = output
            .inputs
            .iter()
            .map(|f| f.file_id().to_string())
            .join(",");
        let sequence_metadata = output_sequence_metadata(&context, &output.inputs);
        // Matching file scopes need no additional region filtering. Rollover and
        // time slicing still require output-scoped accumulation.
        let partition_expr = match context.region_metadata.partition_expr.as_deref() {
            None | Some("") => None,
            Some(expr) => {
                PartitionExpr::from_json_str(expr).with_context(|_| InvalidPartitionExprSnafu {
                    expr: expr.to_string(),
                })?
            }
        };
        #[cfg(feature = "enterprise")]
        let remote_read = context.remote_read_context();
        let builder = CompactionSstReaderBuilder {
            #[cfg(feature = "enterprise")]
            remote_read: remote_read.clone(),
            narthex_format: context.region_options.sst_format == Some(FormatType::Narthex),
            metadata: context.region_metadata.clone(),
            sst_layer: context.access_layer.clone(),
            cache: context.cache_manager.clone(),
            inputs: &output.inputs,
            append_mode,
            filter_deleted: output.filter_deleted,
            time_range: output.output_time_range,
            merge_mode,
            read_parallelism: write_opts.encode_parallelism,
            // Shared with the query path: an operator who enables it accepts that the missing
            // input's rows are dropped by the edit this merge publishes.
            ignore_file_not_found: crate::read::scan_region::ignore_file_not_found(),
        };
        let can_merge_inputs = !context.narthex
            && can_reuse_output_inputs(&output, write_opts.max_file_size.is_some())
            && output_matches_partition(&output, partition_expr.as_ref())
            && context
                .existing_index_inputs
                .as_ref()
                .is_some_and(|existing| {
                    output
                        .inputs
                        .iter()
                        .all(|input| existing.contains(&input.file_id()))
                });
        let index_build_inputs = Some(IndexBuildInputs {
            output_rows: None,
            plan: context.index_plan.clone(),
            memory_limit: None,
            inputs: if !context.narthex && context.index_plan.needs_input_reuse() {
                output.inputs.clone().into()
            } else {
                Arc::from([])
            },
            input_puffin_manager: context
                .access_layer
                .build_puffin_manager()
                .with_puffin_metadata_cache(context.cache_manager.puffin_metadata_cache().cloned()),
            can_merge_inputs,
        });
        let (source, row_group_size, json_path_stats) = tokio::select! {
            biased;
            _ = cancellation.cancelled() => return error::CompactionCancelledSnafu.fail(),
            source = builder.build_flat_sst_reader_and_row_group_size(
                write_opts.row_group_size,
                flat_format && output_matches_partition(&output, partition_expr.as_ref()),
                write_opts.max_file_size,
            ) => source?,
        };
        let write_opts = WriteOptions {
            row_group_size,
            ..write_opts
        };
        let mut uniform_sequence = uniform_output_sequence(&context, &output);
        let source = if !output.filter_deleted
            && let Some(ranges) = &output.unselected_ranges
            && let Some(sequence) = uniform_sequence.take()
        {
            replace_sequences_outside(
                source,
                context.region_metadata.time_index_type().unit(),
                sequence,
                ranges,
            )
        } else {
            source
        };
        let source = spawn_merge(source).with_dedup_mode((!append_mode).then_some(merge_mode));

        let mut metrics = Metrics::new(WriteType::Compaction);
        let region_metadata = context.region_metadata.clone();
        let write_request = SstWriteRequest {
            index_build_inputs,
            op_type: OperationType::Compact,
            metadata: region_metadata.clone(),
            source,
            cache_manager: context.cache_manager.clone(),
            max_sequence: uniform_sequence,
            sst_write_format: if context.region_options.sst_format == Some(FormatType::Narthex) {
                FormatType::Narthex
            } else if flat_format {
                FormatType::Flat
            } else {
                FormatType::PrimaryKey
            },
            preserve_row_sequence: sequence_metadata.exact_sequence_trusted,
            index_options,
            index_config,
            inverted_index_config,
            fulltext_index_config,
            bloom_filter_index_config,
        };
        let sst_infos = context
            .access_layer
            .write_sst_with_json_path_stats(
                write_request,
                &write_opts,
                &mut metrics,
                SstWriteContext {
                    guard: Some(Arc::new(uncommitted.clone())),
                    cancellation: Some(cancellation),
                    #[cfg(feature = "enterprise")]
                    remote_write: context.remote_write_context(),
                },
                json_path_stats,
            )
            .await?;
        let output_files = sst_infos
            .iter()
            .map(|sst_info| {
                let pk_range = sst_info
                    .file_metadata
                    .as_ref()
                    .and_then(|meta| extract_primary_key_range(meta, &region_metadata));
                let (primary_key_min, primary_key_max) = match pk_range {
                    Some((min, max)) => (Some(min), Some(max)),
                    None => (None, None),
                };

                Ok(FileMeta {
                    region_id,
                    file_id: sst_info.file_id,
                    time_range: sst_info.time_range,
                    level: output.output_level,
                    file_size: sst_info.file_size,
                    max_row_group_uncompressed_size: sst_info.max_row_group_uncompressed_size,
                    max_row_group_decoded_size: sst_info.max_row_group_decoded_size,
                    available_indexes: sst_info.index_metadata.build_available_indexes(),
                    indexes: sst_info.index_metadata.build_indexes()?,
                    json_path_index_skips: sst_info.index_metadata.json_path_index_skips.clone(),
                    index_file_size: sst_info.index_metadata.file_size,
                    index_version: 0,
                    num_rows: sst_info.num_rows as u64,
                    num_row_groups: sst_info.num_row_groups,
                    sequence: sequence_metadata.file_sequence,
                    partition_expr: partition_expr.clone().map(Into::into),
                    num_series: sst_info.num_series,
                    primary_key_min,
                    primary_key_max,
                    preserve_row_sequence: sequence_metadata.exact_sequence_trusted,
                    copied_row_sequence: None,
                    dedup_marker_trusted: sst_info
                        .file_metadata
                        .as_deref()
                        .is_some_and(has_deduped_sst_marker),
                    row_sequence_provenance: output_row_sequence_provenance(
                        region_id,
                        &output.inputs,
                        &sst_info.format,
                    ),
                    format: sst_info.format.clone(),
                })
            })
            .collect::<Result<Vec<_>>>()?;
        let output_file_names = output_files.iter().map(|f| f.file_id.to_string()).join(",");
        info!(
            "Region {} compaction inputs: [{}], outputs: [{}], flat_format: {}, metrics: {:?}",
            region_id, input_file_names, output_file_names, flat_format, metrics
        );
        metrics.observe();
        Ok((output_files, sst_infos.into_iter().collect()))
    }
}

/// DefaultCompactor is the default implementation of Compactor.
///
/// It is parameterized by an [`SstMerger`] to allow injecting mock
/// implementations in tests.
pub struct DefaultCompactor<M = DefaultSstMerger> {
    merger: M,
    cancel_token: CancellationToken,
    uncommitted: Option<UncommittedSsts>,
}

#[cfg(test)]
impl<M: SstMerger> DefaultCompactor<M> {
    pub fn with_merger(merger: M) -> Self {
        Self {
            merger,
            cancel_token: CancellationToken::new(),
            uncommitted: None,
        }
    }
}

impl DefaultCompactor {
    /// Creates a new `DefaultCompactor` with the given cancellation token and no
    /// uncommitted SSTs tracking.
    ///
    /// This is the public entry point for external crates that want a
    /// cancellable compactor without opting into uncommitted-SST tracking.
    ///
    /// Cancellation stops new output batches and interrupts active outputs at
    /// batch and upload-chunk boundaries. Successful complete outputs remain in
    /// the returned [`MergeOutput`]; incomplete outputs are cleaned up.
    pub fn new_with_cancel_token(cancel_token: CancellationToken) -> Self {
        Self {
            merger: DefaultSstMerger,
            cancel_token,
            uncommitted: None,
        }
    }

    pub(crate) fn with_cancel_token(
        cancel_token: CancellationToken,
        uncommitted: UncommittedSsts,
    ) -> Self {
        Self {
            merger: DefaultSstMerger,
            cancel_token,
            uncommitted: Some(uncommitted),
        }
    }
}

impl<M: SstMerger> DefaultCompactor<M> {
    /// Merges a complete atomic unit. No partial input replacement is returned.
    pub(crate) async fn merge_unit(
        &self,
        context: &CompactionContext,
        unit: &CompactionUnit,
    ) -> Result<MergeOutput> {
        context.warn_missing_index_handlers(unit.inputs.iter());
        let mut context = context.clone();
        // The unit carries the window the picker chose so a remote scheduler can
        // submit it. Local execution, including a fallback after a rejected
        // remote submission, authorizes no write-through: only a remote executor
        // restores the window from its job.
        #[cfg(feature = "enterprise")]
        {
            context.cache_window_start = None;
            context.time_window_size = unit.time_window_size;
        }
        context
            .prepare_index_inputs(
                reusable_index_inputs(&unit.outputs, unit.max_file_size.is_some()),
                &self.cancel_token,
            )
            .await?;
        let mut result = MergeOutput {
            files_to_remove: unit.inputs.iter().map(|f| f.meta_ref().clone()).collect(),
            compaction_time_window: Some(unit.time_window_size),
            ..Default::default()
        };
        // Outputs are merged one at a time; `CompactionUnit::estimated_memory_bytes` reserves
        // only the largest output.
        for output in &unit.outputs {
            if self.cancel_token.is_cancelled() {
                return error::CompactionCancelledSnafu.fail();
            }
            // The merger observes cancellation and drains its writers before returning.
            // Keep awaiting it so cleanup cannot race with a late finalized SST.
            let (files, infos) = self
                .merger
                .merge_single_output(
                    context.clone(),
                    output.clone(),
                    WriteOptions {
                        write_buffer_size: context.engine_config.sst_write_buffer_size,
                        max_file_size: unit.max_file_size,
                        // Narrowed by the decoded sizes of the inputs once their footers are read.
                        row_group_size: context.region_options.row_group_size(),
                        float_field_encoding: context.region_options.float_field_encoding,
                        encode_parallelism: compaction_output_parallelism(
                            &context.region_options,
                            &context.engine_config,
                        ),
                        encode_runtime: EncodeRuntime::Compact,
                    },
                    self.cancel_token.clone(),
                )
                .await?;
            if let Some(uncommitted) = &self.uncommitted {
                uncommitted.track(&infos);
            }
            result.files_to_add.extend(files);
            result.sst_infos.extend(infos);
        }
        if self.cancel_token.is_cancelled() {
            return error::CompactionCancelledSnafu.fail();
        }
        Ok(result)
    }
}

#[async_trait::async_trait]
impl<M: SstMerger> Compactor for DefaultCompactor<M>
where
    M: Clone,
{
    async fn merge_ssts(
        &self,
        compaction_region: &CompactionRegion,
        mut picker_output: PickerOutput,
    ) -> Result<MergeOutput> {
        let internal_parallelism = compaction_region.max_parallelism.max(1);
        let compaction_time_window = picker_output.time_window_size;
        let region_id = compaction_region.region_id;
        let mut context = CompactionContext::try_from(compaction_region)?;
        #[cfg(feature = "enterprise")]
        {
            context.cache_window_start = picker_output.cache_window_start;
            context.time_window_size = picker_output.time_window_size;
        }
        context.warn_missing_index_handlers(
            picker_output
                .outputs
                .iter()
                .flat_map(|output| output.inputs.iter()),
        );
        context
            .prepare_index_inputs(
                reusable_index_inputs(
                    &picker_output.outputs,
                    picker_output.max_file_size.is_some(),
                ),
                &self.cancel_token,
            )
            .await?;

        // Build tasks along with their input file metas so we can track which
        // inputs correspond to each task.
        let mut tasks: Vec<(Vec<FileMeta>, _)> = Vec::with_capacity(picker_output.outputs.len());

        for output in picker_output.outputs.drain(..) {
            let inputs_to_remove: Vec<_> =
                output.inputs.iter().map(|f| f.meta_ref().clone()).collect();
            let write_opts = WriteOptions {
                write_buffer_size: compaction_region.engine_config.sst_write_buffer_size,
                max_file_size: picker_output.max_file_size,
                // Narrowed by the decoded sizes of the inputs once their footers are read.
                row_group_size: compaction_region.region_options.row_group_size(),
                float_field_encoding: compaction_region.region_options.float_field_encoding,
                encode_parallelism: compaction_output_parallelism(
                    &compaction_region.region_options,
                    &compaction_region.engine_config,
                ),
                encode_runtime: EncodeRuntime::Compact,
            };
            let merger = self.merger.clone();
            // An output whose inputs cannot reach the authorized window opens no
            // bypass; one that crosses it keeps the authorization.
            #[cfg(feature = "enterprise")]
            let context = {
                let mut context = context.clone();
                context.cache_window_start = picker_output.cache_window_start.filter(|window| {
                    may_write_into_window(&output.inputs, *window, picker_output.time_window_size)
                });
                context
            };
            #[cfg(not(feature = "enterprise"))]
            let context = context.clone();
            let uncommitted = self.uncommitted.clone();
            let cancellation = self.cancel_token.clone();
            let fut = async move {
                let result = merger
                    .merge_single_output(context, output, write_opts, cancellation)
                    .await;
                if let (Some(uncommitted), Ok((_, infos))) = (&uncommitted, &result) {
                    uncommitted.track(infos);
                }
                result
            };
            tasks.push((inputs_to_remove, fut));
        }

        let hook: Option<RegionHookRef> = compaction_region.plugins.get();
        let mut output_files = Vec::with_capacity(tasks.len());
        let mut all_sst_infos: Vec<SstInfo> = Vec::new();
        let mut compacted_inputs = Vec::with_capacity(
            tasks.iter().map(|(inputs, _)| inputs.len()).sum::<usize>()
                + picker_output.expired_ssts.len(),
        );

        while !tasks.is_empty() && !self.cancel_token.is_cancelled() {
            let mut chunk: Vec<(Vec<FileMeta>, _)> = Vec::with_capacity(internal_parallelism);
            for _ in 0..internal_parallelism {
                if let Some(task) = tasks.pop() {
                    chunk.push(task);
                }
            }
            let mut spawned: Vec<_> = chunk
                .into_iter()
                .map(|(inputs, fut)| {
                    let handle = common_runtime::spawn_compact(fut);
                    (inputs, handle)
                })
                .collect();

            // Each merger cancels cooperatively and owns its incomplete outputs.
            // Join every sibling before returning so writers and cleanup cannot race.
            let mut join_error = None;
            let mut merge_error = None;
            while let Some((inputs, handle)) = spawned.pop() {
                match handle.await {
                    Ok(Ok((files, infos))) => {
                        output_files.extend(files);
                        if hook.is_some() {
                            all_sst_infos.extend(infos);
                        }
                        compacted_inputs.extend(inputs);
                    }
                    Ok(Err(error::Error::CompactionCancelled { .. })) => {}
                    Ok(Err(e)) => {
                        warn!(
                            e; "Failed to merge compaction output for region: {}, inputs: [{}]",
                            region_id,
                            inputs.iter().map(|f| f.file_id.to_string()).join(",")
                        );
                        // Outputs of one plan may share an input SST. Removing that input
                        // while another slice of it failed would drop the failed slice's rows,
                        // so no partial result of this plan may be published.
                        merge_error.get_or_insert(e);
                    }
                    Err(e) => {
                        warn!(
                            "Region {} compaction task join error for inputs: [{}]: {}",
                            region_id,
                            inputs.iter().map(|f| f.file_id.to_string()).join(","),
                            e
                        );
                        // Drain siblings before propagating the first join error.
                        join_error.get_or_insert(e);
                    }
                }
            }
            if let Some(e) = join_error {
                return Err(e).context(error::JoinSnafu);
            }
            if let Some(e) = merge_error {
                // Drop every output collected so far together with the inputs they replaced.
                return Err(e);
            }

            if self.cancel_token.is_cancelled() {
                info!("Compaction merge cancelled for region: {}", region_id);
                break;
            }
        }

        // Include expired SSTs in removals — these don't depend on merge success.
        compacted_inputs.extend(
            picker_output
                .expired_ssts
                .iter()
                .map(|f| f.meta_ref().clone()),
        );

        Ok(MergeOutput {
            files_to_add: output_files,
            files_to_remove: compacted_inputs,
            compaction_time_window: Some(compaction_time_window),
            sst_infos: all_sst_infos,
        })
    }

    async fn update_manifest(
        &self,
        compaction_region: &CompactionRegion,
        merge_output: MergeOutput,
    ) -> Result<(RegionEdit, ManifestVersion)> {
        if let Some(publication) = &compaction_region.remote_publication {
            return publication.publish(compaction_region, merge_output).await;
        }
        CompactionContext::try_from(compaction_region)?
            .update_manifest(merge_output)
            .await
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex, Weak};
    use std::time::Duration;

    use common_error::ext::BoxedError;
    use common_query::json_get::JsonPathSegment;
    use common_time::Timestamp;
    use common_time::range::TimestampRange;
    use datatypes::arrow::record_batch::RecordBatch;
    use object_store::ObjectStore;
    use object_store::layers::mock::{self, MockLayerBuilder};
    use object_store::services::Memory;
    use parquet::arrow::ArrowWriter;
    use store_api::storage::{ColumnId, FileId, RegionId};
    use tokio::sync::{Notify, mpsc, oneshot};
    use tokio::time::timeout;

    use super::{DefaultCompactor, *};
    use crate::compaction::memory_manager::new_compaction_memory_manager;
    use crate::compaction::picker::{Picker, PickerOutput};
    use crate::compaction::window::WindowedCompactionPicker;
    use crate::error::Result;
    use crate::sst::file::{FileHandle, NarthexSamplesMeta};
    use crate::sst::file_purger::NoopFilePurger;
    use crate::sst::index::handler::{
        BuildContext, IndexCreator, IndexKindHandler, IndexKindProvider, PlanEntry, PlannedIndex,
    };
    use crate::sst::index::kind::{ExtensionIndexKind, IndexKind};
    use crate::test_util::scheduler_util::SchedulerEnv;
    use crate::test_util::sst_util::new_record_batch_by_range;

    fn dummy_file_meta() -> FileMeta {
        FileMeta {
            region_id: RegionId::new(1, 1),
            file_id: FileId::random(),
            file_size: 100,
            ..Default::default()
        }
    }

    fn new_file_handle(meta: FileMeta) -> FileHandle {
        FileHandle::new(meta, Arc::new(NoopFilePurger))
    }

    struct PendingCompactionReader {
        started: Arc<Notify>,
    }

    impl mock::oio::Read for PendingCompactionReader {
        async fn open(
            &self,
            _: mock::BytesRange,
        ) -> object_store::Result<(mock::RpRead, Box<dyn mock::oio::ReadStreamDyn>)> {
            self.started.notify_one();
            std::future::pending().await
        }

        async fn read(
            &self,
            _: mock::BytesRange,
        ) -> object_store::Result<(mock::RpRead, object_store::Buffer)> {
            self.started.notify_one();
            std::future::pending().await
        }
    }

    #[rstest::rstest]
    #[case::unit(true)]
    #[case::outputs(false)]
    #[tokio::test]
    async fn test_default_merger_observes_compactor_cancellation(#[case] merge_unit: bool) {
        let mut region = new_test_compaction_region().await;
        let started = Arc::new(Notify::new());
        let signal = started.clone();
        let layer = MockLayerBuilder::default()
            .reader_factory(Arc::new(move |_, _, _| {
                Box::new(PendingCompactionReader {
                    started: signal.clone(),
                })
            }))
            .build()
            .unwrap();
        let store = ObjectStore::new(Memory::default()).unwrap().layer(layer);
        let access = &region.access_layer;
        region.access_layer = Arc::new(AccessLayer::new(
            access.table_dir(),
            access.path_type(),
            store.clone(),
            access.puffin_manager_factory().clone(),
            access.intermediate_manager().clone(),
        ));
        let input = new_file_handle(dummy_file_meta());
        store
            .write(
                &input.file_path(
                    region.access_layer.table_dir(),
                    region.access_layer.path_type(),
                ),
                vec![0; input.meta_ref().file_size as usize],
            )
            .await
            .unwrap();
        let picker_output = PickerOutput {
            cache_window_start: None,
            outputs: vec![CompactionOutput {
                output_level: 1,
                inputs: vec![input],
                filter_deleted: false,
                flushed_sequence: 0,
                output_time_range: None,
                unselected_ranges: None,
            }],
            ..Default::default()
        };
        let compactor = DefaultCompactor::with_merger(DefaultSstMerger);
        let context = CompactionContext::try_from(&region).unwrap();
        let mut merge = Box::pin(async {
            if merge_unit {
                let unit = CompactionUnit::from_picker(picker_output)
                    .unwrap()
                    .pop()
                    .unwrap();
                compactor.merge_unit(&context, &unit).await
            } else {
                compactor.merge_ssts(&region, picker_output).await
            }
        });
        tokio::select! {
            _ = started.notified() => {},
            result = &mut merge => panic!("merge returned before cancellation: {result:?}"),
            _ = tokio::time::sleep(Duration::from_secs(10)) => panic!("merge did not reach the reader"),
        }
        compactor.cancel_token.cancel();
        let result = timeout(Duration::from_secs(10), merge).await.unwrap();
        if merge_unit {
            assert!(matches!(
                result,
                Err(error::Error::CompactionCancelled { .. })
            ));
        } else {
            let result = result.unwrap();
            assert!(result.files_to_add.is_empty());
            assert!(result.files_to_remove.is_empty());
        }
    }

    #[derive(Debug)]
    struct InputReusePlan;

    impl IndexKindHandler for InputReusePlan {
        fn validate(&self, _context: &PlanContext<'_>) -> std::result::Result<(), BoxedError> {
            Ok(())
        }

        fn kinds(&self) -> &[IndexKind] {
            &[IndexKind::Extension(ExtensionIndexKind::Hll)]
        }

        fn plan(
            &self,
            _context: &PlanContext<'_>,
        ) -> std::result::Result<Option<Arc<dyn PlannedIndex>>, BoxedError> {
            Ok(Some(Arc::new(Self)))
        }
    }

    #[async_trait::async_trait]
    impl PlannedIndex for InputReusePlan {
        fn kinds(&self) -> &[IndexKind] {
            IndexKindHandler::kinds(self)
        }

        fn entries(&self) -> &[PlanEntry] {
            &[]
        }

        fn needs_input_reuse(&self) -> bool {
            true
        }

        async fn build(
            &self,
            _context: &BuildContext<'_>,
        ) -> std::result::Result<Option<Box<dyn IndexCreator>>, BoxedError> {
            Ok(None)
        }

        fn is_current(&self, _file: &FileMeta, _context: &PlanContext<'_>) -> bool {
            true
        }
    }

    impl IndexKindProvider for InputReusePlan {
        fn handlers(&self) -> Vec<Arc<dyn IndexKindHandler>> {
            vec![Arc::new(Self)]
        }
    }

    #[rstest::rstest]
    #[case::unit(true)]
    #[case::outputs(false)]
    #[tokio::test]
    async fn test_index_input_probes_observe_cancellation(
        #[case] merge_unit: bool,
        #[values(false, true)] cancelled_before_start: bool,
    ) {
        let mut region = new_test_compaction_region().await;
        region
            .plugins
            .insert::<IndexKindProviderRef>(Arc::new(InputReusePlan));
        let started = Arc::new(Notify::new());
        let probes = Arc::new(AtomicUsize::new(0));
        let signal = started.clone();
        let observed = probes.clone();
        let layer = MockLayerBuilder::default()
            .stat_interceptor(Arc::new(move |_| {
                let signal = signal.clone();
                let observed = observed.clone();
                Box::pin(async move {
                    observed.fetch_add(1, Ordering::Relaxed);
                    signal.notify_one();
                    std::future::pending().await
                })
            }))
            .build()
            .unwrap();
        let store = ObjectStore::new(Memory::default()).unwrap().layer(layer);
        let access = &region.access_layer;
        region.access_layer = Arc::new(AccessLayer::new(
            access.table_dir(),
            access.path_type(),
            store,
            access.puffin_manager_factory().clone(),
            access.intermediate_manager().clone(),
        ));
        let picker_output = PickerOutput {
            cache_window_start: None,
            outputs: vec![CompactionOutput {
                output_level: 1,
                inputs: vec![new_file_handle(dummy_file_meta())],
                filter_deleted: false,
                flushed_sequence: 0,
                output_time_range: None,
                unselected_ranges: None,
            }],
            ..Default::default()
        };
        let compactor = DefaultCompactor::with_merger(DefaultSstMerger);
        let context = CompactionContext::try_from(&region).unwrap();
        let mut merge = Box::pin(async {
            if merge_unit {
                let unit = CompactionUnit::from_picker(picker_output)
                    .unwrap()
                    .pop()
                    .unwrap();
                compactor.merge_unit(&context, &unit).await
            } else {
                compactor.merge_ssts(&region, picker_output).await
            }
        });
        if !cancelled_before_start {
            tokio::select! {
                _ = started.notified() => {},
                result = &mut merge => panic!("merge returned before cancellation: {result:?}"),
                _ = tokio::time::sleep(Duration::from_secs(10)) => panic!("merge did not reach input probes"),
            }
        }
        compactor.cancel_token.cancel();
        let result = timeout(Duration::from_secs(10), merge).await.unwrap();
        assert!(matches!(
            result,
            Err(error::Error::CompactionCancelled { .. })
        ));
        assert_eq!(
            probes.load(Ordering::Relaxed),
            usize::from(!cancelled_before_start)
        );
        assert!(context.existing_index_inputs.is_none());
    }

    #[derive(Debug)]
    struct DuplicateIndexProvider;

    impl IndexKindProvider for DuplicateIndexProvider {
        fn handlers(&self) -> Vec<Arc<dyn IndexKindHandler>> {
            vec![Arc::new(InputReusePlan), Arc::new(InputReusePlan)]
        }
    }

    #[tokio::test]
    async fn test_context_rejects_duplicate_provider_before_merge() {
        let region = new_test_compaction_region().await;
        region
            .plugins
            .insert::<IndexKindProviderRef>(Arc::new(DuplicateIndexProvider));
        assert!(CompactionContext::try_from(&region).is_err());
    }

    #[test]
    fn test_reusable_inputs_exclude_sliced_outputs_and_rollover() {
        let whole = new_file_handle(dummy_file_meta());
        let sliced = new_file_handle(dummy_file_meta());
        let outputs = vec![
            CompactionOutput {
                output_level: 1,
                inputs: vec![whole.clone()],
                filter_deleted: true,
                flushed_sequence: 0,
                output_time_range: None,
                unselected_ranges: None,
            },
            CompactionOutput {
                output_level: 1,
                inputs: vec![sliced],
                filter_deleted: false,
                flushed_sequence: 0,
                output_time_range: TimestampRange::new(
                    Timestamp::new_second(0),
                    Timestamp::new_second(1),
                ),
                unselected_ranges: None,
            },
        ];
        assert_eq!(
            reusable_index_inputs(&outputs, false)
                .map(FileHandle::file_id)
                .collect::<Vec<_>>(),
            vec![whole.file_id()],
        );
        assert_eq!(reusable_index_inputs(&outputs, true).count(), 0);
    }

    #[test]
    fn test_reuse_requires_all_input_partition_scopes_to_match() {
        use datatypes::value::Value;
        use partition::expr::{RestrictedOp, col};

        let scope = PartitionExpr::new(col("tag_0"), RestrictedOp::GtEq, Value::UInt32(10).into());
        let other = PartitionExpr::new(col("tag_0"), RestrictedOp::GtEq, Value::UInt32(20).into());
        for (scopes, expected) in [
            (vec![Some(scope.clone()), Some(scope.clone())], true),
            (vec![Some(scope.clone()), None], false),
            (vec![Some(scope.clone()), Some(other)], false),
        ] {
            let output = CompactionOutput {
                output_level: 1,
                inputs: scopes
                    .into_iter()
                    .map(|partition_expr| {
                        let mut meta = dummy_file_meta();
                        meta.partition_expr = partition_expr.map(Into::into);
                        new_file_handle(meta)
                    })
                    .collect(),
                filter_deleted: true,
                flushed_sequence: 0,
                output_time_range: None,
                unselected_ranges: None,
            };
            assert_eq!(output_matches_partition(&output, Some(&scope)), expected);
            assert!(output_matches_partition(&output, None));
        }
    }

    #[tokio::test]
    async fn test_index_input_preparation_tracks_physical_files() {
        let mut region = new_test_compaction_region().await;
        Arc::make_mut(&mut region.region_metadata).column_metadatas[0]
            .column_schema
            .set_inverted_index(true);
        let mut context = CompactionContext::try_from(&region).unwrap();
        assert!(context.existing_index_inputs.is_none());
        // Builtin plans do not probe physical inputs solely for optional reuse.
        context
            .prepare_index_inputs(std::iter::empty(), &CancellationToken::new())
            .await
            .unwrap();
        assert!(context.existing_index_inputs.is_none());
        let mut registry =
            IndexRegistry::new(Default::default(), Default::default(), Default::default());
        registry.register(Arc::new(InputReusePlan)).unwrap();
        context.index_plan = Arc::new(registry.plan(&PlanContext {
            metadata: &context.region_metadata,
            index_options: &context.version_options.index_options,
            build_type: IndexBuildType::Compact,
            existing_indexes: &[],
        }));
        let present = new_file_handle(dummy_file_meta());
        let missing = new_file_handle(dummy_file_meta());
        let path = crate::sst::location::sst_file_path(
            context.access_layer.table_dir(),
            present.file_id(),
            context.access_layer.path_type(),
        );
        context
            .access_layer
            .object_store()
            .write(&path, vec![1])
            .await
            .unwrap();
        // Duplicate references are checked as one physical input. Only successfully
        // probed files can contribute imported summaries to an output.
        context
            .prepare_index_inputs(
                [&present, &missing, &present].into_iter(),
                &CancellationToken::new(),
            )
            .await
            .unwrap();
        assert_eq!(
            context.existing_index_inputs.as_deref(),
            Some(&HashSet::from([present.file_id()]))
        );
        let prepared = context.clone();
        assert!(Arc::ptr_eq(
            context.existing_index_inputs.as_ref().unwrap(),
            prepared.existing_index_inputs.as_ref().unwrap()
        ));
        assert!(Arc::ptr_eq(&context.index_plan, &prepared.index_plan));
    }

    #[test]
    fn test_effective_target_trust_and_max_sequence() {
        let target = RegionId::new(1, 1);
        let local_trusted = new_file_handle(FileMeta {
            region_id: target,
            sequence: NonZeroU64::new(3),
            preserve_row_sequence: true,
            ..dummy_file_meta()
        });
        let foreign_untrusted_marker = new_file_handle(FileMeta {
            region_id: RegionId::new(1, 2),
            sequence: NonZeroU64::new(9),
            preserve_row_sequence: false,
            ..dummy_file_meta()
        });
        let local_untrusted = new_file_handle(FileMeta {
            region_id: target,
            sequence: NonZeroU64::new(11),
            preserve_row_sequence: false,
            ..dummy_file_meta()
        });
        assert!(local_trusted.is_effective_target_sequence_trusted(target));
        assert!(foreign_untrusted_marker.is_effective_target_sequence_trusted(target));
        assert!(!local_untrusted.is_effective_target_sequence_trusted(target));
        assert_eq!(
            NonZeroU64::new(9),
            known_max_input_sequence(&[local_trusted, foreign_untrusted_marker])
        );
    }

    #[test]
    fn test_known_max_input_sequence() {
        let meta_with = |sequence| FileMeta {
            sequence,
            ..dummy_file_meta()
        };

        let inputs = vec![
            new_file_handle(meta_with(NonZeroU64::new(3))),
            new_file_handle(meta_with(NonZeroU64::new(9))),
            new_file_handle(meta_with(NonZeroU64::new(5))),
        ];
        assert_eq!(NonZeroU64::new(9), known_max_input_sequence(&inputs));

        let inputs = vec![
            new_file_handle(meta_with(NonZeroU64::new(9))),
            new_file_handle(meta_with(None)),
        ];
        assert_eq!(None, known_max_input_sequence(&inputs));

        assert_eq!(None, known_max_input_sequence(&[]));
    }

    /// An output states original row sequences only when every contributing input
    /// does and the writer keeps them; a mixed, foreign, or unproved merge proves
    /// nothing even though the encoder retains the input numbers.
    #[test]
    fn test_output_row_sequence_provenance_requires_every_input() {
        let region_id = RegionId::new(1, 1);
        let proved_input = |region_id: RegionId| {
            let file_id = FileId::random();
            new_file_handle(FileMeta {
                region_id,
                file_id,
                row_sequence_provenance: Some(RowSequenceProvenance::Original),
                ..dummy_file_meta()
            })
        };
        let unproved_input = new_file_handle(FileMeta {
            region_id,
            file_id: FileId::random(),
            preserve_row_sequence: true,
            ..dummy_file_meta()
        });

        let proved = output_row_sequence_provenance(
            region_id,
            &[proved_input(region_id), proved_input(region_id)],
            &FileFormat::Parquet,
        );
        assert_eq!(Some(RowSequenceProvenance::Original), proved);
        assert_eq!(
            None,
            output_row_sequence_provenance(
                region_id,
                &[proved_input(region_id), unproved_input],
                &FileFormat::Parquet
            )
        );
        assert_eq!(
            None,
            output_row_sequence_provenance(
                region_id,
                &[proved_input(region_id), proved_input(RegionId::new(1, 2))],
                &FileFormat::Parquet
            )
        );
        // A non-Parquet output states nothing even when every input is proved.
        assert_eq!(
            None,
            output_row_sequence_provenance(
                region_id,
                &[proved_input(region_id)],
                &FileFormat::NarthexSamples(Box::new(NarthexSamplesMeta {
                    parts: Default::default(),
                }))
            )
        );
    }

    #[tokio::test]
    async fn test_output_sequence_metadata_preserves_trust_and_unknown_bounds() {
        let mut region = new_test_compaction_region().await;
        let local = region.region_id;
        let foreign = RegionId::new(1, 2);
        let file = |region_id, sequence: Option<u64>, preserve_row_sequence| {
            new_file_handle(FileMeta {
                region_id,
                sequence: sequence.and_then(NonZeroU64::new),
                preserve_row_sequence,
                ..dummy_file_meta()
            })
        };
        // Bounds are independent of row trust: known, mixed trust, unknown in
        // either sequence domain, empty inputs, and the largest possible bound.
        let cases = [
            (
                vec![file(local, Some(3), true), file(foreign, Some(9), false)],
                Some(9),
                true,
            ),
            (
                vec![file(local, Some(3), true), file(local, Some(6), false)],
                Some(6),
                false,
            ),
            (
                vec![file(foreign, Some(9), false), file(foreign, Some(11), true)],
                Some(11),
                true,
            ),
            (
                vec![file(local, Some(3), true), file(local, None, true)],
                None,
                true,
            ),
            (
                vec![file(local, None, false), file(local, Some(6), true)],
                None,
                false,
            ),
            (
                vec![file(local, Some(3), true), file(foreign, None, true)],
                None,
                false,
            ),
            (vec![], None, true),
            (
                vec![file(local, Some(u64::MAX), false)],
                Some(u64::MAX),
                false,
            ),
        ];
        for committed_sequence in [100, 101] {
            region
                .manifest_ctx
                .manifest_manager
                .write()
                .await
                .update(
                    RegionMetaActionList::with_action(RegionMetaAction::Edit(RegionEdit {
                        committed_sequence: Some(committed_sequence),
                        files_to_add: vec![],
                        files_to_remove: vec![],
                        timestamp_ms: None,
                        compaction_time_window: None,
                        flushed_entry_id: None,
                        flushed_sequence: None,
                        ..Default::default()
                    })),
                    false,
                )
                .await
                .unwrap();
            for preserve in [false, true] {
                region.region_options.preserve_row_sequence = preserve;
                for (inputs, known_bound, inputs_trusted) in &cases {
                    let metadata = output_sequence_metadata(
                        &CompactionContext::try_from(&region).unwrap(),
                        inputs,
                    );
                    let trusted = preserve && *inputs_trusted;
                    assert_eq!(trusted, metadata.exact_sequence_trusted);
                    assert_eq!(
                        known_bound.and_then(NonZeroU64::new),
                        metadata.file_sequence
                    );
                }
            }
        }
    }

    /// Independent outputs must be safe in either visibility order, including when
    /// only one output succeeds. Merely committing both outputs together is not a
    /// substitute for preserving version order across their separate merge streams.
    #[rstest::rstest]
    #[case(true)]
    #[case(false)]
    #[tokio::test]
    async fn test_independent_outputs_preserve_delete_in_every_visibility_state(
        #[case] flat_format: bool,
        #[values(false, true)] unknown_put_bound: bool,
    ) {
        use datatypes::arrow::array::AsArray;
        use datatypes::arrow::datatypes::TimestampMillisecondType;
        use store_api::region_engine::RegionEngine;
        use store_api::region_request::RegionRequest;

        use crate::compaction::CompactionOutput;
        use crate::compaction::compactor::{CompactionRegion, Compactor, DefaultCompactor};
        use crate::compaction::picker::PickerOutput;
        use crate::compaction::reader::CompactionSstReaderBuilder;
        use crate::engine::compaction_test::{delete_and_flush, put_and_flush};
        use crate::region::options::MergeMode;
        use crate::sst::file::FileHandle;
        use crate::sst::file_purger::NoopFilePurger;
        use crate::test_util::{CreateRequestBuilder, TestEnv, rows_schema};

        let mut env = TestEnv::new().await;
        let region_id = RegionId::new(1, 1);
        let config = MitoConfig {
            default_flat_format: flat_format,
            min_compaction_interval: Duration::from_secs(3600),
            ..Default::default()
        };
        let engine = env.create_engine(config).await;
        let request = CreateRequestBuilder::new().build();
        let columns = rows_schema(&request);
        engine
            .handle_request(region_id, RegionRequest::Create(request))
            .await
            .unwrap();
        put_and_flush(&engine, region_id, &columns, 0..1).await;
        delete_and_flush(&engine, region_id, &columns, 0..1).await;
        put_and_flush(&engine, region_id, &columns, 10..11).await;
        let region = engine.get_region(region_id).unwrap();
        let version = region.version();
        let mut files: Vec<_> = version
            .ssts
            .levels()
            .iter()
            .flat_map(|level| level.files())
            .cloned()
            .collect();
        assert_eq!(3, files.len());
        files.sort_unstable_by_key(|file| file.meta_ref().sequence);
        if unknown_put_bound {
            // Model a legacy SST whose physical rows are readable but whose
            // file-level boundary is unknown. Merging cannot invent that bound.
            let mut meta = files[0].meta_ref().clone();
            meta.sequence = None;
            files[0] = FileHandle::new(meta, Arc::new(NoopFilePurger));
        }
        let compaction_region = CompactionRegion {
            base: CompactionRegionBase {
                region_id,
                region_options: version.options.clone(),
                engine_config: Arc::new(MitoConfig {
                    default_flat_format: flat_format,
                    ..Default::default()
                }),
                region_metadata: version.metadata.clone(),
                access_layer: region.access_layer.clone(),
                manifest_ctx: region.manifest_ctx.clone(),
                plugins: common_base::Plugins::new(),
            },
            cache_manager: engine.cache_manager(),
            current_version: version.into(),
            file_purger: None,
            ttl: None,
            remote_publication: None,
            max_parallelism: 2,
        };
        let puts = vec![files[0].clone(), files[2].clone()];
        let deletes = vec![files[1].clone()];
        let picker_output = PickerOutput {
            cache_window_start: None,
            outputs: [puts.clone(), deletes.clone()]
                .into_iter()
                .map(|inputs| CompactionOutput {
                    output_level: 1,
                    inputs,
                    filter_deleted: false,
                    flushed_sequence: 0,
                    output_time_range: None,
                    unselected_ranges: None,
                })
                .collect(),
            expired_ssts: vec![],
            time_window_size: 3600,
            max_file_size: None,
        };
        let merged = DefaultCompactor::with_merger(DefaultSstMerger)
            .merge_ssts(&compaction_region, picker_output)
            .await
            .unwrap();
        assert_eq!(2, merged.files_to_add.len());
        let outputs: Vec<_> = merged
            .files_to_add
            .into_iter()
            .map(|meta| FileHandle::new(meta, Arc::new(NoopFilePurger)))
            .collect();
        let put_output = outputs
            .iter()
            .find(|file| file.meta_ref().num_rows == 2)
            .unwrap();
        let delete_output = outputs
            .iter()
            .find(|file| file.meta_ref().num_rows == 1)
            .unwrap();
        assert_eq!(
            if unknown_put_bound {
                None
            } else {
                NonZeroU64::new(3)
            },
            put_output.meta_ref().sequence,
        );
        assert_eq!(NonZeroU64::new(2), delete_output.meta_ref().sequence);
        assert!(
            outputs
                .iter()
                .all(|file| !file.meta_ref().preserve_row_sequence)
        );

        // Cover the original snapshot, each partial success/cancellation state,
        // and both completed outputs using real persisted SSTs and merge readers.
        for (put_done, delete_done) in [(false, false), (true, false), (false, true), (true, true)]
        {
            let mut visible = if put_done {
                vec![put_output.clone()]
            } else {
                puts.clone()
            };
            visible.extend(if delete_done {
                vec![delete_output.clone()]
            } else {
                deletes.clone()
            });
            let mut reader = CompactionSstReaderBuilder {
                #[cfg(feature = "enterprise")]
                remote_read: None,
                narthex_format: false,
                metadata: compaction_region.region_metadata.clone(),
                sst_layer: region.access_layer.clone(),
                cache: engine.cache_manager(),
                inputs: &visible,
                append_mode: false,
                filter_deleted: true,
                time_range: None,
                merge_mode: MergeMode::LastRow,
                read_parallelism: 1,
                ignore_file_not_found: false,
            }
            .build_flat_sst_reader()
            .await
            .unwrap();
            let mut timestamps = Vec::new();
            while let Some(batch) = reader.next_batch().await.unwrap() {
                timestamps.extend(
                    batch
                        .column_by_name("ts")
                        .unwrap()
                        .as_primitive::<TimestampMillisecondType>()
                        .values()
                        .iter()
                        .copied(),
                );
            }
            assert_eq!(
                vec![10_000],
                timestamps,
                "put_done={put_done}, delete_done={delete_done}"
            );
        }
    }

    #[rstest::rstest]
    #[case::primary_key(false)]
    #[case::flat(true)]
    #[tokio::test]
    async fn test_compaction_fails_on_missing_input(#[case] flat_format: bool) {
        use store_api::region_engine::RegionEngine;
        use store_api::region_request::RegionRequest;

        use crate::engine::compaction_test::put_and_flush;
        use crate::test_util::{CreateRequestBuilder, TestEnv, rows_schema};

        let mut env = TestEnv::new().await;
        let config = MitoConfig {
            default_flat_format: flat_format,
            min_compaction_interval: Duration::from_secs(3600),
            ..Default::default()
        };
        let engine = env.create_engine(config.clone()).await;
        let region_id = RegionId::new(1, 1);
        let request = CreateRequestBuilder::new().build();
        let columns = rows_schema(&request);
        engine
            .handle_request(region_id, RegionRequest::Create(request))
            .await
            .unwrap();
        // Nine files cross the eight-footer concurrency limit.
        for file in 0..9 {
            put_and_flush(&engine, region_id, &columns, file * 2..file * 2 + 2).await;
        }
        let region = engine.get_region(region_id).unwrap();
        let version = region.version();
        let mut inputs: Vec<_> = version.ssts.levels()[0].files().cloned().collect();
        assert_eq!(9, inputs.len());
        inputs.sort_unstable_by_key(|file| file.meta_ref().sequence);
        let missing = inputs[4].clone();
        let output = CompactionOutput {
            output_level: 1,
            inputs,
            filter_deleted: true,
            flushed_sequence: 0,
            output_time_range: None,
            unselected_ranges: None,
        };
        // Delete after selecting the inputs; a fresh cache avoids hiding the missing
        // footer behind the metadata populated by flush.
        let context = CompactionContext {
            region_id,
            region_options: version.options.clone(),
            version_options: version.options.clone(),
            engine_config: Arc::new(config),
            region_metadata: version.metadata.clone(),
            cache_manager: Arc::new(
                CacheManager::builder()
                    .sst_meta_cache_size(1024 * 1024)
                    .build(),
            ),
            access_layer: region.access_layer.clone(),
            manifest_ctx: region.manifest_ctx.clone(),
            plugins: Plugins::new(),
            index_plan: Arc::default(),
            index_registry: Arc::new(IndexRegistry::new(
                Default::default(),
                Default::default(),
                Default::default(),
            )),
            existing_index_inputs: None,
            narthex: false,
            #[cfg(feature = "enterprise")]
            cache_window_start: None,
            #[cfg(feature = "enterprise")]
            time_window_size: 0,
        };
        region
            .access_layer
            .object_store()
            .delete(&missing.file_path(
                region.access_layer.table_dir(),
                region.access_layer.path_type(),
            ))
            .await
            .unwrap();
        // The merge must fail instead of skipping the unreadable input. Its caller publishes an
        // edit that removes every input, so a skipped input would lose its rows permanently.
        let err = DefaultSstMerger
            .merge_single_output(
                context,
                output,
                WriteOptions::default(),
                CancellationToken::new(),
            )
            .await
            .expect_err("a missing input must fail the merge");
        assert!(err.is_object_not_found(), "{err:?}");
    }

    /// An [`SstMerger`] that returns pre-configured results per call index.
    ///
    /// Call 0 gets `results[0]`, call 1 gets `results[1]`, etc.
    #[derive(Clone)]
    struct MockMerger {
        results: Arc<Mutex<Vec<Result<Vec<FileMeta>>>>>,
        call_idx: Arc<AtomicUsize>,
    }

    impl MockMerger {
        fn new(results: Vec<Result<Vec<FileMeta>>>) -> Self {
            Self {
                results: Arc::new(Mutex::new(results)),
                call_idx: Arc::new(AtomicUsize::new(0)),
            }
        }
    }

    #[async_trait::async_trait]
    impl SstMerger for MockMerger {
        async fn merge_single_output(
            &self,
            _context: CompactionContext,
            _output: CompactionOutput,
            _write_opts: WriteOptions,
            _cancellation: CancellationToken,
        ) -> Result<(Vec<FileMeta>, Vec<SstInfo>)> {
            let idx = self.call_idx.fetch_add(1, Ordering::SeqCst);
            match self.results.lock().unwrap().get(idx) {
                Some(Ok(files)) => Ok((files.clone(), Vec::new())),
                Some(Err(_)) => error::InvalidMetaSnafu {
                    reason: format!("simulated failure at index {idx}"),
                }
                .fail(),
                None => panic!("MockMerger: no result configured for call index {idx}"),
            }
        }
    }

    #[tokio::test]
    async fn test_compaction_unit_group_failure_is_atomic() {
        let context = CompactionContext::try_from(&new_test_compaction_region().await).unwrap();
        let input = new_file_handle(dummy_file_meta());
        let unit = CompactionUnit::from_picker(PickerOutput {
            cache_window_start: None,
            outputs: (0..2)
                .map(|_| CompactionOutput {
                    output_level: 1,
                    inputs: vec![input.clone()],
                    filter_deleted: false,
                    flushed_sequence: 0,
                    output_time_range: None,
                    unselected_ranges: None,
                })
                .collect(),
            ..Default::default()
        })
        .unwrap()
        .pop()
        .unwrap();
        for fail_second in [false, true] {
            let second = if fail_second {
                error::InvalidMetaSnafu {
                    reason: "second output failed",
                }
                .fail()
            } else {
                Ok(vec![dummy_file_meta(), dummy_file_meta()])
            };
            let compactor =
                DefaultCompactor::with_merger(MockMerger::new(vec![Ok(Vec::new()), second]));
            let result = compactor.merge_unit(&context, &unit).await;
            if fail_second {
                assert!(
                    result.is_err(),
                    "cannot publish a successful subset of a dependency group"
                );
            } else {
                let result = result.unwrap();
                assert_eq!(2, result.files_to_add.len());
                assert_eq!(
                    vec![input.meta_ref().file_id],
                    result
                        .files_to_remove
                        .iter()
                        .map(|f| f.file_id)
                        .collect::<Vec<_>>()
                );
            }
        }
    }

    /// Records the write authorization of every output it is asked to merge.
    #[cfg(feature = "enterprise")]
    #[derive(Clone, Default)]
    struct RecordingAuthorizationMerger {
        seen: Arc<Mutex<Vec<Option<i64>>>>,
    }

    #[cfg(feature = "enterprise")]
    #[async_trait::async_trait]
    impl SstMerger for RecordingAuthorizationMerger {
        async fn merge_single_output(
            &self,
            context: CompactionContext,
            _output: CompactionOutput,
            _write_opts: WriteOptions,
            _cancellation: CancellationToken,
        ) -> Result<(Vec<FileMeta>, Vec<SstInfo>)> {
            self.seen.lock().unwrap().push(context.cache_window_start);
            Ok((vec![dummy_file_meta()], Vec::new()))
        }
    }

    #[cfg(feature = "enterprise")]
    #[tokio::test]
    async fn test_local_unit_execution_authorizes_no_write_through() {
        // A picker sets the window for the remote scheduler. Executing the same
        // unit locally, which includes a fallback after a rejected submission,
        // must not inherit that authorization.
        let context = CompactionContext::try_from(&new_test_compaction_region().await).unwrap();
        let unit = CompactionUnit {
            inputs: vec![new_file_handle(dummy_file_meta())],
            outputs: vec![CompactionOutput {
                output_level: 1,
                inputs: vec![new_file_handle(dummy_file_meta())],
                filter_deleted: false,
                flushed_sequence: 0,
                output_time_range: None,
                unselected_ranges: None,
            }],
            time_window_size: 3600,
            cache_window_start: Some(3600),
            max_file_size: None,
        };
        let merger = RecordingAuthorizationMerger::default();
        let seen = merger.seen.clone();
        DefaultCompactor::with_merger(merger)
            .merge_unit(&context, &unit)
            .await
            .unwrap();

        assert_eq!(vec![None], *seen.lock().unwrap());
    }

    #[tokio::test]
    async fn test_missing_index_handler_does_not_block_builtin_compaction() {
        use api::v1::SemanticType;
        use datatypes::prelude::ConcreteDataType;
        use datatypes::schema::{
            ColumnSchema, FulltextOptions, SkippingIndexOptions, SkippingIndexType,
        };
        use store_api::metadata::{ColumnMetadata, RegionMetadataBuilder};

        use crate::sst::file::{ColumnIndexMetadata, IndexType};

        #[derive(Debug, PartialEq, Eq)]
        enum RequiredBy {
            None,
            Schema,
            File,
            Column,
        }
        for required_by in [
            RequiredBy::None,
            RequiredBy::Schema,
            RequiredBy::File,
            RequiredBy::Column,
        ] {
            let mut region = new_test_compaction_region().await;
            Arc::make_mut(&mut region.region_metadata).column_metadatas[0]
                .column_schema
                .set_inverted_index(true);
            let mut metadata =
                RegionMetadataBuilder::from_existing((*region.region_metadata).clone());
            metadata.push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new("text", ConcreteDataType::string_datatype(), true)
                    .with_fulltext_options(FulltextOptions {
                        enable: true,
                        ..Default::default()
                    })
                    .unwrap()
                    .with_skipping_options(SkippingIndexOptions::new_unchecked(
                        42,
                        0.01,
                        SkippingIndexType::BloomFilter,
                    ))
                    .unwrap(),
                semantic_type: SemanticType::Field,
                column_id: 5,
            });
            region.region_metadata = Arc::new(metadata.build().unwrap());
            let mut input = dummy_file_meta();
            match required_by {
                RequiredBy::Schema => {
                    Arc::make_mut(&mut region.region_metadata).column_metadatas[0]
                        .column_schema
                        .mut_metadata()
                        .insert(
                            datatypes::schema::HLL_KEY.into(),
                            r#"{"precision":10}"#.into(),
                        );
                }
                RequiredBy::File => input.available_indexes.push(IndexType::HllIndex),
                RequiredBy::Column => input.indexes.push(ColumnIndexMetadata {
                    column_id: 0,
                    created_indexes: [IndexType::HllIndex].into_iter().collect(),
                    ..Default::default()
                }),
                _ => {}
            }
            let context = CompactionContext::try_from(&region).unwrap();
            assert_eq!(
                context
                    .index_plan
                    .planned()
                    .iter()
                    .flat_map(|plan| plan.kinds().iter().copied())
                    .collect::<Vec<_>>(),
                [IndexKind::Inverted, IndexKind::Fulltext, IndexKind::Bloom]
            );
            let output = PickerOutput {
                cache_window_start: None,
                outputs: vec![CompactionOutput {
                    output_level: 1,
                    inputs: vec![new_file_handle(input)],
                    filter_deleted: false,
                    flushed_sequence: 0,
                    output_time_range: None,
                    unselected_ranges: None,
                }],
                ..Default::default()
            };
            for local in [false, true] {
                let merger = MockMerger::new(vec![Ok(Vec::new())]);
                let calls = merger.call_idx.clone();
                let compactor = DefaultCompactor::with_merger(merger);
                let result = if local {
                    let context = CompactionContext::try_from(&region).unwrap();
                    let unit = CompactionUnit::from_picker(output.clone())
                        .unwrap()
                        .pop()
                        .unwrap();
                    compactor.merge_unit(&context, &unit).await
                } else {
                    compactor.merge_ssts(&region, output.clone()).await
                };
                assert!(result.is_ok(), "{required_by:?}, local={local}: {result:?}");
                assert_eq!(calls.load(Ordering::SeqCst), 1);
            }
        }
    }

    /// Outputs of one plan may share an input SST, so a single failed merge must not let the
    /// succeeded siblings publish: their edit removes inputs whose remaining rows were never
    /// rewritten.
    #[tokio::test]
    async fn test_any_output_failure_fails_the_whole_plan() {
        common_telemetry::init_default_ut_logging();

        let compaction_region = new_test_compaction_region().await;

        // Prepare 3 compaction outputs: output 0 and 2 succeed, output 1 fails.
        let input_meta_0 = dummy_file_meta();
        let input_meta_1 = dummy_file_meta();
        let input_meta_2 = dummy_file_meta();

        let output_meta_0 = vec![dummy_file_meta()];
        let output_meta_2 = vec![dummy_file_meta(), dummy_file_meta()];

        let merger = MockMerger::new(vec![
            Ok(output_meta_0.clone()),
            Err(error::InvalidMetaSnafu {
                reason: "boom".to_string(),
            }
            .build()),
            Ok(output_meta_2.clone()),
        ]);
        let compactor = DefaultCompactor::with_merger(merger);

        let picker_output = PickerOutput {
            cache_window_start: None,
            outputs: vec![
                CompactionOutput {
                    output_level: 1,
                    inputs: vec![new_file_handle(input_meta_0.clone())],
                    filter_deleted: false,
                    flushed_sequence: 0,
                    output_time_range: None,
                    unselected_ranges: None,
                },
                CompactionOutput {
                    output_level: 1,
                    inputs: vec![new_file_handle(input_meta_1.clone())],
                    filter_deleted: false,
                    flushed_sequence: 0,
                    output_time_range: None,
                    unselected_ranges: None,
                },
                CompactionOutput {
                    output_level: 1,
                    inputs: vec![new_file_handle(input_meta_2.clone())],
                    filter_deleted: false,
                    flushed_sequence: 0,
                    output_time_range: None,
                    unselected_ranges: None,
                },
            ],
            expired_ssts: vec![],
            time_window_size: 3600,
            max_file_size: None,
        };

        let err = compactor
            .merge_ssts(&compaction_region, picker_output)
            .await
            .expect_err("a failed output must fail the plan");
        assert!(matches!(err, error::Error::InvalidMeta { .. }), "{err:?}");
    }

    #[tokio::test]
    async fn test_all_outputs_succeed() {
        common_telemetry::init_default_ut_logging();

        let compaction_region = new_test_compaction_region().await;
        let input_meta = dummy_file_meta();
        let output_meta = vec![dummy_file_meta()];

        let merger = MockMerger::new(vec![Ok(output_meta.clone())]);
        let compactor = DefaultCompactor::with_merger(merger);

        let picker_output = PickerOutput {
            cache_window_start: None,
            outputs: vec![CompactionOutput {
                output_level: 1,
                inputs: vec![new_file_handle(input_meta.clone())],
                filter_deleted: false,
                flushed_sequence: 0,
                output_time_range: None,
                unselected_ranges: None,
            }],
            expired_ssts: vec![],
            time_window_size: 3600,
            max_file_size: None,
        };

        let merge_output = compactor
            .merge_ssts(&compaction_region, picker_output)
            .await
            .unwrap();

        assert_eq!(merge_output.files_to_add.len(), 1);
        assert_eq!(merge_output.files_to_add[0].file_id, output_meta[0].file_id);
        assert_eq!(merge_output.files_to_remove.len(), 1);
        assert_eq!(merge_output.files_to_remove[0].file_id, input_meta.file_id);
    }

    /// Local compaction expires SSTs through a separate unit, so a failed merge no longer
    /// authorizes publishing anything. The whole-plan path must stay all-or-nothing: an
    /// expiration-only edit from a failed plan would otherwise be published by callers that
    /// trust any successful `merge_ssts` result.
    #[tokio::test]
    async fn test_failed_merge_publishes_nothing() {
        common_telemetry::init_default_ut_logging();

        let compaction_region = new_test_compaction_region().await;
        let input_meta = dummy_file_meta();
        let expired_meta = dummy_file_meta();

        let merger = MockMerger::new(vec![Err(error::InvalidMetaSnafu {
            reason: "fail".to_string(),
        }
        .build())]);
        let compactor = DefaultCompactor::with_merger(merger);

        let picker_output = PickerOutput {
            cache_window_start: None,
            outputs: vec![CompactionOutput {
                output_level: 1,
                inputs: vec![new_file_handle(input_meta.clone())],
                filter_deleted: false,
                flushed_sequence: 0,
                output_time_range: None,
                unselected_ranges: None,
            }],
            expired_ssts: vec![new_file_handle(expired_meta.clone())],
            time_window_size: 3600,
            max_file_size: None,
        };

        let err = compactor
            .merge_ssts(&compaction_region, picker_output)
            .await
            .expect_err("a failed merge must not publish an edit");
        assert!(matches!(err, error::Error::InvalidMeta { .. }), "{err:?}");
    }

    #[derive(Debug)]
    struct PendingEncoding {
        input_id: FileId,
        output_id: FileId,
        batch: Weak<RecordBatch>,
        release: oneshot::Sender<()>,
    }

    /// A merger with real blocking Parquet encoding and deterministic lifetime gates.
    #[derive(Clone)]
    struct GatedEncodingMerger {
        started: mpsc::UnboundedSender<PendingEncoding>,
        panic_input: Option<FileId>,
    }

    #[async_trait::async_trait]
    impl SstMerger for GatedEncodingMerger {
        async fn merge_single_output(
            &self,
            _context: CompactionContext,
            output: CompactionOutput,
            _write_opts: WriteOptions,
            _cancellation: CancellationToken,
        ) -> Result<(Vec<FileMeta>, Vec<SstInfo>)> {
            let input_id = output.inputs[0].meta_ref().file_id;
            let mut file = dummy_file_meta();
            let batch = Arc::new(new_record_batch_by_range(&["a", "b"], 0, 4));
            let (release, wait) = oneshot::channel();
            let pending = PendingEncoding {
                input_id,
                output_id: file.file_id,
                batch: Arc::downgrade(&batch),
                release,
            };
            let started = self.started.clone();
            file.file_size = common_runtime::spawn_blocking_compact(move || {
                started.send(pending).unwrap();
                wait.blocking_recv().unwrap();
                let mut bytes = Vec::new();
                let mut writer = ArrowWriter::try_new(&mut bytes, batch.schema(), None)?;
                writer.write(&batch)?;
                writer.close()?;
                Ok::<_, parquet::errors::ParquetError>(bytes.len() as u64)
            })
            .await
            .context(error::JoinSnafu)?
            .context(error::WriteParquetSnafu)?;
            if self.panic_input == Some(input_id) {
                panic!("merge task panicked");
            }
            Ok((vec![file], Vec::new()))
        }
    }

    #[rstest::rstest]
    #[case::successful_outputs(false)]
    #[case::join_error(true)]
    #[tokio::test]
    async fn test_merge_ssts_cancellation_waits_for_encoders(#[case] panic_merge: bool) {
        let mut region = new_test_compaction_region().await;
        region.max_parallelism = 2;
        region.region_options.compaction_output_parallelism = Some(2);
        let inputs: Vec<_> = (0..3).map(|_| dummy_file_meta()).collect();
        let picker_output = PickerOutput {
            cache_window_start: None,
            outputs: inputs
                .iter()
                .map(|input| CompactionOutput {
                    output_level: 1,
                    inputs: vec![new_file_handle(input.clone())],
                    filter_deleted: false,
                    flushed_sequence: 0,
                    output_time_range: None,
                    unselected_ranges: None,
                })
                .collect(),
            ..Default::default()
        };
        let cancel_token = CancellationToken::new();
        let (started_tx, mut started_rx) = mpsc::unbounded_channel();
        let compactor = DefaultCompactor {
            merger: GatedEncodingMerger {
                started: started_tx,
                // Outputs are popped from the back, then joined in reverse order.
                panic_input: panic_merge.then_some(inputs[1].file_id),
            },
            cancel_token: cancel_token.clone(),
            uncommitted: None,
        };
        let memory = new_compaction_memory_manager(1024 * 1024);
        let budget = memory.try_acquire(memory.limit_bytes()).unwrap();
        let mut merge = Box::pin(async {
            let _budget = budget;
            compactor.merge_ssts(&region, picker_output).await
        });
        assert!(futures::poll!(merge.as_mut()).is_pending());
        let mut encoders = Vec::new();
        for _ in 0..2 {
            encoders.push(
                timeout(Duration::from_secs(10), started_rx.recv())
                    .await
                    .unwrap()
                    .unwrap(),
            );
        }
        cancel_token.cancel();
        assert!(futures::poll!(merge.as_mut()).is_pending());
        assert!(memory.try_acquire(memory.limit_bytes()).is_none());
        assert!(
            encoders
                .iter()
                .all(|encoder| encoder.batch.upgrade().is_some())
        );
        let retained_batches: Vec<_> = encoders
            .iter()
            .map(|encoder| encoder.batch.clone())
            .collect();
        let mut expected_inputs: Vec<_> = encoders.iter().map(|encoder| encoder.input_id).collect();
        let mut expected_outputs: Vec<_> =
            encoders.iter().map(|encoder| encoder.output_id).collect();
        for encoder in encoders {
            encoder.release.send(()).unwrap();
        }
        let result = timeout(Duration::from_secs(10), merge).await.unwrap();
        assert!(
            retained_batches
                .iter()
                .all(|batch| batch.upgrade().is_none())
        );
        assert!(memory.try_acquire(memory.limit_bytes()).is_some());
        assert!(
            started_rx.try_recv().is_err(),
            "cancelled work must not start another output"
        );
        if panic_merge {
            assert!(matches!(result, Err(error::Error::Join { error, .. }) if error.is_panic()));
        } else {
            let merged = result.unwrap();
            let mut removed: Vec<_> = merged
                .files_to_remove
                .iter()
                .map(|file| file.file_id)
                .collect();
            let mut added: Vec<_> = merged
                .files_to_add
                .iter()
                .map(|file| file.file_id)
                .collect();
            for ids in [
                &mut removed,
                &mut added,
                &mut expected_inputs,
                &mut expected_outputs,
            ] {
                ids.sort_by(|a, b| a.as_bytes().cmp(b.as_bytes()));
            }
            assert_eq!(expected_inputs, removed);
            assert_eq!(expected_outputs, added);
            assert!(merged.files_to_add.iter().all(|file| file.file_size > 0));
        }
    }

    /// Returns a flat batch of `rows` rows holding `key` in the JSON2 remainder of every row.
    ///
    /// `settings` with a type hint for `key` writes the key into an explicit column instead.
    fn json2_flat_batch(
        metadata: &RegionMetadataRef,
        key: &str,
        settings: datatypes::json::JsonSettings,
        first_ts: i64,
        rows: usize,
    ) -> RecordBatch {
        use api::v1::OpType;
        use datatypes::arrow::array::{
            ArrayRef, BinaryDictionaryBuilder, Int64Array, StructArray, TimestampMillisecondArray,
            UInt8Array, UInt64Array,
        };
        use datatypes::arrow::datatypes::{DataType, Field, UInt32Type};
        use datatypes::extension::json::Json2ExtensionType;
        use datatypes::vectors::json::array::JsonArray;

        use crate::sst::{FlatSchemaOptions, to_flat_sst_arrow_schema};

        let values: ArrayRef = Arc::new(Int64Array::from_iter_values(0..rows as i64));
        let root = StructArray::from(vec![(
            Arc::new(Field::new(key, DataType::Int64, true)),
            values,
        )]);
        let legacy: ArrayRef = Arc::new(root);
        let field = Field::new("j", legacy.data_type().clone(), true)
            .with_extension_type(Json2ExtensionType::default());
        let physical = JsonArray::from(&legacy)
            .rewrite_to_v2(&field, &settings, &settings)
            .unwrap();
        let mut options = FlatSchemaOptions::default();
        options
            .concretized_json_types
            .insert("j".to_string(), physical.data_type().clone());
        let mut keys = BinaryDictionaryBuilder::<UInt32Type>::new();
        for _ in 0..rows {
            keys.append(b"series").unwrap();
        }
        RecordBatch::try_new(
            to_flat_sst_arrow_schema(metadata, &options),
            vec![
                physical,
                Arc::new(TimestampMillisecondArray::from_iter_values(
                    first_ts..first_ts + rows as i64,
                )),
                Arc::new(keys.finish()),
                Arc::new(UInt64Array::from_value(1, rows)),
                Arc::new(UInt8Array::from_value(OpType::Put as u8, rows)),
            ],
        )
        .unwrap()
    }

    /// Writes one append-mode input per entry and returns the region holding them at level 0.
    ///
    /// Every input holds `rows` contiguous rows of one JSON2 column, with the key of its entry
    /// either in the remainder or, with a type hint, in an explicit column.
    async fn json2_append_region(
        inputs: Vec<(&str, Option<datatypes::json::JsonSettings>)>,
        rows: usize,
    ) -> (SchedulerEnv, CompactionRegion) {
        use crate::access_layer::SstWriteRequest;
        use crate::cache::CacheManager;
        use crate::region::options::{CompactionOptions, TwcsOptions};
        use crate::sst::FormatType;
        use crate::test_util::sst_util::new_json2_record_batch;

        let env = SchedulerEnv::new().await;
        let (metadata, _) = new_json2_record_batch().unwrap();
        let metadata: RegionMetadataRef = metadata;
        let cache = Arc::new(CacheManager::builder().build());
        let write_options = WriteOptions {
            row_group_size: 100 * 1024,
            ..Default::default()
        };
        let mut files = Vec::with_capacity(inputs.len());
        for (index, (key, settings)) in inputs.into_iter().enumerate() {
            // No automatic expansion keeps every path of an input in its remainder, which is the
            // layout the merge writes when no path is shared by every input.
            let settings = settings.unwrap_or_else(|| {
                datatypes::json::JsonSettings::try_new(Vec::new(), Some(0)).unwrap()
            });
            let batch =
                json2_flat_batch(&metadata, key, settings, index as i64 * rows as i64, rows);
            let infos = env
                .access_layer
                .write_sst(
                    SstWriteRequest {
                        index_build_inputs: None,
                        op_type: OperationType::Flush,
                        metadata: metadata.clone(),
                        source: crate::test_util::sst_util::new_flat_source_from_record_batches(
                            vec![batch],
                        ),
                        cache_manager: cache.clone(),
                        max_sequence: None,
                        sst_write_format: FormatType::Flat,
                        preserve_row_sequence: false,
                        index_options: Default::default(),
                        index_config: Default::default(),
                        inverted_index_config: Default::default(),
                        fulltext_index_config: Default::default(),
                        bloom_filter_index_config: Default::default(),
                    },
                    &write_options,
                    &mut Metrics::new(WriteType::Compaction),
                )
                .await
                .unwrap();
            assert_eq!(1, infos.len());
            let info = &infos[0];
            assert_eq!(rows, info.num_rows);
            files.push(FileMeta {
                region_id: metadata.region_id,
                file_id: info.file_id,
                time_range: info.time_range,
                level: 0,
                file_size: info.file_size,
                max_row_group_uncompressed_size: info.max_row_group_uncompressed_size,
                max_row_group_decoded_size: info.max_row_group_decoded_size,
                num_rows: info.num_rows as u64,
                num_row_groups: info.num_row_groups,
                num_series: info.num_series,
                sequence: NonZeroU64::new(index as u64 + 1),
                ..Default::default()
            });
        }

        let options = RegionOptions {
            append_mode: true,
            compaction: CompactionOptions::Twcs(TwcsOptions {
                time_window: Some(Duration::from_secs(604_800)),
                ..Default::default()
            }),
            ..Default::default()
        };
        let mut ssts = SstVersion::new(metadata.clone());
        ssts.add_files(Arc::new(NoopFilePurger), files.into_iter());
        let manifest_ctx = env.mock_manifest_context(metadata.clone()).await;
        let region = CompactionRegion {
            base: CompactionRegionBase {
                region_id: metadata.region_id,
                region_options: options.clone(),
                engine_config: Arc::new(MitoConfig {
                    default_flat_format: true,
                    ..Default::default()
                }),
                region_metadata: metadata.clone(),
                access_layer: env.access_layer.clone(),
                manifest_ctx,
                plugins: Plugins::new(),
            },
            cache_manager: cache,
            current_version: CompactionVersion {
                metadata,
                options,
                ssts: Arc::new(ssts),
                memtable_min_sequence: None,
                flushed_sequence: 0,
                compaction_time_window: Some(Duration::from_secs(604_800)),
            },
            file_purger: None,
            ttl: None,
            remote_publication: None,
            max_parallelism: 1,
        };
        // The environment owns the directory the inputs were written to.
        (env, region)
    }

    /// Runs the strict-window pick of `region` and merges its outputs through the compactor.
    async fn compact_window(region: &CompactionRegion) -> MergeOutput {
        let picker = WindowedCompactionPicker::new(Some(604_800));
        let picker_output = picker
            .pick(region)
            .await
            .unwrap()
            .expect("a compaction output");
        assert_eq!(
            1,
            picker_output.outputs.len(),
            "one window holds every input"
        );
        assert!(!picker_output.outputs[0].inputs.is_empty());
        assert!(picker_output.outputs[0].output_time_range.is_some());
        DefaultCompactor::with_merger(DefaultSstMerger)
            .merge_ssts(region, picker_output)
            .await
            .unwrap()
    }

    /// Returns the footer and the bytes of the output `file` of `region`.
    async fn output_file(
        region: &CompactionRegion,
        file: &FileMeta,
    ) -> (Arc<parquet::file::metadata::ParquetMetaData>, bytes::Bytes) {
        use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

        use crate::access_layer::{FilePathProvider, RegionFilePathFactory};

        let path = RegionFilePathFactory::new(
            region.access_layer.table_dir().to_string(),
            region.access_layer.path_type(),
        )
        .build_sst_file_path(RegionFileId::new(region.region_id, file.file_id));
        let bytes = region
            .access_layer
            .object_store()
            .read(&path)
            .await
            .unwrap()
            .to_bytes();
        let footer = ParquetRecordBatchReaderBuilder::try_new(bytes.clone())
            .unwrap()
            .metadata()
            .clone();
        (footer, bytes)
    }

    /// Adds one input whose JSON2 values are JSON nulls.
    async fn add_json2_null_input(
        region: &mut CompactionRegion,
        first_ts: i64,
        rows: usize,
    ) -> FileMeta {
        use api::v1::OpType;
        use datatypes::arrow::array::{
            ArrayRef, BinaryDictionaryBuilder, NullArray, TimestampMillisecondArray, UInt8Array,
            UInt64Array,
        };
        use datatypes::arrow::datatypes::{DataType, Field, UInt32Type};
        use datatypes::extension::json::Json2ExtensionType;
        use datatypes::json::JsonSettings;
        use datatypes::vectors::json::array::JsonArray;

        use crate::access_layer::SstWriteRequest;
        use crate::sst::FormatType;
        use crate::sst::{FlatSchemaOptions, to_flat_sst_arrow_schema};

        let metadata = region.region_metadata.clone();
        let settings = JsonSettings::try_new(Vec::new(), Some(0)).unwrap();
        let field = Field::new("j", DataType::Null, true)
            .with_extension_type(Json2ExtensionType::default());
        let legacy: ArrayRef = Arc::new(NullArray::new(rows));
        let physical = JsonArray::from(&legacy)
            .rewrite_to_v2(&field, &settings, &settings)
            .unwrap();
        let mut options = FlatSchemaOptions::default();
        options
            .concretized_json_types
            .insert("j".to_string(), physical.data_type().clone());
        let mut keys = BinaryDictionaryBuilder::<UInt32Type>::new();
        for _ in 0..rows {
            keys.append(b"series").unwrap();
        }
        let batch = RecordBatch::try_new(
            to_flat_sst_arrow_schema(&metadata, &options),
            vec![
                physical,
                Arc::new(TimestampMillisecondArray::from_iter_values(
                    first_ts..first_ts + rows as i64,
                )),
                Arc::new(keys.finish()),
                Arc::new(UInt64Array::from_value(1, rows)),
                Arc::new(UInt8Array::from_value(OpType::Put as u8, rows)),
            ],
        )
        .unwrap();
        let infos = region
            .access_layer
            .write_sst(
                SstWriteRequest {
                    index_build_inputs: None,
                    op_type: OperationType::Flush,
                    metadata: metadata.clone(),
                    source: crate::test_util::sst_util::new_flat_source_from_record_batches(vec![
                        batch,
                    ]),
                    cache_manager: region.cache_manager.clone(),
                    max_sequence: None,
                    sst_write_format: FormatType::Flat,
                    preserve_row_sequence: false,
                    index_options: Default::default(),
                    index_config: Default::default(),
                    inverted_index_config: Default::default(),
                    fulltext_index_config: Default::default(),
                    bloom_filter_index_config: Default::default(),
                },
                &WriteOptions {
                    row_group_size: 100 * 1024,
                    ..Default::default()
                },
                &mut Metrics::new(WriteType::Compaction),
            )
            .await
            .unwrap();
        let info = &infos[0];
        let file = FileMeta {
            region_id: metadata.region_id,
            file_id: info.file_id,
            time_range: info.time_range,
            level: 0,
            file_size: info.file_size,
            max_row_group_uncompressed_size: info.max_row_group_uncompressed_size,
            max_row_group_decoded_size: info.max_row_group_decoded_size,
            num_rows: info.num_rows as u64,
            num_row_groups: info.num_row_groups,
            num_series: info.num_series,
            sequence: NonZeroU64::new(99),
            ..Default::default()
        };
        let mut files: Vec<_> = region
            .current_version
            .ssts
            .levels()
            .iter()
            .flat_map(|level| level.files().map(|file| file.meta_ref().clone()))
            .collect();
        files.push(file.clone());
        let mut ssts = SstVersion::new(metadata.clone());
        ssts.add_files(Arc::new(NoopFilePurger), files.into_iter());
        region.current_version.ssts = Arc::new(ssts);
        file
    }

    /// Returns the metadata of a region whose JSON2 columns are `columns`, plus its time index.
    fn json2_metadata(columns: &[(&str, ColumnId)]) -> RegionMetadataRef {
        use api::v1::SemanticType;
        use datatypes::extension::json::{Json2ExtensionType, JsonMetadata};
        use datatypes::json::JsonSettings;
        use datatypes::prelude::ConcreteDataType;
        use datatypes::schema::ColumnSchema;
        use datatypes::types::json_type::JsonNativeType;
        use store_api::metadata::{ColumnMetadata, RegionMetadataBuilder};

        let settings = JsonSettings::try_new(Vec::new(), Some(0)).unwrap();
        let mut builder = RegionMetadataBuilder::new(RegionId::new(1024, 0));
        for (name, column_id) in columns {
            let mut schema = ColumnSchema::new(
                *name,
                ConcreteDataType::json2(JsonNativeType::object()),
                true,
            );
            schema.with_extension_type(&Json2ExtensionType::new(Arc::new(JsonMetadata::new(
                settings.clone(),
            ))));
            builder.push_column_metadata(ColumnMetadata {
                column_schema: schema,
                semantic_type: SemanticType::Field,
                column_id: *column_id,
            });
        }
        builder.push_column_metadata(ColumnMetadata {
            column_schema: ColumnSchema::new(
                "ts",
                ConcreteDataType::timestamp_millisecond_datatype(),
                false,
            ),
            semantic_type: SemanticType::Timestamp,
            column_id: 1,
        });
        Arc::new(builder.build().unwrap())
    }

    /// Reads `region` under `metadata`, as a region does after its metadata changed.
    fn with_metadata(
        mut region: CompactionRegion,
        metadata: RegionMetadataRef,
    ) -> CompactionRegion {
        let files: Vec<_> = region
            .current_version
            .ssts
            .levels()
            .iter()
            .flat_map(|level| level.files().map(|file| file.meta_ref().clone()))
            .collect();
        let mut ssts = SstVersion::new(metadata.clone());
        ssts.add_files(Arc::new(NoopFilePurger), files.into_iter());
        region.base.region_metadata = metadata.clone();
        region.current_version.metadata = metadata;
        region.current_version.ssts = Arc::new(ssts);
        region
    }

    /// Returns the probes of `keys` as JSON2 object paths.
    fn key_probes<'a>(keys: &'a [&'a str]) -> Vec<Vec<JsonPathSegment>> {
        keys.iter()
            .map(|key| vec![JsonPathSegment::Key(key.to_string())])
            .collect()
    }

    #[tokio::test]
    async fn test_window_compaction_carries_json2_path_stats() {
        use crate::sst::parquet::json_path_stats::test_util::{
            footer_stats, replayed_stats, stats_answers,
        };

        let (_env, region) = json2_append_region(
            vec![("k0", None), ("k1", None), ("k2", None), ("k3", None)],
            15_000,
        )
        .await;
        let merged = compact_window(&region).await;

        assert_eq!(1, merged.files_to_add.len());
        let file = &merged.files_to_add[0];
        assert_eq!(60_000, file.num_rows);
        assert_eq!(1, file.num_row_groups);
        let (footer, bytes) = output_file(&region, file).await;
        let carried = footer_stats(&footer);
        // Every input's rows are described by the statistics of the same rows.
        let replayed = replayed_stats(bytes, 100 * 1024);
        let probes = key_probes(&["k0", "k1", "k2", "k3", "absent"]);
        let probes = probes.iter().map(Vec::as_slice).collect::<Vec<_>>();
        assert_eq!(
            stats_answers(&replayed, &probes),
            stats_answers(&carried, &probes)
        );
        // A path that no input holds stays absent, so the row group is still prunable.
        assert!(!carried.may_contain("j", 0, &[JsonPathSegment::Key("absent".to_string())]));
    }

    #[tokio::test]
    async fn test_window_compaction_records_json2_path_stats_for_several_row_groups() {
        use crate::sst::parquet::json_path_stats::test_util::{
            footer_stats, replayed_stats, stats_answers,
        };

        let (_env, mut region) = json2_append_region(
            vec![("k0", None), ("k1", None), ("k2", None), ("k3", None)],
            15_000,
        )
        .await;
        // Three row groups: no statistics can describe the whole output as one row group, so the
        // merge never decodes them and the file records its own rows.
        region.region_options.max_row_group_row_count = Some(20_000);
        let merged = compact_window(&region).await;

        assert_eq!(1, merged.files_to_add.len());
        let file = &merged.files_to_add[0];
        assert_eq!(60_000, file.num_rows);
        assert_eq!(3, file.num_row_groups);
        let (footer, bytes) = output_file(&region, file).await;
        let stats = footer_stats(&footer);
        let probes = key_probes(&["k0", "k3", "absent"]);
        let probes = probes.iter().map(Vec::as_slice).collect::<Vec<_>>();
        assert_eq!(
            stats_answers(&replayed_stats(bytes, 20_000), &probes),
            stats_answers(&stats, &probes)
        );
    }

    #[tokio::test]
    async fn test_window_compaction_carries_json2_path_stats_with_null_values() {
        use crate::sst::parquet::json_path_stats::PathStats;
        use crate::sst::parquet::json_path_stats::test_util::{
            footer_stats, replayed_stats, stats_answers,
        };

        let (_env, mut region) = json2_append_region(
            vec![("k0", None), ("k1", None), ("k2", None), ("k3", None)],
            500,
        )
        .await;
        let null_input = add_json2_null_input(&mut region, 2_000, 500).await;
        let (input_footer, _) = output_file(&region, &null_input).await;
        let input_stats = PathStats::from_metadata(&input_footer).expect("input statistics");
        assert!(input_stats.is_exact(), "a null value describes no path");

        let merged = compact_window(&region).await;

        assert_eq!(1, merged.files_to_add.len());
        let file = &merged.files_to_add[0];
        assert_eq!(2_500, file.num_rows);
        let (footer, bytes) = output_file(&region, file).await;
        let stats = footer_stats(&footer);
        let probes = key_probes(&["k0", "k3", "absent"]);
        let probes = probes.iter().map(Vec::as_slice).collect::<Vec<_>>();
        assert_eq!(
            stats_answers(&replayed_stats(bytes, 100 * 1024), &probes),
            stats_answers(&stats, &probes)
        );
        // The null rows hold no path, so the output still denies one that no row holds.
        assert!(!stats.may_contain("j", 0, &[JsonPathSegment::Key("absent".to_string())]));
    }

    #[tokio::test]
    async fn test_window_compaction_rejects_a_changed_json2_layout() {
        use datatypes::json::{JsonSettings, JsonTypeHint};
        use datatypes::prelude::ConcreteDataType;

        use crate::sst::parquet::json_path_stats::test_util::{
            footer_stats, replayed_stats, stats_answers,
        };

        // One input writes its key into an explicit column instead of the remainder, so the
        // rewrite of the merge moves that path into the remainder of the output.
        let hinted = JsonSettings::try_new(
            vec![JsonTypeHint {
                path: vec!["k1".to_string()],
                data_type: ConcreteDataType::int64_datatype(),
                inverted_index: false,
                skipping_index: None,
                fulltext_index: None,
            }],
            Some(0),
        )
        .unwrap();
        let (_env, region) = json2_append_region(
            vec![
                ("k0", None),
                ("k1", Some(hinted)),
                ("k2", None),
                ("k3", None),
            ],
            1_000,
        )
        .await;
        let merged = compact_window(&region).await;

        assert_eq!(1, merged.files_to_add.len());
        let (footer, bytes) = output_file(&region, &merged.files_to_add[0]).await;
        let stats = footer_stats(&footer);
        let probes = key_probes(&["k0", "k1", "absent"]);
        let probes = probes.iter().map(Vec::as_slice).collect::<Vec<_>>();
        assert_eq!(
            stats_answers(&replayed_stats(bytes, 100 * 1024), &probes),
            stats_answers(&stats, &probes)
        );
        // The promoted key of the second input now lives in the output remainder.
        assert!(stats.may_contain("j", 0, &[JsonPathSegment::Key("k1".to_string())]));
    }

    #[tokio::test]
    async fn test_window_compaction_rejects_a_recreated_json2_column() {
        use crate::sst::parquet::json_path_stats::test_util::footer_stats;

        let (_env, region) = json2_append_region(
            vec![("k0", None), ("k1", None), ("k2", None), ("k3", None)],
            1_000,
        )
        .await;
        // The inputs store their JSON2 column as column 0; the region dropped it and created a
        // column of the same name again, which holds nothing in those files.
        let region = with_metadata(region, json2_metadata(&[("j", 5)]));
        let merged = compact_window(&region).await;

        assert_eq!(1, merged.files_to_add.len());
        let (footer, _) = output_file(&region, &merged.files_to_add[0]).await;
        let stats = footer_stats(&footer);
        // The stale description of the dropped column must not stand in for the new one.
        for key in ["k0", "k1", "k2", "k3"] {
            assert!(
                !stats.may_contain("j", 0, &[JsonPathSegment::Key(key.to_string())]),
                "the recreated column holds no data, so {key} cannot be possible"
            );
        }
    }

    #[tokio::test]
    async fn test_window_compaction_rejects_an_input_without_json2_columns() {
        use crate::sst::parquet::json_path_stats::test_util::footer_stats;

        let (_env, region) = json2_append_region(
            vec![("k0", None), ("k1", None), ("k2", None), ("k3", None)],
            1_000,
        )
        .await;
        // The region gained a JSON2 column the inputs do not hold, so the output describes one
        // column more than they do.
        let region = with_metadata(region, json2_metadata(&[("j", 0), ("k", 2)]));
        let merged = compact_window(&region).await;

        assert_eq!(1, merged.files_to_add.len());
        let (footer, _) = output_file(&region, &merged.files_to_add[0]).await;
        let stats = footer_stats(&footer);
        assert_eq!(vec!["j", "k"], stats.described_columns());
        assert!(stats.may_contain("j", 0, &[JsonPathSegment::Key("k0".to_string())]));
        // The added column holds no value at all.
        assert!(!stats.may_contain("k", 0, &[JsonPathSegment::Key("k0".to_string())]));
    }

    #[tokio::test]
    async fn test_merge_ssts_cancelled_before_start_skips_outputs() {
        let region = new_test_compaction_region().await;
        let merger = MockMerger::new(vec![Ok(vec![dummy_file_meta()])]);
        let calls = merger.call_idx.clone();
        let compactor = DefaultCompactor::with_merger(merger);
        compactor.cancel_token.cancel();
        let picker_output = PickerOutput {
            cache_window_start: None,
            outputs: vec![CompactionOutput {
                output_level: 1,
                inputs: vec![new_file_handle(dummy_file_meta())],
                filter_deleted: false,
                flushed_sequence: 0,
                output_time_range: None,
                unselected_ranges: None,
            }],
            ..Default::default()
        };
        let merged = compactor.merge_ssts(&region, picker_output).await.unwrap();
        assert!(merged.is_empty());
        assert_eq!(0, calls.load(Ordering::SeqCst));
    }
}
