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

use std::collections::HashSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use bytes::Bytes;
use common_base::readable_size::ReadableSize;
use common_datasource::compression::CompressionType;
use common_telemetry::{debug, info, warn};
use object_store::ObjectStore;
use snafu::{ResultExt, ensure};
use store_api::metadata::RegionMetadataRef;
use store_api::{MAX_VERSION, MIN_VERSION, ManifestVersion};

use crate::cache::manifest_cache::ManifestCache;
use crate::config::MitoConfig;
use crate::error::{
    EndStagingPendingSnafu, InstallManifestToSnafu, JoinSnafu, ManifestCheckpointAdvancedSnafu,
    NoCheckpointSnafu, NoManifestsSnafu, RegionStoppedSnafu, Result,
};
use crate::manifest::action::{
    RegionChange, RegionCheckpoint, RegionEdit, RegionManifest, RegionManifestBuilder,
    RegionMetaAction, RegionMetaActionList, RemovedFile,
};
use crate::manifest::checkpointer::Checkpointer;
use crate::manifest::codec::MIN_PARALLEL_FILES;
use crate::manifest::storage::{ManifestObjectStore, manifest_compress_type, manifest_dir};
use crate::metrics::MANIFEST_OP_ELAPSED;
use crate::region::ManifestStats;
use crate::sst::file_metadata::FileMetadataInternerRef;
use crate::sst::{FormatType, file};

// Scope entries to one executor (including its metadata interner). The pointer is
// read on *every* open. Never share a replayed manifest or the mutable manager.
#[derive(Clone, Debug, Hash, PartialEq, Eq)]
struct CheckpointKey {
    storage: Option<String>,
    directory: String,
    version: ManifestVersion,
    checksum: u32,
    decoded_bytes: usize,
}

struct CachedCheckpoint {
    snapshot: RegionCheckpoint,
    stored_bytes: u64,
}

#[derive(Clone)]
pub(crate) struct DecodedCheckpointCache {
    entries: moka::future::Cache<CheckpointKey, Option<Arc<CachedCheckpoint>>>,
}

fn checkpoint_cache_capacity() -> u64 {
    const ENV: &str = "GREPTIME_COMPACTION_CHECKPOINT_CACHE_CAPACITY";
    const LIMIT: ReadableSize = ReadableSize::gb(2);

    if let Ok(value) = std::env::var(ENV) {
        match value.parse::<ReadableSize>() {
            Ok(size) if !value.trim_start().starts_with('-') => return size.as_bytes(),
            _ => warn!("Invalid {ENV}={value:?}, using default checkpoint cache capacity"),
        }
    }

    // Budget 5% of available memory per executor, up to 2 GiB.
    common_stat::get_total_memory_readable()
        .map(|memory| (memory / 20).min(LIMIT))
        .unwrap_or(LIMIT)
        .as_bytes()
}

fn checkpoint_cache_idle_timeout() -> Duration {
    const ENV: &str = "GREPTIME_COMPACTION_CHECKPOINT_CACHE_TTL";
    // Moka panics when given an expiration longer than 1000 years.
    const MAX_IDLE: Duration = Duration::from_secs(1000 * 365 * 24 * 3600);

    if let Ok(value) = std::env::var(ENV) {
        match humantime::parse_duration(&value) {
            Ok(duration) if duration <= MAX_IDLE => return duration,
            _ => warn!("Invalid {ENV}={value:?}, using default checkpoint cache idle timeout"),
        }
    }
    Duration::from_secs(60)
}

impl DecodedCheckpointCache {
    pub(crate) fn new() -> Self {
        Self {
            entries: moka::future::Cache::builder()
                // Weight in uncompressed JSON bytes, not an RSS guarantee.
                .max_capacity(checkpoint_cache_capacity())
                .weigher(|key: &CheckpointKey, _: &Option<Arc<CachedCheckpoint>>| {
                    u32::try_from(key.decoded_bytes).unwrap_or(u32::MAX).max(1)
                })
                .eviction_policy(moka::policy::EvictionPolicy::lru())
                .time_to_idle(checkpoint_cache_idle_timeout())
                .build(),
        }
    }

    async fn load(
        &self,
        store: &mut ManifestObjectStore,
        storage: &Option<String>,
        interner: &FileMetadataInternerRef,
    ) -> Result<Option<RegionCheckpoint>> {
        use crate::metrics::{CACHE_HIT, CACHE_MISS};
        use snafu::ResultExt;

        let Some(metadata) = store
            .checkpoint_storage()
            .read_last_checkpoint_metadata()
            .await?
        else {
            return Ok(None);
        };
        // Old pointers without a checksum cannot identify replaced content.
        let Some(checksum) = metadata.checksum else {
            let Some((version, data)) = store.load_pointed_checkpoint(metadata).await? else {
                return Ok(None);
            };
            store.retain_manifest_size_after(version);
            let mut snapshot = RegionCheckpoint::decode(&data)?;
            Self::intern(&mut snapshot, interner);
            return Ok(Some(snapshot));
        };
        let key = CheckpointKey {
            storage: storage.clone(),
            directory: store.manifest_dir().to_owned(),
            version: metadata.version,
            checksum,
            decoded_bytes: metadata.size,
        };
        let mut loaded = false;
        let cached = self
            .entries
            .try_get_with(key.clone(), async {
                loaded = true;
                CACHE_MISS
                    .with_label_values(&["compaction_checkpoint"])
                    .inc();
                let Some((_, data)) = store.load_pointed_checkpoint(metadata).await? else {
                    return Ok::<_, crate::error::Error>(None);
                };
                let mut snapshot = RegionCheckpoint::decode(&data)?;
                Self::intern(&mut snapshot, interner);
                Ok(Some(Arc::new(CachedCheckpoint {
                    snapshot,
                    stored_bytes: store.total_manifest_size(),
                })))
            })
            .await
            .context(crate::error::OpenRegionSnafu)?;
        let Some(cached) = cached else {
            self.entries.invalidate(&key).await;
            return Ok(None);
        };
        if !loaded {
            CACHE_HIT
                .with_label_values(&["compaction_checkpoint"])
                .inc();
        }
        store.account_open_checkpoint(key.version, cached.stored_bytes);
        // Clone the per-job maps for delta replay, sharing immutable FileMetaRefs.
        Ok(Some(cached.snapshot.clone()))
    }

    fn intern(snapshot: &mut RegionCheckpoint, interner: &FileMetadataInternerRef) {
        if let Some(m) = snapshot.checkpoint.as_mut() {
            for meta in m.files.values_mut().chain(m.series_indexes.values_mut()) {
                interner.intern_in_place(meta);
            }
        }
    }
}

/// Options for [RegionManifestManager].
#[derive(Debug, Clone)]
pub struct RegionManifestOptions {
    /// Shares immutable file metadata with runtime readers in this engine.
    pub(crate) file_metadata_interner: FileMetadataInternerRef,
    /// Directory to store manifest.
    pub manifest_dir: String,
    pub object_store: ObjectStore,
    pub compress_type: CompressionType,
    /// Interval of version ([ManifestVersion](store_api::ManifestVersion)) between two checkpoints.
    /// Set to 0 to disable checkpoint.
    pub checkpoint_distance: u64,
    pub remove_file_options: RemoveFileOptions,
    /// Optional cache for manifest files.
    pub manifest_cache: Option<ManifestCache>,
    /// Whether two writers can race for a version, so that deltas are published by conditional
    /// create under a fixed name and recovery starts from the highest listed checkpoint.
    pub(crate) conditional_publication: bool,
}

impl RegionManifestOptions {
    /// Creates options using the same metadata interner as the owner's runtime file views.
    pub fn new(
        config: &MitoConfig,
        region_dir: &str,
        object_store: &ObjectStore,
        file_metadata_interner: FileMetadataInternerRef,
    ) -> Self {
        RegionManifestOptions {
            file_metadata_interner,
            manifest_dir: manifest_dir(region_dir),
            object_store: object_store.clone(),
            // We don't allow users to set the compression algorithm as we use it as a file suffix.
            // Currently, the manifest storage doesn't have good support for changing compression algorithms.
            compress_type: manifest_compress_type(config.compress_manifest),
            checkpoint_distance: config.manifest_checkpoint_distance,
            remove_file_options: RemoveFileOptions {
                enable_gc: config.gc.enable,
            },
            manifest_cache: None,
            conditional_publication: false,
        }
    }

    /// Sets whether deltas are published by conditional create and recovery starts from the
    /// highest listed checkpoint.
    pub(crate) fn with_conditional_publication(mut self, enabled: bool) -> Self {
        self.conditional_publication = enabled;
        self
    }
}

/// Options for updating `removed_files` field in [RegionManifest].
#[derive(Debug, Clone)]
#[cfg_attr(any(test, feature = "test"), derive(Default))]
pub struct RemoveFileOptions {
    /// Whether GC is enabled. If not, the removed files should always be empty when persisting manifest.
    pub enable_gc: bool,
}

// rewrite note:
// trait Checkpoint -> struct RegionCheckpoint
// trait MetaAction -> struct RegionMetaActionList
// trait MetaActionIterator -> struct MetaActionIteratorImpl

/// Destination of a manifest update. Staged actions stay in memory until end staging.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ManifestTarget {
    Committed,
    Staged,
}

/// Manage region's manifest. Provide APIs to access (create/modify/recover) region's persisted
/// metadata.
///
/// ```mermaid
/// classDiagram
/// class RegionManifestManager {
///     -ManifestObjectStore store
///     -RegionManifestOptions options
///     -RegionManifest manifest
///     +new() RegionManifestManager
///     +open() Option~RegionManifestManager~
///     +stop()
///     +update(RegionMetaActionList action_list) ManifestVersion
///     +manifest() RegionManifest
/// }
/// class ManifestObjectStore {
///     -ObjectStore object_store
/// }
/// class RegionChange {
///     -RegionMetadataRef metadata
/// }
/// class RegionEdit {
///     -VersionNumber region_version
///     -Vec~FileMetaRef~ files_to_add
///     -Vec~FileMeta~ files_to_remove
///     -SequenceNumber flushed_sequence
/// }
/// class RegionRemove {
///     -RegionId region_id
/// }
/// RegionManifestManager o-- ManifestObjectStore
/// RegionManifestManager o-- RegionManifest
/// RegionManifestManager o-- RegionManifestOptions
/// RegionManifestManager -- RegionMetaActionList
/// RegionManifestManager -- RegionCheckpoint
/// ManifestObjectStore o-- ObjectStore
/// RegionMetaActionList o-- RegionMetaAction
/// RegionMetaAction o-- ProtocolAction
/// RegionMetaAction o-- RegionChange
/// RegionMetaAction o-- RegionEdit
/// RegionMetaAction o-- RegionRemove
/// RegionChange o-- RegionMetadata
/// RegionEdit o-- FileMeta
///
/// class RegionManifest {
///     -RegionMetadataRef metadata
///     -HashMap&lt;FileId, FileMeta&gt; files
///     -ManifestVersion manifest_version
/// }
/// class RegionMetadata
/// class FileMeta
/// RegionManifest o-- RegionMetadata
/// RegionManifest o-- FileMeta
///
/// class RegionCheckpoint {
///     -ManifestVersion last_version
///     -Option~RegionManifest~ checkpoint
/// }
/// RegionCheckpoint o-- RegionManifest
/// ```
#[cfg_attr(doc, aquamarine::aquamarine)]
#[derive(Debug)]
pub struct RegionManifestManager {
    file_metadata_interner: FileMetadataInternerRef,
    store: ManifestObjectStore,
    last_version: Arc<AtomicU64>,
    checkpointer: Checkpointer,
    manifest: Arc<RegionManifest>,
    /// Actions of a staging region, committed as one version when staging ends.
    staged: StagedActions,
    stats: ManifestStats,
    stopped: bool,
    /// A delta may have landed without being installed. A later successful commit
    /// can advance past it, so version equality alone no longer proves replay equivalence.
    may_have_unapplied_manifest_update: bool,
}

/// Actions appended while a region is staging. They take no version and write nothing until
/// staging ends.
#[derive(Debug, Default)]
struct StagedActions {
    actions: RegionMetaActionList,
    /// The manifest with `actions` applied, while any are staged.
    view: Option<Arc<RegionManifest>>,
    /// Encoded bytes of an end commit that may have been written. A retry commits the same bytes,
    /// and no other action is appended while they are kept.
    attempted_bytes: Option<Bytes>,
}

impl StagedActions {
    /// Returns whether `action_list` only adds files that are already staged, as a retried
    /// import does.
    fn only_adds_staged_files(&self, action_list: &RegionMetaActionList) -> bool {
        let staged: HashSet<_> = self
            .actions
            .actions
            .iter()
            .flat_map(|action| match action {
                RegionMetaAction::Edit(edit) => edit.files_to_add.as_slice(),
                _ => &[],
            })
            .map(|meta| meta.file_id)
            .collect();
        !action_list.actions.is_empty()
            && action_list.actions.iter().all(|action| {
                matches!(action, RegionMetaAction::Edit(edit)
                    if edit.files_to_remove.is_empty()
                        && edit.owner.is_none()
                        && edit.files_to_add.iter().all(|meta| staged.contains(&meta.file_id)))
            })
    }
}

impl RegionManifestManager {
    pub(crate) fn file_metadata_interner(&self) -> &FileMetadataInternerRef {
        &self.file_metadata_interner
    }

    /// Constructs a region's manifest and persist it.
    pub async fn new(
        metadata: RegionMetadataRef,
        flushed_entry_id: u64,
        options: RegionManifestOptions,
        sst_format: FormatType,
        append_mode: bool,
        stats: &ManifestStats,
    ) -> Result<Self> {
        // construct storage
        let mut store = ManifestObjectStore::new_with_metric(
            &options.manifest_dir,
            options.object_store.clone(),
            options.compress_type,
            stats.total_manifest_size.clone(),
            stats.metric().cloned(),
            options.manifest_cache.clone(),
        )
        .with_conditional_publication(options.conditional_publication)?;
        let manifest_version = stats.manifest_version.clone();
        let file_metadata_interner = options.file_metadata_interner.clone();

        info!(
            "Creating region manifest in {} with metadata {:?}, flushed_entry_id: {}",
            options.manifest_dir, metadata, flushed_entry_id
        );

        let version = MIN_VERSION;
        let region_id = metadata.region_id;
        let change = RegionChange {
            metadata,
            sst_format,
            append_mode: Some(append_mode),
        };
        let initial_edit = (flushed_entry_id > 0).then(|| RegionEdit {
            flushed_entry_id: Some(flushed_entry_id),
            ..Default::default()
        });
        // The in-memory manifest must match the persisted v0: a checkpoint built from it
        // replaces v0 once later deltas are compacted.
        let mut manifest_builder = RegionManifestBuilder::new(file_metadata_interner.clone());
        manifest_builder.apply_change(version, change.clone());
        if let Some(edit) = &initial_edit {
            manifest_builder.apply_edit(version, edit.clone());
        }
        let manifest = manifest_builder.try_build()?;

        debug!(
            "Build region manifest in {}, manifest: {:?}",
            options.manifest_dir, manifest
        );

        let mut actions = vec![RegionMetaAction::Change(change)];
        actions.extend(initial_edit.map(RegionMetaAction::Edit));

        // Persist region change.
        let action_list = RegionMetaActionList::new(actions);

        store
            .save(version, Bytes::from(action_list.encode()?))
            .await?;

        let checkpointer = Checkpointer::new(region_id, options, store.clone(), MIN_VERSION);
        manifest_version.store(version, Ordering::Relaxed);
        manifest
            .removed_files
            .update_file_removed_cnt_to_stats(stats);
        let manager = Self {
            file_metadata_interner,
            store,
            last_version: manifest_version,
            checkpointer,
            manifest: Arc::new(manifest),
            staged: StagedActions::default(),
            stats: stats.clone(),
            stopped: false,
            may_have_unapplied_manifest_update: false,
        };
        Ok(manager)
    }

    /// Opens an existing manifest.
    ///
    /// Returns `Ok(None)` if no such manifest.
    pub async fn open(
        options: RegionManifestOptions,
        stats: &ManifestStats,
    ) -> Result<Option<Self>> {
        Self::open_with_cache(options, stats, None).await
    }

    pub(crate) async fn open_with_cache(
        options: RegionManifestOptions,
        stats: &ManifestStats,
        cache: Option<(&DecodedCheckpointCache, &Option<String>)>,
    ) -> Result<Option<Self>> {
        let _t = MANIFEST_OP_ELAPSED
            .with_label_values(&["open"])
            .start_timer();
        let open_start = Instant::now();

        // construct storage
        let mut store = ManifestObjectStore::new_with_metric(
            &options.manifest_dir,
            options.object_store.clone(),
            options.compress_type,
            stats.total_manifest_size.clone(),
            stats.metric().cloned(),
            options.manifest_cache.clone(),
        )
        .with_conditional_publication(options.conditional_publication)?;
        let manifest_version = stats.manifest_version.clone();
        let file_metadata_interner = options.file_metadata_interner.clone();

        // recover from storage
        // construct manifest builder
        // calculate the manifest size from the latest checkpoint
        let mut version = MIN_VERSION;
        // Conditional publication must continue to discover checkpoints by LIST.
        let cache = cache.filter(|_| !store.is_conditional_publication());
        let checkpoint = if let Some((cache, storage)) = cache {
            cache
                .load(&mut store, storage, &file_metadata_interner)
                .await?
        } else {
            Self::last_checkpoint(&mut store).await?
        };
        let has_checkpoint = checkpoint.is_some();
        let last_checkpoint_version = checkpoint
            .as_ref()
            .map(|checkpoint| checkpoint.last_version)
            .unwrap_or(MIN_VERSION);
        let mut manifest_builder = if let Some(checkpoint) = checkpoint {
            info!(
                "Recover region manifest {} from checkpoint version {}",
                options.manifest_dir, checkpoint.last_version
            );
            version = version.max(checkpoint.last_version + 1);
            if cache.is_some() {
                RegionManifestBuilder::from_shared_manifest(
                    checkpoint.checkpoint,
                    file_metadata_interner.clone(),
                )
            } else {
                RegionManifestBuilder::with_checkpoint(
                    checkpoint.checkpoint,
                    file_metadata_interner.clone(),
                )
            }
        } else {
            info!(
                "Checkpoint not found in {}, build manifest from scratch",
                options.manifest_dir
            );
            RegionManifestBuilder::new(file_metadata_interner.clone())
        };

        let replay_start_version = version;
        info!(
            "Replaying region manifest {} from version {}, last checkpoint version: {}",
            options.manifest_dir, replay_start_version, last_checkpoint_version,
        );

        // apply actions from storage
        let deltas = store.delta_storage();
        let entries = if store.is_conditional_publication() {
            let entries = store.scan_conditional(version, !has_checkpoint).await?;
            let has_gap = (replay_start_version..)
                .zip(&entries)
                .any(|(expected, (found, _))| *found != expected);
            if has_gap
                && let Some((checkpoint_version, _)) =
                    store.find_checkpoint(version, true, false).await?
            {
                return ManifestCheckpointAdvancedSnafu {
                    checkpoint_version,
                    replay_start_version,
                    manifest_dir: &options.manifest_dir,
                }
                .fail();
            }
            entries
        } else {
            deltas.scan(version, MAX_VERSION).await?
        };
        let manifests = deltas.fetch_manifests_from_entries(&entries).await?;
        // A fenced writer can recreate a listed delta before its payload is read.
        if store.is_conditional_publication()
            && let Some((checkpoint_version, _)) = store
                .find_checkpoint(version, true, !has_checkpoint && manifests.is_empty())
                .await?
        {
            drop(manifests);
            if let Some(cache) = &options.manifest_cache {
                let keys: Vec<_> = entries.iter().map(|(_, e)| e.path().to_owned()).collect();
                cache.remove_batch(&keys).await;
            }
            return ManifestCheckpointAdvancedSnafu {
                checkpoint_version,
                replay_start_version,
                manifest_dir: &options.manifest_dir,
            }
            .fail();
        }
        let replayed_deltas = manifests.len();

        for (manifest_version, raw_action_list) in manifests {
            let action_list = RegionMetaActionList::decode(&raw_action_list)?;
            for action in action_list.actions {
                match action {
                    RegionMetaAction::Change(action) => {
                        manifest_builder.apply_change(manifest_version, action);
                    }
                    RegionMetaAction::PartitionExprChange(action) => {
                        manifest_builder.apply_partition_expr_change(manifest_version, action);
                    }
                    RegionMetaAction::Edit(action) => {
                        manifest_builder.apply_edit(manifest_version, action);
                    }
                    RegionMetaAction::Remove(_) => {
                        debug!(
                            "Unhandled action in {}, action: {:?}",
                            options.manifest_dir, action
                        );
                    }
                    RegionMetaAction::Truncate(action) => {
                        manifest_builder.apply_truncate(manifest_version, action);
                    }
                }
            }
        }

        // set the initial metadata if necessary
        if !manifest_builder.contains_metadata() {
            debug!("No region manifest in {}", options.manifest_dir);
            return Ok(None);
        }

        let manifest = manifest_builder.try_build()?;
        debug!(
            "Recovered region manifest from {}, manifest: {:?}",
            options.manifest_dir, manifest
        );
        let version = manifest.manifest_version;

        let manifest_dir = options.manifest_dir.clone();
        let checkpointer = Checkpointer::new(
            manifest.metadata.region_id,
            options,
            store.clone(),
            last_checkpoint_version,
        );
        manifest_version.store(version, Ordering::Relaxed);
        manifest
            .removed_files
            .update_file_removed_cnt_to_stats(stats);
        info!(
            "Opened region manifest {}, region_id: {}, start_version: {}, last_checkpoint_version: {}, replayed_deltas: {}, final_version: {}, cost: {:?}",
            manifest_dir,
            manifest.metadata.region_id,
            replay_start_version,
            last_checkpoint_version,
            replayed_deltas,
            version,
            open_start.elapsed(),
        );
        let manager = Self {
            file_metadata_interner,
            store,
            last_version: manifest_version,
            checkpointer,
            manifest: Arc::new(manifest),
            staged: StagedActions::default(),
            stats: stats.clone(),
            stopped: false,
            may_have_unapplied_manifest_update: false,
        };
        Ok(Some(manager))
    }

    /// Stops the manager. A stopped manager takes no update and starts no checkpoint, but a
    /// checkpoint already running keeps writing the manifest directory until it ends.
    ///
    /// A caller that hands the storage to another instance waits for that checkpoint with
    /// `pending_checkpoint_completion` after the stop, as engine stop and reload do. Close and
    /// drop, which run in the region worker loop, deliberately do not.
    pub async fn stop(&mut self) {
        self.stopped = true;
    }

    /// Returns whether the manager has stopped accepting updates.
    pub(crate) fn is_stopped(&self) -> bool {
        self.stopped
    }

    /// Returns whether deltas are published by conditional create.
    pub(crate) fn is_conditional_publication(&self) -> bool {
        self.store.is_conditional_publication()
    }

    /// Installs the manifest changes from the current version to the target version (inclusive).
    ///
    /// Returns installed version.
    /// **Note**: This function is not guaranteed to install the target version strictly.
    /// The installed version may be greater than the target version.
    pub async fn install_manifest_to(
        &mut self,
        target_version: ManifestVersion,
    ) -> Result<ManifestVersion> {
        let (version, loaded_checkpoint) = self.install_manifest_to_inner(target_version).await?;
        if !loaded_checkpoint && let Err(error) = self.store.update_manifest_size(version).await {
            warn!(error; "Failed to update manifest size after sync for region {}", self.manifest.metadata.region_id);
        }
        Ok(version)
    }

    async fn install_manifest_to_inner(
        &mut self,
        target_version: ManifestVersion,
    ) -> Result<(ManifestVersion, bool)> {
        let _t = MANIFEST_OP_ELAPSED
            .with_label_values(&["install_manifest_to"])
            .start_timer();

        let mut last_version = self.last_version();
        let mut loaded_checkpoint = false;
        // Case 1: If the target version is less than the current version, return the current version.
        if last_version >= target_version {
            debug!(
                "Target version {} is less than or equal to the current version {}, region: {}, skip install",
                target_version, last_version, self.manifest.metadata.region_id
            );
            return Ok((last_version, false));
        }

        ensure!(
            !self.stopped,
            RegionStoppedSnafu {
                region_id: self.manifest.metadata.region_id,
            }
        );

        let region_id = self.manifest.metadata.region_id;
        // Fetches manifests from the last version strictly.
        let mut manifests = self
            .store
            // Invariant: last_version < target_version.
            .fetch_manifests_strict_from(last_version + 1, target_version + 1, region_id)
            .await?;

        // Case 2: No manifests in range: [current_version+1, target_version+1)
        //
        // |---------Has been deleted------------|     [Checkpoint Version]...[Latest Version]
        //                                                                    [Leader region]
        // [Current Version]......[Target Version]
        // [Follower region]
        if manifests.is_empty() {
            info!(
                "Manifests are not strict from {}, region: {}, tries to install the last checkpoint",
                last_version, self.manifest.metadata.region_id
            );
            last_version = self.install_last_checkpoint().await?;
            loaded_checkpoint = true;
            // Case 2.1: If the installed checkpoint version is greater than or equal to the target version, return the last version.
            if last_version >= target_version {
                return Ok((last_version, true));
            }

            // Fetches manifests from the installed version strictly.
            manifests = self
                .store
                // Invariant: last_version < target_version.
                .fetch_manifests_strict_from(last_version + 1, target_version + 1, region_id)
                .await?;
        }

        if manifests.is_empty() {
            return NoManifestsSnafu {
                region_id: self.manifest.metadata.region_id,
                start_version: last_version + 1,
                end_version: target_version + 1,
                last_version,
            }
            .fail();
        }

        debug_assert_eq!(manifests.first().unwrap().0, last_version + 1);
        let mut manifest_builder = RegionManifestBuilder::from_shared_manifest(
            Some(self.manifest.as_ref().clone()),
            self.file_metadata_interner.clone(),
        );

        for (manifest_version, raw_action_list) in manifests {
            let action_list = RegionMetaActionList::decode(&raw_action_list)?;
            for action in action_list.actions {
                match action {
                    RegionMetaAction::Change(action) => {
                        manifest_builder.apply_change(manifest_version, action);
                    }
                    RegionMetaAction::PartitionExprChange(action) => {
                        manifest_builder.apply_partition_expr_change(manifest_version, action);
                    }
                    RegionMetaAction::Edit(action) => {
                        manifest_builder.apply_edit(manifest_version, action);
                    }
                    RegionMetaAction::Remove(_) => {
                        debug!(
                            "Unhandled action for region {}, action: {:?}",
                            self.manifest.metadata.region_id, action
                        );
                    }
                    RegionMetaAction::Truncate(action) => {
                        manifest_builder.apply_truncate(manifest_version, action);
                    }
                }
            }
        }

        let new_manifest = manifest_builder.try_build()?;
        ensure!(
            new_manifest.manifest_version >= target_version,
            InstallManifestToSnafu {
                region_id: self.manifest.metadata.region_id,
                target_version,
                available_version: new_manifest.manifest_version,
                last_version,
            }
        );

        let version = self.last_version();
        new_manifest
            .removed_files
            .update_file_removed_cnt_to_stats(&self.stats);
        self.manifest = Arc::new(new_manifest);
        let last_version = self.set_version(self.manifest.manifest_version);
        info!(
            "Install manifest changes from {} to {}, region: {}",
            version, last_version, self.manifest.metadata.region_id
        );

        Ok((last_version, loaded_checkpoint))
    }

    /// Installs the last checkpoint.
    pub(crate) async fn install_last_checkpoint(&mut self) -> Result<ManifestVersion> {
        let last_version = self.last_version();
        let Some(checkpoint) = Self::last_checkpoint(&mut self.store).await? else {
            return NoCheckpointSnafu {
                region_id: self.manifest.metadata.region_id,
                last_version,
            }
            .fail();
        };
        let builder = RegionManifestBuilder::with_checkpoint(
            checkpoint.checkpoint,
            self.file_metadata_interner.clone(),
        );
        let manifest = builder.try_build()?;
        let last_version = self.set_version(manifest.manifest_version);
        manifest
            .removed_files
            .update_file_removed_cnt_to_stats(&self.stats);
        self.manifest = Arc::new(manifest);
        info!(
            "Installed region manifest from checkpoint: {}, region: {}",
            checkpoint.last_version, self.manifest.metadata.region_id
        );

        Ok(last_version)
    }

    /// Updates the manifest. Returns the current manifest version number.
    ///
    /// With `is_staging`, the actions are staged in memory: they take no version and write
    /// nothing until [Self::commit_staged] commits them when staging ends.
    ///
    /// The caller has no Leader deadline to show that its commit returned in time, so a normal
    /// commit under conditional publication is always verified and starts no checkpoint.
    pub async fn update(
        &mut self,
        action_list: RegionMetaActionList,
        is_staging: bool,
    ) -> Result<ManifestVersion> {
        let target = if is_staging {
            ManifestTarget::Staged
        } else {
            ManifestTarget::Committed
        };
        self.update_with_verification(action_list, target, !is_staging, || true)
            .await
    }

    /// Updates the manifest. Returns the current manifest version number.
    ///
    /// `allow_checkpoint` tells whether a normal commit may start a checkpoint. `must_verify` is
    /// evaluated after the save returns, for a normal commit under conditional publication. If it
    /// returns true, the commit may have landed on a name that checkpoint cleanup freed, so it
    /// only applies when LIST finds no checkpoint that covers it, and it starts no checkpoint.
    pub(crate) async fn update_with_verification(
        &mut self,
        action_list: RegionMetaActionList,
        target: ManifestTarget,
        allow_checkpoint: bool,
        must_verify: impl FnOnce() -> bool,
    ) -> Result<ManifestVersion> {
        let _t = MANIFEST_OP_ELAPSED
            .with_label_values(&["update"])
            .start_timer();

        ensure!(
            !self.stopped,
            RegionStoppedSnafu {
                region_id: self.manifest.metadata.region_id,
            }
        );

        for action in &action_list.actions {
            if let RegionMetaAction::Edit(edit) = action {
                for file in edit
                    .files_to_add
                    .iter()
                    .map(AsRef::as_ref)
                    .chain(&edit.files_to_remove)
                {
                    ensure!(
                        file::is_supported_level(file.level),
                        crate::error::InvalidRequestSnafu {
                            region_id: self.manifest.metadata.region_id,
                            reason: format!("Unsupported SST level {}", file.level),
                        }
                    );
                }
            }
        }
        if target == ManifestTarget::Staged {
            self.stage(action_list)?;
            return Ok(self.last_version());
        }

        let (actions, bytes) = encode_actions(action_list).await?;
        self.commit(actions, bytes, allow_checkpoint, must_verify)
            .await
    }

    /// Saves `bytes`, the encoded `actions`, as the next version and applies the actions.
    async fn commit(
        &mut self,
        actions: Vec<RegionMetaAction>,
        bytes: Bytes,
        mut allow_checkpoint: bool,
        must_verify: impl FnOnce() -> bool,
    ) -> Result<ManifestVersion> {
        let conditional = self.store.is_conditional_publication();
        let version = if conditional {
            self.last_version() + 1
        } else {
            self.increase_version()
        };
        // Set this before awaiting storage: dropping the future can also lose a response.
        let previous_uncertainty =
            std::mem::replace(&mut self.may_have_unapplied_manifest_update, true);
        if let Err(e) = self.store.save(version, bytes).await {
            if !e.may_have_persisted_manifest_update() {
                self.may_have_unapplied_manifest_update = previous_uncertainty;
            }
            return Err(e);
        }
        if conditional {
            if must_verify() {
                self.store.ensure_version_not_checkpointed(version).await?;
                allow_checkpoint = false;
            }
            self.set_version(version);
        }

        let mut manifest_builder = RegionManifestBuilder::from_shared_manifest(
            Some(self.manifest.as_ref().clone()),
            self.file_metadata_interner.clone(),
        );
        self.apply_actions(&mut manifest_builder, version, actions);
        let new_manifest = manifest_builder.try_build()?;
        new_manifest
            .removed_files
            .update_file_removed_cnt_to_stats(&self.stats);
        let updated_manifest = self
            .checkpointer
            .update_manifest_removed_files(new_manifest)?;
        self.manifest = Arc::new(updated_manifest);
        self.may_have_unapplied_manifest_update = previous_uncertainty;
        if allow_checkpoint {
            self.checkpointer
                .maybe_do_checkpoint(self.manifest.as_ref())
                .await;
        }

        Ok(version)
    }

    /// Commits the staged actions as one version and clears them. Returns the version and the
    /// committed actions.
    ///
    /// If the commit fails with an error that may have written it, its encoded bytes are kept:
    /// the next call commits the same bytes, and no other action is staged until the staged
    /// actions are cleared.
    pub(crate) async fn commit_staged(
        &mut self,
        must_verify: impl FnOnce() -> bool,
    ) -> Result<(ManifestVersion, RegionMetaActionList)> {
        let _t = MANIFEST_OP_ELAPSED
            .with_label_values(&["update"])
            .start_timer();

        ensure!(
            !self.stopped,
            RegionStoppedSnafu {
                region_id: self.manifest.metadata.region_id,
            }
        );

        // A copy builds the new manifest; the staged list itself goes back for the region version.
        let staged = self.staged.actions.clone();
        let (actions, bytes) = match &self.staged.attempted_bytes {
            Some(bytes) => (staged.actions, bytes.clone()),
            None => encode_actions(staged).await?,
        };
        let result = self.commit(actions, bytes.clone(), true, must_verify).await;
        if let Err(e) = &result
            && e.may_have_persisted_manifest_update()
        {
            self.staged.attempted_bytes = Some(bytes);
        }
        let version = result?;
        let committed = std::mem::take(&mut self.staged).actions;
        Ok((version, committed))
    }

    /// Returns the staged actions, or `None` if nothing is staged.
    pub(crate) fn staged_actions(&self) -> Option<&RegionMetaActionList> {
        (!self.staged.actions.actions.is_empty()).then_some(&self.staged.actions)
    }

    /// Stages `action_list` in memory.
    fn stage(&mut self, action_list: RegionMetaActionList) -> Result<()> {
        if self.staged.attempted_bytes.is_some() {
            // A kept end commit must be retried with the same content: a retried import of
            // files that are already staged changes nothing, and nothing else is staged.
            ensure!(
                self.staged.only_adds_staged_files(&action_list),
                EndStagingPendingSnafu {
                    region_id: self.manifest.metadata.region_id,
                }
            );
            return Ok(());
        }

        let base = self.staged.view.as_ref().unwrap_or(&self.manifest);
        let mut manifest_builder = RegionManifestBuilder::from_shared_manifest(
            Some(base.as_ref().clone()),
            self.file_metadata_interner.clone(),
        );
        self.apply_actions(
            &mut manifest_builder,
            self.last_version(),
            action_list.actions.iter().cloned(),
        );
        self.staged.view = Some(Arc::new(manifest_builder.try_build()?));
        self.staged.actions.actions.extend(action_list.actions);
        Ok(())
    }

    /// Applies `actions` of `version` to `manifest_builder`.
    fn apply_actions(
        &self,
        manifest_builder: &mut RegionManifestBuilder,
        version: ManifestVersion,
        actions: impl IntoIterator<Item = RegionMetaAction>,
    ) {
        for action in actions {
            match action {
                RegionMetaAction::Change(action) => {
                    manifest_builder.apply_change(version, action);
                }
                RegionMetaAction::PartitionExprChange(action) => {
                    manifest_builder.apply_partition_expr_change(version, action);
                }
                RegionMetaAction::Edit(action) => {
                    manifest_builder.apply_edit(version, action);
                }
                RegionMetaAction::Remove(_) => {
                    debug!(
                        "Unhandled action for region {}, action: {:?}",
                        self.manifest.metadata.region_id, action
                    );
                }
                RegionMetaAction::Truncate(action) => {
                    manifest_builder.apply_truncate(version, action);
                }
            }
        }
    }

    /// Clears the staged actions.
    fn clear_staged(&mut self) {
        self.staged = StagedActions::default();
    }

    /// A cancelled checkpoint can finish encoding but can no longer publish or clean up files.
    pub(crate) fn try_cancel_pending_checkpoint(&self) -> bool {
        self.checkpointer.try_cancel_before_publication()
    }

    /// Cancels a checkpoint still in preparation. Otherwise, the returned future waits out its
    /// publication and cleanup. The caller can await it without the manifest lock.
    pub(crate) fn checkpoint_barrier(&self) -> impl Future<Output = ()> + Send + use<> {
        let pending =
            (!self.try_cancel_pending_checkpoint()).then(|| self.pending_checkpoint_completion());
        async move {
            if let Some(done) = pending {
                done.await;
            }
        }
    }

    /// Cancels a checkpoint still in preparation and waits out any publication and cleanup.
    pub(crate) async fn cancel_pending_checkpoint(&mut self) {
        if !self.try_cancel_pending_checkpoint() {
            self.wait_for_pending_checkpoint().await;
        }
    }

    /// Waits for an in-flight checkpoint to finish, including its cleanup.
    pub(crate) async fn wait_for_pending_checkpoint(&mut self) {
        self.checkpointer.wait_for_pending_checkpoint().await;
    }

    /// Returns a future that resolves once the in-flight checkpoint has finished, including its
    /// cleanup. Unlike [Self::wait_for_pending_checkpoint], which borrows the manager mutably and
    /// reaps the task handle, this does neither.
    pub(crate) fn pending_checkpoint_completion(&self) -> impl Future<Output = ()> + Send + use<> {
        self.checkpointer.pending_checkpoint_completion()
    }

    /// Clear deleted files from manifest's `removed_files` field without update version. Notice if datanode exit before checkpoint then new manifest by open region may still contain these deleted files, which is acceptable for gc process.
    pub fn clear_deleted_files(&mut self, deleted_files: Vec<RemovedFile>) {
        let mut manifest = (*self.manifest()).clone();
        manifest.removed_files.clear_deleted_files(deleted_files);
        manifest
            .removed_files
            .update_file_removed_cnt_to_stats(&self.stats);
        self.set_manifest(Arc::new(manifest));
    }

    pub(crate) fn set_manifest(&mut self, manifest: Arc<RegionManifest>) {
        self.manifest = manifest;
    }

    /// Retrieves the current [RegionManifest].
    pub fn manifest(&self) -> Arc<RegionManifest> {
        self.manifest.clone()
    }

    /// Returns the committed view only if no publication was left unresolved since open.
    pub(crate) fn committed_manifest_if_certain(&self) -> Option<Arc<RegionManifest>> {
        (!self.stopped && !self.may_have_unapplied_manifest_update).then(|| self.manifest())
    }

    /// Returns the committed view only if storage may hold an update of this manager that is
    /// missing from it, because the save failed with an unknown result.
    pub(crate) fn manifest_if_uncertain(&self) -> Option<Arc<RegionManifest>> {
        (!self.stopped && self.may_have_unapplied_manifest_update).then(|| self.manifest())
    }

    /// Returns the manifest with the staged actions applied, or `None` if nothing is staged.
    pub fn staging_manifest(&self) -> Option<Arc<RegionManifest>> {
        self.staged.view.clone()
    }

    /// Returns total manifest size.
    pub fn manifest_usage(&self) -> u64 {
        self.store.total_manifest_size()
    }

    /// Returns true if a newer version manifest file is found.
    ///
    /// It is typically used in read-only regions to catch up with manifest.
    /// It doesn't lock the manifest directory in the object store so the result
    /// may be inaccurate if there are concurrent writes. A caller holds the region's manifest
    /// `RwLock` read guard across the listing (e.g. `RegionContext::has_update`), which
    /// `RegionContext::installed_version_if_updated` does not hold while it lists.
    pub async fn has_update(&self) -> Result<bool> {
        self.store.has_version_after(self.last_version()).await
    }

    /// Increases last version and returns the increased version.
    fn increase_version(&mut self) -> ManifestVersion {
        let previous = self.last_version.fetch_add(1, Ordering::Relaxed);
        previous + 1
    }

    /// Sets the last version.
    fn set_version(&mut self, version: ManifestVersion) -> ManifestVersion {
        self.last_version.store(version, Ordering::Relaxed);
        version
    }

    pub fn last_version(&self) -> ManifestVersion {
        self.last_version.load(Ordering::Relaxed)
    }

    /// Fetches the last [RegionCheckpoint] from storage.
    ///
    /// If the checkpoint is not found, returns `None`.
    /// Otherwise, returns the decoded checkpoint.
    pub(crate) async fn last_checkpoint(
        store: &mut ManifestObjectStore,
    ) -> Result<Option<RegionCheckpoint>> {
        let last_checkpoint = store.load_last_checkpoint().await?;

        if let Some((_, bytes)) = last_checkpoint {
            let checkpoint = RegionCheckpoint::decode(&bytes)?;
            Ok(Some(checkpoint))
        } else {
            Ok(None)
        }
    }

    pub fn store(&self) -> ManifestObjectStore {
        self.store.clone()
    }

    pub(crate) fn checkpointer(&self) -> &Checkpointer {
        &self.checkpointer
    }

    /// Clears the staged actions.
    pub(crate) fn unset_staging_manifest(&mut self) {
        self.clear_staged();
    }

    /// Clears the staged actions and the staging directory.
    pub(crate) async fn clear_staging_manifest_and_dir(&mut self) -> Result<()> {
        self.clear_staged();
        self.store.clear_staging_manifests().await?;
        info!(
            "Cleared all staging manifests for region {}",
            self.manifest.metadata.region_id
        );
        Ok(())
    }
}

/// Encodes the actions of a commit. An edit that imports many files is encoded off the async
/// runtime, like a checkpoint.
async fn encode_actions(
    action_list: RegionMetaActionList,
) -> Result<(Vec<RegionMetaAction>, Bytes)> {
    let num_files = |action: &RegionMetaAction| match action {
        RegionMetaAction::Edit(edit) => edit.files_to_add.len() + edit.series_indexes_to_add.len(),
        _ => 0,
    };
    let num_files: usize = action_list.actions.iter().map(num_files).sum();
    let encode = move || {
        let bytes = Bytes::from(action_list.encode()?);
        Ok((action_list.actions, bytes))
    };
    if num_files < MIN_PARALLEL_FILES {
        return encode();
    }
    common_runtime::spawn_blocking_global(encode)
        .await
        .context(JoinSnafu)?
}

#[cfg(test)]
impl RegionManifestManager {
    fn validate_manifest(&self, expect: &RegionMetadataRef, last_version: ManifestVersion) {
        let manifest = self.manifest();
        assert_eq!(manifest.metadata, *expect);
        assert_eq!(self.manifest.manifest_version, self.last_version());
        assert_eq!(last_version, self.last_version());
    }
}

#[cfg(test)]
mod test {
    use api::v1::SemanticType;
    use common_datasource::compression::CompressionType;
    use common_test_util::temp_dir::create_temp_dir;
    use datatypes::prelude::ConcreteDataType;
    use datatypes::schema::ColumnSchema;
    use store_api::metadata::{ColumnMetadata, RegionMetadataBuilder};
    use store_api::storage::FileId;

    use super::*;
    use crate::manifest::action::{RegionChange, RegionEdit};
    use crate::manifest::tests::utils::{basic_region_metadata, manifest_recovery_usage};
    use crate::sst::file::FileMeta;
    use crate::test_util::TestEnv;

    #[tokio::test]
    async fn compaction_checkpoint_reuses_snapshot_and_replays_deltas() {
        use crate::sst::file::FileMeta;
        use object_store::layers::mock::MockLayerBuilder;
        use object_store::services::Memory;
        use store_api::storage::FileId;

        let pointer_reads = Arc::new(AtomicU64::new(0));
        let observed = pointer_reads.clone();
        let layer = MockLayerBuilder::default()
            .reader_factory(Arc::new(move |path, _, inner| {
                if path.ends_with("_last_checkpoint") {
                    observed.fetch_add(1, Ordering::Relaxed);
                }
                inner
            }))
            .build()
            .unwrap();

        let opts = RegionManifestOptions {
            file_metadata_interner: Default::default(),
            manifest_dir: "/".into(),
            object_store: ObjectStore::new(Memory::default()).unwrap().layer(layer),
            compress_type: CompressionType::Uncompressed,
            checkpoint_distance: 0,
            remove_file_options: Default::default(),
            manifest_cache: None,
            conditional_publication: false,
        };
        let meta = Arc::new(basic_region_metadata());
        let mut writer = RegionManifestManager::new(
            meta.clone(),
            0,
            opts.clone(),
            FormatType::PrimaryKey,
            false,
            &Default::default(),
        )
        .await
        .unwrap();
        let cache = DecodedCheckpointCache::new();
        let open = || async {
            RegionManifestManager::open_with_cache(
                opts.clone(),
                &Default::default(),
                Some((&cache, &None)),
            )
            .await
            .unwrap()
            .unwrap()
        };
        let add = || {
            RegionMetaActionList::with_action(RegionMetaAction::Edit(RegionEdit {
                files_to_add: vec![
                    FileMeta {
                        region_id: meta.region_id,
                        file_id: FileId::random(),
                        ..Default::default()
                    }
                    .into(),
                ],
                ..Default::default()
            }))
        };
        let save = |w: &RegionManifestManager| {
            RegionCheckpoint {
                last_version: w.last_version(),
                compacted_actions: 1,
                checkpoint: Some(w.manifest().as_ref().clone()),
            }
            .encode()
            .unwrap()
        };
        writer.update(add(), false).await.unwrap();
        writer
            .store
            .save_checkpoint(writer.last_version(), &save(&writer))
            .await
            .unwrap();
        let (one, two) = tokio::join!(open(), open());
        assert!(Arc::ptr_eq(
            &one.manifest().metadata,
            &two.manifest().metadata
        ));
        assert_eq!(
            one.store.total_manifest_size(),
            two.store.total_manifest_size()
        );
        assert!(one.store.total_manifest_size() > 0);
        writer.update(add(), false).await.unwrap();
        let replayed = open().await;
        assert_eq!(replayed.manifest(), writer.manifest());
        assert_eq!(one.manifest().files.len(), 1);
        assert_eq!(replayed.manifest().files.len(), 2);
        assert!(Arc::ptr_eq(
            &one.manifest().metadata,
            &replayed.manifest().metadata
        ));
        writer
            .store
            .save_checkpoint(writer.last_version(), &save(&writer))
            .await
            .unwrap();
        let newer = open().await;
        assert!(!Arc::ptr_eq(
            &one.manifest().metadata,
            &newer.manifest().metadata
        ));
        assert_eq!(newer.manifest(), writer.manifest());

        // A legacy pointer must bypass the cached snapshot without a second pointer GET.
        let storage = writer.store.checkpoint_storage();
        let mut pointer = storage
            .read_last_checkpoint_metadata()
            .await
            .unwrap()
            .unwrap();
        pointer.checksum = None;
        opts.object_store
            .write(
                &storage.last_checkpoint_path(),
                serde_json::to_vec(&pointer).unwrap(),
            )
            .await
            .unwrap();
        let before = pointer_reads.load(Ordering::Relaxed);
        let legacy = open().await;
        assert_eq!(pointer_reads.load(Ordering::Relaxed) - before, 1);
        assert_eq!(legacy.manifest(), newer.manifest());
        assert!(!Arc::ptr_eq(
            &legacy.manifest().metadata,
            &newer.manifest().metadata
        ));
        assert_eq!(
            legacy.store.total_manifest_size(),
            newer.store.total_manifest_size()
        );

        // A replacement with a different checksum must not hit the old key.
        writer
            .store
            .save_checkpoint(writer.last_version(), b"invalid")
            .await
            .unwrap();
        assert!(
            RegionManifestManager::open_with_cache(
                opts,
                &Default::default(),
                Some((&cache, &None))
            )
            .await
            .is_err()
        );
    }
    #[tokio::test]
    async fn create_manifest_manager() {
        let metadata = Arc::new(basic_region_metadata());
        let env = TestEnv::new().await;
        let manager = env
            .create_manifest_manager(CompressionType::Uncompressed, 10, Some(metadata.clone()))
            .await
            .unwrap()
            .unwrap();

        manager.validate_manifest(&metadata, 0);
    }

    #[tokio::test]
    async fn open_manifest_manager() {
        let env = TestEnv::new().await;
        // Try to opens an empty manifest.
        assert!(
            env.create_manifest_manager(CompressionType::Uncompressed, 10, None)
                .await
                .unwrap()
                .is_none()
        );

        // Creates a manifest.
        let metadata = Arc::new(basic_region_metadata());
        let mut manager = env
            .create_manifest_manager(CompressionType::Uncompressed, 10, Some(metadata.clone()))
            .await
            .unwrap()
            .unwrap();
        // Stops it.
        manager.stop().await;

        // Open it.
        let manager = env
            .create_manifest_manager(CompressionType::Uncompressed, 10, None)
            .await
            .unwrap()
            .unwrap();

        manager.validate_manifest(&metadata, 0);
    }

    #[tokio::test]
    async fn edit_with_many_files_roundtrip() {
        let env = TestEnv::new().await;
        let metadata = Arc::new(basic_region_metadata());
        let mut manager = env
            .create_manifest_manager(CompressionType::Uncompressed, 10, Some(metadata))
            .await
            .unwrap()
            .unwrap();
        let new_file = || FileMeta {
            file_id: FileId::random(),
            ..Default::default()
        };
        let edit = RegionEdit {
            files_to_add: (0..MIN_PARALLEL_FILES).map(|_| new_file().into()).collect(),
            ..Default::default()
        };
        let actions = RegionMetaActionList::with_action(RegionMetaAction::Edit(edit));
        manager.update(actions, false).await.unwrap();
        let expected = manager.manifest();
        assert_eq!(MIN_PARALLEL_FILES, expected.files.len());
        manager.stop().await;

        let manager = env
            .create_manifest_manager(CompressionType::Uncompressed, 10, None)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(expected, manager.manifest());
    }

    #[tokio::test]
    async fn manifest_with_partition_expr_roundtrip() {
        let env = TestEnv::new().await;
        let expr_json =
            r#"{"Expr":{"lhs":{"Column":"a"},"op":"GtEq","rhs":{"Value":{"UInt32":10}}}}"#;
        let mut metadata = basic_region_metadata();
        metadata.set_partition_expr(Some(expr_json.to_string()));
        let metadata = Arc::new(metadata);
        let mut manager = env
            .create_manifest_manager(CompressionType::Uncompressed, 10, Some(metadata.clone()))
            .await
            .unwrap()
            .unwrap();

        // persisted manifest should contain the same partition_expr JSON
        let manifest = manager.manifest();
        assert_eq!(manifest.metadata.partition_expr.as_deref(), Some(expr_json));

        manager.stop().await;

        // Reopen and check again
        let manager = env
            .create_manifest_manager(CompressionType::Uncompressed, 10, None)
            .await
            .unwrap()
            .unwrap();
        let manifest = manager.manifest();
        assert_eq!(manifest.metadata.partition_expr.as_deref(), Some(expr_json));
    }

    #[tokio::test]
    async fn recover_historical_file_expression_types() {
        use datatypes::value::Value;
        use partition::expr::col;
        use store_api::storage::FileId;

        use crate::sst::file::FileMeta;

        for checkpoint_distance in [0, 1] {
            let env = TestEnv::new().await;
            let metadata = Arc::new(basic_region_metadata());
            let mut manager = env
                .create_manifest_manager(
                    CompressionType::Uncompressed,
                    checkpoint_distance,
                    Some(metadata.clone()),
                )
                .await
                .unwrap()
                .unwrap();
            let mut files = Vec::new();
            for value in [Value::Int32(10), Value::Int64(10)] {
                let file = FileMeta {
                    region_id: metadata.region_id,
                    file_id: FileId::random(),
                    partition_expr: Some(col("tag").lt(value).into()),
                    ..Default::default()
                };
                manager
                    .update(
                        RegionMetaActionList::with_action(RegionMetaAction::Edit(RegionEdit {
                            files_to_add: vec![file.clone().into()],
                            ..Default::default()
                        })),
                        false,
                    )
                    .await
                    .unwrap();
                manager.wait_for_pending_checkpoint().await;
                files.push(file);
            }
            assert_eq!(
                checkpoint_distance != 0,
                manager.checkpointer.last_checkpoint_version() > 0
            );
            manager.stop().await;
            drop(manager);
            // The helper supplies a fresh interner, so recovery cannot reuse old entries.
            let recovered = env
                .create_manifest_manager(CompressionType::Uncompressed, checkpoint_distance, None)
                .await
                .unwrap()
                .unwrap();
            let manifest = recovered.manifest();
            assert_eq!(files.len(), manifest.files.len());
            for file in files {
                assert_eq!(&file, manifest.files[&file.file_id].as_ref());
            }
        }
    }

    #[tokio::test]
    async fn region_change_add_column() {
        let metadata = Arc::new(basic_region_metadata());
        let env = TestEnv::new().await;
        let mut manager = env
            .create_manifest_manager(CompressionType::Uncompressed, 10, Some(metadata.clone()))
            .await
            .unwrap()
            .unwrap();

        let mut new_metadata_builder = RegionMetadataBuilder::from_existing((*metadata).clone());
        new_metadata_builder.push_column_metadata(ColumnMetadata {
            column_schema: ColumnSchema::new("val2", ConcreteDataType::float64_datatype(), false),
            semantic_type: SemanticType::Field,
            column_id: 252,
        });
        let new_metadata = Arc::new(new_metadata_builder.build().unwrap());

        let action_list =
            RegionMetaActionList::with_action(RegionMetaAction::Change(RegionChange {
                metadata: new_metadata.clone(),
                sst_format: FormatType::PrimaryKey,
                append_mode: None,
            }));

        let current_version = manager.update(action_list, false).await.unwrap();
        assert_eq!(current_version, 1);
        manager.validate_manifest(&new_metadata, 1);

        // Reopen the manager.
        manager.stop().await;
        let manager = env
            .create_manifest_manager(CompressionType::Uncompressed, 10, None)
            .await
            .unwrap()
            .unwrap();
        manager.validate_manifest(&new_metadata, 1);
    }

    #[tokio::test]
    async fn test_manifest_size() {
        let metadata = Arc::new(basic_region_metadata());
        let data_home = create_temp_dir("");
        let data_home_path = data_home.path().to_str().unwrap().to_string();
        let env = TestEnv::with_data_home(data_home).await;

        let manifest_dir = format!("{}/manifest", data_home_path);

        let mut manager = env
            .create_manifest_manager(CompressionType::Uncompressed, 10, Some(metadata.clone()))
            .await
            .unwrap()
            .unwrap();

        let mut new_metadata_builder = RegionMetadataBuilder::from_existing((*metadata).clone());
        new_metadata_builder.push_column_metadata(ColumnMetadata {
            column_schema: ColumnSchema::new("val2", ConcreteDataType::float64_datatype(), false),
            semantic_type: SemanticType::Field,
            column_id: 252,
        });
        let new_metadata = Arc::new(new_metadata_builder.build().unwrap());

        let action_list =
            RegionMetaActionList::with_action(RegionMetaAction::Change(RegionChange {
                metadata: new_metadata.clone(),
                sst_format: FormatType::PrimaryKey,
                append_mode: None,
            }));

        let current_version = manager.update(action_list, false).await.unwrap();
        assert_eq!(current_version, 1);
        manager.validate_manifest(&new_metadata, 1);

        // get manifest size
        let manifest_size = manager.manifest_usage();
        assert_eq!(manifest_size, manifest_recovery_usage(&manifest_dir).await);

        // update 10 times nop_action to trigger checkpoint
        for _ in 0..10 {
            manager
                .update(
                    RegionMetaActionList::new(vec![RegionMetaAction::Edit(RegionEdit {
                        files_to_add: vec![],
                        files_to_remove: vec![],
                        timestamp_ms: None,
                        compaction_time_window: None,
                        flushed_entry_id: None,
                        flushed_sequence: None,
                        committed_sequence: None,
                        ..Default::default()
                    })]),
                    false,
                )
                .await
                .unwrap();
        }

        while manager.checkpointer.is_doing_checkpoint() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }

        // check manifest size again
        let manifest_size = manager.manifest_usage();
        assert_eq!(manifest_size, manifest_recovery_usage(&manifest_dir).await);

        // Reopening reconstructs the same logical recovery set from stored bytes.
        manager.stop().await;
        let manager = env
            .create_manifest_manager(CompressionType::Uncompressed, 10, None)
            .await
            .unwrap()
            .unwrap();
        manager.validate_manifest(&new_metadata, 11);

        // get manifest size again
        assert_eq!(
            manager.manifest_usage(),
            manifest_recovery_usage(&manifest_dir).await
        );
    }
}
