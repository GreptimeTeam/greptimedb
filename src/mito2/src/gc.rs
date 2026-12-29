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

//! GC worker which periodically checks and removes unused/obsolete  SST files.
//!
//! `expel time`: the time when the file is considered as removed, as in removed from the manifest.
//! `lingering time`: the time duration before deleting files after they are removed from manifest.
//! `delta manifest`: the manifest files after the last checkpoint that contains the changes to the manifest.
//! `delete time`: the time when the file is actually deleted from the object store.
//! `unknown files`: files that are not recorded in the manifest, usually due to saved checkpoint which remove actions before the checkpoint.
//!

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use common_meta::datanode::GcStat;
use common_telemetry::tracing::Instrument as _;
use common_telemetry::{debug, error, info, warn};
use common_time::Timestamp;
use itertools::Itertools;
use object_store::services::{GCS_SCHEME, MEMORY_SCHEME, OSS_SCHEME, S3_SCHEME};
use object_store::{Entry, ErrorKind, Lister, ObjectStore};
use serde::{Deserialize, Serialize};
use snafu::{ResultExt as _, ensure};
use store_api::ManifestVersion;
use store_api::storage::{FileId, FileRef, FileRefsManifest, GcReport, IndexVersion, RegionId};
use tokio::sync::{OwnedSemaphorePermit, TryAcquireError};
use tokio_stream::StreamExt;

use crate::access_layer::{AccessLayerRef, NarthexDirCleanup};
use crate::cache::CacheManagerRef;
use crate::config::MitoConfig;
use crate::engine::region_hook::{RegionGcInfo, RegionHookRef};
use crate::error::{
    DurationOutOfRangeSnafu, InvalidRequestSnafu, JoinSnafu, OpenDalSnafu, Result,
    TooManyGcJobsSnafu, UnexpectedSnafu,
};
use crate::manifest::action::{RegionManifest, RemovedFile};
use crate::metrics::{
    GC_DELETE_FILE_CNT, GC_DURATION_SECONDS, GC_ERRORS_TOTAL, GC_FILES_DELETED_TOTAL,
    GC_ORPHANED_INDEX_FILES, GC_RUNS_TOTAL, GC_SKIPPED_UNPARSABLE_FILES,
};
use crate::region::{MitoRegionRef, RegionState};
use crate::sst::file::{RegionFileId, RegionIndexId, delete_files, delete_indexes};
use crate::sst::location::SstObjectType;
use crate::sst::location::{self};
use crate::worker::{DROPPING_MARKER_FILE, remove_region_dir_once};

#[cfg(test)]
mod worker_test;

/// Helper function to determine if a file should be deleted based on common logic
/// shared between Parquet and Puffin file types.
fn should_delete_file(
    is_in_manifest: bool,
    is_in_tmp_ref: bool,
    is_linger: bool,
    is_eligible_for_delete: bool,
    is_region_dropped: bool,
    entry: &Entry,
    unknown_file_may_linger_until: chrono::DateTime<chrono::Utc>,
) -> bool {
    if is_in_manifest || is_in_tmp_ref {
        return false;
    }

    let is_known = is_linger || is_eligible_for_delete;
    if is_known {
        return is_eligible_for_delete;
    }

    // Unknown file: not in manifest, tmp_ref, or known removed records.
    // For dropped regions, unknown files not protected by manifest/tmp refs/cross-region refs
    // are deleted immediately. This relies on meta collecting FileRefsManifest from related
    // active regions before issuing dropped-region GC; preserving young unknown files would
    // also require keeping the table_repart tombstone for retry.
    // For active/open regions, only delete if the object's last-modified time exceeds the
    // unknown_file_lingering_time TTL.
    if is_region_dropped {
        return true;
    }

    entry
        .metadata()
        .last_modified()
        .map(|ts| {
            ts.into_inner().as_millisecond() < unknown_file_may_linger_until.timestamp_millis()
        })
        .unwrap_or(false)
}

/// Returns the parent if the object is directly inside a canonical generation directory.
fn narthex_object_dir<'a>(region_dir: &str, file_id: FileId, path: &'a str) -> Option<&'a str> {
    let parent = location::parent_dir(path.trim_start_matches('/'))?;
    let is_canonical = parent
        == location::narthex_samples_dir(region_dir, file_id).trim_start_matches('/')
        || parent
            == location::narthex_series_index_dir(region_dir, file_id).trim_start_matches('/');
    is_canonical.then_some(parent)
}

/// Returns true if the entry belongs to a registered unpublished file ID.
fn is_write_guarded_entry(entry: &Entry, active_ids: &HashSet<FileId>) -> bool {
    if let Some(file_id) = location::parse_narthex_file_id(entry.path()) {
        return active_ids.contains(&file_id);
    }
    matches!(
        location::parse_sst_object_path(entry.name()),
        Ok((file_id, _)) if active_ids.contains(&file_id)
    )
}

/// Whether an unknown (untracked) entry is withheld only by the young-object
/// rule. Such objects must be revisited later; a dropped region depends on its
/// meta tombstone to be discovered by a later GC pass at all.
fn is_deferred_unknown_file(
    is_in_manifest: bool,
    is_in_tmp_ref: bool,
    is_linger: bool,
    is_eligible_for_delete: bool,
    is_region_dropped: bool,
    entry: &Entry,
    unknown_file_may_linger_until: chrono::DateTime<chrono::Utc>,
) -> bool {
    let unknown = !is_in_manifest && !is_in_tmp_ref && !is_linger && !is_eligible_for_delete;
    unknown
        && !should_delete_file(
            is_in_manifest,
            is_in_tmp_ref,
            is_linger,
            is_eligible_for_delete,
            is_region_dropped,
            entry,
            unknown_file_may_linger_until,
        )
}

/// Judged object paths grouped by generation and validated directory.
type NarthexParts = HashMap<FileId, HashMap<String, Vec<String>>>;

/// The files one GC pass judged deletable, and the narthex objects it judged.
#[derive(Debug, Default)]
pub struct DeletableFiles {
    /// Candidates for `delete_files`, and the source of the pass's report counts.
    pub files: Vec<RemovedFile>,
    /// The judged objects of each deletable narthex artifact. Empty in the fast mode.
    pub narthex_parts: NarthexParts,
    /// An unknown object was withheld by the young-object rule and needs a later
    /// pass.
    pub deferred_unknown: bool,
}

#[derive(Debug, Default, Clone, Copy)]
struct DeletedFileCounts {
    narthex: u64,
    parquet: u64,
    index: u64,
}

impl DeletedFileCounts {
    fn inc_metrics(self) {
        for (label, count) in [
            ("narthex", self.narthex),
            ("parquet", self.parquet),
            ("index", self.index),
        ] {
            if count > 0 {
                GC_FILES_DELETED_TOTAL
                    .with_label_values(&[label])
                    .inc_by(count);
                GC_DELETE_FILE_CNT.inc_by(count);
            }
        }
    }
}

/// Limit the amount of concurrent GC jobs on the datanode
pub struct GcLimiter {
    pub gc_job_limit: Arc<tokio::sync::Semaphore>,
    gc_concurrency: usize,
}

pub type GcLimiterRef = Arc<GcLimiter>;

impl GcLimiter {
    pub fn new(gc_concurrency: usize) -> Self {
        Self {
            gc_job_limit: Arc::new(tokio::sync::Semaphore::new(gc_concurrency)),
            gc_concurrency,
        }
    }

    pub fn running_gc_tasks(&self) -> u32 {
        (self.gc_concurrency - self.gc_job_limit.available_permits()) as u32
    }

    pub fn gc_concurrency(&self) -> u32 {
        self.gc_concurrency as u32
    }

    pub fn gc_stat(&self) -> GcStat {
        GcStat::new(self.running_gc_tasks(), self.gc_concurrency())
    }

    /// Try to acquire a permit for a GC job.
    ///
    /// If no permit is available, returns an `TooManyGcJobs` error.
    pub fn permit(&self) -> Result<OwnedSemaphorePermit> {
        self.gc_job_limit
            .clone()
            .try_acquire_owned()
            .map_err(|e| match e {
                TryAcquireError::Closed => UnexpectedSnafu {
                    reason: format!("Failed to acquire gc permit: {e}"),
                }
                .build(),
                TryAcquireError::NoPermits => TooManyGcJobsSnafu {}.build(),
            })
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct GcConfig {
    /// Whether GC is enabled.
    pub enable: bool,
    /// Lingering time before deleting files.
    /// Should be long enough to allow long running queries to finish.
    /// If set to None, then unused files will be deleted immediately.
    ///
    #[serde(with = "humantime_serde")]
    pub lingering_time: Option<Duration>,
    /// Lingering time before deleting unknown files(files with undetermine expel time).
    /// expel time is the time when the file is considered as removed, as in removed from the manifest.
    /// This should only occur rarely, as manifest keep tracks in `removed_files` field
    /// unless something goes wrong.
    ///
    /// It is also the age threshold of the sweep that reclaims temporary files left behind
    /// by a crashed HDFS writer, and that sweep runs even if `enable` is false. HDFS advances
    /// the modification time of a file under construction only as its blocks complete, so
    /// lowering this value also shrinks the margin between the sweep and files that are
    /// still being written.
    #[serde(with = "humantime_serde")]
    pub unknown_file_lingering_time: Duration,
    /// Maximum concurrent list operations per GC job.
    /// This is used to limit the number of concurrent listing operations and speed up listing.
    pub max_concurrent_lister_per_gc_job: usize,
    /// Maximum concurrent GC jobs.
    /// This is used to limit the number of concurrent GC jobs running on the datanode
    /// to prevent too many concurrent GC jobs from overwhelming the datanode.
    /// Setting it to 0 disables GC jobs and the temporary file sweep, which is limited
    /// to the same number of concurrent tasks.
    pub max_concurrent_gc_job: usize,
}

impl Default for GcConfig {
    fn default() -> Self {
        Self {
            enable: false,
            // expect long running queries to be finished(or at least be able to notify it's using a deleted file) within a reasonable time
            lingering_time: Some(Duration::from_secs(60 * 60)),
            // 1 day, for unknown expel time, which is when this file get removed from manifest.
            // A long default avoids accidentally deleting pre-manifest files (e.g.
            // compaction/flush still in progress) or temporary files of a writer that is
            // still alive; the temporary file sweep uses this value as well.
            unknown_file_lingering_time: Duration::from_secs(24 * 60 * 60),
            max_concurrent_lister_per_gc_job: 32,
            max_concurrent_gc_job: 4,
        }
    }
}

pub struct LocalGcWorker {
    pub(crate) access_layer: AccessLayerRef,
    pub(crate) cache_manager: Option<CacheManagerRef>,
    pub(crate) regions: BTreeMap<RegionId, Option<MitoRegionRef>>,
    /// Lingering time before deleting files.
    pub(crate) opt: GcConfig,
    /// Tmp ref files manifest, used to determine which files are still in use by ongoing queries.
    ///
    /// Also contains manifest versions of regions when the tmp ref files are generated.
    /// Used to determine whether the tmp ref files are outdated.
    pub(crate) file_ref_manifest: FileRefsManifest,
    _permit: OwnedSemaphorePermit,
    /// Whether to perform full file listing during GC.
    /// When set to false, GC will only delete files that are tracked in the manifest's removed_files,
    /// which can significantly improve performance by avoiding expensive list operations.
    /// When set to true, GC will perform a full listing to find and delete orphan files
    /// (files not tracked in the manifest).
    ///
    /// Set to false for regular GC operations to optimize performance.
    /// Set to true periodically or when you need to clean up orphan files.
    pub full_file_listing: bool,
    /// The region hook (if any), fired via `on_region_gc` after each GC pass so
    /// extensions with sidecar files outside the mito2 region dir can clean up.
    pub(crate) hook: Option<RegionHookRef>,
    /// Test override for [`NARTHEX_GC_BATCH_SIZE`].
    #[cfg(test)]
    narthex_gc_batch_size: usize,
}

pub struct ManifestOpenConfig {
    pub compress_manifest: bool,
    pub manifest_checkpoint_distance: u64,
}

impl From<MitoConfig> for ManifestOpenConfig {
    fn from(mito_config: MitoConfig) -> Self {
        Self {
            compress_manifest: mito_config.compress_manifest,
            manifest_checkpoint_distance: mito_config.manifest_checkpoint_distance,
        }
    }
}

// Each artifact can issue two recursive directory deletes. Bound the fan-out
// per job independently of the number of files retired by the region.
const NARTHEX_DELETE_CONCURRENCY: usize = 8;
// Clearing a batch scans the current removal list under the manifest lock.
// Amortize that cost without waiting for a million-file pass to finish.
const NARTHEX_GC_BATCH_SIZE: usize = 32 * 1024;

impl LocalGcWorker {
    /// Create a new LocalGcWorker, with `regions_to_gc` regions to GC.
    /// The regions are specified by their `RegionId` and should all belong to the same table.
    ///
    #[allow(clippy::too_many_arguments)]
    pub async fn try_new(
        access_layer: AccessLayerRef,
        cache_manager: Option<CacheManagerRef>,
        regions_to_gc: BTreeMap<RegionId, Option<MitoRegionRef>>,
        opt: GcConfig,
        file_ref_manifest: FileRefsManifest,
        limiter: &GcLimiterRef,
        full_file_listing: bool,
        hook: Option<RegionHookRef>,
    ) -> Result<Self> {
        if let Some(first_region_id) = regions_to_gc.keys().next() {
            let table_id = first_region_id.table_id();
            for region_id in regions_to_gc.keys() {
                ensure!(
                    region_id.table_id() == table_id,
                    InvalidRequestSnafu {
                        region_id: *region_id,
                        reason: format!(
                            "Region {} does not belong to table {}",
                            region_id, table_id
                        ),
                    }
                );
            }
        }

        let permit = limiter.permit()?;

        Ok(Self {
            access_layer,
            cache_manager,
            regions: regions_to_gc,
            opt,
            file_ref_manifest,
            _permit: permit,
            full_file_listing,
            hook,
            #[cfg(test)]
            narthex_gc_batch_size: NARTHEX_GC_BATCH_SIZE,
        })
    }

    /// Get tmp ref files for all current regions
    pub async fn read_tmp_ref_files(&self) -> Result<HashMap<RegionId, HashSet<FileRef>>> {
        let mut tmp_ref_files = HashMap::new();
        for (region_id, file_refs) in &self.file_ref_manifest.file_refs {
            tmp_ref_files
                .entry(*region_id)
                .or_insert_with(HashSet::new)
                .extend(file_refs.clone());
            // no need to include manifest files here, as they are already included in region manifest
        }

        Ok(tmp_ref_files)
    }

    /// Run the GC worker in serial mode,
    /// considering list files could be slow and run multiple regions in parallel
    /// may cause too many concurrent listing operations.
    ///
    /// TODO(discord9): consider instead running in parallel mode
    #[common_telemetry::tracing::instrument(
        skip_all,
        fields(region_count = self.regions.len(), full_file_listing = self.full_file_listing)
    )]
    pub async fn run(self) -> Result<GcReport> {
        info!("LocalGcWorker started");
        let _timer = GC_DURATION_SECONDS
            .with_label_values(&["total"])
            .start_timer();
        let now = std::time::Instant::now();

        let mut deleted_files = HashMap::new();
        let mut deleted_indexes = HashMap::new();
        let mut processed_regions = HashSet::new();
        let mut need_retry_regions = HashSet::new();
        let tmp_ref_files = self.read_tmp_ref_files().await?;
        for (region_id, region) in &self.regions {
            let per_region_time = std::time::Instant::now();
            if region.as_ref().map(|r| r.manifest_ctx.current_state())
                == Some(RegionState::Follower)
            {
                return UnexpectedSnafu {
                    reason: format!(
                        "Region {} is in Follower state, should not run GC on follower regions",
                        region_id
                    ),
                }
                .fail();
            }
            let tmp_ref_files = tmp_ref_files
                .get(region_id)
                .cloned()
                .unwrap_or_else(HashSet::new);
            let outcome = self
                .do_region_gc(*region_id, region.clone(), &tmp_ref_files)
                .await?;
            let RegionGcOutcome {
                removed_files,
                extension_cleanup_failed,
                snapshot_changed,
                completed,
            } = outcome;
            let acknowledged = !removed_files.is_empty();
            let index_files = removed_files
                .iter()
                .filter_map(|f| f.index_version().map(|v| (f.file_id(), v)))
                .collect_vec();
            let data_files = removed_files
                .into_iter()
                .filter_map(|f| match f {
                    RemovedFile::File(file_id, _) | RemovedFile::Narthex(file_id) => Some(file_id),
                    RemovedFile::Index(_, _) => None,
                })
                .collect();
            // Don't acknowledge the region as processed until extension cleanup
            // succeeds and the snapshot recheck allows deletion; retry it next
            // pass instead. A fast Narthex batch prefix already acknowledged by
            // the hook and manifest clear is still reported as deleted.
            let retry = extension_cleanup_failed || snapshot_changed;
            if retry {
                need_retry_regions.insert(*region_id);
            }
            if !retry || acknowledged {
                deleted_files.insert(*region_id, data_files);
                deleted_indexes.insert(*region_id, index_files);
            }
            if !retry && completed {
                processed_regions.insert(*region_id);
            }
            debug!(
                "GC for region {} took {} secs.",
                region_id,
                per_region_time.elapsed().as_secs_f32()
            );
        }
        info!(
            "LocalGcWorker finished after {} secs.",
            now.elapsed().as_secs_f32()
        );
        let report = GcReport {
            deleted_files,
            deleted_indexes,
            need_retry_regions,
            processed_regions,
        };
        Ok(report)
    }
}

/// Per-region outcome of [`LocalGcWorker::do_region_gc`].
///
/// An entry safety skip is neither completed nor retried; other unfinished
/// work is retried through `extension_cleanup_failed` or `snapshot_changed`.
pub(crate) struct RegionGcOutcome {
    /// Files acknowledged as removed this pass, and safe to report as deleted.
    pub removed_files: Vec<RemovedFile>,
    /// `true` when the pass is not settled and the caller must retry the region
    /// next pass: a registered extension's `on_region_gc` returned `Err`, the
    /// protection snapshot changed, a narthex artifact directory still holds
    /// objects this pass did not judge, an open region has no collected
    /// manifest version, or a dropped region's directory holds an SST object
    /// written after the listing.
    pub extension_cleanup_failed: bool,
    /// `true` if the manifest snapshot or leadership changed before deletion;
    /// the caller retries the region next pass.
    pub snapshot_changed: bool,
    /// Whether GC proceeded past the entry safety checks. A skipped pass
    /// reports `false` so the metasrv does not acknowledge it as fully listed.
    pub completed: bool,
}

impl LocalGcWorker {
    /// concurrency of listing files per region.
    /// This is used to limit the number of concurrent listing operations and speed up listing
    pub const CONCURRENCY_LIST_PER_FILES: usize = 1024;

    /// Perform GC for the region.
    /// 1. Get all the removed files in delta manifest files and their expel times
    /// 2. List all files in the region dir concurrently
    /// 3. Filter out the files that are still in use or may still be kept for a while
    /// 4. Delete the unused files
    ///
    /// Note that the files that are still in use or may still be kept for a while are not deleted
    /// to avoid deleting files that are still needed.
    #[common_telemetry::tracing::instrument(
        skip_all,
        fields(
            region_id = %region_id,
            full_file_listing = self.full_file_listing,
            region_present = region.is_some()
        )
    )]
    pub(crate) async fn do_region_gc(
        &self,
        region_id: RegionId,
        region: Option<MitoRegionRef>,
        tmp_ref_files: &HashSet<FileRef>,
    ) -> Result<RegionGcOutcome> {
        debug!(
            "Doing gc for region {}, {}",
            region_id,
            if region.is_some() {
                "region found"
            } else {
                "region not found, might be dropped"
            }
        );

        ensure!(
            region.is_some() || self.full_file_listing,
            InvalidRequestSnafu {
                region_id,
                reason: "region not found and full_file_listing is false; refusing GC without full listing".to_string(),
            }
        );

        let manifest = if let Some(region) = &region {
            let manager = region.manifest_ctx.manifest_manager.read().await;
            let manifest = manager.manifest();
            // If the manifest version does not match, skip GC for this region to avoid deleting files that are still in use.
            let file_ref_manifest_version = self
                .file_ref_manifest
                .manifest_version
                .get(&region.region_id())
                .cloned();
            if file_ref_manifest_version != Some(manifest.manifest_version) {
                // should be rare enough(few seconds after leader update manifest version), just skip gc for this region
                warn!(
                    "Tmp ref files manifest version {:?} does not match region {} manifest version {}, skip gc for this region",
                    file_ref_manifest_version,
                    region.region_id(),
                    manifest.manifest_version
                );
                GC_ERRORS_TOTAL
                    .with_label_values(&["manifest_mismatch"])
                    .inc();
                // Metasrv collects no version for a region it treats as dropped, so this may be a
                // retired region whose drop failed. Retry it so metasrv keeps the tombstone until
                // a heartbeat closes the region and GC can remove its directory. A live region
                // that opened after the version was collected only gets one more pass.
                return Ok(RegionGcOutcome {
                    removed_files: vec![],
                    extension_cleanup_failed: file_ref_manifest_version.is_none(),
                    snapshot_changed: false,
                    completed: false,
                });
            }
            // SSTs written for pending tails but not committed yet, and SSTs of a newer
            // manifest, are not in this snapshot, so a full listing would take them for orphans.
            // A lost manifest response leaves the installed snapshot possibly behind storage even
            // when `has_update` misses the delta, so it is not safe to list from either.
            if self.full_file_listing {
                let skip_reason = if manager.committed_manifest_if_certain().is_none() {
                    Some("uncertain_manifest")
                } else if !manifest.pending_tails.is_empty() {
                    Some("pending_tails")
                } else {
                    match manager.has_update().await {
                        Ok(true) => Some("newer_manifest"),
                        Ok(false) => None,
                        Err(e) => {
                            warn!(e; "Failed to check manifest updates of region {}", region_id);
                            Some("list_failed")
                        }
                    }
                };
                if let Some(reason) = skip_reason {
                    info!("Skip full listing GC for region {}: {}", region_id, reason);
                    GC_ERRORS_TOTAL.with_label_values(&[reason]).inc();
                    // Leaving full listing unacknowledged keeps its previous timestamp,
                    // so the next selected GC retries it. Reporting the region in
                    // `need_retry_regions` instead would keep a repartition tombstone
                    // for an active region that has never been repartitioned.
                    return Ok(RegionGcOutcome {
                        removed_files: vec![],
                        extension_cleanup_failed: false,
                        snapshot_changed: false,
                        completed: false,
                    });
                }
            }
            Some(manifest)
        } else {
            None
        };

        let mut all_entries = if let Some(manifest) = &manifest
            && self.full_file_listing
        {
            // do the time consuming listing only when full_file_listing is true(and region is open)
            // and do it first to make sure we have the latest manifest etc.
            self.list_from_object_store(region_id, manifest.files.len())
                .await?
        } else if manifest.is_none() && self.full_file_listing {
            // if region is already dropped, we have no manifest to refer to,
            // so only do gc if `full_file_listing` is true, otherwise just skip it
            // TODO(discord9): is doing one serial listing enough here?
            self.list_from_object_store(region_id, Self::CONCURRENCY_LIST_PER_FILES)
                .await?
        } else {
            vec![]
        };
        if let Some(region) = &region
            && !all_entries.is_empty()
        {
            let active_ids = region.manifest_ctx.write_guard_registry.active_file_ids();
            if !active_ids.is_empty() {
                all_entries.retain(|entry| !is_write_guarded_entry(entry, &active_ids));
            }
        }
        let mode = if self.full_file_listing {
            "full_listing"
        } else {
            "fast"
        };
        GC_RUNS_TOTAL.with_label_values(&[mode]).inc();

        let recently_removed_files = if let Some(manifest) = &manifest {
            self.get_removed_files_expel_times(manifest).await?
        } else {
            Default::default()
        };

        if recently_removed_files.is_empty() {
            // no files to remove, skip
            debug!("No recently removed files to gc for region {}", region_id);
        }

        let removed_file_cnt = recently_removed_files
            .values()
            .map(|s| s.len())
            .sum::<usize>();

        let in_manifest = manifest
            .as_ref()
            .map(|manifest| {
                manifest
                    .all_files()
                    .map(|file| (file.file_id, file.index_version()))
                    .collect::<HashMap<_, _>>()
            })
            .unwrap_or_default();

        let is_region_dropped = region.is_none();

        let in_tmp_ref = tmp_ref_files
            .iter()
            .map(|file_ref| (file_ref.file_id, file_ref.index_version))
            .collect::<HashSet<_>>();

        let DeletableFiles {
            files: mut deletable_files,
            narthex_parts,
            deferred_unknown: deferred_unknown_files,
        } = self
            .list_to_be_deleted_files(
                region_id,
                is_region_dropped,
                &in_manifest,
                &in_tmp_ref,
                recently_removed_files,
                all_entries,
            )
            .await?;

        info!(
            "gc: for region{}{region_id}: In manifest file cnt: {}, Tmp ref file cnt: {}, recently removed files: {}, Unused files to delete count: {}",
            if region.is_none() {
                "(region dropped)"
            } else {
                ""
            },
            in_manifest.len(),
            tmp_ref_files.len(),
            removed_file_cnt,
            deletable_files.len(),
        );
        debug!(
            "gc: deletable files for region {}: {:?}",
            region_id, &deletable_files
        );

        debug!(
            "Found {} unused index files to delete for region {}",
            deletable_files.len(),
            region_id
        );

        if !self.full_file_listing
            && let (Some(live), Some(snapshot)) = (&region, &manifest)
            && deletable_files
                .iter()
                .any(|f| matches!(f, RemovedFile::Narthex(_)))
        {
            return self
                .delete_narthex_batches(
                    live,
                    snapshot.manifest_version,
                    deletable_files,
                    self.narthex_gc_batch_size(),
                )
                .await;
        }

        // An ingestion can commit an SST while we list. Never hold the manifest
        // lock across remote deletion.
        let snapshot_changed = !deletable_files.is_empty()
            && if let (Some(region), Some(snapshot)) = (&region, &manifest) {
                Self::snapshot_changed(region, snapshot.manifest_version).await
                    || self.full_file_listing
                        && region
                            .manifest_ctx
                            .manifest_manager
                            .read()
                            .await
                            .committed_manifest_if_certain()
                            .is_none()
            } else {
                false
            };
        let delete_timer = GC_DURATION_SECONDS
            .with_label_values(&["delete_files"])
            .start_timer();
        let narthex_cleanup_pending = if snapshot_changed {
            debug!(
                "gc: region {} changed after the manifest snapshot, deferring deletion",
                region_id
            );
            deletable_files.clear();
            false
        } else {
            let (pending, _) = self
                .delete_files(region_id, &deletable_files, &narthex_parts, false)
                .await?;
            if pending {
                info!(
                    "gc: a narthex artifact directory of region {} still holds objects this pass did not judge, deferring its reclamation",
                    region_id
                );
            } else {
                debug!(
                    "Successfully deleted {} unused files for region {}",
                    deletable_files.len(),
                    region_id
                );
            }
            pending
        };

        drop(delete_timer);

        // Nothing else reclaims the manifest and the drop marker of a dropped region. Remove the
        // directory before notifying extensions, which may check whether it is gone. A
        // referenced SST keeps it until the pass after the reference goes away. The recursive
        // delete may also take a Parquet file written after its check. Only the retired region
        // publishes Parquet files here, and it publishes none once it enters staging, so such a
        // file is referenced by no region.
        let mut dropped_dir_pending = false;
        if region.is_none() {
            let region_dir = self.access_layer.build_region_dir(region_id);
            if !remove_region_dir_once(&region_dir, self.access_layer.object_store(), false).await?
                && tmp_ref_files.is_empty()
                && !narthex_cleanup_pending
            {
                // An SST object written after the listing is reclaimed by the next pass.
                dropped_dir_pending = self.has_listed_sst_object(&region_dir).await?;
                if !dropped_dir_pending {
                    warn!(
                        "gc: dropped region {} keeps SST objects outside the paths GC lists, its directory is left behind",
                        region_id
                    );
                }
            }
        }

        let extension_cleanup_failed = self
            .finish_gc_batch(region_id, region.as_ref(), &deletable_files)
            .await?;

        // A dropped region is rediscovered only through its meta-srv tombstone.
        // Young unknown objects must keep that tombstone (retry) until they are
        // actually reclaimed; reporting success here would let the procedure drop
        // the tombstone and leak them. Hook-protected candidates no longer appear
        // here since the pre-pass protection filtering was removed on main.
        let dropped_files_deferred = region.is_none() && deferred_unknown_files;
        let retry = extension_cleanup_failed
            || dropped_files_deferred
            || narthex_cleanup_pending
            || dropped_dir_pending;

        Ok(RegionGcOutcome {
            removed_files: if retry || snapshot_changed {
                vec![]
            } else {
                deletable_files
            },
            extension_cleanup_failed: retry,
            snapshot_changed,
            completed: true,
        })
    }

    fn narthex_gc_batch_size(&self) -> usize {
        #[cfg(test)]
        {
            self.narthex_gc_batch_size
        }
        #[cfg(not(test))]
        {
            NARTHEX_GC_BATCH_SIZE
        }
    }

    async fn snapshot_changed(region: &MitoRegionRef, version: ManifestVersion) -> bool {
        let manager = region.manifest_ctx.manifest_manager.read().await;
        // Fast GC only uses files tracked by the installed manifest, so an
        // uncertain response flag alone does not change that snapshot. A stopped
        // manager, on the other hand, may hide a newer manifest on storage or a
        // region being removed. Full listings have already required a certain
        // manifest before they reach this recheck.
        manager.is_stopped()
            || manager.manifest().manifest_version != version
            || !matches!(region.state(), RegionState::Leader(_))
    }

    // Only live, manifest-tracked Narthex GC can acknowledge progress in chunks.
    // Full listings need a single extension reconciliation after the full inventory.
    async fn delete_narthex_batches(
        &self,
        region: &MitoRegionRef,
        snapshot_version: ManifestVersion,
        files: Vec<RemovedFile>,
        batch_size: usize,
    ) -> Result<RegionGcOutcome> {
        let region_id = region.region_id();
        let mut done = 0;
        let parts = NarthexParts::new();
        for batch in files.chunks(batch_size) {
            // A later candidate may have become live during deletion or the hook.
            // Clearing completed batches does not advance the manifest version.
            if Self::snapshot_changed(region, snapshot_version).await {
                return Ok(RegionGcOutcome {
                    removed_files: files.into_iter().take(done).collect(),
                    extension_cleanup_failed: false,
                    snapshot_changed: true,
                    completed: false,
                });
            }
            let start = std::time::Instant::now();
            let timer = GC_DURATION_SECONDS
                .with_label_values(&["delete_files"])
                .start_timer();
            let (_, counts) = self.delete_files(region_id, batch, &parts, true).await?;
            drop(timer);
            if self.finish_gc_batch(region_id, Some(region), batch).await? {
                return Ok(RegionGcOutcome {
                    removed_files: files.into_iter().take(done).collect(),
                    extension_cleanup_failed: true,
                    snapshot_changed: false,
                    completed: false,
                });
            }
            counts.inc_metrics();
            done += batch.len();
            info!(
                "Narthex GC region {region_id} cleared {done}/{} records, batch {} in {:.3}s",
                files.len(),
                batch.len(),
                start.elapsed().as_secs_f64()
            );
        }
        Ok(RegionGcOutcome {
            removed_files: files,
            extension_cleanup_failed: false,
            snapshot_changed: false,
            completed: true,
        })
    }

    /// Returns true if extension cleanup failed and the batch must be retried.
    async fn finish_gc_batch(
        &self,
        region_id: RegionId,
        region: Option<&MitoRegionRef>,
        deletable_files: &[RemovedFile],
    ) -> Result<bool> {
        // Notify extensions so they can clean up sidecar files. Fire when there
        // are removed files, or on a full-listing pass (lets extensions reconcile
        // orphans even when mito deleted nothing). Cleanup is always scoped to
        // `removed_files`; see `RegionGcInfo`.
        let extension_cleanup_failed = if let Some(hook) = &self.hook
            && (!deletable_files.is_empty() || self.full_file_listing)
        {
            let region_metadata = region.map(|r| r.metadata());
            let result = hook
                .on_region_gc(
                    region_id,
                    region_metadata.as_ref(),
                    &self.access_layer,
                    &RegionGcInfo {
                        removed_files: deletable_files,
                        is_region_dropped: region.is_none(),
                        full_file_listing: self.full_file_listing,
                    },
                )
                .await;
            if let Err(err) = result {
                warn!(
                    err;
                    "Region hook on_region_gc failed for region {}, will retry on the next GC pass",
                    region_id
                );
                true
            } else {
                false
            }
        } else {
            false
        };

        // Defer clearing the manifest tracking until the extension succeeds, so
        // a failed live-region cleanup is replayed next pass. (Dropped regions
        // have no manifest.)
        if !extension_cleanup_failed && let Some(region) = region {
            let _update_timer = GC_DURATION_SECONDS
                .with_label_values(&["update_manifest"])
                .start_timer();
            self.update_manifest_removed_files(region, deletable_files.to_vec())
                .await?;
        }

        Ok(extension_cleanup_failed)
    }

    /// Whether `region_dir` holds a Parquet or narthex object that a full listing judges.
    async fn has_listed_sst_object(&self, region_dir: &str) -> Result<bool> {
        let mut lister = self
            .access_layer
            .object_store()
            .lister_with(region_dir)
            .recursive(true)
            .await
            .context(OpenDalSnafu)?;
        while let Some(entry) = lister.try_next().await.context(OpenDalSnafu)? {
            let listed = if let Some(file_id) = location::parse_narthex_file_id(entry.path()) {
                narthex_object_dir(region_dir, file_id, entry.path()).is_some()
            } else {
                // The full listing collects Parquet files only from the region root, and GC
                // deletes them by the canonical name of the parsed ID.
                location::parent_dir(entry.path().trim_start_matches('/'))
                    == Some(region_dir.trim_start_matches('/'))
                    && matches!(
                        location::parse_sst_object_path(entry.name()),
                        Ok((file_id, SstObjectType::Parquet)) if entry.name() == location::sst_file_name(file_id)
                    )
            };
            if listed {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Deletes `removed_files` and reclaims their narthex artifacts.
    ///
    /// Returns whether a narthex artifact still needs a later pass to reclaim it
    /// and the deletion counts. With `defer_metrics`, the caller records the
    /// counts itself once it acknowledges the batch.
    #[common_telemetry::tracing::instrument(
        skip_all,
        fields(region_id = %region_id, removed_file_count = removed_files.len())
    )]
    async fn delete_files(
        &self,
        region_id: RegionId,
        removed_files: &[RemovedFile],
        narthex_parts: &NarthexParts,
        defer_metrics: bool,
    ) -> Result<(bool, DeletedFileCounts)> {
        let mut index_ids = vec![];
        let file_pairs = removed_files
            .iter()
            .filter_map(|f| match f {
                RemovedFile::Narthex(_) => None,
                RemovedFile::File(file_id, v) => Some((*file_id, v.unwrap_or(0))),
                RemovedFile::Index(file_id, index_version) => {
                    let region_index_id =
                        RegionIndexId::new(RegionFileId::new(region_id, *file_id), *index_version);
                    index_ids.push(region_index_id);
                    None
                }
            })
            .collect_vec();
        delete_files(
            region_id,
            &file_pairs,
            true,
            &self.access_layer,
            &self.cache_manager,
        )
        .await?;

        let mut ids = removed_files.iter().filter_map(|f| match f {
            RemovedFile::Narthex(id) => Some(*id),
            _ => None,
        });
        let mut narthex_cleanup_pending = false;
        let mut counts = DeletedFileCounts {
            parquet: file_pairs.len() as u64,
            ..Default::default()
        };
        let mut deletes = futures::stream::FuturesUnordered::new();
        loop {
            while deletes.len() < NARTHEX_DELETE_CONCURRENCY {
                let Some(id) = ids.next() else { break };
                deletes.push(self.delete_narthex_id(region_id, id, narthex_parts));
            }
            let Some(result) = deletes.next().await else {
                break;
            };
            if result? {
                narthex_cleanup_pending = true;
            } else {
                counts.narthex += 1;
            }
        }
        if !defer_metrics {
            counts.inc_metrics();
        }

        if !index_ids.is_empty() {
            delete_indexes(&index_ids, &self.access_layer, &self.cache_manager)
                .await
                .inspect_err(|_| {
                    GC_ERRORS_TOTAL.with_label_values(&["delete_failed"]).inc();
                })?;
            counts.index = index_ids.len() as u64;
            if !defer_metrics {
                DeletedFileCounts {
                    index: counts.index,
                    ..Default::default()
                }
                .inc_metrics();
            }
        }

        Ok((narthex_cleanup_pending, counts))
    }

    /// A full listing must only remove the parts it actually inspected.
    async fn delete_narthex_id(
        &self,
        region_id: RegionId,
        id: FileId,
        narthex_parts: &NarthexParts,
    ) -> Result<bool> {
        let mut pending = false;
        match narthex_parts.get(&id) {
            Some(directories) => {
                for (dir, parts) in directories {
                    match self
                        .access_layer
                        .delete_narthex_artifact_parts(dir, parts)
                        .await?
                    {
                        NarthexDirCleanup::Removed => {
                            debug!("Deleted Narthex directory {dir} for region {region_id}");
                        }
                        NarthexDirCleanup::Pending => pending = true,
                    }
                }
            }
            // Fast mode has no listing snapshot and only reclaims artifacts
            // past their lingering time, so no writer appends here. Their
            // individually cached objects age out with the generation.
            None if !self.full_file_listing => {
                self.access_layer
                    .delete_narthex_artifact(region_id, id)
                    .await?;
                debug!("Deleted Narthex artifact {id} for region {region_id}");
            }
            None => {
                return UnexpectedSnafu {
                    reason: format!("Missing GC inventory for Narthex artifact {id}"),
                }
                .fail();
            }
        }
        Ok(pending)
    }

    /// Update region manifest for clear the actually deleted files
    #[common_telemetry::tracing::instrument(
        skip_all,
        fields(region_id = %region.region_id(), deleted_file_count = deleted_files.len())
    )]
    async fn update_manifest_removed_files(
        &self,
        region: &MitoRegionRef,
        deleted_files: Vec<RemovedFile>,
    ) -> Result<()> {
        let deleted_file_cnt = deleted_files.len();
        debug!(
            "Trying to update manifest for {deleted_file_cnt} removed files for region {}",
            region.region_id()
        );

        let mut manager = region.manifest_ctx.manifest_manager.write().await;
        let cnt = deleted_files.len();
        manager.clear_deleted_files(deleted_files);
        debug!(
            "Updated region_id={} region manifest to clear {cnt} deleted files",
            region.region_id(),
        );

        Ok(())
    }

    /// Get all the removed files in delta manifest files and their expel times.
    /// The expel time is the time when the file is considered as removed.
    /// Which is the last modified time of delta manifest which contains the remove action.
    ///
    pub async fn get_removed_files_expel_times(
        &self,
        region_manifest: &Arc<RegionManifest>,
    ) -> Result<BTreeMap<Timestamp, HashSet<RemovedFile>>> {
        let mut ret = BTreeMap::new();
        for files in &region_manifest.removed_files.removed_files {
            let expel_time = Timestamp::new_millisecond(files.removed_at);
            let set = ret.entry(expel_time).or_insert_with(HashSet::new);
            set.extend(files.files.iter().cloned());
        }

        Ok(ret)
    }

    /// Create partitioned listers for concurrent file listing based on concurrency level.
    /// Returns a vector of (lister, end_boundary) pairs for parallel processing.
    async fn partition_region_files(
        store: &ObjectStore,
        region_dir: &str,
        concurrency: usize,
    ) -> Result<Vec<(Lister, Option<String>)>> {
        // A cursor alone does not guarantee ordered pages. In particular, the first
        // FS listing streams read_dir order and includes the region directory itself.
        let info = store.info();
        if concurrency <= 1
            || !info.capability().list_with_start_after()
            || !matches!(
                info.scheme(),
                S3_SCHEME | GCS_SCHEME | OSS_SCHEME | MEMORY_SCHEME
            )
        {
            return Ok(vec![(
                store.lister(region_dir).await.context(OpenDalSnafu)?,
                None,
            )]);
        }

        let partitions = gen_partition_from_concurrency(concurrency);
        let mut listers = Vec::with_capacity(partitions.len() + 1);
        let mut lister = store.lister_with(region_dir);
        for end in partitions {
            // OpenDAL's cursor is an operator-relative key, not a file name.
            let boundary = format!("{}{end}", region_dir.trim_start_matches('/'));
            let current = lister.await.context(OpenDalSnafu)?;
            lister = store.lister_with(region_dir).start_after(&boundary);
            listers.push((current, Some(boundary)));
        }
        listers.push((lister.await.context(OpenDalSnafu)?, None));

        Ok(listers)
    }

    /// List all files in the region directory.
    /// Returns a vector of all file entries found.
    /// This might take a long time if there are many files in the region directory.
    #[common_telemetry::tracing::instrument(
        skip_all,
        fields(region_id = %region_id, file_cnt_hint = file_cnt_hint)
    )]
    async fn list_from_object_store(
        &self,
        region_id: RegionId,
        file_cnt_hint: usize,
    ) -> Result<Vec<Entry>> {
        let _timer = GC_DURATION_SECONDS
            .with_label_values(&["list_files"])
            .start_timer();
        let start = tokio::time::Instant::now();
        let concurrency = (file_cnt_hint / Self::CONCURRENCY_LIST_PER_FILES)
            .max(1)
            .min(self.opt.max_concurrent_lister_per_gc_job);

        let region_dir = self.access_layer.build_region_dir(region_id);
        let listers = Self::partition_region_files(
            self.access_layer.object_store(),
            &region_dir,
            concurrency,
        )
        .await
        .inspect_err(|_| {
            GC_ERRORS_TOTAL.with_label_values(&["list_failed"]).inc();
        })?;
        let lister_cnt = listers.len();

        // Concurrently list Parquet files and samples directories at the region root.
        let mut all_entries = Self::list_region_files_concurrent(listers)
            .await
            .inspect_err(|_| {
                GC_ERRORS_TOTAL.with_label_values(&["list_failed"]).inc();
            })?;
        let root_cnt = all_entries.len();

        // Flat-list index/ for Puffin files and series index directories.
        let index_entries = self
            .list_region_index_files(region_id)
            .await
            .inspect_err(|_| {
                GC_ERRORS_TOTAL.with_label_values(&["list_failed"]).inc();
            })?;
        let index_cnt = index_entries.len();
        all_entries.extend(index_entries);
        // Only descend into artifact directories, not index/blob/staging/cache directories.
        let mut narthex_dirs = Vec::new();
        all_entries.retain(|entry| {
            if entry.metadata().is_dir() {
                narthex_dirs.push(entry.path().to_string());
                false
            } else {
                true
            }
        });
        for dir in narthex_dirs {
            let mut lister = self
                .access_layer
                .object_store()
                .lister_with(&dir)
                .recursive(true)
                .await
                .context(OpenDalSnafu)?;
            let mut empty = true;
            while let Some(entry) = lister.try_next().await.context(OpenDalSnafu)? {
                // Filesystem listings include the directory itself.
                if entry.metadata().is_dir() && entry.path() == dir {
                    continue;
                }
                empty = false;
                if entry.metadata().is_file() {
                    all_entries.push(entry);
                }
            }
            if empty {
                // Non-recursive deletion cannot remove objects from a concurrent writer.
                if let Err(error) = self.access_layer.object_store().delete(&dir).await {
                    debug!("Could not remove empty narthex directory {dir}: {error}");
                }
            }
        }
        info!(
            "gc: full listing mode cost {} secs using {lister_cnt} lister for root={root_cnt} index={index_cnt} files in region {}.",
            start.elapsed().as_secs_f64(),
            region_id
        );
        Ok(all_entries)
    }

    /// Flat-list Puffin files and Narthex series index directories from `region_dir/index/`.
    /// If the index directory does not exist, returns an empty vec without error.
    async fn list_region_index_files(&self, region_id: RegionId) -> Result<Vec<Entry>> {
        let region_dir = self.access_layer.build_region_dir(region_id);
        let index_dir = location::index_dir(&region_dir);

        let mut lister = match self
            .access_layer
            .object_store()
            .lister_with(&index_dir)
            .await
        {
            Ok(l) => l,
            Err(e) if e.kind() == ErrorKind::NotFound => {
                // Index dir may not exist — that's fine, just log and return empty.
                // object-store backends (especially filesystem) may error on
                // non-existent directories.
                debug!(
                    "Index directory not found for region {}: {}. Treating as empty.",
                    region_id, e
                );
                return Ok(vec![]);
            }
            Err(e) => return Err(e).context(OpenDalSnafu),
        };

        let mut entries = Vec::new();
        while let Some(entry) = lister.next().await {
            let entry = entry.context(OpenDalSnafu)?;
            if (entry.metadata().is_file() && entry.name().ends_with(".puffin"))
                || (entry.metadata().is_dir() && location::is_narthex_file_dir(entry.path()))
            {
                entries.push(entry);
            }
        }

        Ok(entries)
    }

    /// Concurrently list all files in the region directory using the provided listers.
    /// Returns a vector of all file entries found across all partitions.
    async fn list_region_files_concurrent(
        listers: Vec<(Lister, Option<String>)>,
    ) -> Result<Vec<Entry>> {
        let mut tasks = tokio::task::JoinSet::new();

        for (lister, end) in listers {
            tasks.spawn(
                async move { Self::list_region_partition(lister, end.as_deref()).await }
                    .instrument(common_telemetry::tracing::info_span!("gc_list_partition")),
            );
        }

        let mut all_entries = Vec::new();
        while let Some(result) = tasks.join_next().await {
            all_entries.extend(result.context(JoinSnafu)??);
        }

        Ok(all_entries)
    }

    async fn list_region_partition(
        mut lister: impl tokio_stream::Stream<Item = object_store::Result<Entry>> + Unpin,
        end: Option<&str>,
    ) -> Result<Vec<Entry>> {
        let mut entries = Vec::new();
        while let Some(entry) = lister.try_next().await.context(OpenDalSnafu)? {
            // The next partition starts strictly after this key, so this one owns equality.
            if end.is_some_and(|end| entry.path() > end) {
                // OpenDAL emits common prefixes before the files on each S3/GCS/OSS
                // page. A later prefix can precede an in-range file on the same page.
                // Only a file beyond the end puts the rest of this and later pages past it.
                if entry.metadata().is_file() {
                    break;
                }
                continue;
            }
            if entry.metadata().is_file() || location::is_narthex_file_dir(entry.path()) {
                entries.push(entry);
            }
        }
        Ok(entries)
    }

    #[allow(clippy::too_many_arguments)]
    fn filter_deletable_files(
        &self,
        region_id: RegionId,
        is_region_dropped: bool,
        entries: Vec<Entry>,
        in_manifest: &HashMap<FileId, Option<IndexVersion>>,
        in_tmp_ref: &HashSet<(FileId, Option<IndexVersion>)>,
        may_linger_files: &HashSet<&RemovedFile>,
        eligible_for_delete: &HashSet<&RemovedFile>,
        unknown_file_may_linger_until: chrono::DateTime<chrono::Utc>,
    ) -> DeletableFiles {
        let mut ready_for_delete = vec![];
        let mut narthex_parts = NarthexParts::new();
        let mut deferred_unknown = false;
        let region_dir = self.access_layer.build_region_dir(region_id);
        let index_dir = location::index_dir(&region_dir);
        // Every index-version reader needs the same Parquet file.
        let referenced_ssts: HashSet<_> = in_tmp_ref.iter().map(|(file_id, _)| *file_id).collect();

        let may_linger_files: HashMap<FileId, HashSet<&RemovedFile>> = may_linger_files
            .iter()
            .fold(HashMap::new(), |mut acc, file| {
                let indices = acc.entry(file.file_id()).or_default();
                indices.insert(file);
                acc
            });

        let eligible_for_delete: HashMap<FileId, HashSet<&RemovedFile>> = eligible_for_delete
            .iter()
            .fold(HashMap::new(), |mut acc, file| {
                let indices = acc.entry(file.file_id()).or_default();
                indices.insert(file);
                acc
            });

        // Every listed object must be eligible before deleting an artifact. In
        // particular, an old part cannot bypass a younger manifest's grace period.
        let mut narthex_eligibility: HashMap<FileId, bool> = HashMap::new();
        for entry in entries {
            if let Some(file_id) = location::parse_narthex_file_id(entry.path()) {
                let Some(dir) = narthex_object_dir(&region_dir, file_id, entry.path()) else {
                    debug!(
                        "gc: {} is not in the canonical directory of narthex artifact {}, leaving it alone",
                        entry.path(),
                        file_id
                    );
                    continue;
                };
                let in_manifest = in_manifest.contains_key(&file_id);
                let in_tmp_ref = referenced_ssts.contains(&file_id);
                let linger = may_linger_files.contains_key(&file_id);
                let eligible = eligible_for_delete.contains_key(&file_id);
                deferred_unknown |= is_deferred_unknown_file(
                    in_manifest,
                    in_tmp_ref,
                    linger,
                    eligible,
                    is_region_dropped,
                    &entry,
                    unknown_file_may_linger_until,
                );
                let delete = should_delete_file(
                    in_manifest,
                    in_tmp_ref,
                    linger,
                    eligible,
                    is_region_dropped,
                    &entry,
                    unknown_file_may_linger_until,
                );
                *narthex_eligibility.entry(file_id).or_insert(true) &= delete;
                if delete {
                    narthex_parts
                        .entry(file_id)
                        .or_default()
                        .entry(dir.to_string())
                        .or_default()
                        .push(entry.path().to_string());
                }
                continue;
            }
            if entry.name() == DROPPING_MARKER_FILE {
                continue;
            }
            let parent = location::parent_dir(entry.path().trim_start_matches('/'));
            if parent != Some(region_dir.trim_start_matches('/'))
                && parent != Some(index_dir.trim_start_matches('/'))
            {
                continue;
            }

            let (file_id, file_type) = match location::parse_sst_object_path(entry.name()) {
                Ok((file_id, file_type)) => (file_id, file_type),
                Err(err) => {
                    error!(err; "Failed to parse file id from path: {}", entry.name());
                    // if we can't parse the file id, it means it's not a sst or index file
                    // shouldn't delete it because we don't know what it is
                    GC_SKIPPED_UNPARSABLE_FILES.inc();
                    continue;
                }
            };

            let should_delete = match file_type {
                SstObjectType::Parquet => {
                    let is_in_manifest = in_manifest.contains_key(&file_id);
                    let is_in_tmp_ref = referenced_ssts.contains(&file_id);
                    let is_linger = may_linger_files.contains_key(&file_id);
                    let is_eligible_for_delete = eligible_for_delete.contains_key(&file_id);

                    deferred_unknown |= is_deferred_unknown_file(
                        is_in_manifest,
                        is_in_tmp_ref,
                        is_linger,
                        is_eligible_for_delete,
                        is_region_dropped,
                        &entry,
                        unknown_file_may_linger_until,
                    );
                    should_delete_file(
                        is_in_manifest,
                        is_in_tmp_ref,
                        is_linger,
                        is_eligible_for_delete,
                        is_region_dropped,
                        &entry,
                        unknown_file_may_linger_until,
                    )
                }
                SstObjectType::Puffin(version) => {
                    let is_in_manifest = in_manifest.get(&file_id) == Some(&Some(version));
                    let is_in_tmp_ref = in_tmp_ref.contains(&(file_id, Some(version)));
                    let is_linger = may_linger_files
                        .get(&file_id)
                        .map(|files| files.contains(&&RemovedFile::Index(file_id, version)))
                        .unwrap_or(false);
                    let is_eligible_for_delete = eligible_for_delete
                        .get(&file_id)
                        .map(|files| files.contains(&&RemovedFile::Index(file_id, version)))
                        .unwrap_or(false);

                    deferred_unknown |= is_deferred_unknown_file(
                        is_in_manifest,
                        is_in_tmp_ref,
                        is_linger,
                        is_eligible_for_delete,
                        is_region_dropped,
                        &entry,
                        unknown_file_may_linger_until,
                    );
                    should_delete_file(
                        is_in_manifest,
                        is_in_tmp_ref,
                        is_linger,
                        is_eligible_for_delete,
                        is_region_dropped,
                        &entry,
                        unknown_file_may_linger_until,
                    )
                }
            };

            if should_delete {
                let removed_file = match file_type {
                    SstObjectType::Parquet => {
                        // notice this cause we don't track index version for parquet files
                        // since entries comes from listing, we can't get index version from path
                        RemovedFile::File(file_id, None)
                    }
                    SstObjectType::Puffin(version) => {
                        GC_ORPHANED_INDEX_FILES.inc();
                        RemovedFile::Index(file_id, version)
                    }
                };
                ready_for_delete.push(removed_file);
            }
        }
        ready_for_delete.extend(
            narthex_eligibility
                .into_iter()
                .filter_map(|(id, eligible)| eligible.then_some(RemovedFile::Narthex(id))),
        );
        DeletableFiles {
            files: ready_for_delete,
            narthex_parts,
            deferred_unknown,
        }
    }

    /// List files to be deleted based on their presence in the manifest, temporary references, and recently removed files.
    /// Returns a vector of `RemovedFile` that are eligible for deletion.
    ///
    /// When `full_file_listing` is false, this method will only delete (subset of) files tracked in
    /// `recently_removed_files`, which significantly
    /// improves performance. When `full_file_listing` is true, it read from `all_entries` to find
    /// and delete orphan files (files not tracked in the manifest).
    ///
    pub async fn list_to_be_deleted_files(
        &self,
        region_id: RegionId,
        is_region_dropped: bool,
        in_manifest: &HashMap<FileId, Option<IndexVersion>>,
        in_tmp_ref: &HashSet<(FileId, Option<IndexVersion>)>,
        recently_removed_files: BTreeMap<Timestamp, HashSet<RemovedFile>>,
        all_entries: Vec<Entry>,
    ) -> Result<DeletableFiles> {
        let now = chrono::Utc::now();
        let may_linger_until = self
            .opt
            .lingering_time
            .map(|lingering_time| {
                chrono::Duration::from_std(lingering_time)
                    .with_context(|_| DurationOutOfRangeSnafu {
                        input: lingering_time,
                    })
                    .map(|t| now - t)
            })
            .transpose()?;

        let unknown_file_may_linger_until = now
            - chrono::Duration::from_std(self.opt.unknown_file_lingering_time).with_context(
                |_| DurationOutOfRangeSnafu {
                    input: self.opt.unknown_file_lingering_time,
                },
            )?;

        // files that may linger, which means they are not in use but may still be kept for a while
        let threshold =
            may_linger_until.map(|until| Timestamp::new_millisecond(until.timestamp_millis()));
        // TODO(discord9): if region is already closed, maybe handle threshold differently?
        // is consider all files to be recently removed acceptable?
        let mut recently_removed_files = recently_removed_files;
        let may_linger_files = match threshold {
            Some(threshold) => recently_removed_files.split_off(&threshold),
            None => BTreeMap::new(),
        };
        debug!("may_linger_files: {:?}", may_linger_files);

        let all_may_linger_files = may_linger_files.values().flatten().collect::<HashSet<_>>();

        // known files(tracked in removed files field) that are eligible for removal
        // (passed lingering time)
        let eligible_for_removal = recently_removed_files
            .values()
            .flatten()
            .collect::<HashSet<_>>();

        // When full_file_listing is false, skip expensive list operations and only delete
        // files that are tracked in recently_removed_files
        if !self.full_file_listing {
            let referenced_ssts: HashSet<_> =
                in_tmp_ref.iter().map(|(file_id, _)| *file_id).collect();
            // Only delete files that:
            // 1. Are in recently_removed_files (tracked in manifest)
            // 2. Are not in use(in manifest or tmp ref)
            // 3. Have passed the lingering time
            let files_to_delete: Vec<RemovedFile> = eligible_for_removal
                .iter()
                .filter(|file| {
                    let in_use = match file {
                        RemovedFile::File(file_id, _) | RemovedFile::Narthex(file_id) => {
                            in_manifest.contains_key(file_id) || referenced_ssts.contains(file_id)
                        }
                        RemovedFile::Index(file_id, version) => {
                            in_manifest.get(file_id) == Some(&Some(*version))
                                || in_tmp_ref.contains(&(*file_id, Some(*version)))
                        }
                    };
                    !in_use
                })
                .map(|&f| f.clone())
                .collect();

            info!(
                "gc: fast mode (no full listing) for region {}, found {} files to delete from manifest",
                region_id,
                files_to_delete.len()
            );

            return Ok(DeletableFiles {
                files: files_to_delete,
                narthex_parts: HashMap::new(),
                deferred_unknown: false,
            });
        }

        // Full file listing mode: get the full list of files from object store

        // Step 3: Filter files to determine which ones can be deleted
        Ok(self.filter_deletable_files(
            region_id,
            is_region_dropped,
            all_entries,
            in_manifest,
            in_tmp_ref,
            &all_may_linger_files,
            &eligible_for_removal,
            unknown_file_may_linger_until,
        ))
    }
}

/// Generate partition prefixes based on concurrency and
/// assume file names are evenly-distributed uuid string,
/// to evenly distribute files across partitions.
/// For example, if concurrency is 2, partition prefixes will be:
/// ["8"] so it divide uuids into two partitions based on the first character.
/// If concurrency is 32, partition prefixes will be:
/// ["08", "10", "18", "20", "28", "30", "38" ..., "f0", "f8"]
/// if concurrency is 1, it returns an empty vector.
///
fn gen_partition_from_concurrency(concurrency: usize) -> Vec<String> {
    let n = concurrency.next_power_of_two();
    if n <= 1 {
        return vec![];
    }

    // `d` is the number of hex characters required to build the partition key.
    // `p` is the total number of possible values for a key of length `d`.
    // We need to find the smallest `d` such that 16^d >= n.
    let mut d = 0;
    let mut p: u128 = 1;
    while p < n as u128 {
        p *= 16;
        d += 1;
    }

    let total_space = p;
    let step = total_space / n as u128;

    (1..n)
        .map(|i| {
            let boundary = i as u128 * step;
            format!("{:0width$x}", boundary, width = d)
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[rstest::rstest]
    #[tokio::test]
    async fn test_gc_lists_each_partition_file_once(#[values(false, true)] supports_cursor: bool) {
        use object_store::layers::CapabilityOverrideLayer;
        use object_store::services::Memory;

        let store =
            ObjectStore::new(Memory::default())
                .unwrap()
                .layer(CapabilityOverrideLayer::new(move |capability| {
                    capability.with_list_with_start_after(supports_cursor)
                }));
        let dir = "/data/region/";
        let names = [
            "0.parquet",
            "4",
            "4.parquet",
            "8.parquet",
            "c.parquet",
            "f.parquet",
        ];
        for name in names {
            store.write(&format!("{dir}{name}"), "sst").await.unwrap();
        }
        let listers = LocalGcWorker::partition_region_files(&store, dir, 4)
            .await
            .unwrap();
        assert_eq!(listers.len(), if supports_cursor { 4 } else { 1 });
        let entries = LocalGcWorker::list_region_files_concurrent(listers)
            .await
            .unwrap();
        let mut listed: Vec<_> = entries.iter().map(|entry| entry.name()).collect();
        listed.sort_unstable();
        assert_eq!(listed, names);
    }

    #[tokio::test]
    async fn test_gc_lists_filesystem_data_directory_once() {
        use common_test_util::temp_dir::create_temp_dir;
        use object_store::services::Fs;

        let tmp = create_temp_dir("gc-list-data");
        let store = ObjectStore::new(Fs::default().root(&tmp.path().to_string_lossy())).unwrap();
        let dir = "/region/42/data/";
        let samples = "90000000-0000-0000-0000-000000000000/";
        for name in ["f.parquet", "0.parquet", "8.parquet", "4.parquet"] {
            store.write(&format!("{dir}{name}"), "sst").await.unwrap();
        }
        store
            .write(&format!("{dir}{samples}part-0.samples"), "part")
            .await
            .unwrap();

        let listers = LocalGcWorker::partition_region_files(&store, dir, 4)
            .await
            .unwrap();
        let entries = LocalGcWorker::list_region_files_concurrent(listers)
            .await
            .unwrap();
        let mut listed: Vec<_> = entries.iter().map(|entry| entry.name()).collect();
        listed.sort_unstable();
        assert_eq!(
            listed,
            ["0.parquet", "4.parquet", "8.parquet", samples, "f.parquet"]
        );
    }

    #[tokio::test]
    async fn test_gc_partition_lists_files_after_out_of_range_directory() {
        use object_store::services::Memory;

        let store = ObjectStore::new(Memory::default()).unwrap();
        let samples = "10000000-0000-0000-0000-000000000000/";
        let later_samples = "f0000000-0000-0000-0000-000000000000/";
        for dir in [samples, later_samples] {
            store
                .write(&format!("region/{dir}part-0.samples"), "part")
                .await
                .unwrap();
        }
        for file in ["2.parquet", "7.parquet", "9.parquet"] {
            store.write(&format!("region/{file}"), "sst").await.unwrap();
        }
        // Model a delimited cloud page: all common prefixes, then its files in key order.
        let mut page = store.list("region/").await.unwrap();
        page.sort_unstable_by(|a, b| {
            (a.metadata().is_file(), a.path()).cmp(&(b.metadata().is_file(), b.path()))
        });
        let entries = LocalGcWorker::list_region_partition(
            tokio_stream::iter(page.into_iter().map(Ok)),
            Some("region/8"),
        )
        .await
        .unwrap();
        let listed: Vec<_> = entries.iter().map(|entry| entry.name()).collect();
        assert_eq!(listed, [samples, "2.parquet", "7.parquet"]);
    }

    #[test]
    fn test_gen_partition_from_concurrency() {
        let partitions = gen_partition_from_concurrency(1);
        assert!(partitions.is_empty());

        let partitions = gen_partition_from_concurrency(2);
        assert_eq!(partitions, vec!["8"]);

        let partitions = gen_partition_from_concurrency(3);
        assert_eq!(partitions, vec!["4", "8", "c"]);

        let partitions = gen_partition_from_concurrency(4);
        assert_eq!(partitions, vec!["4", "8", "c"]);

        let partitions = gen_partition_from_concurrency(8);
        assert_eq!(partitions, vec!["2", "4", "6", "8", "a", "c", "e"]);

        let partitions = gen_partition_from_concurrency(16);
        assert_eq!(
            partitions,
            vec![
                "1", "2", "3", "4", "5", "6", "7", "8", "9", "a", "b", "c", "d", "e", "f"
            ]
        );

        let partitions = gen_partition_from_concurrency(32);
        assert_eq!(
            partitions,
            [
                "08", "10", "18", "20", "28", "30", "38", "40", "48", "50", "58", "60", "68", "70",
                "78", "80", "88", "90", "98", "a0", "a8", "b0", "b8", "c0", "c8", "d0", "d8", "e0",
                "e8", "f0", "f8",
            ]
        );
    }

    #[test]
    fn test_gc_config_default_lingering_time() {
        assert_eq!(
            GcConfig::default().lingering_time,
            Some(Duration::from_secs(60 * 60))
        );
    }
}
