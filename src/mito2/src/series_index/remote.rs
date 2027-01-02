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

//! Shared execution and validation for remotely merged Narthex series indexes.

use std::borrow::Borrow;
use std::collections::HashSet;
use std::sync::Arc;
use std::time::Instant;

#[cfg(feature = "enterprise")]
use common_base::Plugins;
use common_time::util::current_time_millis;
use serde::{Deserialize, Serialize};
use snafu::ensure;
use store_api::region_request::PathType;
use store_api::storage::{FileId, RegionId};

use crate::cache::columnar::NarthexCache;
#[cfg(feature = "enterprise")]
use crate::cache::remote_cache::{RemoteCacheRef, RemoteReadContext, RemoteWriteContext};
use crate::compaction::compactor::CompactionRegionBase;
#[cfg(feature = "enterprise")]
use crate::compaction::progress::window_seconds;
use crate::error::{InvalidRequestSnafu, Result, SeriesIndexMergeExpiredSnafu};
use crate::manifest::action::RegionManifest;
use crate::region::options::RegionOptions;
use crate::region::parse_partition_expr;
use crate::series_index::MERGE_FAN_IN_RANGE;
use crate::sst::FormatType;
use crate::sst::file::{FileFormat, FileHandle, FileMeta, PartitionExprRef, RegionFileId};
use crate::sst::file_purger::NoopFilePurger;
use crate::sst::narthex;

/// Serialized input of one remote series-index merge attempt.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SeriesIndexMergeInput {
    /// Complete manifest entries of the source indexes selected by the datanode.
    pub inputs: Vec<FileMeta>,
    /// Schema version expected by the Datanode snapshot.
    pub expected_schema_version: u64,
    /// Partition expression version expected by the Datanode snapshot.
    pub expected_partition_expr_version: u64,
    /// Output file id reserved by the Datanode before dispatch.
    pub output_file_id: FileId,
    /// Wall-clock deadline used by the executor to skip expired work early.
    pub expires_at_millis: i64,
}

/// Unpublished output of one remote series-index merge attempt.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SeriesIndexMergeOutput {
    /// Merged series index owned by the target region.
    pub new_index: FileMeta,
    /// Physical identities of the removed inputs, including their creating regions.
    pub removed_file_ids: Vec<RegionFileId>,
}

/// One series-index merge job passed to a remote executor.
#[derive(Debug, Clone)]
pub struct SeriesIndexMergeJob {
    /// Target region id.
    pub region_id: RegionId,
    /// Table directory shared by the target and foreign-owner inputs.
    pub table_dir: String,
    /// Path type of `table_dir`.
    pub path_type: PathType,
    /// Region options used to open the target manifest.
    pub region_options: RegionOptions,
    /// Merge inputs and output reservation.
    pub merge_input: SeriesIndexMergeInput,
    /// Time the Datanode prepared the job for remote submission, used for metrics.
    pub start_time: Instant,
    /// Monotonic Datanode deadline for the complete remote attempt.
    pub deadline: Instant,
}

/// Minimal manifest-backed resources opened for a remote series-index merge.
///
/// It does not construct a samples snapshot or own a file-purger scheduler.
#[derive(Clone)]
pub struct SeriesIndexMergeRegion {
    base: CompactionRegionBase,
}

impl SeriesIndexMergeRegion {
    pub(crate) fn new(base: CompactionRegionBase) -> Self {
        Self { base }
    }

    /// Returns the target region id.
    pub fn region_id(&self) -> RegionId {
        self.base.region_id
    }

    /// Validates and executes one merge against the current target manifest.
    pub async fn merge_series_indexes(
        &self,
        input: &SeriesIndexMergeInput,
    ) -> Result<SeriesIndexMergeOutput> {
        merge_series_indexes_for_compaction(self, input).await
    }
}

/// Validates and executes one remote series-index merge against a lightweight target.
pub async fn merge_series_indexes_for_compaction(
    region: &SeriesIndexMergeRegion,
    input: &SeriesIndexMergeInput,
) -> Result<SeriesIndexMergeOutput> {
    let base = &region.base;
    let region_id = base.region_id;
    ensure_not_expired(region_id, input.expires_at_millis)?;
    let manifest = base.region_ctx.manifest().await;
    ensure!(
        base.region_metadata.schema_version == manifest.metadata.schema_version
            && base.region_metadata.partition_expr_version
                == manifest.metadata.partition_expr_version,
        InvalidRequestSnafu {
            region_id,
            reason: "Target region manifest changed while opening the merge executor",
        }
    );
    let handles = validate_merge_input(&manifest, region_id, input)?;
    let new_index = write_merged_series_index(
        base,
        &manifest,
        &handles,
        input.output_file_id,
        Some(input.expires_at_millis),
    )
    .await?
    .ok_or_else(|| {
        InvalidRequestSnafu {
            region_id,
            reason: "Remote series-index merge produced no rows for the target partition",
        }
        .build()
    })?;
    ensure_not_expired(region_id, input.expires_at_millis)?;
    validate_merged_series_index(
        &manifest,
        &new_index,
        Some(input.output_file_id),
        &input.inputs,
    )?;
    Ok(SeriesIndexMergeOutput {
        new_index,
        removed_file_ids: handles.iter().map(FileHandle::file_id).collect(),
    })
}

/// Reads one merge's series inputs through the shared cache as well as local files.
///
/// A worker-level cache carries no region, so every merge adds the storage alias, window
/// width and owning region that its own inputs route by. Without an installed cache the
/// local files stay the only source.
#[cfg(feature = "enterprise")]
pub(crate) fn merge_read_cache(
    local: Option<NarthexCache>,
    plugins: &Plugins,
    storage_name: Option<String>,
    time_window_size: Option<i64>,
    logical_region_id: RegionId,
) -> Option<NarthexCache> {
    let Some(remote) = plugins.get::<RemoteCacheRef>() else {
        return local;
    };
    NarthexCache::with_remote(
        local,
        Some(remote),
        RemoteReadContext {
            storage_name,
            time_window_size,
            logical_region_id: Some(logical_region_id),
        },
    )
}

/// Authorizes the write-through of one merge output into the shared cache.
///
/// `None` without an installed cache or without a usable window width, which keeps the
/// output on the object store only.
#[cfg(feature = "enterprise")]
pub(crate) fn merge_write_context(
    plugins: &Plugins,
    storage_name: Option<String>,
    logical_region_id: RegionId,
    time_window_size: Option<i64>,
) -> Option<Arc<RemoteWriteContext>> {
    let cache = plugins.get::<RemoteCacheRef>()?;
    RemoteWriteContext::for_narthex(cache, storage_name, logical_region_id, time_window_size?)
}

/// Executes one series-index merge for a remote job and returns its unpublished output.
async fn write_merged_series_index(
    base: &CompactionRegionBase,
    manifest: &RegionManifest,
    inputs: &[FileHandle],
    output_file_id: FileId,
    expires_at_millis: Option<i64>,
) -> Result<Option<FileMeta>> {
    let metadata = manifest.metadata.clone();
    let region_id = metadata.region_id;
    if let Some(expires_at_millis) = expires_at_millis {
        ensure_not_expired(region_id, expires_at_millis)?;
    }
    let scope: Option<PartitionExprRef> =
        parse_partition_expr(metadata.partition_expr.as_deref())?.map(Into::into);
    // The executor routes its inputs and its output by the target region's own storage
    // alias and window width: the options it opened the target with, then the persisted
    // value, as the region opener resolves them.
    #[cfg(feature = "enterprise")]
    let (cache, remote_write) = {
        let time_window_size = window_seconds(
            base.region_options
                .compaction
                .time_window()
                .or(manifest.compaction_time_window),
        );
        let storage_name = base.region_options.storage.clone();
        (
            merge_read_cache(
                None,
                &base.plugins,
                storage_name.clone(),
                time_window_size,
                region_id,
            ),
            merge_write_context(&base.plugins, storage_name, region_id, time_window_size),
        )
    };
    #[cfg(not(feature = "enterprise"))]
    let cache: Option<NarthexCache> = None;
    // A merged series file holds labels only, so the merge neither reads nor writes a sidecar.
    let merged = narthex::merge_series(
        &base.access_layer,
        cache.as_ref(),
        metadata,
        inputs,
        output_file_id,
        scope.as_ref(),
        #[cfg(feature = "enterprise")]
        remote_write,
        #[cfg(feature = "enterprise")]
        None,
    )
    .await;
    let Some(mut new_index) = merged? else {
        return Ok(None);
    };
    if let Some(expires_at_millis) = expires_at_millis {
        ensure_not_expired(region_id, expires_at_millis)?;
    }
    new_index.partition_expr = scope;
    Ok(Some(new_index))
}

/// Validates the complete target snapshot and inputs before an executor writes output.
pub(crate) fn validate_merge_input(
    manifest: &RegionManifest,
    target_region_id: RegionId,
    input: &SeriesIndexMergeInput,
) -> Result<Vec<FileHandle>> {
    let metadata = &manifest.metadata;
    ensure!(
        metadata.region_id == target_region_id,
        InvalidRequestSnafu {
            region_id: target_region_id,
            reason: "Series-index merge target does not match the manifest region",
        }
    );
    ensure!(
        manifest.sst_format == FormatType::Narthex
            && crate::series_index::is_sparse_metric_metadata(metadata),
        InvalidRequestSnafu {
            region_id: target_region_id,
            reason: "Series-index merge requires a sparse Narthex metric region",
        }
    );
    ensure!(
        metadata.schema_version == input.expected_schema_version
            && metadata.partition_expr_version == input.expected_partition_expr_version,
        InvalidRequestSnafu {
            region_id: target_region_id,
            reason: "Series-index merge snapshot does not match the target schema or partition version",
        }
    );
    ensure!(
        manifest.pending_tails.is_empty(),
        InvalidRequestSnafu {
            region_id: target_region_id,
            reason: "Series-index merge target has pending WAL tails",
        }
    );
    ensure!(
        !manifest.files.contains_key(&input.output_file_id)
            && !manifest.series_indexes.contains_key(&input.output_file_id),
        InvalidRequestSnafu {
            region_id: target_region_id,
            reason: "Series-index merge output file id is already in the manifest",
        }
    );
    // The datanode picks the group. The executor need not have the same environment.
    ensure!(
        MERGE_FAN_IN_RANGE.contains(&input.inputs.len()),
        InvalidRequestSnafu {
            region_id: target_region_id,
            reason: format!(
                "Series-index merge input count {} is outside {MERGE_FAN_IN_RANGE:?}",
                input.inputs.len()
            ),
        }
    );
    let scope: Option<PartitionExprRef> =
        parse_partition_expr(metadata.partition_expr.as_deref())?.map(Into::into);
    let mut file_ids = HashSet::with_capacity(input.inputs.len());
    let mut region_file_ids = HashSet::with_capacity(input.inputs.len());
    for file in &input.inputs {
        ensure!(
            file_ids.insert(file.file_id)
                && region_file_ids.insert(file.file_id())
                && file.region_id.table_id() == target_region_id.table_id(),
            InvalidRequestSnafu {
                region_id: target_region_id,
                reason: "Series-index merge inputs must be unique same-table files",
            }
        );
        ensure!(
            matches!(file.format, FileFormat::NarthexSeriesIndex(_)) && file.valid_inventory(),
            InvalidRequestSnafu {
                region_id: target_region_id,
                reason: "Series-index merge input is not a complete Narthex series index",
            }
        );
        ensure!(
            file.partition_expr == scope,
            InvalidRequestSnafu {
                region_id: target_region_id,
                reason: "Series-index merge input partition scope does not match the target",
            }
        );
        ensure!(
            manifest
                .series_indexes
                .get(&file.file_id)
                .map(AsRef::as_ref)
                == Some(file),
            InvalidRequestSnafu {
                region_id: target_region_id,
                reason: "Series-index merge input no longer matches the target manifest",
            }
        );
    }
    Ok(input
        .inputs
        .iter()
        .cloned()
        .map(|meta| FileHandle::new(meta, Arc::new(NoopFilePurger)))
        .collect())
}

pub(crate) fn validate_remote_removed(
    target_region_id: RegionId,
    removed: &[RegionFileId],
    inputs: &[FileHandle],
) -> Result<()> {
    let expected: HashSet<_> = inputs.iter().map(FileHandle::file_id).collect();
    let actual: HashSet<_> = removed.iter().copied().collect();
    ensure!(
        removed.len() == expected.len() && actual == expected,
        InvalidRequestSnafu {
            region_id: target_region_id,
            reason: "Remote series-index result did not replace exactly its selected inputs",
        }
    );
    Ok(())
}

/// Validates one merged series index against the manifest snapshot and its inputs.
pub(crate) fn validate_merged_series_index<I>(
    manifest: &RegionManifest,
    new_index: &FileMeta,
    expected_file_id: Option<FileId>,
    inputs: &[I],
) -> Result<()>
where
    I: Borrow<FileMeta>,
{
    let target_region_id = manifest.metadata.region_id;
    ensure!(
        new_index.region_id == target_region_id
            && expected_file_id.is_none_or(|file_id| new_index.file_id == file_id),
        InvalidRequestSnafu {
            region_id: target_region_id,
            reason: "Series-index merge output does not belong to the expected target file",
        }
    );
    ensure!(
        manifest.sst_format == FormatType::Narthex
            && crate::series_index::is_sparse_metric_metadata(&manifest.metadata)
            && matches!(new_index.format, FileFormat::NarthexSeriesIndex(_))
            && new_index.valid_inventory()
            && new_index.num_rows == new_index.num_series,
        InvalidRequestSnafu {
            region_id: target_region_id,
            reason: "Series-index merge output is not a complete Narthex series index",
        }
    );
    let expected_range = inputs
        .iter()
        .map(|input| input.borrow().time_range)
        .reduce(|left, right| (left.0.min(right.0), left.1.max(right.1)));
    ensure!(
        expected_range == Some(new_index.time_range),
        InvalidRequestSnafu {
            region_id: target_region_id,
            reason: "Series-index merge output time range does not cover its inputs",
        }
    );
    let scope = parse_partition_expr(manifest.metadata.partition_expr.as_deref())?.map(Into::into);
    ensure!(
        new_index.partition_expr == scope,
        InvalidRequestSnafu {
            region_id: target_region_id,
            reason: "Series-index merge output has an unexpected partition scope",
        }
    );
    // A merged series file describes labels only, so it never advertises a sidecar.
    ensure!(
        !new_index.exists_index()
            && new_index.index_file_size == 0
            && new_index.json_path_index_skips.is_empty(),
        InvalidRequestSnafu {
            region_id: target_region_id,
            reason: "Series-index merge output must not carry index metadata",
        }
    );
    Ok(())
}

fn ensure_not_expired(region_id: RegionId, expires_at_millis: i64) -> Result<()> {
    ensure!(
        current_time_millis() < expires_at_millis,
        SeriesIndexMergeExpiredSnafu { region_id }
    );
    Ok(())
}

#[cfg(all(test, feature = "enterprise"))]
mod tests {
    use common_base::Plugins;
    use store_api::storage::RegionId;

    use super::*;
    use crate::cache::remote_cache::RemoteCacheRef;
    use crate::cache::test_util::InMemoryRemoteCache;

    fn region_id() -> RegionId {
        RegionId::new(1024, 1)
    }

    fn plugins_with_remote() -> Plugins {
        let plugins = Plugins::new();
        let cache: RemoteCacheRef = Arc::new(InMemoryRemoteCache::default());
        plugins.insert(cache);
        plugins
    }

    #[test]
    fn test_merge_write_context_needs_a_cache_and_a_window() {
        assert!(
            merge_write_context(&Plugins::new(), None, region_id(), Some(3600)).is_none(),
            "a node without a shared cache never writes through"
        );
        let plugins = plugins_with_remote();
        assert!(
            merge_write_context(&plugins, None, region_id(), None).is_none(),
            "a region without a usable window has no cache window"
        );
        let context = merge_write_context(&plugins, None, region_id(), Some(3600))
            .expect("an installed cache authorizes a merge output");
        assert_eq!(context.logical_region_id, region_id());
        assert_eq!(context.time_window_size, 3600);
    }

    #[tokio::test]
    async fn test_merge_read_cache_keeps_local_files_without_a_shared_cache() {
        // Nothing local and nothing shared leaves the merge on the object store.
        assert!(merge_read_cache(None, &Plugins::new(), None, Some(3600), region_id()).is_none());

        // With a local write cache and no shared cache plugin, local files stay enabled.
        let env = crate::test_util::TestEnv::new().await;
        let local_store =
            object_store::ObjectStore::new(object_store::services::Memory::default()).unwrap();
        let write_cache = env
            .create_write_cache(local_store, common_base::readable_size::ReadableSize::mb(8))
            .await;
        let local = NarthexCache::maintenance(Some(&write_cache));
        assert!(local.is_some());
        let resolved = merge_read_cache(local, &Plugins::new(), None, Some(3600), region_id())
            .expect("a local write cache must be preserved without a shared cache");
        assert!(resolved.write_cache().is_some());
    }

    #[test]
    fn test_merge_read_cache_serves_a_merge_without_local_files() {
        assert!(
            merge_read_cache(None, &plugins_with_remote(), None, Some(3600), region_id()).is_some(),
            "a remote-only maintenance read must still see the shared cache"
        );
    }
}
