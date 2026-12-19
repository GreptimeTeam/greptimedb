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

use common_telemetry::warn;
use common_time::util::current_time_millis;
use serde::{Deserialize, Serialize};
use snafu::{ResultExt, ensure};
use store_api::metadata::RegionMetadataRef;
use store_api::region_request::PathType;
use store_api::storage::{FileId, RegionId};

use crate::access_layer::AccessLayer;
use crate::cache::write_cache::WriteCacheRef;
use crate::compaction::compactor::CompactionRegionBase;
use crate::error::{
    BuildIndexAsyncSnafu, InvalidRequestSnafu, Result, SeriesIndexMergeExpiredSnafu,
};
use crate::manifest::action::RegionManifest;
use crate::region::options::{IndexOptions, RegionOptions};
use crate::region::parse_partition_expr;
use crate::sst::FormatType;
use crate::sst::file::{FileFormat, FileHandle, FileMeta, PartitionExprRef, RegionFileId};
use crate::sst::file_purger::NoopFilePurger;
use crate::sst::index::IndexBuildType;
use crate::sst::index::handler::IndexKindProviderRef;
use crate::sst::index::registry::IndexRegistry;
use crate::sst::narthex;

/// Serialized input of one remote series-index merge attempt.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SeriesIndexMergeInput {
    /// Complete manifest entries of the four source indexes.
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
    let manifest = base.manifest_ctx.manifest().await;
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
    let metadata = manifest.metadata.clone();
    let index_options = base.region_options.index_options.clone();
    let registry = IndexRegistry::from_config(
        &base.engine_config,
        base.plugins.get::<IndexKindProviderRef>(),
    )?;
    let new_index = write_merged_series_index(
        &base.access_layer,
        None,
        metadata,
        index_options,
        &registry,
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

#[allow(clippy::too_many_arguments)]
pub(crate) async fn write_merged_series_index(
    layer: &AccessLayer,
    cache: Option<&WriteCacheRef>,
    metadata: RegionMetadataRef,
    index_options: IndexOptions,
    registry: &IndexRegistry,
    inputs: &[FileHandle],
    output_file_id: FileId,
    expires_at_millis: Option<i64>,
) -> Result<Option<FileMeta>> {
    let region_id = metadata.region_id;
    if let Some(expires_at_millis) = expires_at_millis {
        ensure_not_expired(region_id, expires_at_millis)?;
    }
    registry.warn_missing_compaction_handlers(&metadata, inputs.iter().map(FileHandle::meta_ref));
    let scope: Option<PartitionExprRef> =
        parse_partition_expr(metadata.partition_expr.as_deref())?.map(Into::into);
    let output_id = RegionFileId::new(region_id, output_file_id);
    let plan = registry.plan_series_indexes(&metadata, &index_options, IndexBuildType::Compact);
    if let Err(error) = plan.check_success() {
        warn!(
            "Skipping merged series-index sidecar for region {region_id}, file_id {output_file_id}: {error}"
        );
        let mut indexer = crate::sst::index::Indexer::default();
        let mut new_index = match narthex::merge_series(
            layer,
            cache,
            metadata,
            inputs,
            output_file_id,
            scope.as_ref(),
            &mut indexer,
        )
        .await
        {
            Ok(Some(index)) => index,
            Ok(None) => {
                indexer.abort().await;
                return Ok(None);
            }
            Err(error) => {
                indexer.abort().await;
                return Err(error);
            }
        };
        if let Some(expires_at_millis) = expires_at_millis
            && let Err(error) = ensure_not_expired(region_id, expires_at_millis)
        {
            indexer.abort().await;
            return Err(error);
        }
        new_index.partition_expr = scope;
        return Ok(Some(new_index));
    }
    let can_merge = inputs.iter().all(|file| {
        let meta = file.meta_ref();
        meta.partition_expr == scope && meta.exists_index()
    });
    let mut indexer = narthex::series_indexer(
        layer,
        metadata.clone(),
        index_options,
        plan,
        if can_merge { inputs } else { &[] },
        output_id,
    )
    .await;
    let mut new_index = match narthex::merge_series(
        layer,
        cache,
        metadata,
        inputs,
        output_file_id,
        scope.as_ref(),
        &mut indexer,
    )
    .await
    {
        Ok(Some(index)) => index,
        Ok(None) => {
            indexer.abort().await;
            return Ok(None);
        }
        Err(error) => {
            indexer.abort().await;
            return Err(error);
        }
    };
    if let Some(expires_at_millis) = expires_at_millis
        && let Err(error) = ensure_not_expired(region_id, expires_at_millis)
    {
        indexer.abort().await;
        return Err(error);
    }
    new_index.partition_expr = scope;
    let output = narthex::finalize_series_index(layer, output_id, &mut indexer).await;
    indexer
        .check_success()
        .context(BuildIndexAsyncSnafu { region_id })?;
    if !output.entries.is_empty() {
        output.apply_to(&mut new_index)?;
    }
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
    ensure!(
        input.inputs.len() == crate::series_index::MERGE_FAN_IN,
        InvalidRequestSnafu {
            region_id: target_region_id,
            reason: "Series-index merge requires exactly four inputs",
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
                reason: "Series-index merge inputs must be four unique same-table files",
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
    if new_index.exists_index() {
        ensure!(
            new_index.index_file_size > 0,
            InvalidRequestSnafu {
                region_id: target_region_id,
                reason: "Series-index merge output advertises an empty sidecar",
            }
        );
        let mut advertised = HashSet::new();
        for index in &new_index.indexes {
            for &kind in &index.created_indexes {
                ensure!(
                    new_index.available_indexes.contains(&kind),
                    InvalidRequestSnafu {
                        region_id: target_region_id,
                        reason: "Series-index merge output sketch metadata is inconsistent",
                    }
                );
                advertised.insert(kind);
                let supported_by_inputs = inputs.iter().all(|input| {
                    let input = input.borrow();
                    input.indexes.iter().any(|candidate| {
                        candidate.column_id == index.column_id
                            && candidate.json_path == index.json_path
                            && candidate.created_indexes.contains(&kind)
                    })
                });
                ensure!(
                    supported_by_inputs,
                    InvalidRequestSnafu {
                        region_id: target_region_id,
                        reason: "Series-index merge output sketch is not supported by every input",
                    }
                );
            }
        }
        ensure!(
            advertised.len() == new_index.available_indexes.len()
                && new_index
                    .available_indexes
                    .iter()
                    .all(|kind| advertised.contains(kind)),
            InvalidRequestSnafu {
                region_id: target_region_id,
                reason: "Series-index merge output available indexes do not match sketch metadata",
            }
        );
    } else {
        ensure!(
            new_index.index_file_size == 0
                && new_index.indexes.is_empty()
                && new_index.json_path_index_skips.is_empty(),
            InvalidRequestSnafu {
                region_id: target_region_id,
                reason: "Series-index merge output has sketch metadata without an advertised index",
            }
        );
    }
    Ok(())
}

fn ensure_not_expired(region_id: RegionId, expires_at_millis: i64) -> Result<()> {
    ensure!(
        current_time_millis() < expires_at_millis,
        SeriesIndexMergeExpiredSnafu { region_id }
    );
    Ok(())
}
