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

use std::time::Instant;

use common_meta::instruction::split_phase_of_manifest;
use common_telemetry::{debug, info};
use snafu::{OptionExt, ResultExt, ensure};
use store_api::logstore::LogStore;
use store_api::region_engine::SplitPhase;
use store_api::region_request::ApplyStagingManifestRequest;
use store_api::storage::RegionId;
use tokio::sync::oneshot;

use crate::error::{
    InvalidRequestSnafu, JoinSnafu, RegionStateSnafu, Result, StagingPartitionExprMismatchSnafu,
    UnexpectedSnafu,
};
use crate::manifest::action::{
    RegionEdit, RegionManifest, RegionMetaAction, RegionMetaActionList, RemapStagingBlob,
};
use crate::manifest::manager::{ManifestTarget, RegionManifestManager};
use crate::region::{LeaderState, MitoRegionRef, RegionAction, RegionState};
use crate::remap_manifest::split_manifest_prefix;
use crate::request::{
    BackgroundNotify, OptionOutputTx, RegionEditRequest, WorkerRequest, WorkerRequestWithTime,
};
use crate::sst::FormatType;
use crate::worker::RegionWorkerLoop;
use crate::worker::drain_ended_staging;
use crate::worker::handle_reload::notify_if_fenced;
use crate::worker::handle_remap::staging_blob_storage;

impl<S: LogStore> RegionWorkerLoop<S> {
    pub(crate) async fn handle_apply_staging_manifest_request(
        &mut self,
        region_id: RegionId,
        request: ApplyStagingManifestRequest,
        sender: OptionOutputTx,
    ) {
        let region = match self.get_region_for_action(region_id, RegionAction::ApplyStaging) {
            Ok(region) => region,
            Err(e) => {
                sender.send(Err(e));
                return;
            }
        };

        if let Some(phase) = split_phase_of_manifest(&request.manifest_path) {
            let worker_sender = self.sender.clone();
            // The import encodes a manifest that may list all files of the source.
            common_runtime::spawn_compact(async move {
                let result = import_split_manifest(&region, phase, request).await;
                if result.is_err() {
                    notify_if_fenced(&worker_sender, &region).await;
                }
                sender.send(result.map(|_| 0));
            });
            return;
        }

        if !region.is_staging() {
            let manifest_partition_expr = region.metadata().partition_expr.as_ref().cloned();
            let is_match = manifest_partition_expr.as_ref() == Some(&request.partition_expr);
            debug!(
                "region {} manifest partition expr: {:?}, request partition expr: {:?}",
                region_id, manifest_partition_expr, request.partition_expr
            );
            if is_match {
                // If current partition expr is already the same as the request,
                // treats the region already applied the staging manifest.
                info!(
                    "Region {} already applied the staging manifest, partition expr: {}, ignore the apply staging manifest request",
                    region_id, request.partition_expr
                );
                sender.send(Ok(0));
                return;
            }

            sender.send(
                RegionStateSnafu {
                    region_id,
                    state: region.state(),
                    expect: RegionState::Leader(LeaderState::STAGING),
                }
                .fail(),
            );
            return;
        }

        let staging_partition_info = region.state_control().staging_partition_info();

        let staging_partition_expr = staging_partition_info
            .as_ref()
            .and_then(|info| info.partition_expr());
        // If the partition expr mismatch, return error.
        if staging_partition_expr != Some(request.partition_expr.as_str()) {
            sender.send(
                StagingPartitionExprMismatchSnafu {
                    manifest_expr: staging_partition_info
                        .as_ref()
                        .and_then(|info| info.partition_expr().map(ToString::to_string)),
                    request_expr: request.partition_expr,
                }
                .fail(),
            );
            return;
        }

        let worker_sender = self.sender.clone();
        self.request_queue.begin_applying_staging(region_id);
        common_runtime::spawn_global(async move {
            let result = Self::apply_staging_manifest(&worker_sender, &region, request).await;
            let _ = worker_sender
                .send(WorkerRequestWithTime::new(WorkerRequest::Background {
                    region_id,
                    notify: BackgroundNotify::ApplyStagingFinished(region),
                }))
                .await;
            sender.send(result.map(|_| 0));
        });
    }

    async fn apply_staging_manifest(
        worker_sender: &tokio::sync::mpsc::Sender<WorkerRequestWithTime>,
        region: &MitoRegionRef,
        request: ApplyStagingManifestRequest,
    ) -> Result<()> {
        let region_id = region.region_id;
        let edit = Self::fetch_staging_edit(region, &request).await?;
        let (tx, rx) = oneshot::channel();
        info!("Applying staging manifest request to region {}", region_id);
        let request =
            RegionEditRequest::new(region_id, edit, false, tx).for_staging(request.partition_expr);
        let _ = worker_sender
            .send(WorkerRequestWithTime::new(WorkerRequest::Background {
                region_id,
                notify: BackgroundNotify::StagingEditReady(region.clone(), request),
            }))
            .await;
        rx.await.map_err(|_| {
            UnexpectedSnafu {
                reason: "edit region receiver channel closed",
            }
            .build()
        })??;
        let drain = drain_ended_staging(worker_sender, region);
        match region.apply_staging_manifest(drain).await {
            Ok(Some(payload)) => payload.fire().await,
            Ok(None) => {}
            Err(e) => {
                notify_if_fenced(worker_sender, region).await;
                return Err(e);
            }
        }
        Ok(())
    }

    /// The central region retains the blob until the other targets have applied it.
    async fn fetch_staging_edit(
        region: &MitoRegionRef,
        request: &ApplyStagingManifestRequest,
    ) -> Result<RegionEdit> {
        let bytes = staging_blob_storage(region, request.central_region_id)
            .get(&request.manifest_path)
            .await?;
        RemapStagingBlob::decode_staged(&request.manifest_path, &bytes)?
            .into_region_edit(region.region_id, &request.partition_expr)
    }
}

/// Commits the files of a split manifest to the private target `region`, which keeps rejecting
/// writes. A retry of the last import changes nothing.
async fn import_split_manifest(
    region: &MitoRegionRef,
    phase: SplitPhase,
    request: ApplyStagingManifestRequest,
) -> Result<()> {
    let start = Instant::now();
    let region_id = region.region_id;
    let path = request.manifest_path;
    let source = request.central_region_id;
    ensure!(
        path.starts_with(&split_manifest_prefix(phase, source)),
        InvalidRequestSnafu {
            region_id,
            reason: format!("Region {source} did not export {path}"),
        }
    );
    let ctx = &region.region_ctx;
    // Returns the manifest to change, or `None` if the region already imported `path`.
    let check = |manager: &RegionManifestManager| -> Result<_> {
        let import = region
            .state_control()
            .check_split_import(phase, source, &path)?;
        // Nothing resolves an import whose result is unknown, so a retry must not wait for it.
        let manifest = manager
            .committed_manifest_if_certain()
            .context(InvalidRequestSnafu {
                region_id,
                reason: "An earlier import may have been saved",
            })?;
        ensure!(
            manifest.metadata.partition_expr.as_ref() == Some(&request.partition_expr),
            InvalidRequestSnafu {
                region_id,
                reason: format!("Partition expression is not {}", request.partition_expr),
            }
        );
        Ok(import.then_some(manifest))
    };
    if check(&*ctx.manifest_manager.read().await)?.is_none() {
        return Ok(());
    }
    let bytes = staging_blob_storage(region, region_id).get(&path).await?;
    let staged = common_runtime::spawn_blocking_compact(move || RegionManifest::decode(&bytes))
        .await
        .context(JoinSnafu)??;
    let num_files = staged.files.len();

    let mut manager = ctx.manifest_manager.write().await;
    // A retry may have run meanwhile.
    let Some(manifest) = check(&manager)? else {
        return Ok(());
    };
    ensure!(
        staged.metadata.region_id == region_id
            && staged.metadata.partition_expr == manifest.metadata.partition_expr
            && (staged.sst_format == FormatType::Narthex)
                == (manifest.sst_format == FormatType::Narthex),
        InvalidRequestSnafu {
            region_id,
            reason: format!("Split manifest {path} is not for this region"),
        }
    );
    let mut edit = split_import_edit(region, source, &manifest, staged)?;
    ctx.intern_edit_partition_exprs(&mut edit);
    let actions = RegionMetaActionList::with_action(RegionMetaAction::Edit(edit.clone()));
    let pending = ctx
        .update_locked(&mut manager, actions, ManifestTarget::Committed)
        .await?;
    region
        .version_control
        .apply_edit(Some(edit), &[], region.file_purger.clone());
    info!(
        "Imported split manifest, region: {region_id}, path: {path}, files: {num_files}, elapsed: {:?}",
        start.elapsed()
    );
    region.state_control().record_split_import(phase, path);
    drop(manager);
    pending.fire().await;
    Ok(())
}

/// Builds the edit that adds the files of `staged`, an export of `source`, to a target that holds
/// `current`. The target imports from one source only and has no rows of its own yet, so it
/// continues the sequences of the source.
fn split_import_edit(
    region: &MitoRegionRef,
    source: RegionId,
    current: &RegionManifest,
    staged: RegionManifest,
) -> Result<RegionEdit> {
    let region_id = region.region_id;
    region.version().options.validate_file_formats(
        region_id,
        staged.files.values().map(AsRef::as_ref),
        std::iter::empty(),
    )?;
    // Without it, the target could give its own rows lower sequences than the imported ones.
    let sequence = staged.committed_sequence.context(InvalidRequestSnafu {
        region_id,
        reason: "The split manifest has no committed sequence",
    })?;
    ensure!(
        staged.files.iter().all(|(id, file)| file.file_id == *id),
        InvalidRequestSnafu {
            region_id,
            reason: "The split manifest lists a file under another ID",
        }
    );
    let mut files_to_add = Vec::with_capacity(staged.files.len());
    for mut file in staged.files.into_values() {
        // A file that the source had imported itself keeps the sequence it was imported at.
        if file.region_id == source {
            file.make_mut().inherits_source_sequence = true;
        }
        // The delta repeats a base file only to bring a newer index.
        let imported = current.files.get(&file.file_id);
        ensure!(
            file.region_id != region_id
                && file.sequence.is_none_or(|max| max.get() <= sequence)
                && imported.is_none_or(|imported| {
                    imported.same_compaction_data(&file)
                        && imported.index_version < file.index_version
                }),
            InvalidRequestSnafu {
                region_id,
                reason: format!(
                    "Cannot import file {} of region {}",
                    file.file_id, file.region_id
                ),
            }
        );
        files_to_add.push(file);
    }
    Ok(RegionEdit {
        files_to_add,
        flushed_sequence: Some(sequence),
        committed_sequence: Some(sequence),
        ..Default::default()
    })
}
