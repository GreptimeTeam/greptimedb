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

use common_meta::instruction;
use common_telemetry::{debug, info};
use snafu::{ResultExt, ensure};
use store_api::logstore::LogStore;
use store_api::region_engine::SplitPhase;
use store_api::region_request::ApplyStagingManifestRequest;
use store_api::storage::RegionId;
use tokio::sync::oneshot;

use crate::error::{
    InvalidRequestSnafu, RegionStateSnafu, Result, StagingPartitionExprMismatchSnafu,
    UnexpectedSnafu,
};
use crate::manifest::action::{RegionEdit, RegionManifest, RemapStagingBlob};
use crate::region::{MitoRegionRef, RegionLeaderState, RegionRoleState};
use crate::request::{OptionOutputTx, RegionEditRequest, WorkerRequest, WorkerRequestWithTime};
use crate::worker::RegionWorkerLoop;
use crate::worker::drain_ended_staging;
use crate::worker::handle_reload::notify_if_fenced;
use crate::worker::{handle_manifest, handle_remap};

impl<S: LogStore> RegionWorkerLoop<S> {
    pub(crate) async fn handle_apply_staging_manifest_request(
        &mut self,
        region_id: RegionId,
        request: ApplyStagingManifestRequest,
        sender: OptionOutputTx,
    ) {
        let region = match self.regions.writable_region(region_id) {
            Ok(region) => region,
            Err(e) => {
                sender.send(Err(e));
                return;
            }
        };

        if instruction::is_split_manifest(&request.manifest_path) {
            let worker_sender = self.sender.clone();
            common_runtime::spawn_global(async move {
                let result = Self::apply_private_split_manifest(&region, request).await;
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
                    expect: RegionRoleState::Leader(RegionLeaderState::Staging),
                }
                .fail(),
            );
            return;
        }

        let staging_partition_info = region.manifest_ctx.staging_partition_info();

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
        common_runtime::spawn_global(async move {
            let edit = match Self::fetch_staging_edit(&region, &request).await {
                Ok(edit) => edit,
                Err(e) => {
                    sender.send(Err(e));
                    return;
                }
            };

            let (tx, rx) = oneshot::channel();
            info!(
                "Applying staging manifest request to region {}",
                region.region_id,
            );
            let _ = worker_sender
                .send(WorkerRequestWithTime::new(WorkerRequest::EditRegion(
                    RegionEditRequest::new(
                        region_id, edit,
                        // we don't need to preload sst cache during repartition, as it may cause extra network overhead.
                        false, tx,
                    )
                    .for_staging(request.partition_expr),
                )))
                .await;

            // Await the result from the region edit and forward the outcome to the original sender.
            // If the operation completes successfully, respond with Ok(0); otherwise, respond with an appropriate error.
            if let Ok(result) = rx.await {
                let Ok(()) = result else {
                    sender.send(result.map(|_| 0));
                    return;
                };
                let manager = region.manifest_ctx.manifest_manager.write().await;
                let drain = drain_ended_staging(&worker_sender, region_id);
                let hook_payload = match region.end_staging(manager, drain).await {
                    Ok(payload) => payload,
                    Err(e) => {
                        notify_if_fenced(&worker_sender, &region).await;
                        sender.send(Err(e));
                        return;
                    }
                };
                if let Some(pending) = hook_payload {
                    pending.fire().await;
                }
                sender.send(Ok(0));
            } else {
                sender.send(
                    UnexpectedSnafu {
                        reason: "edit region receiver channel closed",
                    }
                    .fail(),
                );
            }
        });
    }

    /// The central region retains the blob until the other targets have applied it.
    async fn fetch_staging_edit(
        region: &MitoRegionRef,
        request: &ApplyStagingManifestRequest,
    ) -> Result<RegionEdit> {
        let bytes = handle_remap::staging_blob_storage(region, request.central_region_id)
            .get(&request.manifest_path)
            .await?;
        RemapStagingBlob::decode_staged(&request.manifest_path, &bytes)?
            .into_region_edit(region.region_id, &request.partition_expr)
    }

    /// A private target already has its final expression in normal metadata. Its
    /// staging directive rejects all writes and carries no expression of its own.
    async fn apply_private_split_manifest(
        region: &MitoRegionRef,
        request: ApplyStagingManifestRequest,
    ) -> Result<()> {
        let start = Instant::now();
        let region_id = region.region_id;
        let source = request.central_region_id;
        let (phase, prefix) = if request
            .manifest_path
            .starts_with(instruction::SPLIT_BASE_PREFIX)
        {
            (SplitPhase::Base, instruction::SPLIT_BASE_PREFIX)
        } else {
            (SplitPhase::Delta, instruction::SPLIT_DELTA_PREFIX)
        };
        ensure!(
            region.is_private_split()
                && source != region_id
                && source.table_id() == region_id.table_id()
                && request.manifest_path == handle_remap::remap_manifest_key(&source, prefix)
                && region.metadata().partition_expr.as_ref() == Some(&request.partition_expr),
            InvalidRequestSnafu {
                region_id,
                reason: "Split request does not match the private target",
            }
        );

        let bytes = handle_remap::staging_blob_storage(region, region_id)
            .get(&request.manifest_path)
            .await?;
        let manifest = common_runtime::spawn_blocking_compact(move || {
            let mut manifest = RegionManifest::decode(&bytes)?;
            // The source's own SSTs become foreign without changing how
            // their rows are read. An earlier import keeps its own marker.
            for file in manifest.files.values_mut() {
                if file.region_id == source {
                    file.make_mut().inherits_source_sequence = true;
                }
            }
            Ok::<_, crate::error::Error>(manifest)
        })
        .await
        .context(crate::error::JoinSnafu)??;
        let fetch = start.elapsed();
        ensure!(
            manifest.metadata.region_id == region_id
                && manifest.metadata.partition_expr.as_ref() == Some(&request.partition_expr)
                && manifest.sst_format != crate::sst::FormatType::Narthex
                && manifest.series_indexes.is_empty()
                && manifest.pending_tails.is_empty(),
            InvalidRequestSnafu {
                region_id,
                reason: "Split manifest does not match the private Parquet target",
            }
        );

        let files = manifest.files.len();
        handle_manifest::apply_private_split_edit(region, source, phase, manifest).await?;
        info!(
            "Applied split manifest, region: {region_id}, path: {}, files: {files}, fetch: {fetch:?}, edit: {:?}, total: {:?}",
            request.manifest_path,
            start.elapsed() - fetch,
            start.elapsed(),
        );
        Ok(())
    }
}
