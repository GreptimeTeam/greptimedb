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

use common_telemetry::{debug, info};
use store_api::logstore::LogStore;
use store_api::region_request::ApplyStagingManifestRequest;
use store_api::storage::RegionId;
use tokio::sync::oneshot;

use crate::error::{RegionStateSnafu, Result, StagingPartitionExprMismatchSnafu, UnexpectedSnafu};
use crate::manifest::action::{RegionEdit, RemapStagingBlob};
use crate::manifest::storage::manifest_dir;
use crate::manifest::storage::staging::{StagingBlobStorage, staging_blob_path};
use crate::region::{LeaderState, MitoRegionRef, RegionAction, RegionState};
use crate::request::{
    BackgroundNotify, OptionOutputTx, RegionEditRequest, WorkerRequest, WorkerRequestWithTime,
};
use crate::sst::location::region_dir_from_table_dir;
use crate::worker::RegionWorkerLoop;
use crate::worker::drain_ended_staging;
use crate::worker::handle_reload::notify_if_fenced;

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
        let manager = region.manifest_ctx.manifest_manager.write().await;
        let drain = drain_ended_staging(worker_sender, region);
        match region.end_staging(manager, drain).await {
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
        let region_dir = region_dir_from_table_dir(
            region.table_dir(),
            request.central_region_id,
            region.path_type(),
        );
        let staging_blob_path = staging_blob_path(&manifest_dir(&region_dir));
        let staging_blob_storage = StagingBlobStorage::new(
            staging_blob_path,
            region.access_layer().object_store().clone(),
        );
        let bytes = staging_blob_storage.get(&request.manifest_path).await?;
        RemapStagingBlob::decode_staged(&request.manifest_path, &bytes)?
            .into_region_edit(region.region_id, &request.partition_expr)
    }
}
