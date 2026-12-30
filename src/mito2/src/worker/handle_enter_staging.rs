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

use common_telemetry::{error, info, warn};
use store_api::logstore::LogStore;
use store_api::region_request::{EnterStagingRequest, StagingPartitionDirective};
use store_api::storage::RegionId;

use crate::error::{RegionNotFoundSnafu, Result, StagingPartitionExprMismatchSnafu};
use crate::flush::FlushReason;
use crate::manifest::action::{RegionMetaAction, RegionMetaActionList, RegionPartitionExprChange};
use crate::region::opener::ensure_object_store_requirements;
use crate::region::{MitoRegionRef, RegionAction, StagingPartitionInfo, StagingReentry};
use crate::request::{
    BackgroundNotify, DdlRequest, EnterStagingResult, OptionOutputTx, SenderDdlRequest,
    WorkerRequest, WorkerRequestWithTime,
};
use crate::worker::RegionWorkerLoop;

impl<S: LogStore> RegionWorkerLoop<S> {
    pub(crate) async fn handle_enter_staging_request(
        &mut self,
        region_id: RegionId,
        request: EnterStagingRequest,
        sender: OptionOutputTx,
    ) {
        let EnterStagingRequest {
            partition_directive,
            requirements,
        } = request;
        let region = match self.get_region_for_action(region_id, RegionAction::EnterStaging) {
            Ok(region) => region,
            Err(error) => {
                sender.send(Err(error));
                return;
            }
        };

        if let Err(e) = ensure_object_store_requirements(
            region_id,
            region.access_layer.object_store(),
            requirements,
        ) {
            sender.send(Err(e));
            return;
        }

        match region.state_control().reenter_staging(&partition_directive) {
            StagingReentry::Refreshed => {
                sender.send(Ok(0));
                return;
            }
            StagingReentry::Conflicts(staging_partition_info) => {
                sender.send(Err(StagingPartitionExprMismatchSnafu {
                    manifest_expr: staging_partition_info
                        .as_ref()
                        .and_then(|info| info.partition_expr().map(ToString::to_string)),
                    request_expr: format!("{:?}", partition_directive),
                }
                .build()));
                return;
            }
            StagingReentry::NotStaging => {}
        }
        if let Err(e) = region.version().ensure_no_pending_tails() {
            sender.send(Err(e));
            return;
        }
        // Rows in the memtable need a flush first, which a region that awaits its Leader lease
        // cannot commit.
        if !region.version().memtables.is_empty()
            && let Err(e) = region.state_control().ensure_leader_lease_or_downgrading()
        {
            sender.send(Err(e));
            return;
        }

        // Retain the compaction fence while the DDL later waits for flush.
        if self.compaction_scheduler.is_compacting(region_id) {
            self.wait_for_compaction(SenderDdlRequest {
                region_id,
                sender,
                request: DdlRequest::EnterStaging(EnterStagingRequest {
                    partition_directive,
                    requirements,
                }),
            });
            return;
        }

        let version = region.version();
        if !version.memtables.is_empty() {
            // If memtable is not empty, we can't enter staging directly and need to flush
            // all memtables first.
            info!("Flush region: {} before entering staging", region_id);
            debug_assert!(!region.is_staging());
            let task = self.new_flush_task(
                &region,
                FlushReason::EnterStaging,
                None,
                self.config.clone(),
            );
            if let Err(e) =
                self.flush_scheduler
                    .schedule_flush(region.region_id, &region.version_control, task)
            {
                // Unable to flush the region, send error to waiter.
                sender.send(Err(e));
                return;
            }

            // Safety: We have requested flush.
            self.wait_for_flush(SenderDdlRequest {
                region_id,
                sender,
                request: DdlRequest::EnterStaging(EnterStagingRequest {
                    partition_directive: partition_directive.clone(),
                    requirements,
                }),
            });

            return;
        }

        self.handle_enter_staging(region, partition_directive, sender);
    }

    async fn enter_staging(
        region: &MitoRegionRef,
        partition_directive: &StagingPartitionDirective,
    ) -> Result<()> {
        let now = Instant::now();
        // First step: clear all staging manifest files.
        {
            let mut manager = region.manifest_ctx.manifest_manager.write().await;
            // EnteringStaging fences new checkpoints. An older one that started publication
            // must finish cleanup before remap can list and fetch its deltas.
            manager.cancel_pending_checkpoint().await;
            manager
                .clear_staging_manifest_and_dir()
                .await
                .inspect_err(|e| {
                    error!(
                        e;
                        "Failed to clear staging manifest files for region {}",
                        region.region_id
                    );
                })?;

            info!(
                "Cleared all staging manifest files for region {}, elapsed: {:?}",
                region.region_id,
                now.elapsed(),
            );
        }

        let partition_expr = match partition_directive {
            StagingPartitionDirective::UpdatePartitionExpr(partition_expr) => {
                partition_expr.clone()
            }
            StagingPartitionDirective::RejectAllWrites => {
                info!(
                    "Enter staging with reject all writes, region_id: {}",
                    region.region_id
                );
                // Rejects all writes just a memory flag, no need to write new staging manifest.
                return Ok(());
            }
        };

        // Second step: write new staging manifest.
        let change = RegionPartitionExprChange {
            partition_expr: Some(partition_expr.clone()),
        };
        let action_list =
            RegionMetaActionList::with_action(RegionMetaAction::PartitionExprChange(change));
        region
            .manifest_ctx
            .update_manifest_for_enter_staging(action_list)
            .await?;

        Ok(())
    }

    fn handle_enter_staging(
        &self,
        region: MitoRegionRef,
        partition_directive: StagingPartitionDirective,
        sender: OptionOutputTx,
    ) {
        if let Err(e) = region.state_control().begin_staging_entry() {
            sender.send(Err(e));
            return;
        }

        let listener = self.listener.clone();
        let request_sender = self.sender.clone();
        common_runtime::spawn_global(async move {
            let now = Instant::now();
            let result = Self::enter_staging(&region, &partition_directive).await;
            match result {
                Ok(_) => {
                    info!(
                        "Created staging manifest for region {}, elapsed: {:?}",
                        region.region_id,
                        now.elapsed(),
                    );
                }
                Err(ref e) => {
                    // Unset the staging manifest
                    region
                        .manifest_ctx
                        .manifest_manager
                        .write()
                        .await
                        .unset_staging_manifest();
                    error!(
                        "Failed to create staging manifest for region {}: {:?}, elapsed: {:?}",
                        region.region_id,
                        e,
                        now.elapsed(),
                    );
                }
            }

            let notify = WorkerRequest::Background {
                region_id: region.region_id,
                notify: BackgroundNotify::EnterStaging(EnterStagingResult {
                    origin: region.manifest_ctx.clone(),
                    region_id: region.region_id,
                    sender,
                    result,
                    partition_directive,
                }),
            };
            listener
                .on_enter_staging_result_begin(region.region_id)
                .await;

            if let Err(res) = request_sender
                .send(WorkerRequestWithTime::new(notify))
                .await
            {
                warn!(
                    "Failed to send enter staging result back to the worker, region_id: {}, res: {:?}",
                    region.region_id, res
                );
            }
        });
    }

    /// Handles enter staging result.
    pub(crate) async fn handle_enter_staging_result(
        &mut self,
        enter_staging_result: EnterStagingResult,
    ) {
        let region = match self.regions.get_region(enter_staging_result.region_id) {
            Some(region) => region,
            None => {
                self.reject_region_stalled_requests(&enter_staging_result.region_id);
                enter_staging_result.sender.send(
                    RegionNotFoundSnafu {
                        region_id: enter_staging_result.region_id,
                    }
                    .fail(),
                );
                return;
            }
        };

        let result = match enter_staging_result.result {
            Ok(()) => {
                let directive = enter_staging_result.partition_directive;
                region
                    .finish_staging_entry(StagingPartitionInfo::from_partition_directive(
                        directive.clone(),
                    ))
                    .inspect(|_| {
                        info!(
                            "Updated region {} staging partition directive to {:?}",
                            region.region_id, directive
                        )
                    })
            }
            Err(e) => {
                region.state_control().cancel_staging_entry();
                Err(e)
            }
        };
        enter_staging_result.sender.send(result.map(|_| 0));
        // Handles the stalled requests.
        self.handle_region_stalled_requests(&enter_staging_result.region_id, true)
            .await;
    }
}
