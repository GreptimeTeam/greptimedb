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

//! Handling truncate related requests.

use common_telemetry::{debug, info, warn};
use store_api::logstore::LogStore;
use store_api::region_request::RegionTruncateRequest;
use store_api::storage::RegionId;

use crate::error::RegionNotFoundSnafu;
use crate::manifest::action::{RegionTruncate, TruncateKind};
use crate::region::{LeaderState, RegionAction};
use crate::request::{
    DdlRequest, DiscardUnflushedResult, OptionOutputTx, SenderDdlRequest, TruncateResult,
};
use crate::wal::WalRelease;
use crate::worker::RegionWorkerLoop;

impl<S: LogStore> RegionWorkerLoop<S> {
    pub(crate) async fn handle_truncate_request(
        &mut self,
        region_id: RegionId,
        req: RegionTruncateRequest,
        sender: OptionOutputTx,
    ) {
        let region = match self.get_region_for_action(region_id, RegionAction::Truncate) {
            Ok(region) => region,
            Err(e) => {
                sender.send(Err(e));
                return;
            }
        };
        // Truncating leaves the pending tails in the manifest, so their rows would come back.
        if let Err(e) = region.version().ensure_no_pending_tails() {
            sender.send(Err(e));
            return;
        }

        // Fence compaction before any later flush wait so handed-off DDLs keep admission paused.
        if self.compaction_scheduler.is_compacting(region_id) {
            self.wait_for_compaction(SenderDdlRequest {
                region_id,
                sender,
                request: DdlRequest::Truncate(req),
            });
            return;
        }
        if self.flush_scheduler.is_flush_requested(region_id) {
            self.wait_for_flush(SenderDdlRequest {
                region_id,
                sender,
                request: DdlRequest::Truncate(req),
            });
            self.listener.on_flush_cancel_requested(region_id);
            return;
        }

        let version_data = region.version_control.current();

        match req {
            RegionTruncateRequest::All => {
                info!("Try to fully truncate region {}", region_id);

                let truncated_entry_id = version_data.last_entry_id;
                let truncated_sequence = version_data.committed_sequence;

                // Write region truncated to manifest.
                let truncate = RegionTruncate {
                    region_id,
                    kind: TruncateKind::All {
                        truncated_entry_id,
                        truncated_sequence,
                    },
                    timestamp_ms: None,
                };

                self.handle_manifest_truncate_action(region, truncate, Vec::new(), sender);
            }
            RegionTruncateRequest::Unflushed => {
                let memtables = &version_data.version.memtables;
                if memtables.is_empty()
                    && version_data.version.flushed_entry_id == version_data.last_entry_id
                    && version_data.version.flushed_sequence == version_data.committed_sequence
                {
                    self.update_topic_latest_entry_id(&region);
                    let release = WalRelease::keeping_tails(
                        &version_data.version.pending_tails,
                        self.file_ref_manager.node_id(),
                        version_data.version.flushed_entry_id,
                    );
                    let result = self
                        .wal
                        .obsolete(region_id, release, &region.provider)
                        .await
                        .map(|_| 0);
                    sender.send(result);
                    return;
                }

                let discarded_rows = memtables.num_rows();
                let discarded_bytes = memtables.decoded_bytes() as u64;
                warn!(
                    "Discarding unflushed data from region {}, entry_id: {}, sequence: {}, estimated rows: {}, estimated bytes: {}",
                    region_id,
                    version_data.last_entry_id,
                    version_data.committed_sequence,
                    discarded_rows,
                    discarded_bytes,
                );

                self.handle_manifest_discard_unflushed_action(
                    region,
                    version_data.last_entry_id,
                    version_data.committed_sequence,
                    discarded_rows,
                    discarded_bytes,
                    sender,
                );
            }
            RegionTruncateRequest::ByTimeRanges { time_ranges } => {
                info!(
                    "Try to partially truncate region {} by time ranges: {:?}",
                    region_id, time_ranges
                );
                // find all files that are fully contained in the time ranges
                let mut files_to_truncate = Vec::new();
                for level in version_data.version.ssts.levels() {
                    for file in level.files() {
                        let file_time_range = file.time_range();
                        // TODO(discord9): This is a naive way to check if is contained, we should
                        // optimize it later.
                        let is_subset = time_ranges.iter().any(|(start, end)| {
                            file_time_range.0 >= *start && file_time_range.1 <= *end
                        });

                        if is_subset {
                            files_to_truncate.push(file.meta_ref().clone());
                        }
                    }
                }
                debug!(
                    "Found {} files to partially truncate in region {}",
                    files_to_truncate.len(),
                    region_id
                );

                // this could happen if all files are not fully contained in the time ranges
                if files_to_truncate.is_empty()
                    && version_data.version.options.sst_format
                        != Some(crate::sst::FormatType::Narthex)
                {
                    info!("No files to truncate in region {}", region_id);
                    // directly send success back as no files to truncate
                    // and no background notify is needed
                    sender.send(Ok(0));
                    return;
                }
                let truncate = RegionTruncate {
                    region_id,
                    kind: TruncateKind::Partial {
                        files_to_remove: files_to_truncate,
                    },
                    timestamp_ms: None,
                };
                self.handle_manifest_truncate_action(region, truncate, time_ranges, sender);
            }
        };
    }

    /// Handles truncate result.
    pub(crate) async fn handle_truncate_result(&mut self, truncate_result: TruncateResult) {
        let region_id = truncate_result.region_id;
        let Some(region) = self.regions.get_region(region_id) else {
            truncate_result.sender.send(
                RegionNotFoundSnafu {
                    region_id: truncate_result.region_id,
                }
                .fail(),
            );
            return;
        };

        // We are already in the worker loop so we can set the state first.
        region
            .state_control()
            .finish_operation(LeaderState::TRUNCATING);

        match truncate_result.result {
            Ok(indexes) => {
                // Applies the truncate action to the region.
                region
                    .version_control
                    .truncate(truncate_result.kind.clone(), indexes);
                // A truncate removes the index files a cached window points at.
                if let Some(cache) = &self.series_index_cache {
                    cache.invalidate_owner(crate::series_index::cache::region_owner(region_id));
                }
            }
            Err(e) => {
                // Unable to truncate the region.
                truncate_result.sender.send(Err(e));
                return;
            }
        }

        // Notifies flush scheduler.
        self.flush_scheduler.on_region_truncated(region_id);
        // Notifies compaction scheduler.
        self.compaction_scheduler.on_region_truncated(region_id);
        // Notifies index build scheduler.
        self.index_build_scheduler
            .on_region_truncated(region_id)
            .await;

        if let TruncateKind::All {
            truncated_entry_id,
            truncated_sequence: _,
        } = &truncate_result.kind
        {
            // Make all data obsolete.
            let release = WalRelease::keeping_tails(
                &region.version().pending_tails,
                self.file_ref_manager.node_id(),
                *truncated_entry_id,
            );
            if let Err(e) = self
                .wal
                .obsolete(region_id, release, &region.provider)
                .await
            {
                truncate_result.sender.send(Err(e));
                return;
            }
        }

        info!(
            "Complete truncating region: {}, kind: {:?}.",
            region_id, truncate_result.kind
        );

        truncate_result.sender.send(Ok(0));
    }

    /// Handles the result of advancing the replay frontier for unflushed data.
    pub(crate) async fn handle_discard_unflushed_result(&mut self, result: DiscardUnflushedResult) {
        let region_id = result.region_id;
        let Some(region) = self.regions.get_region(region_id) else {
            result.sender.send(RegionNotFoundSnafu { region_id }.fail());
            return;
        };

        region
            .state_control()
            .finish_operation(LeaderState::TRUNCATING);

        if let Err(e) = result.result {
            result.sender.send(Err(e));
            return;
        }

        region
            .version_control
            .discard_unflushed(result.discarded_entry_id, result.discarded_sequence);

        // The flush and compaction schedulers are already quiesced because the request
        // queued itself behind any running job, so these two are usually no-ops. Index
        // builds aren't queued that way, so pending builds for surviving files are
        // retired here. They would abort anyway while the region sits in `Truncating`,
        // and those files may need a later index rebuild.
        self.flush_scheduler.on_region_truncated(region_id);
        self.compaction_scheduler.on_region_truncated(region_id);
        self.index_build_scheduler
            .on_region_truncated(region_id)
            .await;
        self.update_topic_latest_entry_id(&region);

        // Discarding memtables releases write buffer memory. Notify other workers and
        // retry requests stalled on this worker before WAL cleanup, which may fail even
        // though the memory has already been released.
        self.notify_group();
        self.handle_stalled_requests().await;

        let release = WalRelease::keeping_tails(
            &region.version().pending_tails,
            self.file_ref_manager.node_id(),
            result.discarded_entry_id,
        );
        if let Err(e) = self
            .wal
            .obsolete(region_id, release, &region.provider)
            .await
        {
            result.sender.send(Err(e));
            return;
        }

        warn!(
            "Discarded unflushed data from region {}, entry_id: {}, sequence: {}, estimated rows: {}, estimated bytes: {}",
            region_id,
            result.discarded_entry_id,
            result.discarded_sequence,
            result.discarded_rows,
            result.discarded_bytes,
        );
        result.sender.send(Ok(0));
    }
}
