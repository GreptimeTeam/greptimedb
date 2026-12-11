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

//! Datanode-side publication of one independently submitted TWCS unit.

#[cfg(test)]
mod tests;

use std::collections::HashSet;
use std::sync::{Arc, Mutex};

use snafu::ensure;
use store_api::ManifestVersion;
use store_api::storage::RegionId;

use crate::compaction::compactor::{CompactionRegion, MergeOutput, invoke_sst_hook};
use crate::compaction::unit::CompactionUnit;
use crate::engine::region_hook::RegionHookRef;
use crate::error::{
    CompactionCancelledSnafu, InvalidRequestSnafu, Result, StaleCompactionExecutionSnafu,
};
use crate::manifest::action::{RegionEdit, RegionManifest};
use crate::schedule::CancellableTaskState;
use crate::sst::FormatType;
use crate::sst::file::{FileMeta, Level};

/// One write attempt across *all* clones of the region submitted to a plugin.
/// This capability stays on the datanode; neither it nor the task state goes on the wire.
#[derive(Clone, Debug)]
pub(crate) struct RemotePublication(Arc<RemotePublicationInner>);

#[derive(Debug)]
struct RemotePublicationInner {
    /// Capture metadata, not file lifetimes: a late callback need not delay ordinary purge.
    inputs: Box<[FileMeta]>,
    /// None for expiration; one logical merge may roll over into multiple physical SSTs.
    output_level: Option<Level>,
    time_window_size: i64,
    task: CancellableTaskState,
    phase: Mutex<PublicationPhase>,
}

#[derive(Debug, PartialEq, Eq)]
enum PublicationPhase {
    Pending,
    Claimed,
    Revoked,
}

impl RemotePublication {
    /// Authorizes one independently submitted TWCS merge or expiration unit.
    pub(crate) fn new(unit: &CompactionUnit, state: CancellableTaskState) -> Self {
        // A partial legacy result for a shared-input, multi-output group can echo
        // every input even though some slices failed. Never authorize such a group.
        let (output_level, phase) = match unit.outputs.as_slice() {
            [] => (None, PublicationPhase::Pending),
            [out] if matches!(out.output_level, 0 | 1) => {
                (Some(out.output_level), PublicationPhase::Pending)
            }
            _ => (None, PublicationPhase::Revoked),
        };
        Self(Arc::new(RemotePublicationInner {
            inputs: unit.inputs.iter().map(|f| f.meta_ref().clone()).collect(),
            output_level,
            time_window_size: unit.time_window_size,
            task: state,
            phase: Mutex::new(phase),
        }))
    }

    /// Returns true if the remote attempt cannot write, including on repeated revocation.
    /// Does not cancel the unit: local fallback may use the same task state.
    pub(crate) fn revoke(&self) -> bool {
        let mut phase = self.0.phase.lock().unwrap();
        if *phase == PublicationPhase::Claimed {
            return false;
        }
        *phase = PublicationPhase::Revoked;
        true
    }

    fn claim(&self, region_id: RegionId) -> Result<()> {
        let mut phase = self.0.phase.lock().unwrap();
        ensure!(
            *phase == PublicationPhase::Pending,
            StaleCompactionExecutionSnafu { region_id }
        );
        // Keep revoke atomic with crossing the shared cancellation boundary. It must
        // never report a started commit if request_cancel actually won, or fence a
        // submission and then let its late claim disable cancellation of the fallback.
        if !self.0.task.mark_commit_started() {
            *phase = PublicationPhase::Revoked;
            return CompactionCancelledSnafu.fail();
        }
        *phase = PublicationPhase::Claimed;
        Ok(())
    }

    /// Publishes through the ordinary compaction edit path with an additional locked
    /// precondition. Rejection (or a lost acknowledgement) is not proof an output is
    /// unreferenced. Leave remote objects to manifest-aware GC, not eager cleanup.
    pub(crate) async fn publish(
        &self,
        region: &CompactionRegion,
        output: MergeOutput,
    ) -> Result<(RegionEdit, ManifestVersion)> {
        let result = self.publish_if_valid(region, output).await;
        if result.is_err() {
            // Even a rejected result is terminal for this submission. A later clone
            // must not race fallback or turn a reported failure into a live edit.
            self.revoke();
        }
        result
    }

    async fn publish_if_valid(
        &self,
        region: &CompactionRegion,
        output: MergeOutput,
    ) -> Result<(RegionEdit, ManifestVersion)> {
        self.validate_result(region, &output)?;
        let ctx = &region.manifest_ctx;
        let hook = region.plugins.get::<RegionHookRef>();
        let claim_at_write = hook.is_none();
        if let Some(hook) = hook {
            {
                let manager = ctx.manifest_manager.read().await;
                let manifest = ctx.remote_compaction_manifest(&manager)?;
                self.validate_current(region, &manifest, &output.files_to_add)?;
                self.claim(region.region_id)?;
            }
            // Hooks can themselves take the manifest lock. The manifest may change
            // while reporting these SSTs; only the check below authorizes the write.
            invoke_sst_hook(
                Some(hook),
                region.region_id,
                &region.region_metadata,
                &output,
            )
            .await;
        }

        // An older executor may not echo newer FileMeta fields. Only its input
        // identities are evidence of completion; the edit uses the DN's snapshot.
        let (edit, version) = ctx
            .update_manifest_for_remote_compaction(output.into_region_edit(), |manifest, edit| {
                self.validate_current(region, manifest, &edit.files_to_add)?;
                // Index builds can republish an input since the pick. Record the
                // entries this unit actually removes, not the pick-time metadata.
                edit.files_to_remove = self.current_inputs(manifest).ok_or_else(|| {
                    StaleCompactionExecutionSnafu {
                        region_id: region.region_id,
                    }
                    .build()
                })?;
                if claim_at_write {
                    self.claim(region.region_id)?;
                }
                Ok(())
            })
            .await?;
        Ok((edit, version))
    }

    /// Returns the current manifest entries for this unit's inputs.
    fn current_inputs(&self, manifest: &RegionManifest) -> Option<Vec<FileMeta>> {
        self.0
            .inputs
            .iter()
            .map(|input| {
                manifest
                    .files
                    .get(&input.file_id)
                    .map(|file| file.as_ref().clone())
            })
            .collect()
    }

    fn validate_result(&self, region: &CompactionRegion, output: &MergeOutput) -> Result<()> {
        let region_id = region.region_id;
        // Legacy merge_ssts can return Ok with only successful removals (or no
        // removals). An empty *addition* list is legitimate even for a complete
        // merge. It is the distinct, complete input set that proves completion.
        let mut removed: HashSet<_> = output
            .files_to_remove
            .iter()
            .map(FileMeta::file_id)
            .collect();
        ensure!(
            !self.0.inputs.is_empty()
                && self.0.inputs.len() == output.files_to_remove.len()
                && self
                    .0
                    .inputs
                    .iter()
                    .all(|f| matches!(f.level, 0 | 1) && removed.remove(&f.file_id())),
            InvalidRequestSnafu {
                region_id,
                reason: "Remote compaction did not replace exactly its selected inputs"
            }
        );
        ensure!(
            output.compaction_time_window == Some(self.0.time_window_size),
            InvalidRequestSnafu {
                region_id,
                reason: "Remote compaction window does not match the submitted unit"
            }
        );
        region.current_version.options.validate_file_formats(
            region_id,
            &output.files_to_add,
            [],
        )?;
        let mut ids = HashSet::new();
        ensure!(
            output.files_to_add.iter().all(|f| {
                f.region_id == region_id
                    && Some(f.level) == self.0.output_level
                    && ids.insert(f.file_id)
            }) && (output.sst_infos.is_empty()
                || output
                    .sst_infos
                    .iter()
                    .map(|info| info.file_id)
                    .eq(output.files_to_add.iter().map(|f| f.file_id))),
            InvalidRequestSnafu {
                region_id,
                reason: "Unexpected remote compaction output files"
            }
        );
        Ok(())
    }

    fn validate_current(
        &self,
        region: &CompactionRegion,
        manifest: &RegionManifest,
        additions: &[FileMeta],
    ) -> Result<()> {
        let region_id = region.region_id;
        let options = &region.current_version.options;
        let captured = &region.region_metadata;
        let current = &manifest.metadata;
        // Compaction can materialize a cast. Publishing after another type change
        // could make the output read differently from the original inputs.
        let same_column_types = Arc::ptr_eq(captured, current)
            || captured.column_metadatas.iter().all(|column| {
                current
                    .column_by_id(column.column_id)
                    .is_none_or(|other| column.is_same_datatype(other))
            });
        ensure!(
            current.region_id == region_id
                && captured.region_id == current.region_id
                && captured.partition_expr_version == current.partition_expr_version
                && captured.partition_expr == current.partition_expr
                && same_column_types
                && manifest.pending_tails.is_empty()
                && manifest
                    .append_mode
                    .is_none_or(|append| append == options.append_mode)
                && (manifest.sst_format == FormatType::Narthex)
                    == (options.sst_format == Some(FormatType::Narthex))
                && self.0.inputs.iter().all(|f| {
                    manifest
                        .files
                        .get(&f.file_id)
                        .is_some_and(|current| same_data_file(f, current))
                }),
            StaleCompactionExecutionSnafu { region_id }
        );
        // Includes collisions with a selected input or another unit's output. A
        // compaction adds fresh data files; it never overwrites an existing reference.
        ensure!(
            additions
                .iter()
                .all(|f| !manifest.files.contains_key(&f.file_id)
                    && !manifest.series_indexes.contains_key(&f.file_id)),
            InvalidRequestSnafu {
                region_id,
                reason: "Remote compaction output file is already in the manifest"
            }
        );
        Ok(())
    }
}

/// Returns whether two entries describe the same data file.
///
/// Async index builds republish an existing SST with only index metadata changed,
/// and that publication can land between the pick and this unit's commit. The
/// merge and its removal depend on the data file, so compare everything except
/// the index generation the pick cannot freeze.
fn same_data_file(picked: &FileMeta, current: &FileMeta) -> bool {
    let mut picked = picked.clone();
    let mut current = current.clone();
    for meta in [&mut picked, &mut current] {
        meta.available_indexes = Default::default();
        meta.indexes = Default::default();
        meta.json_path_index_skips.clear();
        meta.index_file_size = 0;
        meta.index_version = 0;
    }
    picked == current
}
