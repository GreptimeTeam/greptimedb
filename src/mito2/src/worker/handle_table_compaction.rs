// Copyright 2023-2026 GrepTime Inc.
//
// This file is part of the GreptimeDB Enterprise Edition and is licensed under
// the GreptimeDB Enterprise License. You may not use this file except in
// compliance with that license. A copy of the license is available at the root
// of this repository in the file LICENSE-ENTERPRISE.
//
// Unless required by applicable law or agreed to in writing, this software is
// distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND,
// either express or implied.

//! At-least-once requests, conditional file publication, no durable task state.

use std::collections::HashSet;

use snafu::ensure;
use store_api::storage::RegionId;

use crate::engine::table_compaction::{
    PublicationContext, is_table_compaction_metadata_compatible, output,
};
use crate::error::{InvalidRequestSnafu, RegionBusySnafu, Result, StaleCompactionExecutionSnafu};
use crate::manifest::action::{RegionEdit, RegionManifest, RegionMetaAction, RegionMetaActionList};
use crate::region::{MitoRegionRef, RegionLeaderState, RegionRoleState};
use crate::request::RegionEditOutcome;
use crate::sst::file::{FileMeta, LEVEL_SHARED};

pub(crate) async fn publish(
    region: &MitoRegionRef,
    context: &PublicationContext,
    edit: RegionEdit,
) -> Result<RegionEditOutcome> {
    let snapshot = region.manifest_ctx.manifest().await;
    let replay = is_replay(region, context, &edit, &snapshot)?;
    validate_files(region, context, &edit)?;
    if !replay {
        check_sequence_policy(region, context, &edit)?;
        output::verify_and_notify(region, &context.metadata, &edit.files_to_add).await?;
    }

    let mut manager = region.manifest_ctx.manifest_manager.write().await;
    ensure!(
        matches!(
            region.state(),
            RegionRoleState::Leader(RegionLeaderState::Editing | RegionLeaderState::Downgrading)
        ) && !manager.is_stopped(),
        RegionBusySnafu {
            region_id: region.region_id
        }
    );
    if is_replay(region, context, &edit, &manager.manifest())? {
        region
            .manifest_ctx
            .ensure_leader_lease_or_downgrading(region.region_id)?;
        region.manifest_ctx.ensure_commit_deadline(&manager)?;
        return Ok(RegionEditOutcome::AlreadyApplied);
    }
    // A previously satisfied request skipped object verification.
    ensure!(
        !replay,
        StaleCompactionExecutionSnafu {
            region_id: region.region_id
        }
    );
    check_sequence_policy(region, context, &edit)?;
    let pending = match region
        .manifest_ctx
        .update_locked(
            &mut manager,
            RegionMetaActionList::with_action(RegionMetaAction::Edit(edit)),
            false,
        )
        .await
    {
        Ok(pending) => pending,
        Err(error) => {
            if error.may_have_persisted_manifest_update() {
                // Do not accept another publication against a potentially stale
                // in-memory file set. Completion removes this incarnation.
                manager.stop().await;
            }
            return Err(error);
        }
    };
    drop(manager);
    pending.fire().await;
    Ok(RegionEditOutcome::Written)
}

fn check_sequence_policy(
    region: &MitoRegionRef,
    context: &PublicationContext,
    edit: &RegionEdit,
) -> Result<()> {
    // An exact scan can skip an unmarked input below its lower bound, but
    // an unmarked replacement can inherit a higher sequence from another input.
    if !context.options.preserve_row_sequence && region.version().options.preserve_row_sequence {
        ensure!(
            edit.files_to_add
                .iter()
                .all(|file| file.preserve_row_sequence),
            StaleCompactionExecutionSnafu {
                region_id: region.region_id
            }
        );
    }
    Ok(())
}

fn is_replay(
    region: &MitoRegionRef,
    context: &PublicationContext,
    edit: &RegionEdit,
    manifest: &RegionManifest,
) -> Result<bool> {
    let region_id = region.region_id;
    ensure!(
        is_table_compaction_metadata_compatible(&context.metadata, &manifest.metadata)
            && !edit.files_to_remove.is_empty(),
        StaleCompactionExecutionSnafu { region_id }
    );
    let matches_input = |input: &FileMeta| {
        let Some(current) = manifest.files.get(&input.file_id) else {
            return false;
        };
        if current.dedup_marker_trusted && !input.dedup_marker_trusted {
            // An older compactor drops this field when it decodes the input snapshot.
            let mut aligned = input.clone();
            aligned.dedup_marker_trusted = true;
            &aligned == current.as_ref()
        } else {
            input == current.as_ref()
        }
    };
    if edit.files_to_remove.iter().all(matches_input) {
        ensure!(
            edit.files_to_add
                .iter()
                .all(|file| !manifest.files.contains_key(&file.file_id)),
            InvalidRequestSnafu {
                region_id,
                reason: "Invalid region-local compaction output"
            }
        );
        return Ok(false);
    }

    // With no durable receipt, only a still-visible, nonempty replacement proves success.
    let matches_output =
        |output: &FileMeta| manifest.files.get(&output.file_id).map(AsRef::as_ref) == Some(output);
    ensure!(
        edit.files_to_remove
            .iter()
            .all(|file| !manifest.files.contains_key(&file.file_id))
            && !edit.files_to_add.is_empty()
            && edit.files_to_add.iter().all(matches_output),
        StaleCompactionExecutionSnafu { region_id }
    );
    Ok(true)
}

fn validate_files(
    region: &MitoRegionRef,
    context: &PublicationContext,
    edit: &RegionEdit,
) -> Result<()> {
    let region_id = region.region_id;
    let mut inputs = HashSet::new();
    ensure!(
        edit.files_to_remove
            .iter()
            .all(|file| file.level == LEVEL_SHARED
                && file.region_id.table_id() == region_id.table_id()
                && inputs.insert(file.file_id)),
        InvalidRequestSnafu {
            region_id,
            reason: "Expected distinct, already-admitted shared inputs"
        }
    );
    let trusted = context.options.preserve_row_sequence
        && edit
            .files_to_remove
            .iter()
            .all(|file| file.is_effective_target_sequence_trusted(region_id));
    let partition =
        crate::region::parse_partition_expr(context.metadata.partition_expr.as_deref())?;
    let sequence = edit
        .files_to_remove
        .iter()
        .map(|file| file.sequence)
        .collect::<Option<Vec<_>>>()
        .and_then(|sequences| sequences.into_iter().max());
    let mut outputs = HashSet::new();
    ensure!(
        edit.files_to_add
            .iter()
            .all(|file| file.region_id == region_id
                && file.level == 0
                && outputs.insert(file.file_id)
                && file.partition_expr.as_deref() == partition.as_ref()
                && file.preserve_row_sequence == trusted
                && !file.dedup_marker_trusted
                && file.sequence == sequence),
        InvalidRequestSnafu {
            region_id,
            reason: "Invalid region-local compaction output"
        }
    );
    validate_row_sequence_provenance(region_id, &edit.files_to_remove, &edit.files_to_add)
}

/// Rejects an output's original-row-sequence claim unless every pinned input proves it: a router
/// decides per row which input feeds an output.
///
/// A substituted bound needs no inventory argument: it is the statement of the inputs the output
/// was planned from, and a bound that over-reaches only refuses an exact read of the output.
fn validate_row_sequence_provenance(
    region_id: RegionId,
    inputs: &[FileMeta],
    outputs: &[FileMeta],
) -> Result<()> {
    let claimed = outputs
        .iter()
        .any(|output| output.has_original_row_sequences());
    ensure!(
        !claimed
            || inputs.iter().all(|input| {
                input.region_id == region_id && input.has_original_row_sequences()
            }),
        InvalidRequestSnafu {
            region_id,
            reason: "Original row sequences are unprovable for this input inventory"
        }
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use store_api::storage::FileId;

    use super::*;
    use crate::sst::file::RowSequenceProvenance;

    fn proved(region_id: RegionId, prove: bool) -> FileMeta {
        let file_id = FileId::random();
        FileMeta {
            region_id,
            file_id,
            row_sequence_provenance: prove.then_some(RowSequenceProvenance::Original),
            ..Default::default()
        }
    }

    #[test]
    fn test_unproved_input_rejects_original_output() {
        let region_id = RegionId::new(1, 1);
        let inputs = [proved(region_id, true), proved(region_id, false)];
        let outputs = [proved(region_id, true)];

        let error = validate_row_sequence_provenance(region_id, &inputs, &outputs).unwrap_err();
        assert!(
            matches!(&error, crate::error::Error::InvalidRequest { region_id: id, .. } if *id == region_id),
            "{error:?}"
        );
    }

    #[test]
    fn test_proved_inputs_allow_original_output() {
        let region_id = RegionId::new(1, 1);
        let inputs = [proved(region_id, true), proved(region_id, true)];
        let outputs = [proved(region_id, true)];

        validate_row_sequence_provenance(region_id, &inputs, &outputs).unwrap();
    }
}
