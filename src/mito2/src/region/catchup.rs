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

use std::sync::Arc;
use std::time::Instant;

use common_telemetry::{info, warn};
use futures::try_join;
use snafu::{OptionExt, ensure};
use store_api::ManifestVersion;
use store_api::logstore::LogStore;
use store_api::region_request::RegionCatchupRequest;
use store_api::storage::{RegionId, SequenceNumber};

use crate::engine::region_hook::PendingManifestHook;
use crate::error::{self, Result};
use crate::lease::{GrantedLeases, NodeLease};
use crate::manifest::action::{
    HandoffFloor, PendingTail, RegionEdit, RegionManifest, UptoKind, WalRecoveryEdit,
};
use crate::manifest::manager::RegionManifestManager;
use crate::region::MitoRegion;
use crate::region::opener::{WalReplayOptions, check_wal_history, replay_memtable};
use crate::sst::file::UncommittedSsts;
use crate::tail_replay::{ReplayedSource, TailReplayTask, max_sequence};
use crate::wal::entry_distributor::WalEntryReceiver;
use crate::wal::{EntryId, Wal, WalRelease};

/// How far a handover raises the committed sequence above the largest sequence this node knows
/// the region used, in the manifest or on this node, so that writes accepted while the recorded
/// tail is replayed outrank its rows. Those rows keep the sequences their source gave them, which
/// this node does not know: the gap allows the source fewer than 2^40 sequences that the manifest
/// does not record.
const HANDOVER_SEQUENCE_GAP: SequenceNumber = 1 << 40;
/// The largest committed sequence a handover raises a region to, which allows about 2^22
/// handovers that record a tail. A handover that would pass it fails, leaving the sequences above
/// it to the region's writes, which allocate them without checking for overflow.
const MAX_HANDOVER_SEQUENCE: SequenceNumber = 1 << 62;

/// What the engine prepared for a catchup before it sent the request to the worker.
#[derive(Debug)]
pub(crate) enum CatchupPreparation {
    /// Nothing: the catchup reads the WAL itself if it replays entries.
    Nothing,
    /// Receives the entries of the region from a read of the WAL it shares with other regions.
    SharedRead(WalEntryReceiver),
    /// What a takeover needs, or why the engine failed to prepare it.
    Takeover(Result<TakeoverPrepared>),
}

/// What a takeover, a catchup that carries no entry its source reported, prepares before the
/// worker checks the region.
#[derive(Debug, Clone, Copy)]
pub(crate) struct TakeoverPrepared {
    /// The latest manifest version in storage when the takeover began. The takeover commits
    /// the version after it.
    pub(crate) version: ManifestVersion,
    /// When reading that version returned. Only a lease of a heartbeat sent later counts.
    pub(crate) read_at: Instant,
    /// The bound the listing of the source's WAL returned, at or above every entry in the listed
    /// objects.
    pub(crate) bound: EntryId,
    /// The candidate lease id of the migration's registration of the region.
    pub(crate) candidate_lease_id: u64,
}

/// The candidate lease a takeover waits for before it commits.
pub(crate) struct CandidateLease<'a> {
    pub(crate) prepared: TakeoverPrepared,
    pub(crate) leases: &'a GrantedLeases,
    pub(crate) node_lease: &'a NodeLease,
}

impl CandidateLease<'_> {
    /// Waits for a lease of the region's candidate, see [GrantedLeases::wait_for_candidate_lease].
    pub(crate) async fn wait(&self, region: &MitoRegion) -> Result<()> {
        let region_id = region.region_id;
        self.leases
            .wait_for_candidate_lease(
                self.node_lease,
                region_id,
                self.prepared.candidate_lease_id,
                self.prepared.read_at,
                || region.state_control().is_stopped(),
            )
            .await
            .map_err(|reason| error::CandidateLeaseNotReceivedSnafu { region_id, reason }.build())
    }

    /// Checks again that the lease of this node has not expired, that the latest lease of the
    /// region is the candidate's, and that the manifest `manager` holds is the version the
    /// takeover began from.
    pub(crate) fn check(&self, region_id: RegionId, manager: &RegionManifestManager) -> Result<()> {
        let TakeoverPrepared {
            candidate_lease_id,
            read_at,
            ..
        } = self.prepared;
        ensure!(
            !(self.node_lease.is_enabled() && self.node_lease.is_expired()),
            error::CandidateLeaseNotReceivedSnafu {
                region_id,
                reason: "the lease of this node expired",
            }
        );
        self.leases
            .get(region_id)
            .and_then(|lease| lease.of_candidate_after(candidate_lease_id, read_at))
            .unwrap_or_else(|| Err("no lease sent after the catchup began".to_string()))
            .map_err(|reason| {
                error::CandidateLeaseNotReceivedSnafu { region_id, reason }.build()
            })?;
        ensure!(
            manager.manifest().manifest_version == self.prepared.version,
            error::RegionBusySnafu { region_id }
        );
        Ok(())
    }
}

/// A writable catchup hands over the WAL only when manifest publication can detect conflicts.
pub(crate) fn requires_handover(request: &RegionCatchupRequest, region: &MitoRegion) -> bool {
    request.set_writable && region.region_ctx.is_conditional_publication()
}

/// A takeover must prepare an upper bound because the source reported no entry.
pub(crate) fn takeover_source(request: &RegionCatchupRequest, region: &MitoRegion) -> Option<u64> {
    request
        .source_node_id
        .filter(|_| request.entry_id.is_none() && requires_handover(request, region))
}

/// Hands a region whose manifest is published conditionally over to this node `node_id`, which
/// becomes its writer, from the source node `source_node_id` that reported `upto` as its last
/// entry or, in a takeover (`candidate` is set), whose WAL listing returned `upto`, a bound at or
/// above every entry in the listed objects; entries of the source above `upto` are not recovered.
///
/// With `replay`, for a region that
/// [replays its source before it is writable](MitoRegion::replays_source_before_writable), the
/// source's entries after where the manifest recovers its WAL from are first replayed into SSTs,
/// while a takeover waits for the lease of its candidate. If there is nothing to read (no
/// `replay`, or the manifest already covers `upto`), a takeover waits for that lease while the
/// log store hands the region over (see [Wal::handoff]), which comes next either way.
///
/// Then the catchup commits, after the manifest the region holds (in a takeover, the version it
/// began from), this node's handoff floor, the bound that hand-off returned, and either:
/// - the replayed SSTs, the last entry replayed as the flushed entry id if it is above the
///   manifest's, and, if rows were replayed, their largest sequence as the flushed sequence and a
///   committed sequence at or above it and the largest this node used;
/// - or, without `replay` and if `upto` is above where the manifest recovers the source's WAL
///   from, a tail of the source up to `upto` (of kind Reported, or Listed in a takeover), raising
///   the committed sequence by [HANDOVER_SEQUENCE_GAP]. The tail is replayed in the background
///   once the region is writable.
///
/// Returns the receipt of the manifest hook and the committed edit, which the region's worker
/// applies to the region's version, in order with the edits of flushes and compactions. On a
/// failure, the replay's tracked SSTs are deleted on a best-effort basis, unless the commit may
/// have persisted them.
///
/// Fails before the log store handoff if there are entries to recover and the request names
/// no source, if the replay fails, or, without `replay`, if the region has no sequences left for
/// another handover. Commits nothing if `abandoned` reports, right before the commit, that nobody
/// waits for the catchup any more.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn hand_over<S: LogStore>(
    region: &MitoRegion,
    wal: &Wal<S>,
    node_id: Option<u64>,
    source_node_id: Option<u64>,
    upto: EntryId,
    candidate: Option<CandidateLease<'_>>,
    replay: Option<&TailReplayTask<S>>,
    abandoned: impl FnOnce() -> bool,
) -> Result<(PendingManifestHook, RegionEdit)> {
    let region_id = region.region_id;
    let node_id = node_id.with_context(|| error::UnexpectedSnafu {
        reason: format!("No node id to hand region {region_id} over to"),
    })?;
    let upto_kind = if candidate.is_some() {
        UptoKind::Listed
    } else {
        UptoKind::Reported
    };
    let (bound, tail) = {
        let manifest = region.region_ctx.manifest().await;
        let bound = handoff_entry_id(upto, manifest.flushed_entry_id, &manifest.pending_tails);
        let tail = match replay {
            Some(_) => source_tail(&manifest, source_node_id, upto, upto_kind)?,
            // A handover that cannot commit after this manifest fails before the log store hands
            // the region over. The commit builds the edit again for the manifest it commits after.
            None => {
                handover_edit(
                    &manifest,
                    region.version_control.current().last_sequence,
                    HandoffFloor {
                        node_id,
                        entry_id: bound,
                    },
                    source_node_id,
                    upto,
                    upto_kind,
                )?;
                None
            }
        };
        (bound, tail)
    };
    let (uncommitted, replayed) = match (replay, tail) {
        (Some(replay), Some(tail)) => {
            let replayed = replay_source(region, replay, &tail, candidate.as_ref()).await?;
            (
                Some(replayed.uncommitted),
                Some((replayed.files, replayed.last_entry_id)),
            )
        }
        _ => (None, None),
    };
    let prepared = async {
        // A stop of a region that replays its source before it is writable ends its hand-off;
        // replayed SSTs, if any, are then deleted on a best-effort basis.
        let handoff = async {
            let handoff = wal.handoff(region_id, &region.provider, bound);
            if replay.is_none() {
                return handoff.await;
            }
            tokio::select! {
                floor = handoff => floor,
                () = region.region_ctx.stopped.cancelled() => {
                    error::RegionStoppedSnafu { region_id }.fail()
                }
            }
        };
        // An abandoned hand-off leaves a raised sequence floor and a release record of the
        // unchanged watermark, which only keep this node's later ids higher. If the candidate
        // wait fails, the log store may still persist them while the region's local history
        // (`start_region_history`) is not registered; this attempt commits no handover, and a
        // later successful hand-off registers the history.
        let floor = match (&candidate, &replayed) {
            (Some(candidate), None) => try_join!(handoff, candidate.wait(region))?.0,
            _ => handoff.await?,
        };
        let manager = region.region_ctx.manager.write().await;
        if let Some(candidate) = &candidate {
            candidate.check(region_id, &manager)?;
        }
        let floor = HandoffFloor {
            node_id,
            entry_id: floor,
        };
        let last_sequence = region.version_control.current().last_sequence;
        let edit = match replayed {
            Some((files, last_entry_id)) => replayed_handover_edit(
                &manager.manifest(),
                last_sequence,
                floor,
                files,
                last_entry_id,
            ),
            None => handover_edit(
                &manager.manifest(),
                last_sequence,
                floor,
                source_node_id,
                upto,
                upto_kind,
            )?,
        };
        Ok((manager, edit))
    }
    .await;
    let (mut manager, mut edit) = match prepared {
        Ok(prepared) => prepared,
        Err(e) => return Err(discard(uncommitted, e).await),
    };
    region.region_ctx.intern_edit_partition_exprs(&mut edit);
    let committed = region
        .region_ctx
        .commit_catchup_locked(&mut manager, edit.clone(), abandoned)
        .await;
    drop(manager);
    if let Some(uncommitted) = uncommitted
        && let Err(e) = &committed
        && !e.may_have_persisted_manifest_update()
    {
        uncommitted.cleanup().await;
    }
    Ok((committed?, edit))
}

/// Replays `tail` of the source with `replay` while a takeover waits for the lease of its
/// `candidate`. A failed replay ends the wait; a failed wait cancels the replay. Either failure
/// deletes the replay's tracked SSTs on a best-effort basis.
async fn replay_source<S: LogStore>(
    region: &MitoRegion,
    replay: &TailReplayTask<S>,
    tail: &PendingTail,
    candidate: Option<&CandidateLease<'_>>,
) -> Result<ReplayedSource> {
    let replayed = replay.replay_for_catchup(tail);
    let Some(candidate) = candidate else {
        return replayed.await;
    };
    let waited = candidate.wait(region);
    tokio::pin!(replayed, waited);
    tokio::select! {
        replayed = &mut replayed => {
            let replayed = replayed?;
            match waited.await {
                Ok(()) => Ok(replayed),
                Err(e) => Err(discard(Some(replayed.uncommitted), e).await),
            }
        }
        waited = &mut waited => match waited {
            Ok(()) => replayed.await,
            Err(e) => {
                let _ = replay.state.request_cancel();
                // A replay that ended meanwhile keeps its SSTs until they are discarded here.
                Err(match replayed.await {
                    Ok(replayed) => discard(Some(replayed.uncommitted), e).await,
                    Err(_) => e,
                })
            }
        },
    }
}

/// Deletes, on a best-effort basis, the tracked SSTs a catchup replayed, if any, which no commit
/// persisted, and returns `error`.
async fn discard(uncommitted: Option<UncommittedSsts>, error: error::Error) -> error::Error {
    if let Some(uncommitted) = uncommitted {
        uncommitted.cleanup().await;
    }
    error
}

pub struct RegionCatchupTask<S> {
    entry_receiver: Option<WalEntryReceiver>,
    region: Arc<MitoRegion>,
    replay_checkpoint_entry_id: Option<u64>,
    expected_last_entry_id: Option<u64>,
    /// The largest entry id the region acknowledged on this node.
    acknowledged_entry_id: u64,
    /// Whether the catchup makes the region writable on this node.
    set_writable: bool,
    /// Id of this node.
    node_id: Option<u64>,
    replay_options: WalReplayOptions,
    wal: Wal<S>,
}

impl<S: LogStore> RegionCatchupTask<S> {
    pub(crate) fn new(
        region: Arc<MitoRegion>,
        wal: Wal<S>,
        replay_options: WalReplayOptions,
    ) -> Self {
        Self {
            entry_receiver: None,
            region,
            replay_checkpoint_entry_id: None,
            expected_last_entry_id: None,
            acknowledged_entry_id: 0,
            set_writable: false,
            node_id: None,
            replay_options,
            wal,
        }
    }

    /// Sets whether the catchup makes the region writable on this node.
    pub(crate) fn with_set_writable(mut self, set_writable: bool) -> Self {
        self.set_writable = set_writable;
        self
    }

    /// Sets the id of this node, whose WAL the catchup replays.
    pub(crate) fn with_node_id(mut self, node_id: Option<u64>) -> Self {
        self.node_id = node_id;
        self
    }

    /// Sets the expected last entry id.
    pub(crate) fn with_expected_last_entry_id(
        mut self,
        expected_last_entry_id: Option<u64>,
    ) -> Self {
        self.expected_last_entry_id = expected_last_entry_id;
        self
    }

    /// Sets the largest entry id the region acknowledged on this node, which the replay of a
    /// remote WAL waits to be durable and must reach.
    pub(crate) fn with_acknowledged_entry_id(mut self, acknowledged_entry_id: u64) -> Self {
        self.acknowledged_entry_id = acknowledged_entry_id;
        self
    }

    /// Sets the entry receiver.
    pub(crate) fn with_entry_receiver(mut self, entry_receiver: Option<WalEntryReceiver>) -> Self {
        self.entry_receiver = entry_receiver;
        self
    }

    /// Sets the replay checkpoint entry id.
    pub(crate) fn with_replay_checkpoint_entry_id(
        mut self,
        replay_checkpoint_entry_id: Option<u64>,
    ) -> Self {
        self.replay_checkpoint_entry_id = replay_checkpoint_entry_id;
        self
    }

    pub async fn run(&mut self) -> Result<()> {
        if self.region.provider.is_remote_wal() {
            self.remote_wal_catchup().await
        } else {
            self.local_wal_catchup().await
        }
    }

    async fn remote_wal_catchup(&mut self) -> Result<()> {
        let flushed_entry_id = self.region.version_control.current().last_entry_id;
        // Entries up to where the manifest recovers this node's WAL from are flushed, left to
        // the pending tails or below this node's handoff floor.
        let (replay_from_entry_id, release) = {
            let manifest = self.region.region_ctx.manifest().await;
            let replay_from_entry_id = self
                .replay_checkpoint_entry_id
                .unwrap_or(flushed_entry_id)
                .max(flushed_entry_id)
                .max(manifest.wal_replay_start(self.node_id));
            let release = WalRelease::keeping_tails(
                &manifest.pending_tails,
                self.node_id,
                replay_from_entry_id,
            );
            (replay_from_entry_id, release)
        };
        let region_id = self.region.region_id;
        info!(
            "Trying to replay memtable for region: {region_id}, provider: {:?}, replay from entry id: {replay_from_entry_id}, flushed entry id: {flushed_entry_id}",
            self.region.provider
        );
        let version = self.region.version_control.current().version;
        // A catchup that makes the region writable and carries the entry id its source reported
        // hands the region over to this node's log store; of the catchups of a region whose
        // manifest is published conditionally, only a catchup again gets here, the others are
        // handed over by [hand_over]. From now on the region takes ids above every id the
        // source, the manifest or a pending tail used, so a later rise of its flushed entry id
        // passes none of its new entries, and this node's log store holds its history from here
        // on. A catchup that still has to replay entries above where its
        // replay starts hands nothing over, so if it cannot reach them it leaves nothing behind.
        if self.set_writable
            && let Some(reported_entry_id) = self.expected_last_entry_id
            && reported_entry_id <= replay_from_entry_id
            && !version.options.skip_wal
        {
            let entry_id = handoff_entry_id(
                reported_entry_id,
                version.flushed_entry_id,
                &version.pending_tails,
            );
            self.wal
                .handoff(region_id, &self.region.provider, entry_id)
                .await?;
        }
        check_wal_history(&self.wal, &self.region.provider, &version).await?;
        let timer = Instant::now();
        // The replay reads only what the log store has made durable.
        self.wal
            .durability_barrier(region_id, &self.region.provider)
            .wait(self.acknowledged_entry_id)
            .await?;
        let wal_entry_reader = self
            .entry_receiver
            .take()
            .map(|r| Box::new(r) as _)
            .unwrap_or_else(|| self.wal.wal_entry_reader(&self.region.provider, region_id));
        let on_region_opened = self.wal.on_region_opened();
        let last_entry_id = replay_memtable(
            &self.region.provider,
            wal_entry_reader,
            region_id,
            replay_from_entry_id,
            release,
            &self.region.version_control,
            self.replay_options,
            on_region_opened,
        )
        .await?;
        info!(
            "Elapsed: {:?}, region: {region_id}, provider: {:?} catchup finished. replay from entry id: {replay_from_entry_id}, flushed entry id: {flushed_entry_id}, last entry id: {last_entry_id}, expected: {:?}, acknowledged: {}.",
            timer.elapsed(),
            self.region.provider,
            self.expected_last_entry_id,
            self.acknowledged_entry_id
        );
        // The replay also reaches the entries the region acknowledged on this node.
        let expected_last_entry_id = self
            .expected_last_entry_id
            .unwrap_or_default()
            .max(self.acknowledged_entry_id);
        ensure!(
            // The replayed last entry id may be greater than the `expected_last_entry_id`.
            last_entry_id >= expected_last_entry_id,
            error::UnexpectedSnafu {
                reason: format!(
                    "Failed to catchup region {}, it was expected to replay to {} (expected: {:?}, acknowledged: {}), but actually replayed to {}",
                    region_id,
                    expected_last_entry_id,
                    self.expected_last_entry_id,
                    self.acknowledged_entry_id,
                    last_entry_id,
                ),
            }
        );
        // A catchup can replay into an open follower or a replacement awaiting registration.
        self.region.refresh_memtable_stats_after_replay();
        Ok(())
    }

    async fn local_wal_catchup(&mut self) -> Result<()> {
        let version = self.region.version_control.current();
        let mut flushed_entry_id = version.last_entry_id;
        let region_id = self.region.region_id;
        let latest_entry_id = self
            .wal
            .store()
            .latest_entry_id(&self.region.provider)
            .unwrap_or_default();
        info!(
            "Skips to replay memtable for region: {}, flushed entry id: {}, latest entry id: {}",
            region_id, flushed_entry_id, latest_entry_id
        );

        if latest_entry_id > flushed_entry_id {
            warn!(
                "Found latest entry id is greater than flushed entry id, using latest entry id as flushed entry id, region: {}, latest entry id: {}, flushed entry id: {}",
                region_id, latest_entry_id, flushed_entry_id
            );
            flushed_entry_id = latest_entry_id;
            self.region.version_control.set_entry_id(flushed_entry_id);
        }
        let on_region_opened = self.wal.on_region_opened();
        let release = WalRelease::keeping_tails(
            &version.version.pending_tails,
            self.node_id,
            flushed_entry_id,
        );
        on_region_opened(region_id, release, &self.region.provider).await?;
        Ok(())
    }
}

/// Returns the entry id a hand-off of the region has to cover: the largest of `upto` (the source's
/// reported entry, or the listed bound in a takeover), its flushed entry id and the bounds of its
/// pending tails.
fn handoff_entry_id(
    upto: EntryId,
    flushed_entry_id: EntryId,
    pending_tails: &[PendingTail],
) -> EntryId {
    pending_tails
        .iter()
        .map(|tail| tail.upto)
        .fold(upto.max(flushed_entry_id), EntryId::max)
}

/// Returns the tail of the source `source_node_id` up to `upto`, a bound of kind `upto_kind`, that
/// a handover after `manifest` recovers: the source's entries after where the manifest recovers
/// its WAL from. None if that replay start already covers `upto`; a listed bound may cover no
/// entry of the region even when this returns a tail.
fn source_tail(
    manifest: &RegionManifest,
    source_node_id: Option<u64>,
    upto: EntryId,
    upto_kind: UptoKind,
) -> Result<Option<PendingTail>> {
    // Entries of the source up to here are flushed, in its tails or below its handoff floor.
    let after = manifest.wal_replay_start(source_node_id);
    if after >= upto {
        return Ok(None);
    }
    let node_id = source_node_id.with_context(|| error::InvalidRequestSnafu {
        region_id: manifest.metadata.region_id,
        reason: format!(
            "the request names no source of the entries in ({after}, {upto}] to recover"
        ),
    })?;
    Ok(Some(PendingTail {
        node_id,
        after,
        upto,
        upto_kind,
    }))
}

/// Returns the edit of a handover to `floor.node_id` (see [hand_over]) that commits after
/// `manifest`, recording a tail whose bound is of kind `upto_kind`. `last_sequence` is the largest
/// sequence the region used on this node.
fn handover_edit(
    manifest: &RegionManifest,
    last_sequence: SequenceNumber,
    floor: HandoffFloor,
    source_node_id: Option<u64>,
    upto: EntryId,
    upto_kind: UptoKind,
) -> Result<RegionEdit> {
    let region_id = manifest.metadata.region_id;
    let mut edit = RegionEdit {
        wal_recovery: WalRecoveryEdit {
            pending_tails: None,
            handoff_floor: Some(floor),
        },
        ..Default::default()
    };
    let Some(tail) = source_tail(manifest, source_node_id, upto, upto_kind)? else {
        return Ok(edit);
    };
    let committed_sequence = manifest
        .committed_sequence
        .unwrap_or_default()
        .max(manifest.flushed_sequence)
        .max(last_sequence)
        .checked_add(HANDOVER_SEQUENCE_GAP)
        .filter(|sequence| *sequence <= MAX_HANDOVER_SEQUENCE)
        .with_context(|| error::UnexpectedSnafu {
            reason: format!("Region {region_id} has no sequences left for another handover"),
        })?;
    let mut tails = manifest.pending_tails.clone();
    tails.push(tail);
    edit.committed_sequence = Some(committed_sequence);
    edit.wal_recovery.pending_tails = Some(tails);
    Ok(edit)
}

/// Returns the edit of a handover to `floor.node_id` (see [hand_over]) that commits after
/// `manifest` the SSTs `files` replayed from the source up to `last_entry_id`: it flushes the
/// entries up to that one and, if it replayed any rows, later writes take sequences above them and
/// above `last_sequence`, the largest sequence the region used on this node.
fn replayed_handover_edit(
    manifest: &RegionManifest,
    last_sequence: SequenceNumber,
    floor: HandoffFloor,
    files: crate::flush::FlushedSsts,
    last_entry_id: Option<EntryId>,
) -> RegionEdit {
    let flushed_sequence = max_sequence(files.samples.iter().map(AsRef::as_ref));
    RegionEdit {
        files_to_add: files.samples,
        series_indexes_to_add: files.series_indexes,
        flushed_entry_id: last_entry_id.filter(|entry_id| *entry_id > manifest.flushed_entry_id),
        flushed_sequence,
        committed_sequence: flushed_sequence.map(|sequence| sequence.max(last_sequence)),
        wal_recovery: WalRecoveryEdit {
            pending_tails: None,
            handoff_floor: Some(floor),
        },
        ..Default::default()
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::num::NonZeroU64;

    use super::*;
    use crate::error::Error;
    use crate::manifest::action::{RegionChange, RegionManifestBuilder};
    use crate::sst::FormatType;
    use crate::sst::file::FileMeta;
    use crate::test_util::tail;

    const NODE_ID: u64 = 1;
    const SOURCE: u64 = 2;

    /// Returns a manifest flushed through entry 10 and sequence 9, with sequence 7 committed,
    /// the given tails and the handoff floor of [SOURCE].
    fn manifest(tails: Vec<PendingTail>, source_floor: Option<EntryId>) -> RegionManifest {
        let mut builder = RegionManifestBuilder::default();
        builder.apply_change(
            0,
            RegionChange {
                metadata: crate::test_util::memtable_util::metadata_for_test(),
                sst_format: FormatType::PrimaryKey,
                append_mode: None,
            },
        );
        builder.apply_edit(
            1,
            RegionEdit {
                flushed_entry_id: Some(10),
                flushed_sequence: Some(9),
                committed_sequence: Some(7),
                wal_recovery: WalRecoveryEdit {
                    pending_tails: Some(tails),
                    handoff_floor: source_floor.map(|entry_id| HandoffFloor {
                        node_id: SOURCE,
                        entry_id,
                    }),
                },
                ..Default::default()
            },
        );
        builder.try_build().unwrap()
    }

    fn floor(entry_id: EntryId) -> HandoffFloor {
        HandoffFloor {
            node_id: NODE_ID,
            entry_id,
        }
    }

    #[test]
    fn test_handover_records_source_entries_after_its_recovery_start() {
        let other = tail(3, 10, 30);
        for (tails, source_floor, after) in [
            (vec![], None, 10),
            (vec![tail(SOURCE, 10, 20), other.clone()], None, 20),
            (vec![tail(SOURCE, 10, 20)], Some(25), 25),
        ] {
            let manifest = manifest(tails.clone(), source_floor);
            let edit = handover_edit(
                &manifest,
                12,
                floor(50),
                Some(SOURCE),
                40,
                UptoKind::Reported,
            )
            .unwrap();

            let mut expected = tails;
            expected.push(tail(SOURCE, after, 40));
            assert_eq!(edit.wal_recovery.pending_tails, Some(expected));
            assert_eq!(edit.wal_recovery.handoff_floor, Some(floor(50)));
            // Above the sequence the region used, which is above those in the manifest.
            assert_eq!(edit.committed_sequence, Some(12 + HANDOVER_SEQUENCE_GAP));
            assert_eq!(edit.flushed_entry_id, None);
        }
        let edit = handover_edit(
            &manifest(vec![], None),
            0,
            floor(50),
            Some(SOURCE),
            40,
            UptoKind::Reported,
        )
        .unwrap();
        assert_eq!(edit.committed_sequence, Some(9 + HANDOVER_SEQUENCE_GAP));
        let mut raised = manifest(vec![], None);
        raised.committed_sequence = Some(20);
        let edit =
            handover_edit(&raised, 12, floor(50), Some(SOURCE), 40, UptoKind::Reported).unwrap();
        assert_eq!(edit.committed_sequence, Some(20 + HANDOVER_SEQUENCE_GAP));
    }

    #[test]
    fn test_handover_without_new_source_entries_records_only_the_floor() {
        for (tails, source_floor, source, reported) in [
            (vec![], None, Some(SOURCE), 10),
            (vec![tail(SOURCE, 10, 40)], None, Some(SOURCE), 40),
            (vec![], Some(40), Some(SOURCE), 40),
            // Without new entries the source need not be known.
            (vec![], None, None, 8),
        ] {
            let manifest = manifest(tails, source_floor);
            let edit = handover_edit(
                &manifest,
                12,
                floor(50),
                source,
                reported,
                UptoKind::Reported,
            )
            .unwrap();
            assert_eq!(
                edit,
                RegionEdit {
                    wal_recovery: WalRecoveryEdit {
                        pending_tails: None,
                        handoff_floor: Some(floor(50)),
                    },
                    ..Default::default()
                }
            );
        }
    }

    #[test]
    fn test_handover_fails_if_the_source_of_new_entries_is_unknown() {
        // Another node's tail and floor do not count for an unknown source.
        let mut manifest = manifest(vec![tail(3, 10, 40)], None);
        manifest.handoff_floors = BTreeMap::from([(3, 45)]);
        let error =
            handover_edit(&manifest, 12, floor(50), None, 40, UptoKind::Reported).unwrap_err();
        assert!(matches!(error, Error::InvalidRequest { .. }), "{error:?}");
    }

    #[test]
    fn test_replayed_handover_flushes_the_replayed_entries() {
        let manifest = manifest(vec![], None);
        let file = |sequence| FileMeta {
            sequence: NonZeroU64::new(sequence),
            ..Default::default()
        };
        let files = vec![file(30).into(), file(40).into()];
        let edit = replayed_handover_edit(
            &manifest,
            12,
            floor(50),
            crate::flush::FlushedSsts {
                samples: files.clone(),
                ..Default::default()
            },
            Some(20),
        );
        assert_eq!(edit.files_to_add, files);
        assert_eq!(edit.flushed_entry_id, Some(20));
        assert_eq!(edit.flushed_sequence, Some(40));
        assert_eq!(edit.committed_sequence, Some(40));
        assert_eq!(edit.wal_recovery.pending_tails, None);
        assert_eq!(edit.wal_recovery.handoff_floor, Some(floor(50)));
        // Above the replayed rows, this node's sequences still count.
        let edit = replayed_handover_edit(
            &manifest,
            45,
            floor(50),
            crate::flush::FlushedSsts {
                samples: files,
                ..Default::default()
            },
            Some(20),
        );
        assert_eq!(edit.committed_sequence, Some(45));

        // Nothing replayed above the flushed entry id, as a listed bound may name no entry.
        let edit = replayed_handover_edit(
            &manifest,
            12,
            floor(50),
            crate::flush::FlushedSsts::default(),
            Some(10),
        );
        assert_eq!(
            (
                edit.flushed_entry_id,
                edit.flushed_sequence,
                edit.committed_sequence
            ),
            (None, None, None)
        );
        let edit = replayed_handover_edit(
            &manifest,
            12,
            floor(50),
            crate::flush::FlushedSsts::default(),
            None,
        );
        assert_eq!(edit.flushed_entry_id, None);
        // An entry above the flushed entry id that holds no rows of the region.
        let edit = replayed_handover_edit(
            &manifest,
            12,
            floor(50),
            crate::flush::FlushedSsts::default(),
            Some(20),
        );
        assert_eq!(
            (
                edit.flushed_entry_id,
                edit.flushed_sequence,
                edit.committed_sequence
            ),
            (Some(20), None, None)
        );
    }

    #[test]
    fn test_handover_fails_without_sequences_left() {
        let manifest = manifest(vec![], None);
        let last_sequence = MAX_HANDOVER_SEQUENCE - HANDOVER_SEQUENCE_GAP;
        let edit = handover_edit(
            &manifest,
            last_sequence,
            floor(50),
            Some(SOURCE),
            40,
            UptoKind::Reported,
        )
        .unwrap();
        assert_eq!(edit.committed_sequence, Some(MAX_HANDOVER_SEQUENCE));
        let error = handover_edit(
            &manifest,
            last_sequence + 1,
            floor(50),
            Some(SOURCE),
            40,
            UptoKind::Reported,
        )
        .unwrap_err();
        assert!(matches!(error, Error::Unexpected { .. }), "{error:?}");
    }
}
