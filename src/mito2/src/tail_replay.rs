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

//! Replay of the WAL tails of a region into SSTs, in the background or for a catchup.

use std::num::NonZeroU64;
use std::slice;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use common_telemetry::{error, info, warn};
use futures::TryStreamExt;
use snafu::{IntoError, ensure};
use store_api::logstore::{LogStore, WalReadUpperBound};
use store_api::storage::RegionId;
use tokio::sync::mpsc::Sender;
use tokio::sync::{Semaphore, SemaphorePermit};

use crate::cache::CacheManagerRef;
use crate::config::MitoConfig;
use crate::error::{
    Error, FlushCancelledSnafu, ReplayNodeWalSnafu, Result, TailEntryMissingSnafu, UnexpectedSnafu,
};
use crate::flush::{FlushedSsts, MemtableSstWriter};
use crate::manifest::action::{PendingTail, RegionEdit, UptoKind, WalRecoveryEdit};
use crate::memtable::time_partition::TimePartitions;
use crate::metrics::TAIL_REPLAY_FAILURE_TOTAL;
use crate::region::opener::replay_entry;
use crate::region::version::{VersionBuilder, VersionControl, VersionControlRef};
use crate::region::{MitoRegion, MitoRegionRef, TailPublication};
use crate::request::{BackgroundNotify, WorkerRequest, WorkerRequestWithTime};
use crate::schedule::CancellableTaskState;
use crate::sst::file::{FileMeta, UncommittedSsts};
use crate::wal::{EntryId, Wal, WalEntryStream, WalRelease};
use crate::worker::WorkerListener;

/// Memtable usage at which replayed rows are written to SSTs at the latest.
const CHUNK_MEMTABLE_USAGE: usize = 64 * 1024 * 1024;
/// Replays that read and write at once on a node.
const MAX_CONCURRENT_TAIL_REPLAYS: usize = 16;
/// Replays of catchups that read and write at once on a node, apart from the background replays,
/// which hold their permits for whole tails. It bounds the replay chunks of catchups, and so their
/// share of the replay memory, however many catchups the node runs at once.
const MAX_CONCURRENT_CATCHUP_REPLAYS: usize = 8;
/// The replay chunks of a node may use `1 / TAIL_REPLAY_MEMORY_FACTOR` of the global write
/// buffer size.
const TAIL_REPLAY_MEMORY_FACTOR: usize = 8;
/// Delay before the first retry of a failed round or an unfinished commit.
const MIN_BACKOFF: Duration = Duration::from_secs(1);
/// Longest delay between retries.
const MAX_BACKOFF: Duration = Duration::from_secs(30);
/// How often a replay checks whether the region received a Leader lease.
const LEASE_CHECK_INTERVAL: Duration = Duration::from_millis(500);

/// Returns whether the pending tails of `region` are to be replayed: it has some and
/// [can replay them](MitoRegion::can_replay_tails).
pub(crate) fn should_replay_tails(region: &MitoRegion) -> bool {
    region.can_replay_tails() && region.version().has_pending_tails()
}

/// Releases the WAL of `region` on node `node_id` up to where the region now replays it on
/// open, keeping the node's remaining tails, after an edit of its pending tails or a handover's
/// commit, which may record only a handoff floor or nothing. A failure is only logged.
pub(crate) async fn release_wal_to_replay_start<S: LogStore>(
    region: &MitoRegion,
    wal: &Wal<S>,
    node_id: Option<u64>,
) {
    let release = {
        let manifest = region.region_ctx.manifest().await;
        WalRelease::keeping_tails(
            &manifest.pending_tails,
            node_id,
            manifest.wal_replay_start(node_id),
        )
    };
    if let Err(e) = wal
        .obsolete(region.region_id, release, &region.provider)
        .await
    {
        error!(e; "Failed to release the WAL of region {} up to entry {}", region.region_id, release.upto());
    }
}

/// Replays the pending tails of a region into SSTs and publishes them in one manifest edit.
///
/// Each round reads the tails in order and writes each into its own SSTs: an SST can give all its
/// rows its largest sequence, so in an SST shared with a later tail, an earlier tail's rows would
/// take the later tail's sequence and outrank rows that a leader between the two tails flushed. A
/// tail's chunks only bound memory: writes accepted during the replay already take sequences
/// above every tail's. A chunk is written once it reaches 64 MiB, or once it grows above its floor
/// and the node's replay memory pool cannot cover the growth. The edit adds the SSTs, clears
/// the tails and advances the flushed entry id and sequence. Another node's listed tail is only a
/// bound, so until the region receives a Leader lease after a catchup made it writable, the edit
/// keeps its unread part, which a second edit clears once a lease arrives. A failed round is
/// retried after a back-off while [should_replay_tails] holds, unless the storage holds a newer
/// manifest and the region is still a Writable leader at its installed version: then the task
/// fences the region for a reload and ends. [Self::run] always reports its end to the worker;
/// [Self::replay_for_catchup] instead returns the SSTs of one tail to the catchup that commits them.
pub(crate) struct TailReplayTask<S> {
    pub(crate) region: MitoRegionRef,
    /// Id of this node, whose tails are read from `wal`.
    pub(crate) node_id: Option<u64>,
    pub(crate) wal: Wal<S>,
    /// Writes the chunks, built by [TailReplayLimits::new_sst_writer].
    pub(crate) sst_writer: MemtableSstWriter,
    /// Test listener told of failed rounds, lease and fence checks and commits.
    pub(crate) listener: WorkerListener,
    /// Sends the task's results and its end to the worker.
    pub(crate) request_sender: Sender<WorkerRequestWithTime>,
    /// Limits of the node's tail replays.
    pub(crate) limits: TailReplayLimits,
    /// Whether the replay skips writes that can't be applied instead of failing.
    pub(crate) skip_unapplicable_wal_entries: bool,
    pub(crate) state: CancellableTaskState,
}

impl<S: LogStore> TailReplayTask<S> {
    pub(crate) async fn run(self) {
        let region_id = self.region.region_id;
        let _ended = TailReplayEndGuard {
            sender: self.request_sender.clone(),
            region_id,
        };
        let mut backoff = MIN_BACKOFF;
        while !self.state.is_cancelled() && should_replay_tails(&self.region) {
            match self.replay_round().await {
                Ok(()) => return,
                Err(_) if self.state.is_cancelled() => break,
                Err(e) => {
                    error!(e; "Failed to replay the pending WAL tails of region {region_id}");
                    TAIL_REPLAY_FAILURE_TOTAL.inc();
                    self.listener.on_tail_replay_failed(region_id, &e);
                    // The tails may be gone from a newer manifest, e.g. after another writer
                    // committed them and their source released its WAL. The worker reloads the
                    // fenced region once this task ends.
                    match self.fence_if_manifest_updated().await {
                        Ok(true) => break,
                        Ok(false) => {}
                        Err(_) if self.state.is_cancelled() => break,
                        Err(e) => {
                            warn!(e; "Failed to check region {region_id} for a newer manifest");
                        }
                    }
                }
            }
            if !self.sleep(backoff).await {
                break;
            }
            backoff = (backoff * 2).min(MAX_BACKOFF);
        }
        info!(
            "Region {region_id} stopped replaying its pending WAL tails before they were published"
        );
    }

    /// Fences the region for a reload if the storage holds a newer manifest and the region is
    /// still a Writable leader at its installed version. Returns whether it fenced the region.
    /// Cancellation ends it until it holds the manifest write lock.
    async fn fence_if_manifest_updated(&self) -> Result<bool> {
        let region_ctx = &self.region.region_ctx;
        let Some(installed) = self
            .unless_cancelled(region_ctx.installed_version_if_updated())
            .await?
        else {
            return Ok(false);
        };
        let region_id = self.region.region_id;
        info!(
            "Region {region_id} found a manifest newer than its version {installed} after a failed replay round"
        );
        self.listener.on_tail_fence_begin(region_id);
        region_ctx
            .fence_for_reload_if_unchanged(installed, self.state.cancel_token())
            .await
    }

    /// Replays the current tails and publishes the result. An error asks for another round.
    async fn replay_round(&self) -> Result<()> {
        let region_id = self.region.region_id;
        let permit = self
            .acquire_permit(&self.limits.replay_semaphore, "tail replay")
            .await?;
        // Keeps no version past this point: it would hold the region's memtables, and their
        // write buffer memory, after a flush released them.
        let (tails, flushed_entry_id) = {
            let version = self.region.version();
            (version.pending_tails.clone(), version.flushed_entry_id)
        };
        let uncommitted = UncommittedSsts::new(
            region_id,
            self.region.access_layer.clone(),
            Some(self.sst_writer.cache_manager().clone()),
        )
        .with_write_guard(self.region.region_ctx.write_guard_registry.clone());
        let replayed = self.replay_tails(&tails, &uncommitted).await;
        drop(permit);
        let (files, last_entry_ids) = match replayed {
            Ok(replayed) => replayed,
            Err(e) => {
                uncommitted.cleanup().await;
                return Err(e);
            }
        };
        let unconfirmed_promotion = self
            .region
            .state_control()
            .has_unconfirmed_catchup_promotion();
        let remaining = tails
            .iter()
            .zip(&last_entry_ids)
            .filter_map(|(tail, last_entry_id)| {
                self.remaining_tail(tail, *last_entry_id, unconfirmed_promotion)
            })
            .collect::<Vec<_>>();
        if !files.samples.is_empty() || remaining != tails {
            let last_entry_id = last_entry_ids.into_iter().flatten().max().unwrap_or(0);
            let flushed_sequence = max_sequence(files.samples.iter().map(AsRef::as_ref));
            let edit = RegionEdit {
                flushed_sequence,
                files_to_add: files.samples,
                series_indexes_to_add: files.series_indexes,
                files_to_remove: Vec::new(),
                timestamp_ms: Some(chrono::Utc::now().timestamp_millis()),
                compaction_time_window: None,
                flushed_entry_id: (last_entry_id > flushed_entry_id).then_some(last_entry_id),
                // Later writes of the region take sequences above the replayed rows.
                committed_sequence: flushed_sequence,
                wal_recovery: WalRecoveryEdit {
                    pending_tails: Some(remaining.clone()),
                    handoff_floor: None,
                },
                ..Default::default()
            };
            if !self.publish(&tails, edit, &uncommitted).await? {
                return Ok(());
            }
        }
        if remaining.is_empty() || !self.wait_for_leader_lease().await {
            return Ok(());
        }
        let edit = RegionEdit {
            timestamp_ms: Some(chrono::Utc::now().timestamp_millis()),
            wal_recovery: WalRecoveryEdit {
                pending_tails: Some(Vec::new()),
                handoff_floor: None,
            },
            ..Default::default()
        };
        self.publish(&remaining, edit, &uncommitted).await?;
        Ok(())
    }

    /// Returns what stays recorded of `tail` after a replay read it up to `last_entry_id`.
    /// Only another node's listed tail stays, from its last entry read, and only until the
    /// region receives a Leader lease.
    fn remaining_tail(
        &self,
        tail: &PendingTail,
        last_entry_id: Option<EntryId>,
        unconfirmed_promotion: bool,
    ) -> Option<PendingTail> {
        if !unconfirmed_promotion
            || tail.upto_kind == UptoKind::Reported
            || Some(tail.node_id) == self.node_id
        {
            return None;
        }
        let after = last_entry_id.unwrap_or(tail.after);
        (after < tail.upto).then(|| PendingTail {
            after,
            ..tail.clone()
        })
    }

    /// Replays `tail`, entries of the region on another node, into SSTs for a catchup that commits
    /// them itself (see [hand_over](crate::region::catchup::hand_over)), holding a permit of the
    /// node's catchup replays. On any failure its tracked SSTs are deleted on a best-effort basis;
    /// a failure to read the tail, which includes not reaching an entry the source reported, is
    /// retryable, as a retry reads the tail again, while other failures keep their own retry hints.
    pub(crate) async fn replay_for_catchup(&self, tail: &PendingTail) -> Result<ReplayedSource> {
        let region_id = self.region.region_id;
        let uncommitted = UncommittedSsts::new(
            region_id,
            self.region.access_layer.clone(),
            Some(self.sst_writer.cache_manager().clone()),
        )
        .with_write_guard(self.region.region_ctx.write_guard_registry.clone());
        let replayed = {
            let _permit = self
                .acquire_permit(&self.limits.catchup_semaphore, "catchup replay")
                .await?;
            self.replay_tails(slice::from_ref(tail), &uncommitted).await
        };
        match replayed {
            Ok((files, mut last_entry_ids)) => Ok(ReplayedSource {
                uncommitted,
                files,
                last_entry_id: last_entry_ids.pop().flatten(),
            }),
            Err(e) => {
                uncommitted.cleanup().await;
                Err(match e {
                    Error::ReadNodeWal { .. } => ReplayNodeWalSnafu {
                        region_id,
                        node_id: tail.node_id,
                    }
                    .into_error(Arc::new(e)),
                    e => e,
                })
            }
        }
    }

    /// Takes a permit of `semaphore`, the permits of the `kind` replays, unless the task is
    /// cancelled first.
    async fn acquire_permit<'a>(
        &self,
        semaphore: &'a Semaphore,
        kind: &str,
    ) -> Result<SemaphorePermit<'a>> {
        if let Ok(permit) = semaphore.try_acquire() {
            return Ok(permit);
        }
        info!("Region {} waits for a {kind} permit", self.region.region_id);
        self.listener.on_replay_permit_wait(self.region.region_id);
        self.unless_cancelled(async {
            semaphore.acquire().await.map_err(|error| {
                UnexpectedSnafu {
                    reason: format!("failed to acquire a {kind} permit: {error}"),
                }
                .build()
            })
        })
        .await
    }

    /// Replays `tails` into chunks of SSTs. Returns the SSTs and the last entry id read of
    /// each tail.
    async fn replay_tails(
        &self,
        tails: &[PendingTail],
        uncommitted: &UncommittedSsts,
    ) -> Result<(FlushedSsts, Vec<Option<EntryId>>)> {
        let region_id = self.region.region_id;
        let provider = &self.region.provider;
        let mut files = FlushedSsts::default();
        let mut last_entry_ids = Vec::with_capacity(tails.len());
        for tail in tails {
            let mut entries = self.unless_cancelled(self.read_tail_entries(tail)).await?;
            let mut chunk = self.new_chunk_version();
            let mut reservation = self.limits.memory.chunk_reservation();
            let mut last_entry_id = None;
            while let Some((entry_id, entry)) = self.unless_cancelled(entries.try_next()).await? {
                if entry_id > tail.upto {
                    break;
                }
                replay_entry(
                    provider,
                    region_id,
                    &chunk,
                    entry_id,
                    entry,
                    entry_id,
                    self.skip_unapplicable_wal_entries,
                )
                .await?;
                last_entry_id = Some(entry_id);
                let usage = chunk.current().version.memtables.mutable_usage();
                if usage >= CHUNK_MEMTABLE_USAGE || !reservation.grow_to(usage) {
                    files.extend(self.write_chunk_ssts(&chunk, uncommitted).await?);
                    chunk = self.new_chunk_version();
                    reservation.clear();
                }
                if entry_id == tail.upto {
                    break;
                }
            }
            ensure!(
                last_entry_id == Some(tail.upto) || tail.upto_kind == UptoKind::Listed,
                TailEntryMissingSnafu {
                    region_id,
                    node_id: tail.node_id,
                    entry_id: tail.upto,
                }
            );
            files.extend(self.write_chunk_ssts(&chunk, uncommitted).await?);
            last_entry_ids.push(last_entry_id);
        }
        Ok((files, last_entry_ids))
    }

    /// Streams the region's entries of `tail`, starting after `tail.after`. This node's reported
    /// tail comes from its own WAL, whose stream may go past `tail.upto`. Every other tail is read
    /// up to its bound through [Wal::read_node], since a listed bound may name no entry.
    async fn read_tail_entries(&self, tail: &PendingTail) -> Result<WalEntryStream<'static>> {
        let (provider, region_id) = (&self.region.provider, self.region.region_id);
        let upper = match tail.upto_kind {
            UptoKind::Reported if Some(tail.node_id) == self.node_id => {
                let mut reader = self.wal.wal_entry_reader(provider, region_id);
                return reader.read(provider, tail.after + 1);
            }
            UptoKind::Reported => WalReadUpperBound::LastEntry(tail.upto),
            UptoKind::Listed => WalReadUpperBound::Listed(tail.upto),
        };
        self.wal
            .read_node(region_id, tail.node_id, tail.after, upper)
            .await
    }

    /// Waits until the region receives a Leader lease, or a StagingLeader lease on a node whose
    /// writes need a lease. Returns false if the region stops being a writable, altering or
    /// editing leader, or the task is cancelled, first.
    async fn wait_for_leader_lease(&self) -> bool {
        let region_id = self.region.region_id;
        info!(
            "Region {region_id} waits for a lease that confirms it as the leader to clear its unread listed tails"
        );
        while self.region.can_replay_tails() {
            self.listener.on_tail_lease_check(region_id);
            if !self
                .region
                .state_control()
                .has_unconfirmed_catchup_promotion()
            {
                return true;
            }
            if !self.sleep(LEASE_CHECK_INTERVAL).await {
                info!("Region {region_id} cancelled its tail replay while waiting for a lease");
                return false;
            }
        }
        info!("Region {region_id} can no longer replay, keeping its unread listed tails");
        false
    }

    /// Returns a scratch version with an empty memtable for one chunk of replayed rows.
    fn new_chunk_version(&self) -> VersionControlRef {
        let version = self.region.version();
        let mutable = TimePartitions::new(
            version.metadata.clone(),
            version.memtables.mutable.memtable_builder().clone(),
            0,
            Some(version.memtables.mutable.part_duration()),
        );
        Arc::new(VersionControl::new(
            VersionBuilder::new(version.metadata.clone(), mutable)
                .options(version.options.clone())
                .build(),
        ))
    }

    /// Writes the rows of `chunk` to SSTs.
    async fn write_chunk_ssts(
        &self,
        chunk: &VersionControl,
        uncommitted: &UncommittedSsts,
    ) -> Result<FlushedSsts> {
        chunk.freeze_mutable()?;
        let version = chunk.current().version;
        if version.memtables.immutables().is_empty() {
            return Ok(FlushedSsts::default());
        }
        self.sst_writer
            .write_ssts(&version, &self.state, uncommitted)
            .await
    }

    /// Commits `edit` for the replayed `tails`. It commits the same content again while the
    /// result is unknown or the region is busy. Returns whether it committed; if not, the task
    /// ends. An error asks for another round.
    async fn publish(
        &self,
        tails: &[PendingTail],
        mut edit: RegionEdit,
        uncommitted: &UncommittedSsts,
    ) -> Result<bool> {
        let region_id = self.region.region_id;
        self.region
            .region_ctx
            .intern_edit_partition_exprs(&mut edit);
        let mut backoff = MIN_BACKOFF;
        // Whether an attempt may have persisted the edit, which only the same content confirms.
        let mut uncertain = false;
        loop {
            self.listener.on_tail_commit_begin(region_id).await;
            if self.state.is_cancelled() {
                info!("Region {region_id} cancelled its tail replay before publishing");
                uncommitted.cleanup().await;
                return Ok(false);
            }
            match self
                .region
                .region_ctx
                .manifest_writer()
                .replay_tails(tails, edit.clone())
                .await
            {
                Ok(TailPublication::Committed(manifest_version)) => {
                    uncommitted.disarm_cleanup();
                    info!(
                        "Published the replayed WAL tails of region {region_id} in manifest version {manifest_version}"
                    );
                    release_wal_to_replay_start(&self.region, &self.wal, self.node_id).await;
                    self.listener.on_tail_commit_end(region_id).await;
                    let region = self.region.clone();
                    let tails = tails.to_vec();
                    let notify = BackgroundNotify::TailReplayCommitted {
                        region,
                        edit,
                        tails,
                    };
                    notify_worker(&self.request_sender, region_id, notify).await;
                    return Ok(true);
                }
                Ok(TailPublication::Busy) => {}
                Ok(TailPublication::Stale(_)) => {
                    info!("Region {region_id} changed its role or tails, dropping the replay");
                    uncommitted.cleanup().await;
                    return Ok(false);
                }
                // The commit fenced the region, which the worker reloads once this task ends.
                Err(e @ Error::ManifestVersionConflict { .. }) => {
                    uncommitted.disarm_cleanup();
                    warn!(e; "Publishing the replayed WAL tails of region {region_id} conflicted");
                    return Ok(false);
                }
                Err(e) if e.may_have_persisted_manifest_update() => {
                    uncommitted.disarm_cleanup();
                    uncertain = true;
                    error!(e; "Publishing the replayed WAL tails of region {region_id} may have failed, retrying");
                }
                Err(Error::RegionStopped { .. }) => {
                    info!("Region {region_id} stopped, dropping the replay");
                    uncommitted.cleanup().await;
                    return Ok(false);
                }
                Err(e) if uncertain => {
                    error!(e; "Failed to publish the replayed WAL tails of region {region_id} again, retrying");
                }
                Err(e) => {
                    uncommitted.cleanup().await;
                    return Err(e);
                }
            }
            if !self.sleep(backoff).await {
                info!(
                    "Region {region_id} cancelled its tail replay while retrying the publication"
                );
                uncommitted.cleanup().await;
                return Ok(false);
            }
            backoff = (backoff * 2).min(MAX_BACKOFF);
        }
    }

    /// Awaits `future` unless the task is cancelled first.
    async fn unless_cancelled<T>(&self, future: impl Future<Output = Result<T>>) -> Result<T> {
        let cancellation = self.state.cancel_token();
        tokio::select! {
            biased;
            _ = cancellation.cancelled() => FlushCancelledSnafu.fail(),
            result = future => result,
        }
    }

    /// Sleeps for `delay`. Returns false if the task is cancelled first.
    async fn sleep(&self, delay: Duration) -> bool {
        self.unless_cancelled(async {
            tokio::time::sleep(delay).await;
            Ok(())
        })
        .await
        .is_ok()
    }
}

/// The SSTs a catchup replayed from its source, see [TailReplayTask::replay_for_catchup].
pub(crate) struct ReplayedSource {
    /// Tracks the SSTs until their edit commits.
    pub(crate) uncommitted: UncommittedSsts,
    pub(crate) files: FlushedSsts,
    /// The last entry id read; None if the replay read none.
    pub(crate) last_entry_id: Option<EntryId>,
}

/// Returns the largest sequence of `files`, which replayed rows take.
pub(crate) fn max_sequence<'a>(files: impl Iterator<Item = &'a FileMeta>) -> Option<u64> {
    files
        .filter_map(|file| file.sequence)
        .map(NonZeroU64::get)
        .max()
}

/// Sends `notify` about the region `region_id` to its worker.
pub(crate) async fn notify_worker(
    sender: &Sender<WorkerRequestWithTime>,
    region_id: RegionId,
    notify: BackgroundNotify,
) {
    let request = WorkerRequest::Background { region_id, notify };
    if sender
        .send(WorkerRequestWithTime::new(request))
        .await
        .is_err()
    {
        warn!("The worker of region {region_id} has stopped");
    }
}

/// Reports the end of a tail replay to the worker, however the task ends.
struct TailReplayEndGuard {
    sender: Sender<WorkerRequestWithTime>,
    region_id: RegionId,
}

impl Drop for TailReplayEndGuard {
    fn drop(&mut self) {
        let sender = self.sender.clone();
        let region_id = self.region_id;
        common_runtime::spawn_global(async move {
            notify_worker(&sender, region_id, BackgroundNotify::TailReplayEnded).await;
        });
    }
}

/// Bounds the tail replays of a node. They take none of the flush permits, while their chunk
/// memtables still count in the global write buffer.
#[derive(Clone)]
pub(crate) struct TailReplayLimits {
    /// Replays that read and write at once.
    replay_semaphore: Arc<Semaphore>,
    /// Replays of catchups that read and write at once.
    catchup_semaphore: Arc<Semaphore>,
    /// SST writes of the replays, as many as the flushes may run, so a node may write up to
    /// `2 * max_background_flushes` level 0 SSTs at once. Writer buffers are not part of the
    /// replay memory budget.
    write_semaphore: Arc<Semaphore>,
    /// Memtable memory of the replay chunks.
    memory: Arc<TailReplayMemory>,
}

impl TailReplayLimits {
    /// Creates the limits of a node from `config`: `MAX_CONCURRENT_TAIL_REPLAYS` replays,
    /// `MAX_CONCURRENT_CATCHUP_REPLAYS` replays of catchups, `max_background_flushes` SST writes
    /// and `global_write_buffer_size / TAIL_REPLAY_MEMORY_FACTOR` bytes of chunk memory.
    pub(crate) fn new(config: &MitoConfig) -> Self {
        Self {
            replay_semaphore: Arc::new(Semaphore::new(MAX_CONCURRENT_TAIL_REPLAYS)),
            catchup_semaphore: Arc::new(Semaphore::new(MAX_CONCURRENT_CATCHUP_REPLAYS)),
            write_semaphore: Arc::new(Semaphore::new(config.max_background_flushes)),
            memory: Arc::new(TailReplayMemory::new(
                config.global_write_buffer_size.as_bytes() as usize / TAIL_REPLAY_MEMORY_FACTOR,
            )),
        }
    }

    /// Returns whether no catchup replay holds a permit.
    #[cfg(test)]
    pub(crate) fn is_catchup_replay_idle(&self) -> bool {
        self.catchup_semaphore.available_permits() == MAX_CONCURRENT_CATCHUP_REPLAYS
    }

    /// Takes every permit of the catchup replays until the returned permit drops.
    #[cfg(test)]
    pub(crate) fn take_catchup_permits(&self) -> tokio::sync::OwnedSemaphorePermit {
        self.catchup_semaphore
            .clone()
            .try_acquire_many_owned(MAX_CONCURRENT_CATCHUP_REPLAYS as u32)
            .unwrap()
    }

    /// Creates a writer of the `region`'s replay chunks, which takes these limits' write
    /// permits.
    pub(crate) fn new_sst_writer(
        &self,
        region: &MitoRegion,
        engine_config: Arc<MitoConfig>,
        cache_manager: CacheManagerRef,
    ) -> MemtableSstWriter {
        MemtableSstWriter::new_tail_replay(
            region,
            engine_config,
            cache_manager,
            self.write_semaphore.clone(),
        )
    }
}

/// Memtable memory of the replay chunks on a node, out of a `budget`. The chunks share a pool of
/// half the budget above their floors, and each of the [MAX_CONCURRENT_TAIL_REPLAYS] replays and
/// the [MAX_CONCURRENT_CATCHUP_REPLAYS] replays of catchups may always use a floor of an equal
/// share of the other half, which matters only once the shared half is used up.
struct TailReplayMemory {
    /// Bytes each replay's chunk may always use without a reservation.
    floor: usize,
    /// Bytes the chunks share above their floors.
    pool: usize,
    /// Bytes of the pool the chunks hold.
    reserved: AtomicUsize,
}

impl TailReplayMemory {
    /// Splits `budget` into the floors and the pool.
    fn new(budget: usize) -> Self {
        Self {
            floor: budget / (2 * (MAX_CONCURRENT_TAIL_REPLAYS + MAX_CONCURRENT_CATCHUP_REPLAYS)),
            pool: budget / 2,
            reserved: AtomicUsize::new(0),
        }
    }

    /// Returns an empty reservation for one chunk.
    fn chunk_reservation(&self) -> ChunkReservation<'_> {
        ChunkReservation {
            memory: self,
            bytes: 0,
        }
    }

    /// Reserves `bytes` of the pool. Returns false if the pool has not enough left.
    fn try_reserve(&self, bytes: usize) -> bool {
        self.reserved
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |reserved| {
                (reserved + bytes <= self.pool).then_some(reserved + bytes)
            })
            .is_ok()
    }

    /// Returns `bytes` to the pool.
    fn release(&self, bytes: usize) {
        self.reserved.fetch_sub(bytes, Ordering::Relaxed);
    }
}

/// The pool memory a chunk uses above its floor. It is released on drop.
struct ChunkReservation<'a> {
    /// Memory the reservation is taken from.
    memory: &'a TailReplayMemory,
    /// Bytes of the pool the chunk holds.
    bytes: usize,
}

impl ChunkReservation<'_> {
    /// Grows the reservation to cover a chunk using `usage` bytes. Returns false if the pool
    /// has not enough left, in which case the reservation is unchanged.
    fn grow_to(&mut self, usage: usize) -> bool {
        let needed = usage.saturating_sub(self.memory.floor);
        if needed <= self.bytes {
            return true;
        }
        if !self.memory.try_reserve(needed - self.bytes) {
            return false;
        }
        self.bytes = needed;
        true
    }

    /// Releases the reservation for a new chunk.
    fn clear(&mut self) {
        self.memory.release(self.bytes);
        self.bytes = 0;
    }
}

impl Drop for ChunkReservation<'_> {
    fn drop(&mut self) {
        self.clear();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_chunk_reservation_keeps_floor_when_pool_is_exhausted() {
        // Floor 1 KiB, pool 24 KiB.
        let memory = TailReplayMemory::new(48 * 1024);
        let mut first = memory.chunk_reservation();
        let mut second = memory.chunk_reservation();
        assert!(first.grow_to(25 * 1024));
        assert!(!first.grow_to(25 * 1024 + 1));
        // The pool is used up, but another chunk still grows to its floor.
        assert!(second.grow_to(1024));
        assert!(!second.grow_to(1025));

        first.clear();
        assert!(second.grow_to(25 * 1024));
        drop(second);
        assert_eq!(0, memory.reserved.load(Ordering::Relaxed));
    }

    #[test]
    fn test_chunk_reservation_grows_by_increments_and_reuses_after_clear() {
        // Floor 1 KiB, pool 24 KiB.
        let memory = TailReplayMemory::new(48 * 1024);
        let reserved = || memory.reserved.load(Ordering::Relaxed);
        let mut chunk = memory.chunk_reservation();
        assert!(chunk.grow_to(5 * 1024));
        assert_eq!(4 * 1024, reserved());
        assert!(chunk.grow_to(9 * 1024));
        assert_eq!(8 * 1024, reserved());

        chunk.clear();
        assert_eq!(0, reserved());
        assert!(chunk.grow_to(3 * 1024));
        assert_eq!(2 * 1024, reserved());
        drop(chunk);
        assert_eq!(0, reserved());
    }
}
