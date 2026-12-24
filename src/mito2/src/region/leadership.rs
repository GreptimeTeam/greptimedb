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

//! Synchronous leadership transitions for one region instance.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use common_telemetry::{error, info, warn};
use snafu::ensure;
use store_api::region_engine::RegionRole;
use store_api::region_request::StagingPartitionDirective;
use store_api::storage::RegionId;

use crate::error::{RegionLeaseNotReceivedSnafu, RegionStateSnafu, Result};
use crate::lease::{Deadline, NodeLease, lease_nanos};
use crate::region::state::{self, AtomicRegionState, RoleTransition};
use crate::region::{LeaderState, RegionState, StagingPartitionInfo, StagingReentry};

/// Owns the state and promotion fence of one open region. Callers perform
/// manifest I/O outside the fence and report its result to this instance.
#[derive(Debug)]
pub(crate) struct RegionLeadership {
    region_id: RegionId,
    /// The state of the region. The region checks the state before updating
    /// manifest.
    state: AtomicRegionState,
    /// Decides whether a promotion to Leader applies. The lock covers checking or changing it and
    /// the role change.
    promotion_fence: Mutex<PromotionFence>,
    /// When a catchup last made the region writable, in the unit of [Deadline], until a Leader
    /// lease of a heartbeat sent after it applies (or a StagingLeader lease, on a node whose
    /// writes need a lease); 0 otherwise. While it is set, the region keeps
    /// the unread part of another node's listed tails.
    catchup_promoted_at: AtomicU64,
    /// Deadline of the region's latest Leader or StagingLeader lease from the metasrv, which is how
    /// long the Leader role stays valid. The engine extends it from those leases, and writes check
    /// it.
    leader_deadline: Deadline,
    /// The clock of [`Self::leader_deadline`].
    node_lease: Arc<NodeLease>,
    /// Partition info of the region in staging mode.
    ///
    /// During the staging mode, the region metadata in [`crate::region::version::VersionControlRef`] is not updated,
    /// so we need to store the partition info separately.
    staging_partition_info: Mutex<Option<StagingPartitionInfo>>,
}

/// Effect of the staging commit on leadership.
#[derive(Debug, Clone, Copy)]
pub(crate) enum StagingCommitOutcome {
    /// The staging changes were published.
    Committed,
    /// The commit failed. The session can resume unless a downgrade or lease expiry intervened.
    MayResumeStaging,
    /// A manifest conflict or an expired lease at commit time forces a return to Follower.
    MustBecomeFollower,
}

/// Result of applying a role grant to this instance. The engine delivers worker notifications.
pub(crate) struct LeaseOutcome {
    /// Whether [RegionLeadership::apply_lease] accepted the grant.
    /// An accepted grant may leave the region's role unchanged.
    pub(crate) applied: bool,
    /// Time spent waiting for the Leader lease if this grant ended the wait.
    pub(crate) wait_duration: Option<Duration>,
    /// The state replaced by the grant, if any.
    pub(crate) replaced_state: Option<RegionState>,
}

/// Whether a catchup that began on a region repeats the catchup whose promotion's Leader lease
/// the region awaits, see [RegionLeadership::begin_catchup].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum AwaitedPromotion {
    /// The region awaits no Leader lease.
    NoPendingPromotion,
    /// The catchup carries the candidate lease id recorded by the pending promotion.
    SameMigration,
    /// The catchup carries another id or none: one of a migration after a rolled-back one, or of
    /// a migration recovered after a metasrv leader change, which registers a new id.
    OtherOrUnknownMigration,
}

/// What [RegionLeadership::try_promote] did.
struct Promotion {
    /// Whether the promotion passed the fence, even if the role was unchanged.
    promoted: bool,
    /// The state the promotion replaced, as [RegionLeadership::set_role] returns it.
    replaced_state: Option<RegionState>,
}

/// The state that decides whether a promotion to Leader applies.
#[derive(Debug)]
struct PromotionFence {
    /// When the region last began a downgrade. A promotion issued before it does not apply.
    ///
    /// It starts at creation time, so promotions issued before the region was opened or reopened
    /// do not apply. A context that replaces this one after a close or reopen is created after
    /// its last downgrade began. A reloaded one is created while this one is still registered, so
    /// it raises the time when it replaces this one.
    downgrade_started_at: Instant,
    /// When the region last began entering staging. A promotion issued before it does not apply:
    /// metasrv marks the route staging before it asks the region to enter staging, so a Leader
    /// lease from an earlier heartbeat may predate the staging route and would end staging.
    staging_started_at: Instant,
    /// Identifies each staging entry even if the clock has not advanced. A direct promotion to
    /// StagingLeader starts a new session without changing the heartbeat fence above.
    staging_session_id: u64,
    /// Whether another writer advanced the manifest, so this instance stays a Follower until a
    /// reload replaces it.
    reload_pending: bool,
    /// Whether a catchup runs on this instance. Until it ends, a Leader lease does not promote
    /// the region: only the catchup's own promotion does.
    catching_up: bool,
    /// Whether the region was stopped (closed, dropped or its worker cleaned up), so no promotion
    /// applies. The manifest manager also knows it, but a promotion decides under this lock only.
    stopped: bool,
    /// The candidate lease id of the catchup that last promoted the region;
    /// [RegionLeadership::begin_catchup] reads it only while the region awaits that promotion's
    /// Leader lease.
    promotion_candidate_lease_id: Option<u64>,
}

impl RegionLeadership {
    /// Initializes leadership for a newly opened instance.
    pub(crate) fn new(region_id: RegionId, state: RegionState, node_lease: Arc<NodeLease>) -> Self {
        Self {
            region_id,
            state: AtomicRegionState::new(state),
            promotion_fence: Mutex::new(PromotionFence {
                downgrade_started_at: Instant::now(),
                staging_started_at: Instant::now(),
                staging_session_id: 0,
                reload_pending: false,
                catching_up: false,
                stopped: false,
                promotion_candidate_lease_id: None,
            }),
            catchup_promoted_at: AtomicU64::new(0),
            leader_deadline: Deadline::default(),
            node_lease,
            staging_partition_info: Mutex::new(None),
        }
    }

    /// Returns the session ID only while the staging leader is idle and has not stopped.
    /// A staged edit or a commit keeps the session but prevents a remap.
    pub(crate) fn idle_staging_session_id(&self) -> Option<u64> {
        let fence = self.promotion_fence.lock().unwrap();
        (self.current_state() == RegionState::Leader(LeaderState::STAGING) && !fence.stopped)
            .then_some(fence.staging_session_id)
    }

    /// Starts an alter on an idle normal leader.
    pub(crate) fn begin_alter(&self) -> Result<()> {
        self.compare_exchange_state(
            LeaderState::NORMAL,
            RegionState::Leader(LeaderState::ALTERING),
        )
    }

    /// Starts a truncate on an idle normal leader.
    pub(crate) fn begin_truncate(&self) -> Result<()> {
        self.compare_exchange_state(
            LeaderState::NORMAL,
            RegionState::Leader(LeaderState::TRUNCATING),
        )
    }

    /// Preserves the idle mode to restore if writing the drop marker fails.
    pub(crate) fn begin_drop(&self) -> Result<LeaderState> {
        let (expected, dropping) =
            if self.current_state() == RegionState::Leader(LeaderState::STAGING) {
                (LeaderState::STAGING, LeaderState::DROPPING_IN_STAGING)
            } else {
                (LeaderState::NORMAL, LeaderState::DROPPING)
            };
        self.compare_exchange_state(expected, RegionState::Leader(dropping))?;
        Ok(dropping)
    }

    /// Captures the mode that selects the manifest for this edit.
    pub(crate) fn begin_edit(&self) -> Result<LeaderState> {
        let (expected, editing) =
            if self.current_state() == RegionState::Leader(LeaderState::STAGING) {
                (LeaderState::STAGING, LeaderState::EDITING_IN_STAGING)
            } else {
                (LeaderState::NORMAL, LeaderState::EDITING)
            };
        self.compare_exchange_state(expected, RegionState::Leader(editing))?;
        Ok(editing)
    }

    /// Begins staging entry. A Leader lease from a heartbeat sent before this point
    /// may have been granted before the route marked the region staging, so it no longer ends
    /// staging, see [RegionLeadership::apply_leader_lease].
    pub(crate) fn begin_staging_entry(&self) -> Result<()> {
        self.compare_exchange_state(
            LeaderState::NORMAL,
            RegionState::Leader(LeaderState::ENTERING_STAGING),
        )?;
        // A Leader lease keeps EnteringStaging, so raising the fence after the switch still
        // precedes the Staging state.
        let mut fence = self.promotion_fence.lock().unwrap();
        fence.staging_started_at = Instant::now();
        fence.staging_session_id += 1;
        Ok(())
    }

    /// Raises the fence of [Self::begin_staging_entry] again for an EnterStaging repeated on a
    /// staging region with the same directive: a Leader lease granted before the repeated request
    /// marked the route staging must not end the session.
    pub(crate) fn reenter_staging(
        &self,
        partition_directive: &StagingPartitionDirective,
    ) -> StagingReentry {
        // A Leader lease ends staging and clears the staging info under this lock.
        let mut fence = self.promotion_fence.lock().unwrap();
        if self.current_state() != RegionState::Leader(LeaderState::STAGING) {
            return StagingReentry::NotStaging;
        }
        let info = self.staging_partition_info();
        if info.as_ref().map(|info| &info.partition_directive) != Some(partition_directive) {
            return StagingReentry::Conflicts(info);
        }
        fence.staging_started_at = Instant::now();
        fence.staging_session_id += 1;
        StagingReentry::Refreshed
    }

    /// Leaves staging without committing it, abandoning a staged edit in progress.
    ///
    /// You should call this method in the worker loop, which is what restores the state of an
    /// edit, and only when [RegionState::in_staging_session] holds.
    pub(crate) fn abort_staging(&self) {
        let aborted = self
            .state
            .fetch_update(|state| {
                (state == RegionState::Leader(LeaderState::STAGING) || state.is_staged_edit())
                    .then_some(RegionState::Leader(LeaderState::NORMAL))
            })
            .is_ok();
        if aborted {
            self.clear_staging_partition_info();
        }
    }

    /// Rolls back an unsuccessful staging entry.
    pub(crate) fn cancel_staging_entry(&self) {
        let expect = LeaderState::ENTERING_STAGING;
        if let Err(e) =
            self.compare_exchange_state(expect, RegionState::Leader(LeaderState::NORMAL))
        {
            error!(e; "failed to switch region state to writable, expect state is {:?}", expect);
        }
    }

    /// Restores the source mode only if this operation still owns the state.
    pub(crate) fn finish_operation(&self, expected: LeaderState) {
        let next = expected.resume();
        debug_assert!(next.is_some(), "cannot finish {expected:?}");
        if let Some(next) = next {
            let _ = self
                .state
                .compare_exchange(RegionState::Leader(expected), RegionState::Leader(next));
        }
    }

    /// Publishes the partition info of a staging entry and switches the region from
    /// EnteringStaging to Staging. The info goes first, so a staging region always has it.
    /// A role change may have left EnteringStaging after it cleared the info; the info is then
    /// cleared again, so it does not outlive the staging entry.
    pub(crate) fn finish_staging_entry(&self, info: StagingPartitionInfo) -> Result<()> {
        self.set_staging_partition_info(info);
        self.compare_exchange_state(
            LeaderState::ENTERING_STAGING,
            RegionState::Leader(LeaderState::STAGING),
        )
        .inspect_err(|_| self.clear_staging_partition_info())
    }

    /// Enters staging directly for a role change after the old staging manifest is cleared.
    /// Unlike [Self::begin_staging_entry], this path has no partition directive to install.
    pub(crate) fn enter_staging_directly(&self) -> Result<()> {
        let mut fence = self.promotion_fence.lock().unwrap();
        self.compare_exchange_state(
            LeaderState::NORMAL,
            RegionState::Leader(LeaderState::STAGING),
        )?;
        fence.staging_session_id += 1;
        Ok(())
    }

    /// Returns the current region role state.
    pub(crate) fn current_state(&self) -> RegionState {
        self.state.load()
    }

    /// Writes a role state directly for tests, bypassing the CAS transition table.
    #[cfg(test)]
    pub(crate) fn store_state_for_test(&self, state: RegionState) {
        self.state.store(state);
    }

    /// Returns the partition information for the current staging session.
    pub(crate) fn staging_partition_info(&self) -> Option<StagingPartitionInfo> {
        self.staging_partition_info.lock().unwrap().clone()
    }

    /// Leaves an idle staging leader and clears its partition information.
    pub(crate) fn exit_staging(&self) -> Result<()> {
        self.compare_exchange_state(
            LeaderState::STAGING,
            RegionState::Leader(LeaderState::NORMAL),
        )?;
        self.clear_staging_partition_info();
        Ok(())
    }

    /// Switches to [LeaderState::ENDING_STAGING] and returns the commit start time for
    /// [Self::finish_staging_commit].
    ///
    /// It holds the lock of [Self::begin_downgrade], so a downgrade either has left staging
    /// already, or begins after the returned instant.
    pub(crate) fn begin_staging_commit(&self) -> Result<Instant> {
        let _fence = self.promotion_fence.lock().unwrap();
        self.compare_exchange_state(
            LeaderState::STAGING,
            RegionState::Leader(LeaderState::ENDING_STAGING),
        )?;
        Ok(Instant::now())
    }

    /// Resolves a staging commit under the promotion fence after manifest I/O completes.
    /// The first matching rule determines the next state.
    ///
    /// 1. [RegionState::Follower] if the commit failed because of a manifest version conflict
    ///    or an expired lease.
    /// 2. [LeaderState::DOWNGRADING] if a downgrade began after `commit_started_at`.
    /// 3. [RegionState::Follower] if the leader lease has expired.
    /// 4. [LeaderState::NORMAL] (writable) if the commit succeeded.
    /// 5. [LeaderState::STAGING] otherwise. Only this case retains the partition info for a retry.
    pub(crate) fn finish_staging_commit(
        &self,
        commit_started_at: Instant,
        outcome: StagingCommitOutcome,
    ) -> RegionState {
        let fence = self.promotion_fence.lock().unwrap();
        let downgrade_started = fence.downgrade_started_at > commit_started_at;
        let lease_expired = self.node_lease.is_enabled() && self.is_leader_lease_expired();
        let next_state = outcome.next_state(downgrade_started, lease_expired);
        // Role changes leave a region that is ending staging alone.
        self.state.store(next_state);
        if next_state != RegionState::Leader(LeaderState::STAGING) {
            self.clear_staging_partition_info();
        }
        info!(
            "Region {} finished staging commit with {:?}, next state: {:?}",
            self.region_id, outcome, next_state
        );
        next_state
    }

    /// Returns whether the region holds a current Leader lease or does not require one.
    pub(crate) fn has_valid_leader_lease(&self) -> bool {
        !self.node_lease.is_enabled() || !self.must_verify_commit()
    }

    /// Returns whether a commit, once written, checks that no checkpoint covers its version: a
    /// region past its Leader deadline may no longer hold the region, and one that [awaits its
    /// Leader lease](Self::awaits_leader_lease) may not hold it yet, so either may have written a
    /// version name that checkpoint cleanup freed.
    pub(crate) fn must_verify_commit(&self) -> bool {
        self.is_leader_lease_expired() || self.awaits_leader_lease()
    }

    /// Returns whether the region's Leader deadline has passed. No deadline counts as passed.
    pub(crate) fn is_leader_lease_expired(&self) -> bool {
        self.node_lease.now() >= self.leader_deadline.get()
    }

    /// Returns whether the region waits for a reload, see [crate::region::ManifestContext::fence_for_reload].
    pub(crate) fn is_reload_pending(&self) -> bool {
        self.promotion_fence.lock().unwrap().reload_pending
    }

    /// Blocks promotions before requesting a demotion. An in-flight staging commit
    /// resolves the role itself in [Self::finish_staging_commit].
    pub(crate) fn fence_for_reload(&self) {
        self.promotion_fence.lock().unwrap().reload_pending = true;
        self.set_role(RegionRole::Follower);
    }

    /// Simulates the interval between blocking promotions and requesting a demotion.
    #[cfg(test)]
    pub(crate) fn set_reload_pending_for_test(&self) {
        self.promotion_fence.lock().unwrap().reload_pending = true;
    }

    /// Returns whether a catchup runs on this instance, see [Self::begin_catchup]. An instance a
    /// catchup replaced keeps the flag set, so it is read on the registered instance.
    pub(crate) fn is_catching_up(&self) -> bool {
        self.promotion_fence.lock().unwrap().catching_up
    }

    /// Ignores the promotions issued before now. The worker calls it on a reloaded instance, and
    /// on the replacement of a catchup again, when it replaces the old one, whose time a downgrade
    /// meanwhile raised instead.
    pub(crate) fn ignore_earlier_promotions(&self) {
        self.promotion_fence.lock().unwrap().downgrade_started_at = Instant::now();
    }

    /// Records the start of a downgrade and requests the Downgrading role.
    pub(crate) fn begin_downgrade(&self) {
        let mut fence = self.promotion_fence.lock().unwrap();
        fence.downgrade_started_at = Instant::now();
        self.set_role(RegionRole::DowngradingLeader);
    }

    /// Seeds the deadline from the node lease before the first Leader grant.
    pub(crate) fn seed_leader_deadline(&self) {
        self.node_lease.seed(&self.leader_deadline);
    }

    /// Extends the local write deadline without changing the role.
    pub(crate) fn extend_leader_deadline(&self, deadline: Instant) {
        self.leader_deadline.extend(deadline);
    }

    /// Returns the write deadline in nanoseconds since the lease epoch, or zero if unset.
    /// The value uses the same clock as [NodeLease::now].
    pub(crate) fn leader_deadline(&self) -> u64 {
        self.leader_deadline.get()
    }

    /// Applies a heartbeat grant to this instance. The engine records the grant across
    /// reopens before calling this method, even if a fence prevents promotion.
    pub(crate) fn apply_lease(
        &self,
        role: RegionRole,
        sent_at: Instant,
        deadline: Instant,
        candidate_lease_id: Option<u64>,
    ) -> LeaseOutcome {
        // Even an ignored promotion extends the deadline before the role is checked.
        if role.writable() {
            self.extend_leader_deadline(deadline);
        }
        if role == RegionRole::Leader {
            return self.apply_leader_lease(sent_at);
        }

        // A staging route still grants a lease to its leader.
        let wait_duration = if role == RegionRole::StagingLeader && self.awaits_leader_lease() {
            self.record_staging_leader_lease(sent_at)
        } else {
            None
        };
        // Only a migration candidate's Follower grant may preserve a pending promotion.
        let replaced_state = if role == RegionRole::Follower && candidate_lease_id.is_some() {
            self.demote_candidate()
        } else {
            self.set_role(role)
        };
        LeaseOutcome {
            applied: true,
            wait_duration,
            replaced_state,
        }
    }

    /// Promotes a region that caught up to a writable leader and ends its catchup, recording the
    /// catchup's `candidate_lease_id`. Returns false if the region waits for a reload or was
    /// stopped.
    pub(crate) fn promote_after_catchup(&self, candidate_lease_id: Option<u64>) -> bool {
        let mut fence = self.promotion_fence.lock().unwrap();
        fence.catching_up = false;
        let promoted = self.try_promote(&fence, true).promoted;
        if promoted {
            fence.promotion_candidate_lease_id = candidate_lease_id;
        }
        promoted
    }

    /// Returns whether the region was stopped, so no catchup promotes it.
    pub(crate) fn is_stopped(&self) -> bool {
        self.promotion_fence.lock().unwrap().stopped
    }

    /// Begins a catchup with `candidate_lease_id` unless the region is writable (a writable or
    /// staging leader, as [crate::region::MitoRegion::is_writable]) and does not
    /// [await its Leader lease](Self::awaits_leader_lease), and returns whether the region awaits
    /// its Leader lease and, if so, whether the catchup repeats the catchup that promoted it
    /// ([AwaitedPromotion]), None if it begins none. Until the catchup ends, Leader leases do not
    /// promote the region and end no wait, see [Self::promote_after_catchup] and
    /// [Self::end_catchup]; the caller ends it on every path. A writable region is demoted to
    /// Follower and ignores the Leader leases sent before. A lease that ends the wait of a writable
    /// region holds the same lock.
    pub(crate) fn begin_catchup(
        &self,
        candidate_lease_id: Option<u64>,
    ) -> Option<AwaitedPromotion> {
        let mut fence = self.promotion_fence.lock().unwrap();
        let writable = self.current_state().is_writable();
        let awaits_leader_lease = self.awaits_leader_lease();
        if writable && !awaits_leader_lease {
            return None;
        }
        fence.catching_up = true;
        if writable {
            fence.downgrade_started_at = Instant::now();
            self.set_role(RegionRole::Follower);
        }
        // Registration generates a random nonzero candidate lease id. A matching id signals a
        // retry of the migration whose catchup promoted the region.
        Some(if !awaits_leader_lease {
            AwaitedPromotion::NoPendingPromotion
        } else if candidate_lease_id.is_some()
            && candidate_lease_id == fence.promotion_candidate_lease_id
        {
            AwaitedPromotion::SameMigration
        } else {
            AwaitedPromotion::OtherOrUnknownMigration
        })
    }

    /// Ends a catchup that does not promote the region, so the next Leader lease promotes it.
    pub(crate) fn end_catchup(&self) {
        self.promotion_fence.lock().unwrap().catching_up = false;
    }

    /// Makes the region wait for its Leader lease as a catchup on a node whose writes need a lease
    /// does, without a catchup: it keeps the memtable and enables the node lease the engine
    /// shares.
    #[cfg(test)]
    pub(crate) fn start_leader_lease_wait_for_test(&self, candidate_lease_id: Option<u64>) {
        self.node_lease.enable();
        self.leader_deadline
            .extend(Instant::now() + Duration::from_secs(60));
        assert!(self.promote_after_catchup(candidate_lease_id));
        assert!(self.awaits_leader_lease());
    }

    /// Records a Leader lease for a heartbeat sent at `sent_at`. A StagingLeader lease also
    /// counts on a node whose writes require a lease. A direct promotion uses the current time.
    ///
    /// A heartbeat sent before the last catchup promotion cannot confirm it. Only the lease
    /// that ends a [wait](Self::awaits_leader_lease) returns its duration.
    pub(crate) fn record_leader_lease(&self, sent_at: Instant) -> Option<Duration> {
        let promoted_at = self.catchup_promoted_at.load(Ordering::Relaxed);
        if promoted_at == 0 || lease_nanos(sent_at) < promoted_at {
            return None;
        }
        self.end_leader_lease_wait(promoted_at)
    }

    /// Returns whether the region is a leader that no longer awaits its Leader lease. It reads both
    /// under the fence lock, under which a catchup demotes and promotes the region and a lease ends
    /// its wait. The changes made without the lock only demote the region, move it between leader
    /// states, skip a leader whose lease came, or promote it directly before ending its wait, so no
    /// read sees an instance a catchup touched as confirmed before a lease confirms it.
    pub(crate) fn is_confirmed_leader(&self) -> bool {
        let _fence = self.promotion_fence.lock().unwrap();
        self.current_state() != RegionState::Follower && !self.awaits_leader_lease()
    }

    /// Returns whether a Leader lease (or a StagingLeader lease, on a node whose writes need a
    /// lease) of a heartbeat sent after the last catchup promotion applied, or no catchup promoted
    /// the region.
    pub(crate) fn leader_lease_received(&self) -> bool {
        self.catchup_promoted_at.load(Ordering::Relaxed) == 0
    }

    /// Returns whether the region, on a node whose writes need a lease, still waits for the
    /// Leader or StagingLeader lease that follows its catchup promotion, whatever its role is
    /// now. Until that lease nothing confirms that it owns the region, even if the route already
    /// points to it, so it commits nothing but replayed tails and what it commits while
    /// downgrading, and starts no work that only such a commit could finish.
    pub(crate) fn awaits_leader_lease(&self) -> bool {
        self.node_lease.is_enabled() && !self.leader_lease_received()
    }

    /// Fails a manifest commit of a region that [awaits its Leader lease](Self::awaits_leader_lease),
    /// unless the region is downgrading: a downgrade is asked only of the leader in the route.
    /// A commit calls it under the manifest lock before it sends anything; a request that would
    /// flush first calls it before it schedules the flush, and an index build before it starts.
    /// It reads atomics only.
    pub(crate) fn ensure_leader_lease_or_downgrading(&self) -> Result<()> {
        ensure!(
            !self.refuses_commits_awaiting_leader_lease(),
            RegionLeaseNotReceivedSnafu {
                region_id: self.region_id
            }
        );
        Ok(())
    }

    /// Returns whether [Self::ensure_leader_lease_or_downgrading] fails.
    pub(crate) fn refuses_commits_awaiting_leader_lease(&self) -> bool {
        self.awaits_leader_lease()
            && self.current_state() != RegionState::Leader(LeaderState::DOWNGRADING)
    }

    /// Sets the [`RegionRole`] following [state::next_state]. Leaving staging or becoming a follower
    /// clears the staging partition info.
    ///
    /// Returns the state this call replaced, None if it left the state unchanged. It comes from
    /// the atomic operation that replaced it.
    pub(crate) fn set_role(&self, next_role: RegionRole) -> Option<RegionState> {
        let updated =
            self.state
                .fetch_update(|current| match state::next_state(current, next_role) {
                    RoleTransition::To(next) => Some(next),
                    RoleTransition::Keep | RoleTransition::Refuse => None,
                });
        match updated {
            Ok(previous) => {
                // A follower is in no staging session, including a staged edit or a staging
                // entry that has already recorded its partition info.
                if previous == RegionState::Leader(LeaderState::STAGING)
                    || next_role == RegionRole::Follower
                {
                    self.clear_staging_partition_info();
                }
                info!(
                    "Convert region {} to {}, previous role state: {:?}",
                    self.region_id, next_role, previous
                );
                Some(previous)
            }
            Err(current) => {
                match state::next_state(current, next_role) {
                    RoleTransition::Refuse => warn!(
                        "Failed to convert region {} to {}, current role state: {:?}",
                        self.region_id, next_role, current
                    ),
                    RoleTransition::Keep if next_role == RegionRole::StagingLeader => info!(
                        "Ignore direct conversion of region {} to staging leader; staging requires the dedicated workflow",
                        self.region_id
                    ),
                    _ => {}
                }
                None
            }
        }
    }

    /// Prevents further promotions before replay cancellation.
    pub(crate) fn mark_stopped(&self) {
        self.promotion_fence.lock().unwrap().stopped = true;
    }

    /// Sets the state of the region to given state if the current state equals to
    /// the expected.
    fn compare_exchange_state(&self, expect: LeaderState, state: RegionState) -> Result<()> {
        let expected = RegionState::Leader(expect);
        self.state
            .compare_exchange(expected, state)
            .map_err(|actual| {
                RegionStateSnafu {
                    region_id: self.region_id,
                    state: actual,
                    expect: expected,
                }
                .build()
            })?;
        Ok(())
    }

    /// Installs the partition information before publishing staging.
    fn set_staging_partition_info(&self, staging_partition_info: StagingPartitionInfo) {
        let mut current = self.staging_partition_info.lock().unwrap();
        debug_assert!(current.is_none());
        *current = Some(staging_partition_info);
    }

    fn clear_staging_partition_info(&self) {
        *self.staging_partition_info.lock().unwrap() = None;
    }

    /// A grant predating a downgrade or staging entry, or received during catchup,
    /// cannot promote the region or end its wait.
    fn apply_leader_lease(&self, sent_at: Instant) -> LeaseOutcome {
        // A normal leader that received its Leader lease needs no change and takes no lock. One
        // that awaits it takes the lock, so a catchup either demotes it first or finds the wait
        // ended, see `begin_catchup`; a staging leader is promoted below.
        if self.current_state() == RegionState::Leader(LeaderState::NORMAL)
            && self.leader_lease_received()
        {
            return LeaseOutcome {
                applied: true,
                wait_duration: None,
                replaced_state: None,
            };
        }
        let fence = self.promotion_fence.lock().unwrap();
        if sent_at < fence.downgrade_started_at
            || sent_at < fence.staging_started_at
            || fence.catching_up
        {
            return LeaseOutcome {
                applied: false,
                wait_duration: None,
                replaced_state: None,
            };
        }
        let wait_duration = self.record_leader_lease(sent_at);
        let promotion = self.try_promote(&fence, false);
        LeaseOutcome {
            applied: promotion.promoted,
            wait_duration,
            replaced_state: promotion.replaced_state,
        }
    }

    /// Records a StagingLeader lease as [Self::record_leader_lease] does, unless a catchup runs on
    /// the region.
    fn record_staging_leader_lease(&self, sent_at: Instant) -> Option<Duration> {
        let fence = self.promotion_fence.lock().unwrap();
        if fence.catching_up {
            return None;
        }
        self.record_leader_lease(sent_at)
    }

    /// Demotes the region to a follower for a lease the metasrv granted to it as the candidate of
    /// a migration, unless the region [awaits its Leader lease](Self::awaits_leader_lease) (a
    /// catchup of the migration promoted it, and the route switch that follows grants that lease;
    /// after a rollback, the lease may belong to the next migration, whose catchup carries its
    /// own candidate lease id, see [Self::begin_catchup]). Returns the state this call replaced,
    /// None if it left the state unchanged.
    ///
    /// It holds the lock of [Self::promote_after_catchup], so a promotion is either seen or
    /// happens after the demotion.
    fn demote_candidate(&self) -> Option<RegionState> {
        let _fence = self.promotion_fence.lock().unwrap();
        if self.awaits_leader_lease() {
            return None;
        }
        self.set_role(RegionRole::Follower)
    }

    /// Attempts promotion under the caller-held fence unless this instance is stopped or
    /// waiting for a reload.
    fn try_promote(&self, fence: &PromotionFence, by_catchup: bool) -> Promotion {
        if fence.reload_pending || fence.stopped {
            return Promotion {
                promoted: false,
                replaced_state: None,
            };
        }
        if by_catchup {
            // Before the role, so a lease that finds the region writable compares with it.
            self.catchup_promoted_at
                .store(lease_nanos(Instant::now()).max(1), Ordering::Relaxed);
        }
        Promotion {
            promoted: true,
            replaced_state: self.set_role(RegionRole::Leader),
        }
    }

    /// Ends the wait of the catchup promotion at `promoted_at` if no other lease ended it since
    /// it was read, and returns what [Self::record_leader_lease] returns for the lease that ends it.
    fn end_leader_lease_wait(&self, promoted_at: u64) -> Option<Duration> {
        self.catchup_promoted_at
            .compare_exchange(promoted_at, 0, Ordering::Relaxed, Ordering::Relaxed)
            .ok()?;
        self.node_lease
            .is_enabled()
            .then(|| Duration::from_nanos(lease_nanos(Instant::now()).saturating_sub(promoted_at)))
    }
}

impl StagingCommitOutcome {
    fn next_state(self, downgrade_started: bool, lease_expired: bool) -> RegionState {
        match self {
            Self::MustBecomeFollower => RegionState::Follower,
            _ if downgrade_started => RegionState::Leader(LeaderState::DOWNGRADING),
            _ if lease_expired => RegionState::Follower,
            Self::Committed => RegionState::Leader(LeaderState::NORMAL),
            Self::MayResumeStaging => RegionState::Leader(LeaderState::STAGING),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::{ManifestVersionConflictSnafu, RegionLeaseExpiredSnafu, UnexpectedSnafu};

    #[test]
    fn test_staging_commit_precedence() {
        let downgrading = RegionState::Leader(LeaderState::DOWNGRADING);
        let follower = RegionState::Follower;
        // Columns are (no race, expiry, downgrade, both).
        for (outcome, expected) in [
            (
                StagingCommitOutcome::Committed,
                [
                    RegionState::Leader(LeaderState::NORMAL),
                    follower,
                    downgrading,
                    downgrading,
                ],
            ),
            (
                StagingCommitOutcome::MayResumeStaging,
                [
                    RegionState::Leader(LeaderState::STAGING),
                    follower,
                    downgrading,
                    downgrading,
                ],
            ),
            (StagingCommitOutcome::MustBecomeFollower, [follower; 4]),
        ] {
            let actual = [(false, false), (false, true), (true, false), (true, true)]
                .map(|(downgrade, expired)| outcome.next_state(downgrade, expired));
            assert_eq!(actual, expected, "{outcome:?}");
        }
    }

    #[test]
    fn test_follower_clears_staging_partition_info() {
        let region = normal_leader();
        let staged_edit = RegionState::Leader(LeaderState::EDITING_IN_STAGING);
        assert!(staged_edit.in_staging_session());
        for state in [
            staged_edit,
            RegionState::Leader(LeaderState::ENTERING_STAGING),
        ] {
            region.store_state_for_test(state);
            region.set_staging_partition_info(StagingPartitionInfo::from_partition_directive(
                StagingPartitionDirective::RejectAllWrites,
            ));
            region.set_role(RegionRole::Follower);
            assert_eq!(region.current_state(), RegionState::Follower, "{state:?}");
            assert!(region.staging_partition_info().is_none(), "{state:?}");
        }
    }

    #[test]
    fn test_ending_staging_holds_role_changes() {
        let region_id = RegionId::new(1024, 0);
        let lease = Arc::new(NodeLease::default());
        let leadership = RegionLeadership::new(region_id, RegionState::Follower, lease.clone());
        let staging = RegionState::Leader(LeaderState::STAGING);
        let committed: Result<()> = Ok(());
        let unknown: Result<()> = UnexpectedSnafu { reason: "mock" }.fail();
        let conflict: Result<()> = ManifestVersionConflictSnafu {
            version: 1u64,
            manifest_dir: "manifest/",
            reason: "mock",
        }
        .fail();
        // Ends staging with `result`, running `during` while the commit runs.
        let end = |result: &Result<()>, during: &dyn Fn()| {
            leadership.store_state_for_test(staging);
            if leadership.staging_partition_info().is_none() {
                leadership.set_staging_partition_info(
                    StagingPartitionInfo::from_partition_directive(
                        StagingPartitionDirective::RejectAllWrites,
                    ),
                );
            }
            let commit_started_at = leadership.begin_staging_commit().unwrap();
            during();
            assert_eq!(
                leadership.current_state(),
                RegionState::Leader(LeaderState::ENDING_STAGING)
            );
            let state = leadership.finish_staging_commit(
                commit_started_at,
                StagingCommitOutcome::from_result(result),
            );
            // Only a return to staging keeps the partition info for the retry.
            assert_eq!(
                leadership.staging_partition_info().is_some(),
                state == staging
            );
            state
        };
        let set_roles = || {
            for role in [
                RegionRole::Follower,
                RegionRole::Leader,
                RegionRole::StagingLeader,
                RegionRole::DowngradingLeader,
            ] {
                leadership.set_role(role);
            }
        };

        assert_eq!(end(&unknown, &set_roles), staging);
        assert_eq!(
            end(&committed, &|| leadership.begin_downgrade()),
            RegionState::Leader(LeaderState::DOWNGRADING)
        );
        assert_eq!(
            end(&committed, &|| {}),
            RegionState::Leader(LeaderState::NORMAL)
        );
        assert_eq!(end(&conflict, &|| {}), RegionState::Follower);
        let expired: Result<()> = RegionLeaseExpiredSnafu { region_id }.fail();
        assert_eq!(
            end(&expired, &|| leadership.begin_downgrade()),
            RegionState::Follower
        );
        // The Leader lease expired while the commit ran; no deadline counts as expired.
        lease.enable();
        assert_eq!(end(&committed, &|| {}), RegionState::Follower);
        assert_eq!(end(&unknown, &|| {}), RegionState::Follower);
    }

    fn normal_leader() -> RegionLeadership {
        RegionLeadership::new(
            RegionId::new(1024, 0),
            RegionState::Leader(LeaderState::NORMAL),
            Arc::new(NodeLease::default()),
        )
    }

    #[test]
    fn test_normal_leader_fast_path_skips_promotion_fence() {
        let region = Arc::new(normal_leader());
        let _promotion_fence = region.promotion_fence.lock().unwrap();
        let (tx, rx) = std::sync::mpsc::channel();
        let promoted = region.clone();
        std::thread::spawn(move || {
            let sent_at = Instant::now();
            tx.send(promoted.apply_leader_lease(sent_at).applied)
                .unwrap();
        });
        assert!(rx.recv_timeout(Duration::from_secs(10)).unwrap());
    }

    /// Makes the test region a writable leader that awaits its Leader lease.
    fn start_leader_lease_wait(region: &RegionLeadership) {
        region.set_role(RegionRole::Follower);
        region.start_leader_lease_wait_for_test(None);
        assert!(region.current_state().is_writable());
        assert!(region.awaits_leader_lease());
    }

    /// Runs `f` on another thread while this thread holds the fence lock, checks that `f` waits
    /// for the lock, then runs `under_lock` before it releases the lock and returns what `f` returns.
    fn run_blocked_on_fence<T: Send + 'static>(
        region: &Arc<RegionLeadership>,
        f: impl FnOnce(&RegionLeadership) -> T + Send + 'static,
        under_lock: impl FnOnce(&mut PromotionFence),
    ) -> T {
        let mut fence = region.promotion_fence.lock().unwrap();
        let (ready_tx, ready_rx) = std::sync::mpsc::channel();
        let (tx, rx) = std::sync::mpsc::channel();
        let blocked = region.clone();
        std::thread::spawn(move || {
            ready_tx.send(()).unwrap();
            tx.send(f(&blocked)).unwrap();
        });
        ready_rx.recv_timeout(Duration::from_secs(10)).unwrap();
        assert!(rx.recv_timeout(Duration::from_millis(200)).is_err());
        under_lock(&mut fence);
        drop(fence);
        rx.recv_timeout(Duration::from_secs(10)).unwrap()
    }

    /// A Leader lease of a writable leader that awaits it takes the fence lock, so it cannot end
    /// the wait between a catchup's flag and its demotion.
    #[test]
    fn test_pending_leader_lease_waits_for_catchup_demotion() {
        let region = Arc::new(normal_leader());
        start_leader_lease_wait(&region);
        let sent_at = Instant::now();
        let outcome = run_blocked_on_fence(
            &region,
            move |r| r.apply_leader_lease(sent_at),
            // What a catchup does under the lock.
            |fence| {
                fence.catching_up = true;
                region.set_role(RegionRole::Follower);
            },
        );
        assert!(!outcome.applied);
        assert!(outcome.wait_duration.is_none());
        assert!(region.awaits_leader_lease());
    }

    /// A candidate lease reads the wait for a Leader lease under the fence lock, so it does not
    /// demote a region that a catchup promotes meanwhile.
    #[test]
    fn test_candidate_demotion_sees_catchup_promotion_under_fence() {
        let region = Arc::new(normal_leader());
        region.node_lease.enable();
        // A writable leader, so a demotion that misses the fence returns Some and fails below.
        assert!(region.current_state().is_writable());
        assert!(!region.awaits_leader_lease());
        let demoted = run_blocked_on_fence(
            &region,
            |r| r.demote_candidate(),
            // What a catchup's promotion does under the lock.
            |fence| assert!(region.try_promote(fence, true).promoted),
        );
        assert_eq!(demoted, None);
        assert!(region.awaits_leader_lease());
        assert_eq!(
            region.current_state(),
            RegionState::Leader(LeaderState::NORMAL)
        );
    }

    /// The readiness of an upgrade reads the role and the wait for a Leader lease under the fence
    /// lock, so it sees a change of both made under that lock as a whole.
    #[test]
    fn test_confirmed_leader_read_waits_for_fence_lock() {
        let region = Arc::new(normal_leader());
        start_leader_lease_wait(&region);
        // A lease ends the wait under the lock; a read made before it would answer false.
        let confirmed = run_blocked_on_fence(
            &region,
            |r| r.is_confirmed_leader(),
            |_| region.catchup_promoted_at.store(0, Ordering::Relaxed),
        );
        assert!(confirmed);
    }

    #[test]
    fn test_awaiting_leader_lease_requires_verification() {
        let region = normal_leader();
        region.node_lease.enable();
        region
            .leader_deadline
            .extend(Instant::now() + Duration::from_secs(60));
        assert!(!region.must_verify_commit());

        region.set_role(RegionRole::Follower);
        assert!(region.promote_after_catchup(None));
        assert!(region.must_verify_commit());

        std::thread::sleep(Duration::from_millis(1));
        region.record_leader_lease(Instant::now());
        assert!(!region.must_verify_commit());
    }

    #[test]
    fn test_earlier_heartbeat_cannot_confirm_catchup_promotion() {
        let region = normal_leader();
        let sent_before = Instant::now();
        region.set_role(RegionRole::Follower);
        std::thread::sleep(Duration::from_millis(1));
        assert!(region.promote_after_catchup(None));

        assert!(region.apply_leader_lease(sent_before).applied);
        assert!(!region.leader_lease_received());
        let sent_after = Instant::now();
        assert!(region.apply_leader_lease(sent_after).applied);
        assert!(region.leader_lease_received());
    }

    /// Of the leases that apply together, only the one that ends the wait reports it.
    #[test]
    fn test_lease_wait_duration_is_reported_once() {
        let region = normal_leader();
        region.start_leader_lease_wait_for_test(None);
        // Two leases that read the same wait before either ends it.
        let promoted_at = region.catchup_promoted_at.load(Ordering::Relaxed);

        assert!(region.end_leader_lease_wait(promoted_at).is_some());
        assert!(region.end_leader_lease_wait(promoted_at).is_none());
        assert!(!region.awaits_leader_lease());
        // A lease that reads the wait after it ended.
        assert!(region.record_leader_lease(Instant::now()).is_none());
    }
}
