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

//! Synchronous state transitions for one region instance.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use common_telemetry::{error, info, warn};
use partition::expr::PartitionExpr;
use snafu::{OptionExt, ensure};
use store_api::region_engine::{RegionRole, SplitPhase};
use store_api::region_request::StagingPartitionDirective;
use store_api::storage::RegionId;

use crate::compaction::CompactionGuard;
use crate::error::{
    Error, InvalidRequestSnafu, RegionBusySnafu, RegionLeaseNotReceivedSnafu, RegionStateSnafu,
    RegionStoppedSnafu, Result,
};
use crate::lease::{Deadline, NodeLease, lease_nanos};
use crate::manifest::action::RegionManifest;
use crate::region::state::{self, AtomicRegionState, RoleTransition};
use crate::region::{
    Admission, LeaderState, RegionAction, RegionState, SplitBase, SplitExport,
    StagingPartitionInfo, StagingReentry,
};
use crate::remap_manifest::split_manifest_prefix;

/// Owns the state and promotion fence of one open region. Callers perform
/// manifest I/O outside the fence and report its result to this instance.
#[derive(Debug)]
pub(crate) struct RegionStateControl {
    region_id: RegionId,
    /// Role, leader mode and active operation, sampled together before a manifest update.
    state: AtomicRegionState,
    /// Serializes lease and catchup promotion checks with their role changes.
    promotion_fence: Mutex<PromotionFence>,
    /// Pauses checkpoints during a split export so staging entry need not wait for one
    /// while writes are blocked. A Leader lease checks this flag before taking the fence to end an export.
    checkpoints_paused: Arc<AtomicBool>,
    /// Time of the last unconfirmed catchup promotion in [Deadline] units, or zero.
    /// While set, replay retains the unread part of another node's listed tails.
    catchup_promoted_at: AtomicU64,
    /// Local write deadline extended by Leader and StagingLeader leases.
    leader_deadline: Deadline,
    /// The clock of [`Self::leader_deadline`].
    node_lease: Arc<NodeLease>,
    /// Staged partition information. The committed metadata remains unchanged during staging.
    staging_partition_info: Mutex<Option<StagingPartitionInfo>>,
}

/// Effect of a staging commit on the region state.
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
    /// Whether [RegionStateControl::apply_lease] accepted the grant.
    /// An accepted grant may leave the region's role unchanged.
    pub(crate) applied: bool,
    /// Time spent waiting for the Leader lease if this grant ended the wait.
    pub(crate) wait_duration: Option<Duration>,
    /// The state replaced by the grant, if any.
    pub(crate) replaced_state: Option<RegionState>,
}

/// How a new catchup relates to the promotion still awaiting its Leader lease.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum AwaitedPromotion {
    /// The region awaits no Leader lease.
    NoPendingPromotion,
    /// The catchup carries the candidate lease ID recorded by the pending promotion.
    SameMigration,
    /// The candidate lease ID differs or is missing. Recovery after a metasrv leader
    /// change can assign a new ID to the same migration.
    OtherOrUnknownMigration,
}

impl RegionStateControl {
    /// Initializes the state of a newly opened region.
    pub(crate) fn new(
        region_id: RegionId,
        state: RegionState,
        node_lease: Arc<NodeLease>,
        checkpoints_paused: Arc<AtomicBool>,
    ) -> Self {
        Self {
            region_id,
            state: AtomicRegionState::new(state),
            promotion_fence: Mutex::new(PromotionFence {
                downgrade_started_at: Instant::now(),
                downgrade_during_commit: false,
                staging_started_at: Instant::now(),
                staging_session_id: 0,
                split_export: None,
                private_split: None,
                reload_pending: false,
                catching_up: false,
                stopped: false,
                promotion_candidate_lease_id: None,
            }),
            checkpoints_paused,
            catchup_promoted_at: AtomicU64::new(0),
            leader_deadline: Deadline::default(),
            node_lease,
            staging_partition_info: Mutex::new(None),
        }
    }

    /// Returns a snapshot of the region state.
    pub(crate) fn current_state(&self) -> RegionState {
        self.state.load()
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
    pub(crate) fn begin_edit(&self, require_staging: bool) -> Result<LeaderState> {
        let staging =
            require_staging || self.current_state() == RegionState::Leader(LeaderState::STAGING);
        let (expected, editing) = if staging {
            (LeaderState::STAGING, LeaderState::EDITING_IN_STAGING)
        } else {
            (LeaderState::NORMAL, LeaderState::EDITING)
        };
        self.compare_exchange_state(expected, RegionState::Leader(editing))?;
        Ok(editing)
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

    /// Begins staging entry. A Leader lease from a heartbeat sent before this point
    /// may have been granted before the route marked the region staging, so it no longer ends
    /// staging, see [RegionStateControl::apply_leader_lease].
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

    /// Publishes the directive before this entry becomes visible as Staging.
    /// Clears it if a concurrent role change prevented the transition.
    pub(crate) fn finish_staging_entry(&self, info: StagingPartitionInfo) -> Result<()> {
        self.set_staging_partition_info(info);
        self.compare_exchange_state(
            LeaderState::ENTERING_STAGING,
            RegionState::Leader(LeaderState::STAGING),
        )
        .inspect_err(|_| self.clear_staging_partition_info())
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

    /// Leaves an idle staging leader and clears its partition information.
    pub(crate) fn exit_staging(&self) -> Result<()> {
        self.compare_exchange_state(
            LeaderState::STAGING,
            RegionState::Leader(LeaderState::NORMAL),
        )?;
        self.clear_staging_partition_info();
        Ok(())
    }

    /// Serializes the start of a staging commit with downgrade requests.
    /// An earlier downgrade prevents the transition. A later one is recorded
    /// even if the clock has not advanced.
    pub(crate) fn begin_staging_commit(&self) -> Result<()> {
        let mut fence = self.promotion_fence.lock().unwrap();
        self.compare_exchange_state(
            LeaderState::STAGING,
            RegionState::Leader(LeaderState::ENDING_STAGING),
        )?;
        fence.downgrade_during_commit = false;
        Ok(())
    }

    /// Resolves a staging commit under the promotion fence after manifest I/O completes.
    /// The first matching rule determines the next state.
    ///
    /// 1. [RegionState::Follower] if the commit failed because of a manifest version conflict
    ///    or an expired lease.
    /// 2. [LeaderState::DOWNGRADING] if a downgrade began during the commit.
    /// 3. [RegionState::Follower] if the leader lease has expired.
    /// 4. [LeaderState::NORMAL] (writable) if the commit succeeded.
    /// 5. [LeaderState::STAGING] otherwise. Only this case retains the partition info for a retry.
    pub(crate) fn finish_staging_commit(
        &self,
        outcome: StagingCommitOutcome,
    ) -> StagingCommitDecision {
        let fence = self.promotion_fence.lock().unwrap();
        let lease_expired = self.node_lease.is_enabled() && self.is_leader_lease_expired();
        let decision = outcome.resolve(fence.downgrade_during_commit, lease_expired);
        let next_state = decision.next_state();
        // Role changes leave a region that is ending staging alone.
        self.state.store(next_state);
        if let StagingCommitDecision::Finish(_) = decision {
            self.clear_staging_partition_info();
        }
        info!(
            "Region {} finished staging commit with {:?}, next state: {:?}",
            self.region_id, outcome, next_state
        );
        decision
    }

    /// Returns the partition information for the current staging session.
    pub(crate) fn staging_partition_info(&self) -> Option<StagingPartitionInfo> {
        self.lock_staging_partition_info().clone()
    }

    /// Returns the staged expression version, or zero when staging has no directive.
    pub(crate) fn staging_partition_expr_version(&self) -> u64 {
        self.lock_staging_partition_info()
            .as_ref()
            .map_or(0, |info| info.partition_expr_version)
    }

    /// Returns whether the idle staging leader rejects all writes.
    pub(crate) fn should_reject_writes_in_staging(&self) -> bool {
        self.current_state() == RegionState::Leader(LeaderState::STAGING)
            && self
                .lock_staging_partition_info()
                .as_ref()
                .is_some_and(|info| {
                    matches!(
                        info.partition_directive,
                        StagingPartitionDirective::RejectAllWrites
                    )
                })
    }

    /// Returns the current session ID if this instance can serve a remap.
    /// A staged edit keeps the committed manifest available to remap.
    pub(crate) fn staging_session_id_for_remap(&self) -> Option<u64> {
        let fence = self.promotion_fence.lock().unwrap();
        (matches!(
            self.current_state()
                .admission(self.region_id, RegionAction::Remap),
            Admission::Proceed
        ) && !fence.stopped)
            .then_some(fence.staging_session_id)
    }

    /// Makes a region that was just created reject writes until a private split publishes it. It
    /// accepts split manifests only in this staging session: a region that is opened again does not
    /// know what it imported.
    pub(crate) fn begin_private_split(&self) -> Result<()> {
        self.begin_staging_entry()?;
        self.finish_staging_entry(StagingPartitionInfo::from_partition_directive(
            StagingPartitionDirective::RejectAllWrites,
        ))?;
        let mut fence = self.promotion_fence.lock().unwrap();
        fence.private_split = Some(PrivateSplit {
            staging_session_id: fence.staging_session_id,
            last_import: None,
        });
        Ok(())
    }

    /// Returns whether the region is a private split target that can import manifests.
    pub(crate) fn is_private_split(&self) -> bool {
        let fence = self.promotion_fence.lock().unwrap();
        self.private_split(&fence).is_some()
    }

    /// Returns whether a private split target still has to import the manifest at `path`, which
    /// `source` exported. Fails unless `path` is the next manifest to import, or the last one that
    /// it imported.
    pub(crate) fn check_split_import(
        &self,
        phase: SplitPhase,
        source: RegionId,
        path: &str,
    ) -> Result<bool> {
        let region_id = self.region_id;
        let fence = self.promotion_fence.lock().unwrap();
        let split = self.private_split(&fence).context(InvalidRequestSnafu {
            region_id,
            reason: "Region is not the target of a private split",
        })?;
        match (&split.last_import, phase) {
            (Some(last), _) if last.phase == phase && last.path == path => Ok(false),
            (None, SplitPhase::Base) => Ok(true),
            (Some(last), SplitPhase::Delta)
                if last.phase == SplitPhase::Base
                    && last
                        .path
                        .starts_with(&split_manifest_prefix(SplitPhase::Base, source)) =>
            {
                Ok(true)
            }
            (last, _) => {
                let last = last.as_ref().map_or("nothing", |last| last.path.as_str());
                InvalidRequestSnafu {
                    region_id,
                    reason: format!("Cannot import {path}, the last import is {last}"),
                }
                .fail()
            }
        }
    }

    /// Records an import that [Self::check_split_import] asked for, under the same manifest lock.
    pub(crate) fn record_split_import(&self, phase: SplitPhase, path: String) {
        let mut fence = self.promotion_fence.lock().unwrap();
        if let Some(split) = &mut fence.private_split {
            split.last_import = Some(SplitImport { phase, path });
        }
    }

    /// Ends a private split whose target became an ordinary leader. Returns whether there was one.
    pub(crate) fn finish_private_split(&self) -> bool {
        let mut fence = self.promotion_fence.lock().unwrap();
        // A target whose lease ran out is a follower, which a later lease can still promote.
        self.current_state().reported_role() == RegionRole::Leader
            && fence.private_split.take().is_some()
    }

    /// Applies a direct role change without checking the reload or catchup fence.
    /// Returns the state replaced by the change and the duration of any lease wait it ended.
    pub(crate) fn apply_direct_role_change(
        &self,
        role: RegionRole,
    ) -> (Option<RegionState>, Option<Duration>) {
        // A direct promotion counts as a Leader lease. Repeating Leader on a region
        // that already reported it must not confirm a pending catchup promotion.
        let was_leader = self.current_state().reported_role() == RegionRole::Leader;
        let replaced_state = self.set_role(role);
        let wait_duration = if role == RegionRole::Leader && !was_leader {
            self.record_leader_lease(Instant::now())
        } else {
            None
        };
        (replaced_state, wait_duration)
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
        // A candidate's Follower grant skips demotion while the region awaits its Leader lease.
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

    /// Blocks lease and catchup promotions before the region cancels its tasks.
    pub(crate) fn mark_stopped(&self) {
        self.promotion_fence.lock().unwrap().stopped = true;
    }

    /// Prevents a lease from ending the split while the caller prepares its checkpoint wait.
    pub(crate) fn with_current_split_base<T>(
        &self,
        export: &Arc<SplitExport>,
        prepare: impl FnOnce() -> T,
    ) -> Result<T> {
        let _fence = self.lock_for_split_base(export)?;
        Ok(prepare())
    }

    /// Records the start of a downgrade and requests the Downgrading role.
    pub(crate) fn begin_downgrade(&self) {
        let mut fence = self.promotion_fence.lock().unwrap();
        fence.downgrade_started_at = Instant::now();
        fence.downgrade_during_commit =
            self.current_state() == RegionState::Leader(LeaderState::ENDING_STAGING);
        self.set_role(RegionRole::DowngradingLeader);
    }

    /// Lets a closing leader flush rows accepted before its first Leader lease.
    /// Giving up the role lets the flush commit under the downgrade checks.
    pub(crate) fn downgrade_for_close_if_awaiting_lease(&self) {
        if self.current_state().is_normal_or_staging() && self.awaits_leader_lease() {
            self.begin_downgrade();
        }
    }

    /// Fences promotions from heartbeats sent before the worker installed this replacement.
    /// A downgrade during reload or catchup would have updated only the old instance.
    pub(crate) fn ignore_earlier_promotions(&self) {
        self.promotion_fence.lock().unwrap().downgrade_started_at = Instant::now();
    }

    /// Blocks lease and catchup promotions before requesting demotion.
    /// An in-flight staging commit resolves the role in [Self::finish_staging_commit].
    pub(crate) fn fence_for_reload(&self) {
        self.promotion_fence.lock().unwrap().reload_pending = true;
        self.set_role(RegionRole::Follower);
    }

    /// Returns whether the region is waiting for a reload after [Self::fence_for_reload].
    pub(crate) fn is_reload_pending(&self) -> bool {
        self.promotion_fence.lock().unwrap().reload_pending
    }

    /// Returns whether the region was stopped, so no catchup promotes it.
    pub(crate) fn is_stopped(&self) -> bool {
        self.promotion_fence.lock().unwrap().stopped
    }

    /// Returns whether the worker can skip catchup before checking for a busy region.
    /// [Self::begin_catchup] checks again under the promotion fence.
    pub(crate) fn can_skip_catchup(&self) -> bool {
        self.current_state().is_normal_or_staging() && !self.awaits_leader_lease()
    }

    /// Starts catchup unless a writable leader no longer awaits its Leader lease.
    /// Returns `None` when skipped, otherwise [AwaitedPromotion] identifies a migration retry.
    ///
    /// Starting catchup demotes a writable leader and fences earlier grants. Leader leases
    /// cannot promote the region or end its wait until the caller invokes
    /// [Self::promote_after_catchup] or [Self::end_catchup].
    pub(crate) fn begin_catchup(
        &self,
        candidate_lease_id: Option<u64>,
    ) -> Option<AwaitedPromotion> {
        let mut fence = self.promotion_fence.lock().unwrap();
        let writable = self.current_state().is_normal_or_staging();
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

    /// Checks the follower under the manifest write lock before a conditional catchup commit.
    pub(crate) fn ensure_can_commit_catchup(&self) -> Result<()> {
        let region_id = self.region_id;
        let state = self.current_state();
        ensure!(
            state == RegionState::Follower,
            RegionStateSnafu {
                region_id,
                state,
                expect: RegionState::Follower,
            }
        );
        ensure!(!self.is_reload_pending(), RegionBusySnafu { region_id });
        // A stop marks the region before it waits for the manifest write lock.
        ensure!(!self.is_stopped(), RegionStoppedSnafu { region_id });
        Ok(())
    }

    /// Ends catchup and attempts promotion, recording the candidate lease ID on success.
    /// A stopped instance or one waiting for a reload cannot be promoted.
    pub(crate) fn promote_after_catchup(&self, candidate_lease_id: Option<u64>) -> bool {
        // The region can take writes under the node lease until its first Leader grant.
        self.seed_leader_deadline();
        let mut fence = self.promotion_fence.lock().unwrap();
        fence.catching_up = false;
        let applied = self.try_promote(&fence, true).applied;
        if applied {
            fence.promotion_candidate_lease_id = candidate_lease_id;
        }
        applied
    }

    /// Ends catchup without promotion so a later Leader lease can promote the region.
    pub(crate) fn end_catchup(&self) {
        self.promotion_fence.lock().unwrap().catching_up = false;
    }

    /// Returns whether a catchup runs on this instance, see [Self::begin_catchup]. An instance a
    /// catchup replaced keeps the flag set, so it is read on the registered instance.
    pub(crate) fn is_catching_up(&self) -> bool {
        self.promotion_fence.lock().unwrap().catching_up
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

    /// Returns whether an upgrade can treat the region as a leader without another catchup.
    /// Reads the role and lease wait under the same fence as catchup and lease confirmation.
    pub(crate) fn is_confirmed_leader(&self) -> bool {
        let _fence = self.promotion_fence.lock().unwrap();
        self.current_state() != RegionState::Follower && !self.awaits_leader_lease()
    }

    /// Returns whether a catchup promotion still needs a qualifying lease or direct promotion.
    /// Tail replay tracks this even when writes need no lease and [Self::is_confirmed_leader]
    /// already returns true.
    pub(crate) fn has_unconfirmed_catchup_promotion(&self) -> bool {
        self.catchup_promoted_at.load(Ordering::Relaxed) != 0
    }

    /// Returns whether the region, on a node whose writes need a lease, still waits for the
    /// Leader or StagingLeader lease that follows its catchup promotion, whatever its role is
    /// now. Until that lease nothing confirms that it owns the region, even if the route already
    /// points to it, so it commits nothing but replayed tails and what it commits while
    /// downgrading, and starts no work that only such a commit could finish.
    pub(crate) fn awaits_leader_lease(&self) -> bool {
        self.node_lease.is_enabled() && self.has_unconfirmed_catchup_promotion()
    }

    /// Returns whether the region holds a current Leader lease or does not require one.
    pub(crate) fn has_valid_leader_lease(&self) -> bool {
        !self.node_lease.is_enabled() || !self.must_verify_commit()
    }

    /// Returns whether the region's Leader deadline has passed. No deadline counts as passed.
    pub(crate) fn is_leader_lease_expired(&self) -> bool {
        self.node_lease.now() >= self.leader_deadline.get()
    }

    /// Returns whether a commit, once written, checks that no checkpoint covers its version: a
    /// region past its Leader deadline may no longer hold the region, and one that [awaits its
    /// Leader lease](Self::awaits_leader_lease) may not hold it yet, so either may have written a
    /// version name that checkpoint cleanup freed.
    pub(crate) fn must_verify_commit(&self) -> bool {
        self.is_leader_lease_expired() || self.awaits_leader_lease()
    }

    /// Fails a manifest commit of a region that [awaits its Leader lease](Self::awaits_leader_lease),
    /// unless the region is downgrading: a downgrade is asked only of the leader in the route.
    /// A commit calls it under the manifest lock before it sends anything; a request that would
    /// flush first calls it before it schedules the flush, and an index build before it starts.
    /// It reads atomics only.
    pub(crate) fn ensure_leader_lease_or_downgrading(&self) -> Result<()> {
        ensure!(
            !self.is_commit_blocked_by_lease_wait(),
            RegionLeaseNotReceivedSnafu {
                region_id: self.region_id
            }
        );
        Ok(())
    }

    /// Scheduling maintenance never has the downgrade exception of a final flush.
    pub(crate) fn ensure_leader_lease(&self) -> Result<()> {
        ensure!(
            !self.awaits_leader_lease(),
            RegionLeaseNotReceivedSnafu {
                region_id: self.region_id
            }
        );
        Ok(())
    }

    /// Returns whether [Self::ensure_leader_lease_or_downgrading] fails.
    pub(crate) fn is_commit_blocked_by_lease_wait(&self) -> bool {
        self.awaits_leader_lease()
            && self.current_state() != RegionState::Leader(LeaderState::DOWNGRADING)
    }

    /// Starts the base of a split export if the region can run one. The region holds `guard` and
    /// starts no checkpoint until the base fails, the region closes, or it receives a Leader lease
    /// sent after this call. Such a lease means that the split was abandoned: a source being split
    /// is granted StagingLeader.
    ///
    /// Replaces an export for other targets. An earlier split can have left it: a table runs one
    /// repartition at a time, and the staging route of the new split holds back the lease that would
    /// end it. A delayed request of the earlier split can replace the new export in the same way. A
    /// delta fails if it then finds no completed base for its own targets.
    pub(crate) fn begin_split_export(
        &self,
        targets: HashMap<RegionId, PartitionExpr>,
        guard: CompactionGuard,
    ) -> Result<SplitBase> {
        let region_id = self.region_id;
        let mut fence = self.promotion_fence.lock().unwrap();
        ensure!(
            self.can_export_split_base(&fence),
            RegionBusySnafu { region_id }
        );
        let staging_session_id = fence.staging_session_id + 1;
        if let Some((export, _)) = &fence.split_export
            && export.matches(&targets, staging_session_id)
        {
            let paths = export.base_paths().context(RegionBusySnafu { region_id })?;
            return Ok(SplitBase::Exported(paths.clone()));
        }
        // Pause checkpoints before recording the start time so a later lease sees the export.
        self.checkpoints_paused.store(true, Ordering::Release);
        let export = Arc::new(SplitExport::new(targets, staging_session_id));
        let replaced = fence.split_export.replace((export.clone(), guard));
        drop(fence);
        drop(replaced);
        Ok(SplitBase::Started(export))
    }

    /// Fails if the base of `export` can no longer complete.
    pub(crate) fn ensure_can_finish_split_base(&self, export: &Arc<SplitExport>) -> Result<()> {
        self.lock_for_split_base(export).map(drop)
    }

    /// Completes the base, unless the region left the state in which `base` was taken.
    pub(crate) fn finish_split_base(
        &self,
        export: &Arc<SplitExport>,
        base: Arc<RegionManifest>,
        paths: HashMap<RegionId, String>,
    ) -> Result<()> {
        let _fence = self.lock_for_split_base(export)?;
        export.record_base(base, paths);
        Ok(())
    }

    /// Ends a split export whose base failed, so that compaction resumes and a retry can start.
    pub(crate) fn abandon_split_export(&self, export: &Arc<SplitExport>) {
        self.end_split_export(|current| Arc::ptr_eq(current, export));
    }

    /// Returns the export whose delta may run in the current staging session, with its base. Fails
    /// without a valid lease, because the region may then have moved to another node.
    pub(crate) fn split_export_for_delta(
        &self,
        targets: &HashMap<RegionId, PartitionExpr>,
    ) -> Result<(Arc<SplitExport>, Arc<RegionManifest>)> {
        ensure!(
            self.has_valid_leader_lease(),
            RegionBusySnafu {
                region_id: self.region_id
            }
        );
        // Writes accepted after the delta would miss the targets.
        ensure!(
            self.should_reject_writes_in_staging(),
            InvalidRequestSnafu {
                region_id: self.region_id,
                reason: "A split delta requires a staging region that rejects all writes",
            }
        );
        let fence = self.promotion_fence.lock().unwrap();
        fence
            .split_export
            .as_ref()
            .filter(|(export, _)| {
                !fence.stopped && export.matches(targets, fence.staging_session_id)
            })
            .and_then(|(export, _)| export.base_manifest().map(|base| (export.clone(), base)))
            .context(InvalidRequestSnafu {
                region_id: self.region_id,
                reason: "No split base was exported for this staging session",
            })
    }

    /// Returns whether the region is still in the staging session of `export`, which keeps rejecting
    /// writes, and no lease ended the export or ran out.
    pub(crate) fn can_finish_split_delta(&self, export: &Arc<SplitExport>) -> bool {
        let fence = self.promotion_fence.lock().unwrap();
        self.current_state() == RegionState::Leader(LeaderState::STAGING)
            && !fence.stopped
            && fence.staging_session_id == export.staging_session_id
            && fence.is_current_split_export(export)
            && self.has_valid_leader_lease()
    }

    /// Writes a role state directly for tests, bypassing the CAS transition table.
    #[cfg(test)]
    pub(crate) fn store_state_for_test(&self, state: RegionState) {
        self.state.store(state);
    }

    /// Simulates the interval between blocking promotions and requesting a demotion.
    #[cfg(test)]
    pub(crate) fn set_reload_pending_for_test(&self) {
        self.promotion_fence.lock().unwrap().reload_pending = true;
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

    /// Simulates the Leader lease that ends a wait without notifying the worker.
    #[cfg(test)]
    pub(crate) fn end_leader_lease_wait_for_test(&self) -> Option<Duration> {
        self.record_leader_lease(Instant::now())
    }

    /// Returns the private split of the current staging session.
    fn private_split<'a>(&self, fence: &'a PromotionFence) -> Option<&'a PrivateSplit> {
        fence.private_split.as_ref().filter(|split| {
            self.current_state() == RegionState::Leader(LeaderState::STAGING)
                && !fence.stopped
                && split.staging_session_id == fence.staging_session_id
        })
    }

    /// Changes the state only if the region still has the expected leader state.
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
    fn set_staging_partition_info(&self, info: StagingPartitionInfo) {
        let mut current = self.lock_staging_partition_info();
        debug_assert!(current.is_none());
        *current = Some(info);
    }

    fn clear_staging_partition_info(&self) {
        *self.lock_staging_partition_info() = None;
    }

    fn lock_staging_partition_info(&self) -> MutexGuard<'_, Option<StagingPartitionInfo>> {
        self.staging_partition_info.lock().unwrap()
    }

    /// A grant predating a downgrade or staging entry, or received during catchup,
    /// cannot promote the region or end its wait.
    fn apply_leader_lease(&self, sent_at: Instant) -> LeaseOutcome {
        // A heartbeat sent before the export started says nothing about it.
        if self.end_split_export(|export| sent_at >= export.started_at) {
            info!(
                "Ended the abandoned split export of region {}",
                self.region_id
            );
        }
        // After the export check, a normal leader with no outstanding promotion can return.
        // Other grants must serialize with catchup demotion or a staging transition.
        if self.current_state() == RegionState::Leader(LeaderState::NORMAL)
            && !self.has_unconfirmed_catchup_promotion()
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
            applied: promotion.applied,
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

    /// Records a Leader lease for a heartbeat sent at `sent_at`. A StagingLeader lease also
    /// counts on a node whose writes require a lease. A direct promotion uses the current time.
    ///
    /// A heartbeat sent before the last catchup promotion cannot confirm it. Only the lease
    /// that ends a [wait](Self::awaits_leader_lease) returns its duration.
    fn record_leader_lease(&self, sent_at: Instant) -> Option<Duration> {
        let promoted_at = self.catchup_promoted_at.load(Ordering::Relaxed);
        if promoted_at == 0 || lease_nanos(sent_at) < promoted_at {
            return None;
        }
        self.end_leader_lease_wait(promoted_at)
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
    fn try_promote(&self, fence: &PromotionFence, by_catchup: bool) -> PromotionOutcome {
        if fence.reload_pending || fence.stopped {
            return PromotionOutcome {
                applied: false,
                replaced_state: None,
            };
        }
        if by_catchup {
            // Before the role, so a lease that finds the region writable compares with it.
            self.catchup_promoted_at
                .store(lease_nanos(Instant::now()).max(1), Ordering::Relaxed);
        }
        PromotionOutcome {
            applied: true,
            replaced_state: self.set_role(RegionRole::Leader),
        }
    }

    /// Returns the fence if the base of `export` can still complete.
    fn lock_for_split_base(
        &self,
        export: &Arc<SplitExport>,
    ) -> Result<MutexGuard<'_, PromotionFence>> {
        let fence = self.promotion_fence.lock().unwrap();
        ensure!(
            self.can_export_split_base(&fence)
                && fence.staging_session_id + 1 == export.staging_session_id
                && fence.is_current_split_export(export),
            RegionBusySnafu {
                region_id: self.region_id
            }
        );
        Ok(fence)
    }

    fn can_export_split_base(&self, fence: &PromotionFence) -> bool {
        !fence.stopped
            && self.current_state() == RegionState::Leader(LeaderState::NORMAL)
            && self.has_valid_leader_lease()
    }

    /// Ends the current split export if `matches`: compaction and checkpoints may run again.
    fn end_split_export(&self, matches: impl FnOnce(&Arc<SplitExport>) -> bool) -> bool {
        if !self.checkpoints_paused.load(Ordering::Acquire) {
            return false;
        }
        let mut fence = self.promotion_fence.lock().unwrap();
        let ended = fence.split_export.take_if(|(export, _)| matches(export));
        if ended.is_some() {
            self.checkpoints_paused.store(false, Ordering::Release);
        }
        drop(fence);
        ended.is_some()
    }
}

impl StagingCommitOutcome {
    /// Classifies the manifest result without consuming the error returned to the caller.
    pub(crate) fn from_result<T>(result: &Result<T>) -> Self {
        match result {
            Ok(_) => Self::Committed,
            Err(Error::ManifestVersionConflict { .. } | Error::RegionLeaseExpired { .. }) => {
                Self::MustBecomeFollower
            }
            Err(_) => Self::MayResumeStaging,
        }
    }

    fn resolve(self, downgrade_started: bool, lease_expired: bool) -> StagingCommitDecision {
        match self {
            Self::MustBecomeFollower => StagingCommitDecision::Finish(RegionState::Follower),
            _ if downgrade_started => {
                StagingCommitDecision::Finish(RegionState::Leader(LeaderState::DOWNGRADING))
            }
            _ if lease_expired => StagingCommitDecision::Finish(RegionState::Follower),
            Self::Committed => {
                StagingCommitDecision::Finish(RegionState::Leader(LeaderState::NORMAL))
            }
            Self::MayResumeStaging => StagingCommitDecision::Retry,
        }
    }
}

/// Only a retry retains both the partition information and the staged manifest.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum StagingCommitDecision {
    /// Keeps the staging session intact for another commit attempt.
    Retry,
    /// Ends the session and transitions to the supplied state.
    Finish(RegionState),
}

impl StagingCommitDecision {
    fn next_state(self) -> RegionState {
        match self {
            Self::Retry => RegionState::Leader(LeaderState::STAGING),
            Self::Finish(state) => state,
        }
    }
}

/// Result of a promotion attempt under the fence.
struct PromotionOutcome {
    /// Whether the promotion passed the fence, even if the role was unchanged.
    applied: bool,
    /// The state the promotion replaced, as [RegionStateControl::set_role] returns it.
    replaced_state: Option<RegionState>,
}

/// State of a region that a private split created and has not published yet.
#[derive(Debug)]
struct PrivateSplit {
    staging_session_id: u64,
    last_import: Option<SplitImport>,
}

#[derive(Debug)]
struct SplitImport {
    phase: SplitPhase,
    path: String,
}

/// Per-instance checks for Leader leases and catchup promotions.
#[derive(Debug)]
struct PromotionFence {
    /// When the region last began a downgrade. A promotion issued before it does not apply.
    ///
    /// It starts at creation time, so promotions issued before the region was opened or reopened
    /// do not apply. A context that replaces this one after a close or reopen is created after
    /// its last downgrade began. A reloaded one is created while this one is still registered, so
    /// it raises the time when it replaces this one.
    downgrade_started_at: Instant,
    /// A downgrade during EndingStaging takes effect once the manifest commit finishes.
    downgrade_during_commit: bool,
    /// When the region last began entering staging. A promotion issued before it does not apply:
    /// metasrv marks the route staging before it asks the region to enter staging, so a Leader
    /// lease from an earlier heartbeat may predate the staging route and would end staging.
    staging_started_at: Instant,
    /// Distinguishes staging sessions even when the clock has not advanced.
    /// [RegionStateControl::enter_staging_directly] increments it without moving the heartbeat fence.
    staging_session_id: u64,
    /// The split export in progress, with the guard that pauses compaction for it.
    split_export: Option<(Arc<SplitExport>, CompactionGuard)>,
    /// Set while the region is an unpublished target of a private split.
    private_split: Option<PrivateSplit>,
    /// Whether a reload must replace this instance.
    reload_pending: bool,
    /// Whether a catchup runs on this instance. Until it ends, a Leader lease does not promote
    /// the region: only the catchup's own promotion does.
    catching_up: bool,
    /// Set on close, drop or worker cleanup. Lease and catchup promotions check it
    /// without acquiring the manifest lock.
    stopped: bool,
    /// The candidate lease id of the catchup that last promoted the region;
    /// [RegionStateControl::begin_catchup] reads it only while the region awaits that promotion's
    /// Leader lease.
    promotion_candidate_lease_id: Option<u64>,
}

impl PromotionFence {
    fn is_current_split_export(&self, export: &Arc<SplitExport>) -> bool {
        self.split_export
            .as_ref()
            .is_some_and(|(current, _)| Arc::ptr_eq(current, export))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::{
        Error, ManifestVersionConflictSnafu, RegionLeaseExpiredSnafu, UnexpectedSnafu,
    };
    use crate::region::RegionOperation;

    #[rstest::rstest]
    #[case::edit(|state_control: &RegionStateControl| state_control.begin_edit(false), RegionOperation::Edit)]
    #[case::drop(RegionStateControl::begin_drop, RegionOperation::Drop)]
    fn test_edit_and_drop_restore_mode_unless_demoted(
        #[case] begin: fn(&RegionStateControl) -> Result<LeaderState>,
        #[case] operation: RegionOperation,
    ) {
        let state_control = normal_leader();
        for idle in [LeaderState::NORMAL, LeaderState::STAGING] {
            let source = RegionState::Leader(idle);
            state_control.store_state_for_test(source);
            let active = begin(&state_control).unwrap();
            assert_eq!(Some(idle), active.resume());
            assert_eq!(Some(operation), active.operation());
            assert_eq!(RegionState::Leader(active), state_control.current_state());

            assert!(matches!(
                begin(&state_control),
                Err(Error::RegionState { .. })
            ));
            assert_eq!(RegionState::Leader(active), state_control.current_state());
            state_control.finish_operation(active);
            assert_eq!(source, state_control.current_state());

            let active = begin(&state_control).unwrap();
            state_control.set_role(RegionRole::Follower);
            state_control.finish_operation(active);
            assert_eq!(RegionState::Follower, state_control.current_state());
            assert!(matches!(
                begin(&state_control),
                Err(Error::RegionState { .. })
            ));
        }
    }

    #[rstest::rstest]
    #[case::alter(RegionStateControl::begin_alter, LeaderState::ALTERING)]
    #[case::truncate(RegionStateControl::begin_truncate, LeaderState::TRUNCATING)]
    fn test_alter_and_truncate_require_normal_leader(
        #[case] begin: fn(&RegionStateControl) -> Result<()>,
        #[case] active: LeaderState,
    ) {
        let state_control = normal_leader();
        let normal = RegionState::Leader(LeaderState::NORMAL);
        let staging = RegionState::Leader(LeaderState::STAGING);

        state_control.store_state_for_test(staging);
        let err = begin(&state_control).unwrap_err();
        assert!(matches!(err, Error::RegionState { state, expect, .. }
            if state == staging && expect == normal));
        assert_eq!(staging, state_control.current_state());

        state_control.store_state_for_test(normal);
        begin(&state_control).unwrap();
        assert_eq!(RegionState::Leader(active), state_control.current_state());
        state_control.finish_operation(active);
        assert_eq!(normal, state_control.current_state());
    }

    #[test]
    fn test_set_role_returns_replaced_state() {
        let state_control = normal_leader();
        let follower = RegionState::Follower;
        let normal = RegionState::Leader(LeaderState::NORMAL);
        let staging = RegionState::Leader(LeaderState::STAGING);
        let downgrading = RegionState::Leader(LeaderState::DOWNGRADING);
        let altering = RegionState::Leader(LeaderState::ALTERING);

        for (initial, role, expected) in [
            (follower, RegionRole::Follower, follower),
            (follower, RegionRole::Leader, normal),
            (follower, RegionRole::DowngradingLeader, follower),
            (normal, RegionRole::Follower, follower),
            (normal, RegionRole::Leader, normal),
            (normal, RegionRole::StagingLeader, normal),
            (normal, RegionRole::DowngradingLeader, downgrading),
            (downgrading, RegionRole::Follower, follower),
            (downgrading, RegionRole::Leader, normal),
            (downgrading, RegionRole::DowngradingLeader, downgrading),
            (altering, RegionRole::Follower, follower),
            (staging, RegionRole::Follower, follower),
            (staging, RegionRole::Leader, normal),
        ] {
            state_control.store_state_for_test(initial);
            let replaced = state_control.set_role(role);
            assert_eq!(
                (initial != expected).then_some(initial),
                replaced,
                "{initial:?} -> {role:?}"
            );
            assert_eq!(
                expected,
                state_control.current_state(),
                "{initial:?} -> {role:?}"
            );
        }
    }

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
                .map(|(downgrade, expired)| outcome.resolve(downgrade, expired).next_state());
            assert_eq!(actual, expected, "{outcome:?}");
        }
    }

    #[test]
    fn test_follower_clears_staging_partition_info() {
        let state_control = normal_leader();
        let staged_edit = RegionState::Leader(LeaderState::EDITING_IN_STAGING);
        assert!(staged_edit.in_staging_session());
        for state in [
            staged_edit,
            RegionState::Leader(LeaderState::ENTERING_STAGING),
        ] {
            state_control.store_state_for_test(state);
            state_control.set_staging_partition_info(
                StagingPartitionInfo::from_partition_directive(
                    StagingPartitionDirective::RejectAllWrites,
                ),
            );
            state_control.set_role(RegionRole::Follower);
            assert_eq!(
                state_control.current_state(),
                RegionState::Follower,
                "{state:?}"
            );
            assert!(
                state_control.staging_partition_info().is_none(),
                "{state:?}"
            );
        }
    }

    #[test]
    fn test_ending_staging_holds_role_changes() {
        let region_id = RegionId::new(1024, 0);
        let lease = Arc::new(NodeLease::default());
        let state_control = RegionStateControl::new(
            region_id,
            RegionState::Follower,
            lease.clone(),
            Default::default(),
        );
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
            state_control.store_state_for_test(staging);
            if state_control.staging_partition_info().is_none() {
                state_control.set_staging_partition_info(
                    StagingPartitionInfo::from_partition_directive(
                        StagingPartitionDirective::RejectAllWrites,
                    ),
                );
            }
            state_control.begin_staging_commit().unwrap();
            during();
            assert_eq!(
                state_control.current_state(),
                RegionState::Leader(LeaderState::ENDING_STAGING)
            );
            let decision =
                state_control.finish_staging_commit(StagingCommitOutcome::from_result(result));
            let state = state_control.current_state();
            assert_eq!(decision == StagingCommitDecision::Retry, state == staging);
            // Only a return to staging keeps the partition info for the retry.
            assert_eq!(
                state_control.staging_partition_info().is_some(),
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
                state_control.set_role(role);
            }
        };

        assert_eq!(end(&unknown, &set_roles), staging);
        assert_eq!(
            end(&committed, &|| state_control.begin_downgrade()),
            RegionState::Leader(LeaderState::DOWNGRADING)
        );
        assert_eq!(
            end(&committed, &|| {}),
            RegionState::Leader(LeaderState::NORMAL)
        );
        assert_eq!(end(&conflict, &|| {}), RegionState::Follower);
        let expired: Result<()> = RegionLeaseExpiredSnafu { region_id }.fail();
        assert_eq!(
            end(&expired, &|| state_control.begin_downgrade()),
            RegionState::Follower
        );
        // The Leader lease expired while the commit ran; no deadline counts as expired.
        lease.enable();
        assert_eq!(end(&committed, &|| {}), RegionState::Follower);
        assert_eq!(end(&unknown, &|| {}), RegionState::Follower);
    }

    fn normal_leader() -> RegionStateControl {
        RegionStateControl::new(
            RegionId::new(1024, 0),
            RegionState::Leader(LeaderState::NORMAL),
            Arc::new(NodeLease::default()),
            Default::default(),
        )
    }

    #[test]
    fn test_normal_leader_fast_path_skips_promotion_fence() {
        let state_control = Arc::new(normal_leader());
        let _promotion_fence = state_control.promotion_fence.lock().unwrap();
        let (tx, rx) = std::sync::mpsc::channel();
        let lease_recipient = state_control.clone();
        std::thread::spawn(move || {
            let sent_at = Instant::now();
            tx.send(lease_recipient.apply_leader_lease(sent_at).applied)
                .unwrap();
        });
        assert!(rx.recv_timeout(Duration::from_secs(10)).unwrap());
    }

    /// Makes the test region a writable leader that awaits its Leader lease.
    fn start_leader_lease_wait(state_control: &RegionStateControl) {
        state_control.set_role(RegionRole::Follower);
        state_control.start_leader_lease_wait_for_test(None);
        assert!(state_control.current_state().is_normal_or_staging());
        assert!(state_control.awaits_leader_lease());
    }

    /// Runs `f` on another thread while this thread holds the fence lock, checks that `f` waits
    /// for the lock, then runs `under_lock` before it releases the lock and returns what `f` returns.
    fn run_blocked_on_fence<T: Send + 'static>(
        state_control: &Arc<RegionStateControl>,
        f: impl FnOnce(&RegionStateControl) -> T + Send + 'static,
        under_lock: impl FnOnce(&mut PromotionFence),
    ) -> T {
        let mut fence = state_control.promotion_fence.lock().unwrap();
        let (ready_tx, ready_rx) = std::sync::mpsc::channel();
        let (tx, rx) = std::sync::mpsc::channel();
        let blocked = state_control.clone();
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
        let state_control = Arc::new(normal_leader());
        start_leader_lease_wait(&state_control);
        let sent_at = Instant::now();
        let outcome = run_blocked_on_fence(
            &state_control,
            move |state_control| state_control.apply_leader_lease(sent_at),
            // What a catchup does under the lock.
            |fence| {
                fence.catching_up = true;
                state_control.set_role(RegionRole::Follower);
            },
        );
        assert!(!outcome.applied);
        assert!(outcome.wait_duration.is_none());
        assert!(state_control.awaits_leader_lease());
    }

    /// A candidate lease reads the wait for a Leader lease under the fence lock, so it does not
    /// demote a region that a catchup promotes meanwhile.
    #[test]
    fn test_candidate_demotion_sees_catchup_promotion_under_fence() {
        let state_control = Arc::new(normal_leader());
        state_control.node_lease.enable();
        // A writable leader, so a demotion that misses the fence returns Some and fails below.
        assert!(state_control.current_state().is_normal_or_staging());
        assert!(!state_control.awaits_leader_lease());
        let replaced_state = run_blocked_on_fence(
            &state_control,
            RegionStateControl::demote_candidate,
            // What a catchup's promotion does under the lock.
            |fence| assert!(state_control.try_promote(fence, true).applied),
        );
        assert_eq!(None, replaced_state);
        assert!(state_control.awaits_leader_lease());
        assert_eq!(
            state_control.current_state(),
            RegionState::Leader(LeaderState::NORMAL)
        );
    }

    /// The readiness of an upgrade reads the role and the wait for a Leader lease under the fence
    /// lock, so it sees a change of both made under that lock as a whole.
    #[test]
    fn test_confirmed_leader_read_waits_for_fence_lock() {
        let state_control = Arc::new(normal_leader());
        start_leader_lease_wait(&state_control);
        // A lease ends the wait under the lock; a read made before it would answer false.
        let confirmed = run_blocked_on_fence(
            &state_control,
            RegionStateControl::is_confirmed_leader,
            |_| {
                state_control
                    .catchup_promoted_at
                    .store(0, Ordering::Relaxed)
            },
        );
        assert!(confirmed);
    }

    #[test]
    fn test_awaiting_leader_lease_requires_verification() {
        let state_control = normal_leader();
        state_control.node_lease.enable();
        state_control
            .leader_deadline
            .extend(Instant::now() + Duration::from_secs(60));
        assert!(!state_control.must_verify_commit());

        state_control.set_role(RegionRole::Follower);
        assert!(state_control.promote_after_catchup(None));
        assert!(state_control.must_verify_commit());

        std::thread::sleep(Duration::from_millis(1));
        state_control.record_leader_lease(Instant::now());
        assert!(!state_control.must_verify_commit());
    }

    #[test]
    fn test_earlier_heartbeat_cannot_confirm_catchup_promotion() {
        let state_control = normal_leader();
        let sent_before = Instant::now();
        state_control.set_role(RegionRole::Follower);
        std::thread::sleep(Duration::from_millis(1));
        assert!(state_control.promote_after_catchup(None));

        assert!(state_control.apply_leader_lease(sent_before).applied);
        assert!(state_control.has_unconfirmed_catchup_promotion());
        // This node requires confirmation for tail replay only.
        assert!(!state_control.awaits_leader_lease());
        assert!(state_control.is_confirmed_leader());
        let sent_after = Instant::now();
        assert!(state_control.apply_leader_lease(sent_after).applied);
        assert!(!state_control.has_unconfirmed_catchup_promotion());
    }

    /// Of the leases that apply together, only the one that ends the wait reports it.
    #[test]
    fn test_lease_wait_duration_is_reported_once() {
        let state_control = normal_leader();
        state_control.start_leader_lease_wait_for_test(None);
        // Two leases that read the same wait before either ends it.
        let promoted_at = state_control.catchup_promoted_at.load(Ordering::Relaxed);

        assert!(state_control.end_leader_lease_wait(promoted_at).is_some());
        assert!(state_control.end_leader_lease_wait(promoted_at).is_none());
        assert!(!state_control.awaits_leader_lease());
        // A lease that reads the wait after it ended.
        assert!(state_control.record_leader_lease(Instant::now()).is_none());
    }
}
