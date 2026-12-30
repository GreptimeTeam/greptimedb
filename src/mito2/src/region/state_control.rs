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

use std::sync::{Mutex, MutexGuard};

use common_telemetry::{info, warn};
use store_api::region_engine::RegionRole;
use store_api::region_request::StagingPartitionDirective;
use store_api::storage::RegionId;

use crate::error::{RegionStateSnafu, Result};
use crate::region::state::{self, AtomicRegionState, RoleTransition};
use crate::region::{LeaderState, RegionState, StagingPartitionInfo};

/// Owns the role, active operation and staging directive of one open region.
#[derive(Debug)]
pub(crate) struct RegionStateControl {
    region_id: RegionId,
    /// Role, leader mode and active operation, sampled together before a manifest update.
    state: AtomicRegionState,
    /// Staged partition information. The committed metadata remains unchanged during staging.
    staging_partition_info: Mutex<Option<StagingPartitionInfo>>,
}

impl RegionStateControl {
    /// Initializes the state of a newly opened region.
    pub(crate) fn new(region_id: RegionId, state: RegionState) -> Self {
        Self {
            region_id,
            state: AtomicRegionState::new(state),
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

    pub(super) fn finish_staging_commit(&self, next_state: RegionState) {
        // Role changes leave a region that is ending staging alone.
        self.state.store(next_state);
        if next_state != RegionState::Leader(LeaderState::STAGING) {
            self.clear_staging_partition_info();
        }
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

    /// Writes a role state directly for tests, bypassing the CAS transition table.
    #[cfg(test)]
    pub(crate) fn store_state_for_test(&self, state: RegionState) {
        self.state.store(state);
    }

    pub(super) fn compare_exchange_state(
        &self,
        expect: LeaderState,
        state: RegionState,
    ) -> Result<()> {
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
    pub(super) fn set_staging_partition_info(&self, info: StagingPartitionInfo) {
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
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::Error;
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
            assert_eq!(idle.mode(), active.mode());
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

    fn normal_leader() -> RegionStateControl {
        RegionStateControl::new(
            RegionId::new(1024, 0),
            RegionState::Leader(LeaderState::NORMAL),
        )
    }
}
