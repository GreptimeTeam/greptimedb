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

//! A single atomic snapshot for role transitions, operation completion and write admission.

use crossbeam_utils::atomic::AtomicCell;
use store_api::region_engine::RegionRole;
use store_api::storage::RegionId;

use crate::error::{
    Error, FlushableRegionStateSnafu, RegionBusySnafu, RegionStateSnafu, Result,
    UpdateManifestSnafu,
};
use crate::region::{TailPublication, TailPublicationStale};

/// The observed or expected region state reported in [crate::error::Error].
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum RegionState {
    /// The region is a follower.
    Follower,
    /// The region is a leader, which may be busy or stepping down.
    Leader(LeaderState),
}

// Errors and region information use the same state labels.
impl std::fmt::Debug for RegionState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// The mode an idle leader occupies or a temporary operation returns to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LeaderMode {
    Normal,
    Staging,
    Downgrading,
}

/// Exclusive operations. Flush and compaction have their own schedulers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RegionOperation {
    Edit,
    Drop,
    Alter,
    Truncate,
    EnterStaging,
    EndStaging,
}

/// The leader state carried by [RegionState::Leader].
///
/// A leader retains its mode while a worker operation is in progress.
/// Diagnostics show the active operation, or the mode when the leader is idle.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct LeaderState {
    mode: LeaderMode,
    operation: Option<RegionOperation>,
}

impl std::fmt::Debug for LeaderState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let (label, _) = self.labels();
        f.write_str(label)
    }
}

impl LeaderState {
    pub(crate) const NORMAL: Self = Self::idle(LeaderMode::Normal);
    pub(crate) const STAGING: Self = Self::idle(LeaderMode::Staging);
    pub(crate) const DOWNGRADING: Self = Self::idle(LeaderMode::Downgrading);

    pub(crate) const EDITING: Self = Self::NORMAL.with_operation(RegionOperation::Edit);
    pub(crate) const EDITING_IN_STAGING: Self = Self::STAGING.with_operation(RegionOperation::Edit);
    pub(crate) const DROPPING: Self = Self::NORMAL.with_operation(RegionOperation::Drop);
    pub(crate) const DROPPING_IN_STAGING: Self =
        Self::STAGING.with_operation(RegionOperation::Drop);
    pub(crate) const ALTERING: Self = Self::NORMAL.with_operation(RegionOperation::Alter);
    pub(crate) const TRUNCATING: Self = Self::NORMAL.with_operation(RegionOperation::Truncate);
    pub(crate) const ENTERING_STAGING: Self =
        Self::NORMAL.with_operation(RegionOperation::EnterStaging);
    pub(crate) const ENDING_STAGING: Self =
        Self::STAGING.with_operation(RegionOperation::EndStaging);

    /// Returns the underlying leader mode.
    fn mode(self) -> LeaderMode {
        self.mode
    }

    /// Checks whether the edit began in staging mode.
    pub(crate) fn is_staged_edit(self) -> bool {
        self == Self::EDITING_IN_STAGING
    }

    /// Returns the exclusive worker operation, if present.
    pub(crate) fn operation(self) -> Option<RegionOperation> {
        self.operation
    }

    /// Preloading stops when the region is leaving or its files are being retired.
    pub(crate) fn can_preload(self) -> bool {
        self.mode() != LeaderMode::Downgrading
            && !matches!(
                self.operation(),
                Some(RegionOperation::Drop | RegionOperation::Truncate)
            )
    }

    /// Only temporary operations resume the mode they started in.
    /// Staging transitions have their own completion rules.
    pub(crate) fn resume(self) -> Option<Self> {
        match self.operation()? {
            RegionOperation::Edit
            | RegionOperation::Drop
            | RegionOperation::Alter
            | RegionOperation::Truncate => Some(Self::idle(self.mode)),
            RegionOperation::EnterStaging | RegionOperation::EndStaging => None,
        }
    }

    const fn idle(mode: LeaderMode) -> Self {
        Self {
            mode,
            operation: None,
        }
    }

    const fn with_operation(self, operation: RegionOperation) -> Self {
        Self {
            operation: Some(operation),
            ..self
        }
    }

    /// Returns the diagnostic labels for the leader alone and for [RegionState::Leader].
    fn labels(self) -> (&'static str, &'static str) {
        match self.operation() {
            Some(RegionOperation::EnterStaging) => ("EnteringStaging", "Leader(EnteringStaging)"),
            Some(RegionOperation::EndStaging) => ("EndingStaging", "Leader(EndingStaging)"),
            Some(RegionOperation::Alter) => ("Altering", "Leader(Altering)"),
            Some(RegionOperation::Drop) => ("Dropping", "Leader(Dropping)"),
            Some(RegionOperation::Truncate) => ("Truncating", "Leader(Truncating)"),
            Some(RegionOperation::Edit) => ("Editing", "Leader(Editing)"),
            None => match self.mode() {
                LeaderMode::Normal => ("Writable", "Leader(Writable)"),
                LeaderMode::Staging => ("Staging", "Leader(Staging)"),
                LeaderMode::Downgrading => ("Downgrading", "Leader(Downgrading)"),
            },
        }
    }
}

/// How the worker handles a row or bulk write in a given [RegionState].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum WriteAdmission {
    /// Proceeds to the lease, staging directive and partition checks.
    Proceed,
    /// Identifies the operation blocking the write.
    Stall(RegionOperation),
    Reject,
}

/// Operations submitted to a region, including work that does not change its state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RegionAction {
    Edit,
    Alter,
    Truncate,
    Drop,
    Compact,
    EnterStaging,
    ApplyStaging,
    Flush,
    BuildIndex,
    Copy,
    Remap,
    SplitBase,
    SplitDelta,
    DiscardTails,
    BackgroundFlush,
    BackgroundIndex,
    SeriesIndex,
}

/// Only the worker can retain a request and arrange its wakeup.
#[derive(Debug)]
pub(crate) enum Admission {
    Proceed,
    Enqueue,
    Reject(Error),
}

/// The state required under the manifest write lock.
#[derive(Debug, Clone, Copy)]
pub(crate) enum Publication {
    Operation(LeaderState),
    Flush,
    Index,
}

impl RegionState {
    /// Returns whether this snapshot represents a follower.
    pub(crate) fn is_follower(self) -> bool {
        self == Self::Follower
    }

    /// Returns whether the region is an idle leader outside staging and downgrade.
    pub(crate) fn is_normal(self) -> bool {
        self == Self::Leader(LeaderState::NORMAL)
    }

    /// Preserves the historical region-info flag and the idle leader role transitions.
    pub(crate) fn is_normal_or_staging(self) -> bool {
        matches!(
            self,
            Self::Leader(LeaderState::NORMAL | LeaderState::STAGING)
        )
    }

    /// Classifies a request against one snapshot. Queue order, lease validity and
    /// request-specific prerequisites are checked separately by the worker.
    pub(crate) fn admission(self, region_id: RegionId, action: RegionAction) -> Admission {
        let normal = self.is_normal();
        let allowed = match action {
            RegionAction::Copy | RegionAction::DiscardTails | RegionAction::SplitBase => normal,
            RegionAction::SplitDelta => self == Self::Leader(LeaderState::STAGING),
            // Remap reads the committed manifest, even during a staged edit.
            RegionAction::Remap => {
                self.is_staged_edit() || self == Self::Leader(LeaderState::STAGING)
            }
            RegionAction::BackgroundIndex if self == Self::Leader(LeaderState::ALTERING) => {
                return Admission::Enqueue;
            }
            RegionAction::SeriesIndex
            | RegionAction::BackgroundFlush
            | RegionAction::BackgroundIndex => self.is_normal_or_editing(),
            RegionAction::Edit => {
                if matches!(
                    self.operation(),
                    Some(RegionOperation::Edit | RegionOperation::Alter)
                ) {
                    return Admission::Enqueue;
                }
                if !self.is_normal_or_staging() {
                    return Admission::Reject(RegionBusySnafu { region_id }.build());
                }
                true
            }
            _ if self.blocks_ddl()
                && (action == RegionAction::Drop
                    || self.operation() != Some(RegionOperation::EndStaging)) =>
            {
                return Admission::Enqueue;
            }
            RegionAction::Alter | RegionAction::Truncate => normal,
            RegionAction::Flush => {
                if !self.is_flushable() {
                    return Admission::Reject(
                        FlushableRegionStateSnafu {
                            region_id,
                            state: self,
                        }
                        .build(),
                    );
                }
                true
            }
            RegionAction::Drop
            | RegionAction::Compact
            | RegionAction::EnterStaging
            | RegionAction::ApplyStaging
            | RegionAction::BuildIndex => self.is_normal_or_staging(),
        };
        if allowed {
            Admission::Proceed
        } else {
            let expect = if matches!(action, RegionAction::Remap | RegionAction::SplitDelta) {
                LeaderState::STAGING
            } else {
                LeaderState::NORMAL
            };
            Admission::Reject(
                RegionStateSnafu {
                    region_id,
                    state: self,
                    expect: Self::Leader(expect),
                }
                .build(),
            )
        }
    }

    /// Checks the region state under the manifest lock before validating publication inputs.
    pub(crate) fn validate_publication(
        self,
        region_id: RegionId,
        publication: Publication,
    ) -> Result<()> {
        let allowed = match publication {
            Publication::Operation(LeaderState::DOWNGRADING) => {
                let expect = Self::Leader(LeaderState::DOWNGRADING);
                if self != expect {
                    return RegionStateSnafu {
                        region_id,
                        state: self,
                        expect,
                    }
                    .fail();
                }
                true
            }
            Publication::Operation(expected) => {
                self == Self::Leader(expected) || self == Self::Leader(LeaderState::DOWNGRADING)
            }
            // An ordinary edit neither changes the schema nor retires frozen memtables.
            // Index publication also checks the source file and schema generation.
            Publication::Flush | Publication::Index => {
                self.is_normal_or_editing() || self == Self::Leader(LeaderState::DOWNGRADING)
            }
        };
        if !allowed {
            return UpdateManifestSnafu {
                region_id,
                state: self,
            }
            .fail();
        }
        Ok(())
    }

    /// Returns the exclusive worker operation, if present.
    pub(crate) fn operation(self) -> Option<RegionOperation> {
        self.into_leader_state().and_then(LeaderState::operation)
    }

    /// Returns whether DDL must wait for the current operation.
    pub(crate) fn blocks_ddl(self) -> bool {
        matches!(
            self.operation(),
            Some(
                RegionOperation::Edit
                    | RegionOperation::Alter
                    | RegionOperation::EnterStaging
                    | RegionOperation::Truncate
                    | RegionOperation::EndStaging
            )
        )
    }

    /// Returns whether the region should abort index building.
    pub(crate) fn should_abort_index(self) -> bool {
        self.in_staging_session()
            || matches!(
                self,
                Self::Follower | Self::Leader(LeaderState::DOWNGRADING)
            )
            || matches!(
                self.operation(),
                Some(RegionOperation::Drop | RegionOperation::Truncate)
            )
    }

    /// Classifies writes before request-specific checks.
    pub(crate) fn write_admission(self) -> WriteAdmission {
        let Self::Leader(leader) = self else {
            return WriteAdmission::Reject;
        };
        match leader.operation() {
            Some(
                operation @ (RegionOperation::Edit
                | RegionOperation::Alter
                | RegionOperation::EnterStaging
                | RegionOperation::EndStaging),
            ) => WriteAdmission::Stall(operation),
            Some(RegionOperation::Drop | RegionOperation::Truncate) => WriteAdmission::Reject,
            None => match leader.mode() {
                LeaderMode::Normal | LeaderMode::Staging => WriteAdmission::Proceed,
                LeaderMode::Downgrading => WriteAdmission::Reject,
            },
        }
    }

    /// A staged edit belongs to the session but does not expose the staging role.
    pub(crate) fn is_staging_or_ending(self) -> bool {
        matches!(
            self,
            Self::Leader(LeaderState::STAGING | LeaderState::ENDING_STAGING)
        )
    }

    /// Heartbeats and engine consumers historically see a regular leader
    /// during an edit or drop, including one started in staging.
    pub(crate) fn reported_role(self) -> RegionRole {
        match self {
            Self::Follower => RegionRole::Follower,
            _ if self.is_staging_or_ending() => RegionRole::StagingLeader,
            Self::Leader(LeaderState::DOWNGRADING) => RegionRole::DowngradingLeader,
            Self::Leader(_) => RegionRole::Leader,
        }
    }

    /// Returns true while staging, editing staged data, or ending staging.
    pub(crate) fn in_staging_session(self) -> bool {
        self.is_staging_or_ending() || self.is_staged_edit()
    }

    /// Returns whether an edit belongs to the staging session.
    pub(crate) fn is_staged_edit(self) -> bool {
        self.into_leader_state()
            .is_some_and(LeaderState::is_staged_edit)
    }

    /// Ordinary edits keep the committed schema and frozen memtables valid.
    pub(crate) fn is_normal_or_editing(self) -> bool {
        matches!(
            self,
            Self::Leader(LeaderState::NORMAL | LeaderState::EDITING)
        )
    }

    /// Allows local compaction to publish against the committed manifest.
    pub(crate) fn can_publish_compaction(self) -> bool {
        matches!(
            self,
            Self::Leader(LeaderState::NORMAL | LeaderState::DOWNGRADING)
        ) || self.operation() == Some(RegionOperation::Edit)
    }

    /// Remote publication revalidates the captured schema and inputs under the manifest lock.
    pub(crate) fn can_publish_remote_compaction(self) -> bool {
        self.can_publish_compaction() || self == Self::Leader(LeaderState::ALTERING)
    }

    /// A region with pending tails cannot enter staging.
    pub(crate) fn can_replay_tails(self) -> bool {
        self.is_normal()
            || matches!(
                self.operation(),
                Some(RegionOperation::Alter | RegionOperation::Edit)
            )
    }

    /// Replay may run during Alter or Edit, but publication must wait for their completion.
    pub(crate) fn tail_publication_blocker(self) -> Option<TailPublication> {
        if self.is_normal() {
            None
        } else if self.can_replay_tails() {
            Some(TailPublication::Busy)
        } else {
            Some(TailPublication::Stale(TailPublicationStale::State(self)))
        }
    }

    /// Returns the leader state, or [None] for a follower.
    pub(crate) fn into_leader_state(self) -> Option<LeaderState> {
        match self {
            Self::Leader(leader) => Some(leader),
            Self::Follower => None,
        }
    }

    /// Returns whether a leader has no exclusive operation in progress.
    pub(crate) fn is_flushable(self) -> bool {
        matches!(self, Self::Leader(leader) if leader.operation().is_none())
    }

    /// Preserves the state labels used in diagnostics.
    pub(crate) fn as_str(&self) -> &'static str {
        match self {
            Self::Follower => "Follower",
            Self::Leader(leader) => {
                let (_, label) = leader.labels();
                label
            }
        }
    }
}

/// Stores the complete [RegionState] in one lock-free [AtomicCell].
pub(crate) struct AtomicRegionState(AtomicCell<Snapshot>);

impl std::fmt::Debug for AtomicRegionState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.load().fmt(f)
    }
}

impl AtomicRegionState {
    /// Creates a cell with the supplied initial state.
    pub(crate) fn new(state: RegionState) -> Self {
        Self(AtomicCell::new(state.into()))
    }

    /// Reads the mode and operation together.
    pub(crate) fn load(&self) -> RegionState {
        self.0.load().state()
    }

    /// Replaces the entire state.
    pub(crate) fn store(&self, state: RegionState) {
        self.0.store(state.into());
    }

    /// Replaces the state only if the mode and operation still match.
    pub(crate) fn compare_exchange(
        &self,
        expected: RegionState,
        next: RegionState,
    ) -> Result<RegionState, RegionState> {
        self.0
            .compare_exchange(expected.into(), next.into())
            .map(Snapshot::state)
            .map_err(Snapshot::state)
    }

    /// Retries the transition against the latest state after a concurrent change.
    pub(crate) fn fetch_update(
        &self,
        mut update: impl FnMut(RegionState) -> Option<RegionState>,
    ) -> Result<RegionState, RegionState> {
        self.0
            .fetch_update(|snapshot| update(snapshot.state()).map(Snapshot::from))
            .map(Snapshot::state)
            .map_err(Snapshot::state)
    }
}

/// Result of applying a role notification to the current [RegionState].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RoleTransition {
    To(RegionState),
    /// The region already has the role, or the operation in progress keeps it.
    Keep,
    /// The state cannot take the role. The caller logs a warning.
    Refuse,
}

/// The role transition table of [super::RegionStateControl::set_role].
/// A role notification cannot enter staging. EndStaging owns the decision
/// until the commit result, lease and any concurrent downgrade are known.
pub(crate) fn next_state(current: RegionState, role: RegionRole) -> RoleTransition {
    match role {
        RegionRole::Follower => match current {
            RegionState::Follower => RoleTransition::Keep,
            RegionState::Leader(LeaderState::ENDING_STAGING) => RoleTransition::Refuse,
            RegionState::Leader(_) => RoleTransition::To(RegionState::Follower),
        },
        RegionRole::Leader => match current {
            RegionState::Follower
            | RegionState::Leader(LeaderState::STAGING | LeaderState::DOWNGRADING) => {
                RoleTransition::To(RegionState::Leader(LeaderState::NORMAL))
            }
            RegionState::Leader(_) => RoleTransition::Keep,
        },
        RegionRole::DowngradingLeader => match current {
            RegionState::Leader(LeaderState::NORMAL | LeaderState::STAGING) => {
                RoleTransition::To(RegionState::Leader(LeaderState::DOWNGRADING))
            }
            RegionState::Leader(LeaderState::DOWNGRADING) => RoleTransition::Keep,
            RegionState::Follower | RegionState::Leader(_) => RoleTransition::Refuse,
        },
        RegionRole::StagingLeader => RoleTransition::Keep,
    }
}

/// Both bytes are initialized even for a follower. Two-byte alignment lets
/// [AtomicCell] use a single atomic load or compare-exchange for the pair.
#[repr(align(2))]
#[derive(Clone, Copy, PartialEq, Eq)]
struct Snapshot {
    mode: Option<LeaderMode>,
    operation: Option<RegionOperation>,
}

impl From<RegionState> for Snapshot {
    fn from(state: RegionState) -> Self {
        Self {
            mode: state.into_leader_state().map(LeaderState::mode),
            operation: state.operation(),
        }
    }
}

impl Snapshot {
    fn state(self) -> RegionState {
        match self.mode {
            None => RegionState::Follower,
            Some(mode) => RegionState::Leader(LeaderState {
                mode,
                operation: self.operation,
            }),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_split_export_requires_idle_leader() {
        let id = RegionId::new(1, 1);
        for (action, expected) in [
            (RegionAction::SplitBase, LeaderState::NORMAL),
            (RegionAction::SplitDelta, LeaderState::STAGING),
        ] {
            for state in [
                LeaderState::NORMAL,
                LeaderState::STAGING,
                LeaderState::EDITING,
                LeaderState::EDITING_IN_STAGING,
            ] {
                let admission = RegionState::Leader(state).admission(id, action);
                if state == expected {
                    assert!(matches!(admission, Admission::Proceed));
                } else {
                    assert!(matches!(
                        admission,
                        Admission::Reject(Error::RegionState { expect, .. })
                            if expect == RegionState::Leader(expected)
                    ));
                }
            }
        }
    }

    #[test]
    fn test_admission_and_publication_during_edit() {
        let id = RegionId::new(1, 1);
        let editing = RegionState::Leader(LeaderState::EDITING);
        for action in [
            RegionAction::Edit,
            RegionAction::Alter,
            RegionAction::BuildIndex,
            RegionAction::Flush,
            RegionAction::Drop,
        ] {
            assert!(
                matches!(editing.admission(id, action), Admission::Enqueue),
                "{action:?}"
            );
        }
        for action in [
            RegionAction::BackgroundFlush,
            RegionAction::BackgroundIndex,
            RegionAction::SeriesIndex,
        ] {
            assert!(
                matches!(editing.admission(id, action), Admission::Proceed),
                "{action:?}"
            );
        }
        for state in [
            RegionState::Follower,
            RegionState::Leader(LeaderState::STAGING),
            RegionState::Leader(LeaderState::EDITING_IN_STAGING),
            RegionState::Leader(LeaderState::ENDING_STAGING),
        ] {
            assert!(matches!(
                state.admission(id, RegionAction::BackgroundFlush),
                Admission::Reject(Error::RegionState { .. })
            ));
            for publication in [Publication::Flush, Publication::Index] {
                editing.validate_publication(id, publication).unwrap();
                assert!(matches!(
                    state.validate_publication(id, publication),
                    Err(Error::UpdateManifest { .. })
                ));
            }
        }
        assert!(
            editing
                .validate_publication(id, Publication::Operation(LeaderState::DOWNGRADING))
                .is_err()
        );
    }

    #[test]
    fn test_downgrading_leader_can_flush_but_cannot_accept_edits() {
        let state = RegionState::Leader(LeaderState::DOWNGRADING);
        assert!(state.is_flushable());
        assert!(!state.is_normal_or_staging());
        assert!(matches!(
            state.admission(RegionId::new(1, 1), RegionAction::Edit),
            Admission::Reject(Error::RegionBusy { .. })
        ));
    }

    #[test]
    fn test_role_transition_table() {
        let keep = RoleTransition::Keep;
        let refuse = RoleTransition::Refuse;

        let leader = RegionState::Leader;
        let follower = RoleTransition::To(RegionState::Follower);
        let writable = RoleTransition::To(leader(LeaderState::NORMAL));
        let downgrading = RoleTransition::To(leader(LeaderState::DOWNGRADING));
        let roles = [
            RegionRole::Follower,
            RegionRole::Leader,
            RegionRole::StagingLeader,
            RegionRole::DowngradingLeader,
        ];
        // Expected transitions per state, in the order of `roles`.
        let table = [
            (RegionState::Follower, [keep, writable, keep, refuse]),
            (
                leader(LeaderState::NORMAL),
                [follower, keep, keep, downgrading],
            ),
            (
                leader(LeaderState::STAGING),
                [follower, writable, keep, downgrading],
            ),
            (
                leader(LeaderState::ENTERING_STAGING),
                [follower, keep, keep, refuse],
            ),
            (
                leader(LeaderState::ENDING_STAGING),
                [refuse, keep, keep, refuse],
            ),
            (
                leader(LeaderState::ALTERING),
                [follower, keep, keep, refuse],
            ),
            (
                leader(LeaderState::DROPPING),
                [follower, keep, keep, refuse],
            ),
            (
                leader(LeaderState::DROPPING_IN_STAGING),
                [follower, keep, keep, refuse],
            ),
            (
                leader(LeaderState::TRUNCATING),
                [follower, keep, keep, refuse],
            ),
            (leader(LeaderState::EDITING), [follower, keep, keep, refuse]),
            (
                leader(LeaderState::EDITING_IN_STAGING),
                [follower, keep, keep, refuse],
            ),
            (
                leader(LeaderState::DOWNGRADING),
                [follower, writable, keep, keep],
            ),
        ];
        for (current, expected) in table {
            for (role, expected) in roles.into_iter().zip(expected) {
                assert_eq!(next_state(current, role), expected, "{current:?} -> {role}");
            }
        }
    }

    #[test]
    fn test_region_state_lock_free() {
        assert!(AtomicCell::<Snapshot>::is_lock_free());
        assert_eq!(size_of::<Snapshot>(), 2);
    }

    #[test]
    fn test_write_admission_and_reported_role() {
        let cases = [
            (
                LeaderState::NORMAL,
                WriteAdmission::Proceed,
                RegionRole::Leader,
            ),
            (
                LeaderState::STAGING,
                WriteAdmission::Proceed,
                RegionRole::StagingLeader,
            ),
            (
                LeaderState::DOWNGRADING,
                WriteAdmission::Reject,
                RegionRole::DowngradingLeader,
            ),
            (
                LeaderState::ENTERING_STAGING,
                WriteAdmission::Stall(RegionOperation::EnterStaging),
                RegionRole::Leader,
            ),
            (
                LeaderState::ENDING_STAGING,
                WriteAdmission::Stall(RegionOperation::EndStaging),
                RegionRole::StagingLeader,
            ),
            (
                LeaderState::ALTERING,
                WriteAdmission::Stall(RegionOperation::Alter),
                RegionRole::Leader,
            ),
            (
                LeaderState::TRUNCATING,
                WriteAdmission::Reject,
                RegionRole::Leader,
            ),
            (
                LeaderState::EDITING,
                WriteAdmission::Stall(RegionOperation::Edit),
                RegionRole::Leader,
            ),
            (
                LeaderState::EDITING_IN_STAGING,
                WriteAdmission::Stall(RegionOperation::Edit),
                RegionRole::Leader,
            ),
            (
                LeaderState::DROPPING,
                WriteAdmission::Reject,
                RegionRole::Leader,
            ),
            (
                LeaderState::DROPPING_IN_STAGING,
                WriteAdmission::Reject,
                RegionRole::Leader,
            ),
        ];
        for (leader, admission, role) in cases {
            let state = RegionState::Leader(leader);
            assert_eq!(state, AtomicRegionState::new(state).load());
            assert_eq!(admission, state.write_admission(), "{leader:?}");
            assert_eq!(role, state.reported_role(), "{leader:?}");
        }
        assert_eq!(
            WriteAdmission::Reject,
            RegionState::Follower.write_admission()
        );
        assert_eq!(RegionRole::Follower, RegionState::Follower.reported_role());
    }
}
