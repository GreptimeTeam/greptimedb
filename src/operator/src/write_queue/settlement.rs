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

/// The terminal outcome of a queued region request.
///
/// A record has one settlement: once recorded, it is what every waiter
/// observes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FinalSettlement {
    /// A replay attempt was confirmed applied by the server.
    ///
    /// This is evidence that the write was applied, not proof of exactly-once:
    /// an earlier attempt may also have reached the server.
    Applied,
    /// At least one attempt may have reached the server without a resolved
    /// outcome, so whether the write was applied is unknown.
    ///
    /// This does not mean the write definitely failed. It takes precedence
    /// over [`Self::StaleTarget`] and [`Self::ObservedFailure`] because an
    /// unresolved attempt may have been applied.
    IssueUnknown,
    /// A failed attempt was observed, and no attempt has an unresolved
    /// outcome.
    ///
    /// This records the failure the queue saw; it does not prove that an
    /// earlier attempt left no side effects.
    ObservedFailure,
    /// Replay was refused because the retained planning state no longer
    /// matches the current write target.
    ///
    /// Examples include a changed table identity, a changed partition
    /// expression version, or a region that is no longer writable. It records
    /// why replay stopped, not what an earlier attempt wrote.
    StaleTarget,
    /// No replay was sent and no other fact was recorded.
    ///
    /// This describes the queue's own behavior; it does not assert that the
    /// first round was never submitted.
    ReplayNotSent,
}

/// Typed facts used to derive a settlement.
///
/// The default leaves every fact unset, which derives
/// [`FinalSettlement::ReplayNotSent`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SettlementEvidence {
    /// A replay attempt was confirmed applied by the server.
    pub applied: bool,
    /// At least one attempt may have reached the server without a resolved
    /// outcome.
    pub issue_unknown: bool,
    /// Replay was refused because the retained planning state no longer
    /// matches the current target.
    pub stale_target: bool,
    /// A failed attempt was observed.
    pub observed_failure: bool,
}

/// Derives the settlement from the evidence using the RFC precedence:
/// applied, then issue unknown, then stale target, then observed failure, and
/// replay-not-sent when no fact is set.
pub fn final_settlement(evidence: SettlementEvidence) -> FinalSettlement {
    if evidence.applied {
        FinalSettlement::Applied
    } else if evidence.issue_unknown {
        FinalSettlement::IssueUnknown
    } else if evidence.stale_target {
        FinalSettlement::StaleTarget
    } else if evidence.observed_failure {
        FinalSettlement::ObservedFailure
    } else {
        FinalSettlement::ReplayNotSent
    }
}
