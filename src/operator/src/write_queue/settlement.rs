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

/// The terminal outcome of the replay stage for one queued record.
///
/// A record has exactly one settlement, and every waiter observes it. The
/// variants are listed in precedence order: when several facts hold at once,
/// the earliest variant is the settlement. The full model and the evidence
/// rules are documented once in the [`write_queue`](crate::write_queue)
/// module documentation.
///
/// A settlement describes the replay stage, not the original first-round RPC.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(
    not(test),
    expect(dead_code, reason = "write-queue consumer lands in a later PR")
)]
pub(crate) enum FinalSettlement {
    /// A replay attempt was confirmed applied by the server.
    Applied,
    /// At least one replay attempt may have reached the server without a
    /// resolved outcome, so whether the write was applied is unknown.
    IssueUnknown,
    /// Replay was refused because the retained planning state no longer
    /// matches the current write target, for example after a table identity
    /// or partition expression change or because a region is no longer
    /// writable.
    StaleTarget,
    /// A replay attempt was observed to fail, and no replay attempt has an
    /// unresolved outcome.
    ObservedFailure,
    /// No replay was submitted and no submission uncertainty remains
    /// unresolved.
    ///
    /// It is valid only when the queue can prove both conditions; see the
    /// module documentation for the proof conditions and how authorization
    /// relates to them.
    ReplayNotSent,
}

/// Typed facts about the replay stage used to derive a settlement.
///
/// Fields are declared in precedence order: [`FinalSettlement::from_evidence`]
/// returns the settlement of the first set field, and no set field derives
/// [`FinalSettlement::ReplayNotSent`]. There is deliberately no default value:
/// all-unset evidence asserts `ReplayNotSent`. See the
/// [`write_queue`](crate::write_queue) module documentation for when each fact
/// must be recorded. None of these facts is first-round evidence.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(
    not(test),
    expect(dead_code, reason = "write-queue consumer lands in a later PR")
)]
pub(crate) struct SettlementEvidence {
    /// A replay attempt was confirmed applied by the server.
    pub applied: bool,
    /// At least one replay attempt may have reached the server without a
    /// resolved outcome.
    pub issue_unknown: bool,
    /// Replay was refused because the retained planning state no longer
    /// matches the current target.
    pub stale_target: bool,
    /// A replay attempt was observed to fail.
    pub observed_failure: bool,
}

impl FinalSettlement {
    /// Derives the settlement by precedence; all-unset evidence returns
    /// [`Self::ReplayNotSent`]. The precedence order and the proof conditions
    /// for that result are described in the
    /// [`write_queue`](crate::write_queue) module documentation.
    #[cfg_attr(
        not(test),
        expect(dead_code, reason = "write-queue consumer lands in a later PR")
    )]
    pub(crate) fn from_evidence(evidence: SettlementEvidence) -> Self {
        if evidence.applied {
            Self::Applied
        } else if evidence.issue_unknown {
            Self::IssueUnknown
        } else if evidence.stale_target {
            Self::StaleTarget
        } else if evidence.observed_failure {
            Self::ObservedFailure
        } else {
            Self::ReplayNotSent
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_settlement_priority_table() {
        // Exhaustive truth table over (applied, issue_unknown, stale_target,
        // observed_failure, expected): the precedence contract is what the
        // queue reports when several facts hold at once.
        let cases = [
            (false, false, false, false, FinalSettlement::ReplayNotSent),
            (true, false, false, false, FinalSettlement::Applied),
            (false, true, false, false, FinalSettlement::IssueUnknown),
            (true, true, false, false, FinalSettlement::Applied),
            (false, false, true, false, FinalSettlement::StaleTarget),
            (true, false, true, false, FinalSettlement::Applied),
            (false, true, true, false, FinalSettlement::IssueUnknown),
            (true, true, true, false, FinalSettlement::Applied),
            (false, false, false, true, FinalSettlement::ObservedFailure),
            (true, false, false, true, FinalSettlement::Applied),
            (false, true, false, true, FinalSettlement::IssueUnknown),
            (true, true, false, true, FinalSettlement::Applied),
            (false, false, true, true, FinalSettlement::StaleTarget),
            (true, false, true, true, FinalSettlement::Applied),
            (false, true, true, true, FinalSettlement::IssueUnknown),
            (true, true, true, true, FinalSettlement::Applied),
        ];

        for (applied, issue_unknown, stale_target, observed_failure, expected) in cases {
            let evidence = SettlementEvidence {
                applied,
                issue_unknown,
                stale_target,
                observed_failure,
            };
            assert_eq!(
                FinalSettlement::from_evidence(evidence),
                expected,
                "{evidence:?}"
            );
        }
    }
}
