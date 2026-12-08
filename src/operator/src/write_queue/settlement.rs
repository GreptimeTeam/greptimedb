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
/// It describes what the queue did when it replayed the write, not the
/// original first-round RPC. A first-round submission that was never observed,
/// or that failed retryably, is first-round evidence and does not by itself
/// determine this value. The queue does not execute or submit a replay, so the
/// only settlement it derives on its own is [`Self::ReplayNotSent`]; the other
/// variants are published by an explicit owner settlement.
///
/// A record has one settlement: once recorded, it is what every waiter
/// observes. Variants are declared in precedence order: when several facts
/// hold at once, the earliest one in this list is the settlement.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(
    not(test),
    expect(dead_code, reason = "write-queue consumer lands in a later PR")
)]
pub(crate) enum FinalSettlement {
    /// A replay attempt was confirmed applied by the server.
    ///
    /// This is evidence that the write was applied, not proof of exactly-once:
    /// an earlier attempt may also have reached the server.
    Applied,
    /// At least one replay attempt may have reached the server without a
    /// resolved outcome, so whether the write was applied is unknown.
    ///
    /// This does not mean the write definitely failed. It takes precedence
    /// over [`Self::StaleTarget`] and [`Self::ObservedFailure`] because an
    /// unresolved attempt may have been applied.
    IssueUnknown,
    /// Replay was refused because the retained planning state no longer
    /// matches the current write target.
    ///
    /// Examples include a changed table identity, a changed partition
    /// expression version, or a region that is no longer writable. It records
    /// why replay stopped, not what an earlier attempt wrote.
    StaleTarget,
    /// A replay attempt was observed to fail, and no replay attempt has an
    /// unresolved outcome.
    ///
    /// This records the failure the queue saw; it does not prove that an
    /// earlier attempt left no side effects.
    ObservedFailure,
    /// No replay was submitted and no unresolved replay-submission evidence
    /// exists.
    ///
    /// This describes only the replay stage: the queue sent no replay, which
    /// does not mean the original first-round attempt was unsubmitted or not
    /// applied. First-round evidence is retained separately by the record's
    /// first-round disposition and is not promoted into this settlement. In
    /// particular, a first round that may have been submitted without a
    /// resolved outcome is not [`Self::IssueUnknown`] unless a replay attempt
    /// may have been submitted.
    ///
    /// This variant is valid only when the queue can prove that no replay was
    /// submitted and that no submission uncertainty remains unresolved. It is
    /// not tied to whether an attempt was authorized: an attempt that was
    /// authorized and then reliably cancelled before its transport invocation
    /// started was still not submitted.
    ///
    /// Authorization only lets a worker attempt a replay; it does not submit
    /// one. The may-have-been-submitted point is when the invocation enters the
    /// transport call boundary, or any later point after which "not submitted"
    /// is no longer provable. An invocation that may have entered that phase
    /// without a definite result is [`Self::IssueUnknown`]: the absence of a
    /// confirmed submission result does not prove that nothing was sent. If a
    /// worker panics, is cancelled, or exits after authorization and the
    /// coordinator cannot prove whether the invocation started, it must retain
    /// unresolved evidence rather than default to this variant.
    ///
    /// This foundation implements neither replay authorization nor a replay
    /// coordinator and tracks no invocation phase, so it derives this variant
    /// only from evidence that proves the replay stage is clear. The
    /// settlement owner's drop fallback and its limitations belong to the
    /// admission layer. A future replay path must keep that owner alive across
    /// the whole lifecycle, preserve the invocation evidence on every exit
    /// path, and design its own invocation/evidence guard so panic,
    /// cancellation or worker exit cannot reuse a fallback when it cannot
    /// prove that no invocation started.
    ReplayNotSent,
}

/// Typed facts about the replay stage used to derive a settlement.
///
/// Fields are declared in precedence order:
/// [`FinalSettlement::from_evidence`] returns the settlement of the first
/// field that is set, and no set field derives
/// [`FinalSettlement::ReplayNotSent`].
///
/// The default leaves every fact unset, which derives
/// [`FinalSettlement::ReplayNotSent`]: a claim that no replay was submitted and
/// that no submission uncertainty remains unresolved. It is not a
/// representation of "no evidence recorded yet".
///
/// Authorization alone does not invalidate the claim: an attempt that was
/// authorized and then reliably cancelled before its transport invocation
/// started was never submitted. Once an invocation may have entered the
/// may-submit phase, its unresolved outcome must be recorded through
/// [`Self::issue_unknown`] rather than left unset, because the default would
/// otherwise assert a proof the coordinator does not have. If the coordinator
/// cannot prove whether the invocation started — for example after an abnormal
/// worker exit — it must record unresolved evidence instead of leaving the
/// default. This model has no separate "unknown, not yet recorded" state: a
/// future replay coordinator must settle only after it can distinguish these
/// cases. None of these facts is first-round evidence.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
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
    /// Derives the settlement from the evidence in precedence order: applied,
    /// then issue unknown, then stale target, then observed failure, and
    /// replay-not-sent when no fact is set.
    ///
    /// The replay-not-sent result is a proof claim: it requires that no replay
    /// was submitted and that no submission uncertainty remains unresolved.
    /// Authorization alone does not invalidate it; see [`SettlementEvidence`]
    /// for how authorization, transport invocation and submission differ.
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

    #[test]
    fn test_default_evidence_derives_replay_not_sent() {
        // The default means "no replay submitted and no unresolved submission
        // evidence exists", not an unresolved submission outcome.
        assert_eq!(
            FinalSettlement::from_evidence(SettlementEvidence::default()),
            FinalSettlement::ReplayNotSent
        );
    }
}
