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
/// determine this value. PR1 executes and submits no replay, so PR1 can only
/// derive [`Self::ReplayNotSent`] on its own; the other variants are published
/// by an explicit owner settlement and will be derived from replay-submission
/// evidence once PR4b records it.
///
/// A record has one settlement: once recorded, it is what every waiter
/// observes. Variants are declared in precedence order: when several facts
/// hold at once, the earliest one in this list is the settlement.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FinalSettlement {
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
    /// may have been submitted. PR1 publishes this variant for every drop
    /// fallback because PR1 submits no replay.
    ReplayNotSent,
}

/// Typed facts about the replay stage used to derive a settlement.
///
/// Fields are declared in precedence order: [`final_settlement`] returns the
/// settlement of the first field that is set, and no set field derives
/// [`FinalSettlement::ReplayNotSent`].
///
/// The default leaves every fact unset, which describes "no replay submitted
/// and no unresolved replay-submission evidence exists". It does not describe
/// an unresolved replay-submission outcome; that must be recorded explicitly
/// through [`Self::issue_unknown`]. None of these facts is first-round
/// evidence.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SettlementEvidence {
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
