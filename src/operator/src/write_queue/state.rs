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

use std::fmt;

/// Lifecycle of the process-local queue.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QueueState {
    /// New records may be admitted.
    Open,
    /// Admission is stopped while already-published records are drained.
    Draining,
    /// No record may be admitted and the queue is terminal.
    Closed,
}

/// Lifecycle of one queued region request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RecordState {
    /// The record exists but has not passed admission.
    Admitted,
    /// The record passed admission and is eligible for selection by replay.
    Runnable,
    /// The record reached a terminal settlement.
    Settled,
    /// The record was cancelled before it passed admission.
    CancelledBeforePublication,
}

/// An invalid queue lifecycle transition.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QueueStateError {
    /// The queue state lock was poisoned by a panicking holder.
    Poisoned,
    /// The requested transition is not part of the queue lifecycle.
    InvalidTransition { from: QueueState, to: QueueState },
}

/// An invalid record lifecycle transition.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RecordStateError {
    /// The state the record was in before the rejected transition.
    pub from: RecordState,
    /// The requested next state for the rejected transition.
    pub to: RecordState,
}

impl QueueState {
    /// Applies the one-way `Open -> Draining -> Closed` transition.
    pub(crate) fn transition(self, next: Self) -> Result<Self, QueueStateError> {
        let allowed = matches!(
            (self, next),
            (Self::Open, Self::Draining) | (Self::Draining, Self::Closed)
        );

        if allowed {
            Ok(next)
        } else {
            Err(QueueStateError::InvalidTransition {
                from: self,
                to: next,
            })
        }
    }
}

impl RecordState {
    /// Returns whether no transition can leave this state.
    #[cfg(test)]
    pub(crate) fn is_terminal(self) -> bool {
        matches!(self, Self::Settled | Self::CancelledBeforePublication)
    }

    /// Applies one record lifecycle transition. An [`RecordState::Admitted`]
    /// record may be cancelled instead of published.
    pub(crate) fn transition(self, next: Self) -> Result<Self, RecordStateError> {
        let allowed = matches!(
            (self, next),
            (Self::Admitted, Self::Runnable)
                | (Self::Admitted, Self::CancelledBeforePublication)
                | (Self::Runnable, Self::Settled)
        );

        if allowed {
            Ok(next)
        } else {
            Err(RecordStateError {
                from: self,
                to: next,
            })
        }
    }
}

impl fmt::Display for QueueStateError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Poisoned => f.write_str("queue state lock is poisoned"),
            Self::InvalidTransition { from, to } => {
                write!(f, "invalid queue state transition: {from:?} -> {to:?}")
            }
        }
    }
}

impl std::error::Error for QueueStateError {}

impl fmt::Display for RecordStateError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "invalid record state transition: {:?} -> {:?}",
            self.from, self.to
        )
    }
}

impl std::error::Error for RecordStateError {}
