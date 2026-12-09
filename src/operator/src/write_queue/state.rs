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
#[cfg_attr(
    not(test),
    expect(dead_code, reason = "write-queue consumer lands in a later PR")
)]
pub(crate) enum QueueState {
    /// New records may be admitted.
    Open,
    /// Admission is stopped while already-admitted records are drained.
    Draining,
    /// No record may be admitted and the queue is terminal.
    Closed,
}

/// An invalid queue lifecycle transition.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(
    not(test),
    expect(dead_code, reason = "write-queue consumer lands in a later PR")
)]
pub(crate) enum QueueStateError {
    /// The requested transition is not part of the queue lifecycle.
    InvalidTransition { from: QueueState, to: QueueState },
}

impl QueueState {
    /// Applies the one-way `Open -> Draining -> Closed` transition.
    ///
    /// This only checks that the edge exists in the lifecycle; it does not
    /// inspect queue contents. Before taking `Draining -> Closed` the caller
    /// must itself ensure that every admitted record has been drained.
    /// Closing early is a caller error, not a transition error.
    #[cfg_attr(
        not(test),
        expect(dead_code, reason = "write-queue consumer lands in a later PR")
    )]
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

impl fmt::Display for QueueStateError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidTransition { from, to } => {
                write!(f, "invalid queue state transition: {from:?} -> {to:?}")
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_queue_state_transitions() {
        assert_eq!(
            QueueState::Open.transition(QueueState::Draining),
            Ok(QueueState::Draining)
        );
        assert_eq!(
            QueueState::Draining.transition(QueueState::Closed),
            Ok(QueueState::Closed)
        );
        assert!(QueueState::Open.transition(QueueState::Closed).is_err());
        assert!(QueueState::Draining.transition(QueueState::Open).is_err());
        assert!(QueueState::Closed.transition(QueueState::Draining).is_err());
    }
}
