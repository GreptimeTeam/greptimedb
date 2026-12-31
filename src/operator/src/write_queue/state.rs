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

/// Lifecycle of the process-local queue.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[must_use]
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
pub(crate) enum QueueStateError {
    /// The requested transition is not part of the queue lifecycle.
    InvalidTransition { from: QueueState, to: QueueState },
}

impl QueueState {
    /// Returns the next state for a valid `Open -> Draining -> Closed`
    /// transition.
    ///
    /// This only checks that the edge exists in the lifecycle; it does not
    /// inspect queue contents. Before taking `Draining -> Closed` the caller
    /// must itself ensure that every admitted record has been drained.
    /// Closing early is a caller error, not a transition error.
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_queue_state_transition_matrix() {
        use QueueState::{Closed, Draining, Open};

        // Hard-coded expectation matrix over all nine from/to pairs, including
        // the self-transitions and the edges back to `Open`. A legal
        // transition must return the target state; an illegal one must return
        // the error carrying that exact from/to pair.
        let cases = [
            (Open, Open, false),
            (Open, Draining, true),
            (Open, Closed, false),
            (Draining, Open, false),
            (Draining, Draining, false),
            (Draining, Closed, true),
            (Closed, Open, false),
            (Closed, Draining, false),
            (Closed, Closed, false),
        ];

        for (from, to, allowed) in cases {
            let result = from.transition(to);
            if allowed {
                assert_eq!(result, Ok(to), "{from:?} -> {to:?}");
            } else {
                assert_eq!(
                    result,
                    Err(QueueStateError::InvalidTransition { from, to }),
                    "{from:?} -> {to:?}"
                );
            }
        }
    }
}
