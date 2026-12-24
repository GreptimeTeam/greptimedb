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

use std::sync::{Arc, PoisonError, RwLock};

use common_meta::election::{ElectionRef, LeaderChangeMessage};
use tokio::sync::broadcast::Receiver;
use tokio::time::Instant;

pub type StateRef = Arc<RwLock<State>>;

/// A pending election event invalidates the term even if this node already won again.
pub(crate) fn leader_since(state: &StateRef, election: &ElectionRef) -> Option<Instant> {
    if !election.is_leader() {
        return None;
    }
    state
        .read()
        .unwrap_or_else(PoisonError::into_inner)
        .leader_since()
}

/// State transition.
/// ```text
///                     +------------------------------+
///                     |                              |
///                     |                              |
///                     |                              |
/// +-------------------v--------------------+         |
/// | LeaderState{enable_leader_cache:false} |         |
/// +-------------------+--------------------+         |
///                     |                              |
///                     |                              |
///           +---------v---------+                    |
///           | Init Leader Cache |                    |
///           +---------+---------+                    |
///                     |                              |
///                     |                              |
/// +-------------------v-------------------+          |
/// | LeaderState{enable_leader_cache:true} |          |
/// +-------------------+-------------------+          |
///                     |                              |
///                     |                              |
///             +-------v-------+                      |
///             | FollowerState |                      |
///             +-------+-------+                      |
///                     |                              |
///                     |                              |
///                     +------------------------------+
///```
#[derive(Debug, Clone)]
pub enum State {
    Leader(LeaderState),
    Follower(FollowerState),
}

#[derive(Debug, Clone)]
pub struct LeaderState {
    term: Option<Arc<LeaderTerm>>,

    // Disables the leader cache during initiation
    pub enable_leader_cache: bool,

    pub server_addr: String,
}

#[derive(Debug, Clone)]
pub struct FollowerState {
    pub server_addr: String,
}

impl State {
    pub fn follower(server_addr: String) -> State {
        Self::Follower(FollowerState { server_addr })
    }

    pub fn leader(server_addr: String, enable_leader_cache: bool) -> State {
        Self::Leader(LeaderState {
            term: None,
            enable_leader_cache,
            server_addr,
        })
    }

    /// Returns true if the current state is a leader.
    pub fn is_leader(&self) -> bool {
        matches!(self, State::Leader(_))
    }

    /// Starts a term after resetting the leader's in-memory state.
    pub(crate) fn start_leader_term(&mut self, changes: &Receiver<LeaderChangeMessage>) {
        // Subscribing before checking the backlog avoids missing a concurrent change.
        let next = changes.resubscribe();
        self.next_state(become_leader(false));
        if let Self::Leader(leader) = self {
            leader.term = changes.is_empty().then(|| {
                Arc::new(LeaderTerm {
                    since: Instant::now(),
                    changes: next,
                })
            });
        }
    }

    pub(crate) fn leader_since(&self) -> Option<Instant> {
        let Self::Leader(leader) = self else {
            return None;
        };
        let term = leader.term.as_ref()?;
        (!term.changes.is_closed() && term.changes.is_empty()).then_some(term.since)
    }

    /// Returns true if the leader cache is enabled.
    pub fn enable_leader_cache(&self) -> bool {
        match &self {
            State::Leader(leader) => leader.enable_leader_cache,
            State::Follower(_) => false,
        }
    }

    pub fn next_state<F>(&mut self, f: F)
    where
        F: FnOnce(&State) -> State,
    {
        *self = f(self);
    }
}

pub fn become_leader(enable_leader_cache: bool) -> impl FnOnce(&State) -> State {
    move |prev| match prev {
        State::Leader(leader) => {
            let mut new_leader = leader.clone();
            new_leader.enable_leader_cache = enable_leader_cache;
            State::Leader(new_leader)
        }
        State::Follower(follower) => State::Leader(LeaderState {
            term: None,
            server_addr: follower.server_addr.clone(),
            enable_leader_cache,
        }),
    }
}

pub fn become_follower() -> impl FnOnce(&State) -> State {
    move |prev| match prev {
        State::Leader(leader) => State::Follower(FollowerState {
            server_addr: leader.server_addr.clone(),
        }),
        State::Follower(follower) => State::Follower(FollowerState { ..follower.clone() }),
    }
}

#[derive(Debug)]
struct LeaderTerm {
    since: Instant,
    changes: Receiver<LeaderChangeMessage>,
}

#[cfg(test)]
mod tests {
    use std::assert_matches;
    use std::sync::Arc;

    use common_meta::election::LeaderChangeMessage;

    use crate::state::{FollowerState, LeaderState, State, become_follower, become_leader};

    #[tokio::test(start_paused = true)]
    async fn test_leader_term_is_independent_of_cache_loading() {
        let since = tokio::time::Instant::now();
        let (tx, changes) = tokio::sync::broadcast::channel(1);
        let mut state = State::follower("test".to_string());
        state.start_leader_term(&changes);
        assert_eq!(state.leader_since(), Some(since));
        assert!(!state.enable_leader_cache());
        tokio::time::advance(std::time::Duration::from_secs(1)).await;
        state.next_state(become_leader(true));
        assert_eq!(state.leader_since(), Some(since));
        assert!(state.enable_leader_cache());
        tx.send(LeaderChangeMessage::StepDown(Arc::new(
            etcd_client::LeaderKey::default(),
        )))
        .unwrap();
        assert_eq!(state.leader_since(), None);
    }

    #[tokio::test]
    async fn test_next_state() {
        let mut state = State::follower("test".to_string());

        state.next_state(become_leader(false));

        assert_matches!(
            state,
            State::Leader(LeaderState {
                enable_leader_cache: false,
                ..
            })
        );

        state.next_state(become_leader(false));

        assert_matches!(
            state,
            State::Leader(LeaderState {
                enable_leader_cache: false,
                ..
            })
        );

        state.next_state(become_follower());

        assert_matches!(state, State::Follower(FollowerState { .. }));

        state.next_state(become_follower());

        assert_matches!(state, State::Follower(FollowerState { .. }));
    }
}
