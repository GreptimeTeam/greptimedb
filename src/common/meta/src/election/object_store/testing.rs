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

//! Deterministic object storage for in-process election integration tests.

use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};

use super::tests::{Backend, store};
use super::{HeadStore, NodeIdentity, ObjectStoreElection};
use crate::election::LeaderChangeMessage;

/// Shares the simulated namespace and clock between metasrv processes.
pub struct ElectionFixture {
    wall_ns: Arc<AtomicI64>,
    store: Arc<HeadStore>,
}

impl ElectionFixture {
    /// Creates an isolated namespace with an empty Head.
    pub async fn new() -> Self {
        let backend = Backend::default();
        let store = Arc::new(store(&backend));
        store.create_initial_head().await.unwrap();
        Self {
            wall_ns: Arc::default(),
            store,
        }
    }

    /// Makes a new process identity in the same namespace.
    pub fn election(&self, addr: impl Into<String>) -> Arc<ObjectStoreElection> {
        let wall_ns = self.wall_ns.clone();
        Arc::new(ObjectStoreElection::new_for_test(
            self.store.clone(),
            NodeIdentity::new(addr.into()),
            move || i128::from(wall_ns.load(Ordering::Relaxed)),
        ))
    }

    /// Makes a process with a small event buffer for testing lagged consumers.
    pub fn election_with_event_capacity(
        &self,
        addr: impl Into<String>,
        event_capacity: usize,
    ) -> Arc<ObjectStoreElection> {
        let wall_ns = self.wall_ns.clone();
        Arc::new(ObjectStoreElection::new_for_test_with_capacity(
            self.store.clone(),
            NodeIdentity::new(addr.into()),
            move || i128::from(wall_ns.load(Ordering::Relaxed)),
            event_capacity,
        ))
    }

    /// Replays a captured event without changing the local lease.
    pub fn replay_event(&self, election: &ObjectStoreElection, event: LeaderChangeMessage) {
        election.send_event_for_test(event);
    }

    /// Advances the wall clock to an offset from the current Head's storage timestamp.
    pub async fn set_wall_time_from_head(&self, offset: std::time::Duration) {
        let state = self.store.read_head().await.unwrap();
        let modified = state
            .metadata()
            .last_modified()
            .unwrap()
            .into_inner()
            .as_nanosecond();
        self.wall_ns.store(
            i64::try_from(modified + offset.as_nanos() as i128).unwrap(),
            Ordering::Relaxed,
        );
    }
}
