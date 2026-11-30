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

#[cfg(test)]
mod tests;

use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use rand::Rng;
use snafu::OptionExt;
use tokio::sync::broadcast::{self, Receiver, Sender};
use tokio::sync::watch;
use tokio::time::{sleep, sleep_until};

use crate::election::object_store::authority::{CLOCK_GUARD, LEASE};
use crate::election::object_store::{
    Authority, AuthorityStatus, FencingToken, HeadStore, NodeIdentity, TakeoverOutcome,
};
use crate::election::{
    Election, LeaderChangeMessage, LeaderKey, LeaderTerm, LeaderTermGate, LeaderValue,
    MetasrvNodeInfo,
};
use crate::error::{self, Result};

/// Election and discovery for one metasrv process sharing one Authority writer.
pub struct ObjectStoreElection {
    authority: Authority,
    identity: NodeIdentity,
    store: Arc<HeadStore>,
    terms: Mutex<Terms>,
    campaign: tokio::sync::Mutex<()>,
    registration: tokio::sync::Mutex<()>,
}

struct Terms {
    active: Option<Term>,
    require_readiness: bool,
    events: Option<Sender<LeaderChangeMessage>>,
}

impl Terms {
    fn subscribe(&self) -> Receiver<LeaderChangeMessage> {
        self.events
            .as_ref()
            .map_or_else(|| broadcast::channel(1).1, Sender::subscribe)
    }
}

struct Term {
    token: FencingToken,
    id: LeaderTerm,
    ready: bool,
    key: Arc<dyn LeaderKey>,
    infancy: bool,
}

#[derive(Debug)]
struct ObjectStoreLeaderKey {
    name: String,
    key: String,
    term: LeaderTerm,
}

impl LeaderKey for ObjectStoreLeaderKey {
    fn name(&self) -> &[u8] {
        self.name.as_bytes()
    }

    fn key(&self) -> &[u8] {
        self.key.as_bytes()
    }

    fn term(&self) -> Option<LeaderTerm> {
        Some(self.term)
    }

    fn revision(&self) -> i64 {
        self.term.epoch as i64
    }

    fn lease_id(&self) -> i64 {
        self.revision()
    }
}

impl ObjectStoreElection {
    /// Creates an election for the identity generated once at process startup.
    pub fn new(store: Arc<HeadStore>, identity: NodeIdentity) -> Self {
        let authority = Authority::new(store.clone(), identity.clone());
        Self::with_authority(store, identity, authority, 100)
    }

    fn with_authority(
        store: Arc<HeadStore>,
        identity: NodeIdentity,
        authority: Authority,
        event_capacity: usize,
    ) -> Self {
        let (events, _) = broadcast::channel(event_capacity);
        Self {
            authority,
            identity,
            store,
            terms: Mutex::new(Terms {
                active: None,
                require_readiness: false,
                events: Some(events),
            }),
            campaign: tokio::sync::Mutex::new(()),
            registration: tokio::sync::Mutex::new(()),
        }
    }

    #[cfg(any(test, feature = "testing"))]
    pub(super) fn new_for_test(
        store: Arc<HeadStore>,
        identity: NodeIdentity,
        wall_now_ns: impl Fn() -> i128 + Send + Sync + 'static,
    ) -> Self {
        Self::new_for_test_with_capacity(store, identity, wall_now_ns, 100)
    }

    #[cfg(any(test, feature = "testing"))]
    pub(super) fn new_for_test_with_capacity(
        store: Arc<HeadStore>,
        identity: NodeIdentity,
        wall_now_ns: impl Fn() -> i128 + Send + Sync + 'static,
        event_capacity: usize,
    ) -> Self {
        let authority =
            Authority::new_for_election_test(store.clone(), identity.clone(), wall_now_ns);
        Self::with_authority(store, identity, authority, event_capacity)
    }

    #[cfg(feature = "testing")]
    pub(super) fn send_event_for_test(&self, message: LeaderChangeMessage) {
        self.terms().events.as_ref().unwrap().send(message).unwrap();
    }

    /// Stops local leadership and discovery, waits for active drivers and closes
    /// the event stream. An already authorized remote PUT may still complete.
    pub async fn shutdown(&self) {
        self.authority.shutdown().await;
        let _campaign = self.campaign.lock().await;
        let _registration = self.registration.lock().await;
        self.terms().events.take();
    }

    fn terms(&self) -> MutexGuard<'_, Terms> {
        self.terms.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn with_live_term<T>(&self, f: impl FnOnce(&mut Term) -> T) -> Option<T> {
        self.with_active_lease(&mut self.terms(), f)
    }

    fn with_active_lease<T>(&self, terms: &mut Terms, f: impl FnOnce(&mut Term) -> T) -> Option<T> {
        let term = terms.active.as_mut()?;
        self.authority.with_status(|status| match status {
            AuthorityStatus::Leader { epoch, .. } if epoch == term.token.epoch() => Some(f(term)),
            _ => None,
        })
    }

    fn publish(&self, token: FencingToken) -> Option<PublishedTerm<'_>> {
        let mut terms = self.terms();
        let epoch = token.epoch();
        self.authority.with_status(|status| {
            let AuthorityStatus::Leader { epoch: current, .. } = status else {
                return None;
            };
            if current != epoch || terms.active.is_some() {
                return None;
            }
            let id = LeaderTerm {
                incarnation_id: self.identity.incarnation_id,
                epoch,
            };
            let key: Arc<dyn LeaderKey> = Arc::new(ObjectStoreLeaderKey {
                name: self.store.head_path.clone(),
                key: format!("{}:{epoch}", id.incarnation_id),
                term: id,
            });
            let _ = terms
                .events
                .as_ref()?
                .send(LeaderChangeMessage::Elected(key.clone()));
            terms.active = Some(Term {
                token,
                id,
                ready: !terms.require_readiness,
                key,
                // Metasrv already resets its caches in the readiness flow.
                infancy: !terms.require_readiness,
            });
            Some(PublishedTerm {
                election: self,
                epoch,
            })
        })
    }

    fn finish_term(&self, terms: &mut Terms, epoch: u64) {
        if terms
            .active
            .as_ref()
            .is_some_and(|term| term.token.epoch() == epoch)
        {
            self.authority.retire_leader(epoch);
            if let Some(term) = terms.active.take()
                && let Some(events) = &terms.events
            {
                let _ = events.send(LeaderChangeMessage::StepDown(term.key));
            }
        }
    }

    async fn wait_for_term_end(
        &self,
        status_rx: &mut watch::Receiver<AuthorityStatus>,
        epoch: u64,
    ) {
        while let AuthorityStatus::Leader {
            epoch: current,
            deadline,
        } = self.authority.status()
        {
            if current != epoch {
                break;
            }
            tokio::select! {
                _ = status_rx.changed() => {},
                _ = sleep_until(deadline) => {},
            }
        }
    }

    async fn drive_campaign(&self) {
        let mut status_rx = self.authority.subscribe_status();
        loop {
            match self.authority.status() {
                AuthorityStatus::Closed => return,
                AuthorityStatus::RecoveryRequired => {
                    self.authority.wait_closed().await;
                    return;
                }
                AuthorityStatus::Resigning { .. } => {
                    let _ = status_rx.changed().await;
                    continue;
                }
                AuthorityStatus::Leader { .. } | AuthorityStatus::Follower => {}
            }

            match self.authority.takeover().await {
                Ok(TakeoverOutcome::Acquired(token)) => {
                    if let Some(term) = self.publish(token) {
                        self.wait_for_term_end(&mut status_rx, token.epoch()).await;
                        drop(term);
                    }
                }
                Ok(TakeoverOutcome::NotEligible | TakeoverOutcome::AppliedButInactive) => {}
                Err(error::Error::AuthorityClosed { .. }) => return,
                Err(error) => {
                    common_telemetry::warn!(error; "Object store election takeover failed");
                }
            }

            let delay = Duration::from_millis(500 + rand::rng().random_range(0..500));
            tokio::select! {
                _ = sleep(delay) => {},
                _ = status_rx.wait_for(|status| matches!(status,
                    AuthorityStatus::RecoveryRequired | AuthorityStatus::Closed)) => {},
            }
        }
    }
}

/// Owns cleanup even when the caller drops its campaign future.
struct PublishedTerm<'a> {
    election: &'a ObjectStoreElection,
    epoch: u64,
}

impl Drop for PublishedTerm<'_> {
    fn drop(&mut self) {
        self.election
            .finish_term(&mut self.election.terms(), self.epoch);
    }
}

impl LeaderTermGate for ObjectStoreElection {
    fn require_readiness(&self) {
        let mut terms = self.terms();
        if !terms.require_readiness {
            terms.require_readiness = true;
            if let Some(term) = &mut terms.active {
                term.ready = false;
                term.infancy = false;
            }
        }
    }

    fn current_term(&self) -> Option<LeaderTerm> {
        self.with_live_term(|term| term.id)
    }

    fn subscribe_with_current_term(&self) -> (Receiver<LeaderChangeMessage>, Option<LeaderTerm>) {
        let mut terms = self.terms();
        let events = terms.subscribe();
        let current = self.with_active_lease(&mut terms, |term| term.id);
        (events, current)
    }

    fn mark_ready(&self, id: LeaderTerm) -> bool {
        self.with_live_term(|term| {
            if term.id == id {
                term.ready = true;
                true
            } else {
                false
            }
        })
        .unwrap_or(false)
    }

    fn clear_readiness(&self) {
        let mut terms = self.terms();
        if terms.require_readiness
            && let Some(term) = &mut terms.active
        {
            term.ready = false;
        }
    }
}

#[async_trait::async_trait]
impl Election for ObjectStoreElection {
    type Leader = LeaderValue;

    fn is_leader(&self) -> bool {
        self.with_live_term(|term| term.ready).unwrap_or(false)
    }

    fn leader_term_gate(&self) -> Option<&dyn LeaderTermGate> {
        Some(self)
    }

    fn in_leader_infancy(&self) -> bool {
        self.with_live_term(|term| std::mem::take(&mut term.infancy))
            .unwrap_or(false)
    }

    async fn register_candidate(&self, node_info: &MetasrvNodeInfo) -> Result<()> {
        let _registration = self.registration.lock().await;
        tokio::select! {
            biased;
            _ = self.authority.wait_closed() => {},
            _ = self.store.register_candidate(node_info, || self.authority.wall_now_ns()) => {},
        }
        error::AuthorityClosedSnafu.fail()
    }

    async fn all_candidates(&self) -> Result<Vec<MetasrvNodeInfo>> {
        tokio::select! {
            biased;
            _ = self.authority.wait_closed() => error::AuthorityClosedSnafu.fail(),
            result = self.store.all_candidates(|| self.authority.wall_now_ns()) => result,
        }
    }

    async fn campaign(&self) -> Result<()> {
        // Keep one driver through all terms. Metasrv's reset after campaign()
        // returns can only occur after shutdown, when no other term can start.
        let _campaign = self.campaign.lock().await;
        self.drive_campaign().await;
        error::AuthorityClosedSnafu.fail()
    }

    async fn reset_campaign(&self) {
        let mut terms = self.terms();
        if let Some(epoch) = terms.active.as_ref().map(|term| term.token.epoch()) {
            self.finish_term(&mut terms, epoch);
        }
    }

    async fn leader(&self) -> Result<LeaderValue> {
        let state = self.authority.head().await?;
        let now = self.authority.wall_now_ns();
        if !self.authority.is_current_owner(&state)? {
            return error::ElectionNoLeaderSnafu.fail();
        }
        let owner = state
            .head()
            .owner
            .as_ref()
            .filter(|owner| !owner.addr.is_empty())
            .context(error::ElectionNoLeaderSnafu)?;
        let modified = state
            .metadata()
            .last_modified()
            .context(error::AuthorityMetadataSnafu {
                reason: "read returned no last_modified",
            })?;
        if now >= modified.into_inner().as_nanosecond() + (LEASE - CLOCK_GUARD).as_nanos() as i128
            || (owner == &self.identity
                && self.with_live_term(|term| term.token.epoch()) != Some(state.head().epoch()))
        {
            return error::ElectionNoLeaderSnafu.fail();
        }

        Ok(LeaderValue(owner.addr.clone()))
    }

    async fn resign(&self) -> Result<()> {
        if let Some(token) = self.with_live_term(|term| term.token) {
            self.authority.resign(&token).await?;
        }
        Ok(())
    }

    fn subscribe_leader_change(&self) -> Receiver<LeaderChangeMessage> {
        self.terms().subscribe()
    }
}
