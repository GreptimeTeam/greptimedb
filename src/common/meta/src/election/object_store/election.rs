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
use tokio::time::{Instant, MissedTickBehavior, interval_at, sleep, sleep_until};

use crate::election::object_store::candidates::{CandidateStore, PutCandidateOutcome};
use crate::election::object_store::{
    Authority, AuthorityStatus, FencingToken, HeadStore, NodeIdentity, TakeoverOutcome,
};
use crate::election::{KEEP_ALIVE_INTERVAL_SECS, MetasrvNodeInfo};
use crate::error::{self, Result};

const CANDIDATE_REFRESH_INTERVAL: Duration = Duration::from_secs(KEEP_ALIVE_INTERVAL_SECS);
const CANDIDATE_INITIAL_BACKOFF: Duration = Duration::from_millis(100);
const CANDIDATE_MAX_BACKOFF: Duration = Duration::from_secs(5);

/// Local leadership transitions published by [`ObjectStoreElection`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ElectionEvent {
    /// A confirmed takeover published a new local term.
    Elected(FencingToken),
    /// An active published local term retired.
    StepDown(FencingToken),
}

/// Election and discovery for one metasrv process sharing one [`Authority`] writer.
pub struct ObjectStoreElection {
    authority: Authority,
    candidates: CandidateStore,
    identity: NodeIdentity,
    terms: Mutex<Terms>,
    campaign: tokio::sync::Mutex<()>,
    registration: tokio::sync::Mutex<()>,
}

impl ObjectStoreElection {
    /// Creates an election for the identity generated once at process startup.
    pub fn new(store: Arc<HeadStore>, identity: NodeIdentity) -> Self {
        let candidates = CandidateStore::new(store.operator.clone(), store.prefix());
        let authority = Authority::new(store, identity.clone());
        Self::with_components(identity, authority, candidates)
    }

    #[cfg(test)]
    pub(crate) fn new_for_test(
        store: Arc<HeadStore>,
        identity: NodeIdentity,
        wall_now_ns: impl Fn() -> i128 + Send + Sync + 'static,
    ) -> Self {
        let clock: Arc<dyn Fn() -> i128 + Send + Sync> = Arc::new(wall_now_ns);
        let candidates =
            CandidateStore::new_for_test(store.operator.clone(), store.prefix(), clock.clone());
        let authority = Authority::new_for_election_test(store, identity.clone(), move || clock());
        Self::with_components(identity, authority, candidates)
    }

    fn with_components(
        identity: NodeIdentity,
        authority: Authority,
        candidates: CandidateStore,
    ) -> Self {
        let (events, _) = broadcast::channel(100);
        Self {
            authority,
            candidates,
            identity,
            terms: Mutex::new(Terms {
                active: None,
                events: Some(events),
            }),
            campaign: tokio::sync::Mutex::new(()),
            registration: tokio::sync::Mutex::new(()),
        }
    }

    /// Returns this process's [`NodeIdentity`].
    pub fn identity(&self) -> &NodeIdentity {
        &self.identity
    }

    /// Returns the fencing token of the active published local term, if its lease is still live.
    pub fn current_token(&self) -> Option<FencingToken> {
        self.with_live_term(|term| term.token)
    }

    /// Returns `true` while a published local term matches [`Authority`]'s active term and deadline.
    pub fn is_leader(&self) -> bool {
        self.current_token().is_some()
    }

    /// Returns `true` once after a new local term is published, while that term remains active.
    pub fn in_leader_infancy(&self) -> bool {
        self.with_live_term(|term| std::mem::take(&mut term.infancy))
            .unwrap_or(false)
    }

    /// Publishes and refreshes this node's candidate record until shutdown.
    pub async fn register_candidate(&self, node_info: &MetasrvNodeInfo) -> Result<()> {
        let _registration = self.registration.lock().await;
        tokio::select! {
            biased;
            _ = self.authority.wait_closed() => {},
            _ = async {
                tokio::join!(
                    self.refresh_candidate(node_info),
                    self.clean_candidates_periodically(),
                );
            } => {},
        }
        error::AuthorityClosedSnafu.fail()
    }

    /// Lists fresh candidate records within the shared discovery budget.
    pub async fn all_candidates(&self) -> Result<Vec<MetasrvNodeInfo>> {
        tokio::select! {
            biased;
            _ = self.authority.wait_closed() => error::AuthorityClosedSnafu.fail(),
            result = self.candidates.all_candidates() => result,
        }
    }

    /// Drives takeovers and waits for [`Authority`] to renew or retire each term until shutdown.
    pub async fn campaign(&self) -> Result<()> {
        let _campaign = self.campaign.lock().await;
        self.drive_campaign().await;
        error::AuthorityClosedSnafu.fail()
    }

    /// Retires any active published local term without modifying the remote Head.
    pub fn reset_campaign(&self) {
        let mut terms = self.terms();
        if let Some(epoch) = terms.active.as_ref().map(|term| term.token.epoch()) {
            self.finish_term(&mut terms, epoch);
        }
    }

    /// Reads the Head and returns the current owner if its routing window has not elapsed.
    pub async fn leader(&self) -> Result<NodeIdentity> {
        let leader = self
            .authority
            .active_leader()
            .await?
            .context(error::ElectionNoLeaderSnafu)?;
        if leader.owner == self.identity
            && self.current_token().map(|token| token.epoch()) != Some(leader.epoch)
        {
            return error::ElectionNoLeaderSnafu.fail();
        }
        Ok(leader.owner)
    }

    /// Clears ownership in the Head if this node holds an active published local term.
    pub async fn resign(&self) -> Result<()> {
        if let Some(token) = self.current_token() {
            self.authority.resign(&token).await?;
        }
        Ok(())
    }

    /// Subscribes to local leadership transition events.
    pub fn subscribe_leader_change(&self) -> Receiver<ElectionEvent> {
        self.terms()
            .events
            .as_ref()
            .map_or_else(|| broadcast::channel(1).1, Sender::subscribe)
    }

    /// Stops local leadership and discovery, waits for active drivers, and closes
    /// the event stream. An already authorized remote PUT may still complete.
    pub async fn shutdown(&self) {
        self.authority.shutdown().await;
        let _campaign = self.campaign.lock().await;
        let _registration = self.registration.lock().await;
        self.terms().events.take();
    }

    async fn refresh_candidate(&self, node_info: &MetasrvNodeInfo) {
        let mut backoff = CANDIDATE_INITIAL_BACKOFF;
        loop {
            let delay = match self.candidates.put_candidate(node_info).await {
                PutCandidateOutcome::Written | PutCandidateOutcome::PermanentFailure => {
                    backoff = CANDIDATE_INITIAL_BACKOFF;
                    CANDIDATE_REFRESH_INTERVAL
                }
                PutCandidateOutcome::TemporaryFailure => {
                    let delay = backoff;
                    backoff = (backoff * 2).min(CANDIDATE_MAX_BACKOFF);
                    delay
                }
            };
            sleep(delay).await;
        }
    }

    async fn clean_candidates_periodically(&self) {
        let mut interval = interval_at(
            Instant::now() + CANDIDATE_REFRESH_INTERVAL,
            CANDIDATE_REFRESH_INTERVAL,
        );
        interval.set_missed_tick_behavior(MissedTickBehavior::Skip);
        loop {
            interval.tick().await;
            self.candidates.clean_expired().await;
        }
    }

    fn terms(&self) -> MutexGuard<'_, Terms> {
        self.terms.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn with_live_term<T>(&self, f: impl FnOnce(&mut Term) -> T) -> Option<T> {
        let mut terms = self.terms();
        let term = terms.active.as_mut()?;
        self.authority
            .is_active_epoch(term.token.epoch())
            .then(|| f(term))
    }

    fn publish(&self, token: FencingToken) -> Option<PublishedTerm<'_>> {
        let mut terms = self.terms();
        let epoch = token.epoch();
        let Some(events) = &terms.events else {
            self.authority.retire_leader(epoch);
            return None;
        };
        if terms.active.is_some() || !self.authority.is_active_epoch(epoch) {
            self.authority.retire_leader(epoch);
            return None;
        }
        let _ = events.send(ElectionEvent::Elected(token));
        terms.active = Some(Term {
            token,
            infancy: true,
        });
        Some(PublishedTerm {
            election: self,
            epoch,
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
                let _ = events.send(ElectionEvent::StepDown(term.token));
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

struct Terms {
    active: Option<Term>,
    events: Option<Sender<ElectionEvent>>,
}

struct Term {
    token: FencingToken,
    infancy: bool,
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
