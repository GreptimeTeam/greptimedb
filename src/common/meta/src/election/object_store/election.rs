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

use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use backon::{BackoffBuilder, ExponentialBuilder};
use rand::Rng;
use snafu::OptionExt;
use tokio::sync::broadcast::{self, Receiver, Sender};
use tokio::sync::watch;
use tokio::time::{sleep, sleep_until};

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
    fn new_for_test(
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
            _ = self.refresh_candidate(node_info) => {},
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
        let builder = ExponentialBuilder::default()
            .with_min_delay(CANDIDATE_INITIAL_BACKOFF)
            .with_max_delay(CANDIDATE_MAX_BACKOFF)
            .without_max_times()
            .with_jitter();
        let mut backoff = builder.build();
        loop {
            let delay = match self.candidates.put_candidate(node_info).await {
                PutCandidateOutcome::Written | PutCandidateOutcome::PermanentFailure => {
                    backoff = builder.build();
                    CANDIDATE_REFRESH_INTERVAL
                }
                PutCandidateOutcome::TemporaryFailure => {
                    backoff.next().unwrap_or(CANDIDATE_MAX_BACKOFF)
                }
            };
            sleep(delay).await;
        }
    }

    fn terms(&self) -> MutexGuard<'_, Terms> {
        self.terms.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn with_live_term<T>(&self, f: impl FnOnce(&mut Term) -> T) -> Option<T> {
        let mut terms = self.terms();
        let term = terms.active.as_mut()?;
        let epoch = term.token.epoch();
        self.authority.if_active_epoch(epoch, || f(term))
    }

    fn publish(&self, token: FencingToken) -> Option<PublishedTerm<'_>> {
        let mut terms = self.terms();
        let terms = &mut *terms;
        let epoch = token.epoch();
        let Some(events) = &terms.events else {
            self.authority.retire_leader(epoch);
            return None;
        };
        if terms.active.is_some() {
            self.authority.retire_leader(epoch);
            return None;
        }
        self.authority.if_active_epoch(epoch, || {
            terms.active = Some(Term {
                token,
                infancy: true,
            });
            let _ = events.send(ElectionEvent::Elected(token));
            PublishedTerm {
                election: self,
                epoch,
            }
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

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use object_store::layers::mock::OperationContext;
    use object_store::{Error as StorageError, ErrorKind, ObjectStore};
    use tokio::sync::broadcast::{Receiver, error::TryRecvError};
    use tokio::task::JoinHandle;
    use tokio::time::{advance, timeout};

    use super::{
        AuthorityStatus, ElectionEvent, FencingToken, HeadStore, NodeIdentity, ObjectStoreElection,
        TakeoverOutcome,
    };
    use crate::election::object_store::AuthorityHead;
    use crate::election::object_store::test_util::{
        Backend, Call, CandidateLayer, TestClock, node_info,
    };
    use crate::error::{Error, Result};

    const SECOND_NS: i64 = 1_000_000_000;

    struct Fixture {
        backend: Backend,
        candidates: CandidateLayer,
        store: Arc<HeadStore>,
        clock: TestClock,
    }

    impl Fixture {
        async fn new() -> Self {
            let clock = TestClock::default();
            let backend = Backend::with_clock(clock.clone());
            let candidates = CandidateLayer::new(clock.clone());
            let operator =
                ObjectStore::from_parts(OperationContext::default(), Arc::new(backend.clone()))
                    .layer(candidates.clone());
            let store = Arc::new(HeadStore::new_for_test(operator, "cluster"));
            store.create_initial_head().await.unwrap();
            backend.data.lock().unwrap().calls.clear();
            Self {
                backend,
                candidates,
                store,
                clock,
            }
        }

        fn node(&self, addr: &str) -> Arc<ObjectStoreElection> {
            let clock = self.clock.reader();
            Arc::new(ObjectStoreElection::new_for_test(
                self.store.clone(),
                NodeIdentity::new(addr.into()),
                move || clock(),
            ))
        }

        fn set_wall(&self, ns: i64) {
            self.clock.set_ns(ns);
        }

        fn puts(&self) -> usize {
            self.backend
                .data
                .lock()
                .unwrap()
                .calls
                .iter()
                .filter(|call| matches!(call, Call::Put(_)))
                .count()
        }
    }

    fn campaign(election: &Arc<ObjectStoreElection>) -> JoinHandle<Result<()>> {
        let election = election.clone();
        tokio::spawn(async move { election.campaign().await })
    }

    async fn stop(election: &ObjectStoreElection, task: JoinHandle<Result<()>>) {
        election.shutdown().await;
        assert!(matches!(
            task.await.unwrap(),
            Err(Error::AuthorityClosed { .. })
        ));
    }

    async fn next_event(events: &mut Receiver<ElectionEvent>) -> ElectionEvent {
        timeout(Duration::from_secs(15), events.recv())
            .await
            .unwrap()
            .unwrap()
    }

    async fn elected(events: &mut Receiver<ElectionEvent>) -> FencingToken {
        let ElectionEvent::Elected(token) = next_event(events).await else {
            panic!("expected Elected");
        };
        token
    }

    async fn step_down(events: &mut Receiver<ElectionEvent>, expected: FencingToken) {
        let ElectionEvent::StepDown(retired) = next_event(events).await else {
            panic!("expected StepDown");
        };
        assert_eq!(retired, expected);
    }

    fn no_event(events: &mut Receiver<ElectionEvent>) {
        assert!(matches!(events.try_recv(), Err(TryRecvError::Empty)));
    }

    #[tokio::test(start_paused = true)]
    async fn test_confirmed_takeover_publishes_one_term() {
        let fixture = Fixture::new().await;
        let election = fixture.node("leader:3002");
        assert_eq!(election.identity().addr, "leader:3002");
        let mut events = election.subscribe_leader_change();
        let driver = campaign(&election);
        let concurrent_driver = campaign(&election);
        let token = elected(&mut events).await;
        assert_eq!(token.epoch(), 1);
        assert_eq!(election.current_token(), Some(token));
        assert!(election.is_leader());
        assert!(election.in_leader_infancy());
        assert!(!election.in_leader_infancy());

        let mut renew = fixture.backend.defer_next_write();
        advance(Duration::from_secs(5)).await;
        renew.arrived.notified().await;
        assert!(renew.commit(true).await);
        assert!(renew.respond());
        let mut status = election.authority.subscribe_status();
        status
            .wait_for(|status| {
                matches!(status, AuthorityStatus::Leader { deadline, .. }
            if *deadline > tokio::time::Instant::now() + Duration::from_secs(5))
            })
            .await
            .unwrap();
        no_event(&mut events);
        assert!(!election.in_leader_infancy());

        stop(&election, driver).await;
        assert!(matches!(
            concurrent_driver.await.unwrap(),
            Err(Error::AuthorityClosed { .. })
        ));
        step_down(&mut events, token).await;
        assert!(matches!(events.try_recv(), Err(TryRecvError::Closed)));
        assert!(!election.is_leader());
        assert_eq!(election.current_token(), None);
    }

    #[tokio::test(start_paused = true)]
    async fn test_takeover_applied_at_deadline_never_publishes() {
        let fixture = Fixture::new().await;
        let election = fixture.node("a");
        let mut events = election.subscribe_leader_change();
        let mut write = fixture.backend.defer_next_write();
        let driver = campaign(&election);
        write.arrived.notified().await;
        assert!(write.commit(true).await);
        assert!(write.respond());
        advance(Duration::from_secs(10)).await;
        // Observe the next round's fresh GET rather than testing before delivery.
        let read = fixture.backend.pause_next_read();
        read.arrived.notified().await;
        assert!(!election.is_leader());
        no_event(&mut events);
        assert_eq!(fixture.puts(), 1);
        assert_eq!(fixture.store.read_head().await.unwrap().head().epoch(), 1);
        stop(&election, driver).await;
    }

    #[tokio::test(start_paused = true)]
    async fn test_unknown_takeover_waits_and_rechecks_head() {
        let fixture = Fixture::new().await;
        let election = fixture.node("a");
        let mut events = election.subscribe_leader_change();
        let mut put = fixture.backend.defer_next_write();
        let driver = campaign(&election);
        put.arrived.notified().await;
        advance(Duration::from_secs(10)).await;
        let retry = fixture.backend.pause_next_read();
        retry.arrived.notified().await;
        assert_eq!(fixture.puts(), 1);
        assert!(put.commit(true).await);
        assert!(!put.respond());
        retry.release.notify_one();
        advance(Duration::from_secs(3)).await;
        assert!(!election.is_leader());
        no_event(&mut events);
        assert_eq!(fixture.puts(), 1);
        stop(&election, driver).await;
    }

    #[tokio::test(start_paused = true)]
    async fn test_renewal_unknown_steps_down_once_and_requires_higher_epoch() {
        let fixture = Fixture::new().await;
        let election = fixture.node("a");
        let driver = campaign(&election);
        let mut events = election.subscribe_leader_change();
        let token = elected(&mut events).await;
        let mut renew = fixture.backend.defer_next_write();
        advance(Duration::from_secs(5)).await;
        renew.arrived.notified().await;
        advance(Duration::from_secs(2)).await;
        step_down(&mut events, token).await;
        assert!(!election.is_leader());
        assert!(!election.in_leader_infancy());

        assert!(renew.commit(true).await);
        assert!(!renew.respond());
        advance(Duration::from_millis(500)).await;
        assert!(!election.is_leader());
        election.reset_campaign();
        no_event(&mut events);

        fixture.set_wall(12 * SECOND_NS);
        assert!(matches!(
            election.leader().await,
            Err(Error::ElectionNoLeader { .. })
        ));
        // At exactly +12s the driver must still refuse to write.
        let previous = fixture.puts();
        advance(Duration::from_secs(2)).await;
        assert_eq!(fixture.puts(), previous);
        fixture.set_wall(12 * SECOND_NS + 1);
        let next = elected(&mut events).await;
        assert_eq!(next.epoch(), 2);
        assert!(election.in_leader_infancy());
        assert!(!election.in_leader_infancy());
        stop(&election, driver).await;
        step_down(&mut events, next).await;
    }

    #[tokio::test(start_paused = true)]
    async fn test_elapsed_deadline_fences_requests_before_event_delivery() {
        let fixture = Fixture::new().await;
        let election = fixture.node("a");
        let mut events = election.subscribe_leader_change();
        let driver = campaign(&election);
        let token = elected(&mut events).await;
        // Advance past renewal and to the deadline in one step, before the
        // waiting campaign has polled its wake-up.
        advance(Duration::from_secs(10)).await;
        assert!(!election.is_leader());
        assert_eq!(election.current_token(), None);
        assert!(!election.in_leader_infancy());
        step_down(&mut events, token).await;
        election.reset_campaign();
        no_event(&mut events);
        stop(&election, driver).await;
    }

    #[tokio::test(start_paused = true)]
    async fn test_resign_clears_head_and_reset_preserves_the_remote_owner() {
        let fixture = Fixture::new().await;
        let election = fixture.node("a");
        let mut events = election.subscribe_leader_change();
        let driver = campaign(&election);
        let first = elected(&mut events).await;

        election.resign().await.unwrap();
        assert!(
            fixture
                .store
                .read_head()
                .await
                .unwrap()
                .head()
                .owner
                .is_none()
        );
        step_down(&mut events, first).await;
        election.reset_campaign();

        let second = elected(&mut events).await;
        assert_eq!(second.epoch(), 2);
        election.reset_campaign();
        election.reset_campaign();
        step_down(&mut events, second).await;
        assert_eq!(
            fixture
                .store
                .read_head()
                .await
                .unwrap()
                .head()
                .owner
                .as_ref()
                .unwrap()
                .addr,
            "a"
        );
        assert!(matches!(
            election.leader().await,
            Err(Error::ElectionNoLeader { .. })
        ));
        no_event(&mut events);
        stop(&election, driver).await;
    }

    #[tokio::test(start_paused = true)]
    async fn test_recovery_parks_campaign_until_shutdown() {
        let fixture = Fixture::new().await;
        fixture
            .backend
            .data
            .lock()
            .unwrap()
            .objects
            .remove(&fixture.store.head_path);
        let election = fixture.node("a");
        let mut events = election.subscribe_leader_change();
        let driver = campaign(&election);
        let mut status = election.authority.subscribe_status();
        status
            .wait_for(|status| *status == AuthorityStatus::RecoveryRequired)
            .await
            .unwrap();
        assert!(matches!(
            election.leader().await,
            Err(Error::AuthorityRecoveryRequired { .. })
        ));
        let calls = fixture.backend.data.lock().unwrap().calls.len();
        advance(Duration::from_secs(30)).await;
        no_event(&mut events);
        assert!(!driver.is_finished());
        assert_eq!(calls, 1);
        assert_eq!(fixture.backend.data.lock().unwrap().calls.len(), calls);
        stop(&election, driver).await;
    }

    #[tokio::test(start_paused = true)]
    async fn test_route_uses_cutoff_after_coherent_get() {
        let fixture = Fixture::new().await;
        let leader = fixture.node("leader:3002");
        let follower = fixture.node("follower:3002");
        assert!(matches!(
            follower.leader().await,
            Err(Error::ElectionNoLeader { .. })
        ));
        let mut events = leader.subscribe_leader_change();
        let driver = campaign(&leader);
        let token = elected(&mut events).await;
        fixture.set_wall(8 * SECOND_NS - 1);
        assert_eq!(&follower.leader().await.unwrap(), leader.identity());

        let read = fixture.backend.pause_next_read_response();
        let route = tokio::spawn({
            let follower = follower.clone();
            async move { follower.leader().await }
        });
        read.arrived.notified().await;
        fixture.set_wall(8 * SECOND_NS);
        read.release.notify_one();
        assert!(matches!(
            route.await.unwrap(),
            Err(Error::ElectionNoLeader { .. })
        ));
        assert!(matches!(
            follower.leader().await,
            Err(Error::ElectionNoLeader { .. })
        ));
        fixture.set_wall(11 * SECOND_NS);
        assert!(matches!(
            follower.leader().await,
            Err(Error::ElectionNoLeader { .. })
        ));

        fixture.set_wall(7 * SECOND_NS);
        leader.reset_campaign();
        step_down(&mut events, token).await;
        assert!(matches!(
            leader.leader().await,
            Err(Error::ElectionNoLeader { .. })
        ));
        assert_eq!(follower.leader().await.unwrap().addr, "leader:3002");
        assert!(!leader.is_leader());

        stop(&leader, driver).await;
        follower.shutdown().await;
    }

    #[tokio::test(start_paused = true)]
    async fn test_published_term_preserves_full_unsigned_epoch() {
        let fixture = Fixture::new().await;
        let initial = fixture.store.read_head().await.unwrap();
        let mut payload = serde_json::to_value(initial.head()).unwrap();
        payload["epoch"] = i64::MAX.into();
        payload["write_seq"] = (i64::MAX as u64 + 1).into();
        let high_epoch: AuthorityHead = serde_json::from_value(payload).unwrap();
        fixture
            .store
            .replace_head(&initial, &high_epoch)
            .await
            .unwrap();

        let election = fixture.node("a");
        let mut events = election.subscribe_leader_change();
        let driver = campaign(&election);
        let token = elected(&mut events).await;
        assert_eq!(token.epoch(), 9_223_372_036_854_775_808);
        assert_eq!(election.current_token(), Some(token));
        stop(&election, driver).await;
        step_down(&mut events, token).await;
    }

    #[tokio::test(start_paused = true)]
    async fn test_abandoned_takeover_cannot_keep_renewing_an_unpublished_term() {
        let fixture = Fixture::new().await;
        let election = fixture.node("a");
        let mut events = election.subscribe_leader_change();
        let mut put = fixture.backend.defer_next_write();
        let driver = campaign(&election);
        put.arrived.notified().await;
        driver.abort();
        assert!(driver.await.unwrap_err().is_cancelled());
        assert!(put.commit(true).await);
        assert!(put.respond());

        // Let the writer process the response before reaching the renewal timer.
        tokio::task::yield_now().await;
        assert_eq!(election.authority.status(), AuthorityStatus::Follower);
        advance(Duration::from_secs(6)).await;
        assert_eq!(fixture.puts(), 1);
        no_event(&mut events);
        assert!(!election.is_leader());
        election.shutdown().await;
    }

    #[tokio::test(start_paused = true)]
    async fn test_route_rejects_a_historical_owner_after_observing_resignation() {
        let fixture = Fixture::new().await;
        let leader = fixture.node("leader:3002");
        let follower = fixture.node("follower:3002");
        let mut events = leader.subscribe_leader_change();
        let driver = campaign(&leader);
        let token = elected(&mut events).await;
        fixture.set_wall(7 * SECOND_NS);

        let read = fixture.backend.pause_next_read_response();
        let old_route = tokio::spawn({
            let follower = follower.clone();
            async move { follower.leader().await }
        });
        read.arrived.notified().await;
        leader.resign().await.unwrap();
        step_down(&mut events, token).await;
        assert!(matches!(
            follower.leader().await,
            Err(Error::ElectionNoLeader { .. })
        ));

        read.release.notify_one();
        assert!(matches!(
            old_route.await.unwrap(),
            Err(Error::ElectionNoLeader { .. })
        ));
        stop(&leader, driver).await;
        follower.shutdown().await;
    }

    #[tokio::test(start_paused = true)]
    async fn test_campaign_retries_storage_errors_after_the_poll_interval() {
        let fixture = Fixture::new().await;
        fixture.backend.fail_next_read();
        let election = fixture.node("a");
        let mut events = election.subscribe_leader_change();
        let driver = campaign(&election);
        while fixture.backend.data.lock().unwrap().calls.is_empty() {
            tokio::task::yield_now().await;
        }
        for _ in 0..5 {
            tokio::task::yield_now().await;
        }
        assert_eq!(fixture.backend.data.lock().unwrap().calls.len(), 1);
        advance(Duration::from_millis(499)).await;
        assert_eq!(fixture.backend.data.lock().unwrap().calls.len(), 1);
        no_event(&mut events);
        let token = elected(&mut events).await;
        assert_eq!(token.epoch(), 1);
        stop(&election, driver).await;
        step_down(&mut events, token).await;
    }

    #[tokio::test(start_paused = true)]
    async fn test_dropping_an_unread_takeover_reply_retires_the_epoch() {
        let fixture = Fixture::new().await;
        let election = fixture.node("a");
        let mut events = election.subscribe_leader_change();
        let mut put = fixture.backend.defer_next_write();
        let mut driver = Box::pin(election.campaign());
        assert!(futures::poll!(&mut driver).is_pending());
        put.arrived.notified().await;
        assert!(put.commit(true).await);
        assert!(put.respond());

        let mut status = election.authority.subscribe_status();
        status
            .wait_for(|status| matches!(status, AuthorityStatus::Leader { epoch: 1, .. }))
            .await
            .unwrap();
        // Leave the completed reply in the oneshot rather than polling campaign.
        drop(driver);
        assert_eq!(election.authority.status(), AuthorityStatus::Follower);
        advance(Duration::from_secs(6)).await;
        assert_eq!(fixture.puts(), 1);
        no_event(&mut events);
        election.shutdown().await;
    }

    #[tokio::test(start_paused = true)]
    async fn test_failed_publish_retires_active_authority_epoch() {
        let fixture = Fixture::new().await;
        let election = fixture.node("a");
        let mut events = election.subscribe_leader_change();
        let TakeoverOutcome::Acquired(token) = election.authority.takeover().await.unwrap() else {
            panic!("expected Acquired");
        };
        assert!(matches!(
            election.authority.status(),
            AuthorityStatus::Leader { epoch: 1, .. }
        ));

        election.terms().events.take();
        assert!(election.publish(token).is_none());
        assert_eq!(election.authority.status(), AuthorityStatus::Follower);
        advance(Duration::from_secs(6)).await;
        assert_eq!(fixture.puts(), 1);
        assert!(matches!(events.try_recv(), Err(TryRecvError::Closed)));
        assert!(!election.is_leader());
        election.shutdown().await;
    }

    #[tokio::test(start_paused = true)]
    async fn test_publish_skips_elected_when_term_already_retired_or_closed() {
        let fixture = Fixture::new().await;
        let election = fixture.node("a");
        let mut events = election.subscribe_leader_change();

        let TakeoverOutcome::Acquired(first) = election.authority.takeover().await.unwrap() else {
            panic!("expected Acquired");
        };
        election.authority.retire_leader(first.epoch());
        assert_eq!(election.authority.status(), AuthorityStatus::Follower);
        assert!(election.publish(first).is_none());
        no_event(&mut events);
        assert!(!election.is_leader());
        assert_eq!(election.current_token(), None);
        assert!(!election.in_leader_infancy());

        fixture.set_wall(12 * SECOND_NS + 1);
        let TakeoverOutcome::Acquired(second) = election.authority.takeover().await.unwrap() else {
            panic!("expected Acquired");
        };
        assert_eq!(second.epoch(), 2);
        election.authority.shutdown().await;
        assert_eq!(election.authority.status(), AuthorityStatus::Closed);
        assert!(election.publish(second).is_none());
        no_event(&mut events);
        assert!(!election.is_leader());
        assert_eq!(election.current_token(), None);
        assert!(!election.in_leader_infancy());

        election.shutdown().await;
        assert!(matches!(events.try_recv(), Err(TryRecvError::Closed)));
    }

    #[tokio::test(start_paused = true)]
    async fn test_candidate_registration_refreshes_backs_off_with_jitter_and_cancels_on_shutdown() {
        let fixture = Fixture::new().await;
        let mut writes = fixture.candidates.subscribe_writes();

        let stale = fixture.node("stale");
        let stale_registration = tokio::spawn({
            let stale = stale.clone();
            async move { stale.register_candidate(&node_info("stale", 1)).await }
        });
        let stale_write = writes.recv().await.unwrap();
        assert_eq!(stale_write.path, "cluster/candidates/c3RhbGU.json");
        assert!(stale_write.succeeded);
        stop(&stale, stale_registration).await;
        assert!(matches!(
            stale.all_candidates().await,
            Err(Error::AuthorityClosed { .. })
        ));

        let election = fixture.node("a");
        fixture
            .candidates
            .fail_next_write(StorageError::new(ErrorKind::Unexpected, "temporary").set_temporary());
        let attempt_start = tokio::time::Instant::now();
        let registration = tokio::spawn({
            let election = election.clone();
            async move { election.register_candidate(&node_info("a", 1)).await }
        });
        let failed_write = writes.recv().await.unwrap();
        assert_eq!(failed_write.path, "cluster/candidates/YQ.json");
        assert!(!failed_write.succeeded);
        assert_eq!(
            election.all_candidates().await.unwrap()[0].addr,
            "stale",
            "temporary error prevented initial candidate write for a"
        );

        advance(Duration::from_millis(99)).await;
        assert!(writes.try_recv().is_err());

        let retried_write = writes.recv().await.unwrap();
        assert_eq!(retried_write.path, "cluster/candidates/YQ.json");
        assert!(retried_write.succeeded);
        let backoff_elapsed = attempt_start.elapsed();
        assert!(
            (Duration::from_millis(100)..=Duration::from_millis(200)).contains(&backoff_elapsed),
            "unexpected jittered backoff: {backoff_elapsed:?}"
        );
        assert_eq!(election.all_candidates().await.unwrap().len(), 2);
        let initial_body = fixture.candidates.body("cluster/candidates/YQ.json");

        // Permanent errors reset to the normal refresh interval rather than short backoff.
        let refresh_base = tokio::time::Instant::now();
        fixture.clock.set_secs(300);
        advance(Duration::from_secs(299)).await;
        assert!(writes.try_recv().is_err());
        let refreshed_write = writes.recv().await.unwrap();
        assert!(refreshed_write.succeeded);
        assert_eq!(refresh_base.elapsed(), Duration::from_secs(300));
        let refreshed_body = fixture.candidates.body("cluster/candidates/YQ.json");
        assert_ne!(initial_body, refreshed_body);

        fixture
            .candidates
            .fail_next_write(StorageError::new(ErrorKind::PermissionDenied, "denied"));
        let perm_fail_write = writes.recv().await.unwrap();
        assert!(!perm_fail_write.succeeded);
        let after_perm_fail = tokio::time::Instant::now();
        fixture.clock.set_secs(900);
        advance(Duration::from_secs(299)).await;
        assert!(writes.try_recv().is_err());
        let after_perm_recovered = writes.recv().await.unwrap();
        assert!(after_perm_recovered.succeeded);
        assert_eq!(after_perm_fail.elapsed(), Duration::from_secs(300));

        // Stale candidate is filtered out by TTL while its object remains untouched.
        assert!(
            fixture
                .candidates
                .contains("cluster/candidates/c3RhbGU.json")
        );
        let active = election.all_candidates().await.unwrap();
        assert_eq!(active.len(), 1);
        assert_eq!(active[0].addr, "a");

        let write_gate = fixture.candidates.pause_next_write();
        let writes_before = fixture.candidates.writes();
        write_gate.arrived.notified().await;

        let before_shutdown = tokio::time::Instant::now();
        stop(&election, registration).await;
        assert_eq!(
            tokio::time::Instant::now(),
            before_shutdown,
            "shutdown cancels the in-flight candidate write wait"
        );
        assert!(matches!(
            election.all_candidates().await,
            Err(Error::AuthorityClosed { .. })
        ));
        write_gate.release.notify_one();
        advance(Duration::from_secs(600)).await;
        assert_eq!(fixture.candidates.writes(), writes_before + 1);

        let restarted = fixture.node("a");
        let restarted_registration = tokio::spawn({
            let restarted = restarted.clone();
            async move { restarted.register_candidate(&node_info("a", 2)).await }
        });
        let restarted_write = writes.recv().await.unwrap();
        assert!(restarted_write.succeeded);
        assert_eq!(
            restarted.all_candidates().await.unwrap()[0].start_time_ms,
            2
        );
        stop(&restarted, restarted_registration).await;
    }
}
