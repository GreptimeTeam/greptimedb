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

use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};
use std::time::Duration;

use object_store::layers::mock::Timestamp;
use tokio::sync::broadcast::{Receiver, error::TryRecvError};
use tokio::task::JoinHandle;
use tokio::time::{advance, timeout};

use super::super::tests::{Backend, Call, store};
use super::{AuthorityStatus, HeadStore, NodeIdentity, ObjectStoreElection};
use crate::election::{Election, LeaderChangeMessage, LeaderKey};
use crate::error::{Error, Result};

const SECOND_NS: i64 = 1_000_000_000;

struct Fixture {
    backend: Backend,
    store: Arc<HeadStore>,
    wall_ns: Arc<AtomicI64>,
}

impl Fixture {
    async fn new() -> Self {
        let backend = Backend::default();
        backend.data.lock().unwrap().modified = Some(Timestamp::from_second(0).unwrap());
        let store = Arc::new(store(&backend));
        store.create_initial_head().await.unwrap();
        backend.data.lock().unwrap().calls.clear();
        Self {
            backend,
            store,
            wall_ns: Arc::default(),
        }
    }

    fn node(&self, addr: &str) -> Arc<ObjectStoreElection> {
        let wall_ns = self.wall_ns.clone();
        Arc::new(ObjectStoreElection::new_for_test(
            self.store.clone(),
            NodeIdentity::new(addr.into()),
            move || i128::from(wall_ns.load(Ordering::Relaxed)),
        ))
    }

    fn set_wall(&self, ns: i64) {
        self.wall_ns.store(ns, Ordering::Relaxed);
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

async fn stop(election: &ObjectStoreElection, campaign: JoinHandle<Result<()>>) {
    election.shutdown().await;
    assert!(matches!(
        campaign.await.unwrap(),
        Err(Error::AuthorityClosed { .. })
    ));
}

async fn next_event(events: &mut Receiver<LeaderChangeMessage>) -> LeaderChangeMessage {
    timeout(Duration::from_secs(15), events.recv())
        .await
        .unwrap()
        .unwrap()
}

async fn elected(events: &mut Receiver<LeaderChangeMessage>) -> Arc<dyn LeaderKey> {
    let LeaderChangeMessage::Elected(term) = next_event(events).await else {
        panic!("expected Elected");
    };
    term
}

async fn step_down(events: &mut Receiver<LeaderChangeMessage>, term: &Arc<dyn LeaderKey>) {
    let LeaderChangeMessage::StepDown(retired) = next_event(events).await else {
        panic!("expected StepDown");
    };
    assert!(Arc::ptr_eq(term, &retired));
}

fn no_event(events: &mut Receiver<LeaderChangeMessage>) {
    assert!(matches!(events.try_recv(), Err(TryRecvError::Empty)));
}

#[tokio::test(start_paused = true)]
async fn test_confirmed_takeover_publishes_one_term() {
    let fixture = Fixture::new().await;
    let election = fixture.node("leader:3002");
    let mut events = election.subscribe_leader_change();
    let driver = campaign(&election);
    let concurrent_driver = campaign(&election);
    let term = elected(&mut events).await;
    assert_eq!(term.revision(), 1);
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
    step_down(&mut events, &term).await;
    assert!(matches!(events.try_recv(), Err(TryRecvError::Closed)));
    assert!(!election.is_leader());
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
    let term = elected(&mut events).await;
    let mut renew = fixture.backend.defer_next_write();
    advance(Duration::from_secs(5)).await;
    renew.arrived.notified().await;
    advance(Duration::from_secs(2)).await;
    step_down(&mut events, &term).await;
    assert!(!election.is_leader());
    assert!(!election.in_leader_infancy());

    assert!(renew.commit(true).await);
    assert!(!renew.respond());
    advance(Duration::from_millis(500)).await;
    assert!(!election.is_leader());
    election.reset_campaign().await;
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
    assert_eq!(next.revision(), 2);
    assert!(election.in_leader_infancy());
    assert!(!election.in_leader_infancy());
    stop(&election, driver).await;
    step_down(&mut events, &next).await;
}

#[tokio::test(start_paused = true)]
async fn test_elapsed_deadline_fences_requests_before_event_delivery() {
    let fixture = Fixture::new().await;
    let election = fixture.node("a");
    let mut events = election.subscribe_leader_change();
    let driver = campaign(&election);
    let term = elected(&mut events).await;
    // Advance past renewal and to the deadline in one step, before the
    // waiting campaign has polled its wake-up.
    advance(Duration::from_secs(10)).await;
    assert!(!election.is_leader());
    assert!(!election.in_leader_infancy());
    step_down(&mut events, &term).await;
    election.reset_campaign().await;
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
    step_down(&mut events, &first).await;
    election.reset_campaign().await;

    let second = elected(&mut events).await;
    assert_eq!(second.revision(), 2);
    election.reset_campaign().await;
    election.reset_campaign().await;
    step_down(&mut events, &second).await;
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
    let term = elected(&mut events).await;
    fixture.set_wall(8 * SECOND_NS - 1);
    assert_eq!(follower.leader().await.unwrap().0, "leader:3002");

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
    leader.reset_campaign().await;
    step_down(&mut events, &term).await;
    assert!(matches!(
        leader.leader().await,
        Err(Error::ElectionNoLeader { .. })
    ));
    assert_eq!(follower.leader().await.unwrap().0, "leader:3002");
    assert!(!leader.is_leader());

    stop(&leader, driver).await;
    follower.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn test_leader_key_preserves_full_unsigned_epoch() {
    let fixture = Fixture::new().await;
    let initial = fixture.store.read_head().await.unwrap();
    let high_epoch = super::super::AuthorityHead::decode(
        br#"{"format_version":1,"owner":null,"epoch":9223372036854775807,"lease_deadline_ms":0,"write_seq":9223372036854775807}"#,
    )
    .unwrap();
    fixture
        .store
        .replace_head(&initial, &high_epoch)
        .await
        .unwrap();

    let election = fixture.node("a");
    let mut events = election.subscribe_leader_change();
    let driver = campaign(&election);
    let term = elected(&mut events).await;
    assert!(term.key().ends_with(b":9223372036854775808"));
    stop(&election, driver).await;
    step_down(&mut events, &term).await;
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

    // Let the writer handle the response before reaching the renewal timer.
    tokio::time::sleep(Duration::from_millis(1)).await;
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
    let term = elected(&mut events).await;
    fixture.set_wall(7 * SECOND_NS);

    let read = fixture.backend.pause_next_read_response();
    let old_route = tokio::spawn({
        let follower = follower.clone();
        async move { follower.leader().await }
    });
    read.arrived.notified().await;
    leader.resign().await.unwrap();
    step_down(&mut events, &term).await;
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
    tokio::time::sleep(Duration::from_millis(1)).await;
    assert_eq!(fixture.backend.data.lock().unwrap().calls.len(), 1);
    advance(Duration::from_millis(498)).await;
    assert_eq!(fixture.backend.data.lock().unwrap().calls.len(), 1);
    no_event(&mut events);
    let term = elected(&mut events).await;
    assert_eq!(term.revision(), 1);
    stop(&election, driver).await;
    step_down(&mut events, &term).await;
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
async fn test_readiness_matches_the_full_live_term() {
    let fixture = Fixture::new().await;
    let election = fixture.node("a");
    let gate = election.leader_term_gate().unwrap();
    gate.require_readiness();
    let mut events = election.subscribe_leader_change();
    let driver = campaign(&election);
    let key = elected(&mut events).await;
    let term = key.term().unwrap();
    assert_eq!(gate.current_term(), Some(term));
    assert!(!election.is_leader());
    assert!(!gate.mark_ready(crate::election::LeaderTerm {
        incarnation_id: uuid::Uuid::new_v4(),
        ..term
    }));
    assert!(!gate.mark_ready(crate::election::LeaderTerm {
        epoch: term.epoch + (1 << 63),
        ..term
    }));
    assert!(!election.is_leader());
    assert!(gate.mark_ready(term));
    assert!(election.is_leader());
    assert!(!election.in_leader_infancy());

    advance(Duration::from_secs(10)).await;
    assert!(!election.is_leader());
    assert!(!gate.mark_ready(term));
    step_down(&mut events, &key).await;
    stop(&election, driver).await;
}
