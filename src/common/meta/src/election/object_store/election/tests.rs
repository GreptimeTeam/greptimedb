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
use object_store::{Error as StorageError, ErrorKind};
use tokio::sync::broadcast::{Receiver, error::TryRecvError};
use tokio::task::JoinHandle;
use tokio::time::{advance, sleep, timeout};

use super::super::tests::{Backend, Call, store};
use super::{
    AuthorityStatus, ElectionEvent, FencingToken, HeadStore, NodeIdentity, ObjectStoreElection,
    TakeoverOutcome,
};
use crate::election::MetasrvNodeInfo;
use crate::error::{Error, Result};

const SECOND_NS: i64 = 1_000_000_000;

struct Fixture {
    backend: Backend,
    store: Arc<HeadStore>,
    wall_ns: Arc<AtomicI64>,
}

impl Fixture {
    async fn new() -> Self {
        Self::with_backend(Backend::default()).await
    }

    async fn with_backend(backend: Backend) -> Self {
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

    fn set_wall_secs(&self, secs: i64) {
        self.set_wall(secs * SECOND_NS);
        self.backend.data.lock().unwrap().modified = Some(Timestamp::from_second(secs).unwrap());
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
    tokio::time::sleep(Duration::from_millis(1)).await;
    assert_eq!(fixture.backend.data.lock().unwrap().calls.len(), 1);
    advance(Duration::from_millis(498)).await;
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

fn candidate_info(addr: &str, start_time_ms: u64) -> MetasrvNodeInfo {
    MetasrvNodeInfo {
        addr: addr.into(),
        start_time_ms,
        version: "1.0".into(),
        git_commit: "test".into(),
        total_cpu_millicores: 0,
        total_memory_bytes: 0,
        cpu_usage_millicores: 0,
        memory_usage_bytes: 0,
        hostname: String::new(),
    }
}

#[tokio::test(start_paused = true)]
async fn test_candidate_registration_refreshes_backs_off_cleans_up_and_cancels_on_shutdown() {
    let fixture = Fixture::with_backend(Backend::default().with_conditional_delete()).await;

    let stale = fixture.node("stale");
    let stale_registration = tokio::spawn({
        let stale = stale.clone();
        async move { stale.register_candidate(&candidate_info("stale", 1)).await }
    });
    sleep(Duration::from_millis(1)).await;
    stop(&stale, stale_registration).await;
    assert!(matches!(
        stale.all_candidates().await,
        Err(Error::AuthorityClosed { .. })
    ));

    let election = fixture.node("a");
    fixture.backend.data.lock().unwrap().candidate_write_error =
        Some(StorageError::new(ErrorKind::Unexpected, "temporary").set_temporary());
    let registration = tokio::spawn({
        let election = election.clone();
        async move { election.register_candidate(&candidate_info("a", 1)).await }
    });
    sleep(Duration::from_millis(1)).await;
    assert_eq!(
        election.all_candidates().await.unwrap()[0].addr,
        "stale",
        "temporary error prevented initial candidate write for a"
    );

    advance(Duration::from_millis(98)).await;
    assert_eq!(fixture.backend.data.lock().unwrap().candidate_writes, 2);
    advance(Duration::from_millis(1)).await;
    sleep(Duration::from_millis(1)).await;
    assert_eq!(election.all_candidates().await.unwrap().len(), 2);
    let initial_body = fixture.backend.data.lock().unwrap().objects["cluster/candidates/YQ.json"]
        .0
        .clone();

    fixture.set_wall_secs(300);
    advance(Duration::from_secs(300)).await;
    sleep(Duration::from_millis(1)).await;
    let refreshed_body = fixture.backend.data.lock().unwrap().objects["cluster/candidates/YQ.json"]
        .0
        .clone();
    assert_ne!(initial_body, refreshed_body);

    fixture.set_wall_secs(600);
    advance(Duration::from_secs(300)).await;
    sleep(Duration::from_millis(1)).await;
    assert!(
        !fixture
            .backend
            .data
            .lock()
            .unwrap()
            .objects
            .contains_key("cluster/candidates/c3RhbGU.json")
    );
    let active = election.all_candidates().await.unwrap();
    assert_eq!(active.len(), 1);
    assert_eq!(active[0].addr, "a");

    let write = fixture.backend.pause_candidate_write();
    advance(Duration::from_secs(299)).await;
    let writes_before = fixture.backend.data.lock().unwrap().candidate_writes;
    advance(Duration::from_secs(1)).await;
    write.arrived.notified().await;

    let before = tokio::time::Instant::now();
    stop(&election, registration).await;
    assert_eq!(
        tokio::time::Instant::now(),
        before,
        "shutdown cancels the in-flight candidate write wait"
    );
    assert!(matches!(
        election.all_candidates().await,
        Err(Error::AuthorityClosed { .. })
    ));
    write.release.notify_one();
    advance(Duration::from_secs(600)).await;
    assert_eq!(
        fixture.backend.data.lock().unwrap().candidate_writes,
        writes_before + 1
    );

    let restarted = fixture.node("a");
    let restarted_registration = tokio::spawn({
        let restarted = restarted.clone();
        async move { restarted.register_candidate(&candidate_info("a", 2)).await }
    });
    sleep(Duration::from_millis(1)).await;
    assert_eq!(
        restarted.all_candidates().await.unwrap()[0].start_time_ms,
        2
    );
    stop(&restarted, restarted_registration).await;
}
