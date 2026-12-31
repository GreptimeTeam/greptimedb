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

use std::future::Future;
use std::task::Poll;

use common_error::ext::{ErrorExt, RetryHint};
use common_error::status_code::StatusCode;
use object_store::{Error as StorageError, ErrorKind};
use tokio::time::advance;

use super::*;
use crate::election::object_store::head::CommitTail;
use crate::election::object_store::test_util::{
    ALT_SHA256, Backend, Call, SAMPLE_SHA256, TestClock, sample_tail, store,
};

const CAPACITY: usize = 2;

struct Fixture {
    backend: Backend,
    store: Arc<HeadStore>,
    clock: TestClock,
}

impl Fixture {
    async fn new() -> Self {
        let backend = Backend::default();
        let store = Arc::new(store(&backend));
        store.create_initial_head().await.unwrap();
        let fixture = Self {
            backend,
            store,
            clock: TestClock::default(),
        };
        fixture.clear_calls();
        fixture
    }

    fn node(&self, addr: &str) -> Arc<Authority> {
        let clock = self.clock.reader();
        Arc::new(Authority::start(
            Arc::new(store(&self.backend)),
            NodeIdentity::new(addr.into()),
            move || clock(),
            CAPACITY,
            tokio::spawn,
        ))
    }

    fn clear_calls(&self) {
        self.backend.data.lock().unwrap().calls.clear();
    }

    fn puts(&self) -> Vec<AuthorityHead> {
        self.backend
            .data
            .lock()
            .unwrap()
            .calls
            .iter()
            .filter_map(|call| match call {
                Call::Get(_) => None,
                Call::Put(head) => Some(head.clone()),
            })
            .collect()
    }

    fn order(&self) -> Vec<&'static str> {
        self.backend
            .data
            .lock()
            .unwrap()
            .calls
            .iter()
            .map(|call| match call {
                Call::Get(_) => "GET",
                Call::Put(_) => "PUT",
            })
            .collect()
    }

    async fn expire_stored_lease(&self, extra_ns: i64) {
        let head = self.store.read_head().await.unwrap();
        let modified = head
            .metadata()
            .last_modified()
            .unwrap()
            .into_inner()
            .as_nanosecond();
        let at = modified + (LEASE + CLOCK_GUARD).as_nanos() as i128;
        self.clock.set_ns(i64::try_from(at).unwrap() + extra_ns);
    }

    async fn replace_remotely(&self, update: impl FnOnce(AuthorityHead) -> AuthorityHead) {
        let base = self.store.read_head().await.unwrap();
        let head = update(base.head().clone());
        self.store.replace_head(&base, &head).await.unwrap();
    }

    async fn write_head_for_test(&self, update: impl FnOnce(AuthorityHead) -> AuthorityHead) {
        let head = update(self.store.read_head().await.unwrap().head().clone());
        self.store
            .operator
            .write(&self.store.head_path, head.encode().unwrap())
            .await
            .unwrap();
        self.clear_calls();
    }

    async fn write_tail_for_test(&self, writes: u64, tail: CommitTail) {
        self.write_head_for_test(|mut head| {
            for _ in 0..writes {
                head = head.with_next_write_seq().unwrap();
            }
            head.with_commit_tail_for_test(tail).unwrap()
        })
        .await;
    }

    fn put_raw_head_bytes(&self, bytes: Vec<u8>, version: &str) {
        let mut data = self.backend.data.lock().unwrap();
        let (body, metadata) = data.objects.get_mut(&self.store.head_path).unwrap();
        let mut builder = metadata.clone().into_builder();
        builder
            .set_file(bytes.len() as u64)
            .etag(format!("\"{version}\""))
            .version(version);
        *body = bytes;
        *metadata = builder.build();
        data.calls.clear();
    }
}

async fn acquire(node: &Authority) -> FencingToken {
    let TakeoverOutcome::Acquired(token) = node.takeover().await.unwrap() else {
        panic!("Head must be acquirable");
    };
    token
}

async fn renew(
    node: &Authority,
    token: FencingToken,
    precondition: AuthorityPrecondition,
) -> Result<()> {
    node.mutate(&token, precondition, AuthorityMutation::Renew)
        .await
}

fn takeover_task(node: &Arc<Authority>) -> JoinHandle<Result<TakeoverOutcome>> {
    let node = node.clone();
    tokio::spawn(async move { node.takeover().await })
}

fn renew_task(node: &Arc<Authority>, token: FencingToken) -> JoinHandle<Result<()>> {
    let node = node.clone();
    tokio::spawn(async move { renew(&node, token, AuthorityPrecondition::Any).await })
}

fn resign_task(node: &Arc<Authority>, token: FencingToken) -> JoinHandle<Result<()>> {
    let node = node.clone();
    tokio::spawn(async move { node.resign(&token).await })
}

fn head_task(node: &Arc<Authority>) -> JoinHandle<Result<AuthorityState>> {
    let node = node.clone();
    tokio::spawn(async move { node.head().await })
}

fn assert_rejected<T: std::fmt::Debug>(result: Result<T>) {
    assert!(
        matches!(result, Err(Error::AuthorityRejected { .. })),
        "{result:?}"
    );
}

fn assert_write_seq_mismatch(result: Result<()>, expected: u64, actual: u64) {
    let error = result.unwrap_err();
    assert!(
        matches!(
            error,
            Error::AuthorityWriteSeqMismatch {
                expected: error_expected,
                actual: error_actual,
                ..
            } if error_expected == expected && error_actual == actual
        ),
        "{error:?}"
    );
    assert_eq!(error.status_code(), StatusCode::RequestOutdated);
    assert_eq!(error.retry_hint(), RetryHint::NonRetryable);
}

fn assert_unknown<T: std::fmt::Debug>(result: Result<T>) {
    assert!(
        matches!(result, Err(Error::AuthorityUnknown { .. })),
        "{result:?}"
    );
}

fn assert_closed<T: std::fmt::Debug>(result: Result<T>) {
    assert!(
        matches!(result, Err(Error::AuthorityClosed { .. })),
        "{result:?}"
    );
}

async fn fill_queue(
    node: &Authority,
    token: FencingToken,
    precondition: AuthorityPrecondition,
) -> Vec<Pin<Box<impl Future<Output = Result<()>> + '_>>> {
    let mut pending = Vec::new();
    for _ in 0..CAPACITY {
        let mut request = Box::pin(renew(node, token, precondition));
        assert!(matches!(futures::poll!(&mut request), Poll::Pending));
        pending.push(request);
    }
    assert_eq!(node.request_tx.capacity(), 0);
    pending
}

#[tokio::test(start_paused = true)]
async fn empty_head_can_be_acquired_and_resigned() {
    let fixture = Fixture::new().await;
    let leader = fixture.node("a");
    let candidate = fixture.node("b");
    let token = acquire(&leader).await;
    assert_eq!(token.epoch(), 1);
    let head = leader.head().await.unwrap();
    assert_eq!(head.head().owner.as_ref(), Some(&leader.inner.identity));
    assert!(head.metadata().etag().is_some());
    assert!(head.metadata().last_modified().is_some());
    leader.resign(&token).await.unwrap();
    let head = leader.head().await.unwrap();
    assert!(head.head().owner.is_none());
    assert_eq!((head.head().epoch(), head.head().write_seq()), (1, 2));
    assert_eq!(leader.status(), AuthorityStatus::Follower);
    assert_eq!(acquire(&candidate).await.epoch(), 2);
    leader.shutdown().await;
    candidate.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn takeover_requires_strictly_more_than_twelve_seconds() {
    let fixture = Fixture::new().await;
    let original = fixture.node("same-address");
    let replacement = fixture.node("same-address");
    let token = acquire(&original).await;
    original.shutdown().await;
    fixture.expire_stored_lease(0).await;
    fixture.clear_calls();
    assert_eq!(
        replacement.takeover().await.unwrap(),
        TakeoverOutcome::NotEligible
    );
    assert_eq!(fixture.order(), ["GET"]);
    assert_rejected(renew(&replacement, token, AuthorityPrecondition::Any).await);
    fixture.expire_stored_lease(1).await;
    let new_token = acquire(&replacement).await;
    assert_eq!(new_token.epoch(), token.epoch() + 1);
    let head = replacement.head().await.unwrap();
    let owner = head.head().owner.as_ref().unwrap();
    assert_eq!(owner.addr, original.inner.identity.addr);
    assert_ne!(owner.incarnation_id, original.inner.identity.incarnation_id);
    fixture.clear_calls();
    assert_rejected(renew(&replacement, token, AuthorityPrecondition::Any).await);
    assert!(fixture.puts().is_empty());
    replacement.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn candidates_racing_the_same_version_have_one_winner() {
    let fixture = Fixture::new().await;
    let first = fixture.node("first");
    let second = fixture.node("second");
    let mut first_put = fixture.backend.defer_next_write();
    let first_result = takeover_task(&first);
    first_put.arrived.notified().await;
    let mut second_put = fixture.backend.defer_next_write();
    let second_result = takeover_task(&second);
    second_put.arrived.notified().await;
    assert_eq!(fixture.order(), ["GET", "PUT", "GET", "PUT"]);
    assert!(first_put.commit(true).await);
    assert!(!second_put.commit(true).await);
    assert!(first_put.respond());
    assert!(second_put.respond());
    assert!(matches!(
        first_result.await.unwrap().unwrap(),
        TakeoverOutcome::Acquired(_)
    ));
    let error = second_result.await.unwrap().unwrap_err();
    assert_eq!(
        error.authority_storage_error().unwrap().kind(),
        ErrorKind::ConditionNotMatch
    );
    assert_eq!(fixture.order(), ["GET", "PUT", "GET", "PUT", "GET"]);
    assert_eq!(second.status(), AuthorityStatus::Follower);
    first.shutdown().await;
    second.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn temporary_conflict_returns_before_deadline_without_replaying_put() {
    let fixture = Fixture::new().await;
    let node = fixture.node("a");
    let token = acquire(&node).await;
    let (_, deadline) = node.status().term().unwrap();
    let base = fixture.store.read_head().await.unwrap();
    fixture.clear_calls();
    fixture.backend.fail_next_write(
        StorageError::new(ErrorKind::Conflict, "injected conditional conflict").set_temporary(),
    );

    let error = renew(&node, token, AuthorityPrecondition::Any)
        .await
        .unwrap_err();
    assert!(matches!(error, Error::AuthorityStorage { .. }), "{error:?}");
    let source = error.authority_storage_error().unwrap();
    assert_eq!(source.kind(), ErrorKind::Conflict);
    assert!(source.is_temporary());
    assert!(Instant::now() < deadline);
    assert_eq!(fixture.order(), ["GET", "PUT", "GET"]);
    let observed = fixture.store.read_head().await.unwrap();
    assert_eq!(observed.head(), base.head());
    assert!(
        fixture
            .store
            .same_version(base.metadata(), observed.metadata())
            .unwrap()
    );
    assert_eq!(node.status(), AuthorityStatus::Follower);
    node.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn same_address_with_another_uuid_cannot_write_an_existing_term() {
    let fixture = Fixture::new().await;
    let leader = fixture.node("same-address");
    let token = acquire(&leader).await;
    fixture
        .replace_remotely(|head| {
            let mut next = head.with_next_write_seq().unwrap();
            next.owner = Some(NodeIdentity::new("same-address".into()));
            next
        })
        .await;
    fixture.clear_calls();
    assert!(matches!(
        renew(&leader, token, AuthorityPrecondition::Any).await,
        Err(Error::AuthorityHistoryConflict { .. })
    ));
    assert_eq!(fixture.order(), ["GET"]);
    assert_halted(&fixture, &leader, token).await;
    leader.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn resigned_epoch_cannot_regain_ownership() {
    let fixture = Fixture::new().await;
    let node = fixture.node("a");
    let token = acquire(&node).await;
    let delayed = fixture.backend.pause_next_read_response();
    let read = head_task(&node);
    delayed.arrived.notified().await;
    node.resign(&token).await.unwrap();
    delayed.release.notify_one();
    let before = read.await.unwrap().unwrap();
    assert!(!node.is_current_owner(&before).unwrap());

    // Restoring the old owner would let it publish another batch in the retired term.
    fixture
        .write_head_for_test(|head| {
            let mut next = head.with_next_write_seq().unwrap();
            next.owner = before.head().owner.clone();
            next.lease_deadline_ms = before.head().lease_deadline_ms;
            next
        })
        .await;
    assert!(matches!(
        node.head().await,
        Err(Error::AuthorityHistoryConflict { .. })
    ));
    assert_halted(&fixture, &node, token).await;
    node.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn overflow_is_rejected_before_put() {
    for (counter, owner, epoch) in [
        (
            "epoch",
            Some(NodeIdentity::new("existing".into())),
            u64::MAX,
        ),
        ("write_seq", None, 1_u64),
    ] {
        let fixture = Fixture::new().await;
        fixture
            .replace_remotely(|head| {
                let mut json = serde_json::to_value(head).unwrap();
                json["owner"] = serde_json::to_value(owner).unwrap();
                json["epoch"] = epoch.into();
                json["write_seq"] = u64::MAX.into();
                AuthorityHead::decode(&serde_json::to_vec(&json).unwrap()).unwrap()
            })
            .await;
        fixture.expire_stored_lease(1).await;
        let node = fixture.node("a");
        fixture.clear_calls();
        let error = node.takeover().await.unwrap_err();
        assert!(matches!(
            error,
            Error::AuthorityOverflow {
                counter: actual,
                ..
            } if actual == counter
        ));
        assert_eq!(fixture.order(), ["GET"]);
        node.shutdown().await;
    }
}

#[tokio::test(start_paused = true)]
async fn write_seq_mismatch_rejects_put_without_retiring_term() {
    let fixture = Fixture::new().await;
    let node = fixture.node("a");
    let token = acquire(&node).await;
    let active = node.status();
    fixture.clear_calls();

    assert_write_seq_mismatch(
        renew(&node, token, AuthorityPrecondition::WriteSeq(0)).await,
        0,
        1,
    );
    assert_eq!(fixture.order(), ["GET"]);
    assert_eq!(node.status(), active);

    renew(&node, token, AuthorityPrecondition::WriteSeq(1))
        .await
        .unwrap();
    assert_eq!(fixture.order(), ["GET", "GET", "PUT"]);
    assert_eq!(fixture.puts()[0].write_seq(), 2);
    node.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn due_renewal_overtakes_a_prepared_request_and_a_full_queue() {
    let fixture = Fixture::new().await;
    let node = fixture.node("a");
    let token = acquire(&node).await;
    fixture.clear_calls();
    advance(RENEW_INTERVAL - Duration::from_millis(200)).await;
    let read = fixture.backend.pause_next_read();
    let condition = AuthorityPrecondition::WriteSeq(1);
    let mut prepared = Box::pin(renew(&node, token, condition));
    assert!(futures::poll!(&mut prepared).is_pending());
    read.arrived.notified().await;
    let waiting = fill_queue(&node, token, condition).await;
    let mut scheduled = fixture.backend.defer_next_write();

    advance(Duration::from_millis(200)).await;
    read.release.notify_one();
    scheduled.arrived.notified().await;
    assert_eq!(fixture.order(), ["GET", "GET", "PUT"]);
    assert!(scheduled.commit(true).await);
    assert!(scheduled.respond());
    assert_write_seq_mismatch(prepared.await, 1, 2);
    for request in waiting {
        assert_write_seq_mismatch(request.await, 1, 2);
    }
    assert_eq!(fixture.order(), ["GET", "GET", "PUT", "GET", "GET", "GET"]);
    let puts = fixture.puts();
    assert_eq!((puts[0].epoch(), puts[0].write_seq()), (1, 2));
    node.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn a_preparation_timeout_crossing_renewal_retries_against_the_renewed_head() {
    let fixture = Fixture::new().await;
    let node = fixture.node("a");
    let token = acquire(&node).await;
    fixture.clear_calls();
    advance(RENEW_INTERVAL - Duration::from_millis(200)).await;
    let read = fixture.backend.pause_next_read();
    let mut scheduled = fixture.backend.defer_next_write();
    let mut queued = Box::pin(renew(&node, token, AuthorityPrecondition::WriteSeq(1)));
    assert!(futures::poll!(&mut queued).is_pending());
    read.arrived.notified().await;

    advance(GET_TIMEOUT).await;
    scheduled.arrived.notified().await;
    assert_eq!(fixture.order(), ["GET", "GET", "PUT"]);
    assert!(scheduled.commit(true).await);
    assert!(scheduled.respond());
    assert_write_seq_mismatch(queued.await, 1, 2);
    assert_eq!(fixture.order(), ["GET", "GET", "PUT", "GET"]);
    node.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn renewal_does_not_overlap_an_authorized_put() {
    let fixture = Fixture::new().await;
    let node = fixture.node("a");
    let token = acquire(&node).await;
    fixture.clear_calls();
    advance(Duration::from_secs(4)).await;
    let mut ordinary = fixture.backend.defer_next_write();
    let pending = renew_task(&node, token);
    ordinary.arrived.notified().await;
    let sent = Instant::now();
    let scheduled = fixture.backend.defer_next_write();
    advance(Duration::from_secs(1)).await;
    assert_eq!(fixture.order(), ["GET", "PUT"]);
    assert!(ordinary.commit(true).await);
    assert_eq!(node.head().await.unwrap().head(), &fixture.puts()[0]);
    assert!(ordinary.respond());
    pending.await.unwrap().unwrap();
    assert_eq!(
        node.status(),
        AuthorityStatus::Leader {
            epoch: 1,
            deadline: sent + LEASE
        }
    );

    advance(Duration::from_secs(4)).await;
    scheduled.arrived.notified().await;
    assert_eq!(fixture.order(), ["GET", "PUT", "GET", "GET", "PUT"]);
    assert_eq!(fixture.puts()[1].write_seq(), 3);
    node.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn first_takeover_get_times_out_without_put() {
    let fixture = Fixture::new().await;
    let node = fixture.node("a");
    let read = fixture.backend.pause_next_read();
    let attempt = takeover_task(&node);
    read.arrived.notified().await;
    advance(GET_TIMEOUT - Duration::from_millis(1)).await;
    assert!(!attempt.is_finished());
    advance(Duration::from_millis(1)).await;
    assert!(matches!(
        attempt.await.unwrap(),
        Err(Error::AuthorityTimeout {
            operation: "read",
            ..
        })
    ));
    assert_eq!(fixture.order(), ["GET"]);
    assert_eq!(node.status(), AuthorityStatus::Follower);
    node.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn shutdown_interrupts_the_first_takeover_get_without_put() {
    let fixture = Fixture::new().await;
    let node = fixture.node("a");
    let read = fixture.backend.pause_next_read();
    let attempt = takeover_task(&node);
    read.arrived.notified().await;
    node.shutdown().await;
    assert_closed(attempt.await.unwrap());
    assert_eq!(fixture.order(), ["GET"]);
    assert!(node.writer_task.lock().await.is_none());
}

#[tokio::test(start_paused = true)]
async fn takeover_success_at_deadline_does_not_issue_a_token() {
    let fixture = Fixture::new().await;
    let node = fixture.node("a");
    let mut put = fixture.backend.defer_next_write();
    let attempt = takeover_task(&node);
    put.arrived.notified().await;
    assert!(put.commit(true).await);

    assert!(put.respond());
    advance(LEASE).await;
    assert_eq!(
        attempt.await.unwrap().unwrap(),
        TakeoverOutcome::AppliedButInactive
    );
    assert_eq!(node.status(), AuthorityStatus::Follower);
    assert_eq!(fixture.order(), ["GET", "PUT"]);
    node.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn renewal_success_at_deadline_stays_applied_but_retires_once() {
    let fixture = Fixture::new().await;
    let node = fixture.node("a");
    let token = acquire(&node).await;
    let mut status = node.inner.status_tx.subscribe();
    fixture.clear_calls();
    let mut put = fixture.backend.defer_next_write();
    let attempt = renew_task(&node, token);
    put.arrived.notified().await;
    let waiting = fill_queue(&node, token, AuthorityPrecondition::Any).await;
    assert!(put.commit(true).await);

    assert!(put.respond());
    advance(LEASE).await;
    attempt.await.unwrap().unwrap();
    status.changed().await.unwrap();
    assert_eq!(*status.borrow_and_update(), AuthorityStatus::Follower);
    for request in waiting {
        assert_rejected(request.await);
    }
    advance(LEASE).await;
    assert!(!status.has_changed().unwrap());
    assert_eq!(fixture.order(), ["GET", "PUT"]);
    node.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn same_base_takeover_cannot_claim_an_earlier_late_put() {
    let fixture = Fixture::new().await;
    let node = fixture.node("a");
    let mut first = fixture.backend.defer_next_write();
    let a = takeover_task(&node);
    first.arrived.notified().await;
    advance(LEASE).await;
    assert_unknown(a.await.unwrap());
    assert_eq!(node.status(), AuthorityStatus::Follower);

    let mut second = fixture.backend.defer_next_write();
    let b = takeover_task(&node);
    second.arrived.notified().await;
    assert_eq!(fixture.puts()[0], fixture.puts()[1]);
    assert!(first.commit(true).await);
    assert!(!first.respond(), "the first client has stopped waiting");
    advance(Duration::from_secs(2)).await;
    assert_unknown(b.await.unwrap());
    assert!(
        !second.commit(true).await,
        "the late first PUT won the same CAS"
    );
    assert!(!second.respond());
    assert_eq!(node.status(), AuthorityStatus::Follower);

    // The ambiguity belongs to the old base version. A new version can be attributed.
    fixture.expire_stored_lease(1).await;
    let mut later = fixture.backend.defer_next_write();
    let c = takeover_task(&node);
    later.arrived.notified().await;
    assert!(later.commit(true).await);
    drop(later);
    assert!(
        matches!(c.await.unwrap().unwrap(), TakeoverOutcome::Acquired(token) if token.epoch() == 2)
    );
    node.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn unchanged_version_stays_unknown_through_readback_backoff() {
    let fixture = Fixture::new().await;
    let node = fixture.node("a");
    let put = fixture.backend.defer_next_write();
    let attempt = takeover_task(&node);
    put.arrived.notified().await;
    let start = Instant::now();
    assert_unknown(attempt.await.unwrap());
    let reads: Vec<_> = fixture
        .backend
        .data
        .lock()
        .unwrap()
        .calls
        .iter()
        .filter_map(|call| match call {
            Call::Get(at) => Some(*at),
            Call::Put(_) => None,
        })
        .collect();
    assert_eq!(&fixture.order()[..3], ["GET", "PUT", "GET"]);
    let mut previous = start;
    for (&at, delay) in reads[1..].iter().zip([2_000, 50, 100, 200, 400, 400]) {
        let actual = at - previous;
        // Tokio's timer wheel can round a deadline up to the next millisecond.
        assert!(
            (Duration::from_millis(delay)..=Duration::from_millis(delay + 1)).contains(&actual)
        );
        previous = at;
    }
    assert!(reads.len() > 7);
    assert!(reads.last().unwrap() < &(start + LEASE));
    assert!(start.elapsed() >= LEASE);
    assert_eq!(fixture.puts().len(), 1);
    assert_eq!(node.status(), AuthorityStatus::Follower);
    node.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn a_higher_epoch_cannot_confirm_a_superseded_put() {
    let fixture = Fixture::new().await;
    let node = fixture.node("a");
    let mut put = fixture.backend.defer_next_write();
    let attempt = takeover_task(&node);
    put.arrived.notified().await;
    assert!(put.commit(true).await);
    fixture
        .replace_remotely(|head| {
            let mut next = head
                .with_next_epoch()
                .unwrap()
                .with_next_write_seq()
                .unwrap();
            next.owner = Some(NodeIdentity::new("b".into()));
            next
        })
        .await;
    drop(put);
    let error = attempt.await.unwrap().unwrap_err();
    assert!(matches!(error, Error::AuthorityUnknown { .. }));
    assert_eq!(
        error.authority_storage_error().unwrap().kind(),
        ErrorKind::Unexpected
    );
    assert_eq!(node.status(), AuthorityStatus::Follower);
    assert_eq!(node.head().await.unwrap().head().epoch(), 2);
    assert_eq!(fixture.puts().len(), 2);
    node.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn missing_head_during_readback_requires_recovery_and_keeps_unknown() {
    let fixture = Fixture::new().await;
    let node = fixture.node("a");
    let _put = fixture.backend.defer_next_write();
    let attempt = takeover_task(&node);
    _put.arrived.notified().await;
    fixture.backend.data.lock().unwrap().objects.clear();
    advance(Duration::from_secs(2)).await;
    assert_unknown(attempt.await.unwrap());
    assert_eq!(node.status(), AuthorityStatus::RecoveryRequired);
    assert_eq!(fixture.order(), ["GET", "PUT", "GET"]);
    assert!(matches!(
        node.takeover().await,
        Err(Error::AuthorityRecoveryRequired { .. })
    ));
    assert!(matches!(
        node.head().await,
        Err(Error::AuthorityRecoveryRequired { .. })
    ));
    assert_eq!(fixture.order(), ["GET", "PUT", "GET"]);
    node.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn a_coherent_resign_readback_can_confirm_after_a_successor_is_observed() {
    let fixture = Fixture::new().await;
    let node = fixture.node("a");
    let candidate = fixture.node("b");
    let token = acquire(&node).await;
    let mut resign = fixture.backend.defer_next_write();
    let pending = resign_task(&node, token);
    resign.arrived.notified().await;
    assert!(resign.commit(true).await);

    let readback = fixture.backend.pause_next_read_response();
    drop(resign);
    readback.arrived.notified().await;
    assert_eq!(acquire(&candidate).await.epoch(), 2);
    assert_eq!(fixture.puts().len(), 3);
    fixture
        .write_tail_for_test(1, sample_tail(1, 2, 296, SAMPLE_SHA256))
        .await;
    let successor = node.head().await.unwrap();
    assert_eq!(successor.head().epoch(), 2);
    readback.release.notify_one();
    pending.await.unwrap().unwrap();
    assert_eq!(node.status(), AuthorityStatus::Follower);
    assert!(node.is_current_owner(&successor).unwrap());
    assert_eq!(fixture.order(), ["GET"]);
    node.shutdown().await;
    candidate.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn confirmed_write_survives_a_missing_head_on_the_next_read() {
    let fixture = Fixture::new().await;
    let node = fixture.node("a");
    let token = acquire(&node).await;
    let mut put = fixture.backend.defer_next_write();
    let mutation = renew_task(&node, token);
    put.arrived.notified().await;
    assert!(put.commit(true).await);
    fixture.backend.data.lock().unwrap().objects.clear();
    assert!(matches!(
        node.head().await,
        Err(Error::AuthorityMissing { .. })
    ));
    assert_eq!(node.status(), AuthorityStatus::RecoveryRequired);
    assert!(put.respond());
    mutation.await.unwrap().unwrap();
    assert_eq!(node.status(), AuthorityStatus::RecoveryRequired);
    assert_eq!(fixture.puts().len(), 2);
    node.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn late_confirmation_of_unknown_renewal_does_not_restore_term() {
    let fixture = Fixture::new().await;
    let node = fixture.node("a");
    let token = acquire(&node).await;
    let mut status = node.inner.status_tx.subscribe();
    fixture.clear_calls();
    let mut put = fixture.backend.defer_next_write();
    let attempt = renew_task(&node, token);
    put.arrived.notified().await;
    let waiting = fill_queue(&node, token, AuthorityPrecondition::Any).await;

    advance(Duration::from_secs(2)).await;
    status.changed().await.unwrap();
    assert_eq!(*status.borrow_and_update(), AuthorityStatus::Follower);
    assert_eq!(fixture.order(), ["GET", "PUT", "GET"]);
    assert!(put.commit(true).await);
    assert!(!put.respond());
    advance(Duration::from_millis(50)).await;
    attempt.await.unwrap().unwrap();
    for request in waiting {
        assert_rejected(request.await);
    }
    assert!(!status.has_changed().unwrap());
    assert_eq!(fixture.order(), ["GET", "PUT", "GET", "GET"]);
    node.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn confirmed_write_invalidates_its_base_even_when_refresh_fails() {
    let fixture = Fixture::new().await;
    let node = fixture.node("a");
    let token = acquire(&node).await;
    fixture.clear_calls();
    let mut put = fixture.backend.defer_next_write();
    let first = renew_task(&node, token);
    put.arrived.notified().await;
    assert!(put.commit(true).await);
    fixture.backend.fail_next_read();
    assert!(put.respond());
    first.await.unwrap().unwrap();
    assert_eq!(fixture.order(), ["GET", "PUT"]);

    let error = renew(&node, token, AuthorityPrecondition::Any)
        .await
        .unwrap_err();
    assert_eq!(
        error.authority_storage_error().unwrap().kind(),
        ErrorKind::PermissionDenied
    );
    assert_eq!(fixture.order(), ["GET", "PUT", "GET"]);
    assert_eq!(node.status(), AuthorityStatus::Follower);
    assert_eq!(
        fixture.store.read_head().await.unwrap().head().write_seq(),
        2
    );
    assert_rejected(renew(&node, token, AuthorityPrecondition::WriteSeq(2)).await);
    assert_eq!(fixture.order(), ["GET", "PUT", "GET", "GET"]);
    node.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn confirmed_write_rejects_a_rolled_back_snapshot() {
    let fixture = Fixture::new().await;
    let node = fixture.node("a");
    let token = acquire(&node).await;
    let stale = fixture.backend.data.lock().unwrap().objects.clone();
    renew(&node, token, AuthorityPrecondition::Any)
        .await
        .unwrap();
    fixture.clear_calls();
    fixture.backend.data.lock().unwrap().objects = stale;

    let error = renew(&node, token, AuthorityPrecondition::Any)
        .await
        .unwrap_err();
    assert!(matches!(error, Error::AuthorityMetadata { .. }));
    assert_eq!(fixture.order(), ["GET"]);
    assert_eq!(node.status(), AuthorityStatus::Follower);
    node.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn regressing_epoch_without_a_tail_change_remains_a_snapshot_error() {
    let fixture = Fixture::new().await;
    let node = fixture.node("a");
    let first = acquire(&node).await;
    node.resign(&first).await.unwrap();
    let mut older = fixture.store.read_head().await.unwrap().head().clone();
    let second = acquire(&node).await;

    // The prior epoch is stale even at an equal or higher write_seq.
    for _ in 0..2 {
        older = older.with_next_write_seq().unwrap();
        fixture.write_head_for_test(|_| older.clone()).await;
        assert!(matches!(
            node.head().await,
            Err(Error::AuthorityMetadata { .. })
        ));
        assert_eq!(node.if_active_epoch(second.epoch(), || ()), Some(()));
    }
    node.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn failed_prepare_get_retires_both_renewal_paths_once() {
    for scheduled in [false, true] {
        let fixture = Fixture::new().await;
        let node = fixture.node("a");
        let token = acquire(&node).await;
        let (_, deadline) = node.status().term().unwrap();
        let mut status = node.inner.status_tx.subscribe();
        fixture.clear_calls();
        fixture.backend.fail_next_read();

        if scheduled {
            advance(RENEW_INTERVAL).await;
        } else {
            let error = renew(&node, token, AuthorityPrecondition::Any)
                .await
                .unwrap_err();
            assert_eq!(
                error.authority_storage_error().unwrap().kind(),
                ErrorKind::PermissionDenied
            );
            assert_eq!(node.status(), AuthorityStatus::Follower);
        }

        status.changed().await.unwrap();
        assert_eq!(*status.borrow_and_update(), AuthorityStatus::Follower);
        assert!(Instant::now() < deadline);
        assert_rejected(renew(&node, token, AuthorityPrecondition::Any).await);
        advance(LEASE).await;
        assert!(!status.has_changed().unwrap());
        assert_eq!(fixture.order(), ["GET"]);
        node.shutdown().await;
    }
}

#[tokio::test(start_paused = true)]
async fn renewal_retries_a_timed_out_prepare_get_with_the_original_deadline() {
    for scheduled in [false, true] {
        let fixture = Fixture::new().await;
        let node = fixture.node("a");
        let token = acquire(&node).await;
        let active = node.status();
        let (epoch, original_deadline) = active.term().unwrap();
        let mut status = node.inner.status_tx.subscribe();
        fixture.clear_calls();
        let read = fixture.backend.pause_next_read();
        let mut put = fixture.backend.defer_next_write();
        let attempt = if scheduled {
            advance(RENEW_INTERVAL).await;
            None
        } else {
            Some(renew_task(&node, token))
        };
        read.arrived.notified().await;
        let started_at = Instant::now();

        // A regression that retires on the first timeout must fail in virtual time.
        tokio::time::timeout(Duration::from_secs(2), put.arrived.notified())
            .await
            .unwrap();
        assert!(started_at.elapsed() > GET_TIMEOUT);
        assert_eq!(fixture.order(), ["GET", "GET", "PUT"]);
        assert_eq!(node.status(), active);
        assert_eq!(
            (fixture.puts()[0].epoch(), fixture.puts()[0].write_seq()),
            (epoch, 2)
        );
        assert!(put.commit(true).await);
        assert!(put.respond());

        status.changed().await.unwrap();
        assert!(matches!(
            *status.borrow_and_update(),
            AuthorityStatus::Leader { epoch: renewed, deadline }
                if renewed == epoch && deadline > original_deadline
        ));
        if let Some(attempt) = attempt {
            attempt.await.unwrap().unwrap();
        }
        node.shutdown().await;
    }
}

#[tokio::test(start_paused = true)]
async fn renewal_retries_a_temporary_prepare_get_error() {
    let fixture = Fixture::new().await;
    let node = fixture.node("a");
    let token = acquire(&node).await;
    fixture.clear_calls();
    fixture.backend.fail_next_read_with(
        StorageError::new(ErrorKind::Unexpected, "injected temporary read error").set_temporary(),
    );

    renew(&node, token, AuthorityPrecondition::Any)
        .await
        .unwrap();
    assert_eq!(fixture.order(), ["GET", "GET", "PUT"]);
    let head = &fixture.puts()[0];
    assert_eq!((head.epoch(), head.write_seq()), (token.epoch(), 2));
    node.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn renewal_prepare_timeouts_exhaust_the_budget_without_a_put() {
    let fixture = Fixture::new().await;
    let node = fixture.node("a");
    let token = acquire(&node).await;
    let (_, deadline) = node.status().term().unwrap();
    let budget_end = deadline - Duration::from_secs(1);
    let mut status = node.inner.status_tx.subscribe();
    fixture.clear_calls();
    let first = fixture.backend.pause_next_read();
    for _ in 0..10 {
        fixture.backend.pause_next_read();
    }
    advance(RENEW_INTERVAL).await;
    first.arrived.notified().await;
    status.changed().await.unwrap();

    assert_eq!(*status.borrow_and_update(), AuthorityStatus::Follower);
    assert!(Instant::now() >= budget_end && Instant::now() < deadline);
    assert_rejected(renew(&node, token, AuthorityPrecondition::Any).await);
    let order = fixture.order();
    assert!(order.len() > 1);
    assert!(order.iter().all(|request| *request == "GET"));
    assert!(
        fixture
            .backend
            .data
            .lock()
            .unwrap()
            .calls
            .iter()
            .all(|call| matches!(call, Call::Get(started_at) if *started_at < budget_end))
    );
    node.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn conditional_resign_rejects_mismatched_sequence_without_retiring_term() {
    let fixture = Fixture::new().await;
    let node = fixture.node("a");
    let token = acquire(&node).await;
    let active = node.status();
    let before = node.head().await.unwrap();
    fixture.clear_calls();

    for expected in [0, 2] {
        let result = node
            .mutate(
                &token,
                AuthorityPrecondition::WriteSeq(expected),
                AuthorityMutation::Resign,
            )
            .await;
        assert_write_seq_mismatch(result, expected, 1);
        assert_eq!(node.status(), active);
    }
    assert_eq!(fixture.order(), ["GET", "GET"]);
    let after = node.head().await.unwrap();
    assert_eq!(before.head(), after.head());
    assert!(
        fixture
            .store
            .same_version(before.metadata(), after.metadata())
            .unwrap()
    );
    renew(&node, token, AuthorityPrecondition::WriteSeq(1))
        .await
        .unwrap();
    assert_eq!(fixture.puts().len(), 1);
    assert_eq!(fixture.puts()[0].epoch(), token.epoch());
    node.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn conditional_resign_stops_admission_at_put_authorization() {
    let fixture = Fixture::new().await;
    let node = fixture.node("a");
    let token = acquire(&node).await;
    let active = node.status();
    let (epoch, deadline) = active.term().unwrap();
    fixture.clear_calls();
    let read = fixture.backend.pause_next_read();
    let mut put = fixture.backend.defer_next_write();
    let mut resign = Box::pin(node.mutate(
        &token,
        AuthorityPrecondition::WriteSeq(1),
        AuthorityMutation::Resign,
    ));
    assert!(futures::poll!(&mut resign).is_pending());
    read.arrived.notified().await;
    assert_eq!(node.status(), active);
    let waiting = fill_queue(&node, token, AuthorityPrecondition::Any).await;

    read.release.notify_one();
    put.arrived.notified().await;
    assert_eq!(
        node.status(),
        AuthorityStatus::Resigning { epoch, deadline }
    );
    assert_rejected(renew(&node, token, AuthorityPrecondition::Any).await);
    for request in waiting {
        assert_rejected(request.await);
    }
    assert_eq!(fixture.order(), ["GET", "PUT"]);
    assert!(put.commit(true).await);
    assert!(put.respond());
    resign.await.unwrap();
    assert_eq!(node.status(), AuthorityStatus::Follower);
    let head = node.head().await.unwrap();
    assert!(head.head().owner.is_none());
    assert_eq!((head.head().epoch(), head.head().write_seq()), (epoch, 2));
    node.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn conditional_resign_rechecks_sequence_after_a_due_renewal() {
    let fixture = Fixture::new().await;
    let node = fixture.node("a");
    let token = acquire(&node).await;
    fixture.clear_calls();
    advance(RENEW_INTERVAL - Duration::from_millis(200)).await;
    let read = fixture.backend.pause_next_read();
    let mut resign = Box::pin(node.mutate(
        &token,
        AuthorityPrecondition::WriteSeq(1),
        AuthorityMutation::Resign,
    ));
    assert!(futures::poll!(&mut resign).is_pending());
    read.arrived.notified().await;

    advance(Duration::from_millis(200)).await;
    read.release.notify_one();
    assert_write_seq_mismatch(resign.await, 1, 2);
    assert_eq!(fixture.order(), ["GET", "GET", "PUT", "GET"]);
    assert!(fixture.puts()[0].owner.is_some());
    assert!(
        matches!(node.status(), AuthorityStatus::Leader { epoch, .. } if epoch == token.epoch())
    );
    node.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn resign_cancels_a_preparing_get_before_authorization() {
    let fixture = Fixture::new().await;
    let node = fixture.node("a");
    let token = acquire(&node).await;
    fixture.clear_calls();
    let read = fixture.backend.pause_next_read();
    let prepared = renew_task(&node, token);
    read.arrived.notified().await;
    node.resign(&token).await.unwrap();
    assert_rejected(prepared.await.unwrap());
    assert_eq!(fixture.order(), ["GET", "GET", "PUT"]);
    let writes = fixture.puts();
    assert!(writes[0].owner.is_none());
    assert_eq!(node.status(), AuthorityStatus::Follower);
    node.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn resign_wins_before_a_full_queue_can_authorize_a_put() {
    let fixture = Fixture::new().await;
    let node = fixture.node("a");
    let token = acquire(&node).await;
    fixture.clear_calls();
    let waiting = fill_queue(&node, token, AuthorityPrecondition::Any).await;
    let mut resign = Box::pin(node.resign(&token));
    assert!(futures::poll!(&mut resign).is_pending());
    assert!(matches!(node.status(), AuthorityStatus::Resigning { .. }));
    resign.await.unwrap();
    for request in waiting {
        assert_rejected(request.await);
    }
    assert_eq!(fixture.order(), ["GET", "PUT"]);
    assert!(fixture.puts()[0].owner.is_none());
    node.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn resign_stops_full_queue_but_preserves_authorized_put_results() {
    for outcome in ["applied", "failed", "unknown"] {
        let fixture = Fixture::new().await;
        let node = fixture.node("a");
        let token = acquire(&node).await;
        let mut put = fixture.backend.defer_next_write();
        let sent = renew_task(&node, token);
        put.arrived.notified().await;
        let waiting = fill_queue(&node, token, AuthorityPrecondition::Any).await;
        let mut resign = Box::pin(node.resign(&token));
        assert!(futures::poll!(&mut resign).is_pending());
        assert!(matches!(
            node.status(),
            AuthorityStatus::Resigning { epoch: 1, .. }
        ));

        match outcome {
            "applied" => {
                assert!(put.commit(true).await);
                assert!(put.respond());
                sent.await.unwrap().unwrap();
                resign.await.unwrap();
                let writes = fixture.puts();
                assert_eq!(writes.len(), 3);
                assert!(writes[2].owner.is_none());
                assert_eq!((writes[2].epoch(), writes[2].write_seq()), (1, 3));
            }
            "failed" => {
                assert!(!put.commit(false).await);
                assert!(put.respond());
                let error = sent.await.unwrap().unwrap_err();
                assert_eq!(
                    error.authority_storage_error().unwrap().kind(),
                    ErrorKind::PermissionDenied
                );
                assert_rejected(resign.await);
                assert_eq!(fixture.puts().len(), 2);
            }
            _ => {
                advance(LEASE).await;
                assert_unknown(sent.await.unwrap());
                assert_rejected(resign.await);
                assert_eq!(fixture.puts().len(), 2);
            }
        }
        for request in waiting {
            assert_rejected(request.await);
        }
        assert_eq!(node.status(), AuthorityStatus::Follower);
        node.shutdown().await;
    }
}

#[tokio::test(start_paused = true)]
async fn resignation_does_not_discard_a_takeover_queued_after_retirement() {
    let fixture = Fixture::new().await;
    let node = fixture.node("a");
    let token = acquire(&node).await;
    let mut put = fixture.backend.defer_next_write();
    let sent = renew_task(&node, token);
    put.arrived.notified().await;
    let mut resign = Box::pin(node.resign(&token));
    assert!(futures::poll!(&mut resign).is_pending());

    advance(Duration::from_secs(2)).await;
    node.inner
        .wait_until(|status| status == AuthorityStatus::Follower)
        .await;
    fixture.expire_stored_lease(1).await;
    let mut takeover = Box::pin(node.takeover());
    assert!(futures::poll!(&mut takeover).is_pending());
    assert_eq!(node.request_tx.capacity(), CAPACITY - 1);

    advance(Duration::from_secs(8)).await;
    assert_unknown(sent.await.unwrap());
    assert_rejected(resign.await);
    assert!(
        matches!(takeover.await.unwrap(), TakeoverOutcome::Acquired(token) if token.epoch() == 2)
    );
    assert!(!put.commit(true).await);
    assert!(!put.respond());
    node.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn resign_freezes_old_deadline_while_scheduled_renewal_is_in_flight() {
    let fixture = Fixture::new().await;
    let node = fixture.node("a");
    let token = acquire(&node).await;
    let AuthorityStatus::Leader { deadline, .. } = node.status() else {
        panic!("acquisition must activate the term");
    };
    let mut renewing = fixture.backend.defer_next_write();
    advance(RENEW_INTERVAL).await;
    renewing.arrived.notified().await;
    assert!(renewing.commit(true).await);
    let reading_to_resign = fixture.backend.pause_next_read();
    let mut resign = Box::pin(node.resign(&token));
    assert!(futures::poll!(&mut resign).is_pending());

    assert!(renewing.respond());
    // A paused process can observe success after the PUT timer, before the old deadline.
    advance(deadline - Instant::now() - Duration::from_secs(1)).await;
    reading_to_resign.arrived.notified().await;
    assert_eq!(
        node.status(),
        AuthorityStatus::Resigning { epoch: 1, deadline }
    );
    reading_to_resign.release.notify_one();
    assert!(matches!(
        resign.await,
        Err(Error::AuthorityTimeout {
            operation: "write budget",
            ..
        })
    ));
    assert_eq!(fixture.puts().len(), 2);
    assert_eq!(node.status(), AuthorityStatus::Follower);
    node.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn shutdown_closes_a_full_queue_and_preserves_unknown_in_flight_put() {
    let fixture = Fixture::new().await;
    let node = fixture.node("a");
    let token = acquire(&node).await;
    fixture.clear_calls();
    let mut put = fixture.backend.defer_next_write();
    let sent = renew_task(&node, token);
    put.arrived.notified().await;
    let waiting = fill_queue(&node, token, AuthorityPrecondition::Any).await;
    let mut blocked_send = Box::pin(renew(&node, token, AuthorityPrecondition::Any));
    assert!(futures::poll!(&mut blocked_send).is_pending());

    tokio::join!(node.shutdown(), node.shutdown());
    assert_unknown(sent.await.unwrap());
    assert_closed(blocked_send.await);
    for request in waiting {
        assert_closed(request.await);
    }
    assert!(node.writer_task.lock().await.is_none());
    assert_eq!(node.status(), AuthorityStatus::Closed);
    assert_eq!(fixture.order(), ["GET", "PUT"]);
    assert!(
        put.commit(true).await,
        "the simulated server can finish after shutdown"
    );
    assert!(!put.respond());
    let head = fixture.store.read_head().await.unwrap();
    assert_eq!(head.head().owner.as_ref(), Some(&node.inner.identity));
    assert_eq!(head.head().write_seq(), 2);
}

#[tokio::test(start_paused = true)]
async fn status_publication_holds_the_transition_lock() {
    use std::task::{Context, Wake, Waker};

    // watch wakes the registered waiter synchronously during publication. On this
    // single-threaded runtime only the publishing transition can hold the lock.
    struct CheckLock(Arc<Inner>);
    impl Wake for CheckLock {
        fn wake(self: Arc<Self>) {
            assert!(matches!(
                self.0.control.try_lock(),
                Err(std::sync::TryLockError::WouldBlock)
            ));
        }
    }

    let fixture = Fixture::new().await;
    let node = fixture.node("a");
    let mut status = node.subscribe_status();
    let waker = Waker::from(Arc::new(CheckLock(node.inner.clone())));
    let mut changed = Box::pin(status.changed());
    assert!(
        changed
            .as_mut()
            .poll(&mut Context::from_waker(&waker))
            .is_pending()
    );
    node.shutdown().await;
    changed.await.unwrap();
    assert_eq!(*status.borrow_and_update(), AuthorityStatus::Closed);
}

#[tokio::test(start_paused = true)]
async fn shutdown_preserves_a_put_response_ready_at_cancellation() {
    let fixture = Fixture::new().await;
    let node = fixture.node("a");
    let token = acquire(&node).await;
    let mut put = fixture.backend.defer_next_write();
    let sent = renew_task(&node, token);
    put.arrived.notified().await;
    assert!(put.commit(true).await);
    assert!(put.respond());
    node.shutdown().await;
    sent.await.unwrap().unwrap();
    assert_eq!(node.status(), AuthorityStatus::Closed);
    assert!(node.writer_task.lock().await.is_none());
    assert_eq!(fixture.puts().len(), 2);
}

#[tokio::test(start_paused = true)]
async fn shutdown_cancels_renewal_preparation() {
    let fixture = Fixture::new().await;
    let node = fixture.node("a");
    let token = acquire(&node).await;
    fixture.clear_calls();
    let read = fixture.backend.pause_next_read();
    let renewal = renew_task(&node, token);
    read.arrived.notified().await;
    node.shutdown().await;
    assert_closed(renewal.await.unwrap());
    assert_eq!(node.status(), AuthorityStatus::Closed);
    assert_eq!(fixture.order(), ["GET"]);
}

#[tokio::test(start_paused = true)]
async fn shutdown_cancels_resign_preparation_and_keeps_the_stored_owner() {
    let fixture = Fixture::new().await;
    let node = fixture.node("a");
    let token = acquire(&node).await;
    let read = fixture.backend.pause_next_read();
    let resign = resign_task(&node, token);
    read.arrived.notified().await;
    node.shutdown().await;
    assert_closed(resign.await.unwrap());
    assert!(node.writer_task.lock().await.is_none());
    assert_eq!(fixture.puts().len(), 1);
    let head = fixture.store.read_head().await.unwrap();
    assert_eq!(head.head().owner.as_ref(), Some(&node.inner.identity));
}

#[tokio::test(start_paused = true)]
async fn election_preserves_commit_tail_across_terms() {
    let fixture = Fixture::new().await;
    fixture.store.probe_conditional_writes().await.unwrap();
    let first = fixture.node("first");
    let second = fixture.node("second");

    let token = acquire(&first).await;
    let expected_tail = sample_tail(1, token.epoch(), 296, SAMPLE_SHA256);
    fixture.write_tail_for_test(1, expected_tail.clone()).await;

    renew(&first, token, AuthorityPrecondition::Any)
        .await
        .unwrap();
    first.resign(&token).await.unwrap();
    let resigned = fixture.store.read_head().await.unwrap();
    assert!(resigned.head().owner.is_none());
    assert_eq!(resigned.head().commit_tail(), &expected_tail);

    let successor = acquire(&second).await;
    assert_eq!(successor.epoch(), token.epoch() + 1);
    renew(&second, successor, AuthorityPrecondition::Any)
        .await
        .unwrap();
    let state = second.head().await.unwrap();
    assert_eq!(state.head().epoch(), successor.epoch());
    assert_eq!(state.head().commit_tail(), &expected_tail);
    first.shutdown().await;
    second.shutdown().await;
}

async fn assert_halted(fixture: &Fixture, node: &Authority, token: FencingToken) {
    assert_eq!(node.status(), AuthorityStatus::RecoveryRequired);
    assert_eq!(node.if_active_epoch(token.epoch(), || ()), None);
    fixture.clear_calls();
    for rejected in [
        renew(node, token, AuthorityPrecondition::Any).await,
        node.takeover().await.map(|_| ()),
        node.head().await.map(|_| ()),
    ] {
        assert!(matches!(
            rejected,
            Err(Error::AuthorityRecoveryRequired { .. })
        ));
    }
    assert!(fixture.order().is_empty());
}

#[tokio::test(start_paused = true)]
async fn confirmed_renewal_halts_on_conflicting_observed_history() {
    // The final GET can be compatible with the renewal even when the first one was not.
    for (extra_writes, commits, advance_again) in [
        (0, 1, false),
        (1, 2, false),
        (1, 1, true),
        (0, 1, true),
        (1, 2, true),
    ] {
        let fixture = Fixture::new().await;
        let node = fixture.node("a");
        let token = acquire(&node).await;
        let mut put = fixture.backend.defer_next_write();
        let renewal = renew_task(&node, token);
        put.arrived.notified().await;
        assert!(put.commit(true).await);

        let tail = sample_tail(commits, token.epoch(), 296, SAMPLE_SHA256);
        fixture
            .write_tail_for_test(extra_writes, tail.clone())
            .await;
        let observed = node.head().await.unwrap();
        assert_eq!(observed.head().commit_tail(), &tail);
        assert_eq!(node.if_active_epoch(token.epoch(), || ()), Some(()));
        let latest = if advance_again {
            fixture
                .write_head_for_test(|head| head.with_next_write_seq().unwrap())
                .await;
            let latest = node.head().await.unwrap();
            assert_eq!(
                latest.head(),
                &observed.head().clone().with_next_write_seq().unwrap()
            );
            assert_eq!(node.if_active_epoch(token.epoch(), || ()), Some(()));
            latest
        } else {
            observed
        };
        let status = node.subscribe_status();

        assert!(put.respond());
        renewal.await.unwrap().unwrap();
        assert_eq!(fixture.order(), ["GET"]);
        node.inner.update(|control, _| {
            assert_eq!(control.snapshot.as_ref().unwrap().head(), latest.head())
        });
        if commits > extra_writes {
            assert_halted(&fixture, &node, token).await;
            assert_eq!(*status.borrow(), AuthorityStatus::RecoveryRequired);
        } else {
            assert_eq!(node.if_active_epoch(token.epoch(), || ()), Some(()));
        }
        node.shutdown().await;
    }
}

#[tokio::test(start_paused = true)]
async fn confirmed_renewal_halts_on_conflicting_resignation() {
    #[derive(Clone, Copy)]
    enum Scenario {
        Resigned,
        ResignedThenTakeover,
        ExactThenResigned,
        IncoherentVersion,
        DeadlineChanged,
    }

    for scenario in [
        Scenario::Resigned,
        Scenario::ResignedThenTakeover,
        Scenario::ExactThenResigned,
        Scenario::IncoherentVersion,
        Scenario::DeadlineChanged,
    ] {
        let fixture = Fixture::new().await;
        let node = fixture.node("a");
        let token = acquire(&node).await;
        let mut put = fixture.backend.defer_next_write();
        let renewal = renew_task(&node, token);
        put.arrived.notified().await;
        assert!(put.commit(true).await);

        let exact = if matches!(
            scenario,
            Scenario::ExactThenResigned | Scenario::IncoherentVersion
        ) {
            let exact = node.head().await.unwrap();
            assert_eq!(exact.head().write_seq(), 2);
            assert_eq!(exact.head().owner.as_ref(), Some(&node.inner.identity));
            assert_eq!(node.head().await.unwrap().head(), exact.head());
            Some(exact)
        } else {
            None
        };

        // A conflicting payload reusing the observed conditional version is not recovery evidence.
        if matches!(scenario, Scenario::IncoherentVersion) {
            let exact = exact.as_ref().unwrap();
            let mut bogus = exact.head().clone();
            bogus.owner = None;
            bogus.lease_deadline_ms = 0;
            fixture
                .put_raw_head_bytes(bogus.encode().unwrap(), exact.metadata().version().unwrap());
        } else {
            fixture
                .write_head_for_test(|mut head| {
                    if matches!(scenario, Scenario::DeadlineChanged) {
                        head.lease_deadline_ms ^= 1;
                    } else {
                        head.owner = None;
                        head.lease_deadline_ms = 0;
                    }
                    head
                })
                .await;
        }

        let latest = if let Some(exact) = exact {
            assert!(matches!(
                node.head().await,
                Err(Error::AuthorityMetadata { .. })
            ));
            assert_eq!(node.if_active_epoch(token.epoch(), || ()), Some(()));
            exact
        } else {
            let observed = node.head().await.unwrap();
            if matches!(scenario, Scenario::DeadlineChanged) {
                assert_eq!(node.if_active_epoch(token.epoch(), || ()), Some(()));
            } else {
                assert!(observed.head().owner.is_none());
                assert_eq!(node.status(), AuthorityStatus::Follower);
                assert_eq!(node.if_active_epoch(token.epoch(), || ()), None);
            }
            if matches!(scenario, Scenario::ResignedThenTakeover) {
                fixture
                    .write_head_for_test(|head| {
                        let mut next = head
                            .with_next_epoch()
                            .unwrap()
                            .with_next_write_seq()
                            .unwrap();
                        next.owner = Some(NodeIdentity::new("b".into()));
                        next
                    })
                    .await;
                let latest = node.head().await.unwrap();
                assert_eq!(latest.head().epoch(), token.epoch() + 1);
                assert_eq!(node.status(), AuthorityStatus::Follower);
                latest
            } else {
                observed
            }
        };
        assert_ne!(node.status(), AuthorityStatus::RecoveryRequired);
        let status = node.subscribe_status();

        assert!(put.respond());
        renewal.await.unwrap().unwrap();
        assert_eq!(fixture.order(), ["GET"]);
        node.inner.update(|control, _| {
            assert_eq!(control.snapshot.as_ref().unwrap().head(), latest.head())
        });
        if matches!(scenario, Scenario::IncoherentVersion) {
            assert_eq!(node.if_active_epoch(token.epoch(), || ()), Some(()));
        } else {
            assert_eq!(*status.borrow(), AuthorityStatus::RecoveryRequired);
            assert_halted(&fixture, &node, token).await;
        }
        node.shutdown().await;
    }
}

#[tokio::test(start_paused = true)]
async fn impossible_head_history_halts_authority_on_read() {
    // Ordinary decode failures preserve their read context without halting the leader.
    let fixture = Fixture::new().await;
    let node = fixture.node("a");
    let token = acquire(&node).await;
    let valid_json = serde_json::to_value(fixture.store.read_head().await.unwrap().head()).unwrap();
    let mut bad_version = valid_json.clone();
    bad_version["format_version"] = 2.into();
    let mut bad_tail = valid_json;
    bad_tail["committed_sequence"] = 1.into();
    for raw in [
        b"{".to_vec(),
        serde_json::to_vec(&bad_version).unwrap(),
        serde_json::to_vec(&bad_tail).unwrap(),
    ] {
        fixture.put_raw_head_bytes(raw, "corrupt");
        let error = node.head().await.unwrap_err();
        assert!(
            matches!(error, Error::AuthorityReadHead { .. }),
            "{error:?}"
        );
        assert_eq!(error.status_code(), StatusCode::IllegalState);
        assert!(error.to_string().contains(&fixture.store.head_path));
        assert_eq!(node.if_active_epoch(token.epoch(), || ()), Some(()));
    }
    node.shutdown().await;

    // Impossible write counts halt the authority whether caught in decode or against the floor.
    for (renew_first, resign, write_seq, commits) in [
        (false, false, 2_u64, 2_u64),
        (true, false, 3, 2),
        (false, true, 2, 1),
    ] {
        let fixture = Fixture::new().await;
        let node = fixture.node("a");
        let token = acquire(&node).await;
        if renew_first {
            renew(&node, token, AuthorityPrecondition::Any)
                .await
                .unwrap();
        }
        let trusted = fixture.store.read_head().await.unwrap().head().clone();
        let mut payload = serde_json::to_value(&trusted).unwrap();
        if resign {
            payload["owner"] = serde_json::Value::Null;
            payload["lease_deadline_ms"] = 0.into();
        }
        payload["write_seq"] = write_seq.into();
        payload["committed_sequence"] = commits.into();
        payload["last_batch"] = serde_json::json!({
            "sequence": commits,
            "epoch": token.epoch(),
            "length": 296,
            "sha256": SAMPLE_SHA256,
        });
        let mut status_rx = node.subscribe_status();
        fixture.put_raw_head_bytes(serde_json::to_vec(&payload).unwrap(), "impossible");

        let error = node.head().await.unwrap_err();
        assert_eq!(fixture.order(), ["GET"]);
        assert!(
            matches!(error, Error::AuthorityHistoryConflict { .. }),
            "{error:?}"
        );
        assert_eq!(error.status_code(), StatusCode::IllegalState);
        assert_eq!(error.retry_hint(), RetryHint::NonRetryable);
        assert_eq!(
            *status_rx.borrow_and_update(),
            AuthorityStatus::RecoveryRequired
        );
        node.inner
            .update(|control, _| assert_eq!(control.snapshot.as_ref().unwrap().head(), &trusted));
        assert_halted(&fixture, &node, token).await;
        node.shutdown().await;
        status_rx.changed().await.unwrap();
        assert_eq!(*status_rx.borrow_and_update(), AuthorityStatus::Closed);
    }
}

#[tokio::test(start_paused = true)]
async fn renewal_readback_checks_observations_while_the_response_is_delayed() {
    #[derive(Clone, Copy)]
    enum Scenario {
        CompatibleCommit,
        ConflictingCommitThenAdvance,
        ResignedThenTakeover,
    }

    for scenario in [
        Scenario::CompatibleCommit,
        Scenario::ConflictingCommitThenAdvance,
        Scenario::ResignedThenTakeover,
    ] {
        let fixture = Fixture::new().await;
        let node = fixture.node("a");
        let token = acquire(&node).await;
        let mut put = fixture.backend.defer_next_write();
        let renewal = renew_task(&node, token);
        put.arrived.notified().await;
        assert!(put.commit(true).await);
        let readback = fixture.backend.pause_next_read_response();
        drop(put);
        readback.arrived.notified().await;

        // A distinct Head at the renewal's write_seq conflicts. A commit one write later is legal.
        match scenario {
            Scenario::CompatibleCommit | Scenario::ConflictingCommitThenAdvance => {
                let extra_writes = u64::from(matches!(scenario, Scenario::CompatibleCommit));
                let tail = sample_tail(1, token.epoch(), 296, SAMPLE_SHA256);
                fixture.write_tail_for_test(extra_writes, tail).await;
            }
            Scenario::ResignedThenTakeover => {
                fixture
                    .write_head_for_test(|mut head| {
                        head.owner = None;
                        head.lease_deadline_ms = 0;
                        head
                    })
                    .await;
            }
        }
        node.head().await.unwrap();
        fixture
            .write_head_for_test(|head| {
                let mut next = head.with_next_write_seq().unwrap();
                if matches!(scenario, Scenario::ResignedThenTakeover) {
                    next = next.with_next_epoch().unwrap();
                    next.owner = Some(NodeIdentity::new("b".into()));
                }
                next
            })
            .await;
        let latest = node.head().await.unwrap();
        let status = node.subscribe_status();
        readback.release.notify_one();
        renewal.await.unwrap().unwrap();
        assert_eq!(fixture.order(), ["GET"]);
        node.inner.update(|control, _| {
            assert_eq!(control.snapshot.as_ref().unwrap().head(), latest.head())
        });
        if matches!(scenario, Scenario::CompatibleCommit) {
            assert_eq!(node.status(), AuthorityStatus::Follower);
        } else {
            assert_eq!(*status.borrow(), AuthorityStatus::RecoveryRequired);
            assert_halted(&fixture, &node, token).await;
        }
        node.shutdown().await;
    }
}

#[tokio::test(start_paused = true)]
async fn unconfirmed_renewal_cannot_poison_the_next_takeover() {
    for (apply, expected_error) in [
        (false, Some(ErrorKind::PermissionDenied)),
        (true, Some(ErrorKind::ConditionNotMatch)),
        (true, None),
    ] {
        let fixture = Fixture::new().await;
        let node = fixture.node("a");
        let token = acquire(&node).await;
        let mut put = fixture.backend.defer_next_write();
        let renewal = renew_task(&node, token);
        put.arrived.notified().await;
        let tail = sample_tail(1, token.epoch(), 296, SAMPLE_SHA256);
        fixture.write_tail_for_test(1, tail.clone()).await;
        assert_eq!(node.head().await.unwrap().head().commit_tail(), &tail);
        assert!(!put.commit(apply).await);
        if let Some(expected) = expected_error {
            assert!(put.respond());
            let error = renewal.await.unwrap().unwrap_err();
            assert_eq!(error.authority_storage_error().unwrap().kind(), expected);
        } else {
            drop(put);
            assert_unknown(renewal.await.unwrap());
        }
        assert!(fixture.puts().is_empty());
        assert_eq!(node.status(), AuthorityStatus::Follower);
        fixture.expire_stored_lease(1).await;
        assert_eq!(acquire(&node).await.epoch(), token.epoch() + 1);
        assert_eq!(node.head().await.unwrap().head().commit_tail(), &tail);
        node.shutdown().await;
    }

    // A candidate conflict captured on a rejected same-sequence GET must also clear if
    // the PUT response is lost and read-back never confirms the target.
    let fixture = Fixture::new().await;
    let node = fixture.node("a");
    let other = fixture.node("b");
    let token = acquire(&node).await;
    let mut put = fixture.backend.defer_next_write();
    let renewal = renew_task(&node, token);
    put.arrived.notified().await;
    assert!(put.commit(true).await);
    assert_eq!(node.head().await.unwrap().head().write_seq(), 2);
    fixture
        .write_head_for_test(|mut head| {
            head.owner = None;
            head.lease_deadline_ms = 0;
            head
        })
        .await;
    assert!(matches!(
        node.head().await,
        Err(Error::AuthorityMetadata { .. })
    ));
    drop(put);
    assert_unknown(renewal.await.unwrap());
    assert!(fixture.puts().is_empty());
    assert_eq!(node.status(), AuthorityStatus::Follower);
    assert_eq!(acquire(&other).await.epoch(), token.epoch() + 1);
    assert_eq!(node.head().await.unwrap().head().epoch(), token.epoch() + 1);
    node.shutdown().await;
    other.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn delayed_reads_distinguish_valid_history_from_floor_regression() {
    let fixture = Fixture::new().await;
    let node = fixture.node("a");
    let slow_initial = fixture.backend.pause_next_read_response();
    let valid_delayed = head_task(&node);
    slow_initial.arrived.notified().await;

    let token = acquire(&node).await;
    fixture
        .write_tail_for_test(3, sample_tail(3, 1, 296, ALT_SHA256))
        .await;
    let slow_seq3 = fixture.backend.pause_next_read_response();
    let conflicting_delayed = head_task(&node);
    slow_seq3.arrived.notified().await;

    let tail_2 = sample_tail(2, 1, 296, SAMPLE_SHA256);
    fixture.write_tail_for_test(1, tail_2.clone()).await;
    assert_eq!(node.head().await.unwrap().head().commit_tail(), &tail_2);

    // The delayed initial read leaves leadership and the observed commit tail intact.
    slow_initial.release.notify_one();
    assert_eq!(
        valid_delayed.await.unwrap().unwrap().head(),
        &AuthorityHead::initial()
    );
    assert_eq!(node.if_active_epoch(token.epoch(), || 42), Some(42));
    renew(&node, token, AuthorityPrecondition::Any)
        .await
        .unwrap();
    assert_eq!(
        fixture
            .store
            .read_head()
            .await
            .unwrap()
            .head()
            .commit_tail(),
        &tail_2
    );

    // Earlier write_seq carrying higher committed_sequence proves floor regression and halts service.
    slow_seq3.release.notify_one();
    assert!(matches!(
        conflicting_delayed.await.unwrap(),
        Err(Error::AuthorityHistoryConflict { .. })
    ));
    assert_halted(&fixture, &node, token).await;
    node.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn history_conflict_halts_service_on_read_and_writer_paths() {
    let tail_2 = sample_tail(2, 2, 296, SAMPLE_SHA256);
    // A read establishes an Observed floor, while a renewal establishes an Applied floor.
    for (via_read, bad_tail) in [
        (true, sample_tail(2, 2, 296, ALT_SHA256)),
        (false, sample_tail(3, 1, 296, ALT_SHA256)),
        (false, sample_tail(4, 2, 296, ALT_SHA256)),
    ] {
        let fixture = Fixture::new().await;
        let node = fixture.node("a");
        let first = acquire(&node).await;
        node.resign(&first).await.unwrap();
        let token = acquire(&node).await;
        assert_eq!(token.epoch(), 2);
        fixture.write_tail_for_test(2, tail_2.clone()).await;
        if via_read {
            node.head().await.unwrap();
        } else {
            renew(&node, token, AuthorityPrecondition::Any)
                .await
                .unwrap();
        }

        let mut status_rx = node.subscribe_status();
        fixture.write_tail_for_test(1, bad_tail).await;
        let err = if via_read {
            node.head().await.unwrap_err()
        } else {
            renew(&node, token, AuthorityPrecondition::Any)
                .await
                .unwrap_err()
        };
        assert!(matches!(err, Error::AuthorityHistoryConflict { .. }));
        assert_eq!(fixture.order(), ["GET"]);
        assert_eq!(
            *status_rx.borrow_and_update(),
            AuthorityStatus::RecoveryRequired
        );
        assert_halted(&fixture, &node, token).await;
        node.shutdown().await;
        status_rx.changed().await.unwrap();
        assert_eq!(*status_rx.borrow_and_update(), AuthorityStatus::Closed);
    }
}
