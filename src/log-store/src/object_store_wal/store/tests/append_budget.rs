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

use super::*;

/// Grants the permission and counts the checks made on `thread`, which
/// leaves out those of the actor.
struct CountingIoPermit {
    thread: std::thread::ThreadId,
    checks: AtomicUsize,
}

impl ObjectStoreWalIoPermit for CountingIoPermit {
    fn allows_object_store_io(&self) -> bool {
        if std::thread::current().id() == self.thread {
            self.checks.fetch_add(1, Ordering::SeqCst);
        }
        true
    }
}

/// Leaves room in the append budget for `entry` alone.
fn leave_budget_for(store: &ObjectStoreLogStore, entry: &Entry) {
    let taken = MAX_PENDING_APPEND_BYTES - entry.estimated_size();
    let permit = store.append_budget.try_acquire_many(taken as u32).unwrap();
    permit.forget();
}

#[tokio::test]
async fn test_max_append_bytes_follows_the_mode_and_the_batch_size() {
    let _serialized = SERIALIZED.lock().await;
    for (ack_mode, max_batch_bytes, expected) in [
        (AckMode::Durable, 4 << 20, Some(4 << 20)),
        (AckMode::Durable, 8 << 20, Some(8 << 20)),
        (AckMode::Durable, 64 << 20, Some(8 << 20)),
        (AckMode::Durable, (64 << 20) + 1, None),
        (AckMode::Enqueued, 8 << 20, None),
    ] {
        let config = ObjectStoreWalConfig {
            max_batch_bytes: ReadableSize(max_batch_bytes),
            ack_mode,
            ..manual()
        };
        let store = open(memory_store(), &config).await;
        assert_eq!(expected, store.max_append_bytes());
        store.stop().await.unwrap();
    }
}

#[tokio::test]
async fn test_store_append_waits_for_the_budget_until_an_upload_ends() {
    let _serialized = SERIALIZED.lock().await;
    let store = open(memory_store(), &eager()).await;
    let region_id = region(1);
    let first = entry(&store, region_id, "a1");
    let size = first.estimated_size();
    leave_budget_for(&store, &first);
    store.hold_creates();
    // The dropped ticket does not return the budget.
    drop(store.submit_batch(vec![first]).await.unwrap());
    timeout(WAIT, store.wait_for_parked_creates(1))
        .await
        .unwrap()
        .unwrap();
    let stalled = METRIC_OBJECT_STORE_WAL_STALLED_APPENDS_TOTAL.get();
    let stalled_waits = METRIC_OBJECT_STORE_WAL_STALLED_APPEND_SECONDS.get_sample_count();
    let mut waiting = store.submit_batch(vec![entry(&store, region_id, "a2")]);
    assert!(futures::poll!(&mut waiting).is_pending());
    assert_eq!(
        stalled + 1,
        METRIC_OBJECT_STORE_WAL_STALLED_APPENDS_TOTAL.get()
    );
    assert_eq!(
        stalled_waits,
        METRIC_OBJECT_STORE_WAL_STALLED_APPEND_SECONDS.get_sample_count()
    );

    store.release_creates();
    let ticket = timeout(WAIT, waiting).await.unwrap().expect("submit");
    assert_eq!(
        stalled_waits + 1,
        METRIC_OBJECT_STORE_WAL_STALLED_APPEND_SECONDS.get_sample_count()
    );
    let response = timeout(WAIT, ticket).await.unwrap().unwrap();
    assert_eq!(id(2, 1), response.last_entry_ids[&region_id]);
    wait_until(|| store.append_budget.available_permits() == size).await;
    store.stop().await.unwrap();
}

#[tokio::test]
async fn test_store_append_over_the_whole_budget_goes_alone() {
    let _serialized = SERIALIZED.lock().await;
    let config = config(MIN_FLUSH_INTERVAL, 1);
    let (store, _, mut parked) = open_parking_creates(memory_store(), &config).await;
    let permit = Arc::new(CountingIoPermit {
        thread: std::thread::current().id(),
        checks: AtomicUsize::new(0),
    });
    store.set_io_permit(permit.clone()).unwrap();
    let region_id = region(1);
    let before = store
        .submit_batch(vec![entry(&store, region_id, "a1")])
        .await
        .unwrap();
    let (_, create_before) = next_parked_operation(&mut parked).await;
    let data = vec![0; MAX_PENDING_APPEND_BYTES];
    let large = store
        .entry(data, 0, region_id, &provider(region_id))
        .unwrap();
    let stalled = METRIC_OBJECT_STORE_WAL_STALLED_APPENDS_TOTAL.get();
    let stalled_waits = METRIC_OBJECT_STORE_WAL_STALLED_APPEND_SECONDS.get_sample_count();
    let mut large = store.submit_batch(vec![large]);
    assert!(futures::poll!(&mut large).is_pending());
    // The budget has room for this append, but the large one came first.
    let mut after = store.submit_batch(vec![entry(&store, region_id, "a3")]);
    assert!(futures::poll!(&mut after).is_pending());

    // A timeout of a wait that has the permission changes nothing. A poll
    // that checks the permission is one in which the wait timed out.
    for waiting in [&mut large, &mut after] {
        timeout(WAIT, async {
            let checks = permit.checks.load(Ordering::SeqCst);
            while permit.checks.load(Ordering::SeqCst) == checks {
                tokio::time::sleep(MIN_FLUSH_INTERVAL).await;
                assert!(futures::poll!(&mut *waiting).is_pending());
            }
        })
        .await
        .unwrap();
    }

    create_before.send(true).unwrap();
    let before = timeout(WAIT, before).await.unwrap().unwrap();
    assert_eq!(id(1, 1), before.last_entry_ids[&region_id]);
    let large = timeout(WAIT, large).await.unwrap().expect("submit");
    let (_, create_large) = next_parked_operation(&mut parked).await;
    assert!(futures::poll!(&mut after).is_pending());

    create_large.send(true).unwrap();
    let large = timeout(WAIT, large).await.unwrap().unwrap();
    assert_eq!(id(2, 1), large.last_entry_ids[&region_id]);
    let after = timeout(WAIT, after).await.unwrap().expect("submit");
    let (_, create_after) = next_parked_operation(&mut parked).await;
    create_after.send(true).unwrap();
    let after = timeout(WAIT, after).await.unwrap().unwrap();
    assert_eq!(id(3, 1), after.last_entry_ids[&region_id]);
    assert_eq!(
        stalled + 2,
        METRIC_OBJECT_STORE_WAL_STALLED_APPENDS_TOTAL.get()
    );
    assert_eq!(
        stalled_waits + 2,
        METRIC_OBJECT_STORE_WAL_STALLED_APPEND_SECONDS.get_sample_count()
    );
    wait_until(|| store.append_budget.available_permits() == MAX_PENDING_APPEND_BYTES).await;
    store.stop().await.unwrap();
}

#[tokio::test]
async fn test_store_failed_batch_keeps_its_budget_until_its_create_ends() {
    let _serialized = SERIALIZED.lock().await;
    let (store, _, mut parked) = open_parking_creates(memory_store(), &eager()).await;
    let region_id = region(1);
    let size = entry(&store, region_id, "a1").estimated_size();
    let pending = || MAX_PENDING_APPEND_BYTES - store.append_budget.available_permits();
    let appends = spawn_appends(&store, region_id, 2).await;
    let mut releases = parked_operations(&mut parked, 2).await;
    assert_eq!(2 * size, pending());

    // Object 1 fails both appends while the create of object 2 is parked.
    releases.remove(&1).unwrap().send(false).unwrap();
    for append in appends {
        timeout(WAIT, append).await.unwrap().unwrap().unwrap_err();
    }
    inspect_actor(&store, |_| ()).await;
    assert_eq!(size, pending());
    releases.remove(&2).unwrap().send(true).unwrap();
    wait_until(|| pending() == 0).await;
    store.stop().await.unwrap();
}

/// A lease that is out for the next check alone, as when it is renewed
/// right after.
#[derive(Default)]
struct FlickeringPermit(AtomicBool);

impl ObjectStoreWalIoPermit for FlickeringPermit {
    fn allows_object_store_io(&self) -> bool {
        !self.0.swap(false, Ordering::AcqRel)
    }
}

#[tokio::test]
async fn test_store_failed_batch_keeps_its_budget_until_its_repeated_create_ends() {
    let _serialized = SERIALIZED.lock().await;
    let (store, _, mut parked) = open_parking_creates(memory_store(), &eager()).await;
    let permit = Arc::new(FlickeringPermit::default());
    store.set_io_permit(permit.clone()).unwrap();
    let region_id = region(1);
    let size = entry(&store, region_id, "a1").estimated_size();
    let pending = || MAX_PENDING_APPEND_BYTES - store.append_budget.available_permits();
    let first = spawn_append_batch(&store, vec![entry(&store, region_id, "a1")]);
    let (_, first_create) = next_parked_operation(&mut parked).await;

    // Object 2 is encoded when the lease flickers, so its create is
    // repeated with the encoded object.
    store.hold_creates();
    let second = spawn_append_batch(&store, vec![entry(&store, region_id, "a2")]);
    timeout(WAIT, store.wait_for_parked_creates(1))
        .await
        .unwrap()
        .unwrap();
    permit.0.store(true, Ordering::Release);
    store.release_creates();
    timeout(WAIT, async {
        while !inspect_actor(&store, |actor| actor.sealed[1].is_pending()).await {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    inspect_actor(&store, |actor| actor.start_creates()).await;
    let (object_seq, second_create) = next_parked_operation(&mut parked).await;
    assert_eq!(2, object_seq);
    assert_eq!(2 * size, pending());

    // Object 1 fails both appends while the repeated create is parked.
    first_create.send(false).unwrap();
    for append in [first, second] {
        timeout(WAIT, append).await.unwrap().unwrap().unwrap_err();
    }
    inspect_actor(&store, |_| ()).await;
    assert_eq!(size, pending());
    second_create.send(true).unwrap();
    wait_until(|| pending() == 0).await;
    store.stop().await.unwrap();
}

#[tokio::test]
async fn test_store_encoding_keeps_its_budget_after_its_create_is_dropped() {
    let _serialized = SERIALIZED.lock().await;
    let store = open(memory_store(), &eager()).await;
    let region_id = region(1);
    let size = entry(&store, region_id, "a1").estimated_size();
    let pending = || MAX_PENDING_APPEND_BYTES - store.append_budget.available_permits();
    let (encoding, finish) = block_next_encoding(&store).await;
    let ticket = submit(&store, region_id, "a1").await;
    timeout(WAIT, encoding).await.unwrap().unwrap();

    // As when the lease expires after stop began.
    inspect_actor(&store, |actor| {
        actor.roll_back(Arc::new(ObjectStoreWalLeaseExpiredSnafu.build()));
        actor.creates.clear();
        actor.creating.clear();
    })
    .await;
    timeout(WAIT, ticket).await.unwrap().unwrap_err();
    assert_eq!(size, pending());
    finish.send(()).unwrap();
    wait_until(|| pending() == 0).await;
    store.stop().await.unwrap();
}

#[tokio::test]
async fn test_store_stop_fails_an_append_that_waits_for_the_budget() {
    let _serialized = SERIALIZED.lock().await;
    for command_sent in [false, true] {
        let store = open(memory_store(), &eager()).await;
        let region_id = region(1);
        let first = entry(&store, region_id, "a1");
        let size = first.estimated_size();
        leave_budget_for(&store, &first);
        store.hold_creates();
        let ticket = store.submit_batch(vec![first]).await.unwrap();
        timeout(WAIT, store.wait_for_parked_creates(1))
            .await
            .unwrap()
            .unwrap();
        let mut waiting = store.submit_batch(vec![entry(&store, region_id, "a2")]);
        assert!(futures::poll!(&mut waiting).is_pending());

        let mut stop = store.stop();
        if command_sent {
            // The create is still parked, so the stop itself waits.
            assert!(futures::poll!(&mut stop).is_pending());
        } else {
            store.begin_stop();
        }
        let error = timeout(WAIT, waiting).await.unwrap().err().unwrap();
        assert_stopped(&error);
        store.release_creates();
        timeout(WAIT, stop).await.unwrap().unwrap();
        timeout(WAIT, ticket).await.unwrap().unwrap();
        wait_until(|| store.append_budget.available_permits() == size).await;
    }
}

#[tokio::test]
async fn test_store_crash_fails_the_appends_that_wait_for_the_budget() {
    let _serialized = SERIALIZED.lock().await;
    let store = open(memory_store(), &eager()).await;
    let region_id = region(1);
    let first = entry(&store, region_id, "a1");
    leave_budget_for(&store, &first);
    store.hold_creates();
    let _ticket = store.submit_batch(vec![first]).await.unwrap();
    timeout(WAIT, store.wait_for_parked_creates(1))
        .await
        .unwrap()
        .unwrap();
    let mut ahead = store.submit_batch(vec![entry(&store, region_id, "a2")]);
    assert!(futures::poll!(&mut ahead).is_pending());
    let mut behind = store.submit_batch(vec![entry(&store, region_id, "a3")]);
    assert!(futures::poll!(&mut behind).is_pending());

    store.crash().await;
    // The bytes of the dropped create go to the append ahead, which is
    // not polled, so the one behind it fails only if the crash fails it.
    assert_stopped(&timeout(WAIT, behind).await.unwrap().err().unwrap());
    assert_stopped(&timeout(WAIT, ahead).await.unwrap().err().unwrap());
}

#[tokio::test]
async fn test_store_poison_fails_an_append_that_waits_for_the_budget() {
    let _serialized = SERIALIZED.lock().await;
    let object_store = memory_store();
    let (store, _, mut parked) = open_parking_creates(object_store.clone(), &eager()).await;
    let region_id = region(1);
    // Another writer of the same epoch took sequence 1.
    put_foreign(&object_store, 1, 1).await;
    let appends = spawn_appends(&store, region_id, 2).await;
    let mut releases = parked_operations(&mut parked, 2).await;
    let returned = 2 * entry(&store, region_id, "a1").estimated_size();
    // The append needs more than the budget of object 1 returns.
    let left = store.append_budget.available_permits();
    store.append_budget.forget_permits(left);
    let mut waiting = store.submit_batch(vec![entry(&store, region_id, "waiting")]);
    assert!(futures::poll!(&mut waiting).is_pending());

    // The conflict of object 1 poisons the store while the create of
    // object 2 is parked and keeps its budget.
    releases.remove(&1).unwrap().send(true).unwrap();
    for append in appends {
        timeout(WAIT, append).await.unwrap().unwrap().unwrap_err();
    }
    let error = timeout(WAIT, waiting).await.unwrap().err().unwrap();
    assert!(
        matches!(unwrap_shared(&error), Error::WalObjectConflict { .. }),
        "unexpected error: {error:?}"
    );
    releases.remove(&2).unwrap().send(true).unwrap();
    store.stop().await.unwrap();
    wait_until(|| store.append_budget.available_permits() == returned).await;
}

#[tokio::test]
async fn test_store_append_keeps_its_budget_until_it_is_answered() {
    let _serialized = SERIALIZED.lock().await;
    wait_until(|| LIVE_ACTORS.load(Ordering::SeqCst) == 0).await;
    let gauge = || METRIC_OBJECT_STORE_WAL_PENDING_APPEND_BYTES.get();
    wait_until(|| gauge() == 0).await;
    let (store, _, mut parked) = open_parking_creates(memory_store(), &manual()).await;
    let region_id = region(1);
    let size = entry(&store, region_id, "a1").estimated_size();
    let pending = || MAX_PENDING_APPEND_BYTES - store.append_budget.available_permits();

    // No create holds the bytes of an append in the open batch.
    let entries = vec![
        entry(&store, region_id, "a1"),
        entry(&store, region(2), "a longer entry"),
    ];
    let first_size = size + entries[1].estimated_size();
    let first = spawn_append_batch(&store, entries);
    timeout(WAIT, store.wait_for_admitted_appends(1))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(first_size, pending());
    assert_eq!(first_size as i64, gauge());
    assert!(inspect_actor(&store, |actor| actor.flush_open_batch()).await);
    let second = spawn_appends(&store, region_id, 1).await;
    assert!(inspect_actor(&store, |actor| actor.flush_open_batch()).await);
    let mut releases = parked_operations(&mut parked, 2).await;

    // The create of object 2 ends, but its append waits for object 1.
    releases.remove(&2).unwrap().send(true).unwrap();
    timeout(WAIT, async {
        while !inspect_actor(&store, |actor| {
            matches!(actor.sealed[1].state, CreateState::Created(_))
        })
        .await
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(first_size + size, pending());
    assert_eq!((first_size + size) as i64, gauge());

    releases.remove(&1).unwrap().send(true).unwrap();
    for append in second.into_iter().chain([first]) {
        timeout(WAIT, append).await.unwrap().unwrap().unwrap();
    }
    wait_until(|| pending() == 0 && gauge() == 0).await;
    store.stop().await.unwrap();
}

#[tokio::test]
async fn test_store_lease_expiry_fails_an_append_that_waits_for_the_budget() {
    let _serialized = SERIALIZED.lock().await;
    let config = config(MIN_FLUSH_INTERVAL, 1);
    let (store, io, mut parked) = open_parking_creates(memory_store(), &config).await;
    let permit = Arc::new(TestIoPermit(AtomicBool::new(true)));
    store.set_io_permit(permit.clone()).unwrap();
    let region_id = region(1);
    let first = entry(&store, region_id, "a1");
    leave_budget_for(&store, &first);
    let first = store.submit_batch(vec![first]).await.unwrap();
    let (_, release) = next_parked_operation(&mut parked).await;
    let stalled = METRIC_OBJECT_STORE_WAL_STALLED_APPENDS_TOTAL.get();
    let stalled_waits = METRIC_OBJECT_STORE_WAL_STALLED_APPEND_SECONDS.get_sample_count();
    let mut waiting = store.submit_batch(vec![entry(&store, region_id, "a2")]);
    assert!(futures::poll!(&mut waiting).is_pending());

    // The parked create keeps its bytes, yet the append does not wait for
    // it, and neither does one that would start to wait now.
    permit.0.store(false, Ordering::Release);
    let error = timeout(WAIT, waiting).await.unwrap().err().unwrap();
    assert!(matches!(error, Error::ObjectStoreWalLeaseExpired { .. }));
    let error = store
        .submit_batch(vec![entry(&store, region_id, "a3")])
        .now_or_never()
        .expect("the append must not wait")
        .err()
        .unwrap();
    assert!(matches!(error, Error::ObjectStoreWalLeaseExpired { .. }));
    timeout(WAIT, first).await.unwrap().unwrap_err();
    assert_eq!(0, store.append_budget.available_permits());
    assert_eq!(
        stalled + 1,
        METRIC_OBJECT_STORE_WAL_STALLED_APPENDS_TOTAL.get()
    );
    assert_eq!(
        stalled_waits + 1,
        METRIC_OBJECT_STORE_WAL_STALLED_APPEND_SECONDS.get_sample_count()
    );

    permit.0.store(true, Ordering::Release);
    io.creates_parked.store(false, Ordering::SeqCst);
    release.send(true).unwrap();
    timeout(WAIT, append(&store, region_id, "a4"))
        .await
        .unwrap()
        .unwrap();
    store.stop().await.unwrap();
}

#[tokio::test]
async fn test_store_last_sequence_fails_an_append_that_waits_for_the_budget() {
    let _serialized = SERIALIZED.lock().await;
    let object_store = memory_store();
    let last = OBJECT_SEQ_LIMIT - 1;
    // The start object of the store takes the sequence before the last.
    put_object(&object_store, last - 2, region(1), &[id(last - 2, 1)]).await;
    let (store, _, mut parked) = open_parking_creates(object_store, &manual()).await;
    let region_id = region(1);
    let first = entry(&store, region_id, "a1");
    leave_budget_for(&store, &first);
    let first = store.submit_batch(vec![first]).await.unwrap();
    timeout(WAIT, store.wait_for_admitted_appends(1))
        .await
        .unwrap()
        .unwrap();
    let mut waiting = store.submit_batch(vec![entry(&store, region_id, "a2")]);
    assert!(futures::poll!(&mut waiting).is_pending());

    // The batch at the last sequence keeps its budget while its create is
    // parked, and still succeeds.
    assert!(inspect_actor(&store, |actor| actor.flush_open_batch()).await);
    let (_, release) = next_parked_operation(&mut parked).await;
    let error = timeout(WAIT, waiting).await.unwrap().err().unwrap();
    assert!(
        matches!(
            unwrap_shared(&error),
            Error::WalObjectSequenceExhausted { .. }
        ),
        "unexpected error: {error:?}"
    );
    release.send(true).unwrap();
    let response = timeout(WAIT, first).await.unwrap().unwrap();
    assert_eq!(id(last, 1), response.last_entry_ids[&region_id]);
    store.stop().await.unwrap();
}

#[tokio::test]
async fn test_store_lease_expiry_that_returns_the_budget_fails_a_waiting_append() {
    let _serialized = SERIALIZED.lock().await;
    for renewed in [false, true] {
        let store = open(memory_store(), &manual()).await;
        let permit = Arc::new(TestIoPermit(AtomicBool::new(true)));
        store.set_io_permit(permit.clone()).unwrap();
        let region_id = region(1);
        let first = entry(&store, region_id, "a1");
        let size = first.estimated_size();
        leave_budget_for(&store, &first);
        let first = store.submit_batch(vec![first]).await.unwrap();
        timeout(WAIT, store.wait_for_admitted_appends(1))
            .await
            .unwrap()
            .unwrap();
        let mut waiting = store.submit_batch(vec![entry(&store, region_id, "a2")]);
        assert!(futures::poll!(&mut waiting).is_pending());

        // The expiry rolls the open batch back, which returns its bytes to
        // the append that waits, before that append is polled again.
        permit.0.store(false, Ordering::Release);
        assert!(!inspect_actor(&store, |actor| actor.flush_open_batch()).await);
        timeout(WAIT, first).await.unwrap().unwrap_err();
        permit.0.store(renewed, Ordering::Release);
        let error = timeout(WAIT, waiting).await.unwrap().err().unwrap();
        assert!(
            matches!(error, Error::ObjectStoreWalLeaseExpired { .. }),
            "unexpected error: {error:?}"
        );
        assert_eq!(size, store.append_budget.available_permits());

        permit.0.store(true, Ordering::Release);
        let fresh = spawn_append_batch(&store, vec![entry(&store, region_id, "a3")]);
        timeout(WAIT, store.wait_for_admitted_appends(2))
            .await
            .unwrap()
            .unwrap();
        timeout(WAIT, store.seal_open_batch())
            .await
            .unwrap()
            .unwrap();
        timeout(WAIT, fresh).await.unwrap().unwrap().unwrap();
        store.stop().await.unwrap();
    }
}

#[tokio::test]
async fn test_store_append_that_gets_the_budget_without_the_lease_fails() {
    let _serialized = SERIALIZED.lock().await;
    let store = open(memory_store(), &manual()).await;
    let permit = Arc::new(TestIoPermit(AtomicBool::new(true)));
    store.set_io_permit(permit.clone()).unwrap();
    let held = store
        .append_budget
        .try_acquire_many(MAX_PENDING_APPEND_BYTES as u32)
        .unwrap();
    let mut waiting = store.submit_batch(vec![entry(&store, region(1), "a1")]);
    assert!(futures::poll!(&mut waiting).is_pending());

    // The bytes return before the actor observes the expiry.
    permit.0.store(false, Ordering::Release);
    drop(held);
    let error = timeout(WAIT, waiting).await.unwrap().err().unwrap();
    assert!(
        matches!(error, Error::ObjectStoreWalLeaseExpired { .. }),
        "unexpected error: {error:?}"
    );
    store.stop().await.unwrap();
}

#[tokio::test]
async fn test_store_last_sequence_fails_the_appends_held_back_by_full_batches() {
    last_sequence_fails_the_appends_held_back(eager()).await;
}

#[tokio::test]
async fn test_store_last_sequence_fails_the_enqueued_appends_held_back_by_full_batches() {
    last_sequence_fails_the_appends_held_back(enqueued(eager())).await;
}

async fn last_sequence_fails_the_appends_held_back(config: ObjectStoreWalConfig) {
    let _serialized = SERIALIZED.lock().await;
    let object_store = memory_store();
    let last = OBJECT_SEQ_LIMIT - 1;
    // The batches that fill the queue leave the last sequence free.
    let listed = last - MAX_SEALED_BATCHES as u64 - 1;
    put_object(&object_store, listed, region(1), &[id(listed, 1)]).await;
    let (store, io, mut parked) = open_parking_creates(object_store, &config).await;
    let region_id = region(1);
    let appends = spawn_appends(&store, region_id, MAX_SEALED_BATCHES - 1).await;
    let releases = parked_operations(&mut parked, MAX_IN_FLIGHT_CREATES).await;
    let stalled = METRIC_OBJECT_STORE_WAL_STALLED_APPENDS_TOTAL.get();
    let held_back = spawn_append_batch(&store, vec![entry(&store, region_id, "stalled")]);
    wait_until(|| METRIC_OBJECT_STORE_WAL_STALLED_APPENDS_TOTAL.get() == stalled + 1).await;
    let queued = spawn_append_batch(&store, vec![entry(&store, region_id, "queued")]);
    wait_until(|| store.append_tx.capacity() == APPEND_BUFFER - 1).await;

    // A release is not held back and takes the last sequence. Both appends
    // learn of it while every create is still parked.
    let release = {
        let store = store.clone();
        tokio::spawn(async move { store.release(region(2), true).await })
    };
    for append in [held_back, queued] {
        let error = timeout(WAIT, append).await.unwrap().unwrap().unwrap_err();
        assert!(
            matches!(
                unwrap_shared(&error),
                Error::WalObjectSequenceExhausted { last_object_seq, .. } if *last_object_seq == last
            ),
            "unexpected error: {error:?}"
        );
    }

    // The batches sealed before, and the one at the last sequence, still
    // become durable.
    io.creates_parked.store(false, Ordering::SeqCst);
    for release in releases.into_values() {
        release.send(true).unwrap();
    }
    for append in appends {
        timeout(WAIT, append).await.unwrap().unwrap().unwrap();
    }
    timeout(WAIT, release).await.unwrap().unwrap().unwrap();
    assert_eq!(Some(&last), object_seqs(io.as_ref()).await.iter().max());
    store.stop().await.unwrap();
}
