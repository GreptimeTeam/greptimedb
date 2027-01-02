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

#[tokio::test]
async fn test_node_lease_permission_metric_lifecycle() {
    let _serialized = SERIALIZED.lock().await;
    wait_until(|| LIVE_ACTORS.load(Ordering::SeqCst) == 0).await;
    let unavailable = || METRIC_OBJECT_STORE_WAL_IO_PERMISSION_UNAVAILABLE.get();
    assert_eq!(0, unavailable());
    let config = config(MIN_FLUSH_INTERVAL, u64::MAX);
    for config in [config.clone(), enqueued(config)] {
        for stop in [false, true] {
            let store = open(memory_store(), &config).await;
            assert_eq!(0, unavailable());
            // The first heartbeat has not granted permission yet. This
            // counts an idle store too, without calling the lease expired.
            let permit = Arc::new(TestIoPermit::default());
            store.set_io_permit(permit.clone()).unwrap();
            wait_until(|| unavailable() == 1).await;
            for _ in 0..3 {
                assert!(store.seal_open_batch().await.is_err());
                assert_eq!(1, unavailable());
            }
            permit.0.store(true, Ordering::Release);
            wait_until(|| unavailable() == 0).await;
            // Expiry after a renewal has the same permission contract.
            permit.0.store(false, Ordering::Release);
            wait_until(|| unavailable() == 1).await;
            if stop {
                store.stop().await.unwrap();
            }
            drop(store);
            wait_until(|| LIVE_ACTORS.load(Ordering::SeqCst) == 0).await;
            assert_eq!(0, unavailable());
        }
    }
}

#[tokio::test]
async fn test_node_lease_retains_enqueued_entries_until_renewed() {
    let _serialized = SERIALIZED.lock().await;
    let store = open(memory_store(), &enqueued(manual())).await;
    let permit = Arc::new(TestIoPermit::default());
    store.set_io_permit(permit.clone()).unwrap();
    let admitted = append(&store, region(1), "retained").await.unwrap();
    assert_eq!(id(1, 1), admitted.last_entry_ids[&region(1)]);
    assert!(matches!(
        store.seal_open_batch().await,
        Err(Error::ObjectStoreWalLeaseExpired { .. })
    ));
    assert_eq!(vec![0], object_seqs(store.io.as_ref()).await);
    assert_eq!(0, latest(&store, region(1)));
    permit.0.store(true, Ordering::Release);
    store.seal_open_batch().await.unwrap();
    assert_eq!(id(1, 1), latest(&store, region(1)));
    assert_eq!(
        expected_entries(region(1), &[(id(1, 1), "retained")]),
        read_entries(&store, region(1), 0).await
    );
    store.stop().await.unwrap();
}

#[tokio::test]
async fn test_node_lease_rejects_durable_batch_without_reusing_ids() {
    let _serialized = SERIALIZED.lock().await;
    let store = open(memory_store(), &manual()).await;
    let permit = Arc::new(TestIoPermit::default());
    store.set_io_permit(permit.clone()).unwrap();
    let first = spawn_append_batch(&store, vec![entry(&store, region(1), "expired")]);
    store.wait_for_admitted_appends(1).await.unwrap();
    assert!(store.seal_open_batch().await.is_err());
    let error = timeout(WAIT, first).await.unwrap().unwrap().unwrap_err();
    assert_eq!(RetryHint::RetryAfterRouteRefresh, error.retry_hint());
    assert_eq!(vec![0], object_seqs(store.io.as_ref()).await);
    permit.0.store(true, Ordering::Release);
    let next = spawn_append_batch(&store, vec![entry(&store, region(1), "new")]);
    store.wait_for_admitted_appends(2).await.unwrap();
    store.seal_open_batch().await.unwrap();
    assert_eq!(
        id(2, 1),
        next.await.unwrap().unwrap().last_entry_ids[&region(1)]
    );
    store.stop().await.unwrap();
}

#[tokio::test]
async fn test_node_lease_empty_stop_and_single_permit_installation() {
    let _serialized = SERIALIZED.lock().await;
    for config in [manual(), enqueued(manual())] {
        let store = open(memory_store(), &config).await;
        store
            .set_io_permit(Arc::new(TestIoPermit::default()))
            .unwrap();
        let error = store
            .set_io_permit(Arc::new(TestIoPermit(AtomicBool::new(true))))
            .unwrap_err();
        assert!(matches!(error, Error::WalIoPermitAlreadyInstalled { .. }));
        let error = store.seal_open_batch().await.unwrap_err();
        assert_eq!(StatusCode::RegionNotReady, error.status_code());
        assert_eq!(RetryHint::RetryAfterRouteRefresh, error.retry_hint());
        store.stop().await.unwrap();
    }
}

#[tokio::test]
async fn test_node_lease_denied_create_preserves_attempt_count() {
    let _serialized = SERIALIZED.lock().await;
    for previous_attempts in [0, 2] {
        let store = open(memory_store(), &enqueued(eager())).await;
        let permit = Arc::new(TestIoPermit(AtomicBool::new(true)));
        store.set_io_permit(permit.clone()).unwrap();
        store.hold_creates();
        append(&store, region(1), "queued").await.unwrap();
        timeout(WAIT, store.wait_for_parked_creates(1))
            .await
            .unwrap()
            .unwrap();
        inspect_actor(&store, move |actor| {
            // Model earlier issued attempts, then the current queued attempt.
            actor.sealed[0].attempts = previous_attempts + 1;
        })
        .await;
        permit.0.store(false, Ordering::Release);
        store.release_creates();
        timeout(WAIT, async {
            loop {
                let pending = inspect_actor(&store, move |actor| {
                    let batch = &actor.sealed[0];
                    if batch.is_pending() {
                        assert_eq!(previous_attempts, batch.attempts);
                        assert!(matches!(
                            batch.state,
                            CreateState::Pending(PendingObject::Encoded(_))
                        ));
                        true
                    } else {
                        false
                    }
                })
                .await;
                if pending {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(vec![0], object_seqs(store.io.as_ref()).await);
        permit.0.store(true, Ordering::Release);
        inspect_actor(&store, |actor| actor.start_creates()).await;
        store
            .wait_durable(&provider(region(1)), id(1, 1))
            .await
            .unwrap();
        store.stop().await.unwrap();
    }
}

#[tokio::test]
async fn test_node_lease_rechecks_before_polling_delete() {
    let _serialized = SERIALIZED.lock().await;
    let store = open(memory_store(), &enqueued(manual())).await;
    let permit = Arc::new(TestIoPermit(AtomicBool::new(true)));
    store.set_io_permit(permit.clone()).unwrap();
    let pending_permit = permit.clone();
    inspect_actor(&store, move |actor| {
        // Queue collection of the empty start object, then expire the
        // permit before returning control to the actor's select loop.
        actor.durable_reclaim_boundary = 1;
        actor.start_deletes();
        assert_eq!(1, actor.deletes.len());
        pending_permit.0.store(false, Ordering::Release);
    })
    .await;
    timeout(WAIT, async {
        while !inspect_actor(&store, |actor| actor.deletes.is_empty()).await {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(vec![0], object_seqs(store.io.as_ref()).await);
    inspect_actor(&store, |actor| {
        assert!(actor.io_blocked);
        actor.durable_reclaim_boundary = 0;
    })
    .await;
    permit.0.store(true, Ordering::Release);
    store.stop().await.unwrap();
}

#[tokio::test]
async fn test_node_lease_stopped_probe_does_not_mark_io_blocked() {
    let _serialized = SERIALIZED.lock().await;
    let store = open(memory_store(), &enqueued(manual())).await;
    store
        .set_io_permit(Arc::new(TestIoPermit::default()))
        .unwrap();
    inspect_actor(&store, |actor| {
        actor.enter_failing(ObjectStoreWalStoppedSnafu.build());
        actor.stopped.store(true, Ordering::Release);
        actor.probe();
        assert!(!actor.io_blocked);
        actor.stopped.store(false, Ordering::Release);
        actor.leave_failing("test finished");
    })
    .await;
    store.stop().await.unwrap();
}

#[tokio::test]
async fn test_node_lease_stop_drops_unpersisted_backlog() {
    let _serialized = SERIALIZED.lock().await;
    let object_store = memory_store();
    let store = open(object_store.clone(), &enqueued(manual())).await;
    append(&store, region(1), "queued").await.unwrap();
    store
        .set_io_permit(Arc::new(TestIoPermit::default()))
        .unwrap();
    assert!(timeout(WAIT, store.stop()).await.unwrap().is_err());
    assert_eq!(vec![0], object_seqs(store.io.as_ref()).await);
    let reopened = open(object_store, &eager()).await;
    assert!(read_entries(&reopened, region(1), 0).await.is_empty());
    reopened.stop().await.unwrap();
}

#[tokio::test]
async fn test_node_lease_keeps_release_for_renewal() {
    let _serialized = SERIALIZED.lock().await;
    let store = open(memory_store(), &manual()).await;
    let permit = Arc::new(TestIoPermit::default());
    store.set_io_permit(permit.clone()).unwrap();
    let error = store
        .release_region(&provider(region(1)), region(1))
        .await
        .unwrap_err();
    assert!(matches!(error, Error::ObjectStoreWalLeaseExpired { .. }));
    // Repeated expiry checks must not accumulate storage retry backoff:
    // renewal can seal the retained record immediately.
    for _ in 0..8 {
        assert!(matches!(
            store.seal_open_batch().await,
            Err(Error::ObjectStoreWalLeaseExpired { .. })
        ));
    }
    assert_eq!(vec![0], object_seqs(store.io.as_ref()).await);
    permit.0.store(true, Ordering::Release);
    store.seal_open_batch().await.unwrap();
    assert_eq!(
        vec![release(region(1), 0)],
        releases_of(store.io.as_ref(), 1).await
    );
    store.stop().await.unwrap();
}

#[tokio::test]
async fn test_node_lease_discards_late_durable_upload() {
    let _serialized = SERIALIZED.lock().await;
    let (store, io, mut parked) = open_parking_creates(memory_store(), &eager()).await;
    let permit = Arc::new(TestIoPermit(AtomicBool::new(true)));
    store.set_io_permit(permit.clone()).unwrap();
    let first = spawn_append_batch(&store, vec![entry(&store, region(1), "late")]);
    let (seq, release) = next_parked_operation(&mut parked).await;
    assert_eq!(1, seq);
    permit.0.store(false, Ordering::Release);
    assert!(store.seal_open_batch().await.is_err());
    assert!(
        first
            .await
            .unwrap()
            .unwrap_err()
            .retry_hint()
            .is_retryable()
    );
    // The issued create is allowed to finish, even after renewal. Its batch
    // was already failed and must not become part of the live chain.
    permit.0.store(true, Ordering::Release);
    release.send(true).unwrap();
    io.creates_parked.store(false, Ordering::SeqCst);
    let next = append(&store, region(1), "current").await.unwrap();
    assert_eq!(id(2, 1), next.last_entry_ids[&region(1)]);
    assert_eq!(
        expected_entries(region(1), &[(id(2, 1), "current")]),
        read_entries(&store, region(1), 0).await
    );
    store.stop().await.unwrap();
}

#[tokio::test]
async fn test_node_lease_rejects_backpressure_without_waiting() {
    let _serialized = SERIALIZED.lock().await;
    let config = ObjectStoreWalConfig {
        max_unpersisted_bytes: ReadableSize(1),
        ..enqueued(manual())
    };
    let store = open(memory_store(), &config).await;
    store
        .set_io_permit(Arc::new(TestIoPermit::default()))
        .unwrap();
    append(&store, region(1), "queued").await.unwrap();
    let error = timeout(WAIT, append(&store, region(1), "blocked"))
        .await
        .unwrap()
        .unwrap_err();
    assert!(matches!(error, Error::ObjectStoreWalLeaseExpired { .. }));
    assert_eq!(vec![0], object_seqs(store.io.as_ref()).await);
    assert!(store.stop().await.is_err());
}

#[tokio::test]
async fn test_node_lease_expires_during_stop_without_waiting_for_upload() {
    let _serialized = SERIALIZED.lock().await;
    let config = enqueued(config(MIN_FLUSH_INTERVAL, 1));
    let (store, _, mut parked) = open_parking_creates(memory_store(), &config).await;
    let permit = Arc::new(TestIoPermit(AtomicBool::new(true)));
    store.set_io_permit(permit.clone()).unwrap();
    append(&store, region(1), "queued").await.unwrap();
    let (_, release) = next_parked_operation(&mut parked).await;
    let stop = {
        let store = store.clone();
        tokio::spawn(async move { store.stop().await })
    };
    wait_until(|| store.stopped.load(Ordering::Acquire)).await;
    permit.0.store(false, Ordering::Release);
    assert!(timeout(WAIT, stop).await.unwrap().unwrap().is_err());
    assert!(release.is_closed());
}

#[tokio::test]
async fn test_node_lease_defers_collection_and_stop_waits_for_issued_delete() {
    let _serialized = SERIALIZED.lock().await;
    let config = enqueued(config(MIN_FLUSH_INTERVAL, 1));
    let (store, io, mut parked) = open_parking_creates(memory_store(), &config).await;
    let permit = Arc::new(TestIoPermit(AtomicBool::new(true)));
    store.set_io_permit(permit.clone()).unwrap();
    io.deletes_parked.store(true, Ordering::SeqCst);
    append(&store, region(1), "first").await.unwrap();
    let (seq, release) = next_parked_operation(&mut parked).await;
    assert_eq!(1, seq);
    permit.0.store(false, Ordering::Release);
    release.send(true).unwrap();
    // An issued enqueued create may finish, but its advanced reclaim
    // boundary must not issue a delete under the expired lease.
    wait_until(|| latest(&store, region(1)) == id(1, 1)).await;
    assert_nothing_parks(&mut parked).await;
    assert_eq!(vec![0, 1], object_seqs(io.as_ref()).await);
    permit.0.store(true, Ordering::Release);
    let (seq, release) = next_parked_operation(&mut parked).await;
    assert_eq!(0, seq);
    permit.0.store(false, Ordering::Release);
    let stop = {
        let store = store.clone();
        tokio::spawn(async move { store.stop().await })
    };
    wait_until(|| store.stopped.load(Ordering::Acquire)).await;
    assert!(!stop.is_finished());
    release.send(true).unwrap();
    // All entries were indexed: expiry alone is not a shutdown failure.
    timeout(WAIT, stop).await.unwrap().unwrap().unwrap();
    assert_eq!(vec![1], object_seqs(io.as_ref()).await);
}

#[tokio::test]
async fn test_node_lease_expires_while_a_batch_is_encoded() {
    let _serialized = SERIALIZED.lock().await;
    for ack_mode in [AckMode::Durable, AckMode::Enqueued] {
        let config = ObjectStoreWalConfig {
            ack_mode,
            ..manual()
        };
        let store = open(memory_store(), &config).await;
        let permit = Arc::new(TestIoPermit(AtomicBool::new(true)));
        store.set_io_permit(permit.clone()).unwrap();
        let encoded = METRIC_OBJECT_STORE_WAL_OBJECT_BYTES.get_sample_count();
        let (encoding, finish) = block_next_encoding(&store).await;
        let ticket = submit(&store, region(1), "a1").await;
        store.wait_for_admitted_appends(1).await.unwrap();
        assert!(inspect_actor(&store, |actor| actor.flush_open_batch()).await);
        timeout(WAIT, encoding).await.unwrap().unwrap();
        permit.0.store(false, Ordering::Release);
        finish.send(()).unwrap();
        timeout(WAIT, async {
            while !inspect_actor(&store, |actor| actor.creates.is_empty()).await {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(vec![0], object_seqs(store.io.as_ref()).await);

        let answer = timeout(WAIT, ticket).await.unwrap();
        permit.0.store(true, Ordering::Release);
        match ack_mode {
            AckMode::Durable => {
                assert_eq!(
                    RetryHint::RetryAfterRouteRefresh,
                    answer.unwrap_err().retry_hint()
                );
                assert!(inspect_actor(&store, |actor| actor.sealed.is_empty()).await);
            }
            AckMode::Enqueued => {
                answer.unwrap();
                inspect_actor(&store, |actor| actor.start_creates()).await;
                timeout(WAIT, store.wait_durable(&provider(region(1)), id(1, 1)))
                    .await
                    .unwrap()
                    .unwrap();
            }
        }
        assert_eq!(
            encoded + 1,
            METRIC_OBJECT_STORE_WAL_OBJECT_BYTES.get_sample_count()
        );
        store.stop().await.unwrap();
    }
}

#[tokio::test]
async fn test_node_lease_rechecks_before_parked_upload() {
    let _serialized = SERIALIZED.lock().await;
    let store = open(memory_store(), &enqueued(config(MIN_FLUSH_INTERVAL, 1))).await;
    let permit = Arc::new(TestIoPermit(AtomicBool::new(true)));
    store.set_io_permit(permit.clone()).unwrap();
    store.hold_creates();
    append(&store, region(1), "queued").await.unwrap();
    timeout(WAIT, store.wait_for_parked_creates(1))
        .await
        .unwrap()
        .unwrap();
    permit.0.store(false, Ordering::Release);
    store.release_creates();
    assert!(store.seal_open_batch().await.is_err());
    assert_eq!(vec![0], object_seqs(store.io.as_ref()).await);
    permit.0.store(true, Ordering::Release);
    timeout(WAIT, store.wait_durable(&provider(region(1)), id(1, 1)))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(id(1, 1), latest(&store, region(1)));
    store.stop().await.unwrap();
}
