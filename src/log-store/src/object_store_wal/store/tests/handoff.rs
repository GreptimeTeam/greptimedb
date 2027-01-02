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
async fn test_store_handoff_raises_ids_above_the_bound_and_keeps_the_watermark() {
    let _serialized = SERIALIZED.lock().await;
    let object_store = memory_store();
    let config = config(MIN_FLUSH_INTERVAL, u64::MAX);
    let store = open(object_store.clone(), &config).await;
    let one = region(1);
    let first = append(&store, one, "a1").await.unwrap().last_entry_ids[&one];
    assert_eq!(id(1, 1), first);

    // A bound below the ids issued for the region hands it over too.
    store.handoff(&provider(one), 0).await.unwrap();
    // A larger bound moves the next sequence past its object, and the
    // object carrying the record is the first at that sequence. The record
    // keeps the region's watermark, which it has none of.
    let bound = id(5, 3);
    store.handoff(&provider(one), bound).await.unwrap();
    assert_eq!(
        vec![release(one, 0)],
        releases_of(store.io.as_ref(), 6).await
    );
    assert_eq!(None, watermark(&store, one));
    assert_eq!(
        expected_entries(one, &[(first, "a1")]),
        read_entries(&store, one, 0).await
    );
    store.stop().await.unwrap();
    assert!(matches!(
        store.handoff(&provider(one), bound).await,
        Err(Error::ObjectStoreWalStopped { .. })
    ));

    // A store opened later, whose newest object is the record's, holds
    // the history through the bound, assigns ids above it and still reads
    // the region's entries.
    let store = open(object_store, &config).await;
    assert_eq!(None, missing_history(&store, one, bound).await);
    let next = append(&store, one, "a3").await.unwrap().last_entry_ids[&one];
    assert!(next > bound, "{next} is not above {bound}");
    assert_eq!(first, read_entries(&store, one, 0).await[0].entry_id());
    store.stop().await.unwrap();
}

#[tokio::test]
async fn test_store_handoff_records_the_current_watermark_of_the_region() {
    let _serialized = SERIALIZED.lock().await;
    let store = open(memory_store(), &config(MIN_FLUSH_INTERVAL, u64::MAX)).await;
    let one = region(1);
    let first = append(&store, one, "a1").await.unwrap().last_entry_ids[&one];
    let second = append(&store, one, "a2").await.unwrap().last_entry_ids[&one];
    store.obsolete(&provider(one), one, first).await.unwrap();
    assert_eq!(Some(first), watermark(&store, one));

    // Each hand-off records the watermark, not its bound, and the entry
    // above the watermark stays readable.
    let bound = id(5, 3);
    store.handoff(&provider(one), bound).await.unwrap();
    assert_eq!(
        vec![release(one, first)],
        releases_of(store.io.as_ref(), 6).await
    );
    let bound = id(7, 1);
    store.handoff(&provider(one), bound).await.unwrap();
    assert_eq!(
        vec![release(one, first)],
        releases_of(store.io.as_ref(), 8).await
    );
    assert_eq!(Some(first), watermark(&store, one));
    assert_eq!(
        expected_entries(one, &[(second, "a2")]),
        read_entries(&store, one, 0).await
    );
    store.stop().await.unwrap();
}

#[tokio::test]
async fn test_store_handoff_admitted_after_stop_began_keeps_nothing() {
    let _serialized = SERIALIZED.lock().await;
    for poisoned in [false, true] {
        let store = open(memory_store(), &manual()).await;
        let one = region(1);
        // Stop sets its flag before the actor handles a command, so a
        // hand-off the actor handles after that fails as stopped, also on a
        // poisoned store, and keeps no floor, record or waiter.
        let (stopped, next_object_seq, records, waiters) = inspect_actor(&store, move |actor| {
            if poisoned {
                set_terminal(
                    &actor.terminal_error,
                    WalObjectSequenceExhaustedSnafu {
                        last_object_seq: 1_u64,
                    }
                    .build(),
                );
            }
            let next_object_seq = actor.next_object_seq;
            actor.stopped.store(true, Ordering::Release);
            let result = actor.handle_handoff(one, id(9, 1));
            actor.stopped.store(false, Ordering::Release);
            (
                matches!(result, Err(Error::ObjectStoreWalStopped { .. })),
                actor.next_object_seq == next_object_seq,
                actor.pending_releases.len(),
                actor.handoff_waiters.len(),
            )
        })
        .await;
        assert!(stopped, "poisoned: {poisoned}");
        assert!(next_object_seq);
        assert_eq!(0, records);
        assert_eq!(0, waiters);
        let _ = store.stop().await;
    }
}

#[tokio::test]
async fn test_store_handoff_starts_the_region_history_on_a_prefix_found_empty() {
    let _serialized = SERIALIZED.lock().await;
    let store = open(memory_store(), &config(MIN_FLUSH_INTERVAL, u64::MAX)).await;
    let (one, two) = (region(1), region(2));
    let bound = id(9, 1);
    store.handoff(&provider(one), bound).await.unwrap();

    // The store accepts the history of the region handed over to it,
    // though it found its prefix empty, and only that one. The record
    // object reclaims the start object, and the store goes on taking
    // appends.
    assert_eq!(None, missing_history(&store, one, bound).await);
    assert!(missing_history(&store, two, 0).await.is_some());
    assert_eq!(vec![10], collected_object_seqs(&store).await);
    append(&store, two, "b1").await.unwrap();
    store.stop().await.unwrap();
}

#[tokio::test]
async fn test_store_handoffs_in_one_interval_share_an_object() {
    let _serialized = SERIALIZED.lock().await;
    let store = open(memory_store(), &manual()).await;
    let (one, two) = (region(1), region(2));
    let handoffs = [one, two].map(|region_id| {
        let store = store.clone();
        tokio::spawn(async move { store.handoff(&provider(region_id), 0).await })
    });
    wait_for_handoff_waiters(&store, 2).await;
    assert!(handoffs.iter().all(|handoff| !handoff.is_finished()));

    store.seal_open_batch().await.unwrap();
    for handoff in handoffs {
        handoff.await.unwrap().unwrap();
    }
    assert_eq!(vec![1], collected_object_seqs(&store).await);
    assert_eq!(
        vec![release(one, 0), release(two, 0)],
        releases_of(store.io.as_ref(), 1).await
    );
    store.stop().await.unwrap();
}

/// A hand-off whose floor must pass ids in the open batch seals that batch
/// first: an id of another region under the given bound, or an id issued
/// to the region itself, whose largest issued id then is the bound. The
/// record goes into the first object above the bound.
#[tokio::test]
async fn test_store_handoff_seals_the_open_batch_below_the_floor() {
    let _serialized = SERIALIZED.lock().await;
    let (one, two) = (region(1), region(2));
    // The appended region, the hand-off's entry id, the bound it returns
    // and the object of its record.
    for (appended_region, entry_id, bound, record_seq) in
        [(two, id(5, 1), id(5, 1), 6), (one, 0, id(1, 1), 2)]
    {
        let store = open(memory_store(), &manual()).await;
        // The append waits in the open batch under sequence 1.
        let [appended] = spawn_appends(&store, appended_region, 1)
            .await
            .try_into()
            .unwrap();
        let handoff = {
            let store = store.clone();
            tokio::spawn(async move { store.handoff(&provider(one), entry_id).await })
        };
        wait_for_handoff_waiters(&store, 1).await;
        // The hand-off's own seal created the object of the append.
        let appended = timeout(WAIT, appended).await.unwrap().unwrap().unwrap();
        assert_eq!(id(1, 1), appended.last_entry_ids[&appended_region]);
        store.seal_open_batch().await.unwrap();
        assert_eq!(
            bound,
            timeout(WAIT, handoff).await.unwrap().unwrap().unwrap()
        );
        assert_eq!(vec![1, record_seq], collected_object_seqs(&store).await);
        assert_eq!(
            vec![release(one, 0)],
            releases_of(store.io.as_ref(), record_seq).await
        );
        store.stop().await.unwrap();
    }
}

#[tokio::test]
async fn test_store_handoff_without_io_permission_keeps_the_floor_and_the_record() {
    let _serialized = SERIALIZED.lock().await;
    let store = open(memory_store(), &manual()).await;
    let permit = Arc::new(TestIoPermit::default());
    store.set_io_permit(permit.clone()).unwrap();
    let one = region(1);
    let bound = id(5, 1);
    let error = store.handoff(&provider(one), bound).await.unwrap_err();
    assert!(
        matches!(error, Error::ObjectStoreWalLeaseExpired { .. }),
        "unexpected error: {error:?}"
    );
    assert!(error.retry_hint().is_retryable());

    // Once permission returns, the record goes into an object above the
    // bound, and later ids of the region are above it too.
    permit.0.store(true, Ordering::Release);
    store.seal_open_batch().await.unwrap();
    assert_eq!(
        vec![release(one, 0)],
        releases_of(store.io.as_ref(), 6).await
    );
    let [append_one] = spawn_appends(&store, one, 1).await.try_into().unwrap();
    store.seal_open_batch().await.unwrap();
    let next = timeout(WAIT, append_one)
        .await
        .unwrap()
        .unwrap()
        .unwrap()
        .last_entry_ids[&one];
    assert!(next > bound, "{next} is not above {bound}");
    store.stop().await.unwrap();
}

#[tokio::test]
async fn test_store_enqueued_handoff_behind_an_open_batch_without_io_permission_keeps_the_floor() {
    let _serialized = SERIALIZED.lock().await;
    let store = open(memory_store(), &enqueued(manual())).await;
    let permit = Arc::new(TestIoPermit(AtomicBool::new(true)));
    store.set_io_permit(permit.clone()).unwrap();
    let (one, two) = (region(1), region(2));
    // Acknowledged on admission, the entry stays in the open batch under
    // sequence 1.
    let appended = append(&store, two, "b1").await.unwrap().last_entry_ids[&two];
    assert_eq!(id(1, 1), appended);
    permit.0.store(false, Ordering::Release);
    let bound = id(5, 1);
    let error = store.handoff(&provider(one), bound).await.unwrap_err();
    assert!(
        matches!(error, Error::ObjectStoreWalLeaseExpired { .. }),
        "unexpected error: {error:?}"
    );
    assert!(error.retry_hint().is_retryable());
    // Retries keep one deferred bound per region, the largest.
    let largest = id(9, 1);
    for retry in [bound, largest, bound] {
        assert!(store.handoff(&provider(one), retry).await.is_err());
    }
    assert_eq!(
        vec![(one, largest)],
        inspect_actor(&store, |actor| actor
            .deferred_handoffs
            .iter()
            .map(|(region_id, bound)| (*region_id, *bound))
            .collect::<Vec<_>>())
        .await
    );
    let bound = largest;

    // Once permission returns, the open batch is sealed under its own
    // sequence and the record goes into the first object above the
    // bound, without another hand-off.
    permit.0.store(true, Ordering::Release);
    store.seal_open_batch().await.unwrap();
    store.seal_open_batch().await.unwrap();
    assert_eq!(
        vec![release(one, 0)],
        releases_of(store.io.as_ref(), 10).await
    );
    assert_eq!(
        expected_entries(two, &[(appended, "b1")]),
        read_entries(&store, two, 0).await
    );
    let next = append(&store, one, "a1").await.unwrap().last_entry_ids[&one];
    assert!(next > bound, "{next} is not above {bound}");
    store.stop().await.unwrap();
}

#[tokio::test]
async fn test_store_cancelled_handoffs_leave_at_most_one_closed_waiter() {
    let _serialized = SERIALIZED.lock().await;
    let store = open(memory_store(), &manual()).await;
    let one = region(1);
    // Each caller stops waiting before the record's object is sealed; each
    // admission drops the closed waiters before it, so only the last one
    // is left.
    let (waiters, records) = inspect_actor(&store, move |actor| {
        for _ in 0..3 {
            drop(actor.handle_handoff(one, id(5, 1)).unwrap());
        }
        (actor.handoff_waiters.len(), actor.pending_releases.len())
    })
    .await;
    assert_eq!((1, 1), (waiters, records));
    store.stop().await.unwrap();
}

/// A durable hand-off whose record was not yet sealed into a batch when
/// stop begins is sealed into stop's last object and gets that object's
/// outcome: success with its record, or stopped if the create fails.
#[tokio::test]
async fn test_store_pending_handoff_at_stop_gets_the_last_object() {
    let _serialized = SERIALIZED.lock().await;
    for fail in [false, true] {
        let store = open(memory_store(), &manual()).await;
        let one = region(1);
        let handoff = {
            let store = store.clone();
            tokio::spawn(async move { store.handoff(&provider(one), 0).await })
        };
        wait_for_handoff_waiters(&store, 1).await;
        store.hold_creates();
        let stop = {
            let store = store.clone();
            tokio::spawn(async move { store.stop().await })
        };
        store.wait_for_parked_creates(1).await.unwrap();
        assert!(!handoff.is_finished());
        if fail {
            store.fail_creates();
        }
        store.release_creates();
        let handoff = timeout(WAIT, handoff).await.unwrap().unwrap();
        let stopped = timeout(WAIT, stop).await.unwrap().unwrap();
        if fail {
            assert!(
                matches!(handoff, Err(Error::ObjectStoreWalStopped { .. })),
                "{handoff:?}"
            );
            // Stop reports the record it lost.
            assert!(stopped.is_err());
        } else {
            handoff.unwrap();
            stopped.unwrap();
            assert_eq!(
                vec![release(one, 0)],
                releases_of(store.io.as_ref(), 1).await
            );
        }
    }
}

#[tokio::test]
async fn test_store_deferred_handoff_sealed_after_stop_began_keeps_no_record() {
    let _serialized = SERIALIZED.lock().await;
    let store = open(memory_store(), &enqueued(manual())).await;
    let permit = Arc::new(TestIoPermit(AtomicBool::new(true)));
    store.set_io_permit(permit.clone()).unwrap();
    let (one, two) = (region(1), region(2));
    append(&store, two, "b1").await.unwrap();
    permit.0.store(false, Ordering::Release);
    assert!(store.handoff(&provider(one), id(5, 1)).await.is_err());
    permit.0.store(true, Ordering::Release);
    // A seal after stop began moves no deferred floor, so it keeps no record.
    let records = inspect_actor(&store, |actor| {
        actor.stopped.store(true, Ordering::Release);
        actor.flush_open_batch();
        actor.stopped.store(false, Ordering::Release);
        actor.pending_releases.len()
    })
    .await;
    assert_eq!(0, records);
    store.stop().await.unwrap();
}

#[tokio::test]
async fn test_store_durable_handoff_behind_an_open_batch_without_io_permission_keeps_the_floor() {
    let _serialized = SERIALIZED.lock().await;
    let store = open(memory_store(), &manual()).await;
    let permit = Arc::new(TestIoPermit(AtomicBool::new(true)));
    store.set_io_permit(permit.clone()).unwrap();
    let (one, two) = (region(1), region(2));
    // The append waits in the open batch under sequence 1.
    let appended = spawn_appends(&store, two, 1).await.pop().unwrap();
    permit.0.store(false, Ordering::Release);
    let bound = id(5, 1);
    let error = store.handoff(&provider(one), bound).await.unwrap_err();
    assert!(
        matches!(error, Error::ObjectStoreWalLeaseExpired { .. }),
        "unexpected error: {error:?}"
    );
    assert!(error.retry_hint().is_retryable());
    // Losing permission rolled the open batch back.
    assert!(timeout(WAIT, appended).await.unwrap().unwrap().is_err());

    // Once permission returns, the record goes into the first object
    // above the bound without another hand-off or append.
    permit.0.store(true, Ordering::Release);
    store.seal_open_batch().await.unwrap();
    assert_eq!(
        vec![release(one, 0)],
        releases_of(store.io.as_ref(), 6).await
    );
    let next = spawn_appends(&store, one, 1).await.pop().unwrap();
    store.seal_open_batch().await.unwrap();
    let next = timeout(WAIT, next)
        .await
        .unwrap()
        .unwrap()
        .unwrap()
        .last_entry_ids[&one];
    assert!(next > bound, "{next} is not above {bound}");
    store.stop().await.unwrap();
}

#[tokio::test]
async fn test_store_handoff_fails_while_the_store_is_failing_and_keeps_the_floor() {
    let _serialized = SERIALIZED.lock().await;
    let (store, io, mut parked) = open_parking_creates(memory_store(), &enqueued(manual())).await;
    let (one, two, three) = (region(1), region(2), region(3));
    let appended = append(&store, two, "b1").await.unwrap().last_entry_ids[&two];
    let sealed = {
        let store = store.clone();
        tokio::spawn(async move { store.seal_open_batch().await })
    };
    let (object_seq, create) = next_parked_operation(&mut parked).await;
    assert_eq!(1, object_seq);
    let (one_bound, three_bound) = (id(5, 1), id(7, 1));
    let waiting = {
        let store = store.clone();
        tokio::spawn(async move { store.handoff(&provider(one), one_bound).await })
    };
    wait_for_handoff_waiters(&store, 1).await;

    // The refused create makes the store fail: the waiting hand-off and
    // one admitted afterwards fail at once.
    io.creates_refused.store(true, Ordering::SeqCst);
    create.send(false).unwrap();
    let error = timeout(WAIT, waiting).await.unwrap().unwrap().unwrap_err();
    assert_rejected(&error, ErrorKind::PermissionDenied);
    let error = store
        .handoff(&provider(three), three_bound)
        .await
        .unwrap_err();
    assert_rejected(&error, ErrorKind::PermissionDenied);

    // Once a create succeeds, both records go into the first object above
    // both bounds without another hand-off, and later ids are above them.
    io.creates_refused.store(false, Ordering::SeqCst);
    let (object_seq, create) = next_parked_operation(&mut parked).await;
    assert_eq!(1, object_seq);
    create.send(true).unwrap();
    timeout(WAIT, sealed).await.unwrap().unwrap().unwrap();
    assert_eq!(0, failing_stores());
    assert_eq!(
        expected_entries(two, &[(appended, "b1")]),
        read_entries(&store, two, 0).await
    );
    let sealed = {
        let store = store.clone();
        tokio::spawn(async move { store.seal_open_batch().await })
    };
    let (object_seq, create) = next_parked_operation(&mut parked).await;
    assert_eq!(8, object_seq);
    create.send(true).unwrap();
    timeout(WAIT, sealed).await.unwrap().unwrap().unwrap();
    assert_eq!(
        vec![release(one, 0), release(three, 0)],
        releases_of(io.as_ref(), 8).await
    );
    io.creates_parked.store(false, Ordering::SeqCst);
    let next = append(&store, one, "a1").await.unwrap().last_entry_ids[&one];
    assert!(next > three_bound, "{next} is not above {three_bound}");
    store.stop().await.unwrap();
}

#[tokio::test]
async fn test_store_handoff_waiting_for_its_object_fails_when_io_permission_is_lost() {
    let _serialized = SERIALIZED.lock().await;
    let store = open(memory_store(), &manual()).await;
    let permit = Arc::new(TestIoPermit(AtomicBool::new(true)));
    store.set_io_permit(permit.clone()).unwrap();
    let one = region(1);
    let bound = id(5, 1);
    let handoff = {
        let store = store.clone();
        tokio::spawn(async move { store.handoff(&provider(one), bound).await })
    };
    wait_for_handoff_waiters(&store, 1).await;

    // The hand-off fails as soon as the store loses permission, and its
    // record goes above the bound once permission returns.
    permit.0.store(false, Ordering::Release);
    assert!(store.seal_open_batch().await.is_err());
    let error = timeout(WAIT, handoff).await.unwrap().unwrap().unwrap_err();
    assert!(error.retry_hint().is_retryable(), "{error:?}");
    assert!(
        format!("{error:?}").contains("node lease is unavailable or expired"),
        "unexpected error: {error:?}"
    );
    permit.0.store(true, Ordering::Release);
    store.seal_open_batch().await.unwrap();
    assert_eq!(
        vec![release(one, 0)],
        releases_of(store.io.as_ref(), 6).await
    );
    store.stop().await.unwrap();
}

#[tokio::test]
async fn test_store_enqueued_handoff_answers_once_its_object_is_durable() {
    let _serialized = SERIALIZED.lock().await;
    let store = open(memory_store(), &enqueued(manual())).await;
    let one = region(1);
    store.hold_creates();
    let handoff = {
        let store = store.clone();
        tokio::spawn(async move { store.handoff(&provider(one), 0).await })
    };
    wait_for_handoff_waiters(&store, 1).await;
    let seal = {
        let store = store.clone();
        tokio::spawn(async move { store.seal_open_batch().await })
    };
    store.wait_for_parked_creates(1).await.unwrap();
    assert!(!handoff.is_finished());

    store.release_creates();
    timeout(WAIT, seal).await.unwrap().unwrap().unwrap();
    timeout(WAIT, handoff).await.unwrap().unwrap().unwrap();
    store.stop().await.unwrap();
}
