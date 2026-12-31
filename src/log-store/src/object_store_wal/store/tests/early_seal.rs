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

fn early_seal_gauges() -> EarlySealGauges {
    EarlySealGauges {
        allowed: METRIC_OBJECT_STORE_WAL_EARLY_SEAL_ALLOWED.get(),
        testing: METRIC_OBJECT_STORE_WAL_EARLY_SEAL_TESTING.get(),
    }
}

#[tokio::test]
async fn test_early_seal_waits_from_the_first_append() {
    let _serialized = SERIALIZED.lock().await;
    let interval = Duration::from_secs(60);
    let wait = Duration::from_secs(7);
    for (cfg, expected) in [
        (early_sealing(interval, wait, false), Some(wait)),
        // A wait of the flush interval turns early sealing off, adaptive
        // or not.
        (early_sealing(interval, interval, false), None),
        (early_sealing(interval, interval, true), None),
        (enqueued(early_sealing(interval, wait, false)), None),
        (enqueued(early_sealing(interval, wait, true)), None),
    ] {
        let store = open(memory_store(), &cfg).await;
        // Published before the actor handles anything.
        let published = inspect_actor(&store, |a| a.published_early_seal).await;
        assert_eq!(
            (i64::from(expected.is_some()), 0),
            (published.allowed, published.testing),
            "{cfg:?}"
        );
        let first = submit(&store, region(1), "a1").await;
        store.wait_for_admitted_appends(1).await.unwrap();
        let admitted_at =
            inspect_actor(&store, |a| a.open_batch.first_admitted_at().unwrap()).await;
        let second = submit(&store, region(1), "a2").await;
        store.wait_for_admitted_appends(2).await.unwrap();
        let (seal_at, has_policy) = inspect_actor(&store, |a| {
            (a.early_seal_at(), a.early_seal_policy.is_some())
        })
        .await;
        assert_eq!(expected, seal_at.map(|at| at - admitted_at), "{cfg:?}");
        assert!(!has_policy, "{cfg:?}");
        store.seal_open_batch().await.unwrap();
        assert_eq!(id(1, 1), first.await.unwrap().last_entry_ids[&region(1)]);
        assert_eq!(id(1, 2), second.await.unwrap().last_entry_ids[&region(1)]);
        store.stop().await.unwrap();
    }
}

#[tokio::test]
async fn test_early_seal_applies_while_the_policy_seals_early() {
    let _serialized = SERIALIZED.lock().await;
    let wait = Duration::from_secs(7);
    let store = open(
        memory_store(),
        &early_sealing(Duration::from_secs(60), wait, true),
    )
    .await;
    let append = submit(&store, region(1), "a1").await;
    store.wait_for_admitted_appends(1).await.unwrap();
    for (early, expected) in [(false, None), (true, Some(wait))] {
        let sealed_after = inspect_actor(&store, move |a| {
            a.early_seal_policy = Some(EarlySealPolicy::fixed(early));
            let admitted_at = a.open_batch.first_admitted_at().unwrap();
            a.early_seal_at().map(|at| at - admitted_at)
        })
        .await;
        assert_eq!(expected, sealed_after);
        // The actor publishes the gauges before it takes the next command.
        let published = inspect_actor(&store, |a| a.published_early_seal).await;
        assert_eq!(
            (i64::from(early), 0),
            (published.allowed, published.testing)
        );
    }
    store.seal_open_batch().await.unwrap();
    timeout(WAIT, append).await.unwrap().unwrap();
    store.stop().await.unwrap();
}

#[tokio::test]
async fn test_early_seal_gauges_count_the_stores_in_each_state() {
    let _serialized = SERIALIZED.lock().await;
    wait_until(|| LIVE_ACTORS.load(Ordering::SeqCst) == 0).await;
    let base = early_seal_gauges();
    let interval = Duration::from_secs(60);
    let wait = Duration::from_secs(7);
    // The other store always allows early sealing and never tests it.
    let other = open(memory_store(), &early_sealing(interval, wait, false)).await;
    inspect_actor(&other, |_| ()).await;
    let store = open(memory_store(), &early_sealing(interval, wait, true)).await;
    for (policy, allowed, testing) in [
        (EarlySealPolicy::fixed(false), 1, 0),
        (EarlySealPolicy::fixed(true), 2, 0),
        (EarlySealPolicy::testing(false), 1, 1),
        (EarlySealPolicy::testing(true), 2, 1),
    ] {
        inspect_actor(&store, |a| a.early_seal_policy = Some(policy)).await;
        // The actor publishes the gauges before it takes the next command.
        let exported = inspect_actor(&store, |_| early_seal_gauges()).await;
        assert_eq!(
            (allowed, testing),
            (
                exported.allowed - base.allowed,
                exported.testing - base.testing
            )
        );
    }

    store.stop().await.unwrap();
    other.stop().await.unwrap();
    wait_until(|| LIVE_ACTORS.load(Ordering::SeqCst) == 0).await;
    assert_eq!(base, early_seal_gauges());
}

/// A deadline that was set before stop began does not seal once it did and
/// is not set again, so a pending hand-off still gets the outcome of stop's
/// last object.
#[tokio::test]
async fn test_early_seal_deadline_does_not_seal_after_stop_began() {
    let _serialized = SERIALIZED.lock().await;
    let cfg = early_sealing(Duration::from_secs(3600), Duration::from_secs(1800), false);
    let store = open(memory_store(), &cfg).await;
    let handoff = {
        let store = store.clone();
        tokio::spawn(async move { store.handoff(&provider(region(1)), 0).await })
    };
    wait_for_handoff_waiters(&store, 1).await;
    let append = submit(&store, region(2), "a1").await;
    store.wait_for_admitted_appends(1).await.unwrap();
    // The deadline is set, stop begins, and then the deadline fires.
    let (before, after) = inspect_actor(&store, |a| {
        let before = a.early_seal_at();
        a.stopped.store(true, Ordering::Release);
        a.on_early_seal_deadline();
        (before, a.early_seal_at())
    })
    .await;
    assert!(before.is_some());
    assert_eq!(None, after);

    store.stop().await.unwrap();
    timeout(WAIT, handoff).await.unwrap().unwrap().unwrap();
    assert!(matches!(
        timeout(WAIT, append).await.unwrap(),
        Err(Error::ObjectStoreWalStopped { .. })
    ));
    assert_eq!(
        vec![release(region(1), 0)],
        releases_of(store.io.as_ref(), 1).await
    );
}

#[tokio::test]
async fn test_early_seal_without_io_permission_fails_the_batch() {
    let _serialized = SERIALIZED.lock().await;
    let cfg = early_sealing(Duration::from_secs(3600), Duration::from_millis(1), false);
    let store = open(memory_store(), &cfg).await;
    let permit = Arc::new(TestIoPermit::default());
    store.set_io_permit(permit.clone()).unwrap();
    let expired = submit(&store, region(1), "expired").await;
    let error = timeout(WAIT, expired)
        .await
        .expect("the batch seals long before the flush interval ends")
        .unwrap_err();
    assert_eq!(RetryHint::RetryAfterRouteRefresh, error.retry_hint());
    assert_eq!(vec![0], object_seqs(store.io.as_ref()).await);

    // The failed batch used up object 1.
    permit.0.store(true, Ordering::Release);
    let next = submit(&store, region(1), "next").await;
    let next = timeout(WAIT, next).await.unwrap().unwrap();
    assert_eq!(id(2, 1), next.last_entry_ids[&region(1)]);
    store.stop().await.unwrap();
}

#[tokio::test]
async fn test_early_seal_test_ends_when_a_batch_fails() {
    let _serialized = SERIALIZED.lock().await;
    // The wait is long, so the batch stays open in either half of a pair.
    let cfg = early_sealing(Duration::from_secs(3600), Duration::from_secs(1800), true);
    let store = open(memory_store(), &cfg).await;
    let permit = Arc::new(TestIoPermit(AtomicBool::new(true)));
    store.set_io_permit(permit.clone()).unwrap();
    inspect_actor(&store, |a| {
        a.early_seal_policy = Some(EarlySealPolicy::one_pair_short());
    })
    .await;
    let failed = submit(&store, region(1), "failed").await;
    store.wait_for_admitted_appends(1).await.unwrap();

    permit.0.store(false, Ordering::Release);
    assert!(store.seal_open_batch().await.is_err());
    assert!(timeout(WAIT, failed).await.unwrap().is_err());
    let state = inspect_actor(&store, |a| {
        let policy = a.early_seal_policy.as_ref().unwrap();
        (policy.is_testing(), policy.seals_early())
    })
    .await;
    assert_eq!((false, false), state);

    permit.0.store(true, Ordering::Release);
    store.stop().await.unwrap();
}

#[tokio::test]
async fn test_early_seal_test_ends_when_the_store_is_poisoned() {
    let _serialized = SERIALIZED.lock().await;
    wait_until(|| LIVE_ACTORS.load(Ordering::SeqCst) == 0).await;
    let gauges = early_seal_gauges();
    let object_store = memory_store();
    // The wait is long, so the batch stays open in either half of a pair.
    let cfg = early_sealing(Duration::from_secs(3600), Duration::from_secs(1800), true);
    let store = open(object_store.clone(), &cfg).await;
    inspect_actor(&store, |a| {
        a.early_seal_policy = Some(EarlySealPolicy::one_pair_short());
    })
    .await;
    // Another writer of the same epoch took sequence 1.
    put_foreign(&object_store, 1, 1).await;
    let append = submit(&store, region(1), "a1").await;
    store.wait_for_admitted_appends(1).await.unwrap();
    let published = inspect_actor(&store, |a| a.published_early_seal).await;
    assert_eq!(1, published.testing);

    assert!(store.seal_open_batch().await.is_err());
    let error = timeout(WAIT, append).await.unwrap().unwrap_err();
    assert!(
        matches!(unwrap_shared(&error), Error::WalObjectConflict { .. }),
        "unexpected error: {error:?}"
    );
    // The actor still runs, without a policy that could test again.
    let state = inspect_actor(&store, |a| {
        (
            a.early_seal_policy.is_some(),
            a.seals_early(),
            early_seal_gauges(),
        )
    })
    .await;
    assert_eq!((false, false, gauges), state);
    store.stop().await.unwrap();
}

#[tokio::test]
async fn test_early_seal_tests_by_default_and_exports_its_state() {
    let _serialized = SERIALIZED.lock().await;
    wait_until(|| LIVE_ACTORS.load(Ordering::SeqCst) == 0).await;
    let base = early_seal_gauges();
    let store = open(memory_store(), &ObjectStoreWalConfig::default()).await;
    // The first test starts with the first tick of the policy.
    let (early, exported) = timeout(WAIT, async {
        loop {
            let (state, exported) = inspect_actor(&store, |a| {
                let policy = a.early_seal_policy.as_ref();
                (
                    policy.map(|policy| (policy.is_testing(), policy.seals_early())),
                    early_seal_gauges(),
                )
            })
            .await;
            let (testing, early) = state.expect("the default configuration has a policy");
            if testing {
                return (early, exported);
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let expected = EarlySealGauges {
        allowed: base.allowed + i64::from(early),
        testing: base.testing + 1,
    };
    assert_eq!(expected, exported);

    store.stop().await.unwrap();
    wait_until(|| LIVE_ACTORS.load(Ordering::SeqCst) == 0).await;
    assert_eq!(base, early_seal_gauges());
}

#[tokio::test]
async fn test_early_seal_waits_for_the_creates_of_failed_batches() {
    let _serialized = SERIALIZED.lock().await;
    let cfg = early_sealing(Duration::from_secs(3600), Duration::from_millis(1), false);
    let (store, _io, mut parked) = open_parking_creates(memory_store(), &cfg).await;
    let permit = Arc::new(TestIoPermit(AtomicBool::new(true)));
    store.set_io_permit(permit.clone()).unwrap();
    let mut failed = Vec::new();
    let mut releases = Vec::new();
    for _ in 0..MAX_IN_FLIGHT_CREATES {
        failed.push(submit(&store, region(1), "failed").await);
        releases.push(next_parked_operation(&mut parked).await.1);
    }
    // The batches fail, and their creates still hold every slot.
    permit.0.store(false, Ordering::Release);
    assert!(store.seal_open_batch().await.is_err());
    for ticket in failed {
        assert!(timeout(WAIT, ticket).await.unwrap().is_err());
    }
    permit.0.store(true, Ordering::Release);

    let next = submit(&store, region(1), "next").await;
    store
        .wait_for_admitted_appends(MAX_IN_FLIGHT_CREATES + 1)
        .await
        .unwrap();
    let state = inspect_actor(&store, |a| {
        (
            a.sealed.len(),
            a.creates.len(),
            a.open_batch.is_empty(),
            a.early_seal_at(),
        )
    })
    .await;
    assert_eq!((0, MAX_IN_FLIGHT_CREATES, false, None), state);

    // The batch seals once one of them returns.
    releases.remove(0).send(true).unwrap();
    let (_, release) = next_parked_operation(&mut parked).await;
    release.send(true).unwrap();
    timeout(WAIT, next).await.unwrap().unwrap();
    for release in releases {
        release.send(true).unwrap();
    }
    store.stop().await.unwrap();
}

#[tokio::test]
async fn test_early_seal_waits_for_created_batches_behind_a_slow_create() {
    let _serialized = SERIALIZED.lock().await;
    let cfg = early_sealing(Duration::from_secs(3600), Duration::from_millis(1), false);
    let (store, _io, mut parked) = open_parking_creates(memory_store(), &cfg).await;
    let mut tickets = Vec::new();
    let mut releases = HashMap::new();
    for _ in 0..MAX_IN_FLIGHT_CREATES {
        tickets.push(submit(&store, region(1), "a1").await);
        let (object_seq, release) = next_parked_operation(&mut parked).await;
        releases.insert(object_seq, release);
    }
    // Object 2 is created and leaves its slot, but waits for object 1.
    releases.remove(&2).unwrap().send(true).unwrap();
    timeout(WAIT, async {
        while inspect_actor(&store, |a| a.creates.len()).await == MAX_IN_FLIGHT_CREATES {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    tickets.push(submit(&store, region(1), "a2").await);
    store
        .wait_for_admitted_appends(tickets.len())
        .await
        .unwrap();
    let state = inspect_actor(&store, |a| {
        (
            a.sealed.len(),
            a.creates.len(),
            a.open_batch.is_empty(),
            a.early_seal_at(),
        )
    })
    .await;
    assert_eq!(
        (
            MAX_IN_FLIGHT_CREATES,
            MAX_IN_FLIGHT_CREATES - 1,
            false,
            None
        ),
        state
    );
    for ticket in &mut tickets {
        assert!(ticket.now_or_never().is_none());
    }

    // Once object 1 is created both are indexed, and the open batch seals.
    releases.remove(&1).unwrap().send(true).unwrap();
    let (object_seq, release) = next_parked_operation(&mut parked).await;
    releases.insert(object_seq, release);
    for release in releases.into_values() {
        release.send(true).unwrap();
    }
    for (index, ticket) in tickets.into_iter().enumerate() {
        let response = timeout(WAIT, ticket).await.unwrap().unwrap();
        assert_eq!(id(index as u64 + 1, 1), response.last_entry_ids[&region(1)]);
    }
    store.stop().await.unwrap();
}

#[tokio::test]
async fn test_early_seal_policy_counts_the_time_and_bytes_of_waiting_entries() {
    let _serialized = SERIALIZED.lock().await;
    let cfg = early_sealing(Duration::from_secs(3600), Duration::from_secs(1), true);
    let store = open(memory_store(), &cfg).await;
    store.hold_creates();
    inspect_actor(&store, |a| {
        a.early_seal_policy = Some(EarlySealPolicy::fixed(false));
    })
    .await;
    let first = submit(&store, region(1), "a1").await;
    store.wait_for_admitted_appends(1).await.unwrap();
    // The entries wait from the seal on, the encoding included.
    let is_waiting = |a: &mut Actor| a.early_seal_policy.as_ref().unwrap().is_waiting();
    let before = inspect_actor(&store, move |a| {
        let before = is_waiting(a);
        a.flush_open_batch();
        before
    })
    .await;
    assert!(!before);
    assert!(inspect_actor(&store, is_waiting).await);
    let second = submit(&store, region(1), "a2").await;
    store.wait_for_admitted_appends(2).await.unwrap();
    let (waiting, waiting_bytes, idle_bytes) = timeout(WAIT, async {
        loop {
            let counted =
                inspect_actor(&store, |a| a.early_seal_policy.as_ref().unwrap().counted()).await;
            if counted.1 > 0 {
                return counted;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert!(!waiting.is_zero());
    assert!(idle_bytes > 0);
    assert_eq!(idle_bytes, waiting_bytes);

    store.release_creates();
    store.seal_open_batch().await.unwrap();
    timeout(WAIT, first).await.unwrap().unwrap();
    timeout(WAIT, second).await.unwrap().unwrap();
    store.stop().await.unwrap();
}

#[tokio::test]
async fn test_early_seal_policy_starts_for_a_writer_that_waits() {
    let _serialized = SERIALIZED.lock().await;
    let cfg = early_sealing(Duration::from_millis(100), Duration::from_millis(1), true);
    let store = open(memory_store(), &cfg).await;
    inspect_actor(&store, |a| {
        a.early_seal_policy = Some(EarlySealPolicy::one_pair_short());
    })
    .await;
    // The writer sends its next append once the last one is acknowledged,
    // which is sooner for a batch that seals early.
    timeout(WAIT, async {
        loop {
            submit(&store, region(1), "a").await.await.unwrap();
            let on = |a: &mut Actor| {
                let policy = a.early_seal_policy.as_ref().unwrap();
                policy.seals_early() && !policy.is_testing()
            };
            if inspect_actor(&store, on).await {
                return;
            }
        }
    })
    .await
    .unwrap();
    store.stop().await.unwrap();
}
