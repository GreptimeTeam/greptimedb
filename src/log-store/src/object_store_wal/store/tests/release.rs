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
async fn test_bounded_release_batches_and_preserves_later_entries() {
    let _serialized = SERIALIZED.lock().await;
    for config in [eager(), enqueued(eager())] {
        let object_store = memory_store();
        let store = open(object_store.clone(), &config).await;
        let (one, two) = (region(1), region(2));
        store
            .append_batch(vec![entry(&store, one, "old")])
            .await
            .unwrap();
        store.seal_open_batch().await.unwrap();
        store
            .append_batch(vec![entry(&store, one, "keep")])
            .await
            .unwrap();
        store.seal_open_batch().await.unwrap();
        store.wait_durable(&provider(one), id(2, 1)).await.unwrap();
        let before = collected_object_seqs(&store).await;
        for (region_id, entry_id) in [(one, id(1, 1)), (one, 0), (two, 0)] {
            timeout(
                WAIT,
                store.release_entries(&provider(region_id), region_id, entry_id),
            )
            .await
            .unwrap()
            .unwrap();
        }
        // Admission never seals an object. Both regions share one release-only batch.
        assert_eq!(before, object_seqs(store.io.as_ref()).await);
        store.seal_open_batch().await.unwrap();
        assert_eq!(
            vec![release(one, id(1, 1)), release(two, 0)],
            releases_of(store.io.as_ref(), 3).await
        );
        store.stop().await.unwrap();
        let reopened = open(object_store, &config).await;
        assert_eq!(Some(id(1, 1)), watermark(&reopened, one));
        assert_eq!(
            expected_entries(one, &[(id(2, 1), "keep")]),
            read_entries(&reopened, one, 0).await
        );
        reopened.stop().await.unwrap();
    }
}

#[tokio::test]
async fn test_unreleased_regions_stay_listed_until_released_through_bound() {
    let _serialized = SERIALIZED.lock().await;
    for config in [manual(), enqueued(manual())] {
        let object_store = memory_store();
        let store = open(object_store.clone(), &config).await;
        assert_eq!(
            UnreleasedRegions {
                region_ids: Vec::new(),
                entry_id_bound: 0,
            },
            store.unreleased_regions()
        );
        let (one, two) = (region(1), region(2));
        let first = spawn_append_batch(
            &store,
            vec![
                entry(&store, one, "a"),
                entry(&store, two, "b"),
                entry(&store, two, "b2"),
            ],
        );
        store.wait_for_admitted_appends(1).await.unwrap();
        store.seal_open_batch().await.unwrap();
        first.await.unwrap().unwrap();
        // Region one appends again; its entry stays in the open batch.
        let later = spawn_append_batch(&store, vec![entry(&store, one, "c")]);
        store.wait_for_admitted_appends(2).await.unwrap();

        let listed = store.unreleased_regions();
        assert_eq!(
            HashSet::from([one, two]),
            listed.region_ids.iter().copied().collect::<HashSet<_>>()
        );
        // The bound is the largest indexed id: the entry in the open batch,
        // `id(2, 1)`, is not indexed yet and is above it.
        assert_eq!(id(1, 2), listed.entry_id_bound);
        // The bound is above the largest entry of region one.
        for region_id in listed.region_ids {
            store
                .release_entries(&store.provider(region_id), region_id, listed.entry_id_bound)
                .await
                .unwrap();
        }
        assert_eq!(
            UnreleasedRegions {
                region_ids: Vec::new(),
                entry_id_bound: id(1, 2),
            },
            store.unreleased_regions()
        );

        store.seal_open_batch().await.unwrap();
        later.await.unwrap().unwrap();
        let listed = store.unreleased_regions();
        assert_eq!(vec![one], listed.region_ids);
        assert_eq!(id(2, 1), listed.entry_id_bound);
        assert_eq!(
            expected_entries(one, &[(id(2, 1), "c")]),
            read_entries(&store, one, 0).await
        );
        // A region hidden only by an obsolete mark is listed again after a reopen.
        store.obsolete(&provider(one), one, id(2, 1)).await.unwrap();
        assert!(store.unreleased_regions().region_ids.is_empty());
        store.stop().await.unwrap();
        let reopened = open(object_store, &config).await;
        assert_eq!(vec![one], reopened.unreleased_regions().region_ids);
        reopened.stop().await.unwrap();
    }
}

#[tokio::test]
async fn test_bounded_release_preserves_entries_not_durable_at_admission() {
    let _serialized = SERIALIZED.lock().await;
    let object_store = memory_store();
    let config = enqueued(manual());
    let store = open(object_store.clone(), &config).await;
    let region_id = region(1);
    let admitted = append(&store, region_id, "keep")
        .await
        .unwrap()
        .last_entry_ids[&region_id];
    assert_eq!(id(1, 1), admitted);
    assert_eq!(0, latest(&store, region_id));
    store
        .release_entries(&provider(region_id), region_id, admitted)
        .await
        .unwrap();
    store.seal_open_batch().await.unwrap();
    store.crash().await;
    let reopened = open(object_store, &config).await;
    assert_eq!(
        expected_entries(region_id, &[(admitted, "keep")]),
        read_entries(&reopened, region_id, 0).await
    );
    reopened.stop().await.unwrap();
}

#[tokio::test]
async fn test_bounded_release_fences_future_appends_and_ignores_after_stop() {
    let _serialized = SERIALIZED.lock().await;
    for (config, released) in [(eager(), id(10, 1)), (enqueued(manual()), 0)] {
        let store = open(memory_store(), &config).await;
        let region_id = region(1);
        store
            .release_entries(&provider(region_id), region_id, id(10, 1))
            .await
            .unwrap();
        store
            .append_batch(vec![entry(&store, region_id, "new")])
            .await
            .unwrap();
        store.seal_open_batch().await.unwrap();
        assert_eq!(id(11, 1), latest(&store, region_id));
        assert_eq!(
            vec![release(region_id, released)],
            releases_of(store.io.as_ref(), 11).await
        );
        assert_eq!(
            expected_entries(region_id, &[(id(11, 1), "new")]),
            read_entries(&store, region_id, 0).await
        );
        store.stop().await.unwrap();
        let before = object_seqs(store.io.as_ref()).await;
        store
            .release_entries(&provider(region_id), region_id, EntryId::MAX)
            .await
            .unwrap();
        assert_eq!(before, object_seqs(store.io.as_ref()).await);
        assert_eq!(Some(released), watermark(&store, region_id));
    }
}

#[tokio::test]
async fn test_bounded_release_coalesces_behind_full_backlog() {
    let _serialized = SERIALIZED.lock().await;
    for ack_mode in [AckMode::Durable, AckMode::Enqueued] {
        for byte_limit in [1, u64::MAX] {
            let config = ObjectStoreWalConfig {
                ack_mode,
                max_unpersisted_bytes: ReadableSize(byte_limit),
                ..manual()
            };
            let (store, io, mut parked) = open_parking_creates(memory_store(), &config).await;
            for _ in 0..2 * MAX_SEALED_BATCHES {
                store
                    .release_entries(&provider(region(1)), region(1), 0)
                    .await
                    .unwrap();
                // Drive the timer's sealing path without waiting for parked I/O.
                let (response, _) = oneshot::channel();
                store
                    .command_tx
                    .send(Command::Seal { response })
                    .await
                    .unwrap();
            }
            // Same-channel admission is a barrier after the final Seal and
            // leaves a different region pending for the shutdown drain.
            store
                .release_entries(&provider(region(2)), region(2), 0)
                .await
                .unwrap();
            let expected = if byte_limit == 1 {
                1
            } else {
                MAX_SEALED_BATCHES
            };
            assert_eq!(
                expected,
                inspect_actor(&store, |actor| actor.sealed.len()).await
            );
            assert_eq!(vec![0], object_seqs(io.as_ref()).await);
            let mut stop = begin_spawned_stop(&store).await;
            io.creates_parked.store(false, Ordering::SeqCst);
            // Only already issued PUTs remain parked; later creates run normally.
            timeout(WAIT, async {
                loop {
                    tokio::select! {
                        operation = parked.recv() => {
                            let (_, release) = operation.unwrap();
                            release.send(true).unwrap();
                        }
                        result = &mut stop => break result.unwrap().unwrap(),
                    }
                }
            })
            .await
            .unwrap();
            let recovered = recover(io.as_ref()).await.unwrap();
            assert_eq!(Some(&0), recovered.released_entry_ids.get(&region(2)));
        }
    }
}

#[test]
fn test_retry_backoff_deadlines_and_cap() {
    let mut retry = RetryBackoff::default();
    let mut now = Instant::now();
    assert!(!retry.is_waiting(now));
    for millis in [
        100, 200, 400, 800, 1600, 3200, 6400, 12800, 25600, 30000, 30000,
    ] {
        retry.schedule(now);
        let deadline = now + Duration::from_millis(millis);
        assert_eq!(Some(deadline), retry.at);
        assert!(retry.is_waiting(deadline - Duration::from_nanos(1)));
        assert!(!retry.is_waiting(deadline));
        now = deadline;
    }
}

#[tokio::test]
async fn test_durable_release_retries_back_off_after_create_failure() {
    let _serialized = SERIALIZED.lock().await;
    let (store, io, mut parked) = open_parking_creates(memory_store(), &manual()).await;
    let region_id = region(1);
    store
        .release_entries(&provider(region_id), region_id, 0)
        .await
        .unwrap();
    // Manual sealing and actor-owned deadlines make this independent of
    // executor delays. Each failure must retain the record and grow the
    // delay; no upload may start while its deadline is in the future.
    for (index, next_delay) in [200, 400, 800, 1600, 3200, 6400, 12800, 25600, 30000, 30000]
        .into_iter()
        .enumerate()
    {
        let seal = {
            let store = store.clone();
            tokio::spawn(async move { store.seal_open_batch().await })
        };
        let (seq, create) = next_parked_operation(&mut parked).await;
        assert_eq!(index as u64 + 1, seq);
        create.send(false).unwrap();
        assert!(timeout(WAIT, seal).await.unwrap().unwrap().is_err());
        let next_seq = inspect_actor(&store, move |actor| {
            assert_eq!(Duration::from_millis(next_delay), actor.release_retry.delay);
            assert!(actor.release_retry.at.is_some());
            assert!(actor.release_retry_logged_at.is_some());
            assert_eq!(Some(&0), actor.pending_releases.get(&region_id));
            actor.release_retry.at = Some(Instant::now() + Duration::from_secs(3600));
            actor.next_object_seq
        })
        .await;
        store.seal_open_batch().await.unwrap();
        inspect_actor(&store, move |actor| {
            assert_eq!(next_seq, actor.next_object_seq);
            assert!(actor.sealed.is_empty());
            actor.release_retry.at = Some(Instant::now());
        })
        .await;
    }

    let seal = {
        let store = store.clone();
        tokio::spawn(async move { store.seal_open_batch().await })
    };
    let (seq, create) = next_parked_operation(&mut parked).await;
    create.send(true).unwrap();
    timeout(WAIT, seal).await.unwrap().unwrap().unwrap();
    inspect_actor(&store, |actor| {
        assert_eq!(CREATE_RETRY_DELAY, actor.release_retry.delay);
        assert_eq!(None, actor.release_retry.at);
        assert_eq!(None, actor.release_retry_logged_at);
    })
    .await;
    assert_eq!(
        vec![release(region_id, 0)],
        releases_of(io.as_ref(), seq).await
    );

    // A fresh failure after successful indexing must start at the initial
    // delay, rather than retaining the capped delay from the old outage.
    store
        .release_entries(&provider(region_id), region_id, 0)
        .await
        .unwrap();
    let seal = {
        let store = store.clone();
        tokio::spawn(async move { store.seal_open_batch().await })
    };
    let (_, create) = next_parked_operation(&mut parked).await;
    create.send(false).unwrap();
    assert!(timeout(WAIT, seal).await.unwrap().unwrap().is_err());
    inspect_actor(&store, |actor| {
        assert_eq!(CREATE_RETRY_DELAY * 2, actor.release_retry.delay);
        actor.release_retry.at = Some(Instant::now() + Duration::from_secs(3600));
    })
    .await;
    // Shutdown still drains pending records despite the future deadline.
    let stop = begin_spawned_stop(&store).await;
    let (_, create) = next_parked_operation(&mut parked).await;
    create.send(true).unwrap();
    timeout(WAIT, stop).await.unwrap().unwrap().unwrap();
}

#[tokio::test]
async fn test_durable_release_timer_recovers_before_shutdown() {
    let _serialized = SERIALIZED.lock().await;
    let config = ObjectStoreWalConfig {
        flush_interval: MIN_FLUSH_INTERVAL,
        durable_batch_wait: MIN_FLUSH_INTERVAL,
        ..manual()
    };
    let (store, io, mut parked) = open_parking_creates(memory_store(), &config).await;
    let region_id = region(1);
    store
        .release_entries(&provider(region_id), region_id, 0)
        .await
        .unwrap();
    let (seq, create) = next_parked_operation(&mut parked).await;
    assert_eq!(1, seq);
    create.send(false).unwrap();
    // Only timer ticks can issue the retry: no manual seal or stop occurs.
    let (seq, create) = next_parked_operation(&mut parked).await;
    assert_eq!(2, seq);
    create.send(true).unwrap();
    timeout(WAIT, async {
        while inspect_actor(&store, |actor| actor.last_indexed.object_seq).await < seq {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(
        vec![release(region_id, 0)],
        releases_of(io.as_ref(), seq).await
    );
    let recovered = recover(io.as_ref()).await.unwrap();
    assert_eq!(Some(&0), recovered.released_entry_ids.get(&region_id));
    store.stop().await.unwrap();
}

#[tokio::test]
async fn test_durable_release_backoff_allows_data_and_permanent_releases() {
    let _serialized = SERIALIZED.lock().await;
    let (store, io, mut parked) = open_parking_creates(memory_store(), &eager()).await;
    let region_id = region(1);
    store
        .release_entries(&provider(region_id), region_id, 0)
        .await
        .unwrap();
    let seal = {
        let store = store.clone();
        tokio::spawn(async move { store.seal_open_batch().await })
    };
    let (_, create) = next_parked_operation(&mut parked).await;
    create.send(false).unwrap();
    assert!(timeout(WAIT, seal).await.unwrap().unwrap().is_err());
    inspect_actor(&store, |actor| {
        actor.release_retry.at = Some(Instant::now() + Duration::from_secs(3600));
    })
    .await;

    // A data batch can carry the retained release before its deadline.
    let append = spawn_append_batch(&store, vec![entry(&store, region_id, "data")]);
    let (seq, create) = next_parked_operation(&mut parked).await;
    assert_eq!(2, seq);
    create.send(false).unwrap();
    assert!(timeout(WAIT, append).await.unwrap().unwrap().is_err());
    inspect_actor(&store, move |actor| {
        // Rolling back a data batch carrying a release also grows the
        // backoff for the next release-only attempt.
        assert_eq!(CREATE_RETRY_DELAY * 4, actor.release_retry.delay);
        assert_eq!(Some(&0), actor.pending_releases.get(&region_id));
        actor.release_retry.at = Some(Instant::now() + Duration::from_secs(3600));
    })
    .await;

    // A permanent release still seals immediately and waits for indexing.
    let permanent_release = {
        let store = store.clone();
        tokio::spawn(async move { store.obsolete_all(&provider(region_id), region_id).await })
    };
    let (seq, create) = next_parked_operation(&mut parked).await;
    assert_eq!(3, seq);
    create.send(true).unwrap();
    timeout(WAIT, permanent_release)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    inspect_actor(&store, |actor| {
        assert_eq!(CREATE_RETRY_DELAY, actor.release_retry.delay);
        assert_eq!(None, actor.release_retry.at);
    })
    .await;
    assert_eq!(
        vec![release(region_id, EntryId::MAX)],
        releases_of(io.as_ref(), seq).await
    );
    store.stop().await.unwrap();
}

#[tokio::test]
async fn test_bounded_release_shutdown_persists_pending_records() {
    let _serialized = SERIALIZED.lock().await;
    for config in [manual(), enqueued(manual())] {
        let object_store = memory_store();
        let store = open(object_store.clone(), &config).await;
        let region_id = region(1);
        store
            .release_entries(&provider(region_id), region_id, 0)
            .await
            .unwrap();
        assert_eq!(vec![0], object_seqs(store.io.as_ref()).await);
        store.stop().await.unwrap();
        let reopened = open(object_store, &config).await;
        assert_eq!(Some(0), watermark(&reopened, region_id));
        reopened.stop().await.unwrap();
    }
}

#[tokio::test]
async fn test_bounded_release_crash_before_sealing_retains_history() {
    let _serialized = SERIALIZED.lock().await;
    let object_store = memory_store();
    let store = open(object_store.clone(), &eager()).await;
    let region_id = region(1);
    store
        .append_batch(vec![entry(&store, region_id, "keep")])
        .await
        .unwrap();
    store
        .release_entries(&provider(region_id), region_id, id(1, 1))
        .await
        .unwrap();
    store.crash().await;
    let reopened = open(object_store, &eager()).await;
    assert_eq!(None, watermark(&reopened, region_id));
    assert_eq!(
        expected_entries(region_id, &[(id(1, 1), "keep")]),
        read_entries(&reopened, region_id, 0).await
    );
    reopened.stop().await.unwrap();
}

#[tokio::test]
async fn test_store_release_writes_a_record_of_the_largest_issued_id() {
    let _serialized = SERIALIZED.lock().await;
    let store = open(memory_store(), &eager()).await;
    let (one, two) = (region(1), region(2));
    store
        .append_batch(vec![entry(&store, one, "a1"), entry(&store, two, "b1")])
        .await
        .unwrap();

    // The release seals object 2 without any entry; its record releases
    // region one through the largest id handed out for it, and it carries
    // the boundary region two holds at object 1.
    store.release_region(&provider(one), one).await.unwrap();
    assert_eq!(
        vec![release(one, id(1, 1))],
        releases_of(store.io.as_ref(), 2).await
    );
    assert_eq!(1, reclaim_boundary_of(store.io.as_ref(), 2).await);
    assert_eq!(vec![1, 2], collected_object_seqs(&store).await);
    assert!(read_entries(&store, one, 0).await.is_empty());
    // The record is the segment of a reserved region, which names no
    // namespace.
    assert_eq!(
        vec![provider(one), provider(two)],
        store.list_namespaces().await.unwrap()
    );
    store.stop().await.unwrap();
}

#[tokio::test]
async fn test_store_carries_the_record_of_a_failed_release() {
    let _serialized = SERIALIZED.lock().await;
    let region_id = region(1);

    // The release fails with its create, and a tick seals the record
    // again although nothing is appended.
    let (io, _) = RecordingIo::over(memory_store());
    let store = open_over(io.clone(), &config(MIN_FLUSH_INTERVAL, u64::MAX)).await;
    io.fail_next_put_persistently();
    store
        .release_region(&provider(region_id), region_id)
        .await
        .unwrap_err();
    wait_until(|| store.catalog.read().unwrap().contains_object(2)).await;
    assert_eq!(
        vec![release(region_id, 0)],
        releases_of(io.as_ref(), 2).await
    );
    store.stop().await.unwrap();

    // A `durable` stop creates the record once more, and reports it lost
    // when that create fails or conflicts too.
    for last_create in ["succeeds", "fails", "conflicts"] {
        let object_store = memory_store();
        let store = open(object_store.clone(), &eager()).await;
        append(&store, region_id, "a1").await.unwrap();
        store.fail_creates();
        store
            .release_region(&provider(region_id), region_id)
            .await
            .unwrap_err();
        match last_create {
            "succeeds" => store.allow_creates(),
            "conflicts" => {
                store.allow_creates();
                put_foreign(&object_store, 3, 2).await;
            }
            _ => {}
        }
        let stopped = store.stop().await;
        let store = open(object_store, &eager()).await;
        if last_create == "succeeds" {
            stopped.unwrap();
            assert_eq!(Some(id(1, 1)), watermark(&store, region_id));
        } else {
            let error = stopped.unwrap_err();
            let conflict = matches!(unwrap_shared(&error), Error::WalObjectConflict { .. });
            assert_eq!(last_create == "conflicts", conflict, "{error:?}");
            assert_eq!(None, watermark(&store, region_id));
        }
        store.stop().await.unwrap();
    }
}

#[tokio::test]
async fn test_store_releases_a_region_without_segments() {
    let _serialized = SERIALIZED.lock().await;
    let object_store = memory_store();
    let store = open(object_store.clone(), &eager()).await;
    let io = store.io.clone();
    let (one, two, three) = (region(1), region(2), region(3));
    append(&store, two, "b1").await.unwrap();

    // A region the store holds no entry of is released through zero and
    // a release in full reaches the largest id, each in an object of its
    // own; neither moves the boundary region two holds.
    store.release_region(&provider(one), one).await.unwrap();
    store.obsolete_all(&provider(three), three).await.unwrap();
    assert_eq!(vec![release(one, 0)], releases_of(io.as_ref(), 2).await);
    assert_eq!(
        vec![release(three, EntryId::MAX)],
        releases_of(io.as_ref(), 3).await
    );
    assert_eq!(1, reclaim_boundary_of(io.as_ref(), 3).await);
    assert_eq!(vec![1, 2, 3], collected_object_seqs(&store).await);

    // Region one written again stays readable across a restart.
    append(&store, one, "a1").await.unwrap();
    store.stop().await.unwrap();
    let store = open(object_store, &eager()).await;
    assert_eq!(Some(0), watermark(&store, one));
    assert_eq!(Some(EntryId::MAX), watermark(&store, three));
    assert_eq!(
        expected_entries(one, &[(id(4, 1), "a1")]),
        read_entries(&store, one, 0).await
    );
    store.stop().await.unwrap();
}

#[tokio::test]
async fn test_store_release_record_lives_as_long_as_the_segments_it_covers() {
    let _serialized = SERIALIZED.lock().await;
    let object_store = memory_store();
    let (one, two) = (region(1), region(2));
    let store = open(object_store.clone(), &eager()).await;
    // Object 1 holds entries of both regions, object 2 the release of
    // region one and object 3 an entry of region two, which holds the
    // boundary at object 1.
    store
        .append_batch(vec![entry(&store, one, "a1"), entry(&store, two, "b1")])
        .await
        .unwrap();
    store.release_region(&provider(one), one).await.unwrap();
    append(&store, two, "b2").await.unwrap();
    assert_eq!(vec![1, 2, 3], collected_object_seqs(&store).await);
    store.stop().await.unwrap();

    // The record outlives a restart together with the segment it covers.
    let (io, mut parked) = ParkedIo::parking_creates(object_store.clone());
    let store = open_over(io.clone(), &eager()).await;
    assert_eq!(Some(id(1, 1)), watermark(&store, one));
    assert!(read_entries(&store, one, 0).await.is_empty());

    // Region two flushed through object 1 lets object 5 carry boundary
    // 3, below which the record and the segment go in any order: the
    // record is deleted, the delete of the segment fails.
    io.deletes_parked.store(true, Ordering::SeqCst);
    store.obsolete(&provider(two), two, id(1, 1)).await.unwrap();
    append(&store, two, "b3").await.unwrap();
    assert_eq!(3, reclaim_boundary_of(io.as_ref(), 5).await);
    let mut deletes = parked_operations(&mut parked, 2).await;
    deletes.remove(&2).unwrap().send(true).unwrap();
    deletes.remove(&1).unwrap().send(false).unwrap();
    timeout(WAIT, store.wait_for_garbage_collection())
        .await
        .unwrap();
    assert_eq!(vec![1, 3, 4, 5], object_seqs(io.as_ref()).await);
    store.stop().await.unwrap();

    // Recovery indexes nothing below boundary 3, which the start object
    // carries forward, so the segment the record covered is never live
    // again, and the first collection deletes it.
    let plain = ObjectStoreIo::new(object_store.clone(), PREFIX).unwrap();
    let recovered = recover(&plain).await.unwrap();
    assert_eq!(3, recovered.reclaim_boundary);
    assert_eq!(vec![1], recovered.unindexed);
    assert!(recovered.released_entry_ids.is_empty());
    let store = open(object_store, &eager()).await;
    assert_eq!(3, reclaim_boundary_of(&plain, 6).await);
    assert_eq!(None, watermark(&store, one));
    store.obsolete(&provider(two), two, id(3, 1)).await.unwrap();
    assert_eq!(vec![3, 4, 5, 6], collected_object_seqs(&store).await);
    store.stop().await.unwrap();
}
