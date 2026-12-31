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

#[test]
fn test_payload_len_is_limited_to_what_a_record_can_store() {
    let limit = u32::MAX as usize;
    check_payload_len(region(1), limit, MAX_PAYLOAD_LEN).unwrap();
    let error = check_payload_len(region(1), limit + 1, MAX_PAYLOAD_LEN).unwrap_err();
    assert!(
        matches!(
            error,
            Error::OversizedWalEntry { region_id, payload_len, max_payload_len, .. }
                if region_id == region(1) && payload_len == limit + 1 && max_payload_len == limit
        ),
        "unexpected error: {error:?}"
    );
    assert_eq!(
        common_error::status_code::StatusCode::InvalidArguments,
        error.status_code()
    );
    assert_eq!(RetryHint::NonRetryable, error.retry_hint());
}

#[tokio::test]
async fn test_store_rejects_an_oversized_entry_before_it_is_admitted() {
    let _serialized = SERIALIZED.lock().await;
    for config in [manual(), enqueued(manual())] {
        let mut store = open(memory_store(), &config).await;
        let limit = &mut Arc::get_mut(&mut store).unwrap().max_payload_len;
        assert_eq!(MAX_PAYLOAD_LEN, std::mem::replace(limit, 4));
        let region_id = region(1);
        let parts = |parts: [&[u8]; 2]| {
            Entry::MultiplePart(MultiplePartEntry {
                provider: provider(region_id),
                region_id,
                entry_id: 0,
                headers: vec![MultiplePartHeader::First, MultiplePartHeader::Last],
                parts: parts.map(<[u8]>::to_vec).to_vec(),
            })
        };

        for oversized in [entry(&store, region_id, "12345"), parts([b"123", b"45"])] {
            let batch = vec![entry(&store, region_id, "a1"), oversized];
            let error = store.submit_batch(batch).await.err().unwrap();
            assert!(
                matches!(error, Error::OversizedWalEntry { payload_len: 5, .. }),
                "unexpected error: {error:?}"
            );
        }

        // The ids start at the first position, so nothing was admitted before.
        let batch = vec![entry(&store, region_id, "1234"), parts([b"12", b"34"])];
        let ticket = store.submit_batch(batch).await.unwrap();
        store.wait_for_admitted_appends(1).await.unwrap();
        store.seal_open_batch().await.unwrap();
        let response = timeout(WAIT, ticket).await.unwrap().unwrap();
        assert_eq!(id(1, 2), response.last_entry_ids[&region_id]);
        store.stop().await.unwrap();
    }
}

#[tokio::test]
async fn test_store_entry_and_watermarks_reject_another_region() {
    let _serialized = SERIALIZED.lock().await;
    let store = open(memory_store(), &eager()).await;
    let p = provider(region(2));
    let errors = [
        store
            .entry(b"payload".to_vec(), 7, region(1), &p)
            .unwrap_err(),
        store.obsolete(&p, region(1), 7).await.unwrap_err(),
        store.obsolete_all(&p, region(1)).await.unwrap_err(),
    ];
    for error in errors {
        assert!(
            matches!(&error, Error::MismatchedWalRegion { region_id, reason, .. }
                if *region_id == region(1) && reason == &format!("provider belongs to region {}", region(2)))
        );
        assert_eq!(
            common_error::status_code::StatusCode::InvalidArguments,
            error.status_code()
        );
    }
    assert!(store.catalog.read().unwrap().watermarks().is_empty());
    assert_eq!(
        expected_entries(region(2), &[(7, "payload")]),
        vec![store.entry(b"payload".to_vec(), 7, region(2), &p).unwrap()]
    );
    assert!(store.list_namespaces().await.unwrap().is_empty());
    store.stop().await.unwrap();
}

#[tokio::test]
async fn test_store_assigns_ids_from_the_object_sequence() {
    let _serialized = SERIALIZED.lock().await;
    let store = open(memory_store(), &manual()).await;
    let region_one = region(1);
    let region_two = region(2);

    // Appends admitted into one batch share its object; the regions take
    // their own positions in admission order, and every append learns
    // the last id of each of its regions.
    let first = spawn_append_batch(
        &store,
        vec![
            entry(&store, region_one, "a1"),
            entry(&store, region_two, "b1"),
            entry(&store, region_one, "a2"),
        ],
    );
    store.wait_for_admitted_appends(1).await.unwrap();
    let second = spawn_append_batch(&store, vec![entry(&store, region_two, "b2")]);
    store.wait_for_admitted_appends(2).await.unwrap();
    assert!(!first.is_finished());
    assert_eq!(0, latest(&store, region_one));
    store.seal_open_batch().await.unwrap();
    assert_eq!(
        HashMap::from([(region_one, id(1, 2)), (region_two, id(1, 1))]),
        first.await.unwrap().unwrap().last_entry_ids
    );
    assert_eq!(
        HashMap::from([(region_two, id(1, 2))]),
        second.await.unwrap().unwrap().last_entry_ids
    );

    // The next object starts every region at position one again.
    let third = spawn_append_batch(
        &store,
        vec![
            entry(&store, region_two, "b3"),
            entry(&store, region_one, "a3"),
        ],
    );
    store.wait_for_admitted_appends(3).await.unwrap();
    store.seal_open_batch().await.unwrap();
    assert_eq!(
        HashMap::from([(region_one, id(2, 1)), (region_two, id(2, 1))]),
        third.await.unwrap().unwrap().last_entry_ids
    );
    assert_eq!(vec![1, 2], collected_object_seqs(&store).await);
    assert_eq!(
        expected_entries(
            region_one,
            &[(id(1, 1), "a1"), (id(1, 2), "a2"), (id(2, 1), "a3")]
        ),
        read_entries(&store, region_one, 1).await
    );
    assert_eq!(
        expected_entries(region_two, &[(id(1, 2), "b2"), (id(2, 1), "b3")]),
        read_entries(&store, region_two, id(1, 2)).await
    );
    assert_eq!(id(2, 1), latest(&store, region_one));
    assert_eq!(id(2, 1), latest(&store, region_two));
    store.stop().await.unwrap();
}

#[tokio::test]
async fn test_store_seals_when_a_region_exhausts_its_positions() {
    let _serialized = SERIALIZED.lock().await;
    let store = open(memory_store(), &manual()).await;
    let region_id = region(1);

    // The open batch holds every position of the region.
    let entries = (1..POSITION_LIMIT)
        .map(|_| entry(&store, region_id, ""))
        .collect();
    let full = spawn_append_batch(&store, entries);
    store.wait_for_admitted_appends(1).await.unwrap();
    assert_eq!(vec![0], object_seqs(store.io.as_ref()).await);

    // The next entry of the region seals the batch and opens the next
    // object; another region would still have fit.
    let next = spawn_append_batch(&store, vec![entry(&store, region_id, "next")]);
    store.wait_for_admitted_appends(2).await.unwrap();
    let response = timeout(WAIT, full).await.unwrap().unwrap().unwrap();
    assert_eq!(
        HashMap::from([(region_id, id(1, POSITION_LIMIT - 1))]),
        response.last_entry_ids
    );
    assert_eq!(vec![1], collected_object_seqs(&store).await);
    store.seal_open_batch().await.unwrap();
    let response = timeout(WAIT, next).await.unwrap().unwrap().unwrap();
    assert_eq!(
        HashMap::from([(region_id, id(2, 1))]),
        response.last_entry_ids
    );
    store.stop().await.unwrap();
}

#[tokio::test]
async fn test_store_flushes_at_the_minimum_interval() {
    let _serialized = SERIALIZED.lock().await;
    // An append is acknowledged once its object is durable, so a completed
    // append proves the tick after it sealed the batch. The appends are
    // spaced far apart, so every one of them lands in its own tick and
    // the ticks in between find an empty batch.
    let interval = MIN_FLUSH_INTERVAL;
    let store = open(memory_store(), &config(interval, u64::MAX)).await;
    let data = ["a1", "a2", "a3"];
    for (index, data) in data.iter().enumerate() {
        tokio::time::sleep(interval * 5).await;
        timeout(WAIT, append(&store, region(1), data))
            .await
            .unwrap()
            .unwrap();
        // Object 1 carries the boundary past the start object.
        let expected_seqs = (1..=index as u64 + 1).collect::<Vec<_>>();
        assert_eq!(expected_seqs, collected_object_seqs(&store).await);
    }

    // Ticks with an empty open batch do not create objects.
    tokio::time::sleep(interval * 5).await;
    let seqs = collected_object_seqs(&store).await;
    assert_eq!(vec![1, 2, 3], seqs);
    for object_seq in seqs {
        let bytes = store.io.get(object_seq).await.unwrap();
        let decoded = decode_object(&bytes).unwrap();
        assert_eq!(1, decoded.records.len(), "object {object_seq} is empty");
    }
    assert_eq!(
        expected_entries(
            region(1),
            &[(id(1, 1), "a1"), (id(2, 1), "a2"), (id(3, 1), "a3")]
        ),
        read_entries(&store, region(1), 1).await
    );
}

#[tokio::test]
async fn test_store_rejects_entries_of_another_region() {
    let _serialized = SERIALIZED.lock().await;
    let store = open(memory_store(), &manual()).await;
    let region_id = region(1);

    let entry = Entry::Naive(NaiveEntry {
        provider: provider(region_id),
        region_id: region(2),
        entry_id: 0,
        data: Vec::new(),
    });
    let error = store.submit_batch(vec![entry]).await.err().unwrap();
    assert!(
        matches!(error, Error::MismatchedWalRegion { .. }),
        "unexpected error: {error:?}"
    );
    let incomplete = Entry::MultiplePart(MultiplePartEntry {
        provider: provider(region_id),
        region_id,
        entry_id: 0,
        headers: vec![MultiplePartHeader::First],
        parts: vec![b"a1".to_vec()],
    });
    let error = store.submit_batch(vec![incomplete]).await.err().unwrap();
    assert!(
        matches!(error, Error::IncompleteWalEntry { region_id: actual, .. } if actual == region_id),
        "unexpected error: {error:?}"
    );
    assert_eq!(
        common_error::status_code::StatusCode::InvalidArguments,
        error.status_code()
    );
    assert!(
        store
            .append_batch(Vec::new())
            .await
            .unwrap()
            .last_entry_ids
            .is_empty()
    );
    // Nothing was admitted.
    store.seal_open_batch().await.unwrap();
    assert_eq!(vec![0], object_seqs(store.io.as_ref()).await);
    store.stop().await.unwrap();
}

#[tokio::test]
async fn test_store_pipelines_creates_and_acknowledges_in_sequence_order() {
    let _serialized = SERIALIZED.lock().await;
    let (store, io, mut parked) = open_parking_creates(memory_store(), &eager()).await;
    let region_id = region(1);
    let appends = spawn_appends(&store, region_id, MAX_IN_FLIGHT_CREATES + 2).await;

    // At most the limit of creates run at a time; the rest wait for a slot.
    let mut releases = parked_operations(&mut parked, MAX_IN_FLIGHT_CREATES).await;
    assert_eq!(
        (1..=MAX_IN_FLIGHT_CREATES as u64).collect::<BTreeSet<_>>(),
        releases.keys().copied().collect::<BTreeSet<_>>()
    );
    round_trip_actor(&store).await;
    assert!(parked.try_recv().is_err());
    assert!(appends.iter().all(|append| !append.is_finished()));

    // Objects 3 and 2 become durable before object 1 and free a slot
    // each, but nothing is acknowledged ahead of object 1.
    let last = MAX_IN_FLIGHT_CREATES as u64 + 2;
    for (released, expected_next) in [(3, last - 1), (2, last)] {
        releases.remove(&released).unwrap().send(true).unwrap();
        let (object_seq, release) = next_parked_operation(&mut parked).await;
        assert_eq!(expected_next, object_seq);
        releases.insert(object_seq, release);
    }
    round_trip_actor(&store).await;
    assert_eq!(vec![0, 2, 3], object_seqs(io.as_ref()).await);
    assert!(appends.iter().all(|append| !append.is_finished()));
    assert_eq!(0, latest(&store, region_id));

    // Object 1 releases the acknowledgements of objects 1 to 3.
    releases.remove(&1).unwrap().send(true).unwrap();
    let mut appends = appends.into_iter();
    for object_seq in 1..4 {
        let response = timeout(WAIT, appends.next().unwrap())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(
            HashMap::from([(region_id, id(object_seq, 1))]),
            response.last_entry_ids
        );
    }
    assert_eq!(id(3, 1), latest(&store, region_id));

    // The later objects before object 5: their appends wait for it.
    releases.remove(&4).unwrap().send(true).unwrap();
    for object_seq in 6..=last {
        releases.remove(&object_seq).unwrap().send(true).unwrap();
    }
    let fourth = timeout(WAIT, appends.next().unwrap())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(
        HashMap::from([(region_id, id(4, 1))]),
        fourth.last_entry_ids
    );
    let appends = appends.collect::<Vec<_>>();
    round_trip_actor(&store).await;
    assert!(appends.iter().all(|append| !append.is_finished()));
    releases.remove(&5).unwrap().send(true).unwrap();
    for (append, object_seq) in appends.into_iter().zip(5..) {
        let response = timeout(WAIT, append).await.unwrap().unwrap().unwrap();
        assert_eq!(
            HashMap::from([(region_id, id(object_seq, 1))]),
            response.last_entry_ids
        );
    }
    assert_eq!(
        MAX_IN_FLIGHT_CREATES,
        io.max_in_flight.load(Ordering::SeqCst)
    );
    assert_eq!(
        (1..=last).collect::<Vec<_>>(),
        collected_object_seqs(&store).await
    );
    // Every batch extends the batch sealed before it, whichever was
    // durable first.
    for object_seq in 1..=last {
        let header = decode_header(&io.get(object_seq).await.unwrap()).unwrap();
        assert_eq!(
            Some(object_seq - 1),
            header.prev.map(|link| link.object_seq)
        );
    }
    assert_eq!(
        expected_appends(region_id, last),
        read_entries(&store, region_id, 1).await
    );
}

#[tokio::test]
async fn test_store_transient_failure_fails_every_batch_that_is_not_indexed() {
    let _serialized = SERIALIZED.lock().await;
    let (store, _, mut parked) = open_parking_creates(memory_store(), &eager()).await;
    let region_id = region(1);
    // Every slot is taken; the last batch waits for one.
    let appends = spawn_appends(&store, region_id, MAX_IN_FLIGHT_CREATES + 1).await;
    let mut releases = parked_operations(&mut parked, MAX_IN_FLIGHT_CREATES).await;
    round_trip_actor(&store).await;
    assert!(parked.try_recv().is_err());

    // Object 1 fails while the others are in flight and the last waits for
    // a slot: every batch fails at once.
    releases.remove(&1).unwrap().send(false).unwrap();
    for append in appends {
        let error = timeout(WAIT, append).await.unwrap().unwrap().unwrap_err();
        assert!(
            matches!(unwrap_shared(&error), Error::WalObjectStore { .. }),
            "unexpected error: {error:?}"
        );
        assert_eq!(RetryHint::Retryable, error.retry_hint());
    }
    assert_eq!(0, latest(&store, region_id));

    // The retried entries take the sequences after the last sealed one.
    // The creates of the failed batches still hold their slots, so only
    // one retry starts until they complete; what they store is off the
    // chain.
    let retried = MAX_IN_FLIGHT_CREATES as u64 + 2;
    let retries = spawn_appends(&store, region_id, 2).await;
    let (object_seq, first) = next_parked_operation(&mut parked).await;
    assert_eq!(retried, object_seq);
    round_trip_actor(&store).await;
    assert!(parked.try_recv().is_err());
    for release in releases.into_values() {
        release.send(true).unwrap();
    }
    let (object_seq, second) = next_parked_operation(&mut parked).await;
    assert_eq!(retried + 1, object_seq);
    first.send(true).unwrap();
    second.send(true).unwrap();
    for (retry, object_seq) in retries.into_iter().zip(retried..) {
        let response = timeout(WAIT, retry).await.unwrap().unwrap().unwrap();
        assert_eq!(
            HashMap::from([(region_id, id(object_seq, 1))]),
            response.last_entry_ids
        );
    }
    assert_eq!(
        (2..retried - 1)
            .chain([retried, retried + 1])
            .collect::<Vec<_>>(),
        collected_object_seqs(&store).await
    );
    assert_eq!(
        expected_entries(
            region_id,
            &[(id(retried, 1), "a1"), (id(retried + 1, 1), "a2")]
        ),
        read_entries(&store, region_id, 1).await
    );
}

#[tokio::test]
async fn test_store_transient_failure_before_a_created_object_keeps_it_off_the_chain() {
    let _serialized = SERIALIZED.lock().await;
    let object_store = memory_store();
    let (store, io, mut parked) = open_parking_creates(object_store.clone(), &eager()).await;
    let region_id = region(1);
    let appends = spawn_appends(&store, region_id, 2).await;
    let mut releases = parked_operations(&mut parked, 2).await;

    // Object 2 is created while object 1 failed: both batches fail, and
    // the store keeps serving.
    releases.remove(&2).unwrap().send(true).unwrap();
    timeout(WAIT, async {
        while object_seqs(io.as_ref()).await != [0, 2] {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .unwrap();
    releases.remove(&1).unwrap().send(false).unwrap();
    for append in appends {
        let error = timeout(WAIT, append).await.unwrap().unwrap().unwrap_err();
        assert!(
            matches!(unwrap_shared(&error), Error::WalObjectStore { .. }),
            "unexpected error: {error:?}"
        );
    }
    assert_eq!(0, latest(&store, region_id));

    // The retry extends the start object, not the failed batches.
    let retry = spawn_appends(&store, region_id, 1).await;
    let (object_seq, release) = next_parked_operation(&mut parked).await;
    assert_eq!(3, object_seq);
    release.send(true).unwrap();
    let response = timeout(WAIT, retry.into_iter().next().unwrap())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(
        HashMap::from([(region_id, id(3, 1))]),
        response.last_entry_ids
    );
    let bytes = io.get(3).await.unwrap();
    let header = decode_header(&bytes).unwrap();
    assert_eq!(
        Some(ChainLink {
            object_seq: 0,
            epoch: 1,
        }),
        header.prev
    );
    store.stop().await.unwrap();

    // After a restart only the acknowledged entry replays: object 2 is
    // off the chain although it exists.
    let store = open(object_store, &eager()).await;
    assert_eq!(id(3, 1), latest(&store, region_id));
    assert_eq!(
        expected_entries(region_id, &[(id(3, 1), "a1")]),
        read_entries(&store, region_id, 1).await
    );
}

#[tokio::test]
async fn test_store_obsolete_raises_the_sequence_floor() {
    let _serialized = SERIALIZED.lock().await;
    let store = open(memory_store(), &manual()).await;
    let region_one = region(1);
    let region_two = region(2);
    let mut admitted = 0;
    let mut spawn_append = |region_id, data: &str| {
        admitted += 1;
        (
            spawn_append_batch(&store, vec![entry(&store, region_id, data)]),
            admitted,
        )
    };
    let (first, count) = spawn_append(region_one, "a1");
    store.wait_for_admitted_appends(count).await.unwrap();
    store.seal_open_batch().await.unwrap();
    let response = timeout(WAIT, first).await.unwrap().unwrap().unwrap();
    assert_eq!(
        HashMap::from([(region_one, id(1, 1))]),
        response.last_entry_ids
    );
    let (second, count) = spawn_append(region_one, "a2");
    store.wait_for_admitted_appends(count).await.unwrap();

    // A durable watermark names an object below the next sequence and
    // changes nothing: the open batch goes on under sequence 2.
    store
        .obsolete(&provider(region_one), region_one, id(1, 1))
        .await
        .unwrap();
    let (third, count) = spawn_append(region_one, "a3");
    store.wait_for_admitted_appends(count).await.unwrap();

    // A watermark that names a later object, as one inherited from
    // another prefix does, cannot move the sequence while the open batch
    // handed out ids under it: neither the sequence nor the watermark
    // moves.
    let error = store
        .obsolete(&provider(region_two), region_two, id(3, 7))
        .await
        .unwrap_err();
    assert!(
        matches!(
            error,
            Error::WalObjectSequenceUnsettled { object_seq: 2, .. }
        ),
        "unexpected error: {error:?}"
    );
    assert_eq!(RetryHint::Retryable, error.retry_hint());
    assert_eq!(None, watermark(&store, region_two));

    // Once the batch is durable the sequence moves above that object, so
    // the region's next id is greater than the watermark.
    store.seal_open_batch().await.unwrap();
    let response = timeout(WAIT, second).await.unwrap().unwrap().unwrap();
    assert_eq!(
        HashMap::from([(region_one, id(2, 1))]),
        response.last_entry_ids
    );
    let response = timeout(WAIT, third).await.unwrap().unwrap().unwrap();
    assert_eq!(
        HashMap::from([(region_one, id(2, 2))]),
        response.last_entry_ids
    );
    // Object 2 carries the boundary past the watermark of region one.
    assert_eq!(vec![2], collected_object_seqs(&store).await);
    store
        .obsolete(&provider(region_two), region_two, id(3, 7))
        .await
        .unwrap();
    assert_eq!(Some(id(3, 7)), watermark(&store, region_two));
    let (fourth, count) = spawn_append(region_two, "b1");
    store.wait_for_admitted_appends(count).await.unwrap();
    store.seal_open_batch().await.unwrap();
    let response = timeout(WAIT, fourth).await.unwrap().unwrap().unwrap();
    assert_eq!(
        HashMap::from([(region_two, id(4, 1))]),
        response.last_entry_ids
    );
    assert_eq!(vec![2, 4], collected_object_seqs(&store).await);
    // The watermark hides nothing of this prefix; the region has no
    // entry at or below it.
    assert_eq!(
        expected_entries(region_two, &[(id(4, 1), "b1")]),
        read_entries(&store, region_two, 1).await
    );
    store.stop().await.unwrap();
}

#[tokio::test]
async fn test_store_does_not_reuse_the_sequence_of_a_failed_create() {
    let _serialized = SERIALIZED.lock().await;
    let (io, _) = RecordingIo::over(memory_store());
    let store = open_over(io.clone(), &manual()).await;
    let region_one = region(1);
    let region_two = region(2);

    // Two appends share object 1, which is written but reported as
    // failed: it exists and is not indexed.
    let first = spawn_append_batch(&store, vec![entry(&store, region_one, "a1")]);
    store.wait_for_admitted_appends(1).await.unwrap();
    let second = spawn_append_batch(&store, vec![entry(&store, region_two, "b1")]);
    store.wait_for_admitted_appends(2).await.unwrap();
    io.fail_after_next_put.store(true, Ordering::Relaxed);
    store.seal_open_batch().await.unwrap_err();
    for append in [first, second] {
        timeout(WAIT, append).await.unwrap().unwrap().unwrap_err();
    }
    assert_eq!(vec![0, 1], object_seqs(io.as_ref()).await);
    assert_eq!(0, latest(&store, region_one));

    // Retried apart, the entries land in later objects rather than
    // conflicting with object 1.
    for (region_id, data, object_seq) in [(region_one, "a1", 2), (region_two, "b1", 3)] {
        let retry = spawn_append_batch(&store, vec![entry(&store, region_id, data)]);
        store
            .wait_for_admitted_appends(object_seq as usize + 1)
            .await
            .unwrap();
        store.seal_open_batch().await.unwrap();
        let response = timeout(WAIT, retry).await.unwrap().unwrap().unwrap();
        assert_eq!(
            HashMap::from([(region_id, id(object_seq, 1))]),
            response.last_entry_ids
        );
    }
    // Object 3 carries the boundary at object 2, so the failed object 1
    // is collected.
    assert_eq!(vec![2, 3], collected_object_seqs(&store).await);
    store.stop().await.unwrap();

    // Only the retries replay.
    let store = open_over(io, &manual()).await;
    assert_eq!(
        expected_entries(region_one, &[(id(2, 1), "a1")]),
        read_entries(&store, region_one, 0).await
    );
    assert_eq!(
        expected_entries(region_two, &[(id(3, 1), "b1")]),
        read_entries(&store, region_two, 0).await
    );
    store.stop().await.unwrap();
}

#[tokio::test]
async fn test_store_floor_applies_while_a_create_is_in_flight() {
    let _serialized = SERIALIZED.lock().await;
    let (store, _, mut parked) = open_parking_creates(memory_store(), &eager()).await;
    let region_one = region(1);
    let region_two = region(2);
    let pending = spawn_append_batch(&store, vec![entry(&store, region_one, "a1")]);
    let (_, release) = next_parked_operation(&mut parked).await;

    // Object 1 is in flight and the open batch is empty: the floor moves
    // the next sequence, which a failure of object 1 does not move back.
    store
        .obsolete(&provider(region_two), region_two, id(5, 1))
        .await
        .unwrap();
    release.send(false).unwrap();
    timeout(WAIT, pending).await.unwrap().unwrap().unwrap_err();

    let write = spawn_append_batch(&store, vec![entry(&store, region_two, "b1")]);
    next_parked_operation(&mut parked)
        .await
        .1
        .send(true)
        .unwrap();
    let response = timeout(WAIT, write).await.unwrap().unwrap().unwrap();
    assert_eq!(
        HashMap::from([(region_two, id(6, 1))]),
        response.last_entry_ids
    );
    assert_eq!(vec![6], collected_object_seqs(&store).await);
}

#[tokio::test]
async fn test_store_obsolete_queued_behind_stop_records_the_watermark() {
    let _serialized = SERIALIZED.lock().await;
    let (store, mut command_rx) = open_intercepting_commands().await;
    let region_id = region(1);
    let provider_one = provider(region_id);

    // The actor exits with the command still queued and never answers
    // it: nothing is assigned an id any more, so the watermark alone holds.
    let (result, ()) = tokio::join!(store.obsolete(&provider_one, region_id, 1), async {
        let command = timeout(WAIT, command_rx.recv()).await.unwrap();
        assert!(matches!(
            command,
            Some(Command::Obsolete { entry_id: 1, .. })
        ));
    });
    result.unwrap();
    assert_eq!(Some(1), watermark(&store, region_id));

    // The same holds for a call that finds the actor gone.
    drop(command_rx);
    store
        .obsolete(&provider(region(2)), region(2), id(1, 1))
        .await
        .unwrap();
    assert_eq!(Some(id(1, 1)), watermark(&store, region(2)));
}

#[tokio::test]
async fn test_store_hooks_hold_and_fail_creates() {
    let _serialized = SERIALIZED.lock().await;
    let store = open(memory_store(), &eager()).await;
    let region_id = region(1);
    store.hold_creates();
    let held = spawn_append_batch(&store, vec![entry(&store, region_id, "a1")]);
    store.wait_for_admitted_appends(1).await.unwrap();
    round_trip_actor(&store).await;
    assert!(!held.is_finished());
    assert_eq!(vec![0], object_seqs(store.io.as_ref()).await);
    store.release_creates();
    timeout(WAIT, held).await.unwrap().unwrap().unwrap();
    assert_eq!(vec![1], collected_object_seqs(&store).await);

    store.fail_creates();
    let error = append(&store, region_id, "a2").await.unwrap_err();
    assert!(
        matches!(unwrap_shared(&error), Error::WalObjectStore { .. }),
        "unexpected error: {error:?}"
    );
    assert_eq!(vec![1], object_seqs(store.io.as_ref()).await);

    store.begin_stop();
    assert_stopped(&append(&store, region_id, "a3").await.unwrap_err());
    store.stop().await.unwrap();
}

/// Records the order in which tickets first wake the task polling them.
struct WakeRecorder {
    index: usize,
    woken: Arc<Mutex<Vec<usize>>>,
}

impl futures::task::ArcWake for WakeRecorder {
    fn wake_by_ref(this: &Arc<Self>) {
        let mut woken = this.woken.lock().unwrap();
        if !woken.contains(&this.index) {
            woken.push(this.index);
        }
    }
}

/// Polls each pending ticket with a waker that records its position, so
/// a test can check the order in which the tickets complete.
fn record_wakes(tickets: [&mut AppendTicket<Error>; 2]) -> Arc<Mutex<Vec<usize>>> {
    let woken = Arc::new(Mutex::new(Vec::new()));
    for (index, ticket) in (1..).zip(tickets) {
        let waker = futures::task::waker(Arc::new(WakeRecorder {
            index,
            woken: woken.clone(),
        }));
        let mut context = std::task::Context::from_waker(&waker);
        // Outside the cooperative budget, a pending ticket wakes only when
        // the actor answers it or drops it.
        let mut poll = tokio::task::unconstrained(ticket.as_mut());
        assert!(poll.poll_unpin(&mut context).is_pending());
    }
    woken
}

#[tokio::test]
async fn test_store_submitted_batches_complete_in_admission_order() {
    let _serialized = SERIALIZED.lock().await;
    let store = open(memory_store(), &manual()).await;
    let region_id = region(1);
    store.hold_creates();
    let mut first = submit(&store, region_id, "a1").await;
    let mut second = submit(&store, region_id, "a2").await;
    timeout(WAIT, store.wait_for_admitted_appends(2))
        .await
        .unwrap()
        .unwrap();
    assert!(inspect_actor(&store, |actor| actor.flush_open_batch()).await);
    timeout(WAIT, store.wait_for_parked_creates(1))
        .await
        .unwrap()
        .unwrap();
    let woken = record_wakes([&mut first, &mut second]);
    let empty = store
        .submit_batch(Vec::new())
        .now_or_never()
        .unwrap()
        .expect("submit");
    let empty = empty.now_or_never().unwrap().unwrap();
    assert!(empty.last_entry_ids.is_empty());

    store.release_creates();
    wait_until(|| woken.lock().unwrap().len() == 2).await;
    assert_eq!(vec![1, 2], *woken.lock().unwrap());
    let first = timeout(WAIT, first).await.unwrap().unwrap();
    let second = timeout(WAIT, second).await.unwrap().unwrap();
    assert_eq!(HashMap::from([(region_id, id(1, 1))]), first.last_entry_ids);
    assert_eq!(
        HashMap::from([(region_id, id(1, 2))]),
        second.last_entry_ids
    );
    store.stop().await.unwrap();
}

#[tokio::test]
async fn test_store_submitted_batches_complete_in_order_across_objects() {
    let _serialized = SERIALIZED.lock().await;
    let (store, _io, mut parked) = open_parking_creates(memory_store(), &eager()).await;
    let region_id = region(1);
    let mut first = submit(&store, region_id, "a1").await;
    let mut second = submit(&store, region_id, "a2").await;
    let mut releases = parked_operations(&mut parked, 2).await;

    // Object 2 is created first, but its ticket waits for object 1.
    releases.remove(&2).unwrap().send(true).unwrap();
    timeout(WAIT, async {
        while !inspect_actor(&store, |actor| {
            actor.sealed.iter().any(|batch| {
                batch.object_seq == 2 && matches!(batch.state, CreateState::Created(_))
            })
        })
        .await
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let woken = record_wakes([&mut first, &mut second]);

    releases.remove(&1).unwrap().send(true).unwrap();
    wait_until(|| woken.lock().unwrap().len() == 2).await;
    assert_eq!(vec![1, 2], *woken.lock().unwrap());
    let first = timeout(WAIT, first).await.unwrap().unwrap();
    let second = timeout(WAIT, second).await.unwrap().unwrap();
    assert_eq!(HashMap::from([(region_id, id(1, 1))]), first.last_entry_ids);
    assert_eq!(
        HashMap::from([(region_id, id(2, 1))]),
        second.last_entry_ids
    );
    store.stop().await.unwrap();
}

#[tokio::test]
async fn test_store_goes_on_while_a_batch_is_encoded() {
    let _serialized = SERIALIZED.lock().await;
    let config = ObjectStoreWalConfig {
        // No append waits for object 1, however slow the test runs.
        max_unpersisted_age: Duration::MAX,
        ..enqueued(eager())
    };
    let (store, _, mut parked) = open_parking_creates(memory_store(), &config).await;
    let region_id = region(1);
    append(&store, region_id, "a1").await.unwrap();
    let (_, first_create) = next_parked_operation(&mut parked).await;
    let (encoding, finish) = block_next_encoding(&store).await;
    timeout(WAIT, append(&store, region_id, "a2"))
        .await
        .unwrap()
        .unwrap();
    timeout(WAIT, encoding).await.unwrap().unwrap();

    // The actor answers an append and indexes object 1 meanwhile.
    let third = timeout(WAIT, append(&store, region_id, "a3"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(id(3, 1), third.last_entry_ids[&region_id]);
    first_create.send(true).unwrap();
    wait_until(|| latest(&store, region_id) == id(1, 1)).await;

    finish.send(()).unwrap();
    for release in parked_operations(&mut parked, 2).await.into_values() {
        release.send(true).unwrap();
    }
    wait_until(|| latest(&store, region_id) == id(3, 1)).await;
    store.stop().await.unwrap();
}

#[test]
fn test_sealed_regions_match_the_footer_of_the_encoded_object() {
    let mut open_batch = OpenBatch::new(usize::MAX);
    for tables in [vec![2, 1, 2], vec![3], vec![1, 2]] {
        let entries = tables
            .into_iter()
            .map(|table| {
                Entry::Naive(NaiveEntry {
                    provider: provider(region(table)),
                    region_id: region(table),
                    entry_id: 0,
                    data: vec![table as u8; 32],
                })
            })
            .collect();
        open_batch.admit(9, entries).unwrap();
    }
    let sealed = open_batch.seal();
    let encoded = encode_batch(
        chain_header(9, 1, None),
        sealed.entries,
        &BTreeMap::from([(region(4), id(8, 1))]),
    )
    .unwrap();
    // The release records are no entries of a region.
    let (_, segments) = encoded.footer.split_last().unwrap();
    assert_eq!(
        HashSet::from([region(1), region(2), region(3)]),
        sealed.region_ids
    );
    assert_eq!(
        sealed.region_ids,
        segments.iter().map(|segment| segment.region_id).collect()
    );
    for segment in segments {
        assert_eq!(id(9, 1), segment.min_entry_id);
    }
}

#[tokio::test]
async fn test_store_encodes_a_batch_once_and_not_while_it_seals() {
    let _serialized = SERIALIZED.lock().await;
    let store = open(memory_store(), &enqueued(manual())).await;
    append(&store, region(1), "a1").await.unwrap();
    let encoded = || METRIC_OBJECT_STORE_WAL_OBJECT_BYTES.get_sample_count();
    let before = encoded();
    let failures = METRIC_OBJECT_STORE_WAL_CREATE_FAILURES_TOTAL.get();
    store.fail_creates();
    inspect_actor(&store, move |actor| {
        assert!(actor.flush_open_batch());
        assert!(actor.sealed[0].is_in_flight());
        assert_eq!(before, encoded());
    })
    .await;

    // After two failed creates, the next one that writes its object
    // reports an error. Its retry is accepted only with the same bytes.
    wait_until(|| METRIC_OBJECT_STORE_WAL_CREATE_FAILURES_TOTAL.get() >= failures + 2).await;
    store.fail_next_create_after_write();
    store.allow_creates();
    timeout(WAIT, store.wait_durable(&provider(region(1)), id(1, 1)))
        .await
        .unwrap()
        .unwrap();
    assert!(METRIC_OBJECT_STORE_WAL_CREATE_FAILURES_TOTAL.get() >= failures + 3);
    assert_eq!(before + 1, encoded());
    store.stop().await.unwrap();
}

/// Seals the open batch and starts a create whose encoding fails, as it
/// finds an entry id twice.
fn seal_unencodable(actor: &mut Actor, entry: Entry) {
    assert!(actor.flush_open_batch());
    actor.creates.clear();
    actor.sealed[0].state = CreateState::Pending(PendingObject::Unencoded(UnencodedObject {
        header: chain_header(1, 1, None),
        entries: vec![entry.clone(), entry],
        releases: BTreeMap::new(),
    }));
    actor.start_creates();
}

#[tokio::test]
async fn test_store_poisons_when_a_batch_cannot_be_encoded() {
    let _serialized = SERIALIZED.lock().await;
    for ack_mode in [AckMode::Durable, AckMode::Enqueued] {
        let config = ObjectStoreWalConfig {
            ack_mode,
            ..manual()
        };
        let store = open(memory_store(), &config).await;
        let ticket = submit(&store, region(1), "a1").await;
        store.wait_for_admitted_appends(1).await.unwrap();
        let duplicated = entry(&store, region(1), "a1");
        inspect_actor(&store, move |actor| seal_unencodable(actor, duplicated)).await;

        wait_until(|| terminal(&store.terminal_error).is_some()).await;
        let is_encoding_error =
            |error: &Error| matches!(unwrap_shared(error), Error::CorruptedWalObject { .. });
        let answer = timeout(WAIT, ticket).await.unwrap();
        let stopped = store.stop().await;
        match ack_mode {
            AckMode::Durable => {
                assert!(is_encoding_error(&answer.unwrap_err()));
                stopped.unwrap();
            }
            // The entry was acknowledged, so `stop` reports its loss.
            AckMode::Enqueued => {
                answer.unwrap();
                assert!(is_encoding_error(&stopped.unwrap_err()));
            }
        }
        assert_eq!(vec![0], object_seqs(store.io.as_ref()).await);
    }
}

#[tokio::test]
async fn test_store_ignores_the_failed_encoding_of_a_discarded_batch() {
    let _serialized = SERIALIZED.lock().await;
    let store = open(memory_store(), &manual()).await;
    let discarded = submit(&store, region(1), "a1").await;
    store.wait_for_admitted_appends(1).await.unwrap();
    let duplicated = entry(&store, region(1), "a1");
    inspect_actor(&store, move |actor| {
        seal_unencodable(actor, duplicated);
        // The batch is discarded before the result of its encoding arrives.
        actor.roll_back(Arc::new(
            injected_create_failure(actor.io.as_ref(), 1).unwrap_err(),
        ));
    })
    .await;
    timeout(WAIT, discarded).await.unwrap().unwrap_err();
    timeout(WAIT, async {
        while !inspect_actor(&store, |actor| actor.creates.is_empty()).await {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();

    let next = submit(&store, region(1), "a2").await;
    store.wait_for_admitted_appends(2).await.unwrap();
    store.seal_open_batch().await.unwrap();
    let response = timeout(WAIT, next).await.unwrap().unwrap();
    assert_eq!(id(2, 1), response.last_entry_ids[&region(1)]);
    assert_eq!(vec![2], collected_object_seqs(&store).await);
    store.stop().await.unwrap();
}

#[tokio::test]
async fn test_store_backlog_counts_the_release_records_of_a_sealed_batch() {
    let _serialized = SERIALIZED.lock().await;
    let store = open(memory_store(), &enqueued(manual())).await;
    let regions = 100;
    let backlog = inspect_actor(&store, move |actor| {
        for number in 1..=regions {
            actor.keep_release(release(region(number), 1));
        }
        assert!(actor.flush_open_batch());
        actor.unpersisted_bytes()
    })
    .await;
    // A record holds a region id and an entry id.
    assert_eq!(regions as usize * 16, backlog);
    store.stop().await.unwrap();
}

#[tokio::test]
async fn test_store_failed_create_fails_every_submitted_batch() {
    let _serialized = SERIALIZED.lock().await;
    let (store, _io, mut parked) = open_parking_creates(memory_store(), &eager()).await;
    let region_id = region(1);
    let first = submit(&store, region_id, "a1").await;
    let second = submit(&store, region_id, "a2").await;
    let mut releases = parked_operations(&mut parked, 2).await;

    // Object 1 fails while the create of object 2 is still parked.
    releases.remove(&1).unwrap().send(false).unwrap();
    for ticket in [first, second] {
        let error = timeout(WAIT, ticket).await.unwrap().unwrap_err();
        assert!(
            matches!(unwrap_shared(&error), Error::WalObjectStore { .. }),
            "unexpected error: {error:?}"
        );
    }

    releases.remove(&2).unwrap().send(true).unwrap();

    // The retry succeeds in object 3. The actor times its acknowledgement
    // when it answers, before the ticket is polled.
    let third = submit(&store, region_id, "a3").await;
    let (object_seq, release) = next_parked_operation(&mut parked).await;
    assert_eq!(3, object_seq);
    let acknowledged = METRIC_OBJECT_STORE_WAL_APPEND_ACK_SECONDS.get_sample_count();
    release.send(true).unwrap();
    timeout(WAIT, store.wait_durable(&provider(region_id), id(3, 1)))
        .await
        .unwrap()
        .unwrap();
    // The wait can return from the catalog before the actor answers.
    inspect_actor(&store, |_| ()).await;
    assert!(METRIC_OBJECT_STORE_WAL_APPEND_ACK_SECONDS.get_sample_count() > acknowledged);
    let third = timeout(WAIT, third).await.unwrap().unwrap();
    assert_eq!(HashMap::from([(region_id, id(3, 1))]), third.last_entry_ids);

    // An acknowledgement nobody waits for is not timed.
    drop(submit(&store, region_id, "a4").await);
    let (object_seq, release) = next_parked_operation(&mut parked).await;
    assert_eq!(4, object_seq);
    let acknowledged = METRIC_OBJECT_STORE_WAL_APPEND_ACK_SECONDS.get_sample_count();
    release.send(true).unwrap();
    timeout(WAIT, store.wait_durable(&provider(region_id), id(4, 1)))
        .await
        .unwrap()
        .unwrap();
    inspect_actor(&store, |_| ()).await;
    assert_eq!(
        acknowledged,
        METRIC_OBJECT_STORE_WAL_APPEND_ACK_SECONDS.get_sample_count()
    );
    store.stop().await.unwrap();
}

#[tokio::test]
async fn test_store_submit_refuses_on_stop_and_waits_for_a_full_channel() {
    let _serialized = SERIALIZED.lock().await;
    let region_id = region(1);

    // A store with a terminal error refuses the batch when it is
    // submitted, not in the ticket.
    let store = open(memory_store(), &eager()).await;
    let entries = vec![entry(&store, region_id, "t1")];
    set_terminal(
        &store.terminal_error,
        CorruptedWalObjectSnafu { reason: "test" }.build(),
    );
    let error = store.submit_batch(entries).await.err().unwrap();
    assert!(
        matches!(unwrap_shared(&error), Error::CorruptedWalObject { .. }),
        "unexpected error: {error:?}"
    );
    store.stop().await.unwrap();

    // The sealed batches are full: the next append is held back, the
    // actor stops reading the channel, and the channel fills up.
    let store = open(memory_store(), &eager()).await;
    store.hold_creates();
    let mut tickets = Vec::new();
    for index in 1..MAX_SEALED_BATCHES {
        tickets.push(submit(&store, region_id, &format!("a{index}")).await);
        timeout(WAIT, store.wait_for_admitted_appends(index))
            .await
            .unwrap()
            .unwrap();
    }
    tickets.push(submit(&store, region_id, "held").await);
    timeout(WAIT, async {
        while !inspect_actor(&store, |actor| actor.stalled.is_some()).await {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    for index in 0..APPEND_BUFFER {
        tickets.push(submit(&store, region_id, &format!("q{index}")).await);
    }
    assert_eq!(0, store.append_tx.capacity());
    // The next submit waits for room instead of failing.
    let mut blocked = store.submit_batch(vec![entry(&store, region_id, "blocked")]);
    assert!((&mut blocked).now_or_never().is_none());

    store.release_creates();
    tickets.push(timeout(WAIT, blocked).await.unwrap().expect("submit"));
    for (index, ticket) in tickets.into_iter().enumerate() {
        let response = timeout(WAIT, ticket).await.unwrap().unwrap();
        assert_eq!(
            HashMap::from([(region_id, id(index as u64 + 1, 1))]),
            response.last_entry_ids
        );
    }

    store.begin_stop();
    let error = store
        .submit_batch(vec![entry(&store, region_id, "late")])
        .await
        .err()
        .unwrap();
    assert_stopped(&error);
    store.stop().await.unwrap();
}

#[tokio::test]
async fn test_store_hook_fails_the_next_create_after_it_writes() {
    let _serialized = SERIALIZED.lock().await;
    let store = open(memory_store(), &eager()).await;
    let region_id = region(1);

    // Object 1 is stored, but its create reports a failure, so the
    // append fails and the region has no durable entry.
    store.fail_next_create_after_write();
    let error = append(&store, region_id, "a1").await.unwrap_err();
    assert!(
        matches!(unwrap_shared(&error), Error::WalObjectStore { .. }),
        "unexpected error: {error:?}"
    );
    assert_eq!(vec![0, 1], object_seqs(store.io.as_ref()).await);
    assert_eq!(0, latest(&store, region_id));

    // Only that create failed.
    let response = append(&store, region_id, "a2").await.unwrap();
    assert_eq!(
        HashMap::from([(region_id, id(2, 1))]),
        response.last_entry_ids
    );
    assert_eq!(vec![1, 2], collected_object_seqs(&store).await);
    store.stop().await.unwrap();
}

#[tokio::test]
async fn test_store_hooks_observe_parked_creates_waits_and_crash() {
    let _serialized = SERIALIZED.lock().await;
    let store = open(memory_store(), &enqueued(eager())).await;
    let region_id = region(1);

    // The append is acknowledged and its create parks; a wait for its
    // entry has to wait.
    store.hold_creates();
    append(&store, region_id, "a1").await.unwrap();
    timeout(WAIT, store.wait_for_parked_creates(1))
        .await
        .unwrap()
        .unwrap();
    let wait = {
        let store = store.clone();
        tokio::spawn(async move { store.wait_durable(&provider(region_id), id(1, 1)).await })
    };
    timeout(WAIT, store.wait_for_durability_waits(1))
        .await
        .unwrap()
        .unwrap();
    assert!(!wait.is_finished());

    // The crash fails the waiter and the store, and the parked create
    // never writes its object.
    store.crash().await;
    assert_stopped(&timeout(WAIT, wait).await.unwrap().unwrap().unwrap_err());
    assert_stopped(&append(&store, region_id, "a2").await.unwrap_err());
    assert_eq!(vec![0], object_seqs(store.io.as_ref()).await);
}

#[tokio::test]
async fn test_store_create_held_when_the_store_is_dropped_never_runs() {
    let _serialized = SERIALIZED.lock().await;
    let (io, _) = RecordingIo::over(memory_store());
    let store = open_over(io.clone(), &eager()).await;
    store.hold_creates();
    let append = spawn_append_batch(&store, vec![entry(&store, region(1), "a1")]);
    store.wait_for_admitted_appends(1).await.unwrap();
    append.abort();
    let _ = append.await;
    // A command sender outlives the store, so the actor keeps running and
    // the parked create completes on the closed hold channel instead of
    // being dropped with the actor.
    let command_tx = store.command_tx.clone();
    let terminal_error = store.terminal_error.clone();
    drop(store);
    timeout(WAIT, async {
        while terminal(&terminal_error).is_none() && object_seqs(io.as_ref()).await == [0] {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(vec![0], object_seqs(io.as_ref()).await);
    let error = terminal(&terminal_error).unwrap();
    assert!(
        matches!(error.as_ref(), Error::ObjectStoreWalStopped { .. }),
        "unexpected error: {error:?}"
    );
    drop(command_tx);
}

#[tokio::test]
async fn test_store_rollback_and_poison_drop_the_open_batch() {
    let _serialized = SERIALIZED.lock().await;
    let object_store = memory_store();
    let (store, _, mut parked) = open_parking_creates(object_store.clone(), &manual()).await;
    let region_id = region(1);
    let spawn_seal = || {
        let store = store.clone();
        tokio::spawn(async move { store.seal_open_batch().await })
    };

    // Object 1 is in flight and a2 waits in the open batch under
    // sequence 2 when the create fails: both fail.
    let sealed = spawn_append_batch(&store, vec![entry(&store, region_id, "a1")]);
    store.wait_for_admitted_appends(1).await.unwrap();
    let seal = spawn_seal();
    let (_, release) = next_parked_operation(&mut parked).await;
    let open = spawn_append_batch(&store, vec![entry(&store, region_id, "a2")]);
    store.wait_for_admitted_appends(2).await.unwrap();
    release.send(false).unwrap();
    for append in [sealed, open] {
        let error = timeout(WAIT, append).await.unwrap().unwrap().unwrap_err();
        assert!(
            matches!(unwrap_shared(&error), Error::WalObjectStore { .. }),
            "unexpected error: {error:?}"
        );
    }
    timeout(WAIT, seal).await.unwrap().unwrap().unwrap_err();

    // The open batch had not taken its sequence, so the next entry takes
    // the first id of sequence 2 again, alone.
    let retry = spawn_append_batch(&store, vec![entry(&store, region_id, "b1")]);
    store.wait_for_admitted_appends(3).await.unwrap();
    let seal = spawn_seal();
    next_parked_operation(&mut parked)
        .await
        .1
        .send(true)
        .unwrap();
    timeout(WAIT, seal).await.unwrap().unwrap().unwrap();
    let response = timeout(WAIT, retry).await.unwrap().unwrap().unwrap();
    assert_eq!(
        HashMap::from([(region_id, id(2, 1))]),
        response.last_entry_ids
    );
    assert_eq!(
        expected_entries(region_id, &[(id(2, 1), "b1")]),
        read_entries(&store, region_id, 0).await
    );

    // Object 3 conflicts while c2 waits in the open batch: both fail.
    let sealed = spawn_append_batch(&store, vec![entry(&store, region_id, "c1")]);
    store.wait_for_admitted_appends(4).await.unwrap();
    let seal = spawn_seal();
    let (_, release) = next_parked_operation(&mut parked).await;
    let open = spawn_append_batch(&store, vec![entry(&store, region_id, "c2")]);
    store.wait_for_admitted_appends(5).await.unwrap();
    put_foreign(&object_store, 3, 1).await;
    release.send(true).unwrap();
    for append in [sealed, open] {
        let error = timeout(WAIT, append).await.unwrap().unwrap().unwrap_err();
        assert!(
            matches!(unwrap_shared(&error), Error::WalObjectConflict { .. }),
            "unexpected error: {error:?}"
        );
    }
    timeout(WAIT, seal).await.unwrap().unwrap().unwrap_err();
    assert_eq!(vec![2, 3], collected_object_seqs(&store).await);
    store.stop().await.unwrap();
}

#[tokio::test]
async fn test_store_poisons_once_the_last_sequence_is_taken() {
    let _serialized = SERIALIZED.lock().await;
    let object_store = memory_store();
    let last = OBJECT_SEQ_LIMIT - 1;
    // The start object of the store takes the sequence before the last.
    put_object(&object_store, last - 2, region(1), &[id(last - 2, 1)]).await;
    let config = ObjectStoreWalConfig {
        durable_batch_wait: Duration::from_secs(1800),
        durable_batch_wait_adaptive: false,
        ..eager()
    };
    let store = open(object_store, &config).await;
    assert!(inspect_actor(&store, |a| a.seals_early()).await);
    let next = entry(&store, region(1), "next");

    // The batch at the last sequence is created and acknowledged, and the
    // store is poisoned as soon as it takes that sequence.
    let response = append(&store, region(1), "last").await.unwrap();
    assert_eq!(
        HashMap::from([(region(1), id(last, 1))]),
        response.last_entry_ids
    );
    for error in [
        store.latest_entry_id(&provider(region(1))).unwrap_err(),
        store.append_batch(vec![next]).await.unwrap_err(),
    ] {
        assert!(
            matches!(
                unwrap_shared(&error),
                Error::WalObjectSequenceExhausted { last_object_seq, .. } if *last_object_seq == last
            ),
            "unexpected error: {error:?}"
        );
    }
    assert!(!inspect_actor(&store, |a| a.seals_early()).await);
    store.stop().await.unwrap();
}

#[tokio::test]
async fn test_store_holds_appends_back_while_the_sealed_batches_are_full() {
    let _serialized = SERIALIZED.lock().await;
    let (store, _, mut parked) = open_parking_creates(memory_store(), &eager()).await;
    let region_id = region(1);
    let admitted = || *store.admitted_appends.borrow();
    let stalled = METRIC_OBJECT_STORE_WAL_STALLED_APPENDS_TOTAL.get();
    let stalled_waits = METRIC_OBJECT_STORE_WAL_STALLED_APPEND_SECONDS.get_sample_count();

    // Every create is parked: once no two more sealed batches fit, the
    // next append is held back and counted as stalled, and further
    // appends wait in the channel; none is admitted.
    let mut appends = spawn_appends(&store, region_id, MAX_SEALED_BATCHES - 1).await;
    for index in 0..3 {
        let entries = vec![entry(&store, region_id, &format!("w{index}"))];
        appends.push(spawn_append_batch(&store, entries));
    }
    let mut releases = parked_operations(&mut parked, MAX_IN_FLIGHT_CREATES).await;
    wait_until(|| METRIC_OBJECT_STORE_WAL_STALLED_APPENDS_TOTAL.get() == stalled + 1).await;
    round_trip_actor(&store).await;
    assert_eq!(MAX_SEALED_BATCHES - 1, admitted());

    // A durable object frees a place, and the held-back append is
    // admitted; the next one is held back in its turn.
    releases.remove(&1).unwrap().send(true).unwrap();
    timeout(WAIT, store.wait_for_admitted_appends(MAX_SEALED_BATCHES))
        .await
        .unwrap()
        .unwrap();
    wait_until(|| METRIC_OBJECT_STORE_WAL_STALLED_APPENDS_TOTAL.get() == stalled + 2).await;
    round_trip_actor(&store).await;
    assert_eq!(MAX_SEALED_BATCHES, admitted());
    assert_eq!(
        stalled_waits + 1,
        METRIC_OBJECT_STORE_WAL_STALLED_APPEND_SECONDS.get_sample_count()
    );

    // Stop is handled while appends are held back: the batches whose create
    // has not started and the appends still waiting learn of the stop.
    let stop = begin_spawned_stop(&store).await;
    for release in releases.into_values() {
        release.send(true).unwrap();
    }
    next_parked_operation(&mut parked)
        .await
        .1
        .send(true)
        .unwrap();
    timeout(WAIT, stop).await.unwrap().unwrap().unwrap();
    let mut acknowledged = 0;
    for append in appends {
        match timeout(WAIT, append).await.unwrap().unwrap() {
            Ok(_) => acknowledged += 1,
            Err(error) => assert_stopped(&error),
        }
    }
    assert_eq!(MAX_IN_FLIGHT_CREATES + 1, acknowledged);
}

#[tokio::test]
async fn test_store_limits_creates_and_sealed_batches_as_configured() {
    let _serialized = SERIALIZED.lock().await;
    let config = ObjectStoreWalConfig {
        max_in_flight_creates: 2,
        ..eager()
    };
    let (store, io, mut parked) = open_parking_creates(memory_store(), &config).await;
    let region_id = region(1);
    let stalled = METRIC_OBJECT_STORE_WAL_STALLED_APPENDS_TOTAL.get();

    // Four batches may be sealed, and an append is admitted only while two
    // more fit, so the fourth append is held back.
    let mut appends = spawn_appends(&store, region_id, 3).await;
    let entries = vec![entry(&store, region_id, "a4")];
    appends.push(spawn_append_batch(&store, entries));
    wait_until(|| METRIC_OBJECT_STORE_WAL_STALLED_APPENDS_TOTAL.get() == stalled + 1).await;
    let releases = parked_operations(&mut parked, 2).await;
    round_trip_actor(&store).await;
    assert!(parked.try_recv().is_err());
    let state = inspect_actor(&store, |a| (a.sealed.len(), a.creates.len())).await;
    assert_eq!((3, 2), state);

    for release in releases.into_values() {
        release.send(true).unwrap();
    }
    for _ in 0..2 {
        let (_, release) = next_parked_operation(&mut parked).await;
        release.send(true).unwrap();
    }
    for append in appends {
        timeout(WAIT, append).await.unwrap().unwrap().unwrap();
    }
    assert_eq!(2, io.max_in_flight.load(Ordering::SeqCst));
    store.stop().await.unwrap();
}
