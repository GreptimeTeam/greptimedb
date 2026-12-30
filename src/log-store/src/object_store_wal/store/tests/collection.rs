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

const MAX_IN_FLIGHT_DELETES: usize = DEFAULT_LIMITS.deletes;

#[tokio::test]
async fn test_store_stamps_the_reclaim_boundary_and_collects_below_it() {
    let _serialized = SERIALIZED.lock().await;
    let store = open(memory_store(), &eager()).await;
    let io = store.io.clone();
    let (one, two, three) = (region(1), region(2), region(3));
    let deleted = METRIC_OBJECT_STORE_WAL_DELETED_OBJECTS_TOTAL.get();

    // Object 1 carries the boundary past the indexed start object, which
    // is collected; region one then holds the boundary at object 1.
    append(&store, one, "a1").await.unwrap();
    append(&store, two, "b1").await.unwrap();
    assert_eq!(vec![1, 2], collected_object_seqs(&store).await);
    assert_eq!(1, reclaim_boundary_of(io.as_ref(), 1).await);
    assert_eq!(1, reclaim_boundary_of(io.as_ref(), 2).await);

    // A watermark moves the boundary; the next indexed object makes it
    // durable.
    store.obsolete(&provider(one), one, id(1, 1)).await.unwrap();
    assert_eq!(vec![1, 2], collected_object_seqs(&store).await);
    append(&store, one, "a2").await.unwrap();
    assert_eq!(2, reclaim_boundary_of(io.as_ref(), 3).await);
    assert_eq!(vec![2, 3], collected_object_seqs(&store).await);

    // Region two flushed through object 2 and region one released: the
    // object of the release record, 4, carries the sequence after the
    // last indexed object, and so does the next one.
    store.obsolete(&provider(two), two, id(2, 1)).await.unwrap();
    store.obsolete_all(&provider(one), one).await.unwrap();
    assert_eq!(4, reclaim_boundary_of(io.as_ref(), 4).await);
    assert_eq!(vec![4], collected_object_seqs(&store).await);
    append(&store, two, "b2").await.unwrap();
    assert_eq!(5, reclaim_boundary_of(io.as_ref(), 5).await);
    assert_eq!(vec![5], collected_object_seqs(&store).await);

    // A region that appears later does not move the boundary back.
    append(&store, three, "c1").await.unwrap();
    assert_eq!(5, reclaim_boundary_of(io.as_ref(), 6).await);
    assert_eq!(vec![5, 6], collected_object_seqs(&store).await);
    // Other stores of the process count their deletes as well.
    assert!(METRIC_OBJECT_STORE_WAL_DELETED_OBJECTS_TOTAL.get() >= deleted + 5);
    assert_eq!(
        expected_entries(two, &[(id(5, 1), "b2")]),
        read_entries(&store, two, 0).await
    );
    store.stop().await.unwrap();
}

/// Runs the check for a long history once the reclaim boundary has not
/// moved for [`LONG_HISTORY_STALL`], as if it did not warn before.
async fn stalled_long_history(
    store: &ObjectStoreLogStore,
    threshold: usize,
) -> Option<(usize, Vec<RegionId>)> {
    inspect_actor(store, move |actor| {
        actor.long_history_warned_at = None;
        let now = actor.reclaim_boundary_moved_at + LONG_HISTORY_STALL;
        actor.long_history(now, threshold)
    })
    .await
}

#[tokio::test]
async fn test_store_long_history_counts_objects_from_the_reclaim_boundary() {
    let _serialized = SERIALIZED.lock().await;
    let object_store = memory_store();
    let store = open(object_store.clone(), &eager()).await;
    let (one, two) = (region(1), region(2));

    // Objects 1 to 3 hold two descriptors each, and region one holds the
    // boundary at object 1.
    append(&store, one, "a1").await.unwrap();
    append(&store, two, "b1").await.unwrap();
    append(&store, two, "b2").await.unwrap();
    assert_eq!(Some((6, vec![one])), stalled_long_history(&store, 5).await);
    assert_eq!(None, stalled_long_history(&store, 6).await);

    // A watermark moves the boundary to object 2. Object 1 stays indexed
    // until the next object makes the boundary durable, and no longer
    // counts.
    store.obsolete(&provider(one), one, id(1, 1)).await.unwrap();
    assert_eq!(vec![1, 2, 3], collected_object_seqs(&store).await);
    assert_eq!(Some((4, vec![two])), stalled_long_history(&store, 3).await);
    store.stop().await.unwrap();

    // The watermark was not durable, so recovery counts object 1 again,
    // and the start object 4 without segments.
    let store = open(object_store, &eager()).await;
    assert_eq!(Some((7, vec![one])), stalled_long_history(&store, 6).await);

    // Nothing is needed any more, although four objects are indexed.
    store.obsolete(&provider(one), one, id(1, 1)).await.unwrap();
    store.obsolete(&provider(two), two, id(3, 1)).await.unwrap();
    assert_eq!(vec![1, 2, 3, 4], collected_object_seqs(&store).await);
    assert_eq!(None, stalled_long_history(&store, 0).await);

    // The next object is the boundary, and the others are deleted.
    append(&store, two, "b3").await.unwrap();
    assert_eq!(vec![5], collected_object_seqs(&store).await);
    assert_eq!(Some((2, vec![two])), stalled_long_history(&store, 1).await);
    store.stop().await.unwrap();
}

#[tokio::test]
async fn test_store_warns_about_a_long_history_at_a_limited_rate() {
    let _serialized = SERIALIZED.lock().await;
    let store = open(memory_store(), &eager()).await;
    append_regions(&store, 12).await;

    let nanosecond = Duration::from_nanos(1);
    let due = inspect_actor(&store, move |actor| {
        let due = actor.reclaim_boundary_moved_at + LONG_HISTORY_STALL;
        assert_eq!(None, actor.long_history(due - nanosecond, 12));
        // A look at the threshold must leave the next warning available.
        assert_eq!(None, actor.long_history(due, 13));
        due
    })
    .await;

    // The next object exceeds the threshold within the same minute.
    append(&store, region(1), "b").await.unwrap();
    inspect_actor(&store, move |actor| {
        let expected = Some((15, (1..=10).map(region).collect::<Vec<_>>()));
        let crossed = due + Duration::from_secs(1);
        assert_eq!(expected, actor.long_history(crossed, 13));
        let next = crossed + FAILING_LOG_INTERVAL;
        assert_eq!(None, actor.long_history(next - nanosecond, 13));
        assert_eq!(expected, actor.long_history(next, 13));
    })
    .await;

    // Regions 11 and 12 still pin object 1, behind ten obsolete segments.
    for number in 1..=10 {
        let region_id = region(number);
        store
            .obsolete(&provider(region_id), region_id, id(1, 1))
            .await
            .unwrap();
    }
    let pinning = vec![region(11), region(12)];
    let expected = Some((15, pinning.clone()));
    let logs = inspect_actor(&store, move |actor| {
        let next = due + Duration::from_secs(1) + 2 * FAILING_LOG_INTERVAL;
        assert_eq!(expected, actor.long_history(next, 13));
        // The actor's own check is due again and logs the warning.
        actor.long_history_clock_offset = LONG_HISTORY_STALL + 4 * FAILING_LOG_INTERVAL;
        capture_logs(|| actor.warn_long_history())
    })
    .await;
    assert!(
        logs.contains("WARN") && logs.contains(&format!("{pinning:?}")),
        "{logs}"
    );
    store.stop().await.unwrap();
}

/// Returns what `f` logs on this thread.
fn capture_logs(f: impl FnOnce()) -> String {
    #[derive(Clone, Default)]
    struct Buffer(Arc<std::sync::Mutex<Vec<u8>>>);

    impl std::io::Write for Buffer {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(bytes);
            Ok(bytes.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    let buffer = Buffer::default();
    let writer = buffer.clone();
    let subscriber = common_telemetry::tracing_subscriber::fmt()
        .with_ansi(false)
        .with_writer(move || writer.clone())
        .finish();
    common_telemetry::tracing::subscriber::with_default(subscriber, f);
    let logs = buffer.0.lock().unwrap().clone();
    String::from_utf8(logs).unwrap()
}

/// Appends one entry to each of the regions 1 to `regions` as one object
/// and waits until it is indexed.
async fn append_regions(store: &ObjectStoreLogStore, regions: u32) {
    let entries = (1..=regions)
        .map(|number| entry(store, region(number), "a"))
        .collect();
    let response = store.append_batch(entries).await.unwrap();
    for (region_id, entry_id) in response.last_entry_ids {
        timeout(WAIT, store.wait_durable(&provider(region_id), entry_id))
            .await
            .unwrap()
            .unwrap();
    }
}

#[tokio::test]
async fn test_store_asks_for_flushes_and_warns_above_the_descriptor_threshold() {
    let _serialized = SERIALIZED.lock().await;
    for config in [eager(), enqueued(eager())] {
        let store = open(memory_store(), &config).await;
        append_regions(&store, 3).await;
        inspect_actor(&store, |actor| {
            actor.long_history_clock_offset = LONG_HISTORY_STALL;
        })
        .await;

        // Two objects of three segments hold exactly the threshold.
        append_regions(&store, 3).await;
        assert!(store.flush_candidates().is_empty());
        let warned_at = inspect_actor(&store, |actor| actor.long_history_warned_at).await;
        assert_eq!(None, warned_at);

        append_regions(&store, 3).await;
        assert_eq!([1, 2, 3].map(region).to_vec(), store.flush_candidates());
        let warned_at = inspect_actor(&store, |actor| actor.long_history_warned_at).await;
        assert!(warned_at.is_some());
        store.stop().await.unwrap();
    }
}

#[tokio::test]
async fn test_store_warns_only_while_the_reclaim_boundary_stands() {
    let _serialized = SERIALIZED.lock().await;
    let store = open(memory_store(), &eager()).await;
    let region_id = region(1);
    append(&store, region_id, "a1").await.unwrap();
    append_regions(&store, 8).await;
    let stalled_since = inspect_actor(&store, |actor| {
        assert_eq!(None, actor.long_history_warned_at);
        actor.long_history_clock_offset = LONG_HISTORY_STALL;
        actor.reclaim_boundary_moved_at
    })
    .await;

    // Region one still holds the boundary at object 1.
    append(&store, region_id, "a3").await.unwrap();
    inspect_actor(&store, move |actor| {
        assert!(actor.long_history_warned_at.is_some());
        assert_eq!(stalled_since, actor.reclaim_boundary_moved_at);
    })
    .await;

    // A move of the boundary starts the five minutes again, although the
    // objects from object 2 on still exceed the threshold.
    store
        .obsolete(&provider(region_id), region_id, id(1, 1))
        .await
        .unwrap();
    inspect_actor(&store, move |actor| {
        assert!(actor.reclaim_boundary_moved_at >= stalled_since + LONG_HISTORY_STALL);
        actor.long_history_warned_at = None;
    })
    .await;
    append(&store, region_id, "a4").await.unwrap();
    inspect_actor(&store, |actor| {
        assert_eq!(None, actor.long_history_warned_at);
    })
    .await;
    store.stop().await.unwrap();
}

/// Waits for a warning about a long history other than the one at
/// `previous` and returns its time.
async fn next_long_history_warning(
    store: &ObjectStoreLogStore,
    previous: Option<Instant>,
) -> Instant {
    timeout(WAIT, async {
        loop {
            let warned_at = inspect_actor(store, |actor| actor.long_history_warned_at).await;
            if warned_at != previous
                && let Some(warned_at) = warned_at
            {
                return warned_at;
            }
            tokio::time::sleep(MIN_FLUSH_INTERVAL).await;
        }
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn test_store_warns_about_a_long_history_after_writes_stop() {
    let _serialized = SERIALIZED.lock().await;
    // The actor ticks every 10 ms, and no object follows the first.
    let store = open(memory_store(), &config(MIN_FLUSH_INTERVAL, 1)).await;
    append_regions(&store, 8).await;
    inspect_actor(&store, |actor| {
        assert_eq!(None, actor.long_history_warned_at);
        actor.long_history_clock_offset = LONG_HISTORY_STALL;
    })
    .await;
    let warned_at = next_long_history_warning(&store, None).await;

    // Within the minute no check warns again.
    inspect_actor(&store, move |actor| {
        actor.warn_long_history();
        assert_eq!(Some(warned_at), actor.long_history_warned_at);
        actor.long_history_clock_offset += FAILING_LOG_INTERVAL;
    })
    .await;
    let again = next_long_history_warning(&store, Some(warned_at)).await;
    assert!(again >= warned_at + FAILING_LOG_INTERVAL);
    store.stop().await.unwrap();
}

#[tokio::test]
async fn test_store_collects_failed_batches_below_a_durable_boundary() {
    let _serialized = SERIALIZED.lock().await;
    let (io, _) = RecordingIo::over(memory_store());
    let store = open_over(io.clone(), &eager()).await;
    let region_id = region(1);
    append(&store, region_id, "a1").await.unwrap();
    append(&store, region_id, "a2").await.unwrap();
    store
        .obsolete(&provider(region_id), region_id, id(2, 1))
        .await
        .unwrap();

    // Object 3 carries boundary 3 but its create is reported as failed,
    // and the create of object 4 fails before it writes: neither boundary
    // permits a deletion.
    io.fail_after_next_put.store(true, Ordering::Relaxed);
    append(&store, region_id, "a3").await.unwrap_err();
    assert_eq!(3, reclaim_boundary_of(io.as_ref(), 3).await);
    io.fail_next_put_persistently();
    append(&store, region_id, "a4").await.unwrap_err();
    assert_eq!(vec![1, 2, 3], collected_object_seqs(&store).await);

    // Object 5 makes boundary 3 durable. The failed batches go once a
    // durable boundary passes them, whether their object exists or not.
    append(&store, region_id, "a5").await.unwrap();
    assert_eq!(vec![3, 5], collected_object_seqs(&store).await);
    store
        .obsolete(&provider(region_id), region_id, id(5, 1))
        .await
        .unwrap();
    append(&store, region_id, "a6").await.unwrap();
    assert_eq!(vec![6], collected_object_seqs(&store).await);
    assert_eq!(
        expected_entries(region_id, &[(id(6, 1), "a6")]),
        read_entries(&store, region_id, 0).await
    );
    store.stop().await.unwrap();
}

#[tokio::test]
async fn test_store_attempts_a_failed_delete_again_at_the_next_collection() {
    let _serialized = SERIALIZED.lock().await;
    let (io, mut parked) = ParkedIo::parking_creates(memory_store());
    let store = open_over(io.clone(), &eager()).await;
    io.deletes_parked.store(true, Ordering::SeqCst);
    let region_id = region(1);
    let failed = METRIC_OBJECT_STORE_WAL_FAILED_DELETES_TOTAL.get();
    append(&store, region_id, "a1").await.unwrap();
    append(&store, region_id, "a2").await.unwrap();
    let (object_seq, release) = next_parked_operation(&mut parked).await;
    assert_eq!(0, object_seq);
    release.send(false).unwrap();

    // The object stays indexed, and an indexing that leaves the durable
    // boundary where it is starts no collection.
    timeout(WAIT, store.wait_for_garbage_collection())
        .await
        .unwrap();
    assert_eq!(
        failed + 1,
        METRIC_OBJECT_STORE_WAL_FAILED_DELETES_TOTAL.get()
    );
    assert!(store.catalog.read().unwrap().contains_object(0));
    append(&store, region_id, "a3").await.unwrap();
    assert!(parked.try_recv().is_err());
    assert_eq!(vec![0, 1, 2, 3], object_seqs(io.as_ref()).await);

    // The next `obsolete` starts a collection, which deletes it again.
    store
        .obsolete(&provider(region_id), region_id, id(1, 1))
        .await
        .unwrap();
    let (object_seq, release) = next_parked_operation(&mut parked).await;
    assert_eq!(0, object_seq);
    release.send(true).unwrap();
    assert_eq!(vec![1, 2, 3], collected_object_seqs(&store).await);
    assert!(!store.catalog.read().unwrap().contains_object(0));
    store.stop().await.unwrap();
}

#[tokio::test]
async fn test_store_counts_the_history_after_deletes_out_of_order() {
    let _serialized = SERIALIZED.lock().await;
    let (io, mut parked) = ParkedIo::parking_creates(memory_store());
    let store = open_over(io.clone(), &eager()).await;
    let region_id = region(1);
    for data in ["a1", "a2", "a3", "a4", "a5"] {
        append(&store, region_id, data).await.unwrap();
    }
    assert_eq!(vec![1, 2, 3, 4, 5], collected_object_seqs(&store).await);
    store
        .obsolete(&provider(region_id), region_id, id(4, 1))
        .await
        .unwrap();

    // Object 6 makes boundary 5 durable. The deletes of objects 1 and 2
    // fail, and those of objects 3 and 4 succeed.
    io.deletes_parked.store(true, Ordering::SeqCst);
    append(&store, region_id, "a6").await.unwrap();
    let mut releases = parked_operations(&mut parked, 4).await;
    for (object_seq, deleted) in [(1, false), (2, false), (3, true), (4, true)] {
        releases.remove(&object_seq).unwrap().send(deleted).unwrap();
    }
    assert_eq!(vec![1, 2, 5, 6], collected_object_seqs(&store).await);
    let expected = Some((4, vec![region_id]));
    assert_eq!(expected, stalled_long_history(&store, 3).await);
    assert_eq!(None, stalled_long_history(&store, 4).await);

    // The next collection deletes them.
    io.deletes_parked.store(false, Ordering::SeqCst);
    store
        .obsolete(&provider(region_id), region_id, id(4, 1))
        .await
        .unwrap();
    assert_eq!(vec![5, 6], collected_object_seqs(&store).await);
    assert_eq!(expected, stalled_long_history(&store, 3).await);
    store.stop().await.unwrap();
}

#[tokio::test]
async fn test_store_collection_ends_with_stop_and_poison() {
    let _serialized = SERIALIZED.lock().await;
    for poison in [false, true] {
        let object_store = memory_store();
        let (io, mut parked) = ParkedIo::parking_creates(object_store.clone());
        let store = open_over(io.clone(), &eager()).await;
        io.deletes_parked.store(true, Ordering::SeqCst);
        let region_id = region(1);
        let deleted = MAX_IN_FLIGHT_DELETES as u64;
        for index in 1..=deleted + 1 {
            append(&store, region_id, &format!("a{index}"))
                .await
                .unwrap();
        }
        store
            .obsolete(&provider(region_id), region_id, id(deleted + 1, 1))
            .await
            .unwrap();
        append(&store, region_id, "last").await.unwrap();
        // Two objects more than the limit of deletes are below the durable
        // boundary.
        let releases = parked_operations(&mut parked, MAX_IN_FLIGHT_DELETES).await;
        assert!(parked.try_recv().is_err());

        let mut stop = None;
        if poison {
            put_foreign(&object_store, deleted + 3, 100).await;
            append(&store, region_id, "refused").await.unwrap_err();
        } else {
            // The first poll queues the stop command; the actor refuses
            // the release of `obsolete_all` queued after it only once it
            // handled the stop.
            let mut stopping = Box::pin(store.stop());
            assert!((&mut stopping).now_or_never().is_none());
            assert_stopped(
                &store
                    .obsolete_all(&provider(region_id), region_id)
                    .await
                    .unwrap_err(),
            );
            assert!((&mut stopping).now_or_never().is_none());
            stop = Some(stopping);
        }
        for release in releases.into_values() {
            release.send(true).unwrap();
        }
        match stop {
            Some(stop) => timeout(WAIT, stop).await.unwrap().unwrap(),
            None => timeout(WAIT, store.wait_for_garbage_collection())
                .await
                .unwrap(),
        }

        // The deletes in flight completed and no other started.
        assert!(parked.try_recv().is_err());
        assert_eq!(
            MAX_IN_FLIGHT_DELETES,
            io.max_in_flight.load(Ordering::SeqCst)
        );
        let last = deleted + 2 + u64::from(poison);
        assert_eq!(
            (deleted..=last).collect::<Vec<_>>(),
            object_seqs(io.as_ref()).await
        );
    }
}

#[tokio::test]
async fn test_store_limits_deletes_as_configured() {
    let _serialized = SERIALIZED.lock().await;
    let config = ObjectStoreWalConfig {
        max_in_flight_creates: 2,
        ..eager()
    };
    let (io, mut parked) = ParkedIo::parking_creates(memory_store());
    let store = open_over(io.clone(), &config).await;
    io.deletes_parked.store(true, Ordering::SeqCst);
    let region_id = region(1);
    for data in ["a1", "a2", "a3"] {
        append(&store, region_id, data).await.unwrap();
    }
    store
        .obsolete(&provider(region_id), region_id, id(3, 1))
        .await
        .unwrap();
    append(&store, region_id, "last").await.unwrap();

    // The start object and objects 1 to 3 are below the durable boundary.
    let releases = parked_operations(&mut parked, 2).await;
    round_trip_actor(&store).await;
    assert!(parked.try_recv().is_err());

    io.deletes_parked.store(false, Ordering::SeqCst);
    for release in releases.into_values() {
        release.send(true).unwrap();
    }
    assert_eq!(vec![4], collected_object_seqs(&store).await);
    assert_eq!(2, io.max_in_flight.load(Ordering::SeqCst));
    store.stop().await.unwrap();
}

#[tokio::test]
async fn test_store_drops_the_holes_of_a_collected_object() {
    let _serialized = SERIALIZED.lock().await;
    let object_store = memory_store();
    write_corrupted_segment(&object_store).await;
    let store = open(object_store, &eager()).await;
    read_entries(&store, region(2), 0).await;
    assert_eq!(1, store.wal_holes(&provider(region(2))).unwrap().len());

    store
        .obsolete(&provider(region(1)), region(1), 1)
        .await
        .unwrap();
    store
        .obsolete(&provider(region(2)), region(2), 10)
        .await
        .unwrap();
    append(&store, region(1), "a").await.unwrap();
    assert_eq!(vec![3], collected_object_seqs(&store).await);
    assert!(store.wal_holes(&provider(region(2))).unwrap().is_empty());
    store.stop().await.unwrap();
}

#[tokio::test]
async fn test_store_records_no_hole_for_a_collected_object() {
    let _serialized = SERIALIZED.lock().await;
    let object_store = memory_store();
    let (_, footer) = write_corrupted_segment(&object_store).await;
    let store = open(object_store, &eager()).await;
    let skipped = METRIC_OBJECT_STORE_WAL_SKIPPED_SEGMENTS_TOTAL.get();

    // A read met the damaged segment of object 0, which a collection
    // removed before the read recorded the hole.
    store.catalog.write().unwrap().remove_object(0);
    let error = CorruptedWalObjectSnafu { reason: "damaged" }.build();
    record_skipped_segment(
        &store.catalog,
        &store.wal_holes,
        store.io.as_ref(),
        0,
        &footer[1],
        &error,
    );
    assert!(store.wal_holes(&provider(region(2))).unwrap().is_empty());
    assert_eq!(
        skipped,
        METRIC_OBJECT_STORE_WAL_SKIPPED_SEGMENTS_TOTAL.get()
    );
    store.stop().await.unwrap();
}

#[tokio::test]
async fn test_store_collects_a_failed_batch_whose_create_completes_late() {
    let _serialized = SERIALIZED.lock().await;
    let (store, io, mut parked) = open_parking_creates(memory_store(), &eager()).await;
    let region_id = region(1);
    // Object 1 fails while the create of object 2 is in flight.
    let appends = spawn_appends(&store, region_id, 2).await;
    let mut releases = parked_operations(&mut parked, 2).await;
    releases.remove(&1).unwrap().send(false).unwrap();
    for append in appends {
        timeout(WAIT, append).await.unwrap().unwrap().unwrap_err();
    }

    // Objects 3 and 4 make boundary 3 durable; object 2 is skipped while
    // its create is in flight.
    for object_seq in [3, 4] {
        let append = spawn_append_batch(&store, vec![entry(&store, region_id, "a")]);
        let (parked_seq, release) = next_parked_operation(&mut parked).await;
        assert_eq!(object_seq, parked_seq);
        release.send(true).unwrap();
        timeout(WAIT, append).await.unwrap().unwrap().unwrap();
    }
    assert_eq!(vec![3, 4], collected_object_seqs(&store).await);

    // The create completes and its object is deleted without another
    // collection.
    io.deletes_parked.store(true, Ordering::SeqCst);
    releases.remove(&2).unwrap().send(true).unwrap();
    let (object_seq, release) = next_parked_operation(&mut parked).await;
    assert_eq!(2, object_seq);
    release.send(true).unwrap();
    assert_eq!(vec![3, 4], collected_object_seqs(&store).await);
    store.stop().await.unwrap();
}

#[tokio::test]
async fn test_store_collects_a_late_object_of_an_earlier_epoch_below_the_boundary() {
    let _serialized = SERIALIZED.lock().await;
    let object_store = memory_store();
    let io = ObjectStoreIo::new(object_store.clone(), PREFIX).unwrap();
    let region_id = region(1);
    let record = |entry_id, data: &'static str| Record {
        region_id,
        entry_id,
        payload: Bytes::from_static(data.as_bytes()),
    };
    let bounded = |object_seq, epoch, prev, reclaim_boundary| Header {
        reclaim_boundary,
        ..chain_header(object_seq, epoch, prev)
    };
    put_object_with_header(&io, chain_header(0, 1, None), &[]).await;
    put_object_with_header(
        &io,
        chain_header(1, 1, Some((0, 1))),
        &[record(id(1, 1), "a")],
    )
    .await;
    // Epoch 4 started at object 3, and object 4 carries boundary 4.
    // Object 2 of epoch 1 landed late; its link holds, but its epoch is
    // lower.
    put_object_with_header(
        &io,
        bounded(2, 1, Some((1, 1)), 2),
        &[record(id(2, 1), "late")],
    )
    .await;
    put_object_with_header(&io, chain_header(3, 4, Some((1, 1))), &[]).await;
    put_object_with_header(
        &io,
        bounded(4, 4, Some((3, 4)), 4),
        &[record(id(4, 1), "b")],
    )
    .await;
    let recovered = recover(&io).await.unwrap();
    assert_eq!(Some(4), recovered.tip.map(|tip| tip.object_seq));
    assert_eq!(4, recovered.reclaim_boundary);
    assert_eq!(vec![0, 1, 2, 3], recovered.unindexed);

    // The start object makes boundary 4 durable, and the first
    // collection deletes everything below it.
    let store = open(object_store, &eager()).await;
    assert_eq!(
        expected_entries(region_id, &[(id(4, 1), "b")]),
        read_entries(&store, region_id, 0).await
    );
    store
        .obsolete(&provider(region_id), region_id, id(4, 1))
        .await
        .unwrap();
    assert_eq!(vec![4, 5], collected_object_seqs(&store).await);
    store.stop().await.unwrap();
}
