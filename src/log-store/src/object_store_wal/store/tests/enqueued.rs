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

/// An in-memory object store behind the retry layer object storage has
/// in production, whose writes and reads fail with the error kind their
/// switch holds, recording when each refused write started. The retry
/// layer reports such an error as persistent, as it reports a 403 of S3.
struct RefusingStore {
    store: ObjectStore,
    writes: Arc<Mutex<Option<ErrorKind>>>,
    reads: Arc<Mutex<Option<ErrorKind>>>,
    refused_writes: Arc<Mutex<Vec<Instant>>>,
}

impl RefusingStore {
    fn new() -> Self {
        let writes = Arc::new(Mutex::new(None::<ErrorKind>));
        let reads = Arc::new(Mutex::new(None::<ErrorKind>));
        let refused_writes = Arc::new(Mutex::new(Vec::new()));
        let (refusing_writes, refused_reads) = (writes.clone(), reads.clone());
        let refused_at = refused_writes.clone();
        let mock = MockLayerBuilder::default()
            .writer_factory(Arc::new(move |_, _, inner| {
                match *refusing_writes.lock().unwrap() {
                    Some(kind) => {
                        refused_at.lock().unwrap().push(Instant::now());
                        Box::new(RefusedWriter(kind))
                    }
                    None => inner,
                }
            }))
            .reader_factory(Arc::new(move |_, _, inner| {
                match *refused_reads.lock().unwrap() {
                    Some(kind) => Box::new(RefusedReader(kind)),
                    None => inner,
                }
            }))
            .build()
            .unwrap();
        Self {
            store: with_retry_layers(memory_store().layer(mock)),
            writes,
            reads,
            refused_writes,
        }
    }

    fn refuse_writes(&self, kind: Option<ErrorKind>) {
        *self.writes.lock().unwrap() = kind;
    }

    fn refuse_reads(&self, kind: Option<ErrorKind>) {
        *self.reads.lock().unwrap() = kind;
    }
}

#[tokio::test]
async fn test_store_enqueued_append_returns_before_the_object_exists() {
    let _serialized = SERIALIZED.lock().await;
    let store = open(memory_store(), &enqueued(manual())).await;
    let region_id = region(1);

    let response = timeout(WAIT, append(&store, region_id, "a1"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        HashMap::from([(region_id, id(1, 1))]),
        response.last_entry_ids
    );
    assert_eq!(vec![0], object_seqs(store.io.as_ref()).await);
    assert_eq!(0, latest(&store, region_id));
    assert!(read_entries(&store, region_id, 1).await.is_empty());
    let response = append(&store, region_id, "a2").await.unwrap();
    assert_eq!(
        HashMap::from([(region_id, id(1, 2))]),
        response.last_entry_ids
    );

    store.seal_open_batch().await.unwrap();
    assert_eq!(vec![1], collected_object_seqs(&store).await);
    assert_eq!(id(1, 2), latest(&store, region_id));
    assert_eq!(
        expected_entries(region_id, &[(id(1, 1), "a1"), (id(1, 2), "a2")]),
        read_entries(&store, region_id, 1).await
    );
}

#[tokio::test]
async fn test_store_enqueued_durable_id_advances_after_create_and_indexing() {
    let _serialized = SERIALIZED.lock().await;
    let (store, _, mut parked) = open_parking_creates(memory_store(), &enqueued(eager())).await;
    let region_one = region(1);
    let region_two = region(2);

    let response = timeout(WAIT, append(&store, region_one, "a1"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        HashMap::from([(region_one, id(1, 1))]),
        response.last_entry_ids
    );
    let (object_seq, release) = next_parked_operation(&mut parked).await;
    assert_eq!(1, object_seq);
    assert_eq!(0, latest(&store, region_one));
    let wait = |entry_id| {
        let store = store.clone();
        tokio::spawn(async move { store.wait_durable(&provider(region_one), entry_id).await })
    };
    // An id the store never handed out waits for the ids of the region
    // that were handed out below it.
    let waits = [wait(id(1, 1)), wait(id(1, 7))];
    // The other region has nothing to wait for.
    timeout(WAIT, store.wait_durable(&provider(region_two), id(1, 1)))
        .await
        .unwrap()
        .unwrap();
    for _ in 0..16 {
        tokio::task::yield_now().await;
    }
    assert!(waits.iter().all(|wait| !wait.is_finished()));

    release.send(true).unwrap();
    for wait in waits {
        timeout(WAIT, wait).await.unwrap().unwrap().unwrap();
    }
    assert_eq!(id(1, 1), latest(&store, region_one));
    assert_eq!(0, latest(&store, region_two));
    assert_eq!(vec![1], collected_object_seqs(&store).await);
}

#[tokio::test]
async fn test_store_enqueued_wait_ignores_later_pending_entries_of_the_region() {
    let _serialized = SERIALIZED.lock().await;
    let (store, _io, mut parked) = open_parking_creates(memory_store(), &enqueued(eager())).await;
    let region_a = region(1);
    let region_b = region(2);
    // Object 1 holds region A's id(1, 1) and object 2 region B's id(2, 1).
    for (region_id, data) in [(region_a, "a1"), (region_b, "b1")] {
        let response = append(&store, region_id, data).await.unwrap();
        let (_, release) = next_parked_operation(&mut parked).await;
        release.send(true).unwrap();
        let entry_id = response.last_entry_ids[&region_id];
        timeout(WAIT, store.wait_durable(&provider(region_id), entry_id))
            .await
            .unwrap()
            .unwrap();
    }
    let response = append(&store, region_a, "a2").await.unwrap();
    assert_eq!(
        HashMap::from([(region_a, id(3, 1))]),
        response.last_entry_ids
    );
    let (object_seq, release) = next_parked_operation(&mut parked).await;
    assert_eq!(3, object_seq);

    // Every entry of region A up to id(2, 1) is durable, so the wait does
    // not depend on the parked create of object 3.
    timeout(WAIT, store.wait_durable(&provider(region_a), id(2, 1)))
        .await
        .unwrap()
        .unwrap();
    // A wait for id(3, 1) itself is answered only once object 3 is
    // indexed; the round trip orders the check after the actor handled it.
    let (response_tx, mut response_rx) = oneshot::channel();
    store
        .command_tx
        .send(Command::WaitDurable {
            region_id: region_a,
            entry_id: id(3, 1),
            response: response_tx,
        })
        .await
        .unwrap();
    round_trip_actor(&store).await;
    assert!(matches!(
        response_rx.try_recv(),
        Err(oneshot::error::TryRecvError::Empty)
    ));
    release.send(true).unwrap();
    timeout(WAIT, response_rx).await.unwrap().unwrap().unwrap();
}

#[tokio::test]
async fn test_store_enqueued_obsolete_never_passes_the_durable_id() {
    let _serialized = SERIALIZED.lock().await;
    let store = open(memory_store(), &enqueued(manual())).await;
    let region_id = region(1);
    append(&store, region_id, "a1").await.unwrap();
    append(&store, region_id, "a2").await.unwrap();

    store
        .obsolete(&provider(region_id), region_id, id(1, 2))
        .await
        .unwrap();
    assert_eq!(Some(0), watermark(&store, region_id));
    store.seal_open_batch().await.unwrap();
    assert_eq!(
        expected_entries(region_id, &[(id(1, 1), "a1"), (id(1, 2), "a2")]),
        read_entries(&store, region_id, 1).await
    );
    store
        .obsolete(&provider(region_id), region_id, id(1, 2))
        .await
        .unwrap();
    assert_eq!(Some(id(1, 2)), watermark(&store, region_id));
    assert!(read_entries(&store, region_id, 1).await.is_empty());
}

#[tokio::test]
async fn test_store_enqueued_backlog_bytes_stall_admission_until_an_upload_completes() {
    let _serialized = SERIALIZED.lock().await;
    let config = ObjectStoreWalConfig {
        max_unpersisted_bytes: ReadableSize(1),
        ..enqueued(manual())
    };
    let (store, _, mut parked, stalled, release) = stall_second_append(config).await;
    let region_id = region(1);
    // Two more appends queue behind the stalled one. The fourth is
    // submitted, and its ticket is complete once the submission returns.
    let third = spawn_append_batch(&store, vec![entry(&store, region_id, "a3")]);
    wait_until(|| store.append_tx.capacity() == APPEND_BUFFER - 1).await;
    let fourth = {
        let store = store.clone();
        tokio::spawn(async move {
            let entries = vec![entry(&store, region_id, "a4")];
            let ticket = store.submit_batch(entries).await?;
            ticket.now_or_never().expect("the ticket is complete")
        })
    };
    wait_until(|| store.append_tx.capacity() == APPEND_BUFFER - 2).await;
    assert!(!third.is_finished() && !fourth.is_finished());
    assert!(parked.try_recv().is_err());

    // The upload releases the second append, whose entry reaches the
    // threshold again; the stall seals it so that the next upload can
    // release the third, and so on.
    release.send(true).unwrap();
    let response = timeout(WAIT, stalled).await.unwrap().unwrap().unwrap();
    assert_eq!(
        HashMap::from([(region_id, id(2, 1))]),
        response.last_entry_ids
    );
    assert_eq!(vec![1], collected_object_seqs(&store).await);
    assert_eq!(id(1, 1), latest(&store, region_id));
    for (append, object_seq) in [(third, 2), (fourth, 3)] {
        let (parked_seq, release) = next_parked_operation(&mut parked).await;
        assert_eq!(object_seq, parked_seq);
        release.send(true).unwrap();
        let response = timeout(WAIT, append).await.unwrap().unwrap().unwrap();
        assert_eq!(
            HashMap::from([(region_id, id(object_seq + 1, 1))]),
            response.last_entry_ids
        );
    }
    assert_eq!(vec![1, 2, 3], collected_object_seqs(&store).await);
    assert_eq!(
        expected_entries(
            region_id,
            &[(id(1, 1), "a1"), (id(2, 1), "a2"), (id(3, 1), "a3")]
        ),
        read_entries(&store, region_id, 1).await
    );
}

#[tokio::test]
async fn test_store_enqueued_backlog_age_stalls_admission_until_an_upload_completes() {
    let _serialized = SERIALIZED.lock().await;
    let config = ObjectStoreWalConfig {
        max_unpersisted_age: Duration::from_millis(50),
        ..enqueued(manual())
    };
    let (store, _, _parked, stalled, release) = stall_second_append(config).await;
    let region_id = region(1);

    release.send(true).unwrap();
    let response = timeout(WAIT, stalled).await.unwrap().unwrap().unwrap();
    assert_eq!(
        HashMap::from([(region_id, id(2, 1))]),
        response.last_entry_ids
    );
    assert_eq!(vec![1], collected_object_seqs(&store).await);
    assert_eq!(
        expected_entries(region_id, &[(id(1, 1), "a1")]),
        read_entries(&store, region_id, 1).await
    );
}

#[tokio::test]
async fn test_store_enqueued_stop_fails_a_stalled_append_and_uploads_the_backlog() {
    let _serialized = SERIALIZED.lock().await;
    let config = ObjectStoreWalConfig {
        max_unpersisted_bytes: ReadableSize(1),
        ..enqueued(manual())
    };
    let (store, io, mut parked, stalled, release) = stall_second_append(config).await;
    // A submission queued behind the stalled append gets the refusal of
    // the stop in a completed ticket.
    let submitted = {
        let store = store.clone();
        tokio::spawn(async move {
            let entries = vec![entry(&store, region(1), "a3")];
            let ticket = store.submit_batch(entries).await.expect("submit");
            ticket.now_or_never()
        })
    };
    wait_until(|| store.append_tx.capacity() == APPEND_BUFFER - 1).await;

    let stop = {
        let store = store.clone();
        tokio::spawn(async move { store.stop().await })
    };
    assert_stopped(&timeout(WAIT, stalled).await.unwrap().unwrap().unwrap_err());
    let ticket = timeout(WAIT, submitted).await.unwrap().unwrap();
    assert_stopped(&ticket.expect("the ticket is complete").unwrap_err());
    release.send(true).unwrap();
    timeout(WAIT, stop).await.unwrap().unwrap().unwrap();
    // A stopped store refuses a submission before issuing a ticket.
    let entries = vec![entry(&store, region(1), "a4")];
    assert_stopped(&store.submit_batch(entries).await.err().unwrap());
    assert_eq!(vec![0, 1], object_seqs(io.as_ref()).await);
    assert!(parked.try_recv().is_err());
}

#[tokio::test]
async fn test_store_enqueued_repeats_a_create_that_failed_transiently() {
    let _serialized = SERIALIZED.lock().await;
    let (io, _) = RecordingIo::over(memory_store());
    let store = open_over(io.clone(), &enqueued(eager())).await;
    let region_id = region(1);

    // The create stores the object but reports a failure; the repeat
    // writes the same bytes under the same sequence.
    io.fail_after_next_put.store(true, Ordering::Relaxed);
    let response = append(&store, region_id, "a1").await.unwrap();
    assert_eq!(
        HashMap::from([(region_id, id(1, 1))]),
        response.last_entry_ids
    );
    timeout(WAIT, store.wait_durable(&provider(region_id), id(1, 1)))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(vec![1], collected_object_seqs(&store).await);
    assert_eq!(
        expected_entries(region_id, &[(id(1, 1), "a1")]),
        read_entries(&store, region_id, 1).await
    );

    // An object store with a retry layer reports a temporary error that
    // outlasted its retries as persistent; the create is repeated too,
    // and appends are still admitted meanwhile.
    let rejected = METRIC_OBJECT_STORE_WAL_REJECTED_APPENDS_TOTAL.get();
    io.fail_next_put_persistently();
    append(&store, region_id, "a2").await.unwrap();
    append(&store, region_id, "a3").await.unwrap();
    timeout(WAIT, store.wait_durable(&provider(region_id), id(3, 1)))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(vec![1, 2, 3], collected_object_seqs(&store).await);
    assert_eq!(
        rejected,
        METRIC_OBJECT_STORE_WAL_REJECTED_APPENDS_TOTAL.get()
    );
}

#[tokio::test]
async fn test_store_classifies_object_store_errors_by_kind() {
    let refusing = RefusingStore::new();
    let io = ObjectStoreIo::new(refusing.store.clone(), PREFIX).unwrap();
    let content = Bytes::from_static(b"wal");
    // Behind the retry layer every refusal is persistent, whatever its
    // kind, so only the kind tells what a repeat can settle: denied
    // access, a missing S3 bucket, or a write to a missing bucket of
    // another service cannot; an HTTP 400 or a 5xx that outlasted the
    // retries may pass.
    for (kind, requires) in [
        (ErrorKind::PermissionDenied, true),
        (ErrorKind::ConfigInvalid, true),
        (ErrorKind::NotFound, true),
        (ErrorKind::Unexpected, false),
    ] {
        refusing.refuse_writes(Some(kind));
        let error = io.put_if_absent(1, content.clone()).await.unwrap_err();
        assert!(
            matches!(&error, Error::WalObjectStore { operation: "write", error, .. }
                    if error.kind() == kind && error.is_persistent()),
            "unexpected error for {kind:?}: {error:?}"
        );
        assert_eq!(requires, requires_intervention(&error), "{kind:?}");
    }

    // The object exists, so the create is refused by its condition and
    // the read that reconciles it decides: denied access cannot pass, an
    // object that is gone is created by the repeat.
    refusing.refuse_writes(None);
    io.put_if_absent(1, content.clone()).await.unwrap();
    for (kind, requires) in [
        (ErrorKind::PermissionDenied, true),
        (ErrorKind::NotFound, false),
    ] {
        refusing.refuse_reads(Some(kind));
        let error = io
            .put_if_absent(1, Bytes::from_static(b"other"))
            .await
            .unwrap_err();
        assert!(
            matches!(&error, Error::WalObjectStore { operation: "read", error, .. }
                    if error.kind() == kind && error.is_persistent()),
            "unexpected error for {kind:?}: {error:?}"
        );
        assert_eq!(requires, requires_intervention(&error), "{kind:?}");
    }
    assert!(!requires_intervention(
        &WalObjectConflictSnafu {
            path: io.object_path(1)
        }
        .build()
    ));
}

/// Opens an `enqueued` store over a refusing object store, makes it
/// refuse writes with `kind` and appends one entry, whose create fails,
/// and waits until the store is failing.
async fn open_failing(kind: ErrorKind) -> (Arc<ObjectStoreLogStore>, RefusingStore) {
    let refusing = RefusingStore::new();
    let store = open(refusing.store.clone(), &enqueued(eager())).await;
    let region_id = region(1);
    refusing.refuse_writes(Some(kind));
    let response = append(&store, region_id, "a1").await.unwrap();
    assert_eq!(
        HashMap::from([(region_id, id(1, 1))]),
        response.last_entry_ids
    );
    wait_until(|| failing_stores() == 1).await;
    (store, refusing)
}

#[tokio::test]
async fn test_store_enqueued_failure_requiring_intervention_keeps_the_backlog() {
    let _serialized = SERIALIZED.lock().await;
    let region_id = region(1);
    // Denied access and a missing bucket, as S3 reports them.
    for kind in [ErrorKind::PermissionDenied, ErrorKind::ConfigInvalid] {
        let rejected = METRIC_OBJECT_STORE_WAL_REJECTED_APPENDS_TOTAL.get();
        let (store, refusing) = open_failing(kind).await;
        let admitted = *store.admitted_appends.borrow();

        // A later append is rejected at once and takes no entry id; the
        // acknowledged entry waits in the backlog and the store is not
        // poisoned.
        let error = append(&store, region_id, "a2").await.unwrap_err();
        assert_rejected(&error, kind);
        assert_eq!(admitted, *store.admitted_appends.borrow());
        assert_eq!(
            rejected + 1,
            METRIC_OBJECT_STORE_WAL_REJECTED_APPENDS_TOTAL.get()
        );
        let wait = {
            let store = store.clone();
            tokio::spawn(async move { store.wait_durable(&provider(region_id), id(1, 1)).await })
        };
        timeout(WAIT, store.wait_for_durability_waits(1))
            .await
            .unwrap()
            .unwrap();
        assert!(!wait.is_finished());
        assert!(terminal(&store.terminal_error).is_none());
        assert_eq!(0, latest(&store, region_id));
        assert_eq!(vec![0], object_seqs(store.io.as_ref()).await);

        // Once the object store accepts writes again, the backlog is
        // uploaded under its sequence and admission resumes.
        refusing.refuse_writes(None);
        timeout(WAIT, wait).await.unwrap().unwrap().unwrap();
        assert_eq!(0, failing_stores());
        assert_eq!(
            expected_entries(region_id, &[(id(1, 1), "a1")]),
            read_entries(&store, region_id, 1).await
        );
        let response = append(&store, region_id, "a3").await.unwrap();
        assert_eq!(
            HashMap::from([(region_id, id(2, 1))]),
            response.last_entry_ids
        );
        timeout(WAIT, store.wait_durable(&provider(region_id), id(2, 1)))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(vec![1, 2], collected_object_seqs(&store).await);
        store.stop().await.unwrap();
    }
}

#[tokio::test]
async fn test_store_enqueued_create_retries_back_off() {
    let _serialized = SERIALIZED.lock().await;
    let (store, refusing) = open_failing(ErrorKind::PermissionDenied).await;
    let refused = || refusing.refused_writes.lock().unwrap().clone();
    wait_until(|| refused().len() >= 5).await;

    // Each attempt starts at least the doubling delay after the previous
    // one started, so the 1.6 s from the first refusal hold at most five
    // attempts, where a repeat every 100 ms would make sixteen.
    let refused = refused();
    for (index, delay) in [100, 200, 400, 800].into_iter().enumerate() {
        let gap = refused[index + 1] - refused[index];
        assert!(
            gap >= Duration::from_millis(delay),
            "attempt {} started {gap:?} after the one before",
            index + 1
        );
    }
    let window = refused[0] + Duration::from_millis(1600);
    assert!(refused.iter().filter(|at| **at < window).count() <= 5);
    assert_eq!(1, failing_stores());

    refusing.refuse_writes(None);
    timeout(WAIT, store.wait_durable(&provider(region(1)), id(1, 1)))
        .await
        .unwrap()
        .unwrap();
    store.stop().await.unwrap();
}

#[tokio::test]
async fn test_store_enqueued_failing_store_attempts_the_lowest_batch_alone() {
    let _serialized = SERIALIZED.lock().await;
    let (store, io, mut parked) = open_parking_creates(memory_store(), &enqueued(eager())).await;
    let region_id = region(1);
    for append in spawn_appends(&store, region_id, 3).await {
        timeout(WAIT, append).await.unwrap().unwrap().unwrap();
    }
    let mut releases = parked_operations(&mut parked, 3).await;
    io.creates_refused.store(true, Ordering::SeqCst);
    for object_seq in [2, 1, 3] {
        releases.remove(&object_seq).unwrap().send(false).unwrap();
    }

    for _ in 0..2 {
        let (object_seq, release) = next_parked_operation(&mut parked).await;
        assert_eq!(1, object_seq);
        assert_eq!(1, io.in_flight.load(Ordering::SeqCst));
        release.send(false).unwrap();
        assert!(parked.try_recv().is_err());
    }

    // The attempt that succeeds ends the failing state: the other
    // batches are created together and everything is acknowledged in
    // order.
    let (object_seq, release) = next_parked_operation(&mut parked).await;
    assert_eq!(1, object_seq);
    release.send(true).unwrap();
    for release in parked_operations(&mut parked, 2).await.into_values() {
        release.send(true).unwrap();
    }
    timeout(WAIT, store.wait_durable(&provider(region_id), id(3, 1)))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(0, failing_stores());
    assert_eq!(vec![1, 2, 3], collected_object_seqs(&store).await);
    assert_eq!(
        expected_entries(
            region_id,
            &[(id(1, 1), "a1"), (id(2, 1), "a2"), (id(3, 1), "a3")]
        ),
        read_entries(&store, region_id, 1).await
    );
    store.stop().await.unwrap();
}

#[tokio::test]
async fn test_store_enqueued_rejects_the_appends_held_back_by_a_refused_backlog() {
    let _serialized = SERIALIZED.lock().await;
    let (store, io, mut parked) = open_parking_creates(memory_store(), &enqueued(eager())).await;
    let region_id = region(1);
    let stalled = METRIC_OBJECT_STORE_WAL_STALLED_APPENDS_TOTAL.get();
    let stalled_waits = METRIC_OBJECT_STORE_WAL_STALLED_APPEND_SECONDS.get_sample_count();
    let rejected = METRIC_OBJECT_STORE_WAL_REJECTED_APPENDS_TOTAL.get();

    // The sealed batches are full: the next append is held back and the
    // ones after it wait in their channel.
    for append in spawn_appends(&store, region_id, MAX_SEALED_BATCHES - 1).await {
        timeout(WAIT, append).await.unwrap().unwrap().unwrap();
    }
    let held = (0..3)
        .map(|index| {
            spawn_append_batch(&store, vec![entry(&store, region_id, &format!("h{index}"))])
        })
        .collect::<Vec<_>>();
    let mut releases = parked_operations(&mut parked, MAX_IN_FLIGHT_CREATES).await;
    wait_until(|| METRIC_OBJECT_STORE_WAL_STALLED_APPENDS_TOTAL.get() == stalled + 1).await;
    assert!(held.iter().all(|append| !append.is_finished()));

    // The object store denies access: every append waiting is rejected
    // instead of hanging, and so is a later one.
    io.creates_refused.store(true, Ordering::SeqCst);
    for release in releases.drain().map(|(_, release)| release) {
        release.send(false).unwrap();
    }
    for append in held {
        let error = timeout(WAIT, append).await.unwrap().unwrap().unwrap_err();
        assert_rejected(&error, ErrorKind::PermissionDenied);
    }
    assert_rejected(
        &append(&store, region_id, "a8").await.unwrap_err(),
        ErrorKind::PermissionDenied,
    );
    assert_eq!(
        rejected + 4,
        METRIC_OBJECT_STORE_WAL_REJECTED_APPENDS_TOTAL.get()
    );
    assert_eq!(
        stalled_waits + 1,
        METRIC_OBJECT_STORE_WAL_STALLED_APPEND_SECONDS.get_sample_count()
    );

    // Once a create succeeds the backlog drains and the next append
    // takes the sequence after it.
    io.creates_refused.store(false, Ordering::SeqCst);
    let (object_seq, release) = next_parked_operation(&mut parked).await;
    assert_eq!(1, object_seq);
    release.send(true).unwrap();
    for _ in 2..MAX_SEALED_BATCHES {
        next_parked_operation(&mut parked)
            .await
            .1
            .send(true)
            .unwrap();
    }
    let last = id(MAX_SEALED_BATCHES as u64 - 1, 1);
    timeout(WAIT, store.wait_durable(&provider(region_id), last))
        .await
        .unwrap()
        .unwrap();
    let appended = spawn_append_batch(&store, vec![entry(&store, region_id, "a9")]);
    next_parked_operation(&mut parked)
        .await
        .1
        .send(true)
        .unwrap();
    let response = timeout(WAIT, appended).await.unwrap().unwrap().unwrap();
    assert_eq!(
        HashMap::from([(region_id, id(MAX_SEALED_BATCHES as u64, 1))]),
        response.last_entry_ids
    );
    store.stop().await.unwrap();
}

#[tokio::test]
async fn test_store_enqueued_stop_uploads_a_refused_backlog_at_once() {
    let _serialized = SERIALIZED.lock().await;
    let (store, io, mut parked) = open_parking_creates(memory_store(), &enqueued(eager())).await;
    let region_id = region(1);
    for append in spawn_appends(&store, region_id, 3).await {
        timeout(WAIT, append).await.unwrap().unwrap().unwrap();
    }
    io.creates_refused.store(true, Ordering::SeqCst);
    for release in parked_operations(&mut parked, 3).await.into_values() {
        release.send(false).unwrap();
    }
    wait_until(|| failing_stores() == 1).await;

    // Stop does not wait for the next attempt of the failing store: it
    // starts the creates of the whole backlog together, which succeed
    // now.
    let stop = begin_spawned_stop(&store).await;
    let releases = parked_operations(&mut parked, 3).await;
    for object_seq in 1..=3 {
        assert!(releases.contains_key(&object_seq));
    }
    for release in releases.into_values() {
        release.send(true).unwrap();
    }
    timeout(WAIT, stop).await.unwrap().unwrap().unwrap();
    assert_eq!(0, failing_stores());
    assert_eq!(vec![0, 1, 2, 3], object_seqs(io.as_ref()).await);
    assert_eq!(id(3, 1), latest(&store, region_id));
}

#[tokio::test]
async fn test_store_enqueued_conflict_poisons() {
    let _serialized = SERIALIZED.lock().await;
    // A conflict of any epoch poisons the store without reading the
    // existing object, since the acknowledged entries cannot move to
    // another sequence.
    for foreign_epoch in [0, 2] {
        let object_store = memory_store();
        let (io, reads) = RecordingIo::over(object_store.clone());
        let store = open_over(io.clone(), &enqueued(eager())).await;
        let region_id = region(1);
        put_foreign(&object_store, 1, foreign_epoch).await;
        let assert_poisoned = |error: Error| {
            assert!(
                matches!(unwrap_shared(&error), Error::WalObjectConflict { .. }),
                "unexpected error: {error:?}"
            );
        };

        // The append was acknowledged; the failure surfaces afterwards.
        let second = entry(&store, region_id, "a2");
        append(&store, region_id, "a1").await.unwrap();
        let error = timeout(WAIT, store.wait_durable(&provider(region_id), id(1, 1)))
            .await
            .unwrap()
            .unwrap_err();
        assert_poisoned(error);
        assert_poisoned(store.append_batch(vec![second]).await.unwrap_err());
        assert!(store.latest_entry_id(&provider(region_id)).is_err());
        // The acknowledged entry was dropped, which stop reports.
        assert_poisoned(store.stop().await.unwrap_err());
        assert!(reads.lock().unwrap().is_empty());
    }
}

#[tokio::test]
async fn test_store_enqueued_stop_reports_a_backlog_lost_before_the_stop_command() {
    let _serialized = SERIALIZED.lock().await;
    let (store, io, mut parked) = open_parking_creates(memory_store(), &enqueued(manual())).await;
    let region_id = region(1);
    append(&store, region_id, "a1").await.unwrap();
    let seal = {
        let store = store.clone();
        tokio::spawn(async move { store.seal_open_batch().await })
    };
    let (object_seq, release) = next_parked_operation(&mut parked).await;
    assert_eq!(1, object_seq);

    // Stop began, but the actor has not received the stop command when
    // the create fails: the backlog is dropped and the failure is kept
    // for the stop that follows.
    store.begin_stop();
    release.send(false).unwrap();
    assert_stopped(&timeout(WAIT, seal).await.unwrap().unwrap().unwrap_err());
    // The lost entry cannot be certified as durable before the stop
    // command is handled; a durable id still is.
    let error = timeout(WAIT, store.wait_durable(&provider(region_id), id(1, 1)))
        .await
        .unwrap()
        .unwrap_err();
    assert!(
        matches!(unwrap_shared(&error), Error::WalObjectStore { .. }),
        "unexpected error: {error:?}"
    );
    timeout(WAIT, store.wait_durable(&provider(region_id), 0))
        .await
        .unwrap()
        .unwrap();
    let error = store.stop().await.unwrap_err();
    assert!(
        matches!(unwrap_shared(&error), Error::WalObjectStore { .. }),
        "unexpected error: {error:?}"
    );
    assert_eq!(vec![0], object_seqs(io.as_ref()).await);
    assert!(parked.try_recv().is_err());
}

#[tokio::test]
async fn test_store_enqueued_stop_uploads_the_backlog() {
    let _serialized = SERIALIZED.lock().await;
    let store = open(memory_store(), &enqueued(manual())).await;
    let region_id = region(1);
    append(&store, region_id, "a1").await.unwrap();
    append(&store, region_id, "a2").await.unwrap();
    assert_eq!(vec![0], object_seqs(store.io.as_ref()).await);

    store.stop().await.unwrap();
    assert_eq!(vec![0, 1], object_seqs(store.io.as_ref()).await);
    assert_eq!(id(1, 2), latest(&store, region_id));
    assert_eq!(
        expected_entries(region_id, &[(id(1, 1), "a1"), (id(1, 2), "a2")]),
        read_entries(&store, region_id, 1).await
    );

    // A backlog that cannot be uploaded is dropped and reported by stop,
    // whether the failure is temporary, persistent or permanent; none
    // poisons the store.
    for failure in ["temporary", "persistent", "permanent"] {
        let (io, _) = RecordingIo::over(memory_store());
        let store = open_over(io.clone(), &enqueued(manual())).await;
        append(&store, region_id, "a1").await.unwrap();
        match failure {
            "temporary" => store.fail_creates(),
            "persistent" => io.fail_next_put_persistently(),
            _ => io.fail_next_put_permanently(),
        }
        let error = store.stop().await.unwrap_err();
        assert!(
            matches!(unwrap_shared(&error), Error::WalObjectStore { .. }),
            "unexpected error: {error:?}"
        );
        assert_eq!(vec![0], object_seqs(io.as_ref()).await);
        assert!(terminal(&store.terminal_error).is_none());
        store.stop().await.unwrap();
    }
}

#[tokio::test]
async fn test_store_enqueued_issued_id_needs_no_floor_before_it_is_durable() {
    let _serialized = SERIALIZED.lock().await;
    let store = open(memory_store(), &enqueued(manual())).await;
    let region_id = region(1);
    append(&store, region_id, "a1").await.unwrap();

    // The open batch holds id(1, 1) under the next sequence. The id was
    // handed out, so it is accepted without a floor, with the watermark
    // capped to what is durable; an id the store never handed out under
    // that sequence is refused.
    store
        .obsolete(&provider(region_id), region_id, id(1, 1))
        .await
        .unwrap();
    assert_eq!(Some(0), watermark(&store, region_id));
    let error = store
        .obsolete(&provider(region_id), region_id, id(1, 2))
        .await
        .unwrap_err();
    assert!(
        matches!(
            error,
            Error::WalObjectSequenceUnsettled { object_seq: 1, .. }
        ),
        "unexpected error: {error:?}"
    );

    store.seal_open_batch().await.unwrap();
    assert_eq!(
        expected_entries(region_id, &[(id(1, 1), "a1")]),
        read_entries(&store, region_id, 0).await
    );
    store
        .obsolete(&provider(region_id), region_id, id(1, 1))
        .await
        .unwrap();
    assert!(read_entries(&store, region_id, 0).await.is_empty());
    let response = append(&store, region_id, "a2").await.unwrap();
    assert_eq!(
        HashMap::from([(region_id, id(2, 1))]),
        response.last_entry_ids
    );
}

#[tokio::test]
async fn test_store_enqueued_inherited_watermark_raises_the_floor() {
    let _serialized = SERIALIZED.lock().await;
    let object_store = memory_store();
    let store = open(object_store.clone(), &enqueued(manual())).await;
    let region_id = region(1);

    // The region has nothing durable here, so the recorded watermark
    // stays at zero, but its ids must still start above the watermark.
    store
        .obsolete(&provider(region_id), region_id, id(5, 1))
        .await
        .unwrap();
    assert_eq!(Some(0), watermark(&store, region_id));
    let response = append(&store, region_id, "r1").await.unwrap();
    assert_eq!(
        HashMap::from([(region_id, id(6, 1))]),
        response.last_entry_ids
    );
    store.seal_open_batch().await.unwrap();
    timeout(WAIT, store.wait_durable(&provider(region_id), id(6, 1)))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(id(6, 1), latest(&store, region_id));
    store.stop().await.unwrap();

    // Replay from the watermark sees the entry.
    let store = open(object_store, &enqueued(manual())).await;
    assert_eq!(
        expected_entries(region_id, &[(id(6, 1), "r1")]),
        read_entries(&store, region_id, id(5, 1) + 1).await
    );
}

#[tokio::test]
async fn test_store_durability_wait_pending_at_stop_fails_with_stopped() {
    let _serialized = SERIALIZED.lock().await;
    let store = open(memory_store(), &manual()).await;
    let region_id = region(1);
    let append = spawn_append_batch(&store, vec![entry(&store, region_id, "a1")]);
    store.wait_for_admitted_appends(1).await.unwrap();
    let wait = {
        let store = store.clone();
        tokio::spawn(async move { store.wait_durable(&provider(region_id), id(1, 1)).await })
    };
    for _ in 0..16 {
        tokio::task::yield_now().await;
    }
    assert!(!wait.is_finished());

    store.stop().await.unwrap();
    assert_stopped(&timeout(WAIT, append).await.unwrap().unwrap().unwrap_err());
    assert_stopped(&timeout(WAIT, wait).await.unwrap().unwrap().unwrap_err());
}
