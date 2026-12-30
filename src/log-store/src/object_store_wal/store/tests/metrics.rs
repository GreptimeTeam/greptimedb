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

async fn unpersisted_bytes(store: &ObjectStoreLogStore) -> i64 {
    inspect_actor(store, |actor| actor.unpersisted_bytes() as i64).await
}

fn queue_gauges() -> QueueGauges {
    QueueGauges {
        creates_in_flight: METRIC_OBJECT_STORE_WAL_CREATES_IN_FLIGHT.get(),
        sealed_batches: METRIC_OBJECT_STORE_WAL_SEALED_BATCHES.get(),
        unpersisted_bytes: METRIC_OBJECT_STORE_WAL_UNPERSISTED_BYTES.get(),
    }
}

fn queue_since(base: QueueGauges) -> QueueGauges {
    let current = queue_gauges();
    QueueGauges {
        creates_in_flight: current.creates_in_flight - base.creates_in_flight,
        sealed_batches: current.sealed_batches - base.sealed_batches,
        unpersisted_bytes: current.unpersisted_bytes - base.unpersisted_bytes,
    }
}

async fn wait_for_queue(base: QueueGauges, expected: QueueGauges) {
    wait_until(|| queue_since(base) == expected).await;
}

/// A writer whose close completes `delay` late, like a slow object store.
struct DelayedWriter {
    inner: oio::Writer,
    delay: Duration,
}

impl oio::Write for DelayedWriter {
    async fn write(&mut self, buffer: mock::Buffer) -> mock::Result<()> {
        oio::Write::write(&mut self.inner, buffer).await
    }

    async fn close(&mut self) -> mock::Result<mock::Metadata> {
        tokio::time::sleep(self.delay).await;
        oio::Write::close(&mut self.inner).await
    }

    async fn abort(&mut self) -> mock::Result<()> {
        oio::Write::abort(&mut self.inner).await
    }
}

/// A reader of an object that does not exist, answering `delay` late.
struct DelayedMissingReader(Duration);

impl oio::Read for DelayedMissingReader {
    async fn open(
        &self,
        _range: mock::BytesRange,
    ) -> mock::Result<(mock::RpRead, Box<dyn oio::ReadStreamDyn>)> {
        tokio::time::sleep(self.0).await;
        Err(mock::Error::new(ErrorKind::NotFound, "no such object"))
    }

    async fn read(&self, _range: mock::BytesRange) -> mock::Result<(mock::RpRead, mock::Buffer)> {
        tokio::time::sleep(self.0).await;
        Err(mock::Error::new(ErrorKind::NotFound, "no such object"))
    }
}

#[tokio::test]
async fn test_store_exports_its_metrics_while_idle() {
    const COUNTERS: [&str; 5] = [
        "greptime_logstore_object_store_wal_create_failures_total",
        "greptime_logstore_object_store_wal_create_conflicts_total",
        "greptime_logstore_object_store_wal_poisoned_total",
        "greptime_logstore_object_store_wal_rejected_appends_total",
        "greptime_logstore_object_store_wal_stalled_appends_total",
    ];
    fn counter(families: &[prometheus::proto::MetricFamily], name: &str) -> Option<f64> {
        families
            .iter()
            .find(|family| family.name() == name)
            .map(|family| family.get_metric()[0].get_counter().value())
    }
    let _serialized = SERIALIZED.lock().await;
    wait_until(|| LIVE_ACTORS.load(Ordering::SeqCst) == 0).await;
    // Counters keep what earlier tests in the same process counted.
    let before = prometheus::gather();

    // An open whose first listing fails stops before it creates, seals
    // or recovers anything, and every metric is exported already.
    let (failing, _) = RecordingIo::over(memory_store());
    failing.fail_next_list.store(true, Ordering::Relaxed);
    open_io(failing, &manual()).await.unwrap_err();
    let abandoned = prometheus::gather();
    // The published names, pinned apart from the declarations. Under
    // nextest each test runs in its own process, so no other test
    // registered them first.
    let mut expected = BTreeSet::from(COUNTERS);
    expected.extend([
        "greptime_logstore_object_store_wal_skipped_segments_total",
        "greptime_logstore_object_store_wal_missing_history_accepted_total",
        "greptime_logstore_object_store_wal_deleted_objects_total",
        "greptime_logstore_object_store_wal_failed_deletes_total",
        "greptime_logstore_object_store_wal_release_records_total",
        "greptime_logstore_object_store_wal_seal_to_durable_seconds",
        "greptime_logstore_object_store_wal_create_seconds",
        "greptime_logstore_object_store_wal_creates_in_flight",
        "greptime_logstore_object_store_wal_sealed_batches",
        "greptime_logstore_object_store_wal_pending_append_bytes",
        "greptime_logstore_object_store_wal_unpersisted_bytes",
        "greptime_logstore_object_store_wal_append_ack_seconds",
        "greptime_logstore_object_store_wal_object_bytes",
        "greptime_logstore_object_store_wal_object_entries",
        "greptime_logstore_object_store_wal_created_objects_total",
        "greptime_logstore_object_store_wal_indexed_objects",
        "greptime_logstore_object_store_wal_indexed_bytes",
        "greptime_logstore_object_store_wal_recovery_seconds",
        "greptime_logstore_object_store_wal_recovered_objects_total",
        "greptime_logstore_object_store_wal_read_seconds",
        "greptime_logstore_object_store_wal_stalled_append_seconds",
        "greptime_logstore_object_store_wal_io_permission_unavailable",
        "greptime_logstore_object_store_wal_failing",
        "greptime_logstore_object_store_wal_early_seal_allowed",
        "greptime_logstore_object_store_wal_early_seal_testing",
    ]);
    assert_eq!(OBJECT_STORE_WAL_METRIC_COUNT, expected.len());
    let exported: BTreeSet<_> = abandoned
        .iter()
        .map(|family| family.name())
        .filter(|name| name.starts_with("greptime_logstore_object_store_wal_"))
        .collect();
    assert_eq!(expected, exported);

    let store = open(memory_store(), &manual()).await;
    // The actor of a manual store handles nothing before the scrape, and
    // the scrape comes before the test reads the metrics itself.
    let families = prometheus::gather();
    for name in [
        "greptime_logstore_object_store_wal_creates_in_flight",
        "greptime_logstore_object_store_wal_sealed_batches",
        "greptime_logstore_object_store_wal_unpersisted_bytes",
        "greptime_logstore_object_store_wal_failing",
        "greptime_logstore_object_store_wal_early_seal_allowed",
        "greptime_logstore_object_store_wal_early_seal_testing",
    ] {
        let family = families
            .iter()
            .find(|family| family.name() == name)
            .unwrap_or_else(|| panic!("{name} is not exported"));
        assert_eq!(0.0, family.get_metric()[0].get_gauge().value(), "{name}");
    }
    // A healthy open counts no failure, conflict, poison, rejection or stall.
    for name in COUNTERS {
        assert_eq!(
            counter(&before, name).unwrap_or(0.0),
            counter(&families, name).unwrap(),
            "{name}"
        );
    }
    store.stop().await.unwrap();
}

#[tokio::test]
async fn test_store_times_each_issued_create_apart_from_its_wait() {
    const HOLD: Duration = Duration::from_millis(300);
    const DELAY: Duration = Duration::from_millis(100);
    let _serialized = SERIALIZED.lock().await;
    wait_until(|| LIVE_ACTORS.load(Ordering::SeqCst) == 0).await;
    // Successful writes take DELAY. While the switch is on, the object
    // store refuses writes at once, and the read that settles a refused
    // write takes DELAY.
    let refusing = Arc::new(AtomicBool::new(false));
    let refuses = refusing.clone();
    let refuses_reads = refusing.clone();
    let mock = MockLayerBuilder::default()
        .writer_factory(Arc::new(move |_, _, inner| -> oio::Writer {
            if refuses.load(Ordering::SeqCst) {
                Box::new(RefusedWriter(ErrorKind::Unexpected))
            } else {
                Box::new(DelayedWriter {
                    inner,
                    delay: DELAY,
                })
            }
        }))
        .reader_factory(Arc::new(move |_, _, inner| -> oio::Reader {
            if refuses_reads.load(Ordering::SeqCst) {
                Box::new(DelayedMissingReader(DELAY))
            } else {
                inner
            }
        }))
        .build()
        .unwrap();
    let base = queue_gauges();
    let timed = || METRIC_OBJECT_STORE_WAL_CREATE_SECONDS.get_sample_count();
    let before_open = timed();
    let store = open(memory_store().layer(mock), &eager()).await;
    // The open creates its epoch start object, timed once.
    let count = timed();
    assert_eq!(before_open + 1, count);
    let creates = METRIC_OBJECT_STORE_WAL_CREATE_SECONDS.get_sample_sum();
    let durable = METRIC_OBJECT_STORE_WAL_SEAL_TO_DURABLE_SECONDS.get_sample_sum();

    // Every slot holds a create parked before it is issued, and one more
    // batch waits for a slot.
    store.hold_creates();
    let batches = MAX_IN_FLIGHT_CREATES + 1;
    let appends = spawn_appends(&store, region(1), batches).await;
    timeout(WAIT, store.wait_for_parked_creates(MAX_IN_FLIGHT_CREATES))
        .await
        .unwrap()
        .unwrap();
    let slots = MAX_IN_FLIGHT_CREATES as i64;
    wait_for_queue(
        base,
        QueueGauges {
            creates_in_flight: slots,
            sealed_batches: slots + 1,
            unpersisted_bytes: 0,
        },
    )
    .await;
    tokio::time::sleep(HOLD).await;
    store.release_creates();
    for append in appends {
        timeout(WAIT, append).await.unwrap().unwrap().unwrap();
    }

    // Each create is timed once. Every batch waited at least HOLD before
    // its create was issued, and the last one also waited for a create
    // to free a slot; only seal-to-durable includes those waits.
    assert_eq!(count + batches as u64, timed());
    let creates = METRIC_OBJECT_STORE_WAL_CREATE_SECONDS.get_sample_sum() - creates;
    let durable = METRIC_OBJECT_STORE_WAL_SEAL_TO_DURABLE_SECONDS.get_sample_sum() - durable;
    assert!(
        creates >= batches as f64 * DELAY.as_secs_f64() - 0.001,
        "{creates}"
    );
    let waits = batches as f64 * HOLD.as_secs_f64() + DELAY.as_secs_f64();
    assert!(durable - creates >= waits - 0.001, "{durable} {creates}");

    // A create the object store refuses is timed once, its settling read
    // included.
    let creates = METRIC_OBJECT_STORE_WAL_CREATE_SECONDS.get_sample_sum();
    refusing.store(true, Ordering::SeqCst);
    append(&store, region(1), "refused").await.unwrap_err();
    assert_eq!(count + batches as u64 + 1, timed());
    let refused = METRIC_OBJECT_STORE_WAL_CREATE_SECONDS.get_sample_sum() - creates;
    assert!(refused >= DELAY.as_secs_f64() - 0.001, "{refused}");
    store.stop().await.unwrap();
}

#[tokio::test]
async fn test_store_queue_gauges_follow_the_pipeline() {
    let _serialized = SERIALIZED.lock().await;
    wait_until(|| LIVE_ACTORS.load(Ordering::SeqCst) == 0).await;
    let base = queue_gauges();
    let (store, _, mut parked) = open_parking_creates(memory_store(), &eager()).await;
    let region_id = region(1);
    let slots = MAX_IN_FLIGHT_CREATES as i64;

    // Every slot holds a parked create and two more batches wait for one.
    // The `durable` mode has no unpersisted backlog.
    let appends = spawn_appends(&store, region_id, MAX_IN_FLIGHT_CREATES + 2).await;
    let mut releases = parked_operations(&mut parked, MAX_IN_FLIGHT_CREATES).await;
    let full = QueueGauges {
        creates_in_flight: slots,
        sealed_batches: slots + 2,
        unpersisted_bytes: 0,
    };
    wait_for_queue(base, full).await;

    // Object 2 is durable, which frees its slot for the next batch, but it
    // is not indexed ahead of object 1.
    let first = MAX_IN_FLIGHT_CREATES as u64 + 1;
    releases.remove(&2).unwrap().send(true).unwrap();
    let (object_seq, release) = next_parked_operation(&mut parked).await;
    assert_eq!(first, object_seq);
    releases.insert(object_seq, release);
    wait_for_queue(base, full).await;

    // Every object but object 1 becomes durable, the last batch taking a
    // freed slot. Only object 1 holds a slot, and every batch still waits
    // for it to be indexed.
    let oldest = releases.remove(&1).unwrap();
    for release in releases.into_values() {
        release.send(true).unwrap();
    }
    let (object_seq, release) = next_parked_operation(&mut parked).await;
    assert_eq!(first + 1, object_seq);
    release.send(true).unwrap();
    wait_for_queue(
        base,
        QueueGauges {
            creates_in_flight: 1,
            sealed_batches: slots + 2,
            unpersisted_bytes: 0,
        },
    )
    .await;

    oldest.send(true).unwrap();
    for append in appends {
        timeout(WAIT, append).await.unwrap().unwrap().unwrap();
    }
    wait_for_queue(
        base,
        QueueGauges {
            creates_in_flight: 0,
            sealed_batches: 0,
            unpersisted_bytes: 0,
        },
    )
    .await;
    store.stop().await.unwrap();
}

#[tokio::test]
async fn test_store_enqueued_unpersisted_bytes_follow_the_backlog() {
    let _serialized = SERIALIZED.lock().await;
    wait_until(|| LIVE_ACTORS.load(Ordering::SeqCst) == 0).await;
    let base = queue_gauges();
    let store = open(memory_store(), &enqueued(manual())).await;
    let region_id = region(1);

    // The acknowledged entry waits in the open batch.
    let first = entry(&store, region_id, &"a1".repeat(10_000));
    let first_bytes = first.estimated_size() as i64;
    store.append_batch(vec![first]).await.unwrap();
    wait_for_queue(
        base,
        QueueGauges {
            creates_in_flight: 0,
            sealed_batches: 0,
            unpersisted_bytes: first_bytes,
        },
    )
    .await;

    // The create of its sealed batch fails and is repeated after a delay,
    // holding its slot meanwhile, while the next entry waits in the open
    // batch.
    let failures = METRIC_OBJECT_STORE_WAL_CREATE_FAILURES_TOTAL.get();
    store.fail_creates();
    let seal = {
        let store = store.clone();
        tokio::spawn(async move { store.seal_open_batch().await })
    };
    wait_until(|| METRIC_OBJECT_STORE_WAL_CREATE_FAILURES_TOTAL.get() >= failures + 2).await;
    let second = entry(&store, region_id, "a2");
    let second_bytes = second.estimated_size() as i64;
    store.append_batch(vec![second]).await.unwrap();
    // The actor published the state after the append before it handles
    // the next command.
    inspect_actor(&store, |_| ()).await;
    let backlog = queue_since(base);
    store.allow_creates();
    timeout(WAIT, seal).await.unwrap().unwrap().unwrap();
    // A sealed batch counts for the size of its entries before compression.
    let object = store.io.get(1).await.unwrap();
    assert!((object.len() as i64) < first_bytes / 2);
    assert_eq!(
        QueueGauges {
            creates_in_flight: 1,
            sealed_batches: 1,
            unpersisted_bytes: first_bytes + second_bytes
        },
        backlog
    );

    // Once both are persisted the backlog is empty.
    store.seal_open_batch().await.unwrap();
    wait_for_queue(
        base,
        QueueGauges {
            creates_in_flight: 0,
            sealed_batches: 0,
            unpersisted_bytes: 0,
        },
    )
    .await;
    store.stop().await.unwrap();
}

#[tokio::test]
async fn test_store_queue_gauges_are_given_back_on_drop() {
    let _serialized = SERIALIZED.lock().await;
    wait_until(|| LIVE_ACTORS.load(Ordering::SeqCst) == 0).await;
    let initial = queue_gauges();
    // Another store keeps a batch parked throughout, so the dropped store
    // has to move the gauges by its own contribution.
    let (other, _, mut other_parked) =
        open_parking_creates(memory_store(), &enqueued(eager())).await;
    append(&other, region(1), "other").await.unwrap();
    let other_release = next_parked_operation(&mut other_parked).await.1;
    let other_backlog = unpersisted_bytes(&other).await;
    wait_for_queue(
        initial,
        QueueGauges {
            creates_in_flight: 1,
            sealed_batches: 1,
            unpersisted_bytes: other_backlog,
        },
    )
    .await;

    // Two batches are sealed, each with its create parked.
    let base = queue_gauges();
    let (store, _, mut parked) = open_parking_creates(memory_store(), &enqueued(eager())).await;
    append(&store, region(1), "a1").await.unwrap();
    append(&store, region(1), "a2").await.unwrap();
    let _releases = parked_operations(&mut parked, 2).await;
    let backlog = unpersisted_bytes(&store).await;
    assert!(backlog > 0);
    wait_for_queue(
        base,
        QueueGauges {
            creates_in_flight: 2,
            sealed_batches: 2,
            unpersisted_bytes: backlog,
        },
    )
    .await;

    // Its actor exits with the creates still parked and gives the
    // contribution back.
    drop(store);
    wait_until(|| LIVE_ACTORS.load(Ordering::SeqCst) == 1).await;
    assert_eq!(base, queue_gauges());

    other_release.send(true).unwrap();
    other.stop().await.unwrap();
    wait_until(|| LIVE_ACTORS.load(Ordering::SeqCst) == 0).await;
    assert_eq!(initial, queue_gauges());
}
