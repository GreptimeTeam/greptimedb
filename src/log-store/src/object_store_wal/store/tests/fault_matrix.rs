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

use object_store::layers::mock::MockLayerBuilder;
use prometheus::Histogram;

use super::*;

fn spawn_release(
    store: &Arc<ObjectStoreLogStore>,
    region_id: RegionId,
) -> tokio::task::JoinHandle<Result<()>> {
    let store = store.clone();
    tokio::spawn(async move { store.release_region(&provider(region_id), region_id).await })
}

/// A row of the *Failure matrix*, named by its *Situation* cell.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Row {
    /// create succeeds, or identical retry
    Created,
    /// transient I/O error, `durable` mode
    TransientDurable,
    /// an object of an earlier epoch holds the sequence, `durable` mode
    EarlierEpochDurable,
    /// transient I/O error, `enqueued` mode
    TransientEnqueued,
    /// I/O error that requires intervention, `enqueued` mode
    InterventionEnqueued,
    /// any I/O error, `enqueued` mode after `stop` began
    ErrorEnqueuedAfterStop,
    /// an object of the same or a later epoch holds the sequence, or
    /// any conflicting object in the `enqueued` mode
    Conflict,
    /// encoding or catalog error
    CatalogError,
    /// create succeeds at the last representable sequence
    LastSequence,
    /// the start object meets an object of an earlier epoch
    StartMovesPast,
    /// the start object meets an object of the same or a later epoch,
    /// or its create has an unknown outcome
    StartFails,
}

/// Every row of the matrix, in the order the RFC lists them.
const ROWS: [Row; 11] = [
    Row::Created,
    Row::TransientDurable,
    Row::EarlierEpochDurable,
    Row::TransientEnqueued,
    Row::InterventionEnqueued,
    Row::ErrorEnqueuedAfterStop,
    Row::Conflict,
    Row::CatalogError,
    Row::LastSequence,
    Row::StartMovesPast,
    Row::StartFails,
];

/// One failure of the object store access and the row it exercises,
/// when the failure is an outcome of a conditional create.
struct Case {
    fault: &'static str,
    row: Option<Row>,
    run: fn() -> BoxFuture<'static, ()>,
}

/// Declares [`Counters`] from one sampling expression per field.
macro_rules! counters {
        ($($(#[$doc:meta])* $field:ident: $sample:expr,)*) => {
            /// The metrics the cases assert on, sampled around a case.
            #[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
            struct Counters {
                $($(#[$doc])* $field: u64,)*
            }

            impl Counters {
                fn sample() -> Self {
                    Self { $($field: $sample,)* }
                }

                /// The metrics recorded since `before`.
                fn since(before: Self) -> Self {
                    let now = Self::sample();
                    Self { $($field: now.$field - before.$field,)* }
                }
            }
        };
    }

counters! {
    created_objects: METRIC_OBJECT_STORE_WAL_CREATED_OBJECTS_TOTAL.get(),
    /// Samples of the seal-to-durable histogram.
    seal_to_durable: METRIC_OBJECT_STORE_WAL_SEAL_TO_DURABLE_SECONDS.get_sample_count(),
    create_failures: METRIC_OBJECT_STORE_WAL_CREATE_FAILURES_TOTAL.get(),
    create_conflicts: METRIC_OBJECT_STORE_WAL_CREATE_CONFLICTS_TOTAL.get(),
    poisoned: METRIC_OBJECT_STORE_WAL_POISONED_TOTAL.get(),
    /// Samples of the object size and entry histograms, one per sealed
    /// batch that was encoded.
    sealed_objects: sealed_objects(),
    /// The sums of those two histograms.
    object_bytes: sum_of(&METRIC_OBJECT_STORE_WAL_OBJECT_BYTES),
    object_entries: sum_of(&METRIC_OBJECT_STORE_WAL_OBJECT_ENTRIES),
    /// Samples of the `durable` acknowledgement histogram.
    acknowledged_appends: METRIC_OBJECT_STORE_WAL_APPEND_ACK_SECONDS.get_sample_count(),
    /// Objects recovery read footers from, and recoveries timed.
    recovered_objects: METRIC_OBJECT_STORE_WAL_RECOVERED_OBJECTS_TOTAL.get(),
    recoveries: METRIC_OBJECT_STORE_WAL_RECOVERY_SECONDS.get_sample_count(),
    /// Read streams driven to their end.
    reads: METRIC_OBJECT_STORE_WAL_READ_SECONDS.get_sample_count(),
    deleted_objects: METRIC_OBJECT_STORE_WAL_DELETED_OBJECTS_TOTAL.get(),
    failed_deletes: METRIC_OBJECT_STORE_WAL_FAILED_DELETES_TOTAL.get(),
    release_records: METRIC_OBJECT_STORE_WAL_RELEASE_RECORDS_TOTAL.get(),
    /// No read of the matrix meets a corrupted segment.
    skipped_segments: METRIC_OBJECT_STORE_WAL_SKIPPED_SEGMENTS_TOTAL.get(),
    stalled_appends: METRIC_OBJECT_STORE_WAL_STALLED_APPENDS_TOTAL.get(),
    stalled_waits: METRIC_OBJECT_STORE_WAL_STALLED_APPEND_SECONDS.get_sample_count(),
    rejected_appends: METRIC_OBJECT_STORE_WAL_REJECTED_APPENDS_TOTAL.get(),
}

/// Samples of the two object shape histograms, which a sealed batch
/// feeds together; a batch that fed only one of them fails the case.
fn sealed_objects() -> u64 {
    let bytes = METRIC_OBJECT_STORE_WAL_OBJECT_BYTES.get_sample_count();
    let entries = METRIC_OBJECT_STORE_WAL_OBJECT_ENTRIES.get_sample_count();
    assert_eq!(
        bytes, entries,
        "an object was sized but its entries were not counted"
    );
    bytes
}

/// What a histogram of whole numbers has recorded so far. The sums
/// are exact at these magnitudes, so a case states them as counts.
fn sum_of(histogram: &Histogram) -> u64 {
    let sum = histogram.get_sample_sum();
    assert_eq!(
        sum,
        sum.round(),
        "a histogram of whole numbers recorded {sum}"
    );
    sum as u64
}

fn version_2(header: Header) -> Header {
    Header {
        version: FormatVersion::V2,
        ..header
    }
}

/// The length of the object a batch of `entries` encodes into; the
/// header and the entry ids have a fixed width, so any will do.
fn object_bytes_of(entries: &[(RegionId, &str)]) -> u64 {
    let mut positions = HashMap::new();
    let records = entries
        .iter()
        .map(|(region_id, data)| {
            let position = positions.entry(*region_id).or_insert(0);
            *position += 1;
            Record {
                region_id: *region_id,
                entry_id: id(1, *position),
                payload: Bytes::from(data.as_bytes().to_vec()),
            }
        })
        .collect::<Vec<_>>();
    encode_object(version_2(chain_header(1, 1, None)), &records)
        .unwrap()
        .bytes
        .len() as u64
}

/// The length of the object of one two-byte entry, which most cases seal.
fn one_entry_object() -> u64 {
    object_bytes_of(&[(region(1), "a1")])
}

/// The length of the objects of `count` appends of [`spawn_appends`].
fn appended_object_bytes(count: u64) -> u64 {
    (1..=count)
        .map(|index| object_bytes_of(&[(region(1), &format!("a{index}"))]))
        .sum()
}

/// The length of an object that holds one release record alone.
fn release_object() -> u64 {
    let releases = BTreeMap::from([(region(1), 0)]);
    encode_batch(version_2(chain_header(1, 1, None)), Vec::new(), &releases)
        .unwrap()
        .bytes
        .len() as u64
}

/// The sum and the count of a timing histogram before a forced wait.
fn timer_before(histogram: &Histogram) -> (f64, u64) {
    (histogram.get_sample_sum(), histogram.get_sample_count())
}

/// One sample of a timing histogram, the wait the case forced on it,
/// and what the case itself took around that wait.
#[derive(Debug, Clone, Copy)]
struct Timed {
    recorded: f64,
    /// The forced wait as measured, which may be far longer than asked.
    held: Duration,
    elapsed: Duration,
}

impl Timed {
    fn since(histogram: &Histogram, before: (f64, u64), held: Duration, elapsed: Duration) -> Self {
        assert_eq!(
            before.1 + 1,
            histogram.get_sample_count(),
            "expected the timer to take exactly one sample"
        );
        Self {
            recorded: histogram.get_sample_sum() - before.0,
            held,
            elapsed,
        }
    }

    /// Asserts two observations of one timer: each lies between its own
    /// wait and its case's elapsed time, and the long wait outlasted the
    /// whole short observation, so a timer that records a constant
    /// fails one of them however slow the machine is.
    fn assert_pair(name: &str, short: Self, long: Self) {
        assert!(
            long.held > short.elapsed,
            "the {name} timer was observed around a long wait of {:?} that did not outlast the short observation's {:?}",
            long.held,
            short.elapsed
        );
        for observed in [short, long] {
            assert!(
                observed.recorded >= observed.held.as_secs_f64()
                    && observed.recorded <= observed.elapsed.as_secs_f64(),
                "the {name} timer recorded {}s around a wait of {:?}, expected at most {:?}",
                observed.recorded,
                observed.held,
                observed.elapsed
            );
        }
    }
}

fn indexed_gauges() -> (i64, i64) {
    (
        METRIC_OBJECT_STORE_WAL_INDEXED_OBJECTS.get(),
        METRIC_OBJECT_STORE_WAL_INDEXED_BYTES.get(),
    )
}

/// Asserts that both indexed gauges hold exactly the objects `indexed`,
/// with their sizes as listed. Objects a failed create left behind are
/// listed but not counted.
async fn assert_indexed(io: &dyn WalObjectIo, indexed: &[u64]) {
    let bytes = io
        .list()
        .await
        .unwrap()
        .into_iter()
        .filter(|object| indexed.contains(&object.object_seq))
        .map(|object| object.size)
        .sum::<u64>();
    assert_eq!(
        (indexed.len() as i64, bytes as i64),
        indexed_gauges(),
        "expected the gauges to hold the objects {indexed:?}"
    );
}

/// Asserts every append failed with an error `recognise` accepts.
async fn assert_appends_failed(
    appends: Vec<tokio::task::JoinHandle<Result<AppendBatchResponse>>>,
    recognise: impl Fn(&Error) -> bool,
) {
    for append in appends {
        let error = timeout(WAIT, append).await.unwrap().unwrap().unwrap_err();
        assert!(
            recognise(unwrap_shared(&error)),
            "unexpected error: {error:?}"
        );
    }
}

/// Asserts that a read of the poisoned store fails with the terminal error.
async fn assert_read_is_terminal(store: &ObjectStoreLogStore, region_id: RegionId) {
    let error = store
        .read(&provider(region_id), 1)
        .await
        .err()
        .expect("a read of a poisoned store must fail");
    let terminal = terminal(&store.terminal_error).expect("the store is not poisoned");
    assert!(
        matches!(&error, Error::ObjectStoreWal { source, .. } if Arc::ptr_eq(source, &terminal)),
        "unexpected error: {error:?}"
    );
}

#[tokio::test]
async fn test_store_fault_matrix() {
    let _serialized = SERIALIZED.lock().await;
    wait_until(|| LIVE_ACTORS.load(Ordering::SeqCst) == 0).await;
    let cases = [
        Case {
            fault: "a create that succeeds",
            row: Some(Row::Created),
            run: || Box::pin(create_succeeds()),
        },
        Case {
            fault: "a create that finds an object with identical content",
            row: Some(Row::Created),
            run: || Box::pin(create_finds_an_identical_object()),
        },
        Case {
            fault: "a create whose response is lost",
            row: Some(Row::Created),
            run: || Box::pin(create_response_is_lost()),
        },
        Case {
            fault: "a create that fails transiently with later objects created and in flight, `durable` mode",
            row: Some(Row::TransientDurable),
            run: || Box::pin(create_fails_transiently_durable()),
        },
        Case {
            fault: "a create that fails transiently, `enqueued` mode",
            row: Some(Row::TransientEnqueued),
            run: || Box::pin(create_fails_transiently_enqueued()),
        },
        Case {
            fault: "creates the object store refuses with an error that requires intervention, `enqueued` mode",
            row: Some(Row::InterventionEnqueued),
            run: || Box::pin(creates_refused_enqueued()),
        },
        Case {
            fault: "a create that fails transiently after `stop` began, `enqueued` mode",
            row: Some(Row::ErrorEnqueuedAfterStop),
            run: || Box::pin(create_fails_transiently_after_stop_began()),
        },
        Case {
            fault: "a stop while the object store refuses the backlog, `enqueued` mode",
            row: Some(Row::ErrorEnqueuedAfterStop),
            run: || Box::pin(stop_while_the_backlog_is_refused()),
        },
        Case {
            fault: "a create that finds an object of an earlier epoch, `durable` mode",
            row: Some(Row::EarlierEpochDurable),
            run: || Box::pin(create_finds_an_earlier_epoch()),
        },
        Case {
            fault: "a create that finds an object of an earlier epoch, `enqueued` mode",
            row: Some(Row::Conflict),
            run: || Box::pin(create_finds_an_earlier_epoch_enqueued()),
        },
        Case {
            fault: "a create that finds an object of the same or a later epoch",
            row: Some(Row::Conflict),
            run: || Box::pin(create_finds_another_writer()),
        },
        Case {
            fault: "a create that finds an object whose header cannot be read",
            row: Some(Row::Conflict),
            run: || Box::pin(create_finds_an_unreadable_object()),
        },
        Case {
            fault: "a create that completes after a conflict poisoned the store",
            row: Some(Row::Conflict),
            run: || Box::pin(create_completes_after_the_store_was_poisoned()),
        },
        Case {
            fault: "a created object the catalog rejects",
            row: Some(Row::CatalogError),
            run: || Box::pin(catalog_rejects_the_created_object()),
        },
        Case {
            fault: "a create at the last representable object sequence",
            row: Some(Row::LastSequence),
            run: || Box::pin(create_takes_the_last_object_sequence()),
        },
        Case {
            fault: "a release whose create succeeds",
            row: Some(Row::Created),
            run: || Box::pin(release_create_succeeds()),
        },
        Case {
            fault: "a release whose create fails transiently, `durable` mode",
            row: Some(Row::TransientDurable),
            run: || Box::pin(release_create_fails_transiently_durable()),
        },
        Case {
            fault: "a release whose create fails transiently, `enqueued` mode",
            row: Some(Row::TransientEnqueued),
            run: || Box::pin(release_create_fails_transiently_enqueued()),
        },
        Case {
            fault: "a release whose create the object store refuses with an error that requires intervention, `enqueued` mode",
            row: Some(Row::InterventionEnqueued),
            run: || Box::pin(release_create_refused_enqueued()),
        },
        Case {
            fault: "a release while the object store refuses the backlog, `enqueued` mode",
            row: None,
            run: || Box::pin(release_while_the_backlog_is_refused()),
        },
        Case {
            fault: "a release whose create finds an object of the same or a later epoch",
            row: Some(Row::Conflict),
            run: || Box::pin(release_create_finds_another_writer()),
        },
        Case {
            fault: "a start object that meets an object of an earlier epoch",
            row: Some(Row::StartMovesPast),
            run: || Box::pin(start_object_meets_an_earlier_epoch()),
        },
        Case {
            fault: "a start object that meets an object of the same or a later epoch",
            row: Some(Row::StartFails),
            run: || Box::pin(start_object_meets_another_writer()),
        },
        Case {
            fault: "a start object that meets an object with identical content",
            row: Some(Row::StartFails),
            run: || Box::pin(start_object_meets_an_identical_object()),
        },
        Case {
            fault: "a start object whose create has an unknown outcome",
            row: Some(Row::StartFails),
            run: || Box::pin(start_object_create_has_an_unknown_outcome()),
        },
        Case {
            fault: "a listing that fails at recovery",
            row: None,
            run: || Box::pin(listing_fails_at_recovery()),
        },
        Case {
            fault: "a trailer fetch that fails at recovery",
            row: None,
            run: || Box::pin(trailer_fetch_fails_at_recovery()),
        },
        Case {
            fault: "a footer fetch that fails at recovery",
            row: None,
            run: || Box::pin(footer_fetch_fails_at_recovery()),
        },
        Case {
            fault: "a recovery the catalog rejects after every footer was read",
            row: None,
            run: || Box::pin(catalog_rejects_the_recovery()),
        },
        Case {
            fault: "an object gone by the time recovery fetches it",
            row: None,
            run: || Box::pin(object_vanishes_before_its_fetch()),
        },
        Case {
            fault: "a segment fetch that fails at a read",
            row: None,
            run: || Box::pin(segment_fetch_fails_at_a_read()),
        },
        Case {
            fault: "a delete that fails at a collection",
            row: None,
            run: || Box::pin(delete_fails_at_a_collection()),
        },
        Case {
            fault: "a stop with a delete in flight",
            row: None,
            run: || Box::pin(stop_waits_for_a_delete_in_flight()),
        },
        Case {
            fault: "an append past the entry id range of its region",
            row: None,
            run: || Box::pin(region_exhausts_its_entry_ids()),
        },
        Case {
            fault: "creates that succeed after `stop` began, `durable` mode",
            row: None,
            run: || Box::pin(creates_succeed_after_stop_began()),
        },
        Case {
            fault: "a create that fails transiently after `stop` began, `durable` mode",
            row: None,
            run: || Box::pin(create_fails_transiently_after_stop_began_durable()),
        },
        Case {
            fault: "a create that conflicts after `stop` began",
            row: None,
            run: || Box::pin(create_conflicts_after_stop_began()),
        },
        Case {
            fault: "an append held back by full sealed batches, `durable` mode",
            row: None,
            run: || Box::pin(append_held_back_by_full_sealed_batches()),
        },
        Case {
            fault: "a stalled append released by admission, then one released by a stop",
            row: None,
            run: || Box::pin(stalled_appends_released_by_admission_and_by_a_stop()),
        },
        Case {
            fault: "a stalled append released by a terminal error",
            row: None,
            run: || Box::pin(stalled_append_released_by_a_terminal_error()),
        },
        Case {
            fault: "a stalled append released by the teardown of the actor",
            row: None,
            run: || Box::pin(stalled_append_released_by_the_teardown()),
        },
        Case {
            fault: "an object store that answers slowly",
            row: None,
            run: || Box::pin(object_store_answers_slowly()),
        },
    ];

    common_telemetry::init_default_ut_logging();
    for case in &cases {
        common_telemetry::info!("Fault matrix case: {}", case.fault);
        (case.run)().await;
    }
    for row in ROWS {
        assert!(
            cases.iter().any(|case| case.row == Some(row)),
            "no case covers the failure matrix row {row:?}"
        );
    }
}

/// The batches are acknowledged in order and the sequence advances.
/// Each create is held, the second past the whole first observation,
/// so both write path timers are observed around disjoint waits.
async fn create_succeeds() {
    let (store, io, mut parked) = open_parking_creates(memory_store(), &eager()).await;
    let before = Counters::sample();
    let (region_id, other) = (region(1), region(2));
    let mut seals = Vec::new();
    let mut acknowledgements = Vec::new();
    let mut hold = Duration::from_millis(20);
    // The second batch holds entries of two regions, so entries and
    // objects differ.
    for batch in [
        vec![(region_id, "a1")],
        vec![(region_id, "a2"), (region_id, "a3"), (other, "b1")],
    ] {
        let seal = timer_before(&METRIC_OBJECT_STORE_WAL_SEAL_TO_DURABLE_SECONDS);
        let acknowledgement = timer_before(&METRIC_OBJECT_STORE_WAL_APPEND_ACK_SECONDS);
        let started_at = Instant::now();
        let entries = batch
            .iter()
            .map(|(region_id, data)| entry(&store, *region_id, data))
            .collect();
        let appended = spawn_append_batch(&store, entries);
        let (_, release) = next_parked_operation(&mut parked).await;
        let parked_at = Instant::now();
        tokio::time::sleep(hold).await;
        let held = parked_at.elapsed();
        release.send(true).unwrap();
        timeout(WAIT, appended).await.unwrap().unwrap().unwrap();
        let elapsed = started_at.elapsed();
        let timed = |timer, before| Timed::since(timer, before, held, elapsed);
        seals.push(timed(
            &METRIC_OBJECT_STORE_WAL_SEAL_TO_DURABLE_SECONDS,
            seal,
        ));
        acknowledgements.push(timed(
            &METRIC_OBJECT_STORE_WAL_APPEND_ACK_SECONDS,
            acknowledgement,
        ));
        hold = elapsed + Duration::from_millis(20);
    }
    Timed::assert_pair("seal to durable", seals[0], seals[1]);
    Timed::assert_pair(
        "append acknowledgement",
        acknowledgements[0],
        acknowledgements[1],
    );

    // Object 1 carries the boundary past the start object.
    assert_eq!(vec![1, 2], collected_object_seqs(&store).await);
    assert_eq!(
        expected_entries(
            region_id,
            &[(id(1, 1), "a1"), (id(2, 1), "a2"), (id(2, 2), "a3")]
        ),
        read_entries(&store, region_id, 1).await
    );
    assert_indexed(io.as_ref(), &[1, 2]).await;
    assert_eq!(
        Counters {
            created_objects: 2,
            seal_to_durable: 2,
            sealed_objects: 2,
            object_bytes: one_entry_object()
                + object_bytes_of(&[(region_id, "a2"), (region_id, "a3"), (other, "b1")]),
            object_entries: 4,
            acknowledged_appends: 2,
            reads: 1,
            deleted_objects: 1,
            ..Counters::default()
        },
        Counters::since(before)
    );
    store.stop().await.unwrap();
}

/// A release seals an object of its own and returns once it is
/// indexed, in both modes.
async fn release_create_succeeds() {
    for config in [eager(), enqueued(eager())] {
        let (store, io, mut parked) = open_parking_creates(memory_store(), &config).await;
        let before = Counters::sample();
        let region_id = region(1);
        let released = spawn_release(&store, region_id);
        let (object_seq, create) = next_parked_operation(&mut parked).await;
        assert_eq!(1, object_seq);
        assert!(!released.is_finished());
        assert_indexed(io.as_ref(), &[0]).await;
        create.send(true).unwrap();
        timeout(WAIT, released).await.unwrap().unwrap().unwrap();
        // Object 1 carries the boundary past the start object.
        assert_eq!(vec![1], collected_object_seqs(&store).await);
        assert_eq!(
            vec![release(region_id, 0)],
            releases_of(io.as_ref(), 1).await
        );
        assert!(read_entries(&store, region_id, 1).await.is_empty());
        assert_indexed(io.as_ref(), &[1]).await;
        assert_eq!(
            Counters {
                created_objects: 1,
                seal_to_durable: 1,
                sealed_objects: 1,
                object_bytes: release_object(),
                reads: 1,
                deleted_objects: 1,
                release_records: 1,
                ..Counters::default()
            },
            Counters::since(before)
        );
        store.stop().await.unwrap();
    }
}

/// The release fails with the create, its sequence is not reused, and
/// the release of the region again lands in the next object.
async fn release_create_fails_transiently_durable() {
    let (store, io, mut parked) = open_parking_creates(memory_store(), &eager()).await;
    let before = Counters::sample();
    let region_id = region(1);
    let released = spawn_release(&store, region_id);
    let (object_seq, create) = next_parked_operation(&mut parked).await;
    assert_eq!(1, object_seq);
    create.send(false).unwrap();
    let error = timeout(WAIT, released).await.unwrap().unwrap().unwrap_err();
    assert!(
        matches!(unwrap_shared(&error), Error::WalObjectStore { .. }),
        "unexpected error: {error:?}"
    );
    assert!(terminal(&store.terminal_error).is_none());
    assert_eq!(vec![0], object_seqs(io.as_ref()).await);
    assert_indexed(io.as_ref(), &[0]).await;
    assert_eq!(
        Counters {
            create_failures: 1,
            sealed_objects: 1,
            object_bytes: release_object(),
            ..Counters::default()
        },
        Counters::since(before)
    );

    let released = spawn_release(&store, region_id);
    let (object_seq, create) = next_parked_operation(&mut parked).await;
    assert_eq!(2, object_seq);
    create.send(true).unwrap();
    timeout(WAIT, released).await.unwrap().unwrap().unwrap();
    assert_eq!(vec![2], collected_object_seqs(&store).await);
    assert_indexed(io.as_ref(), &[2]).await;
    assert_eq!(
        Counters {
            created_objects: 1,
            seal_to_durable: 1,
            create_failures: 1,
            sealed_objects: 2,
            object_bytes: 2 * release_object(),
            deleted_objects: 1,
            release_records: 1,
            ..Counters::default()
        },
        Counters::since(before)
    );
    store.stop().await.unwrap();
}

/// The store repeats the create, and the release waits for the repeat.
async fn release_create_fails_transiently_enqueued() {
    let (store, io, mut parked) = open_parking_creates(memory_store(), &enqueued(eager())).await;
    let before = Counters::sample();
    let region_id = region(1);
    let released = spawn_release(&store, region_id);
    let (object_seq, create) = next_parked_operation(&mut parked).await;
    assert_eq!(1, object_seq);
    create.send(false).unwrap();
    let (object_seq, repeat) = next_parked_operation(&mut parked).await;
    assert_eq!(1, object_seq);
    assert!(!released.is_finished());
    assert_eq!(0, failing_stores());
    assert_eq!(vec![0], object_seqs(io.as_ref()).await);
    assert_indexed(io.as_ref(), &[0]).await;
    assert_eq!(
        Counters {
            create_failures: 1,
            sealed_objects: 1,
            object_bytes: release_object(),
            ..Counters::default()
        },
        Counters::since(before)
    );

    repeat.send(true).unwrap();
    timeout(WAIT, released).await.unwrap().unwrap().unwrap();
    assert_eq!(vec![1], collected_object_seqs(&store).await);
    assert_indexed(io.as_ref(), &[1]).await;
    assert_eq!(
        Counters {
            created_objects: 1,
            seal_to_durable: 1,
            create_failures: 1,
            sealed_objects: 1,
            object_bytes: release_object(),
            deleted_objects: 1,
            release_records: 1,
            ..Counters::default()
        },
        Counters::since(before)
    );
    store.stop().await.unwrap();
}

/// The object store denies access to the object of a release: the
/// store becomes failing and the release fails at once with the
/// retryable error; its record stays in the backlog and becomes
/// durable with the next create that succeeds.
async fn release_create_refused_enqueued() {
    let (store, io, mut parked) = open_parking_creates(memory_store(), &enqueued(eager())).await;
    let before = Counters::sample();
    let region_id = region(1);
    let released = spawn_release(&store, region_id);
    let (object_seq, create) = next_parked_operation(&mut parked).await;
    assert_eq!(1, object_seq);
    io.creates_refused.store(true, Ordering::SeqCst);
    create.send(false).unwrap();
    let error = timeout(WAIT, released).await.unwrap().unwrap().unwrap_err();
    assert_rejected(&error, ErrorKind::PermissionDenied);
    assert_eq!(1, failing_stores());
    assert!(terminal(&store.terminal_error).is_none());
    assert_indexed(io.as_ref(), &[0]).await;
    assert_eq!(
        Counters {
            create_failures: 1,
            sealed_objects: 1,
            object_bytes: release_object(),
            rejected_appends: 1,
            ..Counters::default()
        },
        Counters::since(before)
    );

    let (object_seq, create) = next_parked_operation(&mut parked).await;
    assert_eq!(1, object_seq);
    create.send(true).unwrap();
    wait_until(|| failing_stores() == 0).await;
    assert_eq!(vec![1], collected_object_seqs(&store).await);
    assert_eq!(
        vec![release(region_id, 0)],
        releases_of(io.as_ref(), 1).await
    );
    assert_indexed(io.as_ref(), &[1]).await;
    assert_eq!(
        Counters {
            created_objects: 1,
            seal_to_durable: 1,
            create_failures: 1,
            sealed_objects: 1,
            object_bytes: release_object(),
            deleted_objects: 1,
            release_records: 1,
            rejected_appends: 1,
            ..Counters::default()
        },
        Counters::since(before)
    );
    store.stop().await.unwrap();
}

/// Releases that arrive while the store is failing fail at once with
/// the retryable error, and their record is kept coalesced: the
/// ticks that pass seal nothing behind the backlog. A stop seals the
/// record with the backlog, and recovery reads it back.
async fn release_while_the_backlog_is_refused() {
    let object_store = memory_store();
    let (store, io, mut parked) = open_parking_creates(
        object_store.clone(),
        &enqueued(config(MIN_FLUSH_INTERVAL, 1)),
    )
    .await;
    let before = Counters::sample();
    let region_id = region(1);
    append(&store, region_id, "a1").await.unwrap();
    io.creates_refused.store(true, Ordering::SeqCst);
    next_parked_operation(&mut parked)
        .await
        .1
        .send(false)
        .unwrap();
    wait_until(|| failing_stores() == 1).await;
    for _ in 0..3 {
        let error = store
            .release_region(&provider(region_id), region_id)
            .await
            .unwrap_err();
        assert_rejected(&error, ErrorKind::PermissionDenied);
    }
    // The next attempt of the backlog comes after several ticks.
    let (object_seq, probe) = next_parked_operation(&mut parked).await;
    assert_eq!(1, object_seq);
    assert!(parked.try_recv().is_err());
    probe.send(false).unwrap();
    wait_until(|| Counters::since(before).create_failures == 2).await;
    assert_eq!(1, Counters::since(before).sealed_objects);

    let stop = {
        let store = store.clone();
        tokio::spawn(async move { store.stop().await })
    };
    for create in parked_operations(&mut parked, 2).await.into_values() {
        create.send(true).unwrap();
    }
    timeout(WAIT, stop).await.unwrap().unwrap().unwrap();
    assert_eq!(0, failing_stores());
    assert_eq!(
        vec![release(region_id, id(1, 1))],
        releases_of(io.as_ref(), 2).await
    );
    assert_eq!(
        Counters {
            created_objects: 2,
            seal_to_durable: 2,
            create_failures: 2,
            sealed_objects: 2,
            object_bytes: one_entry_object() + release_object(),
            object_entries: 1,
            release_records: 1,
            rejected_appends: 3,
            ..Counters::default()
        },
        Counters::since(before)
    );
    let store = open(object_store, &eager()).await;
    assert_eq!(Some(id(1, 1)), watermark(&store, region_id));
    store.stop().await.unwrap();
}

/// Another writer holds the sequence: the release fails with the
/// conflict, which poisons the store, in both modes.
async fn release_create_finds_another_writer() {
    for config in [eager(), enqueued(eager())] {
        let object_store = memory_store();
        let (store, io, mut parked) = open_parking_creates(object_store.clone(), &config).await;
        put_foreign(&object_store, 1, 2).await;
        let before = Counters::sample();
        let region_id = region(1);
        let released = spawn_release(&store, region_id);
        let (_, create) = next_parked_operation(&mut parked).await;
        create.send(true).unwrap();
        let error = timeout(WAIT, released).await.unwrap().unwrap().unwrap_err();
        let path = io.object_path(1);
        assert!(
            matches!(unwrap_shared(&error), Error::WalObjectConflict { path: actual, .. } if *actual == path),
            "unexpected error: {error:?}"
        );
        assert_read_is_terminal(&store, region_id).await;
        assert_indexed(io.as_ref(), &[0]).await;
        assert_eq!(
            Counters {
                create_conflicts: 1,
                poisoned: 1,
                sealed_objects: 1,
                object_bytes: release_object(),
                ..Counters::default()
            },
            Counters::since(before)
        );
        let stopped = store.stop().await;
        if config.ack_mode == AckMode::Durable {
            stopped.unwrap();
        } else {
            assert!(matches!(
                unwrap_shared(&stopped.unwrap_err()),
                Error::WalObjectConflict { .. }
            ));
        }
    }
}

/// Appends over `io` after `arm` made the create meet the very object
/// it writes, and asserts it was accepted as an identical retry.
async fn assert_identical_retry(io: Arc<dyn WalObjectIo>, arm: impl FnOnce()) {
    let store = open_over(io.clone(), &eager()).await;
    let before = Counters::sample();
    let region_id = region(1);
    arm();
    let response = append(&store, region_id, "a1").await.unwrap();
    assert_eq!(Some(&id(1, 1)), response.last_entry_ids.get(&region_id));
    let response = append(&store, region_id, "a2").await.unwrap();
    assert_eq!(Some(&id(2, 1)), response.last_entry_ids.get(&region_id));
    assert_eq!(vec![1, 2], collected_object_seqs(&store).await);
    assert_eq!(
        expected_entries(region_id, &[(id(1, 1), "a1"), (id(2, 1), "a2")]),
        read_entries(&store, region_id, 1).await
    );
    assert_indexed(io.as_ref(), &[1, 2]).await;
    assert_eq!(
        Counters {
            created_objects: 2,
            seal_to_durable: 2,
            sealed_objects: 2,
            object_bytes: 2 * one_entry_object(),
            object_entries: 2,
            acknowledged_appends: 2,
            reads: 1,
            deleted_objects: 1,
            ..Counters::default()
        },
        Counters::since(before)
    );
    store.stop().await.unwrap();
}

async fn create_finds_an_identical_object() {
    let (io, _) = RecordingIo::over(memory_store());
    let armed = io.clone();
    assert_identical_retry(io.clone(), move || {
        armed.duplicate_next_put.store(true, Ordering::Relaxed)
    })
    .await;
    assert!(!io.duplicate_next_put.load(Ordering::Relaxed));
}

/// The object store writes the object and loses the response, and the
/// read-back that reconciles the create finds the same bytes.
async fn create_response_is_lost() {
    let lose_next = Arc::new(AtomicBool::new(false));
    let losing = lose_next.clone();
    let object_store = memory_store().layer(
        MockLayerBuilder::default()
            .writer_factory(Arc::new(move |_, _, inner| {
                if losing.swap(false, Ordering::SeqCst) {
                    Box::new(LosingWriter(inner))
                } else {
                    inner
                }
            }))
            .build()
            .unwrap(),
    );
    let io = Arc::new(ObjectStoreIo::new(object_store, PREFIX).unwrap());
    let armed = lose_next.clone();
    assert_identical_retry(io, move || armed.store(true, Ordering::SeqCst)).await;
    assert!(!lose_next.load(Ordering::SeqCst));
}

/// Object 2 is created and object 3 in flight when object 1 fails.
async fn create_fails_transiently_durable() {
    let (store, io, mut parked) = open_parking_creates(memory_store(), &eager()).await;
    let before = Counters::sample();
    let region_id = region(1);
    let appends = spawn_appends(&store, region_id, 3).await;
    let mut releases = parked_operations(&mut parked, 3).await;
    releases.remove(&2).unwrap().send(true).unwrap();
    wait_until(|| Counters::since(before).created_objects == 1).await;
    releases.remove(&1).unwrap().send(false).unwrap();
    assert_appends_failed(appends, |error| {
        matches!(error, Error::WalObjectStore { .. })
    })
    .await;
    assert_indexed(io.as_ref(), &[0]).await;
    assert!(read_entries(&store, region_id, 1).await.is_empty());
    assert_eq!(
        Counters {
            created_objects: 1,
            seal_to_durable: 1,
            create_failures: 1,
            sealed_objects: 3,
            object_bytes: 3 * one_entry_object(),
            object_entries: 3,
            reads: 1,
            ..Counters::default()
        },
        Counters::since(before)
    );

    releases.remove(&3).unwrap().send(true).unwrap();
    wait_until(|| Counters::since(before).created_objects == 2).await;
    let appended = spawn_append_batch(&store, vec![entry(&store, region_id, "a4")]);
    let (object_seq, release) = next_parked_operation(&mut parked).await;
    assert_eq!(4, object_seq);
    release.send(true).unwrap();
    timeout(WAIT, appended).await.unwrap().unwrap().unwrap();
    assert_eq!(vec![2, 3, 4], collected_object_seqs(&store).await);
    assert_eq!(
        expected_entries(region_id, &[(id(4, 1), "a4")]),
        read_entries(&store, region_id, 1).await
    );
    assert_indexed(io.as_ref(), &[4]).await;
    assert_eq!(
        Counters {
            created_objects: 3,
            seal_to_durable: 3,
            create_failures: 1,
            sealed_objects: 4,
            object_bytes: 4 * one_entry_object(),
            object_entries: 4,
            acknowledged_appends: 1,
            reads: 2,
            deleted_objects: 1,
            ..Counters::default()
        },
        Counters::since(before)
    );
    store.stop().await.unwrap();
}

async fn create_fails_transiently_enqueued() {
    let (store, io, mut parked) = open_parking_creates(memory_store(), &enqueued(eager())).await;
    let before = Counters::sample();
    let region_id = region(1);
    let response = append(&store, region_id, "a1").await.unwrap();
    assert_eq!(Some(&id(1, 1)), response.last_entry_ids.get(&region_id));
    let (object_seq, release) = next_parked_operation(&mut parked).await;
    assert_eq!(1, object_seq);
    release.send(false).unwrap();

    // While the repeat is parked nothing is written or indexed.
    let (object_seq, repeat) = next_parked_operation(&mut parked).await;
    assert_eq!(1, object_seq);
    assert_eq!(vec![0], object_seqs(io.as_ref()).await);
    assert_eq!(0, latest(&store, region_id));
    assert!(read_entries(&store, region_id, 1).await.is_empty());
    assert_indexed(io.as_ref(), &[0]).await;
    assert_eq!(
        Counters {
            create_failures: 1,
            sealed_objects: 1,
            object_bytes: one_entry_object(),
            object_entries: 1,
            reads: 1,
            ..Counters::default()
        },
        Counters::since(before)
    );

    repeat.send(true).unwrap();
    timeout(WAIT, store.wait_durable(&provider(region_id), id(1, 1)))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(vec![1], collected_object_seqs(&store).await);
    assert_eq!(
        expected_entries(region_id, &[(id(1, 1), "a1")]),
        read_entries(&store, region_id, 1).await
    );
    assert_indexed(io.as_ref(), &[1]).await;
    assert_eq!(
        Counters {
            created_objects: 1,
            seal_to_durable: 1,
            create_failures: 1,
            sealed_objects: 1,
            object_bytes: one_entry_object(),
            object_entries: 1,
            reads: 2,
            deleted_objects: 1,
            ..Counters::default()
        },
        Counters::since(before)
    );
    store.stop().await.unwrap();
}

async fn create_fails_transiently_after_stop_began() {
    let (store, io, mut parked) = open_parking_creates(memory_store(), &enqueued(manual())).await;
    let before = Counters::sample();
    let region_id = region(1);
    append(&store, region_id, "a1").await.unwrap();
    let seal = {
        let store = store.clone();
        tokio::spawn(async move { store.seal_open_batch().await })
    };
    let (_, release) = next_parked_operation(&mut parked).await;
    store.begin_stop();
    release.send(false).unwrap();
    timeout(WAIT, seal).await.unwrap().unwrap().unwrap_err();
    let error = store.stop().await.unwrap_err();
    assert!(
        matches!(unwrap_shared(&error), Error::WalObjectStore { .. }),
        "unexpected error: {error:?}"
    );
    assert!(terminal(&store.terminal_error).is_none());
    assert_eq!(vec![0], object_seqs(io.as_ref()).await);
    assert!(read_entries(&store, region_id, 1).await.is_empty());
    assert_indexed(io.as_ref(), &[0]).await;
    assert_eq!(
        Counters {
            create_failures: 1,
            sealed_objects: 1,
            object_bytes: one_entry_object(),
            object_entries: 1,
            reads: 1,
            ..Counters::default()
        },
        Counters::since(before)
    );
}

/// Objects 1 to 3 are acknowledged when the object store starts
/// denying access. The store keeps them under their sequences,
/// rejects the next append and attempts object 1 alone; once it is
/// created the others follow and appends are admitted again.
async fn creates_refused_enqueued() {
    let (store, io, mut parked) = open_parking_creates(memory_store(), &enqueued(eager())).await;
    let before = Counters::sample();
    let region_id = region(1);
    for append in spawn_appends(&store, region_id, 3).await {
        timeout(WAIT, append).await.unwrap().unwrap().unwrap();
    }
    let mut releases = parked_operations(&mut parked, 3).await;
    io.creates_refused.store(true, Ordering::SeqCst);
    for object_seq in 1..=3 {
        releases.remove(&object_seq).unwrap().send(false).unwrap();
    }
    wait_until(|| Counters::since(before).create_failures == 3).await;
    assert_eq!(1, failing_stores());
    let error = append(&store, region_id, "a4").await.unwrap_err();
    assert_rejected(&error, ErrorKind::PermissionDenied);
    assert_eq!(0, latest(&store, region_id));
    assert!(read_entries(&store, region_id, 1).await.is_empty());
    assert!(terminal(&store.terminal_error).is_none());
    assert_indexed(io.as_ref(), &[0]).await;
    assert_eq!(
        Counters {
            create_failures: 3,
            sealed_objects: 3,
            object_bytes: 3 * one_entry_object(),
            object_entries: 3,
            reads: 1,
            rejected_appends: 1,
            ..Counters::default()
        },
        Counters::since(before)
    );

    let (object_seq, release) = next_parked_operation(&mut parked).await;
    assert_eq!(1, object_seq);
    assert!(parked.try_recv().is_err());
    release.send(true).unwrap();
    for release in parked_operations(&mut parked, 2).await.into_values() {
        release.send(true).unwrap();
    }
    timeout(WAIT, store.wait_durable(&provider(region_id), id(3, 1)))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(0, failing_stores());
    let response = append(&store, region_id, "a5").await.unwrap();
    assert_eq!(Some(&id(4, 1)), response.last_entry_ids.get(&region_id));
    next_parked_operation(&mut parked)
        .await
        .1
        .send(true)
        .unwrap();
    timeout(WAIT, store.wait_durable(&provider(region_id), id(4, 1)))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(vec![1, 2, 3, 4], collected_object_seqs(&store).await);
    assert_eq!(
        expected_entries(
            region_id,
            &[
                (id(1, 1), "a1"),
                (id(2, 1), "a2"),
                (id(3, 1), "a3"),
                (id(4, 1), "a5")
            ]
        ),
        read_entries(&store, region_id, 1).await
    );
    assert_indexed(io.as_ref(), &[1, 2, 3, 4]).await;
    assert_eq!(
        Counters {
            created_objects: 4,
            seal_to_durable: 4,
            create_failures: 3,
            sealed_objects: 4,
            object_bytes: 4 * one_entry_object(),
            object_entries: 4,
            reads: 2,
            deleted_objects: 1,
            rejected_appends: 1,
            ..Counters::default()
        },
        Counters::since(before)
    );
    store.stop().await.unwrap();
}

/// The object store denies access to objects 1 and 2 and still does
/// when `stop` begins: stop attempts both together, drops the backlog
/// when they fail and reports the refusal; the store is not poisoned.
async fn stop_while_the_backlog_is_refused() {
    let (store, io, mut parked) = open_parking_creates(memory_store(), &enqueued(eager())).await;
    let before = Counters::sample();
    let region_id = region(1);
    for append in spawn_appends(&store, region_id, 2).await {
        timeout(WAIT, append).await.unwrap().unwrap().unwrap();
    }
    io.creates_refused.store(true, Ordering::SeqCst);
    for release in parked_operations(&mut parked, 2).await.into_values() {
        release.send(false).unwrap();
    }
    wait_until(|| Counters::since(before).create_failures == 2).await;
    assert_eq!(1, failing_stores());
    let wait = {
        let store = store.clone();
        tokio::spawn(async move { store.wait_durable(&provider(region_id), id(1, 1)).await })
    };
    timeout(WAIT, store.wait_for_durability_waits(1))
        .await
        .unwrap()
        .unwrap();

    let stop = {
        let store = store.clone();
        tokio::spawn(async move { store.stop().await })
    };
    for release in parked_operations(&mut parked, 2).await.into_values() {
        release.send(false).unwrap();
    }
    let error = timeout(WAIT, stop).await.unwrap().unwrap().unwrap_err();
    assert!(
        matches!(unwrap_shared(&error), Error::WalObjectStore { error, .. }
                if error.kind() == ErrorKind::PermissionDenied),
        "unexpected error: {error:?}"
    );
    assert_stopped(&timeout(WAIT, wait).await.unwrap().unwrap().unwrap_err());
    assert!(terminal(&store.terminal_error).is_none());
    assert_eq!(0, failing_stores());
    assert_eq!(vec![0], object_seqs(io.as_ref()).await);
    assert_indexed(io.as_ref(), &[0]).await;
    assert_eq!(
        Counters {
            create_failures: 4,
            sealed_objects: 2,
            object_bytes: 2 * one_entry_object(),
            object_entries: 2,
            ..Counters::default()
        },
        Counters::since(before)
    );
}

async fn create_finds_an_earlier_epoch() {
    let object_store = memory_store();
    let store = open(object_store.clone(), &eager()).await;
    put_foreign(&object_store, 1, 0).await;
    let before = Counters::sample();
    let region_id = region(1);
    let error = append(&store, region_id, "a1").await.unwrap_err();
    assert!(
        matches!(
            unwrap_shared(&error),
            Error::StaleWalObject {
                existing_epoch: 0,
                epoch: 1,
                ..
            }
        ),
        "unexpected error: {error:?}"
    );
    assert_eq!(RetryHint::Retryable, error.retry_hint());
    assert_indexed(store.io.as_ref(), &[0]).await;
    assert!(read_entries(&store, region_id, 1).await.is_empty());
    assert_eq!(
        Counters {
            create_conflicts: 1,
            sealed_objects: 1,
            object_bytes: one_entry_object(),
            object_entries: 1,
            reads: 1,
            ..Counters::default()
        },
        Counters::since(before)
    );

    let response = append(&store, region_id, "a2").await.unwrap();
    assert_eq!(
        HashMap::from([(region_id, id(2, 1))]),
        response.last_entry_ids
    );
    assert_eq!(vec![1, 2], collected_object_seqs(&store).await);
    assert_indexed(store.io.as_ref(), &[2]).await;
    assert_eq!(
        Counters {
            created_objects: 1,
            seal_to_durable: 1,
            create_conflicts: 1,
            sealed_objects: 2,
            object_bytes: 2 * one_entry_object(),
            object_entries: 2,
            acknowledged_appends: 1,
            reads: 1,
            deleted_objects: 1,
            ..Counters::default()
        },
        Counters::since(before)
    );
    store.stop().await.unwrap();

    // The stale object is off the chain after a restart.
    let store = open(object_store, &eager()).await;
    assert_indexed(store.io.as_ref(), &[2, 3]).await;
    assert_eq!(
        expected_entries(region_id, &[(id(2, 1), "a2")]),
        read_entries(&store, region_id, 1).await
    );
}

async fn create_finds_an_earlier_epoch_enqueued() {
    let object_store = memory_store();
    let store = open(object_store.clone(), &enqueued(eager())).await;
    put_foreign(&object_store, 1, 0).await;
    let before = Counters::sample();
    let region_id = region(1);
    let response = append(&store, region_id, "a1").await.unwrap();
    assert_eq!(Some(&id(1, 1)), response.last_entry_ids.get(&region_id));
    let error = timeout(WAIT, store.wait_durable(&provider(region_id), id(1, 1)))
        .await
        .unwrap()
        .unwrap_err();
    assert!(
        matches!(unwrap_shared(&error), Error::WalObjectConflict { .. }),
        "unexpected error: {error:?}"
    );
    assert!(store.latest_entry_id(&provider(region_id)).is_err());
    assert_read_is_terminal(&store, region_id).await;
    assert_indexed(store.io.as_ref(), &[0]).await;
    let error = store.stop().await.unwrap_err();
    assert!(
        matches!(unwrap_shared(&error), Error::WalObjectConflict { .. }),
        "unexpected error: {error:?}"
    );
    assert_eq!(
        Counters {
            create_conflicts: 1,
            poisoned: 1,
            sealed_objects: 1,
            object_bytes: one_entry_object(),
            object_entries: 1,
            ..Counters::default()
        },
        Counters::since(before)
    );
}

async fn create_finds_another_writer() {
    for epoch in [1, 2] {
        let object_store = memory_store();
        let (store, io, mut parked) = open_parking_creates(object_store.clone(), &eager()).await;
        put_foreign(&object_store, 1, epoch).await;
        let before = Counters::sample();
        let region_id = region(1);
        let appends = spawn_appends(&store, region_id, 2).await;
        let mut releases = parked_operations(&mut parked, 2).await;
        releases.remove(&2).unwrap().send(true).unwrap();
        wait_until(|| Counters::since(before).created_objects == 1).await;
        releases.remove(&1).unwrap().send(true).unwrap();
        let path = io.object_path(1);
        assert_appends_failed(appends, |error| {
                matches!(error, Error::WalObjectConflict { path: actual, .. } if *actual == path)
            })
            .await;
        assert_eq!(vec![0, 1, 2], object_seqs(io.as_ref()).await);
        let error = store.latest_entry_id(&provider(region_id)).unwrap_err();
        assert!(
            matches!(unwrap_shared(&error), Error::WalObjectConflict { .. }),
            "unexpected error: {error:?}"
        );
        assert_read_is_terminal(&store, region_id).await;
        assert_indexed(io.as_ref(), &[0]).await;
        assert_eq!(
            Counters {
                created_objects: 1,
                seal_to_durable: 1,
                create_conflicts: 1,
                poisoned: 1,
                sealed_objects: 2,
                object_bytes: 2 * one_entry_object(),
                object_entries: 2,
                ..Counters::default()
            },
            Counters::since(before)
        );
        store.stop().await.unwrap();
    }
}

/// The epoch of the object at the sequence cannot be read: the conflict
/// is counted once and the store poisons itself.
async fn create_finds_an_unreadable_object() {
    let object_store = memory_store();
    let (io, _) = RecordingIo::over(object_store.clone());
    let store = open_over(io.clone(), &eager()).await;
    put_foreign(&object_store, 1, 1).await;
    let before = Counters::sample();
    let region_id = region(1);
    io.damage_next_range_read.store(true, Ordering::Relaxed);
    let error = append(&store, region_id, "a1").await.unwrap_err();
    assert!(
        matches!(unwrap_shared(&error), Error::InvalidWalObject { .. }),
        "unexpected error: {error:?}"
    );
    assert_read_is_terminal(&store, region_id).await;
    assert_indexed(io.as_ref(), &[0]).await;
    assert_eq!(
        Counters {
            create_conflicts: 1,
            poisoned: 1,
            sealed_objects: 1,
            object_bytes: one_entry_object(),
            object_entries: 1,
            ..Counters::default()
        },
        Counters::since(before)
    );
    store.stop().await.unwrap();
}

/// The create of object 2 completes after the conflict at object 1
/// poisoned the store; it is counted and timed all the same.
async fn create_completes_after_the_store_was_poisoned() {
    let object_store = memory_store();
    let (store, io, mut parked) = open_parking_creates(object_store.clone(), &eager()).await;
    put_foreign(&object_store, 1, 1).await;
    let before = Counters::sample();
    let region_id = region(1);
    let appends = spawn_appends(&store, region_id, 2).await;
    let mut releases = parked_operations(&mut parked, 2).await;
    releases.remove(&1).unwrap().send(true).unwrap();
    assert_appends_failed(appends, |error| {
        matches!(error, Error::WalObjectConflict { .. })
    })
    .await;
    assert_indexed(io.as_ref(), &[0]).await;
    assert_eq!(
        Counters {
            create_conflicts: 1,
            poisoned: 1,
            sealed_objects: 2,
            object_bytes: 2 * one_entry_object(),
            object_entries: 2,
            ..Counters::default()
        },
        Counters::since(before)
    );

    releases.remove(&2).unwrap().send(true).unwrap();
    wait_until(|| Counters::since(before).created_objects == 1).await;
    assert_eq!(vec![0, 1, 2], object_seqs(io.as_ref()).await);
    assert_read_is_terminal(&store, region_id).await;
    assert_indexed(io.as_ref(), &[0]).await;
    assert_eq!(
        Counters {
            created_objects: 1,
            seal_to_durable: 1,
            create_conflicts: 1,
            poisoned: 1,
            sealed_objects: 2,
            object_bytes: 2 * one_entry_object(),
            object_entries: 2,
            ..Counters::default()
        },
        Counters::since(before)
    );
    store.stop().await.unwrap();
}

async fn catalog_rejects_the_created_object() {
    let (store, io, mut parked) = open_parking_creates(memory_store(), &eager()).await;
    let before = Counters::sample();
    let region_id = region(1);
    let appends = spawn_appends(&store, region_id, 2).await;
    let mut releases = parked_operations(&mut parked, 2).await;
    releases.remove(&2).unwrap().send(true).unwrap();
    wait_until(|| Counters::since(before).created_objects == 1).await;
    let occupying = FooterEntry {
        region_id: region(9),
        min_entry_id: id(1, 1),
        max_entry_id: id(1, 1),
        entry_count: 1,
        segment_offset: HEADER_LEN as u64,
        segment_len: 1,
        segment_crc32: 0,
        raw: None,
    };
    store
        .catalog
        .write()
        .unwrap()
        .insert_object(1, vec![occupying])
        .unwrap();
    releases.remove(&1).unwrap().send(true).unwrap();
    assert_appends_failed(appends, |error| {
        matches!(error, Error::CorruptedWalObject { .. })
    })
    .await;
    assert_eq!(vec![0, 1, 2], object_seqs(io.as_ref()).await);
    assert!(store.latest_entry_id(&provider(region_id)).is_err());
    assert_read_is_terminal(&store, region_id).await;
    // This store indexed neither object, whatever the case put into
    // its catalog.
    assert_indexed(io.as_ref(), &[0]).await;
    assert_eq!(
        Counters {
            created_objects: 2,
            seal_to_durable: 2,
            poisoned: 1,
            sealed_objects: 2,
            object_bytes: 2 * one_entry_object(),
            object_entries: 2,
            ..Counters::default()
        },
        Counters::since(before)
    );
    store.stop().await.unwrap();
}

async fn create_takes_the_last_object_sequence() {
    let object_store = memory_store();
    let last_object_seq = OBJECT_SEQ_LIMIT - 1;
    put_records(&object_store, last_object_seq - 2, &[]).await;
    let store = open(object_store, &eager()).await;
    let region_id = region(1);
    // A poisoned store hands out no entry, so the second is built now.
    let second = entry(&store, region_id, "a2");
    let before = Counters::sample();
    let response = append(&store, region_id, "a1").await.unwrap();
    assert_eq!(
        Some(&id(last_object_seq, 1)),
        response.last_entry_ids.get(&region_id)
    );
    let error = store.append_batch(vec![second]).await.unwrap_err();
    assert!(
        matches!(unwrap_shared(&error), Error::WalObjectSequenceExhausted { last_object_seq: actual, .. }
                if *actual == last_object_seq),
        "unexpected error: {error:?}"
    );
    assert!(store.latest_entry_id(&provider(region_id)).is_err());
    assert_read_is_terminal(&store, region_id).await;
    assert_indexed(
        store.io.as_ref(),
        &[last_object_seq - 2, last_object_seq - 1, last_object_seq],
    )
    .await;
    assert_eq!(
        Counters {
            created_objects: 1,
            seal_to_durable: 1,
            poisoned: 1,
            sealed_objects: 1,
            object_bytes: one_entry_object(),
            object_entries: 1,
            acknowledged_appends: 1,
            ..Counters::default()
        },
        Counters::since(before)
    );
    store.stop().await.unwrap();
}

/// Writes object 0 of epoch 1 with one entry of region 1.
async fn put_chain_start(object_store: &ObjectStore) -> ObjectStoreIo {
    let fixtures = ObjectStoreIo::new(object_store.clone(), PREFIX).unwrap();
    let record = Record {
        region_id: region(1),
        entry_id: id(0, 1),
        payload: Bytes::from_static(b"a0"),
    };
    put_fixture(&fixtures, 0, &[record]).await;
    fixtures
}

/// Opens a store whose start object meets `late` at sequence 1.
async fn open_meeting(object_store: &ObjectStore, late: Bytes) -> Result<Arc<ObjectStoreLogStore>> {
    let io = Arc::new(RacingIo {
        inner: ObjectStoreIo::new(object_store.clone(), PREFIX).unwrap(),
        late: Mutex::new(Some((1, late))),
    });
    open_io(io, &eager()).await
}

async fn start_object_meets_an_earlier_epoch() {
    let object_store = memory_store();
    let fixtures = put_chain_start(&object_store).await;
    let late = encode_object(chain_header(1, 1, None), &[]).unwrap().bytes;
    let before = Counters::sample();
    let store = open_meeting(&object_store, late).await.unwrap();
    assert_eq!(vec![0, 1, 2], object_seqs(&fixtures).await);
    assert_eq!(
        3,
        decode_header(&fixtures.get(2).await.unwrap())
            .unwrap()
            .epoch
    );
    assert_indexed(&fixtures, &[0, 2]).await;
    assert_eq!(
        expected_entries(region(1), &[(id(0, 1), "a0")]),
        read_entries(&store, region(1), 0).await
    );
    assert_eq!(
        Counters {
            created_objects: 1,
            create_conflicts: 1,
            recovered_objects: 1,
            recoveries: 1,
            reads: 1,
            ..Counters::default()
        },
        Counters::since(before)
    );
    store.stop().await.unwrap();
}

/// Asserts a construction failure at the start object: no other
/// sequence was tried, and only the recovery and `create` are counted.
async fn assert_start_fails(
    fixtures: &ObjectStoreIo,
    before: Counters,
    create: Counters,
    error: Error,
    recognise: impl Fn(&Error) -> bool,
    retry_hint: RetryHint,
) {
    assert!(recognise(&error), "unexpected error: {error:?}");
    assert_eq!(retry_hint, error.retry_hint());
    assert_eq!(vec![0, 1], object_seqs(fixtures).await);
    assert_indexed(fixtures, &[0]).await;
    assert_eq!(
        Counters {
            recovered_objects: 1,
            recoveries: 1,
            ..create
        },
        Counters::since(before)
    );
}

async fn start_object_meets_another_writer() {
    for epoch in [2, 3] {
        let object_store = memory_store();
        let fixtures = put_chain_start(&object_store).await;
        let late = encode_object(chain_header(1, epoch, None), &[])
            .unwrap()
            .bytes;
        let before = Counters::sample();
        let error = open_meeting(&object_store, late).await.unwrap_err();
        let path = fixtures.object_path(1);
        assert_start_fails(
                &fixtures,
                before,
                Counters {
                    create_conflicts: 1,
                    ..Counters::default()
                },
                error,
                |error| matches!(error, Error::WalObjectConflict { path: actual, .. } if *actual == path),
                RetryHint::NonRetryable,
            )
            .await;
    }
}

async fn start_object_meets_an_identical_object() {
    let object_store = memory_store();
    let fixtures = put_chain_start(&object_store).await;
    let same = encode_object(version_2(chain_header(1, 2, Some((0, 1)))), &[])
        .unwrap()
        .bytes;
    let before = Counters::sample();
    let error = open_meeting(&object_store, same).await.unwrap_err();
    assert_start_fails(
        &fixtures,
        before,
        Counters {
            created_objects: 1,
            ..Counters::default()
        },
        error,
        |error| matches!(error, Error::UnconfirmedWalEpochStart { epoch: 2, .. }),
        RetryHint::Retryable,
    )
    .await;
}

async fn start_object_create_has_an_unknown_outcome() {
    let object_store = memory_store();
    let fixtures = put_chain_start(&object_store).await;
    let (io, _) = RecordingIo::over(object_store.clone());
    io.fail_after_next_put.store(true, Ordering::Relaxed);
    let before = Counters::sample();
    let error = open_io(io, &eager()).await.unwrap_err();
    assert_start_fails(
        &fixtures,
        before,
        Counters {
            create_failures: 1,
            ..Counters::default()
        },
        error,
        |error| matches!(error, Error::WalObjectStore { .. }),
        RetryHint::Retryable,
    )
    .await;
}

async fn assert_appends_stopped(
    appends: Vec<tokio::task::JoinHandle<Result<AppendBatchResponse>>>,
) {
    for append in appends {
        assert_stopped(&timeout(WAIT, append).await.unwrap().unwrap().unwrap_err());
    }
}

/// Opens and stops a store on an empty prefix, which sets both
/// process-wide indexed gauges to its one start object and moves the
/// recovery and create counters, so a case that abandons a recovery
/// can tell the gauges standing still from a publication of what its
/// prefix holds. It runs before the case samples `Counters`.
async fn initialize_indexed_gauges() -> (i64, i64) {
    let store = open(memory_store(), &eager()).await;
    store.stop().await.unwrap();
    let gauges = indexed_gauges();
    assert_eq!((1, object_len(&[]) as i64), gauges);
    gauges
}

/// Opens a store over `io` and asserts that the recovery was
/// abandoned: `open` fails with an error `recognise` accepts and
/// `retry_hint`, no start object is written so the prefix still holds
/// `present`, both gauges stand still and no metric moves.
async fn assert_recovery_abandoned(
    io: Arc<dyn WalObjectIo>,
    present: &[u64],
    recognise: impl Fn(&Error) -> bool,
    retry_hint: RetryHint,
) {
    let gauges = initialize_indexed_gauges().await;
    let before = Counters::sample();
    let error = open_io(io.clone(), &eager()).await.unwrap_err();
    assert!(recognise(&error), "unexpected error: {error:?}");
    assert_eq!(retry_hint, error.retry_hint());
    assert_eq!(present, object_seqs(io.as_ref()).await.as_slice());
    assert_eq!(gauges, indexed_gauges());
    assert_eq!(Counters::default(), Counters::since(before));
}

/// Writes object `object_seq` holding one entry of region 1 with
/// `data`, chained to the object below it.
async fn put_entry(object_store: &ObjectStore, object_seq: u64, data: &str) {
    let record = Record {
        region_id: region(1),
        entry_id: id(object_seq, 1),
        payload: Bytes::from(data.as_bytes().to_vec()),
    };
    put_records(object_store, object_seq, &[record]).await;
}

async fn listing_fails_at_recovery() {
    let object_store = memory_store();
    put_entry(&object_store, 0, "a0").await;
    put_entry(&object_store, 1, "a1").await;
    let (io, _) = RecordingIo::over(object_store);
    io.fail_next_list.store(true, Ordering::Relaxed);
    assert_recovery_abandoned(
        io.clone(),
        &[0, 1],
        |error| {
            matches!(
                error,
                Error::WalObjectStore {
                    operation: "list",
                    ..
                }
            )
        },
        RetryHint::Retryable,
    )
    .await;
    assert!(!io.fail_next_list.load(Ordering::Relaxed));

    let before = Counters::sample();
    let store = open_over(io.clone(), &eager()).await;
    assert_indexed(io.as_ref(), &[0, 1, 2]).await;
    assert_eq!(
        expected_entries(region(1), &[(id(0, 1), "a0"), (id(1, 1), "a1")]),
        read_entries(&store, region(1), 1).await
    );
    assert_eq!(
        Counters {
            created_objects: 1,
            recovered_objects: 2,
            recoveries: 1,
            reads: 1,
            ..Counters::default()
        },
        Counters::since(before)
    );
    store.stop().await.unwrap();
}

async fn trailer_fetch_fails_at_recovery() {
    fetch_fails_at_recovery(false).await;
}

async fn footer_fetch_fails_at_recovery() {
    fetch_fails_at_recovery(true).await;
}

/// The range read of the tail window, or of the footer, of the one
/// object fails; the next open recovers it.
async fn fetch_fails_at_recovery(footer: bool) {
    let object_store = memory_store();
    let (tail_start, footer_offset) = put_wide_object(&object_store).await;
    let (io, _) = RecordingIo::over(object_store);
    let offset = if footer { footer_offset } else { tail_start };
    *io.fail_range_read_at.lock().unwrap() = Some((0, offset));
    let path = io.object_path(0);
    assert_recovery_abandoned(
            io.clone(),
            &[0],
            |error| {
                matches!(error, Error::WalObjectStore { operation: "read", path: actual, .. } if *actual == path)
            },
            RetryHint::Retryable,
        )
        .await;
    assert!(io.fail_range_read_at.lock().unwrap().is_none());

    let before = Counters::sample();
    let store = open_over(io.clone(), &eager()).await;
    assert_indexed(io.as_ref(), &[0, 1]).await;
    assert_eq!(
        expected_entries(region(1), &[(1, "wide")]),
        read_entries(&store, region(1), 1).await
    );
    assert_eq!(
        Counters {
            created_objects: 1,
            recovered_objects: 1,
            recoveries: 1,
            reads: 1,
            ..Counters::default()
        },
        Counters::since(before)
    );
    store.stop().await.unwrap();
}

/// The entry ranges of the region do not increase with the sequence,
/// which the catalog refuses once every footer is read.
async fn catalog_rejects_the_recovery() {
    let first = [id(3, 1), id(3, 2)];
    for second in [vec![id(2, 1)], first.to_vec(), vec![id(3, 2), id(3, 3)]] {
        let object_store = memory_store();
        put_object(&object_store, 0, region(1), &first).await;
        put_object(&object_store, 1, region(1), &second).await;
        let io = Arc::new(ObjectStoreIo::new(object_store, PREFIX).unwrap());
        let path = io.object_path(1);
        assert_recovery_abandoned(
            io.clone(),
            &[0, 1],
            |error| {
                matches!(error, Error::InvalidWalObject { path: actual, source, .. }
                        if *actual == path
                            && matches!(&**source, Error::CorruptedWalObject { reason, .. }
                                if reason.contains("are not strictly increasing")))
            },
            RetryHint::NonRetryable,
        )
        .await;
    }
}

/// Writes the chain 0 to 3 of epoch 1, one entry of region 1 each,
/// and `WIDE_REGIONS` more regions per object when `wide`; objects 2
/// and 3 carry reclaim boundary 2, so object 1 is below the boundary
/// of the tip and object 2 is not.
async fn put_bounded_chain(object_store: &ObjectStore, wide: bool) {
    let io = ObjectStoreIo::new(object_store.clone(), PREFIX).unwrap();
    for object_seq in 0..=3 {
        let header = Header {
            reclaim_boundary: if object_seq >= 2 { 2 } else { 0 },
            ..chain_header(object_seq, 1, (object_seq > 0).then(|| (object_seq - 1, 1)))
        };
        let mut records = vec![Record {
            region_id: region(1),
            entry_id: id(object_seq, 1),
            payload: Bytes::from(format!("a{object_seq}")),
        }];
        if wide {
            records.extend((2..=WIDE_REGIONS).map(|number| Record {
                region_id: region(number),
                entry_id: id(object_seq, 1),
                payload: Bytes::from_static(b"wide"),
            }));
        }
        put_object_with_header(&io, header, &records).await;
    }
}

/// The fetch of recovery at which an object is found gone.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RecoveryFetchStage {
    /// The read of a short object as a whole.
    WholeObject,
    /// The reads of the header and of the tail window of a wide object.
    Header,
    /// The separate read of the footer of a wide object.
    Footer,
}

/// Waits for `count` parked operations and returns their releases.
async fn parked_releases(
    parked: &mut mpsc::UnboundedReceiver<(u64, oneshot::Sender<bool>)>,
    count: usize,
) -> Vec<oneshot::Sender<bool>> {
    let mut releases = Vec::with_capacity(count);
    for _ in 0..count {
        releases.push(next_parked_operation(parked).await.1);
    }
    releases
}

/// Every fetch of the listed objects parks and one object is deleted
/// before one of its reads: below the boundary of the tip the object
/// is ignored, at or above it the construction fails.
async fn object_vanishes_before_its_fetch() {
    for (vanished, fails) in [(1, false), (2, true)] {
        for stage in [
            RecoveryFetchStage::WholeObject,
            RecoveryFetchStage::Header,
            RecoveryFetchStage::Footer,
        ] {
            object_vanishes_at(vanished, fails, stage).await;
        }
    }
}

async fn object_vanishes_at(vanished: u64, fails: bool, stage: RecoveryFetchStage) {
    let object_store = memory_store();
    put_bounded_chain(&object_store, stage != RecoveryFetchStage::WholeObject).await;
    let (io, mut parked) = ParkedIo::over(object_store.clone());
    io.range_reads_parked.store(true, Ordering::SeqCst);
    let gauges = initialize_indexed_gauges().await;
    let before = Counters::sample();
    let opening = {
        let io = io.clone();
        tokio::spawn(async move { open_io(io, &eager()).await })
    };
    let path = object_path(&object_store, vanished);
    let delete = || object_store.delete(&path);
    let release_all = |releases: Vec<oneshot::Sender<bool>>| {
        for release in releases {
            release.send(true).unwrap();
        }
    };
    // A short object parks once, a wide one twice, at its header and
    // at its tail window, and then once more at its footer.
    let whole = stage == RecoveryFetchStage::WholeObject;
    let first = parked_releases(&mut parked, if whole { 4 } else { 8 }).await;
    if stage != RecoveryFetchStage::Footer {
        delete().await.unwrap();
    }
    release_all(first);
    match stage {
        RecoveryFetchStage::WholeObject => {}
        RecoveryFetchStage::Header => release_all(parked_releases(&mut parked, 3).await),
        RecoveryFetchStage::Footer => {
            let footers = parked_releases(&mut parked, 4).await;
            delete().await.unwrap();
            release_all(footers);
        }
    }
    let opened = timeout(WAIT, opening).await.unwrap().unwrap();
    io.range_reads_parked.store(false, Ordering::SeqCst);
    if fails {
        let error = opened.unwrap_err();
        assert!(
            is_not_found(&error)
                && matches!(&error, Error::WalObjectStore { path, .. } if *path == io.object_path(2)),
            "unexpected error: {error:?}"
        );
        assert_eq!(vec![0, 1, 3], object_seqs(io.as_ref()).await);
        assert_eq!(gauges, indexed_gauges());
        assert_eq!(Counters::default(), Counters::since(before));
        return;
    }
    let store = opened.unwrap();
    assert_eq!(vec![0, 2, 3, 4], object_seqs(io.as_ref()).await);
    assert_indexed(io.as_ref(), &[2, 3, 4]).await;
    assert_eq!(
        expected_entries(region(1), &[(id(2, 1), "a2"), (id(3, 1), "a3")]),
        read_entries(&store, region(1), 1).await
    );
    assert_eq!(
        Counters {
            created_objects: 1,
            recovered_objects: 3,
            recoveries: 1,
            reads: 1,
            ..Counters::default()
        },
        Counters::since(before)
    );
    store.stop().await.unwrap();
}

async fn segment_fetch_fails_at_a_read() {
    let (io, _) = RecordingIo::over(memory_store());
    let store = open_over(io.clone(), &eager()).await;
    let before = Counters::sample();
    let region_id = region(1);
    append(&store, region_id, "a1").await.unwrap();
    append(&store, region_id, "a2").await.unwrap();
    assert_eq!(vec![1, 2], collected_object_seqs(&store).await);
    let (path, segment) = store
        .segment_location(&provider(region_id), 1)
        .unwrap()
        .unwrap();
    *io.fail_range_read_at.lock().unwrap() = Some((1, segment.start));
    let error = store
        .read(&provider(region_id), 1)
        .await
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap_err();
    assert!(
        matches!(&error, Error::WalObjectStore { operation: "read", path: actual, .. } if *actual == path),
        "unexpected error: {error:?}"
    );
    assert_eq!(RetryHint::Retryable, error.retry_hint());
    assert!(io.fail_range_read_at.lock().unwrap().is_none());
    assert!(store.wal_holes(&provider(region_id)).unwrap().is_empty());
    assert!(terminal(&store.terminal_error).is_none());
    assert_indexed(io.as_ref(), &[1, 2]).await;
    let written = Counters {
        created_objects: 2,
        seal_to_durable: 2,
        sealed_objects: 2,
        object_bytes: 2 * one_entry_object(),
        object_entries: 2,
        acknowledged_appends: 2,
        deleted_objects: 1,
        ..Counters::default()
    };
    assert_eq!(written, Counters::since(before));

    assert_eq!(
        expected_entries(region_id, &[(id(1, 1), "a1"), (id(2, 1), "a2")]),
        read_entries(&store, region_id, 1).await
    );
    assert_eq!(
        Counters {
            reads: 1,
            ..written
        },
        Counters::since(before)
    );
    store.stop().await.unwrap();
}

/// The delete of the start object fails at the collection that
/// indexing object 1 starts; a watermark that leaves the boundary
/// where it is starts the next collection, which deletes it.
async fn delete_fails_at_a_collection() {
    let (io, mut parked) = ParkedIo::parking_creates(memory_store());
    let store = open_over(io.clone(), &eager()).await;
    io.deletes_parked.store(true, Ordering::SeqCst);
    let before = Counters::sample();
    let region_id = region(1);
    append(&store, region_id, "a1").await.unwrap();
    let (object_seq, release) = next_parked_operation(&mut parked).await;
    assert_eq!(0, object_seq);
    release.send(false).unwrap();
    timeout(WAIT, store.wait_for_garbage_collection())
        .await
        .unwrap();
    assert!(store.catalog.read().unwrap().contains_object(0));
    assert!(terminal(&store.terminal_error).is_none());
    assert_eq!(vec![0, 1], object_seqs(io.as_ref()).await);
    assert_indexed(io.as_ref(), &[0, 1]).await;
    assert_eq!(
        expected_entries(region_id, &[(id(1, 1), "a1")]),
        read_entries(&store, region_id, 1).await
    );
    let written = Counters {
        created_objects: 1,
        seal_to_durable: 1,
        sealed_objects: 1,
        object_bytes: one_entry_object(),
        object_entries: 1,
        acknowledged_appends: 1,
        reads: 1,
        failed_deletes: 1,
        ..Counters::default()
    };
    assert_eq!(written, Counters::since(before));

    store
        .obsolete(&provider(region_id), region_id, 0)
        .await
        .unwrap();
    let (object_seq, release) = next_parked_operation(&mut parked).await;
    assert_eq!(0, object_seq);
    release.send(true).unwrap();
    assert_eq!(vec![1], collected_object_seqs(&store).await);
    assert!(!store.catalog.read().unwrap().contains_object(0));
    assert_indexed(io.as_ref(), &[1]).await;
    assert_eq!(
        expected_entries(region_id, &[(id(1, 1), "a1")]),
        read_entries(&store, region_id, 1).await
    );
    assert_eq!(
        Counters {
            reads: 2,
            deleted_objects: 1,
            ..written
        },
        Counters::since(before)
    );
    store.stop().await.unwrap();
}

/// `stop` returns only after the delete in flight completed, and the
/// catalog then holds exactly what the prefix holds, whether the
/// delete succeeded or failed.
async fn stop_waits_for_a_delete_in_flight() {
    for deleted in [true, false] {
        let (io, mut parked) = ParkedIo::parking_creates(memory_store());
        let store = open_over(io.clone(), &eager()).await;
        io.deletes_parked.store(true, Ordering::SeqCst);
        let before = Counters::sample();
        let region_id = region(1);
        append(&store, region_id, "a1").await.unwrap();
        let (object_seq, release) = next_parked_operation(&mut parked).await;
        assert_eq!(0, object_seq);
        // The first poll queues the stop command; the command queued
        // behind it is answered once the stop was handled, and the
        // delete in flight still holds the answer to the stop back.
        let mut stop = Box::pin(store.stop());
        assert!((&mut stop).now_or_never().is_none());
        round_trip_stopping_actor(&store).await;
        assert!((&mut stop).now_or_never().is_none());
        release.send(deleted).unwrap();
        timeout(WAIT, stop).await.unwrap().unwrap();

        let present = if deleted { vec![1] } else { vec![0, 1] };
        assert_eq!(present, object_seqs(io.as_ref()).await);
        let indexed = store
            .catalog
            .read()
            .unwrap()
            .objects_in_order()
            .map(|(object_seq, _)| object_seq)
            .collect::<Vec<_>>();
        assert_eq!(present, indexed);
        assert_indexed(io.as_ref(), &present).await;
        assert!(terminal(&store.terminal_error).is_none());
        assert_eq!(
            expected_entries(region_id, &[(id(1, 1), "a1")]),
            read_entries(&store, region_id, 1).await
        );
        assert_eq!(
            Counters {
                created_objects: 1,
                seal_to_durable: 1,
                sealed_objects: 1,
                object_bytes: one_entry_object(),
                object_entries: 1,
                acknowledged_appends: 1,
                reads: 1,
                deleted_objects: deleted as u64,
                failed_deletes: (!deleted) as u64,
                ..Counters::default()
            },
            Counters::since(before)
        );
    }
}

/// An append that alone runs past the position range of its region
/// is refused; the open batch it sealed first, which holds another
/// region too, is acknowledged, and the store keeps serving.
async fn region_exhausts_its_entry_ids() {
    let store = open(memory_store(), &manual()).await;
    let before = Counters::sample();
    let (region_id, other) = (region(1), region(2));
    let shared = spawn_append_batch(
        &store,
        vec![entry(&store, other, "b1"), entry(&store, region_id, "a1")],
    );
    store.wait_for_admitted_appends(1).await.unwrap();
    let exhausting = (0..POSITION_LIMIT)
        .map(|_| entry(&store, region_id, ""))
        .collect::<Vec<_>>();
    let error = store.append_batch(exhausting).await.unwrap_err();
    assert!(
        matches!(error, Error::WalEntryPositionExhausted { region_id: actual, .. } if actual == region_id),
        "unexpected error: {error:?}"
    );
    let response = timeout(WAIT, shared).await.unwrap().unwrap().unwrap();
    assert_eq!(
        HashMap::from([(other, id(1, 1)), (region_id, id(1, 1))]),
        response.last_entry_ids
    );
    assert!(terminal(&store.terminal_error).is_none());

    let next = spawn_append_batch(&store, vec![entry(&store, region_id, "a2")]);
    store.wait_for_admitted_appends(2).await.unwrap();
    store.seal_open_batch().await.unwrap();
    let response = timeout(WAIT, next).await.unwrap().unwrap().unwrap();
    assert_eq!(Some(&id(2, 1)), response.last_entry_ids.get(&region_id));
    assert_eq!(vec![1, 2], collected_object_seqs(&store).await);
    assert_indexed(store.io.as_ref(), &[1, 2]).await;
    assert_eq!(
        expected_entries(region_id, &[(id(1, 1), "a1"), (id(2, 1), "a2")]),
        read_entries(&store, region_id, 1).await
    );
    assert_eq!(
        expected_entries(other, &[(id(1, 1), "b1")]),
        read_entries(&store, other, 1).await
    );
    assert_eq!(
        Counters {
            created_objects: 2,
            seal_to_durable: 2,
            sealed_objects: 2,
            object_bytes: object_bytes_of(&[(other, "b1"), (region_id, "a1")]) + one_entry_object(),
            object_entries: 3,
            acknowledged_appends: 2,
            reads: 2,
            deleted_objects: 1,
            ..Counters::default()
        },
        Counters::since(before)
    );
    store.stop().await.unwrap();
}

/// Round-trips a command through the actor once `stop` began, when
/// the seal command is refused: the actor refuses the release that
/// `obsolete_all` of a region without entries requests as well, which
/// hides nothing of the regions a case reads.
async fn round_trip_stopping_actor(store: &ObjectStoreLogStore) {
    let region_id = region(9);
    assert_stopped(
        &store
            .obsolete_all(&provider(region_id), region_id)
            .await
            .unwrap_err(),
    );
}

/// Every slot is taken and one more batch waits for a slot when `stop`
/// begins: that batch is dropped; the later objects complete while
/// object 1 stays parked and nothing is acknowledged or indexed; then
/// object 1 releases the acknowledgements in order.
async fn creates_succeed_after_stop_began() {
    let (store, io, mut parked) = open_parking_creates(memory_store(), &eager()).await;
    let before = Counters::sample();
    let region_id = region(1);
    let mut appends = spawn_appends(&store, region_id, MAX_IN_FLIGHT_CREATES + 1).await;
    let mut releases = parked_operations(&mut parked, MAX_IN_FLIGHT_CREATES).await;
    let dropped = appends.pop().unwrap();
    let stop = {
        let store = store.clone();
        tokio::spawn(async move { store.stop().await })
    };
    assert_stopped(&timeout(WAIT, dropped).await.unwrap().unwrap().unwrap_err());
    for object_seq in (2..=MAX_IN_FLIGHT_CREATES as u64).rev() {
        releases.remove(&object_seq).unwrap().send(true).unwrap();
    }
    wait_until(|| Counters::since(before).created_objects == MAX_IN_FLIGHT_CREATES as u64 - 1)
        .await;
    round_trip_stopping_actor(&store).await;
    assert!(appends.iter().all(|append| !append.is_finished()));
    assert_eq!(0, latest(&store, region_id));
    assert_indexed(io.as_ref(), &[0]).await;

    releases.remove(&1).unwrap().send(true).unwrap();
    for (index, append) in appends.into_iter().enumerate() {
        let response = timeout(WAIT, append).await.unwrap().unwrap().unwrap();
        assert_eq!(
            Some(&id(index as u64 + 1, 1)),
            response.last_entry_ids.get(&region_id)
        );
    }
    timeout(WAIT, stop).await.unwrap().unwrap().unwrap();

    // Nothing is collected once stop began.
    let created = MAX_IN_FLIGHT_CREATES as u64;
    let object_seqs_kept = (0..=created).collect::<Vec<_>>();
    assert_eq!(object_seqs_kept, object_seqs(io.as_ref()).await);
    assert_indexed(io.as_ref(), &object_seqs_kept).await;
    assert!(terminal(&store.terminal_error).is_none());
    assert_eq!(
        expected_appends(region_id, created),
        read_entries(&store, region_id, 1).await
    );
    assert_eq!(
        Counters {
            created_objects: created,
            seal_to_durable: created,
            // The dropped batch was sealed but never encoded.
            sealed_objects: created,
            object_bytes: appended_object_bytes(created),
            object_entries: created,
            acknowledged_appends: created,
            reads: 1,
            ..Counters::default()
        },
        Counters::since(before)
    );
}

/// Object 2 is created and object 3 in flight when object 1 fails
/// after `stop` began: every batch receives the stopped error, `stop`
/// waits for object 3, whose late create is an orphan.
async fn create_fails_transiently_after_stop_began_durable() {
    let (store, io, mut parked) = open_parking_creates(memory_store(), &eager()).await;
    let before = Counters::sample();
    let region_id = region(1);
    let appends = spawn_appends(&store, region_id, 3).await;
    let mut releases = parked_operations(&mut parked, 3).await;
    let stop = {
        let store = store.clone();
        tokio::spawn(async move { store.stop().await })
    };
    wait_until(|| store.stopped.load(Ordering::Acquire)).await;
    releases.remove(&2).unwrap().send(true).unwrap();
    wait_until(|| Counters::since(before).created_objects == 1).await;
    releases.remove(&1).unwrap().send(false).unwrap();
    assert_appends_stopped(appends).await;
    assert!(!stop.is_finished());
    assert_indexed(io.as_ref(), &[0]).await;
    assert_eq!(
        Counters {
            created_objects: 1,
            seal_to_durable: 1,
            create_failures: 1,
            sealed_objects: 3,
            object_bytes: 3 * one_entry_object(),
            object_entries: 3,
            ..Counters::default()
        },
        Counters::since(before)
    );

    releases.remove(&3).unwrap().send(true).unwrap();
    timeout(WAIT, stop).await.unwrap().unwrap().unwrap();
    assert_eq!(vec![0, 2, 3], object_seqs(io.as_ref()).await);
    assert!(terminal(&store.terminal_error).is_none());
    assert!(read_entries(&store, region_id, 1).await.is_empty());
    assert_indexed(io.as_ref(), &[0]).await;
    assert_eq!(
        Counters {
            created_objects: 2,
            seal_to_durable: 2,
            create_failures: 1,
            sealed_objects: 3,
            object_bytes: 3 * one_entry_object(),
            object_entries: 3,
            reads: 1,
            ..Counters::default()
        },
        Counters::since(before)
    );
}

/// Object 2 is created and object 3 in flight when object 1 meets
/// another writer after `stop` began: the store is poisoned, every
/// batch receives the stopped error and `stop` still returns.
async fn create_conflicts_after_stop_began() {
    let object_store = memory_store();
    let (store, io, mut parked) = open_parking_creates(object_store.clone(), &eager()).await;
    put_foreign(&object_store, 1, 1).await;
    let before = Counters::sample();
    let region_id = region(1);
    let appends = spawn_appends(&store, region_id, 3).await;
    let mut releases = parked_operations(&mut parked, 3).await;
    let stop = {
        let store = store.clone();
        tokio::spawn(async move { store.stop().await })
    };
    wait_until(|| store.stopped.load(Ordering::Acquire)).await;
    releases.remove(&2).unwrap().send(true).unwrap();
    wait_until(|| Counters::since(before).created_objects == 1).await;
    releases.remove(&1).unwrap().send(true).unwrap();
    assert_appends_stopped(appends).await;
    assert!(matches!(
        terminal(&store.terminal_error).as_deref(),
        Some(Error::WalObjectConflict { .. })
    ));
    assert_read_is_terminal(&store, region_id).await;
    assert!(!stop.is_finished());
    assert_indexed(io.as_ref(), &[0]).await;

    releases.remove(&3).unwrap().send(true).unwrap();
    timeout(WAIT, stop).await.unwrap().unwrap().unwrap();
    assert_read_is_terminal(&store, region_id).await;
    let error = store.latest_entry_id(&provider(region_id)).unwrap_err();
    assert!(
        matches!(unwrap_shared(&error), Error::WalObjectConflict { .. }),
        "unexpected error: {error:?}"
    );
    assert_eq!(vec![0, 1, 2, 3], object_seqs(io.as_ref()).await);
    assert_indexed(io.as_ref(), &[0]).await;
    assert_eq!(
        Counters {
            created_objects: 2,
            seal_to_durable: 2,
            create_conflicts: 1,
            poisoned: 1,
            sealed_objects: 3,
            object_bytes: 3 * one_entry_object(),
            object_entries: 3,
            ..Counters::default()
        },
        Counters::since(before)
    );
}

/// One batch short of the limit leaves no room for the two an admission
/// can seal: the next append is held back and counted as stalled, and it
/// is admitted once object 1 is durable, which records its wait.
async fn append_held_back_by_full_sealed_batches() {
    let (store, io, mut parked) = open_parking_creates(memory_store(), &eager()).await;
    let before = Counters::sample();
    let region_id = region(1);
    let mut appends = spawn_appends(&store, region_id, MAX_SEALED_BATCHES - 1).await;
    appends.push(spawn_append_batch(
        &store,
        vec![entry(&store, region_id, "h1")],
    ));
    let releases = parked_operations(&mut parked, MAX_IN_FLIGHT_CREATES).await;
    wait_until(|| Counters::since(before).stalled_appends == 1).await;
    assert_eq!(0, Counters::since(before).stalled_waits);

    for release in releases.into_values() {
        release.send(true).unwrap();
    }
    for _ in MAX_IN_FLIGHT_CREATES..MAX_SEALED_BATCHES {
        next_parked_operation(&mut parked)
            .await
            .1
            .send(true)
            .unwrap();
    }
    for (index, append) in appends.into_iter().enumerate() {
        let response = timeout(WAIT, append).await.unwrap().unwrap().unwrap();
        assert_eq!(
            Some(&id(index as u64 + 1, 1)),
            response.last_entry_ids.get(&region_id)
        );
    }
    let sealed = MAX_SEALED_BATCHES as u64;
    assert_eq!(
        (1..=sealed).collect::<Vec<_>>(),
        collected_object_seqs(&store).await
    );
    assert_indexed(io.as_ref(), &(1..=sealed).collect::<Vec<_>>()).await;
    assert_eq!(
        Counters {
            created_objects: sealed,
            seal_to_durable: sealed,
            sealed_objects: sealed,
            object_bytes: appended_object_bytes(sealed - 1) + one_entry_object(),
            object_entries: sealed,
            acknowledged_appends: sealed,
            deleted_objects: 1,
            stalled_appends: 1,
            stalled_waits: 1,
            ..Counters::default()
        },
        Counters::since(before)
    );
    store.stop().await.unwrap();
}

/// The `enqueued` configuration under which the second append stalls
/// behind the create of the first.
fn stalling() -> ObjectStoreWalConfig {
    ObjectStoreWalConfig {
        max_unpersisted_bytes: ReadableSize(1),
        ..enqueued(manual())
    }
}

/// What `stall_second_append` leaves in the metrics.
fn stalled_once() -> Counters {
    Counters {
        created_objects: 1,
        sealed_objects: 1,
        object_bytes: one_entry_object(),
        object_entries: 1,
        recoveries: 1,
        stalled_appends: 1,
        ..Counters::default()
    }
}

/// The first stalled append is admitted once the upload completes;
/// the entry it admits puts the backlog at the threshold again, so
/// the next append stalls behind the create it seals, and the stop
/// releases it with the stopped error. Both waits are timed.
async fn stalled_appends_released_by_admission_and_by_a_stop() {
    const SHORT: Duration = Duration::from_millis(20);
    let region_id = region(1);
    let before = Counters::sample();
    let stalled_at = Instant::now();
    let (store, io, mut parked, stalled, release) = stall_second_append(stalling()).await;
    assert_eq!(stalled_once(), Counters::since(before));

    let timer = timer_before(&METRIC_OBJECT_STORE_WAL_STALLED_APPEND_SECONDS);
    let holding_since = Instant::now();
    tokio::time::sleep(SHORT).await;
    let held = holding_since.elapsed();
    release.send(true).unwrap();
    let response = timeout(WAIT, stalled).await.unwrap().unwrap().unwrap();
    assert_eq!(Some(&id(2, 1)), response.last_entry_ids.get(&region_id));
    let admitted = Timed::since(
        &METRIC_OBJECT_STORE_WAL_STALLED_APPEND_SECONDS,
        timer,
        held,
        stalled_at.elapsed(),
    );
    assert_eq!(vec![1], collected_object_seqs(&store).await);

    let stalled_at = Instant::now();
    let refused = spawn_append_batch(&store, vec![entry(&store, region_id, "a3")]);
    let (object_seq, release) = next_parked_operation(&mut parked).await;
    assert_eq!(2, object_seq);
    let timer = timer_before(&METRIC_OBJECT_STORE_WAL_STALLED_APPEND_SECONDS);
    let holding_since = Instant::now();
    tokio::time::sleep(admitted.elapsed + SHORT).await;
    let held = holding_since.elapsed();
    let stop = {
        let store = store.clone();
        tokio::spawn(async move { store.stop().await })
    };
    assert_stopped(&timeout(WAIT, refused).await.unwrap().unwrap().unwrap_err());
    let refused = Timed::since(
        &METRIC_OBJECT_STORE_WAL_STALLED_APPEND_SECONDS,
        timer,
        held,
        stalled_at.elapsed(),
    );
    Timed::assert_pair("stalled append", admitted, refused);

    release.send(true).unwrap();
    timeout(WAIT, stop).await.unwrap().unwrap().unwrap();
    assert_eq!(vec![1, 2], object_seqs(io.as_ref()).await);
    assert_indexed(io.as_ref(), &[1, 2]).await;
    assert!(terminal(&store.terminal_error).is_none());
    assert_eq!(
        expected_entries(region_id, &[(id(1, 1), "a1"), (id(2, 1), "a2")]),
        read_entries(&store, region_id, 1).await
    );
    assert_eq!(
        Counters {
            created_objects: 3,
            seal_to_durable: 2,
            sealed_objects: 2,
            object_bytes: 2 * one_entry_object(),
            object_entries: 2,
            recoveries: 1,
            reads: 1,
            deleted_objects: 1,
            stalled_appends: 2,
            stalled_waits: 2,
            ..Counters::default()
        },
        Counters::since(before)
    );
}

/// The create the stalled append waits for meets another writer,
/// which poisons the `enqueued` store: the append is released with
/// the terminal error and its wait is recorded.
async fn stalled_append_released_by_a_terminal_error() {
    let region_id = region(1);
    let before = Counters::sample();
    let (store, io, _parked, stalled, release) = stall_second_append(stalling()).await;
    assert_eq!(stalled_once(), Counters::since(before));
    let foreign = Header {
        version: FormatVersion::V1,
        object_seq: 1,
        epoch: 1,
        prev: None,
        reclaim_boundary: 0,
    };
    put_object_with_header(&io.inner, foreign, &[]).await;
    release.send(true).unwrap();
    let error = timeout(WAIT, stalled).await.unwrap().unwrap().unwrap_err();
    assert!(
        matches!(unwrap_shared(&error), Error::WalObjectConflict { .. }),
        "unexpected error: {error:?}"
    );
    assert_read_is_terminal(&store, region_id).await;
    let error = store.stop().await.unwrap_err();
    assert!(
        matches!(unwrap_shared(&error), Error::WalObjectConflict { .. }),
        "unexpected error: {error:?}"
    );
    assert_eq!(vec![0, 1], object_seqs(io.as_ref()).await);
    assert_indexed(io.as_ref(), &[0]).await;
    assert_eq!(
        Counters {
            create_conflicts: 1,
            poisoned: 1,
            stalled_waits: 1,
            ..stalled_once()
        },
        Counters::since(before)
    );
}

/// The store is dropped without `stop` while the append is stalled:
/// the actor's teardown releases it and records its wait, and the
/// parked create never runs.
async fn stalled_append_released_by_the_teardown() {
    let before = Counters::sample();
    let (store, io, _parked, stalled, _release) = stall_second_append(stalling()).await;
    assert_eq!(stalled_once(), Counters::since(before));
    assert_indexed(io.as_ref(), &[0]).await;

    stalled.abort();
    drop(store);
    wait_until(|| LIVE_ACTORS.load(Ordering::SeqCst) == 0).await;
    assert_eq!(vec![0], object_seqs(io.as_ref()).await);
    assert_indexed(io.as_ref(), &[0]).await;
    assert_eq!(
        Counters {
            stalled_waits: 1,
            ..stalled_once()
        },
        Counters::since(before)
    );
}

/// Every fetch of recovery and of a read parks until the case releases
/// it, which is how the recovery and read timers are read for the
/// durations they recorded. Each is observed around two holds, the
/// second longer than anything the first observations took.
async fn object_store_answers_slowly() {
    const SHORT: Duration = Duration::from_millis(20);
    let object_store = memory_store();
    put_entry(&object_store, 0, "a0").await;
    let (io, mut parked) = ParkedIo::over(object_store);
    let before = Counters::sample();
    let region_id = region(1);
    let mut recoveries = Vec::new();
    let mut reads = Vec::new();
    let mut hold = SHORT;
    for objects in 1..=2 {
        let timer = timer_before(&METRIC_OBJECT_STORE_WAL_RECOVERY_SECONDS);
        let started_at = Instant::now();
        let opening = {
            let io = io.clone();
            tokio::spawn(async move { open_io(io, &eager()).await })
        };
        // Every object is short enough to be read whole, and every
        // such read parks.
        let releases = parked_operations(&mut parked, objects).await;
        let parked_at = Instant::now();
        tokio::time::sleep(hold).await;
        let held = parked_at.elapsed();
        for release in releases.into_values() {
            release.send(true).unwrap();
        }
        let store = timeout(WAIT, opening).await.unwrap().unwrap().unwrap();
        recoveries.push(Timed::since(
            &METRIC_OBJECT_STORE_WAL_RECOVERY_SECONDS,
            timer,
            held,
            started_at.elapsed(),
        ));

        io.range_reads_parked.store(true, Ordering::SeqCst);
        let timer = timer_before(&METRIC_OBJECT_STORE_WAL_READ_SECONDS);
        let started_at = Instant::now();
        let reading = {
            let store = store.clone();
            tokio::spawn(async move { read_entries(&store, region_id, 1).await })
        };
        let (object_seq, release) = next_parked_operation(&mut parked).await;
        assert_eq!(0, object_seq);
        let parked_at = Instant::now();
        tokio::time::sleep(hold).await;
        let held = parked_at.elapsed();
        release.send(true).unwrap();
        let entries = timeout(WAIT, reading).await.unwrap().unwrap();
        reads.push(Timed::since(
            &METRIC_OBJECT_STORE_WAL_READ_SECONDS,
            timer,
            held,
            started_at.elapsed(),
        ));
        io.range_reads_parked.store(false, Ordering::SeqCst);
        assert_eq!(expected_entries(region_id, &[(id(0, 1), "a0")]), entries);
        store.stop().await.unwrap();
        hold = recoveries[0].elapsed.max(reads[0].elapsed) + SHORT;
    }
    Timed::assert_pair("recovery", recoveries[0], recoveries[1]);
    Timed::assert_pair("read", reads[0], reads[1]);
    assert_indexed(io.as_ref(), &[0, 1, 2]).await;
    assert_eq!(
        Counters {
            created_objects: 2,
            recovered_objects: 3,
            recoveries: 2,
            reads: 2,
            ..Counters::default()
        },
        Counters::since(before)
    );
}
