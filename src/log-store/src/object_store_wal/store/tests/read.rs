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

/// The entries of region 1 that [`put_object_per_entry`] wrote to the
/// objects `object_seqs`.
fn object_entries(object_seqs: impl IntoIterator<Item = u64>) -> Vec<Entry> {
    object_seqs
        .into_iter()
        .map(|object_seq| {
            let entry_id = object_seq + 1;
            Entry::Naive(NaiveEntry {
                provider: provider(region(1)),
                region_id: region(1),
                entry_id,
                data: format!("e{entry_id}").into_bytes(),
            })
        })
        .collect()
}

/// Writes objects 0 to `objects - 1`, object `n` with entry `n + 1` of
/// region 1.
async fn put_object_per_entry(object_store: &ObjectStore, objects: u64) {
    for object_seq in 0..objects {
        put_object(object_store, object_seq, region(1), &[object_seq + 1]).await;
    }
}

#[tokio::test]
async fn test_store_reads_only_region_segments_in_entry_order() {
    let _serialized = SERIALIZED.lock().await;
    let object_store = memory_store();
    let mut expected_ranges = HashMap::<_, Vec<_>>::new();
    for (seq, first) in [(1, 10), (3, 30), (7, 70)] {
        let records = [region(2), region(1)]
            .into_iter()
            .flat_map(|region_id| {
                (first..first + 3).map(move |entry_id| Record {
                    region_id,
                    entry_id,
                    payload: Bytes::from(format!("r{}-e{entry_id}", region_id.region_number())),
                })
            })
            .collect::<Vec<_>>();
        put_records(&object_store, seq, &records).await;
        let bytes = object_store
            .read(&object_path(&object_store, seq))
            .await
            .unwrap()
            .to_vec();
        for entry in footer_of(&bytes).1 {
            expected_ranges.entry(entry.region_id).or_default().push((
                seq,
                entry.segment_offset,
                entry.segment_len,
            ));
        }
    }
    let (io, reads) = RecordingIo::over(object_store);
    let store = open_io(io, &eager()).await.unwrap();
    for number in [1, 2] {
        reads.lock().unwrap().clear();
        let entries = read_entries(&store, region(number), 11).await;
        let ids = [11, 12, 30, 31, 32, 70, 71, 72];
        let expected = ids
            .into_iter()
            .map(|entry_id| {
                Entry::Naive(NaiveEntry {
                    provider: provider(region(number)),
                    region_id: region(number),
                    entry_id,
                    data: format!("r{number}-e{entry_id}").into_bytes(),
                })
            })
            .collect::<Vec<_>>();
        assert_eq!(expected, entries);
        // Segments are fetched concurrently, so in no particular order.
        let mut reads = reads.lock().unwrap().clone();
        reads.sort_unstable();
        assert_eq!(expected_ranges[&region(number)], reads);
    }
    reads.lock().unwrap().clear();
    assert_eq!(
        Vec::<Entry>::new(),
        read_entries(&store, region(1), 73).await
    );
    assert_eq!(
        Vec::<Entry>::new(),
        read_entries(&store, region(3), 0).await
    );
    assert!(reads.lock().unwrap().is_empty());
    assert_eq!(
        vec![provider(region(1)), provider(region(2))],
        store.list_namespaces().await.unwrap()
    );
    store.create_namespace(&provider(region(3))).await.unwrap();
    store.delete_namespace(&provider(region(1))).await.unwrap();
    assert_eq!(
        vec![provider(region(1)), provider(region(2))],
        store.list_namespaces().await.unwrap()
    );
    store.stop().await.unwrap();
}

#[tokio::test]
async fn test_store_obsolete_hides_entries_from_read_only() {
    let _serialized = SERIALIZED.lock().await;
    let object_store = memory_store();
    put_object(&object_store, 0, region(1), &[10, 11, 12]).await;
    put_object(&object_store, 1, region(1), &[20]).await;
    put_object(&object_store, 2, region(2), &[10]).await;
    let store = open(object_store.clone(), &eager()).await;
    let p = provider(region(1));
    let all = expected_entries(
        region(1),
        &[(10, "e10"), (11, "e11"), (12, "e12"), (20, "e20")],
    );
    store.obsolete(&p, region(1), 9).await.unwrap();
    assert_eq!(all, read_entries(&store, region(1), 0).await);
    store.obsolete(&p, region(1), 11).await.unwrap();
    let remaining = expected_entries(region(1), &[(12, "e12"), (20, "e20")]);
    assert_eq!(remaining, read_entries(&store, region(1), 0).await);
    assert_eq!(
        expected_entries(region(1), &[(20, "e20")]),
        read_entries(&store, region(1), 20).await
    );
    assert_eq!(20, latest(&store, region(1)));
    store.obsolete(&p, region(1), 10).await.unwrap();
    assert_eq!(remaining, read_entries(&store, region(1), 0).await);
    store.stop().await.unwrap();

    // A watermark is kept in memory only.
    let reopened = open(object_store.clone(), &eager()).await;
    assert_eq!(all, read_entries(&reopened, region(1), 0).await);
    reopened.obsolete(&p, region(1), 20).await.unwrap();
    assert_eq!(
        Vec::<Entry>::new(),
        read_entries(&reopened, region(1), 0).await
    );
    assert_eq!(20, latest(&reopened, region(1)));

    // A release in full survives the restart, and a later watermark does
    // not move it down.
    reopened.obsolete_all(&p, region(1)).await.unwrap();
    reopened.obsolete(&p, region(1), 0).await.unwrap();
    assert_eq!(
        Vec::<Entry>::new(),
        read_entries(&reopened, region(1), 0).await
    );
    assert_eq!(20, latest(&reopened, region(1)));
    reopened.stop().await.unwrap();
    let reopened = open(object_store, &eager()).await;
    assert_eq!(
        Vec::<Entry>::new(),
        read_entries(&reopened, region(1), 0).await
    );
    reopened.obsolete(&p, region(1), 0).await.unwrap();
    assert_eq!(
        Vec::<Entry>::new(),
        read_entries(&reopened, region(1), 0).await
    );
    assert_eq!(
        expected_entries(region(2), &[(10, "e10")]),
        read_entries(&reopened, region(2), 0).await
    );
    reopened.stop().await.unwrap();
}

/// The entries of each of `regions` that one read of all of them yields, or
/// the error of the region.
async fn collect_regions(
    mut stream: SendableRegionEntryStream<'static, Entry, Error>,
    regions: impl IntoIterator<Item = u32>,
) -> Vec<Result<Vec<Entry>>> {
    let mut read: BTreeMap<_, _> = regions
        .into_iter()
        .map(|n| (region(n), Ok(vec![])))
        .collect();
    while let Some((region_id, entries)) = timeout(WAIT, stream.next()).await.unwrap() {
        let all = read.get_mut(&region_id).unwrap();
        match (all.as_mut(), entries) {
            (Ok(all), Ok(entries)) => all.extend(entries),
            (Ok(_), Err(error)) => *all = Err(error),
            (Err(_), _) => {}
        }
    }
    read.into_values().collect()
}

/// The regions 1 to `regions`, each to read from entry `start`.
fn starts_of(regions: u32, start: EntryId) -> Vec<(RegionId, Provider, EntryId)> {
    let regions = (1..=regions).map(region);
    regions.map(|id| (id, provider(id), start)).collect()
}

/// Reads `objects` objects that each hold a segment of each of `regions`
/// regions with probability `density`, once every region that `is_obsolete`
/// names is obsolete.
async fn assert_reads_regions_as_single_reads_do(
    (regions, objects, density): (u32, u64, f64),
    is_obsolete: fn(u32) -> bool,
) {
    let object_store = memory_store();
    let mut rng = StdRng::seed_from_u64(0);
    for seq in 0..objects {
        let records = (1..=regions)
            .filter(|_| rng.random_bool(density))
            .flat_map(|number| (1..=3).map(move |i| (region(number), seq * 10 + i)))
            .map(|(region_id, entry_id)| Record {
                region_id,
                entry_id,
                payload: Bytes::from(format!("{region_id}-{entry_id}")),
            })
            .collect::<Vec<_>>();
        put_records(&object_store, seq, &records).await;
    }
    let (io, reads) = RecordingIo::over(object_store);
    let store = open_io(io, &eager()).await.unwrap();
    for number in (1..=regions).filter(|number| is_obsolete(*number)) {
        let provider = provider(region(number));
        store
            .obsolete(&provider, region(number), objects * 10)
            .await
            .unwrap();
    }
    for start in [0, objects / 2 * 10 + 1] {
        // The regions start at different entries of a segment.
        let mut starts = starts_of(regions, start);
        for (region_id, _, start) in &mut starts {
            *start += EntryId::from(region_id.region_number() % 3);
        }
        reads.lock().unwrap().clear();
        let mut expected = Vec::new();
        for (region_id, _, start) in &starts {
            expected.push(read_entries(&store, *region_id, *start).await);
        }
        let objects = reads
            .lock()
            .unwrap()
            .drain(..)
            .map(|read| read.0)
            .collect::<BTreeSet<_>>();
        let stream = store.read_regions(starts).await;
        let entries = collect_regions(stream.unwrap(), 1..=regions).await;
        assert_eq!(
            expected,
            entries.into_iter().map(Result::unwrap).collect::<Vec<_>>()
        );
        // Each object that single reads fetch from is fetched from once.
        let mut reads = reads
            .lock()
            .unwrap()
            .iter()
            .map(|read| read.0)
            .collect::<Vec<_>>();
        reads.sort_unstable();
        assert_eq!(objects.into_iter().collect::<Vec<_>>(), reads);
    }
    store.stop().await.unwrap();
}

#[tokio::test]
async fn test_store_reads_regions_as_single_reads_do() {
    let _serialized = SERIALIZED.lock().await;
    assert_reads_regions_as_single_reads_do((225, 3, 1.0), |n| n % 2 == 0).await;
    assert_reads_regions_as_single_reads_do((12, 40, 0.3), |n| n == 5).await;
    assert_reads_regions_as_single_reads_do((5, 40, 0.8), |_| false).await;
}

#[tokio::test]
async fn test_store_read_of_regions_fails_only_regions_in_a_bad_segment() {
    let _serialized = SERIALIZED.lock().await;
    assert_bad_segments_fail_their_regions(CorruptedSegmentAction::Skip, false).await;
    assert_bad_segments_fail_their_regions(CorruptedSegmentAction::Fail, true).await;
}

async fn assert_bad_segments_fail_their_regions(
    on_corrupted: CorruptedSegmentAction,
    panics: bool,
) {
    let object_store = memory_store();
    // The segment of region 2 in object 0 is corrupted.
    let corrupted = write_corrupted_segment(&object_store).await.1.remove(1);
    // Regions 3 and 6 share the object whose request fails.
    let shared = [3, 6].map(|number| Record {
        region_id: region(number),
        entry_id: 20,
        payload: Bytes::from_static(b"e20"),
    });
    put_records(&object_store, 2, &shared).await;
    put_object(&object_store, 3, region(4), &[30]).await;
    put_object(&object_store, 4, region(1), &[40]).await;
    // The read of region 3 ends before its corrupted segment in object 5.
    put_object(&object_store, 5, region(3), &[50]).await;
    corrupt_object(&object_store, &object_path(&object_store, 5), |bytes| {
        bytes[HEADER_LEN] ^= 1;
    })
    .await;
    let (io, reads) = RecordingIo::over(object_store);
    let store = open_over(io.clone(), &on_corruption(on_corrupted, eager())).await;
    reads.lock().unwrap().clear();
    if panics {
        *io.panic_range_read_of.lock().unwrap() = Some(2);
    } else {
        *io.fail_range_read_at.lock().unwrap() = Some((2, HEADER_LEN as u64));
    }
    let mut starts = starts_of(6, 0);
    starts[4].1 = Provider::object_store_provider(region(5), "another/prefix".to_string());
    let stream = store.read_regions(starts).await.unwrap();
    let mut read = collect_regions(stream, 1..=6).await;
    for error in [read.remove(5), read.remove(2)].map(Result::unwrap_err) {
        let Error::ObjectStoreWal { source, .. } = &error else {
            panic!("unexpected error: {error:?}");
        };
        let (is_cause, hint) = if panics {
            let is_cause = matches!(**source, Error::WalSegmentFetch { .. });
            (is_cause, RetryHint::NonRetryable)
        } else {
            let is_cause = matches!(**source, Error::WalObjectStore { .. });
            (is_cause, RetryHint::Retryable)
        };
        assert!(is_cause, "{error:?}");
        assert_eq!(hint, error.retry_hint());
    }
    assert!(store.wal_holes(&provider(region(3))).unwrap().is_empty());
    let mismatched = read.pop().unwrap();
    assert!(matches!(mismatched, Err(Error::MismatchedWalPrefix { .. })));
    assert_eq!(
        expected_entries(region(4), &[(30, "e30")]),
        read.pop().unwrap().unwrap()
    );
    let skipped = read.pop().unwrap();
    let holes = store.wal_holes(&provider(region(2))).unwrap();
    if on_corrupted == CorruptedSegmentAction::Skip {
        assert_eq!(
            expected_entries(region(2), &[(10, "e10")]),
            skipped.unwrap()
        );
        assert_eq!(1, holes.len());
    } else {
        assert!(matches!(skipped, Err(Error::InvalidWalObject { .. })));
        assert!(holes.is_empty());
    }
    assert_eq!(
        expected_entries(region(1), &[(1, "a1"), (40, "e40")]),
        read.pop().unwrap().unwrap()
    );
    // Only the corrupted segment is fetched again.
    let refetched = (0, corrupted.segment_offset, corrupted.segment_len);
    assert_eq!([refetched], range_reads_of(&reads, 0)[1..]);
    store.stop().await.unwrap();
}

/// The range reads of object `object_seq` among `reads`, in the order
/// they were issued.
fn range_reads_of(reads: &RangeReads, object_seq: u64) -> Vec<(u64, u64, u64)> {
    reads
        .lock()
        .unwrap()
        .iter()
        .filter(|read| read.0 == object_seq)
        .copied()
        .collect()
}

#[tokio::test]
async fn test_store_skips_a_corrupted_segment_and_records_a_hole() {
    let _serialized = SERIALIZED.lock().await;
    let object_store = memory_store();
    let (path, footer) = write_corrupted_segment(&object_store).await;
    let (io, reads) = RecordingIo::over(object_store);
    let store = open_over(io, &eager()).await;
    assert_eq!(
        CorruptedSegmentAction::Skip,
        store.config.on_corrupted_segment
    );
    let skipped = METRIC_OBJECT_STORE_WAL_SKIPPED_SEGMENTS_TOTAL.get();

    // Recovery indexes the object; a read of the other region and one of
    // the later object of the damaged region are unaffected.
    assert_eq!(
        expected_entries(region(1), &[(1, "a1")]),
        read_entries(&store, region(1), 0).await
    );
    assert_eq!(
        expected_entries(region(2), &[(10, "e10")]),
        read_entries(&store, region(2), 10).await
    );
    assert!(store.wal_holes(&provider(region(2))).unwrap().is_empty());
    assert_eq!(
        skipped,
        METRIC_OBJECT_STORE_WAL_SKIPPED_SEGMENTS_TOTAL.get()
    );

    // A read across the damaged segment fetches it twice, continues with
    // the next object and records the hole.
    reads.lock().unwrap().clear();
    assert_eq!(
        expected_entries(region(2), &[(10, "e10")]),
        read_entries(&store, region(2), 0).await
    );
    let corrupt = (0, footer[1].segment_offset, footer[1].segment_len);
    assert_eq!(vec![corrupt, corrupt], range_reads_of(&reads, 0));
    let hole = WalHole {
        path,
        object_seq: 0,
        min_entry_id: 1,
        max_entry_id: 1,
    };
    assert_eq!(
        vec![hole.clone()],
        store.wal_holes(&provider(region(2))).unwrap()
    );
    assert!(store.wal_holes(&provider(region(1))).unwrap().is_empty());
    assert_eq!(
        skipped + 1,
        METRIC_OBJECT_STORE_WAL_SKIPPED_SEGMENTS_TOTAL.get()
    );

    // Every read across the segment skips it again; the hole is one.
    assert_eq!(
        expected_entries(region(2), &[(10, "e10")]),
        read_entries(&store, region(2), 0).await
    );
    assert_eq!(vec![hole], store.wal_holes(&provider(region(2))).unwrap());
    assert_eq!(
        skipped + 2,
        METRIC_OBJECT_STORE_WAL_SKIPPED_SEGMENTS_TOTAL.get()
    );
    store.stop().await.unwrap();
}

#[tokio::test]
async fn test_store_corrupted_segment_fails_the_read_that_decodes_it() {
    let _serialized = SERIALIZED.lock().await;
    let object_store = memory_store();
    let (path, footer) = write_corrupted_segment(&object_store).await;
    let (io, reads) = RecordingIo::over(object_store);
    let config = on_corruption(CorruptedSegmentAction::Fail, eager());
    let store = open_over(io, &config).await;
    let skipped = METRIC_OBJECT_STORE_WAL_SKIPPED_SEGMENTS_TOTAL.get();
    assert_eq!(1, latest(&store, region(1)));
    assert_eq!(10, latest(&store, region(2)));
    reads.lock().unwrap().clear();
    assert_eq!(
        expected_entries(region(1), &[(1, "a1")]),
        read_entries(&store, region(1), 0).await
    );
    assert_eq!(
        vec![(0, footer[0].segment_offset, footer[0].segment_len)],
        *reads.lock().unwrap()
    );
    assert_eq!(
        expected_entries(region(2), &[(10, "e10")]),
        read_entries(&store, region(2), 10).await
    );
    reads.lock().unwrap().clear();
    let error = store
        .read(&provider(region(2)), 0)
        .await
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap_err();
    assert_invalid_object(
        &error,
        &path,
        &format!("segment of region {} checksum mismatch", region(2)),
    );
    let corrupt = (0, footer[1].segment_offset, footer[1].segment_len);
    assert_eq!(vec![corrupt, corrupt], range_reads_of(&reads, 0));
    assert!(store.wal_holes(&provider(region(2))).unwrap().is_empty());
    assert_eq!(
        skipped,
        METRIC_OBJECT_STORE_WAL_SKIPPED_SEGMENTS_TOTAL.get()
    );
    store.stop().await.unwrap();
}

/// The stored bytes of a compressed segment that differ from what was
/// written, and a block that is stored intact but decodes to other bytes,
/// are handled as any other damaged segment.
#[tokio::test]
async fn test_store_handles_a_damaged_compressed_segment_as_any_other() {
    let _serialized = SERIALIZED.lock().await;
    let object_store = memory_store();
    let store = open(object_store.clone(), &eager()).await;
    let (region_id, long) = (region(1), "a".repeat(10_000));
    append(&store, region_id, &long).await.unwrap();
    store.stop().await.unwrap();
    let path = object_path(&object_store, 1);
    let intact = object_store.read(&path).await.unwrap().to_vec();
    let segment = footer_of(&intact).1.remove(0);
    assert!(segment.saved_len() > 0);
    let request = (1, segment.segment_offset, segment.segment_len);
    // The last byte is a literal of the block, so the damaged block still
    // decodes to the raw length.
    let last = (segment.segment_offset + segment.segment_len - 1) as usize;
    let mut damaged = intact.clone();
    damaged[last] ^= 1;
    let mut wrong_block = damaged.clone();
    refresh_stored_checksums(&mut wrong_block);

    for on_corrupted_segment in [CorruptedSegmentAction::Skip, CorruptedSegmentAction::Fail] {
        let config = on_corruption(on_corrupted_segment, eager());
        for (stored, reason) in [
            (&damaged, format!("segment of region {region_id} checksum")),
            (
                &wrong_block,
                format!("raw segment of region {region_id} checksum"),
            ),
        ] {
            object_store.write(&path, stored.clone()).await.unwrap();
            let (io, reads) = RecordingIo::over(object_store.clone());
            let store = open_over(io, &config).await;
            reads.lock().unwrap().clear();
            let read = store.read(&provider(region_id), 0).await.unwrap();
            let read = read.try_collect::<Vec<_>>().await;
            assert_eq!(vec![request, request], range_reads_of(&reads, 1));
            let holes = store.wal_holes(&provider(region_id)).unwrap();
            if on_corrupted_segment == CorruptedSegmentAction::Skip {
                assert!(read.unwrap().iter().all(Vec::is_empty));
                assert_eq!(1, holes.len());
            } else {
                assert_invalid_object(&read.unwrap_err(), &path, &reason);
                assert!(holes.is_empty());
            }
            store.stop().await.unwrap();
        }

        // Only the first download is damaged.
        object_store.write(&path, intact.clone()).await.unwrap();
        let (io, reads) = RecordingIo::over(object_store.clone());
        let store = open_over(io.clone(), &config).await;
        reads.lock().unwrap().clear();
        io.damage_next_range_read.store(true, Ordering::Relaxed);
        assert_eq!(
            expected_entries(region_id, &[(id(1, 1), &long)]),
            read_entries(&store, region_id, 0).await
        );
        assert_eq!(vec![request, request], range_reads_of(&reads, 1));
        assert!(store.wal_holes(&provider(region_id)).unwrap().is_empty());
        store.stop().await.unwrap();
    }
}

#[tokio::test]
async fn test_store_reads_a_segment_whose_first_download_was_damaged() {
    let _serialized = SERIALIZED.lock().await;
    for on_corrupted_segment in [CorruptedSegmentAction::Skip, CorruptedSegmentAction::Fail] {
        let object_store = memory_store();
        put_object(&object_store, 0, region(1), &[1, 2]).await;
        let (io, reads) = RecordingIo::over(object_store);
        let config = on_corruption(on_corrupted_segment, eager());
        let store = open_over(io.clone(), &config).await;
        let skipped = METRIC_OBJECT_STORE_WAL_SKIPPED_SEGMENTS_TOTAL.get();

        // The first download of the segment is damaged, the second is
        // not: the read sees the entries and records no hole.
        reads.lock().unwrap().clear();
        io.damage_next_range_read.store(true, Ordering::Relaxed);
        assert_eq!(
            expected_entries(region(1), &[(1, "e1"), (2, "e2")]),
            read_entries(&store, region(1), 0).await
        );
        assert_eq!(2, reads.lock().unwrap().len());
        assert!(store.wal_holes(&provider(region(1))).unwrap().is_empty());
        assert_eq!(
            skipped,
            METRIC_OBJECT_STORE_WAL_SKIPPED_SEGMENTS_TOTAL.get()
        );
        store.stop().await.unwrap();
    }
}

#[tokio::test]
async fn test_store_failed_segment_fetch_fails_the_read() {
    let _serialized = SERIALIZED.lock().await;
    for on_corrupted_segment in [CorruptedSegmentAction::Skip, CorruptedSegmentAction::Fail] {
        let object_store = memory_store();
        put_object(&object_store, 0, region(1), &[1]).await;
        let path = object_path(&object_store, 0);
        let (io, _) = RecordingIo::over(object_store.clone());
        let config = on_corruption(on_corrupted_segment, eager());
        let store = open_over(io, &config).await;
        let skipped = METRIC_OBJECT_STORE_WAL_SKIPPED_SEGMENTS_TOTAL.get();

        object_store.delete(&path).await.unwrap();
        let error = store
            .read(&provider(region(1)), 0)
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap_err();
        assert!(
            matches!(&error, Error::WalObjectStore { path: actual, .. } if *actual == path),
            "unexpected error: {error:?}"
        );
        assert!(store.wal_holes(&provider(region(1))).unwrap().is_empty());
        assert_eq!(
            skipped,
            METRIC_OBJECT_STORE_WAL_SKIPPED_SEGMENTS_TOTAL.get()
        );
        store.stop().await.unwrap();
    }
}

/// Opens a store over [`put_object_per_entry`] objects, releasing every
/// read of recovery; range reads park from then on.
async fn open_parking_range_reads(
    objects: u64,
) -> (
    Arc<ObjectStoreLogStore>,
    Arc<ParkedIo>,
    mpsc::UnboundedReceiver<(u64, oneshot::Sender<bool>)>,
) {
    let object_store = memory_store();
    put_object_per_entry(&object_store, objects).await;
    let (io, mut parked) = ParkedIo::over(object_store);
    let mut opening = {
        let io = io.clone();
        tokio::spawn(async move { open_io(io, &eager()).await })
    };
    let store = loop {
        tokio::select! {
            opened = &mut opening => break opened.unwrap().unwrap(),
            Some((_, release)) = parked.recv() => release.send(true).unwrap(),
        }
    };
    io.range_reads_parked.store(true, Ordering::SeqCst);
    io.max_in_flight.store(0, Ordering::SeqCst);
    (store, io, parked)
}

async fn next_batch(stream: &mut SendableEntryStream<'static, Entry, Error>) -> Vec<Entry> {
    timeout(WAIT, stream.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
}

#[tokio::test]
async fn test_store_read_prefetches_up_to_the_depth_in_order() {
    let _serialized = SERIALIZED.lock().await;
    let depth = READ_PREFETCH_DEPTH as u64;
    let objects = depth + 4;
    let (store, io, mut parked) = open_parking_range_reads(objects).await;
    let reads = METRIC_OBJECT_STORE_WAL_READ_SECONDS.get_sample_count();
    let mut stream = store.read(&provider(region(1)), 0).await.unwrap();

    // The first poll starts the fetches of the first `depth` objects.
    assert!(stream.next().now_or_never().is_none());
    let mut wave = parked_operations(&mut parked, READ_PREFETCH_DEPTH).await;
    assert_eq!(
        (0..depth).collect::<BTreeSet<_>>(),
        wave.keys().copied().collect()
    );
    assert_nothing_parks(&mut parked).await;

    // Later objects complete first: they wait for object 0 and still
    // count toward the depth.
    for object_seq in (1..depth).rev() {
        wave.remove(&object_seq).unwrap().send(true).unwrap();
    }
    wait_until(|| io.in_flight.load(Ordering::SeqCst) == 1).await;
    assert!(stream.next().now_or_never().is_none());
    assert_nothing_parks(&mut parked).await;
    wave.remove(&0).unwrap().send(true).unwrap();
    assert_eq!(object_entries([0]), next_batch(&mut stream).await);

    // No fetch starts while the caller holds the entries of object 0;
    // each later poll starts the fetch of the next object.
    assert_nothing_parks(&mut parked).await;
    let rest = tokio::spawn(stream.try_collect::<Vec<_>>());
    let refills = parked_operations(&mut parked, (objects - depth) as usize).await;
    assert_eq!(
        (depth..objects).collect::<BTreeSet<_>>(),
        refills.keys().copied().collect()
    );
    for release in refills.into_values() {
        release.send(true).unwrap();
    }
    let rest = timeout(WAIT, rest).await.unwrap().unwrap().unwrap();
    assert_eq!(
        object_entries(1..objects),
        rest.into_iter().flatten().collect::<Vec<_>>()
    );
    assert_eq!(READ_PREFETCH_DEPTH, io.max_in_flight.load(Ordering::SeqCst));
    assert_eq!(
        reads + 1,
        METRIC_OBJECT_STORE_WAL_READ_SECONDS.get_sample_count()
    );
    store.stop().await.unwrap();
}

#[tokio::test]
async fn test_store_read_of_regions_fetches_up_to_its_depth() {
    let _serialized = SERIALIZED.lock().await;
    let depth = prefetch::REGIONS_PREFETCH_DEPTH;
    let (store, _, mut parked) = open_parking_range_reads(depth as u64 + 1).await;
    let mut stream = store.read_regions(starts_of(1, 0)).await.unwrap();
    assert!(stream.next().now_or_never().is_none());
    parked_operations(&mut parked, depth).await;
    assert_nothing_parks(&mut parked).await;
    store.stop().await.unwrap();
}

#[tokio::test]
async fn test_store_read_fails_at_a_prefetched_object_in_order() {
    let _serialized = SERIALIZED.lock().await;
    let depth = READ_PREFETCH_DEPTH as u64;
    let objects = depth + 4;
    let failed = 5;
    let (store, io, mut parked) = open_parking_range_reads(objects).await;
    let reads = METRIC_OBJECT_STORE_WAL_READ_SECONDS.get_sample_count();
    let mut stream = store.read(&provider(region(1)), 0).await.unwrap();
    assert!(stream.next().now_or_never().is_none());
    let mut wave = parked_operations(&mut parked, READ_PREFETCH_DEPTH).await;

    // The fetch of object 5 fails before any earlier fetch completes.
    wave.remove(&failed).unwrap().send(false).unwrap();
    wait_until(|| io.in_flight.load(Ordering::SeqCst) == READ_PREFETCH_DEPTH - 1).await;
    for release in wave.into_values() {
        release.send(true).unwrap();
    }
    let mut refills = Vec::new();
    for object_seq in 0..failed {
        assert_eq!(object_entries([object_seq]), next_batch(&mut stream).await);
        if object_seq > 0 {
            refills.push(next_parked_operation(&mut parked).await);
        }
    }
    let error = timeout(WAIT, stream.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap_err();
    assert!(
        matches!(&error, Error::WalObjectStore { operation: "read", path, .. }
                if *path == io.object_path(failed)),
        "unexpected error: {error:?}"
    );
    assert!(timeout(WAIT, stream.next()).await.unwrap().is_none());

    // The fetches started meanwhile are abandoned.
    assert_eq!(
        (depth..objects).collect::<Vec<_>>(),
        refills
            .iter()
            .map(|(object_seq, _)| *object_seq)
            .collect::<Vec<_>>()
    );
    for (_, mut release) in refills {
        timeout(WAIT, release.closed()).await.unwrap();
    }
    assert_nothing_parks(&mut parked).await;
    assert_eq!(
        reads,
        METRIC_OBJECT_STORE_WAL_READ_SECONDS.get_sample_count()
    );
    store.stop().await.unwrap();
}

#[tokio::test]
async fn test_store_read_skips_prefetched_collected_and_corrupted_objects() {
    let _serialized = SERIALIZED.lock().await;
    let objects = READ_PREFETCH_DEPTH as u64 + 4;
    let (corrupted, collected) = (3, 9);
    let object_store = memory_store();
    put_object_per_entry(&object_store, objects).await;
    let path = object_path(&object_store, corrupted);
    let bytes = object_store.read(&path).await.unwrap().to_vec();
    let segment = footer_of(&bytes).1.remove(0);
    corrupt_object(&object_store, &path, |bytes| {
        bytes[(segment.segment_offset + segment.segment_len - 1) as usize] ^= 1;
    })
    .await;
    let store = open(object_store.clone(), &eager()).await;
    assert_eq!(
        CorruptedSegmentAction::Skip,
        store.config.on_corrupted_segment
    );
    let skipped = METRIC_OBJECT_STORE_WAL_SKIPPED_SEGMENTS_TOTAL.get();

    // A collection removes object 9 after the read listed it.
    let stream = store.read(&provider(region(1)), 0).await.unwrap();
    store.catalog.write().unwrap().remove_object(collected);
    object_store
        .delete(&object_path(&object_store, collected))
        .await
        .unwrap();
    let entries = timeout(WAIT, stream.try_collect::<Vec<_>>())
        .await
        .unwrap()
        .unwrap()
        .into_iter()
        .flatten()
        .collect::<Vec<_>>();
    assert_eq!(
        object_entries((0..objects).filter(|seq| ![corrupted, collected].contains(seq))),
        entries
    );
    assert_eq!(
        vec![WalHole {
            path,
            object_seq: corrupted,
            min_entry_id: corrupted + 1,
            max_entry_id: corrupted + 1,
        }],
        store.wal_holes(&provider(region(1))).unwrap()
    );
    assert_eq!(
        skipped + 1,
        METRIC_OBJECT_STORE_WAL_SKIPPED_SEGMENTS_TOTAL.get()
    );
    store.stop().await.unwrap();
}

#[tokio::test]
async fn test_store_dropped_read_abandons_its_prefetches() {
    let _serialized = SERIALIZED.lock().await;
    let objects = READ_PREFETCH_DEPTH as u64 + 4;
    let (store, _io, mut parked) = open_parking_range_reads(objects).await;
    let reads = METRIC_OBJECT_STORE_WAL_READ_SECONDS.get_sample_count();
    let mut stream = store.read(&provider(region(1)), 0).await.unwrap();
    assert!(stream.next().now_or_never().is_none());
    let mut wave = parked_operations(&mut parked, READ_PREFETCH_DEPTH).await;
    wave.remove(&0).unwrap().send(true).unwrap();
    assert_eq!(object_entries([0]), next_batch(&mut stream).await);

    drop(stream);
    for (_, mut release) in wave {
        timeout(WAIT, release.closed()).await.unwrap();
    }
    assert_nothing_parks(&mut parked).await;
    assert_eq!(
        reads,
        METRIC_OBJECT_STORE_WAL_READ_SECONDS.get_sample_count()
    );
    store.stop().await.unwrap();
}

#[tokio::test]
async fn test_store_read_fails_at_a_panicking_fetch() {
    let _serialized = SERIALIZED.lock().await;
    let object_store = memory_store();
    put_object_per_entry(&object_store, 3).await;
    let (io, _) = RecordingIo::over(object_store);
    let store = open_over(io.clone(), &eager()).await;
    *io.panic_range_read_of.lock().unwrap() = Some(1);
    let mut stream = store.read(&provider(region(1)), 0).await.unwrap();
    assert_eq!(object_entries([0]), next_batch(&mut stream).await);
    let error = timeout(WAIT, stream.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap_err();
    assert!(
        matches!(&error, Error::WalSegmentFetch { path, .. } if *path == io.object_path(1)),
        "unexpected error: {error:?}"
    );
    assert!(timeout(WAIT, stream.next()).await.unwrap().is_none());
    store.stop().await.unwrap();
}

#[tokio::test]
async fn test_store_reads_fetch_ahead_within_a_shared_budget() {
    let _serialized = SERIALIZED.lock().await;
    let depth = READ_PREFETCH_DEPTH as u64;
    let objects = depth + 4;
    let (store, _io, mut parked) = open_parking_range_reads(objects).await;

    // While other reads hold the whole budget, a read fetches only the
    // segment it yields next.
    let held = store
        .read_prefetch_budget
        .clone()
        .try_acquire_many_owned(READ_PREFETCH_BYTES as u32)
        .unwrap();
    let mut stream = store.read(&provider(region(1)), 0).await.unwrap();
    assert!(stream.next().now_or_never().is_none());
    let (object_seq, release) = next_parked_operation(&mut parked).await;
    assert_eq!(0, object_seq);
    assert_nothing_parks(&mut parked).await;
    release.send(true).unwrap();
    assert_eq!(object_entries([0]), next_batch(&mut stream).await);

    // Once the budget is free, the next poll fetches ahead up to the depth.
    drop(held);
    assert!(stream.next().now_or_never().is_none());
    let wave = parked_operations(&mut parked, READ_PREFETCH_DEPTH).await;
    assert_eq!(
        (1..=depth).collect::<BTreeSet<_>>(),
        wave.keys().copied().collect()
    );
    assert_nothing_parks(&mut parked).await;
    for release in wave.into_values() {
        release.send(true).unwrap();
    }
    let rest = tokio::spawn(stream.try_collect::<Vec<_>>());
    for release in parked_operations(&mut parked, (objects - depth - 1) as usize)
        .await
        .into_values()
    {
        release.send(true).unwrap();
    }
    let rest = timeout(WAIT, rest).await.unwrap().unwrap().unwrap();
    assert_eq!(
        object_entries(1..objects),
        rest.into_iter().flatten().collect::<Vec<_>>()
    );
    assert_eq!(
        READ_PREFETCH_BYTES,
        store.read_prefetch_budget.available_permits()
    );
    store.stop().await.unwrap();
}

#[tokio::test]
async fn test_store_dropped_read_keeps_reservations_until_its_fetches_end() {
    let _serialized = SERIALIZED.lock().await;
    let object_store = memory_store();
    put_object_per_entry(&object_store, 2).await;
    let (io, _) = RecordingIo::over(object_store);
    let store = open_over(io.clone(), &eager()).await;
    let budget = store.read_prefetch_budget.clone();
    let (began_tx, began_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    *io.block_range_read_of.lock().unwrap() = Some((1, began_tx, release_rx));

    // The first poll fetches object 0, and object 1 with its bytes
    // reserved; the read of object 1 blocks its thread.
    let mut stream = store.read(&provider(region(1)), 0).await.unwrap();
    let _ = stream.next().now_or_never();
    began_rx.recv_timeout(WAIT).unwrap();
    assert!(budget.available_permits() < READ_PREFETCH_BYTES);

    // The aborted fetch keeps its bytes until it ends.
    drop(stream);
    for _ in 0..16 {
        tokio::task::yield_now().await;
    }
    assert!(budget.available_permits() < READ_PREFETCH_BYTES);
    release_tx.send(()).unwrap();
    wait_until(|| budget.available_permits() == READ_PREFETCH_BYTES).await;
    store.stop().await.unwrap();
}

#[tokio::test]
async fn test_store_read_skips_an_object_collected_after_it_was_listed() {
    let _serialized = SERIALIZED.lock().await;
    let store = open(memory_store(), &eager()).await;
    let region_id = region(1);
    let skipped = METRIC_OBJECT_STORE_WAL_SKIPPED_SEGMENTS_TOTAL.get();
    append(&store, region_id, "a1").await.unwrap();
    append(&store, region_id, "a2").await.unwrap();

    // The read lists objects 1 and 2 before a collection deletes object 1.
    let stream = store.read(&provider(region_id), 0).await.unwrap();
    let regions = store.read_regions(starts_of(1, 0)).await.unwrap();
    store
        .obsolete(&provider(region_id), region_id, id(1, 1))
        .await
        .unwrap();
    append(&store, region_id, "a3").await.unwrap();
    assert_eq!(vec![2, 3], collected_object_seqs(&store).await);

    let entries = stream
        .try_collect::<Vec<_>>()
        .await
        .unwrap()
        .into_iter()
        .flatten()
        .collect::<Vec<_>>();
    assert_eq!(expected_entries(region_id, &[(id(2, 1), "a2")]), entries);
    assert_eq!(
        entries,
        collect_regions(regions, [1]).await.remove(0).unwrap()
    );
    assert!(store.wal_holes(&provider(region_id)).unwrap().is_empty());
    assert_eq!(
        skipped,
        METRIC_OBJECT_STORE_WAL_SKIPPED_SEGMENTS_TOTAL.get()
    );
    store.stop().await.unwrap();
}

#[tokio::test]
async fn test_store_read_waits_for_an_undecided_delete() {
    let _serialized = SERIALIZED.lock().await;
    for deleted in [true, false] {
        let object_store = memory_store();
        let (io, mut parked) = ParkedIo::parking_creates(object_store.clone());
        let store = open_over(io.clone(), &eager()).await;
        io.deletes_parked.store(true, Ordering::SeqCst);
        let region_id = region(1);
        let skipped = METRIC_OBJECT_STORE_WAL_SKIPPED_SEGMENTS_TOTAL.get();
        append(&store, region_id, "a1").await.unwrap();
        next_parked_operation(&mut parked)
            .await
            .1
            .send(true)
            .unwrap();
        append(&store, region_id, "a2").await.unwrap();

        // The read lists objects 1 and 2. The delete of object 1 removes
        // it, but its outcome is not reported yet.
        let stream = store.read(&provider(region_id), 0).await.unwrap();
        store
            .obsolete(&provider(region_id), region_id, id(1, 1))
            .await
            .unwrap();
        append(&store, region_id, "a3").await.unwrap();
        let (object_seq, release) = next_parked_operation(&mut parked).await;
        assert_eq!(1, object_seq);
        object_store
            .delete(&object_path(&object_store, 1))
            .await
            .unwrap();
        let read = tokio::spawn(stream.try_collect::<Vec<_>>());
        let waiting = || {
            store
                .deleting
                .lock()
                .get(&1)
                .map_or(0, |settled| settled.receiver_count())
        };
        timeout(WAIT, async {
            while waiting() == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert!(!read.is_finished());

        // A delete that succeeded skips the object; one that failed
        // leaves it indexed, and the read fails on the fetch.
        release.send(deleted).unwrap();
        let result = timeout(WAIT, read).await.unwrap().unwrap();
        if deleted {
            let entries = result.unwrap().into_iter().flatten().collect::<Vec<_>>();
            assert_eq!(expected_entries(region_id, &[(id(2, 1), "a2")]), entries);
        } else {
            let error = result.unwrap_err();
            assert!(is_not_found(&error), "unexpected error: {error:?}");
        }
        assert!(store.wal_holes(&provider(region_id)).unwrap().is_empty());
        assert_eq!(
            skipped,
            METRIC_OBJECT_STORE_WAL_SKIPPED_SEGMENTS_TOTAL.get()
        );
        store.stop().await.unwrap();
    }
}
