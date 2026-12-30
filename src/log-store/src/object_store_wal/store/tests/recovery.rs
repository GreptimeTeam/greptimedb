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

fn listing(objects: Vec<ListedObject>) -> impl Stream<Item = Result<ListedObject>> {
    futures::stream::iter(objects.into_iter().map(Ok))
}

/// Rebuilds the catalog by decoding whole objects as a recovery oracle.
async fn recover_by_decoding(io: &dyn WalObjectIo) -> Result<Recovered> {
    let mut objects = Vec::new();
    for object in io.list().await? {
        let bytes = io.get(object.object_seq).await?;
        let decoded = decode_object(&bytes)
            .and_then(|decoded| {
                ensure!(
                    decoded.header.object_seq == object.object_seq,
                    CorruptedWalObjectSnafu {
                        reason: format!(
                            "header sequence {} does not match key sequence {}",
                            decoded.header.object_seq, object.object_seq
                        ),
                    }
                );
                Ok(decoded)
            })
            .with_context(|_| InvalidWalObjectSnafu {
                path: object.path.clone(),
            })?;
        objects.push(FetchedObject {
            object,
            header: decoded.header,
            footer: decoded.footer,
            releases: None,
        });
    }
    finish_recovery(FetchedObjects {
        objects,
        vanished: Vec::new(),
    })
}

fn assert_same_recovery(expected: &Recovered, actual: &Recovered) {
    assert_eq!(
        catalog_contents(&expected.catalog),
        catalog_contents(&actual.catalog)
    );
    assert_eq!(expected.next_object_seq, actual.next_object_seq);
    assert_eq!(
        expected.catalog.max_entry_ids(),
        actual.catalog.max_entry_ids()
    );
    assert_eq!(expected.tip, actual.tip);
    assert_eq!(expected.max_epoch, actual.max_epoch);
    assert_eq!(expected.reclaim_boundary, actual.reclaim_boundary);
    assert_eq!(expected.unindexed, actual.unindexed);
    assert_eq!(expected.released_entry_ids, actual.released_entry_ids);
}

fn catalog_contents(catalog: &ObjectCatalog) -> Vec<(u64, Vec<FooterEntry>)> {
    catalog
        .objects_in_order()
        .map(|(object_seq, footer)| (object_seq, footer.to_vec()))
        .collect()
}

async fn populate(object_store: &ObjectStore, objects: usize, regions: u32) {
    for object in 0..objects {
        let records = (1..=regions)
            .filter(|number| !(object + *number as usize).is_multiple_of(3))
            .map(|number| Record {
                region_id: region(number),
                entry_id: id(object as u64, 1),
                payload: Bytes::from(format!("o{object}-r{number}")),
            })
            .collect::<Vec<_>>();
        put_records(object_store, object as u64, &records).await;
    }
}

/// Asserts that recovery over `object_store` rejects the object at `path`
/// for `reason`, whatever a read does with a corrupted segment.
async fn assert_recovery_rejects(object_store: &ObjectStore, path: &str, reason: &str) {
    for on_corrupted_segment in [CorruptedSegmentAction::Skip, CorruptedSegmentAction::Fail] {
        let config = on_corruption(on_corrupted_segment, eager());
        let error = ObjectStoreLogStore::try_new(object_store.clone(), &config, 1, 2)
            .await
            .unwrap_err();
        assert_invalid_object(&error, path, reason);
    }
}

#[tokio::test]
async fn test_store_footer_recovery_matches_full_decode() {
    let _serialized = SERIALIZED.lock().await;
    let object_store = memory_store();
    populate(&object_store, 40, 5).await;
    let io = ObjectStoreIo::new(object_store.clone(), PREFIX).unwrap();

    let recovered = recover(&io).await.unwrap();
    let expected = recover_by_decoding(&io).await.unwrap();

    assert_eq!(40, catalog_contents(&recovered.catalog).len());
    assert_same_recovery(&expected, &recovered);
    assert_eq!(40, recovered.next_object_seq);
    let durable = recovered.catalog.max_entry_ids();
    assert_eq!(5, durable.len());

    let store = open(object_store, &eager()).await;
    for number in 1..=5 {
        let region_id = region(number);
        // The objects `populate` gave the region one entry each.
        let objects = (0..40u64)
            .filter(|object| !(object + number as u64).is_multiple_of(3))
            .collect::<Vec<_>>();
        assert_eq!(id(*objects.last().unwrap(), 1), durable[&region_id]);
        assert_eq!(durable[&region_id], latest(&store, region_id));
    }
}

#[tokio::test]
async fn test_store_recovery_rejects_corrupted_trailer_version_and_footer() {
    let _serialized = SERIALIZED.lock().await;
    type Corrupt = fn(&mut Vec<u8>);
    let cases: &[(&str, Corrupt)] = &[
        ("truncated object", |bytes| {
            bytes.truncate(MIN_OBJECT_LEN - 1)
        }),
        ("invalid header magic", |bytes| bytes[0] ^= 1),
        ("invalid footer range", |bytes| {
            let start = bytes.len() - TRAILER_LEN;
            bytes[start..start + 8].copy_from_slice(&0u64.to_be_bytes());
        }),
        ("overflows the object", |bytes| {
            let start = bytes.len() - TRAILER_LEN;
            bytes[start..start + 8].copy_from_slice(&u64::MAX.to_be_bytes());
        }),
        ("invalid trailer magic", |bytes| {
            let last = bytes.len() - 1;
            bytes[last] ^= 1;
        }),
        ("unsupported format version 3", |bytes| {
            bytes[8..10].copy_from_slice(&3u16.to_be_bytes());
        }),
        ("footer checksum mismatch", |bytes| {
            let (trailer, _) = footer_of(bytes);
            bytes[trailer.footer_offset as usize] ^= 1;
        }),
    ];
    for (reason, corrupt) in cases {
        let object_store = memory_store();
        populate(&object_store, 3, 2).await;
        let path = object_path(&object_store, 1);
        corrupt_object(&object_store, &path, *corrupt).await;

        assert_recovery_rejects(&object_store, &path, reason).await;
    }
}

#[tokio::test]
async fn test_store_recovery_rejects_header_sequence_mismatch() {
    let _serialized = SERIALIZED.lock().await;
    let object_store = memory_store();
    let io = ObjectStoreIo::new(object_store.clone(), PREFIX).unwrap();
    let encoded = encode_object(
        fixture_header(&io, 0).await,
        &[Record {
            region_id: region(1),
            entry_id: 1,
            payload: Bytes::from_static(b"a1"),
        }],
    )
    .unwrap();
    io.put_if_absent(5, encoded.bytes).await.unwrap();

    assert_recovery_rejects(
        &object_store,
        &io.object_path(5),
        "header sequence 0 does not match key sequence 5",
    )
    .await;
}

/// Overwrites the byte range of footer entry `index` and refreshes the
/// footer checksum, so the footer is intact but describes the wrong bytes.
fn rewrite_segment_range(bytes: &mut [u8], index: usize, offset: u64, len: u64) {
    let trailer_start = bytes.len() - TRAILER_LEN;
    let (trailer, _) = footer_of(bytes);
    let footer = footer_range(trailer, bytes.len()).unwrap();
    let entry = footer.start + 4 + index * FOOTER_ENTRY_LEN;
    bytes[entry + 28..entry + 36].copy_from_slice(&offset.to_be_bytes());
    bytes[entry + 36..entry + 44].copy_from_slice(&len.to_be_bytes());
    let checksum = crc32fast::hash(&bytes[footer]);
    bytes[trailer_start + 16..trailer_start + 20].copy_from_slice(&checksum.to_be_bytes());
}

#[tokio::test]
async fn test_store_recovery_rejects_segment_ranges_that_do_not_tile_the_object() {
    let _serialized = SERIALIZED.lock().await;
    type Corrupt = fn(&mut Vec<u8>, &[FooterEntry]);
    let cases: [(&str, Corrupt); 5] = [
        ("overflows the object", |bytes, footer| {
            rewrite_segment_range(bytes, 0, u64::MAX, footer[0].segment_len);
        }),
        ("invalid segment range", |bytes, footer| {
            let second = &footer[1];
            rewrite_segment_range(bytes, 1, second.segment_offset + 1, second.segment_len);
        }),
        ("invalid segment range", |bytes, footer| {
            let second = &footer[1];
            rewrite_segment_range(bytes, 1, second.segment_offset - 1, second.segment_len);
        }),
        ("invalid segment range", |bytes, footer| {
            let second = &footer[1];
            rewrite_segment_range(bytes, 1, second.segment_offset, second.segment_len + 1);
        }),
        ("segments end at", |bytes, footer| {
            let second = &footer[1];
            rewrite_segment_range(bytes, 1, second.segment_offset, second.segment_len - 1);
        }),
    ];
    for (reason, corrupt) in cases {
        let object_store = memory_store();
        populate(&object_store, 2, 3).await;
        let path = object_path(&object_store, 1);
        corrupt_object(&object_store, &path, |bytes| {
            let (_, footer) = footer_of(bytes);
            assert_eq!(2, footer.len());
            corrupt(bytes, &footer);
            // The footer itself still verifies.
            footer_of(bytes);
        })
        .await;

        assert_recovery_rejects(&object_store, &path, reason).await;
        let io = ObjectStoreIo::new(object_store, PREFIX).unwrap();
        let error = recover_by_decoding(&io).await.unwrap_err();
        assert_invalid_object(&error, &path, reason);
    }
}

#[tokio::test]
async fn test_store_recovery_fetches_a_footer_longer_than_the_tail_window() {
    let _serialized = SERIALIZED.lock().await;
    let object_store = memory_store();
    put_wide_object(&object_store).await;
    put_object(&object_store, 1, region(1), &[id(1, 1)]).await;

    let (io, reads) = RecordingIo::over(object_store.clone());
    let objects = io.list().await.unwrap();
    let wide = &objects[0];
    let (trailer, _) = footer_of(&object_store.read(&wide.path).await.unwrap().to_vec());
    assert!(trailer.footer_len > RECOVERY_TAIL_WINDOW as u64);

    let recovered = recover(io.as_ref()).await.unwrap();
    let expected = recover_by_decoding(io.as_ref()).await.unwrap();
    assert_same_recovery(&expected, &recovered);
    assert_eq!(
        WIDE_REGIONS as usize,
        recovered.catalog.max_entry_ids().len()
    );

    // The wide object took the header, the tail window and the footer;
    // the narrow one was read whole.
    let mut wide_reads = reads
        .lock()
        .unwrap()
        .iter()
        .filter(|(object_seq, _, _)| *object_seq == wide.object_seq)
        .map(|(_, offset, len)| (*offset, *len))
        .collect::<Vec<_>>();
    wide_reads.sort_unstable();
    assert_eq!(
        vec![
            (0, HEADER_LEN as u64),
            (trailer.footer_offset, trailer.footer_len),
            (
                wide.size - RECOVERY_TAIL_WINDOW as u64,
                RECOVERY_TAIL_WINDOW as u64
            ),
        ],
        wide_reads
    );
    assert!(
        reads
            .lock()
            .unwrap()
            .iter()
            .all(|(object_seq, _, _)| *object_seq == wide.object_seq)
    );

    let store = open(object_store, &eager()).await;
    assert_eq!(id(1, 1), latest(&store, region(1)));
    assert_eq!(1, latest(&store, region(WIDE_REGIONS)));
    store.stop().await.unwrap();
}

#[tokio::test]
async fn test_store_resumes_sequence_and_durable_ids() {
    let _serialized = SERIALIZED.lock().await;
    let object_store = memory_store();
    let io = ObjectStoreIo::new(object_store.clone(), PREFIX).unwrap();
    let recovered = recover(&io).await.unwrap();
    assert_eq!(0, recovered.next_object_seq);
    assert!(recovered.catalog.max_entry_ids().is_empty());

    put_object(&object_store, 2, region(1), &[1, id(5, 7)]).await;
    put_object(&object_store, 4, region(2), &[8]).await;
    let recovered = recover(&io).await.unwrap();
    assert_eq!(6, recovered.next_object_seq);
    assert_eq!(
        &HashMap::from([(region(1), id(5, 7)), (region(2), 8)]),
        recovered.catalog.max_entry_ids()
    );
    let store = open(object_store.clone(), &eager()).await;
    assert_eq!(id(5, 7), latest(&store, region(1)));
    assert_eq!(8, latest(&store, region(2)));
    assert_eq!(0, latest(&store, region(3)));

    // The sequence resumes above the object the largest id names, where
    // the start object of the store takes object 6, so the first new id
    // of every region is greater than every old one.
    let response = store
        .append_batch(vec![
            entry(&store, region(1), "a"),
            entry(&store, region(2), "b"),
        ])
        .await
        .unwrap();
    assert_eq!(
        HashMap::from([(region(1), id(7, 1)), (region(2), id(7, 1))]),
        response.last_entry_ids
    );
    assert_eq!(vec![2, 4, 6, 7], object_seqs(store.io.as_ref()).await);
    assert_eq!(
        expected_entries(
            region(1),
            &[
                (1, "e1"),
                (id(5, 7), &format!("e{}", id(5, 7))),
                (id(7, 1), "a")
            ]
        ),
        read_entries(&store, region(1), 0).await
    );
    store.stop().await.unwrap();

    // The sequence continues after the start object of the restart.
    let store = open(object_store, &eager()).await;
    assert_eq!(id(7, 1), latest(&store, region(1)));
    let response = append(&store, region(2), "b2").await.unwrap();
    assert_eq!(
        HashMap::from([(region(2), id(9, 1))]),
        response.last_entry_ids
    );
    assert_eq!(
        expected_entries(region(2), &[(8, "e8"), (id(7, 1), "b"), (id(9, 1), "b2")]),
        read_entries(&store, region(2), 0).await
    );
    store.stop().await.unwrap();
}

#[tokio::test]
async fn test_store_recovery_bounds_concurrency_and_orders_by_sequence() {
    let _serialized = SERIALIZED.lock().await;
    let object_store = memory_store();
    let depth = RECOVERY_CONCURRENCY as u64;
    populate(&object_store, 2 * RECOVERY_CONCURRENCY, 3).await;
    let (io, mut parked) = ParkedIo::over(object_store);
    let objects = io.list().await.unwrap();

    let mut fetch = {
        let io = io.clone();
        tokio::spawn(async move {
            fetch_footers(io.as_ref(), listing(objects), RECOVERY_CONCURRENCY)
                .await
                .unwrap()
                .objects
                .into_iter()
                .map(|fetched| fetched.object.object_seq)
                .collect::<Vec<_>>()
        })
    };
    let mut wave = Vec::new();
    for _ in 0..RECOVERY_CONCURRENCY {
        wave.push(timeout(WAIT, parked.recv()).await.unwrap().unwrap());
    }
    assert_eq!(
        (0..depth).collect::<Vec<_>>(),
        wave.iter()
            .map(|(object_seq, _)| *object_seq)
            .collect::<Vec<_>>()
    );
    // No further fetch can start while a full wave is parked.
    for _ in 0..16 {
        tokio::task::yield_now().await;
    }
    assert!(parked.try_recv().is_err());

    // Complete the initial wave in reverse order, parking each replacement.
    let mut replacements = Vec::new();
    for (expected_next, (_, release)) in (depth..2 * depth).zip(wave.into_iter().rev()) {
        release.send(true).unwrap();
        let (object_seq, release) = timeout(WAIT, parked.recv()).await.unwrap().unwrap();
        assert_eq!(expected_next, object_seq);
        assert!(!fetch.is_finished());
        replacements.push(release);
    }
    for release in replacements {
        release.send(true).unwrap();
    }
    assert_eq!(
        (0..2 * depth).collect::<Vec<u64>>(),
        timeout(WAIT, &mut fetch).await.unwrap().unwrap()
    );
    assert_eq!(
        RECOVERY_CONCURRENCY,
        io.max_in_flight.load(Ordering::SeqCst)
    );
}

#[tokio::test]
async fn test_store_recovery_abandons_pending_fetches_on_failure() {
    let _serialized = SERIALIZED.lock().await;
    let object_store = memory_store();
    let objects = 2 * RECOVERY_CONCURRENCY as u64;
    populate(&object_store, objects as usize, 3).await;
    let (io, mut parked) = ParkedIo::over(object_store.clone());
    let fetch = {
        let io = io.clone();
        tokio::spawn(async move { open_io(io, &eager()).await })
    };
    let mut wave = Vec::new();
    for _ in 0..RECOVERY_CONCURRENCY {
        wave.push(timeout(WAIT, parked.recv()).await.unwrap().unwrap());
    }
    let (failed_seq, release) = wave.pop().unwrap();
    release.send(false).unwrap();
    let error = timeout(WAIT, fetch).await.unwrap().unwrap().unwrap_err();
    assert!(
        matches!(&error, Error::WalObjectStore { operation: "read", path, .. }
            if path == &io.object_path(failed_seq))
    );
    assert_eq!(RetryHint::Retryable, error.retry_hint());
    for (_, release) in wave {
        assert!(release.is_closed());
    }
    assert!(parked.try_recv().is_err());
    let store = open(object_store, &eager()).await;
    assert_eq!(id(objects - 1, 1), latest(&store, region(1)));
    // The sequence after the populated objects holds the object that
    // started the epoch of the store.
    assert_eq!(
        objects + 1,
        store.catalog.read().unwrap().next_object_seq().unwrap()
    );
    store.stop().await.unwrap();
}

const LISTING_PAGE: usize = 4;

/// Serves the entries of a listing in pages of [`LISTING_PAGE`], each
/// only once `pages` allows it, fails, or panics with `panics`, after
/// `fail_after` entries, and records when it is dropped.
struct PagedLister {
    inner: oio::Lister,
    served: usize,
    pages: watch::Receiver<usize>,
    fail_after: Option<usize>,
    panics: bool,
    dropped: Arc<AtomicBool>,
}

impl oio::List for PagedLister {
    async fn next(&mut self) -> mock::Result<Option<oio::Entry>> {
        if self.fail_after == Some(self.served) {
            assert!(!self.panics, "injected listing panic");
            return Err(mock::Error::new(
                mock::ErrorKind::Unexpected,
                "injected listing failure",
            ));
        }
        let page = self.served / LISTING_PAGE;
        if self.pages.wait_for(|pages| *pages > page).await.is_err() {
            return Err(mock::Error::new(
                mock::ErrorKind::Unexpected,
                "listing abandoned",
            ));
        }
        self.served += 1;
        self.inner.next().await
    }
}

impl Drop for PagedLister {
    fn drop(&mut self) {
        self.dropped.store(true, Ordering::SeqCst);
    }
}

/// The prefix of `object_store` listed by [`PagedLister`]s, whose reads
/// go through `read`.
fn paged_listing(
    object_store: &ObjectStore,
    pages: watch::Receiver<usize>,
    fail_after: Option<usize>,
    panics: bool,
    read: mock::MockReaderFactory,
) -> (ObjectStoreIo, Arc<AtomicBool>) {
    let dropped = Arc::new(AtomicBool::new(false));
    let lister_dropped = dropped.clone();
    let mock = MockLayerBuilder::default()
        .lister_factory(Arc::new(move |_, _, inner| {
            Box::new(PagedLister {
                inner,
                served: 0,
                pages: pages.clone(),
                fail_after,
                panics,
                dropped: lister_dropped.clone(),
            })
        }))
        .reader_factory(read)
        .build()
        .unwrap();
    let io = ObjectStoreIo::new(object_store.clone().layer(mock), PREFIX).unwrap();
    (io, dropped)
}

#[tokio::test]
async fn test_store_recovery_reads_footers_while_the_listing_goes_on() {
    let _serialized = SERIALIZED.lock().await;
    let object_store = memory_store();
    populate(&object_store, 3 * LISTING_PAGE + 1, 3).await;
    // Every read allows one more page, so recovery completes only if it
    // reads footers before the listing ends.
    let (pages, listed_pages) = watch::channel(1);
    let (io, _) = paged_listing(
        &object_store,
        listed_pages,
        None,
        false,
        Arc::new(move |_, _, inner| {
            pages.send_modify(|pages| *pages += 1);
            inner
        }),
    );

    let recovered = timeout(WAIT, recover(&io)).await.unwrap().unwrap();
    let expected = recover_by_decoding(&ObjectStoreIo::new(object_store, PREFIX).unwrap())
        .await
        .unwrap();
    assert_same_recovery(&expected, &recovered);
    assert_eq!(3 * LISTING_PAGE as u64 + 1, recovered.recovered_objects);
}

#[tokio::test]
async fn test_store_recovery_fails_on_a_listing_that_fails_part_way() {
    let _serialized = SERIALIZED.lock().await;
    let object_store = memory_store();
    populate(&object_store, 3 * LISTING_PAGE, 3).await;
    for (panics, reason) in [
        (false, "injected listing failure"),
        (true, "the listing task did not complete"),
    ] {
        let (_pages, listed_pages) = watch::channel(usize::MAX);
        let (io, _) = paged_listing(
            &object_store,
            listed_pages,
            Some(LISTING_PAGE + 1),
            panics,
            Arc::new(|_, _, inner| inner),
        );

        let error = timeout(WAIT, recover(&io)).await.unwrap().unwrap_err();
        assert!(
            matches!(&error, Error::WalObjectStore { operation: "list", error, .. }
                    if error.to_string().contains(reason)),
            "unexpected error: {error:?}"
        );
    }
}

#[tokio::test]
async fn test_store_recovery_stops_the_listing_when_a_footer_read_fails() {
    let _serialized = SERIALIZED.lock().await;
    let object_store = memory_store();
    populate(&object_store, 3 * LISTING_PAGE, 3).await;
    // Only the first page is ever listed, so the listing waits for good
    // unless the failed read stops it.
    let (_pages, listed_pages) = watch::channel(1);
    let (io, dropped) = paged_listing(
        &object_store,
        listed_pages,
        None,
        false,
        Arc::new(|_, _, _| Box::new(RefusedReader(ErrorKind::PermissionDenied))),
    );

    let error = timeout(WAIT, recover(&io)).await.unwrap().unwrap_err();
    assert!(
        matches!(
            &error,
            Error::WalObjectStore {
                operation: "read",
                ..
            }
        ),
        "unexpected error: {error:?}"
    );
    timeout(WAIT, async {
        while !dropped.load(Ordering::SeqCst) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn test_store_recovery_reads_only_header_and_tail_of_large_object() {
    let _serialized = SERIALIZED.lock().await;
    let object_store = memory_store();
    put_records(
        &object_store,
        0,
        &[Record {
            region_id: region(1),
            entry_id: 1,
            payload: Bytes::from(vec![0; RECOVERY_TAIL_WINDOW * 2]),
        }],
    )
    .await;
    let path = object_path(&object_store, 0);
    corrupt_object(&object_store, &path, |bytes| bytes[HEADER_LEN + 20] ^= 1).await;
    let (io, reads) = RecordingIo::over(object_store);
    let object = io.list().await.unwrap().remove(0);
    let store = open_io(io, &eager()).await.unwrap();
    assert_eq!(1, latest(&store, region(1)));
    let mut reads = reads.lock().unwrap().clone();
    reads.sort_unstable();
    assert_eq!(
        vec![
            (0, 0, HEADER_LEN as u64),
            (
                0,
                object.size - RECOVERY_TAIL_WINDOW as u64,
                RECOVERY_TAIL_WINDOW as u64
            )
        ],
        reads
    );
    store.stop().await.unwrap();
}

#[tokio::test]
async fn test_store_recovery_rejects_short_read() {
    let _serialized = SERIALIZED.lock().await;
    let object_store = memory_store();
    put_object(&object_store, 0, region(1), &[1]).await;
    let io = ObjectStoreIo::new(object_store, PREFIX).unwrap();
    let mut object = io.list().await.unwrap().remove(0);
    object.size += 1;
    let error = fetch_footer(&io, &object).await.unwrap_err();
    assert_invalid_object(&error, &object.path, "fewer bytes than the listed");
}

#[tokio::test]
async fn test_recovery_rejects_older_epoch_until_explicitly_accepted() {
    let _serialized = SERIALIZED.lock().await;
    let object_store = memory_store();
    let io = ObjectStoreIo::new(object_store.clone(), PREFIX).unwrap();
    put_object_with_header(&io, chain_header(0, 1, None), &[]).await;
    // Both branches have missing predecessors; epoch 1 remains complete
    // only through object 0.
    put_object_with_header(&io, chain_header(2, 1, Some((1, 1))), &[]).await;
    put_object_with_header(&io, chain_header(3, 3, Some((2, 3))), &[]).await;
    let before = io.list().await.unwrap();
    for _ in 0..2 {
        let error = ObjectStoreLogStore::try_new(object_store.clone(), &eager(), 1, 2)
            .await
            .unwrap_err();
        assert!(matches!(error, Error::CorruptedWalObject { reason, .. }
                if reason.contains("fall back from epoch 3 to 1")
                    && reason.contains("epoch 1: 1 objects, sequences 2..=2")
                    && reason.contains("epoch 3: 1 objects, sequences 3..=3")));
        assert_eq!(before, io.list().await.unwrap());
    }
    let accepted = ObjectStoreWalConfig {
        accept_missing_history: true,
        ..eager()
    };
    let store = open(object_store.clone(), &accepted).await;
    store.stop().await.unwrap();
    let reopened = open(object_store, &eager()).await;
    reopened.stop().await.unwrap();
}

#[tokio::test]
async fn test_recovery_accepts_incomplete_branch_in_selected_epoch() {
    let _serialized = SERIALIZED.lock().await;
    let object_store = memory_store();
    let io = ObjectStoreIo::new(object_store.clone(), PREFIX).unwrap();
    put_object_with_header(&io, chain_header(0, 1, None), &[]).await;
    // A failed upload of object 1 can leave a later, incomplete branch
    // without evidence that a newer writer's complete history was lost.
    put_object_with_header(&io, chain_header(2, 1, Some((1, 1))), &[]).await;
    let store = open(object_store, &eager()).await;
    let header = decode_header(&io.get(3).await.unwrap()).unwrap();
    assert_eq!(4, header.epoch);
    assert_eq!(
        Some(ChainLink {
            object_seq: 0,
            epoch: 1
        }),
        header.prev
    );
    store.stop().await.unwrap();
}

fn chain_of(headers: &[Header]) -> Vec<u64> {
    select_chain(
        &headers
            .iter()
            .map(|header| (header.object_seq, header))
            .collect(),
    )
}

#[test]
fn test_store_selects_the_chain_of_the_latest_complete_object() {
    assert!(chain_of(&[]).is_empty());
    // A linear chain is replayed whole.
    assert_eq!(
        vec![0, 1, 2],
        chain_of(&[
            chain_header(0, 1, None),
            chain_header(1, 1, Some((0, 1))),
            chain_header(2, 1, Some((1, 1))),
        ])
    );
    // Object 1 was reported as failed and object 2 links past it.
    assert_eq!(
        vec![0, 2],
        chain_of(&[
            chain_header(0, 1, None),
            chain_header(1, 1, Some((0, 1))),
            chain_header(2, 1, Some((0, 1))),
        ])
    );
    // Object 3 extends object 2, which never landed, so object 1 is the
    // tip although object 3 has a higher sequence.
    assert_eq!(
        vec![0, 1],
        chain_of(&[
            chain_header(0, 1, None),
            chain_header(1, 1, Some((0, 1))),
            chain_header(3, 1, Some((2, 1))),
        ])
    );
    // Object 1 links to an object of epoch 2 at sequence 0, where an
    // object of epoch 1 is.
    assert_eq!(
        vec![0],
        chain_of(&[chain_header(0, 1, None), chain_header(1, 2, Some((0, 2))),])
    );
    // Instance A left object 2 behind after instance B, a later epoch,
    // acknowledged object 1: the later epoch ends the chain.
    assert_eq!(
        vec![0, 1],
        chain_of(&[
            chain_header(0, 1, None),
            chain_header(1, 2, Some((0, 1))),
            chain_header(2, 1, Some((0, 1))),
        ])
    );
    // A missing predecessor breaks the link, whether or not it lies below
    // every present object, so an object that lands late below it cannot
    // change which links hold.
    assert!(
        chain_of(&[
            chain_header(3, 1, Some((2, 1))),
            chain_header(4, 1, Some((3, 1))),
        ])
        .is_empty()
    );
    assert!(
        chain_of(&[
            chain_header(2, 1, Some((1, 1))),
            chain_header(4, 2, Some((3, 1))),
            chain_header(5, 2, Some((4, 2))),
        ])
        .is_empty()
    );
    assert_eq!(
        vec![1],
        chain_of(&[chain_header(1, 1, None), chain_header(3, 1, Some((2, 1))),])
    );
    // A predecessor at or above the object itself never holds.
    assert!(chain_of(&[chain_header(5, 1, Some((5, 1)))]).is_empty());

    // A link below the reclaim boundary of the object it is judged for
    // holds whether or not the predecessor is present; above it a
    // missing predecessor still breaks the link.
    let bounded = |object_seq, prev, reclaim_boundary| Header {
        reclaim_boundary,
        ..chain_header(object_seq, 1, prev)
    };
    assert_eq!(
        vec![3, 4],
        chain_of(&[bounded(3, Some((2, 1)), 3), bounded(4, Some((3, 1)), 3)])
    );
    assert!(chain_of(&[bounded(4, Some((3, 1)), 3)]).is_empty());
    // Object 3 is incomplete with its own boundary, but object 4 only
    // needs it to be present.
    assert_eq!(
        vec![3, 4],
        chain_of(&[bounded(3, Some((2, 1)), 0), bounded(4, Some((3, 1)), 3)])
    );
    assert_eq!(
        vec![4],
        chain_of(&[bounded(3, Some((2, 1)), 0), bounded(4, Some((3, 1)), 4)])
    );
}

#[tokio::test]
async fn test_store_recovery_indexes_only_the_chain() {
    let _serialized = SERIALIZED.lock().await;
    let object_store = memory_store();
    let io = ObjectStoreIo::new(object_store.clone(), PREFIX).unwrap();
    let record = |entry_id: EntryId, data: &'static str| Record {
        region_id: region(1),
        entry_id,
        payload: Bytes::from_static(data.as_bytes()),
    };
    put_fixture(&io, 0, &[record(1, "a")]).await;
    let first = fixture_header(&io, 1).await;
    // Object 1 was reported as failed; object 2 reused its row sequences
    // and links past it.
    put_object_with_header(&io, first.clone(), &[record(id(1, 1), "old")]).await;
    let second = Header {
        object_seq: 2,
        ..first
    };
    put_object_with_header(&io, second, &[record(id(2, 1), "new")]).await;

    for restart in 0..2 {
        let store = open(object_store.clone(), &eager()).await;
        assert_eq!(
            expected_entries(region(1), &[(1, "a"), (id(2, 1), "new")]),
            read_entries(&store, region(1), 0).await
        );
        assert_eq!(id(2, 1), latest(&store, region(1)));
        store.stop().await.unwrap();
        // Every open starts the epoch one above the sequence of its start
        // object, and the first restart's start object extends the chain
        // the second restart replays.
        let start = decode_header(&io.get(3 + restart).await.unwrap()).unwrap();
        assert_eq!(4 + restart, start.epoch);
        assert_eq!(Some(2 + restart), start.prev.map(|prev| prev.object_seq));
    }
    assert_eq!(vec![0, 1, 2, 3, 4], object_seqs(&io).await);
}

#[tokio::test]
async fn test_store_recovery_never_reuses_the_sequence_of_an_orphan() {
    let _serialized = SERIALIZED.lock().await;
    let io = ObjectStoreIo::new(memory_store(), PREFIX).unwrap();
    put_fixture(&io, 0, &[]).await;
    // Object 2 extends object 1, which never landed.
    let orphan = Header {
        prev: Some(ChainLink {
            object_seq: 1,
            epoch: 1,
        }),
        ..fixture_header(&io, 2).await
    };
    put_object_with_header(&io, orphan, &[]).await;
    let recovered = recover(&io).await.unwrap();
    assert_eq!(Some(0), recovered.tip.map(|tip| tip.object_seq));
    assert_eq!(3, recovered.next_object_seq);
}

#[tokio::test]
async fn test_store_recovery_rejects_objects_without_a_complete_chain() {
    let _serialized = SERIALIZED.lock().await;
    let object_store = memory_store();
    let io = ObjectStoreIo::new(object_store.clone(), PREFIX).unwrap();
    // Object 1 extends object 0, which is gone.
    put_object_with_header(&io, chain_header(1, 1, Some((0, 1))), &[]).await;
    let error = ObjectStoreLogStore::try_new(object_store, &eager(), 1, 2)
        .await
        .unwrap_err();
    assert!(
        matches!(&error, Error::CorruptedWalObject { reason, .. }
                if reason.contains("no object among 1 present objects completes a chain")),
        "unexpected error: {error:?}"
    );
    assert_eq!(vec![1], object_seqs(&io).await);
}

#[tokio::test]
async fn test_store_recovery_keeps_the_later_epoch_over_a_late_object() {
    let _serialized = SERIALIZED.lock().await;
    let object_store = memory_store();
    let io = ObjectStoreIo::new(object_store.clone(), PREFIX).unwrap();
    let record = |entry_id: EntryId, data: &'static str| Record {
        region_id: region(1),
        entry_id,
        payload: Bytes::from_static(data.as_bytes()),
    };
    put_object_with_header(&io, chain_header(0, 1, None), &[record(1, "a")]).await;
    // Instance B acknowledged object 1 before the create instance A issued
    // for object 2 landed.
    put_object_with_header(
        &io,
        chain_header(1, 2, Some((0, 1))),
        &[record(id(1, 1), "b")],
    )
    .await;
    put_object_with_header(
        &io,
        chain_header(2, 1, Some((0, 1))),
        &[record(id(2, 1), "late")],
    )
    .await;

    let store = open(object_store, &eager()).await;
    assert_eq!(
        expected_entries(region(1), &[(1, "a"), (id(1, 1), "b")]),
        read_entries(&store, region(1), 0).await
    );
    store.stop().await.unwrap();
    let start = decode_header(&io.get(3).await.unwrap()).unwrap();
    assert_eq!(4, start.epoch);
    assert_eq!(
        Some(ChainLink {
            object_seq: 1,
            epoch: 2,
        }),
        start.prev
    );
}

fn uncompressed(config: ObjectStoreWalConfig) -> ObjectStoreWalConfig {
    ObjectStoreWalConfig {
        compress_segments: false,
        ..config
    }
}

/// The sequence and the format version of every present object.
async fn format_versions(io: &dyn WalObjectIo) -> Vec<(u64, u8)> {
    let mut versions = Vec::new();
    for object_seq in object_seqs(io).await {
        let bytes = io.get(object_seq).await.unwrap();
        assert_eq!(0, bytes[8]);
        versions.push((object_seq, bytes[9]));
    }
    versions
}

#[tokio::test]
async fn test_store_replays_a_chain_of_both_format_versions() {
    let _serialized = SERIALIZED.lock().await;
    let object_store = memory_store();
    let region_id = region(1);
    let data = |name: &str| name.repeat(10_000);
    for (config, name) in [
        (uncompressed(eager()), "a"),
        (eager(), "b"),
        (uncompressed(eager()), "c"),
    ] {
        let store = open(object_store.clone(), &config).await;
        append(&store, region_id, &data(name)).await.unwrap();
        store.stop().await.unwrap();
    }

    let entries = [
        (id(1, 1), &*data("a")),
        (id(3, 1), &*data("b")),
        (id(5, 1), &*data("c")),
    ];
    // Either setting reads both versions, and so does the reader of
    // another node.
    for config in [eager(), uncompressed(eager())] {
        let store = open(object_store.clone(), &config).await;
        assert_eq!(
            vec![(1, 1), (2, 2), (3, 2), (4, 1), (5, 1)],
            format_versions(store.io.as_ref()).await[..5]
        );
        assert_eq!(
            expected_entries(region_id, &entries),
            read_entries(&store, region_id, 0).await
        );
        store.stop().await.unwrap();
    }
    let readers = ObjectStoreWalReaders::new(object_store);
    let reader = readers
        .reader(&NodeWalPrefix::try_new(PREFIX).unwrap())
        .unwrap();
    let read = reader
        .read(region_id, 0, WalReadUpperBound::LastEntry(id(5, 1)))
        .await
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert_eq!(
        expected_entries(region_id, &entries),
        read.into_iter().flatten().collect::<Vec<_>>()
    );
}

/// The steps of a downgrade to a version that reads format version 1
/// alone: stop writing version 2, flush, and wait for the collection.
#[tokio::test]
async fn test_store_without_compression_collects_every_version_2_object() {
    let _serialized = SERIALIZED.lock().await;
    let object_store = memory_store();
    let (one, two) = (region(1), region(2));
    let store = open(object_store.clone(), &eager()).await;
    append(&store, one, &"a1".repeat(10_000)).await.unwrap();
    append(&store, two, "b1").await.unwrap();
    store.stop().await.unwrap();

    let store = open(object_store, &uncompressed(eager())).await;
    let io = store.io.clone();
    append(&store, one, "a2").await.unwrap();
    store.obsolete(&provider(one), one, id(4, 1)).await.unwrap();
    append(&store, one, "a3").await.unwrap();
    store.wait_for_garbage_collection().await;
    // Region two is not flushed yet, so its object of version 2 stays.
    assert_eq!(
        vec![(2, 2), (3, 1), (4, 1), (5, 1)],
        format_versions(io.as_ref()).await
    );

    store.obsolete(&provider(two), two, id(2, 1)).await.unwrap();
    append(&store, one, "a4").await.unwrap();
    store.wait_for_garbage_collection().await;
    assert_eq!(vec![(5, 1), (6, 1)], format_versions(io.as_ref()).await);
    assert_eq!(
        expected_entries(one, &[(id(5, 1), "a3"), (id(6, 1), "a4")]),
        read_entries(&store, one, 0).await
    );
    store.stop().await.unwrap();
}

/// An object of a format version the store does not know fails the open
/// wherever it lies, and stays: at the tip, off the chain and below the
/// reclaim boundary, where collection would delete it.
#[tokio::test]
async fn test_store_open_keeps_objects_of_an_unknown_format_version() {
    let _serialized = SERIALIZED.lock().await;
    for unknown_seq in 0..4 {
        let object_store = memory_store();
        let io = ObjectStoreIo::new(object_store.clone(), PREFIX).unwrap();
        put_object_with_header(&io, chain_header(0, 1, None), &[]).await;
        put_object_with_header(&io, chain_header(1, 1, Some((0, 1))), &[]).await;
        put_object_with_header(&io, chain_header(2, 1, None), &[]).await;
        let tip = Header {
            reclaim_boundary: 1,
            ..chain_header(3, 1, Some((1, 1)))
        };
        put_object_with_header(&io, tip, &[]).await;
        let path = io.object_path(unknown_seq);
        corrupt_object(&object_store, &path, |bytes| {
            bytes[8..10].copy_from_slice(&3u16.to_be_bytes());
            let checksum = crc32fast::hash(&bytes[..HEADER_LEN - 4]);
            bytes[HEADER_LEN - 4..HEADER_LEN].copy_from_slice(&checksum.to_be_bytes());
        })
        .await;

        assert_recovery_rejects(&object_store, &path, "unsupported format version 3").await;
        assert_eq!(vec![0, 1, 2, 3], object_seqs(&io).await);
    }
}

async fn recover_listed(io: &ObjectStoreIo, listed: Vec<ListedObject>) -> Result<Recovered> {
    finish_recovery(fetch_footers(io, listing(listed), RECOVERY_CONCURRENCY).await?)
}

#[tokio::test]
async fn test_store_recovery_tolerates_objects_collected_after_the_listing() {
    let _serialized = SERIALIZED.lock().await;
    let io = ObjectStoreIo::new(memory_store(), PREFIX).unwrap();
    let bounded = |object_seq, prev, reclaim_boundary| Header {
        reclaim_boundary,
        ..chain_header(object_seq, 1, prev)
    };
    put_object_with_header(&io, chain_header(0, 1, None), &[]).await;
    put_object_with_header(&io, chain_header(1, 1, Some((0, 1))), &[]).await;
    put_object_with_header(&io, bounded(2, Some((1, 1)), 2), &[]).await;
    put_object_with_header(&io, bounded(3, Some((2, 1)), 2), &[]).await;
    let listed = io.list().await.unwrap();

    // A delete of an earlier instance removes object 1, below the
    // boundary of the tip, after the listing.
    io.delete(1).await.unwrap();
    let recovered = recover_listed(&io, listed.clone()).await.unwrap();
    assert_eq!(Some(3), recovered.tip.map(|tip| tip.object_seq));
    assert_eq!(2, recovered.reclaim_boundary);
    assert_eq!(vec![0], recovered.unindexed);
    assert_eq!(4, recovered.next_object_seq);

    // Object 2 is needed above the boundary: its disappearance fails
    // recovery.
    io.delete(2).await.unwrap();
    let error = recover_listed(&io, listed).await.unwrap_err();
    assert!(is_not_found(&error), "unexpected error: {error:?}");
}

#[tokio::test]
async fn test_store_recovers_from_the_reclaim_boundary_of_the_tip() {
    let _serialized = SERIALIZED.lock().await;
    let object_store = memory_store();
    let io = ObjectStoreIo::new(object_store.clone(), PREFIX).unwrap();
    let region_id = region(1);
    let store = open(object_store.clone(), &eager()).await;
    append(&store, region_id, "a1").await.unwrap();
    store
        .obsolete(&provider(region_id), region_id, id(1, 1))
        .await
        .unwrap();
    append(&store, region_id, "a2").await.unwrap();
    assert_eq!(vec![2], collected_object_seqs(&store).await);
    store.stop().await.unwrap();

    // Object 2 links to object 1, below its boundary. The start object
    // carries the recovered boundary.
    let store = open(object_store.clone(), &eager()).await;
    assert_eq!(2, reclaim_boundary_of(&io, 3).await);
    assert_eq!(
        expected_entries(region_id, &[(id(2, 1), "a2")]),
        read_entries(&store, region_id, 0).await
    );
    store
        .obsolete(&provider(region_id), region_id, id(2, 1))
        .await
        .unwrap();
    append(&store, region_id, "a3").await.unwrap();
    assert_eq!(vec![4], collected_object_seqs(&store).await);
    store.stop().await.unwrap();

    let store = open(object_store, &eager()).await;
    assert_eq!(4, reclaim_boundary_of(&io, 5).await);
    assert_eq!(
        expected_entries(region_id, &[(id(4, 1), "a3")]),
        read_entries(&store, region_id, 0).await
    );
    assert_eq!(vec![4, 5], object_seqs(&io).await);
    store.stop().await.unwrap();
}

#[tokio::test]
async fn test_bounded_release_recovery_uses_maximum_across_objects() {
    let _serialized = SERIALIZED.lock().await;
    for config in [eager(), enqueued(eager())] {
        let object_store = memory_store();
        let store = open(object_store.clone(), &config).await;
        let (one, pin) = (region(1), region(2));
        store
            .append_batch(vec![entry(&store, one, "old"), entry(&store, pin, "pin")])
            .await
            .unwrap();
        store.wait_durable(&provider(one), id(1, 1)).await.unwrap();
        store
            .release_entries(&provider(one), one, id(1, 1))
            .await
            .unwrap();
        store.seal_open_batch().await.unwrap();
        store
            .append_batch(vec![entry(&store, one, "new")])
            .await
            .unwrap();
        store.wait_durable(&provider(one), id(3, 1)).await.unwrap();
        // Higher, then lower, records across objects distinguish max from
        // both minimum and last-record-wins recovery.
        for watermark in [id(3, 1), id(1, 1)] {
            store
                .release_entries(&provider(one), one, watermark)
                .await
                .unwrap();
            store.seal_open_batch().await.unwrap();
        }
        store.stop().await.unwrap();
        let store = open(object_store.clone(), &config).await;
        assert_eq!(Some(id(3, 1)), watermark(&store, one));
        assert!(read_entries(&store, one, 0).await.is_empty());
        assert_eq!(vec![pin], store.unreleased_regions().region_ids);
        store.obsolete_all(&provider(one), one).await.unwrap();
        // A later stale bounded hint must not undo a permanent release.
        store
            .release_entries(&provider(one), one, id(1, 1))
            .await
            .unwrap();
        store.seal_open_batch().await.unwrap();
        store.stop().await.unwrap();
        let store = open(object_store, &config).await;
        assert_eq!(Some(EntryId::MAX), watermark(&store, one));
        assert_eq!(
            expected_entries(pin, &[(id(1, 1), "pin")]),
            read_entries(&store, pin, 0).await
        );
        store.stop().await.unwrap();
    }
}

#[tokio::test]
async fn test_store_recovery_seeds_watermarks_from_release_records() {
    let _serialized = SERIALIZED.lock().await;
    let object_store = memory_store();
    let (one, two) = (region(1), region(2));
    let store = open(object_store.clone(), &eager()).await;
    // Object 1 holds entries of both regions and object 2 of region one.
    // The release of region one is the last object written, and region
    // two holds the boundary at object 1.
    store
        .append_batch(vec![entry(&store, one, "a1"), entry(&store, two, "b1")])
        .await
        .unwrap();
    append(&store, one, "a2").await.unwrap();
    store.release_region(&provider(one), one).await.unwrap();
    assert_eq!(1, reclaim_boundary_of(store.io.as_ref(), 3).await);
    store.stop().await.unwrap();

    // Recovery seeds the watermark of region one, which nothing opens
    // again, and a later watermark never moves it down.
    let store = open(object_store, &eager()).await;
    assert_eq!(vec![1, 2, 3, 4], collected_object_seqs(&store).await);
    assert_eq!(Some(id(2, 1)), watermark(&store, one));
    assert!(read_entries(&store, one, 0).await.is_empty());
    store.obsolete(&provider(one), one, id(1, 1)).await.unwrap();
    assert_eq!(Some(id(2, 1)), watermark(&store, one));

    // Once region two is flushed through object 1, no object holds a
    // live segment: object 5 carries the boundary past all of them.
    store.obsolete(&provider(two), two, id(1, 1)).await.unwrap();
    append(&store, two, "b2").await.unwrap();
    assert_eq!(5, reclaim_boundary_of(store.io.as_ref(), 5).await);
    assert_eq!(vec![5], collected_object_seqs(&store).await);
    assert_eq!(
        expected_entries(two, &[(id(5, 1), "b2")]),
        read_entries(&store, two, 0).await
    );
    store.stop().await.unwrap();
}

#[tokio::test]
async fn test_store_recovery_takes_release_records_from_the_footer_reads() {
    let _serialized = SERIALIZED.lock().await;
    let object_store = memory_store();
    let (one, two, three) = (region(1), region(2), region(3));
    let store = open(object_store.clone(), &eager()).await;
    // Object 1 holds entries of regions one and two, object 2 the release
    // of region one and object 3 the drop of region three; region two
    // holds the boundary at object 1.
    store
        .append_batch(vec![entry(&store, one, "a1"), entry(&store, two, "b1")])
        .await
        .unwrap();
    store.release_region(&provider(one), one).await.unwrap();
    store.obsolete_all(&provider(three), three).await.unwrap();
    store.stop().await.unwrap();

    // Every object is shorter than the tail window, so recovery reads
    // each one whole, once, and decodes the release records from those
    // bytes without a range read.
    let (io, reads) = RecordingIo::over(object_store);
    let store = open_over(io, &eager()).await;
    assert_eq!(Some(id(1, 1)), watermark(&store, one));
    assert_eq!(None, watermark(&store, two));
    assert_eq!(Some(EntryId::MAX), watermark(&store, three));
    assert!(reads.lock().unwrap().is_empty());
    store.stop().await.unwrap();
}

#[tokio::test]
async fn test_store_recovery_reads_a_release_segment_outside_the_tail_window() {
    let _serialized = SERIALIZED.lock().await;
    let object_store = memory_store();
    // So many release records that their segment starts before the
    // window at the end of the object.
    let releases = (1..=5_000)
        .map(|number| (region(number), id(0, 1)))
        .collect::<BTreeMap<_, _>>();
    let record = Record {
        region_id: RELEASE_REGION_ID,
        entry_id: id(0, 1),
        payload: encode_releases(&releases),
    };
    put_records(&object_store, 0, &[record]).await;
    let (io, reads) = RecordingIo::over(object_store);
    let object = io.list().await.unwrap().remove(0);
    let (_, footer) = footer_of(&io.get(0).await.unwrap());
    let segment = &footer[0];
    assert!(segment.segment_offset < object.size - RECOVERY_TAIL_WINDOW as u64);

    let store = open_over(io, &eager()).await;
    for number in [1, 5_000] {
        assert_eq!(Some(id(0, 1)), watermark(&store, region(number)));
    }
    let mut reads = reads.lock().unwrap().clone();
    reads.sort_unstable();
    assert_eq!(
        vec![
            (0, 0, HEADER_LEN as u64),
            (0, segment.segment_offset, segment.segment_len),
            (
                0,
                object.size - RECOVERY_TAIL_WINDOW as u64,
                RECOVERY_TAIL_WINDOW as u64
            ),
        ],
        reads
    );
    store.stop().await.unwrap();
}

#[tokio::test]
async fn test_store_recovery_takes_a_release_segment_from_the_tail_window() {
    let _serialized = SERIALIZED.lock().await;
    let object_store = memory_store();
    // A segment longer than the window comes first, so the object is read
    // as its header and its tail, and the segment of release records, the
    // last one, lies inside the tail but not at its start.
    let records = [
        Record {
            region_id: region(1),
            entry_id: id(0, 1),
            payload: Bytes::from(vec![0; RECOVERY_TAIL_WINDOW * 2]),
        },
        Record {
            region_id: RELEASE_REGION_ID,
            entry_id: id(0, 1),
            payload: encode_releases(&BTreeMap::from([(region(2), 7)])),
        },
    ];
    put_records(&object_store, 0, &records).await;
    let (io, reads) = RecordingIo::over(object_store);
    let object = io.list().await.unwrap().remove(0);
    let tail_start = object.size - RECOVERY_TAIL_WINDOW as u64;
    let (_, footer) = footer_of(&io.get(0).await.unwrap());
    let segment = footer
        .iter()
        .find(|entry| entry.region_id == RELEASE_REGION_ID)
        .unwrap();
    assert!(segment.segment_offset > tail_start);

    let store = open_over(io, &eager()).await;
    assert_eq!(Some(7), watermark(&store, region(2)));
    let mut reads = reads.lock().unwrap().clone();
    reads.sort_unstable();
    assert_eq!(
        vec![
            (0, 0, HEADER_LEN as u64),
            (0, tail_start, RECOVERY_TAIL_WINDOW as u64)
        ],
        reads
    );
    store.stop().await.unwrap();
}

#[tokio::test]
async fn test_store_recovery_reads_a_release_segment_above_the_kept_size_again() {
    let _serialized = SERIALIZED.lock().await;
    let object_store = memory_store();
    // The object is read whole, but its segment of release records is
    // larger than recovery keeps.
    let releases = (1..=300)
        .map(|number| (region(number), id(0, 1)))
        .collect::<BTreeMap<_, _>>();
    let record = Record {
        region_id: RELEASE_REGION_ID,
        entry_id: id(0, 1),
        payload: encode_releases(&releases),
    };
    put_records(&object_store, 0, &[record]).await;
    let (io, reads) = RecordingIo::over(object_store);
    let object = io.list().await.unwrap().remove(0);
    let (_, footer) = footer_of(&io.get(0).await.unwrap());
    let segment = &footer[0];
    assert!(object.size <= RECOVERY_TAIL_WINDOW as u64);
    assert!(segment.segment_len > MAX_KEPT_RELEASE_BYTES);

    let store = open_over(io, &eager()).await;
    for number in [1, 300] {
        assert_eq!(Some(id(0, 1)), watermark(&store, region(number)));
    }
    assert_eq!(
        vec![(0, segment.segment_offset, segment.segment_len)],
        *reads.lock().unwrap()
    );
    store.stop().await.unwrap();
}

#[tokio::test]
async fn test_store_recovery_decodes_release_records_only_on_the_chain() {
    let _serialized = SERIALIZED.lock().await;
    let object_store = memory_store();
    let io = ObjectStoreIo::new(object_store.clone(), PREFIX).unwrap();
    let release_record = |object_seq, number| Record {
        region_id: RELEASE_REGION_ID,
        entry_id: id(object_seq, 1),
        payload: encode_releases(&BTreeMap::from([(region(number), 1)])),
    };
    let damage_release_segment = |bytes: &mut Vec<u8>| {
        let (_, footer) = footer_of(bytes);
        let segment = footer
            .iter()
            .find(|entry| entry.region_id == RELEASE_REGION_ID)
            .unwrap();
        let last = segment.segment_offset + segment.segment_len - 1;
        bytes[last as usize] ^= 1;
    };
    // Object 0 holds an entry of region one and the release of region
    // two. Object 1 releases region three but is off the chain: it links
    // to an object 0 of another epoch.
    let entry_record = Record {
        region_id: region(1),
        entry_id: id(0, 1),
        payload: Bytes::from_static(b"a1"),
    };
    put_records(&object_store, 0, &[entry_record, release_record(0, 2)]).await;
    let orphan = Header {
        version: FormatVersion::V1,
        object_seq: 1,
        epoch: 1,
        prev: Some(ChainLink {
            object_seq: 0,
            epoch: 2,
        }),
        reclaim_boundary: 0,
    };
    put_object_with_header(&io, orphan, &[release_record(1, 3)]).await;

    // A damaged release segment off the chain is never decoded.
    corrupt_object(&object_store, &io.object_path(1), damage_release_segment).await;
    let store = open(object_store.clone(), &eager()).await;
    assert_eq!(Some(1), watermark(&store, region(2)));
    assert_eq!(None, watermark(&store, region(3)));
    store.stop().await.unwrap();

    // A damaged release segment on the chain fails recovery.
    let path = io.object_path(0);
    corrupt_object(&object_store, &path, damage_release_segment).await;
    assert_recovery_rejects(&object_store, &path, "checksum mismatch").await;
}
