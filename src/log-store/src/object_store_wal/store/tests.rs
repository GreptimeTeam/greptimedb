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

mod append;
mod append_budget;
mod collection;
mod early_seal;
mod enqueued;
/// Drives every outcome of a conditional create and every failure of the
/// object store access through the store, one case per fault, and checks
/// that every row of the *Failure matrix* has one.
mod fault_matrix;
mod handoff;
mod lifecycle;
mod metrics;
mod node_lease;
mod read;
mod recovery;
mod release;

use std::sync::atomic::AtomicUsize;

use common_error::ext::{ErrorExt, RetryHint};
use common_error::status_code::StatusCode;
use common_wal::config::object_store::{DEFAULT_MAX_IN_FLIGHT_CREATES, MIN_FLUSH_INTERVAL};
use futures::{FutureExt, Stream};
use object_store::layers::mock::{self, MockLayerBuilder, oio};
use object_store::services::Memory;
use object_store::util::with_retry_layers;
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};
use store_api::logstore::entry::{MultiplePartEntry, MultiplePartHeader};
use tokio::time::timeout;

use super::*;
use crate::error::{WalObjectConflictSnafu, WalObjectStoreSnafu};
use crate::metrics::{METRIC_OBJECT_STORE_WAL_CREATE_SECONDS, OBJECT_STORE_WAL_METRIC_COUNT};
use crate::object_store_wal::batch::{POSITION_LIMIT, entry_id};
use crate::object_store_wal::format::{
    FOOTER_ENTRY_LEN, FixedTrailer, MIN_OBJECT_LEN, TRAILER_LEN, decode_footer, decode_object,
    decode_trailer, footer_range, refresh_stored_checksums,
};
use crate::object_store_wal::index::{
    MAX_KEPT_RELEASE_BYTES, RECOVERY_TAIL_WINDOW, fetch_footer, is_not_found,
};
use crate::object_store_wal::io::{ListedObject, WalObjectRead};
use crate::object_store_wal::prefetch::READ_PREFETCH_DEPTH;

const PREFIX: &str = "wal/datanodes/1/epochs/2";

const WAIT: Duration = Duration::from_secs(30);

/// The limits of a store with the default configuration.
const DEFAULT_LIMITS: UploadLimits = UploadLimits::new(DEFAULT_MAX_IN_FLIGHT_CREATES);

const MAX_IN_FLIGHT_CREATES: usize = DEFAULT_LIMITS.creates;

const MAX_SEALED_BATCHES: usize = DEFAULT_LIMITS.sealed_batches;

/// Held by every test of the module: the metrics of the store are
/// process-wide, so tests running in one process would otherwise move the
/// counters and gauges that another test asserts on.
static SERIALIZED: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

fn memory_store() -> ObjectStore {
    ObjectStore::new(Memory::default()).unwrap()
}

fn config(flush_interval: Duration, max_batch_bytes: u64) -> ObjectStoreWalConfig {
    ObjectStoreWalConfig {
        storage_provider: String::new(),
        flush_interval,
        // No batch seals early.
        durable_batch_wait: flush_interval,
        max_batch_bytes: ReadableSize(max_batch_bytes),
        ..Default::default()
    }
}

/// The same batching as `config`, acknowledging appends on admission.
fn enqueued(config: ObjectStoreWalConfig) -> ObjectStoreWalConfig {
    ObjectStoreWalConfig {
        ack_mode: AckMode::Enqueued,
        ..config
    }
}

fn on_corruption(
    on_corrupted_segment: CorruptedSegmentAction,
    config: ObjectStoreWalConfig,
) -> ObjectStoreWalConfig {
    ObjectStoreWalConfig {
        on_corrupted_segment,
        ..config
    }
}

/// Every append reaches the size limit, so it is persisted on its own.
fn eager() -> ObjectStoreWalConfig {
    config(Duration::from_secs(3600), 1)
}

/// Nothing is persisted until a test seals the open batch.
fn manual() -> ObjectStoreWalConfig {
    config(Duration::from_secs(3600), u64::MAX)
}

#[derive(Default)]
struct TestIoPermit(AtomicBool);

impl ObjectStoreWalIoPermit for TestIoPermit {
    fn allows_object_store_io(&self) -> bool {
        self.0.load(Ordering::Acquire)
    }
}

async fn open(
    object_store: ObjectStore,
    config: &ObjectStoreWalConfig,
) -> Arc<ObjectStoreLogStore> {
    ObjectStoreLogStore::try_new(object_store, config, 1, 2)
        .await
        .unwrap()
}

fn region(number: u32) -> RegionId {
    RegionId::new(1, number)
}

fn provider(region_id: RegionId) -> Provider {
    Provider::object_store_provider(region_id, PREFIX.to_string())
}

fn latest(store: &ObjectStoreLogStore, region_id: RegionId) -> EntryId {
    store.latest_entry_id(&provider(region_id)).unwrap()
}

async fn inspect_actor<T: Send + 'static>(
    store: &ObjectStoreLogStore,
    inspect: impl FnOnce(&mut Actor) -> T + Send + 'static,
) -> T {
    let (response, receiver) = oneshot::channel();
    store
        .command_tx
        .send(Command::Inspect {
            inspect: Box::new(move |actor| {
                let _ = response.send(inspect(actor));
            }),
        })
        .await
        .unwrap();
    timeout(WAIT, receiver).await.unwrap().unwrap()
}

/// The id of the entry at `position` of its region in object `object_seq`.
fn id(object_seq: u64, position: u64) -> EntryId {
    entry_id(object_seq, position)
}

fn entry(store: &ObjectStoreLogStore, region_id: RegionId, data: &str) -> Entry {
    store
        .entry(data.as_bytes().to_vec(), 0, region_id, &provider(region_id))
        .unwrap()
}

async fn append(
    store: &ObjectStoreLogStore,
    region_id: RegionId,
    data: &str,
) -> Result<AppendBatchResponse> {
    store
        .append_batch(vec![entry(store, region_id, data)])
        .await
}

fn spawn_append_batch(
    store: &Arc<ObjectStoreLogStore>,
    entries: Vec<Entry>,
) -> tokio::task::JoinHandle<Result<AppendBatchResponse>> {
    let store = store.clone();
    tokio::spawn(async move { store.append_batch(entries).await })
}

/// Waits until `count` hand-offs wait for the object that carries their
/// records.
async fn wait_for_handoff_waiters(store: &ObjectStoreLogStore, count: usize) {
    timeout(WAIT, async {
        while inspect_actor(store, |actor| actor.handoff_waiters.len()).await < count {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
}

/// Appends `count` single-entry batches, waiting for each to be admitted
/// before the next is sent, so they are admitted in order.
async fn spawn_appends(
    store: &Arc<ObjectStoreLogStore>,
    region_id: RegionId,
    count: usize,
) -> Vec<tokio::task::JoinHandle<Result<AppendBatchResponse>>> {
    let admitted = *store.admitted_appends.borrow();
    let mut handles = Vec::with_capacity(count);
    for index in 1..=count {
        let entries = vec![entry(store, region_id, &format!("a{index}"))];
        handles.push(spawn_append_batch(store, entries));
        store
            .wait_for_admitted_appends(admitted + index)
            .await
            .unwrap();
    }
    handles
}

async fn object_seqs(io: &dyn WalObjectIo) -> Vec<u64> {
    io.list()
        .await
        .unwrap()
        .into_iter()
        .map(|object| object.object_seq)
        .collect()
}

/// Lists the objects once no delete is in flight.
async fn collected_object_seqs(store: &ObjectStoreLogStore) -> Vec<u64> {
    timeout(WAIT, store.wait_for_garbage_collection())
        .await
        .unwrap();
    object_seqs(store.io.as_ref()).await
}

fn unwrap_shared(error: &Error) -> &Error {
    match error {
        Error::ObjectStoreWal { source, .. } => source,
        other => panic!("expected a shared error, actual {other:?}"),
    }
}

fn assert_stopped(error: &Error) {
    assert!(
        matches!(error, Error::ObjectStoreWalStopped { .. }),
        "unexpected error: {error:?}"
    );
}

/// Waits for the next operation that `ParkedIo` parked.
async fn next_parked_operation(
    parked: &mut mpsc::UnboundedReceiver<(u64, oneshot::Sender<bool>)>,
) -> (u64, oneshot::Sender<bool>) {
    timeout(WAIT, parked.recv()).await.unwrap().unwrap()
}

/// Waits for `count` parked operations and returns their releases by
/// sequence.
async fn parked_operations(
    parked: &mut mpsc::UnboundedReceiver<(u64, oneshot::Sender<bool>)>,
    count: usize,
) -> HashMap<u64, oneshot::Sender<bool>> {
    let mut releases = HashMap::new();
    for _ in 0..count {
        let (object_seq, release) = next_parked_operation(parked).await;
        releases.insert(object_seq, release);
    }
    releases
}

async fn open_over(
    io: Arc<dyn WalObjectIo>,
    config: &ObjectStoreWalConfig,
) -> Arc<ObjectStoreLogStore> {
    open_io(io, config).await.unwrap()
}

/// Opens a store over `io` under [PREFIX], reading other nodes from an empty storage.
async fn open_io(
    io: Arc<dyn WalObjectIo>,
    config: &ObjectStoreWalConfig,
) -> Result<Arc<ObjectStoreLogStore>> {
    let node_readers = ObjectStoreWalReaders::new(memory_store());
    ObjectStoreLogStore::open(io, config, PREFIX.to_string(), 0, node_readers).await
}

async fn open_parking_creates(
    object_store: ObjectStore,
    config: &ObjectStoreWalConfig,
) -> (
    Arc<ObjectStoreLogStore>,
    Arc<ParkedIo>,
    mpsc::UnboundedReceiver<(u64, oneshot::Sender<bool>)>,
) {
    let (io, parked) = ParkedIo::parking_creates(object_store);
    let store = open_over(io.clone(), config).await;
    // The start object of the open is created without parking.
    io.creates_parked.store(true, Ordering::SeqCst);
    (store, io, parked)
}

/// Round-trips a command through the actor, so an assertion that
/// something did not happen runs after the actor handled every command
/// sent before. The open batch must be empty, as under the eager config.
async fn round_trip_actor(store: &ObjectStoreLogStore) {
    store.seal_open_batch().await.unwrap();
}

struct RefusedWriter(ErrorKind);

impl oio::Write for RefusedWriter {
    async fn write(&mut self, _buffer: mock::Buffer) -> mock::Result<()> {
        Ok(())
    }

    async fn close(&mut self) -> mock::Result<mock::Metadata> {
        Err(mock::Error::new(self.0, "refused by the object store"))
    }

    async fn abort(&mut self) -> mock::Result<()> {
        Ok(())
    }
}

struct RefusedReader(ErrorKind);

impl oio::Read for RefusedReader {
    async fn open(
        &self,
        _range: mock::BytesRange,
    ) -> mock::Result<(mock::RpRead, Box<dyn oio::ReadStreamDyn>)> {
        Err(mock::Error::new(self.0, "refused by the object store"))
    }

    async fn read(&self, _range: mock::BytesRange) -> mock::Result<(mock::RpRead, mock::Buffer)> {
        Err(mock::Error::new(self.0, "refused by the object store"))
    }
}

/// Asserts that an append was rejected because the object store refuses
/// the backlog with `kind`: the error is retryable and carries the
/// refusal.
fn assert_rejected(error: &Error, kind: ErrorKind) {
    assert!(
        matches!(error, Error::ObjectStoreWalFailing { source, .. }
                if matches!(&**source, Error::WalObjectStore { error, .. } if error.kind() == kind)),
        "unexpected error: {error:?}"
    );
    assert_eq!(RetryHint::Retryable, error.retry_hint());
    assert_eq!(StatusCode::StorageUnavailable, error.status_code());
}

fn failing_stores() -> i64 {
    METRIC_OBJECT_STORE_WAL_FAILING.get()
}

/// A writer that writes the object and then reports a failure, as a
/// create whose response is lost.
struct LosingWriter(oio::Writer);

impl oio::Write for LosingWriter {
    async fn write(&mut self, buffer: mock::Buffer) -> mock::Result<()> {
        self.0.write(buffer).await
    }

    async fn close(&mut self) -> mock::Result<mock::Metadata> {
        self.0.close().await?;
        Err(mock::Error::new(mock::ErrorKind::Unexpected, "lost response").set_temporary())
    }

    async fn abort(&mut self) -> mock::Result<()> {
        self.0.abort().await
    }
}

async fn keys(object_store: &ObjectStore) -> Vec<String> {
    let mut keys = object_store
        .list_with(&format!("{PREFIX}/"))
        .recursive(true)
        .await
        .unwrap()
        .into_iter()
        .filter(|entry| entry.metadata().is_file())
        .map(|entry| entry.path().to_string())
        .collect::<Vec<_>>();
    keys.sort_unstable();
    keys
}

async fn put_records(object_store: &ObjectStore, object_seq: u64, records: &[Record]) {
    let io = ObjectStoreIo::new(object_store.clone(), PREFIX).unwrap();
    put_fixture(&io, object_seq, records).await;
}

/// The header of a fixture object at `object_seq`, which extends the
/// present object right below it under the epoch of that object, so the
/// fixtures a test writes in sequence order form one chain.
async fn fixture_header(io: &ObjectStoreIo, object_seq: u64) -> Header {
    let below = io
        .list()
        .await
        .unwrap()
        .into_iter()
        .map(|object| object.object_seq)
        .filter(|seq| *seq < object_seq)
        .max();
    let prev = match below {
        Some(seq) => Some(decode_header(&io.get(seq).await.unwrap()).unwrap()),
        None => None,
    };
    Header {
        version: FormatVersion::V1,
        object_seq,
        epoch: prev.as_ref().map_or(1, |prev| prev.epoch),
        prev: prev.map(|prev| ChainLink {
            object_seq: prev.object_seq,
            epoch: prev.epoch,
        }),
        reclaim_boundary: 0,
    }
}

async fn put_fixture(io: &ObjectStoreIo, object_seq: u64, records: &[Record]) {
    let header = fixture_header(io, object_seq).await;
    put_object_with_header(io, header, records).await;
}

async fn put_object_with_header(io: &ObjectStoreIo, header: Header, records: &[Record]) {
    let object_seq = header.object_seq;
    let encoded = encode_object(header, records).unwrap();
    io.put_if_absent(object_seq, encoded.bytes).await.unwrap();
}

/// Puts an object of another writer with `epoch` under `object_seq`. A
/// store opened on an empty prefix writes epoch 1.
async fn put_foreign(object_store: &ObjectStore, object_seq: u64, epoch: u64) {
    let io = ObjectStoreIo::new(object_store.clone(), PREFIX).unwrap();
    let header = Header {
        version: FormatVersion::V1,
        object_seq,
        epoch,
        prev: None,
        reclaim_boundary: 0,
    };
    put_object_with_header(&io, header, &[]).await;
}

fn object_path(object_store: &ObjectStore, object_seq: u64) -> String {
    ObjectStoreIo::new(object_store.clone(), PREFIX)
        .unwrap()
        .object_path(object_seq)
}

async fn corrupt_object(
    object_store: &ObjectStore,
    path: &str,
    corrupt: impl FnOnce(&mut Vec<u8>),
) {
    let mut bytes = object_store.read(path).await.unwrap().to_vec();
    corrupt(&mut bytes);
    object_store.write(path, bytes).await.unwrap();
}

fn footer_of(bytes: &[u8]) -> (FixedTrailer, Vec<FooterEntry>) {
    let version = decode_header(bytes).unwrap().version;
    let trailer = decode_trailer(&bytes[bytes.len() - TRAILER_LEN..]).unwrap();
    let footer = decode_footer(
        &bytes[footer_range(trailer, bytes.len()).unwrap()],
        trailer,
        version,
    )
    .unwrap();
    (trailer, footer)
}

fn assert_invalid_object(error: &Error, path: &str, reason: &str) {
    match error {
        Error::InvalidWalObject {
            path: actual,
            source,
            ..
        } => {
            assert_eq!(path, actual);
            match &**source {
                Error::CorruptedWalObject { reason: actual, .. } => assert!(
                    actual.contains(reason),
                    "expected reason to contain {reason:?}, actual {actual:?}"
                ),
                other => panic!("expected a corrupted object error, actual {other:?}"),
            }
        }
        other => panic!("expected an invalid object error, actual {other:?}"),
    }
}

async fn put_object(
    object_store: &ObjectStore,
    object_seq: u64,
    region_id: RegionId,
    entry_ids: &[EntryId],
) {
    let records = entry_ids
        .iter()
        .map(|entry_id| Record {
            region_id,
            entry_id: *entry_id,
            payload: Bytes::from(format!("e{entry_id}")),
        })
        .collect::<Vec<_>>();
    put_records(object_store, object_seq, &records).await;
}

/// Regions enough for a footer longer than the window recovery reads
/// from the end of an object, so that recovery fetches the header, that
/// window and the footer of such an object separately.
const WIDE_REGIONS: u32 = (RECOVERY_TAIL_WINDOW / FOOTER_ENTRY_LEN + 100) as u32;

/// Writes object 0 with a footer longer than the tail window and returns
/// the offsets of the window and of the footer.
async fn put_wide_object(object_store: &ObjectStore) -> (u64, u64) {
    let records = (1..=WIDE_REGIONS)
        .map(|number| Record {
            region_id: region(number),
            entry_id: 1,
            payload: Bytes::from_static(b"wide"),
        })
        .collect::<Vec<_>>();
    put_records(object_store, 0, &records).await;
    let bytes = object_store
        .read(&object_path(object_store, 0))
        .await
        .unwrap()
        .to_vec();
    let (trailer, _) = footer_of(&bytes);
    let tail_start = (bytes.len() - RECOVERY_TAIL_WINDOW) as u64;
    assert!(trailer.footer_offset < tail_start);
    (tail_start, trailer.footer_offset)
}

/// Returns the message of the missing history error the check of
/// `region_id` at `entry_id` fails with, or `None` when it passes.
async fn missing_history(
    store: &ObjectStoreLogStore,
    region_id: RegionId,
    entry_id: EntryId,
) -> Option<String> {
    match store
        .check_region_history(&provider(region_id), entry_id)
        .await
    {
        Ok(()) => None,
        Err(error @ Error::MissingWalHistory { .. }) => {
            assert_eq!(
                common_error::status_code::StatusCode::InvalidArguments,
                error.status_code()
            );
            Some(error.to_string())
        }
        Err(error) => panic!("unexpected error: {error:?}"),
    }
}

/// Opens a store whose commands the test receives instead of the actor.
async fn open_intercepting_commands() -> (Arc<ObjectStoreLogStore>, mpsc::Receiver<Command>) {
    let (command_tx, command_rx) = mpsc::channel(COMMAND_BUFFER);
    let mut store = open(memory_store(), &eager()).await;
    Arc::get_mut(&mut store).unwrap().command_tx = command_tx;
    (store, command_rx)
}

fn listing(objects: Vec<ListedObject>) -> impl Stream<Item = Result<ListedObject>> {
    futures::stream::iter(objects.into_iter().map(Ok))
}

async fn read_entries(
    store: &ObjectStoreLogStore,
    region_id: RegionId,
    start: EntryId,
) -> Vec<Entry> {
    store
        .read(&provider(region_id), start)
        .await
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap()
        .into_iter()
        .flatten()
        .collect()
}

fn expected_entries(region_id: RegionId, entries: &[(EntryId, &str)]) -> Vec<Entry> {
    entries
        .iter()
        .map(|(entry_id, data)| {
            Entry::Naive(NaiveEntry {
                provider: provider(region_id),
                region_id,
                entry_id: *entry_id,
                data: data.as_bytes().to_vec(),
            })
        })
        .collect()
}

/// The entries of `count` appends of [`spawn_appends`], one per object.
fn expected_appends(region_id: RegionId, count: u64) -> Vec<Entry> {
    let payloads = (1..=count)
        .map(|index| (id(index, 1), format!("a{index}")))
        .collect::<Vec<_>>();
    let entries = payloads
        .iter()
        .map(|(entry_id, data)| (*entry_id, data.as_str()))
        .collect::<Vec<_>>();
    expected_entries(region_id, &entries)
}

/// Writes object 0 with one entry of region 1 and one of region 2 and
/// object 1 with an entry of region 2, then flips a byte in the segment of
/// region 2 in object 0. Returns the key of object 0 and its footer.
async fn write_corrupted_segment(object_store: &ObjectStore) -> (String, Vec<FooterEntry>) {
    put_records(
        object_store,
        0,
        &[
            Record {
                region_id: region(1),
                entry_id: 1,
                payload: Bytes::from_static(b"a1"),
            },
            Record {
                region_id: region(2),
                entry_id: 1,
                payload: Bytes::from_static(b"b1"),
            },
        ],
    )
    .await;
    put_object(object_store, 1, region(2), &[10]).await;
    let path = object_path(object_store, 0);
    let bytes = object_store.read(&path).await.unwrap().to_vec();
    let footer = footer_of(&bytes).1;
    let corrupt = &footer[1];
    assert_eq!(region(2), corrupt.region_id);
    corrupt_object(object_store, &path, |bytes| {
        bytes[(corrupt.segment_offset + corrupt.segment_len - 1) as usize] ^= 1;
    })
    .await;
    (path, footer)
}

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

/// Polls until `settled` holds.
async fn wait_until(settled: impl Fn() -> bool) {
    let deadline = Instant::now() + WAIT;
    while !settled() {
        assert!(Instant::now() < deadline, "the condition never held");
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
}

async fn assert_nothing_parks(parked: &mut mpsc::UnboundedReceiver<(u64, oneshot::Sender<bool>)>) {
    assert!(
        timeout(Duration::from_millis(100), parked.recv())
            .await
            .is_err()
    );
}

async fn submit(
    store: &ObjectStoreLogStore,
    region_id: RegionId,
    data: &str,
) -> AppendTicket<Error> {
    timeout(
        WAIT,
        store.submit_batch(vec![entry(store, region_id, data)]),
    )
    .await
    .unwrap()
    .expect("submit a batch")
}

/// Batches of the `durable` mode that may seal early after `wait`.
fn early_sealing(flush_interval: Duration, wait: Duration, adaptive: bool) -> ObjectStoreWalConfig {
    ObjectStoreWalConfig {
        durable_batch_wait: wait,
        durable_batch_wait_adaptive: adaptive,
        ..config(flush_interval, u64::MAX)
    }
}

/// Blocks the next encoding on its thread until the returned sender is
/// used or dropped. The receiver is answered once that encoding runs.
async fn block_next_encoding(
    store: &ObjectStoreLogStore,
) -> (oneshot::Receiver<()>, std::sync::mpsc::Sender<()>) {
    let (started, running) = oneshot::channel();
    let (finish_tx, finish) = std::sync::mpsc::channel();
    inspect_actor(store, move |actor| {
        *actor.create_hooks.encoding_gate.lock().unwrap() = Some(EncodingGate { started, finish });
    })
    .await;
    (running, finish_tx)
}

async fn unpersisted_bytes(store: &ObjectStoreLogStore) -> i64 {
    inspect_actor(store, |actor| actor.unpersisted_bytes() as i64).await
}

/// Starts `stop` and waits until it has set the stopped flag.
async fn begin_spawned_stop(
    store: &Arc<ObjectStoreLogStore>,
) -> tokio::task::JoinHandle<Result<()>> {
    let stop = {
        let store = store.clone();
        tokio::spawn(async move { store.stop().await })
    };
    while !store.stopped.load(Ordering::Acquire) {
        tokio::task::yield_now().await;
    }
    stop
}

fn injected_failure<T>(operation: &'static str, path: String) -> Result<T> {
    Err(
        object_store::Error::new(object_store::ErrorKind::Unexpected, "injected failure")
            .set_temporary(),
    )
    .context(WalObjectStoreSnafu { operation, path })
}

fn chain_header(object_seq: u64, epoch: u64, prev: Option<(u64, u64)>) -> Header {
    Header {
        version: FormatVersion::V1,
        object_seq,
        epoch,
        prev: prev.map(|(object_seq, epoch)| ChainLink { object_seq, epoch }),
        reclaim_boundary: 0,
    }
}

/// Appends one entry in the enqueued mode with `config`, whose create
/// parks, then appends a second one that the backlog threshold must
/// stall. Returns the store, the parked creates, the stalled append and
/// the release of the first create.
async fn stall_second_append(
    config: ObjectStoreWalConfig,
) -> (
    Arc<ObjectStoreLogStore>,
    Arc<ParkedIo>,
    mpsc::UnboundedReceiver<(u64, oneshot::Sender<bool>)>,
    tokio::task::JoinHandle<Result<AppendBatchResponse>>,
    oneshot::Sender<bool>,
) {
    let (store, io, mut parked) = open_parking_creates(memory_store(), &config).await;
    // The `enqueued` mode takes nothing from the budget of `durable` appends.
    store.append_budget.forget_permits(MAX_PENDING_APPEND_BYTES);
    let region_id = region(1);
    let response = timeout(WAIT, append(&store, region_id, "a1"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        HashMap::from([(region_id, id(1, 1))]),
        response.last_entry_ids
    );
    if config.max_unpersisted_age < Duration::from_secs(1) {
        tokio::time::sleep(config.max_unpersisted_age * 2).await;
    }

    let stalled = spawn_append_batch(&store, vec![entry(&store, region_id, "a2")]);
    // The stall seals the open batch so that an upload is in flight.
    let (object_seq, release) = next_parked_operation(&mut parked).await;
    assert_eq!(1, object_seq);
    for _ in 0..16 {
        tokio::task::yield_now().await;
    }
    assert!(!stalled.is_finished());
    assert!(parked.try_recv().is_err());
    (store, io, parked, stalled, release)
}

/// The reclaim boundary in the header of the object `object_seq`.
async fn reclaim_boundary_of(io: &dyn WalObjectIo, object_seq: u64) -> u64 {
    decode_header(&io.get(object_seq).await.unwrap())
        .unwrap()
        .reclaim_boundary
}

fn release(region_id: RegionId, entry_id: EntryId) -> Release {
    Release {
        region_id,
        entry_id,
    }
}

/// The release records of the object `object_seq`.
async fn releases_of(io: &dyn WalObjectIo, object_seq: u64) -> Vec<Release> {
    let decoded = decode_object(&io.get(object_seq).await.unwrap()).unwrap();
    let record = decoded
        .records
        .iter()
        .find(|record| record.region_id == RELEASE_REGION_ID)
        .unwrap();
    assert_eq!(entry_id(object_seq, 1), record.entry_id);
    decode_releases(&record.payload).unwrap()
}

fn watermark(store: &ObjectStoreLogStore, region_id: RegionId) -> Option<EntryId> {
    store.catalog.read().unwrap().watermark(region_id)
}

/// Object access whose first create lets another object land at a given
/// sequence first, as a create issued before recovery would.
struct RacingIo {
    inner: ObjectStoreIo,
    late: Mutex<Option<(u64, Bytes)>>,
}

#[async_trait::async_trait]
impl WalObjectRead for RacingIo {
    async fn get(&self, object_seq: u64) -> Result<Bytes> {
        self.inner.get(object_seq).await
    }

    async fn get_range(&self, object_seq: u64, offset: u64, len: u64) -> Result<Bytes> {
        self.inner.get_range(object_seq, offset, len).await
    }

    async fn list(&self) -> Result<Vec<ListedObject>> {
        self.inner.list().await
    }

    fn object_path(&self, object_seq: u64) -> String {
        self.inner.object_path(object_seq)
    }

    fn storage(&self) -> String {
        self.inner.storage()
    }
}

#[async_trait::async_trait]
impl WalObjectIo for RacingIo {
    async fn put_if_absent(&self, object_seq: u64, content: Bytes) -> Result<PutResult> {
        let late = self.late.lock().unwrap().take();
        if let Some((late_seq, late)) = late {
            self.inner.put_if_absent(late_seq, late).await?;
        }
        self.inner.put_if_absent(object_seq, content).await
    }

    async fn delete(&self, object_seq: u64) -> Result<()> {
        self.inner.delete(object_seq).await
    }
}

/// Object access whose whole-object reads, or conditional creates, and
/// on request deletes and range reads, park until the test releases
/// them, counting how many are in flight. A release of false fails the
/// operation with a transient error before it reaches the object store,
/// or a create with denied access once `creates_refused` is set.
struct ParkedIo {
    inner: ObjectStoreIo,
    parked: mpsc::UnboundedSender<(u64, oneshot::Sender<bool>)>,
    park_creates: bool,
    creates_refused: AtomicBool,
    /// Whether creates park yet; set once the store opened.
    creates_parked: AtomicBool,
    /// Whether deletes park.
    deletes_parked: AtomicBool,
    range_reads_parked: AtomicBool,
    in_flight: AtomicUsize,
    max_in_flight: AtomicUsize,
}

impl ParkedIo {
    fn over(
        object_store: ObjectStore,
    ) -> (
        Arc<Self>,
        mpsc::UnboundedReceiver<(u64, oneshot::Sender<bool>)>,
    ) {
        Self::new(object_store, false)
    }

    fn parking_creates(
        object_store: ObjectStore,
    ) -> (
        Arc<Self>,
        mpsc::UnboundedReceiver<(u64, oneshot::Sender<bool>)>,
    ) {
        Self::new(object_store, true)
    }

    fn new(
        object_store: ObjectStore,
        park_creates: bool,
    ) -> (
        Arc<Self>,
        mpsc::UnboundedReceiver<(u64, oneshot::Sender<bool>)>,
    ) {
        let (parked, parked_rx) = mpsc::unbounded_channel();
        (
            Arc::new(Self {
                inner: ObjectStoreIo::new(object_store, PREFIX).unwrap(),
                parked,
                park_creates,
                creates_refused: AtomicBool::new(false),
                creates_parked: AtomicBool::new(false),
                deletes_parked: AtomicBool::new(false),
                range_reads_parked: AtomicBool::new(false),
                in_flight: AtomicUsize::new(0),
                max_in_flight: AtomicUsize::new(0),
            }),
            parked_rx,
        )
    }

    /// Parks until the test releases `object_seq` and returns whether the
    /// operation proceeds.
    async fn park(&self, object_seq: u64) -> bool {
        let in_flight = self.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
        self.max_in_flight.fetch_max(in_flight, Ordering::SeqCst);
        let (release, released) = oneshot::channel();
        self.parked.send((object_seq, release)).unwrap();
        let proceed = released.await.unwrap();
        self.in_flight.fetch_sub(1, Ordering::SeqCst);
        proceed
    }
}

#[async_trait::async_trait]
impl WalObjectRead for ParkedIo {
    async fn get(&self, object_seq: u64) -> Result<Bytes> {
        if !self.park_creates && !self.park(object_seq).await {
            return injected_failure("read", self.object_path(object_seq));
        }
        self.inner.get(object_seq).await
    }

    async fn get_range(&self, object_seq: u64, offset: u64, len: u64) -> Result<Bytes> {
        if self.range_reads_parked.load(Ordering::SeqCst) && !self.park(object_seq).await {
            return injected_failure("read", self.object_path(object_seq));
        }
        self.inner.get_range(object_seq, offset, len).await
    }

    async fn list(&self) -> Result<Vec<ListedObject>> {
        self.inner.list().await
    }

    fn object_path(&self, object_seq: u64) -> String {
        self.inner.object_path(object_seq)
    }

    fn storage(&self) -> String {
        self.inner.storage()
    }
}

#[async_trait::async_trait]
impl WalObjectIo for ParkedIo {
    async fn put_if_absent(&self, object_seq: u64, content: Bytes) -> Result<PutResult> {
        if self.park_creates
            && self.creates_parked.load(Ordering::SeqCst)
            && !self.park(object_seq).await
        {
            if self.creates_refused.load(Ordering::SeqCst) {
                return Err(
                    object_store::Error::new(ErrorKind::PermissionDenied, "access denied")
                        .set_persistent(),
                )
                .context(WalObjectStoreSnafu {
                    operation: "write",
                    path: self.object_path(object_seq),
                });
            }
            return injected_failure("write", self.object_path(object_seq));
        }
        self.inner.put_if_absent(object_seq, content).await
    }

    async fn delete(&self, object_seq: u64) -> Result<()> {
        if self.deletes_parked.load(Ordering::SeqCst) && !self.park(object_seq).await {
            return injected_failure("delete", self.object_path(object_seq));
        }
        self.inner.delete(object_seq).await
    }
}

type RangeReads = Arc<Mutex<Vec<(u64, u64, u64)>>>;

/// Object access that records every range read as (sequence, offset,
/// length) and, on request, reports the next conditional create as failed
/// after it wrote the object, fails it with a given error before it
/// writes, stores the same content before it writes, or damages the bytes
/// the next range read returns; it also fails the next listing, or the
/// next range read of an object at an offset, with a transient error,
/// panics in the next range read of a given object, and blocks its thread
/// in the next range read of a given object until the test releases it.
struct RecordingIo {
    inner: ObjectStoreIo,
    reads: RangeReads,
    fail_after_next_put: AtomicBool,
    fail_next_put: Mutex<Option<object_store::Error>>,
    damage_next_range_read: AtomicBool,
    duplicate_next_put: AtomicBool,
    fail_next_list: AtomicBool,
    fail_range_read_at: Mutex<Option<(u64, u64)>>,
    panic_range_read_of: Mutex<Option<u64>>,
    block_range_read_of: Mutex<Option<BlockedRangeRead>>,
}

/// The object whose range read blocks, the sender that reports the read
/// began and the receiver that releases it.
type BlockedRangeRead = (
    u64,
    std::sync::mpsc::Sender<()>,
    std::sync::mpsc::Receiver<()>,
);

impl RecordingIo {
    fn over(object_store: ObjectStore) -> (Arc<Self>, RangeReads) {
        let reads = RangeReads::default();
        let io = Self {
            inner: ObjectStoreIo::new(object_store, PREFIX).unwrap(),
            reads: reads.clone(),
            fail_after_next_put: AtomicBool::new(false),
            fail_next_put: Mutex::new(None),
            damage_next_range_read: AtomicBool::new(false),
            duplicate_next_put: AtomicBool::new(false),
            fail_next_list: AtomicBool::new(false),
            fail_range_read_at: Mutex::new(None),
            panic_range_read_of: Mutex::new(None),
            block_range_read_of: Mutex::new(None),
        };
        (Arc::new(io), reads)
    }

    fn fail_next_put_permanently(&self) {
        let error = object_store::Error::new(
            object_store::ErrorKind::PermissionDenied,
            "injected failure",
        );
        *self.fail_next_put.lock().unwrap() = Some(error);
    }

    /// Fails the next create as a retry layer reports a temporary error
    /// that outlasted its retries.
    fn fail_next_put_persistently(&self) {
        let error = object_store::Error::new(object_store::ErrorKind::Unexpected, "injected")
            .set_temporary()
            .set_persistent();
        *self.fail_next_put.lock().unwrap() = Some(error);
    }
}

#[async_trait::async_trait]
impl WalObjectRead for RecordingIo {
    async fn get(&self, object_seq: u64) -> Result<Bytes> {
        self.inner.get(object_seq).await
    }

    async fn get_range(&self, object_seq: u64, offset: u64, len: u64) -> Result<Bytes> {
        self.reads.lock().unwrap().push((object_seq, offset, len));
        if self
            .fail_range_read_at
            .lock()
            .unwrap()
            .take_if(|at| *at == (object_seq, offset))
            .is_some()
        {
            return injected_failure("read", self.object_path(object_seq));
        }
        let panics = self
            .panic_range_read_of
            .lock()
            .unwrap()
            .take_if(|of| *of == object_seq)
            .is_some();
        assert!(!panics, "injected panic");
        let blocked = self
            .block_range_read_of
            .lock()
            .unwrap()
            .take_if(|(of, ..)| *of == object_seq);
        if let Some((_, began, release)) = blocked {
            began.send(()).unwrap();
            // Blocking the thread keeps an abort from cancelling the read.
            let _ = release.recv();
        }
        let bytes = self.inner.get_range(object_seq, offset, len).await?;
        if self.damage_next_range_read.swap(false, Ordering::Relaxed) {
            let mut damaged = bytes.to_vec();
            if let Some(last) = damaged.last_mut() {
                *last ^= 1;
            }
            return Ok(Bytes::from(damaged));
        }
        Ok(bytes)
    }

    async fn list(&self) -> Result<Vec<ListedObject>> {
        if self.fail_next_list.swap(false, Ordering::Relaxed) {
            return injected_failure("list", PREFIX.to_string());
        }
        self.inner.list().await
    }

    fn object_path(&self, object_seq: u64) -> String {
        self.inner.object_path(object_seq)
    }

    fn storage(&self) -> String {
        self.inner.storage()
    }
}

#[async_trait::async_trait]
impl WalObjectIo for RecordingIo {
    async fn put_if_absent(&self, object_seq: u64, content: Bytes) -> Result<PutResult> {
        if let Some(error) = self.fail_next_put.lock().unwrap().take() {
            return Err(error).context(WalObjectStoreSnafu {
                operation: "write",
                path: self.object_path(object_seq),
            });
        }
        if self.duplicate_next_put.swap(false, Ordering::Relaxed) {
            self.inner
                .put_if_absent(object_seq, content.clone())
                .await?;
        }
        let result = self.inner.put_if_absent(object_seq, content).await?;
        if self.fail_after_next_put.swap(false, Ordering::Relaxed) {
            return injected_failure("write", self.object_path(object_seq));
        }
        Ok(result)
    }

    async fn delete(&self, object_seq: u64) -> Result<()> {
        self.inner.delete(object_seq).await
    }
}
