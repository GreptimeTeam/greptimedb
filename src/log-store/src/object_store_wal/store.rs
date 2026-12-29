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

//! Object store WAL construction, recovery, writes and region reads.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::fmt;
#[cfg(any(test, feature = "testing"))]
use std::ops::Range;
use std::pin::pin;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, PoisonError, RwLock};
use std::time::{Duration, Instant};

use async_stream::{stream, try_stream};
use bytes::Bytes;
use common_base::readable_size::ReadableSize;
use common_telemetry::{debug, error, info, warn};
use common_wal::config::object_store::{
    AckMode, CorruptedSegmentAction, InvalidSetting, ObjectStoreWalConfig,
};
use futures::future::{BoxFuture, OptionFuture};
use futures::stream::FuturesUnordered;
use futures::{StreamExt, TryStreamExt};
use object_store::{ErrorKind, ObjectStore};
use snafu::{IntoError, OptionExt, ResultExt, ensure};
use store_api::logstore::entry::{Entry, NaiveEntry};
use store_api::logstore::provider::{ObjectStoreProvider, Provider};
use store_api::logstore::{
    AppendBatchResponse, AppendTicket, EntryId, LogStore, ObjectStoreWalIoPermit,
    SendableEntryStream, SendableRegionEntryStream,
};
use store_api::storage::RegionId;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, TryAcquireError, mpsc, oneshot, watch};
use tokio::time::MissedTickBehavior;

use crate::error::{
    CorruptedWalObjectSnafu, Error, IncompleteWalEntrySnafu, InvalidProviderSnafu,
    InvalidWalObjectSnafu, InvalidWalObjectStoreSnafu, JoinSnafu, MismatchedWalPrefixSnafu,
    MismatchedWalRegionSnafu, MissingWalHistorySnafu, ObjectStoreWalFailingSnafu,
    ObjectStoreWalLeaseExpiredSnafu, ObjectStoreWalSnafu, ObjectStoreWalStoppedSnafu,
    OversizedWalEntrySnafu, Result, StaleWalObjectSnafu, UnconfirmedWalEpochStartSnafu,
    WalObjectSequenceExhaustedSnafu, WalObjectSequenceUnsettledSnafu, WalStartWithdrawnSnafu,
};
use crate::metrics::{
    METRIC_OBJECT_STORE_WAL_APPEND_ACK_SECONDS, METRIC_OBJECT_STORE_WAL_CREATE_CONFLICTS_TOTAL,
    METRIC_OBJECT_STORE_WAL_CREATE_FAILURES_TOTAL, METRIC_OBJECT_STORE_WAL_CREATED_OBJECTS_TOTAL,
    METRIC_OBJECT_STORE_WAL_CREATES_IN_FLIGHT, METRIC_OBJECT_STORE_WAL_DELETED_OBJECTS_TOTAL,
    METRIC_OBJECT_STORE_WAL_EARLY_SEAL_ALLOWED, METRIC_OBJECT_STORE_WAL_EARLY_SEAL_TESTING,
    METRIC_OBJECT_STORE_WAL_FAILED_DELETES_TOTAL, METRIC_OBJECT_STORE_WAL_FAILING,
    METRIC_OBJECT_STORE_WAL_INDEXED_BYTES, METRIC_OBJECT_STORE_WAL_INDEXED_OBJECTS,
    METRIC_OBJECT_STORE_WAL_IO_PERMISSION_UNAVAILABLE,
    METRIC_OBJECT_STORE_WAL_MISSING_HISTORY_ACCEPTED_TOTAL, METRIC_OBJECT_STORE_WAL_OBJECT_BYTES,
    METRIC_OBJECT_STORE_WAL_OBJECT_ENTRIES, METRIC_OBJECT_STORE_WAL_PENDING_APPEND_BYTES,
    METRIC_OBJECT_STORE_WAL_POISONED_TOTAL, METRIC_OBJECT_STORE_WAL_READ_SECONDS,
    METRIC_OBJECT_STORE_WAL_RECOVERED_OBJECTS_TOTAL, METRIC_OBJECT_STORE_WAL_RECOVERY_SECONDS,
    METRIC_OBJECT_STORE_WAL_REJECTED_APPENDS_TOTAL, METRIC_OBJECT_STORE_WAL_RELEASE_RECORDS_TOTAL,
    METRIC_OBJECT_STORE_WAL_SEAL_TO_DURABLE_SECONDS, METRIC_OBJECT_STORE_WAL_SEALED_BATCHES,
    METRIC_OBJECT_STORE_WAL_SKIPPED_SEGMENTS_TOTAL, METRIC_OBJECT_STORE_WAL_STALLED_APPEND_SECONDS,
    METRIC_OBJECT_STORE_WAL_STALLED_APPENDS_TOTAL, METRIC_OBJECT_STORE_WAL_UNPERSISTED_BYTES,
    init_object_store_wal_metrics,
};
use crate::object_store_wal::batch::{
    OBJECT_SEQ_LIMIT, OpenBatch, SealedEntries, entry_id, sequence_floor,
};
use crate::object_store_wal::catalog::{ObjectCatalog, oldest_pinned_first};
use crate::object_store_wal::early_seal::{self, EarlySealPolicy};
use crate::object_store_wal::format::{
    ChainLink, EncodedObject, FooterEntry, FormatVersion, HEADER_LEN, Header, MAX_PAYLOAD_LEN,
    RELEASE_REGION_ID, Record, Release, decode_header, decode_releases, decode_segment,
    encode_object, encode_releases, object_len,
};
use crate::object_store_wal::index::{
    FetchedObject, FetchedObjects, ensure_vanished_below, fetch_footers, select_chain,
};
use crate::object_store_wal::io::{ObjectStoreIo, PutResult, WalObjectIo};
use crate::object_store_wal::prefetch::{READ_PREFETCH_BYTES, SegmentRange};
use crate::object_store_wal::{
    NodeWalPrefix, ObjectStoreWalReaders, WalReadUpperBound, history, prefetch,
};

const COMMAND_BUFFER: usize = 1024;
/// Appends queued for the actor; a caller beyond them waits to send.
const APPEND_BUFFER: usize = 16;
/// Bound of the entries the pending `durable` appends of a store hold, in
/// estimated bytes: at most these, or one append when that append alone is
/// larger. An append is pending from when its bytes are taken until it is
/// answered and no create holds them, and one that does not fit waits. A larger
/// append waits until no other is pending.
const MAX_PENDING_APPEND_BYTES: usize = 128 * 1024 * 1024;
/// Upper limit of the append size the store asks its callers for. It keeps an
/// append small against [`MAX_PENDING_APPEND_BYTES`], so that several can be
/// pending at a time.
const MAX_APPEND_BYTES: usize = 8 * 1024 * 1024;
/// Delay before retrying a transiently failed enqueued create, and the initial
/// delay for retained releases after a durable rollback.
const CREATE_RETRY_DELAY: Duration = Duration::from_millis(100);
/// Maximum backoff for an enqueued backlog requiring intervention or a durable
/// rollback retaining releases. Both double from [`CREATE_RETRY_DELAY`].
/// The cap bounds recovery delay after storage becomes available.
const MAX_FAILING_RETRY_DELAY: Duration = Duration::from_secs(30);
/// Minimum interval between repeated warnings about upload failures, retained
/// releases or a long history.
const FAILING_LOG_INTERVAL: Duration = Duration::from_secs(60);
/// Descriptors, see [`ObjectCatalog::descriptors_from`], that the newest
/// objects may hold before the regions of older objects become flush
/// candidates. The catalog keeps every descriptor in memory, so objects of
/// many regions ask for flushes earlier. The unit tests of this crate use a
/// value that a few objects reach.
const FLUSH_DESCRIPTOR_THRESHOLD: usize = if cfg!(test) { 8 } else { 1 << 20 };
/// Time without a move of the reclaim boundary after which the store warns
/// about a history above [`FLUSH_DESCRIPTOR_THRESHOLD`].
const LONG_HISTORY_STALL: Duration = Duration::from_secs(300);
/// Regions that the warning about a long history lists at most.
const MAX_LOGGED_REGIONS: usize = 10;
/// Number of objects whose footers recovery fetches at a time. On S3 an
/// object costs two reads, its header and its tail, tens of milliseconds per
/// lane however many vCPUs the node has, and recovery time scales with objects
/// divided by concurrency up to 128 lanes without throttling: at 64 about
/// 10,000 objects recover in about 10 s instead of about 100 s at 8, while the
/// reads use about a third of S3's request rate per prefix, leaving room for
/// the data file reads of start-up. Each lane holds one
/// [`crate::object_store_wal::index::RECOVERY_TAIL_WINDOW`], 4 MiB in all.
const RECOVERY_CONCURRENCY: usize = 64;

/// The limits of the upload queue, all derived from
/// [`max_in_flight_creates`](ObjectStoreWalConfig::max_in_flight_creates).
#[derive(Debug, Clone, Copy)]
struct UploadLimits {
    /// Creates in flight.
    creates: usize,
    /// Deletes in flight.
    deletes: usize,
    /// Sealed batches that may wait to be created or indexed. One admission
    /// can seal two batches, the open batch before an append that would
    /// exhaust its positions and the append's own batch, so the actor admits an
    /// append only while two more fit and holds it back otherwise: a stalled
    /// object store holds callers back instead of growing the backlog.
    sealed_batches: usize,
}

impl UploadLimits {
    const fn new(max_in_flight_creates: usize) -> Self {
        Self {
            creates: max_in_flight_creates,
            deletes: max_in_flight_creates,
            sealed_batches: 2 * max_in_flight_creates,
        }
    }
}

/// A log store over the immutable WAL objects under one prefix.
///
/// Appends are admitted into an open batch. A background actor seals the batch
/// when it reaches the size limit or the flush interval elapses, or in the
/// `durable` mode earlier, see
/// [`durable_batch_wait`](ObjectStoreWalConfig::durable_batch_wait), and creates
/// the object under the next sequence while it keeps admitting entries into the
/// next batch; up to
/// [`max_in_flight_creates`](ObjectStoreWalConfig::max_in_flight_creates)
/// creates run at a time.
/// Objects are indexed in the catalog in sequence order. In the `durable`
/// acknowledgement mode an append returns once its object is durable and
/// indexed, so an acknowledged entry never has a missing predecessor; in the
/// `enqueued` mode it returns on admission and the object is created in the
/// background. While twice as many batches as
/// [`max_in_flight_creates`](ObjectStoreWalConfig::max_in_flight_creates)
/// wait to become durable no append is admitted, in the `durable` mode an
/// append waits while the pending ones leave it too little of 128 MiB, and in
/// the `enqueued` mode appends are rejected while the object store refuses the
/// backlog with an error that requires intervention. A segment that a read cannot
/// decode is handled as `on_corrupted_segment` says. Objects below the reclaim
/// boundary of the last indexed object are deleted in the background. A
/// permanent release (`release_region` or `obsolete_all`) seals an object at
/// once and returns, in both modes, once that object is durable and indexed.
/// Bounded releases acknowledge admission and coalesce until a batch is sealed.
pub struct ObjectStoreLogStore {
    prefix: String,
    /// The configuration and generation the prefix comes from. The prefix of every node
    /// derives from them, so all nodes under the root share this store's generation.
    config: ObjectStoreWalConfig,
    generation: u64,
    /// Reads the WAL of any node, this node's included, see [`LogStore::read_node`].
    node_readers: ObjectStoreWalReaders,
    /// The storage the prefix is read from, as configured, for messages.
    storage: String,
    ack_mode: AckMode,
    on_corrupted_segment: CorruptedSegmentAction,
    accept_missing_history: bool,
    /// Whether the prefix held no object when the store opened.
    found_empty: bool,
    /// The sequence above the newest object holding entries that recovery
    /// indexed, zero when it indexed none.
    history_end: u64,
    started_regions: StartedRegions,
    io: Arc<dyn WalObjectIo>,
    catalog: Arc<RwLock<ObjectCatalog>>,
    /// Segments that reads skipped, per region and by object sequence.
    wal_holes: WalHoles,
    /// Objects with a delete in flight, which a read consults.
    deleting: Arc<DeletingObjects>,
    /// Bytes the reads may fetch ahead, see [`READ_PREFETCH_BYTES`].
    read_prefetch_budget: Arc<Semaphore>,
    terminal_error: TerminalError,
    stopped: Arc<AtomicBool>,
    /// Permission for new object-store creates and deletes. It is absent for
    /// standalone stores and installed by a metasrv-controlled datanode.
    io_permit: IoPermitSlot,
    command_tx: mpsc::Sender<Command>,
    /// Bytes the `durable` appends may hold, see [`MAX_PENDING_APPEND_BYTES`].
    /// Closed once the store is stopped or records a terminal error.
    append_budget: Arc<Semaphore>,
    /// How often the actor failed its unindexed work for lack of the I/O
    /// permission. A change fails the appends that wait for the budget, as
    /// the expiry fails the append the actor holds back.
    lease_expirations: Arc<AtomicU64>,
    append_tx: mpsc::Sender<QueuedAppend>,
    /// Longest payload an entry may have, [`MAX_PAYLOAD_LEN`] unless a test
    /// lowers it.
    max_payload_len: usize,
    #[cfg(any(test, feature = "testing"))]
    admitted_appends: watch::Receiver<usize>,
    #[cfg(any(test, feature = "testing"))]
    creates_held: watch::Sender<bool>,
    #[cfg(any(test, feature = "testing"))]
    creates_fail: Arc<AtomicBool>,
    #[cfg(any(test, feature = "testing"))]
    next_create_fails_after_write: Arc<AtomicBool>,
    #[cfg(any(test, feature = "testing"))]
    parked_creates: watch::Receiver<usize>,
    #[cfg(any(test, feature = "testing"))]
    durability_waits: watch::Receiver<usize>,
}

/// Regions whose history starts in the store: those created on it and those
/// it opened by accepting a missing history. The store registers a region and
/// the actor decides a withdrawal under this lock, so neither misses the
/// other.
type StartedRegions = Arc<Mutex<HashSet<RegionId>>>;

type WalHoles = Arc<Mutex<HashMap<RegionId, BTreeMap<u64, WalHole>>>>;
type IoPermitSlot = Arc<OnceLock<Arc<dyn ObjectStoreWalIoPermit>>>;

/// A segment a read skipped because it did not decode: the entries of one
/// region in one object are missing from every read of that region.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WalHole {
    /// Key of the object that holds the segment.
    pub path: String,
    pub object_seq: u64,
    /// Entry id range the footer records for the segment.
    pub min_entry_id: EntryId,
    pub max_entry_id: EntryId,
}

/// The regions that hold unreleased entries in a store, listed together with
/// a bound, see [`ObjectStoreLogStore::unreleased_regions`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnreleasedRegions {
    /// Regions with an entry above their obsolete watermark in an indexed
    /// object.
    pub region_ids: Vec<RegionId>,
    /// The largest entry id the store has ever indexed, or zero without one.
    /// Every entry of a listed region at or below it is durable. Every entry
    /// not yet indexed at the listing, and every entry appended later, is
    /// above it, so a release through it keeps them, and their region is
    /// listed again once they are indexed.
    pub entry_id_bound: EntryId,
}

type TerminalError = Arc<Mutex<Option<Arc<Error>>>>;

/// The delete attempts in flight, one per object.
///
/// The actor registers an attempt before its delete starts, unindexes the
/// object if the delete succeeded, and only then settles the attempt and takes
/// it out, so an object without an attempt was either never collected or is
/// already unindexed. [`is_collected`] depends on that order.
#[derive(Debug, Default)]
struct DeletingObjects {
    /// The settlement flag of the attempt in flight per object sequence.
    attempts: Mutex<BTreeMap<u64, watch::Sender<bool>>>,
}

impl DeletingObjects {
    fn lock(&self) -> std::sync::MutexGuard<'_, BTreeMap<u64, watch::Sender<bool>>> {
        self.attempts.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn start(&self, object_seq: u64) {
        self.lock().insert(object_seq, watch::channel(false).0);
    }

    fn contains(&self, object_seq: u64) -> bool {
        self.lock().contains_key(&object_seq)
    }

    /// Settles the attempt of `object_seq` and takes it out, releasing the
    /// reads that wait for it.
    fn finish(&self, object_seq: u64) {
        if let Some(settled) = self.lock().remove(&object_seq) {
            settled.send_replace(true);
        }
    }

    /// Settles every attempt the actor will never complete because it exited:
    /// their objects stay indexed, so waiting reads report their error.
    fn abandon_all(&self) {
        for (_, settled) in std::mem::take(&mut *self.lock()) {
            settled.send_replace(true);
        }
    }

    /// Returns the settlement of the attempt in flight for `object_seq`, or
    /// `None` when no delete of it is in flight.
    fn attempt(&self, object_seq: u64) -> Option<watch::Receiver<bool>> {
        self.lock().get(&object_seq).map(watch::Sender::subscribe)
    }

    /// Waits until no delete is in flight.
    #[cfg(any(test, feature = "testing"))]
    async fn wait_until_empty(&self) {
        loop {
            let in_flight = self
                .lock()
                .values()
                .map(watch::Sender::subscribe)
                .collect::<Vec<_>>();
            if in_flight.is_empty() {
                return;
            }
            for mut settled in in_flight {
                let _ = settled.wait_for(|settled| *settled).await;
            }
        }
    }
}

impl fmt::Debug for ObjectStoreLogStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ObjectStoreLogStore")
            .field("prefix", &self.prefix)
            .field("ack_mode", &self.ack_mode)
            .field("on_corrupted_segment", &self.on_corrupted_segment)
            .finish_non_exhaustive()
    }
}

impl ObjectStoreLogStore {
    /// Builds the store under the node and generation prefix derived from `config`,
    /// recovering the catalog from the objects that already exist and writing
    /// the object that starts the epoch of this instance. Before it recovers,
    /// it fails unless the object store refuses to overwrite an object on a
    /// conditional create. Recovery fails on the first corrupted or
    /// conflicting object.
    pub async fn try_new(
        object_store: ObjectStore,
        config: &ObjectStoreWalConfig,
        node_id: u64,
        generation: u64,
    ) -> Result<Arc<Self>> {
        let prefix = config.node_prefix(node_id, generation);
        let io = ObjectStoreIo::new(object_store.clone(), &prefix)?;
        io.probe_conditional_create().await?;
        let node_readers = ObjectStoreWalReaders::new(object_store);
        Self::open(Arc::new(io), config, prefix, generation, node_readers).await
    }

    async fn open(
        io: Arc<dyn WalObjectIo>,
        config: &ObjectStoreWalConfig,
        prefix: String,
        generation: u64,
        node_readers: ObjectStoreWalReaders,
    ) -> Result<Arc<Self>> {
        config.validate().map_err(|invalid| {
            InvalidWalObjectStoreSnafu {
                reason: invalid.to_string(),
            }
            .build()
        })?;
        let max_batch_bytes = usize_bytes(config.max_batch_bytes, "max_batch_bytes")?;
        let max_unpersisted_bytes =
            usize_bytes(config.max_unpersisted_bytes, "max_unpersisted_bytes")?;
        init_object_store_wal_metrics();
        let recovery_started_at = Instant::now();
        let Recovered {
            mut catalog,
            next_object_seq,
            tip,
            max_epoch,
            reclaim_boundary,
            unindexed,
            released_entry_ids,
            recovered_objects,
            skipped_epochs,
        } = recover(io.as_ref()).await?;
        if let Some(tip) = tip
            && tip.epoch < max_epoch
        {
            let skipped = skipped_epochs
                .iter()
                .map(|(epoch, objects)| {
                    format!(
                        "epoch {epoch}: {} objects, sequences {}..={}",
                        objects.objects, objects.first_object_seq, objects.last_object_seq
                    )
                })
                .collect::<Vec<_>>()
                .join("; ");
            let reason = format!(
                "WAL chain in {prefix} would fall back from epoch {max_epoch} to {}; skipped objects after the selected tip: {skipped}. Recover the missing objects, or set accept_missing_history only after all previous writers have exited and acknowledged unflushed data loss is accepted",
                tip.epoch,
            );
            if !config.accept_missing_history {
                return CorruptedWalObjectSnafu { reason }.fail();
            }
            warn!(
                "{reason}; accepting the fallback because accept_missing_history is enabled; acknowledged unflushed data may be lost"
            );
        }
        // Every epoch is one above the sequence of the start object its
        // instance created, and every object is at or above its start object,
        // so an epoch above the next sequence names no instance that ran.
        ensure!(
            max_epoch <= next_object_seq,
            CorruptedWalObjectSnafu {
                reason: format!(
                    "an object carries epoch {max_epoch}, above the next sequence {next_object_seq}"
                ),
            }
        );
        let found_empty = next_object_seq == 0;
        let history_end = sequence_floor(catalog.max_entry_id());
        // Only a recovery that succeeded is reported, so that the objects
        // counted and the time measured are those of the same recoveries.
        METRIC_OBJECT_STORE_WAL_RECOVERED_OBJECTS_TOTAL.inc_by(recovered_objects);
        METRIC_OBJECT_STORE_WAL_RECOVERY_SECONDS
            .observe(recovery_started_at.elapsed().as_secs_f64());
        publish_indexed(&catalog);
        // A chain without any segment holds no history, so the start object
        // reclaims every object below it. A start object that another
        // instance withdraws after this recovery listed it is then below the
        // boundary, and its delete leaves this chain complete.
        let start_boundary = if catalog.max_entry_ids().is_empty() {
            next_object_seq
        } else {
            reclaim_boundary
        };
        let format_version = if config.compress_segments {
            FormatVersion::V2
        } else {
            FormatVersion::V1
        };
        let (start, moved_past) = start_epoch(
            io.as_ref(),
            format_version,
            next_object_seq,
            tip,
            start_boundary,
        )
        .await?;
        let epoch = start.epoch;
        // The epoch identifies this instance in every object it writes.
        info!(
            "Opened object store WAL under {prefix} at epoch {epoch}, start object {}",
            start.object_seq
        );
        catalog
            .insert_object(start.object_seq, Vec::new())
            .with_context(|_| InvalidWalObjectSnafu {
                path: io.object_path(start.object_seq),
            })?;
        METRIC_OBJECT_STORE_WAL_INDEXED_OBJECTS.inc();
        METRIC_OBJECT_STORE_WAL_INDEXED_BYTES.add(object_len(&[]) as i64);
        // The release records are the only watermarks recorded yet.
        for (region_id, entry_id) in released_entry_ids {
            catalog.obsolete(region_id, entry_id);
        }
        let writer_reclaim_boundary = catalog.reclaim_boundary(reclaim_boundary);
        let issued_entry_ids = catalog.max_entry_ids().clone();
        let catalog = Arc::new(RwLock::new(catalog));
        let wal_holes = WalHoles::default();
        let deleting = Arc::new(DeletingObjects::default());
        let terminal_error = TerminalError::default();
        let stopped = Arc::new(AtomicBool::new(false));
        let io_permit = Arc::new(OnceLock::new());
        let (command_tx, command_rx) = mpsc::channel(COMMAND_BUFFER);
        let append_budget = Arc::new(Semaphore::new(MAX_PENDING_APPEND_BYTES));
        let lease_expirations = Arc::new(AtomicU64::new(0));
        let (append_tx, append_rx) = mpsc::channel(APPEND_BUFFER);
        #[cfg(any(test, feature = "testing"))]
        let (admitted_appends_tx, admitted_appends_rx) = watch::channel(0);
        #[cfg(any(test, feature = "testing"))]
        let (creates_held_tx, creates_held_rx) = watch::channel(false);
        #[cfg(any(test, feature = "testing"))]
        let (parked_creates_tx, parked_creates_rx) = watch::channel(0);
        #[cfg(any(test, feature = "testing"))]
        let create_hooks = CreateHooks {
            held: creates_held_rx,
            parked: Arc::new(parked_creates_tx),
            fail: Arc::default(),
            next_fails_after_write: Arc::default(),
            #[cfg(test)]
            encoding_gate: Arc::default(),
        };
        #[cfg(any(test, feature = "testing"))]
        let (durability_waits_tx, durability_waits_rx) = watch::channel(0);

        let started_regions = StartedRegions::default();
        let early_seal_wait = (config.ack_mode == AckMode::Durable
            && config.durable_batch_wait < config.flush_interval)
            .then_some(config.durable_batch_wait);
        let early_seal_policy = (early_seal_wait.is_some() && config.durable_batch_wait_adaptive)
            .then(|| EarlySealPolicy::new(Instant::now()));
        let actor = Actor {
            io: io.clone(),
            started_regions: started_regions.clone(),
            withdrawal: Withdrawal::Kept,
            catalog: catalog.clone(),
            wal_holes: wal_holes.clone(),
            terminal_error: terminal_error.clone(),
            stopped: stopped.clone(),
            io_permit: io_permit.clone(),
            io_blocked: false,
            io_permission_unavailable: false,
            command_rx,
            append_budget: append_budget.clone(),
            lease_expirations: lease_expirations.clone(),
            append_rx,
            ack_mode: config.ack_mode,
            limits: UploadLimits::new(config.max_in_flight_creates),
            max_unpersisted_bytes,
            max_unpersisted_age: config.max_unpersisted_age,
            open_batch: OpenBatch::new(max_batch_bytes),
            issued_entry_ids,
            pending: Vec::new(),
            sealed: VecDeque::new(),
            creates: FuturesUnordered::new(),
            published_queue: QueueGauges::default(),
            stalled: None,
            failing: None,
            durable_waiters: Vec::new(),
            stop: Vec::new(),
            stop_error: None,
            next_object_seq: start
                .object_seq
                .checked_add(1)
                .filter(|next_object_seq| *next_object_seq < OBJECT_SEQ_LIMIT),
            format_version,
            epoch,
            last_indexed: start,
            reclaim_boundary: writer_reclaim_boundary,
            reclaim_boundary_moved_at: Instant::now(),
            durable_reclaim_boundary: reclaim_boundary,
            unindexed: unindexed.into_iter().chain(moved_past).collect(),
            pending_releases: BTreeMap::new(),
            handoff_waiters: Vec::new(),
            deferred_handoffs: HashMap::new(),
            release_retry: RetryBackoff::default(),
            release_retry_logged_at: None,
            long_history_warned_at: None,
            creating: HashSet::new(),
            deleting: deleting.clone(),
            deletes: FuturesUnordered::new(),
            failed_deletes: HashSet::new(),
            flush_interval: config.flush_interval,
            early_seal_wait,
            early_seal_policy,
            published_early_seal: EarlySealGauges::default(),
            #[cfg(any(test, feature = "testing"))]
            admitted_appends: admitted_appends_tx,
            #[cfg(any(test, feature = "testing"))]
            create_hooks: create_hooks.clone(),
            #[cfg(any(test, feature = "testing"))]
            durability_waits: durability_waits_tx,
            #[cfg(test)]
            long_history_clock_offset: Duration::ZERO,
        };
        #[cfg(test)]
        LIVE_ACTORS.fetch_add(1, Ordering::SeqCst);
        common_runtime::spawn_global(actor.run());
        let storage = match config.storage_provider.as_str() {
            "" => format!("the default storage ({})", io.storage()),
            name => format!("storage provider {name:?} ({})", io.storage()),
        };
        Ok(Arc::new(Self {
            prefix,
            config: config.clone(),
            generation,
            node_readers,
            storage,
            ack_mode: config.ack_mode,
            on_corrupted_segment: config.on_corrupted_segment,
            accept_missing_history: config.accept_missing_history,
            found_empty,
            history_end,
            started_regions,
            io,
            catalog,
            wal_holes,
            deleting,
            read_prefetch_budget: Arc::new(Semaphore::new(READ_PREFETCH_BYTES)),
            terminal_error,
            stopped,
            io_permit,
            command_tx,
            append_budget,
            lease_expirations,
            append_tx,
            max_payload_len: MAX_PAYLOAD_LEN,
            #[cfg(any(test, feature = "testing"))]
            admitted_appends: admitted_appends_rx,
            #[cfg(any(test, feature = "testing"))]
            creates_held: creates_held_tx,
            #[cfg(any(test, feature = "testing"))]
            creates_fail: create_hooks.fail,
            #[cfg(any(test, feature = "testing"))]
            next_create_fails_after_write: create_hooks.next_fails_after_write,
            #[cfg(any(test, feature = "testing"))]
            parked_creates: parked_creates_rx,
            #[cfg(any(test, feature = "testing"))]
            durability_waits: durability_waits_rx,
        }))
    }

    /// Returns the largest entry id of the provider's region whose object is
    /// durable and indexed, or zero for a region without such entries. In the
    /// `enqueued` acknowledgement mode an entry id that an append returned
    /// stays above this value until the object holding it is created.
    pub(crate) fn durable_entry_id(&self, provider: &Provider) -> Result<EntryId> {
        self.check_terminal()?;
        let region_id = self.region_of(provider)?;
        Ok(self.durable_entry_id_of(region_id))
    }

    fn durable_entry_id_of(&self, region_id: RegionId) -> EntryId {
        let catalog = self.catalog.read().unwrap_or_else(PoisonError::into_inner);
        catalog.region_max_entry_id(region_id).unwrap_or(0)
    }

    /// Fences new object-store creates and deletes with `permit`.
    ///
    /// The current in-flight operation is not revoked. Supplying a permit is
    /// a cluster integration concern; standalone stores keep the default
    /// unrestricted behavior.
    /// Installation is allowed once; renewals update the installed permit itself.
    pub fn set_io_permit(&self, permit: Arc<dyn ObjectStoreWalIoPermit>) -> Result<()> {
        self.io_permit
            .set(permit)
            .map_err(|_| crate::error::WalIoPermitAlreadyInstalledSnafu.build())
    }

    /// Returns the segments of the provider's region that reads of this store
    /// skipped because they did not decode, ordered by object sequence. Holes
    /// are kept in memory only: a store opened later on the same prefix
    /// records them again when its reads meet the segments.
    pub fn wal_holes(&self, provider: &Provider) -> Result<Vec<WalHole>> {
        let region_id = self.region_of(provider)?;
        Ok(self
            .wal_holes
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&region_id)
            .map(|holes| holes.values().cloned().collect())
            .unwrap_or_default())
    }

    /// Lists the regions that hold unreleased entries in this store, from the
    /// in-memory catalog without I/O. The listing includes open regions, so
    /// the caller releases only the regions that no longer need their
    /// entries, through [`UnreleasedRegions::entry_id_bound`] with
    /// [`release_entries`](LogStore::release_entries). A release takes effect
    /// in memory once admitted and survives a restart once the object carrying
    /// its record is durable on the recovered chain. A region whose entries are
    /// obsolete only in memory, see [`obsolete`](LogStore::obsolete), is listed
    /// again by a store opened later.
    pub fn unreleased_regions(&self) -> UnreleasedRegions {
        // Limits of zero select every region with a live segment. The sort
        // runs without the guard, as in `flush_candidates`.
        let (candidates, entry_id_bound) = {
            let catalog = self.catalog.read().unwrap_or_else(PoisonError::into_inner);
            (catalog.flush_candidates(0, 0), catalog.max_entry_id())
        };
        UnreleasedRegions {
            region_ids: oldest_pinned_first(candidates),
            entry_id_bound,
        }
    }

    /// Returns the provider that selects `region_id` in this store.
    pub fn provider(&self, region_id: RegionId) -> Provider {
        Provider::object_store_provider(region_id, self.prefix.clone())
    }

    /// Returns the region of `provider`, which must select this store's prefix.
    fn region_of(&self, provider: &Provider) -> Result<RegionId> {
        let provider =
            provider
                .as_object_store_provider()
                .with_context(|| InvalidProviderSnafu {
                    expected: ObjectStoreProvider::type_name(),
                    actual: provider.type_name(),
                })?;
        ensure!(
            provider.prefix == self.prefix,
            MismatchedWalPrefixSnafu {
                expected: self.prefix.clone(),
                actual: provider.prefix.clone(),
            }
        );
        Ok(provider.region_id)
    }

    /// Reads `regions`, each from the entry id paired with it, hiding obsolete
    /// entries and fetching up to `depth` ranges at a time.
    fn read_segments(
        &self,
        regions: Vec<(RegionId, EntryId)>,
        depth: usize,
    ) -> Result<SendableRegionEntryStream<'static, Entry, Error>> {
        let mut region_starts = HashMap::with_capacity(regions.len());
        let mut objects: BTreeMap<u64, Vec<FooterEntry>> = BTreeMap::new();
        {
            let catalog = self.catalog.read().unwrap_or_else(PoisonError::into_inner);
            for (region_id, entry_id) in regions {
                let obsolete = catalog.watermark(region_id);
                let start_entry_id =
                    entry_id.max(obsolete.map_or(0, |obsolete| obsolete.saturating_add(1)));
                region_starts.insert(region_id, (self.provider(region_id), start_entry_id));
                if let Some(max_entry_id) = catalog.region_max_entry_id(region_id)
                    && start_entry_id <= max_entry_id
                    && obsolete != Some(EntryId::MAX)
                {
                    let segments =
                        catalog.objects_for_entry_range(region_id, start_entry_id, max_entry_id)?;
                    for (object_seq, entry) in segments {
                        objects.entry(object_seq).or_default().push(entry.clone());
                    }
                }
            }
        }
        let ranges = objects
            .into_iter()
            .flat_map(|(object_seq, segments)| SegmentRange::plan(object_seq, segments));

        let io = self.io.clone();
        let catalog = self.catalog.clone();
        let deleting = self.deleting.clone();
        let on_corrupted_segment = self.on_corrupted_segment;
        let wal_holes = self.wal_holes.clone();
        let prefetch_budget = self.read_prefetch_budget.clone();
        Ok(Box::pin(stream! {
            let started_at = Instant::now();
            let mut segments = prefetch::ranges(io.clone(), ranges, depth, prefetch_budget);
            while let Some((object_seq, footer_entry, fetched)) = segments.next().await {
                let region_id = footer_entry.region_id;
                // The read of the region ended with its error.
                let Some((provider, start_entry_id)) = region_starts.get(&region_id) else {
                    continue;
                };
                let records = match fetched {
                    Ok(records) => records,
                    Err(error) if is_collected(&catalog, &deleting, object_seq).await => {
                        debug!(
                            "Skipped WAL object {} (sequence {}), collected after the read listed it: {error}",
                            io.object_path(object_seq),
                            object_seq
                        );
                        continue;
                    }
                    Err(error @ Error::InvalidWalObject { .. })
                        if on_corrupted_segment == CorruptedSegmentAction::Skip =>
                    {
                        record_skipped_segment(&catalog, &wal_holes, io.as_ref(), object_seq, &footer_entry, &error);
                        continue;
                    }
                    Err(error) => {
                        region_starts.remove(&region_id);
                        yield (region_id, Err(error));
                        continue;
                    }
                };
                let entries = records
                    .into_iter()
                    .filter(|record| record.entry_id >= *start_entry_id)
                    .map(|record| {
                        Entry::Naive(NaiveEntry {
                            provider: provider.clone(),
                            region_id,
                            entry_id: record.entry_id,
                            data: record.payload.into(),
                        })
                    })
                    .collect::<Vec<_>>();
                if !entries.is_empty() {
                    yield (region_id, Ok(entries));
                }
            }
            METRIC_OBJECT_STORE_WAL_READ_SECONDS.observe(started_at.elapsed().as_secs_f64());
        }))
    }

    fn check_region(&self, provider: &Provider, region_id: RegionId) -> Result<()> {
        self.check_terminal()?;
        let provider_region = self.region_of(provider)?;
        ensure!(
            provider_region == region_id,
            MismatchedWalRegionSnafu {
                region_id,
                reason: format!("provider belongs to region {provider_region}"),
            }
        );
        Ok(())
    }

    fn check_terminal(&self) -> Result<()> {
        match terminal(&self.terminal_error) {
            Some(error) => Err(shared(&error)),
            None => Ok(()),
        }
    }

    /// Refuses new appends and fails those that wait for the append budget now,
    /// not after the uploads: the step of [`stop`](LogStore::stop) before it
    /// sends the command.
    fn mark_stopped(&self) {
        self.stopped.store(true, Ordering::Release);
        self.append_budget.close();
    }

    /// Checks `entries` and sends them to the actor, which admits appends in
    /// the order they are sent, and returns the receiver of the answer; a
    /// batch without entries is not sent and has none.
    async fn send_append(
        &self,
        entries: Vec<Entry>,
    ) -> Result<Option<oneshot::Receiver<Result<AppendBatchResponse>>>> {
        ensure!(
            !self.stopped.load(Ordering::Acquire),
            ObjectStoreWalStoppedSnafu
        );
        self.check_terminal()?;
        if entries.is_empty() {
            return Ok(None);
        }
        for entry in &entries {
            let region_id = self.region_of(entry.provider())?;
            ensure!(
                region_id == entry.region_id(),
                MismatchedWalRegionSnafu {
                    region_id: entry.region_id(),
                    reason: format!("provider belongs to region {region_id}"),
                }
            );
            ensure!(entry.is_complete(), IncompleteWalEntrySnafu { region_id });
            check_payload_len(region_id, entry.payload_len(), self.max_payload_len)?;
        }

        let requested_at = Instant::now();
        let charge = match self.ack_mode {
            AckMode::Durable => Some(self.charge_append(&entries).await?),
            AckMode::Enqueued => None,
        };
        let (sender, receiver) = oneshot::channel();
        self.append_tx
            .send((
                entries,
                AppendResponse {
                    sender,
                    requested_at,
                    charge,
                },
            ))
            .await
            .ok()
            .context(ObjectStoreWalStoppedSnafu)?;
        Ok(Some(receiver))
    }

    /// Takes the bytes of `entries` from the append budget, or the whole budget
    /// when they exceed it, and waits while the pending appends leave too
    /// little of it. A wait does not start while the store lacks the I/O
    /// permission, and fails once the store is stopped or records a terminal
    /// error. When it gets the bytes and after every flush interval until then,
    /// it also fails if the permission is absent, or if the actor failed its
    /// unindexed work for lack of it since the wait began.
    async fn charge_append(&self, entries: &[Entry]) -> Result<Arc<AppendCharge>> {
        let requested = entries.iter().map(Entry::estimated_size).sum::<usize>();
        let charged = requested.min(MAX_PENDING_APPEND_BYTES) as u32;
        let permit = match self.append_budget.clone().try_acquire_many_owned(charged) {
            Err(TryAcquireError::NoPermits) => {
                // Read before the permission, so no later expiry is missed.
                let expirations = self.lease_expirations.load(Ordering::Acquire);
                let permit = if io_allowed(&self.io_permit) {
                    METRIC_OBJECT_STORE_WAL_STALLED_APPENDS_TOTAL.inc();
                    debug!(
                        "Append of {requested} estimated bytes waits for the WAL append budget, {} of {MAX_PENDING_APPEND_BYTES} bytes available",
                        self.append_budget.available_permits()
                    );
                    let stalled_at = Instant::now();
                    let permit = self.wait_for_append_budget(charged, expirations).await;
                    METRIC_OBJECT_STORE_WAL_STALLED_APPEND_SECONDS
                        .observe(stalled_at.elapsed().as_secs_f64());
                    permit
                } else {
                    ObjectStoreWalLeaseExpiredSnafu.fail()
                };
                permit.inspect_err(|_| {
                    debug!(
                        "Append of {requested} estimated bytes that needs the WAL append budget refused over the I/O permission, actor acted on an expiry during the wait: {}",
                        self.lease_expirations.load(Ordering::Acquire) != expirations
                    );
                })?
            }
            permit => permit.ok(),
        };
        let Some(permit) = permit else {
            if !self.stopped.load(Ordering::Acquire) {
                self.check_terminal()?;
            }
            return ObjectStoreWalStoppedSnafu.fail();
        };
        Ok(Arc::new(AppendCharge::new(permit)))
    }

    /// Waits for `charged` bytes of the append budget and returns `None` once
    /// it is closed. The creates that hold the bytes may outlive the I/O
    /// permission, so the wait checks it every flush interval, as the actor
    /// does. An expiry can also return the bytes, and the permission may be
    /// back before the wait resumes, so a wait that gets them checks it too,
    /// and fails if `lease_expirations` moved from `expirations`.
    async fn wait_for_append_budget(
        &self,
        charged: u32,
        expirations: u64,
    ) -> Result<Option<OwnedSemaphorePermit>> {
        let mut acquire = pin!(self.append_budget.clone().acquire_many_owned(charged));
        loop {
            // A timeout keeps the place in the queue.
            let acquired = tokio::time::timeout(self.config.flush_interval, &mut acquire).await;
            if matches!(acquired, Ok(Err(_))) {
                return Ok(None);
            }
            ensure!(
                io_allowed(&self.io_permit)
                    && self.lease_expirations.load(Ordering::Acquire) == expirations,
                ObjectStoreWalLeaseExpiredSnafu
            );
            if let Ok(Ok(permit)) = acquired {
                return Ok(Some(permit));
            }
        }
    }

    /// Releases the region: its watermark moves up to the release in memory
    /// and a release record of it goes into an object sealed at once, and the
    /// call returns once that object is durable and indexed, in both
    /// acknowledgement modes, or with the error that failed it. A `full`
    /// release reaches [`EntryId::MAX`]; any other the largest id the store
    /// handed out for the region, which every entry of the region it holds is
    /// at or below. When the object fails, the next sealed batch carries the
    /// record again. Recovery seeds the watermark from the record, so a store
    /// opened later collects the objects of a region that is never opened
    /// again.
    async fn release(&self, region_id: RegionId, full: bool) -> Result<()> {
        let (response_tx, response_rx) = oneshot::channel();
        self.command_tx
            .send(Command::Release {
                region_id,
                full,
                response: response_tx,
            })
            .await
            .ok()
            .context(ObjectStoreWalStoppedSnafu)?;
        response_rx.await.ok().context(ObjectStoreWalStoppedSnafu)?
    }

    /// Returns why the prefix cannot hold the WAL history of `region_id`
    /// through the watermark `entry_id`, or `None` when it can.
    ///
    /// Two invariants of a prefix decide it. First, a prefix that any store
    /// opened is never empty afterwards, unless that store withdrew its start
    /// object, see [`withdraw_start`](Self::withdraw_start): every open writes
    /// its start object before it admits an append, and collection deletes
    /// only objects below the reclaim boundary of the last indexed object,
    /// which carries a boundary at or below its own sequence (a larger one
    /// fails its header check), so the newest indexed object always stays.
    /// Second, a watermark a region persisted names an object at or below
    /// the newest object holding entries that any later recovery of the
    /// prefix indexes. The entry it names was durable and indexed when the
    /// watermark was persisted, since an append of the `durable` mode returns
    /// only then and Mito waits for durability before it publishes a
    /// watermark in the `enqueued` mode. No durable boundary passes the
    /// newest object holding entries: a batch carries at most the sequence
    /// after the last indexed object, which is below the batch, and a start
    /// object carries the boundary recovery found, or its own sequence on a
    /// chain without segments. So that object stays, and
    /// recovery indexes it on the chain of the tip. The segment of release
    /// records counts as entries: it never holds the reclaim boundary, so an
    /// object holding only releases can be the one that collection keeps
    /// while it deletes every older object. Objects without segments, such as
    /// the start objects of opens this check refused, do not move it.
    ///
    /// So the history is missing when this store found the prefix empty, or
    /// when the watermark names an object above the newest one holding
    /// entries that it found, unless the region's history starts in this
    /// store or the catalog holds the region's entries through the
    /// watermark: those of a region written since the store opened.
    fn missing_history(&self, region_id: RegionId, entry_id: EntryId) -> Option<String> {
        if self
            .started_regions
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .contains(&region_id)
        {
            return None;
        }
        history::missing_history(
            &self.catalog.read().unwrap_or_else(PoisonError::into_inner),
            region_id,
            entry_id,
            self.found_empty,
            self.history_end,
        )
    }

    /// Deletes the start object of a store that found its prefix empty and
    /// whose open of an existing region is refused, so that the next open
    /// finds the prefix empty again and refuses the region as well, instead
    /// of passing a region that never flushed. The actor gives the object up
    /// only while the store has admitted nothing, has no batch, holds no
    /// other object and no region's history started in it, and from then on
    /// the store accepts nothing, since a later object would link to the
    /// deleted one. The actor owns the delete like any collection, so `stop`
    /// waits for it and a cancelled caller does not abandon it, and every
    /// refusal returns only once it settled. A failed delete, or a crash
    /// before the delete completes, leaves the start object behind, and the
    /// next open passes a region that never flushed.
    async fn withdraw_start(&self) {
        let (response_tx, response_rx) = oneshot::channel();
        if self
            .command_tx
            .send(Command::Withdraw {
                response: response_tx,
            })
            .await
            .is_ok()
        {
            let _ = response_rx.await;
        }
    }
}

/// The transient object store error of a create that a testing hook fails.
#[cfg(any(test, feature = "testing"))]
fn injected_create_failure(io: &dyn WalObjectIo, object_seq: u64) -> Result<PutResult> {
    let error = object_store::Error::new(
        object_store::ErrorKind::Unexpected,
        "injected create failure",
    )
    .set_temporary();
    Err(error).context(crate::error::WalObjectStoreSnafu {
        operation: "write",
        path: io.object_path(object_seq),
    })
}

/// Records the obsolete watermark of `region_id`, which never moves down, in
/// the catalog for reads and the reclaim boundary.
fn record_obsolete(catalog: &RwLock<ObjectCatalog>, region_id: RegionId, entry_id: EntryId) {
    catalog
        .write()
        .unwrap_or_else(PoisonError::into_inner)
        .obsolete(region_id, entry_id);
}

fn usize_bytes(size: ReadableSize, field: &'static str) -> Result<usize> {
    usize::try_from(size.as_bytes()).ok().with_context(|| {
        let invalid = InvalidSetting {
            field,
            value: size.to_string(),
            reason: "must fit in memory on this platform".to_string(),
        };
        InvalidWalObjectStoreSnafu {
            reason: invalid.to_string(),
        }
    })
}

#[cfg(any(test, feature = "testing"))]
impl ObjectStoreLogStore {
    /// Waits until the actor has admitted at least `expected` append calls
    /// since the store was built.
    pub async fn wait_for_admitted_appends(&self, expected: usize) -> Result<()> {
        self.admitted_appends
            .clone()
            .wait_for(|count| *count >= expected)
            .await
            .ok()
            .map(|_| ())
            .context(ObjectStoreWalStoppedSnafu)
    }

    /// Seals the open batch regardless of its size and age and returns once
    /// its object is durable and indexed, or with the error that failed it.
    /// An empty batch does not wait for previously sealed objects.
    pub async fn seal_open_batch(&self) -> Result<()> {
        ensure!(
            !self.stopped.load(Ordering::Acquire),
            ObjectStoreWalStoppedSnafu
        );
        let (response_tx, response_rx) = oneshot::channel();
        self.command_tx
            .send(Command::Seal {
                response: response_tx,
            })
            .await
            .ok()
            .context(ObjectStoreWalStoppedSnafu)?;
        response_rx.await.ok().context(ObjectStoreWalStoppedSnafu)?
    }

    /// Parks every conditional create that starts from now on until
    /// [`release_creates`](Self::release_creates), so a test can observe
    /// entries that are admitted but not durable. A create that is parked when
    /// the store is dropped never runs.
    pub fn hold_creates(&self) {
        self.creates_held.send_replace(true);
    }

    /// Lets the creates parked by [`hold_creates`](Self::hold_creates) run.
    pub fn release_creates(&self) {
        self.creates_held.send_replace(false);
    }

    /// Makes every create that runs from now on fail with a transient object
    /// store error instead of writing.
    pub fn fail_creates(&self) {
        self.creates_fail.store(true, Ordering::Release);
    }

    /// Lets the creates that run from now on write again after
    /// [`fail_creates`](Self::fail_creates).
    pub fn allow_creates(&self) {
        self.creates_fail.store(false, Ordering::Release);
    }

    /// Makes the next create that writes its object report a transient object
    /// store error afterwards, so the object exists although its create
    /// failed.
    pub fn fail_next_create_after_write(&self) {
        self.next_create_fails_after_write
            .store(true, Ordering::Release);
    }

    /// Waits until at least `expected` creates have been parked by
    /// [`hold_creates`](Self::hold_creates) since the store was built.
    pub async fn wait_for_parked_creates(&self, expected: usize) -> Result<()> {
        self.parked_creates
            .clone()
            .wait_for(|count| *count >= expected)
            .await
            .ok()
            .map(|_| ())
            .context(ObjectStoreWalStoppedSnafu)
    }

    /// Waits until at least `expected` calls of
    /// [`wait_durable`](LogStore::wait_durable) have had to wait for an entry
    /// that is not durable since the store was built.
    pub async fn wait_for_durability_waits(&self, expected: usize) -> Result<()> {
        self.durability_waits
            .clone()
            .wait_for(|count| *count >= expected)
            .await
            .ok()
            .map(|_| ())
            .context(ObjectStoreWalStoppedSnafu)
    }

    /// Ends the actor the way a crash of the process would: nothing more is
    /// written, creates that have not completed are dropped, and every caller
    /// still waiting for the store fails. Returns once the actor has exited.
    pub async fn crash(&self) {
        self.mark_stopped();
        let (response_tx, response_rx) = oneshot::channel();
        if self
            .command_tx
            .send(Command::Crash {
                response: response_tx,
            })
            .await
            .is_ok()
        {
            let _ = response_rx.await;
        }
    }

    /// Waits until no object delete is in flight. The deletes a collection
    /// starts are in flight by the time the `obsolete`, `obsolete_all`,
    /// `release_region`, [`seal_open_batch`](Self::seal_open_batch) or
    /// `durable` append that started it returns.
    pub async fn wait_for_garbage_collection(&self) {
        self.deleting.wait_until_empty().await;
    }

    /// Marks the store stopped without sending the stop command, which is the
    /// state a store is in between the two steps of [`stop`](LogStore::stop).
    pub fn begin_stop(&self) {
        self.mark_stopped();
    }

    /// Returns the key of the object `object_seq` and the byte range the
    /// segment of the provider's region occupies in it, so a test can damage
    /// that segment alone, or `None` when the object holds no segment of the
    /// region.
    pub fn segment_location(
        &self,
        provider: &Provider,
        object_seq: u64,
    ) -> Result<Option<(String, Range<u64>)>> {
        let region_id = self.region_of(provider)?;
        let catalog = self.catalog.read().unwrap_or_else(PoisonError::into_inner);
        Ok(catalog
            .objects_for_entry_range(region_id, 0, EntryId::MAX)?
            .into_iter()
            .find(|(seq, _)| *seq == object_seq)
            .map(|(_, entry)| {
                let start = entry.segment_offset;
                (
                    self.io.object_path(object_seq),
                    start..start + entry.segment_len,
                )
            }))
    }
}

#[async_trait::async_trait]
impl LogStore for ObjectStoreLogStore {
    type Error = Error;

    fn resolve_provider(&self, provider: Provider) -> Result<Provider> {
        // Noop is a per-region opt-out, including on object store WAL nodes.
        if matches!(provider, Provider::Noop) {
            return Ok(provider);
        }
        let options =
            provider
                .as_object_store_provider()
                .with_context(|| InvalidProviderSnafu {
                    expected: ObjectStoreProvider::type_name(),
                    actual: provider.type_name(),
                })?;
        ensure!(
            options.prefix == self.config.prefix || options.prefix == self.prefix,
            MismatchedWalPrefixSnafu {
                expected: format!("{} or {}", self.config.prefix, self.prefix),
                actual: options.prefix.clone(),
            }
        );
        Ok(self.provider(options.region_id))
    }

    fn flush_candidates(&self) -> Vec<RegionId> {
        // Soft thresholds: closed regions and recovery retention can still
        // pin objects. The engine decides which candidates it can flush.
        const FLUSH_OBJECT_THRESHOLD: usize = 1_200;
        if self.stopped.load(Ordering::Acquire) {
            return Vec::new();
        }
        // The sort runs without the guard, which the actor waits for to index
        // an object.
        let candidates = self
            .catalog
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .flush_candidates(FLUSH_OBJECT_THRESHOLD, FLUSH_DESCRIPTOR_THRESHOLD);
        oldest_pinned_first(candidates)
    }

    /// Returns `max_batch_bytes`, but at most [`MAX_APPEND_BYTES`], in the
    /// `durable` mode.
    ///
    /// Asks for no split in the `enqueued` mode, whose callers do not wait for
    /// uploads, and with a `max_batch_bytes` above half of
    /// [`MAX_PENDING_APPEND_BYTES`], where the appends could use up the budget
    /// before a batch seals on size.
    fn max_append_bytes(&self) -> Option<usize> {
        let max_batch_bytes = self.config.max_batch_bytes.as_bytes();
        if self.ack_mode == AckMode::Enqueued
            || max_batch_bytes > MAX_PENDING_APPEND_BYTES as u64 / 2
        {
            return None;
        }
        Some((max_batch_bytes as usize).min(MAX_APPEND_BYTES))
    }

    /// Stops the store. While the I/O permit remains valid, creates in flight
    /// run to completion and acknowledge their entries if they succeed; in
    /// the `enqueued` mode the remaining
    /// backlog is uploaded first, and a failure of that upload is returned.
    /// If permission expires, unindexed batches are dropped without waiting
    /// for uploads; discarded enqueued data or release records report an error.
    /// Issued deletes are still awaited.
    async fn stop(&self) -> Result<()> {
        self.mark_stopped();
        let (response_tx, response_rx) = oneshot::channel();
        let sent = self
            .command_tx
            .send(Command::Stop {
                response: response_tx,
            })
            .await;
        // A closed channel means the actor already exited.
        if sent.is_ok() {
            return response_rx.await.unwrap_or(Ok(()));
        }
        Ok(())
    }

    async fn append_batch(&self, entries: Vec<Entry>) -> Result<AppendBatchResponse> {
        append_outcome(self.send_append(entries).await?).await
    }

    /// In the `durable` mode the ticket succeeds once the object holding the
    /// entries is durable and indexed. In the `enqueued` mode the batch is
    /// appended first and the ticket is complete.
    async fn submit_batch(&self, entries: Vec<Entry>) -> Result<AppendTicket<Error>> {
        let receiver = self.send_append(entries).await?;
        match self.ack_mode {
            AckMode::Durable => Ok(Box::pin(append_outcome(receiver))),
            AckMode::Enqueued => Ok(Box::pin(std::future::ready(append_outcome(receiver).await))),
        }
    }

    /// Reads the provider's region from `entry_id`, hiding obsolete entries.
    /// The catalog locates each segment, so a caller-supplied index is unnecessary.
    /// An object collected after the read listed it is skipped. Otherwise a
    /// segment that does not decode fails the read or is skipped and recorded
    /// as a hole, as `on_corrupted_segment` says; a failed fetch always fails
    /// the read. Up to [`prefetch::READ_PREFETCH_DEPTH`] segments are fetched ahead
    /// while [`READ_PREFETCH_BYTES`] allows, and each outcome is handled in
    /// sequence order.
    async fn read(
        &self,
        provider: &Provider,
        entry_id: EntryId,
    ) -> Result<SendableEntryStream<'static, Entry, Error>> {
        self.check_terminal()?;
        let region_id = self.region_of(provider)?;
        let regions = vec![(region_id, entry_id)];
        let mut entries = self.read_segments(regions, prefetch::READ_PREFETCH_DEPTH)?;
        Ok(Box::pin(try_stream! {
            while let Some((_, entries)) = entries.next().await {
                yield entries?;
            }
        }))
    }

    /// Gives every region the entries, and every segment the handling, that
    /// [`read`](LogStore::read) gives it. The segments of an object are
    /// fetched with one request unless a gap over
    /// [`prefetch::MAX_UNUSED_GAP_BYTES`] splits them, and a segment that does
    /// not decode is fetched once more on its own. A failed request fails every
    /// region with a segment in it, unless the object was collected after the
    /// read listed it.
    async fn read_regions(
        &self,
        regions: Vec<(RegionId, Provider, EntryId)>,
    ) -> Result<SendableRegionEntryStream<'static, Entry, Error>> {
        let mut checked_regions = Vec::with_capacity(regions.len());
        let mut rejected_regions = Vec::new();
        for (region_id, provider, entry_id) in regions {
            match self.check_region(&provider, region_id) {
                Ok(()) => checked_regions.push((region_id, entry_id)),
                Err(error) => rejected_regions.push((region_id, Err(error))),
            }
        }
        let entries = self.read_segments(checked_regions, prefetch::REGIONS_PREFETCH_DEPTH)?;
        Ok(futures::stream::iter(rejected_regions)
            .chain(entries)
            .boxed())
    }

    async fn create_namespace(&self, ns: &Provider) -> Result<()> {
        self.check_terminal()?;
        self.region_of(ns).map(|_| ())
    }

    async fn delete_namespace(&self, ns: &Provider) -> Result<()> {
        self.check_terminal()?;
        self.region_of(ns).map(|_| ())
    }

    async fn list_namespaces(&self) -> Result<Vec<Provider>> {
        self.check_terminal()?;
        let catalog = self.catalog.read().unwrap_or_else(PoisonError::into_inner);
        let regions = catalog
            .objects_in_order()
            .flat_map(|(_, footer)| footer.iter().map(|entry| entry.region_id))
            .filter(|region_id| *region_id != RELEASE_REGION_ID)
            .collect::<BTreeSet<_>>();
        Ok(regions
            .into_iter()
            .map(|region_id| self.provider(region_id))
            .collect())
    }

    /// Moves the obsolete watermark of the region up to `entry_id`. In the
    /// `enqueued` acknowledgement mode the watermark never passes the durable
    /// entry id: an entry that is not durable yet is replayed after a crash,
    /// and hiding it would skip it.
    ///
    /// Every id the region is assigned from now on is greater than
    /// `entry_id`, whatever watermark is recorded: the sequence of the next
    /// object is raised above the object `entry_id` names unless it is there
    /// already, so a watermark assigned under another prefix, or one whose
    /// object this prefix no longer holds, is never passed by a new id. Zero
    /// names no object and needs no floor. Before Mito opens a region that
    /// writes this WAL from its persisted state, it calls
    /// [`check_region_history`](LogStore::check_region_history), which
    /// refuses a watermark naming an object at or above the next sequence
    /// the store found unless `accept_missing_history` is set, so the floor
    /// moves for such a region only once that loss was accepted.
    ///
    /// The watermark and the floor are applied together by the actor: a call
    /// cancelled before its command is queued publishes neither, while a
    /// command already queued still applies both. While the open batch holds
    /// ids under the next sequence the floor cannot move, and the call fails
    /// with [`Error::WalObjectSequenceUnsettled`] and records neither. The
    /// watermark is kept in memory; the caller re-establishes it after a
    /// restart unless it queued a bounded release on close, see
    /// [`release_entries`](LogStore::release_entries), or permanently released
    /// the region, see [`release_region`](LogStore::release_region). In the `enqueued` mode
    /// an `entry_id` this store handed out
    /// needs no floor: it is never handed out again while the store runs.
    async fn obsolete(
        &self,
        provider: &Provider,
        region_id: RegionId,
        entry_id: EntryId,
    ) -> Result<()> {
        self.check_region(provider, region_id)?;
        let watermark = match self.ack_mode {
            AckMode::Durable => entry_id,
            AckMode::Enqueued => entry_id.min(self.durable_entry_id_of(region_id)),
        };
        let (response_tx, response_rx) = oneshot::channel();
        let command = Command::Obsolete {
            region_id,
            entry_id,
            watermark,
            response: response_tx,
        };
        let answered = match self.command_tx.send(command).await {
            Ok(()) => response_rx.await.ok(),
            Err(_) => None,
        };
        match answered {
            Some(result) => result,
            // The actor exited, before the command was queued or with it
            // still queued behind the stop: nothing is assigned an id any
            // more, so the watermark alone is consistent.
            None => {
                record_obsolete(&self.catalog, region_id, watermark);
                Ok(())
            }
        }
    }

    /// Hides every entry of the region and lets collection delete its
    /// objects, by a release in full that is durable once this returns.
    async fn obsolete_all(&self, provider: &Provider, region_id: RegionId) -> Result<()> {
        self.check_region(provider, region_id)?;
        self.release(region_id, true).await
    }

    /// Releases the region through the largest id handed out for it, durably
    /// once this returns. Should the region id be used again, its new entries
    /// have greater ids and stay readable.
    async fn release_region(&self, provider: &Provider, region_id: RegionId) -> Result<()> {
        self.check_region(provider, region_id)?;
        self.release(region_id, false).await
    }

    async fn release_entries(
        &self,
        provider: &Provider,
        region_id: RegionId,
        entry_id: EntryId,
    ) -> Result<()> {
        self.check_region(provider, region_id)?;
        // Shutdown stops the WAL before closing regions. These later hints
        // cannot be persisted and safely retain extra history instead.
        if self.stopped.load(Ordering::Acquire) {
            return Ok(());
        }
        let (response, receiver) = oneshot::channel();
        let answered = match self
            .command_tx
            .send(Command::ReleaseEntries {
                region_id,
                entry_id,
                response,
            })
            .await
        {
            Ok(()) => receiver.await.ok(),
            Err(_) => None,
        };
        match answered {
            Some(result) => result,
            None if self.stopped.load(Ordering::Acquire) => Ok(()),
            None => ObjectStoreWalStoppedSnafu.fail(),
        }
    }

    fn entry(
        &self,
        data: Vec<u8>,
        entry_id: EntryId,
        region_id: RegionId,
        provider: &Provider,
    ) -> Result<Entry> {
        self.check_region(provider, region_id)?;
        Ok(Entry::Naive(NaiveEntry {
            provider: provider.clone(),
            region_id,
            entry_id,
            data,
        }))
    }

    fn latest_entry_id(&self, provider: &Provider) -> Result<EntryId> {
        self.durable_entry_id(provider)
    }

    /// Waits until every entry of the provider's region with an id at or
    /// below `entry_id` is durable and indexed. Returns at once in the
    /// `durable` acknowledgement mode, where a caller only holds durable ids.
    async fn wait_durable(&self, provider: &Provider, entry_id: EntryId) -> Result<()> {
        self.check_terminal()?;
        let region_id = self.region_of(provider)?;
        if entry_id <= self.durable_entry_id_of(region_id) {
            return Ok(());
        }
        let (response_tx, response_rx) = oneshot::channel();
        self.command_tx
            .send(Command::WaitDurable {
                region_id,
                entry_id,
                response: response_tx,
            })
            .await
            .ok()
            .context(ObjectStoreWalStoppedSnafu)?;
        response_rx.await.ok().context(ObjectStoreWalStoppedSnafu)?
    }

    /// Fails with [`Error::MissingWalHistory`] when the prefix cannot hold
    /// the history of the provider's region through `entry_id`, unless
    /// `accept_missing_history` is set: then the region's writes that were
    /// not flushed are lost, which is logged and counted.
    async fn check_region_history(&self, provider: &Provider, entry_id: EntryId) -> Result<()> {
        let region_id = self.region_of(provider)?;
        let Some(reason) = self.missing_history(region_id, entry_id) else {
            return self.check_terminal();
        };
        if !self.accept_missing_history {
            if self.found_empty {
                self.withdraw_start().await;
            }
            return MissingWalHistorySnafu {
                region_id,
                prefix: self.prefix.clone(),
                storage: self.storage.clone(),
                reason,
            }
            .fail();
        }
        self.check_terminal()?;
        warn!(
            "Opening region {region_id} without its WAL history, as accept_missing_history allows: prefix {} on {} does not hold it, {reason}; the region's writes above entry {entry_id} that were not flushed are lost",
            self.prefix, self.storage
        );
        METRIC_OBJECT_STORE_WAL_MISSING_HISTORY_ACCEPTED_TOTAL.inc();
        self.start_region_history(provider)
    }

    /// Records the provider's region as one whose history starts in this
    /// store, which is kept in memory: a later store on the prefix judges
    /// the region by its watermark and the objects it finds.
    fn start_region_history(&self, provider: &Provider) -> Result<()> {
        let region_id = self.region_of(provider)?;
        let mut started_regions = self
            .started_regions
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        // A withdrawal records its terminal error under the same lock.
        self.check_terminal()?;
        started_regions.insert(region_id);
        Ok(())
    }

    /// Raises the sequence of the next object above the object that holds
    /// the bound, the larger of `entry_id` and the largest id of the region in
    /// the objects the store opened with or issued since it opened, sealing
    /// the open batch first if it holds ids under the current sequence.
    /// Returns the bound once a release record of the region's current
    /// watermark is durable and indexed in an object at or above that
    /// sequence. A store opened later takes its next sequence from that
    /// object, and the watermark does not move. The record joins the next
    /// sealed batch, so hand-offs within one flush interval share an object
    /// unless another seal comes between them.
    ///
    /// In the `enqueued` mode a bound at or below an id the store already
    /// assigned the region needs no raised sequence, as that mode never
    /// assigns an id twice: the record may then share the object of that id,
    /// and every later id of the region is above it.
    ///
    /// A store that is failing or lacks I/O permission keeps the raised
    /// sequence and the record and fails the call with a retryable error; the
    /// record is written with a later batch. Other errors are as the object
    /// store reports them. If the open batch holds ids under the floor and
    /// cannot be sealed, the floor and the record wait for that seal instead,
    /// unless the store stops first.
    ///
    /// The wait usually ends with the next periodic seal. It is longer while
    /// the object store returns errors: in the `enqueued` mode the create is
    /// repeated until it succeeds, and in the `durable` mode a seal that only
    /// carries records waits for the backoff of earlier rollbacks. A hand-off
    /// pending when stop begins gets the outcome of the object that carries
    /// its record, which is stop's last object if its record was not yet
    /// sealed into a batch. In the `durable` mode, one whose record was in a
    /// sealed batch whose create had not started fails as stopped, and stop
    /// writes the record into its last object.
    async fn handoff(&self, provider: &Provider, entry_id: EntryId) -> Result<EntryId> {
        let region_id = self.region_of(provider)?;
        let (response_tx, response_rx) = oneshot::channel();
        self.command_tx
            .send(Command::Handoff {
                region_id,
                entry_id,
                response: response_tx,
            })
            .await
            .ok()
            .context(ObjectStoreWalStoppedSnafu)?;
        let (bound, persisted) = response_rx
            .await
            .ok()
            .context(ObjectStoreWalStoppedSnafu)??;
        persisted.await.ok().context(ObjectStoreWalStoppedSnafu)??;
        self.start_region_history(provider)?;
        Ok(bound)
    }

    async fn list_upper_bound(&self, node_id: u64, region_id: RegionId) -> Result<Option<EntryId>> {
        let prefix = NodeWalPrefix::try_new(&self.config.node_prefix(node_id, self.generation))?;
        let reader = self.node_readers.reader(&prefix)?;
        Ok(Some(reader.list_upper_bound(region_id).await?))
    }

    async fn read_node(
        &self,
        node_id: u64,
        region_id: RegionId,
        after: EntryId,
        upper: WalReadUpperBound,
    ) -> Result<Option<SendableEntryStream<'static, Entry, Error>>> {
        let prefix = NodeWalPrefix::try_new(&self.config.node_prefix(node_id, self.generation))?;
        let reader = self.node_readers.reader(&prefix)?;
        let entries = reader.read(region_id, after, upper).await?;
        // The stream holds the reader, so concurrent reads of the node share its indexes.
        Ok(Some(Box::pin(entries.inspect(move |_| {
            let _ = &reader;
        }))))
    }
}

/// Waits for the answer `receiver` brings; a batch without a receiver had no
/// entries.
async fn append_outcome(
    receiver: Option<oneshot::Receiver<Result<AppendBatchResponse>>>,
) -> Result<AppendBatchResponse> {
    match receiver {
        Some(receiver) => receiver.await.ok().context(ObjectStoreWalStoppedSnafu)?,
        None => Ok(AppendBatchResponse::default()),
    }
}

/// The bytes charged for a `durable` append, which return to the budget on drop.
struct AppendCharge(OwnedSemaphorePermit);

impl AppendCharge {
    fn new(permit: OwnedSemaphorePermit) -> Self {
        METRIC_OBJECT_STORE_WAL_PENDING_APPEND_BYTES.add(permit.num_permits() as i64);
        Self(permit)
    }
}

impl Drop for AppendCharge {
    fn drop(&mut self) {
        METRIC_OBJECT_STORE_WAL_PENDING_APPEND_BYTES.sub(self.0.num_permits() as i64);
    }
}

/// Holds the sender of an append's answer and when the append was requested,
/// which times the acknowledgement.
struct AppendResponse {
    sender: oneshot::Sender<Result<AppendBatchResponse>>,
    requested_at: Instant,
    /// Kept here and not by the caller, whose ticket may be dropped while the
    /// entries are pending. `None` in the `enqueued` mode.
    charge: Option<Arc<AppendCharge>>,
}

impl AppendResponse {
    fn send(
        self,
        result: Result<AppendBatchResponse>,
    ) -> std::result::Result<(), Result<AppendBatchResponse>> {
        self.sender.send(result)
    }

    /// Acknowledges a `durable` append, whose entries are durable and
    /// indexed, and times the acknowledgement if the caller still waits.
    fn acknowledge(self, response: AppendBatchResponse) {
        // Observed before the answer, so a caller that has it sees the sample.
        if !self.sender.is_closed() {
            METRIC_OBJECT_STORE_WAL_APPEND_ACK_SECONDS
                .observe(self.requested_at.elapsed().as_secs_f64());
        }
        let _ = self.sender.send(Ok(response));
    }
}

type QueuedAppend = (Vec<Entry>, AppendResponse);

enum Command {
    /// Answered once the region is durable through `entry_id`.
    WaitDurable {
        region_id: RegionId,
        entry_id: EntryId,
        response: oneshot::Sender<Result<()>>,
    },
    /// Answered once the watermark is recorded and no id of the region at
    /// or below `entry_id` can be assigned, or with the reason neither was
    /// done.
    Obsolete {
        region_id: RegionId,
        entry_id: EntryId,
        watermark: EntryId,
        response: oneshot::Sender<Result<()>>,
    },
    /// Answered once the object holding the release record of the region is
    /// durable and indexed, or with the reason it is not. A `full` release
    /// reaches [`EntryId::MAX`], any other the largest id handed out for the
    /// region.
    Release {
        region_id: RegionId,
        full: bool,
        response: oneshot::Sender<Result<()>>,
    },
    /// Answered with the bound and a receiver of the outcome of the object
    /// that carries the release record, see [`Actor::handle_handoff`].
    Handoff {
        region_id: RegionId,
        entry_id: EntryId,
        response: oneshot::Sender<Result<(EntryId, oneshot::Receiver<Result<()>>)>>,
    },
    /// Answered once the actor has accepted the bounded release for its next
    /// batch. Unlike `Release`, this does not wait for persistence.
    ReleaseEntries {
        region_id: RegionId,
        entry_id: EntryId,
        response: oneshot::Sender<Result<()>>,
    },
    /// Answered once the store keeps its start object, or once the delete
    /// of the start object it gave up settled.
    Withdraw { response: oneshot::Sender<()> },
    Stop {
        response: oneshot::Sender<Result<()>>,
    },
    #[cfg(any(test, feature = "testing"))]
    Seal {
        response: oneshot::Sender<Result<()>>,
    },
    #[cfg(any(test, feature = "testing"))]
    Crash { response: oneshot::Sender<()> },
    /// Runs test assertions and controls deadlines on the actor's own task.
    #[cfg(test)]
    Inspect {
        inspect: Box<dyn FnOnce(&mut Actor) + Send>,
    },
}

/// An append waiting for the object that holds its entries.
struct PendingAppend {
    last_entry_ids: HashMap<RegionId, EntryId>,
    response: AppendResponse,
}

/// A caller waiting until a region is durable through an entry id.
struct DurableWaiter {
    region_id: RegionId,
    entry_id: EntryId,
    response: oneshot::Sender<Result<()>>,
}

/// Where the conditional create of a sealed batch stands, and what the batch
/// holds of its object meanwhile.
enum CreateState {
    /// No create is in flight: no slot was free, or the last create has to be
    /// repeated, after an object store error in the `enqueued` mode or for
    /// lack of the I/O permission.
    Pending(PendingObject),
    /// The create in flight holds the object, see [`CreateAttempt`], and gives
    /// it back in its [`CreateOutcome`].
    InFlight,
    Created(EncodedObject),
}

/// What a create of a sealed batch starts from.
enum PendingObject {
    /// No create has started. The first one encodes the object.
    Unencoded(UnencodedObject),
    /// The object an earlier create encoded, whose bytes every later one puts.
    Encoded(EncodedObject),
}

/// The input of [`encode_batch`].
struct UnencodedObject {
    header: Header,
    entries: Vec<Entry>,
    releases: BTreeMap<RegionId, EntryId>,
}

/// A sealed batch that holds its object sequence and waits to be encoded,
/// created, indexed and acknowledged.
struct SealedBatch {
    object_seq: u64,
    reclaim_boundary: u64,
    /// See [`SealedEntries::region_ids`].
    region_ids: HashSet<RegionId>,
    /// Estimated size of the entries and release records before compression,
    /// which the batch counts for in the unpersisted backlog.
    estimated_bytes: usize,
    releases: Vec<Release>,
    first_admitted_at: Instant,
    sealed_at: Instant,
    /// Number of creates that were attempted for the batch.
    attempts: u32,
    waiters: Vec<PendingAppend>,
    /// Callers of a release whose record the batch carries, answered once the
    /// object is durable and indexed.
    release_waiters: Vec<oneshot::Sender<Result<()>>>,
    #[cfg(any(test, feature = "testing"))]
    seal_waiters: Vec<oneshot::Sender<Result<()>>>,
    state: CreateState,
}

impl SealedBatch {
    fn is_pending(&self) -> bool {
        matches!(self.state, CreateState::Pending(_))
    }

    fn is_in_flight(&self) -> bool {
        matches!(self.state, CreateState::InFlight)
    }

    /// Hands the object of a pending batch to a create, which is in flight
    /// from now on.
    fn take_pending(&mut self) -> Option<PendingObject> {
        match std::mem::replace(&mut self.state, CreateState::InFlight) {
            CreateState::Pending(object) => Some(object),
            state => {
                self.state = state;
                None
            }
        }
    }

    fn fail(self, error: impl Fn() -> Error) {
        for waiter in self.waiters {
            let _ = waiter.response.send(Err(error()));
        }
        for waiter in self.release_waiters {
            let _ = waiter.send(Err(error()));
        }
        #[cfg(any(test, feature = "testing"))]
        for waiter in self.seal_waiters {
            let _ = waiter.send(Err(error()));
        }
    }
}

/// The hooks by which tests park and fail creates, see
/// [`ObjectStoreLogStore::hold_creates`] and the methods after it.
#[cfg(any(test, feature = "testing"))]
#[derive(Clone)]
struct CreateHooks {
    held: watch::Receiver<bool>,
    parked: Arc<watch::Sender<usize>>,
    fail: Arc<AtomicBool>,
    next_fails_after_write: Arc<AtomicBool>,
    /// Blocks the next encoding on its thread.
    #[cfg(test)]
    encoding_gate: Arc<Mutex<Option<EncodingGate>>>,
}

/// Tells a test that an encoding runs, and blocks it until the test sends or
/// drops the other end of `finish`.
#[cfg(test)]
struct EncodingGate {
    started: oneshot::Sender<()>,
    finish: std::sync::mpsc::Receiver<()>,
}

#[cfg(any(test, feature = "testing"))]
impl CreateHooks {
    /// Parks the create while creates are held. It never runs if the store is
    /// dropped meanwhile.
    async fn park(&mut self) -> Result<()> {
        if *self.held.borrow() {
            self.parked.send_modify(|count| *count += 1);
        }
        self.held
            .wait_for(|held| !*held)
            .await
            .ok()
            .map(|_| ())
            .context(ObjectStoreWalStoppedSnafu)
    }

    #[cfg(test)]
    fn block_encoding(&self) {
        let gate = self.encoding_gate.lock().unwrap().take();
        if let Some(EncodingGate { started, finish }) = gate {
            let _ = started.send(());
            let _ = finish.recv();
        }
    }
}

/// One create of a sealed batch. It owns what it needs, as it can outlive the
/// batch when that fails.
struct CreateAttempt {
    object_seq: u64,
    epoch: u64,
    ack_mode: AckMode,
    sealed_at: Instant,
    io: Arc<dyn WalObjectIo>,
    io_permit: IoPermitSlot,
    /// The bytes charged for the appends of the batch, which may be answered
    /// before the create ends.
    charges: Vec<Arc<AppendCharge>>,
    #[cfg(any(test, feature = "testing"))]
    hooks: CreateHooks,
}

/// What a [`CreateAttempt`] gives back to the actor.
struct CreateOutcome {
    object_seq: u64,
    end: CreateEnd,
}

/// How a [`CreateAttempt`] ended.
enum CreateEnd {
    /// The object could not be encoded, so there is nothing to put.
    NotEncoded(Error),
    Encoded {
        object: EncodedObject,
        /// The answer of the object store, or why the put was not issued.
        result: Result<PutResult>,
    },
}

impl CreateAttempt {
    /// Creates `object` after `delay`, and encodes it first if no earlier
    /// create did.
    async fn run(mut self, object: PendingObject, delay: Duration) -> CreateOutcome {
        if !delay.is_zero() {
            tokio::time::sleep(delay).await;
        }
        let encoded = match object {
            PendingObject::Unencoded(object) => self.encode(object).await,
            PendingObject::Encoded(object) => Ok(object),
        };
        let end = match encoded {
            Ok(object) => {
                let result = self.put(object.bytes.clone()).await;
                CreateEnd::Encoded { object, result }
            }
            Err(error) => CreateEnd::NotEncoded(error),
        };
        CreateOutcome {
            object_seq: self.object_seq,
            end,
        }
    }

    async fn encode(&self, object: UnencodedObject) -> Result<EncodedObject> {
        let entry_count = object.entries.len();
        #[cfg(test)]
        let hooks = self.hooks.clone();
        let encoded = spawn_blocking_charged(self.charges.clone(), move || {
            #[cfg(test)]
            hooks.block_encoding();
            encode_batch(object.header, object.entries, &object.releases)
        })
        .await??;
        METRIC_OBJECT_STORE_WAL_OBJECT_BYTES.observe(encoded.bytes.len() as f64);
        METRIC_OBJECT_STORE_WAL_OBJECT_ENTRIES.observe(entry_count as f64);
        Ok(encoded)
    }

    /// Puts the object if the store has the I/O permission right before the
    /// request.
    async fn put(&mut self, bytes: Bytes) -> Result<PutResult> {
        #[cfg(any(test, feature = "testing"))]
        {
            self.hooks.park().await?;
            if self.hooks.fail.load(Ordering::Acquire) {
                let result = injected_create_failure(self.io.as_ref(), self.object_seq);
                record_create(&result, Some(self.sealed_at));
                return result;
            }
        }
        ensure!(io_allowed(&self.io_permit), ObjectStoreWalLeaseExpiredSnafu);
        let created = self.io.put_if_absent(self.object_seq, bytes).await;
        #[cfg(any(test, feature = "testing"))]
        let created = match created {
            Ok(_)
                if self
                    .hooks
                    .next_fails_after_write
                    .swap(false, Ordering::AcqRel) =>
            {
                injected_create_failure(self.io.as_ref(), self.object_seq)
            }
            created => created,
        };
        // Counted as the object store answered, before the epoch of a
        // conflicting object is read.
        record_create(&created, Some(self.sealed_at));
        // Any conflict poisons an `enqueued` store, so only the `durable` mode
        // reads the epoch of the existing object.
        match created {
            Err(error @ Error::WalObjectConflict { .. }) if self.ack_mode == AckMode::Durable => {
                stale_conflict(self.io.as_ref(), self.object_seq, self.epoch, error).await
            }
            result => result,
        }
    }
}

/// Runs `work` on a blocking thread, where it goes on when the caller is
/// dropped, so it holds `charges` itself until it ends.
async fn spawn_blocking_charged<T: Send + 'static>(
    charges: Vec<Arc<AppendCharge>>,
    work: impl FnOnce() -> T + Send + 'static,
) -> Result<T> {
    common_runtime::spawn_blocking_global(move || {
        let _charges = charges;
        work()
    })
    .await
    .context(JoinSnafu)
}

/// Whether the store gave up its start object, see
/// [`Actor::handle_withdraw`].
enum Withdrawal {
    Kept,
    /// The delete of the start object `object_seq` is in flight; `waiters`
    /// are answered once it settled.
    Deleting {
        object_seq: u64,
        waiters: Vec<oneshot::Sender<()>>,
    },
    Settled,
}

/// Exponential retry timing shared by failed uploads and retained releases.
struct RetryBackoff {
    /// Delay to use when scheduling the next failed attempt.
    delay: Duration,
    /// Scheduled retry deadline, absent until scheduled or after a probe starts/reset.
    at: Option<Instant>,
}

impl Default for RetryBackoff {
    fn default() -> Self {
        Self {
            delay: CREATE_RETRY_DELAY,
            at: None,
        }
    }
}

impl RetryBackoff {
    /// Schedules the next attempt after the current delay and doubles the
    /// delay for the one after it, up to [`MAX_FAILING_RETRY_DELAY`].
    fn schedule(&mut self, now: Instant) {
        self.at = Some(now + self.delay);
        self.delay = (self.delay * 2).min(MAX_FAILING_RETRY_DELAY);
    }

    fn is_waiting(&self, now: Instant) -> bool {
        self.at.is_some_and(|at| now < at)
    }
}

/// The state of an `enqueued` store whose backlog the object store refuses
/// with an error that requires intervention, see [`requires_intervention`],
/// such as denied
/// access or a missing bucket.
///
/// Poisoning would drop the acknowledged backlog and need a restart, while
/// such a cause can be fixed in place. So the backlog keeps its sequences and
/// bytes, and its lowest pending batch is attempted alone, once nothing is in
/// flight, after a delay that doubles from [`CREATE_RETRY_DELAY`] up to
/// [`MAX_FAILING_RETRY_DELAY`]. Appends are rejected at once with a retryable
/// error that carries the last error: they take no entry id and never wait
/// behind the backlog. Permanent releases fail with it too, and their records
/// wait for a create. Bounded releases still acknowledge admission and coalesce.
/// The first create that succeeds ends the state.
struct Failing {
    /// The last error a create met, which rejected appends carry.
    error: Arc<Error>,
    since: Instant,
    /// Retry timing for the lowest pending create.
    retry: RetryBackoff,
    failed_creates: u64,
    rejected_appends: u64,
    logged_at: Instant,
}

impl Failing {
    /// Counts an admission the store refuses and returns the error it
    /// fails with.
    fn reject(&mut self) -> Error {
        self.rejected_appends += 1;
        METRIC_OBJECT_STORE_WAL_REJECTED_APPENDS_TOTAL.inc();
        ObjectStoreWalFailingSnafu.into_error(self.error.clone())
    }
}

/// The actor that owns the open batch and the sealed batches until they are
/// durable.
///
/// Sealed batches form a pipeline in sequence order. A batch is created under
/// its sequence as soon as one of [`UploadLimits::creates`] slots is free, but
/// it is indexed and acknowledged only once every earlier batch is, so the
/// acknowledged history of a region never has a missing predecessor. Every
/// batch links to its pipeline predecessor, the batch sealed before it, or to
/// the last indexed object when no earlier batch waits, so recovery replays a
/// batch only on the chain of a later object. The first create of a batch
/// encodes its object on a blocking thread, see [`CreateAttempt`], while the
/// actor goes on. The outcomes of a create are:
///
/// | Situation | Sequence | Waiters | Store |
/// | --- | --- | --- | --- |
/// | created, or identical retry | advances | acknowledged in order | healthy |
/// | transient error, `durable` mode | never reused: a create that reported an error may have written its object | every batch that is not indexed fails, created ones included; retries are assigned new ids | healthy: the next batch links to the last indexed object, so no chain reaches a failed batch; retained releases back off before a release-only retry |
/// | transient error, `enqueued` mode | unchanged | already acknowledged, except a permanent release or a hand-off, which waits for the repeat | healthy: the create is repeated with the same bytes after [`CREATE_RETRY_DELAY`], which an identical retry accepts |
/// | error that requires intervention, `enqueued` mode | unchanged | already acknowledged, except a permanent release or a hand-off, which fails while its record stays in the backlog; later appends, permanent releases and hand-offs are rejected with a retryable error | failing, see [`Failing`]: the lowest pending create is repeated alone with backoff, and the first create that succeeds ends it |
/// | object store error, `enqueued` mode after `stop` began | never reused | already acknowledged, except a permanent release or a hand-off, which fails with the stopped error | the backlog is dropped and `stop` reports the error |
/// | an object of an earlier epoch holds the sequence, `durable` mode | never reused | as for a transient error | healthy: that object can never be on the chain |
/// | an object of the same or a later epoch holds the sequence, any conflicting object in the `enqueued` mode, catalog error, or failure of the blocking task that encodes the object, after which nothing is put | unchanged | every batch that is not indexed fails | poisoned |
/// | no I/O permission right before the put, and still none when the outcome is handled, `durable` mode | never reused | as for a transient error | healthy |
/// | no I/O permission right before the put, and still none when the outcome is handled, `enqueued` mode | unchanged | already acknowledged, except a permanent release or a hand-off, which fails | healthy: the create is repeated with the same bytes once the permission is back |
/// | no I/O permission right before the put, but back when the outcome is handled | unchanged | keep waiting | healthy: the create is repeated with the same bytes |
/// | created at the last representable sequence | cannot advance | acknowledged | poisoned: no later batch can be allocated a sequence |
///
/// A create still in flight when its batch failed runs to completion, whether
/// it encodes or uploads, and its outcome is ignored: whatever it stored is
/// off the chain. After `stop` began
/// nothing is admitted and no create starts, except that the `enqueued` mode
/// uploads its backlog and the `durable` mode creates one object with the
/// pending bounded releases and release records of failed batches. Creates in
/// flight run to completion and acknowledge if they succeed, while the I/O
/// permit remains valid. On expiry during stop, unindexed batches are dropped
/// without waiting for uploads; issued deletes are still awaited.
///
/// Appends arrive on their own channel. The actor holds one back while the
/// sealed batches leave no room for the two an admission can seal, or at a
/// backlog threshold of the `enqueued` mode, and does not read the channel
/// meanwhile, so commands such as `stop` are handled while admission is held
/// back. A failing store reads the channel to reject every append.
///
/// The actor also collects garbage. Every batch carries the reclaim boundary
/// current when it was sealed, see [`ObjectCatalog::reclaim_boundary`], which
/// is recomputed after every `obsolete`, every release and every indexed
/// object and never moves down. The boundary of the last indexed object is
/// durable: every present object below it, indexed or not, is deleted in the
/// background, up to [`UploadLimits::deletes`] at a time, after an
/// `obsolete`, a release or an indexing that moved it. An indexed object is
/// unindexed once its delete succeeded; a failed delete is attempted again at
/// the next collection. Nothing is
/// collected once stop began or the store is poisoned, and deletes in flight
/// complete before `stop` returns.
struct Actor {
    io: Arc<dyn WalObjectIo>,
    started_regions: StartedRegions,
    withdrawal: Withdrawal,
    catalog: Arc<RwLock<ObjectCatalog>>,
    wal_holes: WalHoles,
    terminal_error: TerminalError,
    stopped: Arc<AtomicBool>,
    io_permit: IoPermitSlot,
    /// Work that must be retried on a timer tick after permission returns.
    io_blocked: bool,
    /// Whether this actor is counted as lacking I/O permission, even when idle.
    io_permission_unavailable: bool,
    command_rx: mpsc::Receiver<Command>,
    append_budget: Arc<Semaphore>,
    lease_expirations: Arc<AtomicU64>,
    append_rx: mpsc::Receiver<QueuedAppend>,
    ack_mode: AckMode,
    limits: UploadLimits,
    max_unpersisted_bytes: usize,
    max_unpersisted_age: Duration,
    open_batch: OpenBatch,
    /// Largest entry id ever handed out per region, whether it became
    /// durable or failed. Unlike the accepted ids of the open batch it never
    /// moves down.
    issued_entry_ids: HashMap<RegionId, EntryId>,
    /// Waiters of the open batch in the `durable` mode.
    pending: Vec<PendingAppend>,
    /// Batches that are not durable yet, in sequence order.
    sealed: VecDeque<SealedBatch>,
    /// Creates in flight, including those of batches that already failed.
    creates: FuturesUnordered<BoxFuture<'static, CreateOutcome>>,
    /// What the actor last added to the upload queue gauges.
    published_queue: QueueGauges,
    /// The append held back while the sealed batches are full or, in the
    /// `enqueued` mode, the unpersisted backlog is at a threshold, and when
    /// it was held back. Later appends wait in their channel.
    stalled: Option<(QueuedAppend, Instant)>,
    /// Set while the object store refuses the `enqueued` backlog with an
    /// error that requires intervention.
    failing: Option<Failing>,
    durable_waiters: Vec<DurableWaiter>,
    /// Callers of `stop`, answered once nothing is in flight.
    stop: Vec<oneshot::Sender<Result<()>>>,
    /// The failure `stop` reports in the `enqueued` mode once an
    /// acknowledged backlog was dropped, recorded when it happens.
    stop_error: Option<Arc<Error>>,
    /// Sequence of the next sealed batch, `None` once the sequence is
    /// exhausted. The open batch assigns its entry ids from it. It is above
    /// every sealed batch and never moves back while the store runs.
    next_object_seq: Option<u64>,
    /// Format version of the objects this instance writes.
    format_version: FormatVersion,
    /// Epoch of this instance, carried by every object it writes.
    epoch: u64,
    /// The last indexed object, which is the start object until a batch is
    /// indexed. A batch sealed while no earlier batch waits extends it.
    last_indexed: ChainLink,
    /// The reclaim boundary the next sealed batch carries.
    reclaim_boundary: u64,
    /// When the reclaim boundary last moved, or the store opened.
    reclaim_boundary_moved_at: Instant,
    /// The reclaim boundary of the last indexed object.
    durable_reclaim_boundary: u64,
    /// Sequences of objects that may be present but are not indexed: the
    /// objects recovery listed off the chain and the batches that failed.
    unindexed: BTreeSet<u64>,
    /// Accepted release records and records from failed batches, coalesced by
    /// region for the next sealed batch. Timer ticks seal them when no entries
    /// arrive, after any durable rollback backoff; shutdown drains them in both modes.
    pending_releases: BTreeMap<RegionId, EntryId>,
    /// Callers of a hand-off whose record is in `pending_releases`; the next
    /// sealed batch carries them.
    handoff_waiters: Vec<oneshot::Sender<Result<()>>>,
    /// Regions and bounds of hand-offs that found the open batch holding ids
    /// under a sequence their floor must pass and could not seal it, keeping
    /// the largest bound of each region. Once it is sealed, the floors move
    /// and the next batch carries their records, unless the store stops
    /// first: a stopped store assigns no ids, and their hand-offs failed.
    deferred_handoffs: HashMap<RegionId, EntryId>,
    /// Backoff for release-only sealing after a durable rollback retains records.
    release_retry: RetryBackoff,
    /// Last warning about retained release records after a durable rollback.
    release_retry_logged_at: Option<Instant>,
    /// Last warning about a long history behind a reclaim boundary that does
    /// not move.
    long_history_warned_at: Option<Instant>,
    /// Sequences whose create is in flight.
    creating: HashSet<u64>,
    deleting: Arc<DeletingObjects>,
    deletes: FuturesUnordered<BoxFuture<'static, (u64, Result<()>)>>,
    /// Deletes that failed since the last collection started.
    failed_deletes: HashSet<u64>,
    flush_interval: Duration,
    /// How long after its first append a batch may seal early, `None` when
    /// batches never do and once the store is poisoned.
    early_seal_wait: Option<Duration>,
    /// Decides when `early_seal_wait` applies, `None` when it always does.
    early_seal_policy: Option<EarlySealPolicy>,
    /// What the actor last added to the early sealing gauges.
    published_early_seal: EarlySealGauges,
    #[cfg(any(test, feature = "testing"))]
    admitted_appends: watch::Sender<usize>,
    #[cfg(any(test, feature = "testing"))]
    create_hooks: CreateHooks,
    #[cfg(any(test, feature = "testing"))]
    durability_waits: watch::Sender<usize>,
    /// Moves the clock of the check for a long history forward.
    #[cfg(test)]
    long_history_clock_offset: Duration,
}

impl Actor {
    async fn run(mut self) {
        let mut interval = tokio::time::interval(self.flush_interval);
        interval.set_missed_tick_behavior(MissedTickBehavior::Delay);
        // The first tick completes immediately.
        interval.tick().await;
        let mut early_seal_tick = tokio::time::interval_at(
            tokio::time::Instant::now() + early_seal::TICK,
            early_seal::TICK,
        );
        early_seal_tick.set_missed_tick_behavior(MissedTickBehavior::Delay);
        self.publish_early_seal();

        loop {
            let probe_at = self.failing.as_ref().and_then(|failing| failing.retry.at);
            let early_seal_at = self.early_seal_at();
            tokio::select! {
                Some(()) = OptionFuture::from(early_seal_at.map(|at| tokio::time::sleep_until(at.into()))) => {
                    self.on_early_seal_deadline();
                }
                _ = early_seal_tick.tick(), if self.early_seal_policy.is_some() => {
                    if let Some(policy) = &mut self.early_seal_policy {
                        policy.tick(Instant::now());
                    }
                }
                _ = interval.tick() => {
                    if !self.io_allowed() {
                        self.expire_io_permission();
                    } else {
                        if std::mem::take(&mut self.io_permission_unavailable) {
                            METRIC_OBJECT_STORE_WAL_IO_PERMISSION_UNAVAILABLE.dec();
                            info!("Object store WAL I/O permission available; {} sealed batches retained", self.sealed.len());
                        }
                        if !self.is_stopped() {
                            self.flush_open_batch();
                        }
                        if std::mem::take(&mut self.io_blocked) {
                            self.start_creates();
                            self.start_deletes();
                        }
                    }
                    // A history can stall after the last object was indexed.
                    self.warn_long_history();
                }
                Some(outcome) = self.creates.next(), if !self.creates.is_empty() => {
                    self.on_create_completed(outcome);
                }
                Some((object_seq, result)) = self.deletes.next(), if !self.deletes.is_empty() => {
                    self.on_delete_completed(object_seq, result);
                }
                Some(()) = OptionFuture::from(probe_at.map(|at| tokio::time::sleep_until(at.into()))) => {
                    self.probe();
                }
                Some((entries, response)) = self.append_rx.recv(), if self.stalled.is_none() => {
                    self.handle_append(entries, response);
                }
                command = self.command_rx.recv() => match command {
                    Some(Command::WaitDurable { region_id, entry_id, response }) => {
                        self.handle_wait_durable(region_id, entry_id, response);
                    }
                    Some(Command::Obsolete { region_id, entry_id, watermark, response }) => {
                        self.handle_obsolete(region_id, entry_id, watermark, response);
                    }
                    Some(Command::Release { region_id, full, response }) => {
                        self.handle_release(region_id, full, response);
                    }
                    Some(Command::Handoff { region_id, entry_id, response }) => {
                        let result = self.handle_handoff(region_id, entry_id);
                        let _ = response.send(result);
                    }
                    Some(Command::ReleaseEntries { region_id, entry_id, response }) => {
                        let result = self.handle_release_entries(region_id, entry_id);
                        let _ = response.send(result);
                    }
                    Some(Command::Withdraw { response }) => {
                        self.handle_withdraw(response);
                    }
                    Some(Command::Stop { response }) => {
                        self.handle_stop(response);
                    }
                    #[cfg(any(test, feature = "testing"))]
                    Some(Command::Seal { response }) => {
                        self.handle_seal(response);
                    }
                    #[cfg(any(test, feature = "testing"))]
                    Some(Command::Crash { response }) => {
                        self.handle_crash();
                        let _ = response.send(());
                        return;
                    }
                    #[cfg(test)]
                    Some(Command::Inspect { inspect }) => inspect(&mut self),
                    // Every sender is gone: the store was dropped without
                    // `stop`. The creates in flight are dropped with the actor.
                    None => return,
                },
            }
            self.observe_waiting_entries();
            if self.finish_stop() {
                return;
            }
            self.publish_queue();
            self.publish_early_seal();
        }
    }

    /// Returns when the open batch seals ahead of the flush interval, if it
    /// does. No batch seals early while [`UploadLimits::creates`] creates are in
    /// flight or as many sealed batches are not indexed yet, the created ones
    /// behind a slow create included, so appends gather in the open batch
    /// instead.
    fn early_seal_at(&self) -> Option<Instant> {
        let wait = self.early_seal_wait?;
        if self.sealed.len() >= self.limits.creates
            || self.creates.len() >= self.limits.creates
            || self.is_stopped()
            || !self.seals_early()
        {
            return None;
        }
        self.open_batch.first_admitted_at()?.checked_add(wait)
    }

    fn on_early_seal_deadline(&mut self) {
        // Stop may have begun since the deadline was set.
        if !self.is_stopped() {
            self.flush_open_batch();
        }
    }

    /// Ends early sealing for good, and a running test with it, because the
    /// store is poisoned and seals no batch any more.
    fn retire_early_sealing(&mut self) {
        self.early_seal_wait = None;
        self.early_seal_policy = None;
    }

    fn seals_early(&self) -> bool {
        self.early_seal_wait.is_some()
            && self
                .early_seal_policy
                .as_ref()
                .is_none_or(EarlySealPolicy::seals_early)
    }

    /// Tells the early sealing policy whether sealed entries wait for their
    /// acknowledgement.
    fn observe_waiting_entries(&mut self) {
        if let Some(policy) = &mut self.early_seal_policy {
            let waiting = self.sealed.iter().any(|batch| !batch.waiters.is_empty());
            policy.observe(Instant::now(), waiting);
        }
    }

    fn publish_early_seal(&mut self) {
        let testing = self
            .early_seal_policy
            .as_ref()
            .is_some_and(EarlySealPolicy::is_testing);
        self.published_early_seal.publish(EarlySealGauges {
            allowed: i64::from(self.seals_early()),
            testing: i64::from(testing),
        });
    }

    fn publish_queue(&mut self) {
        let unpersisted_bytes = match self.ack_mode {
            AckMode::Durable => 0,
            AckMode::Enqueued => self.unpersisted_bytes(),
        };
        self.published_queue.publish(QueueGauges {
            creates_in_flight: self.creates.len() as i64,
            sealed_batches: self.sealed.len() as i64,
            unpersisted_bytes: unpersisted_bytes as i64,
        });
    }

    fn handle_append(&mut self, entries: Vec<Entry>, response: AppendResponse) {
        // The append was queued before `stop` set the flag; nothing that is
        // not durable yet gets admitted once it is set.
        if self.is_stopped() {
            let _ = response.send(Err(ObjectStoreWalStoppedSnafu.build()));
            return;
        }
        if let Some(error) = terminal(&self.terminal_error) {
            let _ = response.send(Err(shared(&error)));
            return;
        }
        if let Some(failing) = &mut self.failing {
            let _ = response.send(Err(failing.reject()));
            return;
        }
        if self.should_hold_back() {
            if !self.io_allowed() {
                let _ = response.send(Err(ObjectStoreWalLeaseExpiredSnafu.build()));
                return;
            }
            METRIC_OBJECT_STORE_WAL_STALLED_APPENDS_TOTAL.inc();
            self.stalled = Some(((entries, response), Instant::now()));
            self.ensure_create_in_flight();
            return;
        }
        self.admit(entries, response);
    }

    /// Admits `entries` into the open batch, which assigns their ids under
    /// the next object sequence. In the `durable` mode the caller waits for
    /// the object, in the `enqueued` mode it is answered now.
    fn admit(&mut self, entries: Vec<Entry>, response: AppendResponse) {
        // A region would run past the position range of the open batch: the
        // batch is sealed and the entries open the next one. The size limit
        // seals a batch long before a million entries of one region, so this
        // is a theoretical bound.
        if !self.open_batch.is_empty() && self.open_batch.would_exhaust_positions(&entries) {
            self.flush_open_batch();
            if let Some(error) = terminal(&self.terminal_error) {
                let _ = response.send(Err(shared(&error)));
                return;
            }
        }
        let Some(object_seq) = self.next_object_seq else {
            let error = self.poison(
                WalObjectSequenceExhaustedSnafu {
                    last_object_seq: OBJECT_SEQ_LIMIT - 1,
                }
                .build(),
            );
            let _ = response.send(Err(shared(&error)));
            return;
        };
        let bytes_before = self.open_batch.estimated_bytes();
        let last_entry_ids = match self.open_batch.admit(object_seq, entries) {
            Ok(last_entry_ids) => last_entry_ids,
            // Nothing was admitted: the append alone runs past the position
            // range, which no object can hold.
            Err(error) => {
                let _ = response.send(Err(error));
                return;
            }
        };
        // Batches may have been sealed or acknowledged since the last
        // observation.
        self.observe_waiting_entries();
        if let Some(policy) = &mut self.early_seal_policy {
            policy.appended(self.open_batch.estimated_bytes() - bytes_before);
        }
        for (region_id, entry_id) in &last_entry_ids {
            self.issued_entry_ids
                .entry(*region_id)
                .and_modify(|issued| *issued = (*issued).max(*entry_id))
                .or_insert(*entry_id);
        }
        match self.ack_mode {
            AckMode::Durable => self.pending.push(PendingAppend {
                last_entry_ids,
                response,
            }),
            AckMode::Enqueued => {
                let _ = response.send(Ok(AppendBatchResponse { last_entry_ids }));
            }
        }
        #[cfg(any(test, feature = "testing"))]
        self.admitted_appends.send_modify(|count| *count += 1);
        if self.open_batch.should_seal() {
            self.flush_open_batch();
        }
    }

    /// Returns true while an append has to wait for an upload: the sealed
    /// batches leave no room for the two an admission can seal, or in the
    /// `enqueued` mode the unpersisted backlog is at a threshold.
    fn should_hold_back(&self) -> bool {
        self.sealed.len() + 2 > self.limits.sealed_batches
            || (self.ack_mode == AckMode::Enqueued && self.backlog_at_threshold())
    }

    /// Returns true once the unpersisted backlog, the open batch and every
    /// sealed batch that is not durable, reaches the size or the age threshold.
    fn backlog_at_threshold(&self) -> bool {
        if self.unpersisted_bytes() >= self.max_unpersisted_bytes {
            return true;
        }
        let oldest = self
            .sealed
            .front()
            .map(|batch| batch.first_admitted_at)
            .or_else(|| self.open_batch.first_admitted_at());
        oldest.is_some_and(|admitted_at| admitted_at.elapsed() >= self.max_unpersisted_age)
    }

    fn unpersisted_bytes(&self) -> usize {
        self.open_batch.estimated_bytes()
            + self
                .sealed
                .iter()
                .map(|batch| batch.estimated_bytes)
                .sum::<usize>()
    }

    /// Seals the open batch when no create is in flight, so that a stalled
    /// append has an upload to wait for.
    fn ensure_create_in_flight(&mut self) {
        if !self.sealed.iter().any(SealedBatch::is_in_flight) {
            self.flush_open_batch();
        }
    }

    /// Admits the stalled append once it no longer has to be held back.
    fn release_stalled(&mut self) {
        if self.stalled.is_none() {
            return;
        }
        if self.is_stopped() {
            if let Some((_, response)) = self.take_stalled() {
                let _ = response.send(Err(ObjectStoreWalStoppedSnafu.build()));
            }
            return;
        }
        if self.should_hold_back() {
            // The append needs an upload to complete.
            self.ensure_create_in_flight();
            return;
        }
        if let Some((entries, response)) = self.take_stalled() {
            self.admit(entries, response);
        }
    }

    /// Takes the held-back append out on whichever path releases it and
    /// records how long it was held back.
    fn take_stalled(&mut self) -> Option<QueuedAppend> {
        let (append, stalled_at) = self.stalled.take()?;
        METRIC_OBJECT_STORE_WAL_STALLED_APPEND_SECONDS.observe(stalled_at.elapsed().as_secs_f64());
        Some(append)
    }

    /// Seals the open batch as the object `next_object_seq` and starts its
    /// create when a slot is free. Returns whether a batch was sealed.
    fn flush_open_batch(&mut self) -> bool {
        self.seal(Vec::new())
    }

    /// Seals the open batch together with `releases` and pending release
    /// records as the object `next_object_seq`, even when the open
    /// batch holds no entry, and starts its create when a slot is free.
    /// Returns whether a batch was sealed. An invalid I/O permit keeps
    /// release records pending and applies the lease-expiry policy to entries.
    ///
    /// A failing store or one at a backlog threshold keeps pending releases
    /// coalesced instead of sealing them alone on every tick. Stop seals them
    /// for its last attempt even when the backlog is full. Explicit permanent
    /// releases still seal immediately, as their callers wait for persistence.
    /// A durable rollback retaining releases also delays release-only sealing.
    /// Ordinary entries bypass this delay; indexing a batch carrying releases
    /// resets it.
    fn seal(&mut self, releases: Vec<Release>) -> bool {
        if !self.io_allowed() {
            for release in releases {
                self.keep_release(release);
            }
            self.expire_io_permission();
            return false;
        }
        if self.open_batch.is_empty()
            && releases.is_empty()
            && (self.pending_releases.is_empty()
                || (self.stop.is_empty()
                    && (self.failing.is_some()
                        || self.release_retry.is_waiting(Instant::now())
                        || self.sealed.len() >= self.limits.sealed_batches
                        || self.backlog_at_threshold())))
        {
            return false;
        }
        if let Some(error) = terminal(&self.terminal_error) {
            self.fail_unacknowledged(|| shared(&error));
            return false;
        }
        let Some(object_seq) = self.next_object_seq else {
            self.poison(
                WalObjectSequenceExhaustedSnafu {
                    last_object_seq: OBJECT_SEQ_LIMIT - 1,
                }
                .build(),
            );
            return false;
        };

        let SealedEntries {
            entries,
            region_ids,
            estimated_bytes,
            first_admitted_at,
        } = self.open_batch.seal();
        let header = Header {
            version: self.format_version,
            object_seq,
            epoch: self.epoch,
            prev: Some(
                self.sealed
                    .back()
                    .map_or(self.last_indexed, |batch| ChainLink {
                        object_seq: batch.object_seq,
                        epoch: self.epoch,
                    }),
            ),
            reclaim_boundary: self.reclaim_boundary,
        };
        let mut records = std::mem::take(&mut self.pending_releases);
        for release in releases {
            let entry_id = records.entry(release.region_id).or_insert(release.entry_id);
            *entry_id = (*entry_id).max(release.entry_id);
        }
        self.next_object_seq = object_seq
            .checked_add(1)
            .filter(|next_object_seq| *next_object_seq < OBJECT_SEQ_LIMIT);
        if self.next_object_seq.is_none() {
            // The batch takes the last representable sequence: it is created
            // and acknowledged, but no later batch can be allocated one.
            let error = set_terminal(
                &self.terminal_error,
                WalObjectSequenceExhaustedSnafu {
                    last_object_seq: object_seq,
                }
                .build(),
            );
            self.append_budget.close();
            // While an append is held back, the actor does not read the ones
            // queued behind it, so none would learn of the error before an
            // upload completes.
            if let Some((_, response)) = self.take_stalled() {
                let _ = response.send(Err(shared(&error)));
            }
            self.retire_early_sealing();
        }
        self.sealed.push_back(SealedBatch {
            object_seq,
            reclaim_boundary: self.reclaim_boundary,
            region_ids,
            estimated_bytes: estimated_bytes + records.len() * size_of::<Release>(),
            releases: records
                .iter()
                .map(|(region_id, entry_id)| Release {
                    region_id: *region_id,
                    entry_id: *entry_id,
                })
                .collect(),
            first_admitted_at,
            sealed_at: Instant::now(),
            attempts: 0,
            waiters: std::mem::take(&mut self.pending),
            // Their records were pending, so the batch carries them.
            release_waiters: std::mem::take(&mut self.handoff_waiters),
            #[cfg(any(test, feature = "testing"))]
            seal_waiters: Vec::new(),
            state: CreateState::Pending(PendingObject::Unencoded(UnencodedObject {
                header,
                entries,
                releases: records,
            })),
        });
        // The open batch is sealed, so the deferred floors can move, and a
        // later batch carries their records.
        for (region_id, bound) in std::mem::take(&mut self.deferred_handoffs) {
            if matches!(self.raise_sequence_floor(region_id, bound), Ok(true)) {
                self.keep_watermark_record(region_id);
            }
        }
        self.start_creates();
        true
    }

    /// Starts the creates of pending batches in sequence order while fewer
    /// than [`UploadLimits::creates`] are in flight, counting the creates of
    /// batches that already failed. Nothing starts once stop began, except
    /// the backlog of the `enqueued` mode and, once the stop command was
    /// handled, the release records [`handle_stop`](Self::handle_stop)
    /// seals in the `durable` mode. A failing store only schedules the
    /// next attempt once nothing is in flight, see [`Failing`]; after stop
    /// began it uploads its backlog at once.
    fn start_creates(&mut self) {
        if !self.io_allowed() {
            self.io_blocked = true;
            return;
        }
        if self.is_stopped() && self.ack_mode == AckMode::Durable && self.stop.is_empty() {
            return;
        }
        if !self.is_stopped()
            && let Some(failing) = &mut self.failing
        {
            if self.creates.is_empty() && failing.retry.at.is_none() {
                failing.retry.schedule(Instant::now());
            }
            return;
        }
        let mut in_flight = self.creates.len();
        for index in 0..self.sealed.len() {
            if in_flight >= self.limits.creates {
                break;
            }
            let batch = &self.sealed[index];
            if !batch.is_pending() {
                continue;
            }
            let delay = if batch.attempts == 0 {
                Duration::ZERO
            } else {
                CREATE_RETRY_DELAY
            };
            self.start_create(index, delay);
            in_flight += 1;
        }
    }

    /// Attempts the lowest pending batch of a failing store, whose delay
    /// elapsed. After stop began `start_creates` uploads the backlog instead.
    fn probe(&mut self) {
        let Some(failing) = &mut self.failing else {
            return;
        };
        failing.retry.at = None;
        if self.is_stopped() {
            return;
        }
        if !self.io_allowed() {
            self.io_blocked = true;
            return;
        }
        if let Some(index) = self.sealed.iter().position(SealedBatch::is_pending) {
            self.start_create(index, Duration::ZERO);
        }
    }

    /// Starts the create of the pending batch at `index` after `delay`.
    fn start_create(&mut self, index: usize, delay: Duration) {
        let batch = &mut self.sealed[index];
        let Some(object) = batch.take_pending() else {
            return;
        };
        batch.attempts += 1;
        let attempt = CreateAttempt {
            object_seq: batch.object_seq,
            epoch: self.epoch,
            ack_mode: self.ack_mode,
            sealed_at: batch.sealed_at,
            io: self.io.clone(),
            io_permit: self.io_permit.clone(),
            charges: batch
                .waiters
                .iter()
                .filter_map(|append| append.response.charge.clone())
                .collect(),
            #[cfg(any(test, feature = "testing"))]
            hooks: self.create_hooks.clone(),
        };
        self.creating.insert(batch.object_seq);
        self.creates.push(Box::pin(attempt.run(object, delay)));
    }

    fn on_create_completed(&mut self, outcome: CreateOutcome) {
        let CreateOutcome { object_seq, end } = outcome;
        self.creating.remove(&object_seq);
        if !self.io_allowed() {
            self.expire_io_permission();
        }
        // A batch that already failed, or that the store gave up on when it
        // poisoned itself: the object may exist, but it is off the chain, and
        // collection may delete it now. It does not matter either if the batch
        // could not be encoded.
        let Some(index) = self
            .sealed
            .iter()
            .position(|batch| batch.object_seq == object_seq)
        else {
            self.start_creates();
            self.start_deletes();
            return;
        };
        let (object, result) = match end {
            CreateEnd::Encoded { object, result } => (object, result),
            CreateEnd::NotEncoded(error) => {
                self.poison(error);
                return;
            }
        };
        match result {
            Err(Error::ObjectStoreWalLeaseExpired { .. }) => {
                // No request was issued, so this is not a storage retry.
                self.sealed[index].attempts -= 1;
                self.sealed[index].state = CreateState::Pending(PendingObject::Encoded(object));
                self.io_blocked = true;
                return;
            }
            Ok(_) => {
                self.sealed[index].state = CreateState::Created(object);
                self.leave_failing("a create succeeded");
            }
            // Nobody is left to retry in the `enqueued` mode, so the store
            // repeats a create that the object store did not confirm under
            // the same sequence with the same bytes, which an identical retry
            // accepts: after `CREATE_RETRY_DELAY`, or with backoff while the
            // store is failing.
            Err(error @ Error::WalObjectStore { .. })
                if self.ack_mode == AckMode::Enqueued && !self.is_stopped() =>
            {
                self.sealed[index].state = CreateState::Pending(PendingObject::Encoded(object));
                self.on_create_failed(error);
            }
            // The object store did not confirm the object, which may still
            // exist or land later, or an earlier epoch holds the sequence and
            // can never be on the chain. A caller of the `durable` mode
            // retries the append itself; after stop began a failure drops the
            // `enqueued` backlog.
            Err(error @ Error::WalObjectStore { .. }) => self.roll_back(Arc::new(error)),
            Err(error @ Error::StaleWalObject { .. }) if self.ack_mode == AckMode::Durable => {
                self.roll_back(Arc::new(error))
            }
            Err(error) => {
                self.poison(error);
                return;
            }
        }
        self.settle();
    }

    /// Records the failure of a create the `enqueued` mode repeats. An error
    /// that requires intervention makes the store failing; while it is, every
    /// error becomes the one rejected appends carry.
    fn on_create_failed(&mut self, error: Error) {
        let Some(failing) = &mut self.failing else {
            if requires_intervention(&error) {
                self.enter_failing(error);
            }
            return;
        };
        failing.failed_creates += 1;
        failing.error = Arc::new(error);
        if failing.logged_at.elapsed() >= FAILING_LOG_INTERVAL {
            failing.logged_at = Instant::now();
            warn!(
                failing.error;
                "Object store WAL still cannot upload its backlog of {} objects after {:?}: {} creates failed, {} appends rejected, next attempt in {:?}",
                self.sealed.len(),
                failing.since.elapsed(),
                failing.failed_creates,
                failing.rejected_appends,
                failing.retry.delay
            );
        }
    }

    fn enter_failing(&mut self, error: Error) {
        error!(
            error;
            "Object store WAL cannot upload its backlog of {} objects: the object store refused a create with an error that repeating it cannot settle. Appends are rejected until a create succeeds; the backlog is kept and attempted again with backoff",
            self.sealed.len()
        );
        METRIC_OBJECT_STORE_WAL_FAILING.inc();
        // The append held back would wait for an upload that is not coming.
        let stalled = self.take_stalled();
        let now = Instant::now();
        let failing = self.failing.insert(Failing {
            error: Arc::new(error),
            since: now,
            retry: RetryBackoff::default(),
            failed_creates: 1,
            rejected_appends: 0,
            logged_at: now,
        });
        if let Some((_, response)) = stalled {
            let _ = response.send(Err(failing.reject()));
        }
        // So would a release. Its record stays in the backlog and becomes
        // durable with it.
        for waiter in self
            .sealed
            .iter_mut()
            .flat_map(|batch| batch.release_waiters.drain(..))
            .chain(self.handoff_waiters.drain(..))
        {
            let _ = waiter.send(Err(failing.reject()));
        }
    }

    /// Ends the failing state, if the store is in it, because of `reason`.
    fn leave_failing(&mut self, reason: &str) {
        let Some(failing) = self.failing.take() else {
            return;
        };
        METRIC_OBJECT_STORE_WAL_FAILING.dec();
        info!(
            "Object store WAL is no longer failing, {reason}, after {:?}: {} creates failed, {} appends rejected",
            failing.since.elapsed(),
            failing.failed_creates,
            failing.rejected_appends
        );
    }

    /// Indexes and acknowledges the sealed batches from the front as far as
    /// they are created, and starts the creates that a free slot allows.
    fn settle(&mut self) {
        while self.index_front() {}
        self.start_creates();
        self.release_stalled();
    }

    /// Indexes the object at the front and acknowledges its waiters. Returns
    /// false when it is not created yet or the catalog rejected it, which
    /// poisons the store.
    fn index_front(&mut self) -> bool {
        let Some(front) = self.sealed.front() else {
            return false;
        };
        let CreateState::Created(object) = &front.state else {
            return false;
        };
        let object_bytes = object.bytes.len();
        let indexed = self
            .catalog
            .write()
            .unwrap_or_else(PoisonError::into_inner)
            .insert_object(front.object_seq, object.footer.clone());
        if let Err(error) = indexed {
            self.poison(error);
            return false;
        }
        let Some(batch) = self.sealed.pop_front() else {
            return false;
        };
        METRIC_OBJECT_STORE_WAL_INDEXED_OBJECTS.inc();
        METRIC_OBJECT_STORE_WAL_INDEXED_BYTES.add(object_bytes as i64);
        METRIC_OBJECT_STORE_WAL_RELEASE_RECORDS_TOTAL.inc_by(batch.releases.len() as u64);
        self.last_indexed = ChainLink {
            object_seq: batch.object_seq,
            epoch: self.epoch,
        };
        // The collection starts before the waiters learn that the object is
        // indexed.
        self.update_reclaim_boundary();
        if batch.reclaim_boundary > self.durable_reclaim_boundary {
            self.durable_reclaim_boundary = batch.reclaim_boundary;
            self.collect();
        }
        self.warn_long_history();
        for waiter in batch.waiters {
            waiter.response.acknowledge(AppendBatchResponse {
                last_entry_ids: waiter.last_entry_ids,
            });
        }
        for waiter in batch.release_waiters {
            let _ = waiter.send(Ok(()));
        }
        if !batch.releases.is_empty() {
            self.release_retry = RetryBackoff::default();
            self.release_retry_logged_at = None;
        }
        #[cfg(any(test, feature = "testing"))]
        for waiter in batch.seal_waiters {
            let _ = waiter.send(Ok(()));
        }
        self.resolve_durable_waiters();
        true
    }

    fn long_history_clock(&self) -> Instant {
        let now = Instant::now();
        #[cfg(test)]
        let now = now + self.long_history_clock_offset;
        now
    }

    fn warn_long_history(&mut self) {
        let now = self.long_history_clock();
        if let Some((descriptors, region_ids)) = self.long_history(now, FLUSH_DESCRIPTOR_THRESHOLD)
        {
            warn!(
                "Object store WAL holds a long history of {} objects and segments. Its reclaim boundary has been {} for {:?}. Regions with a live segment in that object: {:?} (at most {} are listed)",
                descriptors,
                self.reclaim_boundary,
                now.saturating_duration_since(self.reclaim_boundary_moved_at),
                region_ids,
                MAX_LOGGED_REGIONS
            );
        }
    }

    /// Returns the descriptors of the objects from the reclaim boundary on,
    /// and at most [`MAX_LOGGED_REGIONS`] regions with a live segment in the
    /// object at the boundary, if those descriptors exceed `threshold` and
    /// the boundary has not moved for [`LONG_HISTORY_STALL`]. Returns them at
    /// most once per [`FAILING_LOG_INTERVAL`]; a history within `threshold`
    /// does not start that interval. Objects below the boundary do not count:
    /// they only wait for their deletion.
    fn long_history(&mut self, now: Instant, threshold: usize) -> Option<(usize, Vec<RegionId>)> {
        if now.saturating_duration_since(self.reclaim_boundary_moved_at) < LONG_HISTORY_STALL
            || self
                .long_history_warned_at
                .is_some_and(|at| now.saturating_duration_since(at) < FAILING_LOG_INTERVAL)
        {
            return None;
        }
        let catalog = self.catalog.read().unwrap_or_else(PoisonError::into_inner);
        let descriptors = catalog.descriptors_from(self.reclaim_boundary);
        if descriptors <= threshold {
            return None;
        }
        self.long_history_warned_at = Some(now);
        let region_ids = catalog
            .live_regions_in(self.reclaim_boundary)
            .take(MAX_LOGGED_REGIONS)
            .collect();
        Some((descriptors, region_ids))
    }

    fn resolve_durable_waiters(&mut self) {
        let waiters = std::mem::take(&mut self.durable_waiters);
        for waiter in waiters {
            if self.is_durable_through(waiter.region_id, waiter.entry_id) {
                let _ = waiter.response.send(Ok(()));
            } else {
                self.durable_waiters.push(waiter);
            }
        }
    }

    /// Returns true when no id of the region at or below `entry_id` waits to
    /// become durable. An id of a batch that failed will never be durable and
    /// no longer waits.
    fn is_durable_through(&self, region_id: RegionId, entry_id: EntryId) -> bool {
        self.lowest_pending_entry_id(region_id)
            .is_none_or(|pending| pending > entry_id)
    }

    /// Returns the lowest id of the region that was handed out and is not
    /// durable yet. The sealed batches are in sequence order and the open
    /// batch is above all of them.
    fn lowest_pending_entry_id(&self, region_id: RegionId) -> Option<EntryId> {
        self.sealed
            .iter()
            .find(|batch| batch.region_ids.contains(&region_id))
            .map(|batch| batch.object_seq)
            .or_else(|| {
                self.next_object_seq
                    .filter(|_| self.open_batch.holds_region(region_id))
            })
            .map(|object_seq| entry_id(object_seq, 1))
    }

    /// Fails every batch that is not indexed after a create failed
    /// transiently, including batches already created and batches whose
    /// create is in flight. Their sequences are not reused: a create that
    /// reported an error may still have written its object. The next batch
    /// links to the last indexed object, so no later chain reaches a failed
    /// batch. Waiters of a store that was stopped meanwhile learn that
    /// instead of the I/O error, like every other entry that never became
    /// durable.
    /// Retained releases, including those from data batches, back off before
    /// the next release-only seal. Failures are logged at a limited rate.
    fn roll_back(&mut self, error: Arc<Error>) {
        let stopped = self.is_stopped();
        let backlog_dropped = !self.open_batch.is_empty() || !self.sealed.is_empty();
        if backlog_dropped && let Some(policy) = &mut self.early_seal_policy {
            policy.batch_failed(Instant::now());
        }
        let failure = || {
            if stopped {
                ObjectStoreWalStoppedSnafu.build()
            } else {
                shared(&error)
            }
        };
        for mut batch in std::mem::take(&mut self.sealed) {
            self.unindexed.insert(batch.object_seq);
            self.keep_releases(&mut batch);
            batch.fail(failure);
        }
        // Lease checks can repeat without attempting storage I/O. They must not
        // extend the retry delay of retained releases on every expired tick.
        if self.ack_mode == AckMode::Durable
            && !stopped
            && !self.pending_releases.is_empty()
            && !matches!(error.as_ref(), Error::ObjectStoreWalLeaseExpired { .. })
        {
            let now = Instant::now();
            if self
                .release_retry_logged_at
                .is_none_or(|at| now.duration_since(at) >= FAILING_LOG_INTERVAL)
            {
                warn!(
                    error;
                    "Object store WAL retains {} release records after a failed create; next release-only retry in {:?}",
                    self.pending_releases.len(),
                    self.release_retry.delay
                );
                self.release_retry_logged_at = Some(now);
            }
            self.release_retry.schedule(now);
        }
        self.open_batch.reset();
        // The stalled append was never admitted; the sealed batches are gone,
        // so `settle` admits it, or refuses it once stop began.
        self.fail_waiters(failure);
        // An acknowledged backlog was dropped: `stop` reports it, whether
        // its caller has arrived yet or not. So it does release records once
        // stop began, which no later create carries.
        if (self.ack_mode == AckMode::Enqueued && backlog_dropped)
            || (!self.stop.is_empty() && !self.pending_releases.is_empty())
        {
            if stopped && self.stop_error.is_none() {
                warn!(error; "Object store WAL discarded unpersisted backlog during stop");
            }
            self.stop_error.get_or_insert(error);
        }
        self.leave_failing("its backlog was dropped");
    }

    /// Keeps the release records of a batch that failed for the next sealed
    /// batch.
    fn keep_releases(&mut self, batch: &mut SealedBatch) {
        for release in batch.releases.drain(..) {
            self.keep_release(release);
        }
    }

    fn keep_release(&mut self, release: Release) {
        let entry_id = self
            .pending_releases
            .entry(release.region_id)
            .or_insert(release.entry_id);
        *entry_id = (*entry_id).max(release.entry_id);
    }

    /// Records `error` as terminal and fails every waiter that is not
    /// acknowledged with it, or with the stopped error if the store was
    /// stopped meanwhile. Creates in flight run to completion, but their
    /// outcome is ignored: in the `durable` mode the entries of an object they
    /// create were never acknowledged, like those of a crash between creation
    /// and acknowledgement; in the `enqueued` mode the acknowledged backlog is
    /// discarded and `stop` reports it. Returns the recorded error.
    fn poison(&mut self, error: Error) -> Arc<Error> {
        let error = set_terminal(&self.terminal_error, error);
        // A create in flight may hold the budget an append waits for.
        self.append_budget.close();
        self.retire_early_sealing();
        let stopped = self.is_stopped();
        let releases_lost = !self.pending_releases.is_empty()
            || self.sealed.iter().any(|batch| !batch.releases.is_empty());
        let failure = || {
            if stopped {
                ObjectStoreWalStoppedSnafu.build()
            } else {
                shared(&error)
            }
        };
        for batch in self.sealed.drain(..) {
            batch.fail(failure);
        }
        self.open_batch.reset();
        self.fail_unacknowledged(failure);
        // As in `roll_back`, release records lost once stop began are
        // reported by `stop` in both modes.
        if self.ack_mode == AckMode::Enqueued || (!self.stop.is_empty() && releases_lost) {
            self.stop_error.get_or_insert(error.clone());
        }
        self.leave_failing("the store is poisoned");
        error
    }

    /// Fails the waiters of the open batch, the stalled append and the
    /// durability waiters.
    fn fail_unacknowledged(&mut self, error: impl Fn() -> Error) {
        if let Some((_, response)) = self.take_stalled() {
            let _ = response.send(Err(error()));
        }
        self.fail_waiters(error);
    }

    /// Fails the waiters of the open batch, the durability waiters and the
    /// hand-offs whose records are pending; the records stay pending.
    fn fail_waiters(&mut self, error: impl Fn() -> Error) {
        for pending in self.pending.drain(..) {
            let _ = pending.response.send(Err(error()));
        }
        for waiter in self.durable_waiters.drain(..) {
            let _ = waiter.response.send(Err(error()));
        }
        for waiter in self.handoff_waiters.drain(..) {
            let _ = waiter.send(Err(error()));
        }
    }

    fn handle_wait_durable(
        &mut self,
        region_id: RegionId,
        entry_id: EntryId,
        response: oneshot::Sender<Result<()>>,
    ) {
        if let Some(error) = terminal(&self.terminal_error) {
            let _ = response.send(Err(shared(&error)));
            return;
        }
        let durable = {
            let catalog = self.catalog.read().unwrap_or_else(PoisonError::into_inner);
            catalog.region_max_entry_id(region_id).unwrap_or(0)
        };
        if entry_id <= durable {
            let _ = response.send(Ok(()));
            return;
        }
        // An acknowledged backlog was dropped: no entry that is not durable
        // can be certified any more, whether it was in that backlog or not.
        if let Some(error) = &self.stop_error {
            let _ = response.send(Err(shared(error)));
            return;
        }
        if self.is_durable_through(region_id, entry_id) {
            let _ = response.send(Ok(()));
            return;
        }
        // A caller that stopped waiting leaves a closed response behind.
        self.durable_waiters
            .retain(|waiter| !waiter.response.is_closed());
        debug!("Waiting for WAL entry {entry_id} of region {region_id} to be durable");
        self.durable_waiters.push(DurableWaiter {
            region_id,
            entry_id,
            response,
        });
        #[cfg(any(test, feature = "testing"))]
        self.durability_waits.send_modify(|count| *count += 1);
    }

    /// Gives up the start object while it is the only object this store
    /// knows of: the catalog indexes nothing else, nothing was ever handed an
    /// id, no batch, append or release waits, no other object was listed or
    /// created, no region's history started in the store, and the store is
    /// neither failing nor terminal. A release seals its own batch without
    /// handing an id, so the catalog decides once its object is indexed, and
    /// the object it may then leave alone holds a segment. The store then
    /// records a terminal error, so nothing is admitted that would link to
    /// the object, and deletes it like a collected object; `response` is
    /// answered once that delete settled, or at once when the store keeps
    /// the object. A later request waits for the same delete.
    fn handle_withdraw(&mut self, response: oneshot::Sender<()>) {
        match &mut self.withdrawal {
            Withdrawal::Kept => {}
            Withdrawal::Deleting { waiters, .. } => {
                waiters.push(response);
                return;
            }
            Withdrawal::Settled => {
                let _ = response.send(());
                return;
            }
        }
        let started_regions = self
            .started_regions
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if !started_regions.is_empty()
            || terminal(&self.terminal_error).is_some()
            || self.failing.is_some()
            || !self.issued_entry_ids.is_empty()
            || !self.open_batch.is_empty()
            || !self.sealed.is_empty()
            || !self.creates.is_empty()
            || self.stalled.is_some()
            || !self.unindexed.is_empty()
            || !self.pending_releases.is_empty()
        {
            let _ = response.send(());
            return;
        }
        // The start object is the one object indexed, and the only one
        // without segments: a release object can be indexed alone once it
        // collected the start object.
        let start_object = {
            let catalog = self.catalog.read().unwrap_or_else(PoisonError::into_inner);
            let mut objects = catalog.objects_in_order();
            match (objects.next(), objects.next()) {
                (Some((object_seq, [])), None) => Some(object_seq),
                _ => None,
            }
        };
        let Some(object_seq) = start_object else {
            let _ = response.send(());
            return;
        };
        let path = self.io.object_path(object_seq);
        self.terminal_error
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get_or_insert_with(|| Arc::new(WalStartWithdrawnSnafu { path }.build()));
        self.append_budget.close();
        drop(started_regions);
        self.deleting.start(object_seq);
        let io = self.io.clone();
        self.deletes.push(Box::pin(async move {
            (object_seq, io.delete(object_seq).await)
        }));
        self.withdrawal = Withdrawal::Deleting {
            object_seq,
            waiters: vec![response],
        };
    }

    /// Makes sure no id of the region at or below `entry_id` is assigned
    /// from now on, then records the obsolete watermark of the region;
    /// neither is done when the sequence cannot be raised.
    fn handle_obsolete(
        &mut self,
        region_id: RegionId,
        entry_id: EntryId,
        watermark: EntryId,
        response: oneshot::Sender<Result<()>>,
    ) {
        let result = self.raise_sequence_floor(region_id, entry_id).map(|_| {
            record_obsolete(&self.catalog, region_id, watermark);
        });
        if result.is_ok() {
            self.update_reclaim_boundary();
            self.collect();
        }
        let _ = response.send(result);
    }

    /// Accepts a bounded release without sealing an object or waiting for I/O.
    /// Raising the sequence floor prevents a later reopen from assigning ids
    /// covered by this record. Physical collection still uses the durable
    /// reclaim boundary, so an unpersisted record only loses reclamation progress.
    fn handle_release_entries(&mut self, region_id: RegionId, entry_id: EntryId) -> Result<()> {
        if self.is_stopped() {
            return Ok(());
        }
        self.raise_sequence_floor(region_id, entry_id)?;
        // Like obsolete, preserve entries that are not durable at admission.
        // Keep the original sequence floor so a reopen cannot reuse their ids.
        let watermark = match self.ack_mode {
            AckMode::Durable => entry_id,
            AckMode::Enqueued => entry_id.min(
                self.catalog
                    .read()
                    .unwrap_or_else(PoisonError::into_inner)
                    .region_max_entry_id(region_id)
                    .unwrap_or(0),
            ),
        };
        record_obsolete(&self.catalog, region_id, watermark);
        self.keep_release(Release {
            region_id,
            entry_id: watermark,
        });
        self.update_reclaim_boundary();
        self.collect();
        Ok(())
    }

    /// Handles [`ObjectStoreLogStore::handoff`], see there: returns the bound
    /// and a receiver answered with the outcome of the batch that carries the
    /// release record.
    fn handle_handoff(
        &mut self,
        region_id: RegionId,
        entry_id: EntryId,
    ) -> Result<(EntryId, oneshot::Receiver<Result<()>>)> {
        let bound = entry_id.max(self.issued_entry_ids.get(&region_id).copied().unwrap_or(0));
        // Stop, then a terminal error, are checked only by the raise, so a
        // hand-off handled after stop began fails as stopped.
        match self.raise_sequence_floor(region_id, bound) {
            Ok(raised) => ensure!(raised, ObjectStoreWalStoppedSnafu),
            Err(Error::WalObjectSequenceUnsettled { .. }) => {
                // A `durable` store without I/O permission rolls the open
                // batch back, so the floor can move now; the `enqueued` mode
                // keeps the batch, and the floor waits for its seal.
                if !self.flush_open_batch() && !self.open_batch.is_empty() {
                    let deferred = self.deferred_handoffs.entry(region_id).or_default();
                    *deferred = (*deferred).max(bound);
                    return ObjectStoreWalLeaseExpiredSnafu.fail();
                }
                ensure!(
                    self.raise_sequence_floor(region_id, bound)?,
                    ObjectStoreWalStoppedSnafu
                );
            }
            Err(error) => return Err(error),
        }
        self.keep_watermark_record(region_id);
        if let Some(failing) = &mut self.failing {
            return Err(failing.reject());
        }
        ensure!(self.io_allowed(), ObjectStoreWalLeaseExpiredSnafu);
        let (response, receiver) = oneshot::channel();
        // A caller that stopped waiting leaves a closed response behind.
        self.handoff_waiters.retain(|waiter| !waiter.is_closed());
        self.handoff_waiters.push(response);
        Ok((bound, receiver))
    }

    /// Keeps a release record of the region's current watermark, or of 0
    /// without one, for the next sealed batch.
    fn keep_watermark_record(&mut self, region_id: RegionId) {
        let watermark = self
            .catalog
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .watermark(region_id)
            .unwrap_or(0);
        self.keep_release(Release {
            region_id,
            entry_id: watermark,
        });
    }

    /// Moves the watermark of the region up to the release and seals the
    /// open batch with a release record of the region; `response` is
    /// answered once that object is durable and indexed. The batch carries
    /// the reclaim boundary the watermark allows, so the object makes both
    /// durable at once.
    ///
    /// The watermark is not clamped to the durable entry id in the `enqueued`
    /// mode: a released region is never replayed, and the record is durable
    /// only once every object sealed before it is. A release arrives as a
    /// command, so [`UploadLimits::sealed_batches`] does not hold it back; every
    /// caller waits for its own object, so releases add at most one batch per
    /// caller.
    fn handle_release(
        &mut self,
        region_id: RegionId,
        full: bool,
        response: oneshot::Sender<Result<()>>,
    ) {
        if self.is_stopped() {
            let _ = response.send(Err(ObjectStoreWalStoppedSnafu.build()));
            return;
        }
        if let Some(error) = terminal(&self.terminal_error) {
            let _ = response.send(Err(shared(&error)));
            return;
        }
        let entry_id = if full {
            EntryId::MAX
        } else {
            self.issued_entry_ids.get(&region_id).copied().unwrap_or(0)
        };
        record_obsolete(&self.catalog, region_id, entry_id);
        self.update_reclaim_boundary();
        self.collect();
        let release = Release {
            region_id,
            entry_id,
        };
        // A failing store admits nothing behind its backlog: the release
        // fails at once, and its record is kept like that of a batch that
        // failed, sealed once a create succeeds.
        if let Some(failing) = &mut self.failing {
            let _ = response.send(Err(failing.reject()));
            self.keep_release(release);
            return;
        }
        if self.seal(vec![release])
            && let Some(batch) = self.sealed.back_mut()
        {
            batch.release_waiters.push(response);
            return;
        }
        // Sealing either poisoned the store or was held back by its lease.
        if let Some(error) = terminal(&self.terminal_error) {
            let _ = response.send(Err(shared(&error)));
        } else {
            let _ = response.send(Err(ObjectStoreWalLeaseExpiredSnafu.build()));
        }
    }

    /// Raises the reclaim boundary to what the catalog and the obsolete
    /// watermarks allow.
    fn update_reclaim_boundary(&mut self) {
        let reclaim_boundary = self
            .catalog
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .reclaim_boundary(self.reclaim_boundary);
        if reclaim_boundary != self.reclaim_boundary {
            self.reclaim_boundary = reclaim_boundary;
            self.reclaim_boundary_moved_at = self.long_history_clock();
        }
    }

    /// Starts a collection, which also attempts the deletes that failed since
    /// the last one again.
    fn collect(&mut self) {
        self.failed_deletes.clear();
        self.start_deletes();
    }

    /// Starts deleting the objects below the durable reclaim boundary while
    /// fewer than [`UploadLimits::deletes`] deletes are in flight, skipping
    /// objects whose create is in flight or whose delete failed since the
    /// collection started.
    fn start_deletes(&mut self) {
        if self.is_stopped() || terminal(&self.terminal_error).is_some() {
            return;
        }
        if !self.io_allowed() {
            self.io_blocked = true;
            return;
        }
        let free = self.limits.deletes.saturating_sub(self.deletes.len());
        let boundary = self.durable_reclaim_boundary;
        let candidates = {
            let catalog = self.catalog.read().unwrap_or_else(PoisonError::into_inner);
            catalog
                .objects_in_order()
                .map(|(object_seq, _)| object_seq)
                .take_while(|object_seq| *object_seq < boundary)
                .chain(self.unindexed.range(..boundary).copied())
                .filter(|object_seq| {
                    !self.deleting.contains(*object_seq)
                        && !self.failed_deletes.contains(object_seq)
                        && !self.creating.contains(object_seq)
                })
                .take(free)
                .collect::<Vec<_>>()
        };
        for object_seq in candidates {
            self.deleting.start(object_seq);
            let io = self.io.clone();
            let permit = self.io_permit.clone();
            // Pushing does not poll the future; the lease may expire before
            // the actor first polls it, even without an await inside the body.
            self.deletes.push(Box::pin(async move {
                if !io_allowed(&permit) {
                    return (object_seq, Err(ObjectStoreWalLeaseExpiredSnafu.build()));
                }
                (object_seq, io.delete(object_seq).await)
            }));
        }
    }

    /// Unindexes the object `object_seq` and drops its holes once its delete
    /// succeeded, then settles its attempt, so a read that the attempt
    /// releases sees the outcome in the catalog.
    fn on_delete_completed(&mut self, object_seq: u64, result: Result<()>) {
        if let Withdrawal::Deleting {
            object_seq: withdrawn,
            waiters,
        } = &mut self.withdrawal
            && *withdrawn == object_seq
        {
            let path = self.io.object_path(object_seq);
            match result {
                Ok(()) => {
                    let mut catalog = self.catalog.write().unwrap_or_else(PoisonError::into_inner);
                    if let Some(footer) = catalog.remove_object(object_seq) {
                        METRIC_OBJECT_STORE_WAL_INDEXED_OBJECTS.dec();
                        METRIC_OBJECT_STORE_WAL_INDEXED_BYTES.sub(object_len(&footer) as i64);
                    }
                    info!(
                        "Deleted the start object {path} of the object store WAL, whose prefix held no object, after refusing a region without its history"
                    );
                }
                Err(error) => warn!(
                    error;
                    "Failed to delete the start object {path} of the object store WAL after refusing a region without its history; the next open passes regions that never flushed"
                ),
            }
            for waiter in waiters.drain(..) {
                let _ = waiter.send(());
            }
            self.withdrawal = Withdrawal::Settled;
            self.deleting.finish(object_seq);
            return;
        }
        match result {
            Ok(()) => {
                self.unindexed.remove(&object_seq);
                let mut catalog = self.catalog.write().unwrap_or_else(PoisonError::into_inner);
                let footer = catalog.remove_object(object_seq);
                if let Some(footer) = &footer {
                    METRIC_OBJECT_STORE_WAL_INDEXED_OBJECTS.dec();
                    METRIC_OBJECT_STORE_WAL_INDEXED_BYTES.sub(object_len(footer) as i64);
                }
                let mut wal_holes = self
                    .wal_holes
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner);
                for entry in footer.iter().flatten() {
                    if let Some(holes) = wal_holes.get_mut(&entry.region_id) {
                        holes.remove(&object_seq);
                    }
                }
                METRIC_OBJECT_STORE_WAL_DELETED_OBJECTS_TOTAL.inc();
            }
            Err(Error::ObjectStoreWalLeaseExpired { .. }) => self.io_blocked = true,
            Err(error) => {
                warn!(
                    error;
                    "Failed to delete WAL object {} (sequence {}), it is deleted again at the next collection",
                    self.io.object_path(object_seq),
                    object_seq
                );
                METRIC_OBJECT_STORE_WAL_FAILED_DELETES_TOTAL.inc();
                self.failed_deletes.insert(object_seq);
            }
        }
        self.start_deletes();
        self.deleting.finish(object_seq);
    }

    /// Moves the sequence of the next object above the object that holds
    /// `entry_id` unless it is there already. The move fails while the open
    /// batch has handed out ids under the next sequence. A floor that does
    /// not fit an entry id poisons the store like an exhausted sequence.
    /// Returns false if stop began, which leaves the floor where it is, as
    /// nothing is assigned an id any more.
    fn raise_sequence_floor(&mut self, region_id: RegionId, entry_id: EntryId) -> Result<bool> {
        if self.is_stopped() {
            return Ok(false);
        }
        if let Some(error) = terminal(&self.terminal_error) {
            return Err(shared(&error));
        }
        // In the `enqueued` mode an id the store handed out is never handed
        // out again while it runs: a create that the object store did not
        // confirm is repeated under its sequence and any other failure
        // poisons the store. Every later id of the region is greater, so the
        // id needs no floor even before it is durable.
        if self.ack_mode == AckMode::Enqueued
            && entry_id <= self.issued_entry_ids.get(&region_id).copied().unwrap_or(0)
        {
            return Ok(true);
        }
        let sequence_floor = sequence_floor(entry_id);
        let Some(next_object_seq) = self.next_object_seq else {
            return Ok(true);
        };
        if next_object_seq >= sequence_floor {
            return Ok(true);
        }
        ensure!(
            self.open_batch.is_empty(),
            WalObjectSequenceUnsettledSnafu {
                object_seq: next_object_seq,
            }
        );
        if sequence_floor < OBJECT_SEQ_LIMIT {
            self.next_object_seq = Some(sequence_floor);
            Ok(true)
        } else {
            self.next_object_seq = None;
            let error = self.poison(
                WalObjectSequenceExhaustedSnafu {
                    last_object_seq: OBJECT_SEQ_LIMIT - 1,
                }
                .build(),
            );
            Err(shared(&error))
        }
    }

    /// Begins stopping. Nothing is admitted from now on and the append held
    /// back is refused; the `durable` mode drops the open batch and the
    /// batches whose create has not started, and seals the release records of
    /// failed and dropped batches together with pending bounded releases once
    /// more; the `enqueued` mode seals its backlog and uploads it, a failing
    /// store included. Stop is answered by
    /// [`finish_stop`](Self::finish_stop) once nothing is in flight.
    fn handle_stop(&mut self, response: oneshot::Sender<Result<()>>) {
        self.stop.push(response);
        if !self.io_allowed() {
            self.expire_io_permission();
            return;
        }
        if let Some((_, response)) = self.take_stalled() {
            let _ = response.send(Err(ObjectStoreWalStoppedSnafu.build()));
        }
        match self.ack_mode {
            AckMode::Durable => {
                self.open_batch.reset();
                for pending in self.pending.drain(..) {
                    let _ = pending
                        .response
                        .send(Err(ObjectStoreWalStoppedSnafu.build()));
                }
                if let Some(index) = self.sealed.iter().position(SealedBatch::is_pending) {
                    for mut batch in self.sealed.split_off(index) {
                        self.keep_releases(&mut batch);
                        batch.fail(|| ObjectStoreWalStoppedSnafu.build());
                    }
                }
                self.seal(Vec::new());
            }
            AckMode::Enqueued => {
                self.flush_open_batch();
                self.start_creates();
            }
        }
    }

    /// Answers the callers of `stop` once every sealed batch is settled and
    /// every create and delete has completed. Returns true when the actor is
    /// done.
    fn finish_stop(&mut self) -> bool {
        if self.stop.is_empty()
            || !self.sealed.is_empty()
            || !self.creates.is_empty()
            || !self.deletes.is_empty()
        {
            return false;
        }
        for waiter in self.durable_waiters.drain(..) {
            let _ = waiter
                .response
                .send(Err(ObjectStoreWalStoppedSnafu.build()));
        }
        let error = self.stop_error.take();
        for response in self.stop.drain(..) {
            let _ = response.send(error.as_ref().map_or(Ok(()), |error| Err(shared(error))));
        }
        true
    }

    #[cfg(any(test, feature = "testing"))]
    fn handle_seal(&mut self, response: oneshot::Sender<Result<()>>) {
        if self.is_stopped() {
            let _ = response.send(Err(ObjectStoreWalStoppedSnafu.build()));
            return;
        }
        if !self.io_allowed() {
            self.expire_io_permission();
            let _ = response.send(Err(ObjectStoreWalLeaseExpiredSnafu.build()));
            return;
        }
        if self.flush_open_batch()
            && let Some(batch) = self.sealed.back_mut()
        {
            batch.seal_waiters.push(response);
            return;
        }
        let result = terminal(&self.terminal_error).map_or(Ok(()), |error| Err(shared(&error)));
        let _ = response.send(result);
    }

    /// Fails every caller that waits for the store; the creates are
    /// dropped with the actor.
    #[cfg(any(test, feature = "testing"))]
    fn handle_crash(&mut self) {
        let stopped = || ObjectStoreWalStoppedSnafu.build();
        for batch in self.sealed.drain(..) {
            batch.fail(stopped);
        }
        self.open_batch.reset();
        self.fail_unacknowledged(stopped);
        for response in self.stop.drain(..) {
            let _ = response.send(Err(stopped()));
        }
    }

    fn is_stopped(&self) -> bool {
        self.stopped.load(Ordering::Acquire)
    }

    /// Releases waiters while preserving the acknowledged enqueued backlog,
    /// unless stop began: then the backlog is dropped and `stop_error` reports it.
    /// Durable batches abandoned here must never be indexed by late completions.
    fn expire_io_permission(&mut self) {
        if !std::mem::replace(&mut self.io_permission_unavailable, true) {
            METRIC_OBJECT_STORE_WAL_IO_PERMISSION_UNAVAILABLE.inc();
            info!(
                "Object store WAL I/O permission unavailable; {} sealed batches, open batch empty: {}, {} pending releases",
                self.sealed.len(),
                self.open_batch.is_empty(),
                self.pending_releases.len()
            );
        }
        self.io_blocked = true;
        // Before the rollback returns bytes to the appends that wait for them.
        self.lease_expirations.fetch_add(1, Ordering::Release);
        let stopped = self.is_stopped();
        if stopped || self.ack_mode == AckMode::Durable {
            if !self.open_batch.is_empty() {
                self.next_object_seq = self
                    .next_object_seq
                    .and_then(|seq| seq.checked_add(1))
                    .filter(|seq| *seq < OBJECT_SEQ_LIMIT);
            }
            self.roll_back(Arc::new(ObjectStoreWalLeaseExpiredSnafu.build()));
        } else {
            for batch in &mut self.sealed {
                for waiter in batch.release_waiters.drain(..) {
                    let _ = waiter.send(Err(ObjectStoreWalLeaseExpiredSnafu.build()));
                }
            }
        }
        self.fail_unacknowledged(|| {
            if stopped {
                ObjectStoreWalStoppedSnafu.build()
            } else {
                ObjectStoreWalLeaseExpiredSnafu.build()
            }
        });
        if stopped {
            self.creates.clear();
            self.creating.clear();
        }
    }

    fn io_allowed(&self) -> bool {
        io_allowed(&self.io_permit)
    }
}

fn io_allowed(permit: &IoPermitSlot) -> bool {
    permit
        .get()
        .is_none_or(|permit| permit.allows_object_store_io())
}

impl Drop for Actor {
    /// Settles the deletes the actor still had in flight, so no read waits
    /// for an attempt that will never complete, and releases the append still
    /// held back, whose caller is gone or about to be.
    fn drop(&mut self) {
        self.deleting.abandon_all();
        self.take_stalled();
        self.leave_failing("its actor exited");
        if self.io_permission_unavailable {
            METRIC_OBJECT_STORE_WAL_IO_PERMISSION_UNAVAILABLE.dec();
        }
        self.published_queue.publish(QueueGauges::default());
        self.published_early_seal
            .publish(EarlySealGauges::default());
        #[cfg(test)]
        LIVE_ACTORS.fetch_sub(1, Ordering::SeqCst);
    }
}

/// What one actor last added to the upload queue gauges. Several stores
/// share the gauges, so each moves them by its own changes and gives its
/// contribution back when its actor is dropped.
#[derive(Default)]
#[cfg_attr(test, derive(Clone, Copy, Debug, PartialEq))]
struct QueueGauges {
    creates_in_flight: i64,
    sealed_batches: i64,
    unpersisted_bytes: i64,
}

impl QueueGauges {
    fn publish(&mut self, current: QueueGauges) {
        for (gauge, published, current) in [
            (
                &*METRIC_OBJECT_STORE_WAL_CREATES_IN_FLIGHT,
                &mut self.creates_in_flight,
                current.creates_in_flight,
            ),
            (
                &*METRIC_OBJECT_STORE_WAL_SEALED_BATCHES,
                &mut self.sealed_batches,
                current.sealed_batches,
            ),
            (
                &*METRIC_OBJECT_STORE_WAL_UNPERSISTED_BYTES,
                &mut self.unpersisted_bytes,
                current.unpersisted_bytes,
            ),
        ] {
            if current != *published {
                gauge.add(current - *published);
                *published = current;
            }
        }
    }
}

/// What one actor last added to the early sealing gauges, which the stores
/// share like the [`QueueGauges`]: 0 or 1 each.
#[derive(Default, PartialEq)]
#[cfg_attr(test, derive(Clone, Copy, Debug))]
struct EarlySealGauges {
    allowed: i64,
    testing: i64,
}

impl EarlySealGauges {
    fn publish(&mut self, current: EarlySealGauges) {
        if current != *self {
            METRIC_OBJECT_STORE_WAL_EARLY_SEAL_ALLOWED.add(current.allowed - self.allowed);
            METRIC_OBJECT_STORE_WAL_EARLY_SEAL_TESTING.add(current.testing - self.testing);
            *self = current;
        }
    }
}

/// Actors not dropped yet. An actor outlives the test that dropped its store
/// and may still move the process-wide metrics.
#[cfg(test)]
static LIVE_ACTORS: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

fn terminal(terminal_error: &TerminalError) -> Option<Arc<Error>> {
    terminal_error
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .clone()
}

/// Records `error` as the terminal error unless one is already recorded, and
/// returns the recorded one.
fn set_terminal(terminal_error: &TerminalError, error: Error) -> Arc<Error> {
    let mut terminal_error = terminal_error
        .lock()
        .unwrap_or_else(PoisonError::into_inner);
    if terminal_error.is_none() {
        METRIC_OBJECT_STORE_WAL_POISONED_TOTAL.inc();
    }
    terminal_error
        .get_or_insert_with(|| Arc::new(error))
        .clone()
}

/// Counts the outcome of a conditional create and, for the object of a batch
/// sealed at `sealed_at`, times a success. The create of a batch is counted
/// whether or not the batch is still there to be indexed: an object a
/// poisoned store gave up on is as durable as any other.
fn record_create(result: &Result<PutResult>, sealed_at: Option<Instant>) {
    match result {
        Ok(_) => {
            if let Some(sealed_at) = sealed_at {
                METRIC_OBJECT_STORE_WAL_SEAL_TO_DURABLE_SECONDS
                    .observe(sealed_at.elapsed().as_secs_f64());
            }
            METRIC_OBJECT_STORE_WAL_CREATED_OBJECTS_TOTAL.inc();
        }
        Err(Error::WalObjectStore { .. }) => METRIC_OBJECT_STORE_WAL_CREATE_FAILURES_TOTAL.inc(),
        Err(Error::WalObjectConflict { .. }) => {
            METRIC_OBJECT_STORE_WAL_CREATE_CONFLICTS_TOTAL.inc()
        }
        Err(_) => {}
    }
}

/// Sets both indexed gauges to the objects `catalog` holds.
fn publish_indexed(catalog: &ObjectCatalog) {
    let (objects, bytes) = catalog
        .objects_in_order()
        .fold((0, 0), |(objects, bytes), (_, footer)| {
            (objects + 1, bytes + object_len(footer))
        });
    METRIC_OBJECT_STORE_WAL_INDEXED_OBJECTS.set(objects);
    METRIC_OBJECT_STORE_WAL_INDEXED_BYTES.set(bytes as i64);
}

/// Returns true for an object store error that repeating the request cannot
/// settle until someone changes the credentials, the configuration or the
/// bucket: denied access; an invalid configuration, which is how OpenDAL
/// reports a missing S3 bucket; and a write to a location that does not
/// exist, which is how OSS, GCS and Azure Blob Storage report a missing
/// bucket or container. A read that finds nothing is not one: it is what the
/// read that reconciles a create meets when the object is gone, and a repeat
/// creates it. Every other error, an HTTP 400 or 5xx, a timeout or a refused
/// connection, may pass by itself. A create that fails with an error
/// requiring intervention is still repeated, with the backoff [`Failing`]
/// describes.
///
/// Only the kind of the error decides. Its status cannot: on object storage
/// the store sits behind OpenDAL's retry layer, which marks every error it
/// returns as persistent, including those it never retried because they were
/// not temporary, so a 403 arrives with the status of a 503 that outlasted
/// the retries.
fn requires_intervention(error: &Error) -> bool {
    match error {
        Error::WalObjectStore {
            operation, error, ..
        } => match error.kind() {
            ErrorKind::PermissionDenied | ErrorKind::ConfigInvalid => true,
            ErrorKind::NotFound => *operation == "write",
            _ => false,
        },
        _ => false,
    }
}

/// Wraps an error that several callers receive.
fn shared(error: &Arc<Error>) -> Error {
    ObjectStoreWalSnafu.into_error(error.clone())
}

/// Returns whether collection deleted the object `object_seq` after a read
/// listed it. The set of deleting objects is observed before the catalog, the
/// reverse of the order the actor updates them, so an object that no longer
/// looks deleting but still looks indexed was never collected. An undecided
/// delete is waited for.
async fn is_collected(
    catalog: &RwLock<ObjectCatalog>,
    deleting: &DeletingObjects,
    object_seq: u64,
) -> bool {
    if let Some(mut settled) = deleting.attempt(object_seq) {
        let _ = settled.wait_for(|settled| *settled).await;
    }
    !catalog
        .read()
        .unwrap_or_else(PoisonError::into_inner)
        .contains_object(object_seq)
}

/// Records the segment `entry` describes in the object `object_seq` as a hole
/// of its region, once per object, counts the skip and warns about it. An
/// object collected meanwhile is skipped without a hole: the catalog is held
/// while the hole is recorded, as a collection holds it while it drops the
/// holes of the object it removes.
fn record_skipped_segment(
    catalog: &RwLock<ObjectCatalog>,
    wal_holes: &WalHoles,
    io: &dyn WalObjectIo,
    object_seq: u64,
    entry: &FooterEntry,
    error: &Error,
) {
    let catalog = catalog.read().unwrap_or_else(PoisonError::into_inner);
    if !catalog.contains_object(object_seq) {
        debug!(
            "Skipped WAL object {} (sequence {}), collected after the read listed it: {error}",
            io.object_path(object_seq),
            object_seq
        );
        return;
    }
    let hole = WalHole {
        path: io.object_path(object_seq),
        object_seq,
        min_entry_id: entry.min_entry_id,
        max_entry_id: entry.max_entry_id,
    };
    warn!(
        error;
        "Skipped a corrupted WAL segment of region {}, object {} (sequence {}), entry ids {}..={}",
        entry.region_id,
        hole.path,
        object_seq,
        hole.min_entry_id,
        hole.max_entry_id
    );
    METRIC_OBJECT_STORE_WAL_SKIPPED_SEGMENTS_TOTAL.inc();
    wal_holes
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .entry(entry.region_id)
        .or_default()
        .entry(object_seq)
        .or_insert(hole);
}

/// Fails if the payload of an entry is longer than a record can store.
fn check_payload_len(
    region_id: RegionId,
    payload_len: usize,
    max_payload_len: usize,
) -> Result<()> {
    ensure!(
        payload_len <= max_payload_len,
        OversizedWalEntrySnafu {
            region_id,
            payload_len,
            max_payload_len,
        }
    );
    Ok(())
}

/// Encodes the entries of a batch, and its release records as the single
/// entry of [`RELEASE_REGION_ID`], whose id is at position 1 of the object;
/// segments are ordered by region id, so it is the last segment.
fn encode_batch(
    header: Header,
    entries: Vec<Entry>,
    releases: &BTreeMap<RegionId, EntryId>,
) -> Result<EncodedObject> {
    let release_record = (!releases.is_empty()).then(|| Record {
        region_id: RELEASE_REGION_ID,
        entry_id: entry_id(header.object_seq, 1),
        payload: encode_releases(releases),
    });
    let records = entries
        .into_iter()
        .map(|entry| Record {
            region_id: entry.region_id(),
            entry_id: entry.entry_id(),
            payload: Bytes::from(entry.into_bytes()),
        })
        .chain(release_record)
        .collect::<Vec<_>>();
    encode_object(header, &records)
}

/// What recovery rebuilt from the objects under a prefix.
#[derive(Debug)]
struct Recovered {
    catalog: ObjectCatalog,
    /// Sequence above every present object and every id the catalog holds.
    next_object_seq: u64,
    /// The object the next object extends, `None` on an empty prefix.
    tip: Option<ChainLink>,
    /// Largest epoch any present object carries, zero on an empty prefix.
    max_epoch: u64,
    /// The reclaim boundary of the tip, zero on an empty prefix.
    reclaim_boundary: u64,
    /// Present objects that are not indexed, in sequence order.
    unindexed: Vec<u64>,
    /// The entry id each region is released through, from the release
    /// records of the indexed objects, see [`read_releases`].
    released_entry_ids: HashMap<RegionId, EntryId>,
    /// Number of objects whose header and footer were read.
    recovered_objects: u64,
    /// Objects after the selected tip in (epoch, object sequence) order,
    /// grouped by epoch, including incomplete branches in the selected epoch.
    skipped_epochs: BTreeMap<u64, SkippedEpoch>,
}

/// Listed objects in one epoch after the selected recovery tip.
#[derive(Debug)]
struct SkippedEpoch {
    first_object_seq: u64,
    last_object_seq: u64,
    objects: usize,
}

/// Rebuilds the catalog from object headers and footers,
/// so recovery costs a few small reads per object however large the objects
/// are. Segments are not read, except those of release records, see
/// [`read_releases`]; a segment checksum is verified by the read that decodes
/// it. Footers are fetched for up to [`RECOVERY_CONCURRENCY`] objects
/// at a time while the listing goes on, and indexed in sequence order, so the
/// catalog checks the entry ranges of every object against its predecessors
/// like a sequential replay. Only the objects on the chain [`select_chain`]
/// picks are indexed.
async fn recover(io: &dyn WalObjectIo) -> Result<Recovered> {
    let mut fetched = fetch_footers(io, io.list_ahead(), RECOVERY_CONCURRENCY).await?;
    let releases = fetched
        .objects
        .iter_mut()
        .filter_map(|fetched| Some((fetched.object.object_seq, fetched.releases.take()?)))
        .collect();
    let mut recovered = finish_recovery(fetched)?;
    recovered.released_entry_ids = read_releases(io, &recovered.catalog, releases).await?;
    Ok(recovered)
}

/// Reads the release records of the indexed objects, which seed the
/// watermarks of their regions, from the segment of [`RELEASE_REGION_ID`] of
/// every indexed object that holds one: the bytes in `fetched` by object
/// sequence, which the reads of the footers returned, or else one range read.
/// The segments of objects that are not indexed are never decoded. A segment
/// that cannot be fetched or does not decode fails recovery, whatever
/// `on_corrupted_segment` says: skipping it would lose the watermarks it
/// seeds.
///
/// A release record needs no bookkeeping of its own. It is sealed once every
/// entry it covers was admitted, so it lies in the object holding the last
/// segment it covers or in a later one. Collection deletes, in any order,
/// only objects below the durable reclaim boundary, and recovery indexes only
/// objects at or above the boundary of the tip, which a start object carries
/// forward. So recovery indexes a release record whenever it indexes a
/// segment the record covers, and once the record is below the boundary so is
/// every segment it covers, which recovery never indexes again, whether
/// collection deleted it yet or not. A release in full also covers entries a
/// region would be assigned afterwards, so it is made only for a region that
/// writes nothing more.
async fn read_releases(
    io: &dyn WalObjectIo,
    catalog: &ObjectCatalog,
    mut fetched: HashMap<u64, Bytes>,
) -> Result<HashMap<RegionId, EntryId>> {
    let segments = catalog
        .objects_in_order()
        .filter_map(|(object_seq, footer)| {
            footer
                .iter()
                .find(|entry| entry.region_id == RELEASE_REGION_ID)
                .map(|entry| (object_seq, entry.clone(), fetched.remove(&object_seq)))
        })
        .collect::<Vec<_>>();
    let releases = futures::stream::iter(segments)
        .map(|(object_seq, entry, fetched)| async move {
            let bytes = match fetched {
                Some(bytes) => bytes,
                None => {
                    io.get_range(object_seq, entry.segment_offset, entry.segment_len)
                        .await?
                }
            };
            decode_segment(&bytes, &entry)
                .and_then(|records| decode_releases(&records[0].payload))
                .with_context(|_| InvalidWalObjectSnafu {
                    path: io.object_path(object_seq),
                })
        })
        .buffered(RECOVERY_CONCURRENCY)
        .try_collect::<Vec<_>>()
        .await?;
    let mut released_entry_ids = HashMap::new();
    for release in releases.into_iter().flatten() {
        let entry_id = released_entry_ids
            .entry(release.region_id)
            .or_insert(release.entry_id);
        *entry_id = (*entry_id).max(release.entry_id);
    }
    Ok(released_entry_ids)
}

/// Indexes the chain of the fetched objects. Objects off the chain, orphans
/// and objects below the reclaim boundary of the tip, are not indexed, but no
/// later object takes their sequences, nor the sequences of vanished objects.
/// A vanished object at or above the boundary of the tip fails recovery with
/// the error its fetch met: collection never deletes such an object.
fn finish_recovery(fetched: FetchedObjects) -> Result<Recovered> {
    let FetchedObjects { objects, vanished } = fetched;
    let recovered_objects = objects.len() as u64;
    let headers = objects
        .iter()
        .map(|fetched| (fetched.object.object_seq, &fetched.header))
        .collect::<BTreeMap<_, _>>();
    let chain = select_chain(&headers);
    // Every open writes an object that starts a chain or extends a complete
    // one, and collection removes only objects below the reclaim boundary of
    // a later object, so present objects without any complete chain mean
    // objects of the chain are gone.
    ensure!(
        headers.is_empty() || !chain.is_empty(),
        CorruptedWalObjectSnafu {
            reason: format!(
                "no object among {} present objects completes a chain",
                headers.len()
            ),
        }
    );
    let tip = chain.last().map(|object_seq| ChainLink {
        object_seq: *object_seq,
        epoch: headers[object_seq].epoch,
    });
    let max_epoch = headers
        .values()
        .map(|header| header.epoch)
        .max()
        .unwrap_or(0);
    let mut skipped_epochs = BTreeMap::<u64, SkippedEpoch>::new();
    if let Some(tip) = tip {
        for (&seq, header) in &headers {
            if header.epoch > tip.epoch || (header.epoch == tip.epoch && seq > tip.object_seq) {
                let skipped = skipped_epochs.entry(header.epoch).or_insert(SkippedEpoch {
                    first_object_seq: seq,
                    last_object_seq: seq,
                    objects: 0,
                });
                skipped.last_object_seq = seq;
                skipped.objects += 1;
            }
        }
    }
    let last_listed = headers
        .keys()
        .copied()
        .chain(vanished.iter().map(|(object_seq, _)| *object_seq))
        .max();
    let after_listed = match last_listed {
        None => 0,
        Some(last_object_seq) => last_object_seq
            .checked_add(1)
            .context(WalObjectSequenceExhaustedSnafu { last_object_seq })?,
    };
    let reclaim_boundary = tip.map_or(0, |tip| headers[&tip.object_seq].reclaim_boundary);
    ensure_vanished_below(vanished, reclaim_boundary)?;
    let chain = chain.into_iter().collect::<HashSet<_>>();

    let mut catalog = ObjectCatalog::default();
    let mut unindexed = Vec::new();
    for FetchedObject { object, footer, .. } in objects {
        if chain.contains(&object.object_seq) {
            catalog
                .insert_object(object.object_seq, footer)
                .with_context(|_| InvalidWalObjectSnafu { path: object.path })?;
        } else {
            unindexed.push(object.object_seq);
        }
    }
    let next_object_seq = catalog.next_object_seq()?.max(after_listed);
    ensure!(
        next_object_seq < OBJECT_SEQ_LIMIT,
        WalObjectSequenceExhaustedSnafu {
            last_object_seq: next_object_seq - 1,
        }
    );
    Ok(Recovered {
        catalog,
        next_object_seq,
        tip,
        max_epoch,
        reclaim_boundary,
        unindexed,
        released_entry_ids: HashMap::new(),
        recovered_objects,
        skipped_epochs,
    })
}

/// Writes the empty object that starts the epoch of this instance at
/// `object_seq`, linked to the recovered `tip` and carrying the recovered
/// `reclaim_boundary`, and returns it as the tip later objects extend,
/// together with the sequences of earlier-epoch objects it moved past. The
/// epoch is one above the sequence the create claims, so no two instances
/// share one however their opens interleave, and it is above the epoch of
/// every object recovery listed.
///
/// An object an earlier instance left at that sequence after recovery listed
/// the prefix has a lower epoch and never ends a chain, so the start object
/// moves to the next sequence and epoch. An object of an equal or later epoch
/// belongs to another writer of the prefix, and the conflict fails the open,
/// as does a create whose outcome is unknown: the next open counts the object
/// in either case. So does a create that finds the same bytes present:
/// another open that recovered the same objects writes an identical start
/// object, so this open cannot claim the epoch even if the object is its own.
async fn start_epoch(
    io: &dyn WalObjectIo,
    version: FormatVersion,
    mut object_seq: u64,
    tip: Option<ChainLink>,
    reclaim_boundary: u64,
) -> Result<(ChainLink, Vec<u64>)> {
    let mut moved_past = Vec::new();
    loop {
        ensure!(
            object_seq < OBJECT_SEQ_LIMIT,
            WalObjectSequenceExhaustedSnafu {
                last_object_seq: OBJECT_SEQ_LIMIT - 1,
            }
        );
        let epoch = object_seq + 1;
        let header = Header {
            version,
            object_seq,
            epoch,
            prev: tip,
            reclaim_boundary,
        };
        let created = io
            .put_if_absent(object_seq, encode_object(header, &[])?.bytes)
            .await;
        record_create(&created, None);
        match created {
            Ok(PutResult::Created) => return Ok((ChainLink { object_seq, epoch }, moved_past)),
            Ok(PutResult::AlreadyPresent) => {
                return UnconfirmedWalEpochStartSnafu {
                    path: io.object_path(object_seq),
                    epoch,
                }
                .fail();
            }
            Err(error @ Error::WalObjectConflict { .. }) => {
                if epoch_of(io, object_seq).await? >= epoch {
                    return Err(error);
                }
                moved_past.push(object_seq);
                object_seq += 1;
            }
            Err(error) => return Err(error),
        }
    }
}

async fn epoch_of(io: &dyn WalObjectIo, object_seq: u64) -> Result<u64> {
    let head = io.get_range(object_seq, 0, HEADER_LEN as u64).await?;
    let header = decode_header(&head).with_context(|_| InvalidWalObjectSnafu {
        path: io.object_path(object_seq),
    })?;
    Ok(header.epoch)
}

/// Resolves a create of this store's `epoch` that met a different object:
/// an object of an earlier epoch can never be on the chain, so the create
/// fails like a transient error; an object of the same or a later epoch
/// belongs to another writer and `conflict` is returned.
async fn stale_conflict(
    io: &dyn WalObjectIo,
    object_seq: u64,
    epoch: u64,
    conflict: Error,
) -> Result<PutResult> {
    let existing_epoch = epoch_of(io, object_seq).await?;
    if existing_epoch >= epoch {
        return Err(conflict);
    }
    StaleWalObjectSnafu {
        path: io.object_path(object_seq),
        existing_epoch,
        epoch,
    }
    .fail()
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicUsize;

    use common_error::ext::{ErrorExt, RetryHint};
    use common_error::status_code::StatusCode;
    use common_wal::config::object_store::{DEFAULT_MAX_IN_FLIGHT_CREATES, MIN_FLUSH_INTERVAL};
    use futures::stream::BoxStream;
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
    const MAX_IN_FLIGHT_DELETES: usize = DEFAULT_LIMITS.deletes;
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

    #[tokio::test]
    async fn test_node_lease_permission_metric_lifecycle() {
        let _serialized = SERIALIZED.lock().await;
        wait_until(|| LIVE_ACTORS.load(Ordering::SeqCst) == 0).await;
        let unavailable = || METRIC_OBJECT_STORE_WAL_IO_PERMISSION_UNAVAILABLE.get();
        assert_eq!(0, unavailable());
        let config = config(MIN_FLUSH_INTERVAL, u64::MAX);
        for config in [config.clone(), enqueued(config)] {
            for stop in [false, true] {
                let store = open(memory_store(), &config).await;
                assert_eq!(0, unavailable());
                // The first heartbeat has not granted permission yet. This
                // counts an idle store too, without calling the lease expired.
                let permit = Arc::new(TestIoPermit::default());
                store.set_io_permit(permit.clone()).unwrap();
                wait_until(|| unavailable() == 1).await;
                for _ in 0..3 {
                    assert!(store.seal_open_batch().await.is_err());
                    assert_eq!(1, unavailable());
                }
                permit.0.store(true, Ordering::Release);
                wait_until(|| unavailable() == 0).await;
                // Expiry after a renewal has the same permission contract.
                permit.0.store(false, Ordering::Release);
                wait_until(|| unavailable() == 1).await;
                if stop {
                    store.stop().await.unwrap();
                }
                drop(store);
                wait_until(|| LIVE_ACTORS.load(Ordering::SeqCst) == 0).await;
                assert_eq!(0, unavailable());
            }
        }
    }

    #[tokio::test]
    async fn test_node_lease_retains_enqueued_entries_until_renewed() {
        let _serialized = SERIALIZED.lock().await;
        let store = open(memory_store(), &enqueued(manual())).await;
        let permit = Arc::new(TestIoPermit::default());
        store.set_io_permit(permit.clone()).unwrap();
        let admitted = append(&store, region(1), "retained").await.unwrap();
        assert_eq!(id(1, 1), admitted.last_entry_ids[&region(1)]);
        assert!(matches!(
            store.seal_open_batch().await,
            Err(Error::ObjectStoreWalLeaseExpired { .. })
        ));
        assert_eq!(vec![0], object_seqs(store.io.as_ref()).await);
        assert_eq!(0, latest(&store, region(1)));
        permit.0.store(true, Ordering::Release);
        store.seal_open_batch().await.unwrap();
        assert_eq!(id(1, 1), latest(&store, region(1)));
        assert_eq!(
            expected_entries(region(1), &[(id(1, 1), "retained")]),
            read_entries(&store, region(1), 0).await
        );
        store.stop().await.unwrap();
    }

    #[tokio::test]
    async fn test_node_lease_rejects_durable_batch_without_reusing_ids() {
        let _serialized = SERIALIZED.lock().await;
        let store = open(memory_store(), &manual()).await;
        let permit = Arc::new(TestIoPermit::default());
        store.set_io_permit(permit.clone()).unwrap();
        let first = spawn_append_batch(&store, vec![entry(&store, region(1), "expired")]);
        store.wait_for_admitted_appends(1).await.unwrap();
        assert!(store.seal_open_batch().await.is_err());
        let error = timeout(WAIT, first).await.unwrap().unwrap().unwrap_err();
        assert_eq!(RetryHint::RetryAfterRouteRefresh, error.retry_hint());
        assert_eq!(vec![0], object_seqs(store.io.as_ref()).await);
        permit.0.store(true, Ordering::Release);
        let next = spawn_append_batch(&store, vec![entry(&store, region(1), "new")]);
        store.wait_for_admitted_appends(2).await.unwrap();
        store.seal_open_batch().await.unwrap();
        assert_eq!(
            id(2, 1),
            next.await.unwrap().unwrap().last_entry_ids[&region(1)]
        );
        store.stop().await.unwrap();
    }

    #[tokio::test]
    async fn test_node_lease_empty_stop_and_single_permit_installation() {
        let _serialized = SERIALIZED.lock().await;
        for config in [manual(), enqueued(manual())] {
            let store = open(memory_store(), &config).await;
            store
                .set_io_permit(Arc::new(TestIoPermit::default()))
                .unwrap();
            let error = store
                .set_io_permit(Arc::new(TestIoPermit(AtomicBool::new(true))))
                .unwrap_err();
            assert!(matches!(error, Error::WalIoPermitAlreadyInstalled { .. }));
            let error = store.seal_open_batch().await.unwrap_err();
            assert_eq!(StatusCode::RegionNotReady, error.status_code());
            assert_eq!(RetryHint::RetryAfterRouteRefresh, error.retry_hint());
            store.stop().await.unwrap();
        }
    }

    #[tokio::test]
    async fn test_node_lease_denied_create_preserves_attempt_count() {
        let _serialized = SERIALIZED.lock().await;
        for previous_attempts in [0, 2] {
            let store = open(memory_store(), &enqueued(eager())).await;
            let permit = Arc::new(TestIoPermit(AtomicBool::new(true)));
            store.set_io_permit(permit.clone()).unwrap();
            store.hold_creates();
            append(&store, region(1), "queued").await.unwrap();
            timeout(WAIT, store.wait_for_parked_creates(1))
                .await
                .unwrap()
                .unwrap();
            inspect_actor(&store, move |actor| {
                // Model earlier issued attempts, then the current queued attempt.
                actor.sealed[0].attempts = previous_attempts + 1;
            })
            .await;
            permit.0.store(false, Ordering::Release);
            store.release_creates();
            timeout(WAIT, async {
                loop {
                    let pending = inspect_actor(&store, move |actor| {
                        let batch = &actor.sealed[0];
                        if batch.is_pending() {
                            assert_eq!(previous_attempts, batch.attempts);
                            assert!(matches!(
                                batch.state,
                                CreateState::Pending(PendingObject::Encoded(_))
                            ));
                            true
                        } else {
                            false
                        }
                    })
                    .await;
                    if pending {
                        break;
                    }
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
            assert_eq!(vec![0], object_seqs(store.io.as_ref()).await);
            permit.0.store(true, Ordering::Release);
            inspect_actor(&store, |actor| actor.start_creates()).await;
            store
                .wait_durable(&provider(region(1)), id(1, 1))
                .await
                .unwrap();
            store.stop().await.unwrap();
        }
    }

    #[tokio::test]
    async fn test_node_lease_rechecks_before_polling_delete() {
        let _serialized = SERIALIZED.lock().await;
        let store = open(memory_store(), &enqueued(manual())).await;
        let permit = Arc::new(TestIoPermit(AtomicBool::new(true)));
        store.set_io_permit(permit.clone()).unwrap();
        let pending_permit = permit.clone();
        inspect_actor(&store, move |actor| {
            // Queue collection of the empty start object, then expire the
            // permit before returning control to the actor's select loop.
            actor.durable_reclaim_boundary = 1;
            actor.start_deletes();
            assert_eq!(1, actor.deletes.len());
            pending_permit.0.store(false, Ordering::Release);
        })
        .await;
        timeout(WAIT, async {
            while !inspect_actor(&store, |actor| actor.deletes.is_empty()).await {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(vec![0], object_seqs(store.io.as_ref()).await);
        inspect_actor(&store, |actor| {
            assert!(actor.io_blocked);
            actor.durable_reclaim_boundary = 0;
        })
        .await;
        permit.0.store(true, Ordering::Release);
        store.stop().await.unwrap();
    }

    #[tokio::test]
    async fn test_node_lease_stopped_probe_does_not_mark_io_blocked() {
        let _serialized = SERIALIZED.lock().await;
        let store = open(memory_store(), &enqueued(manual())).await;
        store
            .set_io_permit(Arc::new(TestIoPermit::default()))
            .unwrap();
        inspect_actor(&store, |actor| {
            actor.enter_failing(ObjectStoreWalStoppedSnafu.build());
            actor.stopped.store(true, Ordering::Release);
            actor.probe();
            assert!(!actor.io_blocked);
            actor.stopped.store(false, Ordering::Release);
            actor.leave_failing("test finished");
        })
        .await;
        store.stop().await.unwrap();
    }

    #[tokio::test]
    async fn test_node_lease_stop_drops_unpersisted_backlog() {
        let _serialized = SERIALIZED.lock().await;
        let object_store = memory_store();
        let store = open(object_store.clone(), &enqueued(manual())).await;
        append(&store, region(1), "queued").await.unwrap();
        store
            .set_io_permit(Arc::new(TestIoPermit::default()))
            .unwrap();
        assert!(timeout(WAIT, store.stop()).await.unwrap().is_err());
        assert_eq!(vec![0], object_seqs(store.io.as_ref()).await);
        let reopened = open(object_store, &eager()).await;
        assert!(read_entries(&reopened, region(1), 0).await.is_empty());
        reopened.stop().await.unwrap();
    }

    #[tokio::test]
    async fn test_node_lease_keeps_release_for_renewal() {
        let _serialized = SERIALIZED.lock().await;
        let store = open(memory_store(), &manual()).await;
        let permit = Arc::new(TestIoPermit::default());
        store.set_io_permit(permit.clone()).unwrap();
        let error = store
            .release_region(&provider(region(1)), region(1))
            .await
            .unwrap_err();
        assert!(matches!(error, Error::ObjectStoreWalLeaseExpired { .. }));
        // Repeated expiry checks must not accumulate storage retry backoff:
        // renewal can seal the retained record immediately.
        for _ in 0..8 {
            assert!(matches!(
                store.seal_open_batch().await,
                Err(Error::ObjectStoreWalLeaseExpired { .. })
            ));
        }
        assert_eq!(vec![0], object_seqs(store.io.as_ref()).await);
        permit.0.store(true, Ordering::Release);
        store.seal_open_batch().await.unwrap();
        assert_eq!(
            vec![release(region(1), 0)],
            releases_of(store.io.as_ref(), 1).await
        );
        store.stop().await.unwrap();
    }

    #[tokio::test]
    async fn test_node_lease_discards_late_durable_upload() {
        let _serialized = SERIALIZED.lock().await;
        let (store, io, mut parked) = open_parking_creates(memory_store(), &eager()).await;
        let permit = Arc::new(TestIoPermit(AtomicBool::new(true)));
        store.set_io_permit(permit.clone()).unwrap();
        let first = spawn_append_batch(&store, vec![entry(&store, region(1), "late")]);
        let (seq, release) = next_parked_operation(&mut parked).await;
        assert_eq!(1, seq);
        permit.0.store(false, Ordering::Release);
        assert!(store.seal_open_batch().await.is_err());
        assert!(
            first
                .await
                .unwrap()
                .unwrap_err()
                .retry_hint()
                .is_retryable()
        );
        // The issued create is allowed to finish, even after renewal. Its batch
        // was already failed and must not become part of the live chain.
        permit.0.store(true, Ordering::Release);
        release.send(true).unwrap();
        io.creates_parked.store(false, Ordering::SeqCst);
        let next = append(&store, region(1), "current").await.unwrap();
        assert_eq!(id(2, 1), next.last_entry_ids[&region(1)]);
        assert_eq!(
            expected_entries(region(1), &[(id(2, 1), "current")]),
            read_entries(&store, region(1), 0).await
        );
        store.stop().await.unwrap();
    }

    #[tokio::test]
    async fn test_node_lease_rejects_backpressure_without_waiting() {
        let _serialized = SERIALIZED.lock().await;
        let config = ObjectStoreWalConfig {
            max_unpersisted_bytes: ReadableSize(1),
            ..enqueued(manual())
        };
        let store = open(memory_store(), &config).await;
        store
            .set_io_permit(Arc::new(TestIoPermit::default()))
            .unwrap();
        append(&store, region(1), "queued").await.unwrap();
        let error = timeout(WAIT, append(&store, region(1), "blocked"))
            .await
            .unwrap()
            .unwrap_err();
        assert!(matches!(error, Error::ObjectStoreWalLeaseExpired { .. }));
        assert_eq!(vec![0], object_seqs(store.io.as_ref()).await);
        assert!(store.stop().await.is_err());
    }

    #[tokio::test]
    async fn test_node_lease_expires_during_stop_without_waiting_for_upload() {
        let _serialized = SERIALIZED.lock().await;
        let config = enqueued(config(MIN_FLUSH_INTERVAL, 1));
        let (store, _, mut parked) = open_parking_creates(memory_store(), &config).await;
        let permit = Arc::new(TestIoPermit(AtomicBool::new(true)));
        store.set_io_permit(permit.clone()).unwrap();
        append(&store, region(1), "queued").await.unwrap();
        let (_, release) = next_parked_operation(&mut parked).await;
        let stop = {
            let store = store.clone();
            tokio::spawn(async move { store.stop().await })
        };
        wait_until(|| store.stopped.load(Ordering::Acquire)).await;
        permit.0.store(false, Ordering::Release);
        assert!(timeout(WAIT, stop).await.unwrap().unwrap().is_err());
        assert!(release.is_closed());
    }

    #[tokio::test]
    async fn test_node_lease_defers_collection_and_stop_waits_for_issued_delete() {
        let _serialized = SERIALIZED.lock().await;
        let config = enqueued(config(MIN_FLUSH_INTERVAL, 1));
        let (store, io, mut parked) = open_parking_creates(memory_store(), &config).await;
        let permit = Arc::new(TestIoPermit(AtomicBool::new(true)));
        store.set_io_permit(permit.clone()).unwrap();
        io.deletes_parked.store(true, Ordering::SeqCst);
        append(&store, region(1), "first").await.unwrap();
        let (seq, release) = next_parked_operation(&mut parked).await;
        assert_eq!(1, seq);
        permit.0.store(false, Ordering::Release);
        release.send(true).unwrap();
        // An issued enqueued create may finish, but its advanced reclaim
        // boundary must not issue a delete under the expired lease.
        wait_until(|| latest(&store, region(1)) == id(1, 1)).await;
        assert_nothing_parks(&mut parked).await;
        assert_eq!(vec![0, 1], object_seqs(io.as_ref()).await);
        permit.0.store(true, Ordering::Release);
        let (seq, release) = next_parked_operation(&mut parked).await;
        assert_eq!(0, seq);
        permit.0.store(false, Ordering::Release);
        let stop = {
            let store = store.clone();
            tokio::spawn(async move { store.stop().await })
        };
        wait_until(|| store.stopped.load(Ordering::Acquire)).await;
        assert!(!stop.is_finished());
        release.send(true).unwrap();
        // All entries were indexed: expiry alone is not a shutdown failure.
        timeout(WAIT, stop).await.unwrap().unwrap().unwrap();
        assert_eq!(vec![1], object_seqs(io.as_ref()).await);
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

        async fn read(
            &self,
            _range: mock::BytesRange,
        ) -> mock::Result<(mock::RpRead, mock::Buffer)> {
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

    #[tokio::test]
    async fn test_store_rejects_invalid_config() {
        let _serialized = SERIALIZED.lock().await;
        for (config, expected_reason) in [
            (
                config(Duration::from_millis(9), 1),
                r#"flush_interval = "9ms": must be at least 10ms"#,
            ),
            (
                early_sealing(Duration::from_secs(1), Duration::from_secs(2), true),
                r#"durable_batch_wait = "2s": must be greater than 0 and at most flush_interval (1s)"#,
            ),
            (
                config(Duration::from_secs(1), 0),
                r#"max_batch_bytes = "0B": must be greater than 0"#,
            ),
            (
                ObjectStoreWalConfig {
                    prefix: "/absolute".to_string(),
                    ..config(Duration::from_secs(1), 1)
                },
                r#"object prefix "/absolute/datanodes/1/epochs/2" is empty or absolute"#,
            ),
            (
                ObjectStoreWalConfig {
                    max_unpersisted_bytes: ReadableSize(0),
                    ..config(Duration::from_secs(1), 1)
                },
                r#"max_unpersisted_bytes = "0B": must be greater than 0"#,
            ),
            (
                ObjectStoreWalConfig {
                    max_unpersisted_age: Duration::ZERO,
                    ..config(Duration::from_secs(1), 1)
                },
                r#"max_unpersisted_age = "0ns": must be greater than 0"#,
            ),
        ] {
            let error = ObjectStoreLogStore::try_new(memory_store(), &config, 1, 2)
                .await
                .err()
                .unwrap();
            let Error::InvalidWalObjectStore { reason, .. } = &error else {
                panic!("unexpected error for {config:?}: {error:?}");
            };
            assert_eq!(reason, expected_reason);
        }
    }

    #[tokio::test]
    async fn test_resolve_object_store_provider() {
        let _guard = SERIALIZED.lock().await;
        let storage = memory_store();
        let config = eager();
        let region_id = RegionId::new(1, 1);
        for node_id in [1, 2] {
            let store = ObjectStoreLogStore::try_new(storage.clone(), &config, node_id, 0)
                .await
                .unwrap();
            let expected =
                Provider::object_store_provider(region_id, config.node_prefix(node_id, 0));
            let metadata_provider =
                Provider::object_store_provider(region_id, config.prefix.clone());
            assert!(matches!(
                store.latest_entry_id(&metadata_provider),
                Err(Error::MismatchedWalPrefix { .. })
            ));
            let resolved = store.resolve_provider(metadata_provider).unwrap();
            assert_eq!(resolved, expected);
            assert_eq!(store.latest_entry_id(&resolved).unwrap(), 0);
            assert_eq!(store.resolve_provider(expected.clone()).unwrap(), expected);
            for prefix in ["other/wal".to_string(), config.node_prefix(3, 0)] {
                assert!(matches!(
                    store.resolve_provider(Provider::object_store_provider(region_id, prefix)),
                    Err(Error::MismatchedWalPrefix { .. })
                ));
            }
            assert_eq!(
                store.resolve_provider(Provider::noop_provider()).unwrap(),
                Provider::noop_provider()
            );
            store.stop().await.unwrap();
        }
    }

    #[tokio::test]
    async fn test_store_recovers_only_its_node_and_generation() {
        let _serialized = SERIALIZED.lock().await;
        let object_store = memory_store();
        let config = ObjectStoreWalConfig::default();
        let identities = [(1, 2), (3, 2), (1, 4)];
        for (index, (node_id, generation)) in identities.iter().enumerate() {
            let io = ObjectStoreIo::new(
                object_store.clone(),
                config.node_prefix(*node_id, *generation),
            )
            .unwrap();
            put_fixture(
                &io,
                0,
                &[Record {
                    region_id: region(1),
                    entry_id: index as u64 + 1,
                    payload: Bytes::from_static(b"entry"),
                }],
            )
            .await;
        }
        // A root-level object must not be part of any node's recovery.
        let root_io = ObjectStoreIo::new(object_store.clone(), &config.prefix).unwrap();
        root_io
            .put_if_absent(0, Bytes::from_static(b"invalid"))
            .await
            .unwrap();
        for (index, (node_id, generation)) in identities.iter().enumerate() {
            let store =
                ObjectStoreLogStore::try_new(object_store.clone(), &config, *node_id, *generation)
                    .await
                    .unwrap();
            for (other_index, (other_node, other_generation)) in identities.iter().enumerate() {
                let provider = Provider::object_store_provider(
                    region(1),
                    config.node_prefix(*other_node, *other_generation),
                );
                if index == other_index {
                    assert_eq!(store.latest_entry_id(&provider).unwrap(), index as u64 + 1);
                } else {
                    assert!(matches!(
                        store.latest_entry_id(&provider),
                        Err(Error::MismatchedWalPrefix { .. })
                    ));
                }
            }
            let root_provider = Provider::object_store_provider(region(1), config.prefix.clone());
            assert!(matches!(
                store.latest_entry_id(&root_provider),
                Err(Error::MismatchedWalPrefix { .. })
            ));
            store.stop().await.unwrap();
        }
    }

    /// A writer that stores the object whether it exists or not, as an object
    /// store that ignores the condition of a create does.
    struct OverwritingWriter {
        store: ObjectStore,
        path: String,
        content: Vec<u8>,
    }

    impl oio::Write for OverwritingWriter {
        async fn write(&mut self, buffer: mock::Buffer) -> mock::Result<()> {
            self.content.extend_from_slice(&buffer.to_bytes());
            Ok(())
        }

        async fn close(&mut self) -> mock::Result<mock::Metadata> {
            let content = std::mem::take(&mut self.content);
            self.store.write(&self.path, content).await
        }

        async fn abort(&mut self) -> mock::Result<()> {
            Ok(())
        }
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

    #[tokio::test]
    async fn test_store_open_deletes_its_conditional_create_probe() {
        let _serialized = SERIALIZED.lock().await;
        let object_store = memory_store();
        let store = open(object_store.clone(), &eager()).await;
        store.stop().await.unwrap();

        assert_eq!(
            vec![object_path(&object_store, 0)],
            keys(&object_store).await
        );
    }

    #[tokio::test]
    async fn test_store_open_refuses_an_object_store_that_ignores_conditional_create() {
        let _serialized = SERIALIZED.lock().await;
        let object_store = memory_store();
        let target = object_store.clone();
        let ignoring = object_store.clone().layer(
            MockLayerBuilder::default()
                .writer_factory(Arc::new(move |path, _, _| {
                    Box::new(OverwritingWriter {
                        store: target.clone(),
                        path: path.to_string(),
                        content: Vec::new(),
                    })
                }))
                .build()
                .unwrap(),
        );

        let error = ObjectStoreLogStore::try_new(ignoring, &eager(), 1, 2)
            .await
            .unwrap_err();
        assert!(
            matches!(&error, Error::InvalidWalObjectStore { reason, .. }
                if reason.contains("overwrote the existing object")),
            "unexpected error: {error:?}"
        );
        // The open stops before it writes a start object, and deletes the
        // probe.
        assert!(keys(&object_store).await.is_empty());
    }

    #[tokio::test]
    async fn test_store_open_accepts_a_retried_first_probe_create() {
        let _serialized = SERIALIZED.lock().await;
        let object_store = memory_store();
        let lose_next = Arc::new(AtomicBool::new(true));
        let losing = lose_next.clone();
        let retrying = object_store.clone().layer(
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

        // The first write of the open is the first create of the probe.
        let store = open(retrying, &eager()).await;
        assert!(!lose_next.load(Ordering::SeqCst));
        store.stop().await.unwrap();
        assert_eq!(
            vec![object_path(&object_store, 0)],
            keys(&object_store).await
        );
    }

    #[tokio::test]
    async fn test_store_recovery_ignores_a_probe_left_behind() {
        let _serialized = SERIALIZED.lock().await;
        let object_store = memory_store();
        // OpenDAL's unit deleter refuses every delete, so the probe stays.
        let undeletable = object_store.clone().layer(
            MockLayerBuilder::default()
                .deleter_factory(Arc::new(|_| Box::new(())))
                .build()
                .unwrap(),
        );
        open(undeletable, &eager()).await.stop().await.unwrap();
        let probe_prefix = format!("{PREFIX}/probes/");
        let probes = keys(&object_store)
            .await
            .into_iter()
            .filter(|key| key.starts_with(&probe_prefix))
            .collect::<Vec<_>>();
        assert_eq!(1, probes.len(), "{probes:?}");

        // The next open recovers the start object of the first one only.
        let store = open(object_store.clone(), &eager()).await;
        let io = ObjectStoreIo::new(object_store, PREFIX).unwrap();
        assert_eq!(vec![0, 1], object_seqs(&io).await);
        store.stop().await.unwrap();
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

    /// Copies every object under the prefix of `from` to the same key in `to`.
    async fn copy_objects(from: &ObjectStore, to: &ObjectStore) {
        let io = ObjectStoreIo::new(from.clone(), PREFIX).unwrap();
        for object in io.list().await.unwrap() {
            let bytes = from.read(&object.path).await.unwrap().to_vec();
            to.write(&object.path, bytes).await.unwrap();
        }
    }

    #[tokio::test]
    async fn test_store_history_is_missing_from_a_prefix_found_empty() {
        let _serialized = SERIALIZED.lock().await;
        let config = ObjectStoreWalConfig {
            storage_provider: "wal-store".to_string(),
            ..eager()
        };
        let object_store = memory_store();
        let store = open(object_store.clone(), &config).await;

        // A region written since the store opened holds its history through
        // its entries, not past them.
        let written = append(&store, region(2), "a").await.unwrap().last_entry_ids[&region(2)];
        assert_eq!(None, missing_history(&store, region(2), 0).await);
        assert_eq!(None, missing_history(&store, region(2), written).await);
        assert!(
            missing_history(&store, region(2), written + 1)
                .await
                .is_some()
        );

        // No other region has a history under a prefix that held no object,
        // not even one that never flushed. The store admitted an append, so
        // it keeps its objects.
        for entry_id in [0, id(0, 1), id(7, 1)] {
            let message = missing_history(&store, region(1), entry_id).await.unwrap();
            for expected in [
                &region(1).to_string(),
                PREFIX,
                // A memory store names itself by its address as its bucket.
                "storage provider \"wal-store\" (memory, bucket ",
                "root \"/\")",
                "the prefix held no object when the prefix was listed",
                "copy every object under the prefix",
                "`[wal].accept_missing_history = true`",
            ] {
                assert!(message.contains(expected), "{message}");
            }
        }
        assert_eq!(vec![1], object_seqs(store.io.as_ref()).await);

        // A region created on the store has its history here without any
        // entry.
        store.start_region_history(&provider(region(3))).unwrap();
        assert_eq!(None, missing_history(&store, region(3), 0).await);

        // The provider must select the store's prefix.
        let foreign = Provider::object_store_provider(region(1), "wal/datanodes/9/epochs/2".into());
        assert!(matches!(
            store.check_region_history(&foreign, 0).await.unwrap_err(),
            Error::MismatchedWalPrefix { .. }
        ));
        store.stop().await.unwrap();
    }

    #[tokio::test]
    async fn test_store_withdraws_its_start_object_when_it_refuses_a_region() {
        let _serialized = SERIALIZED.lock().await;
        let object_store = memory_store();

        // Every open of the prefix refuses the region, since each refusal
        // deletes the start object the open wrote and the next open finds
        // the prefix empty again.
        for _ in 0..2 {
            let store = open(object_store.clone(), &eager()).await;
            assert_eq!(vec![0], object_seqs(store.io.as_ref()).await);
            let indexed_objects = METRIC_OBJECT_STORE_WAL_INDEXED_OBJECTS.get();
            let indexed_bytes = METRIC_OBJECT_STORE_WAL_INDEXED_BYTES.get();
            assert!(missing_history(&store, region(1), 0).await.is_some());
            assert!(object_seqs(store.io.as_ref()).await.is_empty());
            // The catalog and the indexed gauges no longer hold the object.
            assert!(!store.catalog.read().unwrap().contains_object(0));
            assert_eq!(
                (indexed_objects - 1, indexed_bytes - object_len(&[]) as i64),
                (
                    METRIC_OBJECT_STORE_WAL_INDEXED_OBJECTS.get(),
                    METRIC_OBJECT_STORE_WAL_INDEXED_BYTES.get()
                )
            );

            // The store accepts nothing more, and refuses again without a
            // second delete.
            assert!(store.append_budget.is_closed());
            assert!(missing_history(&store, region(2), 0).await.is_some());
            let entry = Entry::Naive(NaiveEntry {
                provider: provider(region(2)),
                region_id: region(2),
                entry_id: 0,
                data: b"a".to_vec(),
            });
            for error in [
                store.append_batch(vec![entry]).await.unwrap_err(),
                store
                    .start_region_history(&provider(region(3)))
                    .unwrap_err(),
            ] {
                assert!(
                    matches!(unwrap_shared(&error), Error::WalStartWithdrawn { .. }),
                    "{error:?}"
                );
            }
            store.stop().await.unwrap();
        }

        // A store whose region history started keeps its start object.
        let store = open(object_store.clone(), &eager()).await;
        store.start_region_history(&provider(region(3))).unwrap();
        assert!(missing_history(&store, region(1), 0).await.is_some());
        assert_eq!(vec![0], object_seqs(store.io.as_ref()).await);
        assert_eq!(None, missing_history(&store, region(3), 0).await);
        store.stop().await.unwrap();
    }

    #[tokio::test]
    async fn test_store_withdrawal_outlives_its_caller_and_holds_up_stop() {
        let _serialized = SERIALIZED.lock().await;
        let object_store = memory_store();
        let (io, mut parked) = ParkedIo::parking_creates(object_store.clone());
        let store = open_over(io.clone(), &eager()).await;
        io.deletes_parked.store(true, Ordering::SeqCst);

        // The refusal that withdraws the start object is cancelled once the
        // actor started its delete.
        let first = {
            let store = store.clone();
            tokio::spawn(async move { store.check_region_history(&provider(region(1)), 0).await })
        };
        let (object_seq, release) = next_parked_operation(&mut parked).await;
        assert_eq!(0, object_seq);
        first.abort();

        // A later withdrawal request and stop reach the actor, and a
        // durability wait queued behind them is answered, so the actor
        // handled both; neither is answered while the delete is in flight.
        let (withdrawn_tx, mut withdrawn) = oneshot::channel();
        store
            .command_tx
            .send(Command::Withdraw {
                response: withdrawn_tx,
            })
            .await
            .unwrap();
        store.begin_stop();
        let (stopped_tx, mut stopped) = oneshot::channel();
        store
            .command_tx
            .send(Command::Stop {
                response: stopped_tx,
            })
            .await
            .unwrap();
        let (answered_tx, answered) = oneshot::channel();
        store
            .command_tx
            .send(Command::WaitDurable {
                region_id: region(1),
                entry_id: 1,
                response: answered_tx,
            })
            .await
            .unwrap();
        timeout(WAIT, answered).await.unwrap().unwrap().unwrap_err();
        assert!(withdrawn.try_recv().is_err());
        assert!(stopped.try_recv().is_err());

        release.send(true).unwrap();
        timeout(WAIT, withdrawn).await.unwrap().unwrap();
        timeout(WAIT, stopped).await.unwrap().unwrap().unwrap();
        assert!(object_seqs(io.as_ref()).await.is_empty());
        assert!(missing_history(&store, region(2), 0).await.is_some());

        // The next open finds the prefix empty and refuses the region again.
        let store = open(object_store, &eager()).await;
        assert!(missing_history(&store, region(1), 0).await.is_some());
        store.stop().await.unwrap();
    }

    #[tokio::test]
    async fn test_store_withdrawal_keeps_the_chain_of_a_successor() {
        let _serialized = SERIALIZED.lock().await;
        let object_store = memory_store();
        let (io, mut parked) = ParkedIo::parking_creates(object_store.clone());
        let store = open_over(io.clone(), &eager()).await;
        io.deletes_parked.store(true, Ordering::SeqCst);

        // While the withdrawal of start object 0 waits on its delete, a
        // successor opens the prefix, links its start object 1 to object 0
        // and stops before any append.
        let refused = {
            let store = store.clone();
            tokio::spawn(async move { store.check_region_history(&provider(region(1)), 0).await })
        };
        let (object_seq, release) = next_parked_operation(&mut parked).await;
        assert_eq!(0, object_seq);
        let successor = open(object_store.clone(), &eager()).await;
        assert_eq!(vec![0, 1], object_seqs(successor.io.as_ref()).await);
        successor.stop().await.unwrap();
        release.send(true).unwrap();
        timeout(WAIT, refused).await.unwrap().unwrap().unwrap_err();
        store.stop().await.unwrap();

        // Object 1 reclaims the deleted object 0, so its chain is complete.
        let store = open(object_store, &eager()).await;
        assert_eq!(vec![1, 2], object_seqs(store.io.as_ref()).await);
        store.stop().await.unwrap();
    }

    #[tokio::test]
    async fn test_store_keeps_indexing_a_start_object_whose_withdrawal_failed() {
        let _serialized = SERIALIZED.lock().await;
        let (io, mut parked) = ParkedIo::parking_creates(memory_store());
        let store = open_over(io.clone(), &eager()).await;
        io.deletes_parked.store(true, Ordering::SeqCst);
        let indexed_objects = METRIC_OBJECT_STORE_WAL_INDEXED_OBJECTS.get();
        let indexed_bytes = METRIC_OBJECT_STORE_WAL_INDEXED_BYTES.get();

        let refused = {
            let store = store.clone();
            tokio::spawn(async move { store.check_region_history(&provider(region(1)), 0).await })
        };
        let (object_seq, release) = next_parked_operation(&mut parked).await;
        assert_eq!(0, object_seq);
        release.send(false).unwrap();
        assert!(matches!(
            timeout(WAIT, refused).await.unwrap().unwrap().unwrap_err(),
            Error::MissingWalHistory { .. }
        ));

        // The object is still there, so the catalog and the indexed gauges
        // keep it.
        assert_eq!(vec![0], object_seqs(io.as_ref()).await);
        assert!(store.catalog.read().unwrap().contains_object(0));
        assert_eq!(
            (indexed_objects, indexed_bytes),
            (
                METRIC_OBJECT_STORE_WAL_INDEXED_OBJECTS.get(),
                METRIC_OBJECT_STORE_WAL_INDEXED_BYTES.get()
            )
        );
        store.stop().await.unwrap();
    }

    #[tokio::test]
    async fn test_store_history_is_missing_above_the_newest_object_holding_entries() {
        let _serialized = SERIALIZED.lock().await;
        let object_store = memory_store();
        // The start object 0, then objects 1 and 2 of region 1.
        let store = open(object_store.clone(), &eager()).await;
        append(&store, region(1), "a").await.unwrap();
        append(&store, region(1), "b").await.unwrap();
        store.stop().await.unwrap();

        // Every restart writes one more start object, but the newest object
        // holding entries stays object 2, so a refused open does not let
        // the next one pass a watermark of object 3.
        for start_object in [3, 4] {
            let store = open(object_store.clone(), &eager()).await;
            assert!(
                store.storage.starts_with("the default storage (memory, ")
                    && store.storage.ends_with("root \"/\")"),
                "{}",
                store.storage
            );
            for region_id in [region(1), region(2)] {
                for entry_id in [0, id(1, 1), id(2, 1), id(2, POSITION_LIMIT - 1)] {
                    assert_eq!(None, missing_history(&store, region_id, entry_id).await);
                }
                for entry_id in [id(3, 1), id(9, 1)] {
                    let message = missing_history(&store, region_id, entry_id).await.unwrap();
                    let reason = format!(
                        "its watermark, entry {entry_id}, names object {}, but the prefix held entries only in objects below 3 when the prefix was listed",
                        entry_id >> 20
                    );
                    assert!(message.contains(&reason), "{message}");
                }
            }
            assert_eq!(
                Some(&start_object),
                object_seqs(store.io.as_ref()).await.last()
            );
            store.stop().await.unwrap();
        }

        // An entry written since then lies above the objects found, and the
        // catalog holds it.
        let store = open(object_store, &eager()).await;
        let written = append(&store, region(2), "c").await.unwrap().last_entry_ids[&region(2)];
        assert_eq!(id(6, 1), written);
        assert_eq!(None, missing_history(&store, region(2), written).await);
        assert!(missing_history(&store, region(1), written).await.is_some());
        store.stop().await.unwrap();

        // A prefix that holds only start objects holds no entry.
        let object_store = memory_store();
        open(object_store.clone(), &eager())
            .await
            .stop()
            .await
            .unwrap();
        let store = open(object_store, &eager()).await;
        assert_eq!(None, missing_history(&store, region(1), 0).await);
        let message = missing_history(&store, region(1), id(0, 1)).await.unwrap();
        assert!(
            message.contains(
                "names object 0, but the prefix held no entry when the prefix was listed"
            ),
            "{message}"
        );
        store.stop().await.unwrap();
    }

    #[tokio::test]
    async fn test_store_history_survives_collection_down_to_the_newest_object() {
        let _serialized = SERIALIZED.lock().await;
        let object_store = memory_store();
        let store = open(object_store.clone(), &eager()).await;
        // Region 1 flushes object 1; object 2 of region 2 carries the boundary
        // past it, so only object 2 is left once region 2 flushes it too.
        let flushed_1 = append(&store, region(1), "a").await.unwrap().last_entry_ids[&region(1)];
        store
            .obsolete(&provider(region(1)), region(1), flushed_1)
            .await
            .unwrap();
        let flushed_2 = append(&store, region(2), "b").await.unwrap().last_entry_ids[&region(2)];
        store
            .obsolete(&provider(region(2)), region(2), flushed_2)
            .await
            .unwrap();
        assert_eq!(vec![2], collected_object_seqs(&store).await);
        store.stop().await.unwrap();

        // The object region 1 flushed is gone, but the newest object stays
        // and keeps the next sequence above it.
        let store = open(object_store, &eager()).await;
        assert_eq!(0, latest(&store, region(1)));
        assert_eq!(None, missing_history(&store, region(1), flushed_1).await);
        assert_eq!(None, missing_history(&store, region(2), flushed_2).await);
        store.stop().await.unwrap();
    }

    #[tokio::test]
    async fn test_store_history_survives_collection_down_to_a_release_object() {
        let _serialized = SERIALIZED.lock().await;
        let object_store = memory_store();
        let store = open(object_store.clone(), &eager()).await;
        // Region 1 flushes object 1; the release of region 2 seals object 2,
        // which holds only its release record and carries the boundary past
        // object 1.
        let flushed = append(&store, region(1), "a").await.unwrap().last_entry_ids[&region(1)];
        store
            .obsolete(&provider(region(1)), region(1), flushed)
            .await
            .unwrap();
        store
            .release_region(&provider(region(2)), region(2))
            .await
            .unwrap();
        assert_eq!(vec![2], collected_object_seqs(&store).await);
        store.stop().await.unwrap();

        // The object holding the release record bounds the history.
        let store = open(object_store, &eager()).await;
        assert_eq!(None, missing_history(&store, region(1), flushed).await);
        store.stop().await.unwrap();
    }

    #[tokio::test]
    async fn test_store_keeps_its_objects_after_a_release_when_it_refuses_a_region() {
        let _serialized = SERIALIZED.lock().await;
        let object_store = memory_store();
        let store = open(object_store.clone(), &eager()).await;
        // The release seals object 1, which collects the start object.
        store
            .release_region(&provider(region(2)), region(2))
            .await
            .unwrap();
        assert_eq!(vec![1], collected_object_seqs(&store).await);

        // The refusal leaves the object holding the release record, and the
        // store keeps accepting appends.
        assert!(missing_history(&store, region(1), 0).await.is_some());
        assert_eq!(vec![1], object_seqs(store.io.as_ref()).await);
        append(&store, region(3), "a").await.unwrap();
        store.stop().await.unwrap();
    }

    #[tokio::test]
    async fn test_store_history_moves_with_a_copy_of_the_objects() {
        let _serialized = SERIALIZED.lock().await;
        let old_location = memory_store();
        let store = open(old_location.clone(), &eager()).await;
        let flushed = append(&store, region(1), "a").await.unwrap().last_entry_ids[&region(1)];
        store
            .obsolete(&provider(region(1)), region(1), flushed)
            .await
            .unwrap();
        let unflushed = append(&store, region(1), "b").await.unwrap().last_entry_ids[&region(1)];
        assert_eq!(vec![2], collected_object_seqs(&store).await);
        store.stop().await.unwrap();

        // Another location without the objects does not hold the history.
        let store = open(memory_store(), &eager()).await;
        assert!(missing_history(&store, region(1), flushed).await.is_some());
        store.stop().await.unwrap();

        // A copy of every object does, and replays the unflushed entry.
        let new_location = memory_store();
        copy_objects(&old_location, &new_location).await;
        let store = open(new_location, &eager()).await;
        assert_eq!(None, missing_history(&store, region(1), flushed).await);
        assert_eq!(
            expected_entries(region(1), &[(unflushed, "b")]),
            read_entries(&store, region(1), flushed + 1).await
        );
        store.stop().await.unwrap();
    }

    #[tokio::test]
    async fn test_store_accepts_a_missing_history_when_configured() {
        let _serialized = SERIALIZED.lock().await;
        let config = ObjectStoreWalConfig {
            accept_missing_history: true,
            ..eager()
        };
        let store = open(memory_store(), &config).await;
        let accepted = METRIC_OBJECT_STORE_WAL_MISSING_HISTORY_ACCEPTED_TOTAL.get();
        store
            .check_region_history(&provider(region(1)), id(5, 1))
            .await
            .unwrap();
        assert_eq!(
            accepted + 1,
            METRIC_OBJECT_STORE_WAL_MISSING_HISTORY_ACCEPTED_TOTAL.get()
        );

        // The accepted region's history starts in this store, so a second
        // open of it is not counted again, and neither is a history the
        // prefix holds.
        store
            .check_region_history(&provider(region(1)), id(5, 1))
            .await
            .unwrap();
        let written = append(&store, region(2), "a").await.unwrap().last_entry_ids[&region(2)];
        store
            .check_region_history(&provider(region(2)), written)
            .await
            .unwrap();
        assert_eq!(
            accepted + 1,
            METRIC_OBJECT_STORE_WAL_MISSING_HISTORY_ACCEPTED_TOTAL.get()
        );

        // Once Mito records the accepted watermark, the region's next id is
        // above it.
        store
            .obsolete(&provider(region(1)), region(1), id(5, 1))
            .await
            .unwrap();
        assert_eq!(
            HashMap::from([(region(1), id(6, 1))]),
            append(&store, region(1), "b").await.unwrap().last_entry_ids
        );
        store.stop().await.unwrap();
    }

    #[tokio::test]
    async fn test_store_rejects_exhausted_sequence() {
        let _serialized = SERIALIZED.lock().await;
        for (object_seq, entry_id) in [(u64::MAX, 1), (OBJECT_SEQ_LIMIT - 1, 1), (0, u64::MAX)] {
            let object_store = memory_store();
            put_object(&object_store, object_seq, region(1), &[entry_id]).await;
            let error = ObjectStoreLogStore::try_new(object_store, &eager(), 1, 2)
                .await
                .unwrap_err();
            assert!(
                matches!(error, Error::WalObjectSequenceExhausted { .. }),
                "{error:?}"
            );
        }
    }

    #[tokio::test]
    async fn test_store_recovery_rejects_conflicting_entry_ranges() {
        let _serialized = SERIALIZED.lock().await;
        for entries in [[1, 2], [2, 3]] {
            let object_store = memory_store();
            put_object(&object_store, 0, region(1), &[1, 2]).await;
            put_object(&object_store, 1, region(1), &entries).await;
            let error = ObjectStoreLogStore::try_new(object_store.clone(), &eager(), 1, 2)
                .await
                .unwrap_err();
            assert_invalid_object(&error, &object_path(&object_store, 1), "entry");
        }
    }

    #[tokio::test]
    async fn test_store_rejects_foreign_providers() {
        let _serialized = SERIALIZED.lock().await;
        let store = open(memory_store(), &eager()).await;
        let region_id = region(1);
        let other = Provider::object_store_provider(region_id, "other/prefix".to_string());
        let raft = Provider::raft_engine_provider(region_id.as_u64());
        for foreign in [&other, &raft] {
            let entry = Entry::Naive(NaiveEntry {
                provider: foreign.clone(),
                region_id,
                entry_id: 0,
                data: b"a1".to_vec(),
            });
            let errors = [
                store.append_batch(vec![entry]).await.unwrap_err(),
                store.latest_entry_id(foreign).unwrap_err(),
                store.read(foreign, 0).await.err().unwrap(),
                store.create_namespace(foreign).await.unwrap_err(),
                store.delete_namespace(foreign).await.unwrap_err(),
                store.obsolete(foreign, region_id, 1).await.unwrap_err(),
                store.obsolete_all(foreign, region_id).await.unwrap_err(),
                store.entry(Vec::new(), 1, region_id, foreign).unwrap_err(),
            ];
            for error in errors {
                if foreign == &raft {
                    assert!(matches!(error, Error::InvalidProvider { .. }), "{error:?}");
                } else {
                    assert!(
                        matches!(&error,
                        Error::MismatchedWalPrefix { expected, actual, .. }
                        if expected == PREFIX && actual == "other/prefix"),
                        "{error:?}"
                    );
                }
            }
        }
        store.stop().await.unwrap();
    }

    #[tokio::test]
    async fn test_store_stop_is_idempotent() {
        let _serialized = SERIALIZED.lock().await;
        let store = open(memory_store(), &eager()).await;
        let (first, second) = tokio::join!(store.stop(), store.stop());
        first.unwrap();
        second.unwrap();
        timeout(WAIT, store.command_tx.closed()).await.unwrap();
        store.stop().await.unwrap();
        assert!(store.stopped.load(Ordering::Acquire));
        // Even an empty append fails once stop began.
        assert_stopped(&store.append_batch(Vec::new()).await.unwrap_err());
    }

    /// Builds a store whose commands the test receives instead of an actor.
    fn store_without_actor() -> (ObjectStoreLogStore, mpsc::Receiver<Command>) {
        let (command_tx, command_rx) = mpsc::channel(COMMAND_BUFFER);
        let (append_tx, _) = mpsc::channel(APPEND_BUFFER);
        let store = ObjectStoreLogStore {
            prefix: PREFIX.to_string(),
            config: eager(),
            generation: 0,
            node_readers: ObjectStoreWalReaders::new(memory_store()),
            storage: String::new(),
            ack_mode: AckMode::Durable,
            on_corrupted_segment: CorruptedSegmentAction::Skip,
            accept_missing_history: false,
            found_empty: false,
            history_end: 0,
            started_regions: StartedRegions::default(),
            io: Arc::new(ObjectStoreIo::new(memory_store(), PREFIX).unwrap()),
            catalog: Arc::default(),
            wal_holes: WalHoles::default(),
            deleting: Arc::default(),
            read_prefetch_budget: Arc::new(Semaphore::new(READ_PREFETCH_BYTES)),
            terminal_error: Arc::default(),
            stopped: Arc::new(AtomicBool::new(false)),
            io_permit: Arc::default(),
            command_tx,
            append_budget: Arc::new(Semaphore::new(MAX_PENDING_APPEND_BYTES)),
            lease_expirations: Arc::default(),
            append_tx,
            max_payload_len: MAX_PAYLOAD_LEN,
            admitted_appends: watch::channel(0).1,
            creates_held: watch::channel(false).0,
            creates_fail: Arc::default(),
            next_create_fails_after_write: Arc::default(),
            parked_creates: watch::channel(0).1,
            durability_waits: watch::channel(0).1,
        };
        (store, command_rx)
    }

    #[tokio::test]
    async fn test_store_stop_with_actor_gone() {
        let _serialized = SERIALIZED.lock().await;
        let (store, command_rx) = store_without_actor();
        drop(command_rx);
        store.stop().await.unwrap();
        store.stop().await.unwrap();
    }

    #[tokio::test]
    async fn test_store_actor_exits_when_the_store_is_dropped() {
        let _serialized = SERIALIZED.lock().await;
        let store = open(memory_store(), &eager()).await;
        let io = Arc::downgrade(&store.io);
        let stopped = Arc::downgrade(&store.stopped);
        drop(store);
        timeout(WAIT, async {
            while stopped.strong_count() != 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert!(io.upgrade().is_none());
    }

    #[tokio::test]
    async fn test_store_retains_first_terminal_error() {
        let _serialized = SERIALIZED.lock().await;
        let store = open(memory_store(), &eager()).await;
        let first = set_terminal(
            &store.terminal_error,
            CorruptedWalObjectSnafu { reason: "first" }.build(),
        );
        let second = set_terminal(
            &store.terminal_error,
            CorruptedWalObjectSnafu { reason: "second" }.build(),
        );
        assert!(Arc::ptr_eq(&first, &second));
        let region_id = region(1);
        let provider = provider(region_id);
        let errors = [
            store.append_batch(Vec::new()).await.unwrap_err(),
            store.latest_entry_id(&provider).unwrap_err(),
            store.read(&provider, 0).await.err().unwrap(),
            store.create_namespace(&provider).await.unwrap_err(),
            store.delete_namespace(&provider).await.unwrap_err(),
            store.list_namespaces().await.unwrap_err(),
            store.obsolete(&provider, region_id, 1).await.unwrap_err(),
            store.obsolete_all(&provider, region_id).await.unwrap_err(),
            store
                .entry(Vec::new(), 1, region_id, &provider)
                .unwrap_err(),
        ];
        for error in errors {
            match error {
                Error::ObjectStoreWal { source, .. } => assert!(Arc::ptr_eq(&first, &source)),
                error => panic!("{error:?}"),
            }
        }
        assert!(store.catalog.read().unwrap().watermarks().is_empty());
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

    fn listing(objects: Vec<ListedObject>) -> impl Stream<Item = Result<ListedObject>> {
        futures::stream::iter(objects.into_iter().map(Ok))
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

    #[tokio::test]
    async fn test_store_skips_a_corrupted_segment_and_records_a_hole() {
        let _serialized = SERIALIZED.lock().await;
        let object_store = memory_store();
        let (path, footer) = write_corrupted_segment(&object_store).await;
        let (io, reads) = RecordingIo::over(object_store);
        let store = open_over(io, &eager()).await;
        assert_eq!(CorruptedSegmentAction::Skip, store.on_corrupted_segment);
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

    /// Polls until `settled` holds.
    async fn wait_until(settled: impl Fn() -> bool) {
        let deadline = Instant::now() + WAIT;
        while !settled() {
            assert!(Instant::now() < deadline, "the condition never held");
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }

    async fn assert_nothing_parks(
        parked: &mut mpsc::UnboundedReceiver<(u64, oneshot::Sender<bool>)>,
    ) {
        assert!(
            timeout(Duration::from_millis(100), parked.recv())
                .await
                .is_err()
        );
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
        assert_eq!(CorruptedSegmentAction::Skip, store.on_corrupted_segment);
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
    async fn test_store_permanent_failure_before_a_durable_object_poisons() {
        let _serialized = SERIALIZED.lock().await;
        let object_store = memory_store();
        let (store, _, mut parked) = open_parking_creates(object_store.clone(), &eager()).await;
        let region_id = region(1);
        let foreign = ObjectStoreIo::new(object_store.clone(), PREFIX).unwrap();
        // Another writer of the same epoch took sequence 1.
        put_foreign(&object_store, 1, 1).await;
        let appends = spawn_appends(&store, region_id, 2).await;
        let mut releases = parked_operations(&mut parked, 2).await;

        // Object 2 is created; object 1 conflicts with the foreign object.
        releases.remove(&2).unwrap().send(true).unwrap();
        timeout(WAIT, async {
            while object_seqs(&foreign).await != [0, 1, 2] {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .unwrap();
        round_trip_actor(&store).await;
        assert!(appends.iter().all(|append| !append.is_finished()));
        releases.remove(&1).unwrap().send(true).unwrap();
        for append in appends {
            let error = timeout(WAIT, append).await.unwrap().unwrap().unwrap_err();
            assert!(
                matches!(unwrap_shared(&error), Error::WalObjectConflict { .. }),
                "unexpected error: {error:?}"
            );
        }
        let error = store.latest_entry_id(&provider(region_id)).unwrap_err();
        assert!(
            matches!(unwrap_shared(&error), Error::WalObjectConflict { .. }),
            "unexpected error: {error:?}"
        );
        store.stop().await.unwrap();
    }

    #[tokio::test]
    async fn test_store_conflict_with_an_earlier_epoch_fails_the_batch_without_poisoning() {
        let _serialized = SERIALIZED.lock().await;
        let object_store = memory_store();
        let (store, _, mut parked) = open_parking_creates(object_store.clone(), &eager()).await;
        let region_id = region(1);
        // A late object of an earlier epoch lands under sequence 1.
        put_foreign(&object_store, 1, 0).await;
        let append = spawn_appends(&store, region_id, 1).await;
        next_parked_operation(&mut parked)
            .await
            .1
            .send(true)
            .unwrap();
        let error = timeout(WAIT, append.into_iter().next().unwrap())
            .await
            .unwrap()
            .unwrap()
            .unwrap_err();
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

        // The store keeps serving: the retry takes the next sequence.
        let retry = spawn_appends(&store, region_id, 1).await;
        let (object_seq, release) = next_parked_operation(&mut parked).await;
        assert_eq!(2, object_seq);
        release.send(true).unwrap();
        let response = timeout(WAIT, retry.into_iter().next().unwrap())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(
            HashMap::from([(region_id, id(2, 1))]),
            response.last_entry_ids
        );
        assert_eq!(vec![1, 2], collected_object_seqs(&store).await);
        store.stop().await.unwrap();

        // The stale object is off the chain after a restart.
        let store = open(object_store, &eager()).await;
        assert_eq!(
            expected_entries(region_id, &[(id(2, 1), "a1")]),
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
        let (store, mut command_rx) = store_without_actor();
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
    fn early_sealing(
        flush_interval: Duration,
        wait: Duration,
        adaptive: bool,
    ) -> ObjectStoreWalConfig {
        ObjectStoreWalConfig {
            durable_batch_wait: wait,
            durable_batch_wait_adaptive: adaptive,
            ..config(flush_interval, u64::MAX)
        }
    }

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
                    inspect_actor(&store, |a| a.early_seal_policy.as_ref().unwrap().counted())
                        .await;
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

    /// Grants the permission and counts the checks made on `thread`, which
    /// leaves out those of the actor.
    struct CountingIoPermit {
        thread: std::thread::ThreadId,
        checks: AtomicUsize,
    }

    impl ObjectStoreWalIoPermit for CountingIoPermit {
        fn allows_object_store_io(&self) -> bool {
            if std::thread::current().id() == self.thread {
                self.checks.fetch_add(1, Ordering::SeqCst);
            }
            true
        }
    }

    /// Leaves room in the append budget for `entry` alone.
    fn leave_budget_for(store: &ObjectStoreLogStore, entry: &Entry) {
        let taken = MAX_PENDING_APPEND_BYTES - entry.estimated_size();
        let permit = store.append_budget.try_acquire_many(taken as u32).unwrap();
        permit.forget();
    }

    #[tokio::test]
    async fn test_max_append_bytes_follows_the_mode_and_the_batch_size() {
        let _serialized = SERIALIZED.lock().await;
        for (ack_mode, max_batch_bytes, expected) in [
            (AckMode::Durable, 4 << 20, Some(4 << 20)),
            (AckMode::Durable, 8 << 20, Some(8 << 20)),
            (AckMode::Durable, 64 << 20, Some(8 << 20)),
            (AckMode::Durable, (64 << 20) + 1, None),
            (AckMode::Enqueued, 8 << 20, None),
        ] {
            let config = ObjectStoreWalConfig {
                max_batch_bytes: ReadableSize(max_batch_bytes),
                ack_mode,
                ..manual()
            };
            let store = open(memory_store(), &config).await;
            assert_eq!(expected, store.max_append_bytes());
            store.stop().await.unwrap();
        }
    }

    #[tokio::test]
    async fn test_store_append_waits_for_the_budget_until_an_upload_ends() {
        let _serialized = SERIALIZED.lock().await;
        let store = open(memory_store(), &eager()).await;
        let region_id = region(1);
        let first = entry(&store, region_id, "a1");
        let size = first.estimated_size();
        leave_budget_for(&store, &first);
        store.hold_creates();
        // The dropped ticket does not return the budget.
        drop(store.submit_batch(vec![first]).await.unwrap());
        timeout(WAIT, store.wait_for_parked_creates(1))
            .await
            .unwrap()
            .unwrap();
        let stalled = METRIC_OBJECT_STORE_WAL_STALLED_APPENDS_TOTAL.get();
        let stalled_waits = METRIC_OBJECT_STORE_WAL_STALLED_APPEND_SECONDS.get_sample_count();
        let mut waiting = store.submit_batch(vec![entry(&store, region_id, "a2")]);
        assert!(futures::poll!(&mut waiting).is_pending());
        assert_eq!(
            stalled + 1,
            METRIC_OBJECT_STORE_WAL_STALLED_APPENDS_TOTAL.get()
        );
        assert_eq!(
            stalled_waits,
            METRIC_OBJECT_STORE_WAL_STALLED_APPEND_SECONDS.get_sample_count()
        );

        store.release_creates();
        let ticket = timeout(WAIT, waiting).await.unwrap().expect("submit");
        assert_eq!(
            stalled_waits + 1,
            METRIC_OBJECT_STORE_WAL_STALLED_APPEND_SECONDS.get_sample_count()
        );
        let response = timeout(WAIT, ticket).await.unwrap().unwrap();
        assert_eq!(id(2, 1), response.last_entry_ids[&region_id]);
        wait_until(|| store.append_budget.available_permits() == size).await;
        store.stop().await.unwrap();
    }

    #[tokio::test]
    async fn test_store_append_over_the_whole_budget_goes_alone() {
        let _serialized = SERIALIZED.lock().await;
        let config = config(MIN_FLUSH_INTERVAL, 1);
        let (store, _, mut parked) = open_parking_creates(memory_store(), &config).await;
        let permit = Arc::new(CountingIoPermit {
            thread: std::thread::current().id(),
            checks: AtomicUsize::new(0),
        });
        store.set_io_permit(permit.clone()).unwrap();
        let region_id = region(1);
        let before = store
            .submit_batch(vec![entry(&store, region_id, "a1")])
            .await
            .unwrap();
        let (_, create_before) = next_parked_operation(&mut parked).await;
        let data = vec![0; MAX_PENDING_APPEND_BYTES];
        let large = store
            .entry(data, 0, region_id, &provider(region_id))
            .unwrap();
        let stalled = METRIC_OBJECT_STORE_WAL_STALLED_APPENDS_TOTAL.get();
        let stalled_waits = METRIC_OBJECT_STORE_WAL_STALLED_APPEND_SECONDS.get_sample_count();
        let mut large = store.submit_batch(vec![large]);
        assert!(futures::poll!(&mut large).is_pending());
        // The budget has room for this append, but the large one came first.
        let mut after = store.submit_batch(vec![entry(&store, region_id, "a3")]);
        assert!(futures::poll!(&mut after).is_pending());

        // A timeout of a wait that has the permission changes nothing. A poll
        // that checks the permission is one in which the wait timed out.
        for waiting in [&mut large, &mut after] {
            timeout(WAIT, async {
                let checks = permit.checks.load(Ordering::SeqCst);
                while permit.checks.load(Ordering::SeqCst) == checks {
                    tokio::time::sleep(MIN_FLUSH_INTERVAL).await;
                    assert!(futures::poll!(&mut *waiting).is_pending());
                }
            })
            .await
            .unwrap();
        }

        create_before.send(true).unwrap();
        let before = timeout(WAIT, before).await.unwrap().unwrap();
        assert_eq!(id(1, 1), before.last_entry_ids[&region_id]);
        let large = timeout(WAIT, large).await.unwrap().expect("submit");
        let (_, create_large) = next_parked_operation(&mut parked).await;
        assert!(futures::poll!(&mut after).is_pending());

        create_large.send(true).unwrap();
        let large = timeout(WAIT, large).await.unwrap().unwrap();
        assert_eq!(id(2, 1), large.last_entry_ids[&region_id]);
        let after = timeout(WAIT, after).await.unwrap().expect("submit");
        let (_, create_after) = next_parked_operation(&mut parked).await;
        create_after.send(true).unwrap();
        let after = timeout(WAIT, after).await.unwrap().unwrap();
        assert_eq!(id(3, 1), after.last_entry_ids[&region_id]);
        assert_eq!(
            stalled + 2,
            METRIC_OBJECT_STORE_WAL_STALLED_APPENDS_TOTAL.get()
        );
        assert_eq!(
            stalled_waits + 2,
            METRIC_OBJECT_STORE_WAL_STALLED_APPEND_SECONDS.get_sample_count()
        );
        wait_until(|| store.append_budget.available_permits() == MAX_PENDING_APPEND_BYTES).await;
        store.stop().await.unwrap();
    }

    #[tokio::test]
    async fn test_store_failed_batch_keeps_its_budget_until_its_create_ends() {
        let _serialized = SERIALIZED.lock().await;
        let (store, _, mut parked) = open_parking_creates(memory_store(), &eager()).await;
        let region_id = region(1);
        let size = entry(&store, region_id, "a1").estimated_size();
        let pending = || MAX_PENDING_APPEND_BYTES - store.append_budget.available_permits();
        let appends = spawn_appends(&store, region_id, 2).await;
        let mut releases = parked_operations(&mut parked, 2).await;
        assert_eq!(2 * size, pending());

        // Object 1 fails both appends while the create of object 2 is parked.
        releases.remove(&1).unwrap().send(false).unwrap();
        for append in appends {
            timeout(WAIT, append).await.unwrap().unwrap().unwrap_err();
        }
        inspect_actor(&store, |_| ()).await;
        assert_eq!(size, pending());
        releases.remove(&2).unwrap().send(true).unwrap();
        wait_until(|| pending() == 0).await;
        store.stop().await.unwrap();
    }

    /// A lease that is out for the next check alone, as when it is renewed
    /// right after.
    #[derive(Default)]
    struct FlickeringPermit(AtomicBool);

    impl ObjectStoreWalIoPermit for FlickeringPermit {
        fn allows_object_store_io(&self) -> bool {
            !self.0.swap(false, Ordering::AcqRel)
        }
    }

    #[tokio::test]
    async fn test_store_failed_batch_keeps_its_budget_until_its_repeated_create_ends() {
        let _serialized = SERIALIZED.lock().await;
        let (store, _, mut parked) = open_parking_creates(memory_store(), &eager()).await;
        let permit = Arc::new(FlickeringPermit::default());
        store.set_io_permit(permit.clone()).unwrap();
        let region_id = region(1);
        let size = entry(&store, region_id, "a1").estimated_size();
        let pending = || MAX_PENDING_APPEND_BYTES - store.append_budget.available_permits();
        let first = spawn_append_batch(&store, vec![entry(&store, region_id, "a1")]);
        let (_, first_create) = next_parked_operation(&mut parked).await;

        // Object 2 is encoded when the lease flickers, so its create is
        // repeated with the encoded object.
        store.hold_creates();
        let second = spawn_append_batch(&store, vec![entry(&store, region_id, "a2")]);
        timeout(WAIT, store.wait_for_parked_creates(1))
            .await
            .unwrap()
            .unwrap();
        permit.0.store(true, Ordering::Release);
        store.release_creates();
        timeout(WAIT, async {
            while !inspect_actor(&store, |actor| actor.sealed[1].is_pending()).await {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        inspect_actor(&store, |actor| actor.start_creates()).await;
        let (object_seq, second_create) = next_parked_operation(&mut parked).await;
        assert_eq!(2, object_seq);
        assert_eq!(2 * size, pending());

        // Object 1 fails both appends while the repeated create is parked.
        first_create.send(false).unwrap();
        for append in [first, second] {
            timeout(WAIT, append).await.unwrap().unwrap().unwrap_err();
        }
        inspect_actor(&store, |_| ()).await;
        assert_eq!(size, pending());
        second_create.send(true).unwrap();
        wait_until(|| pending() == 0).await;
        store.stop().await.unwrap();
    }

    /// Blocks the next encoding on its thread until the returned sender is
    /// used or dropped. The receiver is answered once that encoding runs.
    async fn block_next_encoding(
        store: &ObjectStoreLogStore,
    ) -> (oneshot::Receiver<()>, std::sync::mpsc::Sender<()>) {
        let (started, running) = oneshot::channel();
        let (finish_tx, finish) = std::sync::mpsc::channel();
        inspect_actor(store, move |actor| {
            *actor.create_hooks.encoding_gate.lock().unwrap() =
                Some(EncodingGate { started, finish });
        })
        .await;
        (running, finish_tx)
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

    #[tokio::test]
    async fn test_store_encoding_keeps_its_budget_after_its_create_is_dropped() {
        let _serialized = SERIALIZED.lock().await;
        let store = open(memory_store(), &eager()).await;
        let region_id = region(1);
        let size = entry(&store, region_id, "a1").estimated_size();
        let pending = || MAX_PENDING_APPEND_BYTES - store.append_budget.available_permits();
        let (encoding, finish) = block_next_encoding(&store).await;
        let ticket = submit(&store, region_id, "a1").await;
        timeout(WAIT, encoding).await.unwrap().unwrap();

        // As when the lease expires after stop began.
        inspect_actor(&store, |actor| {
            actor.roll_back(Arc::new(ObjectStoreWalLeaseExpiredSnafu.build()));
            actor.creates.clear();
            actor.creating.clear();
        })
        .await;
        timeout(WAIT, ticket).await.unwrap().unwrap_err();
        assert_eq!(size, pending());
        finish.send(()).unwrap();
        wait_until(|| pending() == 0).await;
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
    async fn test_node_lease_expires_while_a_batch_is_encoded() {
        let _serialized = SERIALIZED.lock().await;
        for ack_mode in [AckMode::Durable, AckMode::Enqueued] {
            let config = ObjectStoreWalConfig {
                ack_mode,
                ..manual()
            };
            let store = open(memory_store(), &config).await;
            let permit = Arc::new(TestIoPermit(AtomicBool::new(true)));
            store.set_io_permit(permit.clone()).unwrap();
            let encoded = METRIC_OBJECT_STORE_WAL_OBJECT_BYTES.get_sample_count();
            let (encoding, finish) = block_next_encoding(&store).await;
            let ticket = submit(&store, region(1), "a1").await;
            store.wait_for_admitted_appends(1).await.unwrap();
            assert!(inspect_actor(&store, |actor| actor.flush_open_batch()).await);
            timeout(WAIT, encoding).await.unwrap().unwrap();
            permit.0.store(false, Ordering::Release);
            finish.send(()).unwrap();
            timeout(WAIT, async {
                while !inspect_actor(&store, |actor| actor.creates.is_empty()).await {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
            assert_eq!(vec![0], object_seqs(store.io.as_ref()).await);

            let answer = timeout(WAIT, ticket).await.unwrap();
            permit.0.store(true, Ordering::Release);
            match ack_mode {
                AckMode::Durable => {
                    assert_eq!(
                        RetryHint::RetryAfterRouteRefresh,
                        answer.unwrap_err().retry_hint()
                    );
                    assert!(inspect_actor(&store, |actor| actor.sealed.is_empty()).await);
                }
                AckMode::Enqueued => {
                    answer.unwrap();
                    inspect_actor(&store, |actor| actor.start_creates()).await;
                    timeout(WAIT, store.wait_durable(&provider(region(1)), id(1, 1)))
                        .await
                        .unwrap()
                        .unwrap();
                }
            }
            assert_eq!(
                encoded + 1,
                METRIC_OBJECT_STORE_WAL_OBJECT_BYTES.get_sample_count()
            );
            store.stop().await.unwrap();
        }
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
    async fn test_store_stop_fails_an_append_that_waits_for_the_budget() {
        let _serialized = SERIALIZED.lock().await;
        for command_sent in [false, true] {
            let store = open(memory_store(), &eager()).await;
            let region_id = region(1);
            let first = entry(&store, region_id, "a1");
            let size = first.estimated_size();
            leave_budget_for(&store, &first);
            store.hold_creates();
            let ticket = store.submit_batch(vec![first]).await.unwrap();
            timeout(WAIT, store.wait_for_parked_creates(1))
                .await
                .unwrap()
                .unwrap();
            let mut waiting = store.submit_batch(vec![entry(&store, region_id, "a2")]);
            assert!(futures::poll!(&mut waiting).is_pending());

            let mut stop = store.stop();
            if command_sent {
                // The create is still parked, so the stop itself waits.
                assert!(futures::poll!(&mut stop).is_pending());
            } else {
                store.begin_stop();
            }
            let error = timeout(WAIT, waiting).await.unwrap().err().unwrap();
            assert_stopped(&error);
            store.release_creates();
            timeout(WAIT, stop).await.unwrap().unwrap();
            timeout(WAIT, ticket).await.unwrap().unwrap();
            wait_until(|| store.append_budget.available_permits() == size).await;
        }
    }

    #[tokio::test]
    async fn test_store_crash_fails_the_appends_that_wait_for_the_budget() {
        let _serialized = SERIALIZED.lock().await;
        let store = open(memory_store(), &eager()).await;
        let region_id = region(1);
        let first = entry(&store, region_id, "a1");
        leave_budget_for(&store, &first);
        store.hold_creates();
        let _ticket = store.submit_batch(vec![first]).await.unwrap();
        timeout(WAIT, store.wait_for_parked_creates(1))
            .await
            .unwrap()
            .unwrap();
        let mut ahead = store.submit_batch(vec![entry(&store, region_id, "a2")]);
        assert!(futures::poll!(&mut ahead).is_pending());
        let mut behind = store.submit_batch(vec![entry(&store, region_id, "a3")]);
        assert!(futures::poll!(&mut behind).is_pending());

        store.crash().await;
        // The bytes of the dropped create go to the append ahead, which is
        // not polled, so the one behind it fails only if the crash fails it.
        assert_stopped(&timeout(WAIT, behind).await.unwrap().err().unwrap());
        assert_stopped(&timeout(WAIT, ahead).await.unwrap().err().unwrap());
    }

    #[tokio::test]
    async fn test_store_poison_fails_an_append_that_waits_for_the_budget() {
        let _serialized = SERIALIZED.lock().await;
        let object_store = memory_store();
        let (store, _, mut parked) = open_parking_creates(object_store.clone(), &eager()).await;
        let region_id = region(1);
        // Another writer of the same epoch took sequence 1.
        put_foreign(&object_store, 1, 1).await;
        let appends = spawn_appends(&store, region_id, 2).await;
        let mut releases = parked_operations(&mut parked, 2).await;
        let returned = 2 * entry(&store, region_id, "a1").estimated_size();
        // The append needs more than the budget of object 1 returns.
        let left = store.append_budget.available_permits();
        store.append_budget.forget_permits(left);
        let mut waiting = store.submit_batch(vec![entry(&store, region_id, "waiting")]);
        assert!(futures::poll!(&mut waiting).is_pending());

        // The conflict of object 1 poisons the store while the create of
        // object 2 is parked and keeps its budget.
        releases.remove(&1).unwrap().send(true).unwrap();
        for append in appends {
            timeout(WAIT, append).await.unwrap().unwrap().unwrap_err();
        }
        let error = timeout(WAIT, waiting).await.unwrap().err().unwrap();
        assert!(
            matches!(unwrap_shared(&error), Error::WalObjectConflict { .. }),
            "unexpected error: {error:?}"
        );
        releases.remove(&2).unwrap().send(true).unwrap();
        store.stop().await.unwrap();
        wait_until(|| store.append_budget.available_permits() == returned).await;
    }

    #[tokio::test]
    async fn test_store_append_keeps_its_budget_until_it_is_answered() {
        let _serialized = SERIALIZED.lock().await;
        wait_until(|| LIVE_ACTORS.load(Ordering::SeqCst) == 0).await;
        let gauge = || METRIC_OBJECT_STORE_WAL_PENDING_APPEND_BYTES.get();
        wait_until(|| gauge() == 0).await;
        let (store, _, mut parked) = open_parking_creates(memory_store(), &manual()).await;
        let region_id = region(1);
        let size = entry(&store, region_id, "a1").estimated_size();
        let pending = || MAX_PENDING_APPEND_BYTES - store.append_budget.available_permits();

        // No create holds the bytes of an append in the open batch.
        let entries = vec![
            entry(&store, region_id, "a1"),
            entry(&store, region(2), "a longer entry"),
        ];
        let first_size = size + entries[1].estimated_size();
        let first = spawn_append_batch(&store, entries);
        timeout(WAIT, store.wait_for_admitted_appends(1))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(first_size, pending());
        assert_eq!(first_size as i64, gauge());
        assert!(inspect_actor(&store, |actor| actor.flush_open_batch()).await);
        let second = spawn_appends(&store, region_id, 1).await;
        assert!(inspect_actor(&store, |actor| actor.flush_open_batch()).await);
        let mut releases = parked_operations(&mut parked, 2).await;

        // The create of object 2 ends, but its append waits for object 1.
        releases.remove(&2).unwrap().send(true).unwrap();
        timeout(WAIT, async {
            while !inspect_actor(&store, |actor| {
                matches!(actor.sealed[1].state, CreateState::Created(_))
            })
            .await
            {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(first_size + size, pending());
        assert_eq!((first_size + size) as i64, gauge());

        releases.remove(&1).unwrap().send(true).unwrap();
        for append in second.into_iter().chain([first]) {
            timeout(WAIT, append).await.unwrap().unwrap().unwrap();
        }
        wait_until(|| pending() == 0 && gauge() == 0).await;
        store.stop().await.unwrap();
    }

    #[tokio::test]
    async fn test_store_lease_expiry_fails_an_append_that_waits_for_the_budget() {
        let _serialized = SERIALIZED.lock().await;
        let config = config(MIN_FLUSH_INTERVAL, 1);
        let (store, io, mut parked) = open_parking_creates(memory_store(), &config).await;
        let permit = Arc::new(TestIoPermit(AtomicBool::new(true)));
        store.set_io_permit(permit.clone()).unwrap();
        let region_id = region(1);
        let first = entry(&store, region_id, "a1");
        leave_budget_for(&store, &first);
        let first = store.submit_batch(vec![first]).await.unwrap();
        let (_, release) = next_parked_operation(&mut parked).await;
        let stalled = METRIC_OBJECT_STORE_WAL_STALLED_APPENDS_TOTAL.get();
        let stalled_waits = METRIC_OBJECT_STORE_WAL_STALLED_APPEND_SECONDS.get_sample_count();
        let mut waiting = store.submit_batch(vec![entry(&store, region_id, "a2")]);
        assert!(futures::poll!(&mut waiting).is_pending());

        // The parked create keeps its bytes, yet the append does not wait for
        // it, and neither does one that would start to wait now.
        permit.0.store(false, Ordering::Release);
        let error = timeout(WAIT, waiting).await.unwrap().err().unwrap();
        assert!(matches!(error, Error::ObjectStoreWalLeaseExpired { .. }));
        let error = store
            .submit_batch(vec![entry(&store, region_id, "a3")])
            .now_or_never()
            .expect("the append must not wait")
            .err()
            .unwrap();
        assert!(matches!(error, Error::ObjectStoreWalLeaseExpired { .. }));
        timeout(WAIT, first).await.unwrap().unwrap_err();
        assert_eq!(0, store.append_budget.available_permits());
        assert_eq!(
            stalled + 1,
            METRIC_OBJECT_STORE_WAL_STALLED_APPENDS_TOTAL.get()
        );
        assert_eq!(
            stalled_waits + 1,
            METRIC_OBJECT_STORE_WAL_STALLED_APPEND_SECONDS.get_sample_count()
        );

        permit.0.store(true, Ordering::Release);
        io.creates_parked.store(false, Ordering::SeqCst);
        release.send(true).unwrap();
        timeout(WAIT, append(&store, region_id, "a4"))
            .await
            .unwrap()
            .unwrap();
        store.stop().await.unwrap();
    }

    #[tokio::test]
    async fn test_store_last_sequence_fails_an_append_that_waits_for_the_budget() {
        let _serialized = SERIALIZED.lock().await;
        let object_store = memory_store();
        let last = OBJECT_SEQ_LIMIT - 1;
        // The start object of the store takes the sequence before the last.
        put_object(&object_store, last - 2, region(1), &[id(last - 2, 1)]).await;
        let (store, _, mut parked) = open_parking_creates(object_store, &manual()).await;
        let region_id = region(1);
        let first = entry(&store, region_id, "a1");
        leave_budget_for(&store, &first);
        let first = store.submit_batch(vec![first]).await.unwrap();
        timeout(WAIT, store.wait_for_admitted_appends(1))
            .await
            .unwrap()
            .unwrap();
        let mut waiting = store.submit_batch(vec![entry(&store, region_id, "a2")]);
        assert!(futures::poll!(&mut waiting).is_pending());

        // The batch at the last sequence keeps its budget while its create is
        // parked, and still succeeds.
        assert!(inspect_actor(&store, |actor| actor.flush_open_batch()).await);
        let (_, release) = next_parked_operation(&mut parked).await;
        let error = timeout(WAIT, waiting).await.unwrap().err().unwrap();
        assert!(
            matches!(
                unwrap_shared(&error),
                Error::WalObjectSequenceExhausted { .. }
            ),
            "unexpected error: {error:?}"
        );
        release.send(true).unwrap();
        let response = timeout(WAIT, first).await.unwrap().unwrap();
        assert_eq!(id(last, 1), response.last_entry_ids[&region_id]);
        store.stop().await.unwrap();
    }

    #[tokio::test]
    async fn test_store_lease_expiry_that_returns_the_budget_fails_a_waiting_append() {
        let _serialized = SERIALIZED.lock().await;
        for renewed in [false, true] {
            let store = open(memory_store(), &manual()).await;
            let permit = Arc::new(TestIoPermit(AtomicBool::new(true)));
            store.set_io_permit(permit.clone()).unwrap();
            let region_id = region(1);
            let first = entry(&store, region_id, "a1");
            let size = first.estimated_size();
            leave_budget_for(&store, &first);
            let first = store.submit_batch(vec![first]).await.unwrap();
            timeout(WAIT, store.wait_for_admitted_appends(1))
                .await
                .unwrap()
                .unwrap();
            let mut waiting = store.submit_batch(vec![entry(&store, region_id, "a2")]);
            assert!(futures::poll!(&mut waiting).is_pending());

            // The expiry rolls the open batch back, which returns its bytes to
            // the append that waits, before that append is polled again.
            permit.0.store(false, Ordering::Release);
            assert!(!inspect_actor(&store, |actor| actor.flush_open_batch()).await);
            timeout(WAIT, first).await.unwrap().unwrap_err();
            permit.0.store(renewed, Ordering::Release);
            let error = timeout(WAIT, waiting).await.unwrap().err().unwrap();
            assert!(
                matches!(error, Error::ObjectStoreWalLeaseExpired { .. }),
                "unexpected error: {error:?}"
            );
            assert_eq!(size, store.append_budget.available_permits());

            permit.0.store(true, Ordering::Release);
            let fresh = spawn_append_batch(&store, vec![entry(&store, region_id, "a3")]);
            timeout(WAIT, store.wait_for_admitted_appends(2))
                .await
                .unwrap()
                .unwrap();
            timeout(WAIT, store.seal_open_batch())
                .await
                .unwrap()
                .unwrap();
            timeout(WAIT, fresh).await.unwrap().unwrap().unwrap();
            store.stop().await.unwrap();
        }
    }

    #[tokio::test]
    async fn test_store_append_that_gets_the_budget_without_the_lease_fails() {
        let _serialized = SERIALIZED.lock().await;
        let store = open(memory_store(), &manual()).await;
        let permit = Arc::new(TestIoPermit(AtomicBool::new(true)));
        store.set_io_permit(permit.clone()).unwrap();
        let held = store
            .append_budget
            .try_acquire_many(MAX_PENDING_APPEND_BYTES as u32)
            .unwrap();
        let mut waiting = store.submit_batch(vec![entry(&store, region(1), "a1")]);
        assert!(futures::poll!(&mut waiting).is_pending());

        // The bytes return before the actor observes the expiry.
        permit.0.store(false, Ordering::Release);
        drop(held);
        let error = timeout(WAIT, waiting).await.unwrap().err().unwrap();
        assert!(
            matches!(error, Error::ObjectStoreWalLeaseExpired { .. }),
            "unexpected error: {error:?}"
        );
        store.stop().await.unwrap();
    }

    #[tokio::test]
    async fn test_store_last_sequence_fails_the_appends_held_back_by_full_batches() {
        last_sequence_fails_the_appends_held_back(eager()).await;
    }

    #[tokio::test]
    async fn test_store_last_sequence_fails_the_enqueued_appends_held_back_by_full_batches() {
        last_sequence_fails_the_appends_held_back(enqueued(eager())).await;
    }

    async fn last_sequence_fails_the_appends_held_back(config: ObjectStoreWalConfig) {
        let _serialized = SERIALIZED.lock().await;
        let object_store = memory_store();
        let last = OBJECT_SEQ_LIMIT - 1;
        // The batches that fill the queue leave the last sequence free.
        let listed = last - MAX_SEALED_BATCHES as u64 - 1;
        put_object(&object_store, listed, region(1), &[id(listed, 1)]).await;
        let (store, io, mut parked) = open_parking_creates(object_store, &config).await;
        let region_id = region(1);
        let appends = spawn_appends(&store, region_id, MAX_SEALED_BATCHES - 1).await;
        let releases = parked_operations(&mut parked, MAX_IN_FLIGHT_CREATES).await;
        let stalled = METRIC_OBJECT_STORE_WAL_STALLED_APPENDS_TOTAL.get();
        let held_back = spawn_append_batch(&store, vec![entry(&store, region_id, "stalled")]);
        wait_until(|| METRIC_OBJECT_STORE_WAL_STALLED_APPENDS_TOTAL.get() == stalled + 1).await;
        let queued = spawn_append_batch(&store, vec![entry(&store, region_id, "queued")]);
        wait_until(|| store.append_tx.capacity() == APPEND_BUFFER - 1).await;

        // A release is not held back and takes the last sequence. Both appends
        // learn of it while every create is still parked.
        let release = {
            let store = store.clone();
            tokio::spawn(async move { store.release(region(2), true).await })
        };
        for append in [held_back, queued] {
            let error = timeout(WAIT, append).await.unwrap().unwrap().unwrap_err();
            assert!(
                matches!(
                    unwrap_shared(&error),
                    Error::WalObjectSequenceExhausted { last_object_seq, .. } if *last_object_seq == last
                ),
                "unexpected error: {error:?}"
            );
        }

        // The batches sealed before, and the one at the last sequence, still
        // become durable.
        io.creates_parked.store(false, Ordering::SeqCst);
        for release in releases.into_values() {
            release.send(true).unwrap();
        }
        for append in appends {
            timeout(WAIT, append).await.unwrap().unwrap().unwrap();
        }
        timeout(WAIT, release).await.unwrap().unwrap().unwrap();
        assert_eq!(Some(&last), object_seqs(io.as_ref()).await.iter().max());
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

    async fn unpersisted_bytes(store: &ObjectStoreLogStore) -> i64 {
        inspect_actor(store, |actor| actor.unpersisted_bytes() as i64).await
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

        async fn read(
            &self,
            _range: mock::BytesRange,
        ) -> mock::Result<(mock::RpRead, mock::Buffer)> {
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

    #[tokio::test]
    async fn test_store_stop_with_several_creates_in_flight() {
        let _serialized = SERIALIZED.lock().await;
        let (store, io, mut parked) = open_parking_creates(memory_store(), &eager()).await;
        let region_id = region(1);
        // Every slot is taken; the last batch waits for one.
        let appends = spawn_appends(&store, region_id, MAX_IN_FLIGHT_CREATES + 1).await;
        let mut releases = parked_operations(&mut parked, MAX_IN_FLIGHT_CREATES).await;
        assert!(parked.try_recv().is_err());

        let stop = begin_spawned_stop(&store).await;
        assert!(!stop.is_finished());
        // Nothing is assigned an id after stop began, so a watermark needs no
        // floor even while creates are in flight.
        store
            .obsolete(&provider(region(2)), region(2), id(9, 1))
            .await
            .unwrap();
        assert_eq!(Some(id(9, 1)), watermark(&store, region(2)));

        // The creates in flight run to completion in any order and are
        // acknowledged; the batch that never started learns of the stop.
        for object_seq in [3, 1, 4, 2] {
            releases.remove(&object_seq).unwrap().send(true).unwrap();
        }
        for release in releases.into_values() {
            release.send(true).unwrap();
        }
        timeout(WAIT, stop).await.unwrap().unwrap().unwrap();
        let mut appends = appends.into_iter();
        let last = MAX_IN_FLIGHT_CREATES as u64;
        for object_seq in 1..=last {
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
        let error = timeout(WAIT, appends.next().unwrap())
            .await
            .unwrap()
            .unwrap()
            .unwrap_err();
        assert_stopped(&error);
        // No create was started after stop began.
        assert!(parked.try_recv().is_err());
        assert_eq!(
            (0..=last).collect::<Vec<_>>(),
            object_seqs(io.as_ref()).await
        );
        assert_eq!(id(last, 1), latest(&store, region_id));
        timeout(WAIT, store.command_tx.closed()).await.unwrap();
    }

    #[tokio::test]
    async fn test_store_stop_during_conflicting_flush_reports_stopped_and_poisons() {
        let _serialized = SERIALIZED.lock().await;
        let object_store = memory_store();
        let (store, _, mut parked) = open_parking_creates(object_store.clone(), &eager()).await;
        let region_id = region(1);
        let pending = spawn_append_batch(&store, vec![entry(&store, region_id, "a1")]);
        let (_, release) = next_parked_operation(&mut parked).await;
        let stop = begin_spawned_stop(&store).await;
        // Another writer of the same epoch takes the sequence before the
        // create runs.
        put_foreign(&object_store, 1, 1).await;

        release.send(true).unwrap();
        timeout(WAIT, stop).await.unwrap().unwrap().unwrap();
        assert_stopped(&timeout(WAIT, pending).await.unwrap().unwrap().unwrap_err());
        for error in [
            store.latest_entry_id(&provider(region_id)).unwrap_err(),
            store.read(&provider(region_id), 1).await.err().unwrap(),
        ] {
            assert!(
                matches!(unwrap_shared(&error), Error::WalObjectConflict { .. }),
                "unexpected error: {error:?}"
            );
        }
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

    #[tokio::test]
    async fn test_node_lease_rechecks_before_parked_upload() {
        let _serialized = SERIALIZED.lock().await;
        let store = open(memory_store(), &enqueued(config(MIN_FLUSH_INTERVAL, 1))).await;
        let permit = Arc::new(TestIoPermit(AtomicBool::new(true)));
        store.set_io_permit(permit.clone()).unwrap();
        store.hold_creates();
        append(&store, region(1), "queued").await.unwrap();
        timeout(WAIT, store.wait_for_parked_creates(1))
            .await
            .unwrap()
            .unwrap();
        permit.0.store(false, Ordering::Release);
        store.release_creates();
        assert!(store.seal_open_batch().await.is_err());
        assert_eq!(vec![0], object_seqs(store.io.as_ref()).await);
        permit.0.store(true, Ordering::Release);
        timeout(WAIT, store.wait_durable(&provider(region(1)), id(1, 1)))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(id(1, 1), latest(&store, region(1)));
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

    #[tokio::test]
    async fn test_store_open_starts_the_first_epoch_on_an_empty_prefix() {
        let _serialized = SERIALIZED.lock().await;
        let object_store = memory_store();
        let store = open(object_store.clone(), &eager()).await;
        store.stop().await.unwrap();
        let io = ObjectStoreIo::new(object_store, PREFIX).unwrap();
        let start = decode_header(&io.get(0).await.unwrap()).unwrap();
        assert_eq!(1, start.epoch);
        assert_eq!(None, start.prev);
        assert_eq!(vec![0], object_seqs(&io).await);
    }

    #[tokio::test]
    async fn test_store_start_object_moves_past_an_earlier_epoch() {
        let _serialized = SERIALIZED.lock().await;
        let object_store = memory_store();
        let fixtures = ObjectStoreIo::new(object_store.clone(), PREFIX).unwrap();
        put_fixture(&fixtures, 0, &[]).await;
        // An object lands at the sequence of the start object after
        // recovery listed the prefix.
        let late = encode_object(chain_header(1, 1, None), &[]).unwrap().bytes;
        let io = Arc::new(RacingIo {
            inner: ObjectStoreIo::new(object_store.clone(), PREFIX).unwrap(),
            late: Mutex::new(Some((1, late))),
        });
        let store = open_io(io, &eager()).await.unwrap();
        let start = decode_header(&fixtures.get(2).await.unwrap()).unwrap();
        assert_eq!(3, start.epoch);
        assert_eq!(Some(0), start.prev.map(|prev| prev.object_seq));
        // Object 3 carries the boundary past the late object, which
        // recovery never listed.
        append(&store, region(1), "a").await.unwrap();
        assert_eq!(vec![3], collected_object_seqs(&store).await);
        store.stop().await.unwrap();
    }

    #[tokio::test]
    async fn test_store_open_fails_when_its_start_object_is_already_present() {
        let _serialized = SERIALIZED.lock().await;
        // On an empty prefix and after object 0 of epoch 1, another open that
        // recovered the same objects wrote the very start object this open
        // writes.
        for present in [false, true] {
            let object_store = memory_store();
            let fixtures = ObjectStoreIo::new(object_store.clone(), PREFIX).unwrap();
            let (start_seq, epoch, tip) = if present {
                put_fixture(&fixtures, 0, &[]).await;
                (1, 2, Some((0, 1)))
            } else {
                (0, 1, None)
            };
            // A prefix without segments is reclaimed up to the start object.
            let header = Header {
                version: FormatVersion::V2,
                reclaim_boundary: start_seq,
                ..chain_header(start_seq, epoch, tip)
            };
            let same = encode_object(header, &[]).unwrap().bytes;
            let io = Arc::new(RacingIo {
                inner: ObjectStoreIo::new(object_store.clone(), PREFIX).unwrap(),
                late: Mutex::new(Some((start_seq, same))),
            });
            let error = open_io(io, &eager()).await.unwrap_err();
            assert!(
                matches!(&error, Error::UnconfirmedWalEpochStart { epoch: actual, path, .. }
                    if *actual == epoch && path == &fixtures.object_path(start_seq)),
                "unexpected error: {error:?}"
            );
            assert_eq!(RetryHint::Retryable, error.retry_hint());

            // The next open counts that object and starts a later epoch.
            open(object_store, &eager()).await.stop().await.unwrap();
            let start = decode_header(&fixtures.get(start_seq + 1).await.unwrap()).unwrap();
            assert_eq!(epoch + 1, start.epoch);
            assert_eq!(
                Some(ChainLink {
                    object_seq: start_seq,
                    epoch,
                }),
                start.prev
            );
        }
    }

    #[tokio::test]
    async fn test_store_opens_racing_across_a_late_object_take_distinct_epochs() {
        let _serialized = SERIALIZED.lock().await;
        let object_store = memory_store();
        let io = ObjectStoreIo::new(object_store.clone(), PREFIX).unwrap();
        put_fixture(&io, 0, &[]).await;
        // Open A recovers object 0 and pauses before its start object.
        let recovered = recover(&io).await.unwrap();
        // A late object of epoch 1 lands at sequence 2, across the gap at
        // sequence 1, and open B, which lists it, completes.
        put_object_with_header(&io, chain_header(2, 1, Some((0, 1))), &[]).await;
        open(object_store, &eager()).await.stop().await.unwrap();
        let b = decode_header(&io.get(3).await.unwrap()).unwrap();
        assert_eq!(4, b.epoch);

        // Open A resumes at the sequence it recovered: the epoch follows from
        // the sequence it claims, so it differs from the epoch of open B.
        let a = start_epoch(
            &io,
            FormatVersion::V2,
            recovered.next_object_seq,
            recovered.tip,
            recovered.reclaim_boundary,
        )
        .await
        .unwrap()
        .0;
        assert_eq!(
            ChainLink {
                object_seq: 1,
                epoch: 2,
            },
            a
        );
    }

    #[tokio::test]
    async fn test_store_open_rejects_an_epoch_above_the_next_sequence() {
        let _serialized = SERIALIZED.lock().await;
        let object_store = memory_store();
        let io = ObjectStoreIo::new(object_store.clone(), PREFIX).unwrap();
        // No instance that starts at or below sequence 0 writes epoch 5.
        put_object_with_header(&io, chain_header(0, 5, None), &[]).await;
        let error = ObjectStoreLogStore::try_new(object_store, &eager(), 1, 2)
            .await
            .unwrap_err();
        assert!(
            matches!(&error, Error::CorruptedWalObject { reason, .. }
                if reason.contains("carries epoch 5, above the next sequence 1")),
            "unexpected error: {error:?}"
        );
        assert_eq!(vec![0], object_seqs(&io).await);
    }

    #[tokio::test]
    async fn test_store_open_fails_when_its_start_object_lands_with_an_unknown_outcome() {
        let _serialized = SERIALIZED.lock().await;
        let object_store = memory_store();
        let fixtures = ObjectStoreIo::new(object_store.clone(), PREFIX).unwrap();
        put_fixture(&fixtures, 0, &[]).await;
        // The start object is stored, but its create reports an error.
        let (io, _) = RecordingIo::over(object_store.clone());
        io.fail_after_next_put.store(true, Ordering::Relaxed);
        let error = open_io(io, &eager()).await.unwrap_err();
        assert!(
            matches!(error, Error::WalObjectStore { .. }),
            "unexpected error: {error:?}"
        );
        // The open does not move to another sequence.
        assert_eq!(vec![0, 1], object_seqs(&fixtures).await);
        let stored = decode_header(&fixtures.get(1).await.unwrap()).unwrap();
        assert_eq!(2, stored.epoch);

        // The next open counts the stored start object and claims a later
        // epoch.
        open(object_store, &eager()).await.stop().await.unwrap();
        let start = decode_header(&fixtures.get(2).await.unwrap()).unwrap();
        assert_eq!(3, start.epoch);
        assert_eq!(
            Some(ChainLink {
                object_seq: 1,
                epoch: 2,
            }),
            start.prev
        );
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
        assert_eq!(0, store.durable_entry_id(&provider(region_id)).unwrap());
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
            id(1, 2),
            store.durable_entry_id(&provider(region_id)).unwrap()
        );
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
        assert_eq!(0, store.durable_entry_id(&provider(region_one)).unwrap());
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
        assert_eq!(
            id(1, 1),
            store.durable_entry_id(&provider(region_one)).unwrap()
        );
        assert_eq!(0, store.durable_entry_id(&provider(region_two)).unwrap());
        assert_eq!(vec![1], collected_object_seqs(&store).await);
    }

    #[tokio::test]
    async fn test_store_enqueued_wait_ignores_later_pending_entries_of_the_region() {
        let _serialized = SERIALIZED.lock().await;
        let (store, _io, mut parked) =
            open_parking_creates(memory_store(), &enqueued(eager())).await;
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
                tokio::spawn(
                    async move { store.wait_durable(&provider(region_id), id(1, 1)).await },
                )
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
        let (store, io, mut parked) =
            open_parking_creates(memory_store(), &enqueued(eager())).await;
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
        let (store, io, mut parked) =
            open_parking_creates(memory_store(), &enqueued(eager())).await;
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
        let (store, io, mut parked) =
            open_parking_creates(memory_store(), &enqueued(eager())).await;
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
        let (store, io, mut parked) =
            open_parking_creates(memory_store(), &enqueued(manual())).await;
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

    /// The reclaim boundary in the header of the object `object_seq`.
    async fn reclaim_boundary_of(io: &dyn WalObjectIo, object_seq: u64) -> u64 {
        decode_header(&io.get(object_seq).await.unwrap())
            .unwrap()
            .reclaim_boundary
    }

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

    fn spawn_release(
        store: &Arc<ObjectStoreLogStore>,
        region_id: RegionId,
    ) -> tokio::task::JoinHandle<Result<()>> {
        let store = store.clone();
        tokio::spawn(async move { store.release_region(&provider(region_id), region_id).await })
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
    async fn test_bounded_release_timer_seals_without_appends() {
        let _serialized = SERIALIZED.lock().await;
        let store = open(
            memory_store(),
            &config(Duration::from_millis(100), u64::MAX),
        )
        .await;
        let region_id = region(1);
        store
            .release_entries(&provider(region_id), region_id, 0)
            .await
            .unwrap();
        timeout(WAIT, async {
            loop {
                let indexed = store
                    .catalog
                    .read()
                    .unwrap()
                    .objects_in_order()
                    .any(|(seq, _)| seq == 1);
                if indexed {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(
            vec![release(region_id, 0)],
            releases_of(store.io.as_ref(), 1).await
        );
        store.stop().await.unwrap();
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
    async fn test_bounded_release_retries_failed_upload() {
        let _serialized = SERIALIZED.lock().await;
        let (store, io, mut parked) = open_parking_creates(memory_store(), &manual()).await;
        let region_id = region(1);
        store
            .release_entries(&provider(region_id), region_id, 0)
            .await
            .unwrap();
        let seal = {
            let store = store.clone();
            tokio::spawn(async move { store.seal_open_batch().await })
        };
        let (seq, create) = next_parked_operation(&mut parked).await;
        assert_eq!(1, seq);
        create.send(false).unwrap();
        assert!(timeout(WAIT, seal).await.unwrap().unwrap().is_err());
        // Manual batching has no timely timer tick. Drive sealing until the
        // durable retry backoff expires and the next create is issued.
        let (seq, create) = timeout(WAIT, async {
            let mut interval = tokio::time::interval(Duration::from_millis(5));
            loop {
                tokio::select! {
                    operation = parked.recv() => break operation.unwrap(),
                    _ = interval.tick() => {
                        let (response, _) = oneshot::channel();
                        store.command_tx.send(Command::Seal { response }).await.unwrap();
                    }
                }
            }
        })
        .await
        .unwrap();
        assert_eq!(2, seq);
        create.send(true).unwrap();
        store.stop().await.unwrap();
        assert_eq!(
            vec![release(region_id, 0)],
            releases_of(io.as_ref(), seq).await
        );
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
    async fn test_store_handoff_raises_ids_above_the_bound_and_keeps_the_watermark() {
        let _serialized = SERIALIZED.lock().await;
        let object_store = memory_store();
        let config = config(MIN_FLUSH_INTERVAL, u64::MAX);
        let store = open(object_store.clone(), &config).await;
        let one = region(1);
        let first = append(&store, one, "a1").await.unwrap().last_entry_ids[&one];
        assert_eq!(id(1, 1), first);

        // A bound below the ids issued for the region hands it over too.
        store.handoff(&provider(one), 0).await.unwrap();
        // A larger bound moves the next sequence past its object, and the
        // object carrying the record is the first at that sequence. The record
        // keeps the region's watermark, which it has none of.
        let bound = id(5, 3);
        store.handoff(&provider(one), bound).await.unwrap();
        assert_eq!(
            vec![release(one, 0)],
            releases_of(store.io.as_ref(), 6).await
        );
        assert_eq!(None, watermark(&store, one));
        assert_eq!(
            expected_entries(one, &[(first, "a1")]),
            read_entries(&store, one, 0).await
        );
        store.stop().await.unwrap();
        assert!(matches!(
            store.handoff(&provider(one), bound).await,
            Err(Error::ObjectStoreWalStopped { .. })
        ));

        // A store opened later, whose newest object is the record's, holds
        // the history through the bound, assigns ids above it and still reads
        // the region's entries.
        let store = open(object_store, &config).await;
        assert_eq!(None, missing_history(&store, one, bound).await);
        let next = append(&store, one, "a3").await.unwrap().last_entry_ids[&one];
        assert!(next > bound, "{next} is not above {bound}");
        assert_eq!(first, read_entries(&store, one, 0).await[0].entry_id());
        store.stop().await.unwrap();
    }

    #[tokio::test]
    async fn test_store_handoff_records_the_current_watermark_of_the_region() {
        let _serialized = SERIALIZED.lock().await;
        let store = open(memory_store(), &config(MIN_FLUSH_INTERVAL, u64::MAX)).await;
        let one = region(1);
        let first = append(&store, one, "a1").await.unwrap().last_entry_ids[&one];
        let second = append(&store, one, "a2").await.unwrap().last_entry_ids[&one];
        store.obsolete(&provider(one), one, first).await.unwrap();
        assert_eq!(Some(first), watermark(&store, one));

        // Each hand-off records the watermark, not its bound, and the entry
        // above the watermark stays readable.
        let bound = id(5, 3);
        store.handoff(&provider(one), bound).await.unwrap();
        assert_eq!(
            vec![release(one, first)],
            releases_of(store.io.as_ref(), 6).await
        );
        let bound = id(7, 1);
        store.handoff(&provider(one), bound).await.unwrap();
        assert_eq!(
            vec![release(one, first)],
            releases_of(store.io.as_ref(), 8).await
        );
        assert_eq!(Some(first), watermark(&store, one));
        assert_eq!(
            expected_entries(one, &[(second, "a2")]),
            read_entries(&store, one, 0).await
        );
        store.stop().await.unwrap();
    }

    #[tokio::test]
    async fn test_store_handoff_admitted_after_stop_began_keeps_nothing() {
        let _serialized = SERIALIZED.lock().await;
        for poisoned in [false, true] {
            let store = open(memory_store(), &manual()).await;
            let one = region(1);
            // Stop sets its flag before the actor handles a command, so a
            // hand-off the actor handles after that fails as stopped, also on a
            // poisoned store, and keeps no floor, record or waiter.
            let (stopped, next_object_seq, records, waiters) =
                inspect_actor(&store, move |actor| {
                    if poisoned {
                        set_terminal(
                            &actor.terminal_error,
                            WalObjectSequenceExhaustedSnafu {
                                last_object_seq: 1_u64,
                            }
                            .build(),
                        );
                    }
                    let next_object_seq = actor.next_object_seq;
                    actor.stopped.store(true, Ordering::Release);
                    let result = actor.handle_handoff(one, id(9, 1));
                    actor.stopped.store(false, Ordering::Release);
                    (
                        matches!(result, Err(Error::ObjectStoreWalStopped { .. })),
                        actor.next_object_seq == next_object_seq,
                        actor.pending_releases.len(),
                        actor.handoff_waiters.len(),
                    )
                })
                .await;
            assert!(stopped, "poisoned: {poisoned}");
            assert!(next_object_seq);
            assert_eq!(0, records);
            assert_eq!(0, waiters);
            let _ = store.stop().await;
        }
    }

    #[tokio::test]
    async fn test_store_handoff_starts_the_region_history_on_a_prefix_found_empty() {
        let _serialized = SERIALIZED.lock().await;
        let store = open(memory_store(), &config(MIN_FLUSH_INTERVAL, u64::MAX)).await;
        let (one, two) = (region(1), region(2));
        let bound = id(9, 1);
        store.handoff(&provider(one), bound).await.unwrap();

        // The store accepts the history of the region handed over to it,
        // though it found its prefix empty, and only that one. The record
        // object reclaims the start object, and the store goes on taking
        // appends.
        assert_eq!(None, missing_history(&store, one, bound).await);
        assert!(missing_history(&store, two, 0).await.is_some());
        assert_eq!(vec![10], collected_object_seqs(&store).await);
        append(&store, two, "b1").await.unwrap();
        store.stop().await.unwrap();
    }

    #[tokio::test]
    async fn test_store_handoffs_in_one_interval_share_an_object() {
        let _serialized = SERIALIZED.lock().await;
        let store = open(memory_store(), &manual()).await;
        let (one, two) = (region(1), region(2));
        let handoffs = [one, two].map(|region_id| {
            let store = store.clone();
            tokio::spawn(async move { store.handoff(&provider(region_id), 0).await })
        });
        wait_for_handoff_waiters(&store, 2).await;
        assert!(handoffs.iter().all(|handoff| !handoff.is_finished()));

        store.seal_open_batch().await.unwrap();
        for handoff in handoffs {
            handoff.await.unwrap().unwrap();
        }
        assert_eq!(vec![1], collected_object_seqs(&store).await);
        assert_eq!(
            vec![release(one, 0), release(two, 0)],
            releases_of(store.io.as_ref(), 1).await
        );
        store.stop().await.unwrap();
    }

    /// A hand-off whose floor must pass ids in the open batch seals that batch
    /// first: an id of another region under the given bound, or an id issued
    /// to the region itself, whose largest issued id then is the bound. The
    /// record goes into the first object above the bound.
    #[tokio::test]
    async fn test_store_handoff_seals_the_open_batch_below_the_floor() {
        let _serialized = SERIALIZED.lock().await;
        let (one, two) = (region(1), region(2));
        // The appended region, the hand-off's entry id, the bound it returns
        // and the object of its record.
        for (appended_region, entry_id, bound, record_seq) in
            [(two, id(5, 1), id(5, 1), 6), (one, 0, id(1, 1), 2)]
        {
            let store = open(memory_store(), &manual()).await;
            // The append waits in the open batch under sequence 1.
            let [appended] = spawn_appends(&store, appended_region, 1)
                .await
                .try_into()
                .unwrap();
            let handoff = {
                let store = store.clone();
                tokio::spawn(async move { store.handoff(&provider(one), entry_id).await })
            };
            wait_for_handoff_waiters(&store, 1).await;
            // The hand-off's own seal created the object of the append.
            let appended = timeout(WAIT, appended).await.unwrap().unwrap().unwrap();
            assert_eq!(id(1, 1), appended.last_entry_ids[&appended_region]);
            store.seal_open_batch().await.unwrap();
            assert_eq!(
                bound,
                timeout(WAIT, handoff).await.unwrap().unwrap().unwrap()
            );
            assert_eq!(vec![1, record_seq], collected_object_seqs(&store).await);
            assert_eq!(
                vec![release(one, 0)],
                releases_of(store.io.as_ref(), record_seq).await
            );
            store.stop().await.unwrap();
        }
    }

    #[tokio::test]
    async fn test_store_handoff_without_io_permission_keeps_the_floor_and_the_record() {
        let _serialized = SERIALIZED.lock().await;
        let store = open(memory_store(), &manual()).await;
        let permit = Arc::new(TestIoPermit::default());
        store.set_io_permit(permit.clone()).unwrap();
        let one = region(1);
        let bound = id(5, 1);
        let error = store.handoff(&provider(one), bound).await.unwrap_err();
        assert!(
            matches!(error, Error::ObjectStoreWalLeaseExpired { .. }),
            "unexpected error: {error:?}"
        );
        assert!(error.retry_hint().is_retryable());

        // Once permission returns, the record goes into an object above the
        // bound, and later ids of the region are above it too.
        permit.0.store(true, Ordering::Release);
        store.seal_open_batch().await.unwrap();
        assert_eq!(
            vec![release(one, 0)],
            releases_of(store.io.as_ref(), 6).await
        );
        let [append_one] = spawn_appends(&store, one, 1).await.try_into().unwrap();
        store.seal_open_batch().await.unwrap();
        let next = timeout(WAIT, append_one)
            .await
            .unwrap()
            .unwrap()
            .unwrap()
            .last_entry_ids[&one];
        assert!(next > bound, "{next} is not above {bound}");
        store.stop().await.unwrap();
    }

    #[tokio::test]
    async fn test_store_enqueued_handoff_behind_an_open_batch_without_io_permission_keeps_the_floor()
     {
        let _serialized = SERIALIZED.lock().await;
        let store = open(memory_store(), &enqueued(manual())).await;
        let permit = Arc::new(TestIoPermit(AtomicBool::new(true)));
        store.set_io_permit(permit.clone()).unwrap();
        let (one, two) = (region(1), region(2));
        // Acknowledged on admission, the entry stays in the open batch under
        // sequence 1.
        let appended = append(&store, two, "b1").await.unwrap().last_entry_ids[&two];
        assert_eq!(id(1, 1), appended);
        permit.0.store(false, Ordering::Release);
        let bound = id(5, 1);
        let error = store.handoff(&provider(one), bound).await.unwrap_err();
        assert!(
            matches!(error, Error::ObjectStoreWalLeaseExpired { .. }),
            "unexpected error: {error:?}"
        );
        assert!(error.retry_hint().is_retryable());
        // Retries keep one deferred bound per region, the largest.
        let largest = id(9, 1);
        for retry in [bound, largest, bound] {
            assert!(store.handoff(&provider(one), retry).await.is_err());
        }
        assert_eq!(
            vec![(one, largest)],
            inspect_actor(&store, |actor| actor
                .deferred_handoffs
                .iter()
                .map(|(region_id, bound)| (*region_id, *bound))
                .collect::<Vec<_>>())
            .await
        );
        let bound = largest;

        // Once permission returns, the open batch is sealed under its own
        // sequence and the record goes into the first object above the
        // bound, without another hand-off.
        permit.0.store(true, Ordering::Release);
        store.seal_open_batch().await.unwrap();
        store.seal_open_batch().await.unwrap();
        assert_eq!(
            vec![release(one, 0)],
            releases_of(store.io.as_ref(), 10).await
        );
        assert_eq!(
            expected_entries(two, &[(appended, "b1")]),
            read_entries(&store, two, 0).await
        );
        let next = append(&store, one, "a1").await.unwrap().last_entry_ids[&one];
        assert!(next > bound, "{next} is not above {bound}");
        store.stop().await.unwrap();
    }

    #[tokio::test]
    async fn test_store_cancelled_handoffs_leave_at_most_one_closed_waiter() {
        let _serialized = SERIALIZED.lock().await;
        let store = open(memory_store(), &manual()).await;
        let one = region(1);
        // Each caller stops waiting before the record's object is sealed; each
        // admission drops the closed waiters before it, so only the last one
        // is left.
        let (waiters, records) = inspect_actor(&store, move |actor| {
            for _ in 0..3 {
                drop(actor.handle_handoff(one, id(5, 1)).unwrap());
            }
            (actor.handoff_waiters.len(), actor.pending_releases.len())
        })
        .await;
        assert_eq!((1, 1), (waiters, records));
        store.stop().await.unwrap();
    }

    /// A durable hand-off whose record was not yet sealed into a batch when
    /// stop begins is sealed into stop's last object and gets that object's
    /// outcome: success with its record, or stopped if the create fails.
    #[tokio::test]
    async fn test_store_pending_handoff_at_stop_gets_the_last_object() {
        let _serialized = SERIALIZED.lock().await;
        for fail in [false, true] {
            let store = open(memory_store(), &manual()).await;
            let one = region(1);
            let handoff = {
                let store = store.clone();
                tokio::spawn(async move { store.handoff(&provider(one), 0).await })
            };
            wait_for_handoff_waiters(&store, 1).await;
            store.hold_creates();
            let stop = {
                let store = store.clone();
                tokio::spawn(async move { store.stop().await })
            };
            store.wait_for_parked_creates(1).await.unwrap();
            assert!(!handoff.is_finished());
            if fail {
                store.fail_creates();
            }
            store.release_creates();
            let handoff = timeout(WAIT, handoff).await.unwrap().unwrap();
            let stopped = timeout(WAIT, stop).await.unwrap().unwrap();
            if fail {
                assert!(
                    matches!(handoff, Err(Error::ObjectStoreWalStopped { .. })),
                    "{handoff:?}"
                );
                // Stop reports the record it lost.
                assert!(stopped.is_err());
            } else {
                handoff.unwrap();
                stopped.unwrap();
                assert_eq!(
                    vec![release(one, 0)],
                    releases_of(store.io.as_ref(), 1).await
                );
            }
        }
    }

    #[tokio::test]
    async fn test_store_deferred_handoff_sealed_after_stop_began_keeps_no_record() {
        let _serialized = SERIALIZED.lock().await;
        let store = open(memory_store(), &enqueued(manual())).await;
        let permit = Arc::new(TestIoPermit(AtomicBool::new(true)));
        store.set_io_permit(permit.clone()).unwrap();
        let (one, two) = (region(1), region(2));
        append(&store, two, "b1").await.unwrap();
        permit.0.store(false, Ordering::Release);
        assert!(store.handoff(&provider(one), id(5, 1)).await.is_err());
        permit.0.store(true, Ordering::Release);
        // A seal after stop began moves no deferred floor, so it keeps no record.
        let records = inspect_actor(&store, |actor| {
            actor.stopped.store(true, Ordering::Release);
            actor.flush_open_batch();
            actor.stopped.store(false, Ordering::Release);
            actor.pending_releases.len()
        })
        .await;
        assert_eq!(0, records);
        store.stop().await.unwrap();
    }

    #[tokio::test]
    async fn test_store_durable_handoff_behind_an_open_batch_without_io_permission_keeps_the_floor()
    {
        let _serialized = SERIALIZED.lock().await;
        let store = open(memory_store(), &manual()).await;
        let permit = Arc::new(TestIoPermit(AtomicBool::new(true)));
        store.set_io_permit(permit.clone()).unwrap();
        let (one, two) = (region(1), region(2));
        // The append waits in the open batch under sequence 1.
        let appended = spawn_appends(&store, two, 1).await.pop().unwrap();
        permit.0.store(false, Ordering::Release);
        let bound = id(5, 1);
        let error = store.handoff(&provider(one), bound).await.unwrap_err();
        assert!(
            matches!(error, Error::ObjectStoreWalLeaseExpired { .. }),
            "unexpected error: {error:?}"
        );
        assert!(error.retry_hint().is_retryable());
        // Losing permission rolled the open batch back.
        assert!(timeout(WAIT, appended).await.unwrap().unwrap().is_err());

        // Once permission returns, the record goes into the first object
        // above the bound without another hand-off or append.
        permit.0.store(true, Ordering::Release);
        store.seal_open_batch().await.unwrap();
        assert_eq!(
            vec![release(one, 0)],
            releases_of(store.io.as_ref(), 6).await
        );
        let next = spawn_appends(&store, one, 1).await.pop().unwrap();
        store.seal_open_batch().await.unwrap();
        let next = timeout(WAIT, next)
            .await
            .unwrap()
            .unwrap()
            .unwrap()
            .last_entry_ids[&one];
        assert!(next > bound, "{next} is not above {bound}");
        store.stop().await.unwrap();
    }

    #[tokio::test]
    async fn test_store_handoff_fails_while_the_store_is_failing_and_keeps_the_floor() {
        let _serialized = SERIALIZED.lock().await;
        let (store, io, mut parked) =
            open_parking_creates(memory_store(), &enqueued(manual())).await;
        let (one, two, three) = (region(1), region(2), region(3));
        let appended = append(&store, two, "b1").await.unwrap().last_entry_ids[&two];
        let sealed = {
            let store = store.clone();
            tokio::spawn(async move { store.seal_open_batch().await })
        };
        let (object_seq, create) = next_parked_operation(&mut parked).await;
        assert_eq!(1, object_seq);
        let (one_bound, three_bound) = (id(5, 1), id(7, 1));
        let waiting = {
            let store = store.clone();
            tokio::spawn(async move { store.handoff(&provider(one), one_bound).await })
        };
        wait_for_handoff_waiters(&store, 1).await;

        // The refused create makes the store fail: the waiting hand-off and
        // one admitted afterwards fail at once.
        io.creates_refused.store(true, Ordering::SeqCst);
        create.send(false).unwrap();
        let error = timeout(WAIT, waiting).await.unwrap().unwrap().unwrap_err();
        assert_rejected(&error, ErrorKind::PermissionDenied);
        let error = store
            .handoff(&provider(three), three_bound)
            .await
            .unwrap_err();
        assert_rejected(&error, ErrorKind::PermissionDenied);

        // Once a create succeeds, both records go into the first object above
        // both bounds without another hand-off, and later ids are above them.
        io.creates_refused.store(false, Ordering::SeqCst);
        let (object_seq, create) = next_parked_operation(&mut parked).await;
        assert_eq!(1, object_seq);
        create.send(true).unwrap();
        timeout(WAIT, sealed).await.unwrap().unwrap().unwrap();
        assert_eq!(0, failing_stores());
        assert_eq!(
            expected_entries(two, &[(appended, "b1")]),
            read_entries(&store, two, 0).await
        );
        let sealed = {
            let store = store.clone();
            tokio::spawn(async move { store.seal_open_batch().await })
        };
        let (object_seq, create) = next_parked_operation(&mut parked).await;
        assert_eq!(8, object_seq);
        create.send(true).unwrap();
        timeout(WAIT, sealed).await.unwrap().unwrap().unwrap();
        assert_eq!(
            vec![release(one, 0), release(three, 0)],
            releases_of(io.as_ref(), 8).await
        );
        io.creates_parked.store(false, Ordering::SeqCst);
        let next = append(&store, one, "a1").await.unwrap().last_entry_ids[&one];
        assert!(next > three_bound, "{next} is not above {three_bound}");
        store.stop().await.unwrap();
    }

    #[tokio::test]
    async fn test_store_handoff_waiting_for_its_object_fails_when_io_permission_is_lost() {
        let _serialized = SERIALIZED.lock().await;
        let store = open(memory_store(), &manual()).await;
        let permit = Arc::new(TestIoPermit(AtomicBool::new(true)));
        store.set_io_permit(permit.clone()).unwrap();
        let one = region(1);
        let bound = id(5, 1);
        let handoff = {
            let store = store.clone();
            tokio::spawn(async move { store.handoff(&provider(one), bound).await })
        };
        wait_for_handoff_waiters(&store, 1).await;

        // The hand-off fails as soon as the store loses permission, and its
        // record goes above the bound once permission returns.
        permit.0.store(false, Ordering::Release);
        assert!(store.seal_open_batch().await.is_err());
        let error = timeout(WAIT, handoff).await.unwrap().unwrap().unwrap_err();
        assert!(error.retry_hint().is_retryable(), "{error:?}");
        assert!(
            format!("{error:?}").contains("node lease is unavailable or expired"),
            "unexpected error: {error:?}"
        );
        permit.0.store(true, Ordering::Release);
        store.seal_open_batch().await.unwrap();
        assert_eq!(
            vec![release(one, 0)],
            releases_of(store.io.as_ref(), 6).await
        );
        store.stop().await.unwrap();
    }

    #[tokio::test]
    async fn test_store_enqueued_handoff_answers_once_its_object_is_durable() {
        let _serialized = SERIALIZED.lock().await;
        let store = open(memory_store(), &enqueued(manual())).await;
        let one = region(1);
        store.hold_creates();
        let handoff = {
            let store = store.clone();
            tokio::spawn(async move { store.handoff(&provider(one), 0).await })
        };
        wait_for_handoff_waiters(&store, 1).await;
        let seal = {
            let store = store.clone();
            tokio::spawn(async move { store.seal_open_batch().await })
        };
        store.wait_for_parked_creates(1).await.unwrap();
        assert!(!handoff.is_finished());

        store.release_creates();
        timeout(WAIT, seal).await.unwrap().unwrap().unwrap();
        timeout(WAIT, handoff).await.unwrap().unwrap().unwrap();
        store.stop().await.unwrap();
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

        fn prefix(&self) -> &str {
            self.inner.prefix()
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

        fn prefix(&self) -> &str {
            self.inner.prefix()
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
                    return Err(object_store::Error::new(
                        ErrorKind::PermissionDenied,
                        "access denied",
                    )
                    .set_persistent())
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

        fn prefix(&self) -> &str {
            self.inner.prefix()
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

    /// Measurements of costs that grow with the catalog or the prefix,
    /// taken through the store. They are ignored by default and print what
    /// they measure; run them with `--run-ignored only` and `--no-capture`,
    /// preferably with `--cargo-profile release`.
    #[allow(clippy::print_stdout)]
    mod measurements {
        use super::*;

        /// Times every watermark update while one object holds a segment of
        /// each region and the regions are flushed in region id order, so
        /// each update leaves the next region as the first live segment of
        /// that object. An update is timed as the caller of `obsolete` sees
        /// it, which includes the round trip of its command to the actor.
        #[tokio::test]
        #[ignore]
        async fn measure_watermark_updates_over_one_shared_object() {
            let _serialized = SERIALIZED.lock().await;
            for regions in [1_000, 5_000, 10_000, 20_000] {
                let store = open_with_one_shared_object(regions).await;
                let mut pauses = Vec::with_capacity(regions as usize);
                for number in 1..=regions {
                    let region_id = region(number);
                    let started_at = Instant::now();
                    store
                        .obsolete(&provider(region_id), region_id, id(1, 1))
                        .await
                        .unwrap();
                    pauses.push(started_at.elapsed());
                }
                // The next object carries the boundary past every flushed
                // object.
                append(&store, region(regions + 1), "b").await.unwrap();
                assert_eq!(vec![2], collected_object_seqs(&store).await);
                print_pauses("watermark updates", regions, pauses);
                store.stop().await.unwrap();
            }
        }

        /// Times the steps the actor takes for each of the same watermark
        /// updates that depend on the catalog, recording the watermark and
        /// recomputing the reclaim boundary, without the round trip: the
        /// store is stopped first and the steps run on its catalog.
        #[tokio::test]
        #[ignore]
        async fn measure_actor_watermark_steps_over_one_shared_object() {
            let _serialized = SERIALIZED.lock().await;
            for regions in [1_000, 5_000, 10_000, 20_000] {
                let store = open_with_one_shared_object(regions).await;
                store.stop().await.unwrap();
                let mut boundary = 0;
                let mut pauses = Vec::with_capacity(regions as usize);
                for number in 1..=regions {
                    let started_at = Instant::now();
                    record_obsolete(&store.catalog, region(number), id(1, 1));
                    boundary = store.catalog.read().unwrap().reclaim_boundary(boundary);
                    pauses.push(started_at.elapsed());
                }
                assert_eq!(2, boundary);
                print_pauses("actor watermark steps", regions, pauses);
            }
        }

        /// Opens a store whose object 1 holds one segment of each of
        /// `regions` regions.
        async fn open_with_one_shared_object(regions: u32) -> Arc<ObjectStoreLogStore> {
            let store = open(memory_store(), &eager()).await;
            let entries = (1..=regions)
                .map(|number| entry(&store, region(number), "a"))
                .collect();
            store.append_batch(entries).await.unwrap();
            store
        }

        fn print_pauses(label: &str, regions: u32, mut pauses: Vec<Duration>) {
            let total = pauses.iter().sum::<Duration>();
            pauses.sort_unstable();
            let micros = |pause: Duration| pause.as_secs_f64() * 1e6;
            println!(
                "{label}: regions={regions} total_ms={:.3} mean_us={:.3} p50_us={:.3} p99_us={:.3} max_us={:.3}",
                total.as_secs_f64() * 1e3,
                micros(total) / pauses.len() as f64,
                micros(pauses[pauses.len() / 2]),
                micros(pauses[pauses.len() * 99 / 100]),
                micros(pauses[pauses.len() - 1]),
            );
        }

        /// Times 100 reads of the last ten objects of a region that holds a
        /// segment in every retained object, and 100 lookups of those objects
        /// in the catalog alone.
        #[tokio::test]
        #[ignore]
        async fn measure_tail_reads_over_retained_objects() {
            let _serialized = SERIALIZED.lock().await;
            let region_id = region(1);
            for objects in [10_000, 100_000, 1_000_000] {
                let object_store = memory_store();
                let io = ObjectStoreIo::new(object_store.clone(), PREFIX).unwrap();
                futures::stream::iter(0..objects)
                    .for_each_concurrent(RECOVERY_CONCURRENCY, |object_seq| {
                        let io = &io;
                        async move {
                            let header = Header {
                                version: FormatVersion::V1,
                                object_seq,
                                epoch: 1,
                                prev: object_seq.checked_sub(1).map(|prev| ChainLink {
                                    object_seq: prev,
                                    epoch: 1,
                                }),
                                reclaim_boundary: 0,
                            };
                            let record = Record {
                                region_id,
                                entry_id: id(object_seq, 1),
                                payload: Bytes::from_static(b"a"),
                            };
                            put_object_with_header(io, header, &[record]).await;
                        }
                    })
                    .await;
                let store = open(object_store, &eager()).await;
                let start = id(objects - 10, 1);

                let started_at = Instant::now();
                for _ in 0..100 {
                    assert_eq!(10, read_entries(&store, region_id, start).await.len());
                }
                let reads = started_at.elapsed();
                let started_at = Instant::now();
                for _ in 0..100 {
                    let catalog = store.catalog.read().unwrap();
                    let found = catalog
                        .objects_for_entry_range(region_id, start, EntryId::MAX)
                        .unwrap();
                    assert_eq!(10, found.len());
                }
                let lookups = started_at.elapsed();
                println!(
                    "tail reads: objects={objects} read_100_ms={:.3} lookup_100_ms={:.3}",
                    reads.as_secs_f64() * 1e3,
                    lookups.as_secs_f64() * 1e3,
                );
                store.stop().await.unwrap();
            }
        }

        /// Object access that counts the reads of whole objects and of byte
        /// ranges.
        struct CountingIo {
            inner: ObjectStoreIo,
            gets: AtomicUsize,
            range_gets: AtomicUsize,
        }

        #[async_trait::async_trait]
        impl WalObjectRead for CountingIo {
            async fn get(&self, object_seq: u64) -> Result<Bytes> {
                self.gets.fetch_add(1, Ordering::Relaxed);
                self.inner.get(object_seq).await
            }

            async fn get_range(&self, object_seq: u64, offset: u64, len: u64) -> Result<Bytes> {
                self.range_gets.fetch_add(1, Ordering::Relaxed);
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

            fn prefix(&self) -> &str {
                self.inner.prefix()
            }
        }

        #[async_trait::async_trait]
        impl WalObjectIo for CountingIo {
            async fn put_if_absent(&self, object_seq: u64, content: Bytes) -> Result<PutResult> {
                self.inner.put_if_absent(object_seq, content).await
            }

            async fn delete(&self, object_seq: u64) -> Result<()> {
                self.inner.delete(object_seq).await
            }

            fn list_ahead(&self) -> BoxStream<'_, Result<ListedObject>> {
                self.inner.list_ahead()
            }
        }

        /// The object store a measurement of recovery runs on: a fresh root
        /// in the bucket the `GT_S3_*` variables name when they are set, an
        /// in-memory store otherwise.
        fn measured_object_store() -> (ObjectStore, &'static str) {
            let Ok(bucket) = std::env::var("GT_S3_BUCKET") else {
                return (memory_store(), "memory");
            };
            let variable = |name: &str| std::env::var(name).unwrap();
            let mut builder = object_store::services::S3::default()
                .root(&format!("measurements/{}", uuid::Uuid::new_v4()))
                .bucket(&bucket)
                .region(&variable("GT_S3_REGION"))
                .access_key_id(&variable("GT_S3_ACCESS_KEY_ID"))
                .secret_access_key(&variable("GT_S3_ACCESS_KEY"));
            if let Ok(endpoint) = std::env::var("GT_S3_ENDPOINT_URL") {
                builder = builder.endpoint(&endpoint);
            }
            (ObjectStore::new(builder).unwrap(), "s3")
        }

        /// Counts the reads of a recovery over a prefix where every dropped
        /// region left its release record in an object of its own, while one
        /// region still holds the boundary at the object of the first
        /// entries, and times the recovery.
        #[tokio::test]
        #[ignore]
        async fn measure_recovery_of_dropped_regions() {
            let _serialized = SERIALIZED.lock().await;
            for regions in [1_000, 4_000] {
                let (object_store, storage) = measured_object_store();
                let store = open(object_store.clone(), &eager()).await;
                let entries = (1..=regions + 1)
                    .map(|number| entry(&store, region(number), "a"))
                    .collect();
                store.append_batch(entries).await.unwrap();
                for number in 1..=regions {
                    let region_id = region(number);
                    store
                        .obsolete_all(&provider(region_id), region_id)
                        .await
                        .unwrap();
                }
                store.stop().await.unwrap();

                let io = Arc::new(CountingIo {
                    inner: ObjectStoreIo::new(object_store, PREFIX).unwrap(),
                    gets: AtomicUsize::new(0),
                    range_gets: AtomicUsize::new(0),
                });
                let objects = io.list().await.unwrap().len();
                let started_at = Instant::now();
                let store = open_over(io.clone(), &eager()).await;
                let elapsed = started_at.elapsed();
                for number in 1..=regions {
                    assert_eq!(Some(EntryId::MAX), watermark(&store, region(number)));
                }
                assert_eq!(None, watermark(&store, region(regions + 1)));
                println!(
                    "recovery of dropped regions: storage={storage} regions={regions} objects={objects} gets={} range_gets={} recovery_ms={:.3}",
                    io.gets.load(Ordering::Relaxed),
                    io.range_gets.load(Ordering::Relaxed),
                    elapsed.as_secs_f64() * 1e3,
                );
                store.stop().await.unwrap();
            }
        }
    }

    /// Drives every outcome of a conditional create and every failure of the
    /// object store access through the store, one case per fault, and checks
    /// that every row of the *Failure matrix* has one.
    mod fault_matrix {
        use object_store::layers::mock::MockLayerBuilder;
        use prometheus::Histogram;

        use super::*;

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
            fn since(
                histogram: &Histogram,
                before: (f64, u64),
                held: Duration,
                elapsed: Duration,
            ) -> Self {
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
            let (store, io, mut parked) =
                open_parking_creates(memory_store(), &enqueued(eager())).await;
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
            let (store, io, mut parked) =
                open_parking_creates(memory_store(), &enqueued(eager())).await;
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
                let (store, io, mut parked) =
                    open_parking_creates(object_store.clone(), &config).await;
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
            let (store, io, mut parked) =
                open_parking_creates(memory_store(), &enqueued(eager())).await;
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
            assert_eq!(0, store.durable_entry_id(&provider(region_id)).unwrap());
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
            let (store, io, mut parked) =
                open_parking_creates(memory_store(), &enqueued(manual())).await;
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
            let (store, io, mut parked) =
                open_parking_creates(memory_store(), &enqueued(eager())).await;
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
            assert_eq!(0, store.durable_entry_id(&provider(region_id)).unwrap());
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
            let (store, io, mut parked) =
                open_parking_creates(memory_store(), &enqueued(eager())).await;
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
                tokio::spawn(
                    async move { store.wait_durable(&provider(region_id), id(1, 1)).await },
                )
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
                matches!(unwrap_shared(&error), Error::StaleWalObject { .. }),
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
            assert_eq!(Some(&id(2, 1)), response.last_entry_ids.get(&region_id));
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
                let (store, io, mut parked) =
                    open_parking_creates(object_store.clone(), &eager()).await;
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
                assert!(store.latest_entry_id(&provider(region_id)).is_err());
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
            let (store, io, mut parked) =
                open_parking_creates(object_store.clone(), &eager()).await;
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
        async fn open_meeting(
            object_store: &ObjectStore,
            late: Bytes,
        ) -> Result<Arc<ObjectStoreLogStore>> {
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
            let object_store = memory_store();
            put_object(&object_store, 0, region(1), &[id(3, 1), id(3, 2)]).await;
            put_object(&object_store, 1, region(1), &[id(2, 1)]).await;
            let io = Arc::new(ObjectStoreIo::new(object_store, PREFIX).unwrap());
            let path = io.object_path(1);
            assert_recovery_abandoned(
                io.clone(),
                &[0, 1],
                |error| {
                    matches!(error, Error::InvalidWalObject { path: actual, source, .. }
                        if *actual == path && matches!(**source, Error::CorruptedWalObject { .. }))
                },
                RetryHint::NonRetryable,
            )
            .await;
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
                    object_bytes: object_bytes_of(&[(other, "b1"), (region_id, "a1")])
                        + one_entry_object(),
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
            wait_until(|| {
                Counters::since(before).created_objects == MAX_IN_FLIGHT_CREATES as u64 - 1
            })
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
            let (store, io, mut parked) =
                open_parking_creates(object_store.clone(), &eager()).await;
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
    }
}
