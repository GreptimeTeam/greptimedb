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
            .field("on_corrupted_segment", &self.config.on_corrupted_segment)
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

    fn durable_entry_id_of(&self, region_id: RegionId) -> EntryId {
        let catalog = self.catalog.read().unwrap_or_else(PoisonError::into_inner);
        catalog.region_max_entry_id(region_id).unwrap_or(0)
    }

    /// Fences the creates of sealed batches and the deletes of garbage
    /// collection with `permit`. The delete of the start object, once the store
    /// gives it up over a missing history, is not fenced.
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
    ) -> SendableRegionEntryStream<'static, Entry, Error> {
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
                        catalog.objects_for_entry_range(region_id, start_entry_id, max_entry_id);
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
        let on_corrupted_segment = self.config.on_corrupted_segment;
        let wal_holes = self.wal_holes.clone();
        let prefetch_budget = self.read_prefetch_budget.clone();
        Box::pin(stream! {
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
        })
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
async fn wait_for_count(counter: &watch::Receiver<usize>, expected: usize) -> Result<()> {
    counter
        .clone()
        .wait_for(|count| *count >= expected)
        .await
        .ok()
        .map(|_| ())
        .context(ObjectStoreWalStoppedSnafu)
}

#[cfg(any(test, feature = "testing"))]
impl ObjectStoreLogStore {
    /// Waits until the actor has admitted at least `expected` append calls
    /// since the store was built.
    pub async fn wait_for_admitted_appends(&self, expected: usize) -> Result<()> {
        wait_for_count(&self.admitted_appends, expected).await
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
        wait_for_count(&self.parked_creates, expected).await
    }

    /// Waits until at least `expected` calls of
    /// [`wait_durable`](LogStore::wait_durable) have had to wait for an entry
    /// that is not durable since the store was built.
    pub async fn wait_for_durability_waits(&self, expected: usize) -> Result<()> {
        wait_for_count(&self.durability_waits, expected).await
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
            .objects_for_entry_range(region_id, 0, EntryId::MAX)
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
        let mut entries = self.read_segments(regions, prefetch::READ_PREFETCH_DEPTH);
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
        let entries = self.read_segments(checked_regions, prefetch::REGIONS_PREFETCH_DEPTH);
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

    /// Returns the largest entry id of the provider's region whose object is
    /// durable and indexed, or zero for a region without such entries. In the
    /// `enqueued` acknowledgement mode an entry id that an append returned
    /// stays above this value until the object holding it is created.
    fn latest_entry_id(&self, provider: &Provider) -> Result<EntryId> {
        self.check_terminal()?;
        let region_id = self.region_of(provider)?;
        Ok(self.durable_entry_id_of(region_id))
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
        if !self.config.accept_missing_history {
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
mod tests;
