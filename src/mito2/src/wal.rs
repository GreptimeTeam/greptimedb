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

//! Write ahead log of the engine.

pub mod encoder;
pub(crate) mod entry_distributor;
pub(crate) mod entry_reader;
pub(crate) mod raw_entry_reader;

use std::collections::HashMap;
use std::mem;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use api::v1::WalEntry;
use common_error::ext::BoxedError;
use common_telemetry::debug;
use encoder::WalEntryEncoder;
use entry_reader::NoopEntryReader;
use futures::future::BoxFuture;
use futures::stream::BoxStream;
use futures::{StreamExt, TryStreamExt};
use snafu::{OptionExt, ResultExt};
#[cfg(test)]
use store_api::logstore::AppendBatchResponse;
use store_api::logstore::entry::Entry;
use store_api::logstore::provider::Provider;
use store_api::logstore::{AppendTicket, LogStore, WalReadUpperBound};
use store_api::storage::RegionId;
use tokio::sync::watch;

use crate::error::{
    BuildEntrySnafu, CheckWalHistorySnafu, DeleteWalSnafu, HandoffWalSnafu, ReadNodeWalSnafu,
    RemoteWalUnsupportedSnafu, ResolveWalProviderSnafu, Result, WaitWalDurableSnafu, WriteWalSnafu,
};
use crate::manifest::action::PendingTail;
use crate::wal::entry_reader::{LogStoreEntryReader, WalEntryReader, decode_raw_entry};
use crate::wal::raw_entry_reader::{LogStoreRawEntryReader, RegionRawEntryReader};

/// WAL entry id.
pub type EntryId = store_api::logstore::entry::Id;
/// A stream that yields tuple of WAL entry id and corresponding entry.
pub type WalEntryStream<'a> = BoxStream<'a, Result<(EntryId, WalEntry)>>;

/// The entry id through which the WAL of a region can be released on this node.
///
/// The region may still have to recover [PendingTail]s at or below its flushed entry id, so every
/// release has to state what happens to them.
#[derive(Debug, Clone, Copy)]
pub(crate) struct WalRelease(EntryId);

impl WalRelease {
    /// Releases entries through `upto`, but none of a pending tail of node `node_id`.
    pub(crate) fn keeping_tails(
        pending_tails: &[PendingTail],
        node_id: Option<u64>,
        upto: EntryId,
    ) -> Self {
        let upto = pending_tails
            .iter()
            .filter(|tail| Some(tail.node_id) == node_id)
            .map(|tail| tail.after)
            .fold(upto, EntryId::min);
        Self(upto)
    }

    /// Releases entries through `upto`, including those of pending tails. Only for a region that
    /// is never recovered again.
    pub(crate) fn discarding_tails(upto: EntryId) -> Self {
        Self(upto)
    }

    /// Returns the last entry id to release.
    pub(crate) fn upto(self) -> EntryId {
        self.0
    }
}

/// Waits until the WAL of one region is durable through an entry id.
///
/// A flush calls it before it records an entry id as flushed in the manifest:
/// a log store that acknowledges an append before its entries are durable
/// hands out entry ids that a crash can lose, and a manifest watermark that
/// names such an id would skip the entries assigned again after a restart.
/// A catchup from a remote WAL calls it before it replays, so the entries the
/// region acknowledged on this node are durable before the replay reads the WAL.
/// [`MitoEngine::wait_region_durable`](crate::engine::MitoEngine::wait_region_durable)
/// exposes it to callers outside the engine.
#[derive(Clone)]
pub(crate) struct DurabilityBarrier(
    Arc<dyn Fn(EntryId) -> BoxFuture<'static, Result<()>> + Send + Sync>,
);

impl DurabilityBarrier {
    /// Returns once the region is durable through `entry_id`.
    pub(crate) async fn wait(&self, entry_id: EntryId) -> Result<()> {
        (self.0)(entry_id).await
    }

    /// A barrier that never waits, for tests without a log store.
    #[cfg(test)]
    pub(crate) fn noop() -> Self {
        Self(Arc::new(|_| Box::pin(async { Ok(()) })))
    }
}

impl std::fmt::Debug for DurabilityBarrier {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("DurabilityBarrier")
    }
}

/// Returns the [DurabilityBarrier] of any region, without naming the type of the log store.
pub(crate) type DurabilityBarrierFactory =
    Arc<dyn Fn(RegionId, &Provider) -> DurabilityBarrier + Send + Sync>;

/// Write ahead log.
///
/// All regions in the engine shares the same WAL instance.
#[derive(Debug)]
pub struct Wal<S> {
    /// The underlying log store.
    store: Arc<S>,
    /// One pressure snapshot shared by all workers using this WAL.
    flush_candidates: Arc<Mutex<FlushCandidates>>,
}

impl<S> Wal<S> {
    /// Creates a new [Wal] from the log store.
    pub fn new(store: Arc<S>) -> Self {
        Self {
            store,
            flush_candidates: Arc::default(),
        }
    }

    pub fn store(&self) -> &Arc<S> {
        &self.store
    }
}

impl<S> Clone for Wal<S> {
    fn clone(&self) -> Self {
        Self {
            store: Arc::clone(&self.store),
            flush_candidates: self.flush_candidates.clone(),
        }
    }
}

impl<S: LogStore> Wal<S> {
    /// Resolves persisted WAL options to this node's runtime namespace.
    pub(crate) fn resolve_provider(
        &self,
        region_id: RegionId,
        provider: Provider,
    ) -> Result<Provider> {
        self.store
            .resolve_provider(provider)
            .map_err(BoxedError::new)
            .context(ResolveWalProviderSnafu { region_id })
    }

    /// Subscribes to shared WAL pressure snapshots. Notifications only advise
    /// workers to check their current region state, and never wait for flush.
    pub(crate) fn subscribe_flush_candidates(&self) -> watch::Receiver<Arc<[RegionId]>> {
        self.flush_candidates
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .sender
            .subscribe()
    }

    /// Refreshes and publishes candidates at most once per interval for all workers.
    pub(crate) fn refresh_flush_candidates(&self, now: i64, interval: Duration) {
        self.flush_candidates
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .refresh(now, interval, || self.store.flush_candidates());
    }

    /// Returns a writer to write to the WAL.
    pub fn writer(&self) -> WalWriter<S> {
        WalWriter {
            store: self.store.clone(),
            entries: Vec::new(),
            providers: HashMap::new(),
            encoder: WalEntryEncoder::new(),
        }
    }

    /// Returns a [OnRegionOpened] function.
    pub(crate) fn on_region_opened(
        &self,
    ) -> impl FnOnce(RegionId, WalRelease, &Provider) -> BoxFuture<Result<()>> {
        let store = self.store.clone();
        move |region_id, release, provider| -> BoxFuture<'_, Result<()>> {
            if let Provider::Noop = provider {
                debug!("Skip obsolete for region: {}", region_id);
                return Box::pin(async move { Ok(()) });
            }
            Box::pin(async move {
                store
                    .obsolete(provider, region_id, release.upto())
                    .await
                    .map_err(BoxedError::new)
                    .context(DeleteWalSnafu { region_id })
            })
        }
    }

    /// Returns the [DurabilityBarrier] of the region written through `provider`.
    pub(crate) fn durability_barrier(
        &self,
        region_id: RegionId,
        provider: &Provider,
    ) -> DurabilityBarrier {
        let store = self.store.clone();
        let provider = provider.clone();
        DurabilityBarrier(Arc::new(move |entry_id| {
            let store = store.clone();
            let provider = provider.clone();
            Box::pin(async move {
                if let Provider::Noop = provider {
                    return Ok(());
                }
                store
                    .wait_durable(&provider, entry_id)
                    .await
                    .map_err(BoxedError::new)
                    .context(WaitWalDurableSnafu { region_id })
            })
        }))
    }

    pub(crate) fn durability_barrier_factory(&self) -> DurabilityBarrierFactory {
        let wal = self.clone();
        Arc::new(move |region_id, provider| wal.durability_barrier(region_id, provider))
    }

    /// Checks that the log store holds the WAL history of the region through
    /// `entry_id`, the largest replay watermark the region persisted, before
    /// the region is replayed from its persisted state.
    pub(crate) async fn check_region_history(
        &self,
        region_id: RegionId,
        provider: &Provider,
        entry_id: EntryId,
    ) -> Result<()> {
        if let Provider::Noop = provider {
            return Ok(());
        }
        self.store
            .check_region_history(provider, entry_id)
            .await
            .map_err(BoxedError::new)
            .context(CheckWalHistorySnafu { region_id })
    }

    /// Hands the region over to the log store before it becomes writable on
    /// this node and returns the bound, see [LogStore::handoff].
    pub(crate) async fn handoff(
        &self,
        region_id: RegionId,
        provider: &Provider,
        entry_id: EntryId,
    ) -> Result<EntryId> {
        if let Provider::Noop = provider {
            return Ok(entry_id);
        }
        self.store
            .handoff(provider, entry_id)
            .await
            .map_err(BoxedError::new)
            .context(HandoffWalSnafu { region_id })
    }

    /// Records that the WAL history of the region starts in the log store,
    /// as it does for a region created on it.
    pub(crate) fn start_region_history(
        &self,
        region_id: RegionId,
        provider: &Provider,
    ) -> Result<()> {
        if let Provider::Noop = provider {
            return Ok(());
        }
        self.store
            .start_region_history(provider)
            .map_err(BoxedError::new)
            .context(CheckWalHistorySnafu { region_id })
    }

    /// Returns a [WalEntryReader]
    pub(crate) fn wal_entry_reader(
        &self,
        provider: &Provider,
        region_id: RegionId,
    ) -> Box<dyn WalEntryReader> {
        match provider {
            Provider::RaftEngine(_) => Box::new(LogStoreEntryReader::new(
                LogStoreRawEntryReader::new(self.store.clone()),
            )),
            // Entries of many regions share one namespace, so the reader filters by region.
            Provider::Kafka(_) | Provider::ObjectStore(_) => {
                Box::new(LogStoreEntryReader::new(RegionRawEntryReader::new(
                    LogStoreRawEntryReader::new(self.store.clone()),
                    region_id,
                )))
            }
            Provider::Noop => Box::new(NoopEntryReader),
        }
    }

    /// Streams the region's entries in `(after, upper]` from the WAL of node `node_id`, which may
    /// be this node, without writing to it.
    pub(crate) async fn read_node(
        &self,
        region_id: RegionId,
        node_id: u64,
        after: EntryId,
        upper: WalReadUpperBound,
    ) -> Result<WalEntryStream<'static>> {
        let entries = self
            .store
            .read_node(node_id, region_id, after, upper)
            .await
            .map_err(BoxedError::new)
            .context(ReadNodeWalSnafu { region_id, node_id })?
            .context(RemoteWalUnsupportedSnafu { region_id, node_id })?;
        Ok(entries
            .map(move |entries| {
                entries
                    .map_err(BoxedError::new)
                    .context(ReadNodeWalSnafu { region_id, node_id })
            })
            .map_ok(|entries| futures::stream::iter(entries.into_iter().map(decode_raw_entry)))
            .try_flatten()
            .boxed())
    }

    /// Scan entries of specific region starting from `start_id` (inclusive).
    #[cfg(test)]
    pub(crate) fn scan<'a>(
        &'a self,
        region_id: RegionId,
        start_id: EntryId,
        provider: &'a Provider,
    ) -> Result<WalEntryStream<'a>> {
        let mut reader = self.wal_entry_reader(provider, region_id);
        reader.read(provider, start_id)
    }

    /// Marks the entries that `release` covers as deleted.
    pub(crate) async fn obsolete(
        &self,
        region_id: RegionId,
        release: WalRelease,
        provider: &Provider,
    ) -> Result<()> {
        if let Provider::Noop = provider {
            return Ok(());
        }
        self.store
            .obsolete(provider, region_id, release.upto())
            .await
            .map_err(BoxedError::new)
            .context(DeleteWalSnafu { region_id })
    }

    /// Deletes all WAL entries in the namespace represented by `provider`.
    pub async fn delete_namespace(&self, region_id: RegionId, provider: &Provider) -> Result<()> {
        if let Provider::Noop = provider {
            return Ok(());
        }
        self.store
            .delete_namespace(provider)
            .await
            .map_err(BoxedError::new)
            .context(DeleteWalSnafu { region_id })
    }

    /// Releases every WAL entry of a dropped region, see [LogStore::release_region].
    pub async fn release_region(&self, region_id: RegionId, provider: &Provider) -> Result<()> {
        if let Provider::Noop = provider {
            return Ok(());
        }
        self.store
            .release_region(provider, region_id)
            .await
            .map_err(BoxedError::new)
            .context(DeleteWalSnafu { region_id })
    }

    /// Queues a persistent release through the region's safe recovery watermark.
    /// Success acknowledges admission, not persistence; see [LogStore::release_entries].
    pub(crate) async fn release_entries(
        &self,
        region_id: RegionId,
        release: WalRelease,
        provider: &Provider,
    ) -> Result<()> {
        if let Provider::Noop = provider {
            return Ok(());
        }
        self.store
            .release_entries(provider, region_id, release.upto())
            .await
            .map_err(BoxedError::new)
            .context(DeleteWalSnafu { region_id })
    }

    /// Marks all WAL entries of a region as obsolete and removes its dedicated namespace when
    /// supported by the backend.
    pub async fn obsolete_all(&self, region_id: RegionId, provider: &Provider) -> Result<()> {
        if let Provider::Noop = provider {
            return Ok(());
        }
        self.store
            .obsolete_all(provider, region_id)
            .await
            .map_err(BoxedError::new)
            .context(DeleteWalSnafu { region_id })
    }
}

/// Completes with the outcome of a WAL batch submitted by
/// [`WalWriter::submit_to_wal`].
pub type WalTicket = AppendTicket<crate::error::Error>;

/// WAL batch writer.
pub struct WalWriter<S: LogStore> {
    /// Log store of the WAL.
    store: Arc<S>,
    /// Entries to write.
    entries: Vec<Entry>,
    /// Providers of regions being written into.
    providers: HashMap<RegionId, Provider>,
    /// Cached-size single-pass encoder, reused across entries in this batch.
    encoder: WalEntryEncoder,
}

impl<S: LogStore> WalWriter<S> {
    /// Add a wal entry for specific region to the writer's buffer.
    pub fn add_entry(
        &mut self,
        region_id: RegionId,
        entry_id: EntryId,
        wal_entry: &WalEntry,
        provider: &Provider,
    ) -> Result<()> {
        // Gets or inserts with a newly built provider.
        let provider = self
            .providers
            .entry(region_id)
            .or_insert_with(|| provider.clone());

        let data = self.encoder.encode_to_vec(wal_entry);
        let entry = self
            .store
            .entry(data, entry_id, region_id, provider)
            .map_err(BoxedError::new)
            .context(BuildEntrySnafu { region_id })?;

        self.entries.push(entry);

        Ok(())
    }

    /// Submits all buffered entries to the WAL and returns a ticket for the
    /// outcome, see [LogStore::submit_batch].
    pub async fn submit_to_wal(&mut self) -> Result<WalTicket> {
        let entries = mem::take(&mut self.entries);
        let ticket = self
            .store
            .submit_batch(entries)
            .await
            .map_err(BoxedError::new)
            .context(WriteWalSnafu)?;
        Ok(Box::pin(async move {
            ticket.await.map_err(BoxedError::new).context(WriteWalSnafu)
        }))
    }

    /// Write all buffered entries to the WAL.
    #[cfg(test)]
    pub(crate) async fn write_to_wal(&mut self) -> Result<AppendBatchResponse> {
        let entries = mem::take(&mut self.entries);
        self.store
            .append_batch(entries)
            .await
            .map_err(BoxedError::new)
            .context(WriteWalSnafu)
    }
}

/// A periodically refreshed advisory snapshot. Publishing wakes every worker,
/// so a worker whose periodic timer just ran does not wait another interval.
#[derive(Debug)]
struct FlushCandidates {
    /// Wall-clock milliseconds of the last refresh, using the worker clock.
    refreshed_at: Option<i64>,
    /// Latest candidates; intermediate snapshots can be coalesced safely.
    sender: watch::Sender<Arc<[RegionId]>>,
}

impl Default for FlushCandidates {
    fn default() -> Self {
        let (sender, _) = watch::channel(Arc::default());
        Self {
            refreshed_at: None,
            sender,
        }
    }
}

impl FlushCandidates {
    fn refresh(&mut self, now: i64, interval: Duration, load: impl FnOnce() -> Vec<RegionId>) {
        if self
            .refreshed_at
            .is_none_or(|last| now.saturating_sub(last) >= interval.as_millis() as i64)
        {
            self.sender.send_replace(load().into());
            self.refreshed_at = Some(now);
        }
    }
}

#[cfg(test)]
mod tests {
    use api::v1::helper::{tag_column_schema, time_index_column_schema};
    use api::v1::{
        ArrowIpc, BulkWalEntry, ColumnDataType, Mutation, OpType, Row, Rows, Value, bulk_wal_entry,
        value,
    };
    use common_recordbatch::DfRecordBatch;
    use common_test_util::flight::encode_to_flight_data;
    use common_test_util::temp_dir::{TempDir, create_temp_dir};
    use datatypes::arrow;
    use datatypes::arrow::array::{ArrayRef, TimestampMillisecondArray};
    use datatypes::arrow::datatypes::Field;
    use datatypes::arrow_array::StringArray;
    use futures::{FutureExt, TryStreamExt};
    use log_store::noop::log_store::NoopLogStore;
    use log_store::raft_engine::log_store::RaftEngineLogStore;
    use log_store::test_util::log_store_util;
    use store_api::storage::SequenceNumber;

    use super::*;
    use crate::manifest::action::UptoKind;

    #[test]
    fn test_flush_candidates_share_refresh_and_retry_without_progress() {
        let a = RegionId::new(1, 1);
        let interval = Duration::from_millis(60);
        let mut candidates = FlushCandidates::default();
        let mut first = candidates.sender.subscribe();
        let mut second = candidates.sender.subscribe();
        candidates.refresh(0, interval, || vec![a]);
        assert!(first.has_changed().unwrap());
        assert!(second.has_changed().unwrap());
        let first_snapshot = first.borrow_and_update().clone();
        let second_snapshot = second.borrow_and_update().clone();
        assert!(Arc::ptr_eq(&first_snapshot, &second_snapshot));
        assert_eq!(&[a], first_snapshot.as_ref());
        candidates.refresh(59, interval, || panic!("must share the snapshot"));
        candidates.refresh(-1, interval, || panic!("clock rolled back"));
        assert!(!first.has_changed().unwrap());
        // A failed or skipped flush must still be retried with the same candidates.
        candidates.refresh(60, interval, || vec![a]);
        assert!(first.has_changed().unwrap());
        assert_eq!(&[a], first.borrow_and_update().as_ref());
        candidates.refresh(120, interval, Vec::new);
        assert!(first.borrow_and_update().is_empty());
        assert!(second.borrow_and_update().is_empty());
    }

    struct WalEnv {
        _wal_dir: TempDir,
        log_store: Option<Arc<RaftEngineLogStore>>,
    }

    impl WalEnv {
        async fn new() -> WalEnv {
            let wal_dir = create_temp_dir("");
            let log_store =
                log_store_util::create_tmp_local_file_log_store(wal_dir.path().to_str().unwrap())
                    .await;
            WalEnv {
                _wal_dir: wal_dir,
                log_store: Some(Arc::new(log_store)),
            }
        }

        fn new_wal(&self) -> Wal<RaftEngineLogStore> {
            let log_store = self.log_store.clone().unwrap();
            Wal::new(log_store)
        }
    }

    /// Create a new mutation from rows.
    ///
    /// The row format is (string, i64).
    fn new_mutation(op_type: OpType, sequence: SequenceNumber, rows: &[(&str, i64)]) -> Mutation {
        let rows = rows
            .iter()
            .map(|(str_col, int_col)| {
                let values = vec![
                    Value {
                        value_data: Some(value::ValueData::StringValue(str_col.to_string())),
                    },
                    Value {
                        value_data: Some(value::ValueData::TimestampMillisecondValue(*int_col)),
                    },
                ];
                Row { values }
            })
            .collect();
        let schema = vec![
            tag_column_schema("tag", ColumnDataType::String),
            time_index_column_schema("ts", ColumnDataType::TimestampMillisecond),
        ];

        Mutation {
            op_type: op_type as i32,
            sequence,
            rows: Some(Rows { schema, rows }),
            write_hint: None,
        }
    }

    #[tokio::test]
    async fn test_write_wal() {
        let env = WalEnv::new().await;
        let wal = env.new_wal();

        let entry = WalEntry {
            mutations: vec![
                new_mutation(OpType::Put, 1, &[("k1", 1), ("k2", 2)]),
                new_mutation(OpType::Put, 2, &[("k3", 3), ("k4", 4)]),
            ],
            bulk_entries: vec![],
        };
        let mut writer = wal.writer();
        // Region 1 entry 1.
        let region_id = RegionId::new(1, 1);
        writer
            .add_entry(
                region_id,
                1,
                &entry,
                &Provider::raft_engine_provider(region_id.as_u64()),
            )
            .unwrap();
        // Region 2 entry 1.
        let region_id = RegionId::new(1, 2);
        writer
            .add_entry(
                region_id,
                1,
                &entry,
                &Provider::raft_engine_provider(region_id.as_u64()),
            )
            .unwrap();
        // Region 1 entry 2.
        let region_id = RegionId::new(1, 2);
        writer
            .add_entry(
                region_id,
                2,
                &entry,
                &Provider::raft_engine_provider(region_id.as_u64()),
            )
            .unwrap();

        // Test writing multiple region to wal.
        writer.write_to_wal().await.unwrap();
    }

    #[tokio::test]
    async fn test_submit_to_wal_returns_completed_ticket() {
        let entry = WalEntry {
            mutations: vec![new_mutation(OpType::Put, 1, &[("k1", 1)])],
            bulk_entries: vec![],
        };
        let (a, b) = (RegionId::new(1, 1), RegionId::new(1, 2));

        // Raft Engine appends the batch before it returns the ticket.
        let env = WalEnv::new().await;
        let mut writer = env.new_wal().writer();
        for (region_id, entry_id) in [(a, 1), (b, 1), (b, 2)] {
            let provider = Provider::raft_engine_provider(region_id.as_u64());
            writer
                .add_entry(region_id, entry_id, &entry, &provider)
                .unwrap();
        }
        let ticket = writer.submit_to_wal().await.unwrap();
        let provider = Provider::raft_engine_provider(b.as_u64());
        let log_store = env.log_store.as_ref().unwrap();
        assert_eq!(2, log_store.latest_entry_id(&provider).unwrap());
        let response = ticket.now_or_never().unwrap().unwrap();
        assert_eq!(HashMap::from([(a, 1), (b, 2)]), response.last_entry_ids);
        // An append that fails, here on a gap in the entry ids, completes its
        // ticket with the error.
        writer
            .add_entry(a, 3, &entry, &Provider::raft_engine_provider(a.as_u64()))
            .unwrap();
        let ticket = writer.submit_to_wal().await.unwrap();
        assert!(ticket.now_or_never().unwrap().is_err());

        // Noop's ticket holds the response of a direct append.
        let wal = Wal::new(Arc::new(NoopLogStore));
        let mut writer = wal.writer();
        writer
            .add_entry(a, 1, &entry, &Provider::noop_provider())
            .unwrap();
        let ticket = writer.submit_to_wal().await.unwrap();
        let submitted = ticket.now_or_never().unwrap().unwrap();
        writer
            .add_entry(a, 1, &entry, &Provider::noop_provider())
            .unwrap();
        let appended = writer.write_to_wal().await.unwrap();
        assert_eq!(appended.last_entry_ids, submitted.last_entry_ids);
    }

    fn build_record_batch(rows: &[(&str, i64)]) -> DfRecordBatch {
        let schema = Arc::new(arrow::datatypes::Schema::new(vec![
            Field::new("tag", arrow::datatypes::DataType::Utf8, false),
            Field::new(
                "ts",
                arrow::datatypes::DataType::Timestamp(
                    arrow::datatypes::TimeUnit::Millisecond,
                    None,
                ),
                false,
            ),
        ]));

        let tag = Arc::new(StringArray::from_iter_values(
            rows.iter().map(|r| r.0.to_string()),
        )) as ArrayRef;
        let ts = Arc::new(TimestampMillisecondArray::from_iter_values(
            rows.iter().map(|r| r.1),
        )) as ArrayRef;
        DfRecordBatch::try_new(schema, vec![tag, ts]).unwrap()
    }

    fn build_bulk_wal_entry(sequence_number: SequenceNumber, rows: &[(&str, i64)]) -> BulkWalEntry {
        let rb = build_record_batch(rows);
        let (schema, rb) = encode_to_flight_data(rb);
        let max_ts = rows.iter().map(|r| r.1).max().unwrap();
        let min_ts = rows.iter().map(|r| r.1).min().unwrap();
        BulkWalEntry {
            sequence: sequence_number,
            max_ts,
            min_ts,
            timestamp_index: 1,
            body: Some(bulk_wal_entry::Body::ArrowIpc(ArrowIpc {
                schema: schema.data_header,
                data_header: rb.data_header,
                payload: rb.data_body,
            })),
        }
    }

    fn sample_entries() -> Vec<WalEntry> {
        vec![
            WalEntry {
                mutations: vec![
                    new_mutation(OpType::Put, 1, &[("k1", 1), ("k2", 2)]),
                    new_mutation(OpType::Put, 2, &[("k3", 3), ("k4", 4)]),
                ],
                bulk_entries: vec![],
            },
            WalEntry {
                mutations: vec![new_mutation(OpType::Put, 3, &[("k1", 1), ("k2", 2)])],
                bulk_entries: vec![],
            },
            WalEntry {
                mutations: vec![
                    new_mutation(OpType::Put, 4, &[("k1", 1), ("k2", 2)]),
                    new_mutation(OpType::Put, 5, &[("k3", 3), ("k4", 4)]),
                ],
                bulk_entries: vec![],
            },
            WalEntry {
                mutations: vec![new_mutation(OpType::Put, 6, &[("k1", 1), ("k2", 2)])],
                bulk_entries: vec![build_bulk_wal_entry(7, &[("k1", 8), ("k2", 9)])],
            },
        ]
    }

    fn check_entries(
        expect: &[WalEntry],
        expect_start_id: EntryId,
        actual: &[(EntryId, WalEntry)],
    ) {
        for (idx, (expect_entry, (actual_id, actual_entry))) in
            expect.iter().zip(actual.iter()).enumerate()
        {
            let expect_id_entry = (expect_start_id + idx as u64, expect_entry);
            assert_eq!(expect_id_entry, (*actual_id, actual_entry));
        }
        assert_eq!(expect.len(), actual.len());
    }

    #[tokio::test]
    async fn test_scan_wal() {
        let env = WalEnv::new().await;
        let wal = env.new_wal();

        let entries = sample_entries();
        let (id1, id2) = (RegionId::new(1, 1), RegionId::new(1, 2));
        let ns1 = Provider::raft_engine_provider(id1.as_u64());
        let ns2 = Provider::raft_engine_provider(id2.as_u64());
        let mut writer = wal.writer();
        writer.add_entry(id1, 1, &entries[0], &ns1).unwrap();
        // Insert one entry into region2. Scan should not return this entry.
        writer.add_entry(id2, 1, &entries[0], &ns2).unwrap();
        writer.add_entry(id1, 2, &entries[1], &ns1).unwrap();
        writer.add_entry(id1, 3, &entries[2], &ns1).unwrap();
        writer.add_entry(id1, 4, &entries[3], &ns1).unwrap();

        writer.write_to_wal().await.unwrap();

        // Scan all contents region1
        let stream = wal.scan(id1, 1, &ns1).unwrap();
        let actual: Vec<_> = stream.try_collect().await.unwrap();
        check_entries(&entries, 1, &actual);

        // Scan parts of contents
        let stream = wal.scan(id1, 2, &ns1).unwrap();
        let actual: Vec<_> = stream.try_collect().await.unwrap();
        check_entries(&entries[1..], 2, &actual);

        // Scan out of range
        let stream = wal.scan(id1, 5, &ns1).unwrap();
        let actual: Vec<_> = stream.try_collect().await.unwrap();
        assert!(actual.is_empty());
    }

    #[tokio::test]
    async fn test_obsolete_wal() {
        let env = WalEnv::new().await;
        let wal = env.new_wal();

        let entries = sample_entries();
        let mut writer = wal.writer();
        let region_id = RegionId::new(1, 1);
        let ns = Provider::raft_engine_provider(region_id.as_u64());
        writer.add_entry(region_id, 1, &entries[0], &ns).unwrap();
        writer.add_entry(region_id, 2, &entries[1], &ns).unwrap();
        writer.add_entry(region_id, 3, &entries[2], &ns).unwrap();

        writer.write_to_wal().await.unwrap();

        // Delete 1, 2.
        let release = WalRelease::keeping_tails(&[], None, 2);
        wal.obsolete(region_id, release, &ns).await.unwrap();

        // Put 4.
        let mut writer = wal.writer();
        writer.add_entry(region_id, 4, &entries[3], &ns).unwrap();
        writer.write_to_wal().await.unwrap();

        // Scan all
        let stream = wal.scan(region_id, 1, &ns).unwrap();
        let actual: Vec<_> = stream.try_collect().await.unwrap();
        check_entries(&entries[2..], 3, &actual);
    }

    #[test]
    fn test_wal_release_keeps_tails_of_node() {
        let tail = |node_id, after, upto| PendingTail {
            node_id,
            after,
            upto,
            upto_kind: UptoKind::Reported,
        };
        let tails = [tail(1, 20, 25), tail(2, 5, 60), tail(1, 30, 40)];
        let keeping = |node_id, upto| WalRelease::keeping_tails(&tails, node_id, upto).upto();

        assert_eq!(keeping(Some(1), 50), 20);
        assert_eq!(keeping(Some(1), 10), 10);
        assert_eq!(keeping(Some(3), 50), 50);
        assert_eq!(keeping(None, 50), 50);
    }
}
