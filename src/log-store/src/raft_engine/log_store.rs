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

use std::collections::{HashMap, hash_map};
use std::fmt::{Debug, Formatter};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Weak};
use std::time::Duration;

use async_stream::stream;
use common_runtime::{RepeatedTask, TaskFunction};
use common_telemetry::{debug, error, info};
use common_wal::config::raft_engine::RaftEngineConfig;
use raft_engine::{Config, Engine, LogBatch, MessageExt, ReadableSize, RecoveryMode};
use snafu::{OptionExt, ResultExt, ensure};
use store_api::logstore::entry::{Entry, Id as EntryId, NaiveEntry};
use store_api::logstore::provider::{Provider, RaftEngineProvider};
use store_api::logstore::{AppendBatchResponse, LogStore, SendableEntryStream};
use store_api::storage::RegionId;
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;

use crate::error::{
    AddEntryLogBatchSnafu, DiscontinuousLogIndexSnafu, Error, FetchEntrySnafu,
    IllegalNamespaceSnafu, IllegalStateSnafu, InvalidProviderSnafu, OverrideCompactedEntrySnafu,
    RaftEngineSnafu, Result, StartWalTaskSnafu, StopWalTaskSnafu,
};
use crate::metrics;
use crate::raft_engine::backend::SYSTEM_NAMESPACE;
use crate::raft_engine::close_engine;
use crate::raft_engine::protos::{EntryImpl, NamespaceImpl};

const NAMESPACE_PREFIX: &str = "$sys/";

pub struct RaftEngineLogStore {
    sync_write: bool,
    sync_period: Option<Duration>,
    read_batch_size: usize,
    engine: Arc<Engine>,
    /// Tasks feeding the streams returned by [LogStore::read]. Each holds the engine until its
    /// stream is drained, so `stop` cancels them and waits for them before [Self::close] can
    /// release it.
    readers: TaskTracker,
    readers_cancel: CancellationToken,
    gc_task: RepeatedTask<Error>,
    sync_task: RepeatedTask<Error>,
}

/// Purges expired log files periodically.
///
/// Holds the engine weakly: the task runs on the global runtime, which outlives its owner, and
/// a strong reference there would keep the engine (and its active log file) open until exit.
pub struct PurgeExpiredFilesFunction {
    pub engine: Weak<Engine>,
}

#[async_trait::async_trait]
impl TaskFunction<Error> for PurgeExpiredFilesFunction {
    fn name(&self) -> &str {
        "RaftEngineLogStore-gc-task"
    }

    async fn call(&mut self) -> Result<()> {
        let Some(engine) = self.engine.upgrade() else {
            return Ok(());
        };
        match engine.purge_expired_files().context(RaftEngineSnafu) {
            Ok(res) => {
                // TODO(hl): the retval of purge_expired_files indicates the namespaces need to be compact,
                // which is useful when monitoring regions failed to flush it's memtable to SSTs.
                let log_string = format!(
                    "Successfully purged logstore files, namespaces need compaction: {:?}",
                    res
                );
                if res.is_empty() {
                    debug!(log_string);
                } else {
                    info!(log_string);
                }
            }
            Err(e) => {
                error!(e; "Failed to purge files in logstore");
            }
        }

        Ok(())
    }
}

/// Key used by the periodic WAL sync task. Overwritten each period so the
/// write stays non-empty on raft-engine 0.4.2 (see [`durable_sync`]).
const PERIODIC_SYNC_MARKER_KEY: &[u8] = b"$wal_periodic_sync";

/// Force an fsync of previously appended WAL data on raft-engine 0.4.2.
///
/// `Engine::sync()` writes an empty [`LogBatch`] with `sync = true`, but
/// 0.4.2's `Engine::write` returns early for empty batches *before* the
/// fsync (tikv/raft-engine#395). Upstream fixed this in tikv/raft-engine#400,
/// which is not on crates.io yet. Issuing a minimal non-empty put with
/// `sync = true` reaches the fsync path on 0.4.2.
///
/// `batch` must be empty and can be reused across calls: a successful
/// `Engine::write` drains its items but keeps its encoding buffer. On error the
/// batch may be left partially encoded, so callers must discard it.
fn durable_sync(engine: &Engine, batch: &mut LogBatch) -> raft_engine::Result<usize> {
    debug_assert!(batch.is_empty());
    // The value is unused, but it must not decode as a `NamespaceImpl`: the
    // marker key sorts after `NAMESPACE_PREFIX`, inside the range scanned by
    // `list_namespaces`. Overwriting the same key keeps the marker bounded.
    batch.put(SYSTEM_NAMESPACE, PERIODIC_SYNC_MARKER_KEY.to_vec(), vec![0])?;
    engine.write(batch, true)
}

/// Syncs the log files periodically. Holds the engine weakly, see [PurgeExpiredFilesFunction].
pub struct SyncWalTaskFunction {
    engine: Weak<Engine>,
    /// Batch reused across ticks to avoid allocating a new one each period.
    /// `None` after a failed sync; a fresh batch is created on the next tick.
    batch: Option<LogBatch>,
}

#[async_trait::async_trait]
impl TaskFunction<Error> for SyncWalTaskFunction {
    async fn call(&mut self) -> std::result::Result<(), Error> {
        let Some(engine) = self.engine.upgrade() else {
            return Ok(());
        };
        let mut batch = self
            .batch
            .take()
            .unwrap_or_else(|| LogBatch::with_capacity(1));
        match tokio::task::spawn_blocking(move || {
            let res = durable_sync(&engine, &mut batch);
            (res, batch)
        })
        .await
        {
            Ok((Ok(_), batch)) => self.batch = Some(batch),
            // The batch may be partially encoded after a failed write; drop it.
            Ok((Err(e), _)) => {
                error!(e; "Failed to sync raft engine log files");
            }
            Err(e) => {
                error!(e; "Failed to sync raft engine log files");
            }
        }
        Ok(())
    }

    fn name(&self) -> &str {
        "SyncWalTaskFunction"
    }
}

impl SyncWalTaskFunction {
    pub fn new(engine: &Arc<Engine>) -> Self {
        Self {
            engine: Arc::downgrade(engine),
            batch: None,
        }
    }
}

impl RaftEngineLogStore {
    pub async fn try_new(dir: String, config: &RaftEngineConfig) -> Result<Self> {
        let raft_engine_config = Config {
            dir,
            purge_threshold: ReadableSize(config.purge_threshold.0),
            recovery_mode: RecoveryMode::TolerateTailCorruption,
            batch_compression_threshold: ReadableSize::kb(8),
            target_file_size: ReadableSize(config.file_size.0),
            enable_log_recycle: config.enable_log_recycle,
            prefill_for_recycle: config.prefill_log_files,
            recovery_threads: config.recovery_parallelism,
            ..Default::default()
        };
        let engine = Arc::new(Engine::open(raft_engine_config).context(RaftEngineSnafu)?);
        let gc_task = RepeatedTask::new(
            config.purge_interval,
            Box::new(PurgeExpiredFilesFunction {
                engine: Arc::downgrade(&engine),
            }),
        );

        let sync_task = RepeatedTask::new(
            config.sync_period.unwrap_or(Duration::from_secs(5)),
            Box::new(SyncWalTaskFunction::new(&engine)),
        );

        let log_store = Self {
            sync_write: config.sync_write,
            sync_period: config.sync_period,
            read_batch_size: config.read_batch_size,
            engine,
            readers: TaskTracker::new(),
            readers_cancel: CancellationToken::new(),
            gc_task,
            sync_task,
        };
        log_store.start()?;
        Ok(log_store)
    }

    pub fn started(&self) -> bool {
        self.gc_task.started()
    }

    /// Stops the log store and closes the engine.
    ///
    /// raft-engine only trims the space it preallocated at the tail of the active log file when
    /// the [Engine] is dropped. Consuming the log store makes this the last reference, so the
    /// file is closed here instead of whenever the engine happens to be dropped, which may not
    /// happen before the process exits.
    pub async fn close(self) -> Result<()> {
        self.stop().await?;
        close_engine(self.engine).await
    }

    fn start(&self) -> Result<()> {
        self.gc_task
            .start(common_runtime::global_runtime())
            .context(StartWalTaskSnafu { name: "gc_task" })?;
        self.sync_task
            .start(common_runtime::global_runtime())
            .context(StartWalTaskSnafu { name: "sync_task" })
    }

    pub fn span(&self, provider: &RaftEngineProvider) -> (Option<u64>, Option<u64>) {
        (
            self.engine.first_index(provider.id),
            self.engine.last_index(provider.id),
        )
    }

    /// Converts entries to `LogBatch` and checks if entry ids are valid.
    /// Returns the `LogBatch` converted along with the last entry id
    /// to append in each namespace(region).
    fn entries_to_batch(
        engine: &Engine,
        entries: Vec<Entry>,
    ) -> Result<(LogBatch, HashMap<RegionId, EntryId>)> {
        // Records the last entry id for each region's entries.
        let mut entry_ids: HashMap<RegionId, EntryId> = HashMap::with_capacity(entries.len());
        let mut batch = LogBatch::with_capacity(entries.len());

        for e in entries {
            let region_id = e.region_id();
            let entry_id = e.entry_id();
            match entry_ids.entry(region_id) {
                hash_map::Entry::Occupied(mut o) => {
                    let prev = *o.get();
                    ensure!(
                        entry_id == prev + 1,
                        DiscontinuousLogIndexSnafu {
                            region_id,
                            last_index: prev,
                            attempt_index: entry_id
                        }
                    );
                    o.insert(entry_id);
                }
                hash_map::Entry::Vacant(v) => {
                    // this entry is the first in batch of given region.
                    if let Some(first_index) = engine.first_index(region_id.as_u64()) {
                        // ensure the first in batch does not override compacted entry.
                        ensure!(
                            entry_id > first_index,
                            OverrideCompactedEntrySnafu {
                                namespace: region_id,
                                first_index,
                                attempt_index: entry_id,
                            }
                        );
                    }
                    // ensure the first in batch does not form a hole in raft-engine.
                    if let Some(last_index) = engine.last_index(region_id.as_u64()) {
                        ensure!(
                            entry_id == last_index + 1,
                            DiscontinuousLogIndexSnafu {
                                region_id,
                                last_index,
                                attempt_index: entry_id
                            }
                        );
                    }
                    v.insert(entry_id);
                }
            }
            batch
                .add_entries::<MessageType>(
                    region_id.as_u64(),
                    &[EntryImpl {
                        id: entry_id,
                        namespace_id: region_id.as_u64(),
                        data: e.into_bytes(),
                    }],
                )
                .context(AddEntryLogBatchSnafu)?;
        }

        Ok((batch, entry_ids))
    }
}

impl Debug for RaftEngineLogStore {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RaftEngineLogsStore")
            .field("sync_write", &self.sync_write)
            .field("sync_period", &self.sync_period)
            .field("read_batch_size", &self.read_batch_size)
            .field("started", &self.gc_task.started())
            .finish()
    }
}

#[async_trait::async_trait]
impl LogStore for RaftEngineLogStore {
    type Error = Error;

    async fn stop(&self) -> Result<()> {
        self.gc_task
            .stop()
            .await
            .context(StopWalTaskSnafu { name: "gc_task" })?;
        self.sync_task
            .stop()
            .await
            .context(StopWalTaskSnafu { name: "sync_task" })?;

        // Readers hold the engine until their streams are drained, which a caller that keeps
        // a stream may never do: cancel them and wait for them to finish.
        self.readers_cancel.cancel();
        self.readers.close();
        self.readers.wait().await;

        Ok(())
    }

    /// Appends a batch of entries to logstore. `RaftEngineLogStore` assures the atomicity of
    /// batch append.
    async fn append_batch(&self, entries: Vec<Entry>) -> Result<AppendBatchResponse> {
        metrics::METRIC_RAFT_ENGINE_APPEND_BATCH_BYTES_TOTAL.inc_by(
            entries
                .iter()
                .map(|entry| entry.estimated_size())
                .sum::<usize>() as u64,
        );
        let _timer = metrics::METRIC_RAFT_ENGINE_APPEND_BATCH_ELAPSED.start_timer();

        ensure!(self.started(), IllegalStateSnafu);
        if entries.is_empty() {
            return Ok(AppendBatchResponse::default());
        }

        let (mut batch, last_entry_ids) = Self::entries_to_batch(&self.engine, entries)?;
        let _ = self
            .engine
            .write(&mut batch, self.sync_write)
            .context(RaftEngineSnafu)?;

        Ok(AppendBatchResponse { last_entry_ids })
    }

    /// Create a stream of entries from logstore in the given namespace. The end of stream is
    /// determined by the current "last index" of the namespace.
    async fn read(
        &self,
        provider: &Provider,
        entry_id: EntryId,
    ) -> Result<SendableEntryStream<'static, Entry, Self::Error>> {
        let ns = provider
            .as_raft_engine_provider()
            .with_context(|| InvalidProviderSnafu {
                expected: RaftEngineProvider::type_name(),
                actual: provider.type_name(),
            })?;
        let namespace_id = ns.id;
        let _timer = metrics::METRIC_RAFT_ENGINE_READ_ELAPSED.start_timer();

        ensure!(self.started(), IllegalStateSnafu);
        let engine = self.engine.clone();

        let last_index = engine.last_index(namespace_id).unwrap_or(0);
        let mut start_index =
            entry_id.max(engine.first_index(namespace_id).unwrap_or(last_index + 1));

        info!(
            "Read logstore, namespace: {}, start: {}, span: {:?}",
            namespace_id,
            entry_id,
            self.span(ns)
        );
        let max_batch_size = self.read_batch_size;
        let (tx, mut rx) = tokio::sync::mpsc::channel(max_batch_size);
        let cancel = self.readers_cancel.clone();
        // Set when the read is cancelled before the last entry, so the stream ends with an error
        // instead of an end of stream that would look like the whole WAL was read. A flag rather
        // than an error sent on the channel: the reader is usually cancelled while blocked on a
        // full channel, where there is no room for one.
        let truncated = Arc::new(AtomicBool::new(false));
        let reader_truncated = truncated.clone();
        let _handle = common_runtime::spawn_global(self.readers.track_future(async move {
            while start_index <= last_index {
                let mut vec = Vec::with_capacity(max_batch_size);
                match engine
                    .fetch_entries_to::<MessageType>(
                        namespace_id,
                        start_index,
                        last_index + 1,
                        Some(max_batch_size),
                        &mut vec,
                    )
                    .context(FetchEntrySnafu {
                        ns: namespace_id,
                        start: start_index,
                        end: last_index,
                        max_size: max_batch_size,
                    }) {
                    Ok(_) => {
                        if let Some(last_entry) = vec.last() {
                            start_index = last_entry.id + 1;
                        }
                        // Stop on shutdown, or when the reader side is closed.
                        let sent = tokio::select! {
                            biased;
                            _ = cancel.cancelled() => {
                                reader_truncated.store(true, Ordering::Release);
                                false
                            }
                            sent = tx.send(Ok(vec)) => sent.is_ok(),
                        };
                        if !sent {
                            break;
                        }
                    }
                    Err(e) => {
                        tokio::select! {
                            biased;
                            _ = cancel.cancelled() => reader_truncated.store(true, Ordering::Release),
                            _ = tx.send(Err(e)) => {}
                        }
                        break;
                    }
                }
            }
        }));

        let s = stream!({
            while let Some(res) = rx.recv().await {
                let res = res?;

                yield Ok(res.into_iter().map(Entry::from).collect::<Vec<_>>());
            }
            // The channel closes once the reader task ends, after it set the flag.
            if truncated.load(Ordering::Acquire) {
                yield IllegalStateSnafu.fail();
            }
        });
        Ok(Box::pin(s))
    }

    async fn create_namespace(&self, ns: &Provider) -> Result<()> {
        let ns = ns
            .as_raft_engine_provider()
            .with_context(|| InvalidProviderSnafu {
                expected: RaftEngineProvider::type_name(),
                actual: ns.type_name(),
            })?;
        let namespace_id = ns.id;
        ensure!(
            namespace_id != SYSTEM_NAMESPACE,
            IllegalNamespaceSnafu { ns: namespace_id }
        );
        ensure!(self.started(), IllegalStateSnafu);
        let key = format!("{}{}", NAMESPACE_PREFIX, namespace_id)
            .as_bytes()
            .to_vec();
        let mut batch = LogBatch::with_capacity(1);
        batch
            .put_message::<NamespaceImpl>(
                SYSTEM_NAMESPACE,
                key,
                &NamespaceImpl { id: namespace_id },
            )
            .context(RaftEngineSnafu)?;
        let _ = self
            .engine
            .write(&mut batch, true)
            .context(RaftEngineSnafu)?;
        Ok(())
    }

    async fn delete_namespace(&self, ns: &Provider) -> Result<()> {
        let ns = ns
            .as_raft_engine_provider()
            .with_context(|| InvalidProviderSnafu {
                expected: RaftEngineProvider::type_name(),
                actual: ns.type_name(),
            })?;
        let namespace_id = ns.id;
        ensure!(
            namespace_id != SYSTEM_NAMESPACE,
            IllegalNamespaceSnafu { ns: namespace_id }
        );
        ensure!(self.started(), IllegalStateSnafu);
        let key = format!("{}{}", NAMESPACE_PREFIX, namespace_id)
            .as_bytes()
            .to_vec();
        let mut batch = LogBatch::with_capacity(1);
        batch.delete(SYSTEM_NAMESPACE, key);
        let _ = self
            .engine
            .write(&mut batch, true)
            .context(RaftEngineSnafu)?;
        Ok(())
    }

    async fn list_namespaces(&self) -> Result<Vec<Provider>> {
        ensure!(self.started(), IllegalStateSnafu);
        let mut namespaces: Vec<Provider> = vec![];
        self.engine
            .scan_messages::<NamespaceImpl, _>(
                SYSTEM_NAMESPACE,
                Some(NAMESPACE_PREFIX.as_bytes()),
                None,
                false,
                |_, v| {
                    namespaces.push(Provider::RaftEngine(RaftEngineProvider { id: v.id }));
                    true
                },
            )
            .context(RaftEngineSnafu)?;
        Ok(namespaces)
    }

    fn entry(
        &self,
        data: Vec<u8>,
        entry_id: EntryId,
        region_id: RegionId,
        provider: &Provider,
    ) -> Result<Entry> {
        debug_assert_eq!(
            provider.as_raft_engine_provider().unwrap().id,
            region_id.as_u64()
        );
        Ok(Entry::Naive(NaiveEntry {
            provider: provider.clone(),
            region_id,
            entry_id,
            data,
        }))
    }

    async fn obsolete(
        &self,
        provider: &Provider,
        _region_id: RegionId,
        entry_id: EntryId,
    ) -> Result<()> {
        let ns = provider
            .as_raft_engine_provider()
            .with_context(|| InvalidProviderSnafu {
                expected: RaftEngineProvider::type_name(),
                actual: provider.type_name(),
            })?;
        let namespace_id = ns.id;
        ensure!(self.started(), IllegalStateSnafu);
        let obsoleted = self.engine.compact_to(namespace_id, entry_id + 1);
        info!(
            "Namespace {} obsoleted {} entries, compacted index: {}, span: {:?}",
            namespace_id,
            obsoleted,
            entry_id,
            self.span(ns)
        );
        Ok(())
    }

    async fn obsolete_all(&self, provider: &Provider, region_id: RegionId) -> Result<()> {
        let latest_entry_id = self.latest_entry_id(provider)?;
        self.obsolete(provider, region_id, latest_entry_id).await?;
        self.delete_namespace(provider).await
    }

    fn latest_entry_id(&self, provider: &Provider) -> Result<EntryId> {
        let ns = provider
            .as_raft_engine_provider()
            .with_context(|| InvalidProviderSnafu {
                expected: RaftEngineProvider::type_name(),
                actual: provider.type_name(),
            })?;
        let namespace_id = ns.id;
        let last_index = self.engine.last_index(namespace_id).unwrap_or(0);
        Ok(last_index)
    }
}

#[derive(Debug, Clone)]
struct MessageType;

impl MessageExt for MessageType {
    type Entry = EntryImpl;

    fn index(e: &Self::Entry) -> u64 {
        e.id
    }
}

#[cfg(test)]
impl RaftEngineLogStore {
    /// Appends a batch of entries and returns a response containing a map where the key is a region id
    /// while the value is the id of the last successfully written entry of the region.
    async fn append(&self, entry: Entry) -> Result<store_api::logstore::AppendResponse> {
        let response = self.append_batch(vec![entry]).await?;
        if let Some((_, last_entry_id)) = response.last_entry_ids.into_iter().next() {
            return Ok(store_api::logstore::AppendResponse { last_entry_id });
        }
        unreachable!()
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;
    use std::time::Duration;

    use common_base::readable_size::ReadableSize;
    use common_telemetry::debug;
    use common_test_util::temp_dir::{TempDir, create_temp_dir};
    use futures_util::StreamExt;
    use store_api::logstore::{LogStore, SendableEntryStream};

    use super::*;
    use crate::error::Error;
    use crate::raft_engine::log_store::RaftEngineLogStore;
    use crate::raft_engine::protos::EntryImpl;
    use crate::raft_engine::{PREALLOCATION_THRESHOLD, log_files_size};

    #[tokio::test]
    async fn test_open_logstore() {
        let dir = create_temp_dir("raft-engine-logstore-test");
        let logstore = RaftEngineLogStore::try_new(
            dir.path().to_str().unwrap().to_string(),
            &RaftEngineConfig::default(),
        )
        .await
        .unwrap();
        let namespaces = logstore.list_namespaces().await.unwrap();
        assert_eq!(0, namespaces.len());
    }

    /// Regression for #9712: periodic sync must write a non-empty batch so
    /// raft-engine 0.4.2 actually fsyncs (empty `Engine::sync()` is a no-op).
    #[tokio::test]
    async fn test_durable_sync_writes_non_empty_batch() {
        let dir = create_temp_dir("raft-engine-durable-sync-test");
        let cfg = Config {
            dir: dir.path().to_str().unwrap().to_string(),
            recovery_mode: RecoveryMode::TolerateTailCorruption,
            ..Default::default()
        };
        let engine = Engine::open(cfg).unwrap();

        // Control: empty sync leaves no marker and returns Ok without fsync
        // on 0.4.2 (we cannot count fsyncs here, but we can show the empty
        // path writes nothing).
        engine.sync().unwrap();
        assert!(
            engine
                .get(SYSTEM_NAMESPACE, PERIODIC_SYNC_MARKER_KEY)
                .is_none(),
            "Engine::sync must not create the periodic sync marker"
        );

        let mut batch = LogBatch::with_capacity(1);
        let written = durable_sync(&engine, &mut batch).unwrap();
        assert!(written > 0, "durable_sync must write a non-empty batch");
        assert!(batch.is_empty(), "a successful write drains the batch");
        assert_eq!(
            engine
                .get(SYSTEM_NAMESPACE, PERIODIC_SYNC_MARKER_KEY)
                .as_deref(),
            Some(&[0][..]),
            "durable_sync must persist the periodic sync marker"
        );

        // Reusing the drained batch overwrites the same key and still writes.
        let written_again = durable_sync(&engine, &mut batch).unwrap();
        assert!(written_again > 0);
        assert!(batch.is_empty());
    }

    #[tokio::test]
    async fn test_sync_wal_task_reuses_batch_and_keeps_namespaces() {
        let dir = create_temp_dir("raft-engine-sync-wal-task-test");
        let logstore = RaftEngineLogStore::try_new(
            dir.path().to_str().unwrap().to_string(),
            &RaftEngineConfig::default(),
        )
        .await
        .unwrap();
        logstore
            .create_namespace(&Provider::raft_engine_provider(42))
            .await
            .unwrap();

        let mut task = SyncWalTaskFunction::new(&logstore.engine);
        for _ in 0..3 {
            task.call().await.unwrap();
            let batch = task.batch.as_ref().expect("batch is kept after a sync");
            assert!(batch.is_empty());
        }

        // The marker lies in the range scanned by `list_namespaces` and must
        // not be reported as a namespace.
        let namespaces = logstore.list_namespaces().await.unwrap();
        assert_eq!(vec![Provider::raft_engine_provider(42)], namespaces);
    }

    #[tokio::test]
    async fn test_manage_namespace() {
        let dir = create_temp_dir("raft-engine-logstore-test");
        let logstore = RaftEngineLogStore::try_new(
            dir.path().to_str().unwrap().to_string(),
            &RaftEngineConfig::default(),
        )
        .await
        .unwrap();
        assert!(logstore.list_namespaces().await.unwrap().is_empty());

        logstore
            .create_namespace(&Provider::raft_engine_provider(42))
            .await
            .unwrap();
        let namespaces = logstore.list_namespaces().await.unwrap();
        assert_eq!(1, namespaces.len());
        assert_eq!(Provider::raft_engine_provider(42), namespaces[0]);

        logstore
            .delete_namespace(&Provider::raft_engine_provider(42))
            .await
            .unwrap();
        assert!(logstore.list_namespaces().await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn test_obsolete_all_removes_entries_and_namespace() {
        let dir = create_temp_dir("raft-engine-logstore-test");
        let logstore = RaftEngineLogStore::try_new(
            dir.path().to_str().unwrap().to_string(),
            &RaftEngineConfig::default(),
        )
        .await
        .unwrap();
        let region_id = RegionId::new(1, 1);
        let provider = Provider::raft_engine_provider(region_id.as_u64());
        logstore.create_namespace(&provider).await.unwrap();
        for entry_id in 1..=3 {
            logstore
                .append(
                    EntryImpl::create(
                        entry_id,
                        region_id.as_u64(),
                        entry_id.to_string().into_bytes(),
                    )
                    .into(),
                )
                .await
                .unwrap();
        }

        logstore.obsolete_all(&provider, region_id).await.unwrap();

        assert_eq!(0, logstore.latest_entry_id(&provider).unwrap());
        assert!(logstore.list_namespaces().await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn test_append_and_read() {
        let dir = create_temp_dir("raft-engine-logstore-test");
        let logstore = RaftEngineLogStore::try_new(
            dir.path().to_str().unwrap().to_string(),
            &RaftEngineConfig::default(),
        )
        .await
        .unwrap();

        let namespace_id = 1;
        let cnt = 1024;
        for i in 0..cnt {
            let response = logstore
                .append(
                    EntryImpl::create(i, namespace_id, i.to_string().as_bytes().to_vec()).into(),
                )
                .await
                .unwrap();
            assert_eq!(i, response.last_entry_id);
        }
        let mut entries = HashSet::with_capacity(1024);
        let mut s = logstore
            .read(&Provider::raft_engine_provider(1), 0)
            .await
            .unwrap();
        while let Some(r) = s.next().await {
            let vec = r.unwrap();
            entries.extend(vec.into_iter().map(|e| e.entry_id()));
        }
        assert_eq!((0..cnt).collect::<HashSet<_>>(), entries);
    }

    async fn collect_entries(mut s: SendableEntryStream<'_, Entry, Error>) -> Vec<Entry> {
        let mut res = vec![];
        while let Some(r) = s.next().await {
            res.extend(r.unwrap());
        }
        res
    }

    /// The raft engine reads several regions as [LogStore] does by default.
    #[tokio::test]
    async fn test_read_regions_one_after_another() {
        let dir = create_temp_dir("raft-engine-read-regions-test");
        let logstore = new_test_log_store(&dir).await;
        let regions = [1, 2, 3].map(|number| RegionId::new(1, number));
        let mut starts = Vec::new();
        for region_id in regions {
            let provider = Provider::raft_engine_provider(region_id.as_u64());
            for entry_id in 1..=3 {
                let entry = EntryImpl::create(entry_id, region_id.as_u64(), vec![1]).into();
                logstore.append(entry).await.unwrap();
            }
            starts.push((region_id, provider, 2));
        }
        starts[1].1 = Provider::kafka_provider("topic".to_string());
        let stream = logstore.read_regions(starts).await.unwrap();
        let mut read = Vec::new();
        for (region_id, entries) in stream.collect::<Vec<_>>().await {
            match entries {
                Ok(entries) => read.extend(entries.iter().map(|e| (region_id, Some(e.entry_id())))),
                Err(_) => read.push((region_id, None)),
            }
        }
        let [first, failed, last] = regions;
        assert_eq!(
            vec![
                (first, Some(2)),
                (first, Some(3)),
                (failed, None),
                (last, Some(2)),
                (last, Some(3)),
            ],
            read
        );
    }

    #[tokio::test]
    async fn test_close_with_retained_read_stream() {
        let dir = create_temp_dir("raft-engine-logstore-retained-reader-test");
        // One entry per batch and a one-batch channel: the reader blocks on its second send.
        let config = RaftEngineConfig {
            read_batch_size: 1,
            ..Default::default()
        };
        let logstore =
            RaftEngineLogStore::try_new(dir.path().to_str().unwrap().to_string(), &config)
                .await
                .unwrap();
        for id in 1..=4 {
            logstore
                .append(EntryImpl::create(id, 1, id.to_string().into_bytes()).into())
                .await
                .unwrap();
        }
        // Kept but never consumed, as a caller that holds a stream across shutdown would.
        let stream = logstore
            .read(&Provider::raft_engine_provider(1), 1)
            .await
            .unwrap();
        let preallocated = log_files_size(dir.path()) >= PREALLOCATION_THRESHOLD;

        tokio::time::timeout(Duration::from_secs(10), logstore.close())
            .await
            .expect("close must not wait for the stream to be consumed")
            .unwrap();
        if preallocated {
            assert!(log_files_size(dir.path()) < PREALLOCATION_THRESHOLD);
        }

        // The reader released the engine, so the directory can be reopened with all entries.
        let reopened =
            RaftEngineLogStore::try_new(dir.path().to_str().unwrap().to_string(), &config)
                .await
                .unwrap();
        let entries = collect_entries(
            reopened
                .read(&Provider::raft_engine_provider(1), 1)
                .await
                .unwrap(),
        )
        .await;
        assert_eq!(4, entries.len());
        reopened.close().await.unwrap();

        // The cancelled read ends with an error, not with an end of stream that would pass for a
        // complete read of the WAL.
        let batches = stream.collect::<Vec<_>>().await;
        assert!(batches.len() < 4);
        assert!(matches!(
            batches.last(),
            Some(Err(Error::IllegalState { .. }))
        ));
    }

    #[tokio::test]
    async fn test_close_closes_active_log_file() {
        let dir = create_temp_dir("raft-engine-logstore-close-test");
        let logstore = RaftEngineLogStore::try_new(
            dir.path().to_str().unwrap().to_string(),
            &RaftEngineConfig::default(),
        )
        .await
        .unwrap();
        logstore
            .append(EntryImpl::create(1, 1, "1".as_bytes().to_vec()).into())
            .await
            .unwrap();
        let preallocated = log_files_size(dir.path()) >= PREALLOCATION_THRESHOLD;

        logstore.close().await.unwrap();
        if preallocated {
            assert!(log_files_size(dir.path()) < PREALLOCATION_THRESHOLD);
        }

        // Closing released the engine, so the directory can be reopened with the entry intact.
        let reopened = RaftEngineLogStore::try_new(
            dir.path().to_str().unwrap().to_string(),
            &RaftEngineConfig::default(),
        )
        .await
        .unwrap();
        let entries = collect_entries(
            reopened
                .read(&Provider::raft_engine_provider(1), 1)
                .await
                .unwrap(),
        )
        .await;
        assert_eq!(1, entries.len());
        assert_eq!(1, entries[0].entry_id());
        reopened.close().await.unwrap();
    }

    #[tokio::test]
    async fn test_reopen() {
        let dir = create_temp_dir("raft-engine-logstore-reopen-test");
        {
            let logstore = RaftEngineLogStore::try_new(
                dir.path().to_str().unwrap().to_string(),
                &RaftEngineConfig::default(),
            )
            .await
            .unwrap();
            assert!(
                logstore
                    .append(EntryImpl::create(1, 1, "1".as_bytes().to_vec()).into())
                    .await
                    .is_ok()
            );
            let entries = logstore
                .read(&Provider::raft_engine_provider(1), 1)
                .await
                .unwrap()
                .collect::<Vec<_>>()
                .await;
            assert_eq!(1, entries.len());
            logstore.stop().await.unwrap();
        }

        let logstore = RaftEngineLogStore::try_new(
            dir.path().to_str().unwrap().to_string(),
            &RaftEngineConfig::default(),
        )
        .await
        .unwrap();

        let entries = collect_entries(
            logstore
                .read(&Provider::raft_engine_provider(1), 1)
                .await
                .unwrap(),
        )
        .await;
        assert_eq!(1, entries.len());
        assert_eq!(1, entries[0].entry_id());
        assert_eq!(1, entries[0].region_id().as_u64());
    }

    async fn wal_dir_usage(path: impl AsRef<str>) -> usize {
        let mut size: usize = 0;
        let mut read_dir = tokio::fs::read_dir(path.as_ref()).await.unwrap();
        while let Ok(dir_entry) = read_dir.next_entry().await {
            let Some(entry) = dir_entry else {
                break;
            };
            if entry.file_type().await.unwrap().is_file() {
                let file_name = entry.file_name();
                let file_size = entry.metadata().await.unwrap().len() as usize;
                debug!("File: {file_name:?}, size: {file_size}");
                size += file_size;
            }
        }
        size
    }

    async fn new_test_log_store(dir: &TempDir) -> RaftEngineLogStore {
        let path = dir.path().to_str().unwrap().to_string();

        let config = RaftEngineConfig {
            file_size: ReadableSize::mb(2),
            purge_threshold: ReadableSize::mb(4),
            purge_interval: Duration::from_secs(5),
            ..Default::default()
        };

        RaftEngineLogStore::try_new(path, &config).await.unwrap()
    }

    #[tokio::test]
    async fn test_compaction() {
        common_telemetry::init_default_ut_logging();
        let dir = create_temp_dir("raft-engine-logstore-test");
        let logstore = new_test_log_store(&dir).await;

        let region_id = RegionId::new(1, 1);
        let namespace_id = region_id.as_u64();
        let namespace = Provider::raft_engine_provider(namespace_id);
        for id in 0..4096 {
            let entry = EntryImpl::create(id, namespace_id, [b'x'; 4096].to_vec()).into();
            let _ = logstore.append(entry).await.unwrap();
        }

        let before_purge = wal_dir_usage(dir.path().to_str().unwrap()).await;
        logstore
            .obsolete(&namespace, region_id, 4000)
            .await
            .unwrap();

        tokio::time::sleep(Duration::from_secs(6)).await;
        let after_purge = wal_dir_usage(dir.path().to_str().unwrap()).await;
        debug!(
            "Before purge: {}, after purge: {}",
            before_purge, after_purge
        );
        assert!(before_purge > after_purge);
    }

    #[tokio::test]
    async fn test_obsolete() {
        common_telemetry::init_default_ut_logging();
        let dir = create_temp_dir("raft-engine-logstore-test");
        let logstore = new_test_log_store(&dir).await;

        let region_id = RegionId::new(1, 1);
        let namespace_id = region_id.as_u64();
        let namespace = Provider::raft_engine_provider(namespace_id);
        for id in 0..1024 {
            let entry = EntryImpl::create(id, namespace_id, [b'x'; 4096].to_vec()).into();
            let _ = logstore.append(entry).await.unwrap();
        }

        logstore.obsolete(&namespace, region_id, 100).await.unwrap();
        assert_eq!(101, logstore.engine.first_index(namespace_id).unwrap());

        let res = logstore.read(&namespace, 100).await.unwrap();
        let mut vec = collect_entries(res).await;
        vec.sort_by(|a, b| a.entry_id().partial_cmp(&b.entry_id()).unwrap());
        assert_eq!(101, vec.first().unwrap().entry_id());
    }

    #[tokio::test]
    async fn test_append_batch() {
        common_telemetry::init_default_ut_logging();
        let dir = create_temp_dir("logstore-append-batch-test");
        let logstore = new_test_log_store(&dir).await;

        let entries = (0..8)
            .flat_map(|ns_id| {
                let data = [ns_id as u8].repeat(4096);
                (0..16).map(move |idx| EntryImpl::create(idx, ns_id, data.clone()).into())
            })
            .collect();

        logstore.append_batch(entries).await.unwrap();
        for ns_id in 0..8 {
            let namespace = &RaftEngineProvider::new(ns_id);
            let (first, last) = logstore.span(namespace);
            assert_eq!(0, first.unwrap());
            assert_eq!(15, last.unwrap());
        }
    }

    #[tokio::test]
    async fn test_append_batch_interleaved() {
        common_telemetry::init_default_ut_logging();
        let dir = create_temp_dir("logstore-append-batch-test");
        let logstore = new_test_log_store(&dir).await;
        let entries = vec![
            EntryImpl::create(0, 0, [b'0'; 4096].to_vec()).into(),
            EntryImpl::create(1, 0, [b'0'; 4096].to_vec()).into(),
            EntryImpl::create(0, 1, [b'1'; 4096].to_vec()).into(),
            EntryImpl::create(2, 0, [b'0'; 4096].to_vec()).into(),
            EntryImpl::create(1, 1, [b'1'; 4096].to_vec()).into(),
        ];

        logstore.append_batch(entries).await.unwrap();

        assert_eq!(
            (Some(0), Some(2)),
            logstore.span(&RaftEngineProvider::new(0))
        );
        assert_eq!(
            (Some(0), Some(1)),
            logstore.span(&RaftEngineProvider::new(1))
        );
    }

    #[tokio::test]
    async fn test_append_batch_response() {
        common_telemetry::init_default_ut_logging();
        let dir = create_temp_dir("logstore-append-batch-test");
        let logstore = new_test_log_store(&dir).await;

        let entries = vec![
            // Entry[0] from region 0.
            EntryImpl::create(0, 0, [b'0'; 4096].to_vec()).into(),
            // Entry[0] from region 1.
            EntryImpl::create(0, 1, [b'1'; 4096].to_vec()).into(),
            // Entry[1] from region 1.
            EntryImpl::create(1, 0, [b'1'; 4096].to_vec()).into(),
            // Entry[1] from region 0.
            EntryImpl::create(1, 1, [b'0'; 4096].to_vec()).into(),
            // Entry[2] from region 2.
            EntryImpl::create(2, 2, [b'2'; 4096].to_vec()).into(),
        ];

        // Ensure the last entry id returned for each region is the expected one.
        let last_entry_ids = logstore.append_batch(entries).await.unwrap().last_entry_ids;
        assert_eq!(last_entry_ids[&(0.into())], 1);
        assert_eq!(last_entry_ids[&(1.into())], 1);
        assert_eq!(last_entry_ids[&(2.into())], 2);
    }
}
