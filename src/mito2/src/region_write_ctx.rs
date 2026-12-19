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

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::mem;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use api::v1::{BulkWalEntry, Mutation, OpType, Rows, WalEntry, WriteHint};
use common_runtime::JoinHandle;
use datatypes::arrow::datatypes::SchemaRef;
use futures::future::join_all;
use futures::stream::{FuturesUnordered, StreamExt};
use snafu::ResultExt;
use store_api::logstore::LogStore;
use store_api::logstore::provider::Provider;
use store_api::metadata::RegionMetadataRef;
use store_api::storage::{RegionId, SequenceNumber};

use crate::error::{Error, Result, UnexpectedSnafu, WriteGroupSnafu};
use crate::memtable::bulk::part::BulkPart;
use crate::memtable::time_partition::PreparedWrite;
use crate::memtable::{KeyValues, MemtableId, MemtableRef};
use crate::metrics;
use crate::region::MitoRegionRef;
use crate::region::version::{VersionControlData, VersionControlRef, VersionRef};
use crate::request::OptionOutputTx;
use crate::wal::{EntryId, WalWriter};

/// Notifier to notify write result on drop.
struct WriteNotify {
    /// Error to send to the waiter.
    err: Option<Arc<Error>>,
    /// Sender to send write result to the waiter for this mutation.
    sender: OptionOutputTx,
    /// Number of rows to be written.
    num_rows: usize,
}

impl WriteNotify {
    /// Creates a new notify from the `sender`.
    fn new(sender: OptionOutputTx, num_rows: usize) -> WriteNotify {
        WriteNotify {
            err: None,
            sender,
            num_rows,
        }
    }

    /// Send result to the waiter.
    fn notify_result(&mut self) {
        if let Some(err) = &self.err {
            // Try to send the error to waiters.
            self.sender
                .send_mut(Err(err.clone()).context(WriteGroupSnafu));
        } else {
            // Send success result.
            self.sender.send_mut(Ok(self.num_rows));
        }
    }
}

impl Drop for WriteNotify {
    fn drop(&mut self) {
        // A panic may have interrupted the write, so it must not be reported as written.
        if self.err.is_none() && std::thread::panicking() {
            self.err = Some(Arc::new(
                UnexpectedSnafu {
                    reason: "the write was interrupted by a panic",
                }
                .build(),
            ));
        }
        self.notify_result();
    }
}

/// Source of writes installed into memtables.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum WriteSource {
    Request,
    WalReplay,
}

/// Context to keep region metadata and buffer write requests.
pub(crate) struct RegionWriteCtx {
    /// Source of the buffered writes.
    source: WriteSource,
    /// Whether accepted non-empty writes bypass WAL. WAL replay never sets this flag.
    has_skip_wal_writes: bool,
    /// Id of region to write.
    region_id: RegionId,
    /// Version of the region while creating the context.
    version: VersionRef,
    /// VersionControl of the region.
    version_control: VersionControlRef,
    /// Next sequence number to write.
    next_sequence: SequenceNumber,
    /// Maximum sequence number allocated by this context.
    max_sequence: Option<SequenceNumber>,
    /// Next entry id of WAL to write.
    next_entry_id: EntryId,
    /// Valid WAL entry to write.
    ///
    /// We keep [WalEntry] instead of mutations to avoid taking mutations
    /// out of the context to construct the wal entry when we write to the wal.
    wal_entry: WalEntry,
    /// Mutations that skip WAL, paired with their write notifiers.
    memtable_mutations: Vec<(Mutation, WriteNotify)>,
    /// Wal options of the region being written to.
    provider: Provider,
    /// Notifiers to send write results to waiters.
    ///
    /// The i-th notify is for the i-th mutation in `wal_entry`.
    wal_notifiers: Vec<WriteNotify>,
    /// Notifiers for bulk requests.
    bulk_notifiers: Vec<WriteNotify>,
    /// Pending bulk write requests
    pub(crate) bulk_parts: Vec<BulkPart>,
    /// The write operation is failed and we should not write to the mutable memtable.
    failed: bool,

    // Metrics:
    /// Rows to put.
    pub(crate) put_num: usize,
    /// Rows to delete.
    pub(crate) delete_num: usize,
    /// The total bytes written to the region.
    pub(crate) written_bytes: Option<Arc<AtomicU64>>,
    /// The region and its Leader deadline when the write was prepared, if the write needs a
    /// lease.
    pub(crate) lease: Option<(MitoRegionRef, u64)>,
}

impl RegionWriteCtx {
    /// Returns an empty context.
    pub(crate) fn new(
        region_id: RegionId,
        version_control: &VersionControlRef,
        provider: Provider,
        written_bytes: Option<Arc<AtomicU64>>,
        source: WriteSource,
    ) -> RegionWriteCtx {
        let VersionControlData {
            version,
            last_sequence,
            last_entry_id,
            ..
        } = version_control.current();

        RegionWriteCtx {
            source,
            has_skip_wal_writes: false,
            region_id,
            version,
            version_control: version_control.clone(),
            next_sequence: last_sequence + 1,
            max_sequence: None,
            next_entry_id: last_entry_id + 1,
            wal_entry: WalEntry::default(),
            memtable_mutations: Vec::new(),
            provider,
            wal_notifiers: Vec::new(),
            bulk_notifiers: vec![],
            failed: false,
            put_num: 0,
            delete_num: 0,
            bulk_parts: vec![],
            written_bytes,
            lease: None,
        }
    }

    /// Push mutation to the context.
    /// This method adopts the sequence number in parameters if present.
    pub(crate) fn push_mutation(
        &mut self,
        op_type: i32,
        rows: Option<Rows>,
        write_hint: Option<WriteHint>,
        tx: OptionOutputTx,
        sequence: Option<SequenceNumber>,
        skip_wal: bool,
    ) {
        if let Some(sequence) = sequence {
            self.next_sequence = sequence;
        }
        let num_rows = rows.as_ref().map(|rows| rows.rows.len()).unwrap_or(0);
        self.has_skip_wal_writes |= num_rows > 0 && self.is_skip_wal_write(skip_wal);
        let mutation = Mutation {
            op_type,
            sequence: self.next_sequence,
            rows,
            write_hint,
        };

        // Assign sequences before routing so concurrent memtable writes retain
        // their logical order regardless of the WAL policy.
        let notify = WriteNotify::new(tx, num_rows);
        if skip_wal {
            self.memtable_mutations.push((mutation, notify));
        } else {
            self.wal_entry.mutations.push(mutation);
            self.wal_notifiers.push(notify);
        }

        self.advance_sequence(num_rows);

        // Update metrics.
        match OpType::try_from(op_type) {
            Ok(OpType::Delete) => self.delete_num += num_rows,
            Ok(OpType::Put) => self.put_num += num_rows,
            Err(_) => (),
        }
    }

    /// Encode and add WAL entry to the writer.
    pub(crate) fn add_wal_entry<S: LogStore>(
        &mut self,
        wal_writer: &mut WalWriter<S>,
    ) -> Result<()> {
        // Reserve sequences before WAL writes to avoid reuse on failure.
        self.reserve_sequences();
        wal_writer.add_entry(
            self.region_id,
            self.next_entry_id,
            &self.wal_entry,
            &self.provider,
        )?;
        self.next_entry_id += 1;
        Ok(())
    }

    /// Takes the region's current version, whose mutable memtable receives the writes. Since the
    /// context was created, a memtable may have been frozen and the end of staging may have
    /// changed the partition expression, but never the columns. A context without a WAL entry
    /// also takes the entry id that earlier writes published.
    pub(crate) fn refresh_version(&mut self) {
        let current = self.version_control.current();
        debug_assert_eq!(
            current.version.metadata.column_metadatas,
            self.version.metadata.column_metadatas
        );
        debug_assert_eq!(current.version.options, self.version.options);
        if self.skip_wal() {
            self.next_entry_id = current.last_entry_id + 1;
        }
        self.version = current.version;
    }

    pub(crate) fn version(&self) -> &VersionRef {
        &self.version
    }

    #[cfg(test)]
    pub(crate) fn version_control(&self) -> &VersionControlRef {
        &self.version_control
    }

    /// Returns whether writes in this context should skip WAL.
    pub(crate) fn skip_wal(&self) -> bool {
        self.provider == Provider::Noop
            || self.version.options.skip_wal
            || (self.wal_entry.mutations.is_empty() && self.wal_entry.bulk_entries.is_empty())
    }

    /// Sets error and marks all write operations are failed.
    pub(crate) fn set_error(&mut self, err: Arc<Error>) {
        self.fail_waiters(err);

        // Fail the whole write operation.
        self.failed = true;
    }

    /// Sets error for all notifiers. The writes still go to the memtables.
    pub(crate) fn fail_waiters(&mut self, err: Arc<Error>) {
        // Set error for all notifiers.
        for notify in self
            .wal_notifiers
            .iter_mut()
            .chain(self.memtable_mutations.iter_mut().map(|(_, notify)| notify))
        {
            notify.err = Some(err.clone());
        }
        for notify in &mut self.bulk_notifiers {
            notify.err = Some(err.clone());
        }
    }

    /// Returns whether the write operation is already marked as failed.
    pub(crate) fn is_failed(&self) -> bool {
        self.failed
    }

    /// Updates next entry id.
    pub(crate) fn set_next_entry_id(&mut self, next_entry_id: EntryId) {
        self.next_entry_id = next_entry_id
    }

    /// Returns the next entry id to write.
    #[cfg(test)]
    pub(crate) fn next_entry_id(&self) -> EntryId {
        self.next_entry_id
    }

    /// Installs ordinary and bulk writes, then publishes their sequence and entry ID.
    pub(crate) async fn write_memtables(&mut self) {
        if self.failed {
            return;
        }
        // Reserve sequences for WAL replay and skip-WAL writes.
        if self.source == WriteSource::WalReplay || self.skip_wal() {
            self.reserve_sequences();
        }
        // A failed installation may leave some rows in memory.
        if self.has_skip_wal_writes {
            self.version.memtables.mutable.mark_skip_wal_writes();
        }
        let mutable_memtable = self.version.memtables.mutable.clone();
        // Held bytes shrink when the memtable encodes parts, so count written data by the decoded
        // bytes, which only grow with writes.
        let prev_decoded_bytes = self
            .written_bytes
            .as_ref()
            .map(|_| mutable_memtable.decoded_bytes());
        let num_writes =
            self.wal_entry.mutations.len() + self.memtable_mutations.len() + self.bulk_parts.len();
        match mutable_memtable.partitions().bulk_schema() {
            Some(bulk_schema) if num_writes > 1 => {
                self.write_in_sequence_order(bulk_schema).await;
            }
            _ => {
                self.write_mutations().await;
                self.write_bulk().await;
            }
        }
        if let (Some(written_bytes), Some(prev_decoded_bytes)) =
            (&self.written_bytes, prev_decoded_bytes)
        {
            let bytes = mutable_memtable
                .decoded_bytes()
                .saturating_sub(prev_decoded_bytes);
            written_bytes.fetch_add(bytes as u64, Ordering::Relaxed);
        }
        self.publish_sequence_and_entry_id();
    }

    fn is_skip_wal_write(&self, request_skip_wal: bool) -> bool {
        self.source == WriteSource::Request
            && (request_skip_wal
                || self.provider == Provider::Noop
                || self.version.options.skip_wal)
    }

    /// Consumes mutations and bulk parts and writes them into memtables that use bulk insert.
    ///
    /// Such a memtable may merge the parts it holds at any time. A merge of the writes before and
    /// after a missing one gives their row the later sequence, which hides what the missing write
    /// sets. So the writes are prepared concurrently, and a [PartInstaller] gives each memtable its
    /// parts in sequence order.
    async fn write_in_sequence_order(&mut self, bulk_schema: &SchemaRef) {
        let mutable_memtable = &self.version.memtables.mutable;
        let has_bulk_parts = !self.bulk_parts.is_empty();
        let _timer = has_bulk_parts.then(|| {
            metrics::REGION_WORKER_HANDLE_WRITE_ELAPSED
                .with_label_values(&["write_bulk"])
                .start_timer()
        });

        let mut writes = Vec::new();
        for (notify, kvs) in take_key_values(
            &self.version.metadata,
            &mut self.wal_entry,
            &mut self.wal_notifiers,
            &mut self.memtable_mutations,
        ) {
            writes.push((kvs.mutation.sequence, notify, WriteData::Mutation(kvs)));
        }
        for (part, notify) in self.bulk_parts.drain(..).zip(&mut self.bulk_notifiers) {
            writes.push((part.sequence, notify, WriteData::Bulk(part)));
        }
        writes.sort_by_key(|(sequence, ..)| *sequence);

        #[cfg(test)]
        if has_bulk_parts {
            test_hooks::pause_before_bulk_install(self.region_id, &self.version_control).await;
        }

        // JSON2 columns take their type from the rows, so each write converts them on its own.
        let columns = &self.version.metadata.column_metadatas;
        let can_share = !columns
            .iter()
            .any(|column| column.column_schema.data_type.is_json2());
        let is_small = |data: &WriteData| {
            can_share && matches!(data, WriteData::Mutation(kvs) if kvs.num_rows() < FULL_PART_ROWS)
        };
        let num_small_rows = writes
            .iter()
            .filter(|(_, _, data)| is_small(data))
            .map(|(_, _, data)| data.num_rows())
            .sum();
        let shared_rows = shared_part_rows(num_small_rows);

        let installer = Arc::new(PartInstaller::default());
        // Each task has the notifiers of its writes with the rows to count once they are installed.
        let mut tasks = Vec::new();
        let mut writes = writes.into_iter().peekable();
        while let Some((_, notify, data)) = writes.next() {
            let small = is_small(&data);
            let mutable = mutable_memtable.clone();
            let bulk_schema = bulk_schema.clone();
            let (installer, task_id) = (installer.clone(), tasks.len());
            match data {
                WriteData::Mutation(kvs) => {
                    let mut notifiers = vec![(notify, 0)];
                    let mut num_rows = kvs.num_rows();
                    let mut mutations = vec![kvs];
                    while small
                        && num_rows < shared_rows
                        && let Some((_, notify, WriteData::Mutation(kvs))) =
                            writes.next_if(|(_, _, data)| is_small(data))
                    {
                        num_rows += kvs.num_rows();
                        notifiers.push((notify, 0));
                        mutations.push(kvs);
                    }
                    let task = common_runtime::spawn_blocking_global(move || {
                        let partitions = mutable.partitions();
                        installer
                            .install(task_id, partitions.prepare_writes(&mutations, &bulk_schema))
                    });
                    tasks.push((notifiers, task));
                }
                WriteData::Bulk(part) => {
                    let notifiers = vec![(notify, part.num_rows())];
                    let task = common_runtime::spawn_blocking_global(move || {
                        let parts = mutable.partitions().prepare_write_bulk(part, &bulk_schema);
                        installer.install(task_id, vec![(1, parts)])
                    });
                    tasks.push((notifiers, task));
                }
            }
        }

        // Wait for all tasks before a panic spreads, so none outlives this write.
        let tasks = tasks
            .into_iter()
            .map(|(notifiers, task)| async move { (notifiers, task.await) });
        let tasks = join_all(tasks).await;
        let mut helpers = Vec::new();
        loop {
            // A helper may have started another one.
            let next = installer.take_helpers();
            if next.is_empty() {
                break;
            }
            helpers.extend(join_all(next).await);
        }
        for helper in helpers {
            helper.unwrap();
        }
        let errors = installer.take_errors();
        for (task_id, (notifiers, runs)) in tasks.into_iter().enumerate() {
            let mut notifiers = notifiers.into_iter();
            for (run, num_writes) in runs.unwrap().into_iter().enumerate() {
                let err = errors.get(&(task_id, run));
                for (notify, num_rows) in notifiers.by_ref().take(num_writes) {
                    if err.is_none() {
                        self.put_num += num_rows;
                    } else {
                        notify.err = err.cloned();
                    }
                }
            }
        }
    }

    /// Consumes mutations and writes them into mutable memtables.
    async fn write_mutations(&mut self) {
        if self.failed {
            return;
        }

        let mutable_memtable = self.version.memtables.mutable.clone();

        let mut mutations = take_key_values(
            &self.version.metadata,
            &mut self.wal_entry,
            &mut self.wal_notifiers,
            &mut self.memtable_mutations,
        );

        if mutations.len() == 1 {
            if let Err(err) = mutable_memtable.write(&mutations[0].1) {
                mutations[0].0.err = Some(Arc::new(err));
            }
        } else {
            let mut tasks = FuturesUnordered::new();
            for (notify, kvs) in mutations {
                let mutable = mutable_memtable.clone();
                // use tokio runtime to schedule tasks.
                let task = common_runtime::spawn_blocking_global(move || mutable.write(&kvs));
                tasks.push(async move { (notify, task.await) });
            }

            while let Some((notify, result)) = tasks.next().await {
                // First unwrap the result from `spawn` above.
                if let Err(err) = result.unwrap() {
                    notify.err = Some(Arc::new(err));
                }
            }
        }
    }

    pub(crate) fn push_bulk(
        &mut self,
        sender: OptionOutputTx,
        mut bulk: BulkPart,
        sequence: Option<SequenceNumber>,
        skip_wal: bool,
    ) -> bool {
        if let Some(sequence) = sequence {
            self.next_sequence = sequence;
        }
        bulk.sequence = self.next_sequence;
        bulk.min_sequence = self.next_sequence;
        if !skip_wal {
            let entry = match BulkWalEntry::try_from(&bulk) {
                Ok(entry) => entry,
                Err(e) => {
                    sender.send(Err(e));
                    return false;
                }
            };
            self.wal_entry.bulk_entries.push(entry);
        }

        self.has_skip_wal_writes |= bulk.num_rows() > 0 && self.is_skip_wal_write(skip_wal);
        // WriteAttribution requires the input count on success, before any deduplication.
        self.bulk_notifiers
            .push(WriteNotify::new(sender, bulk.num_rows()));

        self.advance_sequence(bulk.num_rows());
        self.bulk_parts.push(bulk);
        true
    }

    async fn write_bulk(&mut self) {
        if self.failed || self.bulk_parts.is_empty() {
            return;
        }
        #[cfg(test)]
        test_hooks::pause_before_bulk_install(self.region_id, &self.version_control).await;
        let _timer = metrics::REGION_WORKER_HANDLE_WRITE_ELAPSED
            .with_label_values(&["write_bulk"])
            .start_timer();

        let mutable_memtable = &self.version.memtables.mutable;

        if self.bulk_parts.len() == 1 {
            let part = self.bulk_parts.swap_remove(0);
            let num_rows = part.num_rows();
            if let Err(e) = self.version.memtables.mutable.write_bulk(part) {
                self.bulk_notifiers[0].err = Some(Arc::new(e));
            } else {
                self.put_num += num_rows;
            }
            return;
        }

        let mut tasks = FuturesUnordered::new();
        for (i, part) in self.bulk_parts.drain(..).enumerate() {
            let mutable = mutable_memtable.clone();
            tasks.push(common_runtime::spawn_blocking_global(move || {
                let num_rows = part.num_rows();
                (i, mutable.write_bulk(part), num_rows)
            }));
        }
        while let Some(result) = tasks.next().await {
            // first unwrap the result from `spawn` above
            let (i, result, num_rows) = result.unwrap();
            if let Err(err) = result {
                self.bulk_notifiers[i].err = Some(Arc::new(err));
            } else {
                self.put_num += num_rows;
            }
        }
    }

    /// Advances the sequence number and records the maximum.
    fn advance_sequence(&mut self, num_rows: usize) {
        self.next_sequence += num_rows as u64;
        if num_rows > 0 {
            let sequence = self.next_sequence - 1;
            self.max_sequence = Some(self.max_sequence.map_or(sequence, |max| max.max(sequence)));
        }
    }

    pub(crate) fn reserve_sequences(&self) {
        if let Some(sequence) = self.max_sequence {
            self.version_control.update_last_sequence(sequence);
        }
    }

    /// Publishes the assigned sequences and entry id to the region's committed
    /// watermark. Only call after all writes have completed; a failed context
    /// must not publish.
    fn publish_sequence_and_entry_id(&self) {
        if self.failed {
            return;
        }
        if let Some(sequence) = self.max_sequence {
            self.version_control
                .set_sequence_and_entry_id(sequence, self.next_entry_id - 1);
        } else {
            // Empty entries only update the entry id.
            self.version_control.set_entry_id(self.next_entry_id - 1);
        }
    }
}

/// The memtable buffers parts with fewer rows than this and sorts their rows again later.
const MIN_PART_ROWS: usize = 1024;
/// The rows that a memtable buffers before it sorts them into one part.
const FULL_PART_ROWS: usize = 4096;
/// The number of parts to convert at the same time.
const SHARED_PARTS: usize = 8;
/// More parts with fewer rows than this cost more than they save.
const MIN_SHARED_ROWS: usize = 256;

/// Returns the rows after which a part that small mutations share takes no more of them, when
/// these mutations have `num_rows` rows in total.
fn shared_part_rows(num_rows: usize) -> usize {
    let rows = num_rows / SHARED_PARTS;
    if num_rows < FULL_PART_ROWS {
        // The memtable buffers the rows in any case.
        rows.max(MIN_SHARED_ROWS)
    } else {
        // Sorts the rows once, in parts that the memtable does not buffer.
        rows.clamp(MIN_PART_ROWS, FULL_PART_ROWS)
    }
}

/// Identifies writes that share their parts: a task, and the position of the writes in it.
type RunId = (usize, usize);
/// A part of a run and the memtable that takes it.
type RunPart = (RunId, MemtableRef, BulkPart);

/// Installs the parts of concurrent tasks into each memtable in the order of the tasks.
///
/// No task waits for another. A task that completes the next parts in order also installs those of
/// later tasks that are ready. It starts helpers if it leaves many rows for other memtables.
#[derive(Default)]
struct PartInstaller {
    state: Mutex<InstallerState>,
}

#[derive(Default)]
struct InstallerState {
    /// Parts of the tasks that are ahead of an earlier one, by task.
    early: BTreeMap<usize, Vec<RunPart>>,
    /// The first task that is not prepared yet.
    next_task: usize,
    /// Parts to install, in order.
    ready: BTreeMap<MemtableId, MemtableQueue>,
    errors: HashMap<RunId, Arc<Error>>,
    /// Tasks that only install parts.
    helpers: Vec<JoinHandle<()>>,
}

#[derive(Default)]
struct MemtableQueue {
    parts: VecDeque<RunPart>,
    /// Whether a task is installing parts into the memtable.
    busy: bool,
}

impl MemtableQueue {
    fn num_rows(&self) -> usize {
        self.parts.iter().map(|(_, _, part)| part.num_rows()).sum()
    }
}

impl PartInstaller {
    /// Takes the prepared runs of a task, with the number of writes in each, and installs what is
    /// ready. Returns the number of writes in each run.
    fn install(
        self: &Arc<Self>,
        task_id: usize,
        runs: Vec<(usize, Result<PreparedWrite>)>,
    ) -> Vec<usize> {
        let mut num_writes = Vec::with_capacity(runs.len());
        let mut prepared = Vec::new();
        let mut state = self.state.lock().unwrap();
        for (run, (n, parts)) in runs.into_iter().enumerate() {
            num_writes.push(n);
            let id = (task_id, run);
            match parts {
                Ok(parts) => prepared.extend(
                    parts
                        .into_iter()
                        .map(|(memtable, part)| (id, memtable, part)),
                ),
                Err(err) => {
                    state.errors.insert(id, Arc::new(err));
                }
            }
        }
        state.add(task_id, prepared);
        drop(state);
        self.install_ready();
        num_writes
    }

    /// Installs parts until no memtable has any that another task does not take care of.
    fn install_ready(self: &Arc<Self>) {
        let mut state = self.state.lock().unwrap();
        while let Some((memtable_id, parts)) = state.take_ready() {
            // The memtable may sort this many rows, so do not let the next memtable wait.
            if state
                .idle_queues()
                .any(|(_, queue)| queue.num_rows() >= MIN_PART_ROWS)
            {
                let installer = self.clone();
                let helper =
                    common_runtime::spawn_blocking_global(move || installer.install_ready());
                state.helpers.push(helper);
            }
            drop(state);
            let mut errors = Vec::new();
            for (id, memtable, part) in parts {
                if let Err(err) = memtable.write_bulk(part) {
                    errors.push((id, Arc::new(err)));
                }
            }
            state = self.state.lock().unwrap();
            state.errors.extend(errors);
            state.ready.get_mut(&memtable_id).unwrap().busy = false;
        }
    }

    fn take_helpers(&self) -> Vec<JoinHandle<()>> {
        mem::take(&mut self.state.lock().unwrap().helpers)
    }

    fn take_errors(&self) -> HashMap<RunId, Arc<Error>> {
        mem::take(&mut self.state.lock().unwrap().errors)
    }
}

impl InstallerState {
    /// Adds the parts of a task, and queues the parts of the tasks that are next in order.
    fn add(&mut self, task_id: usize, parts: Vec<RunPart>) {
        self.early.insert(task_id, parts);
        while let Some(parts) = self.early.remove(&self.next_task) {
            self.next_task += 1;
            for part in parts {
                let queue = self.ready.entry(part.1.id()).or_default();
                queue.parts.push_back(part);
            }
        }
    }

    /// Takes the parts of a memtable into which no other task is installing parts.
    fn take_ready(&mut self) -> Option<(MemtableId, VecDeque<RunPart>)> {
        let (id, queue) = self.idle_queues().next()?;
        queue.busy = true;
        Some((*id, mem::take(&mut queue.parts)))
    }

    /// Returns the queues with parts that no task is installing.
    fn idle_queues(&mut self) -> impl Iterator<Item = (&MemtableId, &mut MemtableQueue)> {
        self.ready
            .iter_mut()
            .filter(|(_, queue)| !queue.busy && !queue.parts.is_empty())
    }
}

/// Data of a write.
enum WriteData {
    Mutation(KeyValues),
    Bulk(BulkPart),
}

impl WriteData {
    fn num_rows(&self) -> usize {
        match self {
            WriteData::Mutation(kvs) => kvs.num_rows(),
            WriteData::Bulk(part) => part.num_rows(),
        }
    }
}

/// Takes the mutations that have rows out of a context, with their notifiers. The notifiers stay
/// in the context until all writes complete.
fn take_key_values<'a>(
    metadata: &RegionMetadataRef,
    wal_entry: &mut WalEntry,
    wal_notifiers: &'a mut [WriteNotify],
    memtable_mutations: &'a mut [(Mutation, WriteNotify)],
) -> Vec<(&'a mut WriteNotify, KeyValues)> {
    debug_assert_eq!(wal_notifiers.len(), wal_entry.mutations.len());

    mem::take(&mut wal_entry.mutations)
        .into_iter()
        .zip(wal_notifiers)
        .chain(
            memtable_mutations
                .iter_mut()
                .map(|(mutation, notify)| (mem::take(mutation), notify)),
        )
        .filter_map(|(mutation, notify)| Some((notify, KeyValues::new(metadata, mutation)?)))
        .collect()
}

/// Test-only hooks to make write ordering races deterministic.
#[cfg(test)]
pub(crate) mod test_hooks {
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicU64, Ordering};

    use store_api::storage::RegionId;
    use tokio::sync::watch;

    use crate::region::version::VersionControlRef;

    /// Channels of an armed bulk-install barrier; dropping the senders (by
    /// disarming) unblocks writes paused on it.
    struct ActiveBarrier {
        id: u64,
        /// Only bulk writes for this region on this version control (Arc
        /// identity) pause at the barrier.
        target_region_id: RegionId,
        target_version_control: VersionControlRef,
        reached: watch::Sender<bool>,
        release: watch::Sender<bool>,
    }

    static ACTIVE_BARRIERS: Mutex<Vec<ActiveBarrier>> = Mutex::new(Vec::new());
    static NEXT_BARRIER_ID: AtomicU64 = AtomicU64::new(1);

    fn lock_active_barriers() -> std::sync::MutexGuard<'static, Vec<ActiveBarrier>> {
        // Never let a poisoned mutex (e.g. a panic in another test while
        // holding the lock) hang or break unrelated tests.
        ACTIVE_BARRIERS
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// RAII guard: releasing (or dropping) it unblocks a paused write and
    /// disarms the barrier.
    pub(crate) struct BulkInstallBarrier {
        id: u64,
        reached_rx: watch::Receiver<bool>,
        release_tx: watch::Sender<bool>,
        released: bool,
    }

    impl BulkInstallBarrier {
        pub(crate) async fn wait_until_reached(&mut self) {
            if !*self.reached_rx.borrow() {
                let _ = self.reached_rx.wait_for(|reached| *reached).await;
            }
        }

        pub(crate) fn release(&mut self) {
            if self.released {
                return;
            }
            self.released = true;
            let _ = self.release_tx.send(true);
            disarm_barrier(self.id);
        }
    }

    impl Drop for BulkInstallBarrier {
        fn drop(&mut self) {
            self.release();
        }
    }

    /// Arms a bulk-install barrier for the target and returns the owning
    /// guard; barriers of concurrently running tests stay independent.
    pub(crate) fn arm_bulk_install_barrier(
        target_region_id: RegionId,
        target_version_control: VersionControlRef,
    ) -> BulkInstallBarrier {
        let (reached_tx, reached_rx) = watch::channel(false);
        let (release_tx, _release_rx) = watch::channel(false);
        let id = NEXT_BARRIER_ID.fetch_add(1, Ordering::Relaxed);
        lock_active_barriers().push(ActiveBarrier {
            id,
            target_region_id,
            target_version_control,
            reached: reached_tx,
            release: release_tx.clone(),
        });
        BulkInstallBarrier {
            id,
            reached_rx,
            release_tx,
            released: false,
        }
    }

    fn disarm_barrier(id: u64) {
        lock_active_barriers().retain(|barrier| barrier.id != id);
    }

    /// Pauses a bulk write before installing its parts until the barrier is
    /// released or disarmed.
    pub(crate) async fn pause_before_bulk_install(
        region_id: RegionId,
        version_control: &VersionControlRef,
    ) {
        let (reached_tx, release_rx) = {
            let active = lock_active_barriers();
            let Some(barrier) = active.iter().find(|barrier| {
                barrier.target_region_id == region_id
                    && std::sync::Arc::ptr_eq(&barrier.target_version_control, version_control)
            }) else {
                return;
            };
            (barrier.reached.clone(), barrier.release.subscribe())
        };
        let _ = reached_tx.send(true);
        let mut release_rx = release_rx;
        if !*release_rx.borrow() {
            // The sender is dropped when the barrier is disarmed, which makes
            // `wait_for` return an error instead of hanging forever.
            let _ = release_rx.wait_for(|released| *released).await;
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicUsize;
    use std::sync::{Arc, Mutex};
    use std::time::{Duration, Instant};

    use api::helper::encode_json_value;
    use api::v1::value::ValueData;
    use api::v1::{Row, SemanticType};
    use common_recordbatch::DfRecordBatch;
    use datatypes::arrow::array::{
        ArrayRef, AsArray, Float64Array, Int64Array, StringArray, TimestampMillisecondArray,
        UInt32Array,
    };
    use datatypes::arrow::datatypes::{
        DataType, Field, Float64Type, Schema, TimestampMillisecondType,
    };
    use datatypes::data_type::ConcreteDataType;
    use datatypes::extension::json::Json2ExtensionType;
    use datatypes::json::value::JsonValue;
    use datatypes::schema::ColumnSchema;
    use datatypes::types::json_type::{JsonNativeType, JsonObjectType};
    use mito_codec::key_values::KeyValue;
    use prost::Message;
    use rstest::rstest;
    use serde_json::json;
    use store_api::logstore::provider::Provider;
    use store_api::metadata::{ColumnMetadata, RegionMetadataBuilder};
    use store_api::storage::ColumnId;
    use tokio::sync::oneshot;

    use super::*;
    use crate::error::UnexpectedSnafu;
    use crate::memtable::bulk::part::BulkPart;
    use crate::memtable::bulk::{BulkMemtable, BulkMemtableConfig};
    use crate::memtable::time_partition::TimePartitions;
    use crate::memtable::time_series::TimeSeriesMemtableBuilder;
    use crate::memtable::{
        Memtable, MemtableBuilder, MemtableId, MemtableRanges, MemtableRef, MemtableStats,
        RangesOptions,
    };
    use crate::region::options::MergeMode;
    use crate::region::version::{VersionBuilder, VersionControl};
    use crate::test_util::memtable_util::{
        build_key_values_with_ts_seq_values, metadata_for_test, region_metadata_to_row_schema,
    };
    use crate::test_util::version_util::VersionControlBuilder;

    #[test]
    fn test_write_notify_dropped_by_panic_reports_error() {
        let (tx, rx) = oneshot::channel();
        let notify = WriteNotify::new(OptionOutputTx::from(tx), 3);
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
            let _notify = notify;
            panic!("interrupt the write");
        }))
        .unwrap_err();
        assert!(rx.blocking_recv().unwrap().is_err());
    }

    #[test]
    fn test_request_skip_wal_preserves_sequences_and_other_writes() {
        // Ablate only the request flag: the workload and sequence allocation stay identical.
        check_request_skip_wal_preserves_sequences_and_other_writes(false, false);
        check_request_skip_wal_preserves_sequences_and_other_writes(false, true);
        check_request_skip_wal_preserves_sequences_and_other_writes(true, false);
        check_request_skip_wal_preserves_sequences_and_other_writes(true, true);
    }

    fn check_request_skip_wal_preserves_sequences_and_other_writes(
        skip_wal: bool,
        bulk_skip_wal: bool,
    ) {
        let builder = VersionControlBuilder::new();
        let region_id = builder.region_id();
        let version_control = Arc::new(builder.build());
        let mut ctx = RegionWriteCtx::new(
            region_id,
            &version_control,
            Provider::raft_engine_provider(region_id.as_u64()),
            None,
            WriteSource::Request,
        );
        for (op_type, skip, num_rows) in [
            (OpType::Put, skip_wal, 2),
            (OpType::Put, false, 3),
            (OpType::Delete, false, 1),
        ] {
            ctx.push_mutation(
                op_type as i32,
                Some(Rows {
                    schema: vec![],
                    rows: vec![api::v1::Row::default(); num_rows],
                }),
                None,
                OptionOutputTx::none(),
                None,
                skip,
            );
        }
        // Unequal row counts make a notifier/mutation pairing mismatch visible.
        for (mutation, notify) in ctx
            .wal_entry
            .mutations
            .iter()
            .zip(&ctx.wal_notifiers)
            .chain(
                ctx.memtable_mutations
                    .iter()
                    .map(|(mutation, notify)| (mutation, notify)),
            )
        {
            assert_eq!(mutation.rows.as_ref().unwrap().rows.len(), notify.num_rows);
        }
        assert!(ctx.push_bulk(OptionOutputTx::none(), new_bulk_part(), None, bulk_skip_wal));
        assert!(!ctx.skip_wal());
        assert_eq!(ctx.next_sequence, 9);
        assert_eq!(
            ctx.wal_entry.bulk_entries.len(),
            usize::from(!bulk_skip_wal)
        );
        assert_eq!(ctx.bulk_parts[0].sequence, 7);
        assert_eq!(ctx.bulk_parts[0].min_sequence, 7);
        let sequences: Vec<_> = ctx.wal_entry.mutations.iter().map(|m| m.sequence).collect();
        assert_eq!(sequences, if skip_wal { vec![3, 6] } else { vec![1, 3, 6] });
        // Check the actual WAL bytes after routing the mutations.
        let encoded = crate::wal::encoder::WalEntryEncoder::new().encode_to_vec(&ctx.wal_entry);
        let decoded = WalEntry::decode(encoded.as_slice()).unwrap();
        assert_eq!(
            decoded
                .mutations
                .iter()
                .map(|m| m.sequence)
                .collect::<Vec<_>>(),
            sequences
        );
        assert_eq!(decoded.bulk_entries, ctx.wal_entry.bulk_entries);
        assert_eq!(ctx.wal_entry.mutations.len(), if skip_wal { 2 } else { 3 });
        assert_eq!(ctx.memtable_mutations.len(), usize::from(skip_wal));
        if skip_wal {
            assert_eq!(ctx.memtable_mutations[0].0.sequence, 1);
        }
        assert_eq!(
            ctx.wal_entry.mutations.last().unwrap().op_type,
            OpType::Delete as i32
        );
    }

    #[test]
    fn test_internal_delete_respects_skip_wal_flag() {
        check_internal_delete_respects_skip_wal_flag(false);
        check_internal_delete_respects_skip_wal_flag(true);
    }

    fn check_internal_delete_respects_skip_wal_flag(skip_wal: bool) {
        let builder = VersionControlBuilder::new();
        let region_id = builder.region_id();
        let version_control = Arc::new(builder.build());
        let mut ctx = RegionWriteCtx::new(
            region_id,
            &version_control,
            Provider::raft_engine_provider(region_id.as_u64()),
            None,
            WriteSource::Request,
        );
        ctx.push_mutation(
            OpType::Delete as i32,
            Some(Rows {
                schema: vec![],
                rows: vec![api::v1::Row::default(); 2],
            }),
            None,
            OptionOutputTx::none(),
            None,
            skip_wal,
        );
        assert_eq!(ctx.skip_wal(), skip_wal);
        assert_eq!(ctx.next_sequence, 3);
        assert_eq!(ctx.delete_num, 2);
        assert_eq!(ctx.wal_entry.mutations.len(), usize::from(!skip_wal));
        assert_eq!(ctx.memtable_mutations.len(), usize::from(skip_wal));
        let encoded = crate::wal::encoder::WalEntryEncoder::new().encode_to_vec(&ctx.wal_entry);
        let decoded = WalEntry::decode(encoded.as_slice()).unwrap();
        if skip_wal {
            assert!(decoded.mutations.is_empty());
        } else {
            assert_eq!(decoded, ctx.wal_entry);
        }
    }

    #[test]
    fn test_all_request_skip_wal_keeps_entry_id_and_propagates_errors() {
        let builder = VersionControlBuilder::new();
        let region_id = builder.region_id();
        let version_control = Arc::new(builder.build());
        let mut ctx = RegionWriteCtx::new(
            region_id,
            &version_control,
            Provider::raft_engine_provider(region_id.as_u64()),
            None,
            WriteSource::Request,
        );
        let (tx, rx) = oneshot::channel();
        ctx.push_mutation(
            OpType::Put as i32,
            Some(Rows {
                schema: vec![],
                rows: vec![api::v1::Row::default(); 2],
            }),
            None,
            OptionOutputTx::from(tx),
            None,
            true,
        );
        assert!(ctx.skip_wal());
        assert!(ctx.wal_entry.mutations.is_empty());
        assert_eq!(ctx.memtable_mutations.len(), 1);
        assert_eq!(ctx.next_entry_id(), 1);
        assert_eq!(ctx.next_sequence, 3);
        ctx.set_error(Arc::new(
            UnexpectedSnafu {
                reason: "wal failed".to_string(),
            }
            .build(),
        ));
        drop(ctx);
        assert!(rx.blocking_recv().unwrap().is_err());
    }

    #[test]
    fn test_bulk_skip_wal_preserves_sequences() {
        check_bulk_skip_wal_preserves_sequences(false);
        check_bulk_skip_wal_preserves_sequences(true);
    }

    fn check_bulk_skip_wal_preserves_sequences(skip_wal: bool) {
        let builder = VersionControlBuilder::new();
        let region_id = builder.region_id();
        let version_control = Arc::new(builder.build());
        let mut ctx = RegionWriteCtx::new(
            region_id,
            &version_control,
            Provider::raft_engine_provider(region_id.as_u64()),
            None,
            WriteSource::Request,
        );
        // Alternate policies in one context, retaining all parts for the memtable.
        for skip in [skip_wal, false, skip_wal] {
            assert!(ctx.push_bulk(OptionOutputTx::none(), new_bulk_part(), None, skip));
        }
        assert_eq!(ctx.next_sequence, 7);
        assert_eq!(ctx.bulk_notifiers.len(), 3);
        assert_eq!(
            ctx.bulk_parts
                .iter()
                .map(|p| p.sequence)
                .collect::<Vec<_>>(),
            vec![1, 3, 5]
        );
        let encoded = crate::wal::encoder::WalEntryEncoder::new().encode_to_vec(&ctx.wal_entry);
        let decoded = WalEntry::decode(encoded.as_slice()).unwrap();
        assert_eq!(
            decoded
                .bulk_entries
                .iter()
                .map(|e| e.sequence)
                .collect::<Vec<_>>(),
            if skip_wal { vec![3] } else { vec![1, 3, 5] }
        );
    }

    #[test]
    fn test_set_error_marks_bulk_notifiers_failed() {
        check_set_error_marks_bulk_notifiers_failed(false);
        check_set_error_marks_bulk_notifiers_failed(true);
    }

    fn check_set_error_marks_bulk_notifiers_failed(skip_wal: bool) {
        let builder = VersionControlBuilder::new();
        let region_id = builder.region_id();
        let version_control = Arc::new(builder.build());
        let mut ctx = RegionWriteCtx::new(
            region_id,
            &version_control,
            Provider::noop_provider(),
            None,
            WriteSource::Request,
        );
        let (tx, rx) = oneshot::channel();

        assert!(ctx.push_bulk(OptionOutputTx::from(tx), new_bulk_part(), None, skip_wal));
        assert_eq!(ctx.wal_entry.bulk_entries.len(), usize::from(!skip_wal));
        assert_eq!(ctx.bulk_parts.len(), 1);
        ctx.set_error(Arc::new(
            UnexpectedSnafu {
                reason: "wal failed".to_string(),
            }
            .build(),
        ));
        drop(ctx);

        let result = rx.blocking_recv().unwrap();
        assert!(result.is_err(), "bulk notifier should report WAL error");
    }

    #[tokio::test]
    async fn test_skip_wal_writes_source_and_policy() {
        use api::v1::helper::{tag_column_schema, time_index_column_schema};
        use api::v1::value::ValueData;
        use api::v1::{ColumnDataType, Row, Value};

        for source in [WriteSource::Request, WriteSource::WalReplay] {
            for skip_wal in [false, true] {
                for bulk in [false, true] {
                    for fail_before_install in [false, true] {
                        let mut builder = VersionControlBuilder::new();
                        // Only a memtable that holds rows reports skip-WAL writes, so use one that
                        // keeps them.
                        builder
                            .set_memtable_builder(Arc::new(TimeSeriesMemtableBuilder::default()));
                        let region_id = builder.region_id();
                        let version_control = Arc::new(builder.build());
                        let mut ctx = RegionWriteCtx::new(
                            region_id,
                            &version_control,
                            Provider::raft_engine_provider(region_id.as_u64()),
                            None,
                            source,
                        );
                        let (tx, rx) = oneshot::channel();
                        if bulk {
                            let mut part = new_bulk_part();
                            part.fill_missing_columns(&ctx.version.metadata).unwrap();
                            assert!(ctx.push_bulk(OptionOutputTx::from(tx), part, None, skip_wal));
                        } else {
                            ctx.push_mutation(
                                OpType::Put as i32,
                                Some(Rows {
                                    schema: vec![
                                        time_index_column_schema(
                                            "ts",
                                            ColumnDataType::TimestampMillisecond,
                                        ),
                                        tag_column_schema("tag_0", ColumnDataType::String),
                                    ],
                                    rows: vec![Row {
                                        values: vec![
                                            crate::test_util::ts_ms_value(0),
                                            Value {
                                                value_data: Some(ValueData::StringValue(
                                                    "a".to_string(),
                                                )),
                                            },
                                        ],
                                    }],
                                }),
                                None,
                                OptionOutputTx::from(tx),
                                None,
                                skip_wal,
                            );
                        }
                        if fail_before_install {
                            ctx.set_error(Arc::new(
                                UnexpectedSnafu {
                                    reason: "WAL append failed".to_string(),
                                }
                                .build(),
                            ));
                        }
                        ctx.write_memtables().await;
                        assert_eq!(
                            version_control
                                .current()
                                .version
                                .memtables
                                .has_skip_wal_writes(),
                            source == WriteSource::Request && skip_wal && !fail_before_install,
                            "source={source:?}, skip_wal={skip_wal}, bulk={bulk}, failed={fail_before_install}",
                        );
                        assert_eq!(
                            version_control.committed_sequence(),
                            if fail_before_install {
                                0
                            } else if bulk {
                                2
                            } else {
                                1
                            }
                        );
                        drop(ctx);
                        assert_eq!(rx.await.unwrap().is_err(), fail_before_install);
                    }
                }
            }
        }
    }

    #[test]
    fn test_skip_wal_writes_region_policy_and_empty_requests() {
        for source in [WriteSource::Request, WriteSource::WalReplay] {
            for noop in [false, true] {
                for region_skip_wal in [false, true] {
                    let builder = VersionControlBuilder::new();
                    let region_id = builder.region_id();
                    let mut version = builder.build_version();
                    version.options.skip_wal = region_skip_wal;
                    let version_control =
                        Arc::new(crate::region::version::VersionControl::new(version));
                    let provider = if noop {
                        Provider::Noop
                    } else {
                        Provider::raft_engine_provider(region_id.as_u64())
                    };
                    let mut ctx =
                        RegionWriteCtx::new(region_id, &version_control, provider, None, source);
                    ctx.push_mutation(
                        OpType::Put as i32,
                        None,
                        None,
                        OptionOutputTx::none(),
                        None,
                        true,
                    );
                    assert!(!ctx.has_skip_wal_writes);
                    ctx.push_mutation(
                        OpType::Put as i32,
                        Some(Rows {
                            schema: vec![],
                            rows: vec![api::v1::Row::default()],
                        }),
                        None,
                        OptionOutputTx::none(),
                        None,
                        false,
                    );
                    assert_eq!(
                        ctx.has_skip_wal_writes,
                        source == WriteSource::Request && (noop || region_skip_wal)
                    );
                }
            }
        }
    }

    fn new_bulk_part() -> BulkPart {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "ts",
            DataType::Timestamp(datatypes::arrow::datatypes::TimeUnit::Millisecond, None),
            false,
        )]));
        let arrays = vec![Arc::new(TimestampMillisecondArray::from(vec![1, 2])) as ArrayRef];
        let batch = DfRecordBatch::try_new(schema, arrays).unwrap();

        BulkPart {
            batch,
            max_timestamp: 2,
            min_timestamp: 1,
            sequence: 0,
            min_sequence: 0,
            timestamp_index: 0,
            raw_data: None,
        }
    }

    fn sequence_rows(num_rows: usize) -> Rows {
        use api::v1::helper::{tag_column_schema, time_index_column_schema};
        Rows {
            schema: vec![
                time_index_column_schema("ts", api::v1::ColumnDataType::TimestampMillisecond),
                tag_column_schema("tag_0", api::v1::ColumnDataType::String),
            ],
            rows: (0..num_rows)
                .map(|i| api::v1::Row {
                    values: vec![
                        crate::test_util::ts_ms_value(i as i64),
                        api::v1::Value {
                            value_data: Some(api::v1::value::ValueData::StringValue(
                                "a".to_string(),
                            )),
                        },
                    ],
                })
                .collect(),
        }
    }

    #[tokio::test]
    async fn test_replay_sequence_maximum_below_allocation_floor() {
        let builder = VersionControlBuilder::new();
        let region_id = builder.region_id();
        let vc = Arc::new(builder.build());
        vc.update_last_sequence(100);
        let provider = Provider::raft_engine_provider(region_id.as_u64());
        let mut ctx = RegionWriteCtx::new(
            region_id,
            &vc,
            provider.clone(),
            None,
            WriteSource::WalReplay,
        );
        for (sequence, num_rows) in [(40, 2), (3, 1)] {
            ctx.push_mutation(
                OpType::Put as i32,
                Some(sequence_rows(num_rows)),
                None,
                OptionOutputTx::none(),
                Some(sequence),
                false,
            );
        }
        for sequence in [10, 2] {
            let mut part = new_bulk_part();
            part.fill_missing_columns(&ctx.version.metadata).unwrap();
            assert!(ctx.push_bulk(OptionOutputTx::none(), part, Some(sequence), false));
        }
        assert_eq!(ctx.wal_entry.mutations[0].sequence, 40);
        assert_eq!(ctx.bulk_parts[0].sequence, 10);
        assert_eq!(ctx.bulk_parts[1].sequence, 2);
        assert_eq!(vc.committed_sequence(), 0);
        ctx.set_next_entry_id(8);
        ctx.write_memtables().await;
        assert_eq!(vc.committed_sequence(), 41);
        assert_eq!(vc.current().last_sequence, 100);
        assert_eq!(vc.current().last_entry_id, 7);

        let mut ctx = RegionWriteCtx::new(region_id, &vc, provider, None, WriteSource::Request);
        ctx.push_mutation(
            OpType::Put as i32,
            Some(sequence_rows(2)),
            None,
            OptionOutputTx::none(),
            None,
            true,
        );
        assert_eq!(ctx.memtable_mutations[0].0.sequence, 101);
        ctx.write_memtables().await;
        assert_eq!(vc.committed_sequence(), 102);
        assert_eq!(vc.current().last_sequence, 102);
        assert_eq!(vc.current().last_entry_id, 7);
    }

    #[tokio::test]
    async fn test_empty_context_does_not_publish_allocation_floor() {
        let builder = VersionControlBuilder::new();
        let region_id = builder.region_id();
        let vc = Arc::new(builder.build());
        vc.update_last_sequence(100);
        for empty_objects in [false, true] {
            let mut ctx =
                RegionWriteCtx::new(region_id, &vc, Provider::Noop, None, WriteSource::WalReplay);
            if empty_objects {
                ctx.push_mutation(
                    OpType::Put as i32,
                    Some(sequence_rows(0)),
                    None,
                    OptionOutputTx::none(),
                    Some(500),
                    false,
                );
                ctx.push_mutation(
                    OpType::Put as i32,
                    None,
                    None,
                    OptionOutputTx::none(),
                    Some(600),
                    false,
                );
                let mut part = new_bulk_part();
                part.fill_missing_columns(&ctx.version.metadata).unwrap();
                part.batch = part.batch.slice(0, 0);
                assert!(ctx.push_bulk(OptionOutputTx::none(), part, Some(700), true));
            }
            ctx.set_next_entry_id(4);
            ctx.write_memtables().await;
            let current = vc.current();
            assert_eq!(current.last_sequence, 100);
            assert_eq!(current.committed_sequence, 0);
            assert_eq!(current.last_entry_id, 3);
        }
    }

    #[tokio::test]
    async fn test_rejected_bulk_does_not_publish_sequence() {
        use datatypes::arrow::array::StringDictionaryBuilder;
        use datatypes::arrow::datatypes::Int32Type;

        let builder = VersionControlBuilder::new();
        let vc = Arc::new(builder.build());
        vc.update_last_sequence(100);
        let mut ctx = RegionWriteCtx::new(
            builder.region_id(),
            &vc,
            Provider::Noop,
            None,
            WriteSource::Request,
        );
        let mut part = new_bulk_part();
        let mut dictionary = StringDictionaryBuilder::<Int32Type>::new();
        dictionary.append("a").unwrap();
        dictionary.append("b").unwrap();
        let dictionary = Arc::new(dictionary.finish()) as ArrayRef;
        let mut fields = part.batch.schema().fields().to_vec();
        fields.push(Arc::new(Field::new(
            "tag_0",
            dictionary.data_type().clone(),
            true,
        )));
        part.batch = DfRecordBatch::try_new(
            Arc::new(Schema::new(fields)),
            vec![part.batch.column(0).clone(), dictionary],
        )
        .unwrap();
        let (tx, rx) = oneshot::channel();
        assert!(!ctx.push_bulk(OptionOutputTx::from(tx), part, Some(500), false));
        assert!(rx.await.unwrap().is_err());
        ctx.write_memtables().await;
        assert_eq!(vc.committed_sequence(), 0);
        assert_eq!(vc.current().last_sequence, 100);
    }

    const DAY: i64 = 86_400_000;

    /// How long a held part waits at most. The other parts are installed much faster.
    const MAX_HOLD: Duration = Duration::from_millis(500);

    /// The first sequence of a write and the first timestamp of its part in a memtable.
    type PartId = (SequenceNumber, i64);

    /// Controls the parts written to [ProbedMemtable]s.
    #[derive(Debug, Default)]
    struct Probe {
        /// The part that waits until this many parts are installed.
        held: Option<(PartId, usize)>,
        refused: Vec<PartId>,
        panics: Option<PartId>,
        /// The number of parts being installed.
        running: AtomicUsize,
        /// Parts in the order in which they were installed.
        installed: Mutex<Vec<PartId>>,
    }

    /// Counts a part as being installed until it drops, also during a panic.
    struct Running<'a>(&'a AtomicUsize);

    impl<'a> Running<'a> {
        fn start(running: &'a AtomicUsize) -> Self {
            running.fetch_add(1, Ordering::Relaxed);
            Self(running)
        }
    }

    impl Drop for Running<'_> {
        fn drop(&mut self) {
            self.0.fetch_sub(1, Ordering::Relaxed);
        }
    }

    /// A `last_non_null` bulk memtable that merges its parts during a write once it has two.
    #[derive(Debug)]
    struct ProbedMemtable(BulkMemtable, Arc<Probe>);

    impl Memtable for ProbedMemtable {
        fn id(&self) -> MemtableId {
            self.0.id()
        }

        fn write(&self, kvs: &KeyValues) -> Result<()> {
            self.0.write(kvs)
        }

        fn write_one(&self, key_value: KeyValue) -> Result<()> {
            self.0.write_one(key_value)
        }

        fn write_bulk(&self, part: BulkPart) -> Result<()> {
            let (probe, id) = (&self.1, (part.min_sequence, part.min_timestamp));
            let _running = Running::start(&probe.running);
            if let Some((_, others)) = probe.held.filter(|(held, _)| *held == id) {
                let start = Instant::now();
                while probe.installed.lock().unwrap().len() < others && start.elapsed() < MAX_HOLD {
                    std::thread::sleep(Duration::from_millis(1));
                }
            }
            if probe.panics == Some(id) {
                let start = Instant::now();
                while probe.running.load(Ordering::Relaxed) < 2 && start.elapsed() < MAX_HOLD {
                    std::thread::sleep(Duration::from_millis(1));
                }
                panic!("part {id:?} panics");
            }
            if probe.refused.contains(&id) {
                return UnexpectedSnafu { reason: "refused" }.fail();
            }
            self.0.write_bulk(part)?;
            probe.installed.lock().unwrap().push(id);
            Ok(())
        }

        fn ranges(
            &self,
            projection: Option<&[ColumnId]>,
            options: RangesOptions,
        ) -> Result<MemtableRanges> {
            self.0.ranges(projection, options)
        }

        fn is_empty(&self) -> bool {
            self.0.is_empty()
        }

        fn freeze(&self) -> Result<()> {
            self.0.freeze()
        }

        fn mark_possibly_flushed(&self) {
            self.0.mark_possibly_flushed()
        }

        fn is_possibly_flushed(&self) -> bool {
            self.0.is_possibly_flushed()
        }

        fn stats(&self) -> MemtableStats {
            self.0.stats()
        }

        fn min_sequence(&self) -> SequenceNumber {
            self.0.min_sequence()
        }

        fn fork(&self, id: MemtableId, metadata: &RegionMetadataRef) -> MemtableRef {
            self.0.fork(id, metadata)
        }
    }

    impl MemtableBuilder for Arc<Probe> {
        fn build(&self, id: MemtableId, metadata: &RegionMetadataRef) -> MemtableRef {
            let config = BulkMemtableConfig {
                merge_threshold: 2,
                ..Default::default()
            };
            let mode = MergeMode::LastNonNull;
            let memtable = BulkMemtable::new(id, config, metadata.clone(), None, None, false, mode);
            memtable.set_unordered_part_threshold(0);
            Arc::new(ProbedMemtable(memtable, self.clone()))
        }

        fn use_bulk_insert(&self, _metadata: &RegionMetadataRef) -> bool {
            true
        }
    }

    #[derive(Clone, Copy)]
    enum Via {
        Wal,
        SkipWal,
        Bulk,
    }

    /// A context for a region with [ProbedMemtable]s of one day each.
    struct ProbedRegion {
        probe: Arc<Probe>,
        ctx: RegionWriteCtx,
        waiters: Vec<oneshot::Receiver<Result<usize>>>,
    }

    impl ProbedRegion {
        fn new(probe: Probe) -> Self {
            Self::with_metadata(probe, metadata_for_test())
        }

        fn with_metadata(probe: Probe, metadata: RegionMetadataRef) -> Self {
            let region_id = metadata.region_id;
            let probe = Arc::new(probe);
            let mutable = TimePartitions::new(
                metadata.clone(),
                Arc::new(probe.clone()),
                0,
                Some(Duration::from_millis(DAY as u64)),
            );
            let version = VersionBuilder::new(metadata, mutable).build();
            let ctx = RegionWriteCtx::new(
                region_id,
                &Arc::new(VersionControl::new(version)),
                Provider::raft_engine_provider(region_id.as_u64()),
                Some(Arc::default()),
                WriteSource::Request,
            );
            Self {
                probe,
                ctx,
                waiters: Vec::new(),
            }
        }

        /// Adds a write of the rows at `timestamps` that sets the field `v1` to `value`.
        fn push(&mut self, via: Via, timestamps: &[i64], value: Option<f64>) {
            let (tx, rx) = oneshot::channel();
            let tx = OptionOutputTx::from(tx);
            self.waiters.push(rx);
            let num_rows = timestamps.len();
            if let Via::Bulk = via {
                let columns: [(&str, ArrayRef); 5] = [
                    ("k0", Arc::new(StringArray::from(vec!["a"; num_rows]))),
                    ("k1", Arc::new(UInt32Array::from(vec![0; num_rows]))),
                    (
                        "ts",
                        Arc::new(TimestampMillisecondArray::from(timestamps.to_vec())),
                    ),
                    ("v0", Arc::new(Int64Array::from(timestamps.to_vec()))),
                    ("v1", Arc::new(Float64Array::from(vec![value; num_rows]))),
                ];
                let part = BulkPart {
                    batch: DfRecordBatch::try_from_iter(columns).unwrap(),
                    min_timestamp: timestamps[0],
                    max_timestamp: timestamps[num_rows - 1],
                    timestamp_index: 2,
                    ..new_bulk_part()
                };
                assert!(self.ctx.push_bulk(tx, part, None, false));
                return;
            }
            let metadata = &self.ctx.version.metadata;
            let (ts, values) = (timestamps.iter().copied(), std::iter::repeat(value));
            let kvs = build_key_values_with_ts_seq_values(metadata, "a".into(), 0, ts, values, 0);
            let (put, skip_wal) = (OpType::Put as i32, matches!(via, Via::SkipWal));
            self.ctx
                .push_mutation(put, kvs.mutation.rows, None, tx, None, skip_wal);
        }

        /// Writes the memtables and returns the affected rows, `None` for a failed write.
        async fn write(&mut self) -> Vec<Option<usize>> {
            self.ctx.write_memtables().await;
            self.ctx.wal_notifiers.clear();
            self.ctx.memtable_mutations.clear();
            self.ctx.bulk_notifiers.clear();
            let results = futures::future::join_all(self.waiters.drain(..)).await;
            results.into_iter().map(|r| r.unwrap().ok()).collect()
        }

        /// Returns the timestamp and the field `v1` of each memtable, which has one row once its
        /// parts are merged.
        fn rows(&self) -> Vec<(i64, f64)> {
            let mut rows = Vec::new();
            for memtable in self.ctx.version.memtables.list_memtables() {
                let ranges = memtable.ranges(None, RangesOptions::default()).unwrap();
                assert_eq!(1, ranges.ranges.len());
                let mut iter = ranges.ranges[&0]
                    .build_record_batch_iter(None, None)
                    .unwrap();
                let batch = iter.next().unwrap().unwrap();
                assert_eq!(1, batch.num_rows());
                assert!(iter.next().is_none());
                let column = |name| batch.column_by_name(name).unwrap();
                let ts = column("ts").as_primitive::<TimestampMillisecondType>();
                let v1 = column("v1").as_primitive::<Float64Type>();
                rows.push((ts.value(0), v1.value(0)));
            }
            rows
        }
    }

    /// A merge must not combine the writes before and after one that is still missing: the merged
    /// row would have the later sequence and the older value.
    #[rstest]
    #[case::one_partition(&[0])]
    #[case::two_partitions(&[0, DAY])]
    #[tokio::test]
    async fn test_merge_never_skips_a_write_in_progress(#[case] timestamps: &[i64]) {
        let num_rows = timestamps.len();
        let mut region = ProbedRegion::new(Probe {
            // Each row takes a sequence, so this is the second write. Any other part that does not
            // wait for it is installed and merged first.
            held: Some(((1 + num_rows as u64, 0), 3 * num_rows - 1)),
            ..Default::default()
        });
        // The bulk part keeps the two mutations from sharing a part.
        for (via, value) in [
            (Via::Wal, Some(1.0)),
            (Via::Bulk, Some(2.0)),
            (Via::Wal, None),
        ] {
            region.push(via, timestamps, value);
        }
        assert_eq!(vec![Some(num_rows); 3], region.write().await);
        let expected: Vec<_> = timestamps.iter().map(|ts| (*ts, 2.0)).collect();
        assert_eq!(expected, region.rows());
    }

    #[tokio::test]
    async fn test_writes_of_all_kinds_install_in_sequence_order() {
        let mut region = ProbedRegion::new(Probe::default());
        for (via, value) in [
            (Via::Wal, Some(1.0)),
            (Via::Bulk, Some(2.0)),
            (Via::Wal, None),
            (Via::SkipWal, Some(3.0)),
            (Via::Wal, None),
            (Via::Bulk, Some(4.0)),
            (Via::SkipWal, None),
            (Via::Bulk, None),
        ] {
            region.push(via, &[0], value);
        }
        assert_eq!(vec![Some(1); 8], region.write().await);
        // The mutations between two bulk parts share a part.
        let expected: Vec<_> = [1, 2, 3, 6, 7, 8].map(|sequence| (sequence, 0)).into();
        assert_eq!(expected, *region.probe.installed.lock().unwrap());
        assert_eq!(vec![(0, 4.0)], region.rows());
        assert_eq!(8, region.ctx.put_num);
    }

    #[test]
    fn test_shared_part_rows() {
        let rows = [0, 800, 4000, 4096, 8000, 16000, 64000].map(shared_part_rows);
        assert_eq!([256, 256, 500, 1024, 1024, 2000, 4096], rows);
    }

    #[tokio::test]
    async fn test_small_mutations_share_a_part() {
        let mut region = ProbedRegion::new(Probe {
            refused: vec![(9097, 0)],
            ..Default::default()
        });
        // Two writes fill a part, a large write has its own.
        for num_rows in [1000, 1000, 1000, 1000, 1000, 4096, 1, 1] {
            region.push(Via::Wal, &vec![0; num_rows], Some(1.0));
        }
        let mut expected = vec![Some(1000); 5];
        expected.extend([Some(4096), None, None]);
        assert_eq!(expected, region.write().await);
        assert_eq!(
            vec![(1, 0), (2001, 0), (4001, 0), (5001, 0)],
            *region.probe.installed.lock().unwrap()
        );
    }

    #[tokio::test]
    async fn test_shared_part_spans_distant_timestamps() {
        let mut region = ProbedRegion::new(Probe::default());
        for day in [0, 90, 0, 90] {
            region.push(Via::Wal, &[day * DAY; 100], Some(1.0));
        }
        // This timestamp has no valid time partition.
        region.push(Via::Wal, &[i64::MAX], Some(1.0));
        let mut expected = vec![Some(100); 4];
        expected.push(None);
        assert_eq!(expected, region.write().await);
        let memtables = region.ctx.version.memtables.list_memtables();
        let num_rows: Vec<_> = memtables.iter().map(|m| m.stats().num_rows).collect();
        assert_eq!(vec![200, 200], num_rows);
    }

    #[tokio::test]
    async fn test_full_shared_part_takes_no_more_writes() {
        let mut region = ProbedRegion::new(Probe::default());
        for _ in 0..3 {
            region.push(Via::Wal, &[0], Some(1.0));
            let mutation = region.ctx.wal_entry.mutations.last_mut().unwrap();
            let key = &mut mutation.rows.as_mut().unwrap().rows[0].values[0];
            key.value_data = Some(ValueData::StringValue("a".repeat(5 << 20)));
        }
        assert_eq!(vec![Some(1); 3], region.write().await);
        assert_eq!(
            vec![(1, 0), (3, 0)],
            *region.probe.installed.lock().unwrap()
        );
    }

    #[tokio::test]
    async fn test_json2_writes_do_not_share_a_part() {
        let json_type = ConcreteDataType::json2(JsonNativeType::Object(JsonObjectType::new()));
        let mut json_column = ColumnSchema::new("data", json_type, true);
        json_column.with_extension_type(&Json2ExtensionType::new(Arc::default()));
        let ts_type = ConcreteDataType::timestamp_millisecond_datatype();
        let mut builder = RegionMetadataBuilder::new(RegionId::new(1, 1));
        builder
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new("ts", ts_type, false),
                semantic_type: SemanticType::Timestamp,
                column_id: 0,
            })
            .push_column_metadata(ColumnMetadata {
                column_schema: json_column,
                semantic_type: SemanticType::Field,
                column_id: 1,
            })
            .primary_key(vec![]);
        let metadata = Arc::new(builder.build().unwrap());
        let mut region = ProbedRegion::with_metadata(Probe::default(), metadata.clone());
        for value in [json!({"id": 1}), json!({"id": "one"})] {
            let values = [
                ValueData::TimestampMillisecondValue(0),
                ValueData::JsonValue(encode_json_value(JsonValue::from(value))),
            ];
            let values = values.map(|v| api::v1::Value {
                value_data: Some(v),
            });
            let rows = Rows {
                schema: region_metadata_to_row_schema(&metadata),
                rows: vec![Row {
                    values: values.into(),
                }],
            };
            let (tx, rx) = oneshot::channel();
            region.waiters.push(rx);
            let (put, tx) = (OpType::Put as i32, OptionOutputTx::from(tx));
            region
                .ctx
                .push_mutation(put, Some(rows), None, tx, None, false);
        }
        assert_eq!(vec![Some(1); 2], region.write().await);
        assert_eq!(
            vec![(1, 0), (2, 0)],
            *region.probe.installed.lock().unwrap()
        );
    }

    #[tokio::test]
    async fn test_shared_parts_grow_with_the_batch() {
        let mut region = ProbedRegion::new(Probe::default());
        for _ in 0..40 {
            region.push(Via::Wal, &[0; 1000], Some(1.0));
        }
        assert_eq!(vec![Some(1000); 40], region.write().await);
        let expected: Vec<_> = (0..8).map(|i| (1 + i * 5000, 0)).collect();
        assert_eq!(expected, *region.probe.installed.lock().unwrap());
    }

    #[tokio::test]
    async fn test_failed_write_leaves_the_others() {
        let mut region = ProbedRegion::new(Probe {
            // The last one is the second part of the sixth write.
            refused: vec![(2, 0), (4, 0), (6, DAY)],
            ..Default::default()
        });
        for via in [Via::Wal, Via::SkipWal, Via::Wal, Via::Bulk, Via::Bulk] {
            region.push(via, &[0], Some(1.0));
        }
        region.push(Via::Bulk, &[0, DAY], Some(1.0));
        region.push(Via::Bulk, &[0], Some(1.0));
        // The third write fails before it reaches a memtable, as `k0` is a string.
        let rows = region.ctx.wal_entry.mutations[1].rows.as_mut().unwrap();
        rows.rows[0].values[0] = crate::test_util::ts_ms_value(0);

        let results = region.write().await;
        assert_eq!(
            [Some(1), None, None, None, Some(1), None, Some(1)],
            *results
        );
        assert_eq!(
            vec![(1, 0), (5, 0), (6, 0), (8, 0)],
            *region.probe.installed.lock().unwrap()
        );
        // Mutations count when they enter the context, bulk parts when they are installed.
        assert_eq!(5, region.ctx.put_num);
        let bytes = region.ctx.version.memtables.mutable.decoded_bytes();
        let written_bytes = region.ctx.written_bytes.unwrap();
        assert_eq!(bytes as u64, written_bytes.load(Ordering::Relaxed));
    }

    #[tokio::test]
    async fn test_memtables_take_many_rows_at_the_same_time() {
        let mut region = ProbedRegion::new(Probe {
            // The part in the first memtable waits for the one in the second memtable.
            held: Some(((1, 0), 1)),
            ..Default::default()
        });
        region.push(Via::Wal, &[0, DAY].repeat(2048), Some(1.0));
        region.push(Via::Wal, &[0], Some(1.0));
        assert_eq!(vec![Some(4096), Some(1)], region.write().await);
        assert_eq!(
            vec![(1, DAY), (1, 0), (4097, 0)],
            *region.probe.installed.lock().unwrap()
        );
    }

    /// A task panics in one memtable while another task is busy in the other one.
    #[rstest]
    // The other writes take longer to prepare, so their tasks find the first memtable taken.
    #[case::in_the_first_task((1, 0), (1, DAY), 1, 8)]
    #[case::in_a_helper((1, DAY), (1, 0), 2048, 0)]
    #[tokio::test]
    async fn test_panic_waits_for_other_parts_and_fails_the_writes(
        #[case] panics: PartId,
        #[case] held: PartId,
        #[case] rows_per_day: usize,
        #[case] num_bulk_parts: usize,
    ) {
        let mut region = ProbedRegion::new(Probe {
            held: Some((held, usize::MAX)),
            panics: Some(panics),
            ..Default::default()
        });
        region.push(Via::Wal, &[0, DAY].repeat(rows_per_day), Some(1.0));
        region.push(Via::SkipWal, &[0], Some(1.0));
        for _ in 0..num_bulk_parts {
            region.push(Via::Bulk, &[0, DAY].repeat(1000), Some(1.0));
        }
        let mut ctx = region.ctx;
        let write = tokio::spawn(async move { ctx.write_memtables().await });
        assert!(write.await.unwrap_err().is_panic());
        assert_eq!(0, region.probe.running.load(Ordering::Relaxed));
        for waiter in region.waiters {
            assert!(waiter.await.unwrap().is_err());
        }
    }
}
