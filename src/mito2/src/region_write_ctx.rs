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

use std::collections::{BTreeSet, HashMap, HashSet, VecDeque};
use std::mem;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};

use api::v1::{BulkWalEntry, Mutation, OpType, Rows, WalEntry, WriteHint};
use common_runtime::JoinHandle;
use datatypes::arrow::datatypes::SchemaRef;
use futures::future::join_all;
use futures::stream::{FuturesUnordered, StreamExt};
use prost::Message;
use snafu::ResultExt;
use store_api::logstore::LogStore;
use store_api::logstore::provider::Provider;
use store_api::metadata::RegionMetadataRef;
use store_api::storage::{RegionId, SequenceNumber};

use crate::error::{Error, Result, UnexpectedSnafu, WriteGroupSnafu};
use crate::memtable::bulk::part::{
    BulkPart, UNORDERED_PART_COMPACT_THRESHOLD, UNORDERED_PART_THRESHOLD,
};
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
        let mutations = take_key_values(
            &self.version.metadata,
            &mut self.wal_entry,
            &mut self.wal_notifiers,
            &mut self.memtable_mutations,
        );
        for (notify, kvs) in mutations {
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
        let can_share = writes.len() > MAX_SEPARATE_WRITES
            && !columns
                .iter()
                .any(|column| column.column_schema.data_type.is_json2());
        // Returns the rows of a mutation that may share its part.
        let small_rows = |data: &WriteData| match data {
            WriteData::Mutation(kvs) if can_share => {
                Some(kvs.num_rows()).filter(|rows| *rows < UNORDERED_PART_COMPACT_THRESHOLD)
            }
            _ => None,
        };
        let num_small_rows = writes
            .iter()
            .filter_map(|(_, _, data)| small_rows(data))
            .sum();
        let shared_rows = shared_part_rows(num_small_rows);
        let any_partition = writes.len() > MAX_WRITES_PER_PARTITION;

        // The writes of each task. A panic here must not leave a task behind, so no task starts
        // before this is complete.
        let mut task_writes = Vec::new();
        // The notifiers of the writes of each task, with the rows to count once they are installed.
        let mut task_notifiers = Vec::new();
        let mut writes = writes.into_iter().peekable();
        while let Some((_, notify, data)) = writes.next() {
            let small = small_rows(&data).is_some();
            let kvs = match data {
                WriteData::Mutation(kvs) => kvs,
                WriteData::Bulk(part) => {
                    task_notifiers.push(vec![(notify, part.num_rows())]);
                    task_writes.push(TaskWrites::Bulk(part));
                    continue;
                }
            };
            let mut notifiers = vec![(notify, 0)];
            let mut num_rows = kvs.num_rows();
            let mut num_bytes = 0;
            let mut mutations = vec![kvs];
            while small && num_rows < shared_rows {
                let can_take = |(_, _, data): &(_, _, WriteData)| match data {
                    WriteData::Mutation(kvs) if small_rows(data).is_some() => {
                        any_partition
                            || mutable_memtable
                                .partitions()
                                .in_same_partition([&mutations[0], kvs])
                    }
                    _ => false,
                };
                if !writes.peek().is_some_and(can_take) {
                    break;
                }
                num_bytes += estimated_bytes(&mutations[mutations.len() - 1]);
                if num_bytes >= MAX_SHARED_BYTES {
                    break;
                }
                let Some((_, notify, WriteData::Mutation(kvs))) = writes.next() else {
                    unreachable!("only a mutation can join")
                };
                num_rows += kvs.num_rows();
                notifiers.push((notify, 0));
                mutations.push(kvs);
            }
            task_notifiers.push(notifiers);
            task_writes.push(TaskWrites::Mutations(mutations));
        }

        let installer = Arc::new(PartInstaller::default());
        let tasks = task_writes
            .into_iter()
            .enumerate()
            .map(|(task_id, writes)| {
                let mutable = mutable_memtable.clone();
                let bulk_schema = bulk_schema.clone();
                let installer = installer.clone();
                common_runtime::spawn_blocking_global(move || match writes {
                    TaskWrites::Mutations(mutations) => {
                        let runs = mutable
                            .partitions()
                            .prepare_writes(&mutations, &bulk_schema);
                        installer.install(task_id, mutations.len(), runs)
                    }
                    TaskWrites::Bulk(part) => {
                        let parts = mutable.partitions().prepare_write_bulk(part, &bulk_schema);
                        installer.install(task_id, 1, [(1, parts)])
                    }
                })
            });
        let tasks = tasks.collect();

        let results = installer.finish(tasks).await;
        for (notifiers, runs) in task_notifiers.into_iter().zip(results) {
            let mut notifiers = notifiers.into_iter();
            for (num_writes, err) in runs {
                for (notify, num_rows) in notifiers.by_ref().take(num_writes) {
                    if err.is_none() {
                        self.put_num += num_rows;
                    } else {
                        notify.err = err.clone();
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
        )
        .collect::<Vec<_>>();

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

/// Up to this many writes are prepared faster if each has its own task.
const MAX_SEPARATE_WRITES: usize = 4;
/// Up to this many writes only share a part if their first and last rows are in one time partition:
/// a part with rows of several partitions usually takes longer to split than its mutations take in
/// tasks of their own.
const MAX_WRITES_PER_PARTITION: usize = 16;
/// Small mutations share about this many parts, if these get enough rows.
const TARGET_SHARED_PARTS: usize = 8;
/// More parts with fewer rows than this cost more than they save.
const MIN_SHARED_ROWS: usize = 256;
/// A part that small mutations share takes no more of them once it has about this many bytes.
/// Converting more bytes in one task takes longer than it saves.
const MAX_SHARED_BYTES: usize = 1024 * 1024;

/// Returns the rows after which a part that small mutations share takes no more of them, when
/// these mutations have `num_rows` rows in total.
///
/// This is a target: a part also takes no more mutations if it has about [MAX_SHARED_BYTES], and
/// memtables get smaller parts if its rows belong to several time partitions.
fn shared_part_rows(num_rows: usize) -> usize {
    let rows = num_rows / TARGET_SHARED_PARTS;
    if num_rows < UNORDERED_PART_COMPACT_THRESHOLD {
        // A memtable usually buffers so few rows in any case.
        rows.max(MIN_SHARED_ROWS)
    } else {
        // A memtable does not buffer a part of this size, so it does not sort the rows again.
        rows.clamp(UNORDERED_PART_THRESHOLD, UNORDERED_PART_COMPACT_THRESHOLD)
    }
}

/// Estimates the size of a mutation from up to 8 of its rows.
fn estimated_bytes(kvs: &KeyValues) -> usize {
    // Safety: `KeyValues` always has rows.
    let rows = &kvs.mutation.rows.as_ref().unwrap().rows;
    let step = rows.len().div_ceil(8).max(1);
    let samples = rows.iter().step_by(step);
    samples.map(|row| row.encoded_len()).sum::<usize>() * step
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
    /// The first task that still prepares parts. Its parts and those of earlier tasks are in
    /// `ready` or installed.
    next_task: usize,
    /// Parts of later tasks, by task.
    early: HashMap<usize, Vec<RunPart>>,
    /// Later tasks that have prepared all of their parts.
    finished: HashSet<usize>,
    /// Parts to install, in order. A memtable has a queue while it has parts to install.
    ready: HashMap<MemtableId, MemtableQueue>,
    /// The memtables with parts that no task is installing into, by whether they have many rows
    /// to install.
    idle_large: BTreeSet<MemtableId>,
    idle_small: BTreeSet<MemtableId>,
    errors: HashMap<RunId, Arc<Error>>,
    /// Tasks that only install parts.
    helpers: Vec<JoinHandle<()>>,
}

#[derive(Default)]
struct MemtableQueue {
    parts: VecDeque<RunPart>,
    num_rows: usize,
    /// Whether a task is installing parts into the memtable.
    busy: bool,
}

impl PartInstaller {
    /// Takes the runs of a task that has `num_writes` writes, with the number of writes in each
    /// run. Installs what is ready after each run. Returns the number of writes in each run.
    fn install(
        self: &Arc<Self>,
        task_id: usize,
        mut num_writes: usize,
        runs: impl IntoIterator<Item = (usize, Result<PreparedWrite>)>,
    ) -> Vec<usize> {
        let mut writes_per_run = Vec::new();
        for (run, (run_writes, parts)) in runs.into_iter().enumerate() {
            writes_per_run.push(run_writes);
            num_writes -= run_writes;

            let mut state = self.state.lock().unwrap();
            match parts {
                Ok(parts) => state.add((task_id, run), parts),
                Err(err) => {
                    state.errors.insert((task_id, run), Arc::new(err));
                }
            }
            if num_writes == 0 {
                state.finish_task(task_id);
            }
            self.install_ready(state);
        }
        writes_per_run
    }

    /// Installs parts until no memtable has any that another task does not take care of.
    fn install_ready<'a>(self: &'a Arc<Self>, mut state: MutexGuard<'a, InstallerState>) {
        while let Some((memtable_id, parts)) = state.take_ready() {
            if !state.idle_large.is_empty() {
                let installer = self.clone();
                let helper = common_runtime::spawn_blocking_global(move || {
                    installer.install_ready(installer.state.lock().unwrap())
                });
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
            state.release(memtable_id);
        }
    }

    /// Waits for `tasks` and all helpers, and only then panics if one of them did. Returns the
    /// runs of each task: the number of writes in it, and its error if it failed.
    async fn finish(
        &self,
        tasks: Vec<JoinHandle<Vec<usize>>>,
    ) -> Vec<Vec<(usize, Option<Arc<Error>>)>> {
        let tasks = join_all(tasks).await;
        let mut helper_result = Ok(());
        loop {
            // A helper may have started another one.
            let helpers = mem::take(&mut self.state.lock().unwrap().helpers);
            if helpers.is_empty() {
                break;
            }
            let results = join_all(helpers).await;
            helper_result = results.into_iter().fold(helper_result, Result::and);
        }
        helper_result.unwrap();

        let mut errors = mem::take(&mut self.state.lock().unwrap().errors);
        tasks
            .into_iter()
            .enumerate()
            .map(|(task_id, runs)| {
                runs.unwrap()
                    .into_iter()
                    .enumerate()
                    .map(|(run, num_writes)| (num_writes, errors.remove(&(task_id, run))))
                    .collect()
            })
            .collect()
    }
}

impl InstallerState {
    fn add(&mut self, id: RunId, parts: PreparedWrite) {
        let parts = parts
            .into_iter()
            .map(|(memtable, part)| (id, memtable, part));
        if id.0 == self.next_task {
            self.queue(parts);
        } else {
            self.early.entry(id.0).or_default().extend(parts);
        }
    }

    /// Queues the parts of the tasks that are next in order once `task_id` has no more parts.
    fn finish_task(&mut self, task_id: usize) {
        self.finished.insert(task_id);
        while self.finished.remove(&self.next_task) {
            self.next_task += 1;
            let parts = self.early.remove(&self.next_task).unwrap_or_default();
            self.queue(parts);
        }
    }

    fn queue(&mut self, parts: impl IntoIterator<Item = RunPart>) {
        for part in parts {
            let memtable_id = part.1.id();
            let queue = self.ready.entry(memtable_id).or_default();
            queue.num_rows += part.2.num_rows();
            queue.parts.push_back(part);
            if !queue.busy {
                self.add_idle(memtable_id);
            }
        }
    }

    fn add_idle(&mut self, memtable_id: MemtableId) {
        // The memtable may sort this many rows, so they should not wait for another memtable.
        if self.ready[&memtable_id].num_rows >= UNORDERED_PART_THRESHOLD {
            self.idle_small.remove(&memtable_id);
            self.idle_large.insert(memtable_id);
        } else {
            self.idle_small.insert(memtable_id);
        }
    }

    /// Takes the parts of a memtable into which no other task is installing parts. Those with many
    /// rows go first.
    fn take_ready(&mut self) -> Option<(MemtableId, VecDeque<RunPart>)> {
        let memtable_id = self
            .idle_large
            .pop_first()
            .or_else(|| self.idle_small.pop_first())?;
        let queue = self.ready.get_mut(&memtable_id).unwrap();
        queue.busy = true;
        queue.num_rows = 0;
        Some((memtable_id, mem::take(&mut queue.parts)))
    }

    /// Gives back a memtable after the parts that [Self::take_ready] returned are installed.
    fn release(&mut self, memtable_id: MemtableId) {
        let queue = self.ready.get_mut(&memtable_id).unwrap();
        queue.busy = false;
        if queue.parts.is_empty() {
            self.ready.remove(&memtable_id);
        } else {
            self.add_idle(memtable_id);
        }
    }
}

enum WriteData {
    Mutation(KeyValues),
    Bulk(BulkPart),
}

/// The writes that a task prepares.
enum TaskWrites {
    Mutations(Vec<KeyValues>),
    Bulk(BulkPart),
}

/// Takes the mutations that have rows out of a context, with their notifiers. The notifiers stay
/// in the context until all writes complete.
fn take_key_values<'a>(
    metadata: &RegionMetadataRef,
    wal_entry: &mut WalEntry,
    wal_notifiers: &'a mut [WriteNotify],
    memtable_mutations: &'a mut [(Mutation, WriteNotify)],
) -> impl Iterator<Item = (&'a mut WriteNotify, KeyValues)> {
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
    use std::iter;
    use std::panic::AssertUnwindSafe;
    use std::pin::pin;
    use std::sync::{Arc, Condvar, Mutex};
    use std::time::Duration;

    use api::helper::encode_json_value;
    use api::v1::value::ValueData;
    use api::v1::{Row, SemanticType};
    use common_recordbatch::DfRecordBatch;
    use datatypes::arrow::array::{
        ArrayRef, AsArray, Float64Array, Int64Array, StringArray, TimestampMillisecondArray,
        UInt32Array,
    };
    use datatypes::arrow::datatypes::{DataType, Field, Float64Type, Schema};
    use datatypes::data_type::ConcreteDataType;
    use datatypes::extension::json::Json2ExtensionType;
    use datatypes::json::value::JsonValue;
    use datatypes::schema::ColumnSchema;
    use datatypes::types::json_type::{JsonNativeType, JsonObjectType};
    use futures::FutureExt;
    use mito_codec::key_values::KeyValue;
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

    /// The first sequence of a write and the first timestamp of its part in a memtable.
    type PartId = (SequenceNumber, i64);

    #[derive(Debug, Clone, Copy, PartialEq)]
    enum Event {
        /// A time partition got its memtable.
        Built(MemtableId),
        /// A memtable starts to install a part.
        Entered(PartId),
        Installed(PartId),
        Released,
    }

    /// Controls the parts written to [ProbedMemtable]s.
    #[derive(Debug, Default)]
    struct Probe {
        /// Parts that are installed only after these events.
        held: Vec<(PartId, Vec<Event>)>,
        refused: Vec<PartId>,
        panics: Option<PartId>,
        log: Mutex<Vec<Event>>,
        logged: Condvar,
    }

    impl Probe {
        fn record(&self, event: Event) {
            self.log.lock().unwrap().push(event);
            self.logged.notify_all();
        }

        /// Blocks until all `events` happened.
        fn wait(&self, events: &[Event]) {
            let stuck = Duration::from_secs(30);
            let (log, result) = self
                .logged
                .wait_timeout_while(self.log.lock().unwrap(), stuck, |log| {
                    !events.iter().all(|event| log.contains(event))
                })
                .unwrap();
            assert!(!result.timed_out(), "{events:?} not in {log:?}");
        }

        fn log(&self) -> Vec<Event> {
            self.log.lock().unwrap().clone()
        }

        /// Returns the parts in the order in which they were installed.
        fn installed(&self) -> Vec<PartId> {
            let installed = |event| match event {
                Event::Installed(id) => Some(id),
                _ => None,
            };
            self.log().into_iter().filter_map(installed).collect()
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
            probe.record(Event::Entered(id));
            if let Some((_, events)) = probe.held.iter().find(|(held, _)| *held == id) {
                probe.wait(events);
            }
            if probe.panics == Some(id) {
                panic!("part {id:?} panics");
            }
            if probe.refused.contains(&id) {
                return UnexpectedSnafu { reason: "refused" }.fail();
            }
            self.0.write_bulk(part)?;
            probe.record(Event::Installed(id));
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
            self.record(Event::Built(id));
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

    fn string_field() -> ColumnSchema {
        ColumnSchema::new("data", ConcreteDataType::string_datatype(), true)
    }

    fn string_row(timestamp: i64, key_bytes: usize, data_bytes: usize) -> (String, i64, ValueData) {
        let data = ValueData::StringValue("a".repeat(data_bytes));
        ("a".repeat(key_bytes), timestamp, data)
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

        /// Creates a region with the columns `k0`, `ts` and the field `data`.
        fn with_field(probe: Probe, data: ColumnSchema) -> Self {
            let mut builder = RegionMetadataBuilder::new(RegionId::new(1, 1));
            let string = ConcreteDataType::string_datatype();
            let timestamp = ConcreteDataType::timestamp_millisecond_datatype();
            let columns = [
                (ColumnSchema::new("k0", string, true), SemanticType::Tag),
                (
                    ColumnSchema::new("ts", timestamp, false),
                    SemanticType::Timestamp,
                ),
                (data, SemanticType::Field),
            ];
            for (column_id, (column_schema, semantic_type)) in (0..).zip(columns) {
                builder.push_column_metadata(ColumnMetadata {
                    column_schema,
                    semantic_type,
                    column_id,
                });
            }
            builder.primary_key(vec![0]);
            Self::with_metadata(probe, Arc::new(builder.build().unwrap()))
        }

        /// Adds a write of `rows` to a region from [Self::with_field].
        fn push_rows(&mut self, rows: Vec<(String, i64, ValueData)>) {
            let row = |(key, timestamp, data)| {
                let values = [
                    ValueData::StringValue(key),
                    ValueData::TimestampMillisecondValue(timestamp),
                    data,
                ];
                let values = values.map(|value| api::v1::Value {
                    value_data: Some(value),
                });
                Row {
                    values: values.into(),
                }
            };
            let rows = Rows {
                schema: region_metadata_to_row_schema(&self.ctx.version.metadata),
                rows: rows.into_iter().map(row).collect(),
            };
            let (tx, rx) = oneshot::channel();
            self.waiters.push(rx);
            let (put, tx) = (OpType::Put as i32, OptionOutputTx::from(tx));
            self.ctx
                .push_mutation(put, Some(rows), None, tx, None, false);
        }

        /// Adds a write of 16 rows. The second one has strings of these sizes, and is not one of
        /// those that the size of the write is estimated from.
        fn push_strings(&mut self, timestamp: i64, key_bytes: usize, data_bytes: usize) {
            let mut rows = vec![string_row(timestamp, 1, 1); 16];
            rows[1] = string_row(timestamp, key_bytes, data_bytes);
            self.push_rows(rows);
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

        /// Takes the bulk parts out of the context, as the only run of a task each.
        fn take_bulk_runs(&mut self) -> Vec<(usize, Result<PreparedWrite>)> {
            let partitions = self.ctx.version.memtables.mutable.partitions();
            let schema = partitions.bulk_schema().unwrap();
            let parts = self.ctx.bulk_parts.drain(..);
            parts
                .map(|part| (1, partitions.prepare_write_bulk(part, schema)))
                .collect()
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

        /// Makes the conversion of the last mutation fail, as `k0` is a string.
        fn break_last_mutation(&mut self) {
            let mutation = self.ctx.wal_entry.mutations.last_mut().unwrap();
            let rows = &mut mutation.rows.as_mut().unwrap().rows;
            rows[0].values[0] = crate::test_util::ts_ms_value(0);
        }

        /// Returns the field `v1` in the first memtable, which has one row once its parts are
        /// merged.
        fn first_value(&self) -> Option<f64> {
            let memtable = &self.ctx.version.memtables.list_memtables()[0];
            let ranges = memtable.ranges(None, RangesOptions::default()).unwrap();
            assert_eq!(1, ranges.ranges.len());
            let mut iter = ranges.ranges[&0]
                .build_record_batch_iter(None, None)
                .unwrap();
            let batch = iter.next().unwrap().unwrap();
            assert_eq!(1, batch.num_rows());
            assert!(iter.next().is_none());
            let v1 = batch.column_by_name("v1").unwrap();
            v1.as_primitive::<Float64Type>().iter().next().unwrap()
        }
    }

    /// A merge must not combine the writes before and after one that is still missing: the merged
    /// row would have the later sequence and the older value.
    #[tokio::test]
    async fn test_merge_never_skips_a_write_in_progress() {
        // The second part of the last write. A task that does not wait for its turn writes the
        // first part before it.
        let last = (3, DAY);
        let mut region = ProbedRegion::new(Probe {
            held: vec![((2, 0), [(1, 0), last].map(Event::Installed).into())],
            ..Default::default()
        });
        region.push(Via::Wal, &[0], Some(1.0));
        region.push(Via::Bulk, &[0], Some(2.0));
        let mut timestamps = vec![0];
        // So many rows do not wait until the first memtable is free.
        timestamps.resize(1 + UNORDERED_PART_THRESHOLD, DAY);
        region.push(Via::Wal, &timestamps, None);
        let num_rows = Some(timestamps.len());
        assert_eq!(vec![Some(1), Some(1), num_rows], region.write().await);
        assert_eq!(Some(2.0), region.first_value());
    }

    #[test]
    fn test_installer_keeps_the_order_of_tasks() {
        let mut region = ProbedRegion::new(Probe::default());
        for value in [Some(1.0), Some(2.0), None] {
            region.push(Via::Bulk, &[0], value);
        }
        let mut runs = region.take_bulk_runs().into_iter();
        let mut next_run = || runs.next().unwrap();
        let (first, second, third) = (next_run(), next_run(), next_run());

        let installer = Arc::new(PartInstaller::default());
        installer.install(2, 1, [third]);
        assert!(region.probe.installed().is_empty());
        installer.install(0, 1, [first]);
        assert_eq!(vec![(1, 0)], region.probe.installed());
        installer.install(1, 1, [second]);
        assert_eq!(vec![(1, 0), (2, 0), (3, 0)], region.probe.installed());
        assert_eq!(Some(2.0), region.first_value());
        assert!(installer.state.lock().unwrap().ready.is_empty());
    }

    /// The first run of a task does not wait for the second one once the earlier task has finished.
    #[test]
    fn test_installer_takes_the_runs_of_an_unfinished_task() {
        let mut region = ProbedRegion::new(Probe::default());
        for _ in 0..3 {
            region.push(Via::Bulk, &[0], Some(1.0));
        }
        let mut runs = region.take_bulk_runs().into_iter();
        let (first, second) = (runs.next().unwrap(), runs.next().unwrap());

        let installer = Arc::new(PartInstaller::default());
        let last = iter::once_with(|| {
            assert!(region.probe.installed().is_empty());
            installer.install(0, 1, [first]);
            assert_eq!(vec![(1, 0), (2, 0)], region.probe.installed());
            runs.next().unwrap()
        });
        installer.install(1, 2, iter::once(second).chain(last));
        assert_eq!(vec![(1, 0), (2, 0), (3, 0)], region.probe.installed());
    }

    /// Each time partition gets its memtable when a part for it is prepared.
    #[tokio::test]
    async fn test_each_run_installs_before_the_next_one_is_prepared() {
        let expected = |last| {
            let installed = |id| [Event::Entered(id), Event::Installed(id)];
            let mut log = vec![Event::Built(0)];
            log.extend(installed((1, 0)));
            log.push(Event::Built(1));
            log.extend(installed(last));
            log
        };

        // The first two writes fill a part.
        let mut region = ProbedRegion::with_field(Probe::default(), string_field());
        for _ in 0..2 {
            region.push_strings(0, 1, 5 << 20);
        }
        for _ in 2..MAX_WRITES_PER_PARTITION + 1 {
            region.push_rows(vec![string_row(DAY, 1, 1)]);
        }
        assert_eq!([Some(16); 2], region.write().await[..2]);
        assert_eq!(expected((33, DAY)), region.probe.log());

        // The last write fails, so each one is prepared on its own.
        let mut region = ProbedRegion::new(Probe::default());
        for i in 0..=MAX_WRITES_PER_PARTITION {
            let timestamp = if i == 1 { DAY } else { 0 };
            region.push(Via::Wal, &[timestamp], Some(1.0));
        }
        region.break_last_mutation();
        assert_eq!(Some(&None), region.write().await.last());
        assert_eq!(expected((2, DAY)), region.probe.log()[..6]);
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
        assert_eq!(expected, region.probe.installed());
        assert_eq!(Some(4.0), region.first_value());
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
            region.probe.installed()
        );
    }

    #[tokio::test]
    async fn test_writes_that_share_a_part() {
        let alternating = [0, DAY].repeat(9);
        let separate = |days: &[i64]| (1..).zip(days.iter().copied()).collect::<Vec<_>>();
        for (days, expected) in [
            (&[0; 4][..], separate(&[0; 4])),
            (&[0; 5], vec![(1, 0)]),
            (&[0, DAY, DAY, DAY, 0], vec![(1, 0), (2, DAY), (5, 0)]),
            (&alternating[..16], separate(&alternating[..16])),
            (&alternating[..17], vec![(1, 0), (1, DAY)]),
        ] {
            let mut region = ProbedRegion::new(Probe::default());
            for day in days {
                region.push(Via::Wal, &[*day], Some(1.0));
            }
            assert_eq!(vec![Some(1); days.len()], region.write().await);
            let mut installed = region.probe.installed();
            installed.sort_unstable();
            assert_eq!(expected, installed);
        }

        // Each write has rows of two partitions.
        let mut region = ProbedRegion::new(Probe::default());
        for _ in 0..5 {
            region.push(Via::Wal, &[0, DAY], Some(1.0));
        }
        assert_eq!(vec![Some(2); 5], region.write().await);
        assert_eq!(10, region.probe.installed().len());
    }

    #[tokio::test]
    async fn test_shared_part_spans_distant_timestamps() {
        let mut region = ProbedRegion::new(Probe::default());
        for day in [0, 90].repeat(8) {
            region.push(Via::Wal, &[day * DAY; 100], Some(1.0));
        }
        // This timestamp has no valid time partition.
        region.push(Via::Wal, &[i64::MAX], Some(1.0));
        let mut expected = vec![Some(100); 16];
        expected.push(None);
        assert_eq!(expected, region.write().await);
        let memtables = region.ctx.version.memtables.list_memtables();
        let num_rows: Vec<_> = memtables.iter().map(|m| m.stats().num_rows).collect();
        assert_eq!(vec![800, 800], num_rows);
    }

    /// The keys count twice: they are stored as a column and in their encoded form.
    #[rstest]
    #[case::keys(3 << 20, 1)]
    #[case::fields(1, 5 << 20)]
    #[tokio::test]
    async fn test_full_shared_part_takes_no_more_writes(
        #[case] key_bytes: usize,
        #[case] data_bytes: usize,
    ) {
        let mut region = ProbedRegion::with_field(Probe::default(), string_field());
        for _ in 0..5 {
            region.push_strings(0, key_bytes, data_bytes);
        }
        assert_eq!(vec![Some(16); 5], region.write().await);
        assert_eq!(vec![(1, 0), (33, 0), (65, 0)], region.probe.installed());
    }

    /// The writes have too few bytes to fill a part while it is converted.
    #[tokio::test]
    async fn test_shared_part_has_about_1_mib() {
        let mut region = ProbedRegion::with_field(Probe::default(), string_field());
        for _ in 0..5 {
            region.push_rows(vec![string_row(0, 1, 600 << 10)]);
        }
        assert_eq!(vec![Some(1); 5], region.write().await);
        assert_eq!(vec![(1, 0), (3, 0), (5, 0)], region.probe.installed());
    }

    /// The first write to install waits until both have their memtables.
    #[tokio::test]
    async fn test_writes_with_many_bytes_are_prepared_at_the_same_time() {
        let both_built = [0, 1].map(Event::Built);
        let probe = Probe {
            held: vec![((1, 0), both_built.into())],
            ..Default::default()
        };
        let mut region = ProbedRegion::with_field(probe, string_field());
        for timestamp in [0, DAY] {
            // Each write fills a part, so one task would install the first one before it prepares
            // the second one.
            let rows = [1, 9 << 20].map(|bytes| string_row(timestamp, 1, bytes));
            region.push_rows(rows.into());
        }
        for _ in 2..MAX_WRITES_PER_PARTITION + 1 {
            region.push_rows(vec![string_row(0, 1, 1)]);
        }
        assert_eq!([Some(2); 2], region.write().await[..2]);
    }

    #[tokio::test]
    async fn test_json2_writes_do_not_share_a_part() {
        let json_type = ConcreteDataType::json2(JsonNativeType::Object(JsonObjectType::new()));
        let mut data = ColumnSchema::new("data", json_type, true);
        data.with_extension_type(&Json2ExtensionType::new(Arc::default()));
        let mut region = ProbedRegion::with_field(Probe::default(), data);
        for i in 0..6 {
            let id = if i % 2 == 0 { json!(1) } else { json!("one") };
            let value = JsonValue::from(json!({"id": id}));
            let data = ValueData::JsonValue(encode_json_value(value));
            region.push_rows(vec![("a".to_string(), 0, data)]);
        }
        assert_eq!(vec![Some(1); 6], region.write().await);
        assert_eq!(6, region.probe.installed().len());
    }

    #[tokio::test]
    async fn test_shared_parts_grow_with_the_batch() {
        let mut region = ProbedRegion::new(Probe::default());
        for i in 0..40 {
            region.push(Via::Wal, &[i % 2 * DAY; 1000], Some(1.0));
        }
        assert_eq!(vec![Some(1000); 40], region.write().await);
        let mut installed = region.probe.installed();
        installed.sort_unstable();
        // Writes to both days share each part.
        let parts = (0..8).map(|i| 1 + i * 5000);
        let expected: Vec<_> = parts.flat_map(|id| [(id, 0), (id, DAY)]).collect();
        assert_eq!(expected, installed);
    }

    #[tokio::test]
    async fn test_failed_write_leaves_the_others() {
        let mut region = ProbedRegion::new(Probe {
            // The last one is the second part of the sixth write.
            refused: vec![(2, 0), (4, 0), (6, DAY)],
            ..Default::default()
        });
        for via in [Via::Wal, Via::SkipWal, Via::Wal] {
            region.push(via, &[0], Some(1.0));
        }
        region.break_last_mutation();
        region.push(Via::Bulk, &[0], Some(1.0));
        region.push(Via::Bulk, &[0], Some(1.0));
        region.push(Via::Bulk, &[0, DAY], Some(1.0));
        region.push(Via::Bulk, &[0], Some(1.0));
        let results = region.write().await;
        assert_eq!(
            [Some(1), None, None, None, Some(1), None, Some(1)],
            *results
        );
        assert_eq!(
            vec![(1, 0), (5, 0), (6, 0), (8, 0)],
            region.probe.installed()
        );
        // Mutations count when they enter the context, bulk parts when they are installed.
        assert_eq!(5, region.ctx.put_num);
        let bytes = region.ctx.version.memtables.mutable.decoded_bytes();
        let written_bytes = region.ctx.written_bytes.unwrap();
        assert_eq!(bytes as u64, written_bytes.load(Ordering::Relaxed));
    }

    /// One task has many rows for two memtables. The part in the first one waits for the other.
    #[tokio::test]
    async fn test_helper_installs_many_rows_in_another_memtable() {
        let mut region = ProbedRegion::new(Probe {
            held: vec![((1, 0), vec![Event::Installed((1, DAY))])],
            ..Default::default()
        });
        let timestamps = [0, DAY].repeat(UNORDERED_PART_THRESHOLD);
        region.push(Via::Bulk, &timestamps, Some(1.0));
        let installer = Arc::new(PartInstaller::default());
        installer.install(0, 1, region.take_bulk_runs());
        installer.finish(vec![]).await;
        assert_eq!(vec![(1, DAY), (1, 0)], region.probe.installed());
    }

    #[test]
    fn test_few_rows_in_many_memtables_need_no_helper() {
        let mut region = ProbedRegion::new(Probe::default());
        let last = 100 * DAY;
        let mut timestamps: Vec<_> = (0..100).map(|day| day * DAY).collect();
        timestamps.resize(100 + UNORDERED_PART_THRESHOLD, last);
        region.push(Via::Bulk, &timestamps, Some(1.0));
        let installer = Arc::new(PartInstaller::default());
        installer.install(0, 1, region.take_bulk_runs());
        let installed = region.probe.installed();
        assert_eq!((101, (1, last)), (installed.len(), installed[0]));
        assert!(installer.state.lock().unwrap().helpers.is_empty());
    }

    /// Polls `finish` while a part is being installed, and expects it to panic only afterwards.
    async fn check_panic_waits(
        probe: &Probe,
        finish: impl Future<Output = Vec<Vec<(usize, Option<Arc<Error>>)>>>,
    ) {
        let mut finish = pin!(AssertUnwindSafe(finish).catch_unwind());
        assert!(futures::poll!(&mut finish).is_pending());
        probe.record(Event::Released);
        let panic = finish.await.unwrap_err();
        let message = panic.downcast_ref::<String>().unwrap();
        let expected = format!("part {:?} panics", probe.panics.unwrap());
        assert!(message.contains(&expected), "{message}");
    }

    #[tokio::test]
    async fn test_panic_of_a_task_waits_for_the_others() {
        let mut region = ProbedRegion::new(Probe {
            held: vec![
                ((1, 0), vec![Event::Entered((2, DAY))]),
                ((2, DAY), vec![Event::Released]),
            ],
            panics: Some((1, 0)),
            ..Default::default()
        });
        region.push(Via::Bulk, &[0], Some(1.0));
        region.push(Via::Bulk, &[DAY], Some(1.0));
        let installer = Arc::new(PartInstaller::default());
        let mut tasks = Vec::new();
        for (task_id, run) in region.take_bulk_runs().into_iter().enumerate() {
            let entered = Event::Entered([(1, 0), (2, DAY)][task_id]);
            let task = installer.clone();
            tasks.push(common_runtime::spawn_blocking_global(move || {
                task.install(task_id, 1, [run])
            }));
            region.probe.wait(&[entered]);
        }
        while !tasks[0].is_finished() {
            tokio::task::yield_now().await;
        }
        check_panic_waits(&region.probe, installer.finish(tasks)).await;
        assert_eq!(vec![(2, DAY)], region.probe.installed());
    }

    /// One task has many rows for two memtables, so it installs into the first one and a helper
    /// into the second one. Either of them panics while the other one is busy.
    #[rstest]
    #[case::task_panics((1, 0), (1, DAY))]
    #[case::helper_panics((1, DAY), (1, 0))]
    #[tokio::test]
    async fn test_panic_waits_for_the_task_and_its_helper(
        #[case] panics: PartId,
        #[case] held: PartId,
    ) {
        let mut region = ProbedRegion::new(Probe {
            held: vec![
                (panics, vec![Event::Entered(held)]),
                (held, vec![Event::Released]),
            ],
            panics: Some(panics),
            ..Default::default()
        });
        let timestamps = [0, DAY].repeat(UNORDERED_PART_THRESHOLD);
        region.push(Via::Bulk, &timestamps, Some(1.0));
        let installer = Arc::new(PartInstaller::default());
        let (task, runs) = (installer.clone(), region.take_bulk_runs());
        let task = common_runtime::spawn_blocking_global(move || task.install(0, 1, runs));
        region.probe.wait(&[Event::Entered(panics)]);
        let has_panicked = || match panics {
            (_, DAY) => installer.state.lock().unwrap().helpers[0].is_finished(),
            _ => task.is_finished(),
        };
        while !has_panicked() {
            tokio::task::yield_now().await;
        }
        check_panic_waits(&region.probe, installer.finish(vec![task])).await;
        assert_eq!(vec![held], region.probe.installed());
    }

    #[tokio::test]
    #[should_panic(expected = "second helper")]
    async fn test_finish_waits_for_the_helper_of_a_helper() {
        let installer = Arc::new(PartInstaller::default());
        let cloned = installer.clone();
        {
            let mut state = installer.state.lock().unwrap();
            state
                .helpers
                .push(common_runtime::spawn_blocking_global(move || {
                    // Starts the second helper once `finish` waits for this one.
                    while !cloned.state.lock().unwrap().helpers.is_empty() {
                        std::thread::yield_now();
                    }
                    let second = common_runtime::spawn_blocking_global(|| panic!("second helper"));
                    cloned.state.lock().unwrap().helpers.push(second);
                }));
        }
        installer.finish(vec![]).await;
    }

    #[tokio::test]
    async fn test_panic_fails_all_writes() {
        let mut region = ProbedRegion::new(Probe {
            panics: Some((1, 0)),
            ..Default::default()
        });
        for via in [Via::Wal, Via::Bulk, Via::SkipWal] {
            region.push(via, &[0], Some(1.0));
        }
        let mut ctx = region.ctx;
        let write = tokio::spawn(async move { ctx.write_memtables().await });
        assert!(write.await.unwrap_err().is_panic());
        for waiter in region.waiters {
            assert!(waiter.await.unwrap().is_err());
        }
    }
}
