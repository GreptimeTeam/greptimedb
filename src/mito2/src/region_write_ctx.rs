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

use std::mem;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use api::v1::{BulkWalEntry, Mutation, OpType, Rows, WalEntry, WriteHint};
use common_time::Timestamp;
use datatypes::arrow::datatypes::SchemaRef;
use futures::future::join_all;
use futures::stream::{FuturesUnordered, StreamExt};
use prost::Message;
use snafu::ResultExt;
use store_api::logstore::LogStore;
use store_api::logstore::provider::Provider;
use store_api::metadata::{ColumnMetadata, RegionMetadataRef};
use store_api::storage::{RegionId, SequenceNumber};

use crate::error::{Error, Result, UnexpectedSnafu, WriteGroupSnafu};
use crate::memtable::KeyValues;
use crate::memtable::bulk::part::{
    BulkPart, UNORDERED_PART_COMPACT_THRESHOLD, UNORDERED_PART_THRESHOLD,
};
use crate::memtable::time_partition::{PreparedWrites, TimePartitions};
use crate::memtable::version::MutableMemtablesRef;
use crate::metrics;
use crate::region::MitoRegionRef;
use crate::region::options::MergeMode;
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
        if self.needs_batch() {
            self.write_batch().await;
        } else {
            self.write_mutations().await;
            self.write_bulk().await;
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

    /// Returns whether there are several writes that can share tasks or must keep their order.
    fn needs_batch(&self) -> bool {
        let num_writes =
            self.wal_entry.mutations.len() + self.memtable_mutations.len() + self.bulk_parts.len();
        let partitions = self.version.memtables.mutable.partitions();
        num_writes > 1 && (partitions.bulk_schema().is_some() || self.needs_sequence_order())
    }

    /// Returns whether the writes must enter each memtable in sequence order.
    ///
    /// A memtable can merge some of its rows before the others. With `last_non_null`, merging the
    /// writes before and after a missing one gives an older value the later sequence, which hides
    /// the value of the missing write.
    fn needs_sequence_order(&self) -> bool {
        self.version.options.merge_mode() == MergeMode::LastNonNull
    }

    /// Consumes mutations and bulk parts and writes them into mutable memtables.
    async fn write_batch(&mut self) {
        #[cfg(test)]
        if !self.bulk_parts.is_empty() {
            test_hooks::pause_before_bulk_install(self.region_id, &self.version_control).await;
        }
        let in_order = self.needs_sequence_order();
        let only_bulk = self.wal_entry.mutations.is_empty() && self.memtable_mutations.is_empty();
        let stage = if only_bulk {
            "write_bulk"
        } else if in_order {
            "write_in_sequence_order"
        } else {
            "write_batch"
        };
        let _timer = metrics::REGION_WORKER_HANDLE_WRITE_ELAPSED
            .with_label_values(&[stage])
            .start_timer();

        // Pairs each notifier with the number of put rows that `push_mutation` has not counted.
        let mutations = take_mutations(
            &self.version.metadata,
            &mut self.wal_entry.mutations,
            &mut self.wal_notifiers,
            &mut self.memtable_mutations,
        )
        .map(|(notify, kvs)| {
            let sequence = kvs.mutation.sequence;
            (sequence, (notify, 0), Write::Mutation(kvs))
        });
        let bulk_parts = self.bulk_parts.drain(..).zip(&mut self.bulk_notifiers);
        let bulk_parts = bulk_parts
            .map(|(part, notify)| (part.sequence, (notify, part.num_rows()), Write::Bulk(part)));
        let writes = mutations.chain(bulk_parts);
        let without_sequence = |(_, notify, write)| (notify, write);
        let (notifiers, writes): (Vec<_>, Vec<_>) = if in_order {
            let mut writes = writes.collect::<Vec<_>>();
            writes.sort_by_key(|(sequence, ..)| *sequence);
            writes.into_iter().map(without_sequence).unzip()
        } else {
            writes.map(without_sequence).unzip()
        };

        let mutable = self.version.memtables.mutable.clone();
        let errors = if let Some(schema) = mutable.partitions().bulk_schema().cloned() {
            let metadata = self.version.metadata.clone();
            convert_and_install(mutable, metadata, schema, writes, in_order).await
        } else {
            write_one_by_one(mutable, writes).await
        };
        for ((notify, uncounted_rows), err) in notifiers.into_iter().zip(errors) {
            if err.is_none() {
                self.put_num += uncounted_rows;
            } else {
                notify.err = err;
            }
        }
    }

    /// Consumes mutations and writes them into mutable memtables.
    async fn write_mutations(&mut self) {
        debug_assert_eq!(self.wal_notifiers.len(), self.wal_entry.mutations.len());

        if self.failed {
            return;
        }

        let mutable_memtable = self.version.memtables.mutable.clone();

        let mut mutations = take_mutations(
            &self.version.metadata,
            &mut self.wal_entry.mutations,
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
    /// watermark. Only call after all memtable writes have completed; a failed
    /// context must not publish.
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

/// Takes the mutations out of the context and extracts their key values. The notifiers stay in the
/// context until all writes complete.
fn take_mutations<'a>(
    metadata: &'a RegionMetadataRef,
    wal_mutations: &mut Vec<Mutation>,
    wal_notifiers: &'a mut [WriteNotify],
    memtable_mutations: &'a mut [(Mutation, WriteNotify)],
) -> impl Iterator<Item = (&'a mut WriteNotify, KeyValues)> + use<'a> {
    mem::take(wal_mutations)
        .into_iter()
        .zip(wal_notifiers)
        .chain(
            memtable_mutations
                .iter_mut()
                .map(|(mutation, notify)| (mem::take(mutation), notify)),
        )
        .filter_map(|(mutation, notify)| Some((notify, KeyValues::new(metadata, mutation)?)))
}

enum Write {
    Mutation(KeyValues),
    Bulk(BulkPart),
}

/// Writes that one task converts.
enum Group {
    /// Mutations that share a part.
    Mutations(Vec<KeyValues>),
    Bulk(BulkPart),
}

/// Converts the writes concurrently and moves their parts into the memtables. If `in_order` is true,
/// the parts enter each memtable in the order of the writes, once all are ready.
///
/// Returns the error of each write, or `None` if it succeeded.
async fn convert_and_install(
    mutable: MutableMemtablesRef,
    metadata: RegionMetadataRef,
    bulk_schema: SchemaRef,
    writes: Vec<Write>,
    in_order: bool,
) -> Vec<Option<Arc<Error>>> {
    let num_writes = writes.len();
    let (positions, groups) = if let Some(num_rows) = rows_to_share(&writes, &metadata) {
        let chunks = split_by_rows(writes);
        let partitions = mutable.clone();
        let with_starts = move |chunk| with_partition_starts(partitions.partitions(), chunk);
        let group = move |writes| group_writes(writes, num_rows);
        let grouped = match <[_; 1]>::try_from(chunks) {
            // The task that groups the writes reads the timestamps of a single chunk itself.
            Ok([chunk]) => common_runtime::spawn_blocking_global(move || group(with_starts(chunk))),
            Err(chunks) => {
                let read = run_all(chunks, with_starts).await;
                common_runtime::spawn_blocking_global(move || {
                    group(read.into_iter().flatten().collect())
                })
            }
        };
        grouped.await.unwrap()
    } else {
        (None, separate_groups(writes))
    };

    let prepare = move |group| match group {
        Group::Mutations(group) => mutable.partitions().prepare_mutations(group, &bulk_schema),
        Group::Bulk(part) => {
            #[cfg(test)]
            test_hooks::wait_if_bulk_prepare_held(&mutable);
            mutable.partitions().prepare_bulk(part)
        }
    };
    let results = prepare_and_install(groups, in_order, prepare, PreparedWrites::install).await;
    let Some(positions) = positions else {
        return results;
    };
    let mut errors = vec![None; num_writes];
    for (position, err) in positions.into_iter().zip(results) {
        errors[position] = err;
    }
    errors
}

/// Calls `prepare` with each item concurrently and `install` with each outcome. If `in_order` is
/// true, it installs in the order of the items, once all are ready. Returns the results in the order
/// of the items.
async fn prepare_and_install<T, P, I>(
    items: Vec<T>,
    in_order: bool,
    prepare: impl Fn(T) -> P + Clone + Send + 'static,
    install: impl Fn(P) -> I + Clone + Send + 'static,
) -> Vec<I::Item>
where
    T: Send + 'static,
    P: Send + 'static,
    I: IntoIterator<Item: Send> + 'static,
{
    if in_order {
        let prepared = run_all(items, prepare).await;
        common_runtime::spawn_blocking_global(move || {
            prepared.into_iter().flat_map(install).collect()
        })
        .await
        .unwrap()
    } else {
        let write = move |item| {
            let results = install(prepare(item)).into_iter();
            results.collect::<smallvec::SmallVec<[_; 1]>>()
        };
        run_all(items, write).await.into_iter().flatten().collect()
    }
}

/// Writes into the memtables in the order of the writes. Returns the same as
/// [convert_and_install].
async fn write_one_by_one(
    mutable: MutableMemtablesRef,
    writes: Vec<Write>,
) -> Vec<Option<Arc<Error>>> {
    let write_one = move |write| match write {
        Write::Mutation(kvs) => mutable.write(&kvs),
        Write::Bulk(part) => mutable.write_bulk(part),
    };
    common_runtime::spawn_blocking_global(move || {
        let results = writes.into_iter().map(write_one);
        results.map(|result| result.err().map(Arc::new)).collect()
    })
    .await
    .unwrap()
}

/// Calls `f` with each item on the blocking threads and returns the results in the same order.
async fn run_all<T, R, F>(items: Vec<T>, f: F) -> Vec<R>
where
    T: Send + 'static,
    R: Send + 'static,
    F: Fn(T) -> R + Clone + Send + 'static,
{
    let tasks = items.into_iter().map(|item| {
        let f = f.clone();
        common_runtime::spawn_blocking_global(move || f(item))
    });
    // Waits for all tasks before it unwraps a result, so a panic leaves no task behind.
    join_all(tasks)
        .await
        .into_iter()
        .map(Result::unwrap)
        .collect()
}

// These limits are heuristics from the ingestion benchmarks in
// https://github.com/GreptimeTeam/greptimedb/pull/11417.

/// Up to this many small mutations are prepared faster if each has its own task.
const MAX_SEPARATE_MUTATIONS: usize = 4;
/// A mutation with fewer rows is small. A shared part has no more rows.
const MAX_SHARED_ROWS: usize = 4096;
/// More tasks with fewer rows than this cost more than they save.
const MIN_SHARED_ROWS: usize = 256;
/// Small mutations share about this many tasks, if these get enough rows.
const TARGET_SHARED_TASKS: usize = 8;
/// Converting more than about this many bytes in one task takes longer than it saves.
const MAX_SHARED_BYTES: usize = 1024 * 1024;

/// Returns the number of rows in small mutations if these may share parts.
fn rows_to_share(writes: &[Write], metadata: &RegionMetadataRef) -> Option<usize> {
    let (mut num_small, mut num_rows) = (0, 0);
    for write in writes {
        if let Write::Mutation(kvs) = write
            && kvs.num_rows() < MAX_SHARED_ROWS
        {
            num_small += 1;
            num_rows += kvs.num_rows();
        }
    }
    // JSON2 columns take their type from the rows, so each mutation converts them on its own.
    let is_json2 = |column: &ColumnMetadata| column.column_schema.data_type.is_json2();
    let can_share =
        num_small > MAX_SEPARATE_MUTATIONS && !metadata.column_metadatas.iter().any(is_json2);
    can_share.then_some(num_rows)
}

/// Returns a group for each write in the same order.
fn separate_groups(writes: impl IntoIterator<Item = Write>) -> Vec<Group> {
    let group = |write| match write {
        Write::Mutation(kvs) => Group::Mutations(vec![kvs]),
        Write::Bulk(part) => Group::Bulk(part),
    };
    writes.into_iter().map(group).collect()
}

/// Returns the start of the time partition of the write if all of its rows are in the same one.
fn partition_start(partitions: &TimePartitions, write: &Write) -> Option<Timestamp> {
    match write {
        Write::Mutation(kvs) => partitions.partition_start(kvs),
        Write::Bulk(part) => partitions.bulk_partition_start(part),
    }
}

/// Splits the writes in order into chunks of about the same number of mutation rows. A mutation is
/// only known to be in one time partition once the timestamps of all of its rows are read, so
/// several tasks read those of a large batch.
fn split_by_rows(writes: Vec<Write>) -> Vec<Vec<Write>> {
    let rows = |write: &Write| match write {
        Write::Mutation(kvs) => kvs.num_rows(),
        Write::Bulk(_) => 0,
    };
    let total_rows = writes.iter().map(rows).sum::<usize>();
    let num_chunks = (total_rows / MAX_SHARED_ROWS).clamp(1, TARGET_SHARED_TASKS);
    if num_chunks == 1 {
        return vec![writes];
    }
    let mut chunks: Vec<Vec<Write>> = Vec::with_capacity(num_chunks);
    let (mut rows_before, mut last_chunk) = (0, None);
    for write in writes {
        let num_rows = rows(&write);
        // A write goes to the chunk that holds the middle of its rows.
        let chunk = ((rows_before + num_rows / 2) * num_chunks / total_rows).min(num_chunks - 1);
        rows_before += num_rows;
        match chunks.last_mut() {
            Some(writes) if last_chunk == Some(chunk) => writes.push(write),
            _ => {
                chunks.push(vec![write]);
                last_chunk = Some(chunk);
            }
        }
    }
    chunks
}

/// Pairs each write with its [partition_start]. After the first write without one, the others get
/// none either, as no write then shares a part.
fn with_partition_starts(
    partitions: &TimePartitions,
    writes: Vec<Write>,
) -> Vec<(Option<Timestamp>, Write)> {
    let mut spanning = false;
    let start = |write| {
        let start = (!spanning)
            .then(|| partition_start(partitions, &write))
            .flatten();
        spanning |= start.is_none();
        (start, write)
    };
    writes.into_iter().map(start).collect()
}

/// Puts small mutations to the same time partition into one [Group::Mutations]. The small mutations
/// have `small_rows` rows in total. Returns the positions of the grouped writes in `writes`, or
/// `None` if they keep their order, and the groups.
///
/// Converting each mutation alone takes a task per mutation, and a memtable buffers the small parts
/// and sorts their rows again.
///
/// The writes to each time partition keep their order. So no writes share a part if one of them has
/// rows of several time partitions.
fn group_writes(
    mut writes: Vec<(Option<Timestamp>, Write)>,
    small_rows: usize,
) -> (Option<Vec<usize>>, Vec<Group>) {
    if writes.iter().any(|(start, _)| start.is_none()) {
        return (
            None,
            separate_groups(writes.into_iter().map(|(_, write)| write)),
        );
    }
    let positions = (!writes.is_sorted_by_key(|(start, _)| *start)).then(|| {
        let mut indexed = std::mem::take(&mut writes)
            .into_iter()
            .enumerate()
            .collect::<Vec<_>>();
        indexed.sort_by_key(|(_, (start, _))| *start);
        let (positions, sorted): (Vec<_>, Vec<_>) = indexed.into_iter().unzip();
        writes = sorted;
        positions
    });

    let enough_rows = enough_rows(small_rows);
    let mut groups = Vec::new();
    // The partition, the rows and the bytes of the last group of mutations.
    let mut open: Option<(Option<Timestamp>, usize, usize)> = None;
    for (start, write) in writes {
        let kvs = match write {
            Write::Mutation(kvs) => kvs,
            Write::Bulk(part) => {
                groups.push(Group::Bulk(part));
                continue;
            }
        };
        let num_rows = kvs.num_rows();
        if num_rows >= MAX_SHARED_ROWS {
            // The mutation fills a part alone.
            groups.push(Group::Mutations(vec![kvs]));
            open = None;
            continue;
        }
        let num_bytes = estimated_bytes(&kvs);
        if let Some((group_start, rows, bytes)) = &mut open
            && *group_start == start
            && *rows < enough_rows
            && *rows + num_rows <= MAX_SHARED_ROWS
            && *bytes + num_bytes <= MAX_SHARED_BYTES
            && let Some(Group::Mutations(group)) = groups.last_mut()
        {
            group.push(kvs);
            *rows += num_rows;
            *bytes += num_bytes;
        } else {
            groups.push(Group::Mutations(vec![kvs]));
            open = Some((start, num_rows, num_bytes));
        }
    }
    (positions, groups)
}

/// Estimates the size of a mutation from up to 8 of its rows, as one task does this for the whole
/// batch.
fn estimated_bytes(kvs: &KeyValues) -> usize {
    let rows = &kvs.mutation.rows.as_ref().unwrap().rows;
    let step = rows.len().div_ceil(8);
    let samples = rows.iter().step_by(step);
    samples.map(|row| row.encoded_len()).sum::<usize>() * step
}

/// Returns the rows after which a task takes no more small mutations, when these have `num_rows`
/// rows in total.
fn enough_rows(num_rows: usize) -> usize {
    let rows = num_rows / TARGET_SHARED_TASKS;
    if num_rows < UNORDERED_PART_COMPACT_THRESHOLD {
        // A memtable usually buffers so few rows in any case.
        rows.max(MIN_SHARED_ROWS)
    } else {
        // A memtable does not buffer a part of this size, so it does not sort the rows again.
        rows.max(UNORDERED_PART_THRESHOLD)
    }
}

/// Test-only hooks to make write ordering races deterministic.
#[cfg(test)]
pub(crate) mod test_hooks {
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicU64, Ordering};

    use store_api::storage::RegionId;
    use tokio::sync::watch;

    use crate::memtable::version::MutableMemtablesRef;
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

    /// The memtables whose next bulk part waits before it is converted, and what releases it.
    static HELD_BULK_PREPARE: Mutex<Vec<(usize, std::sync::mpsc::Receiver<()>)>> =
        Mutex::new(Vec::new());

    /// Makes the next bulk part converted for `memtables` wait until the returned sender sends or
    /// is dropped.
    pub(crate) fn hold_bulk_prepare(
        memtables: &MutableMemtablesRef,
    ) -> std::sync::mpsc::Sender<()> {
        let (tx, rx) = std::sync::mpsc::channel();
        let key = std::sync::Arc::as_ptr(memtables) as usize;
        HELD_BULK_PREPARE.lock().unwrap().push((key, rx));
        tx
    }

    pub(crate) fn wait_if_bulk_prepare_held(memtables: &MutableMemtablesRef) {
        let key = std::sync::Arc::as_ptr(memtables) as usize;
        let held = {
            let mut held = HELD_BULK_PREPARE.lock().unwrap();
            let position = held.iter().position(|(held_key, _)| *held_key == key);
            position.map(|position| held.swap_remove(position))
        };
        if let Some((_, release)) = held {
            let _ = release.recv();
        }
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
    use std::sync::Arc;
    use std::time::Duration;

    use api::v1::SemanticType;
    use api::v1::value::ValueData;
    use common_recordbatch::DfRecordBatch;
    use datatypes::arrow::array::{
        ArrayRef, AsArray, Float64Array, Int64Array, StringArray, TimestampMillisecondArray,
        UInt32Array,
    };
    use datatypes::arrow::datatypes::{
        DataType, Field, Float64Type, Schema, TimestampMillisecondType, UInt64Type,
    };
    use datatypes::data_type::ConcreteDataType;
    use datatypes::schema::ColumnSchema;
    use datatypes::types::json_type::JsonNativeType;
    use prost::Message;
    use store_api::logstore::provider::Provider;
    use store_api::metadata::RegionMetadataBuilder;
    use tokio::sync::oneshot;

    use super::*;
    use crate::error::UnexpectedSnafu;
    use crate::memtable::bulk::part::BulkPart;
    use crate::memtable::bulk::{BulkMemtable, BulkMemtableConfig};
    use crate::memtable::time_partition::TimePartitions;
    use crate::memtable::time_series::TimeSeriesMemtableBuilder;
    use crate::memtable::{
        MemtableBuilder, MemtableBuilderRef, MemtableId, MemtableRef, RangesOptions,
    };
    use crate::region::options::RegionOptions;
    use crate::region::version::{VersionBuilder, VersionControl};
    use crate::test_util::memtable_util::{
        build_key_values_with_ts_seq_values, metadata_for_test, metadata_with_primary_key,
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

    /// Builds `last_non_null` bulk memtables that merge their parts during a write once they have
    /// two.
    #[derive(Debug)]
    struct MergingMemtableBuilder;

    impl MemtableBuilder for MergingMemtableBuilder {
        fn build(&self, id: MemtableId, metadata: &RegionMetadataRef) -> MemtableRef {
            let config = BulkMemtableConfig {
                merge_threshold: 2,
                encode_row_threshold: 1024,
                encode_bytes_threshold: 1024 * 1024,
                max_merge_groups: 1,
            };
            let mode = MergeMode::LastNonNull;
            let memtable = BulkMemtable::new(id, config, metadata.clone(), None, None, false, mode);
            memtable.set_unordered_part_threshold(0);
            Arc::new(memtable)
        }

        fn use_bulk_insert(&self, _metadata: &RegionMetadataRef) -> bool {
            true
        }
    }

    #[derive(Debug, Clone, Copy)]
    enum Via {
        Wal,
        SkipWal,
        Bulk,
        Delete,
    }

    fn new_last_non_null_region() -> VersionControlRef {
        new_region(metadata_for_test(), Arc::new(MergingMemtableBuilder))
    }

    fn new_region(metadata: RegionMetadataRef, builder: MemtableBuilderRef) -> VersionControlRef {
        let mutable = TimePartitions::new(metadata.clone(), builder, 0, None);
        let options = RegionOptions {
            merge_mode: Some(MergeMode::LastNonNull),
            ..Default::default()
        };
        let version = VersionBuilder::new(metadata, mutable)
            .options(options)
            .build();
        Arc::new(VersionControl::new(version))
    }

    fn new_write_ctx(region: &VersionControlRef) -> RegionWriteCtx {
        let region_id = region.current().version.metadata.region_id;
        RegionWriteCtx::new(
            region_id,
            region,
            Provider::raft_engine_provider(region_id.as_u64()),
            None,
            WriteSource::Request,
        )
    }

    /// Adds a write that sets the field `v1` of the rows at `timestamps` to `value`.
    fn push_value(
        ctx: &mut RegionWriteCtx,
        via: Via,
        timestamps: &[i64],
        value: Option<f64>,
    ) -> oneshot::Receiver<Result<usize>> {
        let num_rows = timestamps.len();
        let ts = timestamps.iter().copied();
        let (tx, rx) = oneshot::channel();
        let tx = OptionOutputTx::from(tx);
        if let Via::Bulk = via {
            let columns: [(&str, ArrayRef); 5] = [
                ("k0", Arc::new(StringArray::from(vec!["a"; num_rows]))),
                ("k1", Arc::new(UInt32Array::from(vec![0; num_rows]))),
                (
                    "ts",
                    Arc::new(TimestampMillisecondArray::from_iter_values(ts)),
                ),
                ("v0", Arc::new(Int64Array::from(vec![0; num_rows]))),
                ("v1", Arc::new(Float64Array::from(vec![value; num_rows]))),
            ];
            let part = BulkPart {
                batch: DfRecordBatch::try_from_iter(columns).unwrap(),
                min_timestamp: timestamps[0],
                max_timestamp: timestamps[num_rows - 1],
                sequence: 0,
                min_sequence: 0,
                timestamp_index: 2,
                raw_data: None,
            };
            assert!(ctx.push_bulk(tx, part, None, false));
        } else {
            let values = std::iter::repeat_n(value, num_rows);
            let metadata = &ctx.version.metadata;
            let kvs = build_key_values_with_ts_seq_values(metadata, "a".into(), 0, ts, values, 0);
            let op_type = match via {
                Via::Delete => OpType::Delete,
                _ => OpType::Put,
            };
            let skip_wal = matches!(via, Via::SkipWal);
            ctx.push_mutation(op_type as i32, kvs.mutation.rows, None, tx, None, skip_wal);
        }
        rx
    }

    /// Returns the field `v1` of each row in the memtables, in the order of the timestamps.
    fn merged_values(ctx: &RegionWriteCtx) -> Vec<Option<f64>> {
        let mut memtables = ctx.version.memtables.list_memtables();
        memtables.sort_by_key(|memtable| memtable.stats().time_range());
        let mut values = Vec::new();
        for memtable in memtables {
            let ranges = memtable.ranges(None, RangesOptions::default()).unwrap();
            assert_eq!(1, ranges.ranges.len());
            let batches = ranges.ranges[&0].build_record_batch_iter(None, None);
            for batch in batches.unwrap() {
                let batch = batch.unwrap();
                let v1 = batch.column_by_name("v1").unwrap();
                values.extend(v1.as_primitive::<Float64Type>());
            }
        }
        values
    }

    /// A merge must not combine the writes before and after one that is still missing.
    #[tokio::test]
    async fn test_last_non_null_writes_keep_sequence_order() {
        for vias in [
            &[Via::Wal, Via::Wal, Via::Wal][..],
            &[Via::Wal, Via::SkipWal, Via::Wal],
            &[Via::SkipWal, Via::Wal, Via::SkipWal],
            &[Via::Wal, Via::Bulk, Via::Wal],
            &[Via::Bulk, Via::Wal, Via::Bulk],
            &[Via::Bulk, Via::Bulk, Via::Bulk],
            &[Via::SkipWal, Via::Wal],
            &[Via::Bulk, Via::Wal],
        ] {
            let region = new_last_non_null_region();
            let mut ctx = new_write_ctx(&region);
            let _waiter = push_value(&mut ctx, Via::Wal, &[0], Some(0.0));
            ctx.write_memtables().await;
            assert_eq!([Some(0.0)], merged_values(&ctx)[..]);

            let mut ctx = new_write_ctx(&region);
            // The last write leaves the field null.
            let mut waiters = Vec::new();
            for (i, via) in vias.iter().enumerate() {
                let value = (i + 1 < vias.len()).then_some(i as f64 + 1.0);
                waiters.push(push_value(&mut ctx, *via, &[0], value));
            }
            ctx.write_memtables().await;
            let expected = Some(vias.len() as f64 - 1.0);
            assert_eq!([expected], merged_values(&ctx)[..], "{vias:?}");
            assert_eq!(vias.len(), ctx.put_num);
            assert_eq!(vias.len() as u64 + 1, region.committed_sequence());
            drop(ctx);
            for waiter in waiters {
                assert_eq!(1, waiter.await.unwrap().unwrap());
            }
        }
    }

    #[tokio::test]
    async fn test_failed_last_non_null_write_leaves_the_others() {
        let mut ctx = new_write_ctx(&new_last_non_null_region());
        let waiters = [
            (Via::Wal, &[0][..], 1.0),
            // Fails, as no time partition can hold the timestamp.
            (Via::Bulk, &[i64::MAX], 2.0),
            (Via::Wal, &[1], 3.0),
            (Via::Wal, &[0], 4.0),
            (Via::Bulk, &[0, 2], 5.0),
        ]
        .map(|(via, ts, value)| push_value(&mut ctx, via, ts, Some(value)));
        // The fourth write fails, as `k0` is a string.
        let rows = ctx.wal_entry.mutations[2].rows.as_mut().unwrap();
        rows.rows[0].values[0] = crate::test_util::ts_ms_value(0);

        ctx.write_memtables().await;
        assert_eq!([Some(5.0), Some(3.0), Some(5.0)], merged_values(&ctx)[..]);
        // Mutations are counted when they enter the context, also the failed one.
        assert_eq!(5, ctx.put_num);
        drop(ctx);
        let mut written = Vec::new();
        for waiter in waiters {
            written.push(waiter.await.unwrap().ok());
        }
        assert_eq!([Some(1), None, Some(1), None, Some(2)], written[..]);
    }

    /// A bulk part that can't be converted fails alone, also if it is the only write.
    #[tokio::test]
    async fn test_failed_bulk_conversion_leaves_the_others() {
        // Pushes a bulk part without the field `v0`.
        let push_invalid = |ctx: &mut RegionWriteCtx| {
            let (tx, rx) = oneshot::channel();
            let columns: [(&str, ArrayRef); 4] = [
                ("k0", Arc::new(StringArray::from(vec!["a"]))),
                ("k1", Arc::new(UInt32Array::from(vec![0]))),
                ("ts", Arc::new(TimestampMillisecondArray::from(vec![1]))),
                ("v1", Arc::new(Float64Array::from(vec![Some(9.0)]))),
            ];
            let part = BulkPart {
                batch: DfRecordBatch::try_from_iter(columns).unwrap(),
                min_timestamp: 1,
                max_timestamp: 1,
                sequence: 0,
                min_sequence: 0,
                timestamp_index: 2,
                raw_data: None,
            };
            assert!(ctx.push_bulk(OptionOutputTx::from(tx), part, None, false));
            rx
        };

        let mut ctx = new_write_ctx(&new_last_non_null_region());
        let invalid = push_invalid(&mut ctx);
        ctx.write_memtables().await;
        assert!(merged_values(&ctx).is_empty());
        drop(ctx);
        assert!(invalid.await.unwrap().is_err());

        let mut ctx = new_write_ctx(&new_last_non_null_region());
        let first = push_value(&mut ctx, Via::Wal, &[0], Some(1.0));
        let invalid = push_invalid(&mut ctx);
        let last = push_value(&mut ctx, Via::Bulk, &[2], Some(3.0));
        ctx.write_memtables().await;
        assert_eq!([Some(1.0), Some(3.0)], merged_values(&ctx)[..]);
        drop(ctx);
        assert_eq!(1, first.await.unwrap().unwrap());
        assert!(invalid.await.unwrap().is_err());
        assert_eq!(1, last.await.unwrap().unwrap());
    }

    #[tokio::test]
    async fn test_prepare_and_install() {
        for in_order in [false, true] {
            let (tx, rx) = std::sync::mpsc::channel();
            let rx = Arc::new(std::sync::Mutex::new(rx));
            let installed = rx.clone();
            let (prepared_tx, prepared_rx) = std::sync::mpsc::channel();
            let prepared_rx = Arc::new(std::sync::Mutex::new(prepared_rx));
            let num_prepared = Arc::new(AtomicU64::new(0));
            let prepared_before = num_prepared.clone();
            let prepare = move |item| {
                // Item 1 is ready last: once the others are installed, or once they are prepared.
                if item == 1 {
                    let rx = if in_order { &prepared_rx } else { &rx };
                    let rx = rx.lock().unwrap();
                    rx.recv_timeout(Duration::from_secs(60)).unwrap();
                    rx.recv_timeout(Duration::from_secs(60)).unwrap();
                }
                num_prepared.fetch_add(1, Ordering::SeqCst);
                prepared_tx.send(item).unwrap();
                item
            };
            let install = move |item| {
                let all_prepared = prepared_before.load(Ordering::SeqCst) == 3;
                tx.send(item).unwrap();
                [(item, all_prepared)]
            };
            let results = prepare_and_install(vec![0, 1, 2], in_order, prepare, install).await;
            assert_eq!(vec![(0, in_order), (1, true), (2, in_order)], results);
            let expected = if in_order { vec![0, 1, 2] } else { vec![1] };
            let installed = installed.lock().unwrap();
            assert_eq!(expected, installed.try_iter().collect::<Vec<_>>());
        }
    }

    /// With merge mode last_row, a part enters its memtable while another write is converted.
    #[tokio::test]
    async fn test_last_row_parts_do_not_wait_for_the_others() {
        let region = new_last_non_null_region();
        let mut ctx = new_write_ctx(&region);
        Arc::make_mut(&mut ctx.version).options.merge_mode = Some(MergeMode::LastRow);
        let _bulk = push_value(&mut ctx, Via::Bulk, &[0], Some(1.0));
        let _mutation = push_value(&mut ctx, Via::Wal, &[1], Some(2.0));
        let release = test_hooks::hold_bulk_prepare(&ctx.version.memtables.mutable);
        let write = tokio::spawn(async move { ctx.write_memtables().await });

        let num_rows = || {
            let memtables = region.current().version.memtables.list_memtables();
            memtables
                .iter()
                .map(|memtable| memtable.stats().num_rows())
                .sum::<usize>()
        };
        let start = std::time::Instant::now();
        while num_rows() == 0 {
            assert!(start.elapsed() < Duration::from_secs(60));
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        assert_eq!(1, num_rows());
        release.send(()).unwrap();
        write.await.unwrap();
        assert_eq!(2, num_rows());
    }

    /// With merge mode last_non_null, no part enters its memtable before all parts are converted.
    #[tokio::test]
    async fn test_last_non_null_parts_wait_for_the_others() {
        let region = new_last_non_null_region();
        let mut ctx = new_write_ctx(&region);
        let _mutation = push_value(&mut ctx, Via::Wal, &[0], Some(1.0));
        let _bulk = push_value(&mut ctx, Via::Bulk, &[1], Some(2.0));
        let release = test_hooks::hold_bulk_prepare(&ctx.version.memtables.mutable);
        let write = tokio::spawn(async move { ctx.write_memtables().await });

        let memtables = || region.current().version.memtables.list_memtables();
        let num_rows = || {
            let memtables = memtables();
            memtables
                .iter()
                .map(|memtable| memtable.stats().num_rows())
                .sum::<usize>()
        };
        // Preparing the mutation creates its time partition.
        let start = std::time::Instant::now();
        while memtables().is_empty() {
            assert!(start.elapsed() < Duration::from_secs(60));
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(0, num_rows());
        release.send(()).unwrap();
        write.await.unwrap();
        assert_eq!(2, num_rows());
    }

    /// Parts that mutations share must also enter the memtables in sequence order.
    #[tokio::test]
    async fn test_shared_parts_keep_sequence_order() {
        let region = new_last_non_null_region();
        let mut ctx = new_write_ctx(&region);
        // Each memtable merges its parts once it has two.
        let mut waiters = vec![push_value(&mut ctx, Via::Wal, &[0, 1, DAY], Some(0.0))];
        ctx.write_memtables().await;

        let mut ctx = new_write_ctx(&region);
        // Enough rows for several tasks to read the time partitions.
        let large = (0..9000).collect::<Vec<_>>();
        for (via, timestamps, value) in [
            (Via::Wal, &[0, 1][..], Some(1.0)),
            (Via::Wal, &[DAY], Some(2.0)),
            (Via::Wal, &[0], Some(3.0)),
            (Via::Wal, &large, Some(4.0)),
            (Via::Wal, &[0], None),
            (Via::Wal, &[0], Some(5.0)),
            (Via::Wal, &[DAY], Some(6.0)),
            (Via::Bulk, &[0], Some(7.0)),
            (Via::Wal, &[0], None),
            (Via::Wal, &[DAY], None),
            (Via::Wal, &[DAY + 1], Some(8.0)),
            (Via::Delete, &[DAY + 1], None),
            (Via::Wal, &[DAY + 1], None),
        ] {
            waiters.push(push_value(&mut ctx, via, timestamps, value));
        }
        ctx.write_memtables().await;
        let values = merged_values(&ctx);
        assert_eq!([Some(7.0), Some(4.0), Some(4.0)], values[..3]);
        // A merge keeps a delete and the value before it, so the last put stays null.
        assert_eq!([Some(6.0), None, None, Some(8.0)], values[9000..]);
    }

    #[tokio::test]
    async fn test_shared_part_counts_written_bytes_once() {
        async fn written_bytes(writes: &[&[i64]]) -> u64 {
            let mut ctx = new_write_ctx(&new_last_non_null_region());
            let written_bytes = Arc::new(AtomicU64::new(0));
            ctx.written_bytes = Some(written_bytes.clone());
            let push = |timestamps: &&[i64]| push_value(&mut ctx, Via::Wal, timestamps, Some(1.0));
            let _waiters = writes.iter().map(push).collect::<Vec<_>>();
            ctx.write_memtables().await;
            written_bytes.load(Ordering::Relaxed)
        }

        let shared = written_bytes(&[&[0], &[1], &[2], &[3], &[4]]).await;
        assert!(shared > 0);
        assert_eq!(written_bytes(&[&[0, 1, 2, 3, 4]]).await, shared);
        // Too few writes to share a part.
        assert!(written_bytes(&[&[0], &[1, 2, 3, 4]]).await > shared);
    }

    #[test]
    fn test_needs_batch() {
        let bulk = || Arc::new(MergingMemtableBuilder) as MemtableBuilderRef;
        let rows = || Arc::new(TimeSeriesMemtableBuilder::default()) as MemtableBuilderRef;
        for (builder, mode, expected) in [
            (bulk(), MergeMode::LastNonNull, true),
            (bulk(), MergeMode::LastRow, true),
            (rows(), MergeMode::LastNonNull, true),
            (rows(), MergeMode::LastRow, false),
        ] {
            let mut ctx = new_write_ctx(&new_region(metadata_for_test(), builder));
            Arc::make_mut(&mut ctx.version).options.merge_mode = Some(mode);
            let _first = push_value(&mut ctx, Via::Wal, &[0], None);
            assert!(!ctx.needs_batch());
            let _second = push_value(&mut ctx, Via::Bulk, &[0], None);
            assert_eq!(expected, ctx.needs_batch(), "{mode:?}");
            assert_eq!(mode == MergeMode::LastNonNull, ctx.needs_sequence_order());
        }
    }

    /// Without primary keys, a memtable that does not use bulk insert also merges some of its rows
    /// before the others.
    #[tokio::test]
    async fn test_last_non_null_writes_keep_sequence_order_without_bulk_insert() {
        let metadata = Arc::new(metadata_with_primary_key(vec![], false));
        let builder = TimeSeriesMemtableBuilder::new(None, true, MergeMode::LastNonNull);
        let region = new_region(metadata, Arc::new(builder));
        let mut ctx = new_write_ctx(&region);
        let first = push_value(&mut ctx, Via::Wal, &[0], Some(1.0));
        // The row at 0 is the last one, and the memtable has started another chunk by then.
        let timestamps = (0..20_000).rev().collect::<Vec<_>>();
        let slow = push_value(&mut ctx, Via::SkipWal, &timestamps, Some(2.0));
        let last = push_value(&mut ctx, Via::Wal, &[0], None);
        // No time partition can hold the last timestamp, so the memtable must not get the row at 0.
        let failed = push_value(&mut ctx, Via::Bulk, &[0, i64::MAX], Some(3.0));
        ctx.write_memtables().await;

        let memtable = &ctx.version.memtables.list_memtables()[0];
        let ranges = memtable.ranges(None, RangesOptions::default()).unwrap();
        assert!(ranges.ranges.len() > 1);
        let mut values = Vec::new();
        for range in ranges.ranges.values() {
            for batch in range.build_record_batch_iter(None, None).unwrap() {
                let batch = batch.unwrap();
                let column = |name| batch.column_by_name(name).unwrap();
                let timestamps = column("ts").as_primitive::<TimestampMillisecondType>();
                let sequences = column("__sequence").as_primitive::<UInt64Type>();
                let v1 = column("v1").as_primitive::<Float64Type>();
                let rows = (0..batch.num_rows()).filter(|i| timestamps.value(*i) == 0);
                values.extend(rows.map(|i| (sequences.value(i), v1.iter().nth(i).unwrap())));
            }
        }
        // Merges the chunks like a scan.
        values.sort_unstable_by_key(|(sequence, _)| *sequence);
        let merged = values.iter().rev().find_map(|(_, value)| *value);
        assert_eq!(Some(2.0), merged, "{values:?}");
        drop(ctx);
        let mut written = Vec::new();
        for waiter in [first, slow, last, failed] {
            written.push(waiter.await.unwrap().ok());
        }
        assert_eq!([Some(1), Some(20_000), Some(1), None], written[..]);
    }

    #[tokio::test]
    async fn test_failed_mutation_leaves_the_others_of_its_group() {
        // `k0` is a string, the time index must not be null, and `v0` is an integer.
        for (column, value) in [
            (0, crate::test_util::ts_ms_value(0)),
            (2, api::v1::Value::default()),
            (3, crate::test_util::ts_ms_value(0)),
        ] {
            let mut ctx = new_write_ctx(&new_last_non_null_region());
            let waiters =
                [0, 1, 2, 3, 4, 5].map(|ts| push_value(&mut ctx, Via::Wal, &[ts], Some(ts as f64)));
            let rows = ctx.wal_entry.mutations[2].rows.as_mut().unwrap();
            rows.rows[0].values[column] = value;

            ctx.write_memtables().await;
            let expected = [0.0, 1.0, 3.0, 4.0, 5.0].map(Some);
            assert_eq!(expected, merged_values(&ctx)[..]);
            drop(ctx);
            for (i, waiter) in waiters.into_iter().enumerate() {
                assert_eq!(i == 2, waiter.await.unwrap().is_err(), "{i}");
            }
        }
    }

    /// Several tasks read the time partitions of a large batch, and each waiter still gets the
    /// result of its own write.
    #[tokio::test]
    async fn test_large_batch_notifies_its_waiters() {
        let mut ctx = new_write_ctx(&new_last_non_null_region());
        let large = (0..5000).collect::<Vec<_>>();
        let mut waiters = vec![
            push_value(&mut ctx, Via::Wal, &large, Some(0.0)),
            push_value(&mut ctx, Via::Wal, &large, Some(1.0)),
        ];
        waiters.extend((0..6).map(|ts| push_value(&mut ctx, Via::Wal, &[ts], Some(2.0))));
        // `k0` is a string.
        let rows = ctx.wal_entry.mutations[0].rows.as_mut().unwrap();
        rows.rows[0].values[0] = crate::test_util::ts_ms_value(0);

        ctx.write_memtables().await;
        assert_eq!([Some(2.0), Some(1.0)], merged_values(&ctx)[5..7]);
        drop(ctx);
        for (i, waiter) in waiters.into_iter().enumerate() {
            assert_eq!(i == 0, waiter.await.unwrap().is_err(), "{i}");
        }
    }

    /// Writes to several time partitions do not enter the memtables in the order of their
    /// notifiers.
    #[tokio::test]
    async fn test_writes_of_other_merge_modes_notify_their_waiters() {
        let region = new_last_non_null_region();
        let mut ctx = new_write_ctx(&region);
        Arc::make_mut(&mut ctx.version).options.merge_mode = Some(MergeMode::LastRow);
        let mut waiters = Vec::new();
        for i in 0..12 {
            let ts = i % 3 * DAY + i;
            waiters.push(push_value(&mut ctx, Via::Wal, &[ts], Some(i as f64)));
        }
        waiters.push(push_value(&mut ctx, Via::Bulk, &[DAY, DAY + 2], Some(12.0)));
        for i in [4, 5] {
            // `k0` is a string.
            let rows = ctx.wal_entry.mutations[i].rows.as_mut().unwrap();
            rows.rows[0].values[0] = crate::test_util::ts_ms_value(0);
        }

        ctx.write_memtables().await;
        let memtables = ctx.version.memtables.list_memtables();
        let mut num_rows = memtables
            .iter()
            .map(|m| m.stats().num_rows())
            .collect::<Vec<_>>();
        num_rows.sort_unstable();
        assert_eq!(vec![3, 4, 5], num_rows);
        assert_eq!(14, ctx.put_num);
        drop(ctx);
        for (i, waiter) in waiters.into_iter().enumerate() {
            assert_eq!([4, 5].contains(&i), waiter.await.unwrap().is_err(), "{i}");
        }
    }

    /// Returns the positions of the writes in each group.
    fn groups(metadata: &RegionMetadataRef, mut writes: Vec<Write>) -> Vec<Vec<usize>> {
        let builder = Arc::new(MergingMemtableBuilder);
        let partitions = TimePartitions::new(metadata.clone(), builder, 0, None);
        for (i, write) in writes.iter_mut().enumerate() {
            match write {
                Write::Mutation(kvs) => kvs.mutation.sequence = i as u64,
                Write::Bulk(part) => part.sequence = i as u64,
            }
        }
        let num_writes = writes.len();
        let (positions, groups) = match rows_to_share(&writes, metadata) {
            Some(num_rows) => group_writes(with_partition_starts(&partitions, writes), num_rows),
            None => (None, separate_groups(writes)),
        };
        let groups = groups.iter().map(|group| match group {
            Group::Mutations(group) => group
                .iter()
                .map(|kvs| kvs.mutation.sequence as usize)
                .collect(),
            Group::Bulk(part) => vec![part.sequence as usize],
        });
        let groups = groups.collect::<Vec<Vec<_>>>();
        let positions = positions.unwrap_or_else(|| (0..num_writes).collect());
        assert_eq!(positions, groups.concat());
        groups
    }

    const DAY: i64 = 86_400_000;

    fn mutation(key: &str, timestamps: impl Iterator<Item = i64> + Clone) -> Write {
        let metadata = metadata_for_test();
        let values = timestamps.clone().map(|_| None);
        let key = key.to_string();
        let kvs = build_key_values_with_ts_seq_values(&metadata, key, 0, timestamps, values, 0);
        Write::Mutation(kvs)
    }

    #[test]
    fn test_group_writes() {
        let check = |expected: &[usize], writes: Vec<Write>| {
            let groups = groups(&metadata_for_test(), writes);
            let positions = groups.iter().flatten().copied();
            assert!(positions.eq(0..expected.iter().sum()));
            let sizes = groups.iter().map(Vec::len).collect::<Vec<_>>();
            assert_eq!(expected, sizes);
        };
        let small = |num| (0..num).map(|_| mutation("a", 0..10)).collect::<Vec<_>>();

        // A few mutations are not worth a group.
        check(&[1; 4], small(4));
        check(&[5], small(5));
        // Large mutations and bulk parts stay alone.
        let mut writes = small(6);
        writes.insert(2, mutation("a", 0..4096));
        writes.insert(5, Write::Bulk(new_bulk_part()));
        check(&[2, 1, 2, 1, 2], writes);
        // A group takes no more mutations once it has enough rows.
        check(&[3; 4], (0..12).map(|_| mutation("a", 0..100)).collect());
        // No group exceeds the limits because of its last mutation.
        check(&[1; 10], (0..10).map(|_| mutation("a", 0..2049)).collect());
        check(&[2; 5], (0..10).map(|_| mutation("a", 0..2048)).collect());
        // With many rows in all, each group gets enough rows that a memtable does not buffer it.
        check(&[2; 4], (0..8).map(|_| mutation("a", 0..600)).collect());
        let key = "a".repeat(400 * 1024);
        check(&[2; 4], (0..8).map(|_| mutation(&key, 0..1)).collect());
        // The first row of a mutation may be much smaller than the others.
        let mut writes = (0..6).map(|_| mutation(&key, 0..3)).collect::<Vec<_>>();
        for write in &mut writes {
            if let Write::Mutation(kvs) = write {
                let rows = &mut kvs.mutation.rows.as_mut().unwrap().rows;
                rows[0].values[0].value_data = Some(ValueData::StringValue("a".to_string()));
            }
        }
        check(&[1; 6], writes);
    }

    /// The writes to a time partition keep their order, but need not be adjacent to share a part.
    #[test]
    fn test_group_writes_by_partition() {
        let metadata = metadata_for_test();
        let of_day = |day| mutation("a", day * DAY..day * DAY + 1);
        let mut writes = [0, 1, 0, 1, 0, 1, 1]
            .map(of_day)
            .into_iter()
            .collect::<Vec<_>>();
        let mut part = new_bulk_part();
        (part.min_timestamp, part.max_timestamp) = (DAY, DAY);
        writes.insert(4, Write::Bulk(part));
        let expected = vec![vec![0, 2, 5], vec![1, 3], vec![4], vec![6, 7]];
        assert_eq!(expected, groups(&metadata, writes));

        // A write to both partitions must also keep its order, so no write can move.
        let mut part = new_bulk_part();
        (part.min_timestamp, part.max_timestamp) = (0, DAY);
        let mut writes = [0; 6].map(of_day).into_iter().collect::<Vec<_>>();
        writes.insert(5, Write::Bulk(part));
        assert_eq!(7, groups(&metadata, writes).len());

        // The same for a mutation with a row of another partition between its other rows.
        let mut writes = [0; 6].map(of_day).into_iter().collect::<Vec<_>>();
        writes.insert(3, mutation("a", [0, DAY, 1].into_iter()));
        let expected = (0..7).map(|i| vec![i]).collect::<Vec<_>>();
        assert_eq!(expected, groups(&metadata, writes));
    }

    #[test]
    fn test_split_by_rows() {
        // Returns the mutation rows of each chunk, after checking that the chunks keep the order.
        let split = |mut writes: Vec<Write>| {
            for (i, write) in writes.iter_mut().enumerate() {
                match write {
                    Write::Mutation(kvs) => kvs.mutation.sequence = i as u64,
                    Write::Bulk(part) => part.sequence = i as u64,
                }
            }
            let num_writes = writes.len();
            let chunks = split_by_rows(writes);
            let sequences = chunks.iter().flatten().map(|write| match write {
                Write::Mutation(kvs) => kvs.mutation.sequence,
                Write::Bulk(part) => part.sequence,
            });
            assert!(sequences.eq(0..num_writes as u64));
            let rows = |write: &Write| match write {
                Write::Mutation(kvs) => kvs.num_rows(),
                Write::Bulk(_) => 0,
            };
            let rows = chunks.iter().map(|chunk| chunk.iter().map(rows).sum());
            rows.collect::<Vec<usize>>()
        };
        let mutations = |rows: &[i64]| {
            let mutation = |rows: &i64| mutation("a", 0..*rows);
            rows.iter().map(mutation).collect::<Vec<_>>()
        };

        // Checks that the mutation rows spread over at least `min_chunks` chunks, none with more
        // than `max_rows`, and returns them.
        let spread = |writes, min_chunks: usize, max_rows: usize| {
            let rows = split(writes).into_iter().filter(|rows| *rows > 0);
            let rows = rows.collect::<Vec<_>>();
            assert!(rows.len() >= min_chunks, "{rows:?}");
            assert!(rows.iter().all(|rows| *rows <= max_rows), "{rows:?}");
            rows
        };

        assert_eq!(vec![1000], split(mutations(&[100; 10])));
        let rows = spread(mutations(&[1000; 64]), 4, 16000);
        assert_eq!(64000, rows.iter().sum::<usize>());
        // A large last mutation does not join the others.
        spread(mutations(&[1, 1, 1, 1, 1, 4000, 5000]), 2, 5000);
        // Bulk parts count no rows, so they do not gather the mutations in fewer chunks.
        spread(mutations(&[4095; 8]), 4, 2 * 4095);
        let mut writes = mutations(&[4095; 8]);
        writes.extend((0..56).map(|_| Write::Bulk(new_bulk_part())));
        spread(writes, 4, 2 * 4095);
    }

    #[test]
    fn test_with_partition_starts() {
        let metadata = metadata_for_test();
        let builder = Arc::new(MergingMemtableBuilder);
        let partitions = TimePartitions::new(metadata, builder, 0, None);
        let writes = vec![
            mutation("a", DAY..DAY + 10),
            mutation("a", 0..10),
            mutation("a", DAY - 1..DAY + 1),
            mutation("a", 0..10),
        ];
        let starts = with_partition_starts(&partitions, writes);
        let starts = starts.iter().map(|(start, _)| start.map(|ts| ts.value()));
        assert!(starts.eq([Some(DAY), Some(0), None, None]));
    }

    #[test]
    fn test_mutations_with_json2_stay_alone() {
        let mut builder = RegionMetadataBuilder::from_existing((*metadata_for_test()).clone());
        let json = ConcreteDataType::json2(JsonNativeType::Null);
        builder.push_column_metadata(ColumnMetadata {
            column_schema: ColumnSchema::new("j", json, true),
            semantic_type: SemanticType::Field,
            column_id: 100,
        });
        let metadata = Arc::new(builder.build().unwrap());
        let writes = (0..8).map(|_| mutation("a", 0..1)).collect();
        assert_eq!(8, groups(&metadata, writes).len());
    }
}
