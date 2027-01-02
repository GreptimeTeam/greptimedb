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

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::{iter, mem};

use api::v1::{BulkWalEntry, Mutation, OpType, Rows, WalEntry, WriteHint};
use common_telemetry::error;
use common_time::Timestamp;
use futures::stream::{FuturesUnordered, StreamExt};
use itertools::{Either, Itertools};
use prost::Message;
use smallvec::{SmallVec, smallvec};
use snafu::ResultExt;
use store_api::logstore::LogStore;
use store_api::logstore::provider::Provider;
use store_api::metadata::RegionMetadataRef;
use store_api::storage::{RegionId, SequenceNumber};

use crate::error::{Error, Result, UnexpectedSnafu, WriteGroupSnafu};
use crate::memtable::KeyValues;
use crate::memtable::bulk::part::{
    BulkPart, UNORDERED_COMPACT_THRESHOLD, UNORDERED_PART_THRESHOLD,
};
use crate::memtable::time_partition::{TimePartitions, has_delete};
use crate::metrics;
use crate::region::MitoRegionRef;
use crate::region::options::MergeMode;
use crate::region::version::{VersionControlData, VersionControlRef, VersionRef};
use crate::request::OptionOutputTx;
use crate::wal::{EntryId, WalWriter};

/// Answers the waiter of a write: with its result once the write is published, or with an error
/// if it is dropped before that.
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
        // The sender is still here only if the write was dropped before publication, for example
        // by a cancelled submission or a panic.
        if let Some(sender) = self.sender.take_inner() {
            let err = self.err.take().unwrap_or_else(|| {
                Arc::new(
                    UnexpectedSnafu {
                        reason: "the write was interrupted before publication",
                    }
                    .build(),
                )
            });
            sender.send(Err(err).context(WriteGroupSnafu));
        }
    }
}

/// The result of converting adjacent mutations into one part.
pub(crate) struct ConvertedPart {
    part: Result<BulkPart>,
    num_mutations: usize,
    /// Whether a mutation may write deletes.
    has_delete: bool,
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
    /// The i-th notify is for the i-th mutation in `wal_entry`. While the mutations are being
    /// converted, only the notifiers are here.
    wal_notifiers: Vec<WriteNotify>,
    /// Mutations taken out of `wal_entry` and converted to columns, in request order.
    converted_parts: Vec<ConvertedPart>,
    /// Notifiers of the converted mutations, in the same order.
    converted_notifiers: Vec<WriteNotify>,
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
    /// The fewest conversion tasks of [Self::write_mutations], if there are as many mutations.
    min_tasks: usize,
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
            converted_parts: Vec::new(),
            converted_notifiers: Vec::new(),
            bulk_notifiers: vec![],
            failed: false,
            put_num: 0,
            delete_num: 0,
            bulk_parts: vec![],
            written_bytes,
            lease: None,
            min_tasks: MIN_TASKS,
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

    /// Skips the sequences of a replayed write that fails its checks and is not applied. They are
    /// still published with the entry, like those of a write that the memtable refuses.
    pub(crate) fn skip_rejected(&mut self, sequence: SequenceNumber, num_rows: usize) {
        debug_assert_eq!(self.source, WriteSource::WalReplay);
        self.next_sequence = sequence;
        self.advance_sequence(num_rows);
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

    /// Takes the mutations of the WAL entry and returns a function that converts them to columns,
    /// for [Self::finish_conversion]. It can run before the WAL append completes, as it touches no
    /// memtable. Until it returns, the context keeps the notifiers, so the writes can still fail.
    ///
    /// Returns `None` if there is nothing to convert ahead of the append. A region with
    /// `last_non_null` is left to [Self::write_in_sequence_order].
    pub(crate) fn start_conversion(
        &mut self,
    ) -> Option<impl FnOnce() -> Vec<ConvertedPart> + use<>> {
        let mutable = &self.version.memtables.mutable;
        if self.failed
            || self.wal_entry.mutations.is_empty()
            || self.skip_wal()
            || !matches!(self.provider, Provider::ObjectStore(_))
            || self.version.options.merge_mode() == MergeMode::LastNonNull
            || !mutable.partitions().uses_bulk_parts()
        {
            return None;
        }

        let mutable = mutable.clone();
        let metadata = self.version.metadata.clone();
        let mutations = mem::take(&mut self.wal_entry.mutations);
        #[cfg(test)]
        let (region_id, version_control) = (self.region_id, self.version_control.clone());
        Some(move || {
            #[cfg(test)]
            futures::executor::block_on(test_hooks::pause_before_conversion(
                region_id,
                &version_control,
            ));
            let writes = mutations
                .into_iter()
                // Safety: The worker only pushes mutations that have rows.
                .map(|mutation| Write::Mutation(KeyValues::new(&metadata, mutation).unwrap()))
                .collect();
            convert_groups(writes, mutable.partitions())
        })
    }

    /// Takes the result of the function that [Self::start_conversion] returned.
    pub(crate) fn finish_conversion(&mut self, parts: Vec<ConvertedPart>) {
        let num_mutations = parts.iter().map(|part| part.num_mutations).sum::<usize>();
        debug_assert_eq!(self.wal_notifiers.len(), num_mutations);
        self.converted_parts = parts;
        self.converted_notifiers = mem::take(&mut self.wal_notifiers);
    }

    /// Adds the writes of `later`, a context of the same region submitted after this one, so that
    /// they reach the memtable together. Every write keeps its sequences and its waiter. Neither
    /// context may have failed, as a failure covers all writes of a context.
    pub(crate) fn absorb(&mut self, later: RegionWriteCtx) {
        debug_assert!(Arc::ptr_eq(&self.version_control, &later.version_control));
        debug_assert!(!self.failed && !later.failed);
        debug_assert_eq!(
            self.version.metadata.column_metadatas,
            later.version.metadata.column_metadatas
        );

        self.has_skip_wal_writes |= later.has_skip_wal_writes;
        self.max_sequence = self.max_sequence.max(later.max_sequence);
        // A context without a WAL entry still has the entry id it was created with, which is not
        // above that of a WAL entry submitted before or after it.
        self.next_entry_id = self.next_entry_id.max(later.next_entry_id);
        self.wal_entry.mutations.extend(later.wal_entry.mutations);
        self.wal_entry
            .bulk_entries
            .extend(later.wal_entry.bulk_entries);
        self.wal_notifiers.extend(later.wal_notifiers);
        self.converted_parts.extend(later.converted_parts);
        self.converted_notifiers.extend(later.converted_notifiers);
        self.memtable_mutations.extend(later.memtable_mutations);
        self.bulk_parts.extend(later.bulk_parts);
        self.bulk_notifiers.extend(later.bulk_notifiers);
        self.put_num += later.put_num;
        self.delete_num += later.delete_num;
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

    /// Gives the region its share of [MIN_TASKS]: of the `engine_bytes` of writes in flight in the
    /// engine, `region_bytes` are for this region. Without this call it gets all of them.
    pub(crate) fn set_load(&mut self, region_bytes: usize, engine_bytes: usize) {
        let min_tasks = (MIN_TASKS * region_bytes).div_ceil(engine_bytes.max(1));
        self.min_tasks = min_tasks.clamp(1, MIN_TASKS);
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
            || (self.wal_notifiers.is_empty()
                && self.converted_notifiers.is_empty()
                && self.wal_entry.bulk_entries.is_empty())
    }

    /// Sets error and marks all write operations are failed.
    pub(crate) fn set_error(&mut self, err: Arc<Error>) {
        self.fail_waiters(err);

        // Fail the whole write operation.
        self.failed = true;
    }

    /// Sets error for all notifiers. The writes still go to the memtables.
    pub(crate) fn fail_waiters(&mut self, err: Arc<Error>) {
        for notify in self.notifiers_mut() {
            notify.err = Some(err.clone());
        }
    }

    fn notifiers_mut(&mut self) -> impl Iterator<Item = &mut WriteNotify> {
        self.wal_notifiers
            .iter_mut()
            .chain(&mut self.converted_notifiers)
            .chain(self.memtable_mutations.iter_mut().map(|(_, notify)| notify))
            .chain(&mut self.bulk_notifiers)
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

    /// Installs ordinary and bulk writes, publishes their sequence and entry ID, and then answers
    /// the waiters.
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
        if self.needs_sequence_order() {
            self.write_in_sequence_order().await;
        } else {
            self.write_converted();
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
        if self.source == WriteSource::WalReplay {
            // A replay has no waiter to answer.
            let notifiers = self.wal_notifiers.iter().chain(&self.bulk_notifiers);
            for err in notifiers.filter_map(|notify| notify.err.as_ref()) {
                error!(
                    err; "Failed to replay a write to the memtable, region: {}, entry id: {}",
                    self.region_id, self.next_entry_id - 1
                );
            }
        }
        self.publish_sequence_and_entry_id();
        for notify in self.notifiers_mut() {
            notify.notify_result();
        }
    }

    fn is_skip_wal_write(&self, request_skip_wal: bool) -> bool {
        self.source == WriteSource::Request
            && (request_skip_wal
                || self.provider == Provider::Noop
                || self.version.options.skip_wal)
    }

    /// Returns whether the writes must enter the memtables in sequence order.
    ///
    /// A bulk memtable can merge the parts it holds at any time. With `last_non_null`, merging the
    /// writes before and after a missing one gives an older value the later sequence, which hides
    /// the value of the missing write.
    fn needs_sequence_order(&self) -> bool {
        let num_writes =
            self.wal_entry.mutations.len() + self.memtable_mutations.len() + self.bulk_parts.len();
        self.version.options.merge_mode() == MergeMode::LastNonNull && num_writes > 1
    }

    /// Consumes mutations and bulk parts and writes them into mutable memtables in sequence order.
    /// Adjacent mutations can enter them together, see [group_writes].
    async fn write_in_sequence_order(&mut self) {
        #[cfg(test)]
        if !self.bulk_parts.is_empty() {
            test_hooks::pause_before_bulk_install(self.region_id, &self.version_control).await;
        }
        let only_bulk = self.wal_entry.mutations.is_empty() && self.memtable_mutations.is_empty();
        let stage = if only_bulk {
            "write_bulk"
        } else {
            "write_in_sequence_order"
        };
        let _timer = metrics::REGION_WORKER_HANDLE_WRITE_ELAPSED
            .with_label_values(&[stage])
            .start_timer();

        let mutations = take_mutations(
            &self.version.metadata,
            &mut self.wal_entry.mutations,
            &mut self.wal_notifiers,
            &mut self.memtable_mutations,
        )
        .map(|(notify, kvs)| (kvs.mutation.sequence, notify, Write::Mutation(kvs)));
        let bulk_parts = self
            .bulk_parts
            .drain(..)
            .zip(&mut self.bulk_notifiers)
            .map(|(part, notify)| (part.sequence, notify, Write::Bulk(part)));
        let mut writes = mutations.chain(bulk_parts).collect::<Vec<_>>();
        writes.sort_by_key(|(sequence, ..)| *sequence);

        let (notifiers, writes): (Vec<_>, Vec<_>) = writes
            .into_iter()
            .map(|(_, notify, write)| (notify, write))
            .unzip();
        let mutable = self.version.memtables.mutable.clone();
        // Each result has the number of put rows that `push_mutation` has not counted.
        let results = common_runtime::spawn_blocking_global(move || {
            let mut results = Vec::with_capacity(writes.len());
            for group in group_writes(writes, mutable.partitions(), MAX_SHARED_BYTES) {
                match group {
                    Group::Mutations(group, _) => {
                        let written = write_group(mutable.partitions(), group);
                        results.extend(written.map(|result| result.map(|_| 0)));
                    }
                    Group::Bulk(part) => {
                        let num_rows = part.num_rows();
                        let result = mutable.write_bulk(part).map(|_| num_rows);
                        results.push(result.map_err(Arc::new));
                    }
                }
            }
            results
        })
        .await
        .unwrap();
        for (notify, result) in notifiers.into_iter().zip(results) {
            match result {
                Ok(num_rows) => self.put_num += num_rows,
                Err(err) => notify.err = Some(err),
            }
        }
    }

    /// Writes the converted mutations into mutable memtables in request order.
    fn write_converted(&mut self) {
        let partitions = self.version.memtables.mutable.partitions();
        let mut notifiers = self.converted_notifiers.iter_mut();
        for converted in self.converted_parts.drain(..) {
            let result = converted
                .part
                .and_then(|part| partitions.write_converted(part, converted.has_delete))
                .map_err(Arc::new);
            for notify in notifiers.by_ref().take(converted.num_mutations) {
                // The waiter may already have an error, which a successful write must not clear.
                if let Err(err) = &result {
                    notify.err = Some(err.clone());
                }
            }
        }
    }

    /// Consumes mutations and writes them into mutable memtables. The tasks of [split_mutations] run
    /// in parallel, and the mutations of a task can share a part.
    async fn write_mutations(&mut self) {
        debug_assert_eq!(self.wal_notifiers.len(), self.wal_entry.mutations.len());

        if self.failed {
            return;
        }

        let mutable_memtable = self.version.memtables.mutable.clone();

        let (mut notifiers, mutations): (Vec<_>, Vec<_>) = take_mutations(
            &self.version.metadata,
            &mut self.wal_entry.mutations,
            &mut self.wal_notifiers,
            &mut self.memtable_mutations,
        )
        .unzip();

        if mutations.len() == 1 {
            if let Err(err) = mutable_memtable.write(&mutations[0]) {
                notifiers[0].err = Some(Arc::new(err));
            }
        } else {
            let mut notifiers = &mut notifiers[..];
            let mut tasks = FuturesUnordered::new();
            let partitions = mutable_memtable.partitions();
            for mutations in split_mutations(mutations, partitions, self.min_tasks) {
                let (task_notifiers, rest) = notifiers.split_at_mut(mutations.len());
                notifiers = rest;
                let mutable = mutable_memtable.clone();
                // use tokio runtime to schedule tasks.
                let task = common_runtime::spawn_blocking_global(move || {
                    write_groups(mutable.partitions(), mutations)
                });
                tasks.push(async move { (task_notifiers, task.await) });
            }

            while let Some((notifiers, results)) = tasks.next().await {
                for (notify, result) in notifiers.iter_mut().zip(results.unwrap()) {
                    if let Err(err) = result {
                        notify.err = Some(err);
                    }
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

/// Writes adjacent mutations, which can share parts, see [group_writes]. Returns the result of each.
fn write_groups(
    partitions: &TimePartitions,
    mutations: SmallVec<[KeyValues; 1]>,
) -> SmallVec<[Result<(), Arc<Error>>; 1]> {
    if mutations.len() == 1 {
        return write_group(partitions, mutations).collect();
    }
    let writes = mutations.into_iter().map(Write::Mutation);
    let groups = group_writes(writes, partitions, MAX_SHARED_BYTES);
    let write = |group| match group {
        Group::Mutations(group, _) => write_group(partitions, group),
        Group::Bulk(_) => unreachable!("bulk writes are not among the mutations"),
    };
    groups.flat_map(write).collect()
}

/// Writes adjacent mutations to one part if they can be converted together. Yields the result of
/// each.
fn write_group(
    partitions: &TimePartitions,
    group: SmallVec<[KeyValues; 1]>,
) -> impl Iterator<Item = Result<(), Arc<Error>>> {
    if group.len() > 1
        && let Some(result) = partitions.write_shared(&group)
    {
        // Don't write the mutations again after an error. The memtable may already have the part,
        // so its rows would be there twice.
        return Either::Left(iter::repeat_n(result.map_err(Arc::new), group.len()));
    }
    // If the mutations can't be converted together, nothing is written yet. Alone, each of them
    // gets its own result.
    let write_one = |kvs| partitions.write(&kvs).map_err(Arc::new);
    Either::Right(group.into_iter().map(write_one))
}

enum Write {
    Mutation(KeyValues),
    Bulk(BulkPart),
}

/// Adjacent writes that enter the memtables together.
enum Group {
    /// Mutations with their size, or `None` if no other mutation can join them.
    Mutations(SmallVec<[KeyValues; 1]>, Option<GroupSize>),
    Bulk(BulkPart),
}

struct GroupSize {
    /// Start of the time partition that has all rows.
    partition: Timestamp,
    num_rows: usize,
    num_bytes: usize,
}

/// The most encoded bytes of the mutations that share a task or a part, so that long values are not
/// copied into one large part.
const MAX_SHARED_BYTES: usize = 4 << 20;

/// The most rows of the mutations that share a task in [RegionWriteCtx::write_mutations], so that a
/// region with more rows still converts them in parallel.
const MAX_MERGED_ROWS: usize = 256;

/// The target for the conversion tasks of all regions with writes in flight, so that merging the
/// mutations of a few small requests leaves some to convert in parallel. A region keeps at least its
/// share of the target, see [RegionWriteCtx::set_load], unless it has fewer mutations.
const MIN_TASKS: usize = 4;

/// Groups adjacent mutations of one time partition that have fewer than [UNORDERED_PART_THRESHOLD]
/// rows each, until a group has [UNORDERED_COMPACT_THRESHOLD] rows. These are the default row
/// counts with which a memtable buffers small parts and merges them.
fn group_writes(
    writes: impl IntoIterator<Item = Write>,
    partitions: &TimePartitions,
    max_shared_bytes: usize,
) -> impl Iterator<Item = Group> {
    let can_share = partitions.uses_bulk_parts();
    let to_group = move |write| match write {
        Write::Mutation(kvs) => {
            let num_rows = kvs.num_rows();
            let is_small = can_share && num_rows < UNORDERED_PART_THRESHOLD;
            let partition = is_small.then(|| partitions.partition_of(&kvs)).flatten();
            let size = partition.map(|partition| GroupSize {
                partition,
                num_rows,
                num_bytes: kvs.mutation.encoded_len(),
            });
            Group::Mutations(smallvec![kvs], size)
        }
        Write::Bulk(part) => Group::Bulk(part),
    };
    let join = move |mut group: Group, mut next: Group| {
        if let Group::Mutations(mutations, Some(size)) = &mut group
            && let Group::Mutations(next_mutations, Some(next_size)) = &mut next
            && size.partition == next_size.partition
            && size.num_rows < UNORDERED_COMPACT_THRESHOLD
            && size.num_bytes + next_size.num_bytes <= max_shared_bytes
        {
            mutations.append(next_mutations);
            size.num_rows += next_size.num_rows;
            size.num_bytes += next_size.num_bytes;
            Ok(group)
        } else {
            Err((group, next))
        }
    };
    writes.into_iter().map(to_group).coalesce(join)
}

/// Splits mutations among tasks by their size. A task gets one mutation, or adjacent ones that have
/// at most [MAX_MERGED_ROWS] rows and [MAX_SHARED_BYTES] together. At least `min_tasks` tasks remain
/// if there are as many mutations. Which mutations of a task share a part is up to [group_writes].
fn split_mutations(
    mutations: Vec<KeyValues>,
    partitions: &TimePartitions,
    min_tasks: usize,
) -> impl Iterator<Item = SmallVec<[KeyValues; 1]>> {
    let can_join = mutations.len() > min_tasks && partitions.uses_bulk_parts();
    let (mut max_joins, max_rows) = if can_join {
        let num_rows = mutations.iter().map(|kvs| kvs.num_rows()).sum::<usize>();
        // Each join leaves one task less.
        let max_joins = mutations.len() - min_tasks;
        (max_joins, MAX_MERGED_ROWS.min(num_rows / min_tasks))
    } else {
        (0, 0)
    };
    let join = move |(rows, bytes, mut task): (_, _, SmallVec<_>),
                     (next_rows, next_bytes, mut next)| {
        if max_joins > 0 && rows + next_rows <= max_rows && bytes + next_bytes <= MAX_SHARED_BYTES {
            max_joins -= 1;
            task.append(&mut next);
            Ok((rows + next_rows, bytes + next_bytes, task))
        } else {
            Err(((rows, bytes, task), (next_rows, next_bytes, next)))
        }
    };
    let to_task = move |kvs: KeyValues| {
        let num_rows = kvs.num_rows();
        // This runs on the region worker, so don't go through the values of large mutations.
        let is_small = num_rows <= max_rows;
        let num_bytes = is_small.then(|| kvs.mutation.encoded_len());
        (num_rows, num_bytes.unwrap_or_default(), smallvec![kvs])
    };
    let tasks = mutations.into_iter().map(to_task).coalesce(join);
    tasks.map(|(.., task)| task)
}

/// Converts mutations to bulk parts in request order. Adjacent ones can share a part, see
/// [group_writes].
fn convert_groups(mutations: Vec<Write>, partitions: &TimePartitions) -> Vec<ConvertedPart> {
    let mut parts = Vec::with_capacity(mutations.len());
    for group in group_writes(mutations, partitions, MAX_SHARED_BYTES) {
        let Group::Mutations(group, _) = group else {
            unreachable!("bulk writes are not converted ahead of the append");
        };
        let convert = |mutations: &[KeyValues]| ConvertedPart {
            part: partitions.convert_mutations(mutations),
            num_mutations: mutations.len(),
            has_delete: mutations.iter().any(has_delete),
        };
        let shared = convert(&group);
        if shared.part.is_err() && group.len() > 1 {
            // Alone, each of the mutations gets its own result.
            parts.extend(group.chunks(1).map(convert));
        } else {
            parts.push(shared);
        }
    }
    parts
}

/// Test-only hooks to make write ordering races deterministic.
#[cfg(test)]
pub(crate) mod test_hooks {
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicU64, Ordering};

    use store_api::storage::RegionId;
    use tokio::sync::watch;

    use crate::error::{Error, Result};
    use crate::region::version::VersionControlRef;

    /// Asserts that `result` is the error of a write dropped before publication.
    pub(crate) fn assert_interrupted<T: std::fmt::Debug>(result: Result<T>) {
        let error = result.unwrap_err();
        let Error::WriteGroup { source, .. } = &error else {
            panic!("unexpected error: {error:?}");
        };
        assert!(
            matches!(
                source.as_ref(),
                Error::Unexpected { reason, .. }
                    if reason == "the write was interrupted before publication"
            ),
            "unexpected error: {source:?}"
        );
    }

    /// Where a barrier pauses the writes of its target.
    #[derive(Clone, Copy, PartialEq, Eq)]
    enum PausePoint {
        BulkInstall,
        Conversion,
    }

    /// Channels of an armed barrier; dropping the senders (by
    /// disarming) unblocks writes paused on it.
    struct ActiveBarrier {
        id: u64,
        point: PausePoint,
        /// Only writes for this region on this version control (Arc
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
    pub(crate) struct WriteBarrier {
        id: u64,
        reached_rx: watch::Receiver<bool>,
        release_tx: watch::Sender<bool>,
        released: bool,
    }

    impl WriteBarrier {
        pub(crate) async fn wait_until_reached(&mut self) {
            if !*self.reached_rx.borrow() {
                let _ = self.reached_rx.wait_for(|reached| *reached).await;
            }
        }

        pub(crate) fn is_reached(&self) -> bool {
            *self.reached_rx.borrow()
        }

        pub(crate) fn release(&mut self) {
            if self.released {
                return;
            }
            self.released = true;
            // Unlike `send`, this also releases a write that subscribes right after it.
            self.release_tx.send_replace(true);
            disarm_barrier(self.id);
        }
    }

    impl Drop for WriteBarrier {
        fn drop(&mut self) {
            self.release();
        }
    }

    /// Arms a bulk-install barrier for the target and returns the owning
    /// guard; barriers of concurrently running tests stay independent.
    pub(crate) fn arm_bulk_install_barrier(
        target_region_id: RegionId,
        target_version_control: VersionControlRef,
    ) -> WriteBarrier {
        arm_barrier(
            PausePoint::BulkInstall,
            target_region_id,
            target_version_control,
        )
    }

    /// Arms a barrier that conversions ahead of the WAL append reach before
    /// they start.
    pub(crate) fn arm_conversion_barrier(
        target_region_id: RegionId,
        target_version_control: VersionControlRef,
    ) -> WriteBarrier {
        arm_barrier(
            PausePoint::Conversion,
            target_region_id,
            target_version_control,
        )
    }

    fn arm_barrier(
        point: PausePoint,
        target_region_id: RegionId,
        target_version_control: VersionControlRef,
    ) -> WriteBarrier {
        let (reached_tx, reached_rx) = watch::channel(false);
        let (release_tx, _release_rx) = watch::channel(false);
        let id = NEXT_BARRIER_ID.fetch_add(1, Ordering::Relaxed);
        lock_active_barriers().push(ActiveBarrier {
            id,
            point,
            target_region_id,
            target_version_control,
            reached: reached_tx,
            release: release_tx.clone(),
        });
        WriteBarrier {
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
        pause_at(PausePoint::BulkInstall, region_id, version_control).await
    }

    /// Pauses a conversion ahead of the WAL append before it starts until the
    /// barrier is released or disarmed.
    pub(crate) async fn pause_before_conversion(
        region_id: RegionId,
        version_control: &VersionControlRef,
    ) {
        pause_at(PausePoint::Conversion, region_id, version_control).await
    }

    async fn pause_at(point: PausePoint, region_id: RegionId, version_control: &VersionControlRef) {
        let (reached_tx, release_rx) = {
            let active = lock_active_barriers();
            let Some(barrier) = active.iter().find(|barrier| {
                barrier.point == point
                    && barrier.target_region_id == region_id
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

    use api::helper::encode_json_value;
    use api::v1::SemanticType;
    use api::v1::value::ValueData;
    use common_recordbatch::DfRecordBatch;
    use datatypes::arrow::array::{
        ArrayRef, AsArray, Float64Array, Int64Array, StringArray, TimestampMillisecondArray,
        UInt32Array,
    };
    use datatypes::arrow::datatypes::{DataType, Field, Float64Type, Int64Type, Schema};
    use datatypes::extension::json::{Json2ExtensionType, JsonMetadata};
    use datatypes::json::JsonSettings;
    use datatypes::prelude::ConcreteDataType;
    use datatypes::schema::ColumnSchema;
    use datatypes::types::json_type::JsonNativeType;
    use datatypes::vectors::json::array::JsonArray;
    use prost::Message;
    use serde_json::json;
    use store_api::logstore::provider::Provider;
    use store_api::metadata::{ColumnMetadata, RegionMetadataBuilder};
    use tokio::sync::oneshot;

    use super::*;
    use crate::error::UnexpectedSnafu;
    use crate::memtable::bulk::part::BulkPart;
    use crate::memtable::bulk::{BulkMemtable, BulkMemtableBuilder, BulkMemtableConfig};
    use crate::memtable::time_partition::TimePartitions;
    use crate::memtable::time_series::TimeSeriesMemtableBuilder;
    use crate::memtable::{
        MemtableBuilder, MemtableBuilderRef, MemtableId, MemtableRef, RangesOptions,
    };
    use crate::read::flat_dedup::{FlatDedupIterator, FlatLastNonNull};
    use crate::region::options::RegionOptions;
    use crate::region::version::{VersionBuilder, VersionControl};
    use crate::sst::parquet::flat_format::field_column_start;
    use crate::test_util::memtable_util::{
        EmptyMemtable, SingleMemtableBuilder, build_key_values_with_ts_seq_values,
        metadata_for_test,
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
        test_hooks::assert_interrupted(rx.blocking_recv().unwrap());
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
        let error = Arc::new(
            UnexpectedSnafu {
                reason: "wal failed".to_string(),
            }
            .build(),
        );
        ctx.set_error(error.clone());
        drop(ctx);
        check_waiter_error(rx, &error);
    }

    /// Checks that the waiter gets the `expected` error itself.
    fn check_waiter_error(
        rx: oneshot::Receiver<Result<store_api::region_request::AffectedRows>>,
        expected: &Arc<Error>,
    ) {
        let error = rx.blocking_recv().unwrap().unwrap_err();
        let Error::WriteGroup { source, .. } = &error else {
            panic!("unexpected error: {error:?}");
        };
        assert!(
            Arc::ptr_eq(expected, source),
            "unexpected error: {source:?}"
        );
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
        let error = Arc::new(
            UnexpectedSnafu {
                reason: "wal failed".to_string(),
            }
            .build(),
        );
        ctx.set_error(error.clone());
        drop(ctx);
        check_waiter_error(rx, &error);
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

    /// A context and one it absorbs, of which either one skips the WAL, keep the sequences, the
    /// waiters and the WAL's entry id.
    #[tokio::test]
    async fn test_absorb_later_context() {
        for skip_first in [false, true] {
            let mut builder = VersionControlBuilder::new();
            builder.set_memtable_builder(Arc::new(TimeSeriesMemtableBuilder::default()));
            let region_id = builder.region_id();
            let vc = Arc::new(builder.build());
            let (mut ctxs, mut waiters) = (Vec::new(), Vec::new());
            for skip_wal in [skip_first, !skip_first] {
                let provider = Provider::raft_engine_provider(region_id.as_u64());
                let mut ctx =
                    RegionWriteCtx::new(region_id, &vc, provider, None, WriteSource::Request);
                for (op_type, num_rows) in [(OpType::Put, 3), (OpType::Delete, 1)] {
                    let (tx, rx) = oneshot::channel();
                    let rows = Some(sequence_rows(num_rows));
                    let tx = OptionOutputTx::from(tx);
                    ctx.push_mutation(op_type as i32, rows, None, tx, None, skip_wal);
                    waiters.push(rx);
                }
                let (tx, rx) = oneshot::channel();
                let mut part = new_bulk_part();
                part.fill_missing_columns(&ctx.version.metadata).unwrap();
                assert!(ctx.push_bulk(OptionOutputTx::from(tx), part, None, skip_wal));
                waiters.push(rx);
                ctx.reserve_sequences();
                if !skip_wal {
                    ctx.set_next_entry_id(9);
                }
                ctxs.push(ctx);
            }
            let later = ctxs.pop().unwrap();
            let mut ctx = ctxs.pop().unwrap();
            let reason = "lease expired";
            ctx.fail_waiters(Arc::new(UnexpectedSnafu { reason }.build()));
            ctx.absorb(later);

            let sequences = |mutations: &mut dyn Iterator<Item = &Mutation>| {
                mutations.map(|m| m.sequence).collect::<Vec<_>>()
            };
            let logged = sequences(&mut ctx.wal_entry.mutations.iter());
            let skipped = sequences(&mut ctx.memtable_mutations.iter().map(|(m, _)| m));
            let (first, second) = if skip_first {
                (skipped, logged)
            } else {
                (logged, skipped)
            };
            assert_eq!((vec![1, 4], vec![7, 10]), (first, second));
            assert_eq!(5, ctx.bulk_parts[0].sequence);
            assert_eq!(11, ctx.bulk_parts[1].sequence);

            ctx.refresh_version();
            ctx.write_memtables().await;
            assert_eq!((10, 2), (ctx.put_num, ctx.delete_num));
            drop(ctx);
            let current = vc.current();
            assert_eq!(12, current.committed_sequence);
            assert_eq!(8, current.last_entry_id);
            assert_eq!(12, current.version.memtables.num_rows());
            assert!(current.version.memtables.has_skip_wal_writes());
            let results = futures::future::join_all(waiters).await;
            let results: Vec<_> = results.into_iter().map(|r| r.unwrap().ok()).collect();
            assert_eq!(vec![None, None, None, Some(3), Some(1), Some(2)], results);
        }
    }

    /// A context that skips the WAL takes the entry id of a later one that logs only a bulk part.
    #[tokio::test]
    async fn test_absorb_logged_bulk_after_skip_wal() {
        let region = new_last_non_null_region();
        let mut ctx = new_write_ctx(&region);
        let _skipped = push_value(&mut ctx, Via::SkipWal, &[0], None);
        ctx.reserve_sequences();
        let mut later = new_write_ctx(&region);
        let _logged = push_value(&mut later, Via::Bulk, &[0], Some(1.0));
        later.reserve_sequences();
        later.set_next_entry_id(9);

        ctx.absorb(later);
        ctx.refresh_version();
        ctx.write_memtables().await;
        assert_eq!(2, region.committed_sequence());
        assert_eq!(8, region.current().last_entry_id);
    }

    /// A write the memtable refuses fails alone among the writes of absorbed contexts.
    #[tokio::test]
    async fn test_absorbed_writes_fail_alone() {
        let mut builder = VersionControlBuilder::new();
        builder.set_memtable_builder(Arc::new(TimeSeriesMemtableBuilder::default()));
        let region_id = builder.region_id();
        let vc = Arc::new(builder.build());
        let (mut ctxs, mut waiters) = (Vec::new(), Vec::new());
        for refuse_put in [true, false] {
            let provider = Provider::raft_engine_provider(region_id.as_u64());
            let mut ctx = RegionWriteCtx::new(region_id, &vc, provider, None, WriteSource::Request);
            let mut rows = sequence_rows(1);
            if refuse_put {
                // The tag is a string.
                rows.rows[0].values[1] = crate::test_util::ts_ms_value(0);
            }
            let (tx, rx) = oneshot::channel();
            let tx = OptionOutputTx::from(tx);
            ctx.push_mutation(OpType::Put as i32, Some(rows), None, tx, None, false);
            waiters.push(rx);

            let mut part = new_bulk_part();
            if !refuse_put {
                let mut fields = part.batch.schema().fields().to_vec();
                fields.push(Arc::new(Field::new("tag_0", DataType::Int64, true)));
                let tag = Arc::new(Int64Array::from(vec![1, 2])) as ArrayRef;
                let columns = vec![part.batch.column(0).clone(), tag];
                part.batch =
                    DfRecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap();
            } else {
                part.fill_missing_columns(&ctx.version.metadata).unwrap();
            }
            let (tx, rx) = oneshot::channel();
            assert!(ctx.push_bulk(OptionOutputTx::from(tx), part, None, false));
            waiters.push(rx);
            ctx.reserve_sequences();
            ctxs.push(ctx);
        }
        let later = ctxs.pop().unwrap();
        let mut ctx = ctxs.pop().unwrap();
        ctx.absorb(later);
        ctx.write_memtables().await;
        drop(ctx);
        let results = futures::future::join_all(waiters).await;
        let results: Vec<_> = results.into_iter().map(|r| r.unwrap().ok()).collect();
        assert_eq!(vec![None, Some(2), Some(1), None], results);
        assert_eq!(6, vc.committed_sequence());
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
    }

    /// Length of a time partition, in milliseconds.
    const DAY: i64 = 86_400_000;
    const ONE_DAY: Duration = Duration::from_millis(DAY as u64);

    fn new_last_non_null_region() -> VersionControlRef {
        new_last_non_null_region_with(Arc::new(MergingMemtableBuilder))
    }

    fn new_last_non_null_region_with(builder: MemtableBuilderRef) -> VersionControlRef {
        new_region_with(builder, MergeMode::LastNonNull)
    }

    fn new_region_with(builder: MemtableBuilderRef, merge_mode: MergeMode) -> VersionControlRef {
        new_region_of(metadata_for_test(), builder, merge_mode)
    }

    fn new_region_of(
        metadata: RegionMetadataRef,
        builder: MemtableBuilderRef,
        merge_mode: MergeMode,
    ) -> VersionControlRef {
        let mutable = TimePartitions::new(metadata.clone(), builder, 0, Some(ONE_DAY));
        let options = RegionOptions {
            merge_mode: Some(merge_mode),
            ..Default::default()
        };
        let version = VersionBuilder::new(metadata, mutable)
            .options(options)
            .build();
        Arc::new(VersionControl::new(version))
    }

    fn new_write_ctx(region: &VersionControlRef) -> RegionWriteCtx {
        let region_id = region.current().version.metadata.region_id;
        let provider = Provider::raft_engine_provider(region_id.as_u64());
        RegionWriteCtx::new(region_id, region, provider, None, WriteSource::Request)
    }

    fn new_object_wal_ctx(region: &VersionControlRef) -> RegionWriteCtx {
        let region_id = region.current().version.metadata.region_id;
        let provider = Provider::object_store_provider(region_id, "wal".to_string());
        RegionWriteCtx::new(region_id, region, provider, None, WriteSource::Request)
    }

    /// Replaces the string tag `k0` of the last logged mutation, so that it can't be converted.
    fn break_last_mutation(ctx: &mut RegionWriteCtx) {
        let rows = ctx.wal_entry.mutations.last_mut().unwrap().rows.as_mut();
        rows.unwrap().rows[0].values[0] = crate::test_util::ts_ms_value(0);
    }

    fn convert_ahead(ctx: &mut RegionWriteCtx) {
        let parts = ctx.start_conversion().unwrap()();
        ctx.finish_conversion(parts);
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
            let (put, skip_wal) = (OpType::Put as i32, matches!(via, Via::SkipWal));
            ctx.push_mutation(put, kvs.mutation.rows, None, tx, None, skip_wal);
        }
        rx
    }

    /// Returns the rows in the memtables, in the order of the timestamps. Merges the rows of a part
    /// that mutations share, as a scan does.
    fn merged_batches(ctx: &RegionWriteCtx) -> Vec<DfRecordBatch> {
        let mut batches = Vec::new();
        let mut memtables = ctx.version.memtables.list_memtables_with_time_ranges();
        memtables.sort_by_key(|(_, time_range)| time_range.to_inclusive());
        for (memtable, _) in memtables {
            let ranges = memtable.ranges(None, RangesOptions::default()).unwrap();
            assert_eq!(1, ranges.ranges.len());
            let mut rows = ranges.ranges[&0]
                .build_record_batch_iter(None, None)
                .unwrap()
                .peekable();
            let num_columns = rows.peek().unwrap().as_ref().unwrap().num_columns();
            let field_start = field_column_start(&ctx.version.metadata, num_columns);
            // Scans filter deleted rows.
            let strategy = FlatLastNonNull::new(field_start, true);
            batches.extend(FlatDedupIterator::new(rows, strategy).map(|batch| batch.unwrap()));
        }
        batches
    }

    /// Returns the field `v1` of each row of [merged_batches].
    fn merged_values(ctx: &RegionWriteCtx) -> Vec<Option<f64>> {
        let mut values = Vec::new();
        for batch in merged_batches(ctx) {
            let v1 = batch.column_by_name("v1").unwrap();
            values.extend(v1.as_primitive::<Float64Type>());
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

    /// A merge must not combine writes around a missing one of another absorbed context.
    #[tokio::test]
    async fn test_absorbed_last_non_null_writes_keep_sequence_order() {
        for vias in [
            [Via::Wal, Via::Wal, Via::Wal],
            [Via::Wal, Via::Bulk, Via::Wal],
            [Via::Bulk, Via::Wal, Via::Bulk],
            [Via::Bulk, Via::Bulk, Via::Bulk],
        ] {
            let region = new_last_non_null_region();
            let mut round: Option<RegionWriteCtx> = None;
            // The last write leaves the field null.
            for (via, value) in vias.into_iter().zip([Some(1.0), Some(2.0), None]) {
                let mut ctx = new_write_ctx(&region);
                let _waiter = push_value(&mut ctx, via, &[0], value);
                ctx.reserve_sequences();
                match &mut round {
                    Some(round) => round.absorb(ctx),
                    None => round = Some(ctx),
                }
            }
            let mut round = round.unwrap();
            round.write_memtables().await;
            assert_eq!([Some(2.0)], merged_values(&round)[..], "{vias:?}");
            assert_eq!(3, region.committed_sequence());
        }
    }

    /// Parts that mutations share must also enter the memtables in sequence order.
    #[tokio::test]
    async fn test_shared_parts_keep_sequence_order() {
        let many = (0..UNORDERED_PART_THRESHOLD as i64).collect::<Vec<_>>();
        let region = new_last_non_null_region();
        let mut ctx = new_write_ctx(&region);
        let mut waiters = Vec::new();
        for (via, timestamps, value) in [
            // Nothing overwrites the last row of the first part.
            (Via::Wal, &[0, 1024][..], Some(1.0)),
            (Via::Wal, &many[..1000], Some(2.0)),
            (Via::SkipWal, &[0], None),
            // Each of these ends the part before it.
            (Via::Wal, &many, Some(3.0)),
            (Via::Wal, &[DAY], Some(4.0)),
            (Via::Wal, &[0, DAY], Some(5.0)),
            (Via::Bulk, &[0], Some(6.0)),
            // If this part came before the last two writes on this day, it would hide the later one.
            (Via::Wal, &[DAY], None),
            (Via::Wal, &[DAY], None),
        ] {
            waiters.push((
                timestamps.len(),
                push_value(&mut ctx, via, timestamps, value),
            ));
        }
        ctx.write_memtables().await;
        let total_rows = waiters.iter().map(|(num_rows, _)| num_rows).sum::<usize>();
        assert_eq!(total_rows, ctx.put_num);
        let mut expected = vec![Some(3.0); many.len()];
        expected[0] = Some(6.0);
        expected.extend([Some(1.0), Some(5.0)]);
        assert_eq!(expected, merged_values(&ctx));
        drop(ctx);
        for (num_rows, waiter) in waiters {
            assert_eq!(num_rows, waiter.await.unwrap().unwrap());
        }
    }

    /// A delete between two puts of a shared part must hide the value of the first one, and
    /// the memtable must not report `put_only`.
    #[tokio::test]
    async fn test_delete_in_shared_part() {
        let mut ctx = new_write_ctx(&new_last_non_null_region());
        let waiters = [Some(1.0), None, None].map(|v| push_value(&mut ctx, Via::Wal, &[0], v));
        ctx.wal_entry.mutations[1].op_type = OpType::Delete as i32;
        ctx.write_memtables().await;
        assert_eq!([None], merged_values(&ctx)[..]);
        for (memtable, _) in ctx.version.memtables.list_memtables_with_time_ranges() {
            let ranges = memtable.ranges(None, RangesOptions::default()).unwrap();
            assert!(ranges.ranges.values().all(|range| !range.stats().put_only));
        }
        drop(ctx);
        for waiter in waiters {
            assert_eq!(1, waiter.await.unwrap().unwrap());
        }
    }

    #[test]
    fn test_different_columns_in_shared_part() {
        let ctx = new_write_ctx(&new_last_non_null_region());
        let metadata = &ctx.version.metadata;
        // The first write has no `v1`, and the second one has no `v0`.
        let mutations = [("v1", 0), ("v0", 1)].map(|(missing, sequence)| {
            let (ts, value) = (iter::once(7), iter::once(Some(1.0)));
            let kvs =
                build_key_values_with_ts_seq_values(metadata, "a".into(), 0, ts, value, sequence);
            let mut mutation = kvs.mutation;
            let rows = mutation.rows.as_mut().unwrap();
            let mut names = rows.schema.iter().map(|column| &column.column_name);
            let index = names.position(|name| name == missing).unwrap();
            rows.schema.remove(index);
            rows.rows[0].values.remove(index);
            KeyValues::new(metadata, mutation).unwrap()
        });
        let partitions = ctx.version.memtables.mutable.partitions();
        partitions.write_shared(&mutations).unwrap().unwrap();
        let [batch] = &merged_batches(&ctx)[..] else {
            panic!("expected one batch");
        };
        let [v0, v1] = ["v0", "v1"].map(|name| batch.column_by_name(name).unwrap());
        assert_eq!(&Int64Array::from(vec![7]), v0.as_primitive::<Int64Type>());
        assert_eq!(
            &Float64Array::from(vec![1.0]),
            v1.as_primitive::<Float64Type>()
        );
    }

    fn mutation(timestamps: impl ExactSizeIterator<Item = i64>) -> KeyValues {
        let values = iter::repeat_n(None, timestamps.len());
        let metadata = metadata_for_test();
        build_key_values_with_ts_seq_values(&metadata, "a".into(), 0, timestamps, values, 0)
    }

    fn timestamps(num_rows: usize) -> impl ExactSizeIterator<Item = i64> {
        (0..num_rows).map(|i| i as i64)
    }

    /// Returns the number of mutations in each group, or 0 for a bulk part.
    fn group_sizes(
        writes: impl IntoIterator<Item = Write>,
        partitions: &TimePartitions,
        max_shared_bytes: usize,
    ) -> Vec<usize> {
        let groups = group_writes(writes, partitions, max_shared_bytes);
        let sizes = groups.map(|group| match group {
            Group::Mutations(group, _) => group.len(),
            Group::Bulk(_) => 0,
        });
        sizes.collect()
    }

    fn new_partitions(metadata: RegionMetadataRef) -> TimePartitions {
        TimePartitions::new(metadata, Arc::new(MergingMemtableBuilder), 0, Some(ONE_DAY))
    }

    #[test]
    fn test_group_writes_by_rows() {
        let partitions = new_partitions(metadata_for_test());
        for (rows, expected) in [
            (&[10; 5][..], &[5][..]),
            // A group takes no more mutations once it has 4096 rows.
            (&[1000; 11], &[5, 5, 1]),
            (&[1023, 1023, 1023, 1023, 4, 1], &[5, 1]),
            // Large mutations and bulk parts, which 0 stands for, stay alone.
            (&[1, 1, 1024, 1, 4096, 0, 1, 1], &[2, 1, 1, 1, 0, 2]),
        ] {
            let writes = rows.iter().map(|num_rows| match num_rows {
                0 => Write::Bulk(new_bulk_part()),
                _ => Write::Mutation(mutation(timestamps(*num_rows))),
            });
            assert_eq!(expected, group_sizes(writes, &partitions, usize::MAX));
        }
    }

    #[test]
    fn test_group_writes_by_time_partition() {
        let partitions = new_partitions(metadata_for_test());
        let writes = [
            &[0, 1][..],
            &[DAY - 1],
            &[DAY],
            &[DAY, DAY + 1],
            // Rows of two partitions.
            &[DAY, 0],
            &[0],
            &[-1],
        ]
        .map(|timestamps| Write::Mutation(mutation(timestamps.iter().copied())));
        let sizes = group_sizes(writes, &partitions, usize::MAX);
        assert_eq!(vec![2, 2, 1, 1, 1], sizes);
    }

    #[test]
    fn test_group_writes_by_bytes() {
        let partitions = new_partitions(metadata_for_test());
        let mutations = || [3, 9, 4].map(|num_rows| mutation(timestamps(num_rows)));
        let [first, second, third] = mutations().map(|kvs| kvs.mutation.encoded_len());
        let sizes = |limit| group_sizes(mutations().map(Write::Mutation), &partitions, limit);
        assert_eq!(vec![3], sizes(first + second + third));
        assert_eq!(vec![2, 1], sizes(first + second + third - 1));
        assert_eq!(vec![2, 1], sizes(first + second));
        assert_eq!(vec![1, 1, 1], sizes(first + second - 1));
    }

    #[test]
    fn test_split_mutations_by_bytes() {
        let metadata = metadata_for_test();
        let partitions = new_partitions(metadata.clone());
        for (lens, expected) in [
            ([1; 4], 1),
            ([MAX_SHARED_BYTES / 3; 4], 2),
            ([MAX_SHARED_BYTES / 2; 4], 4),
            // A mutation above the limit stays alone, and the small ones next to it share a task.
            ([MAX_SHARED_BYTES, 1, 1, MAX_SHARED_BYTES], 3),
        ] {
            let mutations = lens.map(|len| {
                let (ts, values) = (iter::once(0), iter::once(None));
                build_key_values_with_ts_seq_values(&metadata, "a".repeat(len), 0, ts, values, 0)
            });
            let tasks = split_mutations(mutations.into(), &partitions, 1);
            assert_eq!(expected, tasks.count(), "{lens:?}");
        }
    }

    #[test]
    fn test_mutations_without_bulk_parts_share_nothing() {
        let builder = Arc::new(TimeSeriesMemtableBuilder::default());
        let partitions = TimePartitions::new(metadata_for_test(), builder, 0, None);
        let mutations = || [0, 1].map(|ts| mutation([ts].into_iter()));
        let writes = mutations().map(Write::Mutation);
        assert_eq!(vec![1, 1], group_sizes(writes, &partitions, usize::MAX));
        // They are also written in parallel.
        assert_eq!(
            2,
            split_mutations(mutations().into(), &partitions, 1).count()
        );
    }

    /// Every mutation gets the error of the part it shares, and the writes after it are unaffected.
    #[tokio::test]
    async fn test_failed_write_of_shared_part() {
        let memtable = Arc::new(EmptyMemtable::new(0).fail_first_bulk_write());
        let region =
            new_last_non_null_region_with(Arc::new(SingleMemtableBuilder(memtable.clone())));
        let mut ctx = new_write_ctx(&region);
        let waiters = [Via::Wal, Via::Wal, Via::Bulk, Via::Wal]
            .map(|via| push_value(&mut ctx, via, &[0], Some(1.0)));
        ctx.write_memtables().await;
        // The first two mutations share the part with sequence 2.
        assert_eq!(vec![2, 3, 4], memtable.bulk_writes());
        drop(ctx);
        let [first, second, third, fourth] = waiters;
        for failed in [first, second] {
            let error = format!("{:?}", failed.await.unwrap().unwrap_err());
            assert!(error.contains("injected bulk write failure"), "{error}");
        }
        for written in [third, fourth] {
            assert_eq!(1, written.await.unwrap().unwrap());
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
            (Via::Wal, &[3], 5.0),
            (Via::Bulk, &[0, 2], 6.0),
        ]
        .map(|(via, ts, value)| push_value(&mut ctx, via, ts, Some(value)));
        // The fourth write fails, as `k0` is a string. It is in a group with the writes next to it.
        let rows = ctx.wal_entry.mutations[2].rows.as_mut().unwrap();
        rows.rows[0].values[0] = crate::test_util::ts_ms_value(0);

        ctx.write_memtables().await;
        assert_eq!(
            [Some(6.0), Some(3.0), Some(6.0), Some(5.0)],
            merged_values(&ctx)[..]
        );
        // Mutations are counted when they enter the context, also the failed one.
        assert_eq!(6, ctx.put_num);
        drop(ctx);
        let mut written = Vec::new();
        for waiter in waiters {
            written.push(waiter.await.unwrap().ok());
        }
        assert_eq!(
            [Some(1), None, Some(1), None, Some(1), Some(2)],
            written[..]
        );
    }

    #[test]
    fn test_only_last_non_null_batches_need_sequence_order() {
        for via in [Via::Wal, Via::SkipWal, Via::Bulk] {
            let mut ctx = new_write_ctx(&new_last_non_null_region());
            let _first = push_value(&mut ctx, via, &[0], None);
            assert!(!ctx.needs_sequence_order(), "{via:?}");
            let _second = push_value(&mut ctx, via, &[0], None);
            assert!(ctx.needs_sequence_order(), "{via:?}");
            Arc::make_mut(&mut ctx.version).options.merge_mode = Some(MergeMode::LastRow);
            assert!(!ctx.needs_sequence_order(), "{via:?}");
        }
    }

    #[test]
    fn test_only_ordinary_object_wal_writes_convert_ahead() {
        let bulk = || Arc::new(BulkMemtableBuilder::default());
        let region = new_region_with(bulk(), MergeMode::LastRow);
        let converts = |mut ctx: RegionWriteCtx, via| {
            let _waiter = push_value(&mut ctx, via, &[0], Some(1.0));
            ctx.start_conversion().is_some()
        };
        assert!(converts(new_object_wal_ctx(&region), Via::Wal));
        assert!(!converts(new_object_wal_ctx(&region), Via::SkipWal));
        assert!(!converts(new_object_wal_ctx(&region), Via::Bulk));
        assert!(!converts(new_write_ctx(&region), Via::Wal));
        let region = new_region_with(bulk(), MergeMode::LastNonNull);
        assert!(!converts(new_object_wal_ctx(&region), Via::Wal));
        let builder = Arc::new(TimeSeriesMemtableBuilder::default());
        let region = new_region_with(builder, MergeMode::LastRow);
        assert!(!converts(new_object_wal_ctx(&region), Via::Wal));
    }

    #[tokio::test]
    async fn test_converted_writes_enter_the_memtable_in_request_order() {
        let memtable = Arc::new(EmptyMemtable::new(0).fail_first_bulk_write());
        let builder = Arc::new(SingleMemtableBuilder(memtable.clone()));
        let region = new_region_with(builder, MergeMode::LastRow);
        let mut round: Option<RegionWriteCtx> = None;
        let mut waiters = Vec::new();
        for _ in 0..2 {
            let mut ctx = new_object_wal_ctx(&region);
            // The rows of a shared part would span two days.
            for ts in [0, DAY, 0] {
                waiters.push(push_value(&mut ctx, Via::Wal, &[ts], Some(1.0)));
            }
            ctx.reserve_sequences();
            convert_ahead(&mut ctx);
            match &mut round {
                Some(round) => round.absorb(ctx),
                None => round = Some(ctx),
            }
        }
        assert!(memtable.bulk_writes().is_empty());

        round.unwrap().write_memtables().await;
        assert_eq!(vec![1, 2, 3, 4, 5, 6], memtable.bulk_writes());
        // The memtable refuses the first part only.
        for (i, waiter) in waiters.into_iter().enumerate() {
            assert_eq!(i != 0, waiter.await.unwrap().is_ok(), "write {i}");
        }
        // The parts are written on the thread that runs the round.
        let current = std::thread::current().id();
        assert_eq!(vec![current; 6], memtable.bulk_write_threads());
    }

    /// Contexts that were converted ahead and others share a round. Each write gets its own result.
    #[tokio::test]
    async fn test_converted_writes_keep_their_own_results() {
        let builder = Arc::new(BulkMemtableBuilder::default());
        let region = new_region_with(builder, MergeMode::LastRow);
        let mut round: Option<RegionWriteCtx> = None;
        let (mut waiters, mut ts) = (Vec::new(), 0);
        for (entry_id, is_converted) in [(1, true), (2, false), (3, true)] {
            let mut ctx = new_object_wal_ctx(&region);
            for (via, is_broken) in [
                (Via::Wal, false),
                (Via::Wal, true),
                (Via::SkipWal, false),
                (Via::Wal, false),
                (Via::Bulk, false),
            ] {
                ts += 1;
                waiters.push((is_broken, push_value(&mut ctx, via, &[ts], Some(1.0))));
                if is_broken {
                    break_last_mutation(&mut ctx);
                }
            }
            // No time partition can hold the timestamp.
            let waiter = push_value(&mut ctx, Via::Wal, &[i64::MAX], Some(1.0));
            waiters.push((true, waiter));
            ctx.reserve_sequences();
            if is_converted {
                convert_ahead(&mut ctx);
            }
            assert!(!ctx.skip_wal());
            ctx.set_next_entry_id(entry_id + 1);
            match &mut round {
                Some(round) => round.absorb(ctx),
                None => round = Some(ctx),
            }
        }
        let mut round = round.unwrap();
        round.refresh_version();
        assert!(region.current().version.memtables.is_empty());
        round.write_memtables().await;
        assert_eq!(18, round.put_num);
        drop(round);

        for (i, (fails, waiter)) in waiters.into_iter().enumerate() {
            let result = waiter.await.unwrap();
            assert_eq!(fails, result.is_err(), "write {i}: {result:?}");
        }
        let current = region.current();
        assert_eq!(12, current.version.memtables.num_rows());
        assert_eq!((18, 3), (current.committed_sequence, current.last_entry_id));
    }

    /// Small writes next to each other convert into one part, which gives each of them its result.
    #[tokio::test]
    async fn test_small_writes_converted_together() {
        let many = (0..UNORDERED_PART_THRESHOLD as i64).collect::<Vec<_>>();
        let memtable = Arc::new(EmptyMemtable::new(0).fail_first_bulk_write());
        let builder = Arc::new(SingleMemtableBuilder(memtable.clone()));
        let mut ctx = new_object_wal_ctx(&new_region_with(builder, MergeMode::LastRow));
        let waiters = [&[0][..], &[1], &[DAY], &[DAY, DAY + 1], &many, &[0], &[0]]
            .map(|ts| (ts.len(), push_value(&mut ctx, Via::Wal, ts, Some(1.0))));
        convert_ahead(&mut ctx);
        ctx.write_memtables().await;
        // A part has the largest sequence of its rows.
        assert_eq!(vec![2, 5, 1029, 1031], memtable.bulk_writes());
        drop(ctx);
        for (i, (num_rows, waiter)) in waiters.into_iter().enumerate() {
            // The memtable refuses the first part, which the first two writes share.
            let written = waiter.await.unwrap().ok();
            assert_eq!((i > 1).then_some(num_rows), written, "write {i}");
        }
    }

    /// A write that can't be converted, or whose timestamp no time partition holds, fails alone,
    /// wherever it is among small writes and whether or not they are converted ahead.
    #[tokio::test]
    async fn test_failed_small_write_leaves_the_others() {
        for (failed, is_ahead) in (0..4).cartesian_product([true, false]) {
            for is_broken in [true, false] {
                let builder = Arc::new(BulkMemtableBuilder::default());
                let region = new_region_with(builder, MergeMode::LastRow);
                let mut ctx = new_object_wal_ctx(&region);
                ctx.set_load(1, MIN_TASKS);
                let mut waiters = vec![push_value(&mut ctx, Via::Wal, &[0], Some(1.0))];
                for i in 0..4 {
                    // No time partition can hold the largest timestamp.
                    let is_max = i == failed && !is_broken;
                    let ts = i64::MAX - i64::from(!is_max) * (i + 1);
                    waiters.push(push_value(&mut ctx, Via::Wal, &[ts], Some(1.0)));
                    if i == failed && is_broken {
                        break_last_mutation(&mut ctx);
                    }
                }
                if is_ahead {
                    convert_ahead(&mut ctx);
                }
                ctx.write_memtables().await;
                drop(ctx);
                assert_eq!(4, region.current().version.memtables.num_rows());
                assert_eq!(5, region.committed_sequence());
                for (i, waiter) in waiters.into_iter().enumerate() {
                    let result = waiter.await.unwrap();
                    assert_eq!(i as i64 != failed + 1, result.is_ok(), "{i}: {result:?}");
                }
            }
        }
    }

    /// Small writes that are not converted ahead also share parts, and are not written again after
    /// the memtable refused their part.
    #[tokio::test]
    async fn test_small_writes_share_parts() {
        let memtable = Arc::new(EmptyMemtable::new(0).fail_first_bulk_write());
        let builder = Arc::new(SingleMemtableBuilder(memtable.clone()));
        let mut ctx = new_write_ctx(&new_region_with(builder, MergeMode::LastRow));
        let waiters = [0; 8].map(|ts| push_value(&mut ctx, Via::Wal, &[ts], Some(1.0)));
        ctx.write_memtables().await;
        drop(ctx);
        // The parts of two writes enter the memtable in any order, and it refuses the first one.
        let mut parts = memtable.bulk_writes();
        let refused = parts[0];
        parts.sort_unstable();
        assert_eq!(vec![2, 4, 6, 8], parts);
        for (i, waiter) in waiters.into_iter().enumerate() {
            let result = waiter.await.unwrap();
            if refused.div_ceil(2) == i as u64 / 2 + 1 {
                let error = format!("{:?}", result.unwrap_err());
                assert!(error.contains("injected bulk write failure"), "{error}");
            } else {
                assert_eq!(1, result.unwrap(), "write {i}");
            }
        }
    }

    /// JSON2 values that share a part read back as written, also if the same path has another type
    /// in each write.
    #[tokio::test]
    async fn test_json2_writes_share_parts() {
        let metadata = metadata_for_test();
        let mut builder = RegionMetadataBuilder::from_existing((*metadata).clone());
        let json = ConcreteDataType::json2(JsonNativeType::object());
        let mut column_schema = ColumnSchema::new("j", json, true);
        let settings = Arc::new(JsonMetadata::new(JsonSettings::new_v2()));
        column_schema.with_extension_type(&Json2ExtensionType::new(settings));
        builder.push_column_metadata(ColumnMetadata {
            column_schema,
            semantic_type: SemanticType::Field,
            column_id: 100,
        });
        let metadata = Arc::new(builder.build().unwrap());
        let docs = [
            json!({"a": 1, "b": "x", "c": {"d": [1, 2]}}),
            json!({"a": "s", "b": null, "c": {}}),
            json!({"a": {"x": 1.5}, "e": [{"x": 1}, {"x": 2}]}),
            json!({"b": "y"}),
        ];
        for (merge_mode, is_ahead) in [
            (MergeMode::LastRow, false),
            (MergeMode::LastRow, true),
            (MergeMode::LastNonNull, false),
        ] {
            let builder = Arc::new(BulkMemtableBuilder::default());
            let region = new_region_of(metadata.clone(), builder, merge_mode);
            let mut ctx = new_object_wal_ctx(&region);
            ctx.set_load(1, 8);
            let mut waiters = Vec::new();
            for (ts, doc) in docs.iter().enumerate() {
                waiters.push(push_value(&mut ctx, Via::Wal, &[ts as i64], Some(1.0)));
                let rows = ctx.wal_entry.mutations.last_mut().unwrap().rows.as_mut();
                let value = ValueData::JsonValue(encode_json_value(doc.clone().into()));
                rows.unwrap().rows[0].values.push(api::v1::Value {
                    value_data: Some(value),
                });
            }

            if is_ahead {
                convert_ahead(&mut ctx);
            }
            ctx.write_memtables().await;

            let memtables = ctx.version.memtables.list_memtables_with_time_ranges();
            let options = RangesOptions::default().with_keys_only(true);
            // There is one range for each part.
            let parts = memtables[0].0.ranges(None, options).unwrap();
            assert_eq!((1, 1), (memtables.len(), parts.ranges.len()));
            let mut read = Vec::new();
            for batch in merged_batches(&ctx) {
                let (i, field) = batch.schema_ref().column_with_name("j").unwrap();
                let array = JsonArray::from(batch.column(i));
                let array = array.project_to_v2(field, &DataType::Binary).unwrap();
                let array = JsonArray::from(&array);
                read.extend((0..batch.num_rows()).map(|i| array.try_get_value(i).unwrap()));
            }
            assert_eq!(docs, read[..], "{merge_mode:?}, ahead: {is_ahead}");
            drop(ctx);
            for waiter in waiters {
                assert_eq!(1, waiter.await.unwrap().unwrap());
            }
        }
    }

    /// A region with most of the load converts a few small writes in parallel, and one with little
    /// of it merges them.
    #[tokio::test]
    async fn test_small_writes_share_parts_by_load() {
        for (region_bytes, engine_bytes, rows, expected) in [
            (1, 1, &[50; 4][..], 4),
            (1, 1, &[50; 7], 7),
            (1, 1, &[50; 8], 4),
            (1, 1, &[31; 32], 4),
            // More rows than the fewest tasks can take.
            (1, 1, &[31; 80], 10),
            (1, 1, &[250; 32], 32),
            // One write has most of the rows.
            (1, 1, &[15, 15, 15, 135], 4),
            (1, 1, &[15, 15, 15, 15, 180], 4),
            (1, 1, &[180, 1, 1, 1, 1, 1, 1, 1], 4),
            // The load is even among 2 or 8 regions.
            (1, 2, &[50; 4], 2),
            (1, 8, &[50; 4], 1),
            (1, 8, &[250; 32], 32),
            // 128 rows can join 128 others, but not 129.
            (1, 8, &[128, 128, 129, 128], 3),
            // The other regions have little load.
            (90, 97, &[50; 4], 4),
            (90, 97, &[15, 15, 15, 135], 4),
            (90, 97, &[15, 15, 15, 15, 180], 4),
            (1, 97, &[50; 4], 1),
        ] {
            let memtable = Arc::new(EmptyMemtable::new(0).fail_first_bulk_write());
            let builder = Arc::new(SingleMemtableBuilder(memtable.clone()));
            let mut ctx = new_write_ctx(&new_region_with(builder, MergeMode::LastRow));
            ctx.set_load(region_bytes, engine_bytes);
            for num_rows in rows {
                let timestamps = (0..*num_rows).collect::<Vec<_>>();
                drop(push_value(&mut ctx, Via::Wal, &timestamps, Some(1.0)));
            }
            ctx.write_memtables().await;
            let num_parts = memtable.bulk_writes().len();
            assert_eq!(
                expected, num_parts,
                "{rows:?}, load {region_bytes}/{engine_bytes}"
            );
        }
    }

    /// Rows far apart must not create the time partitions between them.
    #[tokio::test]
    async fn test_small_writes_create_no_empty_memtable() {
        let builder = Arc::new(BulkMemtableBuilder::default());
        let region = new_region_with(builder, MergeMode::LastRow);
        let mut ctx = new_object_wal_ctx(&region);
        let mut waiters = Vec::new();
        // More rows than days between the first and the last one.
        for ts in [0, 1, 2, 3, 4, 5, 6, 5 * DAY] {
            waiters.push(push_value(&mut ctx, Via::Wal, &[ts], Some(1.0)));
        }
        convert_ahead(&mut ctx);
        ctx.write_memtables().await;
        drop(ctx);
        let memtables = region.current().version.memtables.list_memtables();
        let num_rows = memtables.iter().map(|memtable| memtable.stats().num_rows);
        assert_eq!(vec![7, 1], num_rows.collect::<Vec<_>>());
        for waiter in waiters {
            assert_eq!(1, waiter.await.unwrap().unwrap());
        }
    }
}
