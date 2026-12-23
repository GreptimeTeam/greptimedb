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

//! Process-wide memory and encode-worker admission for logical table exports.
//!
//! Bytes move through three pools in one direction:
//!
//! - The batch pool holds scan batches until they are encoded or spilled. An export
//!   waits for others in [`ExportMemory::admit_batch`] only once it has released
//!   every batch that it holds itself.
//! - The encode pool holds the working memory of encoders and their output until it
//!   is written. Only [`ExportMemory::reserve_encode`] waits for it.
//! - The output pool reserves the most that each open file may retain, so writing a
//!   row group never fails for lack of it. An export waits for its first file in
//!   [`ExportMemory::reserve_export`] before it holds anything else, and opens more
//!   files only if [`ExportMemory::try_reserve_output`] succeeds. The statistics and
//!   page indexes of written row groups are not charged. They need a few KiB for each
//!   column of a row group, whatever its values are. A file that retains less from some
//!   point on, such as a local one that has outgrown its pack, gives back the
//!   difference. Only the reservation that an export has waited for keeps its size, so
//!   that the export can always open another file once that file is closed.
//!
//! Output files and spill files also need file descriptors, whose number is limited. An
//! export waits only for those of its first output file and its first spill file, at once
//! and before anything else. It takes more only if another export could still start, and
//! otherwise appends to the spill files that it already has.
//!
//! The pack that the exports of a request share stays open between them, so it has a
//! limit of its own. A request waits for it in [`ExportMemory::reserve_pack`] before it
//! starts any export, and exports never wait for that limit. The packs of waiting
//! requests thus never take the descriptors that exports need to start.
//!
//! An export reserves encode memory for the row groups of a file in order. A row
//! group that waits in its file for an earlier one thus never waits for memory, and
//! the encode pool always drains.
//!
//! Rows are encoded by a limited number of workers, for row groups and for spill files,
//! and spilled rows are read back by the workers that encode them. Tasks wait for a
//! worker last, and whoever has one waits for nothing but file I/O, so workers always
//! become free again.
//!
//! An export coordinator must not wait for memory while it holds a
//! [`CompletedRowGroup`], and must keep consuming
//! [`RowGroupEncoderPool::next_completed`] while it waits.

use std::collections::BTreeMap;
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use arrow::array::{AsArray, UInt32Array};
use arrow::compute::take_record_batch;
use arrow::datatypes::{FieldRef, Schema, SchemaRef};
use arrow::record_batch::RecordBatch;
use arrow_select::dictionary::garbage_collect_any_dictionary;
use common_datasource::packed_writer::MAX_RETAINED_BYTES;
use common_datasource::parquet_row_group::{EncodedRowGroup, RowGroupEncoder, RowGroupFile};
use datafusion_common::utils::memory::get_record_batch_memory_size;
use futures::stream::FuturesUnordered;
use futures::{FutureExt, StreamExt};
use snafu::{OptionExt, ResultExt, ensure};
use table::metadata::TableId;
use tokio::sync::{Mutex, Notify, OwnedSemaphorePermit, Semaphore};
use tokio::task::JoinHandle;
use tokio_util::sync::{CancellationToken, DropGuard};

use crate::error::{self, Result};
use crate::statement::export_logical_tables::spill::{SpillBucket, SpillExtent};
use crate::statement::export_logical_tables::{check_cancelled, convert_rows, map_writer_error};

/// Capacities of an [`ExportMemory`].
#[derive(Clone, Copy, Debug)]
pub(crate) struct ExportMemoryLimits {
    /// Scan batches that are not encoded yet.
    pub(crate) batch_bytes: usize,
    /// Working memory and unwritten output of encoders.
    pub(crate) encode_bytes: usize,
    /// Encoded bytes retained by open files. At least one file always fits.
    pub(crate) output_bytes: usize,
    pub(crate) encode_workers: usize,
    /// File descriptors of output and spill files. At least one export always fits.
    pub(crate) export_files: usize,
    /// File descriptors of packs, one for each request. They are not part of
    /// `export_files`. At least one pack always fits.
    pub(crate) pack_files: usize,
}

impl Default for ExportMemoryLimits {
    /// Uses an eighth of the host memory, but at least 512 MiB and at most 2 GiB.
    fn default() -> Self {
        Self::for_host(
            common_stat::get_total_memory_bytes().max(0) as usize,
            common_stat::get_total_cpu_cores(),
        )
    }
}

impl ExportMemoryLimits {
    /// More output memory lets more tables stream to open files instead of spilling:
    /// 128 MiB holds 5 files of up to 24 MiB, and 512 MiB holds 21. A local file needs
    /// 512 KiB, or 8 MiB while it fits in a pack.
    fn for_host(memory_bytes: usize, cores: usize) -> Self {
        let share = (memory_bytes / 32).clamp(128 * 1024 * 1024, 512 * 1024 * 1024);
        Self {
            batch_bytes: share,
            encode_bytes: 2 * share,
            output_bytes: share,
            encode_workers: cores.max(1),
            // Processes often start with a limit of 1024 file descriptors, of which
            // exports use up to 256.
            export_files: 192,
            pack_files: 64,
        }
    }
}

/// One descriptor keeps a spill file open, and the other one is for a writer or a reader.
const SPILL_FILE_FDS: u32 = 2;
/// Descriptors of the first output file and the first spill file of an export.
pub(crate) const EXPORT_FDS: u32 = 1 + SPILL_FILE_FDS;

/// Admission ledger shared by all exports of a process.
pub(crate) struct ExportMemory {
    batches: Arc<ByteBudget>,
    encode: Arc<ByteBudget>,
    output: Arc<ByteBudget>,
    workers: Arc<Semaphore>,
    encode_workers: usize,
    export_files: Arc<Semaphore>,
    pack_files: Arc<Semaphore>,
}

impl ExportMemory {
    pub(crate) fn new(limits: ExportMemoryLimits) -> Arc<Self> {
        Arc::new(Self {
            batches: ByteBudget::new(limits.batch_bytes),
            encode: ByteBudget::new(limits.encode_bytes),
            output: ByteBudget::new(limits.output_bytes.max(MAX_RETAINED_BYTES)),
            workers: Arc::new(Semaphore::new(limits.encode_workers)),
            encode_workers: limits.encode_workers,
            export_files: Arc::new(Semaphore::new(limits.export_files.max(EXPORT_FDS as usize))),
            pack_files: Arc::new(Semaphore::new(limits.pack_files.max(1))),
        })
    }

    pub(crate) fn encode_workers(&self) -> usize {
        self.encode_workers
    }

    pub(crate) fn batch_capacity(&self) -> usize {
        self.batches.capacity
    }

    pub(crate) fn encode_capacity(&self) -> usize {
        self.encode.capacity
    }

    /// Charges a scan batch of [`batch_memory_size`] `bytes`, waiting for capacity.
    pub(crate) async fn admit_batch(
        &self,
        bytes: usize,
        token: &CancellationToken,
    ) -> Result<SharedBatchPermit> {
        let charge = self.batches.acquire(bytes, token).await?;
        Ok(SharedBatchPermit {
            charge: Arc::new(charge),
        })
    }

    /// Selects one table's rows from a scan batch, or from a projection of it,
    /// that is charged by `parent`.
    ///
    /// Rows that use less than half of the batch are copied and charged on their own,
    /// so a small table does not pin the whole batch. Otherwise the rows share the
    /// memory and the charge of the batch. Rows that cannot be charged right away also
    /// share the batch: waiting here while holding `parent` could deadlock.
    pub(crate) fn slice_or_compact(
        &self,
        batch: &RecordBatch,
        rows: Range<usize>,
        parent: &SharedBatchPermit,
        token: &CancellationToken,
    ) -> Result<ChargedBatch> {
        check_cancelled(token)?;
        let slice = batch.slice(rows.start, rows.len());
        let used = slice.columns().iter().try_fold(0usize, |sum, array| {
            let size = array
                .to_data()
                .get_slice_memory_size()
                .context(error::ComputeArrowSnafu)?;
            Ok::<_, error::Error>(sum.saturating_add(size))
        })?;
        // Columns decoded from one message share its memory, so few of them may
        // retain a batch of which they use all rows.
        if (rows.len() * 2 < batch.num_rows() || used.saturating_mul(2) < parent.bytes())
            && let Some(compacted) = self.try_compact(&slice, used)?
        {
            return Ok(compacted);
        }
        let share = parent.bytes() as u128 * rows.len() as u128 / batch.num_rows().max(1) as u128;
        let header_bytes = batch_header_size(&slice);
        let header = self.batches.charge_immediately(header_bytes);
        Ok(ChargedBatch {
            batch: slice,
            bytes: (share as usize).saturating_add(header_bytes),
            _permit: parent.clone(),
            _header: Some(header),
        })
    }

    /// Copies `slice` out of its backing memory, or returns `None` if the budget
    /// has no room for the copy.
    fn try_compact(&self, slice: &RecordBatch, estimated: usize) -> Result<Option<ChargedBatch>> {
        let mut charge = ByteCharge::empty(&self.batches);
        if !charge.try_resize(estimated) {
            return Ok(None);
        }
        let batch = compact(slice)?;
        if !charge.try_resize(batch_memory_size(&batch)) {
            return Ok(None);
        }
        let permit = SharedBatchPermit {
            charge: Arc::new(charge),
        };
        Ok(Some(ChargedBatch::new(batch, permit)))
    }

    /// Waits for the memory to encode one row group. A row group that needs more
    /// than the whole pool is encoded alone.
    pub(crate) async fn reserve_encode(
        &self,
        estimate: EncodeEstimate,
        token: &CancellationToken,
    ) -> Result<EncodeReservation> {
        let bytes = estimate.scratch_bytes.saturating_add(estimate.output_bytes);
        let charge = self
            .encode
            .acquire(bytes.min(self.encode.capacity), token)
            .await?;
        Ok(EncodeReservation(charge))
    }

    /// Waits for a worker that encodes row groups or rows to spill. Workers are acquired
    /// last, so only a task that has everything it needs holds one.
    pub(crate) async fn acquire_worker(
        &self,
        token: &CancellationToken,
    ) -> Result<OwnedSemaphorePermit> {
        acquire_permits(&self.workers, 1, token).await
    }

    async fn start_encode(
        &self,
        reservation: EncodeReservation,
        token: &CancellationToken,
    ) -> Result<EncodeLease> {
        Ok(EncodeLease {
            charge: reservation.0,
            worker: self.acquire_worker(token).await?,
        })
    }

    /// Waits until an export may open a file that retains up to `bytes`, and a spill
    /// file. Returns the [spare reservation](OutputBufferCharge::into_spare) of the
    /// export and the descriptors of the spill file. An export that waits for memory may
    /// hold descriptors already, but an export that has started never waits for either.
    pub(crate) async fn reserve_export(
        &self,
        bytes: usize,
        token: &CancellationToken,
    ) -> Result<(OutputBufferCharge, OwnedSemaphorePermit)> {
        let mut spill_file = acquire_permits(&self.export_files, EXPORT_FDS, token).await?;
        let file = spill_file.split(1).context(error::UnexpectedSnafu {
            violated: "export has no file descriptor",
        })?;
        let charge = self.output.acquire(bytes, token).await?;
        Ok((
            OutputBufferCharge::new(charge, file).into_spare(),
            spill_file,
        ))
    }

    /// Reserves a file that retains up to `bytes`, if another export can still start
    /// after it. One export thus never keeps all others from starting.
    pub(crate) fn try_reserve_output(&self, bytes: usize) -> Option<OutputBufferCharge> {
        let fd = self.try_reserve_fds(1)?;
        let mut charge = ByteCharge::empty(&self.output);
        if !charge.try_resize(bytes.saturating_add(MAX_RETAINED_BYTES)) {
            return None;
        }
        charge.try_resize(bytes);
        Some(OutputBufferCharge::new(charge, fd))
    }

    /// Reserves the descriptors of a spill file like [`Self::try_reserve_output`].
    pub(crate) fn try_reserve_spill_file(&self) -> Option<OwnedSemaphorePermit> {
        self.try_reserve_fds(SPILL_FILE_FDS)
    }

    fn try_reserve_fds(&self, count: u32) -> Option<OwnedSemaphorePermit> {
        let fds = self.export_files.clone();
        let fds = fds.try_acquire_many_owned(count + EXPORT_FDS);
        fds.ok()?.split(count as usize)
    }

    /// Waits until a request may open a pack. The caller must not hold anything else,
    /// and hands the permit to the pack, which holds it until no task shares the pack. A
    /// pack has one open file at a time, because its index is written after its last
    /// object is closed.
    ///
    /// The upload of that file retains up to [`max_retained_bytes`] of the store, which
    /// is 512 KiB for local files and at most [`MAX_RETAINED_BYTES`]. No pool is charged
    /// for it, so this limit is also the one on that memory.
    ///
    /// [`max_retained_bytes`]: common_datasource::packed_writer::max_retained_bytes
    pub(crate) async fn reserve_pack(
        &self,
        token: &CancellationToken,
    ) -> Result<OwnedSemaphorePermit> {
        let permit = acquire_permits(&self.pack_files, 1, token).await;
        permit.map_err(|error| match error {
            // The whole request is cancelled, not one of its exports.
            error::Error::LogicalTableExportCancelled {} => {
                error::DatabaseExportCancelledSnafu.build()
            }
            error => error,
        })
    }

    #[cfg(test)]
    pub(crate) fn in_use(&self) -> (usize, usize, usize) {
        (
            self.batches.in_use(),
            self.encode.in_use(),
            self.output.in_use(),
        )
    }

    /// Returns how many file descriptors of output and spill files are not reserved.
    #[cfg(test)]
    pub(crate) fn available_fds(&self) -> usize {
        self.export_files.available_permits()
    }

    #[cfg(test)]
    pub(crate) fn available_pack_files(&self) -> usize {
        self.pack_files.available_permits()
    }
}

async fn acquire_permits(
    semaphore: &Arc<Semaphore>,
    count: u32,
    token: &CancellationToken,
) -> Result<OwnedSemaphorePermit> {
    tokio::select! {
        biased;
        _ = token.cancelled() => error::LogicalTableExportCancelledSnafu.fail(),
        permits = semaphore.clone().acquire_many_owned(count) => permits.map_err(|_| {
            error::UnexpectedSnafu { violated: "export admission closed" }.build()
        }),
    }
}

/// Charge for a scan batch, released when the last slice of the batch is dropped.
#[derive(Clone)]
pub(crate) struct SharedBatchPermit {
    charge: Arc<ByteCharge>,
}

impl SharedBatchPermit {
    fn bytes(&self) -> usize {
        self.charge.bytes
    }

    /// Releases what the batch no longer uses, before any slice shares the permit.
    pub(crate) fn shrink_to(&mut self, bytes: usize) {
        if let Some(charge) = Arc::get_mut(&mut self.charge) {
            charge.try_resize(bytes.min(charge.bytes));
        }
    }
}

/// Rows with the charge that covers their backing memory.
pub(crate) struct ChargedBatch {
    pub(crate) batch: RecordBatch,
    /// Share of the charge that these rows account for.
    pub(crate) bytes: usize,
    _permit: SharedBatchPermit,
    /// Header charge for a shared slice whose headers are not part of `_permit`.
    _header: Option<ByteCharge>,
}

impl ChargedBatch {
    /// Covers all rows that `permit` was charged for.
    pub(crate) fn new(batch: RecordBatch, permit: SharedBatchPermit) -> Self {
        Self {
            batch,
            bytes: permit.bytes(),
            _permit: permit,
            _header: None,
        }
    }
}

/// Returns the memory that `batch` retains. Buffers that columns share count once,
/// which [`RecordBatch::get_array_memory_size`] does not ensure.
pub(crate) fn batch_memory_size(batch: &RecordBatch) -> usize {
    get_record_batch_memory_size(batch) + batch_header_size(batch)
}

/// Returns the memory of the array headers and the schema, which dominate tiny batches.
pub(crate) fn batch_header_size(batch: &RecordBatch) -> usize {
    let headers = batch
        .columns()
        .iter()
        .map(|array| {
            size_of::<FieldRef>()
                + array
                    .get_array_memory_size()
                    .saturating_sub(array.get_buffer_memory_size())
        })
        .sum::<usize>();
    headers + size_of::<Schema>()
}

/// Upper bounds for the memory one row group needs while it is encoded.
#[derive(Clone, Copy, Debug)]
pub(crate) struct EncodeEstimate {
    pub(crate) scratch_bytes: usize,
    pub(crate) output_bytes: usize,
}

/// Memory to encode one row group.
pub(crate) struct EncodeReservation(ByteCharge);

/// One encode worker with its working memory.
struct EncodeLease {
    charge: ByteCharge,
    worker: OwnedSemaphorePermit,
}

impl EncodeLease {
    /// Releases the worker and the memory beyond the encoded output. Call it once
    /// encoding ends, so that uploads do not hold back other encoders.
    fn into_encoded_permit(self, encoded_bytes: usize) -> Result<EncodedPermit> {
        let Self { mut charge, worker } = self;
        drop(worker);
        ensure!(
            charge.try_resize(encoded_bytes),
            error::LogicalTableExportResourceSnafu {
                reason: "encoded row group exceeds its reservation"
            }
        );
        Ok(EncodedPermit(charge))
    }
}

/// Charge for an encoded row group until it is appended to its file.
struct EncodedPermit(ByteCharge);

/// Reservation for the encoded bytes one open file retains, in its pack buffer or
/// in unfinished upload parts.
pub(crate) struct OutputBufferCharge {
    charge: ByteCharge,
    /// Row groups that wait in the file for an earlier one, by ordinal.
    waiting: BTreeMap<usize, EncodedPermit>,
    /// Descriptor of the file until it is closed.
    _fd: OwnedSemaphorePermit,
    is_spare: bool,
}

impl OutputBufferCharge {
    fn new(charge: ByteCharge, fd: OwnedSemaphorePermit) -> Self {
        Self {
            charge,
            waiting: BTreeMap::new(),
            _fd: fd,
            is_spare: false,
        }
    }

    /// Makes this the spare reservation of an export. It never shrinks, so it has room
    /// for any other file of the export once its current file is closed.
    pub(crate) fn into_spare(mut self) -> Self {
        self.is_spare = true;
        self
    }

    /// Returns the bytes the file may retain.
    pub(crate) fn bytes(&self) -> usize {
        self.charge.bytes
    }

    /// Accounts for the row group at `ordinal`, after pushing it left `file` with
    /// `retained_bytes`. Only waiting row groups keep their encode memory. Releases what
    /// the file does not need anymore, unless this is the spare reservation.
    fn take_over(
        &mut self,
        ordinal: usize,
        permit: EncodedPermit,
        file: &RowGroupFile,
        retained_bytes: usize,
    ) -> Result<()> {
        self.waiting.insert(ordinal, permit);
        self.waiting = self.waiting.split_off(&file.next_ordinal());
        let waiting_bytes = self
            .waiting
            .values()
            .map(|permit| permit.0.bytes)
            .sum::<usize>();
        let buffered_bytes = retained_bytes.saturating_sub(waiting_bytes);
        ensure!(
            buffered_bytes <= self.charge.bytes || self.charge.try_resize(buffered_bytes),
            error::LogicalTableExportResourceSnafu {
                reason: format!(
                    "open export files exceed the output budget of {} bytes",
                    self.charge.budget.capacity
                )
            }
        );
        let needed_bytes = file.max_retained_bytes().max(buffered_bytes);
        if !self.is_spare && needed_bytes < self.charge.bytes {
            self.charge.try_resize(needed_bytes);
        }
        Ok(())
    }
}

/// Copies the rows of `slice` so that they no longer reference unselected rows.
fn compact(slice: &RecordBatch) -> Result<RecordBatch> {
    let indices = UInt32Array::from_iter_values(0..slice.num_rows() as u32);
    let batch = take_record_batch(slice, &indices).context(error::ComputeArrowSnafu)?;
    let columns = batch
        .columns()
        .iter()
        .map(|array| match array.as_any_dictionary_opt() {
            Some(dictionary) => {
                garbage_collect_any_dictionary(dictionary).context(error::ComputeArrowSnafu)
            }
            None => Ok(array.clone()),
        })
        .collect::<Result<Vec<_>>>()?;
    RecordBatch::try_new(batch.schema(), columns).context(error::ComputeArrowSnafu)
}

/// Byte budget with a fair waiting side. Charges that cannot wait may still use
/// free bytes while a larger request waits, which a fair semaphore would refuse.
struct ByteBudget {
    capacity: usize,
    used: AtomicUsize,
    /// Serves waiting requests in order. Only its holder waits for `released`.
    queue: Mutex<()>,
    /// Requests that are trying to get bytes or wait for them.
    waiting: AtomicUsize,
    released: Notify,
}

impl ByteBudget {
    fn new(capacity: usize) -> Arc<Self> {
        Arc::new(Self {
            capacity,
            used: AtomicUsize::new(0),
            queue: Mutex::new(()),
            waiting: AtomicUsize::new(0),
            released: Notify::new(),
        })
    }

    async fn acquire(
        self: &Arc<Self>,
        bytes: usize,
        token: &CancellationToken,
    ) -> Result<ByteCharge> {
        ensure!(
            bytes <= self.capacity,
            error::LogicalTableExportResourceSnafu {
                reason: format!(
                    "export needs {bytes} bytes at once, over the budget of {}",
                    self.capacity
                )
            }
        );
        let mut charge = ByteCharge::empty(self);
        // Callers spill when this has to wait, so it must not wait for its turn while
        // there are free bytes that no other request needs. It counts as waiting before it
        // tries, so that later requests queue for bytes that are released in between.
        let (_waiting, is_first) = WaitingGuard::new(&self.waiting);
        if is_first && charge.try_resize(bytes) {
            check_cancelled(token)?;
            return Ok(charge);
        }
        let acquire = async {
            let _turn = self.queue.lock().await;
            while !charge.try_resize(bytes) {
                self.released.notified().await;
            }
            charge
        };
        tokio::select! {
            biased;
            _ = token.cancelled() => error::LogicalTableExportCancelledSnafu.fail(),
            charge = acquire => Ok(charge),
        }
    }

    fn try_grow(&self, bytes: usize) -> bool {
        self.used
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |used| {
                used.checked_add(bytes)
                    .filter(|total| *total <= self.capacity)
            })
            .is_ok()
    }

    /// Charges `bytes` immediately without waiting, even past `capacity`.
    /// Used for slice headers when the caller already holds a parent permit from
    /// this budget and waiting could deadlock.
    fn charge_immediately(self: &Arc<Self>, bytes: usize) -> ByteCharge {
        if bytes > 0 {
            self.used.fetch_add(bytes, Ordering::AcqRel);
        }
        ByteCharge {
            budget: self.clone(),
            bytes,
        }
    }

    fn release(&self, bytes: usize) {
        self.used.fetch_sub(bytes, Ordering::AcqRel);
        self.released.notify_one();
    }

    #[cfg(test)]
    fn in_use(&self) -> usize {
        self.used.load(Ordering::Acquire)
    }
}

/// Counts a request until it ends or is cancelled.
struct WaitingGuard<'a>(&'a AtomicUsize);

impl<'a> WaitingGuard<'a> {
    /// Also returns whether no other request is counted.
    fn new(requests: &'a AtomicUsize) -> (Self, bool) {
        let others = requests.fetch_add(1, Ordering::AcqRel);
        (Self(requests), others == 0)
    }
}

impl Drop for WaitingGuard<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}

/// Bytes charged to a budget until dropped.
struct ByteCharge {
    budget: Arc<ByteBudget>,
    bytes: usize,
}

impl ByteCharge {
    fn empty(budget: &Arc<ByteBudget>) -> Self {
        Self {
            budget: budget.clone(),
            bytes: 0,
        }
    }

    /// Shrinking always succeeds.
    fn try_resize(&mut self, bytes: usize) -> bool {
        if bytes < self.bytes {
            self.budget.release(self.bytes - bytes);
        } else if !self.budget.try_grow(bytes - self.bytes) {
            return false;
        }
        self.bytes = bytes;
        true
    }
}

impl Drop for ByteCharge {
    fn drop(&mut self) {
        self.budget.release(self.bytes);
    }
}

/// Rows of one row group, in order.
pub(crate) enum EncodeInput {
    Memory(Vec<ChargedBatch>),
    /// Rows in a spill file, which are read back one extent at a time, and then rows in
    /// memory. The export holds the bucket until no job has it, so that it deletes the
    /// file itself where file I/O may block.
    Spilled {
        bucket: Arc<SpillBucket>,
        extents: Vec<SpillExtent>,
        tail: Vec<ChargedBatch>,
    },
}

impl EncodeInput {
    /// Returns the most memory that the rows of one extent use once they are read back.
    pub(crate) fn read_bytes(&self) -> usize {
        match self {
            Self::Memory(_) => 0,
            Self::Spilled { extents, .. } => extents
                .iter()
                .map(|extent| extent.size.memory_bytes)
                .max()
                .unwrap_or_default(),
        }
    }
}

/// One row group to encode.
pub(crate) struct EncodeJob {
    pub(crate) table_id: TableId,
    pub(crate) encoder: RowGroupEncoder,
    /// Logical schema that the batches are converted to.
    pub(crate) schema: SchemaRef,
    pub(crate) ordinal: usize,
    pub(crate) input: EncodeInput,
    pub(crate) memory: EncodeReservation,
}

impl EncodeJob {
    /// Converts and encodes the row group on the blocking runtime once a worker is
    /// free. Each batch is released once it is encoded.
    pub(crate) async fn run(
        self,
        memory: Arc<ExportMemory>,
        token: CancellationToken,
    ) -> Result<CompletedRowGroup> {
        let lease = memory.start_encode(self.memory, &token).await?;
        let Self {
            table_id,
            encoder,
            schema,
            ordinal,
            input,
            ..
        } = self;
        common_runtime::spawn_blocking_global(move || {
            let path = encoder.path();
            let mut writer = encoder
                .start(ordinal)
                .map_err(|error| map_writer_error(error, path))?;
            let mut write = |batch: &RecordBatch| {
                check_cancelled(&token)?;
                let converted = convert_rows(batch, &schema)?;
                writer
                    .write_batch(&converted, Some(&token))
                    .map_err(|error| map_writer_error(error, path))
            };
            match input {
                EncodeInput::Memory(batches) => {
                    for charged in batches {
                        write(&charged.batch)?;
                    }
                }
                EncodeInput::Spilled {
                    bucket,
                    extents,
                    tail,
                } => {
                    for extent in extents {
                        check_cancelled(&token)?;
                        write(&bucket.read_extent(extent)?)?;
                    }
                    for charged in tail {
                        write(&charged.batch)?;
                    }
                }
            }
            let group = writer
                .finish(Some(&token))
                .map_err(|error| map_writer_error(error, path))?;
            let permit = lease.into_encoded_permit(group.encoded_bytes)?;
            Ok(CompletedRowGroup {
                table_id,
                path: path.to_string(),
                group,
                permit,
            })
        })
        .await
        .context(error::JoinTaskSnafu)?
    }
}

/// Result of an [`EncodeJob`], whose input is already released.
pub(crate) struct CompletedRowGroup {
    pub(crate) table_id: TableId,
    path: String,
    group: EncodedRowGroup,
    permit: EncodedPermit,
}

impl CompletedRowGroup {
    /// Writes the row group to its `file` and moves its charge to `output`, the
    /// charge of that file. Never waits for memory. After an error the file can
    /// only be aborted.
    pub(crate) async fn write_to(
        self,
        file: &mut RowGroupFile,
        output: &mut OutputBufferCharge,
        token: &CancellationToken,
    ) -> Result<()> {
        let ordinal = self.group.ordinal;
        let retained_bytes = file
            .push_encoded(self.group, Some(token))
            .await
            .map_err(|error| map_writer_error(error, &self.path))?;
        output.take_over(ordinal, self.permit, file, retained_bytes)
    }
}

/// Encodes row groups of one export on the blocking runtime. Row groups of the
/// same table run in parallel and complete in any order.
///
/// The first error cancels the remaining jobs. Dropping the pool cancels them too.
pub(crate) struct RowGroupEncoderPool {
    memory: Arc<ExportMemory>,
    /// Maximum jobs that are running or whose results are not consumed yet.
    parallelism: usize,
    tasks: FuturesUnordered<JoinHandle<Result<CompletedRowGroup>>>,
    token: CancellationToken,
    _cancel_on_drop: DropGuard,
}

impl RowGroupEncoderPool {
    pub(crate) fn new(
        memory: Arc<ExportMemory>,
        parallelism: usize,
        token: &CancellationToken,
    ) -> Self {
        let token = token.child_token();
        Self {
            memory,
            parallelism: parallelism.max(1),
            tasks: FuturesUnordered::new(),
            _cancel_on_drop: token.clone().drop_guard(),
            token,
        }
    }

    /// Returns whether no job is running and no result is left.
    pub(crate) fn is_empty(&self) -> bool {
        self.tasks.is_empty()
    }

    /// Starts `job` in the background, after waiting for a running job if the pool
    /// is full. Returns a completed row group if there is one, so that a caller
    /// that only submits still consumes results.
    pub(crate) async fn submit(&mut self, job: EncodeJob) -> Result<Option<CompletedRowGroup>> {
        let completed = if self.tasks.len() >= self.parallelism {
            self.next_completed().await?
        } else {
            self.try_reap()?
        };
        check_cancelled(&self.token)?;
        self.tasks.push(common_runtime::spawn_global(
            job.run(self.memory.clone(), self.token.clone()),
        ));
        Ok(completed)
    }

    /// Returns a completed row group without waiting.
    pub(crate) fn try_reap(&mut self) -> Result<Option<CompletedRowGroup>> {
        self.next_completed().now_or_never().unwrap_or(Ok(None))
    }

    /// Waits for the next completed row group, or returns `None` if no job is left.
    /// This is cancel safe.
    pub(crate) async fn next_completed(&mut self) -> Result<Option<CompletedRowGroup>> {
        let Some(result) = self.tasks.next().await else {
            return Ok(None);
        };
        let result = result.context(error::JoinTaskSnafu).flatten();
        if result.is_err() {
            self.token.cancel();
        }
        result.map(Some)
    }

    /// Cancels all jobs and waits until they have released their memory, returning
    /// any errors reported by finished jobs.
    pub(crate) async fn abort(mut self) -> Vec<error::Error> {
        self.token.cancel();
        let mut errors = Vec::new();
        while let Some(result) = self.tasks.next().await {
            if let Err(error) = result.context(error::JoinTaskSnafu).flatten() {
                errors.push(error);
            }
        }
        errors
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use arrow::array::{ArrayRef, DictionaryArray, Float64Array, Int64Array};
    use arrow::buffer::{Buffer, ScalarBuffer};
    use arrow::compute::{cast, concat_batches};
    use arrow::datatypes::{DataType, UInt32Type};
    use common_datasource::parquet_writer::ParquetCreationPolicy;
    use datafusion::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    use object_store::ObjectStore;

    use super::*;

    const TIMEOUT: Duration = Duration::from_secs(60);

    fn memory(batch_bytes: usize, encode_bytes: usize, encode_workers: usize) -> Arc<ExportMemory> {
        ExportMemory::new(ExportMemoryLimits {
            batch_bytes,
            encode_bytes,
            output_bytes: 1 << 30,
            encode_workers,
            export_files: 4,
            pack_files: 1,
        })
    }

    fn estimate(bytes: usize) -> EncodeEstimate {
        EncodeEstimate {
            scratch_bytes: bytes / 2,
            output_bytes: bytes - bytes / 2,
        }
    }

    async fn lease(
        memory: &ExportMemory,
        bytes: usize,
        token: &CancellationToken,
    ) -> Result<EncodeLease> {
        let reservation = memory.reserve_encode(estimate(bytes), token).await?;
        memory.start_encode(reservation, token).await
    }

    /// A scan batch with a distinct tag value for each row.
    fn scan_batch(rows: usize) -> RecordBatch {
        let tags = (0..rows)
            .map(|row| format!("a-long-tag-value-{row:08}"))
            .collect::<Vec<_>>();
        let tags = tags
            .iter()
            .map(|tag| Some(tag.as_str()))
            .collect::<DictionaryArray<UInt32Type>>();
        let values =
            Float64Array::from_iter((0..rows).map(|row| (row % 3 != 0).then_some(row as f64)));
        RecordBatch::try_from_iter([
            ("tag", Arc::new(tags) as ArrayRef),
            ("value", Arc::new(values)),
        ])
        .unwrap()
    }

    fn int_batch(ordinal: usize, rows: usize) -> RecordBatch {
        let values = (0..rows).map(|row| (ordinal * rows + row) as i64 * 7919);
        let values = Arc::new(Int64Array::from_iter_values(values)) as ArrayRef;
        RecordBatch::try_from_iter([("value", values)]).unwrap()
    }

    fn assert_same_rows(actual: &RecordBatch, expected: &RecordBatch) {
        assert_eq!(actual.num_rows(), expected.num_rows());
        for (actual, expected) in actual.columns().iter().zip(expected.columns()) {
            let plain = |array: &ArrayRef| match array.data_type() {
                DataType::Dictionary(_, value) => cast(array, value).unwrap(),
                _ => array.clone(),
            };
            assert_eq!(&plain(actual), &plain(expected));
        }
    }

    async fn open(
        store: &ObjectStore,
        path: &str,
        reorders: usize,
    ) -> (RowGroupFile, RowGroupEncoder) {
        RowGroupFile::open_with_creation(
            int_batch(0, 1).schema(),
            store.clone(),
            path,
            None,
            reorders,
            ParquetCreationPolicy::Overwrite,
        )
        .await
        .unwrap()
    }

    async fn read(store: &ObjectStore, path: &str) -> RecordBatch {
        let bytes = store.read(path).await.unwrap().to_bytes();
        let reader = ParquetRecordBatchReaderBuilder::try_new(bytes).unwrap();
        let schema = reader.schema().clone();
        let batches = reader
            .build()
            .unwrap()
            .collect::<std::result::Result<Vec<_>, _>>()
            .unwrap();
        concat_batches(&schema, &batches).unwrap()
    }

    fn memory_store() -> ObjectStore {
        ObjectStore::new(object_store::services::Memory::default()).unwrap()
    }

    #[test]
    fn limits_scale_with_the_host() {
        const GIB: usize = 1024 * 1024 * 1024;
        for (host, output) in [(0, GIB / 8), (8 * GIB, GIB / 4), (64 * GIB, GIB / 2)] {
            let limits = ExportMemoryLimits::for_host(host, 4);
            assert_eq!(limits.output_bytes, output);
            let total = limits.batch_bytes + limits.encode_bytes + limits.output_bytes;
            assert!(total <= 2 * GIB, "{total}");
            assert_eq!(limits.export_files + limits.pack_files, 256);
        }
    }

    #[tokio::test]
    async fn tables_sharing_a_batch_charge_it_once() {
        let token = CancellationToken::new();
        let batch = scan_batch(800);
        let size = batch_memory_size(&batch);
        // The batch fills the budget, so no table can be copied out of it.
        let memory = memory(size, 0, 1);
        let parent = memory.admit_batch(size, &token).await.unwrap();
        let tables = (0..80)
            .map(|table| {
                let rows = table * 10..(table + 1) * 10;
                memory
                    .slice_or_compact(&batch, rows, &parent, &token)
                    .unwrap()
            })
            .collect::<Vec<_>>();
        drop(parent);
        let headers: usize = tables
            .iter()
            .map(|charged| batch_header_size(&charged.batch))
            .sum();
        assert!(headers > 0);
        assert_eq!(memory.in_use().0, size + headers);
        for (table, charged) in tables.iter().enumerate() {
            assert_same_rows(&charged.batch, &batch.slice(table * 10, 10));
        }
        drop(tables);
        assert_eq!(memory.in_use().0, 0);
    }

    #[tokio::test]
    async fn small_tables_do_not_pin_the_batch() {
        let token = CancellationToken::new();
        let batch = scan_batch(8000);
        let size = batch_memory_size(&batch);
        let memory = memory(2 * size, 0, 1);
        let parent = memory.admit_batch(size, &token).await.unwrap();
        let small = memory
            .slice_or_compact(&batch, 7000..7010, &parent, &token)
            .unwrap();
        drop(parent);

        assert_same_rows(&small.batch, &batch.slice(7000, 10));
        assert_eq!(small.batch.schema(), batch.schema());
        // The copy retains neither the rows nor the dictionary of the batch.
        assert_eq!(memory.in_use().0, batch_memory_size(&small.batch));
        assert!(memory.in_use().0 < size / 100, "{}", memory.in_use().0);
        drop(small);
        assert_eq!(memory.in_use().0, 0);
    }

    #[tokio::test]
    async fn two_halves_share_one_charge() {
        let token = CancellationToken::new();
        let batch = scan_batch(800);
        let size = batch_memory_size(&batch);
        let memory = memory(10 * size, 0, 1);
        let parent = memory.admit_batch(size, &token).await.unwrap();
        let halves = [0..400, 400..800].map(|rows| {
            memory
                .slice_or_compact(&batch, rows, &parent, &token)
                .unwrap()
        });
        drop(parent);
        let [first, second] = halves;
        let first_header = batch_header_size(&first.batch);
        let second_header = batch_header_size(&second.batch);
        assert_eq!(memory.in_use().0, size + first_header + second_header);
        drop(first);
        assert_eq!(memory.in_use().0, size + second_header);
        assert_same_rows(&second.batch, &batch.slice(400, 400));
        drop(second);
        assert_eq!(memory.in_use().0, 0);
    }

    #[tokio::test]
    async fn batch_admission_waits_for_capacity_and_is_cancellable() {
        let token = CancellationToken::new();
        let batch = scan_batch(100);
        let size = batch_memory_size(&batch);
        let memory = memory(size, 0, 1);
        assert!(matches!(
            memory.admit_batch(size + 1, &token).await,
            Err(error::Error::LogicalTableExportResource { .. })
        ));

        let first = memory.admit_batch(size, &token).await.unwrap();
        let cancelled = CancellationToken::new();
        let mut waiting = Box::pin(memory.admit_batch(size, &cancelled));
        assert!(futures::poll!(&mut waiting).is_pending());
        let mut next = Box::pin(memory.admit_batch(size, &token));
        assert!(futures::poll!(&mut next).is_pending());
        cancelled.cancel();
        assert!(matches!(
            waiting.await,
            Err(error::Error::LogicalTableExportCancelled { .. })
        ));
        assert!(futures::poll!(&mut next).is_pending());
        drop(first);
        let second = tokio::time::timeout(TIMEOUT, next).await.unwrap().unwrap();
        assert_eq!(memory.in_use().0, size);
        drop(second);
        assert_eq!(memory.in_use().0, 0);
    }

    #[tokio::test]
    async fn batches_wait_only_for_memory() {
        let token = CancellationToken::new();
        let size = batch_memory_size(&scan_batch(100));
        let memory = memory(4 * size, 0, 1);
        // Another export is being served.
        let turn = memory.batches.queue.lock().await;
        let first = futures::poll!(Box::pin(memory.admit_batch(size, &token)));
        assert!(matches!(first, std::task::Poll::Ready(Ok(_))));
        drop(turn);

        // A small request must not overtake one that has too little memory.
        let cancelled = CancellationToken::new();
        let mut large = Box::pin(memory.admit_batch(4 * size, &cancelled));
        assert!(futures::poll!(&mut large).is_pending());
        let mut small = Box::pin(memory.admit_batch(size, &token));
        assert!(futures::poll!(&mut small).is_pending());
        cancelled.cancel();
        assert!(large.await.is_err());
        let small = tokio::time::timeout(TIMEOUT, small).await.unwrap().unwrap();
        // The cancelled request does not keep later ones from being served at once.
        let turn = memory.batches.queue.lock().await;
        let next = futures::poll!(Box::pin(memory.admit_batch(size, &token)));
        assert!(matches!(next, std::task::Poll::Ready(Ok(_))));
        // A request that is counted but not in the queue yet keeps later ones from it.
        let (waiting, _) = WaitingGuard::new(&memory.batches.waiting);
        let mut late = Box::pin(memory.admit_batch(size, &token));
        assert!(futures::poll!(&mut late).is_pending());
        drop((waiting, late, turn, next, small, first));
        assert_eq!(memory.in_use().0, 0);
    }

    #[tokio::test]
    async fn batches_are_admitted_in_order() {
        let token = CancellationToken::new();
        let size = batch_memory_size(&scan_batch(100));
        let memory = memory(4 * size, 0, 1);
        let all = memory.admit_batch(4 * size, &token).await.unwrap();
        let mut first = Box::pin(memory.admit_batch(size, &token));
        assert!(futures::poll!(&mut first).is_pending());
        let mut second = Box::pin(memory.admit_batch(3 * size, &token));
        assert!(futures::poll!(&mut second).is_pending());
        drop(all);
        let first = first.await.unwrap();
        // The second request has not seen the free bytes yet.
        let mut late = Box::pin(memory.admit_batch(size, &token));
        assert!(futures::poll!(&mut late).is_pending());
        let second = tokio::time::timeout(TIMEOUT, second)
            .await
            .unwrap()
            .unwrap();
        drop((first, second));
        drop(tokio::time::timeout(TIMEOUT, late).await.unwrap().unwrap());
        assert_eq!(memory.in_use().0, 0);
    }

    #[tokio::test]
    async fn small_tables_use_free_bytes_while_a_batch_waits() {
        let token = CancellationToken::new();
        let batch = scan_batch(8000);
        let size = batch_memory_size(&batch);
        let memory = memory(2 * size - 1, 0, 1);
        let parent = memory.admit_batch(size, &token).await.unwrap();
        let mut waiting = Box::pin(memory.admit_batch(size, &token));
        assert!(futures::poll!(&mut waiting).is_pending());

        let small = memory
            .slice_or_compact(&batch, 7000..7010, &parent, &token)
            .unwrap();
        assert_eq!(memory.in_use().0, size + batch_memory_size(&small.batch));
        drop(parent);
        let next = tokio::time::timeout(TIMEOUT, waiting)
            .await
            .unwrap()
            .unwrap();
        drop((small, next));
        assert_eq!(memory.in_use().0, 0);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn encode_leases_make_progress_under_contention() {
        // Either the memory or the workers admit a single lease.
        for (bytes, workers) in [(100, 4), (1000, 1)] {
            let memory = memory(0, bytes, workers);
            let running = Arc::new(AtomicUsize::new(0));
            let tasks = (0..64).map(|task| {
                let (memory, running) = (memory.clone(), running.clone());
                tokio::spawn(async move {
                    let token = CancellationToken::new();
                    let bytes = 60 + task % 41;
                    let lease = lease(&memory, bytes, &token).await.unwrap();
                    assert_eq!(running.fetch_add(1, Ordering::SeqCst), 0);
                    tokio::task::yield_now().await;
                    running.fetch_sub(1, Ordering::SeqCst);
                    let permit = lease.into_encoded_permit(bytes / 2).unwrap();
                    tokio::task::yield_now().await;
                    drop(permit);
                })
            });
            let tasks = futures::future::try_join_all(tasks);
            tokio::time::timeout(TIMEOUT, tasks).await.unwrap().unwrap();
            assert_eq!(memory.in_use().1, 0);
            assert_eq!(memory.workers.available_permits(), workers);
        }
    }

    #[tokio::test]
    async fn uploads_hold_only_the_encoded_bytes() {
        let token = CancellationToken::new();
        let memory = memory(0, 100, 1);
        let first = lease(&memory, 80, &token).await.unwrap();
        let mut next = Box::pin(lease(&memory, 90, &token));
        assert!(futures::poll!(&mut next).is_pending());
        let uploading = first.into_encoded_permit(10).unwrap();
        let second = tokio::time::timeout(TIMEOUT, next).await.unwrap().unwrap();
        assert_eq!(memory.in_use().1, 100);
        assert!(matches!(
            second.into_encoded_permit(91),
            Err(error::Error::LogicalTableExportResource { .. })
        ));
        assert_eq!(memory.in_use().1, 10);
        drop(uploading);

        // A lease cancelled while it waits for the worker returns its memory.
        let worker = lease(&memory, 10, &token).await.unwrap();
        let cancelled = CancellationToken::new();
        let mut waiting = Box::pin(lease(&memory, 10, &cancelled));
        assert!(futures::poll!(&mut waiting).is_pending());
        cancelled.cancel();
        assert!(waiting.await.is_err());
        drop(worker);
        assert_eq!(memory.in_use().1, 0);
    }

    #[tokio::test]
    async fn columns_of_one_message_count_once_and_do_not_pin_it() {
        let token = CancellationToken::new();
        // Batches of remote regions are decoded into columns that share one buffer.
        let message = Buffer::from_vec((0..80_000i64).collect::<Vec<_>>());
        let columns = (0..10).map(|column| {
            let values = ScalarBuffer::new(message.clone(), column * 8000, 8000);
            let values = Arc::new(Int64Array::new(values, None)) as ArrayRef;
            (format!("c{column}"), values)
        });
        let batch = RecordBatch::try_from_iter(columns).unwrap();
        let size = batch_memory_size(&batch);
        assert!(size < 2 * message.len(), "{size}");

        let memory = memory(2 * size, 0, 1);
        let parent = memory.admit_batch(size, &token).await.unwrap();
        let projected = batch.project(&[3]).unwrap();
        let rows = memory
            .slice_or_compact(&projected, 0..8000, &parent, &token)
            .unwrap();
        drop(parent);
        assert_same_rows(&rows.batch, &projected);
        assert_eq!(rows.bytes, batch_memory_size(&rows.batch));
        assert_eq!(memory.in_use().0, rows.bytes);
        assert!(rows.bytes < size / 5, "{}", rows.bytes);
    }

    #[tokio::test]
    async fn files_are_admitted_up_to_the_output_budget() {
        let token = CancellationToken::new();
        let file = MAX_RETAINED_BYTES;
        let memory = ExportMemory::new(ExportMemoryLimits {
            batch_bytes: 0,
            encode_bytes: 0,
            output_bytes: 3 * file,
            encode_workers: 1,
            export_files: 10,
            pack_files: 1,
        });
        let first = memory.try_reserve_output(file).unwrap();
        let second = memory.try_reserve_output(file).unwrap();
        // The last file is left for an export that has none.
        assert!(memory.try_reserve_output(file).is_none());
        let third = memory.reserve_export(file, &token).await.unwrap();
        let mut waiting = Box::pin(memory.reserve_export(file, &token));
        assert!(futures::poll!(&mut waiting).is_pending());
        drop(first);
        let fourth = tokio::time::timeout(TIMEOUT, waiting).await.unwrap();
        drop((second, third, fourth));
        assert_eq!(memory.in_use().2, 0);
        assert_eq!(memory.available_fds(), 10);
    }

    #[tokio::test]
    async fn files_are_admitted_up_to_the_descriptor_limit() {
        let token = CancellationToken::new();
        let memory = ExportMemory::new(ExportMemoryLimits {
            batch_bytes: 0,
            encode_bytes: 0,
            output_bytes: 1 << 30,
            encode_workers: 1,
            export_files: 6,
            pack_files: 1,
        });
        let output = memory.try_reserve_output(1).unwrap();
        let spill_file = memory.try_reserve_spill_file().unwrap();
        // The last descriptors are left for an export that has not started.
        assert!(memory.try_reserve_output(1).is_none());
        assert!(memory.try_reserve_spill_file().is_none());
        assert_eq!(memory.available_fds(), 3);
        let first = memory.reserve_export(1, &token).await.unwrap();
        assert_eq!(memory.available_fds(), 0);

        let cancelled = CancellationToken::new();
        let mut waiting = Box::pin(memory.reserve_export(1, &cancelled));
        assert!(futures::poll!(&mut waiting).is_pending());
        let mut next = Box::pin(memory.reserve_export(1, &token));
        assert!(futures::poll!(&mut next).is_pending());
        cancelled.cancel();
        assert!(waiting.await.is_err());
        // An export starts once it has all of its descriptors.
        drop(spill_file);
        assert!(futures::poll!(&mut next).is_pending());
        drop(output);
        let second = tokio::time::timeout(TIMEOUT, next).await.unwrap().unwrap();
        assert_eq!(memory.in_use().2, 2);
        drop((first, second));
        assert_eq!(memory.in_use().2, 0);
        assert_eq!(memory.available_fds(), 6);
    }

    #[tokio::test]
    async fn out_of_order_row_groups_keep_their_encode_memory() {
        let token = CancellationToken::new();
        let memory = memory(1 << 20, 1 << 20, 1);
        let store = memory_store();
        let (mut file, encoder) = open(&store, "t", 1).await;
        let (mut output, _) = memory.reserve_export(1 << 20, &token).await.unwrap();
        for (ordinal, waiting) in [(1, true), (0, false)] {
            let batch = int_batch(ordinal, 1000);
            let size = batch_memory_size(&batch);
            let permit = memory.admit_batch(size, &token).await.unwrap();
            let job = EncodeJob {
                table_id: 1,
                encoder: encoder.clone(),
                schema: batch.schema(),
                ordinal,
                input: EncodeInput::Memory(vec![ChargedBatch::new(batch, permit)]),
                memory: memory
                    .reserve_encode(estimate(1 << 16), &token)
                    .await
                    .unwrap(),
            };
            let encoded = job.run(memory.clone(), token.clone()).await.unwrap();
            assert_eq!(memory.in_use().0, 0);
            encoded
                .write_to(&mut file, &mut output, &token)
                .await
                .unwrap();
            assert_eq!(memory.in_use().1 > 0, waiting);
        }
        file.finish(None).await.unwrap();
        drop(output);
        assert_eq!(memory.in_use(), (0, 0, 0));
        let expected = [int_batch(0, 1000), int_batch(1, 1000)];
        let expected = concat_batches(&expected[0].schema(), &expected).unwrap();
        assert!(read(&store, "t").await == expected);
    }

    #[tokio::test]
    async fn pool_reports_errors_while_other_jobs_wait() {
        let token = CancellationToken::new();
        let memory = memory(1 << 20, 100, 1);
        let (_file, encoder) = open(&memory_store(), "t", 0).await;
        let mut pool = RowGroupEncoderPool::new(memory.clone(), 4, &token);
        // This job only ends when it is cancelled.
        let waiting = pool.token.clone();
        pool.tasks.push(common_runtime::spawn_global(async move {
            waiting.cancelled().await;
            error::LogicalTableExportCancelledSnafu.fail()
        }));
        // This job has the wrong schema.
        let batch = scan_batch(10);
        let size = batch_memory_size(&batch);
        let permit = memory.admit_batch(size, &token).await.unwrap();
        let job = EncodeJob {
            table_id: 1,
            encoder,
            schema: batch.schema(),
            ordinal: 0,
            input: EncodeInput::Memory(vec![ChargedBatch::new(batch, permit)]),
            memory: memory.reserve_encode(estimate(100), &token).await.unwrap(),
        };
        assert!(matches!(pool.submit(job).await, Ok(None)));
        let result = tokio::time::timeout(TIMEOUT, pool.next_completed())
            .await
            .unwrap();
        assert!(matches!(
            result,
            Err(error::Error::WriteStreamToFile { .. })
        ));
        // The error cancels the waiting job, but not the token of the export.
        let result = tokio::time::timeout(TIMEOUT, pool.next_completed())
            .await
            .unwrap();
        assert!(matches!(
            result,
            Err(error::Error::LogicalTableExportCancelled { .. })
        ));
        assert!(!token.is_cancelled());
        tokio::time::timeout(TIMEOUT, pool.abort()).await.unwrap();
        assert_eq!(memory.in_use(), (0, 0, 0));
    }

    #[tokio::test]
    async fn dropped_pool_releases_waiting_jobs() {
        let token = CancellationToken::new();
        let memory = memory(1 << 20, 100, 1);
        let (_file, encoder) = open(&memory_store(), "t", 0).await;
        let blocker = lease(&memory, 50, &token).await.unwrap();
        let mut pool = RowGroupEncoderPool::new(memory.clone(), 1, &token);
        let batch = int_batch(0, 10);
        let size = batch_memory_size(&batch);
        let permit = memory.admit_batch(size, &token).await.unwrap();
        let job = EncodeJob {
            table_id: 1,
            encoder,
            schema: batch.schema(),
            ordinal: 0,
            input: EncodeInput::Memory(vec![ChargedBatch::new(batch, permit)]),
            memory: memory.reserve_encode(estimate(50), &token).await.unwrap(),
        };
        pool.submit(job).await.unwrap();
        assert!(memory.in_use().0 > 0);
        drop(pool);
        tokio::time::timeout(TIMEOUT, async {
            while memory.in_use().0 > 0 {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .unwrap();
        drop(blocker);
    }
}
