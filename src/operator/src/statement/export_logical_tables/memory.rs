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
//! Bytes move through three pools in one direction, and only the first two are
//! waited for:
//!
//! - The batch pool holds scan batches until they are encoded. Only
//!   [`ExportMemory::admit_batch`] waits for it.
//! - The encode pool holds the working memory of running encoders and their
//!   output until it is written. Only [`ExportMemory::acquire_encode`] waits for it.
//! - The output pool holds the encoded bytes that open files retain. Nothing waits
//!   for it: [`CompletedRowGroup::write_to`] fails if it is exhausted, since only
//!   finishing a file frees it.
//!
//! A completed row group therefore always releases its encode memory, whatever the
//! other pools hold, so encoders and the batches they consume keep draining.
//!
//! An export coordinator must not wait for memory while it holds a
//! [`CompletedRowGroup`]. While it waits for [`ExportMemory::admit_batch`], it
//! submits the batches it has accumulated, and keeps consuming
//! [`RowGroupEncoderPool::next_completed`].

#![cfg_attr(
    not(test),
    expect(dead_code, reason = "consumed by the unordered logical table export")
)]

use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use arrow::array::{AsArray, UInt32Array};
use arrow::compute::take_record_batch;
use arrow::record_batch::RecordBatch;
use arrow_select::dictionary::garbage_collect_any_dictionary;
use common_datasource::parquet_row_group::{EncodedRowGroup, RowGroupEncoder, RowGroupFile};
use futures::stream::FuturesUnordered;
use futures::{FutureExt, StreamExt};
use snafu::{ResultExt, ensure};
use table::metadata::TableId;
use tokio::sync::{Mutex, Notify, OwnedSemaphorePermit, Semaphore};
use tokio::task::JoinHandle;
use tokio_util::sync::{CancellationToken, DropGuard};

use crate::error::{self, Result};
use crate::statement::export_logical_tables::{check_cancelled, map_writer_error};

/// Capacities of an [`ExportMemory`].
#[derive(Clone, Copy, Debug)]
pub(crate) struct ExportMemoryLimits {
    /// Scan batches that are not encoded yet.
    pub(crate) batch_bytes: usize,
    /// Working memory and unwritten output of encoders.
    pub(crate) encode_bytes: usize,
    /// Encoded bytes retained by open files.
    pub(crate) output_bytes: usize,
    pub(crate) encode_workers: usize,
}

impl Default for ExportMemoryLimits {
    fn default() -> Self {
        Self {
            batch_bytes: 128 * 1024 * 1024,
            encode_bytes: 256 * 1024 * 1024,
            output_bytes: 128 * 1024 * 1024,
            encode_workers: common_stat::get_total_cpu_cores().max(1),
        }
    }
}

/// Admission ledger shared by all exports of a process.
pub(crate) struct ExportMemory {
    batches: Arc<ByteBudget>,
    encode: Arc<ByteBudget>,
    output: Arc<ByteBudget>,
    workers: Arc<Semaphore>,
}

impl ExportMemory {
    pub(crate) fn new(limits: ExportMemoryLimits) -> Arc<Self> {
        Arc::new(Self {
            batches: ByteBudget::new(limits.batch_bytes),
            encode: ByteBudget::new(limits.encode_bytes),
            output: ByteBudget::new(limits.output_bytes),
            workers: Arc::new(Semaphore::new(limits.encode_workers)),
        })
    }

    /// Charges the backing memory of a scan batch once, waiting for capacity.
    pub(crate) async fn admit_batch(
        &self,
        batch: &RecordBatch,
        token: &CancellationToken,
    ) -> Result<SharedBatchPermit> {
        let charge = self
            .batches
            .acquire(batch.get_array_memory_size(), token)
            .await?;
        Ok(SharedBatchPermit {
            _charge: Arc::new(charge),
        })
    }

    /// Selects one table's rows from a scan batch, or from a projection of it,
    /// that is charged by `parent`.
    ///
    /// Less than half of the rows are copied and charged on their own, so a small
    /// table does not pin the whole batch. Otherwise the rows share the memory and
    /// the charge of the batch. Rows that cannot be charged right away also share
    /// the batch: waiting here while holding `parent` could deadlock.
    pub(crate) fn slice_or_compact(
        &self,
        batch: &RecordBatch,
        rows: Range<usize>,
        parent: &SharedBatchPermit,
        token: &CancellationToken,
    ) -> Result<ChargedBatch> {
        check_cancelled(token)?;
        let slice = batch.slice(rows.start, rows.len());
        if rows.len() * 2 < batch.num_rows()
            && let Some(compacted) = self.try_compact(&slice)?
        {
            return Ok(compacted);
        }
        Ok(ChargedBatch {
            batch: slice,
            permit: parent.clone(),
        })
    }

    /// Copies `slice` out of its backing memory, or returns `None` if the budget
    /// has no room for the copy.
    fn try_compact(&self, slice: &RecordBatch) -> Result<Option<ChargedBatch>> {
        let estimated = slice.columns().iter().try_fold(0usize, |sum, array| {
            let size = array
                .to_data()
                .get_slice_memory_size()
                .context(error::ComputeArrowSnafu)?;
            Ok::<_, error::Error>(sum.saturating_add(size))
        })?;
        let mut charge = ByteCharge::empty(&self.batches);
        if !charge.try_resize(estimated) {
            return Ok(None);
        }
        let batch = compact(slice)?;
        if !charge.try_resize(batch.get_array_memory_size()) {
            return Ok(None);
        }
        Ok(Some(ChargedBatch {
            batch,
            permit: SharedBatchPermit {
                _charge: Arc::new(charge),
            },
        }))
    }

    /// Waits for an encode worker and its memory. The worker is acquired last, so
    /// a worker slot is only held by a task that has everything it needs.
    pub(crate) async fn acquire_encode(
        &self,
        estimate: EncodeEstimate,
        token: &CancellationToken,
    ) -> Result<EncodeLease> {
        let bytes = estimate.scratch_bytes.saturating_add(estimate.output_bytes);
        let charge = self.encode.acquire(bytes, token).await?;
        let worker = tokio::select! {
            biased;
            _ = token.cancelled() => return error::LogicalTableExportCancelledSnafu.fail(),
            permit = self.workers.clone().acquire_owned() => permit.map_err(|_| {
                error::UnexpectedSnafu { violated: "export encode workers closed" }.build()
            })?,
        };
        Ok(EncodeLease { charge, worker })
    }

    /// Returns an empty charge for the encoded bytes one open file retains.
    pub(crate) fn output_charge(&self) -> OutputBufferCharge {
        OutputBufferCharge(ByteCharge::empty(&self.output))
    }

    #[cfg(test)]
    fn in_use(&self) -> (usize, usize, usize) {
        (
            self.batches.in_use(),
            self.encode.in_use(),
            self.output.in_use(),
        )
    }
}

/// Charge for a scan batch, released when the last slice of the batch is dropped.
#[derive(Clone)]
pub(crate) struct SharedBatchPermit {
    _charge: Arc<ByteCharge>,
}

/// Rows with the charge that covers their backing memory.
pub(crate) struct ChargedBatch {
    pub(crate) batch: RecordBatch,
    pub(crate) permit: SharedBatchPermit,
}

/// Upper bounds for the memory one row group needs while it is encoded.
#[derive(Clone, Copy, Debug)]
pub(crate) struct EncodeEstimate {
    pub(crate) scratch_bytes: usize,
    pub(crate) output_bytes: usize,
}

/// One encode worker with its working memory.
pub(crate) struct EncodeLease {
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
            encoded_bytes <= charge.bytes,
            error::LogicalTableExportResourceSnafu {
                reason: "encoded row group exceeds its reservation"
            }
        );
        charge.try_resize(encoded_bytes);
        Ok(EncodedPermit { _charge: charge })
    }
}

/// Charge for an encoded row group until its file accounts for the bytes.
struct EncodedPermit {
    _charge: ByteCharge,
}

/// Charge for the encoded bytes one open file retains, in its pack buffer or in
/// an unfinished upload part.
pub(crate) struct OutputBufferCharge(ByteCharge);

impl OutputBufferCharge {
    /// Takes over the bytes of a written row group, whose file now retains
    /// `retained_bytes`. Releases `permit` even if the output pool is exhausted.
    fn take_over(&mut self, permit: EncodedPermit, retained_bytes: usize) -> Result<()> {
        let charged = self.0.try_resize(retained_bytes);
        drop(permit);
        ensure!(
            charged,
            error::LogicalTableExportResourceSnafu {
                reason: format!(
                    "open export files exceed the output budget of {} bytes",
                    self.0.budget.capacity
                )
            }
        );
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
    released: Notify,
}

impl ByteBudget {
    fn new(capacity: usize) -> Arc<Self> {
        Arc::new(Self {
            capacity,
            used: AtomicUsize::new(0),
            queue: Mutex::new(()),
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
        let acquire = async {
            let _turn = self.queue.lock().await;
            let mut charge = ByteCharge::empty(self);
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

    fn release(&self, bytes: usize) {
        self.used.fetch_sub(bytes, Ordering::AcqRel);
        self.released.notify_one();
    }

    #[cfg(test)]
    fn in_use(&self) -> usize {
        self.used.load(Ordering::Acquire)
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

/// One row group to encode.
pub(crate) struct EncodeJob {
    pub(crate) table_id: TableId,
    pub(crate) encoder: RowGroupEncoder,
    pub(crate) ordinal: usize,
    pub(crate) batches: Vec<ChargedBatch>,
    pub(crate) estimate: EncodeEstimate,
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
        let retained_bytes = file
            .push_encoded(self.group, Some(token))
            .await
            .map_err(|error| map_writer_error(error, &self.path))?;
        output.take_over(self.permit, retained_bytes)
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
        self.tasks.push(common_runtime::spawn_global(run_job(
            self.memory.clone(),
            job,
            self.token.clone(),
        )));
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

    /// Cancels all jobs and waits until they have released their memory.
    pub(crate) async fn abort(mut self) {
        self.token.cancel();
        while self.tasks.next().await.is_some() {}
    }
}

async fn run_job(
    memory: Arc<ExportMemory>,
    job: EncodeJob,
    token: CancellationToken,
) -> Result<CompletedRowGroup> {
    let lease = memory.acquire_encode(job.estimate, &token).await?;
    common_runtime::spawn_blocking_global(move || {
        let (batches, permits): (Vec<_>, Vec<_>) = job
            .batches
            .into_iter()
            .map(|charged| (charged.batch, charged.permit))
            .unzip();
        let group = job
            .encoder
            .encode(job.ordinal, batches, Some(&token))
            .map_err(|error| map_writer_error(error, job.encoder.path()))?;
        drop(permits);
        let permit = lease.into_encoded_permit(group.encoded_bytes)?;
        Ok(CompletedRowGroup {
            table_id: job.table_id,
            path: job.encoder.path().to_string(),
            group,
            permit,
        })
    })
    .await
    .context(error::JoinTaskSnafu)?
}

#[cfg(test)]
mod tests {
    use std::sync::Barrier;
    use std::time::Duration;

    use arrow::array::{ArrayRef, DictionaryArray, Float64Array, Int64Array};
    use arrow::buffer::{Buffer, ScalarBuffer};
    use arrow::compute::{cast, concat_batches};
    use arrow::datatypes::{DataType, Int64Type, UInt32Type};
    use bytes::Bytes;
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
        })
    }

    fn estimate(bytes: usize) -> EncodeEstimate {
        EncodeEstimate {
            scratch_bytes: bytes / 2,
            output_bytes: bytes - bytes / 2,
        }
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

    #[tokio::test]
    async fn tables_sharing_a_batch_charge_it_once() {
        let token = CancellationToken::new();
        let batch = scan_batch(800);
        let size = batch.get_array_memory_size();
        // The batch fills the budget, so no table can be copied out of it.
        let memory = memory(size, 0, 1);
        let parent = memory.admit_batch(&batch, &token).await.unwrap();
        let tables = (0..80)
            .map(|table| {
                let rows = table * 10..(table + 1) * 10;
                memory
                    .slice_or_compact(&batch, rows, &parent, &token)
                    .unwrap()
            })
            .collect::<Vec<_>>();
        drop(parent);
        assert_eq!(memory.in_use().0, size);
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
        let size = batch.get_array_memory_size();
        let memory = memory(2 * size, 0, 1);
        let parent = memory.admit_batch(&batch, &token).await.unwrap();
        let small = memory
            .slice_or_compact(&batch, 7000..7010, &parent, &token)
            .unwrap();
        drop(parent);

        assert_same_rows(&small.batch, &batch.slice(7000, 10));
        assert_eq!(small.batch.schema(), batch.schema());
        // The copy retains neither the rows nor the dictionary of the batch.
        assert_eq!(memory.in_use().0, small.batch.get_array_memory_size());
        assert!(memory.in_use().0 < size / 100, "{}", memory.in_use().0);
        drop(small);
        assert_eq!(memory.in_use().0, 0);
    }

    #[tokio::test]
    async fn two_halves_share_one_charge() {
        let token = CancellationToken::new();
        let batch = scan_batch(800);
        let size = batch.get_array_memory_size();
        let memory = memory(10 * size, 0, 1);
        let parent = memory.admit_batch(&batch, &token).await.unwrap();
        let halves = [0..400, 400..800].map(|rows| {
            memory
                .slice_or_compact(&batch, rows, &parent, &token)
                .unwrap()
        });
        drop(parent);
        assert_eq!(memory.in_use().0, size);
        let [first, second] = halves;
        drop(first);
        assert_eq!(memory.in_use().0, size);
        assert_same_rows(&second.batch, &batch.slice(400, 400));
        drop(second);
        assert_eq!(memory.in_use().0, 0);
    }

    #[tokio::test]
    async fn batch_admission_waits_for_capacity_and_is_cancellable() {
        let token = CancellationToken::new();
        let batch = scan_batch(100);
        let size = batch.get_array_memory_size();
        let memory = memory(size, 0, 1);
        assert!(matches!(
            memory.admit_batch(&scan_batch(1000), &token).await,
            Err(error::Error::LogicalTableExportResource { .. })
        ));

        let first = memory.admit_batch(&batch, &token).await.unwrap();
        let cancelled = CancellationToken::new();
        let mut waiting = Box::pin(memory.admit_batch(&batch, &cancelled));
        assert!(futures::poll!(&mut waiting).is_pending());
        let mut next = Box::pin(memory.admit_batch(&batch, &token));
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
    async fn small_tables_use_free_bytes_while_a_batch_waits() {
        let token = CancellationToken::new();
        let batch = scan_batch(8000);
        let size = batch.get_array_memory_size();
        let memory = memory(2 * size - 1, 0, 1);
        let parent = memory.admit_batch(&batch, &token).await.unwrap();
        let mut waiting = Box::pin(memory.admit_batch(&batch, &token));
        assert!(futures::poll!(&mut waiting).is_pending());

        let small = memory
            .slice_or_compact(&batch, 7000..7010, &parent, &token)
            .unwrap();
        assert_eq!(
            memory.in_use().0,
            size + small.batch.get_array_memory_size()
        );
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
                    let lease = memory
                        .acquire_encode(estimate(bytes), &token)
                        .await
                        .unwrap();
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
        let lease = memory.acquire_encode(estimate(80), &token).await.unwrap();
        let mut next = Box::pin(memory.acquire_encode(estimate(90), &token));
        assert!(futures::poll!(&mut next).is_pending());
        let uploading = lease.into_encoded_permit(10).unwrap();
        let lease = tokio::time::timeout(TIMEOUT, next).await.unwrap().unwrap();
        assert_eq!(memory.in_use().1, 100);
        assert!(matches!(
            lease.into_encoded_permit(91),
            Err(error::Error::LogicalTableExportResource { .. })
        ));
        assert_eq!(memory.in_use().1, 10);
        drop(uploading);

        // A lease cancelled while it waits for the worker returns its memory.
        let worker = memory.acquire_encode(estimate(10), &token).await.unwrap();
        let cancelled = CancellationToken::new();
        let mut waiting = Box::pin(memory.acquire_encode(estimate(10), &cancelled));
        assert!(futures::poll!(&mut waiting).is_pending());
        cancelled.cancel();
        assert!(waiting.await.is_err());
        drop(worker);
        assert_eq!(memory.in_use().1, 0);
    }

    /// Starts encoding two halves of a batch that fills the batch pool. Each half
    /// needs the whole encode pool, so one waits until the other is written.
    async fn encode_two_halves(
        output_bytes: usize,
        batch: &RecordBatch,
        token: &CancellationToken,
    ) -> (Arc<ExportMemory>, RowGroupEncoderPool, RowGroupFile) {
        let size = batch.get_array_memory_size();
        let memory = ExportMemory::new(ExportMemoryLimits {
            batch_bytes: size,
            encode_bytes: 4 * size,
            output_bytes,
            encode_workers: 2,
        });
        let (file, encoder) = open(&memory_store(), "t", 1).await;
        let parent = memory.admit_batch(batch, token).await.unwrap();
        // Hold the full encode budget while submitting both jobs so neither can
        // finish and get reaped by the second `submit`.
        let hold = memory
            .acquire_encode(estimate(4 * size), token)
            .await
            .unwrap();
        let mut pool = RowGroupEncoderPool::new(memory.clone(), 2, token);
        let half = batch.num_rows() / 2;
        for ordinal in 0..2 {
            let rows = ordinal * half..(ordinal + 1) * half;
            let charged = memory
                .slice_or_compact(batch, rows, &parent, token)
                .unwrap();
            let job = EncodeJob {
                table_id: 1,
                encoder: encoder.clone(),
                ordinal,
                batches: vec![charged],
                estimate: estimate(4 * size),
            };
            assert!(matches!(pool.submit(job).await, Ok(None)));
        }
        drop(hold);
        (memory, pool, file)
    }

    #[tokio::test]
    async fn halves_of_a_batch_that_fills_the_pool_are_both_written() {
        let token = CancellationToken::new();
        let batch = int_batch(0, 1000);
        let size = batch.get_array_memory_size();
        let (memory, mut pool, mut file) = encode_two_halves(1 << 20, &batch, &token).await;
        let mut output = memory.output_charge();
        tokio::time::timeout(TIMEOUT, async {
            let done = pool.next_completed().await.unwrap().unwrap();
            // The waiting half still pins the whole batch.
            assert_eq!(memory.in_use().0, size);
            assert!(pool.try_reap().unwrap().is_none());
            done.write_to(&mut file, &mut output, &token).await.unwrap();
            let done = pool.next_completed().await.unwrap().unwrap();
            done.write_to(&mut file, &mut output, &token).await.unwrap();
        })
        .await
        .unwrap();
        assert_eq!(file.next_ordinal(), 2);
        assert!(memory.in_use().2 > 0);
        file.finish(None).await.unwrap();
        drop(output);
        assert_eq!(memory.in_use(), (0, 0, 0));
    }

    #[tokio::test]
    async fn exhausted_output_pool_fails_the_file_but_not_the_encoders() {
        let token = CancellationToken::new();
        let batch = int_batch(0, 1000);
        let (memory, mut pool, mut file) = encode_two_halves(1, &batch, &token).await;
        let mut output = memory.output_charge();
        tokio::time::timeout(TIMEOUT, async {
            let done = pool.next_completed().await.unwrap().unwrap();
            assert!(matches!(
                done.write_to(&mut file, &mut output, &token).await,
                Err(error::Error::LogicalTableExportResource { .. })
            ));
            // The other half gets the encode memory of the failed one.
            drop(pool.next_completed().await.unwrap().unwrap());
        })
        .await
        .unwrap();
        file.abort().await.unwrap();
        assert_eq!(memory.in_use(), (0, 0, 0));
    }

    /// Exports `batches` as the row groups of one table, consuming results while it
    /// waits for anything else, as the module requires of a coordinator.
    async fn export_one_table(
        memory: Arc<ExportMemory>,
        store: ObjectStore,
        path: String,
        parallelism: usize,
        batches: Vec<RecordBatch>,
    ) {
        let token = CancellationToken::new();
        let reorders = 2 * parallelism;
        let (mut file, encoder) = open(&store, &path, reorders).await;
        let mut output = memory.output_charge();
        let mut pool = RowGroupEncoderPool::new(memory.clone(), parallelism, &token);
        for (ordinal, batch) in batches.into_iter().enumerate() {
            let permit = {
                let admission = memory.admit_batch(&batch, &token);
                tokio::pin!(admission);
                loop {
                    let can_submit = ordinal <= file.next_ordinal() + reorders;
                    tokio::select! {
                        permit = &mut admission, if can_submit => break permit.unwrap(),
                        Ok(Some(done)) = pool.next_completed() => {
                            done.write_to(&mut file, &mut output, &token).await.unwrap();
                        }
                    }
                }
            };
            let job = EncodeJob {
                table_id: 1,
                encoder: encoder.clone(),
                ordinal,
                estimate: estimate(2 * batch.get_array_memory_size()),
                batches: vec![ChargedBatch { batch, permit }],
            };
            if let Some(done) = pool.submit(job).await.unwrap() {
                done.write_to(&mut file, &mut output, &token).await.unwrap();
            }
        }
        while let Some(done) = pool.next_completed().await.unwrap() {
            assert_eq!(done.table_id, 1);
            done.write_to(&mut file, &mut output, &token).await.unwrap();
        }
        file.finish(None).await.unwrap();
    }

    /// Column memory whose release waits for the other parties of the barrier. The
    /// encoder releases a batch right after encoding it, on its blocking thread.
    struct WaitOnRelease(Buffer, Arc<Barrier>);

    impl AsRef<[u8]> for WaitOnRelease {
        fn as_ref(&self) -> &[u8] {
            &self.0
        }
    }

    impl Drop for WaitOnRelease {
        fn drop(&mut self) {
            self.1.wait();
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn one_table_encodes_on_all_workers() {
        const WORKERS: usize = 4;
        const ROWS: usize = 1000;
        let memory = memory(1 << 30, 1 << 30, WORKERS);
        let store = memory_store();
        let expected = (0..WORKERS)
            .map(|ordinal| int_batch(ordinal, ROWS))
            .collect::<Vec<_>>();
        // No encoder gets past its row group until all workers are encoding one.
        let barrier = Arc::new(Barrier::new(WORKERS));
        let batches = expected
            .iter()
            .map(|batch| {
                let values = batch.column(0).as_primitive::<Int64Type>().values();
                let values = WaitOnRelease(values.inner().clone(), barrier.clone());
                let values = Buffer::from(Bytes::from_owner(values));
                let values = Int64Array::new(ScalarBuffer::new(values, 0, ROWS), None);
                RecordBatch::try_new(batch.schema(), vec![Arc::new(values)]).unwrap()
            })
            .collect();
        let export = export_one_table(memory.clone(), store.clone(), "t".into(), WORKERS, batches);
        tokio::time::timeout(TIMEOUT, export).await.unwrap();

        let expected = concat_batches(&expected[0].schema(), &expected).unwrap();
        assert!(read(&store, "t").await == expected);
        assert_eq!(memory.in_use(), (0, 0, 0));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_exports_share_a_tight_budget() {
        const ROWS: usize = 1000;
        let size = int_batch(0, ROWS).get_array_memory_size();
        // Room for a single batch and a single encoder at a time. An export that
        // does not consume its results blocks the others.
        let memory = memory(size, 2 * size, 4);
        let store = memory_store();
        let exports = (0..4).map(|export| {
            tokio::spawn(export_one_table(
                memory.clone(),
                store.clone(),
                format!("t{export}"),
                2,
                (0..6).map(|ordinal| int_batch(ordinal, ROWS)).collect(),
            ))
        });
        let exports = futures::future::try_join_all(exports);
        tokio::time::timeout(TIMEOUT, exports)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(memory.in_use(), (0, 0, 0));
        for export in 0..4 {
            assert_eq!(
                read(&store, &format!("t{export}")).await.num_rows(),
                6 * ROWS
            );
        }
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
        let permit = memory.admit_batch(&batch, &token).await.unwrap();
        let job = EncodeJob {
            table_id: 1,
            encoder,
            ordinal: 0,
            batches: vec![ChargedBatch { batch, permit }],
            estimate: estimate(100),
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
        let blocker = memory.acquire_encode(estimate(100), &token).await.unwrap();
        let mut pool = RowGroupEncoderPool::new(memory.clone(), 1, &token);
        let batch = int_batch(0, 10);
        let permit = memory.admit_batch(&batch, &token).await.unwrap();
        let job = EncodeJob {
            table_id: 1,
            encoder,
            ordinal: 0,
            batches: vec![ChargedBatch { batch, permit }],
            estimate: estimate(100),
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
