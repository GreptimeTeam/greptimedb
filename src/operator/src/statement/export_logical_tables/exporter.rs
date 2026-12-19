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

//! Writes one unordered physical scan to one Parquet file per logical table.
//!
//! Rows of a table may appear anywhere in the scan, so no file can be finished before
//! the scan ends. Keeping a file open for every table is no option either, since each
//! one may retain several upload parts. A table therefore starts without a file:
//!
//! ```text
//!                   buffer is full, a file can be opened
//!  Accumulating ──────────────────────────────────────────▶ Streaming
//!       │                                                       ▲
//!       │ buffer is full, no file can be opened                 │ scan has ended
//!       │ memory is exhausted                                   │
//!       └─────────────────────────▶ Spilled ────────────────────┘
//! ```
//!
//! Full buffers of a `Streaming` table become row groups right away, and all encode
//! workers may work on the same table. Full buffers of a `Spilled` table go to a
//! temporary file. Once the scan has ended, a table whose rows fit in one row group is
//! written by a single task. The rows of other `Spilled` tables are split into row
//! groups by their sizes alone, and the encode workers read them back, for all such
//! tables at once.
//!
//! The export waits for others to release batch memory only after it has encoded or
//! spilled all of its own buffers. See [`ExportMemory`] for the other pools.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;
use std::task::Poll;
use std::vec;

use arrow::array::RecordBatch;
use arrow::datatypes::Schema;
use common_datasource::parquet_row_group::{RowGroupEncoder, RowGroupFile};
use common_datasource::parquet_writer::ParquetWriterLimits;
use common_recordbatch::SendableRecordBatchStream;
use common_telemetry::warn;
use datafusion::execution::DiskManager;
use datafusion_common::config::SpillCompression;
use futures::StreamExt;
use futures::stream::{FuturesOrdered, FuturesUnordered};
use parking_lot::Mutex;
use snafu::{OptionExt, ResultExt, ensure};
use store_api::metric_engine_consts::DATA_SCHEMA_TABLE_ID_COLUMN_NAME as TABLE_ID;
use table::metadata::TableId;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use crate::error::{self, Result};
use crate::statement::export_logical_tables::demux::{
    DemuxedBatch, PartitionDemuxer, RowGroupSize, TableRows,
};
use crate::statement::export_logical_tables::memory::{
    ChargedBatch, CompletedRowGroup, EncodeEstimate, EncodeInput, EncodeJob, EncodeReservation,
    ExportMemory, OutputBufferCharge, RowGroupEncoderPool, SharedBatchPermit, batch_memory_size,
};
use crate::statement::export_logical_tables::spill::{SpillBucket, SpillBuckets, SpillExtent};
use crate::statement::export_logical_tables::writers::retain_error;
use crate::statement::export_logical_tables::{
    LogicalExportDestination, LogicalTableExportLimits, LogicalTableExportSummary,
    LogicalTableProjection, check_cancelled, map_writer_error,
};

/// Rows of one table that wait in memory for a complete row group.
#[derive(Default)]
struct RowBuffer {
    rows: Vec<ChargedBatch>,
    size: RowGroupSize,
}

impl RowBuffer {
    fn push(&mut self, rows: ChargedBatch, size: RowGroupSize) {
        self.rows.push(rows);
        self.size = self.size + size;
    }
}

/// Where the full buffers of a table go, see the module documentation.
#[derive(Default)]
enum TableState {
    #[default]
    Accumulating,
    Streaming(StreamingTable),
    Spilled(SpilledTable),
}

struct SpilledTable {
    bucket: usize,
    extents: Vec<SpillExtent>,
}

struct StreamingTable {
    file: SharedFile,
    encoder: RowGroupEncoder,
    /// Row groups handed to encoders, which is the next ordinal.
    submitted: usize,
    /// Row groups appended to the file.
    written: usize,
    /// Set once all rows are submitted.
    complete: bool,
}

#[derive(Default)]
struct TableProgress {
    buffer: RowBuffer,
    state: TableState,
}

/// A file with the reservation for the bytes it retains.
struct OpenFile {
    file: RowGroupFile,
    output: OutputBufferCharge,
    path: String,
}

/// Writers of one table take turns on its file. The task that closes or aborts the
/// file takes it out.
type SharedFile = Arc<tokio::sync::Mutex<Option<OpenFile>>>;

impl OpenFile {
    /// Publishes the file if `written` succeeded, and aborts it otherwise.
    async fn close(
        mut self,
        written: Result<()>,
        token: &CancellationToken,
    ) -> Result<OutputBufferCharge> {
        let finished = match written {
            Ok(()) => self
                .file
                .finish(Some(token))
                .await
                .map_err(|error| map_writer_error(error, &self.path)),
            Err(error) => Err(error),
        };
        match finished {
            Ok(()) => Ok(self.output),
            Err(error) => {
                self.abort().await;
                Err(error)
            }
        }
    }

    async fn abort(self) {
        if let Err(error) = self.file.abort().await {
            warn!(error; "Failed to abort Metric export file");
        }
    }
}

/// Coordinates the export of one physical scan.
pub(crate) struct TableExporter {
    tables: Arc<BTreeMap<TableId, LogicalTableProjection>>,
    destination: LogicalExportDestination,
    input_batch_bytes: usize,
    writer_limits: ParquetWriterLimits,
    /// A buffer that reaches any of these sizes is a complete row group.
    row_group: RowGroupSize,
    memory: Arc<ExportMemory>,
    demuxer: Arc<PartitionDemuxer>,
    spill: SpillBuckets,
    /// Buckets whose tables are all submitted, until no job reads them anymore.
    retiring_buckets: Vec<Arc<SpillBucket>>,
    /// Deletions of retired buckets.
    deletions: FuturesUnordered<JoinHandle<()>>,
    /// Splits of scan batches, with the table watermark of the scan after each batch.
    splits: FuturesOrdered<JoinHandle<Result<(DemuxedBatch, TableId)>>>,
    /// The scan has returned all rows of the tables below.
    watermark: TableId,
    /// Tables that have no rows so far.
    empty: BTreeSet<TableId>,
    /// Tables that have rows and whose file is not being closed yet.
    progress: HashMap<TableId, TableProgress>,
    encoders: RowGroupEncoderPool,
    /// Appends of encoded row groups, with the next ordinal of the file after each.
    writes: FuturesUnordered<JoinHandle<Result<(TableId, usize)>>>,
    /// Tasks that end with a published file.
    closes: FuturesUnordered<JoinHandle<Result<OutputBufferCharge>>>,
    /// Keeps one file available to this export whatever other exports hold. It is empty
    /// only while an open file has a spare reservation, which it returns when closed.
    spare_output: Option<OutputBufferCharge>,
    /// Bytes that a file of unknown size may retain.
    file_bytes: usize,
    summary: LogicalTableExportSummary,
    token: CancellationToken,
}

impl TableExporter {
    /// Waits until the export may open at least one file, and one more to spill to.
    pub(crate) async fn try_new(
        tables: Arc<BTreeMap<TableId, LogicalTableProjection>>,
        destination: LogicalExportDestination,
        limits: LogicalTableExportLimits,
        memory: Arc<ExportMemory>,
        disk: Arc<DiskManager>,
        compression: SpillCompression,
        cancellation: &CancellationToken,
    ) -> Result<Self> {
        let file_bytes = destination.max_retained_bytes();
        let (spare_output, spill_fds) = memory.reserve_export(file_bytes, cancellation).await?;
        // Several row groups must fit in each pool, even in a small one.
        let row_group = RowGroupSize {
            rows: limits.row_group_rows,
            memory_bytes: limits
                .row_group_memory_bytes
                .min(memory.batch_capacity() / 8),
            value_bytes: limits.conversion_bytes.min(memory.encode_capacity() / 4),
        };
        let token = cancellation.child_token();
        Ok(Self {
            demuxer: Arc::new(PartitionDemuxer::new(
                tables.clone(),
                row_group,
                memory.clone(),
            )),
            empty: tables.keys().copied().collect(),
            tables,
            destination,
            input_batch_bytes: limits.input_batch_bytes,
            writer_limits: limits.writer_limits(),
            row_group,
            spill: SpillBuckets::new(disk, compression, memory.clone(), spill_fds),
            retiring_buckets: Vec::new(),
            deletions: FuturesUnordered::new(),
            splits: FuturesOrdered::new(),
            watermark: 0,
            progress: HashMap::new(),
            encoders: RowGroupEncoderPool::new(memory.clone(), memory.encode_workers(), &token),
            writes: FuturesUnordered::new(),
            closes: FuturesUnordered::new(),
            spare_output: Some(spare_output),
            file_bytes,
            summary: LogicalTableExportSummary::default(),
            memory,
            token,
        })
    }

    /// Exports `stream`. After an error or cancellation, this returns once all I/O has
    /// ended and unfinished files are aborted.
    pub(crate) async fn export(
        self,
        stream: SendableRecordBatchStream,
    ) -> Result<LogicalTableExportSummary> {
        // Dropping the caller cancels the task, which still aborts unfinished files.
        let _cancel_on_drop = self.token.clone().drop_guard();
        common_runtime::spawn_global(self.run(stream))
            .await
            .context(error::JoinTaskSnafu)?
    }

    async fn run(mut self, stream: SendableRecordBatchStream) -> Result<LogicalTableExportSummary> {
        match self.write_tables(stream).await {
            Ok(()) => Ok(self.summary),
            Err(error) => Err(self.abort(error).await),
        }
    }

    async fn write_tables(&mut self, stream: SendableRecordBatchStream) -> Result<()> {
        self.scan(stream).await?;
        let empty = std::mem::take(&mut self.empty);
        // Tables in memory go first, which frees the pool for reading spilled tables.
        self.close_buffered_tables().await?;
        for table_id in empty {
            let input = EncodeInput::Memory(Vec::new());
            self.write_small_table(table_id, input, RowGroupSize::default())
                .await?;
        }
        self.close_spilled_tables().await?;
        while self.finish_one().await? {}
        check_cancelled(&self.token)?;
        ensure!(
            self.summary.files == self.tables.len(),
            error::UnexpectedSnafu {
                violated: "export ended without a file for every table"
            }
        );
        Ok(())
    }

    async fn scan(&mut self, mut stream: SendableRecordBatchStream) -> Result<()> {
        let id_index =
            stream
                .schema()
                .column_index_by_name(TABLE_ID)
                .context(error::UnexpectedSnafu {
                    violated: "physical query omitted __table_id",
                })?;
        while let Some((batch, watermark)) = self.next_batch(&mut stream).await? {
            let bytes = batch_memory_size(&batch);
            ensure!(
                bytes <= self.input_batch_bytes,
                error::LogicalTableExportResourceSnafu {
                    reason: "scan batch exceeds input byte budget"
                }
            );
            let permit = self.admit(bytes).await?;
            while self.splits.len() >= self.memory.encode_workers() {
                self.finish_split().await?;
            }
            let (demuxer, token) = (self.demuxer.clone(), self.token.clone());
            // A split is too short for the blocking pool, whose lock all threads share.
            self.splits
                .push_back(common_runtime::spawn_global(async move {
                    let rows = demuxer.split(batch, id_index, permit, &token)?;
                    Ok((rows, watermark))
                }));
        }
        while !self.splits.is_empty() {
            self.finish_split().await?;
        }
        Ok(())
    }

    /// Returns the next batch with the table watermark of the scan after it.
    async fn next_batch(
        &mut self,
        stream: &mut SendableRecordBatchStream,
    ) -> Result<Option<(RecordBatch, TableId)>> {
        enum Event<B, S> {
            Cancelled,
            Split(S),
            Finished(Result<bool>),
            Batch(B),
        }

        loop {
            let token = self.token.clone();
            let mut splits = std::mem::take(&mut self.splits);
            let event = tokio::select! {
                biased;
                _ = token.cancelled() => Event::Cancelled,
                split = splits.next(), if !splits.is_empty() => Event::Split(split),
                finished = self.finish_one(), if self.is_busy() => Event::Finished(finished),
                batch = stream.next() => Event::Batch(batch),
            };
            self.splits = splits;
            let batch = match event {
                Event::Cancelled => return error::LogicalTableExportCancelledSnafu.fail(),
                Event::Split(split) => {
                    self.append_split(split).await?;
                    continue;
                }
                Event::Finished(finished) => {
                    finished?;
                    continue;
                }
                Event::Batch(batch) => batch,
            };
            let Some(batch) = batch.transpose().context(error::BuildRecordBatchSnafu)? else {
                return Ok(None);
            };
            let watermark = stream.metrics().and_then(|metrics| metrics.table_watermark);
            return Ok(Some((batch.into_df_record_batch(), watermark.unwrap_or(0))));
        }
    }

    /// Waits for the oldest split, and buffers its rows.
    async fn finish_split(&mut self) -> Result<()> {
        let mut splits = std::mem::take(&mut self.splits);
        let split = self.finish_while(async { Ok(splits.next().await) }).await;
        self.splits = splits;
        self.append_split(split?).await
    }

    async fn append_split(
        &mut self,
        split: Option<std::result::Result<Result<(DemuxedBatch, TableId)>, tokio::task::JoinError>>,
    ) -> Result<()> {
        let Some(split) = split else {
            return Ok(());
        };
        let (demuxed, watermark) = split.context(error::JoinTaskSnafu)??;
        self.summary.skipped_rows += demuxed.skipped_rows;
        for rows in demuxed.tables {
            ensure!(
                rows.table_id >= self.watermark,
                error::UnexpectedSnafu {
                    violated: "scan returned rows of a table that it had passed"
                }
            );
            self.summary.rows += rows.size.rows;
            self.empty.remove(&rows.table_id);
            self.append(rows).await?;
        }
        if watermark > self.watermark {
            self.watermark = watermark;
            self.close_passed_tables().await?;
        }
        Ok(())
    }

    /// Closes the files of the tables that the scan has passed. Buffered tables without
    /// room for a file stay in memory, and spilled tables are read back after the scan.
    async fn close_passed_tables(&mut self) -> Result<()> {
        let (mut streaming, mut accumulating) = (Vec::new(), Vec::new());
        for (&table_id, table) in &self.progress {
            match &table.state {
                _ if table_id >= self.watermark => {}
                TableState::Streaming(table) if !table.complete => streaming.push(table_id),
                TableState::Accumulating => accumulating.push(table_id),
                _ => {}
            }
        }
        streaming.sort_unstable();
        for table_id in streaming {
            self.complete(table_id).await?;
        }
        accumulating.sort_unstable();
        for table_id in accumulating {
            let Some(table) = self.progress.get(&table_id) else {
                continue;
            };
            let bytes = self.small_file_bytes(table_id, &table.buffer.size)?;
            let Some(output) = self.reserve_output_while_closing(bytes).await? else {
                break;
            };
            if let Some(table) = self.progress.remove(&table_id) {
                let input = EncodeInput::Memory(table.buffer.rows);
                self.write_reserved_table(table_id, input, table.buffer.size, output)
                    .await?;
            }
        }
        Ok(())
    }

    /// Buffers rows of one table, and hands on the buffer whenever it is full.
    async fn append(&mut self, rows: TableRows) -> Result<()> {
        let TableRows {
            table_id,
            size,
            rows,
        } = rows;
        let buffer = &self.progress.entry(table_id).or_default().buffer;
        if !buffer.rows.is_empty() && (buffer.size + size).exceeds(&self.row_group) {
            self.flush(table_id).await?;
        }
        let buffer = &mut self.progress.entry(table_id).or_default().buffer;
        buffer.push(rows, size);
        if buffer.size.reaches(&self.row_group) {
            self.flush(table_id).await?;
        }
        Ok(())
    }

    /// Writes or spills the buffer of a table, depending on its state.
    async fn flush(&mut self, table_id: TableId) -> Result<()> {
        let state = self.progress.get(&table_id).map(|table| &table.state);
        if matches!(state, Some(TableState::Accumulating))
            && let Some(output) = self.reserve_output_while_closing(self.file_bytes).await?
        {
            self.start_streaming(table_id, output).await?;
        }
        if self.streaming(table_id).is_ok() {
            self.submit(table_id).await
        } else {
            self.spill_buffers(vec![table_id]).await
        }
    }

    /// Reserves a file during the scan. This waits only while files of passed tables are
    /// being closed, since all other files may stay open until the scan ends.
    async fn reserve_output_while_closing(
        &mut self,
        bytes: usize,
    ) -> Result<Option<OutputBufferCharge>> {
        loop {
            let output = self.try_reserve_output(bytes);
            if output.is_some() || !self.is_closing() {
                return Ok(output);
            }
            self.finish_one().await?;
        }
    }

    fn try_reserve_output(&mut self, bytes: usize) -> Option<OutputBufferCharge> {
        self.memory
            .try_reserve_output(bytes)
            .or_else(|| self.spare_output.take())
    }

    /// Returns whether files of passed tables are being closed.
    fn is_closing(&self) -> bool {
        let complete = |table: &TableProgress| matches!(&table.state, TableState::Streaming(table) if table.complete);
        !self.closes.is_empty() || self.progress.values().any(complete)
    }

    /// Returns whether the table has an open file, and opens one for an `Accumulating`
    /// table if the output pool has room.
    async fn try_stream(&mut self, table_id: TableId) -> Result<bool> {
        match self.progress.get(&table_id).map(|table| &table.state) {
            Some(TableState::Streaming(_)) => Ok(true),
            Some(TableState::Accumulating) => {
                let Some(output) = self.try_reserve_output(self.file_bytes) else {
                    return Ok(false);
                };
                self.start_streaming(table_id, output).await?;
                Ok(true)
            }
            _ => Ok(false),
        }
    }

    async fn start_streaming(
        &mut self,
        table_id: TableId,
        output: OutputBufferCharge,
    ) -> Result<()> {
        let (file, encoder) = open_file(
            &self.destination,
            &self.tables,
            table_id,
            self.writer_limits,
            self.max_unwritten_row_groups(),
            output,
        )
        .await?;
        self.progress.entry(table_id).or_default().state = TableState::Streaming(StreamingTable {
            file: Arc::new(tokio::sync::Mutex::new(Some(file))),
            encoder,
            submitted: 0,
            written: 0,
            complete: false,
        });
        Ok(())
    }

    /// Bounds how far encoders may run ahead of the next row group of a file.
    fn max_unwritten_row_groups(&self) -> usize {
        2 * self.memory.encode_workers()
    }

    /// Hands the buffer of a `Streaming` table to an encoder.
    async fn submit(&mut self, table_id: TableId) -> Result<()> {
        let table = self.progress.entry(table_id).or_default();
        let buffer = std::mem::take(&mut table.buffer);
        let input = EncodeInput::Memory(buffer.rows);
        self.submit_row_group(table_id, input, buffer.size).await
    }

    /// Hands the next row group of a `Streaming` table to an encoder.
    async fn submit_row_group(
        &mut self,
        table_id: TableId,
        input: EncodeInput,
        size: RowGroupSize,
    ) -> Result<()> {
        let schema = self.table(table_id)?.schema.clone();
        while self.streaming(table_id)?.unwritten() >= self.max_unwritten_row_groups() {
            self.finish_one().await?;
        }
        let memory = self
            .reserve_encode(encode_estimate(&input, &size, &schema))
            .await?;
        let table = self.streaming(table_id)?;
        let job = EncodeJob {
            table_id,
            encoder: table.encoder.clone(),
            schema,
            ordinal: table.submitted,
            input,
            memory,
        };
        table.submitted += 1;
        if let Some(row_group) = self.encoders.submit(job).await? {
            self.write(row_group)?;
        }
        Ok(())
    }

    async fn reserve_encode(&mut self, estimate: EncodeEstimate) -> Result<EncodeReservation> {
        let (memory, token) = (self.memory.clone(), self.token.clone());
        self.finish_while(async move { memory.reserve_encode(estimate, &token).await })
            .await
    }

    /// Appends a row group to its file in the background.
    fn write(&mut self, row_group: CompletedRowGroup) -> Result<()> {
        let table_id = row_group.table_id;
        let file = self.streaming(table_id)?.file.clone();
        let token = self.token.clone();
        self.writes.push(common_runtime::spawn_global(async move {
            let mut file = file.lock().await;
            let OpenFile { file, output, .. } = file.as_mut().context(error::UnexpectedSnafu {
                violated: "export file was closed before its last row group",
            })?;
            row_group.write_to(file, output, &token).await?;
            Ok((table_id, file.next_ordinal()))
        }));
        Ok(())
    }

    /// Moves the buffers of tables to disk, on up to all encode workers. Each worker
    /// holds a copy of one buffer that is not charged. Returns once all workers are done,
    /// also after an error.
    async fn spill_buffers(&mut self, tables: Vec<TableId>) -> Result<()> {
        let mut buffers = Vec::with_capacity(tables.len());
        for table_id in tables {
            let table = self.progress.entry(table_id).or_default();
            let bucket = match &table.state {
                TableState::Spilled(table) => table.bucket,
                _ => {
                    let bucket = self.spill.assign(table_id);
                    table.state = TableState::Spilled(SpilledTable {
                        bucket,
                        extents: Vec::new(),
                    });
                    bucket
                }
            };
            let buffer = std::mem::take(&mut table.buffer);
            buffers.push((table_id, self.spill.bucket(bucket)?, buffer));
        }
        let workers = buffers.len().min(self.memory.encode_workers());
        let queue = Arc::new(Mutex::new(buffers.into_iter()));
        let workers = (0..workers).map(|_| {
            let (memory, queue, token) = (self.memory.clone(), queue.clone(), self.token.clone());
            async move {
                let worker = memory.acquire_worker(&token).await?;
                common_runtime::spawn_blocking_global(move || {
                    let _worker = worker;
                    let spilled = spill_queue(&queue, &token);
                    if spilled.is_err() {
                        // The other workers end with the buffer they are writing.
                        queue.lock().by_ref().for_each(drop);
                    }
                    spilled
                })
                .await
                .context(error::JoinTaskSnafu)?
            }
        });
        let workers = futures::future::join_all(workers.collect::<Vec<_>>());
        let extents = self
            .finish_while(async move {
                let mut extents = Vec::new();
                let mut first_error = None;
                for spilled in workers.await {
                    match spilled {
                        Ok(spilled) => extents.extend(spilled),
                        Err(error) => retain_error(&mut first_error, error),
                    }
                }
                first_error.map_or(Ok(extents), Err)
            })
            .await?;
        for (table_id, extent) in extents {
            if let Some(table) = self.progress.get_mut(&table_id)
                && let TableState::Spilled(table) = &mut table.state
            {
                table.extents.push(extent);
            }
        }
        Ok(())
    }

    /// Waits for batch memory. If running tasks do not release enough, this spills or
    /// encodes buffers, so that no memory is held once only other exports can help.
    async fn admit(&mut self, bytes: usize) -> Result<SharedBatchPermit> {
        let (memory, token) = (self.memory.clone(), self.token.clone());
        let admission = async move { memory.admit_batch(bytes, &token).await };
        tokio::pin!(admission);
        loop {
            if let Poll::Ready(permit) = futures::poll!(&mut admission) {
                return permit;
            }
            if !self.splits.is_empty() {
                // The rows of finished splits count as buffers that can be released.
                self.finish_split().await?;
            } else if self.is_busy() && !self.should_spill() {
                tokio::select! {
                    biased;
                    permit = &mut admission => return permit,
                    finished = self.finish_one() => finished?,
                };
            } else if !self.release_buffers(bytes).await? {
                return admission.await;
            }
        }
    }

    /// Tables without a file may hold half of the batch pool before they slow down the
    /// encoders. Without a disk to spill to, waiting for encoders is all that is left.
    fn should_spill(&self) -> bool {
        let buffered = self
            .progress
            .values()
            .filter(|table| !matches!(table.state, TableState::Streaming(_)))
            .map(|table| table.buffer.size.memory_bytes)
            .sum::<usize>();
        buffered > self.memory.batch_capacity() / 2 && self.spill.is_enabled()
    }

    /// Releases at least `bytes` of buffers if there are that many. Returns whether
    /// there was anything to release.
    async fn release_buffers(&mut self, bytes: usize) -> Result<bool> {
        let (mut streaming, mut others) = (Vec::new(), Vec::new());
        for (&table_id, table) in &self.progress {
            let size = table.buffer.size.memory_bytes;
            match table.state {
                _ if table.buffer.rows.is_empty() => {}
                TableState::Streaming(_) => streaming.push((size, table_id)),
                _ => others.push((size, table_id)),
            }
        }
        if others.is_empty() {
            // Small row groups are better than spilling a table that has a file.
            for (_, table_id) in &streaming {
                self.submit(*table_id).await?;
            }
            return Ok(!streaming.is_empty());
        }
        // Spilling many buffers at once keeps the number of selections low, and large
        // buffers first keeps the spilled streams long.
        others.sort_unstable_by(|a, b| b.cmp(a));
        let total = others.iter().map(|(size, _)| size).sum::<usize>();
        let spill_enabled = self.spill.is_enabled();
        let target = if spill_enabled {
            bytes.max(total / 2)
        } else {
            bytes
        };
        let mut released = 0;
        let mut streamed = 0;
        let mut spilled = Vec::new();
        for (size, table_id) in others {
            if released >= target {
                break;
            }
            if (size >= self.row_group.memory_bytes / 8 || !spill_enabled)
                && self.try_stream(table_id).await?
            {
                self.submit(table_id).await?;
                released += size;
                streamed += 1;
            } else if spill_enabled {
                released += size;
                spilled.push(table_id);
            } else if spilled.is_empty() {
                spilled.push(table_id);
            }
        }
        if !spill_enabled {
            if streamed > 0 {
                return Ok(true);
            }
            if !streaming.is_empty() {
                for (_, table_id) in &streaming {
                    self.submit(*table_id).await?;
                }
                return Ok(true);
            }
        }
        if !spilled.is_empty() {
            self.spill_buffers(spilled).await?;
        }
        Ok(true)
    }

    /// Closes the files of all tables that did not spill.
    async fn close_buffered_tables(&mut self) -> Result<()> {
        let (mut streaming, mut accumulating) = (Vec::new(), Vec::new());
        for (&table_id, table) in &self.progress {
            match table.state {
                // A table that the scan has passed is closed once its rows are written.
                TableState::Streaming(StreamingTable { complete: true, .. }) => {}
                TableState::Streaming(_) => streaming.push(table_id),
                TableState::Accumulating => accumulating.push(table_id),
                TableState::Spilled(_) => {}
            }
        }
        for table_id in streaming {
            self.complete(table_id).await?;
        }
        for table_id in accumulating {
            if let Some(table) = self.progress.remove(&table_id) {
                let input = EncodeInput::Memory(table.buffer.rows);
                self.write_small_table(table_id, input, table.buffer.size)
                    .await?;
            }
        }
        Ok(())
    }

    /// Writes the spilled tables bucket by bucket. A bucket is deleted once no job reads
    /// it anymore, while the tables of the next ones are written.
    async fn close_spilled_tables(&mut self) -> Result<()> {
        let mut buckets = BTreeMap::<usize, Vec<TableId>>::new();
        for (&table_id, table) in &self.progress {
            if let TableState::Spilled(table) = &table.state {
                buckets.entry(table.bucket).or_default().push(table_id);
            }
        }
        for (bucket, tables) in buckets {
            for table_id in tables {
                self.close_spilled_table(table_id).await?;
            }
            self.retiring_buckets.extend(self.spill.remove(bucket));
            self.retire_finished_buckets();
        }
        Ok(())
    }

    /// Writes a spilled table. Its row groups are planned from the sizes of its rows,
    /// and the jobs that encode them read the spilled rows back.
    async fn close_spilled_table(&mut self, table_id: TableId) -> Result<()> {
        let table = self.progress.remove(&table_id).unwrap_or_default();
        let TableState::Spilled(SpilledTable { bucket, extents }) = table.state else {
            return error::UnexpectedSnafu {
                violated: "logical table has no spilled rows",
            }
            .fail();
        };
        let bucket = self.spill.bucket(bucket)?;
        let mut row_groups = plan_row_groups(extents, table.buffer, &self.row_group);
        if row_groups.len() <= 1 {
            let row_group = row_groups.pop().unwrap_or_default();
            let input = EncodeInput::Spilled {
                bucket,
                extents: row_group.extents,
                tail: row_group.tail,
            };
            return self
                .write_small_table(table_id, input, row_group.size)
                .await;
        }
        let output = self.reserve_output(self.file_bytes).await?;
        self.start_streaming(table_id, output).await?;
        for row_group in row_groups {
            let input = EncodeInput::Spilled {
                bucket: bucket.clone(),
                extents: row_group.extents,
                tail: row_group.tail,
            };
            self.submit_row_group(table_id, input, row_group.size)
                .await?;
        }
        self.complete(table_id).await
    }

    /// Deletes the retiring buckets that no job reads anymore, on the blocking runtime.
    fn retire_finished_buckets(&mut self) {
        let (finished, reading): (Vec<_>, Vec<_>) = std::mem::take(&mut self.retiring_buckets)
            .into_iter()
            .partition(|bucket| Arc::strong_count(bucket) == 1);
        self.retiring_buckets = reading;
        if !finished.is_empty() {
            let deletion = common_runtime::spawn_blocking_global(move || drop(finished));
            self.deletions.push(deletion);
        }
    }

    /// Submits the last rows of a `Streaming` table. Its file is closed once all row
    /// groups are written.
    async fn complete(&mut self, table_id: TableId) -> Result<()> {
        if let Some(table) = self.progress.get(&table_id)
            && !table.buffer.rows.is_empty()
        {
            self.submit(table_id).await?;
        }
        self.streaming(table_id)?.complete = true;
        self.close_if_written(table_id);
        Ok(())
    }

    fn close_if_written(&mut self, table_id: TableId) {
        let Ok(table) = self.streaming(table_id) else {
            return;
        };
        if !table.complete || table.unwritten() > 0 {
            return;
        }
        let file = table.file.clone();
        self.progress.remove(&table_id);
        let token = self.token.clone();
        self.closes.push(common_runtime::spawn_global(async move {
            let file = file.lock().await.take().context(error::UnexpectedSnafu {
                violated: "export file was closed twice",
            })?;
            file.close(Ok(()), &token).await
        }));
    }

    /// Writes a table of at most one row group in one background task.
    async fn write_small_table(
        &mut self,
        table_id: TableId,
        input: EncodeInput,
        size: RowGroupSize,
    ) -> Result<()> {
        let bytes = self.small_file_bytes(table_id, &size)?;
        let output = self.reserve_output(bytes).await?;
        self.write_reserved_table(table_id, input, size, output)
            .await
    }

    /// Bytes that the file of a table of at most one row group retains.
    fn small_file_bytes(&self, table_id: TableId, size: &RowGroupSize) -> Result<usize> {
        let estimate = size.encode_estimate(&self.table(table_id)?.schema);
        Ok(estimate.output_bytes.min(self.file_bytes))
    }

    async fn write_reserved_table(
        &mut self,
        table_id: TableId,
        input: EncodeInput,
        size: RowGroupSize,
        output: OutputBufferCharge,
    ) -> Result<()> {
        while self.closes.len() >= self.memory.encode_workers() {
            self.finish_one().await?;
        }
        let estimate = encode_estimate(&input, &size, &self.table(table_id)?.schema);
        let encode = if size.rows > 0 {
            Some(self.reserve_encode(estimate).await?)
        } else {
            None
        };
        let task = SmallTable {
            table_id,
            tables: self.tables.clone(),
            destination: self.destination.clone(),
            writer_limits: self.writer_limits,
            memory: self.memory.clone(),
            input,
            encode,
            output,
        };
        self.closes
            .push(common_runtime::spawn_global(task.write(self.token.clone())));
        Ok(())
    }

    /// Reserves a file after the scan. This never waits for other exports, since the
    /// spare reservation is back once all own files are closed.
    async fn reserve_output(&mut self, bytes: usize) -> Result<OutputBufferCharge> {
        loop {
            if let Some(output) = self.try_reserve_output(bytes) {
                return Ok(output);
            }
            ensure!(
                self.finish_one().await?,
                error::UnexpectedSnafu {
                    violated: "no export file can be opened"
                }
            );
        }
    }

    /// Returns whether any background task is running.
    fn is_busy(&self) -> bool {
        !(self.encoders.is_empty()
            && self.writes.is_empty()
            && self.closes.is_empty()
            && self.deletions.is_empty())
    }

    /// Waits for one background task and handles its result. Returns `false` if none
    /// is running. This is cancel safe.
    async fn finish_one(&mut self) -> Result<bool> {
        // Jobs release their buckets when they end, before their results are handled.
        self.retire_finished_buckets();
        tokio::select! {
            Some(written) = self.writes.next() => {
                let (table_id, next_ordinal) = written.context(error::JoinTaskSnafu)??;
                if let Ok(table) = self.streaming(table_id) {
                    table.written = table.written.max(next_ordinal);
                    self.close_if_written(table_id);
                }
            }
            Some(closed) = self.closes.next() => {
                let output = closed.context(error::JoinTaskSnafu)??;
                self.summary.files += 1;
                if self.spare_output.is_none() && output.bytes() >= self.file_bytes {
                    self.spare_output = Some(output.into_spare());
                }
            }
            encoded = self.encoders.next_completed(), if !self.encoders.is_empty() => {
                if let Some(row_group) = encoded? {
                    self.write(row_group)?;
                }
            }
            Some(deleted) = self.deletions.next() => deleted.context(error::JoinTaskSnafu)?,
            else => return Ok(false),
        }
        Ok(true)
    }

    /// Awaits `work` while handling background results, which would otherwise keep
    /// their memory. An error in the background is returned after `work` has ended.
    async fn finish_while<T>(&mut self, work: impl Future<Output = Result<T>>) -> Result<T> {
        tokio::pin!(work);
        loop {
            let finished = tokio::select! {
                biased;
                output = &mut work => return output,
                finished = self.finish_one() => finished,
            };
            match finished {
                Ok(true) => {}
                Ok(false) => return work.await,
                Err(error) => {
                    self.token.cancel();
                    let _ = work.await;
                    return Err(error);
                }
            }
        }
    }

    /// Cancels and awaits all tasks, then aborts the open files and deletes the spill
    /// files, which no task reads anymore. Returns the first error that is not a
    /// cancellation.
    async fn abort(mut self, error: error::Error) -> error::Error {
        self.token.cancel();
        let mut first_error = Some(error);
        while let Some(result) = self.splits.next().await {
            if let Err(error) = result.context(error::JoinTaskSnafu).flatten() {
                retain_error(&mut first_error, error);
            }
        }
        for error in self.encoders.abort().await {
            retain_error(&mut first_error, error);
        }
        while let Some(result) = self.writes.next().await {
            if let Err(error) = result.context(error::JoinTaskSnafu).flatten() {
                retain_error(&mut first_error, error);
            }
        }
        while let Some(result) = self.closes.next().await {
            if let Err(error) = result.context(error::JoinTaskSnafu).flatten() {
                retain_error(&mut first_error, error);
            }
        }
        for table in self.progress.into_values() {
            if let TableState::Streaming(table) = table.state
                && let Some(file) = table.file.lock().await.take()
            {
                file.abort().await;
            }
        }
        let buckets = (self.spill, self.retiring_buckets);
        let removed = common_runtime::spawn_blocking_global(move || drop(buckets));
        if let Err(error) = removed.await.context(error::JoinTaskSnafu) {
            retain_error(&mut first_error, error);
        }
        while let Some(result) = self.deletions.next().await {
            if let Err(error) = result.context(error::JoinTaskSnafu) {
                retain_error(&mut first_error, error);
            }
        }
        first_error.unwrap_or_else(|| error::LogicalTableExportCancelledSnafu.build())
    }

    fn table(&self, table_id: TableId) -> Result<&LogicalTableProjection> {
        self.tables.get(&table_id).context(error::UnexpectedSnafu {
            violated: "unknown logical table",
        })
    }

    fn streaming(&mut self, table_id: TableId) -> Result<&mut StreamingTable> {
        match self
            .progress
            .get_mut(&table_id)
            .map(|table| &mut table.state)
        {
            Some(TableState::Streaming(table)) => Ok(table),
            _ => error::UnexpectedSnafu {
                violated: "logical table has no open file",
            }
            .fail(),
        }
    }
}

/// Writes buffers from `queue` until it is empty, and returns where they are.
fn spill_queue(
    queue: &Mutex<vec::IntoIter<(TableId, Arc<SpillBucket>, RowBuffer)>>,
    token: &CancellationToken,
) -> Result<Vec<(TableId, SpillExtent)>> {
    // The queue is locked only for the call of the closure.
    std::iter::from_fn(|| queue.lock().next())
        .map(|(table_id, bucket, buffer)| {
            check_cancelled(token)?;
            Ok((table_id, bucket.write(buffer.rows, buffer.size)?))
        })
        .collect()
}

/// Rows of a spilled table that go to one row group.
#[derive(Default)]
struct PlannedRowGroup {
    extents: Vec<SpillExtent>,
    tail: Vec<ChargedBatch>,
    size: RowGroupSize,
}

/// Splits the spilled rows of a table and its buffer into row groups, in order. Each
/// row group is read back one extent at a time, so only its rows and values bound it.
fn plan_row_groups(
    extents: Vec<SpillExtent>,
    buffer: RowBuffer,
    limits: &RowGroupSize,
) -> Vec<PlannedRowGroup> {
    let mut row_groups = Vec::new();
    for extent in extents {
        next_row_group(&mut row_groups, extent.size, limits)
            .extents
            .push(extent);
    }
    if !buffer.rows.is_empty() {
        next_row_group(&mut row_groups, buffer.size, limits).tail = buffer.rows;
    }
    row_groups
}

/// Adds rows of `size` to the last row group if they fit, and to a new one otherwise.
fn next_row_group<'a>(
    row_groups: &'a mut Vec<PlannedRowGroup>,
    size: RowGroupSize,
    limits: &RowGroupSize,
) -> &'a mut PlannedRowGroup {
    let fits = row_groups.last().is_some_and(|row_group| {
        let total = row_group.size + size;
        total.rows <= limits.rows && total.value_bytes <= limits.value_bytes
    });
    if !fits {
        row_groups.push(PlannedRowGroup::default());
    }
    let last = row_groups.len() - 1;
    let row_group = &mut row_groups[last];
    row_group.size = row_group.size + size;
    row_group
}

/// Estimates the memory to encode `input`, whose rows have `size`, with a logical
/// `schema`. Spilled rows are read back one extent at a time.
fn encode_estimate(input: &EncodeInput, size: &RowGroupSize, schema: &Schema) -> EncodeEstimate {
    let mut estimate = size.encode_estimate(schema);
    estimate.scratch_bytes = estimate.scratch_bytes.saturating_add(input.read_bytes());
    estimate
}

impl StreamingTable {
    /// Returns how many row groups are submitted but not in the file yet.
    fn unwritten(&self) -> usize {
        self.submitted - self.written
    }
}

async fn open_file(
    destination: &LogicalExportDestination,
    tables: &BTreeMap<TableId, LogicalTableProjection>,
    table_id: TableId,
    limits: ParquetWriterLimits,
    max_pending_reorders: usize,
    output: OutputBufferCharge,
) -> Result<(OpenFile, RowGroupEncoder)> {
    let table = tables.get(&table_id).context(error::UnexpectedSnafu {
        violated: "unknown logical table",
    })?;
    let (file, encoder) = destination
        .open(table_id, table, limits, max_pending_reorders)
        .await?;
    let path = encoder.path().to_owned();
    Ok((OpenFile { file, output, path }, encoder))
}

/// A table of at most one row group.
struct SmallTable {
    table_id: TableId,
    tables: Arc<BTreeMap<TableId, LogicalTableProjection>>,
    destination: LogicalExportDestination,
    writer_limits: ParquetWriterLimits,
    memory: Arc<ExportMemory>,
    input: EncodeInput,
    /// Set unless the table is empty.
    encode: Option<EncodeReservation>,
    output: OutputBufferCharge,
}

impl SmallTable {
    async fn write(self, token: CancellationToken) -> Result<OutputBufferCharge> {
        check_cancelled(&token)?;
        let (mut file, encoder) = open_file(
            &self.destination,
            &self.tables,
            self.table_id,
            self.writer_limits,
            0,
            self.output,
        )
        .await?;
        let written = async {
            let Some(memory) = self.encode else {
                return Ok(());
            };
            let job = EncodeJob {
                table_id: self.table_id,
                encoder,
                schema: self.tables[&self.table_id].schema.clone(),
                ordinal: 0,
                input: self.input,
                memory,
            };
            job.run(self.memory, token.clone())
                .await?
                .write_to(&mut file.file, &mut file.output, &token)
                .await
        }
        .await;
        file.close(written, &token).await
    }
}

#[cfg(test)]
mod tests {
    use std::panic::{AssertUnwindSafe, catch_unwind};
    use std::path::Path;
    use std::pin::Pin;
    use std::sync::Barrier;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use arrow::array::{
        Array, ArrayRef, DictionaryArray, Float64Array, Int64Array, ListArray, StringArray,
        StructArray, TimestampMillisecondArray, UInt32Array,
    };
    use arrow::buffer::{Buffer, NullBuffer, OffsetBuffer, ScalarBuffer};
    use arrow::compute::{concat_batches, take_record_batch};
    use arrow::datatypes::{DataType, Field, Fields, SchemaRef, TimeUnit, UInt32Type};
    use arrow::row::{RowConverter, SortField};
    use bytes::Bytes;
    use common_datasource::packed_snapshot::{PACK_INDEX_FILE, PackIndex};
    use common_datasource::packed_writer::{
        FS_WRITE_BYTES, MAX_RETAINED_BYTES, PackedWriter, PackedWriterRef, WRITE_BYTES,
    };
    use common_recordbatch::adapter::RecordBatchStreamAdapter;
    use datafusion::execution::disk_manager::{DiskManagerBuilder, DiskManagerMode};
    use datafusion::execution::{SpillFile, SpillWriter, TempFileFactory};
    use datafusion::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    use datafusion::parquet::basic::Encoding;
    use futures::Stream;
    use object_store::ObjectStore;
    use object_store::layers::mock::{Metadata, MockLayerBuilder, MockWriterFactory, oio};

    use super::*;
    use crate::statement::export_database::RequestPack;
    use crate::statement::export_logical_tables::memory::{EXPORT_FDS, ExportMemoryLimits};
    use crate::statement::export_logical_tables::spill::spill_compression;
    use crate::statement::export_logical_tables::tests::{AMPLE, TestResources, stream, table};
    use crate::statement::export_logical_tables::{LogicalTableExport, expand_export_batch};

    const TIMEOUT: Duration = Duration::from_secs(120);
    const KIB: usize = 1024;
    const PHYSICAL_TABLE: TableId = 1024;
    /// Rows of this table are in the scan, but the table is not exported.
    const SKIPPED_TABLE: TableId = 5;

    /// Deterministic pseudo-random numbers.
    struct Random(u64);

    impl Random {
        fn below(&mut self, bound: usize) -> usize {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            (self.0 % bound as u64) as usize
        }
    }

    fn list(item: DataType) -> DataType {
        DataType::List(Arc::new(Field::new("item", item, true)))
    }

    fn histogram_fields() -> Fields {
        Fields::from(vec![
            Field::new("count", DataType::Int64, true),
            Field::new("buckets", list(DataType::Float64), true),
        ])
    }

    /// Exports `tables` tables, of which every third one has nested columns.
    fn unit(tables: u32) -> LogicalTableExport {
        let timestamp = DataType::Timestamp(TimeUnit::Millisecond, None);
        let ts = Field::new("ts", timestamp, false);
        let host = Field::new("host", DataType::Utf8, true);
        let value = Field::new("value", DataType::Float64, true);
        let labels = Field::new("labels", list(DataType::Utf8), true);
        let histogram = Field::new("histogram", DataType::Struct(histogram_fields()), true);
        let physical = [
            Field::new(TABLE_ID, DataType::UInt32, false),
            ts.clone(),
            host.clone(),
            value.clone(),
            labels.clone(),
            histogram.clone(),
        ];
        let logical = (PHYSICAL_TABLE + 1..=PHYSICAL_TABLE + tables)
            .map(|id| {
                let fields = if id % 3 == 0 {
                    vec![histogram.clone(), ts.clone(), labels.clone(), host.clone()]
                } else {
                    vec![host.clone(), value.clone(), ts.clone()]
                };
                table(id, &format!("t{id}"), fields, false)
            })
            .collect::<Vec<_>>();
        let physical = table(PHYSICAL_TABLE, "physical", physical.to_vec(), true);
        LogicalTableExport::try_new(physical, &logical).unwrap()
    }

    /// Like [`unit`], with all files in `directory`.
    fn unit_in(directory: &str, tables: u32) -> LogicalTableExport {
        let mut unit = unit(tables);
        let tables = Arc::get_mut(&mut unit.logical_tables).unwrap();
        for table in tables.values_mut() {
            table.output.path = format!("{directory}/{}", table.output.path);
        }
        unit
    }

    fn dictionary(values: Vec<Option<String>>) -> ArrayRef {
        let values = values.iter().map(|value| value.as_deref());
        Arc::new(values.collect::<DictionaryArray<UInt32Type>>())
    }

    fn list_array(
        random: &mut Random,
        rows: usize,
        values: impl FnOnce(&mut Random, usize) -> ArrayRef,
    ) -> ArrayRef {
        let lengths = (0..rows).map(|_| random.below(4)).collect::<Vec<_>>();
        let nulls = (0..rows).map(|_| random.below(5) > 0).collect::<Vec<_>>();
        let values = values(random, lengths.iter().sum());
        Arc::new(ListArray::new(
            Arc::new(Field::new("item", values.data_type().clone(), true)),
            OffsetBuffer::from_lengths(lengths),
            values,
            Some(NullBuffer::from(nulls)),
        ))
    }

    fn doubles(random: &mut Random, rows: usize) -> ArrayRef {
        let value = |_| match random.below(8) {
            0 => None,
            1 => Some(f64::NAN),
            _ => Some(random.below(1000) as f64 / 4.0),
        };
        Arc::new((0..rows).map(value).collect::<Float64Array>())
    }

    /// Returns a scan batch with a row for each of `ids`. Like in a real scan, strings
    /// are dictionaries. Several rows may be equal.
    fn scan_batch(random: &mut Random, ids: Vec<TableId>) -> RecordBatch {
        let rows = ids.len();
        let strings = |random: &mut Random, rows: usize| {
            let value = |_| match random.below(10) {
                0 => None,
                1 => Some(String::new()),
                value => Some(format!("host-{value}-{}", "x".repeat(value * 3))),
            };
            dictionary((0..rows).map(value).collect())
        };
        let ts = (0..rows).map(|_| random.below(100_000) as i64);
        let ts = TimestampMillisecondArray::from_iter_values(ts);
        let counts = (0..rows).map(|row| (row % 7 != 0).then_some(row as i64));
        let counts = Arc::new(counts.collect::<Int64Array>()) as ArrayRef;
        let buckets = list_array(random, rows, doubles);
        let nulls = (0..rows).map(|_| random.below(4) > 0).collect::<Vec<_>>();
        let histograms = StructArray::new(
            histogram_fields(),
            vec![counts, buckets],
            Some(NullBuffer::from(nulls)),
        );
        RecordBatch::try_from_iter_with_nullable([
            (
                TABLE_ID,
                Arc::new(UInt32Array::from(ids)) as ArrayRef,
                false,
            ),
            ("ts", Arc::new(ts), false),
            ("host", strings(random, rows), true),
            ("value", doubles(random, rows), true),
            ("labels", list_array(random, rows, strings), true),
            ("histogram", Arc::new(histograms), true),
        ])
        .unwrap()
    }

    /// Returns batches in which rows of the first `tables` tables and of a table that
    /// is not exported alternate in short runs.
    fn interleaved(seed: u64, batches: usize, rows: usize, tables: usize) -> Vec<RecordBatch> {
        let mut random = Random(seed);
        (0..batches)
            .map(|_| {
                let mut ids = Vec::with_capacity(rows);
                while ids.len() < rows {
                    let id = match random.below(20) {
                        0 => SKIPPED_TABLE,
                        _ => PHYSICAL_TABLE + 1 + random.below(tables) as u32,
                    };
                    let run = 1 + random.below(12);
                    ids.extend(std::iter::repeat_n(id, run.min(rows - ids.len())));
                }
                scan_batch(&mut random, ids)
            })
            .collect()
    }

    /// Where an export goes, and how its tables are read back.
    struct Output {
        store: ObjectStore,
        pack: Option<PackedWriterRef>,
    }

    impl Output {
        fn new(store: ObjectStore, packed: bool) -> Self {
            let pack = packed.then(|| PackedWriter::new(store.clone()).unwrap());
            Self { store, pack }
        }

        fn in_memory(packed: bool) -> Self {
            Self::new(memory_store(), packed)
        }

        fn destination(&self) -> LogicalExportDestination {
            match &self.pack {
                Some(writer) => LogicalExportDestination::Packed {
                    writer: writer.clone(),
                    written: Arc::default(),
                },
                None => LogicalExportDestination::Object(self.store.clone()),
            }
        }

        /// Asserts that every table of `unit` has the rows that `scan` has for it, with
        /// the same multiplicity.
        async fn assert_tables(&self, unit: &LogicalTableExport, scan: &[RecordBatch]) {
            let index = match &self.pack {
                Some(pack) => {
                    if !self.store.exists(PACK_INDEX_FILE).await.unwrap() {
                        pack.finish(&CancellationToken::new()).await.unwrap();
                    }
                    let index = self.store.read(PACK_INDEX_FILE).await.unwrap();
                    let index = serde_json::from_slice::<PackIndex>(&index.to_bytes()).unwrap();
                    let names = unit
                        .logical_tables
                        .values()
                        .map(|table| table.name.as_str());
                    index.validate_membership(names).unwrap();
                    Some(index)
                }
                None => None,
            };
            for (&table_id, table) in unit.logical_tables.iter() {
                let bytes = match &index {
                    Some(index) => {
                        let entry = index.tables.iter().find(|t| t.table_name == table.name);
                        let entry = entry.unwrap();
                        let range = entry.offset..entry.offset + entry.length;
                        self.store
                            .read_with(&entry.object)
                            .range(range)
                            .await
                            .unwrap()
                    }
                    None => self.store.read(&table.output.path).await.unwrap(),
                };
                let reader = ParquetRecordBatchReaderBuilder::try_new(bytes.to_bytes()).unwrap();
                assert_eq!(reader.schema().fields(), table.schema.fields());
                let written = reader
                    .build()
                    .unwrap()
                    .collect::<std::result::Result<Vec<_>, _>>()
                    .unwrap();
                let expected = rows_of(scan, table_id, table);
                assert!(
                    multiset(&table.schema, &written) == multiset(&table.schema, &expected),
                    "wrong rows in {}",
                    table.name
                );
            }
        }
    }

    fn memory_store() -> ObjectStore {
        ObjectStore::new(object_store::services::Memory::default()).unwrap()
    }

    /// Selects the rows of one table without the code under test.
    fn rows_of(
        scan: &[RecordBatch],
        table_id: TableId,
        table: &LogicalTableProjection,
    ) -> Vec<RecordBatch> {
        scan.iter()
            .map(|batch| {
                let ids = batch[TABLE_ID]
                    .as_any()
                    .downcast_ref::<UInt32Array>()
                    .unwrap();
                let rows = (0..ids.len() as u32).filter(|row| ids.value(*row as usize) == table_id);
                let rows = take_record_batch(batch, &UInt32Array::from_iter_values(rows)).unwrap();
                let rows = rows.project(&table.projection).unwrap();
                expand_export_batch(&rows, table.schema.clone()).unwrap()
            })
            .collect()
    }

    fn multiset(schema: &SchemaRef, batches: &[RecordBatch]) -> Vec<Vec<u8>> {
        let fields = schema.fields().iter();
        let fields = fields.map(|field| SortField::new(field.data_type().clone()));
        let converter = RowConverter::new(fields.collect()).unwrap();
        let mut rows = Vec::new();
        for batch in batches {
            let batch = converter.convert_columns(batch.columns()).unwrap();
            rows.extend(batch.iter().map(|row| row.as_ref().to_vec()));
        }
        rows.sort_unstable();
        rows
    }

    /// Counts of writers or files.
    #[derive(Default)]
    struct OpenWriters {
        open: AtomicUsize,
        peak: AtomicUsize,
        aborted: AtomicUsize,
    }

    /// Counts as open until it is dropped.
    struct Open(Arc<OpenWriters>);

    impl Open {
        fn new(writers: &Arc<OpenWriters>) -> Self {
            let open = writers.open.fetch_add(1, Ordering::SeqCst) + 1;
            writers.peak.fetch_max(open, Ordering::SeqCst);
            Self(writers.clone())
        }
    }

    impl Drop for Open {
        fn drop(&mut self) {
            self.0.open.fetch_sub(1, Ordering::SeqCst);
        }
    }

    struct CountedWriter(oio::Writer, Open);

    impl oio::Write for CountedWriter {
        async fn write(&mut self, bytes: object_store::Buffer) -> object_store::Result<()> {
            self.0.write(bytes).await
        }

        async fn close(&mut self) -> object_store::Result<Metadata> {
            self.0.close().await
        }

        async fn abort(&mut self) -> object_store::Result<()> {
            self.1.0.aborted.fetch_add(1, Ordering::SeqCst);
            self.0.abort().await
        }
    }

    /// Returns a store that counts its writers and calls `on_open` for each new one.
    fn counted_store(
        on_open: impl Fn() + Send + Sync + 'static,
    ) -> (ObjectStore, Arc<OpenWriters>) {
        let writers = Arc::new(OpenWriters::default());
        (count_writers(memory_store(), &writers, on_open), writers)
    }

    fn count_writers(
        store: ObjectStore,
        writers: &Arc<OpenWriters>,
        on_open: impl Fn() + Send + Sync + 'static,
    ) -> ObjectStore {
        let writers = writers.clone();
        let factory: MockWriterFactory = Arc::new(move |_, _, inner| {
            let open = Open::new(&writers);
            on_open();
            Box::new(CountedWriter(inner, open))
        });
        let layer = MockLayerBuilder::default().writer_factory(factory).build();
        store.layer(layer.unwrap())
    }

    fn lazy_stream(
        batches: impl Stream<Item = RecordBatch> + Send + 'static,
        schema: SchemaRef,
    ) -> SendableRecordBatchStream {
        let batches = datafusion::physical_plan::stream::RecordBatchStreamAdapter::new(
            schema,
            batches.map(Ok),
        );
        Box::pin(RecordBatchStreamAdapter::try_new(Box::pin(batches)).unwrap())
    }

    /// A scan that reports the table watermark after each batch.
    struct WatermarkedScan {
        inner: SendableRecordBatchStream,
        watermarks: vec::IntoIter<TableId>,
        watermark: TableId,
    }

    impl Stream for WatermarkedScan {
        type Item = common_recordbatch::error::Result<common_recordbatch::RecordBatch>;

        fn poll_next(
            mut self: Pin<&mut Self>,
            cx: &mut std::task::Context<'_>,
        ) -> Poll<Option<Self::Item>> {
            let poll = self.inner.poll_next_unpin(cx);
            if let Poll::Ready(Some(_)) = poll {
                self.watermark = self.watermarks.next().unwrap();
            }
            poll
        }
    }

    impl common_recordbatch::RecordBatchStream for WatermarkedScan {
        fn schema(&self) -> datatypes::schema::SchemaRef {
            self.inner.schema()
        }

        fn output_ordering(&self) -> Option<&[common_recordbatch::OrderOption]> {
            None
        }

        fn metrics(&self) -> Option<common_recordbatch::adapter::RecordBatchMetrics> {
            Some(common_recordbatch::adapter::RecordBatchMetrics {
                table_watermark: Some(self.watermark),
                ..Default::default()
            })
        }
    }

    fn watermarked(scan: Vec<RecordBatch>, watermarks: Vec<TableId>) -> SendableRecordBatchStream {
        assert_eq!(scan.len(), watermarks.len());
        Box::pin(WatermarkedScan {
            inner: stream(scan),
            watermarks: watermarks.into_iter(),
            watermark: 0,
        })
    }

    /// A batch pool for a few batches, and an output pool for two files.
    fn tight(batch: &RecordBatch) -> ExportMemoryLimits {
        let batch = batch_memory_size(batch);
        ExportMemoryLimits {
            batch_bytes: 4 * batch,
            encode_bytes: 16 * batch,
            output_bytes: 2 * MAX_RETAINED_BYTES,
            encode_workers: 3,
            export_files: AMPLE.export_files,
            pack_files: AMPLE.pack_files,
        }
    }

    /// Counts of spill files.
    #[derive(Clone, Default)]
    struct SpillCounts {
        /// Files and their writers, each of which has a file descriptor.
        fds: Arc<OpenWriters>,
        writers: Arc<OpenWriters>,
        /// Deletions on threads that must not block.
        async_deletions: Arc<AtomicUsize>,
        /// Called whenever a reader opens a file.
        on_read: Option<Arc<dyn Fn() + Send + Sync>>,
    }

    struct TrackedSpillFiles<F> {
        disk: Arc<DiskManager>,
        on_create: F,
        counts: SpillCounts,
    }

    impl<F: Fn() + Send + Sync> TempFileFactory for TrackedSpillFiles<F> {
        fn create_temp_file(
            &self,
            description: &str,
        ) -> datafusion::error::Result<Arc<dyn SpillFile>> {
            (self.on_create)();
            Ok(Arc::new(TrackedSpillFile {
                _open: Open::new(&self.counts.fds),
                file: self.disk.create_tmp_file(description)?,
                counts: self.counts.clone(),
            }))
        }
    }

    struct TrackedSpillFile {
        _open: Open,
        file: Arc<dyn SpillFile>,
        counts: SpillCounts,
    }

    struct TrackedSpillWriter {
        writer: Box<dyn SpillWriter>,
        _open: [Open; 2],
    }

    impl std::io::Write for TrackedSpillWriter {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.writer.write(bytes)
        }

        fn flush(&mut self) -> std::io::Result<()> {
            self.writer.flush()
        }
    }

    impl SpillWriter for TrackedSpillWriter {
        fn finish(&mut self) -> datafusion::error::Result<()> {
            self.writer.finish()
        }
    }

    impl Drop for TrackedSpillFile {
        fn drop(&mut self) {
            // Tokio panics if a thread that runs async tasks blocks on a future.
            let runtime = tokio::runtime::Handle::current();
            let block = AssertUnwindSafe(|| runtime.block_on(async {}));
            if catch_unwind(block).is_err() {
                self.counts.async_deletions.fetch_add(1, Ordering::SeqCst);
            }
        }
    }

    impl SpillFile for TrackedSpillFile {
        fn path(&self) -> Option<&Path> {
            if let Some(on_read) = &self.counts.on_read {
                on_read();
            }
            self.file.path()
        }

        fn size(&self) -> Option<u64> {
            self.file.size()
        }

        fn read_stream(
            &self,
        ) -> datafusion::error::Result<
            Pin<Box<dyn Stream<Item = datafusion::error::Result<Bytes>> + Send>>,
        > {
            self.file.read_stream()
        }

        fn open_writer(&self) -> datafusion::error::Result<Box<dyn SpillWriter>> {
            Ok(Box::new(TrackedSpillWriter {
                _open: [&self.counts.fds, &self.counts.writers].map(Open::new),
                writer: self.file.open_writer()?,
            }))
        }
    }

    /// Returns a disk that spills to `directory` and calls `on_create` for each new
    /// file, and the count of files that it deleted on threads that must not block.
    fn tracked_disk(
        directory: &Path,
        on_create: impl Fn() + Send + Sync + 'static,
    ) -> (DiskManagerBuilder, Arc<AtomicUsize>) {
        let counts = SpillCounts::default();
        let disk = counted_disk(directory, &counts, on_create);
        (disk, counts.async_deletions)
    }

    fn counted_disk(
        directory: &Path,
        counts: &SpillCounts,
        on_create: impl Fn() + Send + Sync + 'static,
    ) -> DiskManagerBuilder {
        let disk = DiskManagerBuilder::default()
            .with_mode(DiskManagerMode::Directories(vec![directory.to_path_buf()]));
        let files = TrackedSpillFiles {
            disk: Arc::new(disk.build().unwrap()),
            on_create,
            counts: counts.clone(),
        };
        DiskManagerBuilder::default().with_temp_file_factory(Arc::new(files))
    }

    fn temp_files(directory: &Path) -> usize {
        let entries = std::fs::read_dir(directory).unwrap();
        entries
            .map(|entry| entry.unwrap().path())
            .map(|path| if path.is_dir() { temp_files(&path) } else { 1 })
            .sum()
    }

    async fn export(
        resources: &TestResources,
        unit: &LogicalTableExport,
        output: &Output,
        stream: SendableRecordBatchStream,
        token: &CancellationToken,
    ) -> Result<LogicalTableExportSummary> {
        let limits = LogicalTableExportLimits::default();
        let export = resources.export(unit, stream, output.destination(), limits, token);
        tokio::time::timeout(TIMEOUT, export)
            .await
            .expect("export hangs")
    }

    fn is_resource_error(result: &Result<LogicalTableExportSummary>) -> bool {
        matches!(result, Err(error::Error::LogicalTableExportResource { .. }))
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn unordered_scans_keep_every_row() {
        let unit = unit(14);
        let scan = interleaved(7, 40, 500, 12);
        let rows = scan.iter().map(RecordBatch::num_rows).sum::<usize>();
        let compressions = [SpillCompression::Uncompressed, SpillCompression::Lz4Frame];
        for packed in [false, true] {
            for limits in [AMPLE, tight(&scan[0])] {
                for compression in compressions {
                    let mut resources = TestResources::new(limits, DiskManagerBuilder::default());
                    resources.compression = compression;
                    let output = Output::in_memory(packed);
                    let token = CancellationToken::new();
                    let summary = export(&resources, &unit, &output, stream(scan.clone()), &token)
                        .await
                        .unwrap();
                    assert_eq!(summary.rows + summary.skipped_rows, rows);
                    assert!(summary.skipped_rows > 0);
                    assert_eq!(summary.files, 14);
                    resources.assert_idle();
                    output.assert_tables(&unit, &scan).await;
                }
            }
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn passed_tables_are_closed_during_the_scan() {
        let unit = unit(40);
        // Each batch has rows of two neighboring tables. The last two tables are empty.
        let mut random = Random(29);
        let scan = (1..38)
            .map(|table| {
                let ids = (0..500).map(|_| PHYSICAL_TABLE + table + random.below(2) as u32);
                let ids = ids.collect();
                scan_batch(&mut random, ids)
            })
            .collect::<Vec<_>>();
        let watermarks = (1..38).map(|table| PHYSICAL_TABLE + table + 1);
        let watermarks = watermarks.collect::<Vec<_>>();
        let disabled = || DiskManagerBuilder::default().with_mode(DiskManagerMode::Disabled);
        // Two tables have an open file at a time, and another export could open one.
        let memory = ExportMemoryLimits {
            output_bytes: 3 * MAX_RETAINED_BYTES,
            ..tight(&scan[0])
        };
        for packed in [false, true] {
            let resources = TestResources::new(memory, disabled());
            let token = CancellationToken::new();
            let output = Output::in_memory(packed);
            let input = watermarked(scan.clone(), watermarks.clone());
            let summary = export(&resources, &unit, &output, input, &token)
                .await
                .unwrap();
            assert_eq!(summary.files, 40);
            resources.assert_idle();
            output.assert_tables(&unit, &scan).await;

            // The rows do not fit in memory if the tables are closed after the scan.
            let output = Output::in_memory(packed);
            let result = export(&resources, &unit, &output, stream(scan.clone()), &token).await;
            assert!(is_resource_error(&result), "{result:?}");
            resources.assert_idle();
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn full_row_groups_wait_for_closing_files() {
        let unit = unit(12);
        let mut random = Random(41);
        let scan = (1..12)
            .map(|table| scan_batch(&mut random, vec![PHYSICAL_TABLE + table; 300]))
            .collect::<Vec<_>>();
        let watermarks = (1..12).map(|table| PHYSICAL_TABLE + table + 1);
        // Two tables have an open file at a time, and none can spill.
        let memory = ExportMemoryLimits {
            output_bytes: 2 * MAX_RETAINED_BYTES,
            ..AMPLE
        };
        let limits = LogicalTableExportLimits {
            row_group_rows: 100,
            ..Default::default()
        };
        for packed in [false, true] {
            let disabled = DiskManagerBuilder::default().with_mode(DiskManagerMode::Disabled);
            let resources = TestResources::new(memory, disabled);
            let token = CancellationToken::new();
            // The scan is faster than the files.
            let (store, _) = counted_store(|| std::thread::sleep(Duration::from_millis(5)));
            let output = Output::new(store, packed);
            let input = watermarked(scan.clone(), watermarks.clone().collect());
            let export = resources.export(&unit, input, output.destination(), limits, &token);
            let summary = tokio::time::timeout(TIMEOUT, export).await.unwrap();
            assert_eq!(summary.unwrap().files, 12);
            resources.assert_idle();
            output.assert_tables(&unit, &scan).await;
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn passed_tables_wait_for_the_only_file() {
        let unit = unit(6);
        let mut random = Random(37);
        // Table 2 takes the only file that other exports leave, and is still scanned when
        // tables 1 and 3 could be closed.
        let mut batch = |tables: [(u32, usize); 2]| {
            let ids = tables.map(|(table, rows)| vec![PHYSICAL_TABLE + table; rows]);
            scan_batch(&mut random, ids.concat())
        };
        let scan = vec![
            batch([(2, 490), (1, 10)]),
            batch([(2, 490), (3, 10)]),
            batch([(4, 490), (5, 10)]),
        ];
        let watermarks = [2, 2, 4].map(|table| PHYSICAL_TABLE + table).to_vec();
        let memory = ExportMemoryLimits {
            output_bytes: MAX_RETAINED_BYTES,
            ..tight(&scan[0])
        };
        for packed in [false, true] {
            let resources = TestResources::new(memory, DiskManagerBuilder::default());
            let output = Output::in_memory(packed);
            let input = watermarked(scan.clone(), watermarks.clone());
            let summary = export(&resources, &unit, &output, input, &CancellationToken::new())
                .await
                .unwrap();
            assert_eq!(summary.files, 6);
            resources.assert_idle();
            output.assert_tables(&unit, &scan).await;
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn rows_of_a_passed_table_fail_the_export() {
        let unit = unit(4);
        let mut random = Random(31);
        let mut batch = |table| scan_batch(&mut random, vec![PHYSICAL_TABLE + table; 10]);
        let scan = vec![batch(1), batch(3), batch(2)];
        let watermarks = [1, 3, 3].map(|table| PHYSICAL_TABLE + table).to_vec();
        let resources = TestResources::default();
        let (store, writers) = counted_store(|| {});
        let output = Output::new(store, false);
        let token = CancellationToken::new();
        let input = watermarked(scan, watermarks);
        let error = export(&resources, &unit, &output, input, &token)
            .await
            .unwrap_err();
        assert!(error.to_string().contains("had passed"), "{error}");
        resources.assert_idle();
        assert_eq!(writers.open.load(Ordering::SeqCst), 0);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn tables_stream_and_spill_under_memory_pressure() {
        let unit = unit(40);
        // Two tables have most of the rows, and the others do not fit in memory.
        let mut random = Random(11);
        let scan = (0..60)
            .map(|_| {
                let ids = (0..1000).map(|_| match random.below(10) {
                    0..4 => PHYSICAL_TABLE + 1,
                    4..7 => PHYSICAL_TABLE + 2,
                    _ => PHYSICAL_TABLE + 3 + random.below(38) as u32,
                });
                let ids = ids.collect();
                scan_batch(&mut random, ids)
            })
            .collect::<Vec<_>>();
        for packed in [false, true] {
            let directory = common_test_util::temp_dir::create_temp_dir("export_spill");
            let (disk, async_deletions) = tracked_disk(directory.path(), || {});
            let resources = TestResources::new(tight(&scan[0]), disk);
            let output = Output::in_memory(packed);
            let limits = LogicalTableExportLimits::default();
            let token = CancellationToken::new();
            let mut exporter = resources
                .exporter(&unit, output.destination(), limits, &token)
                .await
                .unwrap();

            exporter.scan(stream(scan[..50].to_vec())).await.unwrap();
            let count = |state: fn(&TableState) -> bool| {
                let tables = exporter.progress.values();
                tables.filter(|table| state(&table.state)).count()
            };
            let streaming = count(|state| matches!(state, TableState::Streaming(_)));
            let spilled = count(|state| matches!(state, TableState::Spilled(_)));
            assert!((1..=2).contains(&streaming), "{streaming}");
            assert!(spilled > 0);
            assert!(temp_files(directory.path()) > 0);

            let export = exporter.export(stream(scan[50..].to_vec()));
            let summary = tokio::time::timeout(TIMEOUT, export)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(summary.rows, 60_000);
            assert_eq!(summary.files, 40);
            resources.assert_idle();
            assert_eq!(temp_files(directory.path()), 0);
            assert_eq!(async_deletions.load(Ordering::SeqCst), 0);
            output.assert_tables(&unit, &scan).await;
        }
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
    async fn skewed_table_encodes_on_all_workers() {
        const WORKERS: usize = 4;
        const ROWS: usize = 1000;
        const HOT_ROWS: usize = 950;
        let unit = unit(6);
        let mut random = Random(13);
        let scan = (0..6 * WORKERS)
            .map(|_| {
                let ids = (0..ROWS).map(|row| match row {
                    0..HOT_ROWS => PHYSICAL_TABLE + 1,
                    HOT_ROWS..970 => PHYSICAL_TABLE + 3,
                    _ => PHYSICAL_TABLE + 4,
                });
                scan_batch(&mut random, ids.collect())
            })
            .collect::<Vec<_>>();
        // No worker gets past its row group of the hot table until all of them are
        // encoding one.
        let barrier = Arc::new(Barrier::new(WORKERS));
        let waiting = scan.iter().map(|batch| {
            let values = batch["value"].to_data();
            let buffer = WaitOnRelease(values.buffers()[0].clone(), barrier.clone());
            let buffer = ScalarBuffer::new(Buffer::from(Bytes::from_owner(buffer)), 0, ROWS);
            let values = Float64Array::new(buffer, values.nulls().cloned());
            let mut columns = batch.columns().to_vec();
            columns[3] = Arc::new(values);
            RecordBatch::try_new(batch.schema(), columns).unwrap()
        });
        let waiting = futures::stream::iter(waiting.collect::<Vec<_>>());
        let waiting = lazy_stream(waiting, scan[0].schema());

        let resources = TestResources::default();
        assert_eq!(resources.memory.encode_workers(), WORKERS);
        let output = Output::in_memory(false);
        let limits = LogicalTableExportLimits {
            row_group_rows: HOT_ROWS,
            ..Default::default()
        };
        let token = CancellationToken::new();
        let export = resources.export(&unit, waiting, output.destination(), limits, &token);
        let summary = tokio::time::timeout(TIMEOUT, export)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(summary.rows, scan.len() * ROWS);
        resources.assert_idle();
        output.assert_tables(&unit, &scan).await;

        // Row groups complete in any order, but the file keeps the order of the scan.
        let hot = &unit.logical_tables[&(PHYSICAL_TABLE + 1)];
        let bytes = output
            .store
            .read(&hot.output.path)
            .await
            .unwrap()
            .to_bytes();
        let reader = ParquetRecordBatchReaderBuilder::try_new(bytes).unwrap();
        assert_eq!(reader.metadata().num_row_groups(), scan.len());
        let written = reader.build().unwrap().map(|batch| batch.unwrap());
        let written = concat_batches(&hot.schema, &written.collect::<Vec<_>>()).unwrap();
        let expected = rows_of(&scan, PHYSICAL_TABLE + 1, hot);
        let expected = concat_batches(&hot.schema, &expected).unwrap();
        assert_eq!(written["ts"].as_ref(), expected["ts"].as_ref());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn disabled_spill_fails_if_rows_or_files_do_not_fit() {
        let unit = unit(40);
        let scan = interleaved(17, 60, 1000, 40);
        let disabled = || DiskManagerBuilder::default().with_mode(DiskManagerMode::Disabled);
        // All rows fit in this memory, but only two tables with a full row group do.
        let few_files = ExportMemoryLimits {
            output_bytes: tight(&scan[0]).output_bytes,
            ..AMPLE
        };
        assert!(scan.iter().map(batch_memory_size).sum::<usize>() < few_files.batch_bytes);
        let small_row_groups = LogicalTableExportLimits {
            row_group_rows: 100,
            ..Default::default()
        };
        for packed in [false, true] {
            let token = CancellationToken::new();
            for (memory, limits) in [
                (tight(&scan[0]), LogicalTableExportLimits::default()),
                (few_files, small_row_groups),
            ] {
                let (store, writers) = counted_store(|| {});
                let output = Output::new(store.clone(), packed);
                let resources = TestResources::new(memory, disabled());
                let input = stream(scan.clone());
                let export = resources.export(&unit, input, output.destination(), limits, &token);
                let result = tokio::time::timeout(TIMEOUT, export).await.unwrap();
                assert!(is_resource_error(&result), "{result:?}");
                assert!(result.unwrap_err().to_string().contains("spill"));
                resources.assert_idle();
                if let Some(pack) = &output.pack {
                    pack.abort().await.unwrap();
                }
                assert_eq!(writers.open.load(Ordering::SeqCst), 0);
                assert!(!store.exists(PACK_INDEX_FILE).await.unwrap());
                for table in unit.logical_tables.values() {
                    assert!(!store.exists(&table.output.path).await.unwrap());
                }
            }

            let resources = TestResources::new(AMPLE, disabled());
            let output = Output::in_memory(packed);
            export(&resources, &unit, &output, stream(scan.clone()), &token)
                .await
                .unwrap();
            resources.assert_idle();
            output.assert_tables(&unit, &scan).await;
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn disabled_spill_streams_small_buffers_when_output_fits() {
        let unit = unit(16);
        let scan = interleaved(23, 24, 320, 16);
        let disabled = || DiskManagerBuilder::default().with_mode(DiskManagerMode::Disabled);
        let batch_bytes = 2 * batch_memory_size(&scan[0]);
        assert!(scan.iter().map(batch_memory_size).sum::<usize>() > batch_bytes);
        // Keep row_group_memory_bytes much larger than every per-table buffer so
        // every table is below row_group.memory_bytes / 8 when batch_bytes fills.
        let limits = LogicalTableExportLimits {
            row_group_memory_bytes: 32 * 1024 * 1024,
            ..Default::default()
        };
        assert!(batch_bytes < limits.row_group_memory_bytes / 8);
        let memory = ExportMemoryLimits {
            batch_bytes,
            output_bytes: 16 * MAX_RETAINED_BYTES,
            ..AMPLE
        };
        for packed in [false, true] {
            let token = CancellationToken::new();
            let resources = TestResources::new(memory, disabled());
            let output = Output::in_memory(packed);
            let summary = resources
                .export(
                    &unit,
                    stream(scan.clone()),
                    output.destination(),
                    limits,
                    &token,
                )
                .await
                .unwrap();
            if let Some(pack) = &output.pack {
                pack.finish(&token).await.unwrap();
            }
            let expected_rows = unit
                .logical_tables
                .iter()
                .map(|(&id, table)| {
                    rows_of(&scan, id, table)
                        .iter()
                        .map(RecordBatch::num_rows)
                        .sum::<usize>()
                })
                .sum::<usize>();
            assert_eq!(summary.rows, expected_rows);
            resources.assert_idle();
            output.assert_tables(&unit, &scan).await;
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn exceeded_spill_quota_fails_and_deletes_spill_files() {
        let unit = unit(40);
        let scan = interleaved(19, 60, 1000, 40);
        let directory = common_test_util::temp_dir::create_temp_dir("export_spill_quota");
        let disk = DiskManagerBuilder::default()
            .with_mode(DiskManagerMode::Directories(vec![
                directory.path().to_path_buf(),
            ]))
            .with_max_temp_directory_size(256 * KIB as u64);
        let resources = TestResources::new(tight(&scan[0]), disk);
        let output = Output::in_memory(false);
        let token = CancellationToken::new();
        let result = export(&resources, &unit, &output, stream(scan), &token).await;
        assert!(is_resource_error(&result), "{result:?}");
        resources.assert_idle();
        assert_eq!(temp_files(directory.path()), 0);
    }

    /// Returns an export of `scan`, whose rows fit in memory, and the tables with rows.
    /// Full row groups are already written.
    async fn scanned(
        resources: &TestResources,
        unit: &LogicalTableExport,
        output: &Output,
        scan: &[RecordBatch],
        token: &CancellationToken,
    ) -> (TableExporter, Vec<TableId>) {
        let limits = LogicalTableExportLimits::default();
        let mut exporter = resources
            .exporter(unit, output.destination(), limits, token)
            .await
            .unwrap();
        exporter.scan(stream(scan.to_vec())).await.unwrap();
        while exporter.finish_one().await.unwrap() {}
        let tables = exporter.progress.keys().copied().collect::<Vec<_>>();
        assert_eq!(tables.len(), unit.logical_tables.len());
        (exporter, tables)
    }

    /// Returns four tables and their rows. Only the first one outgrows a pack.
    fn one_large_table() -> (LogicalTableExport, Vec<RecordBatch>) {
        let id = Field::new(TABLE_ID, DataType::UInt32, false);
        let value = Field::new("value", DataType::Int64, true);
        let tables = (1..=4).map(|id| {
            let name = format!("t{id}");
            table(PHYSICAL_TABLE + id, &name, vec![value.clone()], false)
        });
        let unit = LogicalTableExport::try_new(
            table(PHYSICAL_TABLE, "physical", vec![id, value.clone()], true),
            &tables.collect::<Vec<_>>(),
        );
        let mut random = Random(67);
        // Two of the large batches are a row group of 8 MiB, which does not compress.
        let rows = [(1, 512 * KIB); 4]
            .into_iter()
            .chain([(2, 9), (3, 9), (4, 9)]);
        let scan = rows.map(|(id, rows)| {
            let ids = UInt32Array::from(vec![PHYSICAL_TABLE + id; rows]);
            let values = (0..rows).map(|_| random.below(usize::MAX) as i64);
            let values = Int64Array::from_iter_values(values);
            RecordBatch::try_from_iter_with_nullable([
                (TABLE_ID, Arc::new(ids) as ArrayRef, false),
                ("value", Arc::new(values), true),
            ])
            .unwrap()
        });
        (unit.unwrap(), scan.collect())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn local_table_that_outgrows_its_pack_makes_room_for_others() {
        let (unit, mut scan) = one_large_table();
        let directory = common_test_util::temp_dir::create_temp_dir("export_outgrown");
        let secure_fs = object_store::secure_fs::SecureFsRoot::open(directory.path());
        let output = Output::new(secure_fs.unwrap().build_operator(), true);
        // Next to the spare reservation and the memory that is left for other exports, the
        // pool has room for two tables in the pack, but not for three.
        let limits = ExportMemoryLimits {
            output_bytes: MAX_RETAINED_BYTES + 3 * WRITE_BYTES + 2 * FS_WRITE_BYTES,
            ..AMPLE
        };
        let resources = TestResources::new(limits, DiskManagerBuilder::default());
        let token = CancellationToken::new();
        let (mut exporter, _) = scanned(&resources, &unit, &output, &scan, &token).await;
        assert_eq!(exporter.file_bytes, WRITE_BYTES);
        let in_use = || {
            // The export always has the two descriptors of its first spill file.
            let files = limits.export_files - resources.memory.available_fds() - 2;
            (files, resources.memory.in_use().2)
        };
        let outgrown = 2 * FS_WRITE_BYTES;
        assert_eq!(in_use(), (2, WRITE_BYTES + outgrown));
        for files in [3, 4] {
            let table_id = PHYSICAL_TABLE + files as u32 - 1;
            assert!(exporter.try_stream(table_id).await.unwrap());
            assert!(exporter.spare_output.is_some());
            assert_eq!(in_use(), (files, (files - 1) * WRITE_BYTES + outgrown));
        }

        let last = scan[6].clone();
        scan.push(last.clone());
        exporter.export(stream(vec![last])).await.unwrap();
        resources.assert_idle();
        output.assert_tables(&unit, &scan).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn spare_reservation_keeps_its_size() {
        let (unit, mut scan) = one_large_table();
        let directory = common_test_util::temp_dir::create_temp_dir("export_spare");
        let secure_fs = object_store::secure_fs::SecureFsRoot::open(directory.path());
        let output = Output::new(secure_fs.unwrap().build_operator(), true);
        // The pool is never free enough for another file than the spare one.
        let limits = ExportMemoryLimits {
            output_bytes: MAX_RETAINED_BYTES,
            ..AMPLE
        };
        let resources = TestResources::new(limits, DiskManagerBuilder::default());
        let token = CancellationToken::new();
        let (mut exporter, _) = scanned(&resources, &unit, &output, &scan, &token).await;
        assert!(exporter.spare_output.is_none());
        assert_eq!(resources.memory.in_use().2, WRITE_BYTES);
        assert!(!exporter.try_stream(PHYSICAL_TABLE + 2).await.unwrap());

        // The other tables need the reservation of the first one.
        let last = scan[6].clone();
        scan.push(last.clone());
        exporter.export(stream(vec![last])).await.unwrap();
        resources.assert_idle();
        output.assert_tables(&unit, &scan).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn compressed_rows_fit_on_a_disk_that_uncompressed_rows_exceed() {
        let unit = unit(40);
        let scan = interleaved(47, 60, 1000, 40);
        let (buffered_scan, rest) = scan.split_at(59);
        let token = CancellationToken::new();
        let mut spilled_bytes = Vec::new();
        for compression in [
            SpillCompression::Uncompressed,
            spill_compression(SpillCompression::Uncompressed),
        ] {
            let mut resources = TestResources::default();
            resources.compression = compression;
            let output = Output::in_memory(false);
            let (mut exporter, tables) =
                scanned(&resources, &unit, &output, buffered_scan, &token).await;
            exporter.spill_buffers(tables).await.unwrap();
            spilled_bytes.push(resources.disk.used_disk_space());
            exporter.export(stream(rest.to_vec())).await.unwrap();
        }
        let [uncompressed, compressed] = spilled_bytes[..] else {
            unreachable!()
        };
        assert!(
            compressed * 3 / 2 < uncompressed,
            "{compressed} {uncompressed}"
        );

        for compression in [SpillCompression::Uncompressed, SpillCompression::Lz4Frame] {
            let directory = common_test_util::temp_dir::create_temp_dir("export_spill_codec");
            let disk = DiskManagerBuilder::default()
                .with_mode(DiskManagerMode::Directories(vec![
                    directory.path().to_path_buf(),
                ]))
                .with_max_temp_directory_size(compressed);
            let mut resources = TestResources::new(AMPLE, disk);
            resources.compression = compression;
            let output = Output::in_memory(false);
            let (mut exporter, tables) =
                scanned(&resources, &unit, &output, buffered_scan, &token).await;
            let spilled = exporter.spill_buffers(tables).await;
            if compression == SpillCompression::Lz4Frame {
                spilled.unwrap();
                assert_eq!(resources.memory.in_use().0, 0);
                exporter.export(stream(rest.to_vec())).await.unwrap();
                output.assert_tables(&unit, &scan).await;
            } else {
                let error = exporter.abort(spilled.unwrap_err()).await;
                assert!(matches!(
                    error,
                    error::Error::LogicalTableExportResource { .. }
                ));
            }
            resources.assert_idle();
            assert_eq!(temp_files(directory.path()), 0);
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn buffers_spill_on_all_workers_until_cancelled() {
        const WORKERS: usize = AMPLE.encode_workers;
        // Each table has its own spill file, and the last round needs all workers too.
        const TABLES: usize = 10 * WORKERS;
        let unit = unit(TABLES as u32);
        let scan = interleaved(53, 60, 1000, TABLES);
        let (buffered_scan, rest) = scan.split_at(59);
        for cancel in [false, true] {
            let directory = common_test_util::temp_dir::create_temp_dir("export_spill_parallel");
            let token = CancellationToken::new();
            // No worker gets past the first file it creates until all of them create one.
            let barrier = Barrier::new(WORKERS);
            let (disk, async_deletions) = tracked_disk(directory.path(), {
                let token = token.clone();
                move || {
                    let is_leader = barrier.wait().is_leader();
                    if cancel {
                        if is_leader {
                            token.cancel();
                        }
                        // No worker may take another table before the cancellation.
                        barrier.wait();
                    }
                }
            });
            let mut resources = TestResources::new(AMPLE, disk);
            resources.compression = SpillCompression::Lz4Frame;
            let output = Output::in_memory(false);
            let (mut exporter, tables) =
                scanned(&resources, &unit, &output, buffered_scan, &token).await;

            let spilled = tokio::time::timeout(TIMEOUT, exporter.spill_buffers(tables)).await;
            let spilled = spilled.expect("buffers do not spill in parallel");
            assert_eq!(resources.memory.in_use().0, 0);
            if cancel {
                // Every worker ends after the table it was writing.
                assert_eq!(temp_files(directory.path()), WORKERS);
                let error = exporter.abort(spilled.unwrap_err()).await;
                assert!(matches!(
                    error,
                    error::Error::LogicalTableExportCancelled { .. }
                ));
            } else {
                spilled.unwrap();
                assert_eq!(temp_files(directory.path()), TABLES);
                exporter.export(stream(rest.to_vec())).await.unwrap();
                output.assert_tables(&unit, &scan).await;
            }
            resources.assert_idle();
            assert_eq!(temp_files(directory.path()), 0);
            assert_eq!(async_deletions.load(Ordering::SeqCst), 0);
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn buffers_spill_on_the_workers_that_encoders_leave() {
        let unit = unit(40);
        let scan = interleaved(79, 60, 1000, 40);
        let (buffered_scan, rest) = scan.split_at(59);
        let limits = ExportMemoryLimits {
            encode_workers: 2,
            ..AMPLE
        };
        for cancel in [false, true] {
            let directory = common_test_util::temp_dir::create_temp_dir("export_spill_workers");
            let counts = SpillCounts::default();
            let disk = counted_disk(directory.path(), &counts, || {});
            let resources = TestResources::new(limits, disk);
            let output = Output::in_memory(false);
            let token = CancellationToken::new();
            let (mut exporter, tables) =
                scanned(&resources, &unit, &output, buffered_scan, &token).await;

            // Encoders of other exports have all workers.
            let first = resources.memory.acquire_worker(&token).await.unwrap();
            let second = resources.memory.acquire_worker(&token).await.unwrap();
            let mut spilled = Box::pin(exporter.spill_buffers(tables));
            let waiting = tokio::time::timeout(Duration::from_millis(50), &mut spilled).await;
            assert!(waiting.is_err());
            assert_eq!(counts.writers.peak.load(Ordering::SeqCst), 0);
            if cancel {
                token.cancel();
            } else {
                drop(first);
            }
            // One worker spills all buffers, so nothing waits for the other one.
            let spilled = tokio::time::timeout(TIMEOUT, spilled).await;
            let spilled = spilled.expect("buffers wait for all workers");
            assert_eq!(resources.memory.in_use().0, 0);
            drop(second);
            if cancel {
                let error = exporter.abort(spilled.unwrap_err()).await;
                assert!(matches!(
                    error,
                    error::Error::LogicalTableExportCancelled { .. }
                ));
            } else {
                spilled.unwrap();
                assert_eq!(counts.writers.peak.load(Ordering::SeqCst), 1);
                exporter.export(stream(rest.to_vec())).await.unwrap();
                output.assert_tables(&unit, &scan).await;
            }
            resources.assert_idle();
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn small_table_may_outgrow_a_row_group_while_it_is_closed() {
        const LARGE: usize = 1024 * KIB;
        const ROWS: usize = 1000;
        let table_id = PHYSICAL_TABLE + 1;
        let text = Field::new("text", DataType::Utf8, true);
        let id = Field::new(TABLE_ID, DataType::UInt32, false);
        let unit = LogicalTableExport::try_new(
            table(PHYSICAL_TABLE, "physical", vec![id, text.clone()], true),
            &[table(table_id, "t", vec![text], false)],
        )
        .unwrap();
        let mut random = Random(71);
        let mut batch = |ids: Vec<TableId>, last_bytes: usize| {
            // Random letters do not compress.
            let mut text = |bytes| {
                let letters = (0..bytes).map(|_| char::from(b' ' + random.below(95) as u8));
                letters.collect::<String>()
            };
            let mut texts = (1..ids.len()).map(|_| text(1)).collect::<Vec<_>>();
            texts.push(text(last_bytes));
            RecordBatch::try_from_iter_with_nullable([
                (
                    TABLE_ID,
                    Arc::new(UInt32Array::from(ids)) as ArrayRef,
                    false,
                ),
                ("text", Arc::new(StringArray::from(texts)), true),
            ])
            .unwrap()
        };
        let spilled = batch(vec![table_id; 10], 16 * KIB);
        // The table has one row of this batch, which counts as a thousandth of its memory
        // although it uses nearly all of it.
        let mut ids = vec![SKIPPED_TABLE; ROWS];
        ids[ROWS - 1] = table_id;
        let shared = batch(ids, LARGE);

        // The pool has no room to copy the row out of the batch, or to read back the
        // spilled rows before the batch is released. Another export holds some memory
        // until the file of the table is open.
        const OTHER: usize = 64 * KIB;
        let limits = ExportMemoryLimits {
            batch_bytes: OTHER + batch_memory_size(&shared),
            ..AMPLE
        };
        let mut resources = TestResources::new(limits, DiskManagerBuilder::default());
        resources.compression = SpillCompression::Lz4Frame;
        let token = CancellationToken::new();
        let other = resources.memory.admit_batch(OTHER, &token).await.unwrap();
        let other = Mutex::new(Some(other));
        let (store, _) = counted_store(move || drop(other.lock().take()));
        let output = Output::new(store, false);
        let row_groups = LogicalTableExportLimits::default();
        let mut exporter = resources
            .exporter(&unit, output.destination(), row_groups, &token)
            .await
            .unwrap();
        exporter.scan(stream(vec![spilled.clone()])).await.unwrap();
        exporter.spill_buffers(vec![table_id]).await.unwrap();
        exporter.scan(stream(vec![shared.clone()])).await.unwrap();
        let (buffered_size, spilled_size) = spilled_size(&exporter, table_id);
        assert_eq!((buffered_size.rows, spilled_size.rows), (1, 10));
        assert!(!(buffered_size + spilled_size).exceeds(&exporter.row_group));
        assert!(resources.memory.in_use().0 + spilled_size.memory_bytes > limits.batch_bytes);

        let no_rows = lazy_stream(futures::stream::empty(), shared.schema());
        let summary = tokio::time::timeout(TIMEOUT, exporter.export(no_rows));
        let summary = summary.await.expect("export hangs").unwrap();
        assert_eq!(summary.files, 1);
        resources.assert_idle();
        output.assert_tables(&unit, &[spilled, shared]).await;
    }

    /// Returns the size of the buffer of a spilled table, and of its spilled rows.
    fn spilled_size(exporter: &TableExporter, table_id: TableId) -> (RowGroupSize, RowGroupSize) {
        let table = &exporter.progress[&table_id];
        let TableState::Spilled(spilled) = &table.state else {
            panic!("table {table_id} has not spilled");
        };
        let extents = spilled.extents.iter();
        let spilled = extents.fold(RowGroupSize::default(), |size, extent| size + extent.size);
        (table.buffer.size, spilled)
    }

    /// Returns the rows of each row group in the file of `table`.
    async fn row_group_rows(output: &Output, table: &LogicalTableProjection) -> Vec<usize> {
        let bytes = output.store.read(&table.output.path).await.unwrap();
        let reader = ParquetRecordBatchReaderBuilder::try_new(bytes.to_bytes()).unwrap();
        let row_groups = reader.metadata().row_groups().iter();
        row_groups
            .map(|row_group| row_group.num_rows() as usize)
            .collect()
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn spilled_tables_are_read_back_in_parallel_until_cancelled() {
        const TABLES: usize = 2;
        let unit = unit(TABLES as u32);
        let (first, second) = (PHYSICAL_TABLE + 1, PHYSICAL_TABLE + 2);
        // Each table has two spilled buffers, and two row groups of up to 1000 rows.
        let ids = |rows| [vec![first; rows], vec![second; rows]].concat();
        let mut random = Random(83);
        let scan = [ids(500), ids(1000)].map(|ids| scan_batch(&mut random, ids));
        let limits = LogicalTableExportLimits {
            row_group_rows: 1000,
            ..Default::default()
        };
        for cancel in [false, true] {
            let directory = common_test_util::temp_dir::create_temp_dir("export_read_parallel");
            let token = CancellationToken::new();
            // No job gets past opening the spill file of its table until a job of the
            // other table opens its own.
            let barrier = Barrier::new(TABLES);
            let readers = Arc::new(AtomicUsize::new(0));
            let counts = SpillCounts {
                on_read: Some(Arc::new({
                    let (token, readers) = (token.clone(), readers.clone());
                    move || {
                        readers.fetch_add(1, Ordering::SeqCst);
                        if barrier.wait().is_leader() && cancel {
                            token.cancel();
                        }
                    }
                })),
                ..Default::default()
            };
            let disk = counted_disk(directory.path(), &counts, || {});
            let resources = TestResources::new(AMPLE, disk);
            let output = Output::in_memory(false);
            let mut exporter = resources
                .exporter(&unit, output.destination(), limits, &token)
                .await
                .unwrap();
            exporter.scan(stream(scan[..1].to_vec())).await.unwrap();
            exporter.spill_buffers(vec![first, second]).await.unwrap();

            let export = tokio::time::timeout(TIMEOUT, exporter.export(stream(scan[1..].to_vec())));
            let result = export
                .await
                .expect("spilled tables are read back one by one");
            if cancel {
                assert!(matches!(
                    result,
                    Err(error::Error::LogicalTableExportCancelled { .. })
                ));
            } else {
                assert_eq!(result.unwrap().files, TABLES);
                output.assert_tables(&unit, &scan).await;
                for table in unit.logical_tables.values() {
                    assert_eq!(row_group_rows(&output, table).await, [500, 1000]);
                }
            }
            // All jobs that read a spill file share one descriptor, which takes the place
            // of its writer.
            assert_eq!(readers.load(Ordering::SeqCst), TABLES);
            assert!(counts.fds.peak.load(Ordering::SeqCst) <= 2 * TABLES);
            resources.assert_idle();
            assert_eq!(temp_files(directory.path()), 0);
            assert_eq!(counts.async_deletions.load(Ordering::SeqCst), 0);
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn spilled_row_groups_are_bounded_by_rows_and_values_alone() {
        let unit = unit(1);
        let table_id = PHYSICAL_TABLE + 1;
        let mut random = Random(89);
        // The first batch is too small to fill a buffer, so the table spills before it
        // has a file. Every other batch fills a buffer, which spills as one extent.
        let scan = std::iter::once(10)
            .chain([1000; 30])
            .map(|rows| scan_batch(&mut random, vec![table_id; rows]))
            .collect::<Vec<_>>();
        let small_buffers = LogicalTableExportLimits {
            row_group_memory_bytes: 16 * KIB,
            ..Default::default()
        };
        let mut by_rows = small_buffers;
        by_rows.row_group_rows = 7000;
        let by_values = LogicalTableExportLimits {
            conversion_bytes: 128 * KIB,
            ..small_buffers
        };
        for limits in [by_rows, by_values] {
            let resources = TestResources::default();
            let output = Output::in_memory(false);
            let token = CancellationToken::new();
            let mut exporter = resources
                .exporter(&unit, output.destination(), limits, &token)
                .await
                .unwrap();
            exporter.scan(stream(scan[..1].to_vec())).await.unwrap();
            exporter.spill_buffers(vec![table_id]).await.unwrap();
            exporter.scan(stream(scan[1..].to_vec())).await.unwrap();
            let table = &exporter.progress[&table_id];
            assert!(table.buffer.rows.is_empty());
            let TableState::Spilled(spilled) = &table.state else {
                unreachable!()
            };
            let extents = spilled.extents.clone();
            let limit = exporter.row_group;
            assert_eq!(extents.len(), scan.len());

            let planned = plan_row_groups(extents.clone(), RowBuffer::default(), &limit);
            assert!(planned.len() < extents.len());
            // Row groups take the extents in order, until the next one does not fit.
            let mut next_extents = extents.iter();
            for (index, row_group) in planned.iter().enumerate() {
                let rows = next_extents.by_ref().take(row_group.extents.len());
                assert_eq!(
                    rows.map(|extent| extent.size.rows).sum::<usize>(),
                    row_group.size.rows
                );
                assert!(row_group.size.rows <= limit.rows);
                assert!(row_group.size.value_bytes <= limit.value_bytes);
                assert!(row_group.size.memory_bytes > limit.memory_bytes);
                if let Some(next) = planned.get(index + 1) {
                    let full = row_group.size + next.extents[0].size;
                    assert!(full.rows > limit.rows || full.value_bytes > limit.value_bytes);
                }
            }

            let no_rows = lazy_stream(futures::stream::empty(), scan[0].schema());
            let summary = tokio::time::timeout(TIMEOUT, exporter.export(no_rows));
            summary.await.expect("export hangs").unwrap();
            let rows = planned.iter().map(|row_group| row_group.size.rows);
            let table = &unit.logical_tables[&table_id];
            assert_eq!(
                row_group_rows(&output, table).await,
                rows.collect::<Vec<_>>()
            );
            output.assert_tables(&unit, &scan).await;
            resources.assert_idle();
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn netdata_like_table_fills_one_row_group() {
        const ROWS: usize = 500_000;
        const BATCH_ROWS: usize = 8192;
        const SERIES: usize = 20;
        let table_id = PHYSICAL_TABLE + 1;
        let ts = Field::new(
            "ts",
            DataType::Timestamp(TimeUnit::Millisecond, None),
            false,
        );
        let host = Field::new("host", DataType::Utf8, true);
        let value = Field::new("value", DataType::Float64, true);
        let id = Field::new(TABLE_ID, DataType::UInt32, false);
        let physical = vec![id, ts.clone(), host.clone(), value.clone()];
        let unit = LogicalTableExport::try_new(
            table(PHYSICAL_TABLE, "physical", physical, true),
            &[table(table_id, "t", vec![host, value, ts], false)],
        )
        .unwrap();
        // A few series with a sample each second, whose values rarely repeat.
        let mut random = Random(97);
        let scan = (0..ROWS)
            .step_by(BATCH_ROWS)
            .map(|start| {
                let rows = start..ROWS.min(start + BATCH_ROWS);
                let ids = UInt32Array::from(vec![table_id; rows.len()]);
                let ts = rows.clone().map(|row| (row / SERIES) as i64 * 1000);
                let hosts = rows
                    .clone()
                    .map(|row| Some(format!("node-{}", row % SERIES)));
                let values = rows.map(|_| random.below(1 << 40) as f64 / 1000.0);
                RecordBatch::try_from_iter_with_nullable([
                    (TABLE_ID, Arc::new(ids) as ArrayRef, false),
                    (
                        "ts",
                        Arc::new(TimestampMillisecondArray::from_iter_values(ts)),
                        false,
                    ),
                    ("host", dictionary(hosts.collect()), true),
                    (
                        "value",
                        Arc::new(Float64Array::from_iter_values(values)),
                        true,
                    ),
                ])
                .unwrap()
            })
            .collect::<Vec<_>>();
        // The rows either stream to their file, or spill in buffers that are much
        // smaller than the table.
        let small_buffers = ExportMemoryLimits {
            batch_bytes: 16 * 1024 * KIB,
            ..AMPLE
        };
        for (memory, spilled) in [(AMPLE, false), (small_buffers, true)] {
            let resources = TestResources::new(memory, DiskManagerBuilder::default());
            let output = Output::in_memory(false);
            let limits = LogicalTableExportLimits::default();
            let token = CancellationToken::new();
            let mut exporter = resources
                .exporter(&unit, output.destination(), limits, &token)
                .await
                .unwrap();
            if spilled {
                exporter.scan(stream(scan[..1].to_vec())).await.unwrap();
                exporter.spill_buffers(vec![table_id]).await.unwrap();
            }
            let rest = stream(scan[usize::from(spilled)..].to_vec());
            let summary = tokio::time::timeout(TIMEOUT, exporter.export(rest));
            assert_eq!(summary.await.expect("export hangs").unwrap().rows, ROWS);
            resources.assert_idle();
            output.assert_tables(&unit, &scan).await;

            let table = &unit.logical_tables[&table_id];
            let bytes = output.store.read(&table.output.path).await.unwrap();
            let reader = ParquetRecordBatchReaderBuilder::try_new(bytes.to_bytes()).unwrap();
            let row_groups = reader.metadata().row_groups();
            assert!((1..=2).contains(&row_groups.len()), "{}", row_groups.len());
            // The dictionary of the values outgrows its page, so later pages are plain.
            let values = table.schema.index_of("value").unwrap();
            let encodings = row_groups[0].column(values).page_encoding_stats_mask();
            let encodings = encodings.unwrap();
            assert!(
                encodings.is_set(Encoding::RLE_DICTIONARY) && encodings.is_set(Encoding::PLAIN)
            );
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn many_tiny_tables_need_few_open_files() {
        const TABLES: usize = 2000;
        let unit = unit(TABLES as u32);
        // A third of the tables is empty.
        let scan = interleaved(23, 40, 1000, TABLES * 2 / 3);
        let mut limits = tight(&scan[0]);
        limits.encode_workers = 4;
        let resources = Arc::new(TestResources::new(limits, DiskManagerBuilder::default()));
        let spill_files = Arc::new(AtomicUsize::new(0));
        let (store, writers) = counted_store({
            let (resources, spill_files) = (resources.clone(), spill_files.clone());
            move || {
                let files = resources.disk.spilling_progress().active_files_count;
                spill_files.fetch_max(files, Ordering::SeqCst);
            }
        });
        let output = Output::new(store, false);
        let token = CancellationToken::new();
        let summary = export(&resources, &unit, &output, stream(scan.clone()), &token)
            .await
            .unwrap();
        assert_eq!(summary.files, TABLES);
        // One file for each worker, and two that the output pool has room for.
        assert!(writers.peak.load(Ordering::SeqCst) <= 4 + 2);
        assert!((1..=64).contains(&spill_files.load(Ordering::SeqCst)));
        resources.assert_idle();
        output.assert_tables(&unit, &scan).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn cancellation_releases_everything_at_any_point() {
        let unit = unit(40);
        let scan = interleaved(29, 60, 1000, 40);
        // Cancels before a batch of the scan, or when a file is opened. Spilled tables
        // are read back while the last files are opened.
        for (batches, files) in [(1, 99), (30, 99), (60, 99), (99, 1), (99, 10), (99, 38)] {
            for packed in [false, true] {
                let directory = common_test_util::temp_dir::create_temp_dir("export_cancel");
                let (disk, async_deletions) = tracked_disk(directory.path(), || {});
                let resources = TestResources::new(tight(&scan[0]), disk);
                let token = CancellationToken::new();
                let opened = AtomicUsize::new(0);
                let (store, writers) = counted_store({
                    let token = token.clone();
                    move || {
                        if opened.fetch_add(1, Ordering::SeqCst) + 1 == files {
                            token.cancel();
                        }
                    }
                });
                let input = futures::stream::iter(scan.clone().into_iter().enumerate()).map({
                    let token = token.clone();
                    move |(index, batch)| {
                        if index + 1 == batches {
                            token.cancel();
                        }
                        batch
                    }
                });
                let input = lazy_stream(input, scan[0].schema());
                let output = Output::new(store.clone(), packed);
                let result = export(&resources, &unit, &output, input, &token).await;
                // A pack opens a single object, which may not happen before the end.
                if result.is_ok() {
                    assert!(packed && batches == 99);
                    token.cancel();
                } else {
                    assert!(matches!(
                        result,
                        Err(error::Error::LogicalTableExportCancelled { .. })
                    ));
                }
                resources.assert_idle();
                assert_eq!(temp_files(directory.path()), 0);
                assert_eq!(async_deletions.load(Ordering::SeqCst), 0);
                if let Some(pack) = &output.pack {
                    assert!(pack.finish(&token).await.is_err());
                    pack.abort().await.unwrap();
                    assert!(!store.exists(PACK_INDEX_FILE).await.unwrap());
                }
                assert_eq!(writers.open.load(Ordering::SeqCst), 0);
            }
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn cancelled_small_table_deletes_its_spill_file_on_a_blocking_thread() {
        let unit = unit(1);
        let table_id = PHYSICAL_TABLE + 1;
        let batch = scan_batch(&mut Random(43), vec![table_id; 10]);
        let directory = common_test_util::temp_dir::create_temp_dir("export_small_table");
        let (disk, async_deletions) = tracked_disk(directory.path(), || {});
        let resources = TestResources::new(AMPLE, disk);
        let token = CancellationToken::new();
        // The task of the table fails once its file is open, before it reads its rows
        // back. The export has given up the bucket by then.
        let (store, writers) = counted_store({
            let token = token.clone();
            move || token.cancel()
        });
        let output = Output::new(store, false);
        let limits = LogicalTableExportLimits::default();
        let mut exporter = resources
            .exporter(&unit, output.destination(), limits, &token)
            .await
            .unwrap();
        exporter.scan(stream(vec![batch.clone()])).await.unwrap();
        exporter.spill_buffers(vec![table_id]).await.unwrap();
        assert_eq!(temp_files(directory.path()), 1);

        let no_rows = lazy_stream(futures::stream::empty(), batch.schema());
        let result = tokio::time::timeout(TIMEOUT, exporter.export(no_rows));
        let result = result.await.expect("export hangs");
        assert!(matches!(
            result,
            Err(error::Error::LogicalTableExportCancelled { .. })
        ));
        resources.assert_idle();
        assert_eq!(writers.open.load(Ordering::SeqCst), 0);
        assert_eq!(temp_files(directory.path()), 0);
        assert_eq!(async_deletions.load(Ordering::SeqCst), 0);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn dropped_export_aborts_its_files() {
        let unit = unit(1);
        let mut random = Random(31);
        let batch = scan_batch(&mut random, vec![PHYSICAL_TABLE + 1; 1000]);
        let (store, writers) = counted_store(|| {});
        let resources = TestResources::default();
        let limits = LogicalTableExportLimits {
            row_group_rows: 100,
            ..Default::default()
        };
        let (written, mut wait) = tokio::sync::mpsc::unbounded_channel();
        let schema = batch.schema();
        let input = async_stream::stream! {
            // The table streams to its file after the first batch.
            yield batch;
            written.send(()).unwrap();
            std::future::pending::<()>().await;
        };
        let output = Output::new(store, false);
        let token = CancellationToken::new();
        let input = lazy_stream(input, schema);
        let mut export =
            Box::pin(resources.export(&unit, input, output.destination(), limits, &token));
        tokio::select! {
            _ = &mut export => panic!("export ended before its scan"),
            _ = wait.recv() => {}
        }
        drop(export);
        tokio::time::timeout(TIMEOUT, async {
            while resources.memory.in_use() != (0, 0, 0) {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .unwrap();
        let opened = writers.peak.load(Ordering::SeqCst);
        assert_eq!(writers.aborted.load(Ordering::SeqCst), opened);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn dropped_request_keeps_its_pack_permit_until_its_tasks_end() {
        struct GatedWriter {
            inner: oio::Writer,
            blocked: tokio::sync::mpsc::UnboundedSender<()>,
            gate: Arc<tokio::sync::Semaphore>,
        }
        impl oio::Write for GatedWriter {
            async fn write(&mut self, bytes: object_store::Buffer) -> object_store::Result<()> {
                self.blocked.send(()).unwrap();
                self.gate.acquire().await.unwrap().forget();
                self.inner.write(bytes).await
            }
            async fn close(&mut self) -> object_store::Result<Metadata> {
                self.inner.close().await
            }
            async fn abort(&mut self) -> object_store::Result<()> {
                self.inner.abort().await
            }
        }
        let (blocked, mut wait) = tokio::sync::mpsc::unbounded_channel();
        let gate = Arc::new(tokio::sync::Semaphore::new(0));
        let factory: MockWriterFactory = Arc::new({
            let gate = gate.clone();
            move |_, _, inner| {
                Box::new(GatedWriter {
                    inner,
                    blocked: blocked.clone(),
                    gate: gate.clone(),
                })
            }
        });
        let layer = MockLayerBuilder::default().writer_factory(factory).build();
        let directory = common_test_util::temp_dir::create_temp_dir("export_dropped_pack");
        let root = object_store::secure_fs::SecureFsRoot::open(directory.path()).unwrap();
        let writers = Arc::new(OpenWriters::default());
        let store = root.build_operator().layer(layer.unwrap());
        let store = count_writers(store, &writers, || {});

        // The table fits in the pack, but not in the upload buffer of a local file.
        let (unit, scan) = one_large_table();
        let resources = TestResources::new(
            ExportMemoryLimits {
                pack_files: 1,
                ..AMPLE
            },
            DiskManagerBuilder::default(),
        );
        let token = CancellationToken::new();
        let mut request = Box::pin(async {
            let file = resources.memory.reserve_pack(&token).await?;
            let pack = RequestPack::try_new(store.clone(), file, "")?;
            let output = Output {
                store: store.clone(),
                pack: Some(pack.writer.clone()),
            };
            let scan = stream(vec![scan[0].clone()]);
            let jobs = export(&resources, &unit, &output, scan, &token).await;
            pack.finish(jobs, "", &token).await
        });
        tokio::select! {
            _ = &mut request => panic!("request ended before its pack was written"),
            blocked = tokio::time::timeout(TIMEOUT, wait.recv()) => blocked.unwrap().unwrap(),
        }
        drop(request);
        assert_eq!(writers.open.load(Ordering::SeqCst), 1);
        assert_eq!(resources.memory.available_pack_files(), 0);

        gate.add_permits(tokio::sync::Semaphore::MAX_PERMITS);
        let next = resources.memory.reserve_pack(&token);
        let next = tokio::time::timeout(TIMEOUT, next).await.unwrap().unwrap();
        assert_eq!(writers.open.load(Ordering::SeqCst), 0);
        drop(next);
        assert_eq!(resources.memory.available_pack_files(), 1);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn storage_error_ends_the_export_during_the_scan() {
        fn failure() -> object_store::Error {
            object_store::Error::new(object_store::ErrorKind::Unexpected, "disk is gone")
        }
        struct FailedWriter;
        impl oio::Write for FailedWriter {
            async fn write(&mut self, _: object_store::Buffer) -> object_store::Result<()> {
                Err(failure())
            }
            async fn close(&mut self) -> object_store::Result<Metadata> {
                Err(failure())
            }
            async fn abort(&mut self) -> object_store::Result<()> {
                Ok(())
            }
        }
        let factory: MockWriterFactory = Arc::new(|_, _, _| Box::new(FailedWriter));
        let layer = MockLayerBuilder::default().writer_factory(factory).build();
        let store = memory_store().layer(layer.unwrap());

        // Random bytes fill the write buffer of the file, so that it is written.
        let field = Field::new("text", DataType::Utf8, true);
        let id = Field::new(TABLE_ID, DataType::UInt32, false);
        let unit = LogicalTableExport::try_new(
            table(PHYSICAL_TABLE, "physical", vec![id, field.clone()], true),
            &[table(PHYSICAL_TABLE + 1, "t", vec![field], false)],
        )
        .unwrap();
        let mut random = Random(37);
        let text = (0..1000).map(|_| {
            let letters = (0..16 * KIB).map(|_| char::from(b' ' + random.below(95) as u8));
            letters.collect::<String>()
        });
        let ids = UInt32Array::from(vec![PHYSICAL_TABLE + 1; 1000]);
        let batch = RecordBatch::try_from_iter([
            (TABLE_ID, Arc::new(ids) as ArrayRef),
            ("text", Arc::new(StringArray::from_iter_values(text))),
        ])
        .unwrap();
        let schema = batch.schema();
        let input = futures::stream::iter([batch]).chain(futures::stream::pending());

        let resources = TestResources::default();
        let output = Output::new(store, false);
        let token = CancellationToken::new();
        let input = lazy_stream(input, schema);
        let result = export(&resources, &unit, &output, input, &token).await;
        assert!(matches!(
            result,
            Err(error::Error::WriteStreamToFile { .. })
        ));
        resources.assert_idle();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_exports_share_few_descriptors() {
        const EXPORTS: usize = 6;
        let exports = (0..EXPORTS).map(|export| {
            let scan = interleaved(61 + export as u64, 30, 500, 28);
            (unit_in(&export.to_string(), 30), scan)
        });
        let exports = exports.collect::<Vec<_>>();
        let row_groups = LogicalTableExportLimits {
            row_group_rows: 100,
            ..Default::default()
        };
        for export_files in [3, 5, 6, 16] {
            // Memory holds all rows, and a file for every table of every export.
            let limits = ExportMemoryLimits {
                output_bytes: 1 << 40,
                export_files,
                ..AMPLE
            };
            let resources = TestResources::new(limits, DiskManagerBuilder::default());
            let (store, writers) = counted_store(|| {});
            let token = CancellationToken::new();
            // An export leaves descriptors for others, so none ends its scan until another
            // one has ended its scan too.
            let running = if export_files < 6 { 1 } else { 2 };
            let barrier = Arc::new(tokio::sync::Barrier::new(running));
            let results = exports.iter().map(|(unit, scan)| {
                let (batches, barrier) = (scan.clone(), barrier.clone());
                let input = async_stream::stream! {
                    for batch in batches {
                        yield batch;
                    }
                    barrier.wait().await;
                };
                let input = lazy_stream(input, scan[0].schema());
                let destination = LogicalExportDestination::Object(store.clone());
                resources.export(unit, input, destination, row_groups, &token)
            });
            let results = futures::future::try_join_all(results);
            let results = tokio::time::timeout(TIMEOUT, results).await;
            results.expect("exports wait for each other").unwrap();
            resources.assert_idle();
            assert_eq!(writers.open.load(Ordering::SeqCst), 0);
            let peak = writers.peak.load(Ordering::SeqCst);
            assert!(
                (running..=export_files - 2).contains(&peak),
                "{peak} of {export_files}"
            );
            let output = Output::new(store, false);
            for (unit, scan) in &exports {
                output.assert_tables(unit, scan).await;
            }
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_local_exports_stay_within_the_descriptor_limit() {
        const EXPORTS: usize = 16;
        const TABLES: usize = 48;
        // All exports can start, and have few files more than that.
        const MAX_OPEN_FDS: usize = 3 * EXPORTS + 8;
        let directory = common_test_util::temp_dir::create_temp_dir("export_descriptors");
        let spill_directory = common_test_util::temp_dir::create_temp_dir("export_spill_fds");
        let counts = SpillCounts::default();
        let spill_files = Arc::new(AtomicUsize::new(0));
        let disk = counted_disk(spill_directory.path(), &counts, {
            let spill_files = spill_files.clone();
            move || {
                spill_files.fetch_add(1, Ordering::SeqCst);
            }
        });
        let limits = ExportMemoryLimits {
            export_files: MAX_OPEN_FDS,
            ..AMPLE
        };
        let mut resources = TestResources::new(limits, disk);
        resources.compression = SpillCompression::Lz4Frame;
        let secure_fs = object_store::secure_fs::SecureFsRoot::open(directory.path());
        let store = secure_fs.unwrap().build_operator();
        let output = Output::new(count_writers(store, &counts.fds, || {}), false);

        let token = CancellationToken::new();
        let mut exports = Vec::new();
        for export in 0..EXPORTS {
            let unit = unit_in(&export.to_string(), TABLES as u32);
            let scan = interleaved(73 + export as u64, 13, 500, TABLES);
            let (exporter, tables) = scanned(&resources, &unit, &output, &scan[..12], &token).await;
            exports.push((unit, scan, exporter, tables));
        }
        // All exports have started, and now spill all tables at once.
        let results = exports.iter_mut().map(|(_, _, exporter, tables)| {
            let tables = std::mem::take(tables);
            assert_eq!(tables.len(), TABLES);
            exporter.spill_buffers(tables)
        });
        let results = tokio::time::timeout(TIMEOUT, futures::future::try_join_all(results)).await;
        results.expect("exports wait for each other").unwrap();
        // The exports have one spill file each, and few of them have another one.
        let spill_files = spill_files.load(Ordering::SeqCst);
        assert!(
            (EXPORTS + 1..EXPORTS + 4).contains(&spill_files),
            "{spill_files}"
        );

        let mut scans = Vec::new();
        let results = exports.into_iter().map(|(unit, scan, exporter, _)| {
            let rest = stream(scan[12..].to_vec());
            scans.push((unit, scan));
            exporter.export(rest)
        });
        let results = futures::future::try_join_all(results.collect::<Vec<_>>());
        let results = tokio::time::timeout(TIMEOUT, results).await;
        results.expect("exports wait for each other").unwrap();
        resources.assert_idle();
        assert_eq!(counts.fds.open.load(Ordering::SeqCst), 0);
        let peak = counts.fds.peak.load(Ordering::SeqCst);
        assert!(
            (2 * EXPORTS..=MAX_OPEN_FDS).contains(&peak),
            "{peak} of {MAX_OPEN_FDS}"
        );
        let writers = counts.writers.peak.load(Ordering::SeqCst);
        assert!(writers <= limits.encode_workers, "{writers}");
        assert_eq!(counts.async_deletions.load(Ordering::SeqCst), 0);
        for (unit, scan) in &scans {
            output.assert_tables(unit, scan).await;
        }
    }

    /// Runs 8 requests with a pack and 8 exports without one. With `cancel`, the requests
    /// are cancelled once all packs are taken and the other exports have ended.
    async fn export_with_and_without_packs(export_files: usize, pack_files: usize, cancel: bool) {
        const EXPORTS: usize = 8;
        let scans = (0..2 * EXPORTS)
            .map(|export| interleaved(83 + export as u64, 20, 500, 14))
            .collect::<Vec<_>>();
        let unit = unit(15);
        let limits = ExportMemoryLimits {
            export_files,
            pack_files,
            ..tight(&scans[0][0])
        };
        let spill_directory = common_test_util::temp_dir::create_temp_dir("export_packs_spill");
        let counts = SpillCounts::default();
        let disk = counted_disk(spill_directory.path(), &counts, || {});
        let resources = TestResources::new(limits, disk);
        let directory = common_test_util::temp_dir::create_temp_dir("export_packs");
        let root = object_store::secure_fs::SecureFsRoot::open(directory.path()).unwrap();
        let store = |name: String| root.create_subdir(name).unwrap().build_operator();

        // The tables are too small for objects of their own, so a request with a pack has
        // no other files than the pack and its index.
        let packs = Arc::new(OpenWriters::default());
        let token = CancellationToken::new();
        // A request keeps its pack open until every pack is taken.
        let all_taken = tokio::sync::Barrier::new(pack_files + usize::from(cancel));
        let packed = scans[..EXPORTS].iter().enumerate().map(|(request, scan)| {
            let store = count_writers(store(format!("packed-{request}")), &packs, || {});
            let store = count_writers(store, &counts.fds, || {});
            let (resources, unit, token, all_taken) = (&resources, &unit, &token, &all_taken);
            async move {
                let file = resources.memory.reserve_pack(token).await?;
                let pack = RequestPack::try_new(store.clone(), file, "")?;
                let output = Output {
                    store,
                    pack: Some(pack.writer.clone()),
                };
                let jobs = export(resources, unit, &output, stream(scan.clone()), token).await;
                all_taken.wait().await;
                if cancel {
                    token.cancelled().await;
                }
                pack.finish(jobs, "", token).await?;
                // The result only reads the pack back. It must not share the writer, which
                // would hold the permit that other requests wait for.
                Ok::<_, error::Error>(Output::new(output.store.clone(), true))
            }
        });
        let others = async {
            let exports = scans[EXPORTS..].iter().enumerate().map(|(request, scan)| {
                let store = store(format!("other-{request}"));
                let output = Output::new(count_writers(store, &counts.fds, || {}), false);
                let (resources, unit) = (&resources, &unit);
                async move {
                    let token = CancellationToken::new();
                    let scan = stream(scan.clone());
                    export(resources, unit, &output, scan, &token).await?;
                    Ok::<_, error::Error>(output)
                }
            });
            let outputs = futures::future::try_join_all(exports).await.unwrap();
            if cancel {
                all_taken.wait().await;
                assert_eq!(resources.memory.available_pack_files(), 0);
                assert_eq!(packs.open.load(Ordering::SeqCst), pack_files);
                token.cancel();
            }
            outputs
        };
        let exports = futures::future::join(futures::future::join_all(packed), others);
        let exports = tokio::time::timeout(TIMEOUT, exports).await;
        let (packed, others) = exports.expect("exports wait for each other");

        resources.assert_idle();
        assert_eq!(packs.open.load(Ordering::SeqCst), 0);
        assert_eq!(packs.peak.load(Ordering::SeqCst), pack_files);
        assert_eq!(counts.fds.open.load(Ordering::SeqCst), 0);
        let peak = counts.fds.peak.load(Ordering::SeqCst);
        assert!(
            peak <= export_files + pack_files,
            "{peak} of {export_files} + {pack_files}"
        );
        for (output, scan) in others.iter().zip(&scans[EXPORTS..]) {
            output.assert_tables(&unit, scan).await;
        }
        if cancel {
            let waiting = packed.iter().filter(|result| {
                matches!(result, Err(error::Error::DatabaseExportCancelled { .. }))
            });
            assert_eq!(waiting.count(), EXPORTS - pack_files);
            assert!(packed.iter().all(|result| result.is_err()));
            assert_eq!(packs.aborted.load(Ordering::SeqCst), pack_files);
            let files = temp_files(directory.path());
            assert_eq!(files, EXPORTS * unit.logical_tables.len());
        } else {
            for (output, scan) in packed.into_iter().zip(&scans) {
                output.unwrap().assert_tables(&unit, scan).await;
            }
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn packs_never_take_the_descriptors_of_exports() {
        // Either all exports without a pack may run at once, or only one export at all.
        for export_files in [24, EXPORT_FDS as usize] {
            for cancel in [false, true] {
                export_with_and_without_packs(export_files, 2, cancel).await;
            }
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_exports_share_tight_memory() {
        const EXPORTS: u64 = 6;
        let unit = unit(30);
        let scans = (0..EXPORTS)
            .map(|export| interleaved(41 + export, 30, 500, 28))
            .collect::<Vec<_>>();
        // The pool has room for one to three files, so most exports wait for others. All
        // of them encode and spill on as many workers, and have few file descriptors.
        for files in 1..=3 {
            let mut limits = tight(&scans[0][0]);
            limits.output_bytes = files * MAX_RETAINED_BYTES;
            limits.encode_workers = files;
            limits.export_files = 5 * files;
            let directory = common_test_util::temp_dir::create_temp_dir("export_spill_shared");
            let counts = SpillCounts::default();
            let disk = counted_disk(directory.path(), &counts, || {});
            let resources = TestResources::new(limits, disk);
            let outputs = (0..EXPORTS)
                .map(|export| Output::in_memory(export % 2 == 0))
                .collect::<Vec<_>>();
            let token = CancellationToken::new();
            let exports = outputs.iter().zip(&scans).map(|(output, scan)| {
                export(&resources, &unit, output, stream(scan.clone()), &token)
            });
            futures::future::try_join_all(exports).await.unwrap();
            resources.assert_idle();
            let writers = counts.writers.peak.load(Ordering::SeqCst);
            assert!((1..=files).contains(&writers), "{writers} of {files}");
            let fds = counts.fds.peak.load(Ordering::SeqCst);
            assert!(fds < limits.export_files, "{fds} of {files}");
            for (output, scan) in outputs.iter().zip(&scans) {
                output.assert_tables(&unit, scan).await;
            }
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn abort_preserves_encoder_error_over_cancellation() {
        let unit = unit(1);
        let resources = TestResources::default();
        let output = Output::in_memory(false);
        let limits = LogicalTableExportLimits {
            row_group_rows: 1,
            ..Default::default()
        };
        let token = CancellationToken::new();
        let mut exporter = resources
            .exporter(&unit, output.destination(), limits, &token)
            .await
            .unwrap();
        let table_id = *unit.logical_tables.keys().next().unwrap();
        let schema = unit.logical_tables[&table_id].schema.clone();
        let (file, encoder) =
            common_datasource::parquet_row_group::RowGroupFile::open_with_creation(
                schema.clone(),
                output.store.clone(),
                "failing.parquet",
                Some(limits.writer_limits()),
                0,
                common_datasource::parquet_writer::ParquetCreationPolicy::Overwrite,
            )
            .await
            .unwrap();
        // Two rows exceed row_group_rows = 1 so the encoder job fails with a resource error.
        let mut random = Random(7);
        let raw = scan_batch(&mut random, vec![table_id, table_id]);
        let batch = raw
            .project(&unit.logical_tables[&table_id].projection)
            .unwrap();
        let batch_bytes = batch_memory_size(&batch);
        let permit = resources
            .memory
            .admit_batch(batch_bytes, &token)
            .await
            .unwrap();
        let reservation = resources
            .memory
            .reserve_encode(
                EncodeEstimate {
                    scratch_bytes: 1024,
                    output_bytes: 1024,
                },
                &token,
            )
            .await
            .unwrap();
        let job = EncodeJob {
            table_id,
            encoder,
            schema,
            ordinal: 0,
            input: EncodeInput::Memory(vec![ChargedBatch::new(batch, permit)]),
            memory: reservation,
        };
        assert!(exporter.encoders.submit(job).await.unwrap().is_none());
        // Wait for the background encoder job to fail and release its reservation
        // before aborting with a cancellation error.
        tokio::time::timeout(TIMEOUT, async {
            while resources.memory.in_use().1 > 0 {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .unwrap();
        let error = exporter
            .abort(error::LogicalTableExportCancelledSnafu.build())
            .await;
        assert!(
            matches!(error, error::Error::LogicalTableExportResource { .. }),
            "expected encoder resource error, got {error:?}"
        );
        file.abort().await.unwrap();
        resources.assert_idle();
    }
}
