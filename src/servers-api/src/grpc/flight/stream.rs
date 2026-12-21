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

use std::collections::VecDeque;
use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll, ready};
use std::time::{Duration, Instant};

use arrow_flight::FlightData;
use common_error::ext::ErrorExt;
use common_grpc::flight::{FlightEncoder, FlightMessage};
use common_recordbatch::recordbatch::merge_record_batches;
use common_recordbatch::{RecordBatch, SendableRecordBatchStream};
use common_telemetry::tracing::{Instrument, info_span};
use common_telemetry::tracing_context::{FutureExt, TracingContext};
use common_telemetry::{error, info, warn};
use datatypes::schema::SchemaRef;
use futures::channel::mpsc;
use futures::channel::mpsc::Sender;
use futures::future::poll_fn;
use futures::{SinkExt, Stream, StreamExt};
use pin_project::{pin_project, pinned_drop};
use query::options::scan_read_policy;
use session::context::{
    FLIGHT_METRICS_HEARTBEAT_INTERVAL, QueryContextRef,
    SUPPORT_FLIGHT_METRICS_BEFORE_BATCH_EXTENSION_KEY,
};
use snafu::ResultExt;
use store_api::storage::ScanReadPolicy;
use tokio::task::JoinHandle;
use tokio::time;

use crate::error;
use crate::grpc::FlightCompression;
use crate::grpc::flight::TonicResult;

pub enum FlightRecordBatchSource {
    RecordBatches(SendableRecordBatchStream),
    AffectedRows {
        rows: usize,
        metrics: Option<String>,
    },
}

/// Determines whether a Flight result is ready now or initialized asynchronously.
pub enum FlightRecordBatchStreamInput<F = std::future::Ready<TonicResult<FlightRecordBatchSource>>>
{
    Ready(FlightRecordBatchSource),
    Initializer(F),
}

impl FlightRecordBatchStreamInput {
    /// Creates an input from a source that is already available.
    pub fn ready(source: FlightRecordBatchSource) -> Self {
        Self::Ready(source)
    }
}

impl<F> FlightRecordBatchStreamInput<F> {
    /// Creates an input that obtains its source asynchronously.
    ///
    /// Errors from the initializer are returned through the Flight response stream.
    pub fn initializer(initializer: F) -> Self {
        Self::Initializer(initializer)
    }
}

/// Metrics collector for Flight stream with RAII logging pattern
struct StreamMetrics {
    send_schema_duration: Duration,
    send_record_batch_duration: Duration,
    send_metrics_duration: Duration,
    fetch_content_duration: Duration,
    record_batch_count: usize,
    metrics_count: usize,
    total_rows: usize,
    total_bytes: usize,
    should_log: bool,
}

impl StreamMetrics {
    fn new(should_log: bool) -> Self {
        Self {
            send_schema_duration: Duration::ZERO,
            send_record_batch_duration: Duration::ZERO,
            send_metrics_duration: Duration::ZERO,
            fetch_content_duration: Duration::ZERO,
            record_batch_count: 0,
            metrics_count: 0,
            total_rows: 0,
            total_bytes: 0,
            should_log,
        }
    }
}

impl Drop for StreamMetrics {
    fn drop(&mut self) {
        if self.should_log {
            info!(
                "flight_data_stream finished: \
                send_schema_duration={:?}, \
                send_record_batch_duration={:?}, \
                send_metrics_duration={:?}, \
                fetch_content_duration={:?}, \
                record_batch_count={}, \
                metrics_count={}, \
                total_rows={}, \
                total_bytes={}",
                self.send_schema_duration,
                self.send_record_batch_duration,
                self.send_metrics_duration,
                self.fetch_content_duration,
                self.record_batch_count,
                self.metrics_count,
                self.total_rows,
                self.total_bytes
            );
        }
    }
}

/// Coalesces consecutive ready record batches into one outgoing group.
///
/// The budgets are soft limits (flush thresholds) rather than strict admission
/// caps for under-budget batches: `push` appends a batch before reporting whether
/// to flush, so a group may exceed a budget by up to one batch. A batch that is
/// itself at or over a budget is never appended: it is forwarded as a singleton,
/// flushing the current group first when it was encountered inside a group.
struct BatchAccumulator {
    batches: Vec<RecordBatch>,
    rows: usize,
    bytes: usize,
}

impl BatchAccumulator {
    // Sized from the observed upstream batch shape: mito2 commonly emits ~2000-row
    // batches (~32-94KiB depending on row width), so a 1024-row budget marked every
    // such batch oversized and coalesced nothing. 4096 lets a few of those batches
    // group together; the byte budget stays the binding constraint for wide rows.
    const MAX_ROWS: usize = 4096;
    const MAX_BYTES: usize = 256 * 1024;
    const MAX_BATCHES: usize = 16;

    fn new() -> Self {
        Self {
            batches: Vec::new(),
            rows: 0,
            bytes: 0,
        }
    }

    /// Whether a batch already reaches a budget on its own, in which case the
    /// stream forwards it as a singleton instead of coalescing it. This applies
    /// both to a batch that starts a new group and to a batch encountered inside
    /// a group (the accumulated group is flushed first).
    fn reaches_budget(rows: usize, bytes: usize) -> bool {
        rows >= Self::MAX_ROWS || bytes >= Self::MAX_BYTES
    }

    fn is_empty(&self) -> bool {
        self.batches.is_empty()
    }

    /// Appends `batch` and reports whether the group should be flushed now.
    fn push(&mut self, batch: RecordBatch) -> bool {
        self.rows += batch.num_rows();
        self.bytes += batch.df_record_batch().get_array_memory_size();
        self.batches.push(batch);
        // Append-then-check: the group may exceed a budget by this batch.
        self.batches.len() >= Self::MAX_BATCHES || Self::reaches_budget(self.rows, self.bytes)
    }

    /// Removes and returns the accumulated batches in arrival order.
    ///
    /// Merging is left to the caller, which owns the stream schema.
    fn drain(&mut self) -> Vec<RecordBatch> {
        self.rows = 0;
        self.bytes = 0;
        std::mem::take(&mut self.batches)
    }
}

/// Forwards ready record batches on the non-verbose path, coalescing
/// consecutive small batches into one outgoing group before sending.
struct CoalescingBatcher {
    acc: BatchAccumulator,
    sent_first_batch: bool,
    recordbatch_schema: SchemaRef,
    /// The table watermark that was sent last, if the receiver wants them.
    table_watermark: Option<u32>,
    /// Emit a metrics snapshot right before forwarding ready batches when
    /// `EXPLAIN ANALYZE` runs against a client that accepts pre-batch metrics.
    send_metrics_before_batch: bool,
}

impl CoalescingBatcher {
    fn new(
        recordbatch_schema: SchemaRef,
        send_table_watermarks: bool,
        send_metrics_before_batch: bool,
    ) -> Self {
        Self {
            acc: BatchAccumulator::new(),
            sent_first_batch: false,
            recordbatch_schema,
            table_watermark: send_table_watermarks.then_some(0),
            send_metrics_before_batch,
        }
    }

    async fn send_pre_batch_metrics(
        &mut self,
        recordbatches: &mut SendableRecordBatchStream,
        tx: &mut Sender<TonicResult<FlightMessage>>,
        metrics: &mut StreamMetrics,
        last_metrics_str: &mut Option<String>,
    ) -> bool {
        if !self.send_metrics_before_batch {
            return true;
        }
        let Some(mut current) = recordbatches.metrics() else {
            return true;
        };
        // Keep table_watermark at the last watermark already published after
        // sent batches so `send_table_watermark` remains the sole place that
        // advances it strictly after all fetched batches have been sent.
        if let Some(last_watermark) = self.table_watermark {
            current.table_watermark = (last_watermark > 0).then_some(last_watermark);
        }
        let Ok(metrics_str) = serde_json::to_string(&current) else {
            return true;
        };
        FlightRecordBatchStream::send_metrics_if_changed(tx, metrics, last_metrics_str, metrics_str)
            .await
    }

    /// Sends the table watermark of a bulk scan if it has changed. All batches that the
    /// source has returned must have been sent.
    async fn send_table_watermark(
        &mut self,
        recordbatches: &mut SendableRecordBatchStream,
        tx: &mut Sender<TonicResult<FlightMessage>>,
        metrics: &mut StreamMetrics,
        last_metrics_str: &mut Option<String>,
    ) -> bool {
        if self.table_watermark.is_none() {
            return true;
        }
        let current = recordbatches.metrics();
        let current = current.filter(|metrics| metrics.table_watermark > self.table_watermark);
        let Some(current) = current else {
            return true;
        };
        self.table_watermark = current.table_watermark;
        match serde_json::to_string(&current) {
            Ok(current) => {
                *last_metrics_str = Some(current.clone());
                FlightRecordBatchStream::send_metrics(tx, metrics, current).await
            }
            Err(_) => true,
        }
    }

    /// Runs the coalescing loop until the source stream ends or fails. Returns
    /// `true` on normal EOF, `false` when it stopped early on an error or a failed
    /// send.
    async fn run(
        &mut self,
        recordbatches: &mut SendableRecordBatchStream,
        tx: &mut Sender<TonicResult<FlightMessage>>,
        metrics: &mut StreamMetrics,
        last_metrics_str: &mut Option<String>,
    ) -> bool {
        loop {
            let start = Instant::now();
            let batch_or_err = recordbatches.next().in_current_span().await;
            metrics.fetch_content_duration += start.elapsed();
            let Some(batch_or_err) = batch_or_err else {
                break;
            };
            let recordbatch = match batch_or_err {
                Ok(recordbatch) => recordbatch,
                Err(e) => {
                    if e.status_code().should_log_error() {
                        error!("{e:?}");
                    }
                    let e = Err(e).context(error::CollectRecordbatchSnafu);
                    if let Err(e) = tx.send(e.map_err(|x| x.into())).await {
                        warn!(e; "stop sending Flight data");
                    }
                    return false;
                }
            };
            let batch_rows = recordbatch.num_rows();
            let batch_bytes = recordbatch.df_record_batch().get_array_memory_size();
            metrics.total_rows += batch_rows;
            metrics.record_batch_count += 1;
            metrics.total_bytes += batch_bytes;

            // The first batch is forwarded immediately, and any batch that is
            // already at or over a budget on its own passes through as a
            // singleton. An under-budget batch starts a group instead; batches
            // encountered inside a group are appended first and the budgets are
            // checked afterwards.
            if !self.sent_first_batch || BatchAccumulator::reaches_budget(batch_rows, batch_bytes) {
                if !self
                    .send_pre_batch_metrics(recordbatches, tx, metrics, last_metrics_str)
                    .await
                {
                    return false;
                }
                let start = Instant::now();
                if let Err(e) = tx
                    .send(Ok(FlightMessage::RecordBatch(
                        recordbatch.into_df_record_batch(),
                    )))
                    .await
                {
                    warn!(e; "stop sending Flight data");
                    return false;
                }
                metrics.send_record_batch_duration += start.elapsed();
                self.sent_first_batch = true;
                if !self
                    .send_table_watermark(recordbatches, tx, metrics, last_metrics_str)
                    .await
                {
                    return false;
                }
                continue;
            }

            // Coalesce ready batches until a budget is reached: under-budget
            // batches are appended first and the budgets are checked afterwards.
            // A batch that is itself at or over a budget is held back instead so
            // it is not copied into the aggregate.
            debug_assert!(self.acc.is_empty(), "the previous group must be flushed");
            let mut should_flush = self.acc.push(recordbatch);
            let mut eof = false;
            let mut stream_error = None;
            let mut pending_oversized = None;
            while !should_flush {
                let start = Instant::now();
                let next = poll_fn(|cx| Poll::Ready(recordbatches.as_mut().poll_next(cx))).await;
                metrics.fetch_content_duration += start.elapsed();
                match next {
                    Poll::Ready(Some(Ok(recordbatch))) => {
                        // Every fetched batch is counted exactly once here,
                        // including a batch that is held back below.
                        let batch_rows = recordbatch.num_rows();
                        let batch_bytes = recordbatch.df_record_batch().get_array_memory_size();
                        metrics.total_rows += batch_rows;
                        metrics.record_batch_count += 1;
                        metrics.total_bytes += batch_bytes;
                        if BatchAccumulator::reaches_budget(batch_rows, batch_bytes) {
                            // The batch is at or over a budget on its own: flush
                            // the accumulated group first, then forward it as its
                            // own singleton (see below) instead of copying it
                            // into the aggregate.
                            pending_oversized = Some(recordbatch);
                            break;
                        }
                        should_flush = self.acc.push(recordbatch);
                    }
                    Poll::Ready(Some(Err(e))) => {
                        stream_error = Some(e);
                        break;
                    }
                    Poll::Ready(None) => {
                        eof = true;
                        break;
                    }
                    Poll::Pending => break,
                }
            }

            let mut batches = self.acc.drain();
            if batches.len() >= 2
                && let Ok(merged) = merge_record_batches(self.recordbatch_schema.clone(), &batches)
            {
                // Reuse the buffer in place: the source batches are dropped here
                // (and their memory released) instead of staying alive across the
                // send loop below, which may block on backpressure.
                batches.clear();
                batches.push(merged);
            }
            if (!batches.is_empty() || pending_oversized.is_some())
                && !self
                    .send_pre_batch_metrics(recordbatches, tx, metrics, last_metrics_str)
                    .await
            {
                return false;
            }
            for recordbatch in batches {
                let start = Instant::now();
                if let Err(e) = tx
                    .send(Ok(FlightMessage::RecordBatch(
                        recordbatch.into_df_record_batch(),
                    )))
                    .await
                {
                    warn!(e; "stop sending Flight data");
                    return false;
                }
                metrics.send_record_batch_duration += start.elapsed();
            }
            // A batch encountered inside the group that is itself at or over a
            // budget was held back: the accumulated group has been flushed and
            // sent above, so forward it now as its own singleton. Its
            // total_rows/total_bytes/record_batch_count were already counted when
            // it was fetched.
            if let Some(recordbatch) = pending_oversized {
                let start = Instant::now();
                if let Err(e) = tx
                    .send(Ok(FlightMessage::RecordBatch(
                        recordbatch.into_df_record_batch(),
                    )))
                    .await
                {
                    warn!(e; "stop sending Flight data");
                    return false;
                }
                metrics.send_record_batch_duration += start.elapsed();
            }
            if let Some(e) = stream_error {
                if e.status_code().should_log_error() {
                    error!("{e:?}");
                }
                let e = Err(e).context(error::CollectRecordbatchSnafu);
                if let Err(e) = tx.send(e.map_err(|x| x.into())).await {
                    warn!(e; "stop sending Flight data");
                }
                return false;
            }
            if eof {
                break;
            }
            if !self
                .send_table_watermark(recordbatches, tx, metrics, last_metrics_str)
                .await
            {
                return false;
            }
        }
        true
    }
}

/// Per-stream framing controls derived from the request's [`QueryContext`].
#[derive(Default, Clone, Copy)]
struct FlightStreamOptions {
    should_send_partial_metrics: bool,
    send_metrics_before_batch: bool,
    can_send_pending_metrics_before_batch: bool,
    send_table_watermarks: bool,
}

#[pin_project(PinnedDrop)]
pub struct FlightRecordBatchStream {
    #[pin]
    rx: mpsc::Receiver<Result<FlightMessage, tonic::Status>>,
    join_handle: JoinHandle<()>,
    done: bool,
    encoder: FlightEncoder,
    buffer: VecDeque<FlightData>,
}

impl FlightRecordBatchStream {
    async fn send_metrics(
        tx: &mut Sender<TonicResult<FlightMessage>>,
        metrics: &mut StreamMetrics,
        metrics_str: String,
    ) -> bool {
        metrics.metrics_count += 1;
        let start = Instant::now();
        if let Err(e) = tx.send(Ok(FlightMessage::Metrics(metrics_str))).await {
            warn!(e; "stop sending Flight data");
            return false;
        }
        metrics.send_metrics_duration += start.elapsed();
        true
    }

    async fn send_metrics_if_changed(
        tx: &mut Sender<TonicResult<FlightMessage>>,
        metrics: &mut StreamMetrics,
        last_metrics_str: &mut Option<String>,
        metrics_str: String,
    ) -> bool {
        if last_metrics_str.as_deref() == Some(metrics_str.as_str()) {
            return true;
        }

        *last_metrics_str = Some(metrics_str.clone());
        Self::send_metrics(tx, metrics, metrics_str).await
    }

    pub fn new<F>(
        input: FlightRecordBatchStreamInput<F>,
        tracing_context: TracingContext,
        compression: FlightCompression,
        query_ctx: QueryContextRef,
    ) -> Self
    where
        F: Future<Output = TonicResult<FlightRecordBatchSource>> + Send + 'static,
    {
        let (mut tx, rx) = mpsc::channel::<TonicResult<FlightMessage>>(1);
        let source_type = match &input {
            FlightRecordBatchStreamInput::Ready(FlightRecordBatchSource::RecordBatches(_)) => {
                "record_batches"
            }
            FlightRecordBatchStreamInput::Ready(FlightRecordBatchSource::AffectedRows {
                ..
            }) => "affected_rows",
            FlightRecordBatchStreamInput::Initializer(_) => "initializer",
        };
        let initializer_tracing_context = tracing_context.clone();
        let join_handle = common_runtime::spawn_global(
            async move {
                let source = async move {
                    match input {
                        FlightRecordBatchStreamInput::Ready(source) => Ok(source),
                        FlightRecordBatchStreamInput::Initializer(initializer) => initializer.await,
                    }
                }
                .trace(
                    initializer_tracing_context
                        .attach(info_span!("flight_data_stream_init", source_type)),
                )
                .await;

                match source {
                    Ok(FlightRecordBatchSource::RecordBatches(recordbatches)) => {
                        // Verbose responses preserve their existing per-batch metrics behavior.
                        let should_send_partial_metrics = query_ctx.explain_verbose();
                        let supports_metrics_before_batch = query_ctx
                            .remote_query_id()
                            .zip(
                                query_ctx
                                    .extension(SUPPORT_FLIGHT_METRICS_BEFORE_BATCH_EXTENSION_KEY),
                            )
                            .is_some_and(|(remote_query_id, capability)| {
                                capability == remote_query_id
                            });
                        // When a client advertises pre-batch metrics support for EXPLAIN ANALYZE,
                        // emit the live metrics snapshot before forwarding each ready batch so an
                        // early-stopping parent (such as a Frontend LIMIT) still receives Stage 1
                        // metrics and row estimates. Older clients omit the capability and receive
                        // the legacy batch-before-metrics framing.
                        let send_metrics_before_batch =
                            query_ctx.is_explain_analyze() && supports_metrics_before_batch;
                        let can_send_pending_metrics_before_batch = should_send_partial_metrics
                            && query_ctx.live_analyze_metrics_enabled()
                            && supports_metrics_before_batch;
                        Self::flight_data_stream(
                            recordbatches,
                            tx,
                            FlightStreamOptions {
                                should_send_partial_metrics,
                                send_metrics_before_batch,
                                can_send_pending_metrics_before_batch,
                                send_table_watermarks: scan_read_policy(&query_ctx)
                                    == ScanReadPolicy::BulkOnce,
                            },
                        )
                        .await;
                    }
                    Ok(FlightRecordBatchSource::AffectedRows { rows, metrics }) => {
                        let _ = tx
                            .send(Ok(FlightMessage::AffectedRows { rows, metrics }))
                            .await;
                    }
                    Err(status) => {
                        let _ = tx.send(Err(status)).await;
                    }
                }
            }
            .trace(tracing_context.attach(info_span!("flight_data_stream"))),
        );
        let encoder = if compression.arrow_compression() {
            FlightEncoder::default()
        } else {
            FlightEncoder::with_compression_disabled()
        };
        Self {
            rx,
            join_handle,
            done: false,
            encoder,
            buffer: VecDeque::new(),
        }
    }

    async fn flight_data_stream(
        mut recordbatches: SendableRecordBatchStream,
        mut tx: Sender<TonicResult<FlightMessage>>,
        options: FlightStreamOptions,
    ) {
        let mut metrics = StreamMetrics::new(options.should_send_partial_metrics);
        let mut last_metrics_str = None;
        let recordbatch_schema = recordbatches.schema();
        let schema = recordbatch_schema.arrow_schema().clone();
        let start = Instant::now();
        if let Err(e) = tx.send(Ok(FlightMessage::Schema(schema))).await {
            warn!(e; "stop sending Flight data");
            return;
        }
        metrics.send_schema_duration += start.elapsed();

        // Each path reports whether it reached normal EOF. On any error or failed
        // send the path stops early and the final-metrics tail must be skipped:
        // final metrics are only sent after a cleanly completed stream.
        let reached_eof = if options.should_send_partial_metrics {
            Self::verbose_metrics_stream(
                &mut recordbatches,
                &mut tx,
                &mut metrics,
                &mut last_metrics_str,
                options.send_metrics_before_batch,
                options.can_send_pending_metrics_before_batch,
            )
            .await
        } else {
            CoalescingBatcher::new(
                recordbatch_schema.clone(),
                options.send_table_watermarks,
                options.send_metrics_before_batch,
            )
            .run(
                &mut recordbatches,
                &mut tx,
                &mut metrics,
                &mut last_metrics_str,
            )
            .await
        };
        if !reached_eof {
            return;
        }

        // Make the last package pass metrics exactly once at EOF.
        if let Some(metrics_str) = recordbatches
            .metrics()
            .and_then(|m| serde_json::to_string(&m).ok())
        {
            let _ = Self::send_metrics(&mut tx, &mut metrics, metrics_str).await;
        }
    }

    /// On the verbose path, sends every record batch individually and forwards
    /// partial metrics whenever they change.
    /// Returns `true` when the source stream reached normal EOF, `false` when it
    /// stopped early on an error or a failed send.
    async fn verbose_metrics_stream(
        recordbatches: &mut SendableRecordBatchStream,
        tx: &mut Sender<TonicResult<FlightMessage>>,
        metrics: &mut StreamMetrics,
        last_metrics_str: &mut Option<String>,
        send_metrics_before_batch: bool,
        can_send_pending_metrics_before_batch: bool,
    ) -> bool {
        loop {
            let start = Instant::now();
            let batch_or_err = if can_send_pending_metrics_before_batch {
                match time::timeout(
                    FLIGHT_METRICS_HEARTBEAT_INTERVAL,
                    recordbatches.next().in_current_span(),
                )
                .await
                {
                    Ok(result) => result,
                    Err(_) => {
                        if let Some(metrics_str) = recordbatches
                            .metrics()
                            .and_then(|m| serde_json::to_string(&m).ok())
                            && !Self::send_metrics_if_changed(
                                tx,
                                metrics,
                                last_metrics_str,
                                metrics_str,
                            )
                            .await
                        {
                            return false;
                        }
                        metrics.fetch_content_duration += start.elapsed();
                        continue;
                    }
                }
            } else {
                recordbatches.next().in_current_span().await
            };
            metrics.fetch_content_duration += start.elapsed();
            let Some(batch_or_err) = batch_or_err else {
                break;
            };
            match batch_or_err {
                Ok(recordbatch) => {
                    metrics.total_rows += recordbatch.num_rows();
                    metrics.record_batch_count += 1;
                    metrics.total_bytes += recordbatch.df_record_batch().get_array_memory_size();
                    if send_metrics_before_batch
                        && let Some(metrics_str) = recordbatches
                            .metrics()
                            .and_then(|m| serde_json::to_string(&m).ok())
                        && !Self::send_metrics_if_changed(
                            tx,
                            metrics,
                            last_metrics_str,
                            metrics_str,
                        )
                        .await
                    {
                        return false;
                    }
                    let start = Instant::now();
                    if let Err(e) = tx
                        .send(Ok(FlightMessage::RecordBatch(
                            recordbatch.into_df_record_batch(),
                        )))
                        .await
                    {
                        warn!(e; "stop sending Flight data");
                        return false;
                    }
                    metrics.send_record_batch_duration += start.elapsed();
                    if !send_metrics_before_batch
                        && let Some(metrics_str) = recordbatches
                            .metrics()
                            .and_then(|m| serde_json::to_string(&m).ok())
                        && {
                            *last_metrics_str = Some(metrics_str.clone());
                            !Self::send_metrics(tx, metrics, metrics_str).await
                        }
                    {
                        return false;
                    }
                }
                Err(e) => {
                    if e.status_code().should_log_error() {
                        error!("{e:?}");
                    }
                    let e = Err(e).context(error::CollectRecordbatchSnafu);
                    if let Err(e) = tx.send(e.map_err(|x| x.into())).await {
                        warn!(e; "stop sending Flight data");
                    }
                    return false;
                }
            }
        }
        true
    }
}

#[pinned_drop]
impl PinnedDrop for FlightRecordBatchStream {
    fn drop(self: Pin<&mut Self>) {
        self.join_handle.abort();
    }
}

impl Stream for FlightRecordBatchStream {
    type Item = TonicResult<FlightData>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.project();
        if *this.done {
            Poll::Ready(None)
        } else {
            if let Some(x) = this.buffer.pop_front() {
                return Poll::Ready(Some(Ok(x)));
            }
            match this.rx.poll_next(cx) {
                Poll::Ready(None) => {
                    // The channel also closes when the producer task panics, so
                    // check how the task ended before reporting the end of the data.
                    let result = ready!(Pin::new(this.join_handle).poll(cx));
                    *this.done = true;
                    match result.context(error::JoinTaskSnafu) {
                        Ok(()) => Poll::Ready(None),
                        Err(e) => {
                            error!(e; "Flight data stream task failed");
                            Poll::Ready(Some(Err(e.into())))
                        }
                    }
                }
                Poll::Ready(Some(result)) => match result {
                    Ok(flight_message) => {
                        let mut iter = this.encoder.encode(flight_message).into_iter();
                        let Some(first) = iter.next() else {
                            // Safety: `iter` on a type of `Vec1`, which is guaranteed to have
                            // at least one element.
                            unreachable!()
                        };
                        this.buffer.extend(iter);
                        Poll::Ready(Some(Ok(first)))
                    }
                    Err(e) => {
                        *this.done = true;
                        Poll::Ready(Some(Err(e)))
                    }
                },
                Poll::Pending => Poll::Pending,
            }
        }
    }
}

#[cfg(test)]
mod test {
    use std::pin::Pin;
    use std::sync::Arc;
    use std::task::{Context, Poll};
    use std::time::Duration;

    use common_grpc::flight::{FlightDecoder, FlightMessage};
    use common_recordbatch::adapter::RecordBatchMetrics;
    use common_recordbatch::error::CreateRecordBatchesSnafu;
    use common_recordbatch::{OrderOption, RecordBatch, RecordBatchStream, RecordBatches};
    use datatypes::arrow::array::{ArrayRef, DictionaryArray, Int32Array, StringArray};
    use datatypes::arrow::datatypes::Int32Type;
    use datatypes::prelude::*;
    use datatypes::schema::{ColumnSchema, Schema, SchemaRef};
    use datatypes::vectors::{DictionaryVector, Int32Vector};
    use futures::StreamExt;
    use session::context::{
        LIVE_ANALYZE_METRICS_EXTENSION_KEY, QueryContext,
        SUPPORT_FLIGHT_METRICS_BEFORE_BATCH_EXTENSION_KEY,
    };

    use super::*;

    struct PendingMetricsStream {
        schema: SchemaRef,
        metrics: RecordBatchMetrics,
    }

    struct MetricsThenBatchStream {
        schema: SchemaRef,
        metrics: RecordBatchMetrics,
        rx: tokio::sync::mpsc::UnboundedReceiver<common_recordbatch::error::Result<RecordBatch>>,
    }

    enum ScriptedItem {
        Batch(common_recordbatch::error::Result<RecordBatch>),
        Pending,
        PersistentPending,
    }

    struct ScriptedBatchStream {
        schema: SchemaRef,
        items: VecDeque<ScriptedItem>,
        poll_count: Arc<std::sync::atomic::AtomicUsize>,
    }

    struct DropFlagStream {
        schema: SchemaRef,
        dropped: Arc<std::sync::atomic::AtomicBool>,
    }

    fn query_context_with_matching_capability() -> Arc<QueryContext> {
        let query_ctx = QueryContext::arc();
        let remote_query_id = query_ctx
            .remote_query_id()
            .expect("query context must have remote query id")
            .to_string();
        let mut query_ctx = (*query_ctx).clone();
        query_ctx.set_extension(
            SUPPORT_FLIGHT_METRICS_BEFORE_BATCH_EXTENSION_KEY,
            remote_query_id,
        );
        Arc::new(query_ctx)
    }

    fn query_context_with_live_metrics_and_matching_capability() -> Arc<QueryContext> {
        let mut query_ctx = (*query_context_with_matching_capability()).clone();
        query_ctx.enable_live_analyze_metrics();
        Arc::new(query_ctx)
    }

    impl RecordBatchStream for PendingMetricsStream {
        fn schema(&self) -> SchemaRef {
            self.schema.clone()
        }

        fn output_ordering(&self) -> Option<&[OrderOption]> {
            None
        }

        fn metrics(&self) -> Option<RecordBatchMetrics> {
            Some(self.metrics.clone())
        }
    }

    impl Stream for PendingMetricsStream {
        type Item = common_recordbatch::error::Result<RecordBatch>;

        fn poll_next(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
            Poll::Pending
        }
    }

    impl RecordBatchStream for MetricsThenBatchStream {
        fn schema(&self) -> SchemaRef {
            self.schema.clone()
        }

        fn output_ordering(&self) -> Option<&[OrderOption]> {
            None
        }

        fn metrics(&self) -> Option<RecordBatchMetrics> {
            Some(self.metrics.clone())
        }
    }

    impl Stream for MetricsThenBatchStream {
        type Item = common_recordbatch::error::Result<RecordBatch>;

        fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
            self.rx.poll_recv(cx)
        }
    }

    impl RecordBatchStream for ScriptedBatchStream {
        fn schema(&self) -> SchemaRef {
            self.schema.clone()
        }

        fn output_ordering(&self) -> Option<&[OrderOption]> {
            None
        }

        fn metrics(&self) -> Option<RecordBatchMetrics> {
            Some(RecordBatchMetrics::default())
        }
    }

    impl Stream for ScriptedBatchStream {
        type Item = common_recordbatch::error::Result<RecordBatch>;

        fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
            self.poll_count
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            match self.items.pop_front() {
                Some(ScriptedItem::Batch(item)) => Poll::Ready(Some(item)),
                Some(ScriptedItem::Pending) => {
                    cx.waker().wake_by_ref();
                    Poll::Pending
                }
                Some(ScriptedItem::PersistentPending) => {
                    self.items.push_front(ScriptedItem::PersistentPending);
                    Poll::Pending
                }
                None => Poll::Ready(None),
            }
        }
    }

    impl RecordBatchStream for DropFlagStream {
        fn schema(&self) -> SchemaRef {
            self.schema.clone()
        }

        fn output_ordering(&self) -> Option<&[OrderOption]> {
            None
        }

        fn metrics(&self) -> Option<RecordBatchMetrics> {
            None
        }
    }

    impl Stream for DropFlagStream {
        type Item = common_recordbatch::error::Result<RecordBatch>;

        fn poll_next(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
            Poll::Pending
        }
    }

    impl Drop for DropFlagStream {
        fn drop(&mut self) {
            self.dropped
                .store(true, std::sync::atomic::Ordering::Relaxed);
        }
    }

    fn int_batch(schema: SchemaRef, values: impl IntoIterator<Item = i32>) -> RecordBatch {
        RecordBatch::new(
            schema,
            vec![Arc::new(Int32Vector::from_iter_values(values)) as VectorRef],
        )
        .unwrap()
    }

    async fn flight_messages_with_context(
        recordbatches: SendableRecordBatchStream,
        query_ctx: Arc<QueryContext>,
    ) -> Vec<TonicResult<FlightMessage>> {
        let mut stream = FlightRecordBatchStream::new(
            FlightRecordBatchStreamInput::ready(FlightRecordBatchSource::RecordBatches(
                recordbatches,
            )),
            TracingContext::default(),
            FlightCompression::default(),
            query_ctx,
        );
        let decoder = &mut FlightDecoder::default();
        let mut messages = Vec::new();
        while let Some(data) = stream.next().await {
            match data {
                Ok(data) => {
                    if let Some(message) = decoder.try_decode(&data).unwrap() {
                        messages.push(Ok(message));
                    }
                }
                Err(status) => messages.push(Err(status)),
            }
        }
        messages
    }

    async fn flight_messages(
        recordbatches: SendableRecordBatchStream,
    ) -> Vec<TonicResult<FlightMessage>> {
        flight_messages_with_context(recordbatches, QueryContext::arc()).await
    }

    #[tokio::test]
    async fn test_drop_cancels_and_releases_upstream_stream() {
        let schema = Arc::new(Schema::new(vec![ColumnSchema::new(
            "a",
            ConcreteDataType::int32_datatype(),
            false,
        )]));
        let dropped = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let stream = FlightRecordBatchStream::new(
            FlightRecordBatchStreamInput::ready(FlightRecordBatchSource::RecordBatches(Box::pin(
                DropFlagStream {
                    schema,
                    dropped: dropped.clone(),
                },
            ))),
            TracingContext::default(),
            FlightCompression::default(),
            QueryContext::arc(),
        );
        drop(stream);
        tokio::time::timeout(Duration::from_secs(1), async {
            while !dropped.load(std::sync::atomic::Ordering::Relaxed) {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("dropping Flight stream must release upstream");
    }

    #[tokio::test]
    async fn test_panic_after_first_batch_is_reported_instead_of_end() {
        let schema = Arc::new(Schema::new(vec![ColumnSchema::new(
            "a",
            ConcreteDataType::int32_datatype(),
            false,
        )]));
        let first = int_batch(schema.clone(), [1]);
        let source = futures::stream::iter([Ok(first)]).chain(futures::stream::once(async {
            panic!("record batch stream panicked")
        }));
        let recordbatches: SendableRecordBatchStream = Box::pin(
            common_recordbatch::RecordBatchStreamWrapper::new(schema, Box::pin(source)),
        );

        let messages = flight_messages(recordbatches).await;

        // A truncated result must never look like a complete one.
        assert_eq!(3, messages.len(), "{messages:?}");
        assert!(matches!(messages[0], Ok(FlightMessage::Schema(_))));
        assert!(matches!(messages[1], Ok(FlightMessage::RecordBatch(_))));
        let status = messages[2].as_ref().unwrap_err();
        assert!(
            status.message().contains("Failed to join task"),
            "{status:?}"
        );
    }

    #[tokio::test]
    async fn test_first_batch_is_sent_before_any_additional_poll() {
        let schema = Arc::new(Schema::new(vec![ColumnSchema::new(
            "a",
            ConcreteDataType::int32_datatype(),
            false,
        )]));
        let poll_count = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let recordbatches: SendableRecordBatchStream = Box::pin(ScriptedBatchStream {
            schema: schema.clone(),
            items: VecDeque::from([
                ScriptedItem::Batch(Ok(int_batch(schema.clone(), [1]))),
                ScriptedItem::PersistentPending,
            ]),
            poll_count: poll_count.clone(),
        });
        // With capacity 1 the schema is queued and the first-batch send().await
        // stays pending (the futures mpsc channel reserves a slot per sender, so
        // the batch may be enqueued but its send flush does not complete) until
        // the test consumes the schema. This holds the producer at the first-batch
        // send, where the upstream poll count is observable (an implementation
        // that polled the source again before sending would have counted 2).
        let (tx, mut rx) = mpsc::channel::<TonicResult<FlightMessage>>(1);
        let handle = tokio::spawn(FlightRecordBatchStream::flight_data_stream(
            recordbatches,
            tx,
            FlightStreamOptions::default(),
        ));
        tokio::time::timeout(Duration::from_secs(1), async {
            while poll_count.load(std::sync::atomic::Ordering::Relaxed) < 1 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the producer must fetch the first batch");
        // No task switch between here and the assertion: the producer is blocked
        // on the first-batch send, which frees up only once the schema below is
        // consumed.
        assert_eq!(
            poll_count.load(std::sync::atomic::Ordering::Relaxed),
            1,
            "the first batch must be sent before polling the source again"
        );
        assert!(matches!(
            rx.next().await.unwrap().unwrap(),
            FlightMessage::Schema(_)
        ));
        let first = rx.next().await.unwrap().unwrap();
        let FlightMessage::RecordBatch(batch) = first else {
            panic!("expected the first record batch");
        };
        assert_eq!(batch.num_rows(), 1);
        handle.abort();
    }

    #[tokio::test]
    async fn test_ready_only_coalesces_later_batches_without_polling_after_first() {
        let schema = Arc::new(Schema::new(vec![ColumnSchema::new(
            "a",
            ConcreteDataType::int32_datatype(),
            false,
        )]));
        let poll_count = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let recordbatches = Box::pin(ScriptedBatchStream {
            schema: schema.clone(),
            items: VecDeque::from([
                ScriptedItem::Batch(Ok(int_batch(schema.clone(), [1]))),
                ScriptedItem::Batch(Ok(int_batch(schema.clone(), [2]))),
                ScriptedItem::Batch(Ok(int_batch(schema.clone(), [3]))),
            ]),
            poll_count: poll_count.clone(),
        });

        let messages = flight_messages(recordbatches).await;
        assert_eq!(poll_count.load(std::sync::atomic::Ordering::Relaxed), 4);
        assert!(matches!(messages[0], Ok(FlightMessage::Schema(_))));
        let FlightMessage::RecordBatch(first) = messages[1].as_ref().unwrap() else {
            panic!("expected the first record batch");
        };
        assert_eq!(first.num_rows(), 1);
        let FlightMessage::RecordBatch(merged) = messages[2].as_ref().unwrap() else {
            panic!("expected the coalesced record batch");
        };
        assert_eq!(merged.num_rows(), 2);
    }

    /// Regression test: after a successful merge the original source batches are
    /// dropped before the merged group is sent, so their memory is not held across
    /// a backpressured send.
    ///
    /// A `Weak` is used because retention across an await is not observable
    /// structurally. The producer is pinned inside the merged send().await: the
    /// test only consumes the schema, so the first batch is queued and the merged
    /// send flush stays pending (the futures mpsc channel reserves a slot per
    /// sender), and the producer can neither complete the merged send nor poll
    /// the source again.
    #[tokio::test]
    async fn test_merged_source_batches_are_released_before_send() {
        let schema = Arc::new(Schema::new(vec![ColumnSchema::new(
            "a",
            ConcreteDataType::int32_datatype(),
            false,
        )]));
        // A primitive (non-buffer-sharing) source array that the test tracks.
        let tracked: ArrayRef = Arc::new(Int32Array::from(vec![2]));
        let weak = Arc::downgrade(&tracked);
        let tracked_batch = RecordBatch::from_df_record_batch(
            schema.clone(),
            common_recordbatch::DfRecordBatch::try_new(
                schema.arrow_schema().clone(),
                vec![tracked.clone()],
            )
            .unwrap(),
        );
        // Drop the only other strong reference: after this, the tracked array is
        // owned exclusively by the tracked source batch.
        drop(tracked);

        // The first batch is forwarded immediately; the tracked batch plus 15 more
        // small batches fill a 16-batch group that is merged into one send.
        let mut items = vec![ScriptedItem::Batch(Ok(int_batch(schema.clone(), [1])))];
        items.push(ScriptedItem::Batch(Ok(tracked_batch)));
        items.extend((0..15).map(|_| ScriptedItem::Batch(Ok(int_batch(schema.clone(), [3])))));
        let poll_count = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let recordbatches: SendableRecordBatchStream = Box::pin(ScriptedBatchStream {
            schema: schema.clone(),
            items: items.into(),
            poll_count: poll_count.clone(),
        });
        let (tx, mut rx) = mpsc::channel::<TonicResult<FlightMessage>>(1);
        let handle = tokio::spawn(FlightRecordBatchStream::flight_data_stream(
            recordbatches,
            tx,
            FlightStreamOptions::default(),
        ));
        assert!(matches!(
            rx.next().await.unwrap().unwrap(),
            FlightMessage::Schema(_)
        ));

        // 1 poll for the first batch plus 16 polls for the group.
        tokio::time::timeout(Duration::from_secs(1), async {
            while poll_count.load(std::sync::atomic::Ordering::Relaxed) != 17 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the 16-batch group must be fetched");
        // The merge happens synchronously right after the last fetch, so the source
        // batches must be released without waiting for the blocked send.
        tokio::time::timeout(Duration::from_secs(1), async {
            while weak.upgrade().is_some() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the merged source batches must be released before the merged group is sent");
        assert_eq!(
            poll_count.load(std::sync::atomic::Ordering::Relaxed),
            17,
            "the producer must still be blocked on the merged send"
        );
        handle.abort();
    }

    #[tokio::test]
    async fn test_ready_only_exact_row_cap_flushes() {
        let schema = Arc::new(Schema::new(vec![ColumnSchema::new(
            "a",
            ConcreteDataType::int32_datatype(),
            false,
        )]));
        let poll_count = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let recordbatches = Box::pin(ScriptedBatchStream {
            schema: schema.clone(),
            items: VecDeque::from([
                ScriptedItem::Batch(Ok(int_batch(schema.clone(), [1]))),
                ScriptedItem::Batch(Ok(int_batch(schema.clone(), [1]))),
                ScriptedItem::Batch(Ok(int_batch(schema.clone(), 0..4095))),
                ScriptedItem::PersistentPending,
            ]),
            poll_count: poll_count.clone(),
        });
        let (tx, mut rx) = mpsc::channel::<TonicResult<FlightMessage>>(1);
        let handle = tokio::spawn(FlightRecordBatchStream::flight_data_stream(
            recordbatches,
            tx,
            FlightStreamOptions::default(),
        ));

        assert!(matches!(
            rx.next().await.unwrap().unwrap(),
            FlightMessage::Schema(_)
        ));
        tokio::time::timeout(Duration::from_secs(1), async {
            while poll_count.load(std::sync::atomic::Ordering::Relaxed) != 3 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("exact-cap group must be formed");
        assert!(matches!(
            rx.next().await.unwrap().unwrap(),
            FlightMessage::RecordBatch(_)
        ));
        let FlightMessage::RecordBatch(batch) = rx.next().await.unwrap().unwrap() else {
            panic!("expected the exact-cap group");
        };
        assert_eq!(batch.num_rows(), 4096);
        handle.abort();
    }

    #[tokio::test]
    async fn test_over_cap_batch_inside_group_is_sent_as_singleton() {
        let schema = Arc::new(Schema::new(vec![ColumnSchema::new(
            "a",
            ConcreteDataType::int32_datatype(),
            false,
        )]));
        let poll_count = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let messages = flight_messages(Box::pin(ScriptedBatchStream {
            schema: schema.clone(),
            items: VecDeque::from([
                ScriptedItem::Batch(Ok(int_batch(schema.clone(), [1]))),
                ScriptedItem::Batch(Ok(int_batch(schema.clone(), [2]))),
                ScriptedItem::Batch(Ok(int_batch(schema.clone(), 0..4096))),
            ]),
            poll_count: poll_count.clone(),
        }))
        .await;
        let batches = messages
            .iter()
            .filter_map(|message| match message.as_ref().unwrap() {
                FlightMessage::RecordBatch(batch) => Some(batch.num_rows()),
                _ => None,
            })
            .collect::<Vec<_>>();
        // The at-cap batch is encountered inside a group, but it reaches the row
        // budget on its own, so the tiny accumulated group is flushed first and
        // the at-cap batch is sent as its own singleton instead of being copied
        // into the aggregate. The first batch is always forwarded immediately.
        assert_eq!(batches, vec![1, 1, 4096]);
        // Three fetches, plus the poll that reports end of stream.
        assert_eq!(poll_count.load(std::sync::atomic::Ordering::Relaxed), 4);
    }

    /// A tiny accumulated group followed by an over-budget batch produces two
    /// separate sends (the flushed group, then the over-budget singleton) instead
    /// of one aggregate that copies the over-budget batch into the group.
    #[tokio::test]
    async fn test_tiny_group_then_over_budget_batch_are_sent_separately() {
        let schema = Arc::new(Schema::new(vec![ColumnSchema::new(
            "a",
            ConcreteDataType::int32_datatype(),
            false,
        )]));
        let messages = flight_messages(Box::pin(ScriptedBatchStream {
            schema: schema.clone(),
            items: VecDeque::from([
                ScriptedItem::Batch(Ok(int_batch(schema.clone(), [1]))),
                ScriptedItem::Batch(Ok(int_batch(schema.clone(), [2]))),
                ScriptedItem::Batch(Ok(int_batch(schema.clone(), [3]))),
                ScriptedItem::Batch(Ok(int_batch(schema.clone(), 0..4096))),
            ]),
            poll_count: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
        }))
        .await;
        let batches = messages
            .iter()
            .filter_map(|message| match message.as_ref().unwrap() {
                FlightMessage::RecordBatch(batch) => Some(batch.num_rows()),
                _ => None,
            })
            .collect::<Vec<_>>();
        // [1] is forwarded immediately, [2] + [3] merge into one 2-row group, and
        // the at-cap batch is forwarded separately: the aggregate never contains
        // the over-budget batch, and it is not copied.
        assert_eq!(batches, vec![1, 2, 4096]);
    }

    #[tokio::test]
    async fn test_ready_only_soft_row_budget_flushes_oversized_group() {
        let schema = Arc::new(Schema::new(vec![ColumnSchema::new(
            "a",
            ConcreteDataType::int32_datatype(),
            false,
        )]));
        let poll_count = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let messages = flight_messages(Box::pin(ScriptedBatchStream {
            schema: schema.clone(),
            items: VecDeque::from([
                ScriptedItem::Batch(Ok(int_batch(schema.clone(), [1]))),
                ScriptedItem::Batch(Ok(int_batch(schema.clone(), 0..2100))),
                ScriptedItem::Batch(Ok(int_batch(schema.clone(), 0..2100))),
            ]),
            poll_count: poll_count.clone(),
        }))
        .await;
        let batches = messages
            .iter()
            .filter_map(|message| match message.as_ref().unwrap() {
                FlightMessage::RecordBatch(batch) => Some(batch.num_rows()),
                _ => None,
            })
            .collect::<Vec<_>>();
        // 2100 + 2100 exceeds the 4096-row budget, but the second batch is appended
        // before the budget is checked, so the group flushes as one 4200-row batch.
        assert_eq!(batches, vec![1, 4200]);
        // Three fetches, plus the poll that reports end of stream.
        assert_eq!(poll_count.load(std::sync::atomic::Ordering::Relaxed), 4);
    }

    #[tokio::test]
    async fn test_ready_only_current_at_cap_batch_is_sent_as_singleton() {
        let schema = Arc::new(Schema::new(vec![ColumnSchema::new(
            "a",
            ConcreteDataType::int32_datatype(),
            false,
        )]));
        let poll_count = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let messages = flight_messages(Box::pin(ScriptedBatchStream {
            schema: schema.clone(),
            items: VecDeque::from([
                ScriptedItem::Batch(Ok(int_batch(schema.clone(), [1]))),
                ScriptedItem::Batch(Ok(int_batch(schema.clone(), 0..4096))),
                ScriptedItem::Batch(Ok(int_batch(schema.clone(), [2]))),
            ]),
            poll_count: poll_count.clone(),
        }))
        .await;
        let batches = messages
            .iter()
            .filter_map(|message| match message.as_ref().unwrap() {
                FlightMessage::RecordBatch(batch) => Some(batch.num_rows()),
                _ => None,
            })
            .collect::<Vec<_>>();
        // The at-cap batch is current when it is fetched, so it passes through as a
        // singleton instead of joining an aggregate.
        assert_eq!(batches, vec![1, 4096, 1]);
        assert_eq!(poll_count.load(std::sync::atomic::Ordering::Relaxed), 4);
    }

    #[tokio::test]
    async fn test_ready_only_flushes_before_pending_and_before_error() {
        let schema = Arc::new(Schema::new(vec![ColumnSchema::new(
            "a",
            ConcreteDataType::int32_datatype(),
            false,
        )]));
        let poll_count = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let recordbatches = Box::pin(ScriptedBatchStream {
            schema: schema.clone(),
            items: VecDeque::from([
                ScriptedItem::Batch(Ok(int_batch(schema.clone(), [1]))),
                ScriptedItem::Batch(Ok(int_batch(schema.clone(), [2]))),
                ScriptedItem::Pending,
                ScriptedItem::Batch(Ok(int_batch(schema.clone(), [3]))),
                ScriptedItem::Batch(Err(CreateRecordBatchesSnafu {
                    reason: "expected failure".to_string(),
                }
                .build())),
            ]),
            poll_count,
        });

        let messages = flight_messages(recordbatches).await;
        assert!(matches!(messages[1], Ok(FlightMessage::RecordBatch(_))));
        assert!(matches!(messages[2], Ok(FlightMessage::RecordBatch(_))));
        assert!(matches!(messages[3], Ok(FlightMessage::RecordBatch(_))));
        assert!(messages[4].is_err());
        assert_eq!(messages.len(), 5);
    }

    /// A stream that yields one batch then an error, and counts how many times
    /// `metrics()` is called. Used to prove the verbose error path does NOT invoke
    /// the shared EOF final-metrics tail (which would call `metrics()` one extra
    /// time). The public message stream hides the tail after an error, so this
    /// producer-side counter is what actually detects the regression.
    struct MetricsCountingErrorStream {
        schema: SchemaRef,
        yielded_batch: bool,
        metrics_calls: Arc<std::sync::atomic::AtomicUsize>,
    }

    impl RecordBatchStream for MetricsCountingErrorStream {
        fn schema(&self) -> SchemaRef {
            self.schema.clone()
        }

        fn output_ordering(&self) -> Option<&[OrderOption]> {
            None
        }

        fn metrics(&self) -> Option<RecordBatchMetrics> {
            self.metrics_calls
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            Some(RecordBatchMetrics::default())
        }
    }

    impl Stream for MetricsCountingErrorStream {
        type Item = common_recordbatch::error::Result<RecordBatch>;

        fn poll_next(mut self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
            if self.yielded_batch {
                return Poll::Ready(Some(Err(CreateRecordBatchesSnafu {
                    reason: "expected failure".to_string(),
                }
                .build())));
            }
            self.yielded_batch = true;
            Poll::Ready(Some(Ok(int_batch(self.schema.clone(), [1]))))
        }
    }

    /// On an upstream error the verbose path stops early and skips the shared
    /// EOF final-metrics tail: `metrics()` must not be called again after the
    /// error. This drives `flight_data_stream` directly and awaits its return,
    /// so the producer has fully finished before the counter is read (the public
    /// message stream alone would hide the tail and could race with it).
    #[tokio::test]
    async fn test_verbose_error_skips_final_metrics_tail() {
        let schema = Arc::new(Schema::new(vec![ColumnSchema::new(
            "a",
            ConcreteDataType::int32_datatype(),
            false,
        )]));
        let metrics_calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let recordbatches: SendableRecordBatchStream = Box::pin(MetricsCountingErrorStream {
            schema: schema.clone(),
            yielded_batch: false,
            metrics_calls: metrics_calls.clone(),
        });
        let (tx, mut rx) = mpsc::channel::<TonicResult<FlightMessage>>(8);
        // should_send_partial_metrics = true selects the verbose path;
        // send_metrics_before_batch = false preserves legacy batch-before-metrics order;
        // can_send_pending_metrics_before_batch = false disables the heartbeat arm.
        FlightRecordBatchStream::flight_data_stream(
            recordbatches,
            tx,
            FlightStreamOptions {
                should_send_partial_metrics: true,
                ..Default::default()
            },
        )
        .await;
        // Producer fully returned. Exactly one metrics() call (the per-batch one).
        // If the error path fell through to the EOF final-metrics tail, this
        // would be 2.
        assert_eq!(metrics_calls.load(std::sync::atomic::Ordering::Relaxed), 1);
        // The error is the last message; no trailing final-metrics package.
        let mut messages = Vec::new();
        while let Some(msg) = rx.next().await {
            messages.push(msg);
        }
        assert!(matches!(messages[0], Ok(FlightMessage::Schema(_))));
        assert!(matches!(messages[1], Ok(FlightMessage::RecordBatch(_))));
        assert!(matches!(messages[2], Ok(FlightMessage::Metrics(_))));
        assert!(messages[3].is_err());
        assert_eq!(messages.len(), 4);
    }

    #[tokio::test]
    async fn test_verbose_ready_batches_preserve_batch_metrics_order() {
        let schema = Arc::new(Schema::new(vec![ColumnSchema::new(
            "a",
            ConcreteDataType::int32_datatype(),
            false,
        )]));
        let query_ctx = QueryContext::arc();
        query_ctx.set_explain_verbose(true);
        let messages = flight_messages_with_context(
            Box::pin(ScriptedBatchStream {
                schema: schema.clone(),
                items: VecDeque::from([
                    ScriptedItem::Batch(Ok(int_batch(schema.clone(), [1]))),
                    ScriptedItem::Batch(Ok(int_batch(schema.clone(), [2]))),
                ]),
                poll_count: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            }),
            query_ctx,
        )
        .await;
        assert!(matches!(messages[1], Ok(FlightMessage::RecordBatch(_))));
        assert!(matches!(messages[2], Ok(FlightMessage::Metrics(_))));
        assert!(matches!(messages[3], Ok(FlightMessage::RecordBatch(_))));
        assert!(matches!(messages[4], Ok(FlightMessage::Metrics(_))));
    }

    #[tokio::test]
    async fn test_ready_only_flushes_group_before_at_cap_batch_and_coalesces_empty_batches() {
        let schema = Arc::new(Schema::new(vec![ColumnSchema::new(
            "a",
            ConcreteDataType::int32_datatype(),
            false,
        )]));
        let oversized = int_batch(schema.clone(), 0..4096);
        let mut items = vec![
            ScriptedItem::Batch(Ok(int_batch(schema.clone(), [1]))),
            ScriptedItem::Batch(Ok(int_batch(schema.clone(), [2]))),
            ScriptedItem::Batch(Ok(oversized)),
        ];
        // 17 trailing empty batches: the 16-batch budget flushes the first 16 as
        // one group, leaving one empty batch for a second group. This exercises the
        // batch-count bound rather than relying on EOF to flush.
        items.extend(
            (0..17).map(|_| ScriptedItem::Batch(Ok(RecordBatch::new_empty(schema.clone())))),
        );
        let poll_count = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let messages = flight_messages(Box::pin(ScriptedBatchStream {
            schema,
            items: items.into(),
            poll_count: poll_count.clone(),
        }))
        .await;
        let batches = messages
            .iter()
            .filter_map(|message| match message.as_ref().unwrap() {
                FlightMessage::RecordBatch(batch) => Some(batch.num_rows()),
                _ => None,
            })
            .collect::<Vec<_>>();
        // The at-cap batch is encountered inside a group, so the 1-row group is
        // flushed first and the at-cap batch follows as its own singleton. The 17
        // trailing empty batches split into two empty groups at the 16-batch budget.
        assert_eq!(batches, vec![1, 1, 4096, 0, 0]);
        assert_eq!(poll_count.load(std::sync::atomic::Ordering::Relaxed), 21);
    }

    #[tokio::test]
    async fn test_ready_only_flushes_group_before_byte_oversized_batch() {
        let schema = Arc::new(Schema::new(vec![ColumnSchema::new(
            "a",
            ConcreteDataType::string_datatype(),
            false,
        )]));
        let oversized = RecordBatch::new(
            schema.clone(),
            vec![Arc::new(datatypes::vectors::StringVector::from_slice(
                &vec!["x".repeat(300); 1023],
            )) as VectorRef],
        )
        .unwrap();
        let messages = flight_messages(Box::pin(ScriptedBatchStream {
            schema: schema.clone(),
            items: VecDeque::from([
                ScriptedItem::Batch(Ok(RecordBatch::new_empty(schema.clone()))),
                ScriptedItem::Batch(Ok(RecordBatch::new_empty(schema.clone()))),
                ScriptedItem::Batch(Ok(oversized)),
            ]),
            poll_count: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
        }))
        .await;
        let batches = messages
            .iter()
            .filter_map(|message| match message.as_ref().unwrap() {
                FlightMessage::RecordBatch(batch) => Some(batch.num_rows()),
                _ => None,
            })
            .collect::<Vec<_>>();
        // The byte-oversized batch is encountered inside a group, so the leading
        // empty batch is flushed first and the oversized batch follows as its own
        // singleton instead of being appended to the aggregate.
        assert_eq!(batches, vec![0, 0, 1023]);
    }

    #[tokio::test]
    async fn test_ready_only_coalesces_dictionary_batches_with_different_mappings() {
        let arrow_schema = Arc::new(datatypes::arrow::datatypes::Schema::new(vec![
            datatypes::arrow::datatypes::Field::new_dictionary(
                "a",
                datatypes::arrow::datatypes::DataType::Int32,
                datatypes::arrow::datatypes::DataType::Utf8,
                false,
            ),
        ]));
        let schema = Arc::new(Schema::try_from(arrow_schema).unwrap());
        let dictionary_batch = |keys, values| {
            let array = DictionaryArray::<Int32Type>::new(
                Int32Array::from(keys),
                Arc::new(StringArray::from(values)),
            );
            RecordBatch::new(
                schema.clone(),
                vec![Arc::new(
                    DictionaryVector::new(array, ConcreteDataType::string_datatype()).unwrap(),
                ) as VectorRef],
            )
            .unwrap()
        };
        let recordbatches = Box::pin(ScriptedBatchStream {
            schema: schema.clone(),
            items: VecDeque::from([
                ScriptedItem::Batch(Ok(dictionary_batch(vec![0], vec!["zero"]))),
                ScriptedItem::Batch(Ok(dictionary_batch(vec![0], vec!["first"]))),
                ScriptedItem::Batch(Ok(dictionary_batch(vec![0], vec!["second"]))),
            ]),
            poll_count: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
        });
        let messages = flight_messages(recordbatches).await;
        let FlightMessage::RecordBatch(merged) = messages[2].as_ref().unwrap() else {
            panic!("expected the coalesced dictionary batch");
        };
        assert_eq!(merged.num_rows(), 2);
        // Decode the merged dictionary to its logical string values by resolving
        // each key against the merged dictionary values. Asserting only the
        // merged dictionary's values would not catch a key remapping regression
        // (keys [0, 0] would still hold equal values but would decode to
        // ["first", "first"]). The internal dictionary ordering is an arrow
        // implementation detail and is deliberately not asserted.
        let dictionary = merged
            .column(0)
            .as_any()
            .downcast_ref::<DictionaryArray<Int32Type>>()
            .expect("expected a dictionary column");
        let values = dictionary
            .values()
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("expected a dictionary of Utf8 values");
        let logical = (0..merged.num_rows())
            .map(|row| values.value(dictionary.keys().value(row) as usize))
            .collect::<Vec<_>>();
        assert_eq!(logical, vec!["first", "second"]);
    }

    #[tokio::test]
    async fn test_flight_record_batch_stream() {
        let schema = Arc::new(Schema::new(vec![ColumnSchema::new(
            "a",
            ConcreteDataType::int32_datatype(),
            false,
        )]));

        let v: VectorRef = Arc::new(Int32Vector::from_slice([1, 2]));
        let recordbatch = RecordBatch::new(schema.clone(), vec![v]).unwrap();

        let recordbatches = RecordBatches::try_new(schema.clone(), vec![recordbatch.clone()])
            .unwrap()
            .as_stream();
        let mut stream = FlightRecordBatchStream::new(
            FlightRecordBatchStreamInput::ready(FlightRecordBatchSource::RecordBatches(
                recordbatches,
            )),
            TracingContext::default(),
            FlightCompression::default(),
            QueryContext::arc(),
        );

        let mut raw_data = Vec::with_capacity(2);
        raw_data.push(stream.next().await.unwrap().unwrap());
        raw_data.push(stream.next().await.unwrap().unwrap());
        assert!(stream.next().await.is_none());
        assert!(stream.done);

        let decoder = &mut FlightDecoder::default();
        let mut flight_messages = raw_data
            .into_iter()
            .map(|x| decoder.try_decode(&x).unwrap().unwrap())
            .collect::<Vec<FlightMessage>>();
        assert_eq!(flight_messages.len(), 2);

        match flight_messages.remove(0) {
            FlightMessage::Schema(actual_schema) => {
                assert_eq!(&actual_schema, schema.arrow_schema());
            }
            _ => unreachable!(),
        }

        match flight_messages.remove(0) {
            FlightMessage::RecordBatch(actual_recordbatch) => {
                assert_eq!(&actual_recordbatch, recordbatch.df_record_batch());
            }
            _ => unreachable!(),
        }
    }

    #[tokio::test]
    async fn test_flight_record_batch_stream_encodes_affected_rows() {
        let mut stream = FlightRecordBatchStream::new(
            FlightRecordBatchStreamInput::ready(FlightRecordBatchSource::AffectedRows {
                rows: 42,
                metrics: Some(r#"{"region_watermarks":[]}"#.to_string()),
            }),
            TracingContext::default(),
            FlightCompression::default(),
            QueryContext::arc(),
        );

        let data = stream.next().await.unwrap().unwrap();
        let message = FlightDecoder::default().try_decode(&data).unwrap().unwrap();
        assert!(matches!(
            message,
            FlightMessage::AffectedRows {
                rows: 42,
                metrics: Some(_),
            }
        ));
        assert!(stream.next().await.is_none());
    }

    #[tokio::test]
    async fn test_flight_record_batch_stream_forwards_initializer_error() {
        let mut stream = FlightRecordBatchStream::new(
            FlightRecordBatchStreamInput::initializer(async {
                Err(tonic::Status::unavailable(
                    "remote read initialization failed",
                ))
            }),
            TracingContext::default(),
            FlightCompression::default(),
            QueryContext::arc(),
        );

        let error = stream.next().await.unwrap().unwrap_err();
        assert_eq!(tonic::Code::Unavailable, error.code());
        assert!(stream.next().await.is_none());
    }
    #[tokio::test]
    async fn test_flight_record_batch_stream_emits_metrics_while_pending() {
        let schema = Arc::new(Schema::new(vec![ColumnSchema::new(
            "a",
            ConcreteDataType::int32_datatype(),
            false,
        )]));
        let metrics = RecordBatchMetrics {
            elapsed_compute: 42,
            ..Default::default()
        };
        let recordbatches = Box::pin(PendingMetricsStream {
            schema: schema.clone(),
            metrics,
        });
        let query_ctx = query_context_with_live_metrics_and_matching_capability();
        let initializer_query_ctx = query_ctx.clone();
        let mut stream = FlightRecordBatchStream::new(
            FlightRecordBatchStreamInput::initializer(async move {
                initializer_query_ctx.set_explain_verbose(true);
                Ok(FlightRecordBatchSource::RecordBatches(recordbatches))
            }),
            TracingContext::default(),
            FlightCompression::default(),
            query_ctx,
        );

        let decoder = &mut FlightDecoder::default();
        let schema_data = stream.next().await.unwrap().unwrap();
        match decoder.try_decode(&schema_data).unwrap().unwrap() {
            FlightMessage::Schema(actual_schema) => {
                assert_eq!(&actual_schema, schema.arrow_schema());
            }
            _ => unreachable!(),
        }

        let metrics_data = tokio::time::timeout(Duration::from_secs(2), stream.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        match decoder.try_decode(&metrics_data).unwrap().unwrap() {
            FlightMessage::Metrics(metrics) => {
                let metrics: RecordBatchMetrics = serde_json::from_str(&metrics).unwrap();
                assert_eq!(metrics.elapsed_compute, 42);
            }
            other => panic!("expected metrics message, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn test_flight_record_batch_stream_continues_after_pending_metrics() {
        let schema = Arc::new(Schema::new(vec![ColumnSchema::new(
            "a",
            ConcreteDataType::int32_datatype(),
            false,
        )]));
        let metrics = RecordBatchMetrics {
            elapsed_compute: 42,
            ..Default::default()
        };
        let recordbatch = RecordBatch::new(
            schema.clone(),
            vec![Arc::new(Int32Vector::from_slice([1])) as VectorRef],
        )
        .unwrap();
        let expected_recordbatch = recordbatch.df_record_batch().clone();
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        let recordbatches = Box::pin(MetricsThenBatchStream {
            schema: schema.clone(),
            metrics,
            rx,
        });
        let query_ctx = query_context_with_live_metrics_and_matching_capability();
        query_ctx.set_explain_verbose(true);
        let mut stream = FlightRecordBatchStream::new(
            FlightRecordBatchStreamInput::ready(FlightRecordBatchSource::RecordBatches(
                recordbatches,
            )),
            TracingContext::default(),
            FlightCompression::default(),
            query_ctx,
        );

        let decoder = &mut FlightDecoder::default();
        let schema_data = stream.next().await.unwrap().unwrap();
        assert!(matches!(
            decoder.try_decode(&schema_data).unwrap().unwrap(),
            FlightMessage::Schema(_)
        ));

        let metrics_data = tokio::time::timeout(Duration::from_secs(2), stream.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert!(matches!(
            decoder.try_decode(&metrics_data).unwrap().unwrap(),
            FlightMessage::Metrics(_)
        ));

        tx.send(Ok(recordbatch)).unwrap();
        let batch_data = tokio::time::timeout(Duration::from_secs(2), stream.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        match decoder.try_decode(&batch_data).unwrap().unwrap() {
            FlightMessage::RecordBatch(actual_recordbatch) => {
                assert_eq!(&actual_recordbatch, &expected_recordbatch);
            }
            other => panic!("expected record batch after pending metrics, got {other:?}"),
        }

        drop(tx);
        let final_metrics_data = tokio::time::timeout(Duration::from_secs(2), stream.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert!(matches!(
            decoder.try_decode(&final_metrics_data).unwrap().unwrap(),
            FlightMessage::Metrics(_)
        ));
    }

    #[tokio::test]
    async fn test_flight_record_batch_stream_requires_live_metrics_for_pre_batch_metrics() {
        let schema = Arc::new(Schema::new(vec![ColumnSchema::new(
            "a",
            ConcreteDataType::int32_datatype(),
            false,
        )]));
        let recordbatches = Box::pin(PendingMetricsStream {
            schema: schema.clone(),
            metrics: RecordBatchMetrics {
                elapsed_compute: 42,
                ..Default::default()
            },
        });
        let query_ctx = query_context_with_matching_capability();
        query_ctx.set_explain_verbose(true);
        let mut stream = FlightRecordBatchStream::new(
            FlightRecordBatchStreamInput::ready(FlightRecordBatchSource::RecordBatches(
                recordbatches,
            )),
            TracingContext::default(),
            FlightCompression::default(),
            query_ctx,
        );

        let decoder = &mut FlightDecoder::default();
        let schema_data = stream.next().await.unwrap().unwrap();
        assert!(matches!(
            decoder.try_decode(&schema_data).unwrap().unwrap(),
            FlightMessage::Schema(_)
        ));
        assert!(
            tokio::time::timeout(
                FLIGHT_METRICS_HEARTBEAT_INTERVAL + Duration::from_millis(200),
                stream.next()
            )
            .await
            .is_err(),
            "pre-batch Metrics must be gated by live analyze metrics"
        );
    }

    #[tokio::test]
    async fn test_flight_record_batch_stream_rejects_spoofed_live_metrics_for_pre_batch_metrics() {
        let schema = Arc::new(Schema::new(vec![ColumnSchema::new(
            "a",
            ConcreteDataType::int32_datatype(),
            false,
        )]));
        let recordbatches = Box::pin(PendingMetricsStream {
            schema: schema.clone(),
            metrics: RecordBatchMetrics {
                elapsed_compute: 42,
                ..Default::default()
            },
        });
        let query_ctx = query_context_with_live_metrics_and_matching_capability();
        let mut query_ctx = (*query_ctx).clone();
        query_ctx.set_extension(LIVE_ANALYZE_METRICS_EXTENSION_KEY, "true");
        let query_ctx = Arc::new(query_ctx);
        query_ctx.set_explain_verbose(true);
        let mut stream = FlightRecordBatchStream::new(
            FlightRecordBatchStreamInput::ready(FlightRecordBatchSource::RecordBatches(
                recordbatches,
            )),
            TracingContext::default(),
            FlightCompression::default(),
            query_ctx,
        );

        let decoder = &mut FlightDecoder::default();
        let schema_data = stream.next().await.unwrap().unwrap();
        assert!(matches!(
            decoder.try_decode(&schema_data).unwrap().unwrap(),
            FlightMessage::Schema(_)
        ));
        assert!(
            tokio::time::timeout(
                FLIGHT_METRICS_HEARTBEAT_INTERVAL + Duration::from_millis(200),
                stream.next()
            )
            .await
            .is_err(),
            "pre-batch Metrics must reject spoofed live analyze metrics"
        );
    }

    #[tokio::test]
    async fn test_flight_record_batch_stream_requires_explain_verbose_for_pre_batch_metrics() {
        let schema = Arc::new(Schema::new(vec![ColumnSchema::new(
            "a",
            ConcreteDataType::int32_datatype(),
            false,
        )]));
        let recordbatches = Box::pin(PendingMetricsStream {
            schema: schema.clone(),
            metrics: RecordBatchMetrics {
                elapsed_compute: 42,
                ..Default::default()
            },
        });
        let query_ctx = query_context_with_matching_capability();
        let mut stream = FlightRecordBatchStream::new(
            FlightRecordBatchStreamInput::ready(FlightRecordBatchSource::RecordBatches(
                recordbatches,
            )),
            TracingContext::default(),
            FlightCompression::default(),
            query_ctx,
        );

        let decoder = &mut FlightDecoder::default();
        let schema_data = stream.next().await.unwrap().unwrap();
        assert!(matches!(
            decoder.try_decode(&schema_data).unwrap().unwrap(),
            FlightMessage::Schema(_)
        ));
        assert!(
            tokio::time::timeout(
                FLIGHT_METRICS_HEARTBEAT_INTERVAL + Duration::from_millis(200),
                stream.next()
            )
            .await
            .is_err(),
            "pre-batch Metrics must be gated by explain verbose even when capability is set"
        );
    }

    #[tokio::test]
    async fn test_flight_non_verbose_analyze_pre_batch_metrics_gating() {
        use common_recordbatch::adapter::{EstimatedRows, PlanMetrics};

        struct MultiBatchMetricsStream {
            schema: SchemaRef,
            batches: VecDeque<RecordBatch>,
            yielded: usize,
        }

        impl RecordBatchStream for MultiBatchMetricsStream {
            fn schema(&self) -> SchemaRef {
                self.schema.clone()
            }

            fn output_ordering(&self) -> Option<&[OrderOption]> {
                None
            }

            fn metrics(&self) -> Option<RecordBatchMetrics> {
                Some(RecordBatchMetrics {
                    elapsed_compute: self.yielded * 10,
                    plan_metrics: vec![PlanMetrics {
                        plan: "RegionScanExec".to_string(),
                        plan_name: "RegionScanExec".to_string(),
                        level: 0,
                        metrics: vec![("output_rows".to_string(), self.yielded)],
                        native: None,
                        estimated_rows: Some(EstimatedRows::Exact(2)),
                    }],
                    ..Default::default()
                })
            }
        }

        impl Stream for MultiBatchMetricsStream {
            type Item = common_recordbatch::error::Result<RecordBatch>;

            fn poll_next(
                mut self: Pin<&mut Self>,
                _cx: &mut Context<'_>,
            ) -> Poll<Option<Self::Item>> {
                match self.batches.pop_front() {
                    Some(batch) => {
                        self.yielded += batch.num_rows();
                        Poll::Ready(Some(Ok(batch)))
                    }
                    None => Poll::Ready(None),
                }
            }
        }

        let schema = Arc::new(Schema::new(vec![ColumnSchema::new(
            "a",
            ConcreteDataType::int32_datatype(),
            false,
        )]));
        let mk_stream = || -> SendableRecordBatchStream {
            Box::pin(MultiBatchMetricsStream {
                schema: schema.clone(),
                batches: VecDeque::from([
                    int_batch(schema.clone(), [1]),
                    int_batch(schema.clone(), [2]),
                ]),
                yielded: 0,
            })
        };

        // 1. Non-verbose EXPLAIN ANALYZE with matching capability emits Metrics BEFORE batch 1.
        let capable_ctx = query_context_with_matching_capability();
        capable_ctx.set_explain_verbose(false);
        assert!(capable_ctx.is_explain_analyze());
        let messages = flight_messages_with_context(mk_stream(), capable_ctx).await;
        assert!(matches!(messages[0], Ok(FlightMessage::Schema(_))));
        match &messages[1] {
            Ok(FlightMessage::Metrics(payload)) => {
                let metrics: RecordBatchMetrics = serde_json::from_str(payload).unwrap();
                assert_eq!(
                    metrics.plan_metrics[0].estimated_rows,
                    Some(EstimatedRows::Exact(2))
                );
                assert_eq!(
                    metrics.plan_metrics[0].metrics,
                    vec![("output_rows".to_string(), 1)]
                );
            }
            other => panic!("expected pre-batch Metrics before first batch, got {other:?}"),
        }
        assert!(matches!(messages[2], Ok(FlightMessage::RecordBatch(_))));

        // 2. Non-verbose EXPLAIN ANALYZE WITHOUT capability preserves legacy batch-before-metrics framing.
        let legacy_ctx = QueryContext::arc();
        legacy_ctx.set_explain_verbose(false);
        let legacy_messages = flight_messages_with_context(mk_stream(), legacy_ctx).await;
        assert!(matches!(legacy_messages[0], Ok(FlightMessage::Schema(_))));
        assert!(matches!(
            legacy_messages[1],
            Ok(FlightMessage::RecordBatch(_))
        ));
        assert!(matches!(
            legacy_messages[2],
            Ok(FlightMessage::RecordBatch(_))
        ));
        assert!(matches!(legacy_messages[3], Ok(FlightMessage::Metrics(_))));
        assert_eq!(legacy_messages.len(), 4);

        // 3. Verbose EXPLAIN ANALYZE with capability emits Metrics before each batch (no duplicate post-batch frame).
        let verbose_ctx = query_context_with_matching_capability();
        verbose_ctx.set_explain_verbose(true);
        let verbose_messages = flight_messages_with_context(mk_stream(), verbose_ctx).await;
        assert!(matches!(verbose_messages[0], Ok(FlightMessage::Schema(_))));
        assert!(matches!(verbose_messages[1], Ok(FlightMessage::Metrics(_))));
        assert!(matches!(
            verbose_messages[2],
            Ok(FlightMessage::RecordBatch(_))
        ));
        assert!(matches!(verbose_messages[3], Ok(FlightMessage::Metrics(_))));
        assert!(matches!(
            verbose_messages[4],
            Ok(FlightMessage::RecordBatch(_))
        ));
        assert!(matches!(verbose_messages[5], Ok(FlightMessage::Metrics(_))));
        assert_eq!(verbose_messages.len(), 6);

        // 4. Ordinary non-ANALYZE query ignores capability and sends Metrics only at EOF.
        let ordinary_ctx = query_context_with_matching_capability();
        assert!(!ordinary_ctx.is_explain_analyze());
        let ordinary_messages = flight_messages_with_context(mk_stream(), ordinary_ctx).await;
        assert!(matches!(ordinary_messages[0], Ok(FlightMessage::Schema(_))));
        assert!(matches!(
            ordinary_messages[1],
            Ok(FlightMessage::RecordBatch(_))
        ));
        assert!(matches!(
            ordinary_messages[2],
            Ok(FlightMessage::RecordBatch(_))
        ));
        assert!(matches!(
            ordinary_messages[3],
            Ok(FlightMessage::Metrics(_))
        ));
        assert_eq!(ordinary_messages.len(), 4);
    }

    #[tokio::test]
    async fn test_flight_pre_batch_metrics_do_not_advance_table_watermark_ahead_of_batches() {
        use common_recordbatch::adapter::{EstimatedRows, PlanMetrics};

        struct WatermarkBatchStream {
            schema: SchemaRef,
            batches: VecDeque<(RecordBatch, u32)>,
            yielded: usize,
            watermark: Option<u32>,
        }

        impl RecordBatchStream for WatermarkBatchStream {
            fn schema(&self) -> SchemaRef {
                self.schema.clone()
            }

            fn output_ordering(&self) -> Option<&[OrderOption]> {
                None
            }

            fn metrics(&self) -> Option<RecordBatchMetrics> {
                Some(RecordBatchMetrics {
                    elapsed_compute: self.yielded * 10,
                    plan_metrics: vec![PlanMetrics {
                        plan: "RegionScanExec".to_string(),
                        plan_name: "RegionScanExec".to_string(),
                        level: 0,
                        metrics: vec![("output_rows".to_string(), self.yielded)],
                        native: None,
                        estimated_rows: Some(EstimatedRows::Exact(2)),
                    }],
                    table_watermark: self.watermark,
                    ..Default::default()
                })
            }
        }

        impl Stream for WatermarkBatchStream {
            type Item = common_recordbatch::error::Result<RecordBatch>;

            fn poll_next(
                mut self: Pin<&mut Self>,
                _cx: &mut Context<'_>,
            ) -> Poll<Option<Self::Item>> {
                match self.batches.pop_front() {
                    Some((batch, watermark)) => {
                        self.yielded += batch.num_rows();
                        self.watermark = Some(watermark);
                        Poll::Ready(Some(Ok(batch)))
                    }
                    None => Poll::Ready(None),
                }
            }
        }

        let schema = Arc::new(Schema::new(vec![ColumnSchema::new(
            "a",
            ConcreteDataType::int32_datatype(),
            false,
        )]));
        let recordbatches: SendableRecordBatchStream = Box::pin(WatermarkBatchStream {
            schema: schema.clone(),
            batches: VecDeque::from([
                (int_batch(schema.clone(), [1]), 10),
                (int_batch(schema.clone(), [2]), 20),
            ]),
            yielded: 0,
            watermark: None,
        });

        let (tx, mut rx) = mpsc::channel::<TonicResult<FlightMessage>>(16);
        FlightRecordBatchStream::flight_data_stream(
            recordbatches,
            tx,
            FlightStreamOptions {
                should_send_partial_metrics: false,
                send_metrics_before_batch: true,
                can_send_pending_metrics_before_batch: false,
                send_table_watermarks: true,
            },
        )
        .await;

        let mut messages = Vec::new();
        while let Some(msg) = rx.next().await {
            messages.push(msg.unwrap());
        }

        let decode_metrics = |msg: &FlightMessage| -> RecordBatchMetrics {
            let FlightMessage::Metrics(payload) = msg else {
                panic!("expected FlightMessage::Metrics, got {msg:?}");
            };
            serde_json::from_str(payload).unwrap()
        };

        assert!(matches!(messages[0], FlightMessage::Schema(_)));

        // Pre-batch 1 metrics carry estimated_rows and runtime output_rows, but MUST NOT
        // publish batch 1's table_watermark (10) before batch 1 is sent.
        let pre_batch_1 = decode_metrics(&messages[1]);
        assert_eq!(
            pre_batch_1.plan_metrics[0].estimated_rows,
            Some(EstimatedRows::Exact(2))
        );
        assert_eq!(pre_batch_1.table_watermark, None);
        assert!(matches!(messages[2], FlightMessage::RecordBatch(_)));

        // Post-batch 1 watermark advances strictly after batch 1.
        let post_batch_1 = decode_metrics(&messages[3]);
        assert_eq!(post_batch_1.table_watermark, Some(10));

        // Pre-batch 2 metrics clamp table_watermark to the previously published 10 (not 20).
        let pre_batch_2 = decode_metrics(&messages[4]);
        assert_eq!(pre_batch_2.table_watermark, Some(10));
        assert!(matches!(messages[5], FlightMessage::RecordBatch(_)));

        // Terminal metrics at EOF publish watermark 20 strictly after batch 2.
        let terminal = decode_metrics(&messages[6]);
        assert_eq!(terminal.table_watermark, Some(20));
        assert_eq!(messages.len(), 7);
    }
}
