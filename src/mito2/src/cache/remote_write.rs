// Copyright 2023-2026 GrepTime Inc.
//
// This file is part of the GreptimeDB Enterprise Edition and is licensed under
// the GreptimeDB Enterprise License. You may not use this file except in
// compliance with that license. A copy of the license is available at the root
// of this repository in the file LICENSE-ENTERPRISE.
//
// Unless required by applicable law or agreed to in writing, this software is
// distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND,
// either express or implied.

//! Bounded forwarding of Parquet files and Narthex parts to the remote cache.
//!
//! The writer keeps the object store as the primary destination and hands the
//! same encoded bytes to a bounded queue. A background task forwards them, so a
//! slow or failing cache never delays the write. Anything that goes wrong closes
//! the queue without [WriteFrame::Finish] and cancels the forwarding task, so
//! the receiver drops its staged bytes instead of holding them until the plugin
//! resumes.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use common_time::Timestamp;
use futures::StreamExt;
use object_store::Buffer;
use store_api::storage::RegionId;
use tokio::sync::mpsc::error::TrySendError;
use tokio::sync::{Semaphore, SemaphorePermit, mpsc};
use tokio_util::sync::CancellationToken;

#[cfg(test)]
use crate::cache::remote_cache::RemoteCacheRef;
use crate::cache::remote_cache::{ObjectKind, RemoteObjectInfo, RemoteWriteContext, WriteFrame};
use crate::cache::window::align_window_start;
use crate::metrics::{
    REMOTE_CACHE_WRITE_BYPASS_BYTES_TOTAL, REMOTE_CACHE_WRITE_BYPASS_INFLIGHT,
    REMOTE_CACHE_WRITE_BYPASS_PENDING_BYTES, REMOTE_CACHE_WRITE_BYPASS_TOTAL,
};

const BUDGET_STREAMED: &str = "streamed";
const BUDGET_RESIDENT: &str = "resident";

/// One queue slot per producer write, even for a segmented columnar buffer.
/// The consumer expands the segments without copying or reserving a slot per column.
enum PendingFrame {
    Chunk(Buffer),
    /// An encoded part whose bytes own their admission charge.
    Resident(Bytes),
    Finish(u64),
}

/// Bytes charged to a process-wide semaphore until their last reference drops.
///
/// Reserving the budget here ties the admission charge to the buffer: every clone and
/// slice of the bytes keeps it, and the charge ends with the last of them - which may be
/// after the plugin finished the stream. Any caller's own reference stays independent.
struct ChargedBytes {
    bytes: Bytes,
    _permit: SemaphorePermit<'static>,
    budget_label: &'static str,
}

impl ChargedBytes {
    /// Returns `bytes` as a shared buffer charged to `budget`, or `None` when the budget
    /// cannot take them.
    fn reserve(
        budget: &'static Semaphore,
        budget_label: &'static str,
        bytes: &Bytes,
    ) -> Option<Bytes> {
        let len = bytes.len();
        let permit = budget.try_acquire_many(u32::try_from(len).ok()?).ok()?;
        REMOTE_CACHE_WRITE_BYPASS_PENDING_BYTES
            .with_label_values(&[budget_label])
            .add(len as i64);
        Some(Bytes::from_owner(Self {
            bytes: bytes.clone(),
            _permit: permit,
            budget_label,
        }))
    }
}

impl Drop for ChargedBytes {
    fn drop(&mut self) {
        REMOTE_CACHE_WRITE_BYPASS_PENDING_BYTES
            .with_label_values(&[self.budget_label])
            .sub(self.bytes.len() as i64);
    }
}

impl AsRef<[u8]> for ChargedBytes {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}

/// Charges each non-empty segment of `buffer` to `budget`, releasing earlier
/// segments immediately if any segment cannot be admitted.
fn charge_buffer(
    budget: &'static Semaphore,
    budget_label: &'static str,
    buffer: Buffer,
) -> Option<Buffer> {
    let mut charged = Vec::new();
    for segment in buffer {
        if segment.is_empty() {
            continue;
        }
        charged.push(ChargedBytes::reserve(budget, budget_label, &segment)?);
    }
    Some(Buffer::from(charged))
}

struct BypassState {
    /// `None` once the stream is closed, finished or abandoned.
    sender: Option<mpsc::Sender<PendingFrame>>,
    /// Bytes handed to the queue so far.
    sent_bytes: u64,
    /// Whether a Finish frame was queued, which hands the stream to the receiver.
    finished: bool,
    /// Whether a terminal outcome metric has already been recorded for this bypass.
    outcome_recorded: bool,
}

/// Tracks an active bypass forwarding task for metrics until the task ends.
struct InflightBypassGuard {
    object_kind: &'static str,
}

impl InflightBypassGuard {
    fn new(object_kind: &'static str) -> Self {
        REMOTE_CACHE_WRITE_BYPASS_INFLIGHT
            .with_label_values(&[object_kind])
            .inc();
        Self { object_kind }
    }
}

impl Drop for InflightBypassGuard {
    fn drop(&mut self) {
        REMOTE_CACHE_WRITE_BYPASS_INFLIGHT
            .with_label_values(&[self.object_kind])
            .dec();
    }
}

/// Reports the end of one bypass stream to the shared cache.
///
/// The task owns it from before it is first polled until it ends, so a normal end,
/// an upstream error, a cancellation and a panic all report exactly one close.
#[cfg(test)]
struct StreamSettled {
    cache: RemoteCacheRef,
    object: RemoteObjectInfo,
}

#[cfg(test)]
impl Drop for StreamSettled {
    fn drop(&mut self) {
        self.cache.note_write_stream_closed(&self.object.object());
    }
}

/// Bytes the resident sample path may leave retained by the shared cache at once,
/// across every concurrent flush.
static RESIDENT_SAMPLES: Semaphore = Semaphore::const_new(512 * 1024 * 1024);

/// Bytes streamed bypass writes may leave retained by the shared cache at once,
/// across every concurrent flush and compaction.
static STREAMED_WRITES: Semaphore = Semaphore::const_new(512 * 1024 * 1024);

#[cfg(test)]
type RecordedOutcomesMap = std::collections::HashMap<usize, Vec<(&'static str, &'static str)>>;

#[cfg(test)]
static RECORDED_OUTCOMES: std::sync::LazyLock<Mutex<RecordedOutcomesMap>> =
    std::sync::LazyLock::new(|| Mutex::new(std::collections::HashMap::new()));

#[cfg(test)]
pub(crate) fn take_recorded_outcomes<T: crate::cache::remote_cache::RemoteCache + ?Sized>(
    cache: &Arc<T>,
) -> Vec<(&'static str, &'static str)> {
    let key = (Arc::as_ptr(cache) as *const ()) as usize;
    RECORDED_OUTCOMES
        .lock()
        .unwrap()
        .remove(&key)
        .unwrap_or_default()
}

/// One bypass stream of one physical SST.
pub(crate) struct RemoteSstBypass {
    state: Mutex<BypassState>,
    /// Bytes the receiver has not taken yet.
    pending: Arc<AtomicUsize>,
    /// Stops the forwarding task, which drops the stream and every queued frame.
    cancel: CancellationToken,
    /// Optional cancellation token of the owning write task so direct task aborts
    /// still classify unfinished bypass drops as `cancelled`.
    owner_cancellation: Option<CancellationToken>,
    stream_budget: &'static Semaphore,
    object_kind: &'static str,
    max_pending_bytes: usize,
    cache_window_start: i64,
    time_window_size: i64,
    #[cfg(test)]
    cache_id: usize,
}

impl RemoteSstBypass {
    /// Opens a bypass for the output at `path`.
    ///
    /// The object is registered under the authorized window; a file
    /// that ends elsewhere is discarded by [Self::finish].
    #[cfg(test)]
    pub(crate) fn open(
        ctx: &RemoteWriteContext,
        path: String,
        physical_region_id: RegionId,
    ) -> Arc<Self> {
        Self::open_with_cancellation(ctx, path, physical_region_id, None)
    }

    /// Opens a bypass for a Parquet output, retaining the owning task's cancellation token.
    pub(crate) fn open_with_cancellation(
        ctx: &RemoteWriteContext,
        path: String,
        physical_region_id: RegionId,
        owner_cancellation: Option<CancellationToken>,
    ) -> Arc<Self> {
        Self::open_object_with_cancellation(
            ctx,
            path,
            physical_region_id,
            ObjectKind::Parquet,
            owner_cancellation,
        )
    }

    /// Opens a stream for one physical object, retaining the owning task's cancellation token.
    pub(crate) fn open_object_with_cancellation(
        ctx: &RemoteWriteContext,
        path: String,
        physical_region_id: RegionId,
        object_kind: ObjectKind,
        owner_cancellation: Option<CancellationToken>,
    ) -> Arc<Self> {
        Self::open_object_charged(
            &STREAMED_WRITES,
            ctx,
            path,
            physical_region_id,
            object_kind,
            owner_cancellation,
        )
    }

    fn open_object_charged(
        stream_budget: &'static Semaphore,
        ctx: &RemoteWriteContext,
        path: String,
        physical_region_id: RegionId,
        object_kind: ObjectKind,
        owner_cancellation: Option<CancellationToken>,
    ) -> Arc<Self> {
        let object = RemoteObjectInfo {
            storage_name: ctx.storage_name.as_deref().map(str::to_lowercase),
            path,
            // The final size is unknown while writing.
            file_size: 0,
            physical_region_id,
            time_window_start: ctx.cache_window_start,
            logical_region_id: Some(ctx.logical_region_id),
            object_kind,
        };
        let pending = Arc::new(AtomicUsize::new(0));
        let cancel = CancellationToken::new();
        let (sender, mut receiver) = mpsc::channel(ctx.queue_capacity.max(1));
        let cache = ctx.cache.clone();
        #[cfg(test)]
        let settled = {
            // Reported here, on the writer's thread: a caller can then tell that this
            // path opened a stream without waiting for the forwarding task to run.
            ctx.cache.note_write_stream_opened(&object.object());
            // Owned by the task, so every way it can end reports the same single close,
            // including a future that is dropped before it is ever polled.
            StreamSettled {
                cache: cache.clone(),
                object: object.clone(),
            }
        };
        let consumer_pending = pending.clone();
        let consumer_cancel = cancel.clone();
        let kind_label = object_kind.as_metric_label();
        let inflight = InflightBypassGuard::new(kind_label);
        common_runtime::spawn_global(async move {
            // Moved in only so the close is reported when this task ends, not when its
            // future is built.
            let _inflight = inflight;
            #[cfg(test)]
            let _settled = settled;
            let object = object.object();
            let frames = async_stream::stream! {
                while let Some(frame) = receiver.recv().await {
                    match frame {
                        PendingFrame::Chunk(buffer) => {
                            for bytes in buffer {
                                if !bytes.is_empty() {
                                    consumer_pending.fetch_sub(bytes.len(), Ordering::Relaxed);
                                    yield WriteFrame::Chunk(bytes);
                                }
                            }
                        }
                        PendingFrame::Resident(bytes) => {
                            yield WriteFrame::Chunk(bytes);
                        }
                        PendingFrame::Finish(file_size) => {
                            yield WriteFrame::Finish { file_size, layout_slices: Vec::new() };
                        }
                    }
                }
            }
            .boxed();
            // Dropping the future drops the stream, so an abandoned output
            // releases its queued frames immediately instead of when the plugin
            // next polls the stream.
            tokio::select! {
                _ = cache.put_object(&object, frames) => {}
                _ = consumer_cancel.cancelled() => {}
            }
        });

        Arc::new(Self {
            state: Mutex::new(BypassState {
                sender: Some(sender),
                sent_bytes: 0,
                finished: false,
                outcome_recorded: false,
            }),
            pending,
            cancel,
            owner_cancellation,
            stream_budget,
            object_kind: kind_label,
            max_pending_bytes: ctx.max_pending_bytes.max(1),
            cache_window_start: ctx.cache_window_start,
            time_window_size: ctx.time_window_size,
            #[cfg(test)]
            cache_id: (Arc::as_ptr(&ctx.cache) as *const ()) as usize,
        })
    }

    /// A bulk memtable already owns the entire part. Unlike streamed writes
    /// it cannot pace the producer by flushing smaller buffers. Bound the
    /// additional lifetime of these allocations across all concurrent flushes.
    pub(crate) fn open_resident_samples_with_cancellation(
        ctx: &RemoteWriteContext,
        path: String,
        owner: RegionId,
        bytes: &Bytes,
        owner_cancellation: Option<CancellationToken>,
    ) -> Option<Arc<Self>> {
        Self::open_resident_samples_charged(
            &RESIDENT_SAMPLES,
            ctx,
            path,
            owner,
            bytes,
            owner_cancellation,
        )
    }

    /// Charges `bytes` to `budget` before queueing the part, so the cap and the
    /// retained bytes cannot diverge.
    fn open_resident_samples_charged(
        budget: &'static Semaphore,
        ctx: &RemoteWriteContext,
        path: String,
        owner: RegionId,
        bytes: &Bytes,
        owner_cancellation: Option<CancellationToken>,
    ) -> Option<Arc<Self>> {
        let Some(resident) = ChargedBytes::reserve(budget, BUDGET_RESIDENT, bytes) else {
            REMOTE_CACHE_WRITE_BYPASS_TOTAL
                .with_label_values(&[
                    ObjectKind::NarthexSamples.as_metric_label(),
                    "global_budget_exceeded",
                ])
                .inc();
            return None;
        };
        let stream = Self::open_object_with_cancellation(
            ctx,
            path,
            owner,
            ObjectKind::NarthexSamples,
            owner_cancellation,
        );
        {
            let Ok(mut state) = stream.state.lock() else {
                stream.cancel.cancel();
                return None;
            };
            // A frame that is never taken releases its charge with its own ownership.
            let sender = state.sender.as_ref()?;
            if let Err(err) = sender.try_send(PendingFrame::Resident(resident)) {
                let reason = match err {
                    TrySendError::Full(_) => "queue_full",
                    TrySendError::Closed(_) => "receiver_closed",
                };
                stream.abandon_locked(&mut state, reason);
                return None;
            }
            state.sent_bytes = bytes.len() as u64;
            REMOTE_CACHE_WRITE_BYPASS_BYTES_TOTAL
                .with_label_values(&[stream.object_kind, "queued"])
                .inc_by(bytes.len() as u64);
        }
        Some(stream)
    }

    /// Queues the next bytes of the output, or abandons the bypass when the
    /// queue is full.
    ///
    /// The parallel Parquet writer hands over a whole encoded row group before
    /// upload chunking, so each group must fit the byte budget on its own.
    pub(crate) fn write(&self, bytes: &Bytes) {
        self.write_buffer(bytes.clone().into());
    }

    fn write_buffer(&self, bytes: Buffer) {
        if bytes.is_empty() {
            return;
        }
        let len = bytes.len();
        let Ok(mut state) = self.state.lock() else {
            self.cancel.cancel();
            return;
        };
        let Some(sender) = state.sender.clone() else {
            return;
        };
        if len > self.max_pending_bytes {
            self.abandon_locked(&mut state, "chunk_too_large");
            return;
        }
        if self.pending.fetch_add(len, Ordering::Relaxed) + len > self.max_pending_bytes {
            self.pending.fetch_sub(len, Ordering::Relaxed);
            self.abandon_locked(&mut state, "pending_bytes_exceeded");
            return;
        }
        let Some(bytes) = charge_buffer(self.stream_budget, BUDGET_STREAMED, bytes) else {
            self.pending.fetch_sub(len, Ordering::Relaxed);
            self.abandon_locked(&mut state, "global_budget_exceeded");
            return;
        };
        if let Err(err) = sender.try_send(PendingFrame::Chunk(bytes)) {
            self.pending.fetch_sub(len, Ordering::Relaxed);
            let reason = match err {
                TrySendError::Full(_) => "queue_full",
                TrySendError::Closed(_) => "receiver_closed",
            };
            self.abandon_locked(&mut state, reason);
            return;
        }
        state.sent_bytes = state.sent_bytes.saturating_add(len as u64);
        REMOTE_CACHE_WRITE_BYPASS_BYTES_TOTAL
            .with_label_values(&[self.object_kind, "queued"])
            .inc_by(len as u64);
    }

    /// Completes the bypass when the output store accepted the whole file in
    /// the approved window. Every other case closes the stream without a
    /// [WriteFrame::Finish].
    pub(crate) fn finish(&self, file_size: u64, file_time_end: Timestamp) {
        let Ok(mut state) = self.state.lock() else {
            self.cancel.cancel();
            return;
        };
        let Some(sender) = state.sender.take() else {
            return;
        };
        if state.sent_bytes != file_size {
            self.record_outcome_locked(&mut state, "size_mismatch");
            self.cancel.cancel();
            return;
        }
        // The authorization holds only for the exact window it named. A window
        // the caller cannot represent proves nothing, so only a successful
        // alignment equal to the approved start may publish.
        if align_window_start(file_time_end, self.time_window_size) != Some(self.cache_window_start)
        {
            self.record_outcome_locked(&mut state, "window_mismatch");
            self.cancel.cancel();
            return;
        }
        // A successful finish leaves the stream to the receiver: dropping the
        // sender after the frame ends it normally. A queue that cannot take the
        // final frame never publishes, so the consumer must stop holding it.
        if let Err(err) = sender.try_send(PendingFrame::Finish(file_size)) {
            let reason = match err {
                TrySendError::Full(_) => "finish_queue_full",
                TrySendError::Closed(_) => "receiver_closed",
            };
            self.record_outcome_locked(&mut state, reason);
            self.cancel.cancel();
            return;
        }
        state.finished = true;
        self.record_outcome_locked(&mut state, "finish_queued");
        REMOTE_CACHE_WRITE_BYPASS_BYTES_TOTAL
            .with_label_values(&[self.object_kind, "finish_queued"])
            .inc_by(file_size);
    }

    /// Closes the stream without completing it and stops the forwarding task.
    pub(crate) fn abandon(&self) {
        self.abandon_with_reason("abandoned");
    }

    /// Closes the stream because the owning write was explicitly cancelled.
    pub(crate) fn cancel(&self) {
        self.abandon_with_reason("cancelled");
    }

    fn abandon_with_reason(&self, reason: &'static str) {
        let Ok(mut state) = self.state.lock() else {
            self.cancel.cancel();
            return;
        };
        self.abandon_locked(&mut state, reason);
    }

    fn abandon_locked(&self, state: &mut BypassState, reason: &'static str) {
        state.sender = None;
        self.record_outcome_locked(state, reason);
        self.cancel.cancel();
    }

    fn record_outcome_locked(&self, state: &mut BypassState, outcome: &'static str) {
        if !state.outcome_recorded {
            state.outcome_recorded = true;
            REMOTE_CACHE_WRITE_BYPASS_TOTAL
                .with_label_values(&[self.object_kind, outcome])
                .inc();
            #[cfg(test)]
            if let Ok(mut outcomes) = RECORDED_OUTCOMES.lock() {
                outcomes
                    .entry(self.cache_id)
                    .or_default()
                    .push((self.object_kind, outcome));
            }
        }
    }
}

impl Drop for RemoteSstBypass {
    fn drop(&mut self) {
        // Only a queued Finish hands ownership to the consumer. Every other end,
        // including a writer that drops the bypass without finishing it, stops
        // the forwarding task and releases its queued frames. Reading the flag
        // without unwrapping keeps a poisoned lock out of unwinding.
        let finished = match self.state.lock() {
            Ok(mut state) => {
                if !state.finished {
                    let reason = if self
                        .owner_cancellation
                        .as_ref()
                        .is_some_and(CancellationToken::is_cancelled)
                    {
                        "cancelled"
                    } else {
                        "abandoned"
                    };
                    self.record_outcome_locked(&mut state, reason);
                }
                state.finished
            }
            Err(_) => false,
        };
        if !finished {
            self.cancel.cancel();
        }
    }
}

/// Streams the parts of one logical file. A rollover can close the last part
/// before the writer has seen its final timestamp. Only the completed inventory
/// proves that each part was uploaded and supplies its exact byte count.
pub(crate) struct RemoteParts {
    context: Arc<RemoteWriteContext>,
    owner: RegionId,
    kind: ObjectKind,
    streams: VecDeque<Arc<RemoteSstBypass>>,
    time_end: Option<Timestamp>,
    cancellation: Option<CancellationToken>,
}

impl RemoteParts {
    pub(crate) fn new(
        context: Arc<RemoteWriteContext>,
        owner: RegionId,
        kind: ObjectKind,
        cancellation: Option<CancellationToken>,
    ) -> Self {
        Self {
            context,
            owner,
            kind,
            streams: VecDeque::new(),
            time_end: None,
            cancellation,
        }
    }

    pub(crate) fn open(&mut self, path: &str) {
        // Bound both server staging slots and outstanding local buffers. When a
        // file outgrows the limit, abandon its oldest uncommitted stream first.
        const MAX_OPEN_PARTS: usize = 4;
        if self.streams.len() == MAX_OPEN_PARTS
            && let Some(evicted) = self.streams.pop_front()
        {
            evicted.abandon_with_reason("part_evicted");
        }
        self.streams
            .push_back(RemoteSstBypass::open_object_with_cancellation(
                &self.context,
                path.to_owned(),
                self.owner,
                self.kind,
                self.cancellation.clone(),
            ));
    }

    pub(crate) fn write(&self, bytes: &Buffer) {
        if let Some(stream) = self.streams.back() {
            stream.write_buffer(bytes.clone());
        }
    }

    pub(crate) fn set_time_end(&mut self, end: Timestamp) {
        self.time_end = Some(end);
    }

    /// The retained streams are a suffix of the inventory, in physical part order.
    pub(crate) fn commit(mut self, sizes: impl DoubleEndedIterator<Item = u64>) {
        let Some(end) = self.time_end else { return };
        if self
            .cancellation
            .as_ref()
            .is_some_and(CancellationToken::is_cancelled)
        {
            for stream in self.streams.drain(..) {
                stream.cancel();
            }
            return;
        }
        for (stream, size) in self.streams.drain(..).rev().zip(sizes.rev()) {
            stream.finish(size, end);
        }
    }
}

impl Drop for RemoteParts {
    fn drop(&mut self) {
        if self
            .cancellation
            .as_ref()
            .is_some_and(CancellationToken::is_cancelled)
        {
            for stream in self.streams.drain(..) {
                stream.cancel();
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::Duration;

    use bytes::Bytes;
    use common_time::Timestamp;
    use futures::future::pending;
    use store_api::storage::RegionId;
    use tokio::time::timeout;

    use super::*;
    use crate::cache::remote_cache::{
        BoxBytesStream, CacheObject, CacheSlice, DEFAULT_BYPASS_PENDING_BYTES,
        DEFAULT_BYPASS_QUEUE_CAPACITY, RemoteCache,
    };
    use crate::cache::test_util::{InMemoryRemoteCache, finished_size};

    fn context(cache: crate::cache::remote_cache::RemoteCacheRef) -> RemoteWriteContext {
        RemoteWriteContext {
            cache,
            storage_name: Some("S3".to_string()),
            logical_region_id: RegionId::new(1024, 7),
            cache_window_start: 120,
            time_window_size: 60,
            max_pending_bytes: DEFAULT_BYPASS_PENDING_BYTES,
            queue_capacity: DEFAULT_BYPASS_QUEUE_CAPACITY,
        }
    }

    fn object(path: &str) -> RemoteObjectInfo {
        RemoteObjectInfo {
            storage_name: Some("s3".to_string()),
            path: path.to_string(),
            file_size: 0,
            physical_region_id: RegionId::new(1024, 7),
            time_window_start: 120,
            logical_region_id: Some(RegionId::new(1024, 7)),
            object_kind: ObjectKind::Parquet,
        }
    }

    #[tokio::test]
    async fn segmented_sample_buffer_and_tail_fit_without_consumer_progress() {
        let cache = Arc::new(InMemoryRemoteCache::default());
        let release = cache.hold_puts();
        let end = Timestamp::new_millisecond(59_999);
        let ctx = RemoteWriteContext::for_narthex_at(cache.clone(), None, cache_owner(), 60, end)
            .unwrap();
        let mut parts = RemoteParts::new(ctx, cache_owner(), ObjectKind::NarthexSamples, None);
        parts.open("part-0.samples");
        let block = Bytes::from(vec![1; 1024 * 1024]);
        let buffer = Buffer::from(vec![block; 8]);
        parts.write(&buffer);
        parts.write(&Buffer::from(Bytes::from_static(b"tail")));
        parts.set_time_end(end);
        let size = buffer.len() as u64 + 4;
        parts.commit(std::iter::once(size));
        release.send(()).unwrap();
        let frames = cache.wait_streams(1).await;
        assert_eq!(finished_size(&frames[0]), Some(size));
        assert_eq!(&cache.published()[0].1[buffer.len()..], b"tail");
    }

    #[tokio::test]
    async fn rolled_parts_keep_only_the_bounded_suffix_with_its_own_sizes() {
        let cache = Arc::new(InMemoryRemoteCache::default());
        let mut parts = RemoteParts::new(
            Arc::new(context(cache.clone())),
            cache_owner(),
            ObjectKind::NarthexSeriesIndex,
            None,
        );
        for n in 1..=6 {
            parts.open(&format!("part-{n}.series"));
            parts.write(&Buffer::from(vec![n as u8; n]));
        }
        parts.set_time_end(Timestamp::new_second(120));
        parts.commit(1u64..=6);
        cache.wait_published(4).await;
        let mut published = cache.published();
        published.sort_by(|a, b| a.0.cmp(&b.0));
        let expected = (3..=6)
            .map(|n| (format!("part-{n}.series"), Bytes::from(vec![n as u8; n])))
            .collect::<Vec<_>>();
        assert_eq!(published, expected);
    }

    #[tokio::test]
    async fn test_bypass_publishes_bytes_only_after_finish() {
        let cache = Arc::new(InMemoryRemoteCache::default());
        let bypass =
            RemoteSstBypass::open(&context(cache.clone()), "p1".to_string(), cache_owner());
        bypass.write(&Bytes::from_static(b"abcd"));
        bypass.write(&Bytes::from_static(b"ef"));
        assert!(cache.object(&object("p1")).is_none());
        bypass.finish(6, Timestamp::new_second(125));

        let recorded = cache.wait_streams(1).await;
        assert_eq!(recorded.len(), 1);
        assert!(
            matches!(
                recorded[0].last(),
                Some(WriteFrame::Finish { file_size: 6, .. })
            ),
            "the bypass must finish with the uploaded size"
        );
        // Publication precedes the recording of the stream, so a visible stream
        // already implies a visible object.
        assert_eq!(cache.object(&object("p1")).as_deref(), Some(&b"abcdef"[..]));
    }

    #[tokio::test]
    async fn test_bypass_discards_output_outside_the_approved_window() {
        let cache = Arc::new(InMemoryRemoteCache::default());
        let bypass =
            RemoteSstBypass::open(&context(cache.clone()), "p2".to_string(), cache_owner());
        bypass.write(&Bytes::from_static(b"abcd"));
        // 125s belongs to the window starting at 120s; 180s does not.
        bypass.finish(4, Timestamp::new_second(180));

        cache.assert_nothing_published().await;
        assert!(cache.object(&object("p2")).is_none());
    }

    #[tokio::test]
    async fn test_bypass_rejects_epoch_output_with_unrepresentable_window() {
        // The epoch window is a valid authorization. A timestamp whose window
        // cannot be aligned must not be mistaken for it: `route_window_start`
        // would report 0 here, which equals the authorized start.
        let cache = Arc::new(InMemoryRemoteCache::default());
        let ctx = RemoteWriteContext {
            cache_window_start: 0,
            time_window_size: 3,
            ..context(cache.clone())
        };
        let bypass = RemoteSstBypass::open(&ctx, "p3".to_string(), cache_owner());
        bypass.write(&Bytes::from_static(b"abcd"));
        // i64::MIN seconds is not divisible by 3, and aligning it down overflows.
        assert!(align_window_start(Timestamp::new_second(i64::MIN), 3).is_none());
        bypass.finish(4, Timestamp::new_second(i64::MIN));

        cache.assert_nothing_published().await;
        assert!(cache.object(&object("p3")).is_none());
    }

    #[tokio::test]
    async fn test_bypass_accepts_a_normal_epoch_output() {
        let cache = Arc::new(InMemoryRemoteCache::default());
        let ctx = RemoteWriteContext {
            cache_window_start: 0,
            time_window_size: 60,
            ..context(cache.clone())
        };
        let bypass = RemoteSstBypass::open(&ctx, "p4".to_string(), cache_owner());
        bypass.write(&Bytes::from_static(b"abcd"));
        bypass.finish(4, Timestamp::new_second(59));

        let recorded = cache.wait_streams(1).await;
        assert_eq!(finished_size(&recorded[0]), Some(4));
        assert_eq!(cache.object(&object("p4")).as_deref(), Some(&b"abcd"[..]));
    }

    #[tokio::test]
    async fn test_bypass_drops_writes_after_the_queue_fills() {
        let cache = Arc::new(InMemoryRemoteCache::default());
        // Hold the consumer so the queue cannot drain while the test writes.
        let release = cache.hold_puts();
        let ctx = RemoteWriteContext {
            queue_capacity: 1,
            ..context(cache.clone())
        };
        let bypass = RemoteSstBypass::open(&ctx, "p5".to_string(), cache_owner());
        bypass.write(&Bytes::from_static(b"abcd"));
        // The single queue slot is taken, so this write abandons the bypass.
        bypass.write(&Bytes::from_static(b"ef"));
        bypass.write(&Bytes::from_static(b"gh"));
        bypass.finish(6, Timestamp::new_second(125));
        let _ = release.send(());

        cache.assert_nothing_published().await;
        assert!(cache.object(&object("p5")).is_none());
    }

    #[tokio::test]
    async fn test_bypass_drops_a_chunk_larger_than_the_byte_budget() {
        let cache = Arc::new(InMemoryRemoteCache::default());
        let ctx = RemoteWriteContext {
            max_pending_bytes: 2,
            ..context(cache.clone())
        };
        let bypass = RemoteSstBypass::open(&ctx, "p6".to_string(), cache_owner());
        bypass.write(&Bytes::from_static(b"abcd"));
        bypass.finish(4, Timestamp::new_second(125));

        cache.assert_nothing_published().await;
        assert!(cache.object(&object("p6")).is_none());
    }

    #[tokio::test]
    async fn test_bypass_abandon_and_size_mismatch_never_finish() {
        let cache = Arc::new(InMemoryRemoteCache::default());
        let abandoned =
            RemoteSstBypass::open(&context(cache.clone()), "p7".to_string(), cache_owner());
        abandoned.write(&Bytes::from_static(b"abcd"));
        abandoned.abandon();
        abandoned.finish(4, Timestamp::new_second(125));

        let short = RemoteSstBypass::open(&context(cache.clone()), "p8".to_string(), cache_owner());
        short.write(&Bytes::from_static(b"abcd"));
        // The object store accepted fewer bytes than the bypass sent.
        short.finish(2, Timestamp::new_second(125));

        cache.assert_nothing_published().await;
        assert!(cache.object(&object("p7")).is_none());
        assert!(cache.object(&object("p8")).is_none());
    }

    /// Reports when a write stream starts and when the receiver future is dropped.
    struct ProbeCache {
        started: Arc<tokio::sync::Notify>,
        dropped: Arc<tokio::sync::Notify>,
        alive: Arc<AtomicBool>,
    }

    impl ProbeCache {
        fn new() -> Self {
            Self {
                started: Arc::new(tokio::sync::Notify::new()),
                dropped: Arc::new(tokio::sync::Notify::new()),
                alive: Arc::new(AtomicBool::new(false)),
            }
        }
    }

    struct DropProbe {
        alive: Arc<AtomicBool>,
        dropped: Arc<tokio::sync::Notify>,
    }

    impl Drop for DropProbe {
        fn drop(&mut self) {
            self.alive.store(false, Ordering::Relaxed);
            self.dropped.notify_one();
        }
    }

    #[async_trait::async_trait]
    impl RemoteCache for ProbeCache {
        async fn get(&self, _obj: &CacheObject<'_>, _slice: &CacheSlice) -> Option<Bytes> {
            None
        }

        async fn get_batch(
            &self,
            _obj: &CacheObject<'_>,
            slices: &[CacheSlice],
            _prefetch: &[CacheSlice],
        ) -> Vec<Option<Bytes>> {
            vec![None; slices.len()]
        }

        async fn get_stream(
            &self,
            _obj: &CacheObject<'_>,
            _slice: &CacheSlice,
        ) -> Option<BoxBytesStream> {
            None
        }

        async fn put(&self, _obj: &CacheObject<'_>, _slice: &CacheSlice, _value: Bytes) {}

        async fn put_object(
            &self,
            _obj: &CacheObject<'_>,
            _frames: crate::cache::remote_cache::BoxWriteFrameStream,
        ) {
            // Hold the row-group sized frames without polling them, like a plugin
            // that is waiting on a connection.
            self.alive.store(true, Ordering::Relaxed);
            let _probe = DropProbe {
                alive: self.alive.clone(),
                dropped: self.dropped.clone(),
            };
            self.started.notify_one();
            pending::<()>().await;
        }
    }

    /// Waits until the forwarding task is inside `put_object`.
    async fn wait_started(cache: &ProbeCache) {
        timeout(Duration::from_secs(5), cache.started.notified())
            .await
            .expect("the forwarding task must start");
        assert!(cache.alive.load(Ordering::Relaxed));
    }

    /// Waits until the forwarding task released the stream.
    async fn wait_dropped(cache: &ProbeCache) {
        timeout(Duration::from_secs(5), cache.dropped.notified())
            .await
            .expect("the forwarding task must be cancelled");
        assert!(!cache.alive.load(Ordering::Relaxed));
    }

    #[tokio::test]
    async fn test_abandon_cancels_the_forwarding_task() {
        // A plugin that stops polling must not keep an abandoned file's queue and
        // future alive until it recovers.
        let cache = ProbeCache::new();
        let remote: crate::cache::remote_cache::RemoteCacheRef = Arc::new(ProbeCache {
            started: cache.started.clone(),
            dropped: cache.dropped.clone(),
            alive: cache.alive.clone(),
        });
        let bypass = RemoteSstBypass::open(&context(remote), "p9".to_string(), cache_owner());
        bypass.write(&Bytes::from_static(b"abcd"));
        wait_started(&cache).await;

        bypass.abandon();
        wait_dropped(&cache).await;
    }

    #[tokio::test]
    async fn test_finish_that_cannot_enqueue_cancels_the_forwarding_task() {
        // A full queue rejects the final frame. The output is never published, so
        // the consumer must not keep waiting for it to be drained.
        let cache = ProbeCache::new();
        let remote: crate::cache::remote_cache::RemoteCacheRef = Arc::new(ProbeCache {
            started: cache.started.clone(),
            dropped: cache.dropped.clone(),
            alive: cache.alive.clone(),
        });
        let ctx = RemoteWriteContext {
            queue_capacity: 1,
            ..context(remote)
        };
        let bypass = RemoteSstBypass::open(&ctx, "p10".to_string(), cache_owner());
        // One chunk fills the single queue slot.
        bypass.write(&Bytes::from_static(b"abcd"));
        wait_started(&cache).await;

        bypass.finish(4, Timestamp::new_second(125));
        wait_dropped(&cache).await;
    }

    #[tokio::test]
    async fn test_dropping_an_unfinished_bypass_cancels_the_forwarding_task() {
        // A writer that releases the bypass without finishing or abandoning it
        // must still stop the forwarding task.
        let cache = ProbeCache::new();
        let remote: crate::cache::remote_cache::RemoteCacheRef = Arc::new(ProbeCache {
            started: cache.started.clone(),
            dropped: cache.dropped.clone(),
            alive: cache.alive.clone(),
        });
        let bypass = RemoteSstBypass::open(&context(remote), "p11".to_string(), cache_owner());
        bypass.write(&Bytes::from_static(b"abcd"));
        wait_started(&cache).await;

        drop(bypass);
        wait_dropped(&cache).await;
    }

    #[tokio::test]
    async fn test_bypass_records_finish_queued_window_mismatch_cancel_and_closed_metrics() {
        struct DropImmediateCache {
            closed: Arc<tokio::sync::Notify>,
        }

        #[async_trait::async_trait]
        impl RemoteCache for DropImmediateCache {
            async fn get(&self, _obj: &CacheObject<'_>, _slice: &CacheSlice) -> Option<Bytes> {
                None
            }

            async fn get_batch(
                &self,
                _obj: &CacheObject<'_>,
                slices: &[CacheSlice],
                _prefetch: &[CacheSlice],
            ) -> Vec<Option<Bytes>> {
                vec![None; slices.len()]
            }

            async fn get_stream(
                &self,
                _obj: &CacheObject<'_>,
                _slice: &CacheSlice,
            ) -> Option<BoxBytesStream> {
                None
            }

            async fn put(&self, _obj: &CacheObject<'_>, _slice: &CacheSlice, _value: Bytes) {}

            async fn put_object(
                &self,
                _obj: &CacheObject<'_>,
                frames: crate::cache::remote_cache::BoxWriteFrameStream,
            ) {
                drop(frames);
                self.closed.notify_one();
            }
        }

        let cache = Arc::new(InMemoryRemoteCache::default());
        let queued_before = REMOTE_CACHE_WRITE_BYPASS_TOTAL
            .with_label_values(&["parquet", "finish_queued"])
            .get();
        let queued_bytes_before = REMOTE_CACHE_WRITE_BYPASS_BYTES_TOTAL
            .with_label_values(&["parquet", "finish_queued"])
            .get();
        let mismatch_before = REMOTE_CACHE_WRITE_BYPASS_TOTAL
            .with_label_values(&["parquet", "window_mismatch"])
            .get();
        let cancelled_before = REMOTE_CACHE_WRITE_BYPASS_TOTAL
            .with_label_values(&["parquet", "cancelled"])
            .get();
        let closed_before = REMOTE_CACHE_WRITE_BYPASS_TOTAL
            .with_label_values(&["parquet", "receiver_closed"])
            .get();

        let ok_bypass =
            RemoteSstBypass::open(&context(cache.clone()), "m1".to_string(), cache_owner());
        ok_bypass.write(&Bytes::from_static(b"abcdef"));
        ok_bypass.finish(6, Timestamp::new_second(125));
        cache.wait_published(1).await;

        let bad_bypass =
            RemoteSstBypass::open(&context(cache.clone()), "m2".to_string(), cache_owner());
        bad_bypass.write(&Bytes::from_static(b"abcd"));
        bad_bypass.finish(4, Timestamp::new_second(180));
        cache.wait_idle().await;

        let cancel_bypass =
            RemoteSstBypass::open(&context(cache.clone()), "m3".to_string(), cache_owner());
        cancel_bypass.write(&Bytes::from_static(b"ab"));
        cancel_bypass.cancel();
        cache.wait_idle().await;

        // Chunk write hitting a deterministically closed receiver.
        let closed = Arc::new(tokio::sync::Notify::new());
        let drop_cache: RemoteCacheRef = Arc::new(DropImmediateCache {
            closed: closed.clone(),
        });
        let closed_bypass = RemoteSstBypass::open(
            &context(drop_cache.clone()),
            "m4".to_string(),
            cache_owner(),
        );
        timeout(Duration::from_secs(5), closed.notified())
            .await
            .expect("drop cache should close receiver");
        closed_bypass.write(&Bytes::from_static(b"abcd"));

        // Finish hitting a deterministically closed receiver.
        let closed_finish_bypass =
            RemoteSstBypass::open(&context(drop_cache), "m5".to_string(), cache_owner());
        timeout(Duration::from_secs(5), closed.notified())
            .await
            .expect("drop cache should close receiver");
        closed_finish_bypass.finish(0, Timestamp::new_second(125));

        assert!(
            REMOTE_CACHE_WRITE_BYPASS_TOTAL
                .with_label_values(&["parquet", "finish_queued"])
                .get()
                > queued_before
        );
        assert!(
            REMOTE_CACHE_WRITE_BYPASS_BYTES_TOTAL
                .with_label_values(&["parquet", "finish_queued"])
                .get()
                >= queued_bytes_before + 6
        );
        assert!(
            REMOTE_CACHE_WRITE_BYPASS_TOTAL
                .with_label_values(&["parquet", "window_mismatch"])
                .get()
                > mismatch_before
        );
        assert!(
            REMOTE_CACHE_WRITE_BYPASS_TOTAL
                .with_label_values(&["parquet", "cancelled"])
                .get()
                > cancelled_before
        );
        assert!(
            REMOTE_CACHE_WRITE_BYPASS_TOTAL
                .with_label_values(&["parquet", "receiver_closed"])
                .get()
                >= closed_before + 2
        );
    }

    #[tokio::test]
    async fn remote_parts_preserves_cancelled_and_evicted_outcomes_before_and_at_commit() {
        let cache = Arc::new(InMemoryRemoteCache::default());
        let ctx = Arc::new(context(cache.clone()));
        let cancelled_before = REMOTE_CACHE_WRITE_BYPASS_TOTAL
            .with_label_values(&["narthex_samples", "cancelled"])
            .get();
        let evicted_before = REMOTE_CACHE_WRITE_BYPASS_TOTAL
            .with_label_values(&["narthex_samples", "part_evicted"])
            .get();
        let abandoned_before = REMOTE_CACHE_WRITE_BYPASS_TOTAL
            .with_label_values(&["narthex_samples", "abandoned"])
            .get();

        // 1. Pre-commit cancellation after opening 5 parts (1 evicted + 4 cancelled).
        let token = CancellationToken::new();
        let mut parts = RemoteParts::new(
            ctx.clone(),
            cache_owner(),
            ObjectKind::NarthexSamples,
            Some(token.clone()),
        );
        for i in 0..5 {
            parts.open(&format!("pre-cancel-{i}"));
            parts.write(&Buffer::from(Bytes::from_static(b"data")));
        }
        token.cancel();
        drop(parts);
        cache.wait_idle().await;

        assert!(
            REMOTE_CACHE_WRITE_BYPASS_TOTAL
                .with_label_values(&["narthex_samples", "part_evicted"])
                .get()
                > evicted_before
        );
        assert!(
            REMOTE_CACHE_WRITE_BYPASS_TOTAL
                .with_label_values(&["narthex_samples", "cancelled"])
                .get()
                >= cancelled_before + 4
        );

        // 2. Commit-time cancellation records `cancelled`.
        let token = CancellationToken::new();
        let mut parts = RemoteParts::new(
            ctx.clone(),
            cache_owner(),
            ObjectKind::NarthexSamples,
            Some(token.clone()),
        );
        parts.open("at-commit-0");
        parts.write(&Buffer::from(Bytes::from_static(b"data")));
        parts.set_time_end(Timestamp::new_second(125));
        token.cancel();
        parts.commit([4].into_iter());
        cache.wait_idle().await;

        assert!(
            REMOTE_CACHE_WRITE_BYPASS_TOTAL
                .with_label_values(&["narthex_samples", "cancelled"])
                .get()
                >= cancelled_before + 5
        );

        // 3. Uncancelled abort still records `abandoned`.
        let token = CancellationToken::new();
        let mut parts =
            RemoteParts::new(ctx, cache_owner(), ObjectKind::NarthexSamples, Some(token));
        parts.open("plain-abort-0");
        parts.write(&Buffer::from(Bytes::from_static(b"data")));
        drop(parts);
        cache.wait_idle().await;

        assert!(
            REMOTE_CACHE_WRITE_BYPASS_TOTAL
                .with_label_values(&["narthex_samples", "abandoned"])
                .get()
                > abandoned_before
        );
    }

    /// A resident part keeps its admission charge until the last byte reference drops,
    /// and a part that never finishes gives it back.
    #[tokio::test]
    async fn resident_part_holds_its_charge_until_the_bytes_drop() {
        static BUDGET: Semaphore = Semaphore::const_new(8);
        let end = Timestamp::new_millisecond(59_999);
        let part = Bytes::from(vec![1; 8]);
        let open = |budget: &'static Semaphore, cache: &Arc<InMemoryRemoteCache>, path: &str| {
            let ctx =
                RemoteWriteContext::for_narthex_at(cache.clone(), None, cache_owner(), 60, end)
                    .unwrap();
            RemoteSstBypass::open_resident_samples_charged(
                budget,
                &ctx,
                path.to_string(),
                cache_owner(),
                &part,
                None,
            )
        };

        let cache = Arc::new(InMemoryRemoteCache::default());
        let first = open(&BUDGET, &cache, "part-0.samples").expect("the part fits the budget");
        assert_eq!(
            0,
            BUDGET.available_permits(),
            "the part holds the whole budget"
        );
        first.finish(part.len() as u64, end);
        let streams = cache.wait_streams(1).await;
        assert_eq!(finished_size(&streams[0]), Some(part.len() as u64));
        // The recorded chunk still owns the bytes, so the charge outlives the stream and
        // blocks the next admission.
        assert_eq!(0, BUDGET.available_permits());
        assert!(
            open(&BUDGET, &cache, "blocked.samples").is_none(),
            "a charged part blocks the next admission"
        );

        // Only a slice of those bytes remains once the cache drops its record.
        let held = match &streams[0][0] {
            WriteFrame::Chunk(bytes) => bytes.slice(2..4),
            other => panic!("unexpected frame: {other:?}"),
        };
        drop(streams);
        cache.clear_streams();
        assert_eq!(0, BUDGET.available_permits(), "a slice keeps the charge");

        drop(held);
        assert_eq!(8, BUDGET.available_permits(), "the last reference frees it");

        // A part that never finishes releases its charge when the stream ends.
        let cancelled = Arc::new(InMemoryRemoteCache::default());
        let stream = open(&BUDGET, &cancelled, "part-1.samples").expect("the budget is free");
        assert_eq!(0, BUDGET.available_permits());
        stream.abandon();
        cancelled.assert_nothing_published().await;
        cancelled.clear_streams();
        assert_eq!(8, BUDGET.available_permits());
    }

    /// Streamed chunks keep their shared retention charge past `finish()` until the last
    /// byte reference drops, and over-budget or partially-admitted writes abandon cleanly.
    #[tokio::test]
    async fn streamed_writes_hold_charge_until_retained_bytes_drop() {
        static BUDGET: Semaphore = Semaphore::const_new(10);
        let end = Timestamp::new_second(125);
        let open = |cache: &Arc<InMemoryRemoteCache>, path: &str| {
            RemoteSstBypass::open_object_charged(
                &BUDGET,
                &context(cache.clone()),
                path.to_string(),
                cache_owner(),
                ObjectKind::NarthexSamples,
                None,
            )
        };

        // A multi-segment buffer consumes all 10 permits and keeps them past `finish()`
        // and forwarding-task completion while the consumer retains the chunk frames.
        let cache = Arc::new(InMemoryRemoteCache::default());
        let first = open(&cache, "stream-0.samples");
        let segmented = Buffer::from(vec![
            Bytes::from_static(b"abcd"),
            Bytes::new(),
            Bytes::from_static(b"efghij"),
        ]);
        first.write_buffer(segmented);
        assert_eq!(0, BUDGET.available_permits());
        first.finish(10, end);
        let streams = cache.wait_streams(1).await;
        cache.wait_idle().await;
        assert_eq!(finished_size(&streams[0]), Some(10));
        assert_eq!(
            cache.object(&object("stream-0.samples")).as_deref(),
            Some(&b"abcdefghij"[..])
        );
        assert_eq!(
            0,
            BUDGET.available_permits(),
            "finished stream retains its budget while the consumer holds chunk bytes"
        );

        // While BUDGET is exhausted, a second stream abandons on write and publishes nothing.
        let blocked_cache = Arc::new(InMemoryRemoteCache::default());
        let second = open(&blocked_cache, "stream-1.samples");
        second.write(&Bytes::from_static(b"xy"));
        second.finish(2, end);
        blocked_cache.assert_nothing_published().await;
        assert!(blocked_cache.object(&object("stream-1.samples")).is_none());
        assert_eq!(0, BUDGET.available_permits());

        // Slices of the yielded chunks keep each segment's permits alive after the cache
        // drops its recorded frames.
        let held_first = match &streams[0][0] {
            WriteFrame::Chunk(bytes) => bytes.slice(1..3),
            other => panic!("unexpected first frame: {other:?}"),
        };
        let held_second = match &streams[0][1] {
            WriteFrame::Chunk(bytes) => bytes.slice(2..4),
            other => panic!("unexpected second frame: {other:?}"),
        };
        drop(streams);
        cache.clear_streams();
        assert_eq!(
            0,
            BUDGET.available_permits(),
            "slices of streamed chunks retain their full segment charges"
        );
        drop(held_first);
        assert_eq!(4, BUDGET.available_permits());

        // A multi-segment buffer whose later segment exceeds remaining permits releases
        // earlier segments' permits immediately and abandons cleanly.
        let partial_cache = Arc::new(InMemoryRemoteCache::default());
        let partial = open(&partial_cache, "stream-2.samples");
        partial.write_buffer(Buffer::from(vec![
            Bytes::from_static(b"123"),
            Bytes::from_static(b"45678"),
        ]));
        assert_eq!(
            4,
            BUDGET.available_permits(),
            "earlier segments must release their permits when a later segment does not fit"
        );
        partial.finish(8, end);
        partial_cache.assert_nothing_published().await;
        assert!(partial_cache.object(&object("stream-2.samples")).is_none());

        // Dropping the last retained slice restores full capacity.
        drop(held_second);
        assert_eq!(10, BUDGET.available_permits());
    }

    fn cache_owner() -> RegionId {
        RegionId::new(1024, 7)
    }
}
