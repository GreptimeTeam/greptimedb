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
use tokio::sync::{Semaphore, SemaphorePermit, mpsc};
use tokio_util::sync::CancellationToken;

use crate::cache::remote_cache::{ObjectKind, RemoteObjectInfo, RemoteWriteContext, WriteFrame};
use crate::cache::window::align_window_start;

/// One queue slot per producer write, even for a segmented columnar buffer.
/// The consumer expands the segments without copying or reserving a slot per column.
enum PendingFrame {
    Chunk(Buffer),
    Resident(Bytes, SemaphorePermit<'static>),
    Finish(u64),
}

struct BypassState {
    /// `None` once the stream is closed, finished or abandoned.
    sender: Option<mpsc::Sender<PendingFrame>>,
    /// Bytes handed to the queue so far.
    sent_bytes: u64,
    /// Whether a Finish frame was queued, which hands the stream to the receiver.
    finished: bool,
}

/// One bypass stream of one physical SST.
pub(crate) struct RemoteSstBypass {
    state: Mutex<BypassState>,
    /// Bytes the receiver has not taken yet.
    pending: Arc<AtomicUsize>,
    /// Stops the forwarding task, which drops the stream and every queued frame.
    cancel: CancellationToken,
    max_pending_bytes: usize,
    cache_window_start: i64,
    time_window_size: i64,
}

impl RemoteSstBypass {
    /// Opens a bypass for the output at `path`.
    ///
    /// The object is registered under the window the picker approved; a file
    /// that ends elsewhere is discarded by [Self::finish].
    pub(crate) fn open(
        ctx: &RemoteWriteContext,
        path: String,
        physical_region_id: RegionId,
    ) -> Arc<Self> {
        Self::open_object(ctx, path, physical_region_id, ObjectKind::Parquet)
    }

    /// Opens a stream for one physical object, using its authoritative path.
    pub(crate) fn open_object(
        ctx: &RemoteWriteContext,
        path: String,
        physical_region_id: RegionId,
        object_kind: ObjectKind,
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
        let consumer_pending = pending.clone();
        let consumer_cancel = cancel.clone();
        common_runtime::spawn_global(async move {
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
                        PendingFrame::Resident(bytes, permit) => {
                            yield WriteFrame::Chunk(bytes);
                            drop(permit);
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
            }),
            pending,
            cancel,
            max_pending_bytes: ctx.max_pending_bytes.max(1),
            cache_window_start: ctx.cache_window_start,
            time_window_size: ctx.time_window_size,
        })
    }

    /// A bulk memtable already owns the entire part. Unlike streamed writes
    /// it cannot pace the producer by flushing smaller buffers. Bound the
    /// additional lifetime of these allocations across all concurrent flushes.
    pub(crate) fn open_resident_samples(
        ctx: &RemoteWriteContext,
        path: String,
        owner: RegionId,
        bytes: &Bytes,
    ) -> Option<Arc<Self>> {
        static RESIDENT_BYTES: Semaphore = Semaphore::const_new(512 * 1024 * 1024);
        let permit = RESIDENT_BYTES
            .try_acquire_many(u32::try_from(bytes.len()).ok()?)
            .ok()?;
        let stream = Self::open_object(ctx, path, owner, ObjectKind::NarthexSamples);
        {
            let mut state = stream.state.lock().unwrap();
            state
                .sender
                .as_ref()?
                .try_send(PendingFrame::Resident(bytes.clone(), permit))
                .ok()?;
            state.sent_bytes = bytes.len() as u64;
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
        let mut state = self.state.lock().unwrap();
        let Some(sender) = state.sender.clone() else {
            return;
        };
        if len > self.max_pending_bytes {
            self.abandon_locked(&mut state);
            return;
        }
        if self.pending.fetch_add(len, Ordering::Relaxed) + len > self.max_pending_bytes {
            self.pending.fetch_sub(len, Ordering::Relaxed);
            self.abandon_locked(&mut state);
            return;
        }
        if sender.try_send(PendingFrame::Chunk(bytes)).is_err() {
            self.pending.fetch_sub(len, Ordering::Relaxed);
            self.abandon_locked(&mut state);
            return;
        }
        state.sent_bytes = state.sent_bytes.saturating_add(len as u64);
    }

    /// Completes the bypass when the output store accepted the whole file in
    /// the approved window. Every other case closes the stream without a
    /// [WriteFrame::Finish].
    pub(crate) fn finish(&self, file_size: u64, file_time_end: Timestamp) {
        let mut state = self.state.lock().unwrap();
        let Some(sender) = state.sender.take() else {
            return;
        };
        if state.sent_bytes != file_size {
            self.cancel.cancel();
            return;
        }
        // The authorization holds only for the exact window it named. A window
        // the caller cannot represent proves nothing, so only a successful
        // alignment equal to the approved start may publish.
        if align_window_start(file_time_end, self.time_window_size) != Some(self.cache_window_start)
        {
            self.cancel.cancel();
            return;
        }
        // A successful finish leaves the stream to the receiver: dropping the
        // sender after the frame ends it normally. A queue that cannot take the
        // final frame never publishes, so the consumer must stop holding it.
        if sender.try_send(PendingFrame::Finish(file_size)).is_err() {
            self.cancel.cancel();
            return;
        }
        state.finished = true;
    }

    /// Closes the stream without completing it and stops the forwarding task.
    pub(crate) fn abandon(&self) {
        let mut state = self.state.lock().unwrap();
        self.abandon_locked(&mut state);
    }

    fn abandon_locked(&self, state: &mut BypassState) {
        state.sender = None;
        self.cancel.cancel();
    }
}

impl Drop for RemoteSstBypass {
    fn drop(&mut self) {
        // Only a queued Finish hands ownership to the consumer. Every other end,
        // including a writer that drops the bypass without finishing it, stops
        // the forwarding task and releases its queued frames. Reading the flag
        // without unwrapping keeps a poisoned lock out of unwinding.
        let finished = self
            .state
            .lock()
            .map(|state| state.finished)
            .unwrap_or(false);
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
        if self.streams.len() == MAX_OPEN_PARTS {
            self.streams.pop_front();
        }
        self.streams.push_back(RemoteSstBypass::open_object(
            &self.context,
            path.to_owned(),
            self.owner,
            self.kind,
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
    pub(crate) fn commit(self, sizes: impl DoubleEndedIterator<Item = u64>) {
        let Some(end) = self.time_end else { return };
        if self
            .cancellation
            .as_ref()
            .is_some_and(CancellationToken::is_cancelled)
        {
            return;
        }
        for (stream, size) in self.streams.into_iter().rev().zip(sizes.rev()) {
            stream.finish(size, end);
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

    fn cache_owner() -> RegionId {
        RegionId::new(1024, 7)
    }
}
