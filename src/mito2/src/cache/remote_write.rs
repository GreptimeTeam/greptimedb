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

//! Bounded bypass of one Parquet output to the remote cache.
//!
//! The writer keeps the object store as the primary destination and hands the
//! same encoded bytes to a bounded queue. A background task forwards them, so a
//! slow or failing cache never delays the write. Anything that goes wrong drops
//! the queue without [WriteFrame::Finish], and the receiver discards its staged
//! bytes.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use common_time::Timestamp;
use futures::StreamExt;
use store_api::storage::RegionId;
use tokio::sync::mpsc;

use crate::cache::remote_cache::{ObjectKind, RemoteObjectInfo, RemoteWriteContext, WriteFrame};
use crate::cache::window::route_window_start;

struct BypassState {
    /// `None` once the stream is closed, finished or abandoned.
    sender: Option<mpsc::Sender<WriteFrame>>,
    /// Bytes handed to the queue so far.
    sent_bytes: u64,
}

/// One bypass stream of one physical SST.
pub(crate) struct RemoteSstBypass {
    state: Mutex<BypassState>,
    /// Bytes the receiver has not taken yet.
    pending: Arc<AtomicUsize>,
    max_pending_bytes: usize,
    cache_window_start: i64,
    window_secs: i64,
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
        let object = RemoteObjectInfo {
            storage_name: ctx.storage_name.as_deref().map(str::to_lowercase),
            path,
            // The final size is unknown while writing.
            file_size: 0,
            physical_region_id,
            time_window_start: ctx.cache_window_start,
            logical_region_id: Some(ctx.logical_region_id),
            object_kind: ObjectKind::Parquet,
        };
        let pending = Arc::new(AtomicUsize::new(0));
        let (sender, receiver) = mpsc::channel(ctx.queue_capacity.max(1));
        let cache = ctx.cache.clone();
        let consumer_pending = pending.clone();
        common_runtime::spawn_global(async move {
            let object = object.object();
            let frames = futures::stream::unfold(receiver, move |mut receiver| {
                let consumer_pending = consumer_pending.clone();
                async move {
                    receiver.recv().await.map(|frame| {
                        if let WriteFrame::Chunk(chunk) = &frame {
                            consumer_pending.fetch_sub(chunk.len(), Ordering::Relaxed);
                        }
                        (frame, receiver)
                    })
                }
            })
            .boxed();
            cache.put_object(&object, frames).await;
        });

        Arc::new(Self {
            state: Mutex::new(BypassState {
                sender: Some(sender),
                sent_bytes: 0,
            }),
            pending,
            max_pending_bytes: ctx.max_pending_bytes.max(1),
            cache_window_start: ctx.cache_window_start,
            window_secs: ctx.window_secs,
        })
    }

    /// Queues the next bytes of the output, or abandons the bypass when the
    /// queue is full.
    pub(crate) fn write(&self, bytes: &Bytes) {
        if bytes.is_empty() {
            return;
        }
        let len = bytes.len();
        let mut state = self.state.lock().unwrap();
        let Some(sender) = state.sender.clone() else {
            return;
        };
        if len > self.max_pending_bytes {
            state.sender = None;
            return;
        }
        if self.pending.fetch_add(len, Ordering::Relaxed) + len > self.max_pending_bytes {
            self.pending.fetch_sub(len, Ordering::Relaxed);
            state.sender = None;
            return;
        }
        if sender.try_send(WriteFrame::Chunk(bytes.clone())).is_err() {
            self.pending.fetch_sub(len, Ordering::Relaxed);
            state.sender = None;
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
            return;
        }
        if route_window_start(file_time_end, self.window_secs) != self.cache_window_start {
            return;
        }
        let _ = sender.try_send(WriteFrame::Finish {
            file_size,
            // Layout hints arrive with Phase 2 prefetch.
            layout_slices: Vec::new(),
        });
    }

    /// Closes the stream without completing it.
    pub(crate) fn abandon(&self) {
        self.state.lock().unwrap().sender = None;
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use bytes::Bytes;
    use common_time::Timestamp;
    use store_api::storage::RegionId;
    use tokio::time::timeout;

    use super::*;
    use crate::cache::remote_cache::test_util::InMemoryRemoteCache;
    use crate::cache::remote_cache::{DEFAULT_BYPASS_PENDING_BYTES, DEFAULT_BYPASS_QUEUE_CAPACITY};

    fn context(cache: crate::cache::remote_cache::RemoteCacheRef) -> RemoteWriteContext {
        RemoteWriteContext {
            cache,
            storage_name: Some("S3".to_string()),
            logical_region_id: RegionId::new(1024, 7),
            cache_window_start: 120,
            window_secs: 60,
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

    /// Waits until the background task recorded `streams` write streams.
    async fn wait_streams(cache: &InMemoryRemoteCache, streams: usize) -> Vec<Vec<WriteFrame>> {
        for _ in 0..100 {
            let recorded = cache.streams();
            if recorded.len() >= streams {
                return recorded;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        cache.streams()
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

        let recorded = wait_streams(&cache, 1).await;
        assert_eq!(recorded.len(), 1);
        assert!(matches!(
            recorded[0].last(),
            Some(WriteFrame::Finish { file_size: 6, .. })
        ));
        let published = timeout(Duration::from_secs(5), async {
            loop {
                if let Some(bytes) = cache.object(&object("p1")) {
                    return bytes;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        assert_eq!(&published[..], b"abcdef");
    }

    #[tokio::test]
    async fn test_bypass_discards_output_outside_the_approved_window() {
        let cache = Arc::new(InMemoryRemoteCache::default());
        let bypass =
            RemoteSstBypass::open(&context(cache.clone()), "p2".to_string(), cache_owner());
        bypass.write(&Bytes::from_static(b"abcd"));
        // 125s belongs to the window starting at 120s; 180s does not.
        bypass.finish(4, Timestamp::new_second(180));

        let recorded = wait_streams(&cache, 1).await;
        assert_eq!(recorded.len(), 1);
        assert!(
            !recorded[0]
                .iter()
                .any(|frame| matches!(frame, WriteFrame::Finish { .. }))
        );
        assert!(cache.object(&object("p2")).is_none());
    }

    #[tokio::test]
    async fn test_bypass_abandon_and_size_mismatch_never_finish() {
        let cache = Arc::new(InMemoryRemoteCache::default());
        let abandoned =
            RemoteSstBypass::open(&context(cache.clone()), "p3".to_string(), cache_owner());
        abandoned.write(&Bytes::from_static(b"abcd"));
        abandoned.abandon();
        abandoned.finish(4, Timestamp::new_second(125));

        let short = RemoteSstBypass::open(&context(cache.clone()), "p4".to_string(), cache_owner());
        short.write(&Bytes::from_static(b"abcd"));
        // The object store accepted fewer bytes than the bypass sent.
        short.finish(2, Timestamp::new_second(125));

        let recorded = wait_streams(&cache, 2).await;
        assert_eq!(recorded.len(), 2);
        for stream in recorded {
            assert!(
                !stream
                    .iter()
                    .any(|frame| matches!(frame, WriteFrame::Finish { .. }))
            );
        }
        assert!(cache.object(&object("p3")).is_none());
        assert!(cache.object(&object("p4")).is_none());
    }

    #[tokio::test]
    async fn test_bypass_drops_writes_after_the_queue_fills() {
        let cache = Arc::new(InMemoryRemoteCache::default());
        let ctx = RemoteWriteContext {
            queue_capacity: 1,
            max_pending_bytes: 8,
            ..context(cache.clone())
        };
        let bypass = RemoteSstBypass::open(&ctx, "p5".to_string(), cache_owner());
        bypass.write(&Bytes::from_static(b"abcd"));
        // Exceeds the remaining budget: the stream is dropped from here on.
        bypass.write(&Bytes::from_static(b"efgh"));
        bypass.write(&Bytes::from_static(b"ij"));
        bypass.finish(10, Timestamp::new_second(125));

        let recorded = wait_streams(&cache, 1).await;
        assert_eq!(recorded.len(), 1);
        assert!(
            !recorded[0]
                .iter()
                .any(|frame| matches!(frame, WriteFrame::Finish { .. }))
        );
        assert!(cache.object(&object("p5")).is_none());
    }

    fn cache_owner() -> RegionId {
        RegionId::new(1024, 7)
    }
}
