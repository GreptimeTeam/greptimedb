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

//! Optional shared cache for immutable physical objects.
//!
//! The engine only knows physical objects, byte ranges and read/write hooks. A
//! plugin implementation owns routing, transport, timeouts and admission, so
//! `mito2` carries no network protocol and no dependency on enterprise crates.
//!
//! Objects are identified by `(storage_name, path)`. Every offset of a
//! [CacheSlice] is relative to the start of that physical object.

use std::fmt;
use std::ops::Range;
use std::sync::Arc;

use bytes::Bytes;
use common_error::ext::BoxedError;
use common_time::Timestamp;
use futures::stream::BoxStream;
use store_api::storage::RegionId;

pub use crate::cache::window::route_window_start;

/// Kind of the physical object a [CacheObject] describes.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
pub enum ObjectKind {
    /// Unknown object kind. Readers fall back to the storage path.
    #[default]
    Unspecified,
    /// One Parquet SST file.
    Parquet,
    /// One Puffin index file.
    Puffin,
    /// One Narthex samples part.
    NarthexSamples,
    /// One Narthex series-index part.
    NarthexSeriesIndex,
}

/// An immutable physical object stored in an object store.
#[derive(Debug, Clone, Copy)]
pub struct CacheObject<'a> {
    /// Object store alias, lower-cased. `None` is the default store.
    pub storage_name: Option<&'a str>,
    /// Complete physical path of the object. Case is significant.
    pub path: &'a str,
    /// Size of this object in bytes. `0` means unknown.
    pub file_size: u64,
    /// Region that owns the object, used for routing.
    pub physical_region_id: RegionId,
    /// Routing window of the object, in seconds.
    pub time_window_start: i64,
    /// Region that observed the read, for metrics and rate limiting only.
    pub logical_region_id: Option<RegionId>,
    /// Storage policy hint.
    pub object_kind: ObjectKind,
}

/// A byte range of an object together with its purpose.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CacheSlice {
    /// Footer, offset index or another metadata range. `None` is the whole object.
    Metadata(Option<Range<u64>>),
    /// Raw index bytes.
    Index(Range<u64>),
    /// Column data. `None` is the whole object.
    Data(Option<Range<u64>>),
}

/// An event of a bypass write stream.
///
/// A stream that ends without [WriteFrame::Finish] never becomes visible: the
/// receiver drops its staged bytes.
#[derive(Debug, Clone)]
pub enum WriteFrame {
    /// The next bytes of the object, in order.
    Chunk(Bytes),
    /// Final size and layout of an object the object store accepted.
    Finish {
        /// Total bytes of the object.
        file_size: u64,
        /// Ranges worth exposing right away.
        layout_slices: Vec<CacheSlice>,
    },
}

/// Stream of [WriteFrame]s handed to [RemoteCache::put_object].
pub type BoxWriteFrameStream = BoxStream<'static, WriteFrame>;

/// Stream of bytes returned by [RemoteCache::get_stream].
pub type BoxBytesStream = BoxStream<'static, Result<Bytes, BoxedError>>;

/// Optional shared cache.
///
/// Implementations must treat every method as best-effort: returning `None` or
/// dropping a write stream falls back to the object store.
#[async_trait::async_trait]
pub trait RemoteCache: Send + Sync + 'static {
    /// Reads one slice.
    async fn get(&self, obj: &CacheObject<'_>, slice: &CacheSlice) -> Option<Bytes>;

    /// Reads several slices of one object.
    ///
    /// The result has one item per requested slice, in the same order; repeated
    /// slices are answered independently. `prefetch` hints never produce a
    /// result.
    async fn get_batch(
        &self,
        obj: &CacheObject<'_>,
        slices: &[CacheSlice],
        prefetch: &[CacheSlice],
    ) -> Vec<Option<Bytes>>;

    /// Reads a slice as a stream of non-empty chunks.
    ///
    /// Returns `None` on a cache miss or failure to open the stream.
    /// On a hit, the chunks form a contiguous prefix of the requested slice.
    /// An empty slice yields no chunks. Clean EOF means the entire slice was
    /// delivered, even when the object size is unknown. Otherwise the stream
    /// must yield an `Err` and terminate. All preceding chunks remain valid.
    async fn get_stream(&self, obj: &CacheObject<'_>, slice: &CacheSlice)
    -> Option<BoxBytesStream>;

    /// Fills one slice with bytes of the same length.
    async fn put(&self, obj: &CacheObject<'_>, slice: &CacheSlice, value: Bytes);

    /// Writes a whole object from a bounded frame stream.
    ///
    /// The receiver publishes the object only after a valid
    /// [WriteFrame::Finish] and a normally ended stream.
    async fn put_object(&self, obj: &CacheObject<'_>, frames: BoxWriteFrameStream);
}

/// Shared handle of a [RemoteCache].
pub type RemoteCacheRef = Arc<dyn RemoteCache>;

/// Owned identity of a physical object, so it can outlive the borrow of a scan.
#[derive(Debug, Clone)]
pub struct RemoteObjectInfo {
    /// Object store alias, lower-cased. `None` is the default store.
    pub storage_name: Option<String>,
    /// Complete physical path.
    pub path: String,
    /// Object size in bytes; `0` when unknown.
    pub file_size: u64,
    /// Region that owns the object.
    pub physical_region_id: RegionId,
    /// Routing window, in seconds.
    pub time_window_start: i64,
    /// Region that observed the object.
    pub logical_region_id: Option<RegionId>,
    /// Storage policy hint.
    pub object_kind: ObjectKind,
}

impl RemoteObjectInfo {
    /// Builds the identity of one Parquet SST.
    ///
    /// `file_time_end` is the inclusive upper bound of the file's time range;
    /// `time_window_size` is the window width the caller used for its own windows.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn parquet(
        storage_name: Option<&str>,
        path: String,
        file_size: u64,
        physical_region_id: RegionId,
        file_time_end: Timestamp,
        time_window_size: Option<i64>,
        logical_region_id: Option<RegionId>,
    ) -> Self {
        Self {
            storage_name: storage_name.map(|name| name.to_lowercase()),
            path,
            file_size,
            physical_region_id,
            time_window_start: route_window_start(file_time_end, time_window_size.unwrap_or(0)),
            logical_region_id,
            object_kind: ObjectKind::Parquet,
        }
    }

    /// Borrows this identity as a [CacheObject].
    pub fn object(&self) -> CacheObject<'_> {
        CacheObject {
            storage_name: self.storage_name.as_deref(),
            path: &self.path,
            file_size: self.file_size,
            physical_region_id: self.physical_region_id,
            time_window_start: self.time_window_start,
            logical_region_id: self.logical_region_id,
            object_kind: self.object_kind,
        }
    }
}

/// Remote-cache settings of one scan.
///
/// The scan supplies what it alone knows: the storage alias, the window width
/// its version uses, and the logical region that observed the read. Each file
/// contributes its own path, size, owner and time bounds.
#[derive(Debug, Clone, Default)]
pub struct RemoteReadContext {
    /// Object store alias of the region. `None` is the default store.
    pub storage_name: Option<String>,
    /// Window width of the region, in seconds.
    pub time_window_size: Option<i64>,
    /// Region that observed the read.
    pub logical_region_id: Option<RegionId>,
}

/// One object to read through the remote cache.
pub struct RemoteReadTarget {
    /// Shared cache.
    pub cache: RemoteCacheRef,
    /// Identity of the object.
    pub object: RemoteObjectInfo,
}

impl fmt::Debug for RemoteReadTarget {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RemoteReadTarget")
            .field("object", &self.object)
            .finish_non_exhaustive()
    }
}

/// Authorization of one compaction output bypass.
///
/// The window comes from the TWCS picker of the region that planned the merge;
/// an output whose actual window differs is not shared.
#[derive(Clone)]
pub struct RemoteWriteContext {
    /// Shared cache.
    pub cache: RemoteCacheRef,
    /// Object store alias of the region. `None` is the default store.
    pub storage_name: Option<String>,
    /// Region that planned the merge.
    pub logical_region_id: RegionId,
    /// Window start the picker approved, in seconds.
    pub cache_window_start: i64,
    /// Window width, in seconds.
    pub time_window_size: i64,
    /// Maximum queued bytes per output (4 MiB by default). A single encoded
    /// write over this limit disables caching for the whole SST, even with an
    /// empty queue. The object store upload continues.
    pub max_pending_bytes: usize,
    /// Queued frames allowed per output before the bypass is dropped.
    pub queue_capacity: usize,
}

impl fmt::Debug for RemoteWriteContext {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RemoteWriteContext")
            .field("storage_name", &self.storage_name)
            .field("logical_region_id", &self.logical_region_id)
            .field("cache_window_start", &self.cache_window_start)
            .field("time_window_size", &self.time_window_size)
            .finish_non_exhaustive()
    }
}

/// Bytes a bypass may queue per output.
pub(crate) const DEFAULT_BYPASS_PENDING_BYTES: usize = 4 * 1024 * 1024;
/// Frames a bypass may queue per output.
pub(crate) const DEFAULT_BYPASS_QUEUE_CAPACITY: usize = 8;

/// Reads Parquet data ranges through the remote cache.
///
/// Returns one slot per requested range: `Some` when the cache answered with the
/// exact number of bytes, `None` when the caller must read the range from the
/// object store. Empty ranges are answered locally and never reach the cache.
pub(crate) async fn read_data_ranges(
    cache: &RemoteCacheRef,
    object: &RemoteObjectInfo,
    ranges: &[Range<u64>],
) -> Vec<Option<Bytes>> {
    let mut slots: Vec<Option<Bytes>> = ranges
        .iter()
        .map(|range| range.is_empty().then(Bytes::new))
        .collect();
    let mut pending = Vec::new();
    let mut slices = Vec::new();
    for (index, range) in ranges.iter().enumerate() {
        if slots[index].is_none() {
            pending.push(index);
            slices.push(CacheSlice::Data(Some(range.clone())));
        }
    }
    if slices.is_empty() {
        return slots;
    }

    let results = cache.get_batch(&object.object(), &slices, &[]).await;
    if results.len() != slices.len() {
        // The whole batch is untrustworthy once the positions are lost.
        return slots;
    }
    for (index, value) in pending.into_iter().zip(results) {
        let range = &ranges[index];
        let Some(bytes) = value else { continue };
        if bytes.len() as u64 == range.end - range.start {
            slots[index] = Some(bytes);
        }
    }
    slots
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use futures::StreamExt;
    use store_api::storage::RegionId;

    use super::*;
    use crate::cache::test_util::{InMemoryRemoteCache, test_remote_object};

    #[test]
    fn test_parquet_identity_uses_inclusive_upper_bound_and_lowercased_storage() {
        let object = RemoteObjectInfo::parquet(
            Some("S3"),
            "region_id=1/file_id=2".to_string(),
            42,
            RegionId::new(1024, 1),
            Timestamp::new_second(120),
            Some(60),
            Some(RegionId::new(1024, 1)),
        );
        assert_eq!(object.storage_name.as_deref(), Some("s3"));
        assert_eq!(object.time_window_start, 120);
        assert_eq!(object.object_kind, ObjectKind::Parquet);
    }

    #[test]
    fn test_parquet_identity_routes_unknown_window_to_zero() {
        let object = RemoteObjectInfo::parquet(
            None,
            "p".to_string(),
            1,
            RegionId::new(1024, 1),
            Timestamp::new_second(120),
            None,
            None,
        );
        assert_eq!(object.time_window_start, 0);
    }

    #[tokio::test]
    async fn test_get_stream() {
        let cache = InMemoryRemoteCache::default();
        let object = test_remote_object("p", 4);
        let obj = object.object();
        let slice = CacheSlice::Data(Some(1..3));
        assert!(cache.get_stream(&obj, &slice).await.is_none());

        cache.insert(&object, Bytes::from_static(b"abcd"));
        let mut stream = cache.get_stream(&obj, &slice).await.unwrap();
        assert_eq!(stream.next().await.unwrap().unwrap(), &b"bc"[..]);
        assert!(stream.next().await.is_none());

        let empty = CacheSlice::Data(Some(2..2));
        let mut stream = cache.get_stream(&obj, &empty).await.unwrap();
        assert!(stream.next().await.is_none());
    }

    #[tokio::test]
    async fn test_read_data_ranges_keeps_positions_and_skips_empty_ranges() {
        let memory = Arc::new(InMemoryRemoteCache::default());
        let object = test_remote_object("p", 12);
        memory.insert(&object, Bytes::from_static(b"abcdefghijkl"));
        let cache: RemoteCacheRef = memory.clone();

        let ranges = [
            8..12,
            0..4,
            8..12,
            0..0,
            4..20, // beyond the object: a miss
        ];
        let slots = read_data_ranges(&cache, &object, &ranges).await;
        assert_eq!(slots[0].as_deref(), Some(&b"ijkl"[..]));
        assert_eq!(slots[1].as_deref(), Some(&b"abcd"[..]));
        assert_eq!(slots[2].as_deref(), Some(&b"ijkl"[..]));
        assert_eq!(slots[3].as_deref(), Some(&b""[..]));
        assert!(slots[4].is_none());
    }

    #[tokio::test]
    async fn test_read_data_ranges_returns_no_hits_when_cache_is_unavailable() {
        let memory = Arc::new(InMemoryRemoteCache::default());
        let object = test_remote_object("p", 12);
        memory.insert(&object, Bytes::from_static(b"abcdefghijkl"));
        memory.stop_answering();
        let cache: RemoteCacheRef = memory.clone();

        let slots = read_data_ranges(&cache, &object, std::slice::from_ref(&(0..4))).await;
        assert!(slots[0].is_none());
    }

    #[tokio::test]
    async fn test_read_data_ranges_rejects_wrong_length() {
        // Returns the first four bytes for a two-byte request.
        struct Truncating(Arc<InMemoryRemoteCache>);

        #[async_trait::async_trait]
        impl RemoteCache for Truncating {
            async fn get(&self, obj: &CacheObject<'_>, slice: &CacheSlice) -> Option<Bytes> {
                self.0.get(obj, slice).await
            }

            async fn get_batch(
                &self,
                obj: &CacheObject<'_>,
                slices: &[CacheSlice],
                _prefetch: &[CacheSlice],
            ) -> Vec<Option<Bytes>> {
                self.0
                    .get_batch(obj, slices, &[])
                    .await
                    .into_iter()
                    .map(|_| Some(Bytes::from_static(b"abcd")))
                    .collect()
            }

            async fn get_stream(
                &self,
                obj: &CacheObject<'_>,
                slice: &CacheSlice,
            ) -> Option<BoxBytesStream> {
                self.0.get_stream(obj, slice).await
            }

            async fn put(&self, obj: &CacheObject<'_>, slice: &CacheSlice, value: Bytes) {
                self.0.put(obj, slice, value).await
            }

            async fn put_object(&self, obj: &CacheObject<'_>, frames: BoxWriteFrameStream) {
                self.0.put_object(obj, frames).await
            }
        }

        let inner = Arc::new(InMemoryRemoteCache::default());
        let object = test_remote_object("p", 12);
        inner.insert(&object, Bytes::from_static(b"abcdefghijkl"));
        let cache: RemoteCacheRef = Arc::new(Truncating(inner));

        let slots = read_data_ranges(&cache, &object, std::slice::from_ref(&(0..2))).await;
        assert!(slots[0].is_none(), "a short answer must not be used");
    }
}
