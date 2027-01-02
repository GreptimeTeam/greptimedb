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
use std::time::Instant;

use bytes::Bytes;
use common_error::ext::BoxedError;
use common_time::Timestamp;
use futures::stream::BoxStream;
use store_api::storage::RegionId;

use crate::cache::columnar::SliceKind;
pub use crate::cache::window::route_window_start;
use crate::metrics::{
    REMOTE_CACHE_READ_BYTES_TOTAL, REMOTE_CACHE_READ_DURATION_SECONDS,
    REMOTE_CACHE_READ_SLICES_TOTAL,
};
use crate::sst::file::FileMeta;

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

impl ObjectKind {
    /// Returns the bounded Prometheus label for this object kind.
    pub(crate) fn as_metric_label(self) -> &'static str {
        match self {
            Self::Unspecified => "unknown",
            Self::Parquet => "parquet",
            Self::Puffin => "puffin",
            Self::NarthexSamples => "narthex_samples",
            Self::NarthexSeriesIndex => "narthex_series_index",
        }
    }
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

    /// Notes that the writer opened a write stream for `object`.
    ///
    /// The writer calls this synchronously on its own thread, before the task that
    /// forwards the stream is spawned, so an observer sees an opened stream without
    /// waiting for any task to run. [`Self::note_write_stream_closed`] reports the
    /// matching end. Production caches ignore both; a test double pairs them to know
    /// that no opened stream can still publish.
    #[cfg(test)]
    fn note_write_stream_opened(&self, _object: &CacheObject<'_>) {}

    /// Notes that the forwarding task of `object` ended, whatever ended it.
    ///
    /// The task reports this exactly once on every exit path: a normal end, an
    /// upstream error, a cancellation, or a panic while unwinding. Together with the
    /// [`Self::note_write_stream_opened`] call that preceded the spawn, the pair tells
    /// an observer that no stream of this object can publish anymore.
    #[cfg(test)]
    fn note_write_stream_closed(&self, _object: &CacheObject<'_>) {}

    /// Notes the single terminal engine-side outcome recorded for a bypass stream.
    #[cfg(test)]
    fn note_bypass_outcome(&self, _object_kind: &'static str, _outcome: &'static str) {}
}

/// Shared handle of a [RemoteCache].
pub type RemoteCacheRef = Arc<dyn RemoteCache>;

/// Owned identity of a physical object, so it can outlive the borrow of a scan.
#[derive(Debug, Clone, PartialEq, Eq)]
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

impl RemoteReadContext {
    /// The physical owner and inclusive time upper bound belong to the logical
    /// file. Each Narthex part has its own path and size, unlike a Parquet SST.
    pub(crate) fn object_for(
        &self,
        file: &FileMeta,
        path: String,
        file_size: u64,
        object_kind: ObjectKind,
    ) -> RemoteObjectInfo {
        RemoteObjectInfo {
            storage_name: self.storage_name.as_deref().map(str::to_lowercase),
            path,
            file_size,
            physical_region_id: file.region_id,
            time_window_start: route_window_start(
                file.time_range.1,
                self.time_window_size.unwrap_or(0),
            ),
            logical_region_id: self.logical_region_id,
            object_kind,
        }
    }
}

/// One object to read through the shared cache.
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

/// Authorizes output copies for the window selected by the TWCS picker for a
/// remote merge, or the natural window captured at flush or Narthex write start
/// (shared across a Narthex write's parts). The file's final inclusive end must
/// align to that same window before its copy can be published.
#[derive(Clone)]
pub struct RemoteWriteContext {
    /// Shared cache.
    pub cache: RemoteCacheRef,
    /// Object store alias of the region. `None` is the default store.
    pub storage_name: Option<String>,
    /// Region that initiated the write. A frontend batch spanning logical tables
    /// uses its physical target.
    pub logical_region_id: RegionId,
    /// Authorized window start, in seconds.
    pub cache_window_start: i64,
    /// Window width, in seconds.
    pub time_window_size: i64,
    /// Maximum queued bytes per streamed object (4 MiB for compaction, 16 MiB
    /// for flush). A single encoded write over this limit disables caching for
    /// the whole SST, even with an empty queue; the object store upload
    /// continues. Streamed chunks are also bounded by a process-wide retention
    /// budget, and already-encoded bulk parts use a separate shared limit on
    /// retained buffers.
    pub max_pending_bytes: usize,
    /// Queued frames allowed per output before the bypass is dropped.
    pub queue_capacity: usize,
}

impl RemoteWriteContext {
    /// Captures the natural window for a Narthex output. A missing or invalid
    /// width disables writes without affecting remote reads.
    pub fn for_narthex(
        cache: RemoteCacheRef,
        storage_name: Option<String>,
        region_id: RegionId,
        time_window_size: i64,
    ) -> Option<Arc<Self>> {
        Self::for_narthex_at(
            cache,
            storage_name,
            region_id,
            time_window_size,
            Timestamp::current_millis(),
        )
    }

    pub(crate) fn for_narthex_at(
        cache: RemoteCacheRef,
        storage_name: Option<String>,
        region_id: RegionId,
        time_window_size: i64,
        now: Timestamp,
    ) -> Option<Arc<Self>> {
        let cache_window_start = crate::cache::window::align_window_start(now, time_window_size)?;
        Some(Arc::new(Self {
            cache,
            storage_name,
            logical_region_id: region_id,
            cache_window_start,
            time_window_size,
            // One full SampleBuffer plus the next flush (often the part tail).
            max_pending_bytes: 2 * crate::sst::DEFAULT_WRITE_BUFFER_SIZE.as_bytes() as usize,
            // A series part also emits small headers, pages, a catalog and a trailer.
            queue_capacity: 64,
        }))
    }

    /// Tests the inclusive upper endpoint, without the read-side fallback to zero.
    /// An unrepresentable file end never matches an authorized window.
    pub(crate) fn matches_window(&self, end: Timestamp) -> bool {
        crate::cache::window::align_window_start(end, self.time_window_size)
            == Some(self.cache_window_start)
    }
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

/// Reads Parquet data ranges through the shared cache.
///
/// Returns one slot per requested range: `Some` when the cache answered with the
/// exact number of bytes, `None` when the caller must read the range from the
/// object store. Empty ranges are answered locally and never reach the cache.
pub(crate) async fn read_data_ranges(
    cache: &RemoteCacheRef,
    object: &RemoteObjectInfo,
    ranges: &[Range<u64>],
) -> Vec<Option<Bytes>> {
    let pieces = ranges
        .iter()
        .map(|range| (SliceKind::Data, range.clone()))
        .collect::<Vec<_>>();
    read_slices(cache, object, &pieces).await
}

/// Reads classified byte ranges of one Narthex part through the shared cache.
///
/// Returns one slot per piece, in request order: `Some` when the cache answered
/// with the exact number of bytes, `None` when the caller must read that piece
/// from the object store. Repeated pieces are asked for independently and empty
/// ones never reach the cache.
pub(crate) async fn read_slices(
    cache: &RemoteCacheRef,
    object: &RemoteObjectInfo,
    pieces: &[(SliceKind, Range<u64>)],
) -> Vec<Option<Bytes>> {
    let mut slots: Vec<Option<Bytes>> = pieces
        .iter()
        .map(|(_, range)| range.is_empty().then(Bytes::new))
        .collect();
    let mut pending = Vec::new();
    let mut slices = Vec::new();
    for (index, (kind, range)) in pieces.iter().enumerate() {
        if slots[index].is_none() {
            pending.push(index);
            slices.push(slice(*kind, range.clone()));
        }
    }
    if slices.is_empty() {
        return slots;
    }

    let object_kind = object.object_kind.as_metric_label();
    let started = Instant::now();
    let results = cache.get_batch(&object.object(), &slices, &[]).await;
    REMOTE_CACHE_READ_DURATION_SECONDS
        .with_label_values(&[object_kind])
        .observe(started.elapsed().as_secs_f64());

    if results.len() != slices.len() {
        // The whole batch is untrustworthy once the positions are lost.
        for index in pending {
            let (kind, range) = &pieces[index];
            let slice_kind = slice_kind_label(*kind);
            REMOTE_CACHE_READ_SLICES_TOTAL
                .with_label_values(&[object_kind, slice_kind, "batch_size_mismatch"])
                .inc();
            REMOTE_CACHE_READ_BYTES_TOTAL
                .with_label_values(&[object_kind, slice_kind, "miss"])
                .inc_by(range.end - range.start);
        }
        return slots;
    }
    for (index, value) in pending.into_iter().zip(results) {
        let (kind, range) = &pieces[index];
        let slice_kind = slice_kind_label(*kind);
        let expected_len = range.end - range.start;
        let Some(bytes) = value else {
            REMOTE_CACHE_READ_SLICES_TOTAL
                .with_label_values(&[object_kind, slice_kind, "miss"])
                .inc();
            REMOTE_CACHE_READ_BYTES_TOTAL
                .with_label_values(&[object_kind, slice_kind, "miss"])
                .inc_by(expected_len);
            continue;
        };
        if bytes.len() as u64 == expected_len {
            REMOTE_CACHE_READ_SLICES_TOTAL
                .with_label_values(&[object_kind, slice_kind, "hit"])
                .inc();
            REMOTE_CACHE_READ_BYTES_TOTAL
                .with_label_values(&[object_kind, slice_kind, "hit"])
                .inc_by(expected_len);
            slots[index] = Some(bytes);
        } else {
            REMOTE_CACHE_READ_SLICES_TOTAL
                .with_label_values(&[object_kind, slice_kind, "length_mismatch"])
                .inc();
            REMOTE_CACHE_READ_BYTES_TOTAL
                .with_label_values(&[object_kind, slice_kind, "miss"])
                .inc_by(expected_len);
        }
    }
    slots
}

fn slice_kind_label(kind: SliceKind) -> &'static str {
    match kind {
        SliceKind::Metadata => "metadata",
        SliceKind::Index => "index",
        SliceKind::Data => "data",
    }
}

/// Describes one classified range as a cache slice.
fn slice(kind: SliceKind, range: Range<u64>) -> CacheSlice {
    match kind {
        SliceKind::Metadata => CacheSlice::Metadata(Some(range)),
        SliceKind::Index => CacheSlice::Index(range),
        SliceKind::Data => CacheSlice::Data(Some(range)),
    }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use futures::StreamExt;
    use store_api::storage::RegionId;

    use super::*;
    use crate::cache::test_util::{InMemoryRemoteCache, test_remote_object};

    #[test]
    fn test_parquet_and_narthex_route_by_owner_and_inclusive_file_end() {
        let file = FileMeta {
            region_id: RegionId::new(1024, 1),
            time_range: (Timestamp::new_second(1), Timestamp::new_second(120)),
            file_size: 42,
            ..Default::default()
        };
        let context = RemoteReadContext {
            storage_name: Some("S3".into()),
            time_window_size: Some(60),
            logical_region_id: Some(RegionId::new(1024, 2)),
        };
        for (kind, path, size) in [
            (ObjectKind::Parquet, "file.parquet", file.file_size),
            (ObjectKind::NarthexSeriesIndex, "part-1.series", 9),
        ] {
            let object = context.object_for(&file, path.into(), size, kind);
            assert_eq!(object.storage_name.as_deref(), Some("s3"));
            assert_eq!(object.time_window_start, 120);
            assert_eq!(object.physical_region_id, file.region_id);
            assert_eq!(object.logical_region_id, context.logical_region_id);
            assert_eq!(object.object_kind, kind);
            assert_eq!(object.file_size, size);
        }
        let unknown =
            RemoteReadContext::default().object_for(&file, "p".into(), 42, ObjectKind::Parquet);
        assert_eq!(unknown.time_window_start, 0);
    }

    #[tokio::test]
    async fn test_read_slices_keeps_purposes_positions_and_empty_ranges() {
        let memory = Arc::new(InMemoryRemoteCache::default());
        let object = test_remote_object("p", 12);
        memory.insert(&object, Bytes::from_static(b"abcdefghijkl"));
        let cache: RemoteCacheRef = memory.clone();

        let pieces = [
            (SliceKind::Data, 8..12),
            (SliceKind::Index, 0..4),
            (SliceKind::Metadata, 4..8),
            (SliceKind::Data, 8..12),
            (SliceKind::Index, 0..0),
            (SliceKind::Metadata, 4..20), // beyond the object: a miss
        ];
        let slots = read_slices(&cache, &object, &pieces).await;
        assert_eq!(slots[0].as_deref(), Some(&b"ijkl"[..]));
        assert_eq!(slots[1].as_deref(), Some(&b"abcd"[..]));
        assert_eq!(slots[2].as_deref(), Some(&b"efgh"[..]));
        assert_eq!(slots[3].as_deref(), Some(&b"ijkl"[..]));
        assert_eq!(slots[4].as_deref(), Some(&b""[..]));
        assert!(slots[5].is_none());

        let reads = memory.reads();
        assert_eq!(reads.len(), 1);
        assert_eq!(
            reads[0].slices,
            vec![
                CacheSlice::Data(Some(8..12)),
                CacheSlice::Index(0..4),
                CacheSlice::Metadata(Some(4..8)),
                CacheSlice::Data(Some(8..12)),
                CacheSlice::Metadata(Some(4..20)),
            ]
        );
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

    #[tokio::test]
    async fn test_read_slices_records_hit_miss_and_bytes_metrics() {
        let memory = Arc::new(InMemoryRemoteCache::default());
        let object = test_remote_object("metrics-p", 12);
        memory.insert(&object, Bytes::from_static(b"abcdefghijkl"));
        let cache: RemoteCacheRef = memory.clone();

        let hit_slices_before = REMOTE_CACHE_READ_SLICES_TOTAL
            .with_label_values(&["parquet", "data", "hit"])
            .get();
        let miss_slices_before = REMOTE_CACHE_READ_SLICES_TOTAL
            .with_label_values(&["parquet", "metadata", "miss"])
            .get();
        let hit_bytes_before = REMOTE_CACHE_READ_BYTES_TOTAL
            .with_label_values(&["parquet", "data", "hit"])
            .get();
        let miss_bytes_before = REMOTE_CACHE_READ_BYTES_TOTAL
            .with_label_values(&["parquet", "metadata", "miss"])
            .get();

        let pieces = [(SliceKind::Data, 0..4), (SliceKind::Metadata, 4..20)];
        let slots = read_slices(&cache, &object, &pieces).await;
        assert_eq!(slots[0].as_deref(), Some(&b"abcd"[..]));
        assert!(slots[1].is_none());

        assert!(
            REMOTE_CACHE_READ_SLICES_TOTAL
                .with_label_values(&["parquet", "data", "hit"])
                .get()
                > hit_slices_before
        );
        assert!(
            REMOTE_CACHE_READ_SLICES_TOTAL
                .with_label_values(&["parquet", "metadata", "miss"])
                .get()
                > miss_slices_before
        );
        assert!(
            REMOTE_CACHE_READ_BYTES_TOTAL
                .with_label_values(&["parquet", "data", "hit"])
                .get()
                >= hit_bytes_before + 4
        );
        assert!(
            REMOTE_CACHE_READ_BYTES_TOTAL
                .with_label_values(&["parquet", "metadata", "miss"])
                .get()
                >= miss_bytes_before + 16
        );
    }
}
